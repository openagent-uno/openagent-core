"""The provider-neutral failover qualification, run against the providers in this repository.

The same qualification is what an adapter for another hypervisor or
orchestrator runs in its own laboratory. A provider that claims exclusion
without enforcing it must fail it.
"""

import asyncio
import hashlib
import os
import sys
import time
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import mock
from uuid import uuid4

from sqlalchemy.ext.asyncio import create_async_engine

from openagent_core.capabilities import CapabilityCatalog, CapabilityUnavailable
from openagent_core.computer_qualification import qualify_failover
from openagent_core.computer_tasks import COMPUTER_OPERATE, ComputerExclusion, ComputerTask, TaskComputerBroker
from openagent_core.computer_volumes import LocalVolume, VolumeFencedProvider
from openagent_core.contracts import ExecutionContext, PrincipalRef
from test_computer_volume_fence import Hypervisor, Policy
from test_process_computers import LAUNCHER, PROVIDERS


class Base(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory())).resolve()
        self.engine = create_async_engine(
            os.getenv("OPENAGENT_TEST_POSTGRES_URL") or "sqlite+aiosqlite:///" + str(self.root / "authority.db")
        )
        self.addAsyncCleanup(self.engine.dispose)
        self.tenant = uuid4().hex
        self.task = ComputerTask("project", "desk", "base", owner=PrincipalRef("verified", self.tenant, "agent", "agent"))
        self.admin, self.user, self.operator = (self.context(n) for n in ("admin", "user", "operator"))

    def context(self, user):
        p = PrincipalRef("verified", self.tenant, user)
        return ExecutionContext(p, p, p, "room-" + user, "agent", (p,))

    async def broker(self, provider, transport, **options):
        broker = TaskComputerBroker(self.engine, Policy(), provider, transport, clock=time.time, **options)
        await broker.initialize()
        for who, actions in ((self.user, COMPUTER_OPERATE), (self.operator, {"computer.transfer"})):
            await broker.grant_access(self.admin, self.task, who.initiator, actions, session_id=who.session_id)
        return broker


class ProcessHarness:
    """Writes go to the machine process; failures kill it or restart the 'host'."""

    def __init__(self, test, hypervisor):
        self.test, self.hypervisor, self.restart = test, hypervisor, None

    async def write(self, lease, text):
        self.hypervisor.running[lease.machine_id].ask(op="write", text=text)

    async def read(self, lease):
        return self.hypervisor.running[lease.machine_id].ask(op="read")["note"]

    async def crash(self, lease):
        self.hypervisor.running[lease.machine_id].kill()

    async def revive(self, lease):
        floor = LocalVolume(self.hypervisor.fence_dir(_Key(lease.allocation)), lease.allocation).state()["floor"]
        try:
            machine = self.hypervisor.boot(_Key(lease.allocation), lease.machine_id, floor + 1)
        except CapabilityUnavailable:
            return False
        machine.kill()
        return True

    async def recover(self, lease):
        pass


class _Key:
    def __init__(self, key):
        self.key = key


class ContainedProcesses(Base):
    async def test_a_contained_writer_is_excluded_as_soon_as_it_is_gone(self):
        hypervisor = Hypervisor(self.root)
        self.addCleanup(hypervisor.stop_all)
        broker = await self.broker(VolumeFencedProvider(hypervisor, self.root / "fences"), None)
        report = await qualify_failover(
            broker, ProcessHarness(self, hypervisor), user=self.user, operator=self.operator, task=self.task,
            transfer_id="failover-1", restore_floor=int(time.time() * 1000),
        )
        self.assertEqual((report.exclusion, report.proof), ("proven", "fenced"))
        self.assertEqual(report.steps, ["written", "crashed", "moved", "reattached", "reopened"])


class Unfenced:
    """A provider that attests exclusion it never enforced. The disk is shared and unguarded."""

    def __init__(self):
        self.disk, self.generations = {}, {}

    async def ensure(self, allocation):
        return "plain-a"

    async def connection(self, allocation, machine):
        from openagent_core.computer_tasks import ComputerConnection

        self.generations[machine] = self.generations.get(machine, 0) + 1
        return ComputerConnection(machine, machine, self.generations[machine], time.time() + 60)

    async def exclude(self, allocation, transfer):
        return ComputerExclusion("fenced", hashlib.sha256(b"trust me").hexdigest())

    async def place(self, allocation, transfer):
        return "plain-b"


class UnfencedHarness:
    def __init__(self, provider):
        self.provider = provider

    async def write(self, lease, text):
        self.provider.disk["note"] = text

    async def read(self, lease):
        return self.provider.disk["note"]

    async def crash(self, lease):
        pass

    async def revive(self, lease):
        # Nothing stops the old placement from writing the same disk.
        self.provider.disk["late"] = lease.machine_id
        return True

    async def recover(self, lease):
        pass


class NegativeControl(Base):
    async def test_a_provider_that_claims_exclusion_without_enforcing_it_fails(self):
        provider = Unfenced()
        broker = await self.broker(provider, None)
        with self.assertRaisesRegex(AssertionError, "old placement wrote after the move"):
            await qualify_failover(
                broker, UnfencedHarness(provider), user=self.user, operator=self.operator, task=self.task,
                transfer_id="failover-1",
            )


@unittest.skipUnless(PROVIDERS, "Requires the capability host with the filesystem and shell providers")
class UncontainedProcesses(Base):
    async def test_a_crashed_uncontained_machine_stays_closed_until_the_host_restarts(self):
        from openagent_core.process_computers import LocalProcessComputers

        home = self.root / "home"
        home.mkdir(mode=0o700)
        environment = {
            "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
            "PYTHONPATH": os.pathsep.join(p for p in sys.path if p and Path(p).is_dir()),
        }
        launcher = (sys.executable, "-P", "-s", str(LAUNCHER))
        machines = LocalProcessComputers(home, launcher, environment=environment, stop_seconds=10)
        self.addAsyncCleanup(machines.close)
        broker = await self.broker(
            VolumeFencedProvider(machines, machines.volumes), machines, reviewed_servers=("filesystem", "shell")
        )
        machines.bind(broker)
        catalog = CapabilityCatalog(Policy())
        restart = mock.patch("openagent_core.computer_volumes.boot_id", return_value="after-restart")
        self.addCleanup(mock.patch.stopall)

        class Harness:
            async def _use(self, lease, name, arguments):
                async with broker.tools(catalog, outer.user, lease) as bound:
                    tool = next(t for t in await catalog.discover(bound) if t.name == name)
                    return await catalog.call_tool(tool.tool_ref, arguments, bound)

            async def write(self, lease, text):
                await self._use(lease, "write_file", {"path": "note.txt", "content": text})

            async def read(self, lease):
                return (await self._use(lease, "read_text_file", {"path": "note.txt"}))["content"][0]["text"]

            async def crash(self, lease):
                machines.crash(lease.machine_id)
                await asyncio.sleep(0.3)

            async def revive(self, lease):
                volume = LocalVolume(machines.volumes / lease.allocation, lease.allocation)
                floor = volume.state()["floor"]
                argv = [*launcher, str(machines.volumes / lease.allocation),
                        str(home / "disks" / lease.allocation), lease.allocation, lease.machine_id, str(floor + 1)]
                proc = await asyncio.create_subprocess_exec(
                    *argv, env=environment, stdin=asyncio.subprocess.DEVNULL, stdout=asyncio.subprocess.DEVNULL
                )
                return await proc.wait() != 3

            async def recover(self, lease):
                restart.start()

        outer = self
        report = await qualify_failover(
            broker, Harness(), user=self.user, operator=self.operator, task=self.task,
            transfer_id="failover-1", restore_floor=int(time.time() * 1000),
        )
        self.assertEqual(report.exclusion, "proven")
        self.assertEqual(
            report.steps, ["written", "crashed", "withheld", "moved", "reattached", "reopened"]
        )


if __name__ == "__main__":
    unittest.main()
