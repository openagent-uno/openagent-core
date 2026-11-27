"""Agent turns on local process machines that share one fenced volume.

Each machine is a real operating-system process serving a capability host
with the filesystem and shell providers over the guest protocol. Turns run
through the runtime and the broker, as a host would run them. The failures
injected here are application-level: a planned stop, a killed process, a
returning old placement and a simulated host restart. They do not prove
exclusion on shared or network storage.
"""

import asyncio
import importlib.util
import json
import os
import subprocess
import sys
import time
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import mock
from uuid import uuid4

from sqlalchemy.ext.asyncio import create_async_engine

from openagent_core import ExecutionContext, PrincipalRef, RunRequest, Runtime, RuntimeServices, RuntimeSettings
from openagent_core.capabilities import CapabilityUnavailable
from openagent_core.computer_tasks import COMPUTER_OPERATE, ComputerTask, TaskComputerBroker
from openagent_core.computer_volumes import LocalVolume, VolumeFencedProvider
from openagent_core.process_computers import LocalProcessComputers
from openagent_storage_sqlite import SqliteRuntimeStore
from test_computer_ownership import Policy
from test_computer_shared_devices import Steps

PROVIDERS = all(
    importlib.util.find_spec(name)
    for name in ("openagent_capability_host", "openagent_filesystem", "openagent_shell")
)
LAUNCHER = Path(__file__).parent / "fixtures" / "process_machine.py"


@unittest.skipUnless(PROVIDERS, "Requires the capability host with the filesystem and shell providers")
class ProcessMachines(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory())).resolve()
        home = self.root / "home"
        home.mkdir(mode=0o700)
        self.environment = {
            "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
            "PYTHONPATH": os.pathsep.join(p for p in sys.path if p and Path(p).is_dir()),
        }
        self.launcher = (sys.executable, "-P", "-s", str(LAUNCHER))
        self.machines = LocalProcessComputers(home, self.launcher, environment=self.environment, stop_seconds=10)
        self.addAsyncCleanup(self.machines.close)
        self.policy, self.steps = Policy(), Steps()
        self.engine = create_async_engine(
            os.getenv("OPENAGENT_TEST_POSTGRES_URL") or "sqlite+aiosqlite:///" + str(self.root / "control.db")
        )
        self.addAsyncCleanup(self.engine.dispose)
        self.broker = TaskComputerBroker(
            self.engine,
            self.policy,
            VolumeFencedProvider(self.machines, self.machines.volumes),
            self.machines,
            control_hold_seconds=60,
            reviewed_servers=("filesystem", "shell"),
            running_recheck_seconds=0.2,
        )
        self.machines.bind(self.broker)
        await self.broker.initialize()
        self.runtime = Runtime(
            RuntimeSettings("agent"),
            RuntimeServices(SqliteRuntimeStore(self.root / "runs.db"), self.steps, self.policy),
        )
        await self.runtime.start()
        self.addAsyncCleanup(self.runtime.close)
        self.tenant = uuid4().hex
        self.desk = ComputerTask(
            "project", "desk", "sealed-base", owner=PrincipalRef("host", self.tenant, "agent", "agent")
        )
        self.admin, self.alice, self.operator = (self.context(name) for name in ("admin", "alice", "operator"))
        await self.admit(self.alice, COMPUTER_OPERATE)
        await self.admit(self.operator, {"computer.transfer"})

    def context(self, user):
        p = PrincipalRef("host", self.tenant, user)
        return ExecutionContext(p, p, p, "room-" + user, "agent", (p,))

    async def admit(self, context, actions):
        return await self.broker.grant_access(
            self.admin, self.desk, context.initiator, actions, session_id=context.session_id
        )

    async def turn(self, context, steps, *, status="success"):
        await self.broker.provision(context, self.desk)
        lease = await self.broker.attach(context, self.desk)
        async with self.broker.tools(self.runtime.capabilities, context, lease) as bound:
            record = await self.runtime.submit(
                RunRequest(uuid4().hex, bound.session_id, uuid4().hex, json.dumps(steps)), bound
            )
            done = await asyncio.wait_for(self.runtime.wait(record.run_id, bound), 90)
            if status is not None:
                self.assertEqual(done.status, status, done)
            return lease, done.output

    def disk(self, lease):
        return self.machines.home / "disks" / lease.allocation

    def volume(self, lease):
        return LocalVolume(self.machines.volumes / lease.allocation, lease.allocation)

    def boot_old(self, lease):
        """An old placement comes back by itself and tries to serve the same volume."""
        floor = self.volume(lease).state()["floor"]
        argv = [*self.launcher, str(self.machines.volumes / lease.allocation), str(self.disk(lease)),
                lease.allocation, lease.machine_id, str(floor + 1)]
        return subprocess.run(argv, env=self.environment, input=b"", capture_output=True, timeout=60).returncode

    @staticmethod
    def text(result):
        return result["content"][0]["text"]

    async def wait_for(self, path):
        for _ in range(200):
            if path.exists():
                return
            await asyncio.sleep(0.05)
        self.fail(f"{path.name} never appeared")

    async def test_a_turn_moves_with_its_files_after_a_planned_stop(self):
        first, outputs = await self.turn(
            self.alice,
            [
                ["write_file", {"path": "report.txt", "content": "quarterly figures"}],
                ["shell_exec", {"command": "printf built > artifact.txt"}],
            ],
        )
        self.assertFalse(any(output.get("isError") for output in outputs), outputs)
        disk = self.disk(first)

        # A move during a running command stops the previous placement and the command.
        running = asyncio.create_task(
            self.turn(
                self.alice,
                [["shell_exec", {"command": "printf go > started.txt; sleep 5; printf late > late.txt", "timeout": 30000}]],
                status=None,
            )
        )
        await self.wait_for(disk / "started.txt")
        done = await self.broker.transfer(self.operator, self.desk, "move-1", target="b")
        self.assertEqual((done.state, done.exclusion.kind), ("completed", "fenced"))
        await asyncio.wait_for(running, 30)
        record = self.volume(first).state()
        self.assertIn(first.machine_id, record["retired"])

        moved, outputs = await self.turn(
            self.alice,
            [["read_text_file", {"path": "report.txt"}], ["read_text_file", {"path": "artifact.txt"}]],
        )
        self.assertEqual([self.text(output) for output in outputs], ["quarterly figures", "built"])
        self.assertNotEqual(moved.machine_id, first.machine_id)
        self.assertGreater(moved.generation, first.generation)
        self.assertGreater(moved.epoch, done.epoch)

        # The old placement that comes back cannot serve the volume, and the late write never happened.
        self.assertEqual(self.boot_old(first), 3)
        await asyncio.sleep(5)
        self.assertFalse((disk / "late.txt").exists())

    async def test_a_crashed_machine_keeps_the_computer_closed_until_the_host_restarts(self):
        first, _ = await self.turn(self.alice, [["write_file", {"path": "notes.txt", "content": "kept"}]])
        self.machines.crash(first.machine_id)
        await asyncio.sleep(0.5)

        # Its commands could still be running in their own sessions, so nothing proves exclusion.
        with self.assertRaises(CapabilityUnavailable) as refused:
            await self.broker.transfer(self.operator, self.desk, "recover-1", target="b")
        self.assertIn("cannot be proven stopped", str(refused.exception))
        status = await self.broker.transfer_status(self.operator, self.desk, "recover-1")
        self.assertEqual((status.state, status.exclusion), ("fencing", None))
        with self.assertRaises(CapabilityUnavailable):
            await self.broker.attach(self.alice, self.desk)
        self.assertEqual(self.boot_old(first), 3)

        # After the host restarts, every process of the old boot is gone and the same transfer completes.
        with mock.patch("openagent_core.computer_volumes.boot_id", return_value="after-restart"):
            done = await self.broker.transfer(self.operator, self.desk, "recover-1", target="b")
        self.assertEqual(done.state, "completed")
        moved, outputs = await self.turn(self.alice, [["read_text_file", {"path": "notes.txt"}]])
        self.assertEqual(self.text(outputs[0]), "kept")
        self.assertEqual(self.volume(first).state()["writer"]["machine"], moved.machine_id)

    async def test_revoking_a_visitor_cancels_its_command_inside_the_machine(self):
        bob = self.context("bob")
        await self.admit(bob, COMPUTER_OPERATE)
        first, _ = await self.turn(self.alice, [["write_file", {"path": "plan.txt", "content": "alice"}]])
        disk = self.disk(first)
        seen = await self.broker.current_lease(bob, self.desk)
        async with self.broker.tools(self.runtime.capabilities, bob, seen) as visiting:
            tools = {tool.name: tool.tool_ref for tool in await self.runtime.capabilities.discover(visiting)}
            running = asyncio.create_task(
                self.runtime.capabilities.call_tool(
                    tools["shell_exec"],
                    {"command": "printf go > started.txt; sleep 4; printf late > late.txt", "timeout": 30000},
                    visiting,
                )
            )
            await self.wait_for(disk / "started.txt")
            began = time.monotonic()
            await self.broker.revoke_access(self.admin, self.desk, bob.initiator, session_id=bob.session_id)
            with self.assertRaises((PermissionError, CapabilityUnavailable)):
                await asyncio.wait_for(running, 10)
            self.assertLess(time.monotonic() - began, 2)
        await asyncio.sleep(5)
        # The machine stopped the command itself, and keeps serving its owner.
        self.assertFalse((disk / "late.txt").exists())
        _, outputs = await self.turn(self.alice, [["read_text_file", {"path": "plan.txt"}]])
        self.assertEqual(self.text(outputs[0]), "alice")

        # The machine refuses by its own manifest what a gateway did not admit, and says why.
        from openagent_core._guest_channel import GuestRejected

        channel = self.machines._machines[first.machine_id].channel
        for body, code in (
            ({"tool": "write_file", "args": {"path": "plan.txt", "content": "x"}, "ceiling": "read_only"},
             "classification_exceeded"),
            ({"tool": "write_file", "args": {"path": "plan.txt", "content": "x"}, "control_epoch": 1},
             "stale_control"),
        ):
            with self.assertRaises(GuestRejected) as rejected:
                await channel.request({"type": "call", "server": "filesystem", "principal": first.owner.key, **body})
            self.assertEqual(rejected.exception.code, code)
        self.assertEqual((disk / "plan.txt").read_text(), "alice")


if __name__ == "__main__":
    unittest.main()
