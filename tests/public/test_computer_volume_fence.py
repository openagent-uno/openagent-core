"""Moving a computer between real machine processes that share one locally fenced volume.

Every machine here is an operating-system process. It may write the disk only
while it holds the volume's kernel lock, which the storage record grants to
one machine and generation at a time. The authority database is restored to
an earlier point and lost entirely; in each case the storage record alone
keeps a retired or superseded writer out and the computer closed until a
transfer proves exclusion again.
"""

import asyncio
import json
import os
import shutil
import subprocess
import sys
import time
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

from sqlalchemy.ext.asyncio import create_async_engine

from openagent_core.capabilities import CapabilityUnavailable
from openagent_core.computer_tasks import (
    COMPUTER_OPERATE,
    ComputerConnection,
    ComputerTask,
    TaskComputerBroker,
)
from openagent_core.computer_volumes import LocalVolume, VolumeBusy, VolumeFencedProvider
from openagent_core.contracts import ExecutionContext, PrincipalRef

MACHINE = Path(__file__).parent / "fixtures" / "volume_machine.py"
RUNTIME = Path(__file__).parents[2] / "packages" / "runtime" / "src"


class Policy:
    async def authorize(self, context, action, resource, *, audience=()):
        who = context.initiator.subject_id
        if action.startswith("computer.access.") and who != "admin":
            return False
        return resource.tenant_id == context.tenant_id

    async def validate(self, context):
        return False


class Machine:
    def __init__(self, process, name, generation):
        self.process, self.name, self.generation = process, name, generation

    def ask(self, **request):
        self.process.stdin.write(json.dumps(request) + "\n")
        self.process.stdin.flush()
        return json.loads(self.process.stdout.readline())

    def kill(self):
        self.process.kill()
        self.process.wait(10)

    @property
    def alive(self):
        return self.process.poll() is None


class Hypervisor:
    """Starts one process per placement. It never decides who may write."""

    def __init__(self, root):
        self.root, self.running, self.started = Path(root), {}, []
        self.disk = self.root / "disk"
        self.disk.mkdir()

    def fence_dir(self, allocation):
        return self.root / "fences" / allocation.key

    def boot(self, allocation, name, generation):
        process = subprocess.Popen(
            [sys.executable, "-P", "-s", str(MACHINE), str(self.fence_dir(allocation)), str(self.disk),
             allocation.key, name, str(generation)],
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True,
            env={"PYTHONPATH": str(RUNTIME), "PATH": os.environ.get("PATH", "")},
        )
        first = json.loads(process.stdout.readline())
        self.started.append((name, generation, "ready" in first))
        if "ready" not in first:
            process.wait(10)
            raise CapabilityUnavailable(first["refused"])
        machine = Machine(process, name, generation)
        self.running[name] = machine
        return machine

    async def ensure(self, allocation):
        return "desk-" + allocation.key[:12] + "-a"

    async def connection_at(self, allocation, machine_id, *, admission_epoch, stale_generation=None):
        machine = self.running.get(machine_id)
        if machine is not None and machine.alive and stale_generation is not None:
            if machine.generation <= stale_generation:
                machine.kill()
        if machine is None or not machine.alive:
            floor = LocalVolume(self.fence_dir(allocation), allocation.key).state()["floor"]
            machine = await asyncio.to_thread(self.boot, allocation, machine_id, floor + 1)
        return ComputerConnection(machine_id, "host-" + machine_id, machine.generation, time.time() + 60)

    async def place(self, allocation, transfer):
        return "desk-" + allocation.key[:12] + "-" + (transfer.target or transfer.transfer_id)

    def stop_all(self):
        for machine in self.running.values():
            if machine.alive:
                machine.kill()


class VolumeFencedMoves(unittest.IsolatedAsyncioTestCase):
    database = None

    async def asyncSetUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory()))
        self.db = self.root / "authority.db"
        self.hypervisor = Hypervisor(self.root)
        self.addCleanup(self.hypervisor.stop_all)
        self.provider = VolumeFencedProvider(self.hypervisor, self.root / "fences")
        self.tenant = uuid4().hex
        self.agent = PrincipalRef("verified", self.tenant, "agent", "agent")
        self.desk = ComputerTask("project", "desk", "snapshot-7", owner=self.agent)
        self.admin = self.context("admin")
        self.operator = self.context("operator")
        self.alice = self.context("alice")
        self.engine = None
        self.broker = await self.authority()

    async def authority(self, url=None):
        if self.engine is not None:
            await self.engine.dispose()
        self.engine = create_async_engine(url or self.database or "sqlite+aiosqlite:///" + str(self.db))
        broker = TaskComputerBroker(self.engine, Policy(), self.provider, None, clock=time.time)
        await broker.initialize()
        return broker

    async def asyncTearDown(self):
        await self.engine.dispose()

    def context(self, user):
        p = PrincipalRef("verified", self.tenant, user)
        return ExecutionContext(p, p, p, "room-" + user, "agent", (p,))

    async def start(self, broker):
        await broker.grant_access(
            self.admin, self.desk, self.alice.initiator, COMPUTER_OPERATE, session_id=self.alice.session_id
        )
        await broker.grant_access(
            self.admin, self.desk, self.operator.initiator, {"computer.transfer", "computer.revoke"},
            session_id=self.operator.session_id,
        )
        await broker.provision(self.alice, self.desk)
        return await broker.attach(self.alice, self.desk)

    def volume(self, lease):
        return LocalVolume(self.root / "fences" / lease.allocation, lease.allocation)

    async def test_a_live_writer_blocks_its_move_and_its_old_generation_never_returns(self):
        first = await self.start(self.broker)
        old = self.hypervisor.running[first.machine_id]
        self.assertEqual(old.ask(op="write", text="written by a"), {"note": "written by a"})

        # A second machine cannot take the volume while the first lives.
        with self.assertRaises(CapabilityUnavailable):
            self.hypervisor.boot(self.desk_allocation(first), "intruder", 99)
        with self.assertRaises(VolumeBusy):
            await self.broker.transfer(self.operator, self.desk, "move-1", target="b")
        status = await self.broker.transfer_status(self.operator, self.desk, "move-1")
        self.assertEqual((status.state, status.exclusion), ("fencing", None))
        with self.assertRaises(CapabilityUnavailable):
            await self.broker.attach(self.alice, self.desk)
        self.assertTrue(old.alive)

        # Once the process is gone the kernel lock proves it, and the move completes.
        old.kill()
        done = await self.broker.transfer(self.operator, self.desk, "move-1", target="b")
        self.assertEqual((done.state, done.exclusion.kind), ("completed", "fenced"))
        self.assertEqual(await self.broker.transfer(self.operator, self.desk, "move-1", target="b"), done)
        moved = await self.broker.attach(self.alice, self.desk)
        self.assertEqual(moved.machine_id, done.machine_id)
        self.assertGreater(moved.generation, first.generation)
        self.assertGreater(moved.epoch, done.epoch)
        new = self.hypervisor.running[moved.machine_id]
        self.assertEqual(new.ask(op="read"), {"note": "written by a"})

        # The old placement cannot write again, at its old or any later generation.
        for generation in (first.generation, moved.generation + 5):
            with self.assertRaises(CapabilityUnavailable):
                self.hypervisor.boot(self.desk_allocation(first), first.machine_id, generation)
        self.assertEqual(new.ask(op="write", text="written by b"), {"note": "written by b"})
        record = self.volume(first).state()
        self.assertEqual(
            {k: record["writer"][k] for k in ("machine", "generation", "contained", "stopped")},
            {"machine": moved.machine_id, "generation": moved.generation, "contained": True, "stopped": False},
        )
        self.assertEqual(set(record["retired"]), {first.machine_id})

    async def test_a_restored_authority_stays_closed_until_the_same_transfer_is_repeated(self):
        first = await self.start(self.broker)
        self.hypervisor.running[first.machine_id].ask(op="write", text="before the backup")
        await self.engine.dispose()
        shutil.copy(self.db, self.root / "backup.db")

        self.hypervisor.running[first.machine_id].kill()
        done = await self.broker.transfer(self.operator, self.desk, "move-1", target="b")
        moved = await self.broker.attach(self.alice, self.desk)
        self.hypervisor.running[moved.machine_id].ask(op="write", text="after the move")
        seen = self.volume(first).state()["epoch"]
        self.assertGreaterEqual(seen, done.epoch)

        # The authority database comes back from the backup taken before the move.
        await self.engine.dispose()
        shutil.copy(self.root / "backup.db", self.db)
        restored = await self.authority()
        floor = int(time.time() * 1000)
        await restored.reopen_after_restore(floor)
        with self.assertRaises(CapabilityUnavailable):
            await restored.attach(self.alice, self.desk)
        with self.assertRaises(CapabilityUnavailable):
            self.hypervisor.boot(self.desk_allocation(first), first.machine_id, first.generation + 1)
        self.assertEqual(self.hypervisor.running[moved.machine_id].ask(op="read"), {"note": "after the move"})

        # Repeating the same transfer reuses its proof and successor, above every epoch issued.
        again = await restored.transfer(self.operator, self.desk, "move-1", target="b")
        self.assertEqual((again.machine_id, again.exclusion.evidence_sha256),
                         (done.machine_id, done.exclusion.evidence_sha256))
        back = await restored.attach(self.alice, self.desk)
        self.assertEqual((back.machine_id, back.generation), (moved.machine_id, moved.generation))
        self.assertGreater(back.epoch, max(moved.epoch, seen, floor))

    async def test_a_lost_authority_cannot_admit_a_second_writer(self):
        first = await self.start(self.broker)
        writer = self.hypervisor.running[first.machine_id]
        writer.ask(op="write", text="only copy")

        # A new, empty authority provisions the same computer again.
        lost = await self.authority("sqlite+aiosqlite:///" + str(self.root / "empty.db"))
        await self.start(lost)
        self.assertEqual(writer.ask(op="read"), {"note": "only copy"})
        with self.assertRaises(VolumeBusy):
            await lost.transfer(self.operator, self.desk, "recover-1", target="c")
        with self.assertRaises(CapabilityUnavailable):
            await lost.attach(self.alice, self.desk)

        # After the live writer stops, recovery retires it and continues above every epoch it saw.
        seen = self.volume(first).state()["epoch"]
        writer.kill()
        done = await lost.transfer(self.operator, self.desk, "recover-1", target="c")
        recovered = await lost.attach(self.alice, self.desk)
        self.assertGreater(recovered.epoch, seen)
        self.assertEqual(self.hypervisor.running[recovered.machine_id].ask(op="read"), {"note": "only copy"})
        self.assertEqual(set(self.volume(first).state()["retired"]), {first.machine_id})

    async def test_revocation_seals_the_volume_for_every_later_placement(self):
        first = await self.start(self.broker)
        self.hypervisor.running[first.machine_id].kill()
        await self.broker.revoke(self.operator, self.desk)
        self.assertTrue(self.volume(first).state()["sealed"])
        for name in (first.machine_id, "desk-other"):
            with self.assertRaises(CapabilityUnavailable):
                self.hypervisor.boot(self.desk_allocation(first), name, first.generation + 1)
        lost = await self.authority("sqlite+aiosqlite:///" + str(self.root / "empty.db"))
        with self.assertRaises(CapabilityUnavailable):
            await self.start(lost)

    def desk_allocation(self, lease):
        class Allocation:
            key = lease.allocation

        return Allocation


class ResumingWriter(unittest.TestCase):
    """`resume=True` continues the recorded writer itself, and nothing else."""

    def test_only_the_same_stopped_writer_continues_at_its_generation(self):
        root = Path(self.enterContext(TemporaryDirectory()))
        volume = LocalVolume(root, "computer")
        claim = volume.claim("m-1", 3, contained=False)
        # While it holds the volume, not even itself resumes.
        with self.assertRaises(VolumeBusy):
            volume.claim("m-1", 3, contained=False, resume=True)
        claim.stop()
        # Without resume, its own generation is superseded.
        with self.assertRaises(CapabilityUnavailable):
            volume.claim("m-1", 3, contained=False)
        for machine, generation in (("m-2", 3), ("m-1", 2)):
            with self.assertRaises(CapabilityUnavailable):
                volume.claim(machine, generation, contained=False, resume=True)
        again = volume.claim("m-1", 3, contained=False, resume=True)
        self.assertEqual(volume.state()["writer"]["generation"], 3)
        again.close()

    def test_a_writer_not_proven_stopped_does_not_resume(self):
        root = Path(self.enterContext(TemporaryDirectory()))
        volume = LocalVolume(root, "computer")
        claim = volume.claim("m-1", 1, contained=False)
        claim.close()
        # Released without stop(): its processes may still write on this boot.
        with self.assertRaises(CapabilityUnavailable):
            volume.claim("m-1", 1, contained=False, resume=True)


@unittest.skipUnless(os.getenv("OPENAGENT_TEST_POSTGRES_URL"), "Requires a dedicated PostgreSQL")
class PostgresVolumeFencedMoves(VolumeFencedMoves):
    database = os.getenv("OPENAGENT_TEST_POSTGRES_URL")

    async def test_a_restored_authority_stays_closed_until_the_same_transfer_is_repeated(self):
        self.skipTest("The file-copy restore is qualified on SQLite; the storage record is the same")

    async def test_a_lost_authority_cannot_admit_a_second_writer(self):
        self.skipTest("The second empty authority is qualified on SQLite; the storage record is the same")

    async def test_revocation_seals_the_volume_for_every_later_placement(self):
        self.skipTest("The second empty authority is qualified on SQLite; the storage record is the same")


if __name__ == "__main__":
    unittest.main()
