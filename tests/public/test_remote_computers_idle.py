"""An idle computer releases its node and wakes on its next use, without a restart.

Two node processes, as in `test_remote_computers`. The controller runs with
`idle_seconds`: once no turn holds a computer and its channel had no request
for that long, the broker fences its admission and the node seals the disk
only if its capability host reports nothing running. The placement process
ends (the node holds nothing for it), the computer is `suspended`, and the
next turn starts it again from that seal at a higher generation with the same
files. A background shell the agent started keeps the computer running until
it ends by itself; a turn that holds the computer longer than one lease keeps
it, with its lease renewed.
"""

import asyncio
import json
import os
import time
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

from sqlalchemy.ext.asyncio import create_async_engine

from openagent_core import ExecutionContext, PrincipalRef, RunRequest, Runtime, RuntimeServices, RuntimeSettings
from openagent_core.capabilities import CapabilityUnavailable
from openagent_core.computer_tasks import COMPUTER_OPERATE, ComputerTask, ComputerUnavailable, TaskComputerBroker
from openagent_core.core.public_errors import classify_run_error
from openagent_core.remote_computers import IDLE_SEAL_CONTRACT, RemoteComputers, SealedVolumes
from openagent_storage_sqlite import SqliteRuntimeStore
from test_computer_ownership import Policy
from test_computer_shared_devices import Steps
from test_remote_computers import PROVIDERS, Nodes, controller_context, issue

IDLE = 2


@unittest.skipUnless(PROVIDERS, "Requires the capability host with the filesystem and shell providers")
class IdleRelease(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory())).resolve()
        controller = self.root / "controller"
        controller.mkdir(mode=0o700)
        environment = {"PATH": os.environ.get("PATH", "/usr/bin:/bin"),
                       "PYTHONPATH": os.pathsep.join(p for p in __import__("sys").path if p and Path(p).is_dir())}
        self.nodes = Nodes(self.root, environment)
        self.addCleanup(self.nodes.close)
        pki = self.root / "pki"
        pki.mkdir(mode=0o700)
        ca = issue(pki, "authority", None)
        identity = issue(pki, "controller", ca, server=True, hosts=("127.0.0.1",))
        for name in ("node-a", "node-b"):
            node = issue(pki, name, ca)
            self.nodes.tls[name] = {"ca": ca["crt_path"], "cert": node["crt_path"], "key": node["key_path"]}
            self.nodes.boot(name)
        # A short lease, so a turn longer than one lease is exercised.
        self.machines = RemoteComputers(controller, self.nodes, connect_seconds=20, lease_seconds=3, authorize_seconds=1,
                                        ssl=controller_context(ca["crt_path"], identity), idle_seconds=IDLE)
        await self.machines.start()
        self.addAsyncCleanup(self.machines.close)
        self.policy, self.steps = Policy(), Steps()
        self.engine = create_async_engine("sqlite+aiosqlite:///" + str(self.root / "control.db"))
        self.addAsyncCleanup(self.engine.dispose)
        self.broker = TaskComputerBroker(self.engine, self.policy, self.machines, self.machines,
                                         reviewed_servers=("filesystem", "shell"), running_recheck_seconds=0.2)
        self.machines.bind(self.broker)
        await self.broker.initialize()
        self.runtime = Runtime(RuntimeSettings("agent"),
                               RuntimeServices(SqliteRuntimeStore(self.root / "runs.db"), self.steps, self.policy))
        await self.runtime.start()
        self.addAsyncCleanup(self.runtime.close)
        self.tenant = uuid4().hex
        self.desk = ComputerTask("project", "desk", "sealed-base", owner=PrincipalRef("host", self.tenant, "agent", "agent"))
        self.admin, self.alice = self.context("admin"), self.context("alice")
        await self.broker.grant_access(self.admin, self.desk, self.alice.initiator, COMPUTER_OPERATE, session_id=self.alice.session_id)

    def context(self, user):
        p = PrincipalRef("host", self.tenant, user)
        return ExecutionContext(p, p, p, "room-" + user, "agent", (p,))

    async def turn(self, steps, *, during=None):
        """One run through the runtime, as a person's message starts it."""
        await self.broker.provision(self.alice, self.desk)
        lease = await self.broker.attach(self.alice, self.desk)
        async with self.broker.tools(self.runtime.capabilities, self.alice, lease) as bound:
            record = await self.runtime.submit(RunRequest(uuid4().hex, bound.session_id, uuid4().hex, json.dumps(steps)), bound)
            if during is not None:
                await during()
            done = await asyncio.wait_for(self.runtime.wait(record.run_id, bound), 90)
            self.assertEqual(done.status, "success", done)
            return lease, done.output

    async def state(self, key):
        async with self.engine.connect() as con:
            from openagent_core.computer_tasks import tasks

            return dict((await con.execute(tasks.select().where(tasks.c.allocation == key))).mappings().one())

    async def until(self, predicate, seconds=30):
        deadline = time.monotonic() + seconds
        while time.monotonic() < deadline:
            if await predicate():
                return True
            await asyncio.sleep(0.2)
        return False

    @staticmethod
    def text(result):
        return result["content"][0]["text"]

    def sealed(self, machine):
        return [row for row in self.nodes.outcomes("node-a") + self.nodes.outcomes("node-b")
                if row["machine"] == machine and row.get("outcome") == "sealed"]

    async def test_idle_computer_releases_its_node_and_wakes_with_the_same_files(self):
        first, outputs = await self.turn([
            ["write_file", {"path": "report.txt", "content": "quarterly figures"}],
            # Work the agent keeps running on purpose: it ends by itself.
            ["shell_exec", {"command": "sleep 5; printf finished > background.txt", "run_in_background": True}],
        ])
        self.assertFalse(any(output.get("isError") for output in outputs), outputs)
        key = first.allocation
        self.assertTrue(self.machines._machines[first.machine_id].idle_seal)

        # Idle long enough, but the background shell runs: the computer is busy and keeps serving.
        self.assertTrue(await self.until(lambda: self._released("busy"), 15), self.machines.releases)
        self.assertEqual((await self.state(key))["state"], "online")
        self.assertEqual(self.sealed(first.machine_id), [])

        # The shell ends by itself; then the computer is sealed, its placement ends, nothing is reserved.
        async def suspended():
            return (await self.state(key))["state"] == "suspended"

        self.assertTrue(await self.until(suspended, 30), self.machines.releases)
        self.assertEqual(len(self.sealed(first.machine_id)), 1)
        record = self.machines.volumes.state(key)
        self.assertIsNone(record["writer"])
        self.assertNotIn(first.machine_id, record["retired"])
        self.assertTrue(record["archives"][record["latest"]].get("suspended"))
        self.assertNotIn(first.machine_id, self.machines._machines)

        # The next message wakes it: same computer and files, a higher generation, the work it kept finished.
        woken, outputs = await self.turn([
            ["read_text_file", {"path": "report.txt"}],
            ["read_text_file", {"path": "background.txt"}],
        ])
        self.assertEqual([self.text(output) for output in outputs], ["quarterly figures", "finished"])
        self.assertEqual((woken.allocation, woken.machine_id), (key, first.machine_id))
        self.assertGreater(woken.generation, first.generation)
        self.assertGreater(woken.epoch, first.epoch)
        self.assertEqual((await self.state(key))["state"], "online")
        restarted = [row for row in self.nodes.log if row["order"]["machine_id"] == first.machine_id]
        self.assertEqual(len(restarted), 2)
        self.assertFalse(restarted[1]["order"].get("resume"))
        self.assertEqual(restarted[1]["order"]["restore_sha256"], record["latest"])

    async def test_a_turn_longer_than_its_lease_keeps_the_computer(self):
        async def hold():
            await asyncio.wait_for(self.steps.paused.wait(), 30)
            # Longer than the lease and the idle threshold together.
            await asyncio.sleep(3 + IDLE + 2)
            self.steps.paused.clear()
            self.steps.resume.set()

        lease, outputs = await self.turn([
            ["write_file", {"path": "draft.txt", "content": "one"}],
            ["wait", {}],
            ["read_text_file", {"path": "draft.txt"}],
        ], during=hold)
        self.assertEqual(self.text(outputs[-1]), "one")
        self.assertEqual([row for row in self.machines.releases if row["machine"] == lease.machine_id and row["outcome"] == "suspended"], [])
        self.assertEqual(self.sealed(lease.machine_id), [])
        # A message after the lease expired, before the idle release: the live placement is renewed, not restarted.
        self.machines.idle_seconds = 3600
        await asyncio.sleep(3.5)
        again, outputs = await self.turn([["read_text_file", {"path": "draft.txt"}]])
        self.assertEqual(self.text(outputs[0]), "one")
        self.assertEqual((again.machine_id, again.generation), (lease.machine_id, lease.generation))
        self.assertGreater(again.epoch, lease.epoch)

    async def test_a_turn_that_starts_during_the_release_waits_and_its_effect_runs_once(self):
        first, _ = await self.turn([["write_file", {"path": "report.txt", "content": "kept"}]])
        entered, gate = asyncio.Event(), asyncio.Event()
        original = self.machines.suspend_at

        async def held(allocation, epoch):
            # The barrier: the admission is fenced, the node not yet asked.
            entered.set()
            await gate.wait()
            return await original(allocation, epoch)

        self.machines.suspend_at = held
        await asyncio.wait_for(entered.wait(), 30)
        turn = asyncio.create_task(self.turn([["shell_exec", {"command": "printf x >> effects.txt"}],
                                              ["read_text_file", {"path": "effects.txt"}],
                                              ["read_text_file", {"path": "report.txt"}]]))
        await asyncio.sleep(1)
        self.assertFalse(turn.done(), "the message ran while the computer was being sealed")
        gate.set()
        lease, outputs = await asyncio.wait_for(turn, 90)
        self.assertEqual([self.text(output) for output in outputs[1:]], ["x", "kept"])
        self.assertGreater(lease.generation, first.generation)
        self.assertIn("suspended", [row["outcome"] for row in self.machines.releases])

    async def test_a_disk_larger_than_the_archive_limit_is_parked_on_its_node(self):
        first, outputs = await self.turn([["shell_exec", {"command": "head -c 25300000 /dev/urandom > big.bin && printf ok"}],
                                          ["write_file", {"path": "report.txt", "content": "large"}]])
        self.assertFalse(any(output.get("isError") for output in outputs), outputs)

        async def parked():
            return any(row["outcome"] == "parked" for row in self.machines.releases)

        self.assertTrue(await self.until(parked, 40), list(self.machines.releases))
        self.assertEqual((await self.state(first.allocation))["state"], "suspended")
        record = self.machines.volumes.state(first.allocation)
        # Nothing was carried: its writer stays, its data only on that node.
        self.assertEqual(record["writer"], {"machine": first.machine_id, "generation": first.generation})
        self.assertIsNone(record["latest"])
        report = self.machines.volumes.verify(first.allocation)
        self.assertEqual((report["state"], report["recoverable"], report["writesSinceSealOnNode"]), ("no_seal", False, True))
        self.assertNotIn(first.machine_id, self.machines._machines)
        again, outputs = await self.turn([["read_text_file", {"path": "report.txt"}],
                                          ["shell_exec", {"command": "wc -c < big.bin"}]])
        self.assertEqual(self.text(outputs[0]), "large")
        self.assertIn("25300000", self.text(outputs[1]))
        # Resumed exclusively on its own disk, at the same generation.
        self.assertEqual((again.machine_id, again.generation), (first.machine_id, first.generation))

    async def test_a_parked_disk_over_the_archive_limit_is_evacuated_to_another_node_and_resumes_a_cut_transfer(self):
        import tracemalloc

        from openagent_core.remote_computers import STREAM_CHUNK

        operator = self.context("operator")
        await self.broker.grant_access(self.admin, self.desk, operator.initiator, {"computer.transfer"}, session_id=operator.session_id)
        first, outputs = await self.turn([
            ["shell_exec", {"command": "head -c 25300000 /dev/urandom > big.bin && shasum -a 256 big.bin | cut -c1-64 > before.sha"}],
            ["write_file", {"path": "report.txt", "content": "evacuated"}]])
        self.assertFalse(any(output.get("isError") for output in outputs), outputs)

        async def parked():
            return any(row["outcome"] == "parked" for row in self.machines.releases)

        self.assertTrue(await self.until(parked, 40), list(self.machines.releases))
        store = self.machines.volumes.archives
        original, pieces = store.append_archive, {"n": 0}

        def cut(*args):
            pieces["n"] += 1
            if pieces["n"] == 3:
                raise ValueError("the controller stopped receiving")
            return original(*args)

        store.append_archive = cut
        with self.assertRaises(Exception):
            await self.broker.transfer(operator, self.desk, "evacuate-a", target="node-b")
        cut_at = self.machines.transfers[-1]
        received = store.archive_partial(first.allocation, cut_at["sha256"])
        self.assertEqual(received, 2 * STREAM_CHUNK)
        self.assertFalse(store.has_archive(first.allocation, cut_at["sha256"]))
        # Nothing moved: the computer is still its node's, its disk unchanged.
        self.assertEqual(self.machines.volumes.state(first.allocation)["writer"]["machine"], first.machine_id)
        store.append_archive = original
        tracemalloc.start()
        try:
            done = await self.broker.transfer(operator, self.desk, "evacuate-a", target="node-b")
            peak = tracemalloc.get_traced_memory()[1]
        finally:
            tracemalloc.stop()
        self.assertEqual(done.state, "completed")
        resumed = self.machines.transfers[-1]
        self.assertEqual((resumed["sha256"], resumed["resumedAt"]), (cut_at["sha256"], received))
        self.assertGreater(resumed["bytes"], 25300000)
        self.assertLess(peak, 16 * STREAM_CHUNK, "the archive was held in memory")
        self.assertLess(peak, resumed["bytes"] // 2)
        record = self.machines.volumes.state(first.allocation)
        self.assertEqual(record["latest"], cut_at["sha256"])
        self.assertIn(first.machine_id, record["retired"])
        moved, outputs = await self.turn([
            ["read_text_file", {"path": "report.txt"}],
            ["shell_exec", {"command": "test \"$(shasum -a 256 big.bin | cut -c1-64)\" = \"$(cat before.sha)\" && printf same"}],
            ["write_file", {"path": "after.txt", "content": "written on B"}]])
        self.assertEqual(self.text(outputs[0]), "evacuated")
        self.assertIn("same", self.text(outputs[1]))
        self.assertFalse(outputs[2].get("isError"))
        self.assertEqual(self.nodes.log[-1]["node"], "node-b")
        self.assertNotEqual(moved.machine_id, first.machine_id)
        self.assertEqual(self.machines.volumes.verify(first.allocation)["state"], "verified")

    async def test_the_host_evacuates_a_parked_disk_without_a_turn(self):
        first, outputs = await self.turn([
            ["shell_exec", {"command": "head -c 25300000 /dev/urandom > big.bin && shasum -a 256 big.bin | cut -c1-64 > before.sha"}],
            ["write_file", {"path": "report.txt", "content": "carried"}]])
        self.assertFalse(any(output.get("isError") for output in outputs), outputs)
        self.assertTrue(await self.until(lambda: self._released("parked"), 40), list(self.machines.releases))
        # The host lists what is suspended and where; nothing in use is evacuated.
        listed = await self.broker.suspended()
        self.assertIn({"key": first.allocation, "machine": first.machine_id, "generation": first.generation}, listed)
        self.assertIsNone(await self.broker.evacuate("0" * 64, "evacuate-none"))
        done = await self.broker.evacuate(first.allocation, "evacuate-host", target="node-b")
        self.assertEqual(done.state, "completed")
        self.assertNotIn(first.allocation, [item["key"] for item in await self.broker.suspended()])
        self.assertEqual((await self.state(first.allocation))["state"], "offline")
        record = self.machines.volumes.state(first.allocation)
        self.assertIsNotNone(record["latest"])
        self.assertIn(first.machine_id, record["retired"])
        self.assertEqual(self.machines.volumes.verify(first.allocation)["state"], "verified")
        # The same ID again answers with the same completed transfer.
        self.assertEqual((await self.broker.evacuate(first.allocation, "evacuate-host", target="node-b")).machine_id, done.machine_id)
        # The next turn starts it on the other node with the same bytes.
        moved, outputs = await self.turn([
            ["read_text_file", {"path": "report.txt"}],
            ["shell_exec", {"command": "test \"$(shasum -a 256 big.bin | cut -c1-64)\" = \"$(cat before.sha)\" && printf same"}]])
        self.assertEqual(self.text(outputs[0]), "carried")
        self.assertIn("same", self.text(outputs[1]))
        self.assertEqual(self.nodes.log[-1]["node"], "node-b")
        self.assertNotEqual(moved.machine_id, first.machine_id)

    async def test_an_evacuation_cut_before_its_commit_resumes_under_the_same_id(self):
        from openagent_core.remote_computers import STREAM_CHUNK

        first, outputs = await self.turn([["shell_exec", {"command": "head -c 25300000 /dev/urandom > big.bin && printf ok"}]])
        self.assertFalse(any(output.get("isError") for output in outputs), outputs)
        self.assertTrue(await self.until(lambda: self._released("parked"), 40), list(self.machines.releases))
        store = self.machines.volumes.archives
        original, pieces = store.append_archive, {"n": 0}

        def cut(*args):
            pieces["n"] += 1
            if pieces["n"] == 3:
                raise ValueError("the controller stopped receiving")
            return original(*args)

        store.append_archive = cut
        with self.assertRaises(Exception):
            await self.broker.evacuate(first.allocation, "evacuate-cut")
        cut_at = self.machines.transfers[-1]
        self.assertEqual(store.archive_partial(first.allocation, cut_at["sha256"]), 2 * STREAM_CHUNK)
        # Not carried: its disk is still its node's only, nothing canonical in the store.
        record = self.machines.volumes.state(first.allocation)
        self.assertEqual(record["writer"]["machine"], first.machine_id)
        self.assertIsNone(record["latest"])
        store.append_archive = original
        done = await self.broker.evacuate(first.allocation, "evacuate-cut")
        self.assertEqual(done.state, "completed")
        resumed = self.machines.transfers[-1]
        self.assertEqual((resumed["sha256"], resumed["resumedAt"]), (cut_at["sha256"], 2 * STREAM_CHUNK))
        self.assertEqual(self.machines.volumes.verify(first.allocation)["state"], "verified")

    async def _released(self, outcome):
        return any(row["outcome"] == outcome for row in self.machines.releases)


@unittest.skipUnless(PROVIDERS, "Requires the capability host with the filesystem and shell providers")
class HostActivity(unittest.IsolatedAsyncioTestCase):
    async def test_activity_counts_calls_and_kept_work_and_unknown_as_busy(self):
        from openagent_capability_host import CapabilityHost, HostPaths
        from openagent_shell.server import ShellServer

        root = Path(self.enterContext(TemporaryDirectory())).resolve()
        shell = ShellServer(root, environment={"PATH": os.environ.get("PATH", "/usr/bin:/bin"), "HOME": str(root)})
        host = CapabilityHost(cwd=root, paths=HostPaths(root / "state"), servers=(shell,))
        await host.set_consent(True)
        self.addAsyncCleanup(host.close)
        self.assertEqual(await host.activity(), {"busy": False, "active_calls": 0, "kept": []})
        result = await host.call("shell", "shell_exec", {"command": "sleep 2", "run_in_background": True},
                                 principal="alice", call_id="c1")
        self.assertFalse(result.is_error, result)
        activity = await host.activity()
        self.assertEqual((activity["busy"], activity["kept"]), (True, [{"server": "shell", "kind": "background_shell", "count": 1}]))
        deadline = time.monotonic() + 10
        while (await host.activity())["busy"] and time.monotonic() < deadline:
            await asyncio.sleep(0.1)
        self.assertFalse((await host.activity())["busy"])

        async def broken():
            raise RuntimeError("no report")

        shell.activity = broken
        self.assertEqual((await host.activity())["kept"], [{"server": "shell", "kind": "unknown", "count": 1}])


class PublicCode(unittest.TestCase):
    def test_an_unreachable_computer_is_not_a_model_provider_failure(self):
        try:
            try:
                raise TimeoutError("connect")
            except TimeoutError as cause:
                raise CapabilityUnavailable("The placement's node did not connect in time") from cause
        except CapabilityUnavailable as plain:
            # Unwrapped, the timeout underneath still reads as the provider's.
            self.assertEqual(classify_run_error(plain).code, "timeout")
            wrapped = ComputerUnavailable(str(plain))
            wrapped.__cause__ = plain
        classified = classify_run_error(wrapped)
        self.assertEqual(classified.code, "computer_unavailable")
        self.assertTrue(classified.retryable)
        self.assertNotIn("provider", classified.public_message)

    def test_a_run_whose_host_policy_has_no_computer_fails_as_computer_unavailable(self):
        from openagent_core.computer_tasks import _RunComputer

        async def select(request, context):
            raise CapabilityUnavailable("No machine serves this workspace now")

        async def bind():
            async with _RunComputer(None, None, select).bind(None, None):
                pass

        with self.assertRaises(ComputerUnavailable) as caught:
            asyncio.run(bind())
        self.assertEqual(classify_run_error(caught.exception).code, "computer_unavailable")

    def test_an_order_the_host_cannot_deliver_makes_the_computer_unavailable(self):
        class Refusing:
            async def start(self, order):
                raise OSError("HTTP Error 409: no machine may take this order")

            async def stop(self, allocation, machine_id):
                pass

        async def scenario():
            root = Path(self.enterContext(TemporaryDirectory())).resolve()
            home = root / "controller"
            home.mkdir(mode=0o700)
            machines = RemoteComputers(home, Refusing(), plaintext=True, connect_seconds=1)
            await machines.start()
            try:
                from types import SimpleNamespace

                with self.assertRaises(CapabilityUnavailable) as caught:
                    await machines._open(SimpleNamespace(key="k"), "remote-k-a", None)
                self.assertIsInstance(caught.exception.__cause__, OSError)
            finally:
                await machines.close()

        asyncio.run(scenario())

    def test_volume_suspension_keeps_the_placement_and_a_move_retires_it(self):
        import hashlib

        from openagent_core.computer_tasks import ComputerTransfer

        root = Path(self.enterContext(TemporaryDirectory())).resolve()
        volumes = SealedVolumes(root)
        self.assertIsNone(volumes.begin("k", "m", 1))
        data = b"archive"
        sha = hashlib.sha256(data).hexdigest()
        volumes.suspend("k", "m", 1, data, sha)
        record = volumes.state("k")
        self.assertEqual((record["writer"], record["retired"], record["floor"], record["latest"]), (None, [], 1, sha))
        # The same placement starts again above the floor, from that archive; never at the old generation.
        with self.assertRaises(CapabilityUnavailable):
            volumes.begin("k", "m", 1)
        self.assertEqual(volumes.begin("k", "m", 2), sha)
        volumes.suspend("k", "m", 2, data, sha)
        transfer = ComputerTransfer("k", "t1", "fencing", 3, "m", None, 2)
        proof = volumes.proof("k", transfer)
        self.assertEqual((proof.kind, proof.evidence_sha256), ("stopped", sha))
        self.assertIn("m", volumes.state("k")["retired"])
        self.assertEqual(IDLE_SEAL_CONTRACT, 1)


class Recoverability(unittest.TestCase):
    """What the controller's store alone can recover, and how the answer degrades."""

    def test_verify_reads_the_archive_from_the_store_and_degrades_when_it_is_damaged_or_gone(self):
        import hashlib
        import io as _io
        import tarfile as _tar

        from openagent_core.remote_computers import RECOVERABILITY_CONTRACT, archive_directory

        root = Path(self.enterContext(TemporaryDirectory())).resolve()
        volumes = SealedVolumes(root / "store")
        self.assertEqual(volumes.verify("k")["state"], "no_seal")
        volumes.begin("k", "m", 1)
        unsealed = volumes.verify("k")
        self.assertEqual((unsealed["state"], unsealed["recoverable"], unsealed["writesSinceSealOnNode"]), ("no_seal", False, True))
        disk = root / "disk"
        disk.mkdir()
        (disk / "report.txt").write_text("confirmed")
        data = archive_directory(disk)
        sha = hashlib.sha256(data).hexdigest()
        volumes.suspend("k", "m", 1, data, sha)
        report = volumes.verify("k")
        self.assertEqual((report["contract"], report["state"], report["recoverable"], report["latest"], report["generation"], report["suspended"]),
                         (RECOVERABILITY_CONTRACT, "verified", True, sha, 1, True))
        self.assertGreaterEqual(report["entries"], 1)
        # A new writer: the seal is still verified, newer writes exist only on its node.
        volumes.begin("k", "m", 2)
        live = volumes.verify("k")
        self.assertEqual((live["state"], live["recoverable"], live["writesSinceSealOnNode"]), ("verified", False, True))
        stored = next(path for path in (root / "store").rglob("*") if path.is_file() and sha in path.name)
        original = stored.read_bytes()
        # Damaged in the store: corrupt, not recoverable, never an empty computer.
        stored.write_bytes(original[:-1] + bytes([original[-1] ^ 1]))
        self.assertEqual(volumes.verify("k")["state"], "corrupt")
        stored.unlink()
        gone = volumes.verify("k")
        self.assertEqual((gone["state"], gone["recoverable"]), ("missing", False))
        stored.write_bytes(original)
        self.assertEqual(volumes.verify("k")["state"], "verified")
        # A damaged archive refuses the next placement and leaves no writer behind.
        fresh = SealedVolumes(root / "fresh")
        fresh.begin("f", "m", 1)
        fresh.suspend("f", "m", 1, data, sha)
        kept = next(path for path in (root / "fresh").rglob("*") if path.is_file() and sha in path.name)
        kept.write_bytes(original[:-1] + bytes([original[-1] ^ 1]))
        with self.assertRaises(CapabilityUnavailable):
            fresh.begin("f", "m", 2)
        self.assertIsNone(fresh.state("f")["writer"])
        kept.write_bytes(original)
        self.assertEqual(fresh.begin("f", "m", 2), sha)
        # Intact bytes that are not an archive.
        other = SealedVolumes(root / "other")
        other.begin("j", "m", 1)
        junk = b"not an archive"
        other.suspend("j", "m", 1, junk, hashlib.sha256(junk).hexdigest())
        self.assertEqual(other.verify("j")["state"], "unreadable")


class BoundedArchive(unittest.TestCase):
    def test_a_disk_just_over_the_limit_is_refused_before_it_is_read(self):
        import tracemalloc

        from openagent_core.remote_computers import MAX_ARCHIVE, ArchiveTooLarge, archive_directory

        root = Path(self.enterContext(TemporaryDirectory())).resolve()
        with (root / "big.bin").open("wb") as stream:
            for _ in range(MAX_ARCHIVE // (1 << 20) + 1):
                stream.write(os.urandom(1 << 20))
        tracemalloc.start()
        try:
            with self.assertRaises(ArchiveTooLarge):
                archive_directory(root)
            peak = tracemalloc.get_traced_memory()[1]
        finally:
            tracemalloc.stop()
        self.assertLess(peak, 1 << 20, "the archive was read into memory")


class StagedRestore(unittest.IsolatedAsyncioTestCase):
    """A streamed restore lands in a private staging directory, checked, or nowhere."""

    async def test_announced_size_completeness_and_interruption_leave_no_disk(self):
        import base64
        import hashlib
        import shutil

        from openagent_core.remote_computers import _receive_streamed_restore, archive_directory_to

        root = Path(self.enterContext(TemporaryDirectory())).resolve()
        source = root / "source"
        source.mkdir()
        (source / "report.txt").write_text("restored")
        sha, size = archive_directory_to(source, root / "archive.tar")
        data = (root / "archive.tar").read_bytes()

        def feed(pieces, end=True):
            reader = asyncio.StreamReader()
            for piece in pieces:
                reader.feed_data((json.dumps({"type": "restore_chunk", "data": base64.b64encode(piece).decode()}) + "\n").encode())
            if end:
                reader.feed_data(b'{"type": "restore_end"}\n')
            reader.feed_eof()
            return reader

        for name, reader, announced, code in [
            ("oversized", feed([data, b"x"]), size, "restore_oversized"),
            ("incomplete", feed([data[:-10]]), size, "restore_incomplete"),
            ("interrupted", feed([data[:100]], end=False), size, "restore_interrupted"),
        ]:
            staged = root / ("staging-" + name)
            staged.mkdir()
            self.assertEqual(await _receive_streamed_restore(reader, announced, sha, staged), code, name)
            self.assertFalse((staged / "disk").exists(), name)
            shutil.rmtree(staged)
        staged = root / "staging-ok"
        staged.mkdir()
        self.assertIsNone(await _receive_streamed_restore(feed([data[:4096], data[4096:]]), size, sha, staged))
        self.assertEqual((staged / "disk" / "report.txt").read_text(), "restored")
        # A damaged archive of the announced size is refused by its digest.
        staged = root / "staging-damaged"
        staged.mkdir()
        damaged = bytearray(data)
        damaged[len(damaged) // 2] ^= 1
        with self.assertRaises(ValueError):
            await _receive_streamed_restore(feed([bytes(damaged)]), size, sha, staged)
        self.assertFalse((staged / "disk" / "report.txt").exists())
        self.assertEqual(hashlib.sha256(data).hexdigest(), sha)

    def test_many_small_files_restore_in_bounded_memory(self):
        import tracemalloc

        from openagent_core.remote_computers import archive_directory_to, restore_archive_file

        root = Path(self.enterContext(TemporaryDirectory())).resolve()
        source = root / "source"
        for index in range(20000):
            folder = source / f"d{index % 100}"
            folder.mkdir(parents=True, exist_ok=True)
            (folder / f"f{index}.txt").write_text(str(index))
        sha, _ = archive_directory_to(source, root / "archive.tar")
        tracemalloc.start()
        try:
            restore_archive_file(root / "archive.tar", sha, root / "restored")
            peak = tracemalloc.get_traced_memory()[1]
        finally:
            tracemalloc.stop()
        self.assertEqual((root / "restored" / "d7" / "f19907.txt").read_text(), "19907")
        # The entries are never held as one list (20,000 TarInfo objects).
        self.assertLess(peak, 8 << 20, peak)
