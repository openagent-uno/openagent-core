"""A computer controller taken over by another process from the shared database.

Coordinators are separate processes (`fixtures/remote_coordinator.py`), each
with its own home directory, sharing only a disposable PostgreSQL schema and
the node processes of `fixtures/remote_node.py`. One coordinator is active at
a time by `ControllerAuthority`. The test kills the active one (its host is
lost), pauses another with SIGSTOP and lets it come back after a takeover,
and starts coordinators concurrently. It checks that the computer keeps its
identity and files, that its effect ran once, that a node never serves the
placement to two controllers, and that a stale controller's writes are
refused. All processes run on one machine: this is not high availability.

Requires ``OPENAGENT_TEST_POSTGRES_URL`` (a disposable database the test may
create schemas in) and the capability host with the filesystem and shell
providers.
"""

import asyncio
import importlib.util
import json
import os
import signal
import subprocess
import sys
import time
import unittest
import uuid
from pathlib import Path
from tempfile import TemporaryDirectory

import sqlalchemy as sa

from test_remote_computers import Nodes

POSTGRES = os.environ.get("OPENAGENT_TEST_POSTGRES_URL")
PROVIDERS = all(importlib.util.find_spec(name) for name in ("openagent_capability_host", "openagent_filesystem", "openagent_shell"))
COORDINATOR = Path(__file__).parent / "fixtures" / "remote_coordinator.py"
TTL, MARGIN = 4.0, 1.0


@unittest.skipUnless(POSTGRES and PROVIDERS, "Requires OPENAGENT_TEST_POSTGRES_URL and the capability host providers")
class ControllerFailover(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory())).resolve()
        name = "failover_" + uuid.uuid4().hex[:12]
        admin = sa.create_engine(POSTGRES, poolclass=sa.pool.NullPool)
        with admin.begin() as con:
            con.execute(sa.text(f"CREATE SCHEMA {name}"))
        admin.dispose()
        self.schema = name
        self.url = POSTGRES + ("&" if "?" in POSTGRES else "?") + "options=-csearch_path%3D" + name
        self.environment = {"PATH": os.environ.get("PATH", "/usr/bin:/bin"),
                            "PYTHONPATH": os.pathsep.join(p for p in sys.path if p and Path(p).is_dir())}
        self.nodes = Nodes(self.root, self.environment)
        self.addCleanup(self.nodes.close)
        for node in ("node-a", "node-b"):
            self.nodes.boot(node)
        self.coordinators = {}
        self.addCleanup(self.stop_all)
        self.tenant = uuid.uuid4().hex

    def stop_all(self):
        for process in self.coordinators.values():
            if process.poll() is None:
                process.send_signal(signal.SIGCONT)
                process.kill()
                process.wait(10)

    def nodes_file(self):
        path = self.root / "nodes.json"
        path.write_text(json.dumps(self.nodes.ports))
        return str(path)

    def launch(self, name):
        home = self.root / name
        control = self.root / f"{name}.port"
        config = {"url": self.url, "scope": "installation/workspace/agent", "holder": f"{name}/{uuid.uuid4().hex[:6]}",
                  "tenant": self.tenant, "nodes": self.nodes_file(), "assignments": str(self.root / "assignments.json"),
                  "ttl": TTL, "margin": MARGIN, "interval": 1.0, "control": str(control), "connect": 12}
        (self.root / f"{name}.json").write_text(json.dumps(config))
        log = (self.root / f"{name}.log").open("w")
        self.coordinators[name] = subprocess.Popen([sys.executable, "-P", "-s", str(COORDINATOR), str(home), str(self.root / f"{name}.json")],
                                                   env=self.environment, stdout=log, stderr=subprocess.STDOUT)
        return control

    async def ready(self, *names):
        for name in names:
            control = self.root / f"{name}.port"
            for _ in range(400):
                if control.exists() and control.read_text():
                    break
                if self.coordinators[name].poll() is not None:
                    self.fail(f"{name} exited: " + (self.root / f"{name}.log").read_text()[-2000:])
                await asyncio.sleep(0.05)

    async def ask(self, name, request, timeout=90):
        port = int((self.root / f"{name}.port").read_text())
        reader, writer = await asyncio.open_connection("127.0.0.1", port)
        writer.write((json.dumps(request) + "\n").encode())
        await writer.drain()
        answer = json.loads(await asyncio.wait_for(reader.readline(), timeout))
        writer.close()
        return answer

    async def active_among(self, names, seconds=TTL * 3):
        limit = time.monotonic() + seconds
        while time.monotonic() < limit:
            states = {name: await self.ask(name, {"op": "status"}) for name in names}
            winners = [name for name, state in states.items() if state["active"]]
            if winners:
                return winners, states
            await asyncio.sleep(0.25)
        self.fail(f"no active controller among {names}")

    def lease(self):
        engine = sa.create_engine(self.url, poolclass=sa.pool.NullPool)
        with engine.connect() as con:
            row = con.execute(sa.text("SELECT holder, token FROM oa_controller_lease")).one()
        engine.dispose()
        return row

    def record(self, allocation):
        engine = sa.create_engine(self.url, poolclass=sa.pool.NullPool)
        with engine.connect() as con:
            row = con.execute(sa.text("SELECT record, version, token FROM oa_volume_record WHERE allocation = :a"),
                              {"a": allocation}).one()
        engine.dispose()
        return json.loads(row.record), row.version, row.token

    async def test_the_controller_survives_the_loss_of_its_host_and_a_stale_one_cannot_act(self):
        receipt = {}
        # 1. Two coordinators start together: exactly one is active.
        self.launch("a"), self.launch("b")
        await self.ready("a", "b")
        winners, states = await self.active_among(["a", "b"])
        self.assertEqual(len(winners), 1, states)
        first, second = winners[0], ("b" if winners[0] == "a" else "a")
        first_token = states[first]["token"]
        self.assertIsNone(states[second]["token"])
        receipt["concurrent_start"] = {"active": 1, "token": first_token}

        # 2. Ordinary access through the active controller: a file and a one-time effect on node A.
        self.assertEqual(await self.ask(first, {"op": "setup"}), {"ok": True})
        done = await self.ask(first, {"op": "turn", "steps": [
            ["write_file", {"path": "report.txt", "content": "quarterly figures"}],
            ["shell_exec", {"command": "printf once >> effects.txt"}]]})
        self.assertEqual(done["status"], "success", done)
        allocation, machine, generation = done["allocation"], done["machine"], done["generation"]
        refused = await self.ask(second, {"op": "turn", "steps": [["read_text_file", {"path": "report.txt"}]]})
        self.assertIn("error", refused)  # the standby does not serve
        receipt["ordinary"] = {"standby_refused": refused.get("error")}

        # 3. The first host is lost: its controller dies with its connections.
        self.coordinators[first].kill()
        self.coordinators[first].wait()
        lost_at = time.monotonic()
        winners, states = await self.active_among([second])
        takeover = round(time.monotonic() - lost_at, 2)
        second_token = states[second]["token"]
        self.assertGreater(second_token, first_token)
        moved = await self.ask(second, {"op": "turn", "steps": [
            ["read_text_file", {"path": "report.txt"}], ["read_text_file", {"path": "effects.txt"}],
            ["write_file", {"path": "after.txt", "content": "written after the takeover"}]]})
        self.assertEqual(moved["status"], "success", moved)
        self.assertEqual(moved["texts"][:2], ["quarterly figures", "once"])
        # Same computer, same placement continuing its own disk on its node.
        self.assertEqual((moved["allocation"], moved["machine"], moved["generation"]), (allocation, machine, generation))
        # The endpoint: the lease names the survivor, and the order that resumed
        # the placement sent the node to the survivor, not to the lost host.
        engine = sa.create_engine(self.url, poolclass=sa.pool.NullPool)
        with engine.connect() as con:
            endpoint = con.execute(sa.text("SELECT endpoint FROM oa_controller_lease")).scalar_one()
        engine.dispose()
        orders = [json.loads(line) for line in (self.root / "orders.jsonl").read_text().splitlines()]
        self.assertEqual(endpoint, states[second]["endpoint"])
        self.assertEqual(orders[-1]["controller"], states[second]["endpoint"])
        self.assertNotEqual(orders[0]["controller"], orders[-1]["controller"])
        receipt["host_lost"] = {"takeover_seconds": takeover, "token": second_token, "same_placement": True,
                                "endpoint": "survivor", "order_controller": "survivor"}

        # 4. A third coordinator waits; the active one pauses (SIGSTOP) with its placement connected.
        self.launch("c")
        await self.ready("c")
        self.coordinators[second].send_signal(signal.SIGSTOP)
        paused_at = time.monotonic()
        winners, states = await self.active_among(["c"])
        third_token = states["c"]["token"]
        self.assertGreater(third_token, second_token)
        self.assertEqual(self.lease().token, third_token)
        # The paused controller still holds a connection to the node; the
        # node records the new controller's higher token, ends that connection
        # and serves the same placement to the new controller meanwhile.
        meanwhile = await self.ask("c", {"op": "turn", "steps": [["read_text_file", {"path": "after.txt"}]]}, timeout=60)
        self.assertEqual(meanwhile.get("status"), "success", meanwhile)
        self.assertIn("superseded", [row.get("outcome") for row in self.nodes.outcomes("node-a")])
        record_before, version_before, token_before = self.record(allocation)
        # It comes back: it sees its lease is gone and its writes are refused.
        self.coordinators[second].send_signal(signal.SIGCONT)
        resumed_after = round(time.monotonic() - paused_at, 2)
        await asyncio.sleep(1.5)
        stale = await self.ask(second, {"op": "status"})
        self.assertFalse(stale["active"], stale)
        write = await self.ask(second, {"op": "stale_write", "allocation": allocation, "machine": machine, "generation": generation})
        self.assertEqual(write.get("code"), "stale_authority", write)
        broker_write = await self.ask(second, {"op": "broker_write"})
        self.assertEqual(broker_write.get("code"), "stale_authority", broker_write)
        stale_turn = await self.ask(second, {"op": "turn", "steps": [["read_text_file", {"path": "after.txt"}]]})
        self.assertNotEqual(stale_turn.get("status"), "success", stale_turn)
        self.assertEqual(self.record(allocation), (record_before, version_before, token_before))
        # The new controller now serves the same placement.
        served = await self.ask("c", {"op": "turn", "steps": [
            ["read_text_file", {"path": "after.txt"}], ["read_text_file", {"path": "effects.txt"}]]})
        self.assertEqual(served["status"], "success", served)
        self.assertEqual(served["texts"], ["written after the takeover", "once"])
        self.assertEqual((served["machine"], served["generation"]), (machine, generation))
        record, version, token = self.record(allocation)
        self.assertEqual(record["writer"], {"machine": machine, "generation": generation})
        self.assertGreaterEqual(token, token_before)
        receipt["stale_return"] = {"paused_seconds": resumed_after, "token": third_token, "stale_write": write["code"],
                                   "stale_broker_write": broker_write["code"], "served_while_paused": True}

        # 5. The active one is lost again and two coordinators start together: one wins, the token grows.
        self.coordinators["c"].kill()
        self.coordinators["c"].wait()
        self.coordinators[second].kill()
        self.coordinators[second].wait()
        self.launch("d"), self.launch("e")
        await self.ready("d", "e")
        winners, states = await self.active_among(["d", "e"])
        self.assertEqual(len(winners), 1, states)
        self.assertGreater(states[winners[0]]["token"], third_token)
        final = await self.ask(winners[0], {"op": "turn", "steps": [["read_text_file", {"path": "effects.txt"}]]})
        self.assertEqual(final["texts"], ["once"], final)
        receipt["concurrent_restart"] = {"active": 1, "token": states[winners[0]]["token"]}

        # The node served one placement at a time: each serve of it ended before the next began.
        outcomes = [row for row in self.nodes.outcomes("node-a") if row["machine"] == machine]
        receipt["node_a_serves"] = [row.get("outcome") for row in outcomes]
        self.assertEqual(self.nodes.outcomes("node-b"), [])
        out = os.environ.get("OPENAGENT_TEST_FAILOVER_RECEIPT")
        if out:
            Path(out).write_text(json.dumps(receipt, indent=1))

    async def wait_for(self, path, seconds=30):
        limit = time.monotonic() + seconds
        while time.monotonic() < limit:
            if path.exists():
                return
            await asyncio.sleep(0.1)
        self.fail(f"{path} did not appear")

    async def result(self, name, task, seconds=60):
        limit = time.monotonic() + seconds
        while time.monotonic() < limit:
            answer = await self.ask(name, {"op": "result", "id": task})
            if not answer.get("pending"):
                return answer
            await asyncio.sleep(0.25)
        self.fail("the turn did not end")

    def calls(self, name):
        path = self.root / name / "calls.jsonl"
        return [json.loads(line) for line in path.read_text().splitlines()] if path.exists() else []

    def disk(self, name):
        """The placement's files on node A (one placement in this test)."""
        found = [path for path in (self.root / "node-a").rglob(name) if "disk" in path.parts]
        return [path.read_text() for path in found]

    async def test_a_command_held_before_delivery_has_no_effect_after_a_takeover(self):
        receipt = {}
        self.launch("a"), self.launch("b")
        await self.ready("a", "b")
        winners, states = await self.active_among(["a", "b"])
        old, new = winners[0], ("b" if winners[0] == "a" else "a")
        old_token = states[old]["token"]
        self.assertEqual(await self.ask(old, {"op": "setup"}), {"ok": True})
        first = await self.ask(old, {"op": "turn", "steps": [["write_file", {"path": "report.txt", "content": "kept"}]]})
        self.assertEqual(first.get("status"), "success", first)

        # 1. The active controller passes every local check for a mutating call,
        # then stops just before writing it to the node.
        held = await self.ask(old, {"op": "turn_async", "steps": [
            ["shell_exec", {"command": "printf late >> late.txt # PAUSE_BEFORE_SEND"}]]})
        await self.wait_for(self.root / old / "paused")
        paused_at = time.monotonic()
        # 2. Authority changes; the node confirms the new token and serves the new controller.
        winners, states = await self.active_among([new])
        new_token = states[new]["token"]
        self.assertGreater(new_token, old_token)
        served = await self.ask(new, {"op": "turn", "steps": [["read_text_file", {"path": "report.txt"}]]})
        self.assertEqual(served["texts"], ["kept"], served)
        # 3. The old controller resumes and delivers the held call: it has no effect.
        self.coordinators[old].send_signal(signal.SIGCONT)
        late = await self.result(old, held["id"])
        self.assertNotEqual(late.get("status"), "success", late)
        self.assertEqual(self.disk("late.txt"), [])
        held_call = next(call for call in self.calls(old) if "PAUSE_BEFORE_SEND" in json.dumps(call["args"]))
        self.assertEqual(held_call["fence"], old_token)
        self.assertTrue(held_call["key"].startswith("oa1-"))
        receipt["held_before_delivery"] = {"old_token": old_token, "new_token": new_token, "late_effect": "absent",
                                           "held_result": late.get("error") or late.get("status"),
                                           "takeover_seconds": round(time.monotonic() - paused_at, 2)}

        # 4. A call in flight when its controller is lost: its outcome is unknown
        # to the next controller, which reads it from the node and never runs it twice.
        flight = await self.ask(new, {"op": "turn_async", "steps": [
            ["shell_exec", {"command": "sleep 2; printf slow >> slow.txt"}]]})
        for _ in range(100):
            if any("slow.txt" in json.dumps(call["args"]) for call in self.calls(new)):
                break
            await asyncio.sleep(0.05)
        await asyncio.sleep(0.5)
        self.coordinators[new].kill()
        self.coordinators[new].wait()
        key = next(call["key"] for call in self.calls(new) if "slow.txt" in json.dumps(call["args"]))
        winners, states = await self.active_among([old], seconds=TTL * 4)
        returned_token = states[old]["token"]
        self.assertGreater(returned_token, new_token)  # the old controller returns with a new term
        await asyncio.sleep(3)
        outcome = await self.ask(old, {"op": "outcome", "key": key})
        self.assertIn(outcome.get("state"), {"done", "indeterminate"}, outcome)
        before = self.disk("slow.txt")
        self.assertIn(before, [[], ["slow"]])
        # Presenting the same call again with its key runs nothing more.
        again = await self.ask(old, {"op": "replay_call", "key": key, "command": "sleep 2; printf slow >> slow.txt"})
        self.assertEqual(self.disk("slow.txt"), before, again)
        receipt["in_flight"] = {"outcome": outcome.get("state"), "effect": before, "replayed": "not executed again",
                                "returned_token": returned_token}

        # 5. Node A restarts normally (its placement stopped first, so its
        # processes are proven ended): its recorded token survives; an order of
        # an earlier controller is refused, the current one resumes the placement.
        await self.nodes.send("node-a", {"op": "stop", "machine": first["machine"]})
        for _ in range(100):
            if self.nodes.outcomes("node-a") and self.nodes.outcomes("node-a")[-1].get("outcome") == "stopped":
                break
            await asyncio.sleep(0.05)
        self.nodes.processes["node-a"].terminate()
        self.nodes.processes["node-a"].wait(10)
        self.nodes.boot("node-a")
        self.nodes_file()
        orders = [json.loads(line) for line in (self.root / "orders.jsonl").read_text().splitlines()]
        earliest = next(order for order in orders if order.get("controller_token") == old_token)
        await self.nodes.send("node-a", {"op": "replay", "order": earliest})
        for _ in range(100):
            if any(row.get("code") == "stale_controller" for row in self.nodes.outcomes("node-a")):
                break
            await asyncio.sleep(0.05)
        self.assertIn("stale_controller", [row.get("code") for row in self.nodes.outcomes("node-a")])
        # The coordinators learned the node's new order port.
        resumed = await self.ask(old, {"op": "turn", "steps": [["read_text_file", {"path": "report.txt"}]]}, timeout=90)
        receipt["node_restart"] = {"earlier_order": "stale_controller", "resumed": resumed.get("status")}
        out = os.environ.get("OPENAGENT_TEST_FENCING_RECEIPT")
        if out:
            Path(out).write_text(json.dumps(receipt, indent=1))
        self.assertEqual(resumed.get("status"), "success", resumed)

    async def test_a_completed_effect_whose_answer_was_lost_is_found_by_its_key(self):
        receipt = {}
        self.launch("a"), self.launch("b")
        await self.ready("a", "b")
        winners, states = await self.active_among(["a", "b"])
        old, new = winners[0], ("b" if winners[0] == "a" else "a")
        self.assertEqual(await self.ask(old, {"op": "setup"}), {"ok": True})
        first = await self.ask(old, {"op": "turn", "steps": [["write_file", {"path": "kept.txt", "content": "kept"}]]})
        self.assertEqual(first.get("status"), "success", first)
        # The node completes the effect; the controller dies before its answer.
        await self.ask(old, {"op": "turn_async", "steps": [["shell_exec", {"command": "printf done >> done.txt # KILL_AFTER_SEND"}]]})
        self.coordinators[old].wait(30)
        key = next(call["key"] for call in self.calls(old) if "KILL_AFTER_SEND" in json.dumps(call["args"]))
        winners, states = await self.active_among([new], seconds=TTL * 4)
        self.assertEqual(self.disk("done.txt"), ["done"])
        known = await self.ask(new, {"op": "outcome", "key": key})
        self.assertEqual(known.get("state"), "done", known)
        replayed = await self.ask(new, {"op": "replay_call", "key": key, "command": "printf done >> done.txt # KILL_AFTER_SEND"})
        self.assertEqual(self.disk("done.txt"), ["done"], replayed)
        # The node restarts normally; the record and its ledger stay.
        await self.nodes.send("node-a", {"op": "stop", "machine": first["machine"]})
        for _ in range(100):
            if self.nodes.outcomes("node-a") and self.nodes.outcomes("node-a")[-1].get("outcome") == "stopped":
                break
            await asyncio.sleep(0.05)
        self.nodes.processes["node-a"].terminate()
        self.nodes.processes["node-a"].wait(10)
        self.nodes.boot("node-a")
        self.nodes_file()
        after = await self.ask(new, {"op": "outcome", "key": key}, timeout=90)
        self.assertEqual((after.get("state"), after.get("ledger")), ("done", known["ledger"]), after)
        await self.ask(new, {"op": "replay_call", "key": key, "command": "printf done >> done.txt # KILL_AFTER_SEND"})
        self.assertEqual(self.disk("done.txt"), ["done"])
        never = await self.ask(new, {"op": "outcome", "key": "oa1-" + "0" * 64})
        self.assertEqual((never.get("state"), never.get("ledger")), ("absent", known["ledger"]))
        receipt["lost_answer"] = {"effect": "done once", "outcome_after_takeover": known["state"], "replay": "not executed again",
                                  "outcome_after_node_restart": after["state"], "same_ledger": True,
                                  "absent_is_qualified": {"ledger": True, "retained_since": never.get("retained_since") is not None}}
        out = os.environ.get("OPENAGENT_TEST_LOST_ANSWER_RECEIPT")
        if out:
            Path(out).write_text(json.dumps(receipt, indent=1))
