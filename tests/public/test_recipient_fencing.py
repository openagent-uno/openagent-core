"""The node refuses what a superseded controller sends: recipient fencing.

A node records, per placement, the highest controller token it confirmed
(`RecipientFence`), confirms it in its hello and refuses orders and requests
of a lower token. These tests drive `serve_placement` with a scripted
controller on loopback and real filesystem and shell providers, and check the
controller's side and mixed versions.
"""

import asyncio
import hashlib
import importlib.util
import json
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

import sqlalchemy as sa

from openagent_core.remote_computers import (
    RECIPIENT_FENCING_CONTRACT,
    PlacementOrder,
    RecipientFence,
    RemoteComputers,
    StaleController,
    order_mac,
    serve_placement,
)

PROVIDERS = all(importlib.util.find_spec(name) for name in ("openagent_capability_host", "openagent_filesystem", "openagent_shell"))


async def build_host(disk, state):
    import os

    from openagent_capability_host import CapabilityHost, HostPaths
    from openagent_filesystem.server import FilesystemServer
    from openagent_shell.server import ShellServer

    host = CapabilityHost(paths=HostPaths(state), servers=(
        FilesystemServer(disk, allowed_roots=[disk]),
        ShellServer(disk, environment={"PATH": os.environ.get("PATH", "/usr/bin:/bin"), "HOME": str(disk)})))
    await host.set_consent(True)
    return host


class FenceRecord(unittest.TestCase):
    def test_the_token_only_grows_survives_a_restart_and_gates_requests(self):
        root = Path(self.enterContext(TemporaryDirectory()))
        fence = RecipientFence(root)
        self.assertEqual(fence.current(), 0)
        self.assertEqual(fence.admit(3), 3)
        self.assertEqual(fence.admit(3), 3)  # the same controller again
        with self.assertRaises(StaleController):
            fence.admit(2)
        self.assertEqual(RecipientFence(root).current(), 3)  # persisted
        with fence.holding(3):
            pass
        fence.admit(4)
        with self.assertRaises(StaleController):
            with fence.holding(3):
                self.fail("a request of a superseded token was admitted")
        (root / "controller.json").write_text("{\"token\": \"x\"}")
        with self.assertRaises(Exception):
            fence.current()  # unreadable: never treated as zero


class Wire(unittest.TestCase):
    def test_orders_stay_readable_across_versions(self):
        plain = PlacementOrder("alloc", "m", 1, "127.0.0.1:1", "s")
        self.assertNotIn("controller_token", plain.to_wire())  # a node of an earlier release can read it
        fenced = PlacementOrder("alloc", "m", 1, "127.0.0.1:1", "s", controller_token=7)
        self.assertEqual(fenced.to_wire()["controller_token"], 7)
        newer = {**fenced.to_wire(), "field_of_a_later_release": True}
        self.assertEqual(PlacementOrder.from_wire(newer), fenced)
        self.assertEqual(RECIPIENT_FENCING_CONTRACT, 1)


class ScriptedController:
    """A loopback controller that welcomes one node and sends scripted frames."""

    def __init__(self):
        self.hellos, self.responses = [], []
        self.connected = asyncio.Event()
        self.queue = asyncio.Queue()
        self.closed = asyncio.Event()

    async def start(self):
        self.server = await asyncio.start_server(self.accept, "127.0.0.1", 0)
        return f"127.0.0.1:{self.server.sockets[0].getsockname()[1]}"

    async def accept(self, reader, writer):
        self.hellos.append(json.loads(await reader.readline()))
        writer.write(b'{"type": "welcome", "restore": null, "archive": null}\n')
        await writer.drain()
        self.connected.set()

        async def read():
            try:
                while line := await reader.readline():
                    self.responses.append(json.loads(line))
            finally:
                self.closed.set()

        reading = asyncio.create_task(read())
        while True:
            frame = await self.queue.get()
            if frame is None:
                break
            try:
                writer.write((json.dumps(frame) + "\n").encode())
                await writer.drain()
            except (ConnectionError, OSError):
                break
        writer.close()
        await asyncio.gather(reading, return_exceptions=True)

    async def answer(self, rid, seconds=10):
        for _ in range(int(seconds / 0.05)):
            found = next((row for row in self.responses if row.get("id") == rid), None)
            if found is not None or self.closed.is_set():
                return found
            await asyncio.sleep(0.05)
        return None


@unittest.skipUnless(PROVIDERS, "Requires the capability host with the filesystem and shell providers")
class NodeRefusesSupersededControllers(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.home = Path(self.enterContext(TemporaryDirectory())).resolve()

    def order(self, controller, token, generation=1, resume=False):
        order = PlacementOrder("alloc", "machine-1", generation, controller, "s" * 64, resume=resume, controller_token=token)
        return order.to_wire()

    def placement(self):
        return self.home / "placements" / hashlib.sha256(b"alloc").hexdigest()[:32] / "machine-1-1"

    async def test_a_request_of_a_superseded_controller_runs_nothing(self):
        controller = ScriptedController()
        address = await controller.start()
        serving = asyncio.create_task(serve_placement(self.order(address, 5), self.home, build_host, plaintext=True))
        await asyncio.wait_for(controller.connected.wait(), 10)
        hello = controller.hellos[0]
        self.assertEqual((hello["recipient_fencing"], hello["fence"]), (RECIPIENT_FENCING_CONTRACT, 5))
        await controller.queue.put({"id": "c1", "type": "catalog", "fence": 5})
        self.assertTrue((await controller.answer("c1"))["ok"])
        # Recorded once the controller welcomed it, before the node served anything.
        self.assertEqual(RecipientFence(self.placement() / "fence").current(), 5)
        await controller.queue.put({"id": "w1", "type": "call", "server": "shell", "tool": "shell_exec", "principal": "p",
                                    "args": {"command": "printf ok >> effect.txt"}, "fence": 5, "idempotency_key": "k-1"})
        self.assertTrue((await controller.answer("w1"))["ok"])
        # A later controller's placement records its token on this node...
        RecipientFence(self.placement() / "fence").admit(6)
        # ...and the earlier controller's next request arrives: it is refused, nothing runs.
        await controller.queue.put({"id": "w2", "type": "call", "server": "shell", "tool": "shell_exec", "principal": "p",
                                    "args": {"command": "printf stale >> effect.txt"}, "fence": 5, "idempotency_key": "k-2"})
        refused = await controller.answer("w2")
        outcome = await asyncio.wait_for(serving, 15)
        self.assertEqual(outcome, {"outcome": "superseded"})
        if refused is not None:  # refused at the frame; otherwise the connection had already been ended
            self.assertEqual(refused["error"]["code"], "stale_controller")
        self.assertEqual((self.placement() / "disk" / "effect.txt").read_text(), "ok")
        controller.server.close()

    async def test_requests_without_the_token_and_stale_or_tokenless_orders_are_refused(self):
        controller = ScriptedController()
        address = await controller.start()
        serving = asyncio.create_task(serve_placement(self.order(address, 2), self.home, build_host, plaintext=True))
        await asyncio.wait_for(controller.connected.wait(), 10)
        await controller.queue.put({"id": "n1", "type": "catalog"})  # no token on a fenced placement
        self.assertEqual((await controller.answer("n1"))["error"]["code"], "stale_controller")
        await asyncio.wait_for(serving, 15)
        controller.server.close()
        # An earlier controller's order and an order without a token: refused before connecting.
        silent = ScriptedController()
        address = await silent.start()
        RecipientFence(self.placement() / "fence").admit(4)
        self.assertEqual(await serve_placement(self.order(address, 3, resume=True), self.home, build_host, plaintext=True),
                         {"outcome": "refused", "code": "stale_controller"})
        self.assertEqual(await serve_placement(self.order(address, None, resume=True), self.home, build_host, plaintext=True),
                         {"outcome": "refused", "code": "controller_token_required"})
        self.assertEqual(silent.hellos, [])
        silent.server.close()

    async def test_a_keyed_call_runs_at_most_once_and_its_outcome_is_readable(self):
        controller = ScriptedController()
        address = await controller.start()
        serving = asyncio.create_task(serve_placement(self.order(address, 1), self.home, build_host, plaintext=True))
        await asyncio.wait_for(controller.connected.wait(), 10)
        call = {"type": "call", "server": "shell", "tool": "shell_exec", "principal": "p",
                "args": {"command": "printf once >> once.txt"}, "fence": 1, "idempotency_key": "oa1-same"}
        await controller.queue.put({"id": "a", **call})
        first = await controller.answer("a")
        await controller.queue.put({"id": "b", **call})  # the same call presented again
        second = await controller.answer("b")
        self.assertTrue(first["ok"] and second["ok"], (first, second))
        self.assertEqual((self.placement() / "disk" / "once.txt").read_text(), "once")
        await controller.queue.put({"id": "o", "type": "outcome", "principal": "p", "idempotency_key": "oa1-same", "fence": 1})
        known = await controller.answer("o")
        self.assertEqual(known["result"]["state"], "done")
        await controller.queue.put({"id": "u", "type": "outcome", "principal": "p", "idempotency_key": "oa1-never", "fence": 1})
        self.assertEqual((await controller.answer("u"))["result"]["state"], "absent")
        await controller.queue.put(None)
        await asyncio.wait_for(serving, 15)
        controller.server.close()


class Dispatcher:
    """A host dispatcher whose 'node' is a release without recipient fencing."""

    def __init__(self):
        self.node = None

    async def start(self, order):
        async def old_node():
            host, port = order.controller.rsplit(":", 1)
            reader, writer = await asyncio.open_connection(host, int(port))
            try:
                hello = {"type": "hello", "allocation": order.allocation, "machine": order.machine_id,
                         "generation": order.generation,
                         "mac": order_mac(order.secret, order.allocation, order.machine_id, order.generation)}
                writer.write((json.dumps(hello) + "\n").encode())
                await writer.drain()
                return json.loads(await reader.readline())
            finally:
                writer.close()
                await writer.wait_closed()

        self.node = asyncio.create_task(old_node())

    async def stop(self, allocation, machine_id):
        pass


class MixedVersions(unittest.IsolatedAsyncioTestCase):
    async def test_a_controller_that_can_be_taken_over_does_not_use_an_unfenced_node(self):
        from types import SimpleNamespace

        from openagent_core.capabilities import CapabilityUnavailable
        from openagent_core.controller_store import ControllerAuthority, SqlVolumeStore, initialize
        from openagent_core.remote_computers import SealedVolumes

        root = Path(self.enterContext(TemporaryDirectory())).resolve()
        (root / "controller").mkdir(mode=0o700)
        engine = sa.create_engine("sqlite:///" + str(root / "store.db"))
        initialize(engine, "scope")
        authority = ControllerAuthority(engine, "scope", "holder", ttl=10, margin=2)
        self.assertTrue(authority.acquire())
        dispatcher = Dispatcher()
        machines = RemoteComputers(root / "controller", dispatcher, plaintext=True, connect_seconds=5,
                                   volumes=SealedVolumes(SqlVolumeStore(engine, authority)), authority=authority)
        await machines.start()
        try:
            with self.assertRaisesRegex(CapabilityUnavailable, "does not support recipient fencing"):
                await machines._open(SimpleNamespace(key="alloc"), "machine-1", None)
            refusal = await asyncio.wait_for(dispatcher.node, 2)
            self.assertEqual(refusal, {"type": "refused", "code": "recipient_fencing_unsupported"})
            self.assertIsNone(machines.volumes.state("alloc")["writer"])  # nothing was admitted
        finally:
            await machines.close()
            engine.dispose()


@unittest.skipUnless(PROVIDERS, "Requires the capability host with the filesystem and shell providers")
class AnUnservableControllerNeverMovesTheBoundary(unittest.IsolatedAsyncioTestCase):
    """An order of a higher token whose controller cannot be reached, or does not
    prove itself, is not a takeover: the recorded token stays."""

    async def asyncSetUp(self):
        self.home = Path(self.enterContext(TemporaryDirectory())).resolve()
        self.fence = self.home / "placements" / hashlib.sha256(b"alloc").hexdigest()[:32] / "machine-1-1" / "fence"
        RecipientFence(self.fence).admit(5)

    def order(self, controller, token):
        return PlacementOrder("alloc", "machine-1", 1, controller, "s" * 64, resume=True, controller_token=token).to_wire()

    async def test_an_unreachable_controller(self):
        import socket

        with socket.socket() as probe:
            probe.bind(("127.0.0.1", 0))
            port = probe.getsockname()[1]  # closed again: nothing listens there
        (self.fence.parent / "disk").mkdir(mode=0o700, exist_ok=True)
        outcome = await serve_placement(self.order(f"127.0.0.1:{port}", 9), self.home, build_host, plaintext=True)
        self.assertEqual(outcome["outcome"], "refused")
        self.assertEqual(RecipientFence(self.fence).current(), 5)

    async def test_a_controller_with_a_certificate_the_node_does_not_trust(self):
        import ssl

        from test_remote_computers import controller_context, issue

        pki = self.home / "pki"
        pki.mkdir(mode=0o700)
        trusted, foreign = issue(pki, "trusted", None), issue(pki, "foreign", None)
        controller_identity = issue(pki, "controller", foreign, server=True, hosts=("127.0.0.1",))
        node_identity = issue(pki, "node", trusted)
        server = await asyncio.start_server(lambda r, w: w.close(), "127.0.0.1", 0,
                                            ssl=controller_context(foreign["crt_path"], controller_identity))
        port = server.sockets[0].getsockname()[1]
        context = ssl.create_default_context(ssl.Purpose.SERVER_AUTH, cafile=trusted["crt_path"])
        context.load_cert_chain(node_identity["crt_path"], node_identity["key_path"])
        (self.fence.parent / "disk").mkdir(mode=0o700, exist_ok=True)
        outcome = await serve_placement(self.order(f"127.0.0.1:{port}", 9), self.home, build_host, ssl=context)
        self.assertEqual(outcome, {"outcome": "refused", "code": "tls_refused"})
        self.assertEqual(RecipientFence(self.fence).current(), 5)
        server.close()


class LedgerAnswersNameTheirLedger(unittest.IsolatedAsyncioTestCase):
    async def test_absent_is_qualified_and_records_survive_a_restart(self):
        from openagent_capability_host.idempotency import IdempotencyLedger

        root = Path(self.enterContext(TemporaryDirectory()))
        ledger = IdempotencyLedger(root / "ledger.db")
        absent = await ledger.lookup("p", "never")
        self.assertEqual(absent["state"], "absent")
        self.assertTrue(absent["ledger"] and absent["retained_since"] > 0)
        again = IdempotencyLedger(root / "ledger.db")  # the host restarted
        self.assertEqual((await again.lookup("p", "never"))["ledger"], absent["ledger"])
        replaced = IdempotencyLedger(root / "other.db")  # a replaced disk: another ledger
        self.assertNotEqual((await replaced.lookup("p", "never"))["ledger"], absent["ledger"])
