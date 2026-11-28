"""Agent turns on computers placed on two remote nodes.

Each node is a separate operating-system process with its own home
directory. Orders reach it on a loopback TCP port, as a host's dispatcher
would deliver them, and its placements connect back to the controller over
TCP. Turns run through the runtime and the broker. The move is a planned
drain: the node stops, seals its disk into the canonical volume and the next
node starts from it. Failures injected here are a node killed without
sealing and an old node replaying its order. They do not prove fencing of a
node that keeps running unobserved, egress closure or two physical hosts.
"""

import asyncio
import importlib.util
import json
import os
import signal
import subprocess
import sys
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

from sqlalchemy.ext.asyncio import create_async_engine

from openagent_core import ExecutionContext, PrincipalRef, RunRequest, Runtime, RuntimeServices, RuntimeSettings
from openagent_core.capabilities import CapabilityUnavailable
from openagent_core.computer_tasks import COMPUTER_OPERATE, ComputerTask, TaskComputerBroker
from openagent_core.remote_computers import RemoteComputers, restore_archive
from openagent_storage_sqlite import SqliteRuntimeStore
from test_computer_ownership import Policy
from test_computer_shared_devices import Steps

PROVIDERS = all(
    importlib.util.find_spec(name)
    for name in ("openagent_capability_host", "openagent_filesystem", "openagent_shell")
)
NODE = Path(__file__).parent / "fixtures" / "remote_node.py"


def issue(root, name, ca, *, server=False, hosts=()):
    """A certificate for `name` from `ca` (None: a self-signed authority)."""
    import datetime

    from cryptography import x509
    from cryptography.hazmat.primitives import hashes, serialization
    from cryptography.hazmat.primitives.asymmetric import ec
    from cryptography.x509.oid import ExtendedKeyUsageOID, NameOID

    key = ec.generate_private_key(ec.SECP256R1())
    subject = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, name)])
    now = datetime.datetime.now(datetime.timezone.utc)
    issuer_key, issuer = (key, subject) if ca is None else (ca["key"], ca["cert"].subject)
    builder = (x509.CertificateBuilder().subject_name(subject).issuer_name(issuer).public_key(key.public_key())
               .serial_number(x509.random_serial_number()).not_valid_before(now - datetime.timedelta(minutes=1))
               .not_valid_after(now + datetime.timedelta(hours=1)))
    builder = builder.add_extension(x509.SubjectKeyIdentifier.from_public_key(key.public_key()), critical=False)
    if ca is not None:
        builder = builder.add_extension(x509.AuthorityKeyIdentifier.from_issuer_public_key(ca["key"].public_key()), critical=False)
    if ca is None:
        builder = builder.add_extension(x509.BasicConstraints(ca=True, path_length=0), critical=True).add_extension(
            x509.KeyUsage(False, False, False, False, False, True, True, False, False), critical=True)
    else:
        builder = builder.add_extension(x509.BasicConstraints(ca=False, path_length=None), critical=True).add_extension(
            x509.ExtendedKeyUsage([ExtendedKeyUsageOID.SERVER_AUTH if server else ExtendedKeyUsageOID.CLIENT_AUTH]), critical=False)
        if hosts:
            import ipaddress

            builder = builder.add_extension(x509.SubjectAlternativeName(
                [x509.IPAddress(ipaddress.ip_address(h)) for h in hosts]), critical=False)
    cert = builder.sign(issuer_key, hashes.SHA256())
    (root / f"{name}.crt").write_bytes(cert.public_bytes(serialization.Encoding.PEM))
    (root / f"{name}.key").write_bytes(key.private_bytes(serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8,
                                                         serialization.NoEncryption()))
    (root / f"{name}.key").chmod(0o600)
    return {"cert": cert, "key": key, "crt_path": str(root / f"{name}.crt"), "key_path": str(root / f"{name}.key")}


def controller_context(ca_path, identity):
    import ssl

    context = ssl.create_default_context(ssl.Purpose.CLIENT_AUTH, cafile=ca_path)
    context.minimum_version = ssl.TLSVersion.TLSv1_3
    context.verify_mode = ssl.CERT_REQUIRED
    context.load_cert_chain(identity["crt_path"], identity["key_path"])
    return context


class Nodes:
    """The host's dispatcher in this laboratory: two node processes, chosen by target."""

    def __init__(self, root, environment):
        self.root, self.environment = root, environment
        self.processes, self.ports, self.log, self.holder, self.tls = {}, {}, [], {}, {}
        self.start_target = None

    def boot(self, name, tls=None):
        home = self.root / name
        port_file = self.root / f"{name}.port"
        port_file.unlink(missing_ok=True)
        environment = dict(self.environment)
        tls = tls if tls is not None else self.tls.get(name)
        if tls is not None:
            (self.root / f"{name}-tls.json").write_text(json.dumps(tls))
            environment["OPENAGENT_TEST_NODE_TLS"] = str(self.root / f"{name}-tls.json")
        self.processes[name] = subprocess.Popen(
            [sys.executable, "-P", "-s", str(NODE), str(home), str(port_file)], env=environment,
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        for _ in range(200):
            if port_file.exists() and port_file.read_text():
                self.ports[name] = int(port_file.read_text())
                return
            import time
            time.sleep(0.05)
        raise RuntimeError(f"{name} did not start")

    def kill(self, name):
        self.processes[name].send_signal(signal.SIGKILL)
        self.processes[name].wait()

    def close(self):
        for process in self.processes.values():
            if process.poll() is None:
                process.terminate()
                process.wait(10)

    async def send(self, name, request):
        reader, writer = await asyncio.open_connection("127.0.0.1", self.ports[name])
        writer.write((json.dumps(request) + "\n").encode())
        await writer.drain()
        await reader.readline()
        writer.close()

    async def start(self, order):
        name = self.holder.get(order.machine_id) if order.resume else (order.target or self.start_target or "node-a")
        self.holder[order.machine_id] = name
        self.log.append({"node": name, "order": order.to_wire()})
        await self.send(name, {"op": "start", "order": order.to_wire()})

    async def stop(self, allocation, machine_id):
        if machine_id in self.holder:
            await self.send(self.holder[machine_id], {"op": "stop", "machine": machine_id})

    def outcomes(self, name):
        path = self.root / name / "outcomes.jsonl"
        return [json.loads(line) for line in path.read_text().splitlines()] if path.exists() else []


@unittest.skipUnless(PROVIDERS, "Requires the capability host with the filesystem and shell providers")
class RemoteNodes(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory())).resolve()
        controller = self.root / "controller"
        controller.mkdir(mode=0o700)
        environment = {"PATH": os.environ.get("PATH", "/usr/bin:/bin"),
                       "PYTHONPATH": os.pathsep.join(p for p in sys.path if p and Path(p).is_dir())}
        self.nodes = Nodes(self.root, environment)
        self.addCleanup(self.nodes.close)
        # The host's own trust chain: one authority, the controller's server
        # certificate and one client certificate per node.
        pki = self.root / "pki"
        pki.mkdir(mode=0o700)
        self.ca = issue(pki, "authority", None)
        self.controller_identity = issue(pki, "controller", self.ca, server=True, hosts=("127.0.0.1",))
        for name in ("node-a", "node-b"):
            node = issue(pki, name, self.ca)
            self.nodes.tls[name] = {"ca": self.ca["crt_path"], "cert": node["crt_path"], "key": node["key_path"]}
            self.nodes.boot(name)
        self.machines = RemoteComputers(controller, self.nodes, connect_seconds=20,
                                        ssl=controller_context(self.ca["crt_path"], self.controller_identity))
        await self.machines.start()
        self.addAsyncCleanup(self.machines.close)
        self.policy, self.steps = Policy(), Steps()
        self.engine = create_async_engine("sqlite+aiosqlite:///" + str(self.root / "control.db"))
        self.addAsyncCleanup(self.engine.dispose)
        self.broker = TaskComputerBroker(self.engine, self.policy, self.machines, self.machines,
                                         control_hold_seconds=60, reviewed_servers=("filesystem", "shell"),
                                         running_recheck_seconds=0.2)
        self.machines.bind(self.broker)
        await self.broker.initialize()
        self.runtime = Runtime(RuntimeSettings("agent"),
                               RuntimeServices(SqliteRuntimeStore(self.root / "runs.db"), self.steps, self.policy))
        await self.runtime.start()
        self.addAsyncCleanup(self.runtime.close)
        self.tenant = uuid4().hex
        self.desk = ComputerTask("project", "desk", "sealed-base", owner=PrincipalRef("host", self.tenant, "agent", "agent"))
        self.admin, self.alice, self.operator = (self.context(name) for name in ("admin", "alice", "operator"))
        await self.broker.grant_access(self.admin, self.desk, self.alice.initiator, COMPUTER_OPERATE, session_id=self.alice.session_id)
        await self.broker.grant_access(self.admin, self.desk, self.operator.initiator, {"computer.transfer"}, session_id=self.operator.session_id)

    def context(self, user):
        p = PrincipalRef("host", self.tenant, user)
        return ExecutionContext(p, p, p, "room-" + user, "agent", (p,))

    async def turn(self, context, steps, *, status="success"):
        await self.broker.provision(context, self.desk)
        lease = await self.broker.attach(context, self.desk)
        async with self.broker.tools(self.runtime.capabilities, context, lease) as bound:
            record = await self.runtime.submit(RunRequest(uuid4().hex, bound.session_id, uuid4().hex, json.dumps(steps)), bound)
            done = await asyncio.wait_for(self.runtime.wait(record.run_id, bound), 90)
            if status is not None:
                self.assertEqual(done.status, status, done)
            return lease, done.output

    @staticmethod
    def text(result):
        return result["content"][0]["text"]

    async def test_work_assigned_to_a_node_moves_with_its_files_on_drain(self):
        first, outputs = await self.turn(self.alice, [
            ["write_file", {"path": "report.txt", "content": "quarterly figures"}],
            ["shell_exec", {"command": "printf once >> effects.txt"}],
        ])
        self.assertFalse(any(output.get("isError") for output in outputs), outputs)
        self.assertEqual([row["node"] for row in self.nodes.log], ["node-a"])
        first_order = self.nodes.log[0]["order"]

        # Drain node A: it seals its disk; node B starts from that archive.
        done = await self.broker.transfer(self.operator, self.desk, "drain-a-1", target="node-b")
        self.assertEqual((done.state, done.exclusion.kind), ("completed", "stopped"))
        record = self.machines.volumes.state(first.allocation)
        self.assertEqual(record["latest"], done.exclusion.evidence_sha256)
        self.assertIn(first.machine_id, record["retired"])
        canonical = self.root / "canonical"
        restore_archive(self.machines.volumes.read(first.allocation, record["latest"]), record["latest"], canonical)
        self.assertEqual((canonical / "report.txt").read_text(), "quarterly figures")

        # The same drain repeated returns the same record and seals nothing more.
        again = await self.broker.transfer(self.operator, self.desk, "drain-a-1", target="node-b")
        self.assertEqual((again.state, again.exclusion.evidence_sha256), ("completed", done.exclusion.evidence_sha256))
        self.assertEqual(len(self.machines.volumes.state(first.allocation)["archives"]), 1)

        moved, outputs = await self.turn(self.alice, [
            ["read_text_file", {"path": "report.txt"}],
            ["read_text_file", {"path": "effects.txt"}],
        ])
        self.assertEqual([self.text(output) for output in outputs], ["quarterly figures", "once"])
        self.assertEqual(self.nodes.log[-1]["node"], "node-b")
        # Same computer: same allocation and owner, a new placement above the old one.
        self.assertEqual((moved.allocation, moved.owner), (first.allocation, first.owner))
        self.assertNotEqual(moved.machine_id, first.machine_id)
        self.assertGreater(moved.generation, first.generation)
        self.assertGreater(moved.epoch, done.epoch)
        self.assertEqual(sum(1 for row in self.nodes.log if row["order"]["machine_id"] == moved.machine_id), 1)

        # Node A comes back and replays its old order: refused, nothing canonical changes.
        before = self.machines.volumes.state(first.allocation)
        await self.nodes.send("node-a", {"op": "replay", "order": first_order})
        for _ in range(100):
            if any(row.get("outcome") == "refused" for row in self.nodes.outcomes("node-a")):
                break
            await asyncio.sleep(0.05)
        self.assertIn({"machine": first.machine_id, "generation": first.generation, "outcome": "refused", "code": "no_order"},
                      self.nodes.outcomes("node-a"))
        self.assertEqual(self.machines.volumes.state(first.allocation), before)
        # The effect ran once, on node A, before the move: node B never ran it again.
        _, outputs = await self.turn(self.alice, [["read_text_file", {"path": "effects.txt"}]])
        self.assertEqual(self.text(outputs[0]), "once")

    async def test_an_ordinary_run_uses_the_computer_the_host_assigns(self):
        from openagent_core import RunContextBinding
        from openagent_core.capabilities import CapabilityCatalog
        from openagent_core.modules import ServiceRegistry

        catalog = CapabilityCatalog(self.policy)
        selected = []

        async def select(request, context):
            # Host policy: Alice's runs use the desk; anyone else's run has no computer.
            selected.append(context.initiator.subject_id)
            return self.desk if context.initiator.subject_id == "alice" else None

        draining = set()

        async def relocate(request, context, task, lease):
            # Host policy: a placement on a draining node moves before use.
            node = self.nodes.holder.get(lease.machine_id)
            return f"drain-{node}" if node in draining else None

        runtime = Runtime(RuntimeSettings("agent"), RuntimeServices(
            SqliteRuntimeStore(self.root / "bound-runs.db"), self.steps, self.policy, catalog,
            registry=ServiceRegistry({RunContextBinding: self.broker.run_binding(catalog, select, relocate)})))
        await runtime.start()
        self.addAsyncCleanup(runtime.close)

        async def run(context, steps):
            record = await runtime.submit(RunRequest(uuid4().hex, context.session_id, uuid4().hex, json.dumps(steps)), context)
            return await asyncio.wait_for(runtime.wait(record.run_id, context), 90)

        done = await run(self.alice, [["write_file", {"path": "bound.txt", "content": "written by a run"}],
                                      ["read_text_file", {"path": "bound.txt"}]])
        self.assertEqual(done.status, "success", done)
        self.assertEqual(self.text(done.output[1]), "written by a run")
        # The write happened on the node's placement disk, not on this host.
        written = [path for path in (self.root / "node-a").rglob("bound.txt") if "disk" in path.parts]
        self.assertEqual([path.read_text() for path in written], ["written by a run"])
        self.assertEqual(self.nodes.log[-1]["node"], "node-a")
        # The mount ends with the run: nothing of the computer stays in the catalog.
        self.assertFalse([tool for tool in await catalog.discover(self.alice)])
        # The host moves the computer before a run uses it (its node drains):
        # the next run finds the same file on the other node.
        # The run's own principal moves it: here a delegated right on the desk.
        await self.broker.grant_access(self.admin, self.desk, self.alice.initiator, COMPUTER_OPERATE | {"computer.transfer"},
                                       session_id=self.alice.session_id)
        draining.add("node-a")
        self.nodes.start_target = "node-b"
        moved = await run(self.alice, [["read_text_file", {"path": "bound.txt"}]])
        self.assertEqual(moved.status, "success", moved)
        self.assertEqual(self.text(moved.output[0]), "written by a run")
        self.assertEqual(self.nodes.log[-1]["node"], "node-b")
        selected.remove("alice")
        # A run the host gives no computer sees none of its tools.
        refused = await run(self.operator, [["read_text_file", {"path": "bound.txt"}]])
        self.assertEqual(refused.status, "failed")
        self.assertEqual(selected, ["alice", "operator"])

    async def test_a_placement_resumes_its_own_disk_after_the_controller_restarted(self):
        first, _ = await self.turn(self.alice, [["write_file", {"path": "notes.txt", "content": "kept on its node"}]])
        # The controller stops: the placement's connection ends without a seal.
        await self.machines.close()
        for _ in range(100):
            if any(row.get("outcome") == "disconnected" for row in self.nodes.outcomes("node-a")):
                break
            await asyncio.sleep(0.05)
        # A new controller over the same directory and broker state.
        self.machines = RemoteComputers(self.root / "controller", self.nodes, connect_seconds=20,
                                        ssl=controller_context(self.ca["crt_path"], self.controller_identity))
        await self.machines.start()
        self.addAsyncCleanup(self.machines.close)
        self.broker = TaskComputerBroker(self.engine, self.policy, self.machines, self.machines,
                                         control_hold_seconds=60, reviewed_servers=("filesystem", "shell"),
                                         running_recheck_seconds=0.2)
        self.machines.bind(self.broker)
        await self.broker.initialize()
        again, outputs = await self.turn(self.alice, [["read_text_file", {"path": "notes.txt"}]])
        self.assertEqual(self.text(outputs[0]), "kept on its node")
        self.assertEqual((again.machine_id, again.generation), (first.machine_id, first.generation))
        resumed = self.nodes.log[-1]
        self.assertEqual((resumed["node"], resumed["order"]["resume"]), ("node-a", True))
        # Nothing was sealed: the canonical volume holds no archive of it.
        self.assertIsNone(self.machines.volumes.state(first.allocation)["latest"])

    async def test_a_node_lost_without_sealing_keeps_the_computer_closed(self):
        first, _ = await self.turn(self.alice, [["write_file", {"path": "notes.txt", "content": "kept"}]])
        self.nodes.kill("node-a")
        await asyncio.sleep(0.5)
        with self.assertRaises(CapabilityUnavailable) as refused:
            await self.broker.transfer(self.operator, self.desk, "recover-1", target="node-b")
        self.assertIn("cannot be proven stopped", str(refused.exception))
        status = await self.broker.transfer_status(self.operator, self.desk, "recover-1")
        self.assertEqual((status.state, status.exclusion), ("fencing", None))
        with self.assertRaises(CapabilityUnavailable):
            await self.broker.attach(self.alice, self.desk)
        # Nothing canonical exists to start node B from, and node B was never ordered.
        self.assertIsNone(self.machines.volumes.state(first.allocation)["latest"])
        self.assertEqual([row["node"] for row in self.nodes.log], ["node-a"])
        # Node A's own disk keeps the unsealed file: data is not deleted.
        disks = list((self.root / "node-a" / "placements").rglob("notes.txt"))
        self.assertEqual([path.read_text() for path in disks], ["kept"])

    async def test_the_failover_qualification_withholds_a_lost_node(self):
        from openagent_core.capabilities import CapabilityCatalog
        from openagent_core.computer_qualification import qualify_failover

        broker, nodes, user, controller = self.broker, self.nodes, self.alice, self.machines
        catalog = CapabilityCatalog(self.policy)

        class Harness:
            async def _use(self, lease, name, arguments):
                async with broker.tools(catalog, user, lease) as bound:
                    tool = next(t for t in await catalog.discover(bound) if t.name == name)
                    return await catalog.call_tool(tool.tool_ref, arguments, bound)

            async def write(self, lease, text):
                await self._use(lease, "write_file", {"path": "note.txt", "content": text})

            async def read(self, lease):
                return (await self._use(lease, "read_text_file", {"path": "note.txt"}))["content"][0]["text"]

            async def crash(self, lease):
                nodes.kill("node-a")
                await asyncio.sleep(0.3)

            async def revive(self, lease):
                # Node A boots again and replays every order it ever received.
                # It could write only if the controller accepted one of them.
                nodes.boot("node-a")
                refused = len(controller.refusals)
                replays = [row["order"] for row in nodes.log if row["node"] == "node-a"]
                for order in replays:
                    await nodes.send("node-a", {"op": "replay", "order": order})
                for _ in range(100):
                    if len(controller.refusals) - refused >= len(replays):
                        break
                    await asyncio.sleep(0.05)
                return len(controller.refusals) - refused < len(replays)

            async def recover(self, lease):
                pass  # No isolation of a lost node exists in this laboratory.

        report = await qualify_failover(broker, Harness(), user=self.alice, operator=self.operator, task=self.desk,
                                        transfer_id="failover-1")
        self.assertEqual(report.exclusion, "withheld")
        self.assertEqual(report.steps, ["written", "crashed", "withheld", "still withheld after recovery"])
        self.assertTrue(all(row["code"] in ("no_order",) for row in self.machines.refusals))

    async def test_the_host_authenticates_which_node_connected(self):
        attested = []

        peers = []

        async def authenticate(order, attestation, peer=None):
            attested.append(attestation)
            peers.append(peer)
            return attestation == {"node": order.target or "node-a", "machine": order.machine_id}

        # Each node presents what its host gave it; here the dispatcher adds it.
        start = self.nodes.start

        async def start_with_attestation(order, forged=False):
            name = order.target or "node-a"
            self.nodes.holder[order.machine_id] = name
            self.nodes.log.append({"node": name, "order": order.to_wire()})
            wire = {**order.to_wire(), "attestation": {"node": "node-x" if forged else name, "machine": order.machine_id}}
            await self.nodes.send(name, {"op": "start", "order": wire})

        self.nodes.authenticate = authenticate
        self.nodes.start = lambda order: start_with_attestation(order, forged=True)
        self.machines.connect_seconds = 3
        with self.assertRaises(CapabilityUnavailable):
            await self.turn(self.alice, [["write_file", {"path": "x.txt", "content": "x"}]])
        self.assertIn("unattested", [row["code"] for row in self.machines.refusals])
        self.nodes.start = start_with_attestation
        self.machines.connect_seconds = 20
        _, outputs = await self.turn(self.alice, [["write_file", {"path": "x.txt", "content": "x"}]])
        self.assertFalse(any(output.get("isError") for output in outputs))
        self.assertEqual(attested[-1], {"node": "node-a", "machine": attested[-1]["machine"]})
        # The host also sees the node's own certificate from the TLS channel.
        from cryptography import x509

        self.assertEqual(x509.load_der_x509_certificate(peers[-1]).subject.rfc4514_string(), "CN=node-a")
        self.nodes.start = start

    async def test_an_open_channel_closes_when_the_host_withdraws_authorization(self):
        allowed = {"value": True}

        async def authorized(order):
            if allowed["value"] is None:
                raise ConnectionError("the host's registry is unreachable")
            return allowed["value"]

        self.nodes.authorized = authorized
        self.machines.authorize_seconds = 0.2
        self.addCleanup(lambda: setattr(self.nodes, "authorized", None))
        lease, _ = await self.turn(self.alice, [["write_file", {"path": "kept.txt", "content": "kept"}]])
        # The host withdraws it (an order cancelled, a node revoked): the open
        # channel closes although nothing went wrong on it.
        allowed["value"] = False
        for _ in range(50):
            if "deauthorized" in [row["code"] for row in self.machines.refusals]:
                break
            await asyncio.sleep(0.1)
        self.assertIn("deauthorized", [row["code"] for row in self.machines.refusals])
        self.assertFalse(any(m.alive for m in self.machines._machines.values()))
        for _ in range(50):
            if "disconnected" in [row.get("outcome") for row in self.nodes.outcomes("node-a")]:
                break
            await asyncio.sleep(0.1)
        self.assertIn("disconnected", [row.get("outcome") for row in self.nodes.outcomes("node-a")])
        # Authorized again: the same placement resumes its own disk.
        allowed["value"] = True
        _, outputs = await self.turn(self.alice, [["read_text_file", {"path": "kept.txt"}]])
        self.assertIn("kept", json.dumps(outputs))
        # The host cannot answer for a whole lease: the channel closes too.
        allowed["value"] = None
        self.machines.lease_seconds = 1
        for _ in range(60):
            if "authorization_lapsed" in [row["code"] for row in self.machines.refusals]:
                break
            await asyncio.sleep(0.1)
        self.assertIn("authorization_lapsed", [row["code"] for row in self.machines.refusals])
        self.assertFalse(any(m.alive for m in self.machines._machines.values()))
        self.machines.lease_seconds = 60

    async def test_the_channel_is_refused_outside_the_hosts_trust_chain(self):
        from openagent_core.remote_computers import RemoteComputers as Remote

        # Plain TCP is never the ordinary configuration.
        with self.assertRaises(ValueError):
            Remote(self.root / "controller", self.nodes)
        with self.assertRaises(ValueError):
            Remote(self.root / "controller", self.nodes, listen=("0.0.0.0", 0), plaintext=True)
        pki = self.root / "pki"
        rogue = issue(pki, "rogue-authority", None)
        stranger = issue(pki, "node-x", rogue)
        self.machines.connect_seconds = 3
        cases = {
            # A node whose certificate is from another authority: the controller refuses it.
            "node-x": ({"ca": self.ca["crt_path"], "cert": stranger["crt_path"], "key": stranger["key_path"]}, "tls_refused"),
            # A node that trusts another authority refuses this controller.
            "node-y": ({**self.nodes.tls["node-a"], "ca": rogue["crt_path"]}, "tls_refused"),
            # A node without TLS never reaches a TLS controller.
            "node-z": ({}, None),
        }
        for name, (tls, code) in cases.items():
            self.nodes.boot(name, tls=tls or None)
            task = ComputerTask("project", "desk-" + name, "sealed-base", owner=PrincipalRef("host", self.tenant, "agent", "agent"))
            await self.broker.grant_access(self.admin, task, self.alice.initiator, COMPUTER_OPERATE, session_id=self.alice.session_id)
            await self.broker.provision(self.alice, task)
            self.nodes.start = lambda order, name=name: (self.nodes.holder.__setitem__(order.machine_id, name),
                                                        self.nodes.log.append({"node": name, "order": order.to_wire()}),
                                                        self.nodes.send(name, {"op": "start", "order": order.to_wire()}))[2]
            with self.assertRaises(CapabilityUnavailable):
                await self.broker.attach(self.alice, task)
            for _ in range(100):
                if self.nodes.outcomes(name):
                    break
                await asyncio.sleep(0.05)
            outcome = self.nodes.outcomes(name)[-1]
            if code is None:
                # Plain TCP to the TLS listener: the node never gets a welcome.
                self.assertEqual(outcome["outcome"], "refused", outcome)
            else:
                # Under TLS 1.3 the controller's refusal of a client certificate
                # may reach the node as a plain close after the handshake.
                self.assertEqual(outcome["outcome"], "refused", outcome)
                self.assertIn(outcome.get("code"), (code, "closed"), outcome)
        # Nothing reached the controller's order logic, and nothing was written.
        self.assertEqual(self.machines.refusals, [])


class NodeSide(unittest.IsolatedAsyncioTestCase):
    async def test_a_host_that_fails_to_start_leaves_a_clean_stop(self):
        """A placement whose capability host cannot start ran nothing: it is not left unproven."""
        import ssl as _ssl

        from openagent_core.computer_volumes import LocalVolume
        from openagent_core.remote_computers import PlacementOrder, serve_placement

        root = Path(self.enterContext(TemporaryDirectory())).resolve()

        async def welcome(reader, writer):
            await reader.readline()
            writer.write(b'{"type": "welcome", "restore": null, "archive": null}\n')
            await writer.drain()
            await reader.read()
            # Since Python 3.12 `Server.wait_closed` waits for this connection.
            writer.close()

        server = await asyncio.start_server(welcome, "127.0.0.1", 0)
        self.addAsyncCleanup(server.wait_closed)
        self.addCleanup(server.close)
        port = server.sockets[0].getsockname()[1]
        order = PlacementOrder("alloc", "m-1", 1, f"127.0.0.1:{port}", "s" * 64).to_wire()

        async def broken(disk, state):
            raise RuntimeError("the host cannot start here")

        with self.assertRaises(RuntimeError):
            await serve_placement(order, root, broken, plaintext=True)
        fence = next(root.rglob("fence"))
        self.assertTrue(LocalVolume(fence, "alloc").state()["writer"]["stopped"])
        # The same placement may resume on its disk.
        LocalVolume(fence, "alloc").claim("m-1", 1, contained=False, resume=True).close()


class SealedVolumeRecord(unittest.TestCase):
    """The canonical record alone decides who may write and what is canonical."""

    def setUp(self):
        from openagent_core.remote_computers import SealedVolumes
        self.volumes = SealedVolumes(Path(self.enterContext(TemporaryDirectory())) / "volumes")

    def transfer(self, tid, source, generation):
        from openagent_core.computer_tasks import ComputerTransfer
        return ComputerTransfer("alloc", tid, "fencing", 2, source, source, generation)

    def test_one_writer_one_seal_and_no_return(self):
        import hashlib
        from openagent_core.remote_computers import VolumeRefused
        v = self.volumes
        self.assertIsNone(v.begin("alloc", "m-a", 1))
        with self.assertRaises(VolumeRefused) as busy:
            v.begin("alloc", "m-b", 2)
        self.assertEqual(busy.exception.code, "busy")
        # Reconnecting continues its own disk at its own generation, never from an archive.
        self.assertIsNone(v.begin("alloc", "m-a", 1))
        with self.assertRaises(VolumeRefused):
            v.begin("alloc", "m-a", 2)
        data = b"disk-a"
        sha = hashlib.sha256(data).hexdigest()
        with self.assertRaises(VolumeRefused) as other:
            v.seal("alloc", "m-b", 2, data, sha)
        self.assertEqual(other.exception.code, "not_writer")
        v.seal("alloc", "m-a", 1, data, sha)
        with self.assertRaises(VolumeRefused):
            v.seal("alloc", "m-a", 1, b"later", hashlib.sha256(b"later").hexdigest())
        proof = v.proof("alloc", self.transfer("t1", "m-a", 1))
        self.assertEqual((proof.kind, proof.evidence_sha256), ("stopped", sha))
        self.assertEqual(v.proof("alloc", self.transfer("t1", "m-a", 1)), proof)
        for machine, generation, code in (("m-a", 2, "retired"), ("m-b", 1, "stale_generation")):
            with self.assertRaises(VolumeRefused) as refused:
                v.begin("alloc", machine, generation)
            self.assertEqual(refused.exception.code, code)
        v.admit("alloc", self.transfer("t1", "m-a", 1), "m-b")
        with self.assertRaises(VolumeRefused) as not_admitted:
            v.begin("alloc", "m-c", 2)
        self.assertEqual(not_admitted.exception.code, "not_admitted")
        self.assertEqual(v.begin("alloc", "m-b", 2), sha)
        v.revoke("alloc")
        with self.assertRaises(VolumeRefused):
            v.begin("alloc", "m-d", 9)

    def test_a_proof_needs_the_sources_seal(self):
        self.volumes.begin("alloc", "m-a", 1)
        self.assertIsNone(self.volumes.proof("alloc", self.transfer("t1", "m-a", 1)))


if __name__ == "__main__":
    unittest.main()


class ChannelAuthorizationContract(unittest.TestCase):
    def test_the_contract_version_is_public(self):
        from openagent_core import remote_computers

        self.assertEqual(remote_computers.CHANNEL_AUTHORIZATION_CONTRACT, 1)
