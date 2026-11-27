"""A lost placement: only a verified exclusion proof lets its computer move.

The unit tests cover every refusal of `verify_exclusion`. The remote tests
run two node processes behind a controlled local fencing backend: each
node's connection to the controller passes through a TCP proxy that the
backend can close for good (network), and the host's authentication honours
the backend's revocation list (credentials). A node is partitioned with
SIGSTOP while it holds unsealed writes; the move is proven by the backend,
the computer resumes elsewhere from its last seal with the loss accepted by
an operator, and the partitioned node, once it runs again, cannot reach the
computer through any managed path. Stale, unbound and non-exclusion proofs
are refused and a topology without reliable fencing stays closed. These are
processes on one host with a simulated backend, not real storage fencing.
"""

import asyncio
import hashlib
import json
import signal
import time
import unittest
from uuid import uuid4

from openagent_core import PrincipalRef
from openagent_core.capabilities import CapabilityUnavailable
from openagent_core.computer_fencing import (ExclusionProof, FenceChallenge, FenceEvidence, FenceRefused, FencingPolicy,
                                             verify_exclusion)
from openagent_core.computer_tasks import COMPUTER_OPERATE, ComputerTask
from openagent_core.remote_computers import RemoteComputers

import test_remote_computers as remote
from test_remote_computers import PROVIDERS, controller_context

DIGEST = "a" * 64


def proof_for(challenge, *, dims=None, mechanism="lab/blocked", observed=None, accepted="operator", **change):
    observed = challenge.issued_at if observed is None else observed
    evidence = tuple(FenceEvidence(d, mechanism, observed, DIGEST) for d in (dims or challenge.requires))
    values = dict(nonce=challenge.nonce, allocation=challenge.allocation, transfer_id=challenge.transfer_id, machine=challenge.machine,
                  generation=challenge.generation, epoch=challenge.epoch, evidence=evidence, continuity=challenge.continuity,
                  issuer="lab", accepted_loss_by=accepted)
    values.update(change)
    return ExclusionProof(**values)


class ProofRules(unittest.TestCase):
    def setUp(self):
        self.policy = FencingPolicy(frozenset({"network", "credentials"}))
        self.challenge = FenceChallenge.issue(self.policy, allocation="c", transfer_id="t", machine="m", generation=3, epoch=7)

    def refused(self, proof, code, now=None):
        with self.assertRaises(FenceRefused) as caught:
            verify_exclusion(self.challenge, proof, now=now)
        self.assertEqual(caught.exception.code, code)

    def test_a_bound_complete_fresh_proof_is_accepted(self):
        proof = proof_for(self.challenge)
        self.assertEqual(verify_exclusion(self.challenge, proof), proof.digest())

    def test_proofs_of_another_challenge_or_writer_are_refused(self):
        for change in ({"nonce": "b" * 64}, {"machine": "other"}, {"generation": 2}, {"epoch": 6}, {"transfer_id": "u"}, {"allocation": "d"}):
            self.refused(proof_for(self.challenge, **change), "unbound")

    def test_old_unknown_and_late_evidence_never_promotes(self):
        self.refused(proof_for(self.challenge, observed=self.challenge.issued_at - 1), "stale")
        self.refused(proof_for(self.challenge), "expired", now=self.challenge.expires_at + 1)
        self.refused(proof_for(self.challenge, dims=("network",)), "incomplete")
        bad = proof_for(self.challenge)
        self.refused(ExclusionProof(**{**bad.__dict__, "evidence": (FenceEvidence("storage-ish", "lab/x", bad.evidence[0].observed_at, DIGEST),)}), "malformed")

    def test_a_bound_volume_or_a_timeout_is_not_exclusion(self):
        for mechanism in ("kubernetes/pvc-bound", "kubernetes/volume-bound", "timeout", "lab/heartbeat-missed", "lab/lease-expired"):
            self.refused(proof_for(self.challenge, mechanism=mechanism), "not_exclusion")

    def test_resuming_from_the_last_seal_needs_an_operator_by_name(self):
        self.refused(proof_for(self.challenge, accepted=None), "loss_unaccepted")
        self.refused(proof_for(self.challenge, accepted="  "), "loss_unaccepted")
        shared = FenceChallenge.issue(FencingPolicy(frozenset({"storage"}), continuity="shared-volume"),
                                      allocation="c", transfer_id="t", machine="m", generation=3, epoch=7)
        self.assertTrue(verify_exclusion(shared, proof_for(shared, accepted=None)))
        self.refused(proof_for(self.challenge, continuity="shared-volume"), "continuity_mismatch")

    def test_a_topology_without_reliable_fencing_issues_no_challenge(self):
        with self.assertRaises(FenceRefused) as caught:
            FenceChallenge.issue(FencingPolicy(None), allocation="c", transfer_id="t", machine="m", generation=1, epoch=0)
        self.assertEqual(caught.exception.code, "no_reliable_fencing")


class Proxy:
    """The node's only network path to the controller; the backend can close it for good."""

    def __init__(self, upstream):
        self.upstream, self.blocked, self.writers = upstream, False, []

    async def start(self):
        self.server = await asyncio.start_server(self.handle, "127.0.0.1", 0)
        return self.server.sockets[0].getsockname()[1]

    async def handle(self, reader, writer):
        if self.blocked:
            writer.close()
            return
        host, port = self.upstream
        up_reader, up_writer = await asyncio.open_connection(host, port)
        self.writers += [writer, up_writer]

        async def pipe(source, target):
            try:
                while data := await source.read(65536):
                    if self.blocked:
                        break
                    target.write(data)
                    await target.drain()
            except (ConnectionError, OSError):
                pass
            finally:
                target.close()

        await asyncio.gather(pipe(reader, up_writer), pipe(up_reader, writer))

    def block(self):
        self.blocked = True
        for writer in self.writers:
            writer.close()

    async def close(self):
        for writer in self.writers:
            writer.close()
        self.server.close()
        try:
            async with asyncio.timeout(5):
                await self.server.wait_closed()
        except TimeoutError:
            pass


class LabFence:
    """A controlled local backend: network through proxies, credentials through a revocation list."""

    def __init__(self, nodes, operator="ops@example.test", variant="good"):
        self.nodes, self.operator, self.variant = nodes, operator, variant
        self.proxies, self.revoked, self.calls = {}, set(), []

    async def fence(self, challenge):
        self.calls.append(challenge.nonce)
        node = self.nodes.holder[challenge.machine]
        self.proxies[node].block()
        self.revoked.add(node)
        state = json.dumps({"blocked": sorted(n for n, p in self.proxies.items() if p.blocked), "revoked": sorted(self.revoked)}, sort_keys=True)
        digest = hashlib.sha256(state.encode()).hexdigest()
        observed = time.time()
        if self.variant == "stale":
            observed = challenge.issued_at - 10
        evidence = [FenceEvidence("network", "lab/proxy-closed", observed, digest),
                    FenceEvidence("credentials", "lab/attestation-revoked", observed, digest)]
        if self.variant == "timeout-only":
            evidence = [FenceEvidence(d, "lab/timeout", observed, digest) for d in ("network", "credentials")]
        nonce = "f" * 64 if self.variant == "unbound" else challenge.nonce
        return ExclusionProof(nonce, challenge.allocation, challenge.transfer_id, challenge.machine, challenge.generation, challenge.epoch,
                              tuple(evidence), challenge.continuity, "lab-fence", self.operator)


@unittest.skipUnless(PROVIDERS, "Requires the capability host with the filesystem and shell providers")
class LostNode(remote.RemoteNodes):
    async def asyncSetUp(self):
        await super().asyncSetUp()
        await self.machines.close()
        self.fence = LabFence(self.nodes)
        self.machines = await self.controller(self.fence, FencingPolicy(frozenset({"network", "credentials"})))

    async def controller(self, fencing, policy):
        machines = RemoteComputers(self.root / "controller", self.nodes, connect_seconds=10, seal_seconds=3,
                                   ssl=controller_context(self.ca["crt_path"], self.controller_identity), fencing=fencing, fencing_policy=policy)
        await machines.start()
        self.addAsyncCleanup(machines.close)
        host, port = machines.address.rsplit(":", 1)
        # Each node reaches the controller only through its proxy.
        for name in ("node-a", "node-b"):
            if fencing is not None and name not in fencing.proxies:
                proxy = Proxy((host, int(port)))
                fencing.proxies[name] = proxy
                self.addAsyncCleanup(proxy.close)
                proxy.port = await proxy.start()
        start, nodes = self.nodes.start, self.nodes

        async def via_proxy(order):
            name = nodes.holder.get(order.machine_id) if order.resume else (order.target or nodes.start_target or "node-a")
            nodes.holder[order.machine_id] = name
            wire = order.to_wire()
            if fencing is not None:
                wire["controller"] = f"127.0.0.1:{fencing.proxies[name].port}"
            nodes.log.append({"node": name, "order": wire})
            await nodes.send(name, {"op": "start", "order": wire})

        async def authenticate(order, attestation, peer=None):
            # The host's credentials: a revoked node is never accepted again.
            return fencing is None or nodes.holder.get(order.machine_id) not in fencing.revoked

        self.nodes.start = via_proxy
        self.nodes.authenticate = authenticate
        self.broker.transport = machines
        self.broker.provider = machines
        machines.bind(self.broker)
        return machines

    async def write_then_lose(self):
        """Seal on node-a by a planned move to node-b, write more on node-b, partition node-b."""
        await self.turn(self.alice, [["write_file", {"path": "report.txt", "content": "sealed figures"}]])
        await self.broker.grant_access(self.admin, self.desk, self.operator.initiator, {"computer.transfer"}, session_id=self.operator.session_id)
        moved = await self.broker.transfer(self.operator, self.desk, "drain-a", target="node-b")
        self.assertEqual(moved.exclusion.kind, "stopped")
        lease, _ = await self.turn(self.alice, [["write_file", {"path": "unsealed.txt", "content": "after the seal"}]])
        self.nodes.processes["node-b"].send_signal(signal.SIGSTOP)
        self.addCleanup(lambda: self.nodes.processes["node-b"].poll() is None and self.nodes.processes["node-b"].send_signal(signal.SIGCONT))
        return lease

    async def test_a_partitioned_writer_is_excluded_and_never_returns_through_a_managed_path(self):
        lost = await self.write_then_lose()
        done = await self.broker.transfer(self.operator, self.desk, "recover-b", target="node-a")
        self.assertEqual((done.state, done.exclusion.kind), ("completed", "fenced"))
        self.assertEqual(len(self.fence.calls), 1)
        # Repeating the move returns the same record; the backend is not asked again.
        self.assertEqual(await self.broker.transfer(self.operator, self.desk, "recover-b", target="node-a"), done)
        self.assertEqual(len(self.fence.calls), 1)
        record = self.machines.volumes.state(lost.allocation)
        self.assertEqual(record["transfers"]["recover-b"]["kind"], "fenced")
        self.assertIn(lost.machine_id, record["retired"])
        # The computer resumes from its last seal on node-a; the abandoned write is gone, as accepted.
        _, outputs = await self.turn(self.alice, [["read_text_file", {"path": "report.txt"}], ["list_directory", {"path": "."}]])
        self.assertEqual(self.text(outputs[0]), "sealed figures")
        self.assertNotIn("unsealed.txt", self.text(outputs[1]))
        self.assertEqual(self.nodes.log[-1]["node"], "node-a")
        # Node-b runs again: its proxy is closed, its credentials revoked, its order retired.
        refusals = len(self.machines.refusals)
        self.nodes.processes["node-b"].send_signal(signal.SIGCONT)
        old = next(row["order"] for row in self.nodes.log if row["order"]["machine_id"] == lost.machine_id)
        await self.nodes.send("node-b", {"op": "replay", "order": {**old, "controller": self.machines.address}})
        for _ in range(100):
            if len(self.machines.refusals) > refusals:
                break
            await asyncio.sleep(0.05)
        self.assertGreater(len(self.machines.refusals), refusals)
        self.assertEqual(self.machines.volumes.state(lost.allocation)["writer"]["machine"], self.nodes.log[-1]["order"]["machine_id"])
        # The old lease grants no tool call.
        with self.assertRaises((CapabilityUnavailable, PermissionError)):
            async with self.broker.tools(self.runtime.capabilities, self.alice, lost) as bound:
                pass

    async def test_stale_unbound_and_timeout_proofs_leave_the_computer_closed(self):
        lost = await self.write_then_lose()
        for variant, code in (("stale", "fence_stale"), ("unbound", "fence_unbound"), ("timeout-only", "fence_not_exclusion")):
            self.fence.variant = variant
            with self.assertRaises(CapabilityUnavailable):
                await self.broker.transfer(self.operator, self.desk, "recover-b", target="node-a")
            self.assertEqual(self.machines.refusals[-1]["code"], code)
            status = await self.broker.transfer_status(self.operator, self.desk, "recover-b")
            self.assertEqual((status.state, status.exclusion), ("fencing", None))
            with self.assertRaises(CapabilityUnavailable):
                await self.broker.attach(self.alice, self.desk)
        # The same transfer kept one challenge across the refused attempts.
        self.assertEqual(len(set(self.fence.calls)), 1)
        self.fence.variant = "good"
        done = await self.broker.transfer(self.operator, self.desk, "recover-b", target="node-a")
        self.assertEqual(done.exclusion.kind, "fenced")

    async def test_a_topology_without_reliable_fencing_stays_closed(self):
        await self.machines.close()
        self.machines = await self.controller(None, FencingPolicy(None))
        await self.write_then_lose()
        with self.assertRaises(CapabilityUnavailable):
            await self.broker.transfer(self.operator, self.desk, "recover-b", target="node-a")
        status = await self.broker.transfer_status(self.operator, self.desk, "recover-b")
        self.assertEqual((status.state, status.exclusion), ("fencing", None))
        with self.assertRaises(CapabilityUnavailable):
            await self.broker.attach(self.alice, self.desk)


# Only this class's scenarios: the two-node harness's own tests run in test_remote_computers.
for _name in [name for name in vars(remote.RemoteNodes) if name.startswith("test_")]:
    setattr(LostNode, _name, None)


if __name__ == "__main__":
    unittest.main()
