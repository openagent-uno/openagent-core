"""One computer per logical owner, delegated to revocable principals and moved under a durable fence."""

import asyncio
import hashlib
import os
import unittest
from contextlib import AsyncExitStack
from dataclasses import replace
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest import mock
from uuid import uuid4

import sqlalchemy as sa
from sqlalchemy.ext.asyncio import create_async_engine

from openagent_core import Runtime, RuntimeServices, RuntimeSettings, computer_interaction
from openagent_core.capabilities import CapabilityCatalog, CapabilityUnavailable
from openagent_core.computer_interaction import ComputerInputBusy, ComputerInteraction
from openagent_core.computer_tasks import (
    COMPUTER_CONTROL,
    COMPUTER_OPERATE,
    COMPUTER_READ,
    COMPUTER_VIEW,
    ComputerAllocation,
    ComputerConnection,
    ComputerExclusion,
    ComputerTask,
    ComputerTransfer,
    TaskComputerBroker,
    invocation_class,
)
from openagent_core.contracts import (
    CATALOG_PARTITION_PREFIX,
    ExecutionContext,
    IdempotencyConflict,
    PrincipalRef,
    canonical_json,
)

# Each server declares the effect of its tools, as a reviewed machine image does.
DESKTOP = {
    "name": "computer",
    "input_schema": {
        "type": "object",
        "required": ["action"],
        "properties": {
            "action": {
                "type": "string",
                "enum": ["get_screenshot", "mouse_move", "left_click", "key", "type"],
            }
        },
    },
    "classification": "mutating",
    "classification_by_argument": {"action": {"get_screenshot": "read_only"}},
    "_meta": {"openagent/liveMedia": "openagent-video/1"},
}
FILES = [
    {"name": "read", "input_schema": {}, "classification": "read_only"},
    {"name": "write", "input_schema": {}, "classification": "mutating"},
]
# A server the host never reviewed. Its own claim to be read-only proves nothing.
PLUGIN = [{"name": "peek", "input_schema": {}, "classification": "read_only"}]
REVIEWED = ("desktop", "files")


class Policy:
    """Host policy: tenant-local callers, an audience of the caller, one access administrator."""

    def __init__(self):
        self.denied = set()

    async def authorize(self, context, action, resource, *, audience=()):
        who = context.initiator.subject_id
        if action.startswith("computer.access.") and who != "admin":
            return False
        return (
            (who, action) not in self.denied
            and resource.tenant_id == context.tenant_id
            and all(person == context.initiator for person in audience)
        )

    async def validate(self, context):
        return context.delegation_id == "task-grant"


class Desks:
    """Fixture infrastructure. Its device edge admits every call through the broker.

    A volume follows its allocation between machines. Every enrolled machine
    advertises itself, so a retired one could be chosen if the broker allowed it.
    """

    def __init__(self, clock):
        self.clock = clock
        self.broker = None
        self.machines = {}
        self.disks = {}
        self.calls = []
        self.admitted = []
        self.before_return = None
        self.proof = None
        self.placed = []
        self.frames = asyncio.Queue()
        self.producers = 0

    async def ensure(self, allocation):
        await asyncio.sleep(0)
        machine = "desk-" + allocation.key
        self.machines.setdefault(machine, [allocation, 1])
        self.disks.setdefault(allocation.key, {"note": "", "typed": []})
        return machine

    async def connection(self, allocation, machine):
        owner, generation = self.machines[machine]
        if owner != allocation:
            raise PermissionError("Missing enrollment")
        return ComputerConnection(machine, machine, generation, self.clock() + 30)

    def restart(self, machine):
        """The same disk comes back under a new attested generation."""
        self.machines[machine][1] += 1

    async def catalog(self, context, selectors):
        rows = []
        for machine, (_, generation) in self.machines.items():
            row = {"host_id": machine, "generation": generation, "version": "1", "catalog_digest": "a" * 64}
            rows += [
                {**row, "server": "desktop", "tools": [DESKTOP]},
                {**row, "server": "files", "tools": FILES},
                {**row, "server": "plugin", "tools": PLUGIN},
            ]
        return {"servers": rows}

    async def call(self, context, scope, name, arguments):
        lease = await self.broker.admit_target(context, scope["host_id"], scope["generation"])
        if self.machines[lease.machine_id][1] != scope["generation"]:
            raise PermissionError("Stale device generation")
        self.calls.append((context.initiator.subject_id, lease.machine_id, name))
        self.admitted.append(scope.get("admission"))
        if self.before_return:
            await self.before_return()
        disk = self.disks[lease.allocation]
        if name == "write":
            disk["note"] = arguments["text"]
            return "saved"
        if name in {"read", "peek"}:
            return disk["note"]
        if arguments["action"] == "type":
            disk["typed"].append(arguments["text"])
        return {"machine": lease.machine_id, "note": disk["note"], "typed": list(disk["typed"]), "isError": False}

    async def read(self, context, scope, uri):
        lease = await self.broker.admit_target(context, scope["host_id"], scope["generation"])
        self.calls.append((context.initiator.subject_id, lease.machine_id, uri))
        self.admitted.append(scope.get("admission"))
        return {"contents": [{"uri": uri, "mimeType": "text/html;profile=mcp-app", "text": "<p>view</p>"}]}

    async def stream(self, context, scope, name, options):
        """One encoder per viewer. The test releases each frame."""
        lease = await self.broker.admit_target(context, scope["host_id"], scope["generation"])
        self.calls.append((context.initiator.subject_id, lease.machine_id, "stream"))
        self.admitted.append(scope.get("admission"))
        self.producers += 1
        try:
            yield {"type": "config", "machine": lease.machine_id, **options}
            while (frame := await self.frames.get()) is not None:
                yield {"type": "frame", "seq": frame}
        finally:
            self.producers -= 1

    async def exclude(self, allocation, transfer):
        if self.proof is None:
            raise CapabilityUnavailable("The previous writer is not yet excluded")
        return self.proof

    async def place(self, allocation, transfer):
        machine = "desk-" + allocation.key + "-" + (transfer.target or "next")
        if machine not in self.machines:
            self.machines[machine] = [allocation, (transfer.source_generation or 0) + 1]
            self.placed.append(machine)
        return machine


def released_task_table():
    """The task table exactly as published before an owner could be named."""
    return sa.Table(
        "oa_computer_task",
        sa.MetaData(),
        sa.Column("allocation", sa.String(64), primary_key=True),
        sa.Column("tenant", sa.String(200), nullable=False),
        sa.Column("owner", sa.Text, nullable=False),
        sa.Column("agent", sa.String(200), nullable=False),
        sa.Column("project", sa.String(200), nullable=False),
        sa.Column("task", sa.String(200), nullable=False),
        sa.Column("base_version", sa.String(200), nullable=False),
        sa.Column("machine_id", sa.String(256), unique=True),
        sa.Column("host_id", sa.String(256), unique=True),
        sa.Column("generation", sa.BigInteger),
        sa.Column("epoch", sa.BigInteger, nullable=False),
        sa.Column("expires_at", sa.Float),
        sa.Column("state", sa.String(16), nullable=False),
    )


class OwnedComputers(unittest.IsolatedAsyncioTestCase):
    database = None

    async def asyncSetUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory()))
        self.engine = create_async_engine(
            self.database or "sqlite+aiosqlite:///" + str(self.root / "computers.db")
        )
        self.addAsyncCleanup(self.engine.dispose)
        self.now = 100.0
        self.tenant = uuid4().hex
        self.policy = Policy()
        self.fleet = Desks(lambda: self.now)
        self.broker = await self.worker()
        self.catalog = CapabilityCatalog(self.policy)
        self.agent = PrincipalRef("verified", self.tenant, "agent", "agent")
        self.desk = ComputerTask("project", "desk", "snapshot-7", owner=self.agent)
        self.admin = self.context("admin", "administration")

    async def worker(self, **options):
        """Another process over the same database and fleet."""
        options.setdefault("reviewed_servers", REVIEWED)
        broker = TaskComputerBroker(
            self.engine,
            self.policy,
            self.fleet,
            self.fleet,
            delegations=self.policy,
            clock=lambda: self.now,
            **options,
        )
        await broker.initialize()
        self.fleet.broker = broker
        return broker

    def context(self, user, session=None):
        p = PrincipalRef("verified", self.tenant, user)
        return ExecutionContext(p, p, p, session or "room-" + user, "agent", (p,))

    async def admit(self, context, actions, **options):
        return await self.broker.grant_access(
            self.admin, self.desk, context.initiator, actions, session_id=context.session_id, **options
        )

    async def start(self, context, task=None):
        await self.broker.provision(context, task or self.desk)
        return await self.broker.attach(context, task or self.desk)

    async def use(self, bound, name, **arguments):
        tool = next(t for t in await self.catalog.discover(bound) if t.name == name)
        return await self.catalog.call_tool(tool.tool_ref, arguments, bound)

    @staticmethod
    def scope(lease, server):
        """The exact selectors a mounted source presents to the broker."""
        return {
            "host_id": lease.host_id,
            "generation": lease.generation,
            "server": server,
            "catalog_digest": "a" * 64,
        }

    async def test_narrower_rights_reach_exactly_their_declared_surface(self):
        people = {
            "alice": COMPUTER_OPERATE,
            "dave": COMPUTER_VIEW,
            "erin": {"computer.read:files", "computer.publish"},
            "frank": {"computer.read:files/read", "computer.publish"},
            "gina": COMPUTER_READ,
            "ivan": COMPUTER_OPERATE | {"computer.read:files"},
        }
        contexts = {name: self.context(name) for name in people}
        for name, actions in people.items():
            await self.admit(contexts[name], actions)
        first = await self.start(contexts["alice"])
        hugo = self.context("hugo")
        await self.admit(hugo, {"computer.publish"})
        with self.assertRaises(PermissionError):
            await self.broker.current_lease(hugo, self.desk)
        async with AsyncExitStack() as stack:
            bound, seen = {}, {}
            for name, context in contexts.items():
                lease = await self.broker.current_lease(context, self.desk)
                bound[name] = await stack.enter_async_context(self.broker.tools(self.catalog, context, lease))
                seen[name] = sorted(tool.name for tool in await self.catalog.discover(bound[name]))
            self.assertEqual(
                seen,
                {
                    "alice": ["computer", "peek", "read", "write"],
                    "dave": ["computer"],
                    "erin": ["read"],
                    "frank": ["read"],
                    "gina": ["computer", "read"],
                    "ivan": ["computer", "peek", "read", "write"],
                },
            )
            await self.use(bound["alice"], "write", text="minutes")
            self.assertEqual(self.fleet.admitted, [None])

            # Capture and declared reads pass, and the device is told what was admitted.
            self.assertEqual((await self.use(bound["dave"], "computer", action="get_screenshot"))["note"], "minutes")
            for reader in ("erin", "frank", "gina"):
                self.assertEqual(await self.use(bound[reader], "read"), "minutes")
            self.assertEqual((await self.use(bound["gina"], "computer", action="get_screenshot"))["typed"], [])
            self.assertEqual(self.fleet.admitted[1:], [{"ceiling": "read_only"}] * 5)

            # Everything else is refused at dispatch, whatever reference or scope is presented.
            reached = list(self.fleet.calls)
            for refused in (
                lambda: self.use(bound["dave"], "computer", action="type", text="x"),
                lambda: self.use(bound["dave"], "computer", action="get_screenshot", path="/tmp/shot"),
                lambda: self.use(bound["gina"], "computer", action="type", text="x"),
                lambda: self.broker.call(bound["dave"], self.scope(first, "files"), "read", {}),
                lambda: self.broker.call(bound["dave"], self.scope(first, "files"), "write", {"text": "x"}),
                lambda: self.broker.call(bound["erin"], self.scope(first, "files"), "write", {"text": "x"}),
                lambda: self.broker.call(bound["erin"], self.scope(first, "desktop"), "computer", {"action": "get_screenshot"}),
                lambda: self.broker.call(bound["gina"], self.scope(first, "plugin"), "peek", {}),
                lambda: self.broker.read(bound["frank"], self.scope(first, "files"), "ui://files/view"),
                lambda: self.broker.read(bound["erin"], self.scope(first, "desktop"), "ui://desktop/view"),
            ):
                with self.assertRaises(PermissionError):
                    await refused()
            self.assertEqual(self.fleet.calls, reached)
            self.assertEqual(self.fleet.disks[first.allocation], {"note": "minutes", "typed": []})
            # A declared interface resource is a read of its whole server.
            await self.broker.read(bound["erin"], self.scope(first, "files"), "ui://files/view")
            self.assertEqual(self.fleet.calls[-1], ("erin", first.machine_id, "ui://files/view"))
            self.assertEqual(self.fleet.admitted[-1], {"ceiling": "read_only"})

            # Host policy still decides live: an operator it stops trusting keeps only its reads.
            reference = next(t.tool_ref for t in await self.catalog.discover(bound["ivan"]) if t.name == "write")
            self.policy.denied.add(("ivan", "computer.use"))
            with self.assertRaises(CapabilityUnavailable):
                await self.catalog.call_tool(reference, {"text": "late"}, bound["ivan"])
            with self.assertRaises(PermissionError):
                await self.broker.call(bound["ivan"], self.scope(first, "files"), "write", {"text": "late"})
            self.assertEqual(await self.broker.call(bound["ivan"], self.scope(first, "files"), "read", {}), "minutes")
            self.assertEqual(self.fleet.disks[first.allocation]["note"], "minutes")

        # A broker that names no reviewed server gives narrower rights nothing at all.
        strict = await self.worker(reviewed_servers=())
        for name in ("dave", "erin", "gina"):
            lease = await strict.current_lease(contexts[name], self.desk)
            with self.assertRaises(CapabilityUnavailable):
                async with strict.tools(self.catalog, contexts[name], lease):
                    self.fail("An unreviewed machine served a principal without ordinary use")
        lease = await strict.current_lease(contexts["alice"], self.desk)
        async with strict.tools(self.catalog, contexts["alice"], lease) as operating:
            self.assertEqual(await self.use(operating, "read"), "minutes")

    def test_a_declared_effect_is_read_conservatively(self):
        computer = {"classification": "mutating", "classification_by_argument": {"action": {"get_screenshot": "read_only"}}}
        self.assertEqual(invocation_class(computer, {"action": "get_screenshot"}), "read_only")
        self.assertEqual(invocation_class(computer, {"action": "type"}), "mutating")
        self.assertEqual(invocation_class(computer, {}), "mutating")
        self.assertEqual(invocation_class({"classification": "read_only"}, {}), "read_only")
        overlapping = {
            "classification": "read_only",
            "classification_by_argument": {"mode": {"view": "read_only"}, "target": {"disk": "mutating"}},
        }
        self.assertEqual(invocation_class(overlapping, {"mode": "view", "target": "disk"}), "mutating")
        for malformed in (
            {},
            {"classification": "harmless"},
            {"classification": "read_only", "classification_by_argument": []},
            {"classification": "read_only", "classification_by_argument": {"mode": "view"}},
            {"classification": "read_only", "classification_by_argument": {"mode": {"view": "harmless"}}},
            None,
        ):
            self.assertEqual(invocation_class(malformed, {"mode": "view"}), "mutating", malformed)

    async def test_revocation_ends_references_handles_and_media_already_presented(self):
        alice, dave = self.context("alice"), self.context("dave")
        await self.admit(alice, COMPUTER_OPERATE)
        await self.admit(dave, COMPUTER_VIEW)
        await self.start(alice)
        runtime = Runtime(RuntimeSettings("agent"), RuntimeServices(object(), None, self.policy, owns_store=False))
        viewer = ComputerInteraction(runtime)
        lease = await self.broker.current_lease(dave, self.desk)
        async with self.broker.tools(runtime.capabilities, dave, lease) as bound:
            (target,) = await viewer.targets(bound)
            self.assertEqual(target["live_media"], "openagent-video/1")
            capture = {"tool_ref": target["tool_ref"], "action": "get_screenshot"}
            self.assertEqual((await viewer.interact(bound, capture))["typed"], [])
            media = viewer.stream(bound, target["tool_ref"], {"fps": 10})
            self.assertEqual((await anext(media))["type"], "config")
            self.fleet.frames.put_nowait(0)
            self.assertEqual(await anext(media), {"type": "frame", "seq": 0})
            self.assertEqual(self.fleet.admitted[-1], {"ceiling": "read_only"})
            self.assertEqual(self.fleet.producers, 1)

            await self.broker.revoke_access(self.admin, self.desk, dave.initiator, session_id=dave.session_id)
            # A frame the encoder already produced never leaves, and the encoder is released.
            self.fleet.frames.put_nowait(1)
            with self.assertRaises((PermissionError, CapabilityUnavailable)):
                await anext(media)
            self.assertEqual(self.fleet.producers, 0)
            reached = len(self.fleet.calls)
            for attempt in (
                lambda: viewer.interact(bound, capture),
                lambda: anext(viewer.stream(bound, target["tool_ref"], {"fps": 10})),
                lambda: self.broker.call(bound, self.scope(lease, "desktop"), "computer", {"action": "get_screenshot"}),
                lambda: anext(self.broker.stream(bound, self.scope(lease, "desktop"), "computer", {})),
            ):
                with self.assertRaises((PermissionError, CapabilityUnavailable)):
                    await attempt()

            # Admitting the principal again does not revive what was presented before.
            await self.admit(dave, COMPUTER_VIEW)
            for attempt in (
                lambda: viewer.interact(bound, capture),
                lambda: anext(viewer.stream(bound, target["tool_ref"], {"fps": 10})),
                lambda: anext(self.broker.stream(bound, self.scope(lease, "desktop"), "computer", {})),
            ):
                with self.assertRaises(CapabilityUnavailable):
                    await attempt()
            self.assertEqual(len(self.fleet.calls), reached)
        fresh = await self.broker.current_lease(dave, self.desk)
        async with self.broker.tools(runtime.capabilities, dave, fresh) as bound:
            (target,) = await viewer.targets(bound)
            media = viewer.stream(bound, target["tool_ref"], {"fps": 10})
            self.assertEqual((await anext(media))["type"], "config")
            await media.aclose()
        self.assertEqual(self.fleet.producers, 0)

    async def test_live_media_needs_capture_and_is_rechecked_while_idle(self):
        alice, dave, erin = self.context("alice"), self.context("dave"), self.context("erin")
        await self.admit(alice, COMPUTER_OPERATE)
        await self.admit(dave, COMPUTER_VIEW)
        await self.admit(erin, COMPUTER_READ)
        first = await self.start(alice)
        runtime = Runtime(RuntimeSettings("agent"), RuntimeServices(object(), None, self.policy, owns_store=False))
        viewer = ComputerInteraction(runtime)
        async with AsyncExitStack() as stack:
            operating = await stack.enter_async_context(self.broker.tools(runtime.capabilities, alice, first))
            # Running turns on a computer does not include watching it.
            desktop = next(t for t in await runtime.capabilities.discover(operating) if t.name == "computer")
            with self.assertRaises(PermissionError):
                await anext(viewer.stream(operating, desktop.tool_ref, {"fps": 10}))
            reading = await stack.enter_async_context(
                self.broker.tools(runtime.capabilities, erin, await self.broker.current_lease(erin, self.desk))
            )
            (target,) = await viewer.targets(reading)
            with self.assertRaises(PermissionError):
                await anext(viewer.stream(reading, target["tool_ref"], {"fps": 10}))

            watching = await stack.enter_async_context(
                self.broker.tools(runtime.capabilities, dave, await self.broker.current_lease(dave, self.desk))
            )
            # Media belongs to the desktop, whatever tool a scope names.
            with self.assertRaises((PermissionError, CapabilityUnavailable)):
                await anext(self.broker.stream(watching, self.scope(first, "files"), "read", {}))
            self.assertEqual(self.fleet.producers, 0)
            (target,) = await viewer.targets(watching)
            with mock.patch.object(computer_interaction, "_STREAM_AUTHORIZATION_INTERVAL_SECONDS", 0.01):
                media = viewer.stream(watching, target["tool_ref"], {"fps": 10})
                self.assertEqual((await anext(media))["type"], "config")
                waiting = asyncio.create_task(anext(media))
                await asyncio.sleep(0.05)
                self.assertFalse(waiting.done())
                # Host policy withdraws capture while the encoder has nothing to send.
                self.policy.denied.add(("dave", "computer.viewer.capture"))
                with self.assertRaises((PermissionError, CapabilityUnavailable)):
                    await asyncio.wait_for(waiting, 2)
            self.assertEqual(self.fleet.producers, 0)
            # The operator's own work was never interrupted.
            self.assertEqual(await self.broker.admit_target(operating, first.host_id, first.generation), first)

    async def test_every_admitted_principal_and_room_opens_the_same_computer(self):
        alice, bob, carol = (self.context(name) for name in ("alice", "bob", "carol"))
        for member in (alice, bob):
            await self.admit(member, COMPUTER_OPERATE)
        self.assertEqual(
            ComputerAllocation.for_context(alice, self.desk), ComputerAllocation.for_context(bob, self.desk)
        )
        first, second = await asyncio.gather(self.start(alice), self.start(bob))
        self.assertEqual(len(self.fleet.machines), 1)
        for field in ("allocation", "machine_id", "host_id", "generation", "epoch"):
            self.assertEqual(getattr(first, field), getattr(second, field), field)
        self.assertEqual((first.access, second.access), (1, 1))
        self.assertNotEqual(first.partition, second.partition)
        async with AsyncExitStack() as stack:
            a = await stack.enter_async_context(self.broker.tools(self.catalog, alice, first))
            b = await stack.enter_async_context(self.broker.tools(self.catalog, bob, second))
            self.assertEqual(await self.use(a, "write", text="quarterly plan"), "saved")
            self.assertEqual(await self.use(b, "read"), "quarterly plan")
            reference = next(t.tool_ref for t in await self.catalog.discover(a) if t.name == "read")
            with self.assertRaises(CapabilityUnavailable):
                await self.catalog.call_tool(reference, {}, b)
            with self.assertRaises(CapabilityUnavailable):
                await stack.enter_async_context(self.broker.tools(self.catalog, bob, first))
            for attempt in (self.broker.provision, self.broker.attach, self.broker.current_lease):
                with self.assertRaises(CapabilityUnavailable):
                    await attempt(carol, self.desk)
            # A grant never replaces the host's own decision about this caller.
            self.policy.denied.add(("alice", "computer.use"))
            with self.assertRaises(PermissionError):
                await self.broker.current_lease(alice, self.desk)
            with self.assertRaises(PermissionError):
                await self.broker.admit_target(a, first.host_id, first.generation)
            self.assertFalse(await self.catalog.discover(a))
            self.assertEqual(await self.use(b, "read"), "quarterly plan")
        self.assertEqual({who for who, _, _ in self.fleet.calls}, {"alice", "bob"})
        self.assertFalse(self.broker._mounts)

    async def test_another_tenant_with_the_same_names_gets_another_computer(self):
        alice = self.context("alice")
        await self.admit(alice, COMPUTER_OPERATE)
        first = await self.start(alice)
        elsewhere = uuid4().hex

        def foreign(user, session):
            p = PrincipalRef("verified", elsewhere, user)
            return ExecutionContext(p, p, p, session, "agent", (p,))

        their_admin, their_alice = foreign("admin", "administration"), foreign("alice", "room-alice")
        their_desk = replace(self.desk, owner=PrincipalRef("verified", elsewhere, "agent", "agent"))
        await self.broker.grant_access(
            their_admin, their_desk, their_alice.initiator, COMPUTER_OPERATE, session_id="room-alice"
        )
        second = await self.start(their_alice, their_desk)
        self.assertNotEqual(first.allocation, second.allocation)
        self.assertNotEqual(first.machine_id, second.machine_id)
        async with AsyncExitStack() as stack:
            a = await stack.enter_async_context(self.broker.tools(self.catalog, alice, first))
            b = await stack.enter_async_context(self.broker.tools(self.catalog, their_alice, second))
            await self.use(a, "write", text="tenant one")
            self.assertEqual(await self.use(b, "read"), "")
            # Naming the other tenant's owner, or holding its lease, opens nothing.
            with self.assertRaises(PermissionError):
                await self.broker.attach(their_alice, self.desk)
            with self.assertRaises(PermissionError):
                await self.broker.grant_access(their_admin, self.desk, their_alice.initiator, COMPUTER_VIEW)
            with self.assertRaises(CapabilityUnavailable):
                await stack.enter_async_context(self.broker.tools(self.catalog, their_alice, first))
            self.assertEqual(await self.use(a, "read"), "tenant one")
        self.assertEqual(
            sorted(self.fleet.calls),
            sorted([("alice", first.machine_id, "write"), ("alice", second.machine_id, "read"),
                    ("alice", first.machine_id, "read")]),
        )

    async def test_revoking_one_principal_never_disturbs_another(self):
        alice, bob = self.context("alice"), self.context("bob")
        for member in (alice, bob):
            await self.admit(member, COMPUTER_OPERATE)
        first, second = await self.start(alice), await self.start(bob)
        async with AsyncExitStack() as stack:
            a = await stack.enter_async_context(self.broker.tools(self.catalog, alice, first))
            b = await stack.enter_async_context(self.broker.tools(self.catalog, bob, second))
            await self.use(a, "write", text="draft")

            async def revoke():
                self.fleet.before_return = None
                await self.broker.revoke_access(
                    self.admin, self.desk, bob.initiator, session_id=bob.session_id
                )

            # The device already answered; the result is withheld from the closed principal.
            self.fleet.before_return = revoke
            with self.assertRaises(PermissionError):
                await self.use(b, "read")
            self.assertEqual(self.fleet.calls[-1], ("bob", second.machine_id, "read"))
            self.assertFalse(await self.catalog.discover(b))
            for attempt in (self.broker.attach, self.broker.current_lease):
                with self.assertRaises(PermissionError):
                    await attempt(bob, self.desk)
            reached = len(self.fleet.calls)

            self.assertEqual(await self.use(a, "read"), "draft")
            self.assertEqual(await self.broker.admit_target(a, first.host_id, first.generation), first)
            self.assertEqual((await self.broker._row(first.allocation))["epoch"], first.epoch)

            again = await self.admit(bob, COMPUTER_OPERATE)
            self.assertEqual((again.state, again.generation), ("granted", 3))
            # A later decision never revives a lease issued under an earlier one.
            self.assertFalse(await self.catalog.discover(b))
            with self.assertRaises(CapabilityUnavailable):
                await self.broker.admit_target(b, second.host_id, second.generation)
            self.assertEqual(len(self.fleet.calls), reached + 1)
            fresh = await self.broker.attach(bob, self.desk)
            self.assertEqual(
                (fresh.machine_id, fresh.epoch, fresh.access), (first.machine_id, first.epoch, 3)
            )
            renewed = await stack.enter_async_context(self.broker.tools(self.catalog, bob, fresh))
            self.assertEqual(await self.use(renewed, "read"), "draft")

    async def test_a_session_decision_overrides_the_one_for_every_session(self):
        alice = self.context("alice")
        await self.admit(alice, COMPUTER_OPERATE)
        await self.start(alice)
        carol = self.context("carol", "room-one")
        elsewhere = replace(carol, session_id="room-two")
        everywhere = await self.broker.grant_access(self.admin, self.desk, carol.initiator, COMPUTER_VIEW)
        self.assertIsNone(everywhere.session_id)
        one = await self.broker.current_lease(carol, self.desk)
        self.assertEqual((one.visitor, one.access), (everywhere.visitor, 1))
        self.assertEqual(await self.broker.current_lease(elsewhere, self.desk), one)

        closed = await self.broker.revoke_access(
            self.admin, self.desk, carol.initiator, session_id="room-two"
        )
        self.assertEqual((closed.state, closed.session_id), ("revoked", "room-two"))
        with self.assertRaises(PermissionError):
            await self.broker.current_lease(elsewhere, self.desk)
        self.assertEqual(await self.broker.current_lease(carol, self.desk), one)

        exact = await self.broker.grant_access(
            self.admin,
            self.desk,
            carol.initiator,
            COMPUTER_CONTROL,
            session_id="room-one",
            expires_at=self.now + 10,
        )
        narrowed = await self.broker.current_lease(carol, self.desk)
        self.assertEqual((narrowed.visitor, narrowed.access), (exact.visitor, exact.generation))
        with self.assertRaises(CapabilityUnavailable):
            async with self.broker.tools(self.catalog, carol, one):
                self.fail("A lease issued under the broader decision was admitted")
        async with self.broker.tools(self.catalog, carol, narrowed) as bound:
            await self.broker.authorize_viewer_action(bound, narrowed, capture=False)
            self.now += 11
            with self.assertRaises(PermissionError):
                await self.broker.authorize_viewer_action(bound, narrowed, capture=True)
        with self.assertRaises(PermissionError):
            await self.broker.current_lease(carol, self.desk)

    async def test_each_action_needs_both_its_grant_and_host_policy(self):
        alice, dave, mallory = (self.context(name) for name in ("alice", "dave", "mallory"))
        await self.admit(alice, COMPUTER_OPERATE)
        await self.start(alice)
        self.assertEqual((await self.admit(dave, COMPUTER_VIEW)).generation, 1)
        lease = await self.broker.current_lease(dave, self.desk)
        for refused in (
            lambda: self.broker.attach(dave, self.desk),
            lambda: self.broker.provision(dave, self.desk),
            lambda: self.broker.suspend(dave, self.desk, lease),
            lambda: self.broker.revoke(dave, self.desk),
            lambda: self.broker.transfer(dave, self.desk, "move-1"),
            lambda: self.broker.read_checkpoint(dave, self.desk, "review"),
        ):
            with self.assertRaises(PermissionError):
                await refused()
        async with self.broker.tools(self.catalog, dave, lease) as bound:
            await self.broker.authorize_viewer_action(bound, lease, capture=True)
            with self.assertRaises(PermissionError):
                await self.broker.authorize_viewer_action(bound, lease, capture=False)
            self.policy.denied.add(("dave", "computer.viewer.capture"))
            with self.assertRaises(PermissionError):
                await self.broker.authorize_viewer_action(bound, lease, capture=True)
            self.policy.denied.clear()

        # Only the host's access administrator decides, and only inside its tenant.
        with self.assertRaises(PermissionError):
            await self.broker.grant_access(mallory, self.desk, mallory.initiator, COMPUTER_OPERATE)
        with self.assertRaises(PermissionError):
            await self.broker.revoke_access(mallory, self.desk, alice.initiator, session_id="room-alice")
        with self.assertRaises(PermissionError):
            await self.broker.access(dave, self.desk)
        outsider = PrincipalRef("verified", uuid4().hex, "eve")
        with self.assertRaises(PermissionError):
            await self.broker.grant_access(self.admin, self.desk, outsider, COMPUTER_VIEW)
        with self.assertRaises(PermissionError):
            await self.broker.provision(alice, replace(self.desk, owner=outsider))
        for actions in ((), "computer.use", {"computer.access.grant"}, {"shell"}):
            with self.assertRaises(ValueError):
                await self.broker.grant_access(self.admin, self.desk, dave.initiator, actions)
        with self.assertRaises(ValueError):
            await self.broker.grant_access(self.admin, self.desk, self.agent, COMPUTER_VIEW)
        with self.assertRaises(ValueError):
            await self.admit(dave, COMPUTER_VIEW, expires_at=self.now)

        self.assertEqual((await self.admit(dave, COMPUTER_VIEW)).generation, 1)
        self.assertEqual(await self.broker.current_lease(dave, self.desk), lease)
        wider = await self.admit(dave, COMPUTER_CONTROL)
        self.assertEqual((wider.generation, wider.actions), (2, COMPUTER_CONTROL))
        listed = await self.broker.access(self.admin, self.desk)
        self.assertEqual(
            {(entry.principal.subject_id, entry.session_id, entry.state) for entry in listed},
            {("alice", "room-alice", "granted"), ("dave", "room-dave", "granted")},
        )
        page = await self.broker.access(self.admin, self.desk, limit=1)
        self.assertEqual(page + await self.broker.access(self.admin, self.desk, after=page[0].visitor), listed)
        self.assertEqual({who for who, _, _ in self.fleet.calls}, set())

    async def test_reattachment_on_another_worker_fences_old_leases_and_keeps_grants(self):
        alice, bob = self.context("alice"), self.context("bob")
        await self.admit(alice, COMPUTER_OPERATE)
        await self.admit(bob, COMPUTER_CONTROL)
        first = await self.start(alice)
        seen = await self.broker.current_lease(bob, self.desk)
        other = await self.worker()
        self.assertEqual(await other.current_lease(bob, self.desk), seen)
        async with AsyncExitStack() as stack:
            a = await stack.enter_async_context(self.broker.tools(self.catalog, alice, first))
            b = await stack.enter_async_context(self.broker.tools(self.catalog, bob, seen))
            await self.use(a, "write", text="kept across restarts")
            self.assertTrue(await other.disconnected(first))
            for bound, lease in ((a, first), (b, seen)):
                with self.assertRaises(CapabilityUnavailable):
                    await self.broker.admit_target(bound, lease.host_id, lease.generation)
            with self.assertRaises(CapabilityUnavailable):
                await self.broker.current_lease(bob, self.desk)
            with self.assertRaises(CapabilityUnavailable):
                await other.attach(alice, self.desk)
            self.fleet.restart(first.machine_id)
            resumed = await other.attach(alice, self.desk)
            self.assertFalse(await self.broker.disconnected(first))
            self.assertEqual((resumed.allocation, resumed.machine_id), (first.allocation, first.machine_id))
            self.assertGreater(resumed.generation, first.generation)
            self.assertGreater(resumed.epoch, first.epoch)
            self.assertEqual(resumed.access, first.access)
            reopened = await self.broker.current_lease(bob, self.desk)
            self.assertEqual((reopened.epoch, reopened.access), (resumed.epoch, seen.access))
            for bound, lease in ((a, first), (b, seen)):
                with self.assertRaises(CapabilityUnavailable):
                    await self.broker.admit_target(bound, lease.host_id, lease.generation)
            c = await stack.enter_async_context(other.tools(self.catalog, alice, resumed))
            self.assertEqual(await self.use(c, "read"), "kept across restarts")

        restarted = await self.worker()
        self.assertEqual(
            {entry.principal.subject_id for entry in await restarted.access(self.admin, self.desk)},
            {"alice", "bob"},
        )
        self.assertEqual(await restarted.current_lease(bob, self.desk), reopened)
        self.now += 31
        with self.assertRaises(CapabilityUnavailable):
            await restarted.current_lease(bob, self.desk)

    async def test_released_records_keep_their_identity_and_are_shared_only_by_opt_in(self):
        alice, bob = self.context("alice"), self.context("bob")
        personal = ComputerTask("project", "notes", "snapshot-7")
        # The published derivation, written out so that changing it cannot pass unnoticed.
        key = hashlib.sha256(
            canonical_json((alice.initiator.key, "agent", "project", "notes")).encode()
        ).hexdigest()
        allocation = ComputerAllocation.for_context(alice, personal)
        self.assertEqual(allocation.key, key)
        self.assertEqual(allocation, ComputerAllocation.for_context(bob, replace(personal, owner=alice.initiator)))

        engine = self.engine
        if self.database is None:
            engine = create_async_engine("sqlite+aiosqlite:///" + str(self.root / "released.db"))
            self.addAsyncCleanup(engine.dispose)
        released = released_task_table()
        async with engine.begin() as con:
            await con.run_sync(released.metadata.create_all)
            await con.execute(
                released.insert().values(
                    allocation=key,
                    tenant=self.tenant,
                    owner=alice.initiator.key,
                    agent="agent",
                    project="project",
                    task="notes",
                    base_version="snapshot-7",
                    machine_id="desk-" + key,
                    epoch=0,
                    state="offline",
                )
            )
        self.fleet.machines["desk-" + key] = [allocation, 1]
        self.fleet.disks[key] = {"note": "written before the upgrade", "typed": []}
        broker = TaskComputerBroker(engine, self.policy, self.fleet, self.fleet, clock=lambda: self.now)
        await broker.initialize()
        self.fleet.broker = broker
        async with engine.connect() as con:
            names = await con.run_sync(lambda sync: set(sa.inspect(sync).get_table_names()))
        self.assertLessEqual(
            {"oa_computer_task", "oa_computer_access", "oa_computer_transfer", "oa_computer_control"}, names
        )

        lease = await broker.attach(alice, personal)
        self.assertEqual(lease.partition, f"computer-{key}-1")
        self.assertEqual((lease.visitor, lease.access), (None, 0))
        shared = replace(personal, owner=alice.initiator)
        self.assertEqual(await broker.attach(alice, shared), lease)
        async with broker.tools(self.catalog, alice, lease) as bound:
            self.assertEqual(await self.use(bound, "read"), "written before the upgrade")
            for task in (personal, shared):
                with self.assertRaises(CapabilityUnavailable):
                    await broker.attach(bob, task)
            with self.assertRaises(CapabilityUnavailable):
                async with broker.tools(self.catalog, bob, lease):
                    self.fail("Another principal used the owner's lease")

            await broker.grant_access(
                self.admin, shared, bob.initiator, COMPUTER_OPERATE, session_id=bob.session_id
            )
            guest = await broker.attach(bob, shared)
            self.assertEqual(
                (guest.allocation, guest.machine_id, guest.epoch), (key, lease.machine_id, lease.epoch)
            )
            async with broker.tools(self.catalog, bob, guest) as visiting:
                self.assertEqual(await self.use(visiting, "read"), "written before the upgrade")
            with self.assertRaises(CapabilityUnavailable):
                await broker.attach(bob, personal)
            self.assertEqual(await broker.admit_target(bound, lease.host_id, lease.generation), lease)

    async def test_a_move_keeps_the_computer_closed_until_the_host_proves_exclusion(self):
        alice, bob = self.context("alice"), self.context("bob")
        operator = self.context("operator", "operations")
        await self.admit(alice, COMPUTER_OPERATE)
        await self.admit(bob, COMPUTER_CONTROL)
        await self.admit(operator, {"computer.transfer"})
        first = await self.start(alice)
        seen = await self.broker.current_lease(bob, self.desk)
        async with AsyncExitStack() as stack:
            a = await stack.enter_async_context(self.broker.tools(self.catalog, alice, first))
            await self.use(a, "write", text="moved with its disk")
            with self.assertRaises(CapabilityUnavailable):
                await self.broker.transfer(operator, self.desk, "move-1", target="host-b")
            pending = await self.broker.transfer_status(operator, self.desk, "move-1")
            self.assertEqual(
                (pending.state, pending.epoch, pending.source_machine, pending.exclusion, pending.machine_id),
                ("fencing", first.epoch + 1, first.machine_id, None, None),
            )

            # Neither waiting nor a reconnecting machine reopens a fenced computer.
            self.now += 31
            self.fleet.restart(first.machine_id)
            with self.assertRaises(CapabilityUnavailable):
                await self.broker.admit_target(a, first.host_id, first.generation)
            for member in (alice, bob):
                with self.assertRaises(CapabilityUnavailable):
                    await self.broker.current_lease(member, self.desk)
            with self.assertRaises(CapabilityUnavailable):
                await self.broker.attach(alice, self.desk)
            with self.assertRaises(IdempotencyConflict):
                await self.broker.transfer(operator, self.desk, "move-2", target="host-b")
            with self.assertRaises(IdempotencyConflict):
                await self.broker.transfer(operator, self.desk, "move-1", target="host-c")
            self.assertFalse(self.fleet.placed)

            # A restarted coordinator repeats the same transition once the host can attest.
            self.fleet.proof = ComputerExclusion("fenced", hashlib.sha256(b"storage map 41").hexdigest())
            coordinator = await self.worker()
            done = await coordinator.transfer(operator, self.desk, "move-1", target="host-b")
            self.assertEqual(
                (done.state, done.exclusion, done.epoch, done.target),
                ("completed", self.fleet.proof, first.epoch + 1, "host-b"),
            )
            self.assertNotEqual(done.machine_id, first.machine_id)
            self.assertEqual(await coordinator.transfer(operator, self.desk, "move-1", target="host-b"), done)
            self.assertEqual(await self.broker.transfer_status(operator, self.desk, "move-1"), done)
            self.assertEqual(self.fleet.placed, [done.machine_id])

            # The previous placement and its generation never return.
            self.assertFalse(await coordinator.disconnected(first))
            with self.assertRaises(CapabilityUnavailable):
                await coordinator.admit_target(a, first.host_id, first.generation)
            self.fleet.machines[done.machine_id][1] = first.generation
            with self.assertRaises(CapabilityUnavailable):
                await coordinator.attach(alice, self.desk)
            self.fleet.machines[done.machine_id][1] = first.generation + 1
            moved = await coordinator.attach(alice, self.desk)
            self.assertEqual((moved.allocation, moved.machine_id), (first.allocation, done.machine_id))
            self.assertGreater(moved.epoch, done.epoch)
            self.assertEqual(moved.access, first.access)
            again = await coordinator.current_lease(bob, self.desk)
            self.assertEqual((again.machine_id, again.access), (done.machine_id, seen.access))
            b = await stack.enter_async_context(coordinator.tools(self.catalog, alice, moved))
            self.assertEqual(await self.use(b, "read"), "moved with its disk")
            self.assertEqual(self.fleet.calls[-1], ("alice", done.machine_id, "read"))

    async def test_an_unproven_move_can_be_aborted_but_its_generation_stays_fenced(self):
        alice, operator = self.context("alice"), self.context("operator", "operations")
        await self.admit(alice, COMPUTER_OPERATE)
        await self.admit(operator, {"computer.transfer"})
        first = await self.start(alice)
        with self.assertRaises(CapabilityUnavailable):
            await self.broker.transfer(operator, self.desk, "move-1")
        aborted = await self.broker.abort_transfer(operator, self.desk, "move-1")
        self.assertEqual((aborted.state, aborted.machine_id), ("aborted", None))
        self.assertEqual(await self.broker.abort_transfer(operator, self.desk, "move-1"), aborted)
        self.fleet.proof = ComputerExclusion("stopped", "b" * 64)
        with self.assertRaises(CapabilityUnavailable):
            await self.broker.transfer(operator, self.desk, "move-1")
        with self.assertRaises(CapabilityUnavailable):
            await self.broker.attach(alice, self.desk)
        self.fleet.restart(first.machine_id)
        back = await self.broker.attach(alice, self.desk)
        self.assertEqual(back.machine_id, first.machine_id)
        self.assertGreater(back.epoch, aborted.epoch)
        self.assertFalse(self.fleet.placed)

        # A provider without placement hooks cannot move anything.
        static = SimpleNamespace(ensure=self.fleet.ensure, connection=self.fleet.connection)
        fixed = TaskComputerBroker(self.engine, self.policy, static, self.fleet, clock=lambda: self.now)
        with self.assertRaises(CapabilityUnavailable):
            await fixed.transfer(operator, self.desk, "move-3")
        self.assertEqual(await self.broker.current_lease(alice, self.desk), back)
        with self.assertRaises(CapabilityUnavailable):
            await self.broker.abort_transfer(operator, self.desk, "move-3")

    async def test_concurrent_coordinators_open_one_move_at_a_time(self):
        alice, operator = self.context("alice"), self.context("operator", "operations")
        await self.admit(alice, COMPUTER_OPERATE)
        await self.admit(operator, {"computer.transfer"})
        first = await self.start(alice)
        self.fleet.proof = ComputerExclusion("stopped", "c" * 64)
        other = await self.worker()
        results = await asyncio.gather(
            self.broker.transfer(operator, self.desk, "move-b", target="host-b"),
            other.transfer(operator, self.desk, "move-c", target="host-c"),
            other.transfer(operator, self.desk, "move-b", target="host-b"),
            return_exceptions=True,
        )
        moves = {r.transfer_id: r for r in results if isinstance(r, ComputerTransfer)}
        self.assertTrue(moves)
        for result in results:
            # A coordinator either reports the one recorded outcome of its ID or is refused.
            self.assertIsInstance(result, (ComputerTransfer, IdempotencyConflict, CapabilityUnavailable))
            if isinstance(result, ComputerTransfer):
                self.assertEqual(result, moves[result.transfer_id])
                self.assertEqual(result.state, "completed")
        self.assertEqual(len({move.epoch for move in moves.values()}), len(moves))
        self.assertEqual(sorted(self.fleet.placed), sorted(move.machine_id for move in moves.values()))
        row = await self.broker._row(first.allocation)
        self.assertEqual((row["state"], row["host_id"]), ("offline", None))
        self.assertIn(row["machine_id"], self.fleet.placed)
        self.assertEqual(row["generation"], first.generation)

    async def test_an_opt_in_hold_lets_one_participant_change_the_computer_at_a_time(self):
        alice, bob = self.context("alice"), self.context("bob")
        await self.admit(alice, COMPUTER_OPERATE | COMPUTER_CONTROL)
        await self.admit(bob, COMPUTER_CONTROL)
        first = await self.start(alice)
        held = await self.worker(control_hold_seconds=5)
        seen = await held.current_lease(bob, self.desk)

        def busy(result):
            self.assertTrue(result["isError"])
            receipt = result["structuredContent"]
            self.assertEqual(
                (receipt["error_type"], receipt["effects"], receipt["retry_allowed"]),
                ("computer_input_busy", "none", True),
            )
            return receipt["retry_after_seconds"]

        async with AsyncExitStack() as stack:
            a = await stack.enter_async_context(held.tools(self.catalog, alice, first))
            b = await stack.enter_async_context(held.tools(self.catalog, bob, seen))
            # Any change takes direction, a file write as much as a keystroke.
            self.assertEqual(await self.use(a, "write", text="one"), "saved")
            reached = len(self.fleet.calls)
            self.assertEqual(busy(await self.use(b, "computer", action="type", text="x")), 5)
            with self.assertRaises(ComputerInputBusy):
                await held.authorize_viewer_action(b, seen, capture=False)
            self.assertEqual(len(self.fleet.calls), reached)
            # Watching and reading are never held back, for either of them.
            self.assertEqual((await self.use(b, "computer", action="get_screenshot"))["note"], "one")
            await held.authorize_viewer_action(b, seen, capture=True)
            self.assertEqual(await self.use(a, "read"), "one")

            # The holder hands direction on before its hold lapses.
            self.assertTrue(await held.release_control(a, first))
            self.assertFalse(await held.release_control(a, first))
            self.assertEqual((await self.use(b, "computer", action="type", text="x"))["typed"], ["x"])
            self.assertEqual(busy(await self.use(a, "write", text="two")), 5)
            self.assertEqual(self.fleet.disks[first.allocation]["note"], "one")
            # An idle hold lapses by itself.
            self.now += 6
            self.assertEqual(await self.use(a, "write", text="two"), "saved")
            self.now += 6
            await held.authorize_viewer_action(b, seen, capture=False)
            self.assertEqual(busy(await self.use(a, "write", text="three")), 5)
            # Closing the holder's session frees the computer for the others at once.
            await held.revoke_access(self.admin, self.desk, bob.initiator, session_id=bob.session_id)
            self.assertEqual(await self.use(a, "write", text="three"), "saved")
            # Each change of holder raised the epoch the device edge is given.
            controls = [admitted["control"] for admitted in self.fleet.admitted if admitted and "control" in admitted]
            self.assertEqual(controls, [1, 2, 3, 5])

            # Without the option the released behavior applies: nothing is arbitrated.
            await self.admit(bob, COMPUTER_CONTROL)
            again = await self.broker.current_lease(bob, self.desk)
            self.catalog = CapabilityCatalog(self.policy)
            plain = await stack.enter_async_context(self.broker.tools(self.catalog, alice, first))
            c = await stack.enter_async_context(self.broker.tools(self.catalog, bob, again))
            self.assertEqual((await self.use(c, "computer", action="type", text="y"))["typed"], ["x", "y"])
            self.assertEqual(await self.use(plain, "write", text="four"), "saved")
            self.assertEqual(self.fleet.admitted[-2:], [None, None])
        with self.assertRaises(ValueError):
            TaskComputerBroker(self.engine, self.policy, self.fleet, self.fleet, control_hold_seconds=0)


    async def test_a_running_call_ends_when_its_caller_loses_access_or_direction(self):
        from openagent_core.runtime import _current_run

        alice, bob = self.context("alice"), self.context("bob")
        await self.admit(alice, COMPUTER_OPERATE | COMPUTER_CONTROL)
        await self.admit(bob, COMPUTER_OPERATE | COMPUTER_CONTROL)
        first = await self.start(alice)
        held = await self.worker(control_hold_seconds=5, running_recheck_seconds=0.02)
        seen = await held.current_lease(bob, self.desk)
        started, ended = asyncio.Event(), []

        async def long_job():
            started.set()
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                ended.append(self.fleet.calls[-1])
                raise

        async with AsyncExitStack() as stack:
            a = await stack.enter_async_context(held.tools(self.catalog, alice, first))
            b = await stack.enter_async_context(held.tools(self.catalog, bob, seen))

            # Revoking a visitor stops the command it is running on the device.
            self.fleet.before_return = long_job
            job = asyncio.create_task(self.use(b, "write", text="from bob"))
            await asyncio.wait_for(started.wait(), 5)
            await held.revoke_access(self.admin, self.desk, bob.initiator, session_id=bob.session_id)
            with self.assertRaises(PermissionError):
                await asyncio.wait_for(job, 5)
            self.assertEqual(ended, [("bob", first.machine_id, "write")])
            self.assertEqual(self.fleet.disks[first.allocation]["note"], "")

            # A person takes direction from a running turn, and the turn's change stops.
            started.clear()
            token = _current_run.set("run-1")
            try:
                turn = asyncio.create_task(self.use(a, "computer", action="type", text="turn"))
            finally:
                _current_run.reset(token)
            await asyncio.wait_for(started.wait(), 5)
            self.fleet.before_return = None
            await held.authorize_viewer_action(a, first, capture=False)
            with self.assertRaises(CapabilityUnavailable) as stopped:
                await asyncio.wait_for(turn, 5)
            self.assertIn("outcome is unknown", str(stopped.exception))
            self.assertEqual(ended[-1], ("alice", first.machine_id, "computer"))
            self.assertEqual(self.fleet.disks[first.allocation]["typed"], [])

            # A person's own long change keeps direction past the idle hold.
            started.clear()
            self.fleet.before_return = long_job
            mine = asyncio.create_task(self.use(a, "write", text="long"))
            await asyncio.wait_for(started.wait(), 5)
            self.fleet.before_return = None
            self.now += 6
            await asyncio.sleep(0.1)
            await self.admit(bob, COMPUTER_CONTROL)
            again = await held.current_lease(bob, self.desk)
            with self.assertRaises(ComputerInputBusy):
                await held.authorize_viewer_action(
                    replace(bob, scopes=bob.scopes + (CATALOG_PARTITION_PREFIX + again.partition,)), again, capture=False
                )
            mine.cancel()
            await asyncio.gather(mine, return_exceptions=True)
        with self.assertRaises(ValueError):
            TaskComputerBroker(self.engine, self.policy, self.fleet, self.fleet, running_recheck_seconds=0)

    async def test_a_restored_authority_reopens_every_computer_above_a_host_floor(self):
        alice, bob = self.context("alice"), self.context("bob")
        operator = self.context("operator", "operations")
        await self.admit(alice, COMPUTER_OPERATE | COMPUTER_CONTROL)
        await self.admit(bob, COMPUTER_CONTROL)
        await self.admit(operator, {"computer.transfer"})
        held = await self.worker(control_hold_seconds=5)
        first = await self.start(alice)
        other = ComputerTask("project", "other", "snapshot-7", owner=self.agent)
        await self.broker.grant_access(self.admin, other, operator.initiator, {"computer.transfer"}, session_id=operator.session_id)
        await self.broker.grant_access(self.admin, other, alice.initiator, COMPUTER_OPERATE, session_id=alice.session_id)
        moving = await self.start(alice, other)
        with self.assertRaises(CapabilityUnavailable):
            await held.transfer(operator, other, "move-1")
        async with held.tools(self.catalog, alice, first) as a:
            await self.use(a, "write", text="before")
        self.assertEqual(self.fleet.admitted[-1], {"control": 1})

        floor = 1_800_000_000_000
        with self.assertRaises(ValueError):
            await held.reopen_after_restore(0)
        await held.reopen_after_restore(floor)
        # Every lease handed out before is closed, and no epoch below the floor is issued again.
        with self.assertRaises(CapabilityUnavailable):
            await held.current_lease(alice, self.desk)
        for lease in (first, moving):
            with self.assertRaises(CapabilityUnavailable):
                await held.admit_target(self.context("x"), lease.host_id, lease.generation)
        self.fleet.restart(first.machine_id)
        again = await held.attach(alice, self.desk)
        self.assertGreater(again.epoch, floor)
        self.catalog = CapabilityCatalog(self.policy)
        async with held.tools(self.catalog, alice, again) as a:
            self.assertEqual(await self.use(a, "write", text="after"), "saved")
        self.assertGreater(self.fleet.admitted[-1]["control"], floor)

        # An open transfer resumes where it stopped.
        self.fleet.proof = ComputerExclusion("stopped", hashlib.sha256(b"sealed").hexdigest())
        done = await held.transfer(operator, other, "move-1")
        self.assertEqual(done.state, "completed")
        self.assertGreater(done.epoch, floor)
        # Repeating it with the same floor still closes every lease and only moves epochs forward.
        await held.reopen_after_restore(floor)
        row = await held._row(again.allocation)
        self.assertEqual((row["state"], row["epoch"]), ("offline", again.epoch + 1))

    async def test_a_revocation_racing_a_change_leaves_no_hold_behind(self):
        alice, bob = self.context("alice"), self.context("bob")
        await self.admit(alice, COMPUTER_OPERATE | COMPUTER_CONTROL)
        await self.admit(bob, COMPUTER_OPERATE | COMPUTER_CONTROL)
        first = await self.start(alice)
        held = await self.worker(control_hold_seconds=5)
        seen = await held.current_lease(bob, self.desk)
        direct = held._direct

        async def revoked_meanwhile(context, key):
            # The revocation commits after bob's standing was checked and before he takes direction.
            held._direct = direct
            await held.revoke_access(self.admin, self.desk, bob.initiator, session_id=bob.session_id)
            return await direct(context, key)

        async with held.tools(self.catalog, alice, first) as a, held.tools(self.catalog, bob, seen) as b:
            held._direct = revoked_meanwhile
            with self.assertRaises(PermissionError):
                await self.use(b, "write", text="from bob")
            self.assertEqual(self.fleet.disks[first.allocation]["note"], "")
            # Bob keeps no direction, so the owner changes the computer at once.
            self.assertEqual(await self.use(a, "write", text="from alice"), "saved")
            await held.authorize_viewer_action(a, first, capture=False)

@unittest.skipUnless(os.getenv("OPENAGENT_TEST_POSTGRES_URL"), "Requires a dedicated PostgreSQL")
class PostgresOwnedComputers(OwnedComputers):
    database = os.getenv("OPENAGENT_TEST_POSTGRES_URL")
