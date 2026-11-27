"""Local-only walkthrough of one agent-owned computer shared with revocable principals; Python 3.11+.

Requires SQLAlchemy asyncio and aiosqlite. The machine is an in-memory fixture:
no VM, network, model or identity provider is involved.
"""
import asyncio
import hashlib
import time
from pathlib import Path
from tempfile import TemporaryDirectory

from sqlalchemy.ext.asyncio import create_async_engine

from openagent_core import CapabilityCatalog, CapabilityUnavailable, ExecutionContext, PrincipalRef
from openagent_core.computer_tasks import (
    COMPUTER_OPERATE,
    COMPUTER_READ,
    ComputerConnection,
    ComputerExclusion,
    ComputerTask,
    TaskComputerBroker,
)

# The machine's server declares what each tool does. The host reviewed it.
TOOLS = [
    {"name": "read", "input_schema": {}, "classification": "read_only"},
    {"name": "write", "input_schema": {}, "classification": "mutating"},
]


class DemoPolicy:
    """Everyone acts for themselves inside the tenant. Only `admin` decides who may enter."""

    async def authorize(self, context, action, resource, *, audience=()):
        if action.startswith("computer.access.") and context.initiator.subject_id != "admin":
            return False
        return resource.tenant_id == context.tenant_id and all(p == context.initiator for p in audience)


class DemoMachines:
    """One note per allocation stands in for a disk. A real provider owns machines and volumes."""

    def __init__(self):
        self.broker = None
        self.generations = {}
        self.notes = {}

    async def ensure(self, allocation):
        machine = "machine-" + allocation.key[:12]
        self.generations.setdefault(machine, 1)
        return machine

    async def connection(self, allocation, machine):
        return ComputerConnection(machine, machine, self.generations[machine], time.time() + 60)

    async def catalog(self, context, selectors):
        row = {"server": "notes", "version": "1", "catalog_digest": "0" * 64, "tools": TOOLS}
        return {
            "servers": [
                {**row, "host_id": machine, "generation": generation}
                for machine, generation in self.generations.items()
            ]
        }

    async def call(self, context, scope, name, arguments):
        # The device edge admits each caller through the broker with its own enrollment.
        lease = await self.broker.admit_target(context, scope["host_id"], scope["generation"])
        if name == "write":
            self.notes[lease.allocation] = arguments["text"]
        return self.notes.get(lease.allocation, "")

    async def exclude(self, allocation, transfer):
        # A real host returns this only after its storage authority excluded the previous writer.
        return ComputerExclusion("stopped", hashlib.sha256(transfer.transfer_id.encode()).hexdigest())

    async def place(self, allocation, transfer):
        machine = "machine-" + allocation.key[:12] + "-" + transfer.target
        self.generations.setdefault(machine, (transfer.source_generation or 0) + 1)
        return machine


async def main():
    with TemporaryDirectory(prefix="openagent-computer-demo-") as directory:
        engine = create_async_engine("sqlite+aiosqlite:///" + str(Path(directory) / "computers.sqlite3"))
        machines, policy = DemoMachines(), DemoPolicy()
        broker = machines.broker = TaskComputerBroker(
            engine, policy, machines, machines, reviewed_servers=("notes",)
        )
        catalog = CapabilityCatalog(policy)

        def context(name, session):
            principal = PrincipalRef("demo-authority", "tenant-a", name)
            return ExecutionContext(principal, principal, principal, session, "agent-a", (principal,))

        async def call(bound, name, **arguments):
            tool = next(tool for tool in await catalog.discover(bound) if tool.name == name)
            return await catalog.call_tool(tool.tool_ref, arguments, bound)

        admin, operator = context("admin", "administration"), context("operator", "operations")
        alice, bob, carol = context("alice", "room-1"), context("bob", "room-2"), context("carol", "room-3")
        # The agent owns the computer, so every admitted room and initiator opens the same one.
        agent = PrincipalRef("demo-authority", "tenant-a", "agent-a", "agent")
        desk = ComputerTask("workspace", "desk", "base-1", owner=agent)
        try:
            await broker.initialize()
            await broker.grant_access(admin, desk, alice.initiator, COMPUTER_OPERATE, session_id="room-1")
            # Bob may read what the machine declares read-only, and nothing else.
            await broker.grant_access(admin, desk, bob.initiator, COMPUTER_READ, session_id="room-2")
            await broker.grant_access(admin, desk, operator.initiator, {"computer.transfer"}, session_id="operations")

            await broker.provision(alice, desk)
            lease = await broker.attach(alice, desk)
            async with broker.tools(catalog, alice, lease) as working:
                await call(working, "write", text="drafted in room-1")
                seen = await broker.current_lease(bob, desk)
                async with broker.tools(catalog, bob, seen) as reading:
                    print("bob reads:", await call(reading, "read"))
                    print("bob is offered:", [tool.name for tool in await catalog.discover(reading)])
                    scope = {"host_id": seen.host_id, "generation": seen.generation, "server": "notes",
                             "catalog_digest": "0" * 64}
                    try:
                        await broker.call(reading, scope, "write", {"text": "overwritten"})
                    except PermissionError:
                        print("bob writes: denied")
                print("same computer:", seen.machine_id == lease.machine_id)
                try:
                    await broker.current_lease(carol, desk)
                except CapabilityUnavailable:
                    print("carol: no access")
                await broker.revoke_access(admin, desk, bob.initiator, session_id="room-2")
                try:
                    await broker.current_lease(bob, desk)
                except PermissionError:
                    print("bob after revocation: denied")
                print("alice continues:", await call(working, "read"))

            moved = await broker.transfer(operator, desk, "move-1", target="host-b")
            print("moved:", moved.state, moved.exclusion.kind)
            reopened = await broker.attach(alice, desk)
            async with broker.tools(catalog, alice, reopened) as working:
                print("after the move:", await call(working, "read"))
            print("epoch advanced:", reopened.epoch > lease.epoch)
        finally:
            await engine.dispose()


if __name__ == "__main__":
    asyncio.run(main())
