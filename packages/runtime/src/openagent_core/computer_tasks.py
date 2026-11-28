"""Host-facing task computer allocations and generation-fenced remote catalog access."""

from __future__ import annotations

import asyncio
import hashlib
import json
import math
import re
import time
from collections import OrderedDict
from contextlib import asynccontextmanager
from dataclasses import dataclass, field, replace
from typing import Protocol
from uuid import uuid4

import sqlalchemy as sa
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert

from openagent_core.capabilities import CapabilityUnavailable
from openagent_core.computer_capacity import _initialize_computer_schema
from openagent_core.computer_interaction import ComputerInputBusy, desktop_action, desktop_tool
from openagent_core.contracts import (
    CATALOG_PARTITION_PREFIX,
    AuthorizationDenied,
    ExecutionContext,
    IdempotencyConflict,
    PrincipalRef,
    ResourceRef,
    canonical_json,
    require_authorized,
)
from openagent_core.remote_mcp import RemoteMcpRegistry
from openagent_core.remote_mcp import catalog as remote_catalog
from openagent_core.runtime import current_run_id

schema = sa.MetaData()
tasks = sa.Table(
    "oa_computer_task",
    schema,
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
# One durable decision per delegated principal and session. A null session
# covers every session of that principal. The generation fences every lease
# issued under an earlier decision. A row never authorizes by itself.
grants = sa.Table(
    "oa_computer_access",
    schema,
    sa.Column("allocation", sa.String(64), primary_key=True),
    sa.Column("visitor", sa.String(64), primary_key=True),
    sa.Column("tenant", sa.String(200), nullable=False),
    sa.Column("principal", sa.Text, nullable=False),
    sa.Column("session_id", sa.Text),
    sa.Column("actions", sa.Text, nullable=False),
    sa.Column("generation", sa.BigInteger, nullable=False),
    sa.Column("state", sa.String(16), nullable=False),
    sa.Column("expires_at", sa.Float),
    sa.Column("granted_by", sa.Text, nullable=False),
)
# The logical record of one move between placements. The task row's state and
# epoch admit a single open transfer. Physical exclusion is the host's proof.
transfers = sa.Table(
    "oa_computer_transfer",
    schema,
    sa.Column("allocation", sa.String(64), primary_key=True),
    sa.Column("transfer", sa.String(200), primary_key=True),
    sa.Column("target", sa.String(200)),
    sa.Column("state", sa.String(16), nullable=False),
    sa.Column("epoch", sa.BigInteger, nullable=False),
    sa.Column("source_state", sa.String(16), nullable=False),
    sa.Column("source_machine", sa.String(256), nullable=False),
    sa.Column("source_host", sa.String(256)),
    sa.Column("source_generation", sa.BigInteger),
    sa.Column("exclusion", sa.String(16)),
    sa.Column("evidence_sha256", sa.String(64)),
    sa.Column("exclusion_epoch", sa.BigInteger),
    sa.Column("machine_id", sa.String(256)),
)
# Who currently directs a computer shared by several principals and turns. The
# epoch grows whenever direction passes to another holder, so a device can
# refuse a change admitted under an earlier holder. Rows are never deleted.
controls = sa.Table(
    "oa_computer_control",
    schema,
    sa.Column("allocation", sa.String(64), primary_key=True),
    sa.Column("holder", sa.String(64), nullable=False),
    sa.Column("kind", sa.String(16), nullable=False),
    sa.Column("epoch", sa.BigInteger, nullable=False),
    sa.Column("expires_at", sa.Float, nullable=False),
)

# Named owners, delegated access and fenced moves. Hosts can test for it.
COMPUTER_OWNERSHIP_API_VERSION = 1

_PARTITION = re.compile(
    r"computer-([a-f0-9]{64})-([1-9][0-9]{0,18})(?:-([a-f0-9]{64})-([1-9][0-9]{0,18}))?"
)
_HOST_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.:@-]{0,255}")
_SHA256 = re.compile(r"[a-f0-9]{64}")
_READ_SELECTOR = re.compile(
    r"computer\.read:[A-Za-z0-9][A-Za-z0-9_.-]{0,127}(?:/[A-Za-z0-9][A-Za-z0-9_.-]{0,127})?"
)

# Actions a durable grant may name. Managing access is never delegable.
# `computer.use` is ordinary execution of every tool the machine exposes.
# `computer.read` admits only invocations a reviewed server declares read-only
# and may be narrowed as `computer.read:<server>` or `computer.read:<server>/<tool>`.
# The viewer actions admit only the desktop's capture or its direct input.
COMPUTER_ACTIONS = frozenset(
    {
        "computer.provision",
        "computer.attach",
        "computer.use",
        "computer.read",
        "computer.publish",
        "computer.suspend",
        "computer.revoke",
        "computer.transfer",
        "computer.checkpoint",
        "computer.review",
        "computer.viewer.capture",
        "computer.viewer.input",
    }
)
COMPUTER_VIEW = frozenset({"computer.viewer.capture", "computer.publish"})
COMPUTER_CONTROL = COMPUTER_VIEW | {"computer.viewer.input"}
COMPUTER_READ = frozenset({"computer.read", "computer.publish"})
COMPUTER_OPERATE = frozenset(
    {"computer.provision", "computer.attach", "computer.use", "computer.publish", "computer.checkpoint"}
)
_CLASSES = {"read_only": 0, "idempotent": 1, "mutating": 2}


def invocation_class(tool, arguments):
    """Resolve the declared effect of one exact invocation, most restrictive first.

    A catalog row may declare `classification` and, for a tool that multiplexes
    reads and changes behind one argument, `classification_by_argument`.
    Anything missing, unknown or malformed counts as mutating.
    """
    if not isinstance(tool, dict) or not isinstance(arguments, dict):
        return "mutating"
    declared = tool.get("classification")
    base = declared if isinstance(declared, str) and declared in _CLASSES else "mutating"
    rules = tool.get("classification_by_argument", {})
    if not isinstance(rules, dict):
        return "mutating"
    matched = []
    for argument, values in rules.items():
        if not isinstance(values, dict):
            return "mutating"
        value = arguments.get(argument)
        if isinstance(value, str) and value in values:
            if not isinstance(values[value], str) or values[value] not in _CLASSES:
                return "mutating"
            matched.append(values[value])
    return max(matched, key=_CLASSES.__getitem__) if matched else base


def _can_read(tool):
    """Whether some invocation of a declared tool is read-only."""
    if invocation_class(tool, {}) == "read_only":
        return True
    rules = tool.get("classification_by_argument")
    return isinstance(rules, dict) and any(
        isinstance(values, dict) and "read_only" in values.values() for values in rules.values()
    )


def _bounded(value, limit=200):
    return isinstance(value, str) and bool(value.strip()) and len(value.encode()) <= limit


def _visitor(principal, session_id):
    return hashlib.sha256(canonical_json([principal.key, session_id]).encode()).hexdigest()


def _controller(context, kind, *, principal=None, session_id=None):
    """Who directs a computer: one principal and session, as a person or as a turn."""
    identity = [(principal or context.initiator).key, session_id or context.session_id, kind]
    return hashlib.sha256(canonical_json(identity).encode()).hexdigest()


def _principal(key):
    try:
        return PrincipalRef(**json.loads(key))
    except (TypeError, ValueError) as exc:
        raise CapabilityUnavailable("The computer has no valid principal record") from exc


def _delegate(context, allocation, principal, session_id):
    if not isinstance(principal, PrincipalRef) or principal.tenant_id != context.tenant_id:
        raise AuthorizationDenied("Computer access stays within the caller's tenant")
    if principal == allocation.owner:
        raise ValueError("The logical owner needs no delegated access")
    if session_id is not None and not _bounded(session_id, 300):
        raise ValueError("Invalid session identity")
    return _visitor(principal, session_id)


@dataclass(frozen=True)
class _Admission:
    """The caller's standing on one computer: its logical owner or a current grant."""

    visitor: str | None = None
    access: int = 0
    actions: frozenset | None = None

    @property
    def binding(self):
        return self.visitor, self.access

    def names(self, action):
        if self.actions is None or action in self.actions:
            return True
        return action == "computer.read" and any(a.startswith("computer.read:") for a in self.actions)

    def reads(self, server, tool=None):
        if self.actions is None or "computer.read" in self.actions:
            return True
        prefix = "computer.read:" + str(server)
        return prefix in self.actions or (tool is not None and prefix + "/" + str(tool) in self.actions)

    def require(self, action):
        if not self.names(action):
            raise AuthorizationDenied(f"Not authorized for {action}")
        return self.binding


@dataclass(frozen=True)
class ComputerTask:
    project: str
    task: str
    base_version: str
    # The logical owner, named by trusted host code only. None keeps the
    # historic identity owned by the authenticated initiator.
    owner: PrincipalRef | None = None

    def __post_init__(self):
        if not all(_bounded(value) for value in (self.project, self.task, self.base_version)):
            raise ValueError("A computer task requires bounded project, task and base version IDs")
        if self.owner is not None and not isinstance(self.owner, PrincipalRef):
            raise TypeError("A computer owner must be a verified principal")


@dataclass(frozen=True)
class ComputerAllocation:
    key: str
    owner: PrincipalRef
    agent: str
    task: ComputerTask

    @classmethod
    def for_context(cls, context, task):
        if not isinstance(context, ExecutionContext) or not isinstance(task, ComputerTask):
            raise TypeError("An authenticated context and computer task are required")
        if any(len(value.encode()) > 200 for value in (context.tenant_id, context.agent_id)):
            raise ValueError("Invalid tenant or agent identity")
        owner = task.owner or context.initiator
        if owner.tenant_id != context.tenant_id:
            raise AuthorizationDenied("A computer and its caller must share one tenant")
        # An initiator-owned computer is the case where the owner is the
        # caller. Stored allocations depend on this exact derivation.
        identity = (owner.key, context.agent_id, task.project, task.task)
        return cls(
            hashlib.sha256(canonical_json(identity).encode()).hexdigest(),
            owner,
            context.agent_id,
            replace(task, owner=None),
        )


class ComputerUnavailable(CapabilityUnavailable):
    """The run's computer could not be reached or started.

    Carries the public code ``computer_unavailable``: the person sees that
    the computer (not the model provider) is unavailable, and a host does not
    retry the run elsewhere on that account."""

    public_code = "computer_unavailable"


@dataclass(frozen=True)
class _StoredAllocation:
    """The identity of an assignment known only by its key (trusted host operations)."""

    key: str


@dataclass(frozen=True)
class ComputerConnection:
    machine_id: str
    host_id: str
    generation: int
    expires_at: float


@dataclass(frozen=True)
class ComputerLease:
    allocation: str
    epoch: int
    machine_id: str
    host_id: str
    generation: int
    # A delegated principal's lease names its durable grant and generation.
    # The logical owner keeps the historic two-part partition.
    visitor: str | None = None
    access: int = 0
    owner: PrincipalRef | None = field(default=None, compare=False, repr=False)

    @property
    def partition(self):
        partition = f"computer-{self.allocation}-{self.epoch}"
        return partition if self.visitor is None else f"{partition}-{self.visitor}-{self.access}"


@dataclass(frozen=True)
class ComputerAccess:
    """One durable access decision. Listing it grants nothing."""

    visitor: str
    principal: PrincipalRef
    session_id: str | None
    actions: frozenset
    generation: int
    state: str
    expires_at: float | None


@dataclass(frozen=True)
class ComputerExclusion:
    """A host's durable attestation that the previous placement can no longer write.

    `fenced` means the storage and network authority excluded the previous
    writer without its cooperation. `stopped` means the host observed the
    machine stopped and sealed its volume, as in a planned move.

    `epoch` is the highest admission epoch the storage side recorded for
    this computer. It outlives the authority database, so after that database
    is restored to an earlier point or lost, the next placement is activated
    above every epoch already issued instead of reusing one.
    """

    kind: str
    evidence_sha256: str
    epoch: int = 0

    def __post_init__(self):
        if self.kind not in {"fenced", "stopped"}:
            raise ValueError("Unknown exclusion proof")
        if not isinstance(self.evidence_sha256, str) or not _SHA256.fullmatch(self.evidence_sha256):
            raise ValueError("An exclusion proof requires the SHA-256 of its retained evidence")
        if type(self.epoch) is not int or not 0 <= self.epoch < 2**62:
            raise ValueError("An exclusion epoch must be a non-negative integer")


@dataclass(frozen=True)
class ComputerTransfer:
    allocation: str
    transfer_id: str
    state: str
    epoch: int
    source_machine: str
    source_host: str | None
    source_generation: int | None
    target: str | None = None
    exclusion: ComputerExclusion | None = None
    machine_id: str | None = None


def _access(row):
    return ComputerAccess(
        row["visitor"],
        _principal(row["principal"]),
        row["session_id"],
        frozenset(json.loads(row["actions"])),
        row["generation"],
        row["state"],
        row["expires_at"],
    )


def _move(record):
    proof = None
    if record["exclusion"] is not None:
        proof = ComputerExclusion(
            record["exclusion"], record["evidence_sha256"], record["exclusion_epoch"] or 0
        )
    return ComputerTransfer(
        record["allocation"],
        record["transfer"],
        record["state"],
        record["epoch"],
        record["source_machine"],
        record["source_host"],
        record["source_generation"],
        record["target"],
        proof,
        record["machine_id"],
    )


class TaskComputerProvider(Protocol):
    async def ensure(self, allocation: ComputerAllocation) -> str:
        """Provision or reconcile exactly one isolated machine for allocation.key."""
        ...

    async def connection(self, allocation: ComputerAllocation, machine_id: str) -> ComputerConnection:
        """Return an authenticated current registration for this exact allocation and machine."""
        ...


class ComputerPlacementProvider(TaskComputerProvider, Protocol):
    """Optional hooks of a provider that can move a computer between placements.

    Core records who may use the computer and which placement is current. The
    provider owns the machine, its volume and its network path. Both hooks
    receive the same durable transfer after an interruption.
    """

    async def exclude(self, allocation: ComputerAllocation, transfer: ComputerTransfer) -> ComputerExclusion:
        """Make the previous placement unable to write, then attest how. Raise while unproven."""
        ...

    async def place(self, allocation: ComputerAllocation, transfer: ComputerTransfer) -> str:
        """Prepare or reconcile the machine of the next placement and return its identity."""
        ...


@dataclass
class _Mount:
    registry: RemoteMcpRegistry
    ready: asyncio.Task
    users: int = 0


class TaskComputerBroker:
    """Compose an ACL, idempotent infrastructure provider and exact registered-device transport."""

    def __init__(
        self,
        engine,
        authorizer,
        provider: TaskComputerProvider,
        transport,
        *,
        delegations=None,
        required_capacity=None,
        clock=time.time,
        max_lease_seconds=300,
        control_hold_seconds=None,
        reviewed_servers=(),
        running_recheck_seconds=2.0,
    ):
        if engine.dialect.name not in {"sqlite", "postgresql"}:
            raise ValueError("Computer task allocations require SQLite or PostgreSQL")
        if not math.isfinite(max_lease_seconds) or max_lease_seconds <= 0:
            raise ValueError("A positive finite maximum lease duration is required")
        if control_hold_seconds is not None and (
            type(control_hold_seconds) not in (int, float) or not 0 < control_hold_seconds <= 300
        ):
            raise ValueError("A control hold lasts at most 300 seconds")
        if running_recheck_seconds is not None and (
            type(running_recheck_seconds) not in (int, float) or not 0 < running_recheck_seconds <= 60
        ):
            raise ValueError("A running call is rechecked at least once a minute")
        if isinstance(reviewed_servers, str) or not all(_bounded(name, 128) for name in reviewed_servers):
            raise ValueError("Expected the names of reviewed machine servers")
        self.engine, self.authorizer, self.provider, self.transport = (
            engine,
            authorizer,
            provider,
            transport,
        )
        self.clock, self.max_lease, self.delegations = clock, max_lease_seconds, delegations
        # Without a hold, changes are not arbitrated between participants.
        self.control_hold = control_hold_seconds
        # The machine servers whose declared tool effects the host has
        # reviewed. Only they can serve a principal without ordinary use.
        self.reviewed = frozenset(reviewed_servers)
        # How often a call still running on the device is checked against the
        # caller's current access and direction. None keeps admitted calls
        # running to completion, as released before.
        self.recheck = running_recheck_seconds
        self._rows = OrderedDict()
        self._turns = set()
        if required_capacity is not None and (
            getattr(provider, "capacity", None) is not required_capacity
            or not callable(getattr(provider, "resource_profile", None))
            or not callable(getattr(provider, "connection_at", None))
        ):
            raise CapabilityUnavailable("The provider cannot enforce the required computer capacity")
        self.required_capacity = required_capacity
        self._mounts = {}
        # Turns holding each computer now, when one was last attached or
        # released, and the idle releases in progress. In memory: after a
        # restart every computer counts as used at that moment.
        self._using: dict[str, int] = {}
        self._used: dict[str, float] = {}
        self._started = time.monotonic()
        self._releasing: dict[str, asyncio.Future] = {}

    async def initialize(self):
        async with self.engine.begin() as con:
            await _initialize_computer_schema(con, schema, tasks)
        if self.required_capacity is not None:
            await self.required_capacity.initialize()
        elif callable(initialize := getattr(self.provider, "initialize_capacity", None)):
            await initialize()

    async def _authorize(self, context, key, action, *, base=None):
        if context.deferred and (self.delegations is None or not await self.delegations.validate(context)):
            raise PermissionError("The computer task requires a live delegation")
        await require_authorized(
            self.authorizer,
            context,
            action,
            ResourceRef("computer-task", context.tenant_id, key),
            audience=context.audience,
        )
        if base is not None:
            await self._authorize_base(context, *base)

    async def _authorize_base(self, context, project, version):
        await require_authorized(
            self.authorizer,
            context,
            "computer.base.read",
            ResourceRef("computer-project-version", context.tenant_id, canonical_json([project, version])),
            audience=context.audience,
        )

    async def _row(self, key, con=None):
        query = sa.select(tasks).where(tasks.c.allocation == key)
        if con is not None:
            return (await con.execute(query)).mappings().one()
        async with self.engine.connect() as reader:
            return (await reader.execute(query)).mappings().one_or_none()

    async def _standing(self, context, key, owner, con=None):
        """Resolve the caller as the logical owner or through its current durable grant.

        The owner acts under host policy alone and keeps the historic lease.
        Everyone else needs an unexpired decision. A decision for the caller's
        session takes precedence over one for all of its sessions, so a single
        session can be closed on its own.
        """
        if owner == context.initiator.key:
            return _Admission()
        exact = _visitor(context.initiator, context.session_id)
        every = _visitor(context.initiator, None)
        query = sa.select(grants).where(
            grants.c.allocation == key, grants.c.visitor.in_((exact, every))
        )
        if con is not None:
            rows = (await con.execute(query)).mappings().all()
        else:
            async with self.engine.connect() as reader:
                rows = (await reader.execute(query)).mappings().all()
        found = {row["visitor"]: row for row in rows}
        grant = found[exact] if exact in found else found.get(every)
        if grant is None:
            raise CapabilityUnavailable("The computer assignment is unavailable to this principal")
        if (
            grant["state"] != "granted"
            or grant["tenant"] != context.tenant_id
            or (grant["expires_at"] is not None and grant["expires_at"] <= self.clock())
        ):
            raise AuthorizationDenied("Not authorized for this computer")
        return _Admission(grant["visitor"], grant["generation"], frozenset(json.loads(grant["actions"])))

    async def _admit(self, context, key, owner, action, con=None):
        """Require the owner or a current grant that names this exact action."""
        return (await self._standing(context, key, owner, con)).require(action)

    async def _permit(self, context, allocation, action, *, base=None, con=None):
        """Current host policy, then the durable admission of a delegated principal."""
        await self._authorize(context, allocation.key, action, base=base)
        return await self._admit(context, allocation.key, allocation.owner.key, action, con)

    async def _approves(self, context, key, action):
        try:
            await self._authorize(context, key, action)
        except AuthorizationDenied:
            return False
        return True

    async def _presence(self, context, key, owner, approved):
        """What the caller may do on a computer it can reach.

        Returns its standing and None when ordinary use is admitted. Otherwise
        the second value is the set of narrower rights that both the grant
        names and host policy approves: reading, desktop capture and input.
        """
        standing = await self._standing(context, key, owner)
        if standing.actions is None:
            if not approved:
                raise AuthorizationDenied("Not authorized for computer.use")
            return standing, None
        if approved and "computer.use" in standing.actions:
            return standing, None
        held = set()
        for action in ("computer.read", "computer.viewer.capture", "computer.viewer.input"):
            if standing.names(action) and await self._approves(context, key, action):
                held.add(action)
        if not held:
            raise AuthorizationDenied("Not authorized for computer.use")
        return standing, frozenset(held)

    async def provision(self, context, task: ComputerTask):
        allocation = ComputerAllocation.for_context(context, task)
        base = (task.project, task.base_version)
        await self._permit(context, allocation, "computer.provision", base=base)
        reserve_capacity = getattr(self.provider, "reserve_allocation_capacity", None)
        if callable(reserve_capacity) and getattr(self.provider, "capacity", None) is not None:
            # Refused requests must not accumulate durable task rows or per-task
            # directories. The provider reservation survives a crash before the
            # allocation row and is idempotent on redelivery of the same task.
            existing = await self._row(allocation.key)
            if existing is None:
                await reserve_capacity(allocation)
        insert = pg_insert if self.engine.dialect.name == "postgresql" else sqlite_insert
        async with self.engine.begin() as con:
            await con.execute(
                insert(tasks)
                .values(
                    allocation=allocation.key,
                    tenant=context.tenant_id,
                    owner=allocation.owner.key,
                    agent=context.agent_id,
                    project=task.project,
                    task=task.task,
                    base_version=task.base_version,
                    epoch=0,
                    state="pending",
                )
                .on_conflict_do_nothing(index_elements=[tasks.c.allocation])
            )
            row = await self._row(allocation.key, con)
        if row["base_version"] != task.base_version:
            raise IdempotencyConflict("A task already owns another immutable base version")
        if row["state"] == "revoked":
            raise PermissionError("The computer assignment was revoked")
        if row["machine_id"] is not None:
            await self._permit(context, allocation, "computer.provision", base=base)
            return row["machine_id"]
        # The provider must use the same durable key after a lost response or
        # simultaneous caller. Do not keep a database transaction across IO.
        await self._permit(context, allocation, "computer.provision", base=base)
        machine = await self.provider.ensure(allocation)
        if not isinstance(machine, str) or not machine or len(machine.encode()) > 256:
            raise ValueError("Invalid provisioned machine identity")
        async with self.engine.begin() as con:
            await con.execute(
                tasks.update()
                .where(tasks.c.allocation == allocation.key, tasks.c.state == "pending")
                .values(machine_id=machine, state="offline")
            )
            row = await self._row(allocation.key, con)
            await self._permit(context, allocation, "computer.provision", base=base, con=con)
            if row["state"] == "revoked" or row["machine_id"] != machine:
                raise CapabilityUnavailable("The exact computer allocation changed during provisioning")
        return machine

    async def current_lease(self, context, task: ComputerTask):
        """Resolve an existing assignment without booting, renewing or replacing it."""
        if context.catalog_partition is not None or context.capabilities:
            raise PermissionError("Resolving a task requires the original verified context")
        allocation = ComputerAllocation.for_context(context, task)
        key = allocation.key
        approved = await self._approves(context, key, "computer.use")
        standing, _ = await self._presence(context, key, allocation.owner.key, approved)
        await self._authorize_base(context, task.project, task.base_version)
        row = await self._row(key)
        if not row or row["base_version"] != task.base_version or row["state"] != "online":
            raise CapabilityUnavailable("The current task computer is unavailable")
        candidate = ComputerLease(
            key, row["epoch"], row["machine_id"], row["host_id"], row["generation"], *standing.binding
        )
        bound = replace(context, scopes=context.scopes + (CATALOG_PARTITION_PREFIX + candidate.partition,))
        return await self._lease(bound, "computer.use")

    async def authorize_viewer_action(self, bound, lease, *, capture):
        """A product may grant screen capture independently from direct input."""
        action = "computer.viewer.capture" if capture else "computer.viewer.input"
        if await self._lease(bound, action) != lease:
            raise CapabilityUnavailable("The viewer assignment is no longer current")
        if not capture and self.control_hold is not None:
            await self._steer(bound, lease.allocation)

    async def _direct(self, context, key):
        """Take or keep direction of a computer for this caller. An idle hold lapses.

        One principal and session directs at a time, as a person or as a
        running turn. A person takes direction from a turn at once. Nothing
        takes it from a person, or from another turn, before its hold lapses
        or is released. The returned epoch grows with every change of holder.
        """
        kind = "person" if current_run_id() is None else "turn"
        holder = _controller(context, kind)
        now = self.clock()
        until = now + self.control_hold
        yields = sa.or_(controls.c.holder == holder, controls.c.expires_at <= now)
        if kind == "person":
            yields = sa.or_(yields, controls.c.kind == "turn")
        insert = pg_insert if self.engine.dialect.name == "postgresql" else sqlite_insert
        async with self.engine.begin() as con:
            await con.execute(
                insert(controls)
                .values(allocation=key, holder=holder, kind=kind, epoch=1, expires_at=until)
                .on_conflict_do_update(
                    index_elements=[controls.c.allocation],
                    where=yields,
                    set_={
                        "epoch": sa.case(
                            (controls.c.holder == holder, controls.c.epoch), else_=controls.c.epoch + 1
                        ),
                        "holder": holder,
                        "kind": kind,
                        "expires_at": until,
                    },
                )
            )
            current = (
                (await con.execute(sa.select(controls).where(controls.c.allocation == key)))
                .mappings()
                .one()
            )
        if current["holder"] != holder:
            raise ComputerInputBusy(max(1, math.ceil(current["expires_at"] - now)))
        if kind == "turn":
            self._turns.add((key, holder))
        return current["epoch"]

    async def _steer(self, context, key):
        """Take or renew direction, then confirm the caller still stands.

        A revocation that committed while direction was being taken has
        already ended the holds it knew about. Checking again afterwards
        hands back a hold that the revoked caller would otherwise keep.
        """
        epoch = await self._direct(context, key)
        try:
            await self._enter(context, "computer.use")
        except BaseException:
            kind = "person" if current_run_id() is None else "turn"
            await self._yield_control(key, (_controller(context, kind),))
            raise
        return epoch

    async def _yield_control(self, key, holders):
        """End these holders' direction now. The epoch stays, so it never repeats."""
        if self.control_hold is None:
            return False
        now = self.clock()
        async with self.engine.begin() as con:
            ended = await con.execute(
                controls.update()
                .where(
                    controls.c.allocation == key,
                    controls.c.holder.in_(holders),
                    controls.c.expires_at > now,
                )
                .values(expires_at=now)
            )
            return ended.rowcount == 1

    async def release_control(self, context, lease):
        """Hand direction back before the hold lapses, for the caller's own direct input."""
        bound = context
        if context.catalog_partition is None:
            bound = replace(context, scopes=context.scopes + (CATALOG_PARTITION_PREFIX + lease.partition,))
        if await self._lease(bound, "computer.use") != lease:
            raise CapabilityUnavailable("The viewer assignment is no longer current")
        return await self._yield_control(lease.allocation, (_controller(bound, "person"),))

    def viewer_target_id(self, catalog, bound, descriptor):
        """Project an exact live remote tool into a portable, non-authorizing viewer handle."""
        mount = self._mounts.get((catalog, bound.coalescing_key))
        source = mount.registry.sources.get(descriptor.source_id) if mount else None
        if source is None:
            raise CapabilityUnavailable("The desktop does not belong to this mounted computer")
        # owner includes tenant, principals, session, audience, allocation and
        # epoch. identity includes the remote device, generation and MCP server.
        identity = (
            source.owner,
            source.identity,
            source.row["version"],
            source.row["catalog_digest"],
            descriptor.name,
        )
        return hashlib.sha256(canonical_json(identity).encode()).hexdigest()

    async def attach(self, context, task: ComputerTask):
        """Resolve only the provider-attested registration. Same-generation refresh preserves references."""
        allocation = ComputerAllocation.for_context(context, task)
        key = allocation.key
        owner = allocation.owner.key
        base = (task.project, task.base_version)
        self._used[key] = time.monotonic()
        if (releasing := self._releasing.get(key)) is not None:
            # An idle release was under way: the computer is attached after
            # it, from its seal, never while it is being sealed.
            await asyncio.shield(releasing)
        await self._permit(context, allocation, "computer.attach", base=base)
        row = await self._row(key)
        if not row or row["base_version"] != task.base_version or row["state"] not in {"online", "offline", "suspended"}:
            raise CapabilityUnavailable("The task has no eligible computer assignment")
        reconnect = getattr(self.provider, "reconnect", None)
        if callable(reconnect) and row["state"] == "online" and row["expires_at"] <= self.clock():
            # Fence this exact expired generation before rotating the transport.
            # A concurrent healthy refresh or revocation wins its own CAS.
            async with self.engine.begin() as con:
                await self._authorize(context, key, "computer.attach", base=base)
                await con.execute(
                    tasks.update()
                    .where(
                        tasks.c.allocation == key,
                        tasks.c.epoch == row["epoch"],
                        tasks.c.state == "online",
                        tasks.c.expires_at <= self.clock(),
                    )
                    .values(state="offline", epoch=tasks.c.epoch + 1)
                )
                row = await self._row(key, con)
                await self._admit(context, key, owner, "computer.attach", con)
        if row["state"] not in {"online", "offline", "suspended"}:
            raise CapabilityUnavailable("The task assignment is unavailable")
        connection_at = getattr(self.provider, "connection_at", None)
        if callable(connection_at):
            conn = await connection_at(
                allocation, row["machine_id"], admission_epoch=row["epoch"],
                stale_generation=row["generation"] if row["state"] == "offline" else None,
            )
        elif row["state"] == "suspended":
            raise CapabilityUnavailable("The provider cannot resume a fenced computer")
        elif callable(reconnect) and row["state"] == "offline" and row["generation"] is not None:
            conn = await reconnect(allocation, row["machine_id"], row["generation"])
        else:
            conn = await self.provider.connection(allocation, row["machine_id"])
        now = self.clock()
        if (
            not isinstance(conn, ComputerConnection)
            or conn.machine_id != row["machine_id"]
            or not isinstance(conn.host_id, str)
            or not _HOST_ID.fullmatch(conn.host_id)
            or type(conn.generation) is not int
            or not 1 <= conn.generation < 2**63
            or type(conn.expires_at) not in (int, float)
            or not math.isfinite(conn.expires_at)
            or not now < conn.expires_at <= now + self.max_lease
        ):
            raise CapabilityUnavailable("No valid connection to the assigned computer")
        same = (conn.host_id, conn.generation) == (row["host_id"], row["generation"])
        # A provider that attests a live placement (`renew`) renews an
        # expired lease of the same generation; the lease epoch still moves.
        # A computer suspended on its own disk (parked) resumes as the same
        # writer, attested by the volume record, at a new epoch.
        renewed = (same and callable(getattr(self.provider, "renew", None))
                   and (row["state"] == "suspended" or (row["state"] == "online" and row["expires_at"] <= now)))
        if same and not renewed and (row["state"] != "online" or row["expires_at"] <= now):
            raise CapabilityUnavailable("An expired or disconnected registration needs a new generation")
        if row["host_id"] is not None and conn.host_id != row["host_id"]:
            raise CapabilityUnavailable("Enrollment identity changed for the assigned machine")
        if row["generation"] is not None and not same and conn.generation <= row["generation"]:
            raise CapabilityUnavailable("The provider returned a stale computer generation")
        epoch = row["epoch"] if same and not renewed else row["epoch"] + 1
        async with self.engine.begin() as con:
            await self._authorize(context, key, "computer.attach", base=base)
            if conn.expires_at <= self.clock():
                raise CapabilityUnavailable("The connection expired during attachment")
            criteria = [
                tasks.c.allocation == key,
                tasks.c.epoch == row["epoch"],
                tasks.c.state == row["state"],
            ]
            if same and not renewed:
                criteria.append(tasks.c.expires_at > self.clock())
            result = await con.execute(
                tasks.update()
                .where(*criteria)
                .values(
                    epoch=epoch,
                    state="online",
                    host_id=conn.host_id,
                    generation=conn.generation,
                    expires_at=sa.case(
                        (tasks.c.expires_at > conn.expires_at, tasks.c.expires_at), else_=conn.expires_at
                    )
                    if same and not renewed
                    else conn.expires_at,
                )
            )
            if result.rowcount != 1:
                latest = await self._row(key, con)
                if not (
                    latest["state"] == "online"
                    and latest["epoch"] == epoch
                    and latest["host_id"] == conn.host_id
                    and latest["generation"] == conn.generation
                    and latest["expires_at"] > self.clock()
                ):
                    raise CapabilityUnavailable("The computer changed during attachment")
            # A grant revoked while the machine connected leaves no new admission.
            binding = await self._admit(context, key, owner, "computer.attach", con)
        return ComputerLease(
            key, epoch, conn.machine_id, conn.host_id, conn.generation, *binding, owner=allocation.owner
        )

    async def suspend(self, context, task, lease: ComputerLease | None = None):
        """Fence admission before stopping. Redeliver the same lease after interruption."""
        allocation = ComputerAllocation.for_context(context, task)
        key = allocation.key
        base = (task.project, task.base_version)
        await self._permit(context, allocation, "computer.suspend", base=base)
        if lease is None:
            interrupted = await self._row(key)
            if (
                not interrupted
                or interrupted["state"] not in {"suspending", "suspended"}
                or interrupted["base_version"] != task.base_version
            ):
                raise CapabilityUnavailable("There is no pending suspension to reconcile")
            lease = ComputerLease(
                key,
                interrupted["epoch"] - 1,
                interrupted["machine_id"],
                interrupted["host_id"],
                interrupted["generation"],
            )
        if not isinstance(lease, ComputerLease) or lease.allocation != key:
            raise CapabilityUnavailable("The computer lease belongs to another assignment")
        suspend_at = getattr(self.provider, "suspend_at", None)
        if not callable(suspend_at) or not callable(getattr(self.provider, "connection_at", None)):
            raise CapabilityUnavailable("The provider cannot suspend a fenced computer")
        epoch = lease.epoch + 1
        identity = {
            "allocation": key,
            "machine_id": lease.machine_id,
            "host_id": lease.host_id,
            "generation": lease.generation,
            "base_version": task.base_version,
        }
        async with self.engine.begin() as con:
            await con.execute(
                tasks.update()
                .filter_by(**identity, state="online", epoch=lease.epoch)
                .values(state="suspending", epoch=epoch, expires_at=None)
            )
            current = (
                (await con.execute(sa.select(tasks).where(tasks.c.allocation == key)))
                .mappings()
                .one_or_none()
            )
            if (
                current is None
                or current["state"] not in {"suspending", "suspended"}
                or current["epoch"] != epoch
                or any(current[k] != v for k, v in identity.items())
            ):
                raise CapabilityUnavailable("The computer lease changed")
            await self._permit(context, allocation, "computer.suspend", base=base, con=con)
            if current["state"] == "suspended":
                return
        await suspend_at(allocation, epoch)
        async with self.engine.begin() as con:
            await con.execute(
                tasks.update()
                .filter_by(**identity, state="suspending", epoch=epoch)
                .values(state="suspended")
            )

    async def disconnected(self, lease: ComputerLease):
        """Trusted registration-loss callback. Old disconnects cannot affect a replacement."""
        async with self.engine.begin() as con:
            result = await con.execute(
                tasks.update()
                .filter_by(
                    allocation=lease.allocation,
                    state="online",
                    epoch=lease.epoch,
                    machine_id=lease.machine_id,
                    host_id=lease.host_id,
                    generation=lease.generation,
                )
                .values(state="offline", epoch=tasks.c.epoch + 1)
            )
            return result.rowcount == 1

    async def reopen_after_restore(self, floor):
        """Trusted host operation before serving computers from a restored authority database.

        A point-in-time restore forgets the epochs issued after its backup,
        so the broker would issue them again. Choose a `floor` above any
        epoch that can have been issued, such as the current wall-clock time
        in milliseconds. Every computer and every control epoch then
        continues above it, every lease is closed and an online computer
        must attach again. An open transfer keeps its place in the state
        machine. Revocations recorded after the backup are not recovered;
        the host must apply them again before reopening.
        """
        if type(floor) is not int or not 0 < floor < 2**62:
            raise ValueError("A positive epoch floor is required")

        def above(column):
            return sa.case((column > floor, column), else_=floor) + 1

        async with self.engine.begin() as con:
            # An open transfer's epoch equals its computer's, so both move alike.
            await con.execute(
                transfers.update()
                .where(transfers.c.state.in_(("fencing", "excluded")))
                .values(epoch=above(transfers.c.epoch))
            )
            await con.execute(
                tasks.update()
                .where(tasks.c.state == "online")
                .values(state="offline", epoch=above(tasks.c.epoch), expires_at=None)
            )
            await con.execute(
                tasks.update().where(tasks.c.state != "offline").values(epoch=above(tasks.c.epoch))
            )
            await con.execute(
                tasks.update()
                .where(tasks.c.state == "offline", tasks.c.epoch <= floor)
                .values(epoch=above(tasks.c.epoch))
            )
            await con.execute(controls.update().values(epoch=above(controls.c.epoch), expires_at=self.clock()))
        self._rows.clear()
        self._turns.clear()

    async def revoke(self, context, task):
        allocation = ComputerAllocation.for_context(context, task)
        await self._permit(context, allocation, "computer.revoke")
        # Include a tombstone even if revocation wins a race with first provision.
        insert = pg_insert if self.engine.dialect.name == "postgresql" else sqlite_insert
        async with self.engine.begin() as con:
            stmt = insert(tasks).values(
                allocation=allocation.key,
                tenant=context.tenant_id,
                owner=allocation.owner.key,
                agent=context.agent_id,
                project=task.project,
                task=task.task,
                base_version=task.base_version,
                epoch=1,
                state="revoked",
            )
            await con.execute(
                stmt.on_conflict_do_update(
                    index_elements=[tasks.c.allocation],
                    where=tasks.c.state != "revoked",
                    set_={"state": "revoked", "epoch": tasks.c.epoch + 1},
                )
            )
            row = await self._row(allocation.key, con)
            if row["base_version"] != task.base_version:
                raise IdempotencyConflict("A task already owns another immutable base version")
            await self._permit(context, allocation, "computer.revoke", con=con)
        fence = getattr(self.provider, "fence", None)
        if callable(fence):
            # Commit the admission fence first. Redelivery retries a provider
            # shutdown interrupted after the durable revocation.
            await fence(allocation)

    async def grant_access(self, context, task, principal, actions, *, session_id=None, expires_at=None):
        """Admit another principal of this tenant to the task's computer.

        The host authorizes `computer.access.grant` for the caller and names
        the logical owner in the task. A session ID confines the decision to
        that session; None covers every session of the principal. Repeating
        the same decision keeps its generation. Any change issues a new one
        and fences leases held under the previous decision. The grant adds to
        the host's own authorization of each action and never replaces it.
        """
        allocation = ComputerAllocation.for_context(context, task)
        key = allocation.key
        visitor = _delegate(context, allocation, principal, session_id)
        actions = frozenset() if isinstance(actions, str) else frozenset(actions)
        if not actions or not all(
            action in COMPUTER_ACTIONS or (isinstance(action, str) and _READ_SELECTOR.fullmatch(action))
            for action in actions
        ):
            raise ValueError("Expected delegable computer actions")
        if expires_at is not None and (
            type(expires_at) not in (int, float) or not math.isfinite(expires_at) or expires_at <= self.clock()
        ):
            raise ValueError("Expected a future access expiry")
        await self._authorize(context, key, "computer.access.grant")
        wanted = {
            "actions": canonical_json(sorted(actions)),
            "state": "granted",
            "expires_at": None if expires_at is None else float(expires_at),
        }
        insert = pg_insert if self.engine.dialect.name == "postgresql" else sqlite_insert
        async with self.engine.begin() as con:
            await con.execute(
                insert(grants)
                .values(
                    allocation=key,
                    visitor=visitor,
                    tenant=context.tenant_id,
                    principal=principal.key,
                    session_id=session_id,
                    generation=1,
                    granted_by=context.initiator.key,
                    **wanted,
                )
                .on_conflict_do_nothing(index_elements=[grants.c.allocation, grants.c.visitor])
            )
            row = dict(await self._grant(key, visitor, con))
            if row["tenant"] != context.tenant_id:
                raise AuthorizationDenied("Computer access stays within the caller's tenant")
            if any(row[name] != value for name, value in wanted.items()):
                changed = await con.execute(
                    grants.update()
                    .where(
                        grants.c.allocation == key,
                        grants.c.visitor == visitor,
                        grants.c.generation == row["generation"],
                    )
                    .values(generation=row["generation"] + 1, granted_by=context.initiator.key, **wanted)
                )
                if changed.rowcount != 1:
                    raise CapabilityUnavailable("The computer access changed concurrently")
                row.update(wanted, generation=row["generation"] + 1)
            await self._authorize(context, key, "computer.access.grant")
        return _access(row)

    async def revoke_access(self, context, task, principal, *, session_id=None):
        """Close one principal's admission. The computer and other principals continue.

        The exact session, or the decision covering every session, is closed
        on its own. A closed session decision also overrides a broader grant.
        A later grant issues a higher generation, so earlier leases stay fenced.
        """
        allocation = ComputerAllocation.for_context(context, task)
        key = allocation.key
        visitor = _delegate(context, allocation, principal, session_id)
        await self._authorize(context, key, "computer.access.revoke")
        insert = pg_insert if self.engine.dialect.name == "postgresql" else sqlite_insert
        async with self.engine.begin() as con:
            stmt = insert(grants).values(
                allocation=key,
                visitor=visitor,
                tenant=context.tenant_id,
                principal=principal.key,
                session_id=session_id,
                actions="[]",
                generation=1,
                state="revoked",
                granted_by=context.initiator.key,
            )
            await con.execute(
                stmt.on_conflict_do_update(
                    index_elements=[grants.c.allocation, grants.c.visitor],
                    where=grants.c.state != "revoked",
                    set_={
                        "state": "revoked",
                        "generation": grants.c.generation + 1,
                        "granted_by": context.initiator.key,
                    },
                )
            )
            row = dict(await self._grant(key, visitor, con))
            if row["tenant"] != context.tenant_id:
                raise AuthorizationDenied("Computer access stays within the caller's tenant")
            if session_id is not None:
                # A closed session stops directing the computer at once. A
                # decision covering every session leaves any hold to lapse.
                holders = [
                    _controller(context, kind, principal=principal, session_id=session_id)
                    for kind in ("person", "turn")
                ]
                await con.execute(
                    controls.update()
                    .where(controls.c.allocation == key, controls.c.holder.in_(holders))
                    .values(expires_at=self.clock())
                )
            await self._authorize(context, key, "computer.access.revoke")
        return _access(row)

    async def access(self, context, task, *, after=None, limit=1000):
        """Page through one computer's access decisions in a stable order."""
        if type(limit) is not int or not 1 <= limit <= 1000:
            raise ValueError("Access page limit must be between 1 and 1000")
        if after is not None and (not isinstance(after, str) or not _SHA256.fullmatch(after)):
            raise ValueError("Invalid access cursor")
        allocation = ComputerAllocation.for_context(context, task)
        key = allocation.key
        await self._authorize(context, key, "computer.access.read")
        query = sa.select(grants).where(grants.c.allocation == key, grants.c.tenant == context.tenant_id)
        if after is not None:
            query = query.where(grants.c.visitor > after)
        async with self.engine.connect() as reader:
            rows = (await reader.execute(query.order_by(grants.c.visitor).limit(limit))).mappings().all()
        await self._authorize(context, key, "computer.access.read")
        return tuple(_access(row) for row in rows)

    async def _grant(self, key, visitor, con):
        query = sa.select(grants).where(grants.c.allocation == key, grants.c.visitor == visitor)
        return (await con.execute(query)).mappings().one()

    async def _transfer(self, key, transfer_id):
        query = sa.select(transfers).where(
            transfers.c.allocation == key, transfers.c.transfer == transfer_id
        )
        async with self.engine.connect() as reader:
            return (await reader.execute(query)).mappings().one_or_none()

    async def transfer(self, context, task, transfer_id, *, target=None):
        """Move the computer to another placement under one durable transition.

        Core owns the logical authority: one compare-and-set closes admission
        to the previous placement, and a second one opens the next. Between
        them only the host can exclude the previous writer from storage and
        network. Its provider returns a `ComputerExclusion` from
        `exclude(allocation, transfer)`, which is stored before
        `place(allocation, transfer)` selects the next machine. Both hooks
        receive the same transfer on redelivery and must be idempotent.

        Repeat the same ID after any interruption. A provider that cannot
        prove exclusion raises, the computer stays closed and nothing else
        reopens it: an expired lease or a missing machine is never proof. The
        next connection must present a generation above the previous one.
        """
        if not _bounded(transfer_id) or (target is not None and not _bounded(target)):
            raise ValueError("A stable transfer ID and bounded placement are required")
        allocation = ComputerAllocation.for_context(context, task)
        base = (task.project, task.base_version)
        await self._permit(context, allocation, "computer.transfer", base=base)

        async def permit(con=None):
            await self._permit(context, allocation, "computer.transfer", base=base, con=con)

        return await self._carry(allocation, transfer_id, target, permit, base_version=task.base_version)

    async def _carry(self, allocation, transfer_id, target, permit, *, base_version=None, states=("online", "offline", "suspended"), holding=False):
        exclude, place = getattr(self.provider, "exclude", None), getattr(self.provider, "place", None)
        if not callable(exclude) or not callable(place):
            raise CapabilityUnavailable("The provider cannot move a computer between placements")
        key = allocation.key
        if not holding and (releasing := self._releasing.get(key)) is not None:
            # An idle release or an evacuation is under way: one at a time.
            await asyncio.shield(releasing)
        record = await self._transfer(key, transfer_id)
        if record is None:
            row = await self._row(key)
            if not row or (base_version is not None and row["base_version"] != base_version):
                raise CapabilityUnavailable("The task has no eligible computer assignment")
            if row["state"] in states:
                try:
                    async with self.engine.begin() as con:
                        fenced = await con.execute(
                            tasks.update()
                            .where(
                                tasks.c.allocation == key,
                                tasks.c.epoch == row["epoch"],
                                tasks.c.state == row["state"],
                            )
                            .values(state="transferring", epoch=row["epoch"] + 1, expires_at=None)
                        )
                        if fenced.rowcount == 1:
                            await con.execute(
                                transfers.insert().values(
                                    allocation=key,
                                    transfer=transfer_id,
                                    target=target,
                                    state="fencing",
                                    epoch=row["epoch"] + 1,
                                    source_state=row["state"],
                                    source_machine=row["machine_id"],
                                    source_host=row["host_id"],
                                    source_generation=row["generation"],
                                )
                            )
                            await permit(con)
                except sa.exc.IntegrityError:
                    # The same ID was opened and settled in the meantime. The
                    # rolled-back fence leaves its recorded outcome to decide.
                    pass
            record = await self._transfer(key, transfer_id)
            if record is None:
                current = await self._row(key)
                if current and current["state"] == "transferring":
                    raise IdempotencyConflict("Another transfer of this computer is open")
                raise CapabilityUnavailable("The computer changed before its transfer was fenced")
        if record["target"] != target:
            raise IdempotencyConflict("This transfer already names another placement")
        if record["state"] == "fencing":
            # The logical fence is durable. Redelivery repeats this request
            # until the host attests that the previous writer is excluded.
            proof = await exclude(allocation, _move(record))
            if not isinstance(proof, ComputerExclusion):
                raise CapabilityUnavailable("The host returned no proof of exclusion")
            async with self.engine.begin() as con:
                await con.execute(
                    transfers.update()
                    .where(
                        transfers.c.allocation == key,
                        transfers.c.transfer == transfer_id,
                        transfers.c.state == "fencing",
                    )
                    .values(
                        state="excluded",
                        exclusion=proof.kind,
                        evidence_sha256=proof.evidence_sha256,
                        exclusion_epoch=proof.epoch,
                    )
                )
                await permit(con)
            record = await self._transfer(key, transfer_id)
        if record["state"] == "excluded":
            machine = await place(allocation, _move(record))
            if not isinstance(machine, str) or not machine or len(machine.encode()) > 256:
                raise ValueError("Invalid provisioned machine identity")
            try:
                async with self.engine.begin() as con:
                    # The next enrollment is new. The previous generation stays
                    # recorded as the floor that no later connection may reuse.
                    # Activation also passes every epoch the storage side saw,
                    # which matters after this database was restored or lost.
                    moved = await con.execute(
                        tasks.update()
                        .where(
                            tasks.c.allocation == key,
                            tasks.c.state == "transferring",
                            tasks.c.epoch == record["epoch"],
                        )
                        .values(
                            state="offline",
                            epoch=max(record["epoch"], record["exclusion_epoch"] or 0) + 1,
                            machine_id=machine,
                            host_id=None,
                            expires_at=None,
                        )
                    )
                    if moved.rowcount == 1:
                        await con.execute(
                            transfers.update()
                            .where(
                                transfers.c.allocation == key,
                                transfers.c.transfer == transfer_id,
                                transfers.c.state == "excluded",
                            )
                            .values(state="completed", machine_id=machine)
                        )
                        await permit(con)
            except sa.exc.IntegrityError as exc:
                raise CapabilityUnavailable("The target machine already serves another computer") from exc
            record = await self._transfer(key, transfer_id)
        if record["state"] != "completed":
            raise CapabilityUnavailable("The transfer was aborted or its computer changed")
        return _move(record)

    async def abort_transfer(self, context, task, transfer_id):
        """Reopen the previous placement before activation, at a new epoch.

        Its fenced generation stays unusable; the machine must attest a new
        one. Restoring storage or network access that the host already
        withdrew is the host's own operation.
        """
        if not _bounded(transfer_id):
            raise ValueError("A stable transfer ID is required")
        allocation = ComputerAllocation.for_context(context, task)
        key = allocation.key
        base = (task.project, task.base_version)
        await self._permit(context, allocation, "computer.transfer", base=base)
        async with self.engine.begin() as con:
            aborted = await con.execute(
                transfers.update()
                .where(
                    transfers.c.allocation == key,
                    transfers.c.transfer == transfer_id,
                    transfers.c.state.in_(("fencing", "excluded")),
                )
                .values(state="aborted")
            )
            if aborted.rowcount == 1:
                record = (
                    (
                        await con.execute(
                            sa.select(transfers).where(
                                transfers.c.allocation == key, transfers.c.transfer == transfer_id
                            )
                        )
                    )
                    .mappings()
                    .one()
                )
                await con.execute(
                    tasks.update()
                    .where(
                        tasks.c.allocation == key,
                        tasks.c.state == "transferring",
                        tasks.c.epoch == record["epoch"],
                    )
                    .values(
                        state="suspended" if record["source_state"] == "suspended" else "offline",
                        epoch=tasks.c.epoch + 1,
                    )
                )
                await self._permit(context, allocation, "computer.transfer", base=base, con=con)
        record = await self._transfer(key, transfer_id)
        if record is None or record["state"] != "aborted":
            raise CapabilityUnavailable("The transfer can no longer be aborted")
        return _move(record)

    async def transfer_status(self, context, task, transfer_id):
        """Read one durable transition, including after its coordinator restarted."""
        if not _bounded(transfer_id):
            raise ValueError("A stable transfer ID is required")
        allocation = ComputerAllocation.for_context(context, task)
        base = (task.project, task.base_version)
        await self._permit(context, allocation, "computer.transfer", base=base)
        record = await self._transfer(allocation.key, transfer_id)
        if record is None:
            raise CapabilityUnavailable("Unknown computer transfer")
        await self._permit(context, allocation, "computer.transfer", base=base)
        return _move(record)

    async def checkpoint(self, context, lease, request_id):
        """Freeze a reviewable diff of the exact mounted assignment."""
        if (
            not isinstance(request_id, str)
            or not 0 < len(request_id.encode()) <= 200
            or await self._lease(context, "computer.checkpoint") != lease
        ):
            raise CapabilityUnavailable("A mounted task and stable checkpoint request ID are required")
        result = await self.provider.checkpoint(lease, request_id)
        await self._lease(context, "computer.publish")
        return result

    async def read_checkpoint(self, context, task, request_id):
        """Return a saved authorized checkpoint, including after the VM stops."""
        if not isinstance(request_id, str) or not 0 < len(request_id.encode()) <= 200:
            raise ValueError("Expected a stable checkpoint request ID")
        allocation = ComputerAllocation.for_context(context, task)
        base = (task.project, task.base_version)
        await self._permit(context, allocation, "computer.review", base=base)
        row = await self._row(allocation.key)
        if not row or row["base_version"] != task.base_version:
            raise CapabilityUnavailable("Computer task is unavailable")
        result = await self.provider.read_checkpoint(allocation, request_id)
        await self._permit(context, allocation, "computer.review", base=base)
        return result

    async def _enter(self, context, action):
        """Resolve the mounted lease and the caller's current standing on it.

        `computer.use` asks whether the caller can reach the computer at all.
        The owner needs that exact permission, as before. A delegated principal
        is also admitted by a narrower right, and the third value then lists
        what it holds instead of ordinary use. Any other action must be named.
        """
        partition = context.catalog_partition or ""
        match = _PARTITION.fullmatch(partition)
        if match is None or context.capabilities:
            raise CapabilityUnavailable("A computer-only execution is required")
        key, epoch, visitor, access = match.groups()
        reach = action == "computer.use"
        approved = await self._approves(context, key, action) if reach else None
        if not reach:
            await self._authorize(context, key, action)
        row = await self._row(key)
        if (
            not row
            or row["tenant"] != context.tenant_id
            or row["agent"] != context.agent_id
            or row["epoch"] != int(epoch)
            or row["state"] != "online"
            or row["expires_at"] <= self.clock()
        ):
            if reach and not approved and (not row or row["owner"] == context.initiator.key):
                raise AuthorizationDenied("Not authorized for computer.use")
            raise CapabilityUnavailable("The exact computer lease is unavailable")
        # The partition only selects. The owner or the caller's current grant
        # must be the one this lease was issued under.
        if reach:
            standing, rights = await self._presence(context, key, row["owner"], approved)
        else:
            standing, rights = await self._standing(context, key, row["owner"]), None
            standing.require(action)
        if standing.binding != (visitor, int(access or 0)):
            raise CapabilityUnavailable("The exact computer lease is unavailable")
        await self._authorize_base(context, row["project"], row["base_version"])
        lease = ComputerLease(
            key, int(epoch), row["machine_id"], row["host_id"], row["generation"], *standing.binding,
            owner=_principal(row["owner"]),
        )
        return lease, standing, rights

    async def _lease(self, context, action):
        return (await self._enter(context, action))[0]

    @asynccontextmanager
    async def tools(self, capability_catalog, context, lease):
        """Mount only this task's remote sources before Runtime.submit, through completion."""
        if context.catalog_partition is not None or context.capabilities:
            raise PermissionError("The turn already carries another computer or capability lease")
        bound = replace(context, scopes=context.scopes + (CATALOG_PARTITION_PREFIX + lease.partition,))
        if await self._lease(bound, "computer.use") != lease:
            raise CapabilityUnavailable("Computer assignment does not match this context")
        key = (capability_catalog, bound.coalescing_key)
        mount = self._mounts.get(key)
        if mount is None:
            registry = RemoteMcpRegistry(
                capability_catalog, self, source_prefix="computer_" + uuid4().hex, partitioned=True
            )
            mount = self._mounts[key] = _Mount(registry, asyncio.create_task(registry.synchronize(bound)))
        mount.users += 1
        self._using[lease.allocation] = self._using.get(lease.allocation, 0) + 1
        keeper = asyncio.create_task(self._keep(lease)) if callable(getattr(self.provider, "renew", None)) else None
        try:
            topology = await asyncio.shield(mount.ready)
            if not topology.available or not topology.complete or not topology.rows:
                raise CapabilityUnavailable("The assigned computer has no complete, live catalog")
            yield bound
        finally:
            if keeper is not None:
                keeper.cancel()
                await asyncio.gather(keeper, return_exceptions=True)
            self._using[lease.allocation] -= 1
            if not self._using[lease.allocation]:
                self._using.pop(lease.allocation)
            self._used[lease.allocation] = time.monotonic()
            mount.users -= 1
            if mount.users == 0:
                self._mounts.pop(key)
                mount.ready.cancel()
                await asyncio.gather(mount.ready, return_exceptions=True)
                for source in mount.registry.sources:
                    capability_catalog.revoke(source)
                turn = (lease.allocation, _controller(bound, "turn"))
                if turn in self._turns:
                    self._turns.discard(turn)
                    try:
                        # A finished turn hands the computer on without waiting for its hold to lapse.
                        await self._yield_control(turn[0], (turn[1],))
                    except (sa.exc.SQLAlchemyError, OSError):
                        pass

    async def _keep(self, lease):
        """Renew the lease a turn holds while its placement stays live at that generation.

        A turn may last longer than one lease (a long model answer between two
        tool calls). The provider's `renew(allocation, machine_id, generation)`
        attests the same live placement; the lease keeps its epoch. A lost
        placement is not renewed and the next call finds the lease expired."""
        row = await self._row(lease.allocation)
        expires = row["expires_at"] if row and row["expires_at"] else self.clock()
        while True:
            await asyncio.sleep(max(1.0, (expires - self.clock()) / 3))
            try:
                conn = await self.provider.renew(_StoredAllocation(lease.allocation), lease.machine_id, lease.generation)
            except CapabilityUnavailable:
                return
            now = self.clock()
            if (not isinstance(conn, ComputerConnection) or (conn.host_id, conn.generation) != (lease.host_id, lease.generation)
                    or not now < conn.expires_at <= now + self.max_lease):
                return
            async with self.engine.begin() as con:
                await con.execute(
                    tasks.update()
                    .where(tasks.c.allocation == lease.allocation, tasks.c.epoch == lease.epoch,
                           tasks.c.state == "online", tasks.c.machine_id == lease.machine_id,
                           tasks.c.generation == lease.generation, tasks.c.expires_at > now,
                           tasks.c.expires_at < conn.expires_at)
                    .values(expires_at=conn.expires_at)
                )
            latest = await self._row(lease.allocation)
            if not latest or latest["epoch"] != lease.epoch or latest["state"] != "online" or not latest["expires_at"]:
                return
            expires = latest["expires_at"]

    async def release_idle(self, key, *, idle_seconds):
        """Trusted host operation: suspend a computer nobody uses, through its provider.

        Called by a provider's idle policy. Nothing happens while a turn holds
        the computer, while it was attached or released less than
        `idle_seconds` ago, or unless it is online. The admission is fenced
        first (`suspending`, a new epoch), then the provider's `suspend_at`
        seals and releases the placement only if nothing runs there. A busy
        computer (`code == "computer_busy"`) goes back online for the same
        generation, and so does one the provider could not seal. Returns
        "suspended", "parked" (suspended on its node's own disk), "busy" or
        None when nothing was done.
        """
        suspend_at = getattr(self.provider, "suspend_at", None)
        if not callable(suspend_at):
            raise CapabilityUnavailable("The provider cannot suspend a computer")
        if self._using.get(key) or key in self._releasing:
            return None
        if time.monotonic() - self._used.get(key, self._started) < idle_seconds:
            return None
        done = asyncio.get_running_loop().create_future()
        self._releasing[key] = done
        try:
            row = await self._row(key)
            if not row or row["state"] != "online" or self._using.get(key):
                return None
            identity = {name: row[name] for name in ("allocation", "machine_id", "host_id", "generation", "base_version")}
            epoch = row["epoch"] + 1
            async with self.engine.begin() as con:
                result = await con.execute(
                    tasks.update()
                    .filter_by(**identity, state="online", epoch=row["epoch"])
                    .values(state="suspending", epoch=epoch, expires_at=None)
                )
            if result.rowcount != 1:
                return None
            try:
                kept = await suspend_at(_StoredAllocation(key), epoch)
            except BaseException as exc:
                # Not sealed: the same placement keeps serving at this generation.
                async with self.engine.begin() as con:
                    await con.execute(
                        tasks.update()
                        .filter_by(**identity, state="suspending", epoch=epoch)
                        .values(state="online", expires_at=row["expires_at"])
                    )
                if getattr(exc, "code", None) == "computer_busy":
                    self._used[key] = time.monotonic()
                    return "busy"
                raise
            async with self.engine.begin() as con:
                await con.execute(
                    tasks.update().filter_by(**identity, state="suspending", epoch=epoch).values(state="suspended")
                )
            # "parked": suspended on its node's own disk (too large to carry).
            return "parked" if kept == "parked" else "suspended"
        finally:
            self._releasing.pop(key, None)
            done.set_result(None)

    async def suspended(self):
        """Trusted host operation: the suspended computers and where they last ran.

        Each item has `key`, `machine` and `generation`; a host uses it to find
        the computers to carry away from a machine that leaves.
        """
        async with self.engine.connect() as con:
            rows = (
                await con.execute(
                    sa.select(tasks.c.allocation, tasks.c.machine_id, tasks.c.generation).where(tasks.c.state == "suspended")
                )
            ).all()
        return [{"key": row.allocation, "machine": row.machine_id, "generation": row.generation} for row in rows]

    async def evacuate(self, key, transfer_id, *, target=None):
        """Trusted host operation: carry a suspended computer away from its machine, without a turn.

        The same durable transition as `transfer` (the admission fenced, the
        provider's proof that the previous placement is excluded, then the
        next machine recorded), for a computer nobody uses: a machine that
        leaves does not wait for the agent's next turn. With a provider that
        parks large disks on their node, `exclude` resumes the parked disk
        there and seals it into the controller's store. The computer is
        `offline` afterwards; its next turn starts it on the new machine.

        Only a `suspended` computer is evacuated, and never while a turn uses
        it or an idle release runs; a turn arriving meanwhile waits for it.
        Repeat the same ID after an interruption: a turn's own relocation that
        names the same ID resumes the same transfer. Returns the completed
        `ComputerTransfer`, or None when the computer was not suspended or is
        in use.
        """
        if not _bounded(transfer_id) or (target is not None and not _bounded(target)):
            raise ValueError("A stable transfer ID and bounded placement are required")
        if self._using.get(key) or key in self._releasing:
            return None
        row = await self._row(key)
        record = await self._transfer(key, transfer_id)
        if record is None and (not row or row["state"] != "suspended"):
            return None
        done = asyncio.get_running_loop().create_future()
        self._releasing[key] = done

        async def trusted(con=None):
            return None

        try:
            return await self._carry(_StoredAllocation(key), transfer_id, target, trusted, states=("suspended",), holding=True)
        finally:
            self._releasing.pop(key, None)
            done.set_result(None)

    def run_binding(self, capability_catalog, select, relocate=None):
        """A `RunContextBinding` that gives a run the computer the host assigns it.

        `select(request, context)` is host policy: it returns the
        `ComputerTask` this run uses, or None for a run without a computer.
        The binding provisions it (idempotent), attaches it under the run's own
        verified context and keeps its remote sources mounted for exactly the
        run's execution, as `tools` does around `Runtime.submit`.

        `relocate(request, context, task, lease)` is optional host policy: a
        transfer ID when the current placement must move before this run uses
        it (its node is being drained, for instance). The binding then moves
        the computer through `transfer` under the run's context and attaches
        its new placement; the transfer's own guarantees apply.
        """
        return _RunComputer(self, capability_catalog, select, relocate)

    def _offered(self, server, tool, standing, rights):
        """Whether some invocation of this declared tool is open to narrower rights."""
        if desktop_tool(tool["name"], tool.get("input_schema"), tool.get("_meta", {})):
            if "computer.viewer.input" in rights:
                return True
            capture = invocation_class(tool, {"action": "get_screenshot"}) == "read_only"
            if capture and "computer.viewer.capture" in rights:
                return True
        return "computer.read" in rights and standing.reads(server, tool["name"]) and _can_read(tool)

    async def catalog(self, context, selectors):
        lease, standing, rights = await self._enter(context, "computer.use")
        exact = {"host_id": lease.host_id, "generation": lease.generation}
        if any(k in selectors and selectors[k] != v for k, v in exact.items()):
            raise CapabilityUnavailable("A different computer cannot satisfy this request")
        topology = await remote_catalog(self.transport, context, {**selectors, **exact})
        await self._lease(context, "computer.publish")
        if not topology.available:
            return None
        rows = [r for r in topology.rows if all(r[k] == v for k, v in exact.items())]
        for row in rows:
            self._rows[(row["host_id"], row["generation"], row["server"], row["catalog_digest"])] = row
            while len(self._rows) > 256:
                self._rows.popitem(last=False)
        if rights is not None:
            # Without ordinary use a principal sees exactly the tools it could
            # invoke, and only on servers whose declarations the host reviewed.
            narrowed = []
            for row in rows:
                tools = [
                    tool
                    for tool in row["tools"]
                    if row["server"] in self.reviewed and self._offered(row["server"], tool, standing, rights)
                ]
                if tools:
                    narrowed.append({**row, "tools": tools})
            rows = narrowed
        return {"servers": rows, "truncated": not topology.complete}

    async def _declared(self, context, scope, name):
        """The exact tool declaration a reference was issued under."""
        identity = tuple(scope.get(k) for k in ("host_id", "generation", "server", "catalog_digest"))
        row = self._rows.get(identity)
        if row is None:
            selectors = {k: scope.get(k) for k in ("host_id", "generation", "server")}
            topology = await remote_catalog(self.transport, context, selectors)
            for candidate in topology.rows:
                if tuple(candidate.get(k) for k in ("host_id", "generation", "server", "catalog_digest")) == identity:
                    row = self._rows[identity] = candidate
        tool = next((t for t in row["tools"] if t["name"] == name), None) if row else None
        if tool is None:
            raise CapabilityUnavailable("The exact remote catalog changed")
        return tool

    async def _judge(self, context, scope, name, arguments):
        """Declared effect of one invocation and its desktop role, from a reviewed server only."""
        reviewed = scope.get("server") in self.reviewed
        if arguments is None:
            # A declared interface resource is read through its server.
            return "read_only", None, reviewed
        tool = await self._declared(context, scope, name)
        if not reviewed:
            return "mutating", None, False
        desktop = None
        if desktop_tool(tool["name"], tool.get("input_schema"), tool.get("_meta", {})):
            desktop = desktop_action(arguments)
        return invocation_class(tool, arguments), desktop, True

    @staticmethod
    def _right(standing, rights, scope, name, effect, desktop, reviewed):
        """The narrower right that admits this exact invocation, if any."""
        if not reviewed:
            return None
        if desktop == "capture" and effect == "read_only" and "computer.viewer.capture" in rights:
            return "computer.viewer.capture"
        if desktop == "input" and "computer.viewer.input" in rights:
            return "computer.viewer.input"
        if effect == "read_only" and "computer.read" in rights and standing.reads(scope.get("server"), name):
            return "computer.read"
        return None

    @staticmethod
    def _same_target(lease, host_id, generation):
        if host_id != lease.host_id or type(generation) is not int or generation != lease.generation:
            raise CapabilityUnavailable("A different computer cannot satisfy this request")

    async def _dispatch(self, context, scope, invoke, name, arguments=None):
        lease, standing, rights = await self._enter(context, "computer.use")
        self._same_target(lease, scope.get("host_id"), scope.get("generation"))
        admission = {}
        effect = "mutating"
        if rights is not None or self.control_hold is not None:
            effect, desktop, reviewed = await self._judge(context, scope, name, arguments)
        if rights is not None:
            subject = None if arguments is None else name
            right = self._right(standing, rights, scope, subject, effect, desktop, reviewed)
            if right is None:
                raise AuthorizationDenied("Not authorized for computer.use")
            if right != "computer.viewer.input":
                # The device edge can refuse anything above what was admitted.
                admission["ceiling"] = "read_only"
        if self.control_hold is not None and effect != "read_only":
            admission["control"] = await self._steer(context, lease.allocation)
        await self._lease(context, "computer.publish")
        target = {**scope, "admission": admission} if admission else scope
        running = invoke(context, target, name, *(() if arguments is None else (arguments,)))
        result = await self._supervise(context, lease.allocation, running, admission.get("control"))
        await self._lease(context, "computer.publish")
        return result

    async def _supervise(self, context, key, running, control):
        """Await a device call while its caller keeps access and, for a change, direction.

        Revocation, a fenced lease or a person taking direction from a turn
        cancels the call at the next check. The transport receives that
        cancellation. A change may already have begun on the device, so its
        outcome is reported as unknown, never as not applied. A running
        change keeps its holder's direction from lapsing.
        """
        call = asyncio.ensure_future(running)
        if self.recheck is None:
            return await call
        try:
            while True:
                done, _ = await asyncio.wait((call,), timeout=self.recheck)
                if done:
                    return call.result()
                await self._enter(context, "computer.use")
                if control is not None:
                    try:
                        current = await self._steer(context, key)
                    except ComputerInputBusy:
                        current = None
                    if current != control:
                        raise CapabilityUnavailable(
                            "Another participant took direction while this change ran; its outcome is unknown"
                        )
        except BaseException:
            call.cancel()
            await asyncio.gather(call, return_exceptions=True)
            raise

    async def admit_target(self, context, host_id, generation):
        """The receiving host calls this with authenticated context and its own current enrollment."""
        lease = await self._lease(context, "computer.use")
        self._same_target(lease, host_id, generation)
        return lease

    async def call(self, context, scope, name, arguments):
        return await self._dispatch(context, scope, self.transport.call, name, arguments)

    async def read(self, context, scope, uri):
        return await self._dispatch(context, scope, self.transport.read, uri)

    async def stream(self, context, scope, name, options):
        """Live media of the mounted desktop, admitted and rechecked as a capture.

        Every packet leaves only while the caller still holds this exact lease,
        capture permission and publication. A principal without ordinary use
        also needs the desktop on a reviewed server to declare capture read-only.
        """
        produce = getattr(self.transport, "stream", None)
        if not callable(produce):
            raise CapabilityUnavailable("The provider has no live media transport")

        async def admit():
            lease, standing, rights = await self._enter(context, "computer.use")
            self._same_target(lease, scope.get("host_id"), scope.get("generation"))
            await self._lease(context, "computer.viewer.capture")
            tool = await self._declared(context, scope, name)
            if not desktop_tool(tool["name"], tool.get("input_schema"), tool.get("_meta", {})):
                raise CapabilityUnavailable("Live media belongs to the desktop")
            if rights is not None:
                judged = await self._judge(context, scope, name, {"action": "get_screenshot"})
                if self._right(standing, rights, scope, name, *judged) != "computer.viewer.capture":
                    raise AuthorizationDenied("Not authorized for computer.viewer.capture")
            await self._lease(context, "computer.publish")

        await admit()
        packets = produce(context, {**scope, "admission": {"ceiling": "read_only"}}, name, options)
        try:
            async for packet in packets:
                await admit()
                yield packet
        finally:
            close = getattr(packets, "aclose", None)
            if callable(close):
                await close()


class _RunComputer:
    def __init__(self, broker, capability_catalog, select, relocate=None):
        self.broker, self.catalog, self.select, self.relocate = broker, capability_catalog, select, relocate

    @asynccontextmanager
    async def bind(self, request, context):
        try:
            task = await self.select(request, context)
        except CapabilityUnavailable as exc:
            # The host's policy says no computer can serve this run now.
            if isinstance(exc, ComputerUnavailable):
                raise
            raise ComputerUnavailable(str(exc)) from exc
        if task is None:
            yield context
            return
        if not isinstance(task, ComputerTask):
            raise TypeError("A run's computer must be a ComputerTask")
        try:
            await self.broker.provision(context, task)
            lease = await self.broker.attach(context, task)
        except CapabilityUnavailable as exc:
            if isinstance(exc, ComputerUnavailable):
                raise
            raise ComputerUnavailable(str(exc)) from exc
        try:
            transfer_id = await self.relocate(request, context, task, lease) if self.relocate is not None else None
        except CapabilityUnavailable as exc:
            if isinstance(exc, ComputerUnavailable):
                raise
            raise ComputerUnavailable(str(exc)) from exc
        if transfer_id is not None:
            moved = await self.broker.transfer(context, task, transfer_id)
            if moved.state != "completed":
                raise CapabilityUnavailable("The computer's move before this run did not complete")
            lease = await self.broker.attach(context, task)
        async with self.broker.tools(self.catalog, context, lease) as bound:
            yield bound
