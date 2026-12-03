"""Transport-independent contracts. Only authenticated host code creates contexts.

Wire adapters must never accept principals, authority or capability leases from
caller JSON. Credentials do not belong in contexts or persisted run snapshots.
"""
from __future__ import annotations
from dataclasses import asdict, dataclass, replace
from typing import Any, Iterable, Literal, Mapping, Protocol, Sequence
import base64
import binascii
import hashlib
import json


AutomationRunKind = Literal["scheduled_task", "workflow"]


class AutomationRunCancellationStore(Protocol):
    """Write cancellation intents to the same projections used by the scheduler."""

    async def flag_automation_runs_cancelling(
        self, kind: AutomationRunKind, definition_id: str, run_ids: Sequence[str],
    ) -> list[str]:
        """Atomically transition only the exact host-authorized run IDs.

        Queued projections become terminal. Starting or running projections
        become cancelling for the owning scheduler to drain. Return changed
        IDs once, in request order. Missing, unrelated and settled rows and
        previous cancellation requests are left alone.
        """
        ...


def canonical_json(value: Any) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False)


@dataclass(frozen=True, slots=True)
class PrincipalRef:
    authority: str
    tenant_id: str
    subject_id: str
    kind: str = "user"

    def __post_init__(self) -> None:
        if not all(isinstance(v, str) and v.strip() for v in (self.authority, self.tenant_id, self.subject_id, self.kind)):
            raise ValueError("A principal requires authority, tenant, subject and kind")

    @property
    def key(self) -> str:
        return canonical_json(asdict(self))


@dataclass(frozen=True, slots=True)
class ResourceRef:
    kind: str
    tenant_id: str
    resource_id: str


@dataclass(frozen=True, slots=True)
class CapabilityLease:
    source_id: str
    instance_id: str
    generation: str


CATALOG_PARTITION_PREFIX = "openagent.catalog-partition:"


@dataclass(frozen=True, slots=True)
class ExecutionContext:
    author: PrincipalRef
    initiator: PrincipalRef
    authority: PrincipalRef
    session_id: str
    agent_id: str
    audience: tuple[PrincipalRef, ...]
    scopes: tuple[str, ...] = ()
    delegation_id: str | None = None
    capabilities: tuple[CapabilityLease, ...] = ()
    ingress_id: str | None = None
    parent_run_id: str | None = None
    deferred: bool = False

    def __post_init__(self) -> None:
        if not self.session_id or not self.agent_id or not self.audience:
            raise ValueError("An execution requires session, agent and explicit result audience")
        if not all(isinstance(v, tuple) for v in (self.audience, self.scopes, self.capabilities)):
            raise TypeError("Execution context collections must be immutable tuples")
        if any(p.tenant_id != self.tenant_id for p in (self.author, self.initiator, *self.audience)):
            raise ValueError("Cross-tenant work requires a separate host-mediated operation")
        if self.deferred and self.capabilities:
            raise ValueError("Deferred work cannot retain temporary capabilities")
        if self.deferred and not self.delegation_id:
            raise ValueError("Deferred work requires an explicit delegation")
        # A trusted host can issue a context restricted to a separate catalog.
        # Its selector grants no rights and must never be ambiguous.
        self.catalog_partition

    @property
    def catalog_partition(self) -> str | None:
        values = [s[len(CATALOG_PARTITION_PREFIX):] for s in self.scopes
                  if isinstance(s, str) and s.startswith(CATALOG_PARTITION_PREFIX)]
        if len(values) > 1 or (values and (not values[0] or len(values[0]) > 200)):
            raise ValueError("Invalid execution catalog partition")
        return values[0] if values else None

    @property
    def tenant_id(self) -> str:
        return self.authority.tenant_id

    @property
    def coalescing_key(self) -> str:
        return hashlib.sha256(canonical_json(asdict(self)).encode()).hexdigest()

    def child(self, *, session_id: str, run_id: str, agent: PrincipalRef, deferred: bool = False) -> ExecutionContext:
        if agent.kind != "agent":
            raise ValueError("Child messages must retain agent authorship")
        return replace(self, author=agent, session_id=session_id, parent_run_id=run_id,
                       capabilities=() if deferred else self.capabilities,
                       ingress_id=None if deferred else self.ingress_id, deferred=deferred)

    def snapshot(self) -> dict[str, Any]:
        return asdict(self)


class AuthorizationDenied(PermissionError):
    pass


class ServingUnavailable(RuntimeError):
    """The deployment is fenced or the operator must drain writers before switching."""


class WorkerLeaseExpired(RuntimeError):
    """This process has definitively lost its storage write identity."""


class AdmissionCapacityExceeded(RuntimeError):
    """The worker has no remaining in-process execution slots."""


class RunAdmissionPending(RuntimeError):
    """This attempt stopped before admission. Retry the authenticated request under its original key."""

    def __init__(self, retry_after_seconds: int):
        if type(retry_after_seconds) is not int or not 1 <= retry_after_seconds <= 3600:
            raise ValueError("Expected a retry interval between 1 and 3600 seconds")
        self.retry_after_seconds = retry_after_seconds
        super().__init__("Run admission is waiting for a host prerequisite")


class RunAdmissionReadiness(Protocol):
    async def retry_after(self, request: RunRequest, context: ExecutionContext) -> int | None:
        """Return None when ready or a bounded retry delay. Never submit inference or run tools."""
        ...


class IdempotencyConflict(ValueError):
    pass


class Authorizer(Protocol):
    async def authorize(self, context: ExecutionContext, action: str, resource: ResourceRef,
                        *, audience: tuple[PrincipalRef, ...] = ()) -> bool: ...


async def require_authorized(authorizer: Authorizer, context: ExecutionContext, action: str,
                             resource: ResourceRef, *, audience: tuple[PrincipalRef, ...] = ()) -> None:
    if resource.tenant_id != context.tenant_id or not await authorizer.authorize(context, action, resource, audience=audience):
        raise AuthorizationDenied(f"Not authorized for {action}")


class IdentityDirectory(Protocol):
    async def resolve(self, principal: PrincipalRef) -> Mapping[str, Any] | None: ...


class CredentialResolver(Protocol):
    async def resolve(self, credential_ref: str, context: ExecutionContext) -> Any: ...


class ModelCatalog(Protocol):
    async def list_models(self, context: ExecutionContext) -> tuple[Mapping[str, Any], ...]: ...
    async def resolve(self, model_ref: str, context: ExecutionContext) -> Any: ...


class ModelCatalogManagement(Protocol):
    """Host-owned provider and model records for the embedded Models module.

    Mutations must be scoped to the verified execution context. Provider fields
    carry opaque credential references. Resolve the referenced secret through
    CredentialResolver when constructing or admitting the live model request.
    """

    async def providers(self, context: ExecutionContext) -> Iterable[Mapping[str, Any]]: ...
    async def create_provider(self, context: ExecutionContext, fields: Mapping[str, Any]) -> Mapping[str, Any]: ...
    async def update_provider(self, context: ExecutionContext, provider_id: str, fields: Mapping[str, Any]) -> Mapping[str, Any]: ...
    async def delete_provider(self, context: ExecutionContext, provider_id: str) -> None: ...
    async def create_model(self, context: ExecutionContext, fields: Mapping[str, Any]) -> Mapping[str, Any]: ...
    async def update_model(self, context: ExecutionContext, model_id: str, fields: Mapping[str, Any]) -> Mapping[str, Any]: ...
    async def delete_model(self, context: ExecutionContext, model_id: str) -> None: ...


class DelegationService(Protocol):
    async def validate(self, context: ExecutionContext) -> bool: ...


@dataclass(frozen=True, slots=True)
class SessionRef:
    """Stable session identity across local and federated host backends."""
    authority: str
    tenant_id: str
    agent_id: str
    session_id: str

    def __post_init__(self) -> None:
        if not all(isinstance(value, str) and value.strip() for value in
                   (self.authority, self.tenant_id, self.agent_id, self.session_id)):
            raise ValueError("A session reference requires authority, tenant, agent and session")

    @property
    def token(self) -> str:
        encoded = canonical_json(asdict(self)).encode()
        return base64.urlsafe_b64encode(encoded).decode().rstrip("=")

    @classmethod
    def parse(cls, token: str) -> "SessionRef":
        if not isinstance(token, str) or not token:
            raise ValueError("Session reference is required")
        try:
            padded = token + "=" * (-len(token) % 4)
            value = json.loads(base64.urlsafe_b64decode(padded).decode())
            return cls(**value)
        except (ValueError, TypeError, KeyError, json.JSONDecodeError, binascii.Error, UnicodeError) as exc:
            raise ValueError("Invalid session reference") from exc


class ToolInvocationStore(Protocol):
    """Optional saved display-data lookup; hosts must authorize session.read.

    References select only the exact verified session. A matching saved binding
    is presentation data and never a new grant to invoke its tool.
    """
    async def read_tool_invocation(self, reference: SessionRef, tool_call_id: str,
                                   context: ExecutionContext) -> Mapping[str, Any]: ...


class SessionStore(Protocol):
    """Mandatory session substrate implemented by the runtime store adapter."""
    async def list_sessions(self, context: ExecutionContext, *, include_archived: bool,
                            limit: int, cursor: str | None = None,
                            agent_id: str | None = None) -> Mapping[str, Any]: ...
    async def search_sessions(self, context: ExecutionContext, *, query: str,
                              limit: int, cursor: str | None = None,
                              agent_id: str | None = None) -> Mapping[str, Any]: ...
    async def read_session(self, reference: SessionRef, context: ExecutionContext, *,
                           limit: int, cursor: str | None = None) -> Mapping[str, Any]: ...
    async def create_session(self, reference: SessionRef, context: ExecutionContext, *,
                             title: str | None, parent: SessionRef | None = None) -> Mapping[str, Any]: ...
    async def rename_session(self, reference: SessionRef, context: ExecutionContext, *, title: str) -> Mapping[str, Any]: ...
    async def archive_session(self, reference: SessionRef, context: ExecutionContext) -> Mapping[str, Any]: ...
    async def restore_session(self, reference: SessionRef, context: ExecutionContext) -> Mapping[str, Any]: ...
    async def purge_session(self, reference: SessionRef, context: ExecutionContext) -> None: ...


@dataclass(frozen=True, slots=True)
class RunRequest:
    run_id: str
    session_id: str
    idempotency_key: str
    input: str
    deadline_seconds: float | None = None
    attachments: tuple[Mapping[str, Any], ...] = ()
    model_ref: str | None = None
    steer_run_id: str | None = None

    def __post_init__(self) -> None:
        if not all(isinstance(v, str) and v.strip() for v in (self.run_id, self.session_id, self.idempotency_key)):
            raise ValueError("Stable run, session and idempotency IDs are required")
        if not isinstance(self.input, str):
            raise TypeError("Run input must be text")
        if self.steer_run_id is not None and (not isinstance(self.steer_run_id, str) or not self.steer_run_id or self.steer_run_id == self.run_id):
            raise ValueError("Steering requires a different, exact target run ID")
        if not isinstance(self.attachments, tuple):
            raise TypeError("Attachments must be an immutable tuple of verified references")
        if self.deadline_seconds is not None and self.deadline_seconds <= 0:
            raise ValueError("The run deadline must be positive")

    def fingerprint(self, context: ExecutionContext) -> str:
        return hashlib.sha256(canonical_json({"request": asdict(self), "context": context.snapshot()}).encode()).hexdigest()


TERMINAL_STATUSES = frozenset({"success", "failed", "cancelled", "rejected", "interrupted", "skipped", "timed_out"})

# A run that never started when its runtime closed or was lost ends
# `cancelled` with this output: nothing ran, and submitting the same request
# under the same key admits it again, once (a store with `readmit_withdrawn`).
# A run that had started ends `interrupted`: its effects are unknown and it is
# never replayed. RUN_WITHDRAWAL_CONTRACT names this behaviour.
WITHDRAWN_BEFORE_START = {"reason": "withdrawn_before_start", "effects": "none", "retry_allowed": True}
RUN_WITHDRAWAL_CONTRACT = 1


@dataclass(frozen=True, slots=True)
class AcceptedRunRequest:
    """Immutable admission evidence, without reusable credentials or leases."""
    request: RunRequest
    author: PrincipalRef
    initiator: PrincipalRef
    authority: PrincipalRef
    audience: tuple[PrincipalRef, ...] = ()
    scopes: tuple[str, ...] = ()
    delegation_id: str | None = None
    ingress_id: str | None = None
    parent_run_id: str | None = None
    deferred: bool = False


@dataclass(frozen=True, slots=True)
class RunRecord:
    run_id: str
    session_id: str
    tenant_id: str
    status: str
    request_digest: str
    output: Any = None
    cancel_requested: bool = False
    parent_run_id: str | None = None

    @property
    def terminal(self) -> bool:
        return self.status in TERMINAL_STATUSES


@dataclass(frozen=True, slots=True)
class RunEvent:
    cursor: int
    run_id: str
    kind: str
    payload: Mapping[str, Any]


@dataclass(frozen=True, slots=True)
class RunEventPage:
    events: tuple[RunEvent, ...]
    cursor: int
    has_more: bool

    @staticmethod
    def validate(after: int, limit: int) -> None:
        if type(after) is not int or not 0 <= after <= 2**63 - 1:
            raise ValueError("Invalid event cursor")
        if type(limit) is not int or not 1 <= limit <= 1000:
            raise ValueError("Event page limit must be between 1 and 1000")

    @classmethod
    def from_window(cls, rows: tuple[RunEvent, ...], after: int, limit: int) -> RunEventPage:
        page = rows[:limit]
        return cls(page, page[-1].cursor if page else after, len(rows) > limit)


@dataclass(frozen=True, slots=True)
class RunFinalAnswer:
    run_id: str
    segment_run_id: str
    final_answer: Mapping[str, Any] | None


class RunReplayReader(Protocol):
    """Optional indexed reads on a runtime store. Window limits include lookahead."""
    async def event_window(self, run_id: str, after: int, limit: int) -> tuple[RunEvent, ...]: ...
    async def final_answer_for_run(self, run_id: str) -> Mapping[str, Any] | None: ...


class RuntimeStore(SessionStore, Protocol):
    async def start(self) -> None: ...
    async def close(self) -> None: ...
    async def accept(self, request: RunRequest, context: ExecutionContext) -> tuple[RunRecord, bool]: ...
    async def get(self, run_id: str) -> RunRecord | None: ...
    async def accepted_request(self, run_id: str) -> AcceptedRunRequest: ...
    async def transition(self, run_id: str, status: str, *, output: Any = None) -> RunRecord: ...
    async def request_cancel(self, run_id: str) -> RunRecord: ...
    async def reserve_cancel(self, run_id: str, context: ExecutionContext) -> RunRecord: ...
    async def append_event(self, run_id: str, kind: str, payload: Mapping[str, Any]) -> RunEvent: ...
    async def events(self, run_id: str, after: int = 0) -> tuple[RunEvent, ...]: ...
    async def recover(self) -> None: ...
    async def children(self, run_id: str) -> tuple[RunRecord, ...]: ...
    async def begin_tool(self, run_id: str, call_id: str, binding: Mapping[str, Any], arguments: Mapping[str, Any]) -> None: ...
    async def finish_tool(self, run_id: str, call_id: str, *, result: Any = None, error: Mapping[str, Any] | None = None) -> None: ...


class AgentExecutor(Protocol):
    async def execute(self, request: RunRequest, context: ExecutionContext, runtime: Any) -> Any: ...
