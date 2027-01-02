"""One catalog and dispatcher for functions, MCPs and connected applications."""
from __future__ import annotations
from collections import OrderedDict
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field, replace, asdict, is_dataclass
from typing import Any, Awaitable, Callable, Mapping, Protocol
import asyncio
import copy
import secrets
import json
from .capability_decisions import (CapabilityDecisionHandoff, CapabilityDecisionHost,
                                   CapabilityDecisionUnavailable, _DecisionEffect, _DecisionInvocation,
                                   _decision_arguments, _decision_invocation)
from .content_privacy import ContentOrigin, ToolResultPrivacyPublisher, ToolResultProvenance
from .contracts import Authorizer, CapabilityLease, ExecutionContext, ResourceRef, require_authorized


class TransientToolTransportError(ConnectionError):
    """Sanitized, retryable transport failure; it does not attest effect safety."""

    def __init__(self):
        super().__init__("The tool transport is temporarily unavailable")


# Only trusted wait steps, goal checks and monitors enter this scope. Empty effects by itself
# is not a read-only assertion (many remote catalogs omit effect metadata).
_repeatable_read_probe = ContextVar("openagent_repeatable_read_probe", default=False)


_procedure_reads = ContextVar("openagent_procedure_reads", default=None)


def procedure_read_only() -> bool:
    return _procedure_reads.get() is not None


@contextmanager
def procedure_reads(pairs):
    """During conditional work, only explicitly attested read tools can run."""
    if pairs is None:
        yield
        return
    inherited = _procedure_reads.get()
    allowed = frozenset(pairs)
    token = _procedure_reads.set(allowed if inherited is None else allowed & inherited)
    try:
        yield
    finally:
        _procedure_reads.reset(token)


_only_tools = ContextVar("openagent_only_tools", default=None)


@contextmanager
def only_tools(names):
    """During this work no tool runs but the ones named here, whatever else allows more.

    A name matches as its source offers it, and with the source in front of it
    (``read_note`` of ``vault`` is ``vault_read_note``). The check is made when
    a tool is called, on every route to it: a tool that is listed nowhere is
    refused also when a discovery gateway or a script asks for it. Scopes
    narrow: inside another one only the names both allow remain.
    """
    allowed = frozenset(names)
    outer = _only_tools.get()
    token = _only_tools.set(allowed if outer is None else outer & allowed)
    try:
        yield
    finally:
        _only_tools.reset(token)


def _tool_denied(source_id: str, name: str) -> bool:
    allowed = _only_tools.get()
    if allowed is None:
        return False
    prefix = "".join(ch if ch.isalnum() or ch == "_" else "_" for ch in source_id)
    return name not in allowed and prefix + "_" + name not in allowed


DENIED_TOOL_ERROR = "This work is not allowed to call this tool"


def tool_denied(name: str) -> bool:
    """Whether the work in progress is refused the tool a model calls by this name."""
    allowed = _only_tools.get()
    return allowed is not None and name not in allowed


async def run_read_probe(callback, argument):
    """Run a trusted observation under the same capability boundary as a WaitStep."""
    token = _repeatable_read_probe.set(True)
    try:
        return await asyncio.wait_for(callback(argument), timeout=10)
    finally:
        _repeatable_read_probe.reset(token)


class ToolPreconditionFailed(ValueError):
    """A trusted native executor verified a transaction did not apply any effect."""

    code = "precondition_failed"
    recovery = "Read the current state and reconcile the requested change."

    def receipt(self):
        return {"error_type": self.code, "effects": "none", "retry_allowed": False,
                "recovery": self.recovery}

    def model_result(self):
        return {"isError": True, "structuredContent": self.receipt(),
                "content": [{"type": "text", "text": self.recovery}]}


class CapabilityUnavailable(LookupError):
    pass


NETWORK_EGRESS = frozenset({"none", "local", "remote"})
NETWORK_POLICIES = frozenset({"open", "local"})


class NetworkEgressDenied(CapabilityUnavailable):
    """The host's network policy excludes where this source sends its traffic.

    Distinct from an unreachable or slow source: nothing was sent, and the
    tool stays unavailable until the host's policy or the source's declared
    egress changes.
    """

    code = "network_egress_denied"


class PreDispatchReferenceError(CapabilityUnavailable):
    """A classification for an exact, rejected reference before dispatch."""

    def __init__(self, message: str, *, call_id: str | None = None):
        super().__init__(message)
        self.call_id = call_id


class StaleCapabilityReference(PreDispatchReferenceError):
    """Previously issued to this exact context. Fresh discovery is required."""
    status = "stale_reference"


class CapabilitySourceTemporarilyUnavailable(PreDispatchReferenceError):
    """The host currently authorizes disclosure of this source's outage."""
    status = "temporarily_unavailable"


def ui_resource_uri(metadata: Mapping[str, Any]) -> Any:
    """Read the current and legacy MCP Apps URI spelling as presentation data."""
    if not isinstance(metadata, Mapping):
        return None
    ui = metadata.get("ui")
    return (ui.get("resourceUri") if isinstance(ui, Mapping) else None) or metadata.get("ui/resourceUri")


def tool_visible(metadata: Mapping[str, Any], surface: str) -> bool:
    """MCP Apps visibility is presentation routing, never an authorization grant."""
    ui = metadata.get("ui") if isinstance(metadata, Mapping) else None
    visibility = ui.get("visibility") if isinstance(ui, Mapping) else None
    if visibility is None:
        return True
    return (isinstance(visibility, (list, tuple)) and bool(visibility)
            and all(value in {"model", "app"} for value in visibility) and surface in visibility)


@dataclass(frozen=True, slots=True)
class ToolDefinition:
    name: str
    description: str
    input_schema: Mapping[str, Any]
    effects: frozenset[str] = frozenset()
    metadata: Mapping[str, Any] = field(default_factory=dict)
    # A trusted source may retire an individual tool within a live registration.
    # This contributes to its opaque reference, never its provider-facing schema.
    binding_generation: str | None = None


@dataclass(frozen=True, slots=True)
class ToolDescriptor:
    tool_ref: str
    name: str
    description: str
    input_schema: Mapping[str, Any]
    source_id: str
    target_label: str
    effects: frozenset[str] = frozenset()
    metadata: Mapping[str, Any] = field(default_factory=dict)
    # Where the source sends network traffic, as its host declared it:
    # "none", "local" (this host only), "remote", or None when undeclared.
    network_egress: str | None = None


@dataclass(frozen=True, slots=True)
class ToolInventoryEntry:
    """Read-only durable binding metadata; never an invocation reference."""
    source_id: str
    name: str
    description: str
    input_schema: Mapping[str, Any]
    target_label: str
    metadata: Mapping[str, Any] = field(default_factory=dict)


class DiscoveredTools(tuple):
    """The tools of one discovery.

    ``failed_sources`` names authorized sources that did not answer. Their tools
    are missing from the listing; that is not evidence that they do not exist.
    """

    failed_sources: tuple[str, ...] = ()


# One slow source must not hold up a turn. Work addressed to a single source
# keeps that source's own limit.
_SOURCE_DISCOVERY_SECONDS = 15.0
_CONCURRENT_DISCOVERIES = 8


class CapabilitySource(Protocol):
    async def discover(self, context: ExecutionContext) -> tuple[ToolDefinition, ...]: ...


class ToolExecutor(Protocol):
    async def call_tool(self, name: str, arguments: Mapping[str, Any], context: ExecutionContext) -> Any: ...


@dataclass(slots=True)
class _Registration:
    source_id: str
    source: CapabilitySource
    executor: ToolExecutor
    target_label: str
    managed: bool
    lease: CapabilityLease | None
    trusted_effects: Mapping[str, frozenset[str]] | frozenset[str] = frozenset()
    graph_generation: int | None = None
    visible_from_revision: int = 0
    revoked: bool = False
    result_provenance: Callable | None = None
    invocation_provenance: Callable | None = None
    privacy_fenced: Mapping[str, bool] | bool = False
    references: OrderedDict[str, tuple[str, ToolDefinition]] = field(default_factory=OrderedDict)
    partition: str | None = None
    remote_instance: tuple[str, int] | None = None
    network_egress: str | None = None


EffectObserver = Callable[[ToolDescriptor, Mapping[str, Any], Any, ExecutionContext, str], Awaitable[None]]


class CapabilityCatalog:
    """Per-runtime trusted registrations. A persisted reference grants nothing.

    Registration is a host API. User management must call install/remove; no
    mutable DB metadata can turn a host registration into a user-owned source.
    """

    supports_result_attribution_reauthorization = True

    def __init__(self, authorizer: Authorizer, *, allow_dynamic: bool = False,
                 observers: tuple[EffectObserver, ...] = (), network_policy: str = "open",
                 reference_capacity: int = 4096) -> None:
        if type(reference_capacity) is not int or reference_capacity < 1:
            raise ValueError("Expected a positive reference capacity")
        self.reference_capacity = reference_capacity
        if network_policy not in NETWORK_POLICIES:
            raise ValueError("network_policy must be 'open' or 'local'")
        # "open": every registered source may be used. "local": only sources
        # whose host declared no egress or egress to this host only; an
        # undeclared source is excluded (its egress is unknown).
        self.network_policy = network_policy
        self.authorizer = authorizer
        self.allow_dynamic = allow_dynamic
        self.observers = observers
        self._sources: dict[tuple[str, int | None], _Registration] = {}
        self._refs: dict[str, tuple[_Registration, ToolDefinition]] = {}
        # Only an exact context that actually obtained the opaque reference
        # may receive a more specific failure. Receipts confer no authority,
        # retain no toolkit, and naturally expire on restart or eviction.
        self._discovery_receipts: OrderedDict[tuple[str, str], tuple[str, int | None, int, str]] = OrderedDict()
        self._revision = 0
        self._active_generation: int | None = None

    @property
    def revision(self) -> int:
        return self._revision

    def snapshot_revision(self) -> int:
        """Capture the topology visible to a newly admitted run."""
        return self._revision

    def activate_generation(self, generation: int | None) -> None:
        self._active_generation = generation

    def _next_revision(self) -> int:
        self._revision += 1
        return self._revision

    def register(self, source_id: str, source: CapabilitySource, executor: ToolExecutor, *,
                 target_label: str, lease: CapabilityLease | None = None,
                 trusted_effects: Mapping[str, frozenset[str]] | frozenset[str] = frozenset(),
                 graph_generation: int | None = None, result_provenance: Callable | None = None,
                 privacy_fenced: Mapping[str, bool] | bool = False, invocation_provenance: Callable | None = None,
                 partition: str | None = None, remote_instance: tuple[str, int] | None = None,
                 network_egress: str | None = None) -> None:
        self._register(source_id, source, executor, target_label=target_label, managed=True,
                       lease=lease, trusted_effects=trusted_effects,
                       graph_generation=graph_generation, result_provenance=result_provenance,
                       privacy_fenced=privacy_fenced,invocation_provenance=invocation_provenance,
                       partition=partition,remote_instance=remote_instance,network_egress=network_egress)

    def register_user_source(self, source_id: str, source: CapabilitySource, executor: ToolExecutor, *,
                             target_label: str, graph_generation: int | None = None,
                             network_egress: str | None = None) -> None:
        """Restore a user-owned source from the host's trusted registry service.

        This is a composition API, never a REST deserializer. Imported MCP
        metadata cannot choose this path or promote itself to a managed source.
        """
        if not self.allow_dynamic:
            raise PermissionError("This host has a fixed capability catalog")
        self._register(source_id, source, executor, target_label=target_label, managed=False,
                       graph_generation=graph_generation, network_egress=network_egress)

    def _register(self, source_id: str, source: CapabilitySource, executor: ToolExecutor, *,
                  target_label: str, managed: bool, lease: CapabilityLease | None = None,
                  trusted_effects: Mapping[str, frozenset[str]] | frozenset[str] = frozenset(),
                  graph_generation: int | None = None, result_provenance: Callable | None = None,
                  privacy_fenced: Mapping[str, bool] | bool = False, invocation_provenance: Callable | None = None,
                  partition: str | None = None, remote_instance: tuple[str, int] | None = None,
                  network_egress: str | None = None) -> None:
        key = (source_id, graph_generation)
        if network_egress is not None and network_egress not in NETWORK_EGRESS:
            raise ValueError("network_egress must be 'none', 'local' or 'remote'")
        if not source_id or key in self._sources:
            raise ValueError("Capability source IDs must be unique")
        if lease and lease.source_id != source_id:
            raise ValueError("The lease must identify this exact source")
        if partition is not None and (not isinstance(partition, str) or not 0 < len(partition) <= 200):
            raise ValueError("Invalid catalog partition")
        if remote_instance is not None and (not isinstance(remote_instance, tuple) or len(remote_instance) != 2
                or not isinstance(remote_instance[0], str) or not 0 < len(remote_instance[0]) <= 256
                or type(remote_instance[1]) is not int or remote_instance[1] < 1):
            raise ValueError("Invalid remote execution host identity")
        if not (type(privacy_fenced) is bool or (isinstance(privacy_fenced,Mapping)
                and all(isinstance(name,str) and type(value) is bool for name,value in privacy_fenced.items()))):
            raise ValueError('Privacy writer admission must be a trusted boolean policy')
        registration = _Registration(source_id, source, executor, target_label, managed,
                                     lease, trusted_effects, graph_generation,
                                     self._next_revision(), result_provenance=result_provenance,
                                     privacy_fenced=copy.deepcopy(privacy_fenced),invocation_provenance=invocation_provenance)
        registration.partition = partition
        registration.remote_instance = remote_instance
        registration.network_egress = network_egress
        self._sources[key] = registration

    def revoke(self, source_id: str) -> None:
        registrations = [registration for (name, _generation), registration in self._sources.items()
                         if name == source_id]
        if registrations:
            self._next_revision()
        for registration in registrations:
            registration.revoked = True
            self._sources.pop((registration.source_id, registration.graph_generation), None)
            for reference, _ in registration.references.values():
                self._refs.pop(reference, None)

    def revoke_registration(self, source_id: str, graph_generation: int | None) -> bool:
        registration = self._sources.pop((source_id, graph_generation), None)
        if registration is None:
            return False
        registration.revoked = True
        for reference, _ in registration.references.values():
            self._refs.pop(reference, None)
        self._next_revision()
        return True

    def revoke_generation(self, generation: int) -> None:
        registrations = [registration for (_name, current), registration in self._sources.items()
                         if current == generation]
        if registrations:
            self._next_revision()
        for registration in registrations:
            registration.revoked = True
            self._sources.pop((registration.source_id, registration.graph_generation), None)
            for reference, _ in registration.references.values():
                self._refs.pop(reference, None)

    def revoke_lease(self, lease: CapabilityLease) -> bool:
        """A delayed disconnect must never revoke a newer connection."""
        matches = [registration for (source_id, _generation), registration in self._sources.items()
                   if source_id == lease.source_id and registration.lease == lease]
        if len(matches) != 1:
            return False
        registration = matches[0]
        registration.revoked = True
        self._sources.pop((registration.source_id, registration.graph_generation), None)
        for reference, _ in registration.references.values():
            self._refs.pop(reference, None)
        self._next_revision()
        return True

    async def install(self, source_id: str, source: CapabilitySource, executor: ToolExecutor,
                      context: ExecutionContext, *, target_label: str) -> None:
        if not self.allow_dynamic:
            raise PermissionError("This host has a fixed capability catalog")
        await require_authorized(self.authorizer, context, "catalog.install", ResourceRef("capability", context.tenant_id, source_id))
        self._register(source_id, source, executor, target_label=target_label, managed=False)

    async def remove(self, source_id: str, context: ExecutionContext) -> None:
        registration = next((registration for registration in self._registrations_for_context(context)
                             if registration.source_id == source_id), None)
        if registration is None:
            raise CapabilityUnavailable(source_id)
        if registration.managed or not self.allow_dynamic:
            raise PermissionError("This capability source is managed by the host")
        await require_authorized(self.authorizer, context, "catalog.remove", ResourceRef("capability", context.tenant_id, source_id))
        self.revoke(source_id)

    def _execution_snapshot(self) -> tuple[int | None, int]:
        try:
            from .runtime import current_capability_revision, current_module_generation, current_runtime
            runtime = current_runtime()
            if runtime is not None and runtime.capabilities is self:
                generation = current_module_generation()
                revision = current_capability_revision()
                return (self._active_generation if generation is None else generation,
                        self._revision if revision is None else revision)
        except ImportError:
            pass
        return self._active_generation, self._revision

    def network_denied(self, registration: _Registration) -> bool:
        """Whether the catalog's network policy excludes this registration."""
        return self.network_policy == "local" and registration.network_egress not in {"none", "local"}

    def _available(self, registration: _Registration, context: ExecutionContext) -> bool:
        if self.network_denied(registration):
            return False
        from .tool_scope import current_capability_sources
        from .dream_evidence import DreamVaultSource, is_document_dream
        allowed = current_capability_sources()
        if allowed is not None and registration.source_id not in allowed:
            return False
        if is_document_dream(context) and not (
            registration.managed and registration.source_id == "vault"
            and isinstance(registration.source, DreamVaultSource)
        ):
            return False
        generation, revision = self._execution_snapshot()
        return (not registration.revoked and
                registration.partition == getattr(context, "catalog_partition", None) and
                self._sources.get((registration.source_id, registration.graph_generation)) is registration and
                registration.visible_from_revision <= revision and
                (registration.graph_generation is None or registration.graph_generation == generation) and
                (registration.lease is None or (
                    not getattr(context, "deferred", False) and
                    registration.lease in getattr(context, "capabilities", ())
                )))

    def _registrations_for_context(self, context: ExecutionContext) -> tuple[_Registration, ...]:
        return tuple(registration for registration in self._sources.values()
                     if self._available(registration, context))

    def has_source(self, source_id: str, context: ExecutionContext) -> bool:
        """Return whether *source_id* belongs to the current run snapshot.

        Hosts use this read-only check before applying their own audience and
        delegation policy.  Registration is the trusted composition boundary:
        callers cannot make an arbitrary source valid by naming it, and the
        result observes generation, admission revision, lease and revocation.
        """
        return any(registration.source_id == source_id
                   for registration in self._registrations_for_context(context))

    async def temporarily_unavailable_sources(
        self, context: ExecutionContext, *, source_id: str | None = None,
    ) -> tuple[tuple[str, str], ...]:
        """Report host-authorized source names only. Never issue a tool reference.

        A tool-specific grant cannot prove the right to learn that a source
        exists. The host must explicitly authorize status visibility for this
        exact registration and the entire audience. A filtering source wrapper
        must also explicitly support reporting its underlying source's status.
        """
        result = []
        for registration in self._registrations_for_context(context):
            if source_id is not None and registration.source_id != source_id:
                continue
            status = getattr(registration.source, "temporarily_unavailable", None)
            if not callable(status):
                continue
            resource = ResourceRef("capability", context.tenant_id, registration.source_id)
            if not await self.authorizer.authorize(context, "tool.discover", resource, audience=context.audience):
                continue
            if not await self.authorizer.authorize(
                context, "tool.discover_source_status", resource, audience=context.audience,
            ):
                continue
            # The availability predicate is synchronous. A wrapper that filters
            # tools must explicitly implement and attest this status path too.
            if self._available(registration, context) and status(context) is True:
                result.append((registration.source_id, registration.target_label))
        return tuple(result)

    async def inspect(self, context: Any, *, authorizer: Authorizer) -> tuple[ToolInventoryEntry, ...]:
        """Inspect host-owned schema metadata without constructing an agent turn.

        A host supplies its management authorizer. Only sources explicitly
        implementing inspect participate; temporary client registrations never
        do. Discovery/invocation still require the regular ExecutionContext.
        """
        result = []
        for registration in self._registrations_for_context(context):
            inspect = getattr(registration.source, "inspect", None)
            if registration.lease is not None or not callable(inspect):
                continue
            resource = ResourceRef("capability", context.tenant_id, registration.source_id)
            if not await authorizer.authorize(context, "catalog.inspect", resource, audience=()):
                continue
            definitions = tuple(await inspect(context))
            if (not self._available(registration, context) or
                    not await authorizer.authorize(context, "catalog.inspect", resource, audience=())):
                continue
            names = set()
            for definition in definitions:
                if definition.name in names or len(result) >= 4096:
                    raise ValueError("Catalog inventory is ambiguous or exceeds its bound")
                names.add(definition.name)
                result.append(ToolInventoryEntry(registration.source_id, definition.name, definition.description,
                    copy.deepcopy(definition.input_schema), registration.target_label, copy.deepcopy(definition.metadata)))
        return tuple(result)

    def _reference(self, registration, key, definition, *, batch_size=1):
        # Shared sources may expose different names to every caller. Keep
        # one complete discovery batch, not the history of all installations.
        refs = registration.references
        previous = refs.get(key)
        if previous and previous[1] == definition:
            refs.move_to_end(key)
            reference = previous[0]
        else:
            if previous:
                self._refs.pop(previous[0], None)
            reference = secrets.token_urlsafe(32)
            definition = copy.deepcopy(definition)
            refs[key] = reference, definition
            refs.move_to_end(key)
            self._refs[reference] = registration, definition
        while len(refs) > max(self.reference_capacity, batch_size):
            _, (expired, _) = refs.popitem(last=False)
            self._refs.pop(expired, None)
        return reference

    async def discover(self, context: ExecutionContext, *, source_id: str | None = None,
                       source_family: str | None = None) -> tuple[ToolDescriptor, ...]:
        """Discover current tools, optionally limiting discovery to one host-selected source.

        A discovery across all sources returns what the others offer when one of
        them fails or is too slow, and names it in ``failed_sources``. A
        discovery of one source raises that source's own error.
        """
        if source_family is not None and source_id is not None:
            raise ValueError("Select either a source or a source family")
        result: list[ToolDescriptor] = []
        failed: list[str] = []
        from .responses import ResponsePolicy
        policy = ResponsePolicy.for_turn(context)
        context_fingerprint = None
        authorized = []
        for registration in self._registrations_for_context(context):
            if source_id is not None and registration.source_id != source_id:
                continue
            if source_family is not None and registration.source_id != source_family:
                target = getattr(registration.source, "computer_target", None)
                if not target or target["source"] != source_family:
                    continue
            resource = ResourceRef("capability", context.tenant_id, registration.source_id)
            if await self.authorizer.authorize(context, "tool.discover", resource, audience=context.audience):
                authorized.append(registration)

        async def visible(registration):
            definitions = tuple(await registration.source.discover(context))
            shown = [definition for definition in definitions if tool_visible(definition.metadata, "model")
                     and policy.permits_tool(definition.name, definition.metadata)]
            if len({definition.name for definition in shown}) != len(shown):
                raise ValueError("A source returned ambiguous duplicate tool names")
            return definitions, shown

        if source_id is not None:
            inventories = [await visible(registration) for registration in authorized]
        else:
            limit = asyncio.Semaphore(_CONCURRENT_DISCOVERIES)

            async def isolated(registration):
                try:
                    async with limit, asyncio.timeout(_SOURCE_DISCOVERY_SECONDS):
                        return await visible(registration)
                except Exception as error:  # noqa: BLE001 - one source cannot hide the others
                    from .core.logging import elog
                    elog("capability.discovery_failed", level="warning", source_id=registration.source_id,
                         error_type=type(error).__name__)
                    return None

            inventories = await asyncio.gather(*(isolated(registration) for registration in authorized))
        for registration, inventory in zip(authorized, inventories):
            if not self._available(registration, context):
                continue
            if inventory is None:
                failed.append(registration.source_id)
                continue
            definitions, shown = inventory
            for definition in shown:
                definition = replace(definition, effects=definition.effects & (registration.trusted_effects.get(definition.name, frozenset()) if isinstance(registration.trusted_effects, Mapping) else registration.trusted_effects))
                reference = self._reference(registration, definition.name, definition, batch_size=len(definitions))
                if isinstance(context, ExecutionContext):
                    if context_fingerprint is None:
                        context_fingerprint = context.coalescing_key
                    receipt = (reference, context_fingerprint)
                    self._discovery_receipts[receipt] = (
                        registration.source_id, registration.graph_generation,
                        registration.visible_from_revision, definition.name,
                    )
                    self._discovery_receipts.move_to_end(receipt)
                    if len(self._discovery_receipts) > 4096:
                        self._discovery_receipts.popitem(last=False)
                result.append(self._descriptor(reference, registration, definition))
        tools = DiscoveredTools(result)
        tools.failed_sources = tuple(dict.fromkeys(failed))
        return tools

    def reference_source(self, tool_ref: str) -> str | None:
        """The source a reference was issued for. It proves no current access."""
        binding = self._refs.get(tool_ref) if isinstance(tool_ref, str) else None
        return binding[0].source_id if binding is not None else None

    def reference_name(self, tool_ref: str) -> str | None:
        """Bound operation name for result formatting only. Grants no access."""
        binding = self._refs.get(tool_ref) if isinstance(tool_ref, str) else None
        return binding[1].name if binding is not None else None

    def reference_target(self, tool_ref: str) -> tuple[str, str, dict[str, str]] | None:
        """Display a known computer binding. As with reference_source this grants no access."""
        binding = self._refs.get(tool_ref) if isinstance(tool_ref, str) else None
        if binding is None:
            return None
        registration, _ = binding
        target = getattr(registration.source, "computer_target", None)
        if registration.revoked or not target:
            return None
        return registration.source_id, registration.target_label, dict(target)

    def ordered_source(self, tool_ref: str) -> str | None:
        """The source whose calls must keep the order in which the model asked for them.

        Input to one computer and tools with declared effects depend on what
        happened before. Other tools of one batch can run together.
        """
        binding = self._refs.get(tool_ref) if isinstance(tool_ref, str) else None
        if binding is None:
            return None
        registration, definition = binding
        if definition.effects or getattr(registration.source, "computer_target", None):
            return registration.source_id
        return None

    def keeps_order(self, *, tool_ref=None, source_id=None, name=None) -> bool:
        """Whether a requested tool is unknown or belongs to a source that needs order."""
        found = [ref for ref, (registration, definition) in self._refs.items()
                 if ref == tool_ref or (not tool_ref and source_id in (None, registration.source_id) and definition.name == name)]
        return not found or any(self.ordered_source(ref) for ref in found)

    def missing_arguments(self, tool_ref: str, arguments: Mapping[str, Any]) -> list[str]:
        """Required arguments that a call left out, so that it can be corrected before it runs."""
        binding = self._refs.get(tool_ref) if isinstance(tool_ref, str) else None
        schema = binding[1].input_schema if binding else None
        required = schema.get("required") if isinstance(schema, Mapping) else None
        if not isinstance(required, (list, tuple)):
            return []
        properties = schema.get("properties")
        properties = properties if isinstance(properties, Mapping) else {}
        return [name for name in required if isinstance(name, str) and name not in arguments
                and not (isinstance(properties.get(name), Mapping) and "default" in properties[name])]

    async def discover_reference(self, tool_ref: str, context: ExecutionContext) -> ToolDescriptor | None:
        """The current descriptor of one reference, asking only its own source."""
        source_id = self.reference_source(tool_ref)
        if source_id is None:
            return None
        for tool in await self.discover(context, source_id=source_id):
            if tool.tool_ref == tool_ref:
                return tool
        return None

    @staticmethod
    def _descriptor(reference: str, registration: _Registration, definition: ToolDefinition) -> ToolDescriptor:
        return ToolDescriptor(reference, definition.name, definition.description, copy.deepcopy(definition.input_schema),
                              registration.source_id, registration.target_label, definition.effects, copy.deepcopy(definition.metadata),
                              registration.network_egress)

    async def reference_failure(self, tool_ref: str, context: ExecutionContext, *, call_id: str | None = None) -> CapabilityUnavailable:
        """Classify a rejected model reference without invoking or replacing its destination."""
        unknown = CapabilityUnavailable("Unknown or revoked tool reference; discover current tools")
        if not isinstance(context, ExecutionContext) or not isinstance(tool_ref, str):
            return unknown
        receipt = self._discovery_receipts.get((tool_ref, context.coalescing_key))
        if receipt is None:
            return unknown
        source_id, generation, revision, name = receipt
        registration = self._sources.get((source_id, generation))
        if (registration is None or registration.visible_from_revision != revision
                or not self._available(registration, context)):
            return unknown
        source = ResourceRef("capability", context.tenant_id, source_id)
        tool = ResourceRef("tool", context.tenant_id, source_id + "/" + name)
        if not await self.authorizer.authorize(context, "tool.discover", source, audience=context.audience):
            return unknown
        if not await self.authorizer.authorize(context, "tool.call", tool, audience=context.audience):
            return unknown
        tool_status = getattr(registration.source, "temporarily_unavailable_tool", None)
        if (callable(tool_status) and await self.temporarily_unavailable_sources(context, source_id=source_id)
                and await self.authorizer.authorize(context, "tool.call", tool, audience=context.audience)
                and self._available(registration, context) and tool_status(name, context) is True):
            return CapabilitySourceTemporarilyUnavailable("Source temporarily unavailable. Retry discovery later.", call_id=call_id)
        try:
            definitions = await registration.source.discover(context)
        except (PermissionError, CapabilityUnavailable):
            return unknown
        binding = self._refs.get(tool_ref)
        trusted = registration.trusted_effects
        current = [replace(d, effects=d.effects & (trusted.get(name, frozenset()) if isinstance(trusted, Mapping) else trusted))
                   for d in definitions if d.name == name and tool_visible(d.metadata, "model")]
        if len(current) != 1 or (binding is not None and binding[0] is registration and binding[1] == current[0]):
            return unknown
        if (self._available(registration, context)
                and await self.authorizer.authorize(context, "tool.discover", source, audience=context.audience)
                and await self.authorizer.authorize(context, "tool.call", tool, audience=context.audience)
                and self._available(registration, context)):
            return StaleCapabilityReference("Tool reference expired. Discover its current definition again.", call_id=call_id)
        return unknown

    async def _current_binding(self, tool_ref: str, context: ExecutionContext):
        binding = self._refs.get(tool_ref)
        if binding is None:
            raise await self.reference_failure(tool_ref, context)
        registration, definition = binding
        from .responses import ResponsePolicy
        if not ResponsePolicy.for_turn(context).permits_tool(definition.name, definition.metadata):
            raise CapabilityUnavailable("This response format is disabled for the destination")
        if self.network_denied(registration):
            raise NetworkEgressDenied("The host's network policy excludes this capability's egress")
        if not self._available(registration, context):
            raise CapabilityUnavailable("The exact capability instance is unavailable")
        await require_authorized(self.authorizer, context, "tool.discover",
            ResourceRef("capability", context.tenant_id, registration.source_id), audience=context.audience)
        definitions = tuple(replace(d, effects=d.effects & (
            registration.trusted_effects.get(d.name, frozenset())
            if isinstance(registration.trusted_effects, Mapping) else registration.trusted_effects))
            for d in await registration.source.discover(context))
        if definition not in definitions or not self._available(registration, context):
            raise await self.reference_failure(tool_ref, context)
        return registration, definition, definitions

    async def describe_tool(self, tool_ref: str, context: ExecutionContext) -> ToolDescriptor:
        """Describe one current opaque binding, including untrusted presentation metadata."""
        registration, definition, _ = await self._current_binding(tool_ref, context)
        return self._descriptor(tool_ref, registration, definition)

    async def require_managed_read(self, tool_ref: str, executor: ToolExecutor, context: ExecutionContext) -> None:
        """Only for host-attested reads. Never infer safety from a filtered effects set."""
        registration, definition, _ = await self._current_binding(tool_ref, context)
        if not registration.managed or registration.executor is not executor or definition.effects:
            raise PermissionError("Unsupported automatic tool")
        raw = [t for t in await registration.source.discover(context) if t.name == definition.name]
        if len(raw) != 1 or raw[0] != definition or not self._available(registration, context):
            raise PermissionError("The host read declaration changed")

    async def resolve_tool_ref(self, source_id: str, name: str, context: ExecutionContext) -> str:
        """Resolve an exact logical pair against the current authorized catalog."""
        matches = [
            tool.tool_ref for tool in await self.discover(context, source_id=source_id)
            if tool.source_id == source_id and tool.name == name
        ]
        if len(matches) != 1:
            raise LookupError("The exact durable tool destination is unavailable or ambiguous")
        return matches[0]

    async def call_source_tool(self, origin_tool_ref: str, name: str, arguments: Mapping[str, Any],
                               context: ExecutionContext, *, call_id: str | None = None) -> Any:
        """Call a current sibling tool on the exact originating registration.

        This host API lets an interactive resource use its MCP server without
        treating a server name or a resource URI as execution authority.
        """
        registration, _, _ = await self._current_binding(origin_tool_ref, context)
        discover = getattr(registration.source, "discover_app", registration.source.discover)
        definitions = tuple(await discover(context))
        resolve = getattr(registration.source, "resolve_app_tool_name", None)
        if callable(resolve):
            name = await resolve(name, context)
        if not self._available(registration, context):
            raise CapabilityUnavailable("The originating source is unavailable")
        matches = [definition for definition in definitions if definition.name == name]
        if len(matches) != 1:
            raise CapabilityUnavailable("The originating source does not expose this tool")
        definition = replace(matches[0], effects=matches[0].effects & (
            registration.trusted_effects.get(name, frozenset())
            if isinstance(registration.trusted_effects, Mapping) else registration.trusted_effects))
        if not tool_visible(definition.metadata, "app"):
            raise PermissionError("This tool is not visible to the originating app")
        reference_key = "app\0" + name
        reference = self._reference(registration, reference_key, definition)
        return await self.call_tool(reference, arguments, context, call_id=call_id, surface="app")

    async def read_tool_resource(self, tool_ref: str, uri: str, context: ExecutionContext) -> Any:
        """Read only the UI resource declared by the same current tool/source.

        Publication and execution authorization are checked around I/O. The
        resource's contents and metadata remain data; they cannot grant access
        to another MCP or expand the originating capability lease.
        """
        registration, definition, _ = await self._current_binding(tool_ref, context)
        declared = ui_resource_uri(definition.metadata)
        if (not isinstance(uri, str) or not uri.startswith("ui://") or len(uri) > 4096
                or any(ord(c) < 32 for c in uri) or uri != declared):
            raise PermissionError("The resource is not declared by this exact tool")
        resource = ResourceRef("tool", context.tenant_id, registration.source_id + "/" + definition.name)
        await require_authorized(self.authorizer, context, "tool.call", resource, audience=context.audience)
        read = getattr(registration.executor, "read_resource", None)
        if not callable(read):
            raise CapabilityUnavailable("This exact capability executor does not support resources")
        result = await read(uri, context)
        await require_authorized(self.authorizer, context, "tool.publish", resource, audience=context.audience)
        current, current_definition, _ = await self._current_binding(tool_ref, context)
        if current is not registration or current_definition != definition:
            raise CapabilityUnavailable("The resource source changed during execution")
        if hasattr(result, "model_dump"):
            result = result.model_dump(mode="json", by_alias=True)
        result = json.loads(json.dumps(result, allow_nan=False))
        if len(json.dumps(result, ensure_ascii=False).encode("utf-8")) > 2 * 1024 * 1024:
            raise ValueError("MCP UI resource exceeds the two MiB bound")
        contents = result.get("contents") if isinstance(result, dict) else None
        if not isinstance(contents, list) or not 1 <= len(contents) <= 16:
            raise ValueError("MCP UI resource requires bounded contents")
        for content in contents:
            if (not isinstance(content, dict) or str(content.get("uri")) != uri
                    or content.get("mimeType") != "text/html;profile=mcp-app"
                    or (isinstance(content.get("text"), str) == isinstance(content.get("blob"), str))):
                raise ValueError("MCP UI resource has an unexpected URI, MIME type or content")
            if "blob" in content:
                import base64
                try:
                    base64.b64decode(content["blob"], validate=True).decode("utf-8", errors="strict")
                except (ValueError, UnicodeError) as exc:
                    raise ValueError("MCP UI resource blob must contain UTF-8 HTML") from exc
        return result

    async def stream_tool(
        self, tool_ref: str, options: Mapping[str, Any], context: ExecutionContext,
        *, before_publish: Callable[[], Awaitable[None]] | None = None,
    ):
        """Optional ephemeral media from one exact authorized capability.

        Hosts supply the source and transport. Core has no codec, client,
        desktop, identity, user count or networking dependency. Every published
        packet rechecks current authorization; streams are never persisted as
        reusable grants and never move to a replacement executor. A trusted
        caller may require an additional check before each packet is exposed.
        """
        import json
        binding = self._refs.get(tool_ref)
        if binding is None:
            raise CapabilityUnavailable("Unknown or revoked stream reference")
        registration, definition = binding
        resource = ResourceRef("tool", context.tenant_id, registration.source_id + "/" + definition.name)
        if not isinstance(options, Mapping) or len(json.dumps(dict(options), allow_nan=False).encode()) > 65536:
            raise ValueError("Invalid stream options")
        if not self._available(registration, context):
            raise CapabilityUnavailable("Stream destination unavailable")
        await require_authorized(self.authorizer, context, "tool.call", resource, audience=context.audience)
        discover = getattr(registration.source, "discover_app", registration.source.discover)
        async def definitions():
            return tuple(replace(item, effects=item.effects & (
                registration.trusted_effects.get(item.name, frozenset())
                if isinstance(registration.trusted_effects, Mapping) else registration.trusted_effects))
                for item in await discover(context))
        current = await definitions()
        if (definition not in current or not self._available(registration, context)
                or self._refs.get(tool_ref) is not binding):
            raise CapabilityUnavailable("Stream capability changed")
        if not tool_visible(definition.metadata, "app"):
            raise PermissionError("Stream is not visible to this surface")
        if registration.result_provenance is not None or registration.invocation_provenance is not None:
            raise CapabilityUnavailable("Protected source has no streaming privacy publisher")
        stream = getattr(registration.executor, "stream_tool", None)
        if not callable(stream):
            raise CapabilityUnavailable("Source has no live media transport")
        iterator = stream(definition.name, dict(options), context)
        try:
            async for packet in iterator:
                await require_authorized(self.authorizer, context, "tool.publish", resource, audience=context.audience)
                if not self._available(registration, context):
                    raise CapabilityUnavailable("Stream destination revoked")
                current = await definitions()
                if definition not in current:
                    raise CapabilityUnavailable("Stream capability changed")
                if not isinstance(packet, dict) or len(json.dumps(packet, allow_nan=False).encode()) > 2 * 1024 * 1024:
                    raise ValueError("Stream packet exceeds its bound")
                if before_publish is not None:
                    await before_publish()
                if not self._available(registration, context) or self._refs.get(tool_ref) is not binding:
                    raise CapabilityUnavailable("Stream destination revoked")
                yield packet
        finally:
            close = getattr(iterator, "aclose", None)
            if callable(close):
                await close()


    async def call_tool(self, tool_ref: str, arguments: Mapping[str, Any], context: ExecutionContext, *, call_id: str | None = None, surface: str = "model") -> Any:
        if surface not in {"model", "app"}:
            raise ValueError("Unknown tool presentation surface")
        call_id = call_id or secrets.token_urlsafe(24)
        reference_binding = self._refs.get(tool_ref)
        if reference_binding is None:
            raise await self.reference_failure(tool_ref, context, call_id=call_id)
        registration, definition = reference_binding
        from .responses import ResponsePolicy
        if not ResponsePolicy.for_turn(context).permits_tool(definition.name, definition.metadata):
            raise CapabilityUnavailable("This response format is disabled for the destination")
        if self.network_denied(registration):
            raise NetworkEgressDenied("The host's network policy excludes this capability's egress")
        if not self._available(registration, context):
            raise CapabilityUnavailable("The exact capability instance is unavailable")
        allowed_reads = _procedure_reads.get()
        if allowed_reads is not None and (definition.effects or
                (registration.source_id, definition.name) not in allowed_reads):
            raise PermissionError("This procedure allows only attested reads")
        if _repeatable_read_probe.get() and definition.effects:
            raise PermissionError("A wait probe cannot invoke a tool declaring effects")
        if _tool_denied(registration.source_id, definition.name):
            raise PermissionError(DENIED_TOOL_ERROR)
        resource = ResourceRef("tool", context.tenant_id, registration.source_id + "/" + definition.name)
        from .runtime import current_runtime, current_run_id, current_provider_tool_call_id
        runtime = current_runtime()
        run_id = current_run_id()
        durable = runtime is not None and runtime.capabilities is self and run_id is not None
        privacy_service = getattr(runtime, 'service', None)
        privacy_publisher = privacy_service(ToolResultPrivacyPublisher) if durable and callable(privacy_service) else None
        if registration.result_provenance is not None or registration.invocation_provenance is not None:
            if privacy_publisher is None:
                raise CapabilityUnavailable('This source requires a canonical provenance publisher')
        async def authorize(action):
            if durable:
                await runtime.authorize(context,action,resource,audience=context.audience)
            else:
                await require_authorized(self.authorizer,context,action,resource,audience=context.audience)
        await authorize("tool.call")
        if privacy_publisher is not None:
            await privacy_publisher.validate_tool_admission(context,run_id,
                privacy_fenced=(registration.privacy_fenced.get(definition.name,False)
                    if isinstance(registration.privacy_fenced,Mapping) else registration.privacy_fenced))
        discover = getattr(registration.source, "discover_app", registration.source.discover) if surface == "app" else registration.source.discover
        async def live_definitions():
            raw = tuple(await discover(context))
            if allowed_reads is not None and _repeatable_read_probe.get():
                matches = [d for d in raw if d.name == definition.name]
                if len(matches) != 1 or matches[0].effects:
                    raise CapabilityUnavailable("An automatic read must remain unambiguous and effect-free")
            return tuple(replace(d, effects=d.effects & (
                registration.trusted_effects.get(d.name, frozenset())
                if isinstance(registration.trusted_effects, Mapping) else registration.trusted_effects))
                for d in raw)

        current = await live_definitions()
        if not tool_visible(definition.metadata, surface):
            raise PermissionError("Tool is not visible to this presentation surface")
        if definition not in current or not self._available(registration, context):
            raise await self.reference_failure(tool_ref, context, call_id=call_id)
        # Source-owned, side-effect-free syntax checks run only after live
        # authorization and before a durable invocation can claim any effect.
        validate_arguments = getattr(registration.source, "validate_tool_arguments", None)
        if validate_arguments is not None:
            validate_arguments(definition.name, copy.deepcopy(dict(arguments)))
        async def recheck_definition():
            # Admission/provenance persistence and publication policy may await.
            # Revalidate the exact definition after them, not merely the source
            # registration: a reconnect can keep the same toolkit object.
            latest = await live_definitions()
            if definition not in latest or not self._available(registration, context):
                raise CapabilityUnavailable("The exact tool binding changed during admission or execution")

        def host_binding(key):
            registry = getattr(runtime.services, "registry", None) if durable else None
            if registry is not None and registry.owner(key) == "host":
                return registry.optional(key)
            return None

        def decision_host() -> CapabilityDecisionHost | None:
            return host_binding(CapabilityDecisionHost)

        def decision_bridge() -> CapabilityDecisionHandoff | None:
            if self._refs.get(tool_ref) is reference_binding:
                return host_binding(CapabilityDecisionHandoff)
            return None

        bridge = decision_bridge() if registration.managed and decision_host() is not None else None
        effect = None
        if bridge is not None:
            arguments = copy.deepcopy(dict(arguments))
            try:
                effect = _DecisionEffect(context.agent_id, tool_ref, definition.effects,
                                         _decision_arguments(arguments), bridge, decision_bridge)
            except CapabilityDecisionUnavailable:
                # An optional host handoff only accepts JSON effects. The
                # existing tool and decision contracts still apply.
                pass

        async def reauthorize_decision():
            record = await runtime.get_run(run_id, context)
            if (record.status != "running" or record.cancel_requested
                    or record.tenant_id != context.tenant_id or record.session_id != context.session_id):
                raise CapabilityDecisionUnavailable()
            await authorize("tool.call")
            await runtime.authorize(context, "tool.decide", resource, audience=(context.initiator,))
            lease_ready = getattr(runtime.services.store, "worker_lease_ready", None)
            if lease_ready is not None and not await lease_ready():
                raise CapabilityDecisionUnavailable()
            await recheck_definition()

        descriptor = self._descriptor(tool_ref, registration, definition)
        from .read_convergence import model_desktop, model_tool_dispatched, reserve_model_tool
        from .computer_target import COMPUTER_SOURCES
        target = getattr(registration.source, "computer_target", None)
        desktop = model_desktop(call_id) if target and target["source"] in COMPUTER_SOURCES else None
        if desktop is not None:
            computer = (registration.source_id, registration.visible_from_revision, id(registration))
            browser = target["source"] == "agent-in-chrome"
            operation = definition.name.removeprefix("agent_in_chrome_" if browser else "computer_control_")
            desktop.before(computer, operation, arguments, browser=browser)
        reserve_model_tool(call_id, descriptor, arguments)
        if durable:
            host = {"kind":"capability","device_label":registration.target_label,"source_id":registration.source_id}
            if registration.lease is not None:
                host.update(instance_id=registration.lease.instance_id,generation=registration.lease.generation)
            elif registration.remote_instance is not None:
                host.update(instance_id=registration.remote_instance[0], generation=str(registration.remote_instance[1]))
            if registration.partition is not None:
                host["catalog_partition"] = registration.partition
            binding = {"tool_ref":tool_ref,"source_id":registration.source_id,"name":definition.name,
                       "target_label":registration.target_label,"effects":sorted(definition.effects),"execution_host":host,
                       "metadata":copy.deepcopy(dict(definition.metadata))}
            provider_call_id = current_provider_tool_call_id()
            if provider_call_id is not None:
                binding['provider_call_id'] = provider_call_id
            if registration.invocation_provenance is not None:
                intent_origins=await registration.invocation_provenance(descriptor,copy.deepcopy(dict(arguments)),context,call_id)
                if (not isinstance(intent_origins,tuple) or not intent_origins or len(intent_origins)>4096
                        or any(not isinstance(origin,ContentOrigin) or origin.tenant_id!=context.tenant_id for origin in intent_origins)):
                    raise ValueError('Invocation scope must be host-bound to this exact tenant')
                await authorize('tool.call')
                if not self._available(registration,context):
                    raise CapabilityUnavailable('The invocation source was revoked while resolving trusted scope')
                await privacy_publisher.begin_tool(context,run_id,call_id,binding,arguments,intent_origins)
            else:
                await runtime.services.store.begin_tool(run_id,call_id,binding,arguments)
        try:
            # Inside the try so a stale post-ledger admission receives the
            # ordinary terminal failed receipt, never a stranded pending row.
            await recheck_definition()
            invoke = getattr(registration.executor, "call_app_tool", registration.executor.call_tool) if surface == "app" else registration.executor.call_tool
            rejection = None
            delivery_markers: list[str] = []
            from .runtime import _current_tool_call, current_execution_context
            decision_invocation = None
            task = asyncio.current_task()
            if (task is not None and decision_host() is not None and registration.managed and not context.deferred
                    and not _repeatable_read_probe.get() and context == current_execution_context()
                    and context.author == context.initiator and context.initiator.kind == "user"):
                decision_invocation = _DecisionInvocation(
                    context.initiator, context.session_id, run_id, call_id, registration.source_id, definition.name,
                    decision_host, reauthorize_decision, task, effect=effect,
                )
            token = _current_tool_call.set(call_id if durable else None)
            decision_token = _decision_invocation.set(decision_invocation)
            try:
                if desktop is not None:
                    # Admission can suspend. Fence simultaneous writes at dispatch as well.
                    desktop.before(computer, operation, arguments, browser=browser)
                    if not browser:
                        desktop.dispatch(computer, operation, arguments)
                model_tool_dispatched(call_id)
                result = await invoke(definition.name, copy.deepcopy(dict(arguments)), context)
            except ToolPreconditionFailed as error:
                # Only the executor can attest that its operation rolled back.
                # Later publication, privacy and transport failures stay uncertain.
                rejection = error.receipt()
                result = error.model_result()
            finally:
                _decision_invocation.reset(decision_token)
                _current_tool_call.reset(token)
            # Publication is distinct from execution. Do not persist the
            # private result into shared history when this authorization fails.
            await authorize("tool.publish")
            if not self._available(registration, context):
                raise CapabilityUnavailable("The invocation source was revoked during execution")
            await recheck_definition()
            # The executor can bind trusted attribution to this result's identity.
            attribution_result = result
            if durable:
                if hasattr(result,"model_dump"):
                    envelope = result.model_dump(mode="json",by_alias=True)
                elif is_dataclass(result):
                    envelope = asdict(result)
                else:
                    envelope = result
                # Reject an unserializable result without inventing a lossy
                # string representation of attachments or structured content.
                envelope = json.loads(json.dumps(envelope,allow_nan=False))
            origins = ()
            if registration.result_provenance is not None:
                origins = await registration.result_provenance(descriptor, result, context, call_id)
                if isinstance(origins,ToolResultProvenance):
                    origins.validate_result(envelope,context.tenant_id)
                elif (not isinstance(origins,tuple) or not origins or len(origins)>4096
                        or any(not isinstance(origin,ContentOrigin) or origin.tenant_id != context.tenant_id
                               for origin in origins)):
                    raise ValueError('Provider provenance must be host-bound to this exact tenant')
                await authorize('tool.publish')
                if not self._available(registration, context):
                    raise CapabilityUnavailable("The invocation source was revoked while resolving result provenance")
                await recheck_definition()
            if durable and surface == "model" and isinstance(envelope, dict) and isinstance(envelope.get("content"), list):
                from .artifacts import publish_tool_file_resources, tool_file_delivery

                if any(tool_file_delivery(block) is not None for block in envelope["content"]):
                    if registration.result_provenance is not None or registration.invocation_provenance is not None:
                        raise PermissionError("An attested file result requires an attachment publisher that preserves its provenance")
                    result, delivery_markers = await publish_tool_file_resources(envelope)
                    envelope = result
                    await authorize("tool.publish")
                    await recheck_definition()
        except BaseException as exc:
            if durable:
                await runtime.services.store.finish_tool(run_id,call_id,
                    error={"error_type":type(exc).__name__,
                           "effects": "none" if isinstance(exc, TransientToolTransportError)
                               and _repeatable_read_probe.get() and not definition.effects else "unknown",
                           "retry_allowed": bool(isinstance(exc, TransientToolTransportError)
                               and _repeatable_read_probe.get() and not definition.effects)})
            if isinstance(exc, PreDispatchReferenceError):
                # An executor or publication callback might have raised the same
                # diagnostic after an effect. Only our pre-dispatch proof is safe.
                raise CapabilityUnavailable("Tool outcome is unconfirmed; do not repeat the action") from exc
            raise
        if durable:
            if rejection is not None:
                await runtime.services.store.finish_tool(run_id, call_id, error=rejection)
            elif privacy_publisher is not None:
                await privacy_publisher.publish_tool_result(context,run_id,call_id,envelope,origins)
            else:
                await runtime.services.store.finish_tool(run_id,call_id,result=envelope)
        from .runtime import check_current_publication, has_current_publication_guard
        for observer in self.observers:
            if durable and has_current_publication_guard():
                await check_current_publication()
            await observer(descriptor, arguments, result, context, call_id)
        # Optional trusted executor acknowledgement, after the normal result
        # has passed publication authorization, persistence and observers.
        # It cannot replace a result or grant authority to a later event.
        observe_published = getattr(registration.executor, "observe_published_result", None)
        if callable(observe_published):
            if durable and has_current_publication_guard():
                await check_current_publication()
            await observe_published(definition.name, copy.deepcopy(dict(arguments)), result, context)
        if durable and has_current_publication_guard():
            await check_current_publication()
        if delivery_markers:
            from .artifacts import SESSION_ARTIFACT_PREFIX, remember_native_output
            from .core.output_delivery import record_delivery

            for marker in delivery_markers:
                artifact_id = marker[len(f"[FILE:{SESSION_ARTIFACT_PREFIX}"):-1]
                remember_native_output(run_id, artifact_id)
                record_delivery(marker)
        if durable and surface == "model" and provider_call_id and rejection is None:
            verified = getattr(registration.executor, "verified_tool_read", None)
            if callable(verified):
                observation = verified(definition.name, arguments, result, context)
                if observation is not None:
                    from .read_convergence import published_read

                    async def reauthorize_read():
                        # Publication guards run inside runtime.authorize. Check
                        # the same live host/delegation policy without reentering
                        # those guards from one of their own callbacks.
                        for action in ("tool.call", "tool.publish"):
                            await runtime._authorize_policy(context, action, resource, audience=context.audience)
                        await recheck_definition()

                    published_read(provider_call_id, tool_ref, definition.name, observation, reauthorize_read)
        if (durable and surface == "model" and registration.managed and rejection is None
                and current_execution_context() == context
                and (not isinstance(envelope, Mapping) or all(
                    envelope.get(key, False) is False for key in ("isError", "is_error")
                ))):
            attribution = getattr(registration.executor, "verified_result_attributions", None)
            if callable(attribution):
                credits = attribution(definition.name, arguments, attribution_result, context)
                if credits != ():
                    from .result_attribution import record_result_attributions

                    reauthorize_result = getattr(registration.executor, "reauthorize_result_attributions", None)

                    async def reauthorize_attribution():
                        await runtime._authorize_policy(context, "tool.publish", resource, audience=context.audience)
                        await recheck_definition()
                        if callable(reauthorize_result):
                            await reauthorize_result(definition.name, arguments, attribution_result, context)

                    await reauthorize_attribution()
                    record_result_attributions(runtime, context, run_id, credits, reauthorize_attribution)
        if desktop is not None and not browser:
            desktop.published(computer, operation, arguments, result)
        return result


class FunctionSource:
    def __init__(self, tools: tuple[ToolDefinition, ...], functions: Mapping[str, Callable[..., Awaitable[Any]]]) -> None:
        self.tools = tools
        self.functions = dict(functions)
        if len({t.name for t in tools}) != len(tools) or {t.name for t in tools} != set(functions):
            raise ValueError("Every declared tool must have exactly one implementation")

    async def discover(self, context: ExecutionContext) -> tuple[ToolDefinition, ...]:
        return self.tools

    async def call_tool(self, name: str, arguments: Mapping[str, Any], context: ExecutionContext) -> Any:
        return await self.functions[name](dict(arguments), context)
