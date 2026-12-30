"""Public adapters from engine MCP pools and authenticated device registries.

Hosts register sources explicitly. Discovery never installs a source or grants
access. An adapter is bound to one exact toolkit/connection generation; it does
not select another destination when that generation disappears.
"""
from __future__ import annotations

from typing import Any
from contextlib import asynccontextmanager
import secrets

from openagent_core.capabilities import CapabilityCatalog, CapabilityUnavailable, ToolDefinition
from openagent_core.contracts import CapabilityLease, ExecutionContext
from openagent_core.computer_target import computer_target, computer_tool_available, target_metadata
from openagent_core.core.execution_origin import TurnExecutionOrigin, current_execution_origin


class PoolCapabilitySource:
    def __init__(self, pool: Any, source_id: str, toolkit: Any, *, effects=None,
                 toolkit_name: str | None = None) -> None:
        self.pool, self.source_id, self.toolkit = pool, source_id, toolkit
        self.toolkit_name = toolkit_name or source_id
        self.computer_target = computer_target(self.toolkit_name)
        if self.computer_target and any(spec.name == self.toolkit_name and getattr(spec, "url", None)
                                        for spec in getattr(pool, "specs", ())):
            # A network MCP does not run on the operating system of this pool.
            self.computer_target = None
        self.effects = effects or {}
        media = getattr(pool, "media_executor", None)
        self.media = media(self.toolkit_name) if callable(media) else None
        # Deferred in-process tools have not passed through a model's schema
        # preparation. Materialize their real argument schemas before issuing
        # references, so later invocation cannot silently change the contract.
        from .servers.tool_search.adapters import _functions_dict
        for function in _functions_dict(toolkit).values():
            prepare = getattr(function, "process_entrypoint", None)
            if callable(prepare):
                prepare()

    def _check(self) -> None:
        if (self.toolkit is None or self.pool.toolkit_by_name(self.toolkit_name) is not self.toolkit
                or self.media is not (self.pool.media_executor(self.toolkit_name) if callable(getattr(self.pool, "media_executor", None)) else None)):
            raise CapabilityUnavailable("The registered MCP instance was removed or replaced")
        if getattr(self.toolkit, "capability_generation", NotImplemented) is None:
            raise CapabilityUnavailable("The current MCP connection has no complete catalog")

    @property
    def temporarily_unavailable(self):
        if self.toolkit_name not in getattr(self.pool, "_startup_pending", ()):
            return None
        return self._report_unavailable

    def _report_unavailable(self, context: ExecutionContext) -> bool:
        """Called only for an exact registration with authorized status visibility."""
        from .servers.tool_search.adapters import _require_server_allowed, _tool_is_denied
        if (self.toolkit_name not in getattr(self.pool, "_startup_pending", ())
                or self.pool.toolkit_by_name(self.toolkit_name) is not self.toolkit):
            return False
        try:
            _require_server_allowed(self.toolkit_name)
        except PermissionError:
            return False
        if _tool_is_denied(self.toolkit_name, "*"):
            return False
        self.pool.schedule_startup_retry(self.toolkit_name)
        return True

    def temporarily_unavailable_tool(self, name: str, context: ExecutionContext) -> bool:
        # The source-status grant alone does not attest access to every
        # previously learned tool while its descriptors are unavailable.
        from .servers.tool_search.adapters import _tool_is_denied
        return not _tool_is_denied(self.toolkit_name, name) and self._report_unavailable(context)

    def _tool_generation(self, name):
        generation = getattr(self.toolkit, "tool_generation", None)
        return generation(name) if callable(generation) else None

    def _metadata(self, function) -> dict:
        metadata = dict(getattr(function, "mcp_metadata", None) or {})
        generation = getattr(self.toolkit, "capability_generation", NotImplemented)
        if generation is not NotImplemented:
            # Host-owned random identity overrides any remote value, never a
            # principal, credential or transport/session identifier.
            metadata["openagent/resource-generation"] = generation
        if self.media is not None:
            metadata.update(self.media.metadata(getattr(function,"mcp_name",None) or getattr(function,"name","")))
        instructions = getattr(self.toolkit, "server_instructions", None)
        if isinstance(instructions, str) and instructions:
            # The server's self-description, for the capability map. Untrusted.
            metadata["openagent/source-instructions"] = instructions
        return target_metadata(metadata, self.computer_target)



    async def stream_tool(self, name, options, context):
        self._check()
        if self.media is None or not self.media.metadata(name):
            raise CapabilityUnavailable("The exact source has no live media executor")
        iterator = self.media.stream_tool(name, options, context)
        try:
            async for packet in iterator:
                self._check()
                yield packet
        finally:
            await iterator.aclose()


    async def inspect(self, context) -> tuple[ToolDefinition, ...]:
        # Schema-only host administration; the catalog authorizes this path
        # twice and does not issue tool references or bind an agent principal.
        from .servers.tool_search.adapters import _functions_dict
        if self.toolkit is None:
            return ()
        self._check()
        return tuple(ToolDefinition(name, getattr(fn, "description", "") or "",
            getattr(fn, "parameters", None) or {}, metadata=self._metadata(fn)) for name, fn in _functions_dict(self.toolkit).items())

    async def discover(self, context: ExecutionContext) -> tuple[ToolDefinition, ...]:
        from .servers.tool_search.adapters import _functions_dict, _tool_is_denied, _require_server_allowed
        try:
            self._check()
            _require_server_allowed(self.toolkit_name)
        except (PermissionError, CapabilityUnavailable):
            return ()
        return tuple(ToolDefinition(name, getattr(fn, "description", "") or "",
                                    getattr(fn, "parameters", None) or {}, self.effects.get(name, frozenset()), self._metadata(fn),
                                    binding_generation=self._tool_generation(name))
                     for name, fn in _functions_dict(self.toolkit).items()
                     if computer_tool_available(self.computer_target, name)
                     and not _tool_is_denied(self.toolkit_name, name))

    async def discover_app(self, context: ExecutionContext) -> tuple[ToolDefinition, ...]:
        from .servers.tool_search.adapters import _functions_dict, _tool_is_denied, _require_server_allowed
        from openagent_core.capabilities import tool_visible
        self._check()
        _require_server_allowed(self.toolkit_name)
        functions = {**_functions_dict(self.toolkit), **getattr(self.toolkit, "_app_functions", {})}
        return tuple(ToolDefinition(name, getattr(fn, "description", "") or "",
            getattr(fn, "parameters", None) or {}, self.effects.get(name, frozenset()), self._metadata(fn),
                                    binding_generation=self._tool_generation(name))
            for name, fn in functions.items() if not _tool_is_denied(self.toolkit_name, name)
            and tool_visible(getattr(fn, "mcp_metadata", None) or {}, "app"))

    @asynccontextmanager
    async def _app_session(self, context: ExecutionContext, *, tool_name: str | None = None):
        self._check()
        from openagent_core.core._runner.utils.mcp import mcp_capability_generation_scope
        with mcp_capability_generation_scope(self.toolkit, tool_name) as check_generation:
            session = getattr(self.toolkit, "session", None)
            ephemeral = None
            try:
                if getattr(self.toolkit, "header_provider", None):
                    # UI reads/actions cannot borrow discovery credentials or
                    # another viewer's cached HTTP session.
                    from openagent_core.core._run_state import RunContext
                    ephemeral = "mcp-ui:" + secrets.token_urlsafe(24)
                    session = await self.toolkit.get_session_for_run(run_context=RunContext(
                        run_id=ephemeral, session_id=context.session_id,
                        user_id=context.author.subject_id))
                if session is None:
                    raise CapabilityUnavailable("The exact MCP session is unavailable")
                check_generation()
                yield session
                self._check()
            finally:
                if ephemeral is not None:
                    await self.toolkit.cleanup_run_session(ephemeral)

    async def resolve_app_tool_name(self, name, context):
        """Map MCP guest names within this exact source; never parse prefixes."""
        from .servers.tool_search.adapters import _functions_dict
        self._check()
        functions = {**_functions_dict(self.toolkit), **getattr(self.toolkit, "_app_functions", {})}
        matches = [key for key, function in functions.items()
                   if (getattr(function, "mcp_name", None) or key) == name]
        if len(matches) != 1:
            raise CapabilityUnavailable("The exact app tool is unavailable or ambiguous")
        return matches[0]

    async def call_app_tool(self, name: str, arguments: dict, context: ExecutionContext) -> Any:
        self._check()
        from .servers.tool_search.adapters import _functions_dict, _tool_is_denied, _require_server_allowed
        from openagent_core.capabilities import tool_visible
        _require_server_allowed(self.toolkit_name)
        functions = {**_functions_dict(self.toolkit), **getattr(self.toolkit, "_app_functions", {})}
        matches = [(key, fn) for key, fn in functions.items()
            if key == name]
        if len(matches) != 1:
            raise CapabilityUnavailable("The exact app tool is unavailable or ambiguous")
        key, function = matches[0]
        if _tool_is_denied(self.toolkit_name, key) or not tool_visible(getattr(function, "mcp_metadata", None) or {}, "app"):
            raise PermissionError("App tool is not granted")
        async with self._app_session(context, tool_name=key) as session:
            result = await session.call_tool(getattr(function, "mcp_name", None) or name, dict(arguments))
        return result

    async def read_resource(self, uri: str, context: ExecutionContext) -> Any:
        async with self._app_session(context) as session:
            if not callable(getattr(session, "read_resource", None)):
                raise CapabilityUnavailable("The exact MCP session does not support resources")
            return await session.read_resource(uri)

    async def call_tool(self, name: str, arguments: dict, context: ExecutionContext) -> Any:
        from .servers.tool_search.adapters import _invoke_registered_tool
        self._check()
        from openagent_core.core._runner.utils.mcp import mcp_capability_generation_scope
        with mcp_capability_generation_scope(self.toolkit, name):
            result = await _invoke_registered_tool(self.pool, self.toolkit_name, name, arguments)
            self._check()
            return result


class InteractiveCapabilitySource:
    def __init__(self, origin: TurnExecutionOrigin, server_name: str, source_id: str,
                 *, interaction_context: ExecutionContext | None = None) -> None:
        self.origin, self.server_name, self.source_id = origin, server_name, source_id
        self.computer_target = computer_target(server_name, device_platform=getattr(origin, "platform", None) or "unknown")
        self.interaction = ((interaction_context.ingress_id, interaction_context.initiator,
                             interaction_context.authority, frozenset(interaction_context.audience),
                             interaction_context.agent_id) if interaction_context else None)

    def _check(self, context: ExecutionContext) -> None:
        if self.interaction is not None:
            if context.deferred or self.interaction != (context.ingress_id, context.initiator, context.authority,
                                                       frozenset(context.audience), context.agent_id):
                raise CapabilityUnavailable("The interactive capability grant does not belong to this ingress")
            return
        current = current_execution_origin()
        if (context.deferred or current is None or current != self.origin
                or current.registry is not self.origin.registry):
            raise CapabilityUnavailable("The exact originating capability connection is unavailable")

    async def discover(self, context: ExecutionContext) -> tuple[ToolDefinition, ...]:
        try:
            self._check(context)
            registry = self.origin.registry
            tools = registry.list_tools(self.origin, self.server_name)
        except (PermissionError, LookupError, RuntimeError):
            # A disconnected/revoked source disappears without suppressing
            # unrelated sources. Calls still recheck the exact registry origin.
            return ()
        definitions = []
        for item in tools:
            if not computer_tool_available(self.computer_target, item["name"]):
                continue
            full = registry.describe_tool(self.origin, self.server_name, item["name"])
            definitions.append(ToolDefinition(item["name"], full.get("description", ""),
                                              full.get("input_schema", full.get("inputSchema", {})), metadata=target_metadata(full.get("_meta"), self.computer_target)))
        return tuple(definitions)

    async def read_resource(self, uri: str, context: ExecutionContext) -> Any:
        self._check(context)
        read = getattr(self.origin.registry, "read_resource", None)
        if not callable(read):
            raise CapabilityUnavailable("The originating client transport does not support resources")
        result = await read(self.origin, self.server_name, uri, session_id=context.session_id,
                            execution_context=context, source_id=self.source_id)
        self._check(context)
        return result

    async def call_tool(self, name: str, arguments: dict, context: ExecutionContext) -> Any:
        self._check(context)
        return await self.origin.registry.call_tool(self.origin, self.server_name, name,
                                                    arguments, session_id=context.session_id,
                                                    execution_context=context, source_id=self.source_id)

    async def stream_tool(self, name, options, context):
        self._check(context)
        stream = getattr(self.origin.registry, "stream_tool", None)
        if not callable(stream):
            raise CapabilityUnavailable("The exact client has no live media transport")
        iterator = stream(self.origin, self.server_name, name, options,
                          execution_context=context, source_id=self.source_id)
        try:
            async for packet in iterator:
                self._check(context)
                yield packet
        finally:
            await iterator.aclose()

    async def observe_published_result(self, name: str, arguments: dict, result: Any,
                                       context: ExecutionContext) -> None:
        self._check(context)
        observe = getattr(self.origin.registry, "observe_published_result", None)
        if callable(observe):
            observe(self.origin, self.server_name, name, arguments, result,
                    context=context, source_id=self.source_id)


def register_interactive_capabilities(catalog: CapabilityCatalog, origin: TurnExecutionOrigin,
                                     *, source_namespace: str,
                                     interaction_context: ExecutionContext | None = None) -> tuple[CapabilityLease, ...]:
    """Called by authenticated ingress, never from a client-supplied registration.

    The host puts the returned leases in the verified ExecutionContext. Its
    disconnect/revoke handler calls catalog.revoke for these source IDs; registry
    authorization is also rechecked on every discovery and invocation.

    ``interaction_context`` optionally binds a destination to a host-authorized
    ingress, principal, authority, agent and audience, independently of the
    computer originating that interaction. Hosts choose zero, one or many such
    destinations and their own sharing policy. Omitting it retains the original
    exact-origin binding. This API neither discovers accounts nor grants access.
    """
    if not source_namespace or source_namespace.startswith(("client:", "server:")):
        raise ValueError("Provide a host-owned capability namespace")
    if interaction_context is not None and (interaction_context.deferred or not interaction_context.ingress_id):
        raise ValueError("Multiple device grants require an authenticated interactive ingress")
    leases = []
    for item in origin.registry.list_servers(origin):
        # The old transport registry's prefix is decoded here only; no model API
        # or argument ever uses it to select a destination.
        name = str(item["name"]).removeprefix("client:")
        source_id = f"{source_namespace}/{name}"
        lease = CapabilityLease(source_id, origin.client_instance_id,
                                f"{origin.generation}:{origin.auth_epoch}")
        adapter = InteractiveCapabilitySource(origin, name, source_id, interaction_context=interaction_context)
        catalog.register(source_id, adapter, adapter, target_label=origin.device_label, lease=lease)
        leases.append(lease)
    return tuple(leases)


def revoke_interactive_capabilities(catalog: CapabilityCatalog,
                                    leases: tuple[CapabilityLease, ...]) -> None:
    """Release one disconnected origin without revoking a newer registration."""
    for lease in leases:
        catalog.revoke_lease(lease)


class DelegatedDeviceSource(InteractiveCapabilitySource):
    """A device destination its owner lent to their own authorized automations.

    A connected device's tools normally reach only the turns its owner starts
    (``InteractiveCapabilitySource`` refuses deferred work, and deferred work
    never carries temporary leases). The host registers this source only after
    the owner explicitly allowed an automation to use this exact device. It has
    no lease, so it never rides inside an ``ExecutionContext``; every discovery
    and call requires a deferred run of exactly this owner and agent, and the
    host's source authorizer must additionally recheck the owner's consent and
    the run's delegation each time. A disconnected device simply answers
    nothing, because the registry no longer reaches its origin.
    """

    def __init__(self, origin: TurnExecutionOrigin, server_name: str, source_id: str,
                 *, owner, agent_id: str) -> None:
        super().__init__(origin, server_name, source_id)
        self.owner, self.agent_id = owner, agent_id

    def _check(self, context: ExecutionContext) -> None:
        if (not context.deferred or not context.delegation_id or context.ingress_id
                or context.capabilities or context.initiator != self.owner
                or context.authority != self.owner or context.agent_id != self.agent_id):
            raise CapabilityUnavailable(
                "This device is lent only to its owner's authorized automations")


def register_delegated_device_capabilities(catalog: CapabilityCatalog, origin: TurnExecutionOrigin,
                                           *, source_namespace: str, owner,
                                           agent_id: str) -> tuple[str, ...]:
    """Register one owner's device for their own deferred, authorized runs.

    Called by the host after an explicit, durable consent of ``owner`` for this
    device, never from a client-supplied registration. Returns the source IDs
    the host must revoke when the consent ends or the device disconnects; the
    host's source authorizer must refuse these sources unless the run's
    delegation is one the consent names.
    """
    if not source_namespace or source_namespace.startswith(("client:", "server:")):
        raise ValueError("Provide a host-owned capability namespace")
    if getattr(owner, "kind", None) != "user" or not agent_id:
        raise ValueError("A device is lent by a user to one agent")
    source_ids = []
    for item in origin.registry.list_servers(origin):
        name = str(item["name"]).removeprefix("client:")
        source_id = f"{source_namespace}/{name}"
        adapter = DelegatedDeviceSource(origin, name, source_id, owner=owner, agent_id=agent_id)
        catalog.register(source_id, adapter, adapter, target_label=origin.device_label)
        source_ids.append(source_id)
    return tuple(source_ids)


def revoke_delegated_device_capabilities(catalog: CapabilityCatalog,
                                         source_ids: tuple[str, ...]) -> None:
    """End a lent device's sources (consent withdrawn or device gone)."""
    for source_id in source_ids:
        catalog.revoke(source_id)


class PoolCatalogBinding:
    def __init__(self, pool: Any, catalog: CapabilityCatalog, *, trusted_modules: tuple[str, ...],
                 target_label: str = "Agent workspace", user_sources: frozenset[str] = frozenset(),
                 graph_generation: int | None = None, source_wrapper: Any | None = None) -> None:
        self.pool, self.catalog = pool, catalog
        self.trusted_modules = frozenset(trusted_modules)
        self.target_label = target_label
        self.graph_generation = graph_generation
        self.source_wrapper = source_wrapper
        # This set comes from the host's trusted registry ownership service.
        # Persisted MCP metadata cannot label its own registration as mutable.
        self.user_sources = frozenset(user_sources)
        self.sources: dict[str, PoolCapabilitySource] = {}
        self._withdrawn: set[str] = set()

    def set_user_sources(self, names) -> None:
        """Apply a trusted ownership update and invalidate affected handles."""
        current = frozenset(names)
        if current and not self.catalog.allow_dynamic:
            raise PermissionError("This host has a fixed capability catalog")
        # A queued start or reconnect can replace a toolkit during withdrawal.
        # Never infer managed ownership until this name has actually detached.
        self._withdrawn.update(self.user_sources - current)
        self._withdrawn.difference_update(current)
        for name in self.user_sources.symmetric_difference(current):
            if name in self.sources:
                self.catalog.revoke_registration(name, self.graph_generation)
                del self.sources[name]
        self.user_sources = current

    def sync(self) -> None:
        current = {name: toolkit for name, toolkit in self.pool._toolkit_by_name.items()
                   if name != "tool-search"}
        current.update({name: None for name in getattr(self.pool, "_startup_pending", {}) if name not in current})
        self._withdrawn.intersection_update(current)
        for name in self._withdrawn:
            del current[name]
        for name, source in tuple(self.sources.items()):
            if (name not in current or current[name] is not source.toolkit or source.media is not self.pool.media_executor(name)):
                self.catalog.revoke_registration(name, self.graph_generation)
                del self.sources[name]
        specs = {spec.name: spec for spec in self.pool.specs}
        for name, toolkit in current.items():
            if name in self.sources:
                continue
            effects = {}
            spec = specs.get(name)
            if (name in {"vault", "vault-gate"} and "vault" in self.trusted_modules
                    and getattr(spec, "trusted_module", None) == name):
                from openagent_core.core.vault_recall import vault_tool_semantics
                from .servers.tool_search.adapters import _functions_dict
                for tool in _functions_dict(toolkit):
                    canonical = tool if tool.startswith("vault_") else "vault_" + tool
                    semantics = vault_tool_semantics(canonical)
                    if semantics is None:
                        continue
                    tags = {"vault." + semantics.operation}
                    if semantics.recalls_content and semantics.path_argument:
                        tags.add("vault.recall." + semantics.path_argument)
                    effects[tool] = frozenset(tags)
            source = PoolCapabilitySource(self.pool, name, toolkit, effects=effects)
            registered = self.source_wrapper(name, source, name in self.user_sources) \
                if self.source_wrapper is not None else source
            if name in self.user_sources:
                self.catalog.register_user_source(name, registered, registered, target_label=self.target_label,
                                                  graph_generation=self.graph_generation)
            else:
                self.catalog.register(name, registered, registered, target_label=self.target_label,
                                      trusted_effects=effects, graph_generation=self.graph_generation)
            self.sources[name] = source

    def close(self) -> None:
        for name in self.sources:
            self.catalog.revoke_registration(name, self.graph_generation)
        self.sources.clear()
