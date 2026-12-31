"""Explicit instance lifecycle and durable run admission; no product bootstrap."""
from __future__ import annotations
from contextlib import contextmanager, asynccontextmanager, nullcontext
from contextvars import ContextVar
from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Literal, Protocol
import asyncio
import copy
import inspect
import logging

from .capabilities import CapabilityCatalog
from .code_execution import CodeExecutor
from .memory_access import MemoryAccess
from .dream_evidence import authorize_dream_history, dream_run_id, is_document_dream
from .modules import (CapabilityContribution, ModuleCatalog,
    ModuleContext, ModuleContribution, ModuleReconfigurationError, ModuleReferenceConflict,
    ModuleStatus, ReconfigureReceipt, RuntimeProfile, ServiceRegistry)
from .contracts import (WITHDRAWN_BEFORE_START, AdmissionCapacityExceeded, WorkerLeaseExpired, RunAdmissionPending, RunAdmissionReadiness, IdempotencyConflict, AgentExecutor, Authorizer, DelegationService, ExecutionContext,
    ResourceRef, RunEvent, RunEventPage, RunFinalAnswer, RunRecord, RunRequest, RuntimeStore, SessionStore,
    ModelCatalog, PrincipalRef, require_authorized)

_UNSET = object()

_publication_checks: ContextVar[list | None] = ContextVar('openagent_publication_checks', default=None)


def guard_current_publication(recheck) -> None:
    """Bind a live source-authorization check to every subsequent output of this run."""
    checks = _publication_checks.get()
    if checks is None:
        raise PermissionError('A running publication scope is required')
    checks.append(recheck)


def has_current_publication_guard() -> bool:
    return bool(_publication_checks.get())


async def check_current_publication() -> None:
    context = current_execution_context()
    if current_run_id() is not None and is_document_dream(context):
        from .memory.vault.document_store import require_dream_run_enrollment
        await require_dream_run_enrollment(current_runtime(), context)
    for recheck in _publication_checks.get() or ():
        await recheck()


_current_context: ContextVar[ExecutionContext | None] = ContextVar('openagent_execution_context', default=None)
_current_runtime: ContextVar[Runtime | None] = ContextVar('openagent_runtime', default=None)
_current_run: ContextVar[str | None] = ContextVar('openagent_run_id', default=None)
_current_module_generation: ContextVar[int | None] = ContextVar('openagent_module_generation', default=None)
_current_capability_revision: ContextVar[int | None] = ContextVar('openagent_capability_revision', default=None)
_current_provider_tool_call: ContextVar[str | None] = ContextVar('openagent_provider_tool_call', default=None)
_current_tool_call: ContextVar[str | None] = ContextVar('openagent_tool_call', default=None)


def current_execution_context() -> ExecutionContext | None:
    return _current_context.get()


def current_runtime() -> Runtime | None:
    return _current_runtime.get()


def current_run_id() -> str | None:
    return _current_run.get()


def current_module_generation() -> int | None:
    return _current_module_generation.get()


def current_capability_revision() -> int | None:
    return _current_capability_revision.get()


def current_tool_call_id() -> str | None:
    """The runtime's durable identity of the tool call an executor is serving.

    Set only for a call the run's store recorded (`begin_tool`): the same
    run and call id name the same call if it has to be presented again. An
    executor may derive an idempotency key from it; it authorizes nothing."""
    return _current_tool_call.get()


def current_provider_tool_call_id() -> str | None:
    """Engine-owned provider call identity; never an authorization selector."""
    return _current_provider_tool_call.get()


@contextmanager
def provider_tool_call_scope(call_id: str | None):
    if call_id is not None and (not isinstance(call_id,str) or not call_id or len(call_id)>1024):
        raise ValueError('Provider tool call identity must be a bounded string')
    token = _current_provider_tool_call.set(call_id)
    try:
        yield
    finally:
        _current_provider_tool_call.reset(token)


@contextmanager
def execution_scope(runtime: Runtime, context: ExecutionContext, run_id: str | None, *,
                    module_generation: int | None = None,
                    capability_revision: int | None = None):
    inherited = _publication_checks.get()
    same_run = (run_id is not None and current_runtime() is runtime
                and current_run_id() == run_id and current_execution_context() == context)
    checks = _publication_checks.set(inherited if same_run and inherited is not None else [])
    tokens = (_current_runtime.set(runtime), _current_context.set(context), _current_run.set(run_id),
              _current_module_generation.set(module_generation),
              _current_capability_revision.set(capability_revision),
              _current_provider_tool_call.set(None))
    from .memory.document_exposure import document_turn
    from .read_convergence import verified_read_turn
    from .result_attribution import result_attribution_turn
    try:
        with (document_turn(runtime, context, run_id), verified_read_turn(runtime, context, run_id),
              result_attribution_turn(runtime, context, run_id)):
            yield
    finally:
        _publication_checks.reset(checks)
        _current_provider_tool_call.reset(tokens[5])
        _current_capability_revision.reset(tokens[4])
        _current_module_generation.reset(tokens[3])
        _current_run.reset(tokens[2]); _current_context.reset(tokens[1]); _current_runtime.reset(tokens[0])


@contextmanager
def runtime_scope(runtime: Runtime):
    token = _current_runtime.set(runtime)
    try:
        yield
    finally:
        _current_runtime.reset(token)


@dataclass(frozen=True, slots=True)
class RuntimeSettings:
    agent_id: str
    workspace: Path | None = None
    environment: tuple[tuple[str, str], ...] = ()
    child_concurrency: int = 16
    child_max_depth: int = 1
    child_chain_concurrency: int = 8
    max_active_runs: int = 256
    require_provider_admission: bool = False
    max_admission_writes: int = 2
    diagnostic_event_detail: Literal["full", "severity"] = "full"
    structured_result_attributions: bool = False

    def __post_init__(self) -> None:
        if not self.agent_id or (self.workspace is not None and not self.workspace.is_absolute()):
            raise ValueError('Runtime requires an agent ID and any local workspace must be absolute')
        if type(self.diagnostic_event_detail) is not str or self.diagnostic_event_detail not in ("full", "severity"):
            raise ValueError("Invalid diagnostic event detail")
        if type(self.structured_result_attributions) is not bool:
            raise ValueError("Invalid structured result attribution setting")
        if type(self.max_active_runs) is not int or self.max_active_runs < 1:
            raise ValueError('A worker requires at least one execution slot')
        if type(self.max_admission_writes) is not int or self.max_admission_writes < 1:
            raise ValueError('A worker requires at least one admission writer')
        if self.child_concurrency < 1 or self.child_max_depth < 1 or self.child_chain_concurrency < 0:
            raise ValueError('Invalid child execution limits')


    def require_workspace(self) -> Path:
        return require_workspace(self)


def require_workspace(settings) -> Path:
    workspace = settings.workspace
    if workspace is None:
        raise RuntimeError('This operation requires a local runtime workspace')
    return workspace


@dataclass(slots=True, init=False)
class RuntimeServices:
    """Kernel services plus one typed registry for optional services."""
    store: RuntimeStore
    executor: AgentExecutor
    authorizer: Authorizer
    capabilities: CapabilityCatalog | None
    owns_store: bool
    registry: ServiceRegistry

    def __init__(self, store: RuntimeStore, executor: AgentExecutor, authorizer: Authorizer,
                 capabilities: CapabilityCatalog | None = None, *, owns_store: bool = True,
                 registry: ServiceRegistry | None = None, delegations: Any = _UNSET,
                 models: Any = _UNSET, user_sources: Any = _UNSET,
                 catalog_management: Any = _UNSET, automation_management: Any = _UNSET,
                 code_executor: Any = _UNSET, memory_access: Any = _UNSET) -> None:
        self.store, self.executor, self.authorizer = store, executor, authorizer
        self.capabilities, self.owns_store = capabilities, owns_store
        self.registry = registry or ServiceRegistry()
        for key, value in (
            (DelegationService, delegations), ("delegations", delegations),
            (ModelCatalog, models), ("models", models),
            (CodeExecutor, code_executor), ("code_executor", code_executor),
            (MemoryAccess, memory_access), ("memory_access", memory_access),
            ("catalog_management", catalog_management),
            ("automation_management", automation_management),
            ("user_sources", user_sources),
        ):
            if value is _UNSET:
                continue
            if value is None:
                self.registry.unbind(key)
            else:
                self.registry.bind(key, value, replace=self.registry.has(key))

    # Read-only beta compatibility. New code calls Runtime.service(key).
    def _legacy(self, key, default=None):
        return self.registry.optional(key, default)

    @property
    def delegations(self): return self._legacy(DelegationService)
    @delegations.setter
    def delegations(self, value): self._set_legacy(DelegationService, "delegations", value)
    @property
    def models(self): return self._legacy(ModelCatalog)
    @models.setter
    def models(self, value): self._set_legacy(ModelCatalog, "models", value)
    @property
    def user_sources(self): return self._legacy("user_sources", frozenset())
    @user_sources.setter
    def user_sources(self, value): self._set_legacy("user_sources", None, value)
    @property
    def catalog_management(self): return self._legacy("catalog_management")
    @catalog_management.setter
    def catalog_management(self, value): self._set_legacy("catalog_management", None, value)
    @property
    def automation_management(self): return self._legacy("automation_management")
    @automation_management.setter
    def automation_management(self, value): self._set_legacy("automation_management", None, value)
    @property
    def code_executor(self): return self._legacy(CodeExecutor)
    @code_executor.setter
    def code_executor(self, value): self._set_legacy(CodeExecutor, "code_executor", value)
    @property
    def memory_access(self): return self._legacy(MemoryAccess)
    @memory_access.setter
    def memory_access(self, value): self._set_legacy(MemoryAccess, "memory_access", value)

    def _set_legacy(self, key: object, alias: object | None, value: Any) -> None:
        for current in (key, alias):
            if current is None:
                continue
            if value is None:
                self.registry.unbind(current)
            else:
                self.registry.bind(current, value, replace=self.registry.has(current))


class RuntimeModule(Protocol):
    async def start(self, runtime: Runtime) -> None: ...
    async def close(self) -> None: ...


class RunContextBinding(Protocol):
    """A host service that binds a run's verified context for its execution.

    Registered under `RunContextBinding` in the runtime's service registry.
    `bind(request, context)` returns an async context manager entered right
    before the executor runs and left when it ends, whatever the outcome. It
    yields the context the executor sees: the same one, or one narrowed to
    capabilities the host mounted for this run only (for example the remote
    sources of the computer assigned to the run). It must not widen the
    authority of the context it was given.
    """

    def bind(self, request: RunRequest, context: ExecutionContext): ...


@dataclass(slots=True)
class _SessionLock:
    lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    users: int = 0


@dataclass(slots=True)
class _ActiveGraph:
    profile: RuntimeProfile
    services: ServiceRegistry
    instances: list[tuple[Any, Any, ModuleContribution]] = field(default_factory=list)
    prompt_blocks: tuple[Any, ...] = ()
    routes: tuple[Any, ...] = ()
    health_checks: tuple[Any, ...] = ()
    search_providers: tuple[Any, ...] = ()
    workers: tuple[Any, ...] = ()
    event_ingresses: tuple[Any, ...] = ()
    indices: tuple[Any, ...] = ()
    components_started: bool = False
    leases: int = 0
    draining: bool = False
    drained: asyncio.Event = field(default_factory=asyncio.Event)

    def acquire(self) -> None:
        if self.draining:
            raise RuntimeError("The selected module graph is draining")
        self.leases += 1
        self.drained.clear()

    def release(self) -> None:
        if self.leases < 1:
            return
        self.leases -= 1
        if self.leases == 0:
            self.drained.set()


_deferred_admission_run = ContextVar("openagent_deferred_admission_run", default=None)


def deferred_admission_requested(run_id: str) -> bool:
    """Whether this exact running request passed through the deferred-admission contract."""
    return _deferred_admission_run.get() == run_id


class Runtime:
    def __init__(self, settings: RuntimeSettings, services: RuntimeServices,
                 modules: tuple[RuntimeModule, ...] = (), *,
                 profile: RuntimeProfile | None = None,
                 module_catalog: ModuleCatalog | None = None) -> None:
        self.settings = settings
        self.services = services
        self.modules = modules
        self.module_catalog = module_catalog or ModuleCatalog()
        self._initial_profile = profile or RuntimeProfile()
        self.module_registries: dict[str, dict] = {}
        self.capabilities = services.capabilities or CapabilityCatalog(services.authorizer)
        self._host_services = self._build_host_registry()
        self._component_references: dict[int, int] = {}
        self._component_lock = asyncio.Lock()
        self._active_graph: _ActiveGraph | None = None
        self._retired_graphs: dict[int, _ActiveGraph] = {}
        self._run_graphs: dict[str, _ActiveGraph] = {}
        self._run_capability_revisions: dict[str, int] = {}
        self._applied_module_migrations: set[tuple[str, int]] = set()
        self._started = False
        self._closing = False
        self._close_waiters = 0
        self._started_modules: list[RuntimeModule] = []
        self._tasks: dict[str, asyncio.Task] = {}
        self._success_observers: dict[str, tuple[Any, asyncio.Event]] = {}
        self._spawns: dict[str, set[asyncio.Task]] = {}
        self._child_slots: dict[int, asyncio.Semaphore] = {}
        self._child_chain_slots: dict[tuple[str, int], tuple[asyncio.Semaphore, int]] = {}
        self._sessions: dict[tuple[str, str], _SessionLock] = {}
        self._lifecycle = asyncio.Lock()
        self._admissions = 0
        self._admissions_idle = asyncio.Event()
        self._admissions_idle.set()
        self._accepting: dict[str, asyncio.Event] = {}
        self._admission_io = asyncio.Semaphore(settings.max_admission_writes)
        self._readiness_io = asyncio.Semaphore(settings.max_admission_writes)

    def _build_host_registry(self) -> ServiceRegistry:
        registry = self.services.registry.clone()
        for key, value in (
            (RuntimeStore, self.services.store), ("runtime.store", self.services.store),
            (SessionStore, self.services.store), ("sessions.store", self.services.store),
            (AgentExecutor, self.services.executor), ("runtime.executor", self.services.executor),
            (Authorizer, self.services.authorizer), ("runtime.authorizer", self.services.authorizer),
            (CapabilityCatalog, self.capabilities), ("runtime.capabilities", self.capabilities),
        ):
            if value is not None and not registry.has(key):
                registry.bind(key, value)
        return registry

    @property
    def profile(self) -> RuntimeProfile:
        graph = self._active_graph
        return graph.profile if graph is not None else self._initial_profile

    @property
    def uses_descriptor_profile(self) -> bool:
        return True

    @property
    def enabled_module_ids(self) -> frozenset[str]:
        return self.profile.module_ids

    @property
    def prompt_blocks(self) -> tuple[Any, ...]:
        graph = self._graph_for_current_run()
        return graph.prompt_blocks if graph is not None else ()

    @property
    def routes(self) -> tuple[Any, ...]:
        graph = self._active_graph
        return graph.routes if graph is not None else ()

    def service(self, key: object, default: Any = None) -> Any:
        graph = self._graph_for_current_run() or self._active_graph
        if graph is not None and graph.services.owner(key) not in {None, "host"}:
            return graph.services.optional(key, default)
        # Host bindings are live policy/configuration state.  They may be
        # replaced or revoked while a run is active and must be revalidated.
        return self.services.registry.optional(key, default)

    def services_for(self, key: object) -> tuple[Any, ...]:
        graph = self._graph_for_current_run() or self._active_graph
        if graph is None:
            return self.services.registry.all(key)
        module_values = tuple(value for value in graph.services.all(key)
                              if value not in self._host_services.all(key))
        return (*self.services.registry.all(key), *module_values)

    def _graph_for_current_run(self) -> _ActiveGraph | None:
        run_id = current_run_id()
        if run_id is not None:
            return self._run_graphs.get(run_id)
        generation = current_module_generation()
        if generation is not None:
            if self._active_graph is not None and self._active_graph.profile.generation == generation:
                return self._active_graph
            return self._retired_graphs.get(generation)
        return self._active_graph

    async def _prepare_graph(self, profile: RuntimeProfile, *, start_components: bool = True) -> _ActiveGraph:
        host_services = self._build_host_registry()
        resolved = self.module_catalog.resolve(profile, host_services)
        registry = host_services.clone()
        graph = _ActiveGraph(profile, registry)
        started: list[tuple[Any, Any, ModuleContribution]] = []
        newly_applied: set[tuple[str, int]] = set()
        try:
            for descriptor in resolved.descriptors:
                config = profile.modules[descriptor.id]
                context = ModuleContext(self, descriptor, config, registry, profile)
                for migration in descriptor.migrations():
                    key = (descriptor.id, migration.revision)
                    if key not in self._applied_module_migrations:
                        await migration.apply(context)
                        newly_applied.add(key)
                instance = await descriptor.prepare(context)
                contribution = await instance.start()
                if not isinstance(contribution, ModuleContribution):
                    raise TypeError(f"Module {descriptor.id} returned an invalid contribution")
                for binding in contribution.services:
                    registry.bind(binding.key, binding.value, owner=descriptor.id)
                for provider in contribution.search_providers:
                    registry.bind_many("search.providers", provider, owner=descriptor.id)
                for capability in contribution.capabilities:
                    self._register_module_capability(capability, profile.generation)
                started.append((descriptor, instance, contribution))
            graph.instances = started
            graph.prompt_blocks = tuple(block for _descriptor, _instance, contribution in started
                                        for block in contribution.prompt_blocks)
            graph.routes = tuple(route for _descriptor, _instance, contribution in started
                                 for route in contribution.routes)
            graph.health_checks = tuple(check for _descriptor, _instance, contribution in started
                                        for check in contribution.health_checks)
            graph.search_providers = registry.all("search.providers")
            graph.workers = tuple(worker for _descriptor, _instance, contribution in started
                                  for worker in contribution.workers)
            graph.event_ingresses = tuple(ingress for _descriptor, _instance, contribution in started
                                          for ingress in contribution.event_ingresses)
            graph.indices = tuple(index for _descriptor, _instance, contribution in started
                                  for index in contribution.indices)
            if start_components:
                await self._start_graph_components(graph)
            graph.drained.set()
            self._applied_module_migrations.update(newly_applied)
            return graph
        except BaseException:
            self.capabilities.revoke_generation(profile.generation)
            for _descriptor, instance, _contribution in reversed(started):
                try:
                    await instance.close()
                except Exception:
                    pass
            raise

    async def _start_graph_components(self, graph: _ActiveGraph) -> None:
        if graph.components_started:
            return
        started: list[Any] = []
        try:
            for component in (*graph.indices, *graph.event_ingresses, *graph.workers):
                identifier = id(component)
                async with self._component_lock:
                    references = self._component_references.get(identifier, 0)
                    if references:
                        self._component_references[identifier] = references + 1
                        started.append(component)
                        continue
                    start = getattr(component, "start", None)
                    if callable(start):
                        required = [parameter for parameter in inspect.signature(start).parameters.values()
                                    if parameter.default is inspect.Parameter.empty
                                    and parameter.kind in {inspect.Parameter.POSITIONAL_ONLY,
                                                           inspect.Parameter.POSITIONAL_OR_KEYWORD}]
                        value = start(self) if required else start()
                        if asyncio.iscoroutine(value):
                            await value
                    self._component_references[identifier] = 1
                    started.append(component)
            graph.components_started = True
        except BaseException:
            for component in reversed(started):
                await self._release_component(component)
            raise

    async def _release_component(self, component: Any) -> None:
        identifier = id(component)
        async with self._component_lock:
            references = self._component_references.get(identifier, 0)
            if references > 1:
                self._component_references[identifier] = references - 1
                return
            self._component_references.pop(identifier, None)
            close = getattr(component, "close", None)
            if callable(close):
                value = close()
                if asyncio.iscoroutine(value):
                    await value

    def _register_module_capability(self, capability: CapabilityContribution, generation: int) -> None:
        register = (self.capabilities.register if capability.managed
                    else self.capabilities.register_user_source)
        kwargs = {"target_label": capability.target_label, "graph_generation": generation}
        if capability.managed:
            kwargs["trusted_effects"] = capability.trusted_effects
        register(capability.source_id, capability.source, capability.executor, **kwargs)

    async def _close_graph(self, graph: _ActiveGraph) -> list[Exception]:
        errors: list[Exception] = []
        if graph.components_started:
            for component in reversed((*graph.indices, *graph.event_ingresses, *graph.workers)):
                try:
                    await self._release_component(component)
                except Exception as exc:
                    errors.append(exc)
            graph.components_started = False
        for _descriptor, instance, _contribution in reversed(graph.instances):
            try:
                with runtime_scope(self):
                    await instance.close()
            except Exception as exc:
                errors.append(exc)
        self.capabilities.revoke_generation(graph.profile.generation)
        self._retired_graphs.pop(graph.profile.generation, None)
        return errors

    async def start(self) -> None:
        async with self._lifecycle:
            if self._started:
                return
            if self._closing:
                raise RuntimeError('Closed runtimes cannot be restarted')
            try:
                if self.services.owns_store:
                    await self.services.store.start()
                    await self.services.store.recover()
                with runtime_scope(self):
                    self._active_graph = await self._prepare_graph(
                        self._initial_profile, start_components=False
                    )
                self.capabilities.activate_generation(self._active_graph.profile.generation)
                for module in self.modules:
                    # A partially started module owns rollback of its own
                    # resources; successfully started modules are closed here.
                    with runtime_scope(self):
                        await module.start(self)
                    self._started_modules.append(module)
                await self._start_graph_components(self._active_graph)
            except BaseException:
                if self._active_graph is not None:
                    await self._close_graph(self._active_graph)
                    self._active_graph = None
                for module in reversed(self._started_modules):
                    with runtime_scope(self):
                        await module.close()
                self._started_modules.clear()
                if self.services.owns_store:
                    await self.services.store.close()
                raise
            self._started = True

    async def close(self) -> None:
        # A module may still be preparing a detached admission while shutdown
        # waits for that module. It must not queue behind the shutdown lock.
        self._close_waiters += 1
        try:
            await self._close()
        finally:
            self._close_waiters -= 1

    async def _close(self) -> None:
        async with self._lifecycle:
            if self._closing:
                return
            await self._admissions_idle.wait()
            self._closing = True
            tasks = tuple(self._tasks.values())
            for task in tasks:
                task.cancel()
            if tasks:
                await asyncio.gather(*tasks, return_exceptions=True)
            # A task cancelled before its first instruction cannot run finally.
            for run_id in tuple(self._tasks):
                await self._finish_closed_run(run_id)
            self._tasks.clear()
            errors = []
            graphs = ([self._active_graph] if self._active_graph is not None else []) + list(self._retired_graphs.values())
            seen_graphs = set()
            for graph in graphs:
                if id(graph) in seen_graphs:
                    continue
                seen_graphs.add(id(graph))
                errors.extend(await self._close_graph(graph))
            self._active_graph = None
            self._retired_graphs.clear()
            for module in reversed(self._started_modules):
                try:
                    with runtime_scope(self):
                        await module.close()
                except Exception as exc:
                    errors.append(exc)
            self._started_modules.clear()
            # The runtime owns its registry even when a lightweight executor
            # did not construct an Agent with its own shutdown hook.
            logging_state = self.module_registries.get('event-logging', {})
            handler = logging_state.pop('handler', None)
            if handler is not None:
                handler.close()
            for service in self.module_registries.pop('model-subscriptions', {}).values():
                try:
                    await service.close()
                except Exception as exc:
                    errors.append(exc)
            if self.services.owns_store:
                await self.services.store.close()
            self._started = False
            if errors:
                raise ExceptionGroup('Runtime module shutdown failed',errors)

    async def reconfigure(self, profile: RuntimeProfile, *, expected_generation: int,
                          mode: str = "drain") -> ReconfigureReceipt:
        """Atomically replace the host-selected graph with installed modules.

        Preparation and migrations happen before the swap.  Newly registered
        capability sources are tagged with the candidate generation and are
        therefore invisible to runs admitted on the old graph.
        """
        if mode not in {"drain", "force"}:
            raise ValueError("Reconfiguration mode must be 'drain' or 'force'")
        async with self._lifecycle:
            self._admission()
            current = self._active_graph
            if current is None or current.profile.generation != expected_generation:
                raise ModuleReconfigurationError("Runtime profile generation changed")
            if profile.generation <= expected_generation:
                raise ModuleReconfigurationError("A new profile must advance the generation")
            current_profile = current.profile
            # Resolution and descriptor validation are pure and happen before
            # migrations, instance preparation or capability registration.
            self.module_catalog.resolve(profile, self._build_host_registry())
        await self._preflight_reconfiguration(current_profile, profile)
        with runtime_scope(self):
            candidate = await self._prepare_graph(profile)
        async with self._lifecycle:
            await self._admissions_idle.wait()
            current = self._active_graph
            if current is None or current.profile.generation != expected_generation:
                await self._close_graph(candidate)
                raise ModuleReconfigurationError("Runtime profile changed while preparing the candidate")
            old = current
            old.draining = True
            if old.leases == 0:
                old.drained.set()
            self._retired_graphs[old.profile.generation] = old
            self._active_graph = candidate
            self.capabilities.activate_generation(profile.generation)
        for _descriptor, instance, _contribution in old.instances:
            await instance.drain()
        for component in reversed((*old.indices, *old.event_ingresses, *old.workers)):
            drain = getattr(component, "drain", None)
            if callable(drain):
                await drain()
        if mode == "force":
            tasks = [task for run_id, task in tuple(self._tasks.items())
                     if self._run_graphs.get(run_id) is old and not task.done()]
            for task in tasks:
                task.cancel()
            if tasks:
                await asyncio.gather(*tasks, return_exceptions=True)
        else:
            await old.drained.wait()
        errors = await self._close_graph(old)
        if errors:
            raise ExceptionGroup("Retired module graph shutdown failed", errors)
        old_ids = old.profile.module_ids
        new_ids = profile.module_ids
        return ReconfigureReceipt(
            expected_generation,
            profile.generation,
            tuple(ModuleStatus(descriptor.id, descriptor.version,
                               tuple(sorted(profile.modules[descriptor.id].surfaces)))
                  for descriptor, _instance, _contribution in candidate.instances),
            tuple(sorted(old_ids - new_ids)),
            mode,
        )

    async def _preflight_reconfiguration(
        self, current: RuntimeProfile, candidate: RuntimeProfile
    ) -> None:
        removed = current.module_ids - candidate.module_ids
        if not removed:
            return
        inspectors = self.services.registry.all("module.reference_inspector")
        graph = self._active_graph
        if graph is not None:
            inspectors = (*inspectors, *graph.services.all("module.reference_inspector"))
        merged: dict[str, list[str]] = {}
        seen: set[int] = set()
        for inspector in inspectors:
            if id(inspector) in seen:
                continue
            seen.add(id(inspector))
            result = await inspector.references_for_removed_modules(
                frozenset(removed), current_profile=current,
                candidate_profile=candidate,
            )
            for module_id, references in result.items():
                merged.setdefault(str(module_id), []).extend(str(ref) for ref in references)
        blocked = {
            module_id: tuple(dict.fromkeys(references))
            for module_id, references in merged.items() if references
        }
        if blocked:
            raise ModuleReferenceConflict(blocked)

    def _admission(self) -> None:
        if not self._started or self._closing:
            raise RuntimeError('Runtime is not accepting work')

    async def _authorize(self, context: ExecutionContext, action: str, session_id: str, tenant_id: str) -> None:
        await self.authorize(context, action, ResourceRef('session', tenant_id, session_id), audience=context.audience)
        check_session = getattr(self.services.store, 'check_session_access', None)
        if check_session is not None:
            await check_session(context, session_id)

    async def authorize(self, context: ExecutionContext, action: str, resource: ResourceRef, *, audience=()) -> None:
        """Revalidate delegation and current host policy at every operation."""
        await self._authorize_policy(context, action, resource, audience=audience)
        if resource.kind == "session" and action == "run.execute" and is_document_dream(context):
            from .memory.vault.document_store import require_dream_run_enrollment
            await require_dream_run_enrollment(self, context)
        if resource.kind == "session" and dream_run_id(resource.resource_id) and action in {
            "run.read", "run.replay", "session.read", "session.list", "session.search", "session.publish",
        }:
            await authorize_dream_history(self, context, resource.resource_id)
        if resource.kind == "session" and action in {"session.read", "session.list", "session.search", "session.publish"}:
            from .memory.document_exposure import authorize_document_history
            await authorize_document_history(self, context, session_id=resource.resource_id)
        if resource.kind in {"agent", "session"} and action in {"session.create", "session.rename"}:
            from .memory.document_exposure import require_unexposed_turn
            require_unexposed_turn("Session title")
        if action in {"run.publish", "tool.publish", "tool.call", "model.use", "run.delegate", "operation.continue"}:
            await check_current_publication()

    async def _authorize_policy(self, context, action, resource, *, audience):
        if context.agent_id != self.settings.agent_id:
            raise PermissionError('Context belongs to a different agent runtime')
        if context.delegation_id:
            delegations = self.service(DelegationService)
            if delegations is None or not await delegations.validate(context):
                raise PermissionError('Execution delegation is missing or revoked')
        await require_authorized(self.services.authorizer,context,action,resource,audience=audience)

    @asynccontextmanager
    async def _credentials(self, context: ExecutionContext):
        """Optional host scope resolves ephemeral credentials from a delegation.

        The host owns refresh and teardown. Neither credentials nor their
        resolver are serialized into the execution context or run record.
        """
        delegations = self.service(DelegationService)
        scope = getattr(delegations, 'execution_scope', None)
        if context.delegation_id and scope is not None:
            async with scope(context):
                yield
        else:
            yield

    async def submit(self, request: RunRequest, context: ExecutionContext, *, defer_unready: bool = False) -> RunRecord:
        token = _deferred_admission_run.set(request.run_id if defer_unready else None)
        try:
            return await self._submit(request,context,self.services.executor)
        finally:
            _deferred_admission_run.reset(token)

    async def execute_operation(self, request: RunRequest, context: ExecutionContext, executor: AgentExecutor) -> RunRecord:
        """Admit a trusted host operation through the same durable run service.

        The callback is host code, never wire input. Its versioned definition
        belongs in request.input and is protected by the request fingerprint.
        Acceptance/retry/recovery never reconstruct or replay the callback.
        Child agent runs use the runtime's ordinary agent executor.
        """
        if not context.deferred or not context.delegation_id:
            raise PermissionError('An automatic operation requires an explicit durable delegation')
        return await self._submit(request,context,executor)

    async def _submit(self, request: RunRequest, context: ExecutionContext, executor: AgentExecutor) -> RunRecord:
        from .persistence import complete_before_cancelling
        if self._close_waiters or self._closing:
            raise RuntimeError('Runtime is not accepting work')
        async with self._lifecycle:
            self._admission()
            # Lifecycle writers hold this lock while waiting for already-entered
            # submissions. Independent authorized store operations can overlap.
            self._admissions += 1
            self._admissions_idle.clear()
        try:
            return await complete_before_cancelling(self._admit_and_start(request, context, executor))
        finally:
            self._admissions -= 1
            if self._admissions == 0:
                self._admissions_idle.set()

    async def _admit_and_start(self, request: RunRequest, context: ExecutionContext, executor: AgentExecutor) -> RunRecord:
        self._admission()
        graph = self._active_graph
        if graph is None:
            raise RuntimeError("Runtime module graph is unavailable")
        request = copy.deepcopy(request)
        if request.session_id != context.session_id:
            raise ValueError('Request and verified context must identify the same session')
        dream_id = dream_run_id(request.session_id)
        if dream_id and (request.run_id != dream_id or not context.deferred or not is_document_dream(context)):
            raise PermissionError("Only its admitted maintenance run may use a dream session")
        async with self._credentials(context):
            await self._authorize(context,'run.submit',request.session_id,context.tenant_id)
            if request.steer_run_id is not None:
                await self._steering_target(request,context)
        if deferred_admission_requested(request.run_id) and executor is self.services.executor:
            previous = await self._check_admission_readiness(request, context)
            if previous is not None and previous.request_digest:
                return previous
        # A simultaneous retry must see the first admission's durable outcome
        # even when that admission reserved the final slot.
        while pending := self._accepting.get(request.run_id):
            await pending.wait()
        if len(self._tasks) + len(self._accepting) >= self.settings.max_active_runs:
            # Saturation still allows authorized replay of an existing receipt.
            try:
                async with self._credentials(context):
                    existing = await self.get_run(request.run_id, context)
            except LookupError:
                raise AdmissionCapacityExceeded("Worker execution capacity reached") from None
            if existing.request_digest != request.fingerprint(context):
                raise IdempotencyConflict("Different request or authority already admitted")
            return existing
        # No await separates the capacity check from this reservation. It stays
        # counted until either the task is registered or the admission fails.
        pending = self._accepting[request.run_id] = asyncio.Event()
        try:
            async with self._admission_io:
                return await self._register_admission(request, context, executor, graph)
        finally:
            del self._accepting[request.run_id]
            pending.set()

    async def _existing_admission(self, request, context):
        if await self.services.store.get(request.run_id) is None:
            return None
        record = await self.get_run(request.run_id, context)
        if (record.cancel_requested and record.status == "cancelled" and not record.request_digest
                and record.tenant_id == context.tenant_id and record.session_id == context.session_id):
            return record
        if record.request_digest != request.fingerprint(context):
            raise IdempotencyConflict("Different request or authority already admitted")
        return record

    async def admission_readiness_delay(self, request: RunRequest, context: ExecutionContext) -> int | None:
        """Check a new interactive admission before capturing reusable authority.

        A ready result reserves no execution slot. Callers must reconcile their
        canonical receipt before and after this probe; it can race admission or
        cancellation. Trusted runners use this same bounded prerequisite before
        capturing a delegation; automatic continuations retain their grant.
        """
        self._admission()
        if request.session_id != context.session_id:
            raise ValueError('Request and verified context must identify the same session')
        async with self._credentials(context):
            await self._authorize(context, 'run.submit', request.session_id, context.tenant_id)
            readiness = self.service(RunAdmissionReadiness)
            if readiness is not None and self._readiness_io.locked():
                raise AdmissionCapacityExceeded('Admission probe capacity reached')
            delay = 15
            if readiness is not None:
                async with self._readiness_io:
                    try:
                        async with asyncio.timeout(10):
                            delay = await readiness.retry_after(request, context)
                    except TimeoutError:
                        delay = 1
            await self._authorize(context, 'run.submit', request.session_id, context.tenant_id)
            return delay

    async def _check_admission_readiness(self, request, context):
        """Reconcile ordinary admission around its bounded prerequisite."""
        async with self._credentials(context):
            await self._authorize(context, 'run.submit', request.session_id, context.tenant_id)
            previous = await self._existing_admission(request, context)
            if previous is not None:
                return previous
        delay = await self.admission_readiness_delay(request, context)
        async with self._credentials(context):
            await self._authorize(context, 'run.submit', request.session_id, context.tenant_id)
            previous = await self._existing_admission(request, context)
            if delay is None:
                return previous
            if previous is None:
                raise RunAdmissionPending(delay)
            return previous

    async def _register_admission(self, request: RunRequest, context: ExecutionContext,
                                  executor: AgentExecutor, graph: _ActiveGraph) -> RunRecord:
        capability_revision = self.capabilities.snapshot_revision()
        profile = {
            "generation": graph.profile.generation,
            "modules": [
                {"id": descriptor.id, "version": descriptor.version,
                 "surfaces": sorted(graph.profile.modules[descriptor.id].surfaces)}
                for descriptor, _instance, _contribution in graph.instances
            ],
            "capability_revision": capability_revision,
        }
        atomic_accept = getattr(self.services.store, "accept_with_profile", None)
        try:
            if atomic_accept is None:
                record, created = await self.services.store.accept(request, context)
            else:
                record, created = await atomic_accept(request, context, profile)
        except WorkerLeaseExpired:
            if not deferred_admission_requested(request.run_id):
                raise
            # The write was fenced before admission. A concurrent worker may
            # nevertheless have accepted the same key since the readiness check.
            async with self._credentials(context):
                previous = await self._existing_admission(request, context)
                if previous is not None:
                    return previous
            raise RunAdmissionPending(1) from None
        if created and record.terminal:
            return record
        readmit = getattr(self.services.store, "readmit_withdrawn", None)
        if (not created and callable(readmit) and record.status == 'cancelled' and isinstance(record.output, dict)
                and record.output.get('reason') == WITHDRAWN_BEFORE_START['reason']):
            # Withdrawn before it started, by a closing or lost runtime: the
            # same request under the same key runs now, once.
            again = await readmit(record.run_id, request.fingerprint(context))
            if again is not None:
                record, created = again, True
        if not created:
            # Returning prior content requires current read authority, even if
            # this worker currently has free execution slots.
            async with self._credentials(context):
                return await self.get_run(record.run_id, context)
        graph.acquire()
        self._run_graphs[record.run_id] = graph
        self._run_capability_revisions[record.run_id] = capability_revision
        try:
            if atomic_accept is None:
                await self.services.store.append_event(record.run_id, "run.profile", profile)
            self._tasks[record.run_id] = asyncio.create_task(
                self._execute(request,context,executor,graph,capability_revision),
                name='openagent-run-'+record.run_id,
            )
        except BaseException:
            self._run_graphs.pop(record.run_id, None)
            self._run_capability_revisions.pop(record.run_id, None)
            graph.release()
            await self.services.store.transition(
                record.run_id, 'interrupted', output={'reason': 'runtime_registration_failed'})
            raise
        return record

    @asynccontextmanager
    async def _hold_session(self, context: ExecutionContext):
        key = (context.tenant_id, context.session_id)
        entry = self._sessions.get(key)
        if entry is None:
            entry = self._sessions[key] = _SessionLock()
        # Count waiters before the first await, including the next holder during handoff.
        entry.users += 1
        try:
            async with entry.lock:
                yield
        finally:
            entry.users -= 1
            if entry.users == 0:
                del self._sessions[key]

    async def _steering_target(self, request: RunRequest, context: ExecutionContext) -> RunRecord:
        target = await self.get_run(request.steer_run_id,context)
        if target.session_id != request.session_id or target.tenant_id != context.tenant_id:
            raise PermissionError('Steering target belongs to a different session')
        await self._authorize(context,'run.cancel',target.session_id,target.tenant_id)
        return target

    async def _finish_closed_run(self, run_id):
        """A run this runtime stops by closing: withdrawn if it never started
        (nothing ran; the same key admits it again), interrupted otherwise."""
        try:
            record = await self.services.store.get(run_id)
        except Exception:
            record = None
        if record is not None and record.status == 'queued':
            await self._finish_owned_run(run_id, 'cancelled', output=dict(WITHDRAWN_BEFORE_START))
        else:
            await self._finish_owned_run(run_id, 'interrupted', output={'reason':'runtime_closed'})

    async def _finish_owned_run(self, run_id, status, *, output=None):
        try:
            await self.services.store.transition(run_id, status, output=output)
        except WorkerLeaseExpired:
            # Only recovery by a live worker may classify the old effects.
            return

    async def steering_inputs(self, request: RunRequest, context: ExecutionContext) -> tuple[str, ...]:
        """Return unfinished input from the exact steering ancestry the caller can read.

        Executors can call this under the successor's current authority. The
        admitted request, its idempotency key and its author stay unchanged.
        """
        if request.session_id != context.session_id:
            raise ValueError("Steering context must identify the request session")
        previous, seen = [], {request.run_id}
        target_id = request.steer_run_id
        while target_id is not None and target_id not in seen:
            seen.add(target_id)
            try:
                record = await self.get_run(target_id, context)
                if (record.session_id != request.session_id or record.tenant_id != context.tenant_id
                        or record.status not in {"cancelled", "interrupted"}):
                    break
                accepted = await self.accepted_request(target_id, context)
            except (LookupError, PermissionError):
                break
            if (
                accepted.author != context.author or accepted.initiator != context.initiator
                or accepted.authority != context.authority or accepted.audience != context.audience
                or accepted.deferred != context.deferred or accepted.delegation_id != context.delegation_id
            ):
                break
            previous.append(accepted.request.input)
            target_id = accepted.request.steer_run_id
        return tuple(reversed(previous))

    def _after_success(self, callback) -> None:
        """One local, best-effort observer of the committed result. Never replay a run for it."""
        run_id = current_run_id()
        if current_runtime() is not self or not run_id or run_id in self._success_observers:
            raise RuntimeError("Expected one observer for the executing run")
        self._success_observers[run_id] = (callback, asyncio.Event())

    async def _settled(self, record, context):
        observer = self._success_observers.get(record.run_id)
        if observer and self._tasks.get(record.run_id) is not asyncio.current_task():
            await observer[1].wait()
            return await self.get_run(record.run_id, context)
        return record

    async def _execute(self, request: RunRequest, context: ExecutionContext, executor: AgentExecutor,
                       graph: _ActiveGraph, capability_revision: int) -> None:
        from .operations import OperationParked, OperationPending, PARKED
        try:
            with execution_scope(self,context,request.run_id,
                                 module_generation=graph.profile.generation,
                                 capability_revision=capability_revision):
                async with self._credentials(context), asyncio.timeout(request.deadline_seconds):
                    if request.steer_run_id is not None:
                        # The new message already has a durable identity and its
                        # own verified authority. Never merge into the target's
                        # execution context or select a newer run on retry.
                        # This is a control operation. Recheck access, audience
                        # and revisions, but do not bind the target's documents
                        # to a queued successor. The executor inherits them when
                        # it actually consumes authorized history while running.
                        from .memory.document_exposure import document_turn
                        with document_turn(self, context, None):
                            target = await self._steering_target(request,context)
                            await self.services.store.append_event(request.run_id,'run.steering',{'target_run_id':target.run_id})
                            await self.cancel(target.run_id,context)
                    wait_turn = getattr(self.services.store, "wait_session_turn", None)
                    if wait_turn is not None:
                        await wait_turn(request.run_id)
                    # Different authors never steer/coalesce into another
                    # principal's active execution or borrow its credentials.
                    async with self._hold_session(context):
                        await self._authorize(context,'run.execute',request.session_id,context.tenant_id)
                        record=await self.services.store.get(request.run_id)
                        if record.cancel_requested:
                            await self.services.store.transition(request.run_id,'cancelled')
                            return
                        await self.services.store.transition(request.run_id,'running')
                        from .memory.document_exposure import authorize_document_history
                        await authorize_document_history(self, context, run_id=request.run_id)
                        from .content_privacy import ToolResultPrivacyPublisher
                        privacy=self.service(ToolResultPrivacyPublisher)
                        if privacy is not None:
                            # A queued run may have been admitted before the
                            # webhook fence. Recheck its trusted inherited
                            # context immediately before executor/model IO.
                            await privacy.origins_for_execution(context,request.run_id)
                        async with self._own_spawns(request.run_id):
                            binding=self.service(RunContextBinding)
                            if binding is None:
                                result=await executor.execute(request,context,self)
                            else:
                                # The host's run-scoped capabilities exist for exactly
                                # this execution; the executor sees the bound context.
                                async with binding.bind(request,context) as bound:
                                    if (bound.tenant_id,bound.session_id,bound.initiator)!=(context.tenant_id,context.session_id,context.initiator):
                                        raise PermissionError('A run binding must keep the verified identity')
                                    # Its sources were registered after admission: the run
                                    # sees the catalog as it is once they are mounted.
                                    bound_revision=self.capabilities.snapshot_revision()
                                    self._run_capability_revisions[request.run_id]=bound_revision
                                    with execution_scope(self,bound,request.run_id,
                                                         module_generation=graph.profile.generation,
                                                         capability_revision=bound_revision):
                                        result=await executor.execute(request,bound,self)
                        await self._authorize(context,'run.publish',request.session_id,context.tenant_id)
                        # Cancellation is an intention until execution ends.
                        record=await self.services.store.get(request.run_id)
                        committed = await self.services.store.transition(request.run_id,'cancelled' if record.cancel_requested else 'success',
                                                             output=None if record.cancel_requested else result)
                # The terminal transition, including any late cancellation, is
                # authoritative. Observer failures must never rewrite that status.
                observer = self._success_observers.get(request.run_id)
                if observer and committed.status == "success" and not committed.cancel_requested:
                    try:
                        async with asyncio.timeout(3):
                            await observer[0]()
                    except asyncio.CancelledError:
                        # The result is durable. Shutdown cannot cancel it retroactively.
                        return
                    except Exception as exc:  # noqa: BLE001 - post-commit observation only
                        logging.getLogger(__name__).debug("Result observation skipped (%s)", type(exc).__name__)
        except OperationParked as parked:
            await self._finish_owned_run(request.run_id,'timed_out',
                                                  output={'reason':PARKED,'retry_allowed':True,
                                                          'signals':parked.signals})
        except OperationPending as pending:
            await self._finish_owned_run(request.run_id,'timed_out',
                                                  output={'reason':'operation_pending','retry_allowed':True,
                                                          'retry_after_seconds':pending.retry_after_seconds})
        except TimeoutError:
            await self._finish_owned_run(request.run_id,'timed_out')
        except asyncio.CancelledError:
            if self._closing:
                await self._finish_closed_run(request.run_id)
            else:
                await self._finish_owned_run(request.run_id,'cancelled')
        except WorkerLeaseExpired:
            return
        except Exception as exc:
            # Details may include secrets or private provider diagnostics.
            from .content_privacy import ToolResultPrivacyPublisher,PrivacyFence
            error_output={'error_type':type(exc).__name__}
            from .core.public_errors import classify_run_error, GENERIC
            failure = classify_run_error(exc)
            if failure.code != GENERIC:
                error_output.update(error_code=failure.code, error_public=failure.public_message)
            privacy=self.service(ToolResultPrivacyPublisher)
            if privacy is not None:
                try:
                    await privacy.origins_for_execution(context,request.run_id)
                except PrivacyFence:
                    # Terminal metadata with no content remains writable after
                    # revocation. Publishing a derived diagnostic would hit
                    # the source fence and leave the run permanently active.
                    error_output=None
            await self._finish_owned_run(request.run_id,'failed',output=error_output)
        finally:
            observer = self._success_observers.pop(request.run_id, None)
            if observer:
                observer[1].set()
            self._tasks.pop(request.run_id,None)
            self._run_graphs.pop(request.run_id,None)
            self._run_capability_revisions.pop(request.run_id,None)
            graph.release()

    async def _authorized_run_record(self, run_id: str, context: ExecutionContext) -> RunRecord:
        record=await self.services.store.get(run_id)
        if record is None:
            raise LookupError(run_id)
        await self._authorize(context,'run.read',record.session_id,record.tenant_id)
        check_run = getattr(self.services.store, 'check_run_access', None)
        if check_run is not None:
            await check_run(context, run_id)
        return record

    async def get_run(self, run_id: str, context: ExecutionContext) -> RunRecord:
        record = await self._authorized_run_record(run_id, context)
        from .memory.document_exposure import authorize_document_history
        await authorize_document_history(self, context, run_id=run_id)
        return record

    async def authorize_replay(self, run_id: str, context: ExecutionContext) -> RunRecord:
        record=await self.get_run(run_id,context)
        await self._authorize(context,'run.replay',record.session_id,record.tenant_id)
        return record

    async def events(self, run_id: str, after: int, context: ExecutionContext) -> tuple[RunEvent,...]:
        from .memory.artifact_document_history import replay_events
        record = await self.authorize_replay(run_id, context)
        rows = await self.services.store.events(run_id,after)
        rows = await replay_events(self, context, record, rows)
        await self.authorize_replay(run_id, context)
        return rows

    async def events_page(self, run_id: str, after: int, context: ExecutionContext, *, limit: int = 1000) -> RunEventPage:
        from .memory.artifact_document_history import replay_events
        RunEventPage.validate(after, limit)
        record = await self.authorize_replay(run_id, context)
        store = self.services.store
        window = getattr(store, "event_window", None)
        rows = await window(run_id, after, limit + 1) if window else await store.events(run_id, after)
        page = RunEventPage.from_window(rows, after, limit)
        events = await replay_events(self, context, record, page.events)
        await self.authorize_replay(run_id, context)
        return RunEventPage(events, page.cursor, page.has_more)

    async def retained_run_projection(self, run_id: str, context: ExecutionContext, *,
                                      after: int | None = None, limit: int = 1000) -> tuple[RunRecord, RunEventPage | None]:
        """A run or event page suitable for a durable host mirror.

        Content from a document-aware run stays in the live-authorized runtime.
        The host can still advance its cursor and reconcile terminal status after
        a source expires. Load content before the last marker lookup: reading a
        protected result commits the run's marker before publishing its bytes.
        """
        from dataclasses import replace

        record = await self._authorized_run_record(run_id, context)
        page = None
        if after is not None:
            RunEventPage.validate(after, limit)
            await self._authorize(context, "run.replay", record.session_id, record.tenant_id)
            reader = getattr(self.services.store, "event_window", None)
            if not callable(reader):
                raise RuntimeError("A durable mirror requires a bounded event reader")
            rows = await reader(run_id, after, limit + 1)
            page = RunEventPage.from_window(rows, after, limit)
            await self._authorize(context, "run.replay", record.session_id, record.tenant_id)
        record = await self._authorized_run_record(run_id, context)
        lookup = getattr(self.services.store, "document_sources", None)
        if not callable(lookup):
            raise RuntimeError("A durable mirror requires a source-aware run store")
        if await lookup(context, run_id=run_id):
            from .memory.document_exposure import require_admitted_audience
            accepted = await self.services.store.accepted_request(run_id)
            require_admitted_audience(accepted, context)
            record = replace(record, output=None)
            if page is not None:
                page = replace(page, events=tuple(RunEvent(row.cursor, run_id, "run.protected", {})
                                                  for row in page.events))
        return record, page

    async def final_answer(self, run_id: str, context: ExecutionContext) -> RunFinalAnswer:
        record = await self.authorize_replay(run_id, context)
        answer = None
        if record.status == "success":
            store = self.services.store
            read = getattr(store, "final_answer_for_run", None)
            if read:
                answer = await read(run_id)
            else:
                from .result_attribution import stored_final_answer
                for event in reversed(await store.events(run_id)):
                    if event.kind != "run.stream":
                        continue
                    if event.payload.get("privacy_redacted") or event.payload.get("kind") == "done":
                        answer = stored_final_answer(event.payload)
                        break
            from .memory.artifact_document_history import replay_output
            answer = await replay_output(self, context, record, answer)
            await self.authorize_replay(run_id, context)
        return RunFinalAnswer(run_id, run_id, dict(answer) if isinstance(answer, Mapping) else None)

    async def record_delivery(self, delivery, context: ExecutionContext, *, source_run_id: str | None = None):
        """File a host-verified provider receipt in the recipient's session.

        This does not execute a model or synthesize a user turn. The host owns
        provider receipt verification and exact destination/principal mapping.
        """
        from .deliveries import ConfirmedDelivery
        from .contracts import SessionRef, IdempotencyConflict
        if not isinstance(delivery, ConfirmedDelivery) or context.agent_id != self.settings.agent_id:
            raise TypeError("Expected a delivery for this agent")
        self._admission()
        if source_run_id is not None and (current_runtime() is not self or source_run_id != current_run_id()):
            raise PermissionError("Delivery provenance must be the current admitted run")
        reference = SessionRef(authority=context.authority.authority, tenant_id=context.tenant_id,
                               agent_id=context.agent_id, session_id=context.session_id)
        operation = getattr(self.services.store, "record_delivery", None)
        if not callable(operation):
            raise RuntimeError("The host store does not support confirmed deliveries")
        # run.submit covers creating an absent conversation. session.publish
        # covers its existing audience and owner; neither is a new tool grant.
        await self._authorize(context, "run.submit", context.session_id, context.tenant_id)
        try:
            await self.services.store.create_session(reference, context, title=None)
        except IdempotencyConflict:
            pass
        await self._authorize(context, "run.publish", context.session_id, context.tenant_id)
        from .memory.document_exposure import require_unexposed_turn
        require_unexposed_turn("Confirmed delivery")
        return await operation(reference, context, delivery, source_run_id=source_run_id)

    async def accepted_request(self, run_id: str, context: ExecutionContext):
        """Read original admission facts to reconcile a reconnect or retry.

        This is an observation with fresh authorization. It never rebinds the
        original authority/capabilities to a new device or restarts execution.
        """
        record=await self.get_run(run_id,context)
        await self._authorize(context,'run.replay',record.session_id,record.tenant_id)
        request = await self.services.store.accepted_request(run_id)
        await self.authorize_replay(run_id, context)
        return request

    async def cancel_unadmitted(self, run_id: str, context: ExecutionContext) -> RunRecord:
        """Fence a future submission or read the receipt that won the atomic admission race."""
        self._admission()
        await self._authorize(context, 'run.cancel', context.session_id, context.tenant_id)
        await self.services.store.reserve_cancel(run_id, context)
        return await self.get_run(run_id, context)

    async def cancel(self, run_id: str, context: ExecutionContext, *, reserve: bool = False) -> RunRecord:
        if reserve and await self.services.store.get(run_id) is None:
            self._admission()
            await self._authorize(context,'run.cancel',context.session_id,context.tenant_id)
            reserved = await self.services.store.reserve_cancel(run_id,context)
            if reserved.terminal:
                return reserved
        record=await self.get_run(run_id,context)
        if reserve and record.session_id != context.session_id:
            raise PermissionError('The cancellation reservation belongs to another session')
        await self._authorize(context,'run.cancel',record.session_id,record.tenant_id)
        if record.terminal:
            return record
        # Self-cancellation or a member stopping its own ancestor cannot
        # wait for the drain that includes this caller. Signal only after
        # authorization and return the durable intention to that caller.
        caller = current_run_id() if current_runtime() is self else None
        seen = set()
        while caller and caller not in seen:
            if caller == run_id:
                record = await self.services.store.request_cancel(run_id)
                task = self._tasks.get(run_id)
                if task is not None and not record.terminal and not task.cancelling():
                    task.cancel()
                return record
            seen.add(caller)
            caller_record = await self.services.store.get(caller)
            caller = caller_record.parent_run_id if caller_record is not None else None
        from .persistence import complete_before_cancelling
        return await complete_before_cancelling(self._cancel_owned_run(run_id))

    async def _cancel_owned_run(self, run_id: str) -> RunRecord:
        """Stop the authorized run, or our own admitted child, by exact ID."""
        record = await self.services.store.request_cancel(run_id)
        task = self._tasks.get(run_id)
        if task is None or record.terminal:
            return record
        if not task.cancelling():
            task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        # A task cancelled before its first instruction never entered
        # _execute's finally block. Only release the exact task we own.
        if self._tasks.get(run_id) is task:
            self._tasks.pop(run_id)
            self._run_capability_revisions.pop(run_id, None)
            self._run_graphs.pop(run_id).release()
        return await self.services.store.transition(run_id, "cancelled")

    async def wait(self, run_id: str, context: ExecutionContext) -> RunRecord:
        # The accepted run may belong to another runtime process sharing this
        # store. A missing local task does not mean it has finished. Observe
        # authoritative state until it is terminal, rechecking current host
        # policy on each read. Cancelling this observer never cancels the run.
        observe = getattr(self.services.store, "observe_run", None)
        if observe is not None:
            with observe(run_id) as changed:
                while True:
                    changed.clear()
                    record = await self.get_run(run_id, context)
                    if record.terminal:
                        return await self._settled(record, context)
                    try:
                        async with asyncio.timeout(5):
                            await changed.wait()
                    except TimeoutError:
                        pass  # Revalidate access and recover a missed notification.
        while True:
            record = await self.get_run(run_id, context)
            if record.terminal:
                return await self._settled(record, context)
            task = self._tasks.get(run_id)
            if task is not None and not task.done():
                await asyncio.shield(task)
            else:
                await asyncio.sleep(0.1)

    async def chat_command(self, request: Any, context: ExecutionContext, host: Any, *,
                           scopes: Any = None) -> Any:
        """Execute one shared chat command for a verified session.

        It runs beside the session's turns, not behind them: a /stop must not
        wait for the turn it stops. It is not a run, so it adds no input to the
        transcript. The host's port decides what can be done.
        """
        from .chat_commands import ChatCommandService
        self._admission()
        if request.session.session_id != context.session_id:
            raise ValueError('Command and verified context must identify the same session')
        async with self._credentials(context):
            await self._authorize(context,'run.submit',context.session_id,context.tenant_id)
            with execution_scope(self,context,None):
                return await ChatCommandService(getattr(self.services.executor,'agent',None),host,scopes=scopes).execute(request)

    async def chat_command_action(self, action: str, context: ExecutionContext, *, operation_id: str) -> None:
        """Apply Core's idempotent deferred resource action to the exact session.

        The host applies stop_runs first. The session lock additionally prevents
        releasing a provider while a local turn is still using it. Retrying the
        same operation only releases the same old session; it never rotates a
        host selector or erases stored history.
        """
        from .chat_commands import RELEASE_SESSION
        if action != RELEASE_SESSION or not isinstance(operation_id, str) or not operation_id or len(operation_id) > 256:
            raise ValueError('Invalid chat command action')
        self._admission()
        async with self._credentials(context):
            await self._authorize(context,'run.submit',context.session_id,context.tenant_id)
            # A transport-level stop acknowledgement need not prove provider
            # cleanup. Bound both draining the live turn and provider release;
            # failure leaves the host selector on its original generation.
            async with asyncio.timeout(10):
                release_scope = getattr(self.services.store, "provider_release_scope", None)
                async with self._hold_session(context), release_scope(context) if release_scope else nullcontext():
                    with execution_scope(self,context,None):
                        agent = getattr(self.services.executor,'agent',None)
                        await agent.release_session(context.session_id)

    @asynccontextmanager
    async def _own_spawns(self, run_id: str):
        """End structured delegations before releasing this turn's session.

        A tool can run in a separate provider task. Its await chain need not
        include the executor, so lifetime cannot depend on that chain alone.
        Independent submissions and stream observers never join this set.
        """
        from .persistence import complete_before_cancelling
        pending = self._spawns[run_id] = set()
        try:
            yield
        finally:
            del self._spawns[run_id]
            if pending:
                for task in pending:
                    if not task.cancelling():
                        task.cancel()
                await complete_before_cancelling(asyncio.gather(*pending, return_exceptions=True))

    async def spawn(self, request: RunRequest, context: ExecutionContext, *, deferred: bool = False) -> RunRecord:
        parent_id=current_run_id()
        if parent_id is None or current_runtime() is not self or current_execution_context() != context:
            raise PermissionError("A child execution requires a live authorized parent run")
        if context.parent_run_id is not None and self.settings.child_max_depth == 1:
            # A conversation reset may remove an ancestor row while an old
            # provider is still draining. Its verified worker context does not
            # turn into a main-agent grant when a lineage FK becomes NULL.
            raise PermissionError("Delegated workers must perform their task directly; nested delegation is disabled")
        await self._authorize(context,"run.delegate",context.session_id,context.tenant_id)
        parent = await self.get_run(parent_id, context)
        if parent.session_id != context.session_id or parent.status != "running":
            raise PermissionError("A child execution requires its exact running parent")
        # Derive depth/root from admitted lineage, never from model metadata or
        # an opaque session-ID prefix. Separate depth tiers avoid a waiting
        # parent consuming the very slot its child needs (fan-out deadlock).
        depth, root, ancestor = 1, parent.run_id, parent
        visited = {root}
        while ancestor.parent_run_id is not None:
            ancestor = await self.services.store.get(ancestor.parent_run_id)
            if ancestor is None or ancestor.tenant_id != context.tenant_id or ancestor.run_id in visited:
                raise PermissionError("The admitted child lineage is unavailable or invalid")
            visited.add(ancestor.run_id)
            root, depth = ancestor.run_id, depth + 1
        if depth > self.settings.child_max_depth:
            raise PermissionError("The Runtime child depth limit was reached")
        capacity = max(1, self.settings.child_concurrency >> (depth - 1))
        slots = self._child_slots.setdefault(depth, asyncio.Semaphore(capacity))
        key = (root, depth)
        chain = None
        if self.settings.child_chain_concurrency:
            chain, users = self._child_chain_slots.get(key, (
                asyncio.Semaphore(self.settings.child_chain_concurrency), 0))
            self._child_chain_slots[key] = (chain, users + 1)
        try:
            async with slots:
                if chain is None:
                    return await self._spawn_admitted(request, context, parent_id, deferred)
                async with chain:
                    return await self._spawn_admitted(request, context, parent_id, deferred)
        finally:
            if chain is not None:
                sem, users = self._child_chain_slots[key]
                if users == 1:
                    del self._child_chain_slots[key]
                else:
                    self._child_chain_slots[key] = (sem, users - 1)

    async def _spawn_admitted(self, request: RunRequest, context: ExecutionContext,
                              parent_id: str, deferred: bool) -> RunRecord:
        # Authorization/parent liveness may change while awaiting capacity.
        await self._authorize(context,"run.delegate",context.session_id,context.tenant_id)
        parent = await self.get_run(parent_id, context)
        pending = self._spawns.get(parent_id)
        if pending is None or parent.status != "running" or parent.cancel_requested:
            raise PermissionError("The parent execution is no longer running")
        author = PrincipalRef(context.authority.authority, context.tenant_id, self.settings.agent_id, "agent")
        child = context.child(session_id=request.session_id, run_id=parent_id, agent=author, deferred=deferred)
        task = asyncio.create_task(self._run_spawn(request, child, parent_id))
        pending.add(task)
        try:
            return await task
        finally:
            pending.discard(task)

    async def _run_spawn(self, request: RunRequest, child: ExecutionContext, parent_id: str) -> RunRecord:
        from .persistence import complete_before_cancelling
        record = None

        async def admit():
            nonlocal record
            record = await self.submit(request, child)

        try:
            # Admission can commit after the caller was cancelled. Capture
            # its actual record (including idempotent retries) before cleanup.
            await complete_before_cancelling(admit())
            link = {"child_session_id": record.session_id, "child_run_id": record.run_id}
            if call_id := current_provider_tool_call_id():
                link["provider_tool_call_id"] = call_id
            await self.services.store.append_event(parent_id, "run.child", link)
            return await self.wait(record.run_id, child)
        except BaseException:
            if record is not None and record.parent_run_id == parent_id and not record.terminal:
                await complete_before_cancelling(self._cancel_owned_run(record.run_id))
            raise

    async def children(self, run_id: str, context: ExecutionContext) -> tuple[RunRecord,...]:
        await self.get_run(run_id,context)
        records=await self.services.store.children(run_id)
        return tuple([await self.get_run(r.run_id,context) for r in records])
