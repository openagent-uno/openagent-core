"""Host selection and retention of an exact entry model for one agent run."""
from __future__ import annotations

from contextlib import AbstractAsyncContextManager, asynccontextmanager, nullcontext
from contextvars import ContextVar
from dataclasses import dataclass
import re
from typing import Any, Protocol
from urllib.parse import urlsplit

from .contracts import ExecutionContext, ResourceRef, RunRequest
from .runtime import current_run_id, current_runtime


class RunModelResolver(Protocol):
    async def resolve(self, request: RunRequest, context: ExecutionContext) -> str | None:
        """Return an exact enabled model runtime ID, or leave normal routing in effect."""
        ...


class RunModelLease(Protocol):
    def hold(self, request: RunRequest, context: ExecutionContext,
             model_ref: str) -> AbstractAsyncContextManager[RunModelRequestHeaders | None]:
        """Keep the resolved revision available until the engine exits."""
        ...


@dataclass(frozen=True, slots=True, repr=False)
class RunModelRequestHeaders:
    """Private request metadata bound to a specific host-local connector URL."""
    endpoint: str
    headers: tuple[tuple[str, str], ...]

    def __post_init__(self) -> None:
        url = urlsplit(self.endpoint)
        if (url.scheme not in {"http", "https"} or url.hostname not in {"127.0.0.1", "::1"}
                or not url.port or not url.path or url.username is not None or url.password is not None
                or url.query or url.fragment):
            raise ValueError("Run model headers require an exact loopback endpoint")
        names = set()
        if not isinstance(self.headers, tuple) or not 1 <= len(self.headers) <= 8:
            raise ValueError("Expected a bounded set of run model headers")
        for name, value in self.headers:
            if (not isinstance(name, str) or not re.fullmatch(r"X-[A-Za-z0-9-]{1,80}", name)
                    or name.lower().startswith(("x-forwarded-", "x-openai-")) or name.lower() in names
                    or not isinstance(value, str) or not 1 <= len(value) <= 1024
                    or not value.isascii() or not value.isprintable() or value != value.strip()):
                raise ValueError("Invalid run model header")
            names.add(name.lower())


@dataclass(slots=True)
class _RunSelection:
    runtime: Any
    dispatcher: Any
    run_id: str
    session_id: str
    model_ref: str
    request_headers: RunModelRequestHeaders | None
    active: bool = True


_selection: ContextVar[_RunSelection | None] = ContextVar("openagent_run_model", default=None)


def _current_selection() -> _RunSelection | None:
    selected = _selection.get()
    if (selected is not None and selected.active and selected.runtime is current_runtime()
            and selected.run_id == current_run_id()):
        return selected
    return None


def current_run_model() -> str | None:
    """Return the host-resolved entry model in this execution scope, if set."""
    selection = _current_selection()
    return selection.model_ref if selection is not None else None


def dispatcher_run_model(dispatcher: Any, session_id: str | None) -> str | None:
    selection = _current_selection()
    if selection is not None and selection.dispatcher is dispatcher and session_id == selection.session_id:
        return selection.model_ref
    return None


def exact_model_headers(model_ref: str | None, endpoint: str | None) -> tuple[tuple[str, str], ...]:
    selection = _current_selection()
    bound = selection.request_headers if selection is not None and selection.model_ref == model_ref else None
    if bound is None:
        return ()
    if not endpoint or endpoint.rstrip("/") != bound.endpoint.rstrip("/"):
        raise PermissionError("The selected run-model endpoint changed")
    return bound.headers


@asynccontextmanager
async def run_model_scope(dispatcher: Any, request: RunRequest,
                          context: ExecutionContext, runtime: Any):
    if current_runtime() is not runtime or current_run_id() != request.run_id or request.model_ref is not None:
        yield
        return
    lookup = getattr(runtime, "service", None)
    resolver = lookup(RunModelResolver) if callable(lookup) else None
    if resolver is None:
        yield
        return

    from .models.dispatcher import ModelDispatcher
    if not isinstance(dispatcher, ModelDispatcher):
        raise TypeError("Run model resolution requires a ModelDispatcher")
    if await dispatcher._read_session_pin(request.session_id):
        yield
        return

    model_ref = await resolver.resolve(request, context)
    if model_ref is None:
        yield
        return
    if (not isinstance(model_ref, str) or not 1 <= len(model_ref) <= 1024
            or model_ref != model_ref.strip() or not model_ref.isprintable()):
        raise ValueError("The run model resolver must select an exact model runtime ID")

    model = ResourceRef("model", context.tenant_id, model_ref)
    await runtime.authorize(context, "model.use", model, audience=context.audience)
    lease = lookup(RunModelLease)
    async with (lease.hold(request, context, model_ref) if lease is not None else nullcontext()) as headers:
        if headers is not None and not isinstance(headers, RunModelRequestHeaders):
            raise TypeError("A model lease must yield run model request headers or None")
        await dispatcher._require_run_model(model_ref)
        await runtime.authorize(context, "model.use", model, audience=context.audience)
        await runtime.authorize(context, "run.publish", ResourceRef("session", context.tenant_id, context.session_id),
                                audience=context.audience)
        await runtime.services.store.append_event(request.run_id, "run.model_resolved", {"model_ref": model_ref})
        selected = _RunSelection(runtime, dispatcher, request.run_id, request.session_id, model_ref, headers)
        token = _selection.set(selected)
        try:
            yield
        finally:
            selected.active = False
            _selection.reset(token)
