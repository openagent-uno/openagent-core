"""Occurrence identity for opt-in, model-free scheduled durable work."""
from __future__ import annotations

import asyncio
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
import json
import re
from typing import Any, Iterator, Mapping, Protocol, Sequence
from uuid import NAMESPACE_URL, uuid5

from .contracts import ExecutionContext, RunRequest, canonical_json
from .runtime import Runtime, current_execution_context, current_run_id, current_runtime
from .tool_scope import capability_scope, current_capability_sources, current_tool_allowlist, reset_tool_allowlist, set_tool_allowlist


_SESSION_PREFIX = 'scheduled-operation:'


@dataclass(frozen=True, slots=True)
class ScheduledOccurrence:
    """Identifiers for the live, host-admitted firing of one schedule."""

    definition_id: str
    occurrence_id: str
    parent_run_id: str
    run_id: str

    @property
    def session_id(self) -> str:
        return _SESSION_PREFIX + self.run_id

    def request(self, input: str, *, revision: str) -> RunRequest:
        """Pin the immutable approved definition revision to the exact child."""
        if not isinstance(revision, str) or re.fullmatch('[0-9a-f]{64}', revision) is None:
            raise ValueError('The scheduled operation requires its approved revision digest')
        return RunRequest(self.run_id, self.session_id, f'{self.session_id}:{revision}', input)


class ScheduledOperationStore(Protocol):
    """Atomic scheduler projections shared with the durable runner."""

    async def bind_scheduled_operation(self, definition_id: str, occurrence_id: str, *, child_run_id: str,
                                       parent_run_id: str, agent_id: str, tool_scope: str) -> bool: ...

    async def scheduled_operation(self, child_run_id: str) -> Mapping[str, Any] | None: ...

    async def active_scheduled_operations(self, agent_id: str) -> Sequence[Mapping[str, Any]]: ...

    async def finish_scheduled_operation(self, child_run_id: str, parent_run_id: str, *, status: str) -> None: ...


@dataclass(frozen=True, slots=True)
class _Scope:
    occurrence: ScheduledOccurrence
    runtime: Runtime
    context: ExecutionContext
    task: asyncio.Task
    store: object


_scope: ContextVar[_Scope | None] = ContextVar('openagent_scheduled_occurrence', default=None)


def _current_scope() -> _Scope | None:
    scope = _scope.get()
    if (scope is not None and current_runtime() is scope.runtime and current_execution_context() is scope.context
            and current_run_id() == scope.occurrence.parent_run_id and asyncio.current_task() is scope.task):
        return scope
    return None


def current_scheduled_occurrence() -> ScheduledOccurrence | None:
    """Return provenance only inside the current scheduler handler's task."""
    scope = _current_scope()
    return scope.occurrence if scope is not None else None


@contextmanager
def _scheduled_occurrence_scope(store, definition_id: str, occurrence_id: str | None, *,
                                active: bool) -> Iterator[None]:
    runtime, context, run_id = current_runtime(), current_execution_context(), current_run_id()
    scope = None
    if (active and occurrence_id and runtime is not None and context is not None
            and context.deferred and context.delegation_id and run_id):
        task = asyncio.current_task()
        if task is not None:
            key = canonical_json([_SESSION_PREFIX, context.tenant_id, context.agent_id, definition_id, occurrence_id])
            occurrence = ScheduledOccurrence(definition_id, occurrence_id, run_id, str(uuid5(NAMESPACE_URL, key)))
            scope = _Scope(occurrence, runtime, context, task, store)
    token = _scope.set(scope)
    try:
        yield
    finally:
        _scope.reset(token)


def _is_scheduled_session(session_id: str, origin_run_id: str) -> bool:
    # This namespace selects stricter execution rules. It confers no authority.
    return session_id == _SESSION_PREFIX + origin_run_id


def _tool_scope_snapshot() -> str:
    families, sources = current_tool_allowlist(), current_capability_sources()
    return canonical_json([None if families is None else sorted(families), None if sources is None else sorted(sources)])


@contextmanager
def _restore_tool_scope(snapshot: str) -> Iterator[None]:
    families, sources = json.loads(snapshot)
    for names in (families, sources):
        if names is not None and (not isinstance(names, list) or any(not isinstance(name, str) for name in names)):
            raise ValueError('Invalid scheduled tool scope')
    inherited = current_tool_allowlist()
    ceiling = inherited if families is None else frozenset(families)
    if ceiling is not None and inherited is not None:
        ceiling &= inherited
    token = set_tool_allowlist(ceiling)
    try:
        with capability_scope(sources):
            yield
    finally:
        reset_tool_allowlist(token)
