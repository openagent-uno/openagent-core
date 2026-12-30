"""Bound repeated model decisions from verified reads or current-turn obstacles."""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
import hashlib
import json

from .computer_target import DesktopEvidence


@dataclass(frozen=True)
class VerifiedToolRead:
    """An executor's content-free description of a successful versioned read."""

    signature: tuple
    is_current: Callable[[], Awaitable[bool]]


@dataclass(frozen=True)
class _Published:
    tool_ref: str
    tool_name: str
    read: VerifiedToolRead
    authorize: Callable[[], Awaitable[None]]


@dataclass
class _ToolTurn:
    identity: tuple
    desktop: DesktopEvidence = field(default_factory=DesktopEvidence)
    calls: dict[str, _Published | None] = field(default_factory=dict)
    obstacles: dict[str, str] = field(default_factory=dict)
    pending: dict[str, bytes | None] = field(default_factory=dict)
    dispatched: set[str] = field(default_factory=set)
    uncertain: set[bytes] = field(default_factory=set)
    cursors: dict[str, str] = field(default_factory=dict)


_active = ContextVar("openagent_verified_reads", default=None)
_NUDGE = "The last two reads returned the same verified revision. Use that evidence to answer, or choose a different operation if more work is needed."
_FINISH = "The same verified read has succeeded three times. Answer the user now using the authorized results already in this conversation. Only claim work that those results confirm."


@contextmanager
def verified_read_turn(runtime, context, run_id):
    identity = (runtime, context, run_id)
    parent = _active.get()
    if parent is not None and parent.identity == identity:
        yield
        return
    turn = _ToolTurn(identity) if run_id is not None else None
    if (turn and parent and parent.identity[0] is runtime
            and getattr(context, "parent_run_id", None) == parent.identity[2]
            and context.initiator == parent.identity[1].initiator and not context.deferred):
        # A delegation may change models, but must not replay an uncertain
        # input on another computer. Keep only ephemeral destination evidence.
        turn.desktop = parent.desktop
    token = _active.set(turn)
    try:
        yield
    finally:
        _active.reset(token)


def model_desktop(invocation):
    state = _active.get()
    return state.desktop if state is not None and invocation in state.pending else None


def result_cursors():
    """Short handles to signed receipts, confined to the active execution."""
    state = _active.get()
    return state.cursors if state is not None else None


def published_read(call_id, tool_ref, tool_name, read, authorize):
    state = _active.get()
    if state is None or not call_id:
        return
    # A single provider tool can execute a batch. A repeated ID is ambiguous.
    value = _Published(tool_ref, tool_name, read, authorize) if call_id not in state.calls else None
    state.calls[call_id] = value
    if len(state.calls) > 8:
        del state.calls[next(iter(state.calls))]


_UNCERTAIN = json.dumps({
    "error_code": "outcome_unknown", "retry_allowed": False,
    "recovery": "Tool outcome is unconfirmed; do not repeat the action. Verify the current state first.",
})


@contextmanager
def model_tool_request(invocation):
    """Reserve only a model request. A raw host call keeps its own retry policy."""
    state = _active.get()
    if state is None:
        yield
        return
    state.pending[invocation] = None
    try:
        yield
    except BaseException as error:
        # A transport, publication or result conversion failure after dispatch
        # cannot establish that the action did not run. Never show raw details.
        key = state.pending[invocation]
        if key is not None and invocation in state.dispatched:
            from .capabilities import CapabilityUnavailable
            state.uncertain.add(key)
            if isinstance(error, Exception):
                raise CapabilityUnavailable(_UNCERTAIN) from error
        raise
    finally:
        del state.pending[invocation]
        state.dispatched.discard(invocation)


def reserve_model_tool(invocation, descriptor, arguments):
    state = _active.get()
    if state is None or invocation not in state.pending:
        return
    # Bind the logical destination, not the ephemeral ref or provider ID.
    # Only the digest survives a failed invocation, for this turn alone.
    data = [descriptor.source_id, descriptor.target_label, descriptor.name, dict(arguments)]
    key = hashlib.sha256(json.dumps(data, sort_keys=True, separators=(",", ":")).encode()).digest()
    if key in state.uncertain or key in state.pending.values():
        from .capabilities import CapabilityUnavailable
        raise CapabilityUnavailable(_UNCERTAIN)
    state.pending[invocation] = key


def model_tool_dispatched(invocation):
    state = _active.get()
    if state is not None and state.pending.get(invocation) is not None:
        state.dispatched.add(invocation)


def tool_obstacle(call_id, reason):
    """Record only local provider outcomes, never claims made in tool text."""
    state = _active.get()
    if state is None or not call_id:
        return
    state.obstacles[call_id] = reason
    if len(state.obstacles) > 8:
        del state.obstacles[next(iter(state.obstacles))]


def _obstacle_decision(messages, obstacles):
    if not obstacles or not messages:
        return None
    last = messages[-1]
    reason = obstacles.get(last.tool_call_id)
    if reason is None or last.role != "tool":
        return None
    if reason == "limit":
        return "The tool budget is exhausted. Answer from confirmed results and explain any remaining work.", True
    # Require the same operation and arguments in separate decisions. A
    # correction, different target, parallel batch or user request breaks it.
    seen = set()
    stop = len(messages)
    while stop >= 2 and len(seen) < 3:
        assistant, result = messages[stop - 2:stop]
        calls = assistant.tool_calls or []
        if (assistant.role != "assistant" or len(calls) != 1 or result.role != "tool"
                or result.tool_call_id in seen or calls[0].get("id") != result.tool_call_id
                or obstacles.get(result.tool_call_id) != reason
                or result.tool_name != last.tool_name or result.tool_args != last.tool_args):
            break
        seen.add(result.tool_call_id)
        stop -= 2
    if len(seen) == 3:
        return ("The same tool request made no progress three times. Answer now with verified facts, "
                "identify the blocker and never claim an unconfirmed action succeeded."), True
    if len(seen) == 2:
        return ("Do not repeat this unchanged request. Check the schema, target and current state. "
                "Use another authorized observation if needed, or explain what remains unverified."), False
    return None


async def decision_after_reads(request, *, schema_transport=False):
    state = _active.get()
    if not state or not request.get("tools") or request.get("tool_choice") not in (None, "auto"):
        return request, False
    from .dream_evidence import is_document_dream
    runtime, context, _ = state.identity
    if is_document_dream(context):
        from .memory.vault.document_jobs import ground_maintenance_decision
        request = await ground_maintenance_decision(runtime, context, request)
    if request.get("tool_choice") not in (None, "auto"):
        return request, False
    obstacle = _obstacle_decision(request.get("messages"), state.obstacles)
    if obstacle:
        return _guided_decision(request, schema_transport, *obstacle)
    if len(state.calls) < 2:
        return request, False
    messages = request["messages"]
    index = len(messages)
    latest = None
    count = 0
    used = set()
    # Only inspect an uninterrupted trailing sequence of three single-tool
    # decisions. A user message, parallel batch, other tool or error ends it.
    while index >= 2 and count < 3:
        assistant, result = messages[index - 2:index]
        calls = assistant.tool_calls or []
        if (assistant.role != "assistant" or len(calls) != 1 or result.role != "tool"
                or result.tool_call_error or not result.tool_call_id
                or calls[0].get("id") != result.tool_call_id or result.tool_call_id in used):
            break
        entry = state.calls.get(result.tool_call_id)
        if entry is None:
            break
        # A code execution or composite workflow can read a note while also
        # doing other work under the same provider call ID.
        function = calls[0].get("function") or {}
        if function.get("name") not in (entry.tool_name, "tool_search_call_tool", "tool_search_call_named_tool"):
            break
        if latest is None:
            latest = entry
        elif entry.tool_ref != latest.tool_ref or entry.read.signature != latest.read.signature:
            break
        used.add(result.tool_call_id)
        count += 1
        index -= 2
    if count < 2:
        return request, False
    await latest.authorize()
    if not await latest.read.is_current():
        return request, False
    final = count == 3
    if final:
        from .runtime import guard_current_publication
        guard_current_publication(latest.authorize)
    return _guided_decision(request, schema_transport, _FINISH if final else _NUDGE, final)


def _guided_decision(request, schema_transport, guidance, final):
    updated = list(request["messages"])
    if updated and updated[0].role == "system" and isinstance(updated[0].content, str):
        updated[0] = updated[0].model_copy(update={"content": updated[0].content + "\n\n" + guidance})
    else:
        from .models.providers.message import Message
        updated.insert(0, Message(role="system", content=guidance, temporary=True))
    options = {**request, "messages": updated}
    if final:
        # The schema adapter uses its usual validated reply-only envelope.
        # A native provider receives no function definitions on this pass.
        options.update(tool_choice="none" if schema_transport else None,
                       tools=request["tools"] if schema_transport else [])
    return options, final


def require_final_text(response, final):
    if final and response.tool_calls:
        from .core.runtime_errors import ModelProviderError
        raise ModelProviderError(message="The model selected a tool on a final answer pass", status_code=422)
