"""Unified model dispatcher — entry resolution + Team-as-router.

This module is the single top-level model layer wired into the Agent.
It owns two complementary responsibilities, colocated for clarity:

- :class:`ModelDispatcher` — picks the entry runtime_id for each
  session (pin → default-leader flag → first-enabled) and routes the
  turn through the matching :class:`TeamRouterProvider`. Also drives
  lifecycle (cleanup_idle, shutdown, close/forget_session) and budget
  telemetry.

- :class:`TeamRouterProvider` — for one entry runtime_id, builds a
  runtime ``Team(mode=coordinate)`` per session whose leader is that entry
  model and whose members are every OTHER enabled LLM model in the
  catalog. The runtime's TeamMode.coordinate
  lets the leader fire MULTIPLE ``delegate_task_to_member`` tool calls
  per turn — the runtime gathers them with ``asyncio.gather``, so
  independent sub-tasks run in parallel. The leader then synthesizes
  the member outputs into the final user-facing reply.

History is unified in the runtime's sessions SqliteDb, so there's no
need to lock a session to one framework once it's been served.

``SmartRouter`` was this class's pre-v0.14 name, kept as a transitional
alias after ``e8f5d68``. The alias is gone: its callers are cleaned up
and §10 makes the dispatcher internal, so there is no compatibility
surface to hold it open. Note the rename outlived the *behaviour* it
described — the per-turn classifier LLM call it named was retired in
the same commit, so a "SmartRouter" sighting in prose is usually
describing something that no longer happens.
"""

from __future__ import annotations

import asyncio
import json
from . import account_routes
from openagent_core.configuration import runtime_environment
import logging
import os
import re
from collections import Counter, OrderedDict
from contextlib import aclosing, asynccontextmanager
from dataclasses import dataclass
from time import monotonic
from typing import Any, AsyncIterator, Awaitable, Callable, Iterator

from openagent_core.core import tool_trace, vault_recall
from openagent_core.core.budget_guard import BudgetGuard
from openagent_core.core.logging import elog
from openagent_core.models import stream_usage
from openagent_core.models.base import BaseModel, ModelResponse
from openagent_core.models.chat_options import ChatOptions, include_discovered_model, resolve_row, split_reference
from openagent_core.models.final_answer import completed_final_answer, is_parent_run_event
from openagent_core.models.budget import BudgetTracker
from openagent_core.models.local_fallback import LocalFallbackPolicy
from openagent_core.models.catalog import (
    CatalogModel,
    FRAMEWORK_API_BASED,
    FULL_SESSION_HISTORY_RUNS,
    RUNTIME_SESSION_USER_ID,
    framework_of,
    iter_configured_models,
)
from openagent_core.models.runtime import wire_model_runtime
from openagent_core.models.media_capabilities import (
    MediaCapabilityError,
    input_modalities_for,
    select_media_model,
)
from openagent_core.models.video_frames import FfmpegVideoFrameExtractor

logger = logging.getLogger(__name__)


# ════════════════════════════════════════════════════════════════════
#  Module-level helpers (shared by TeamRouterProvider + fallback)
# ════════════════════════════════════════════════════════════════════


def _last_user_prompt(messages: list[dict[str, Any]] | None) -> str:
    """Render the latest user turn as a plain string for ``arun``.

    The runtime owns persisted history, so we only push the LATEST user
    message; earlier turns are replayed from the sessions store. Content
    blocks (text, image_url) are flattened to their text portions — image
    parts are dropped because ``arun``'s prompt arg accepts only text.
    """
    for msg in reversed(messages or []):
        if msg.get("role") != "user":
            continue
        content = msg.get("content")
        if isinstance(content, str):
            return content
        if isinstance(content, list):
            parts: list[str] = []
            for part in content:
                if isinstance(part, str):
                    parts.append(part)
                elif isinstance(part, dict) and part.get("type") == "text":
                    text = part.get("text")
                    if isinstance(text, str):
                        parts.append(text)
            return " ".join(p for p in parts if p)
        return str(content) if content is not None else ""
    return ""


def _runtime_db_path(db: Any) -> str | None:
    """Resolve OpenAgent's SQLite path so the runtime's ``SqliteDb`` lands on
    the same file (the sessions table is shared)."""
    if db is None:
        return None
    path = getattr(db, "db_path", None)
    return str(path) if path else None


async def _forget_persisted_runtime_session(db_path: str, session_id: str) -> None:
    def delete() -> None:
        from openagent_core.memory.store.sqlite import SqliteDb

        runtime_db = SqliteDb(db_file=db_path)
        try:
            runtime_db.delete_session(session_id=session_id)
        finally:
            runtime_db.close()

    # Another connection's commit can require this same event loop. A
    # synchronous busy wait here prevents that writer from releasing its
    # lock and freezes every channel for the complete SQLite timeout.
    # Storage failure must propagate: a reset is not best-effort cleanup.
    await asyncio.to_thread(delete)

_SESSION_ID_TAG_RE = re.compile(
    r"\n*<session-id>[^<]*</session-id>\s*$"
)


def _system_cache_key(system: str | None) -> str:
    """Stable cache key for a system prompt that ignores the per-session
    ``<session-id>`` tag the orchestrator appends.

    The adjacent ``<execution-host>`` tail is deliberately retained: Team
    instructions are baked into the cached runtime, so sharing a Team built
    for device A with a later turn from device B would expose A's local-tool
    routing instructions on the wrong machine.

    Without this, every session generates a unique system prompt string
    — so any cache keyed on the raw system text misses on every session
    AND grows unbounded with session count.
    """
    if not system:
        return ""
    return _SESSION_ID_TAG_RE.sub("", system).strip()


def _compose_member_system(system: str | None, role_blurb: str) -> str | None:
    """Compose the per-member system prompt: framework prompt + persona
    on top, a short ``Role`` block on the bottom that pins the
    specialist to its area.

    Mirrors the pattern at ``native_provider.py``'s internal Team (see
    ``_ensure_team``) so both Team paths follow the same shape. Returns
    ``None`` when no framework prompt is supplied — the single-model
    classifier-only generate path can call into the dispatcher with
    ``system=None`` and we mustn't synthesise a prompt out of thin air
    in that case.
    """
    base = (system or "").strip()
    if not base:
        return None
    role = (role_blurb or "").strip()
    if not role:
        return base
    return (
        f"{base}\n\n── Role ──\n"
        f"You are this team's {role} specialist. Prefer tasks that fit "
        f"that role; defer to the team leader when the request is "
        f"outside your area."
    )


def _mark_no_capacity(reason: str) -> None:
    """Segna il turno come FALLITO quando il router non ha nessun modello.

    Il 24-ago-2026 questo ramo ha risposto "No model is currently enabled." per
    17 minuti su ogni turno di supporto, e ogni delivery e' stata chiusa
    `success`: terminale, mai ritentata, messaggio del cliente perso. Il fix di
    quel giorno copriva solo le morti che ALZANO, e questa non alza: restituisce
    una frase. Qui non si cambia il flusso — restituire la frase resta il
    comportamento — si scrive solo il marcatore che ``run_child_session`` legge,
    cosi' la delivery diventa `failed` ritentabile e torna in coda quando il
    catalogo c'e' di nuovo. Import locale: ``openagent_core.core.agent`` sta piu' in alto
    nella catena di import.
    """
    try:
        from openagent_core.core.agent import mark_run_failure

        mark_run_failure(f"router: {reason or 'no_enabled_model'}")
    except Exception:  # noqa: BLE001 - la telemetria non deve mai rompere il turno
        pass


def _build_role_blurb(entry: CatalogModel) -> str:
    """Compose the natural-language description the team leader uses
    to route a turn to a specialist member.

    Prefers ``tier_hint`` (e.g. "best for coding"); falls back to a
    generic "specialist using <model>" line so a row with no hint still
    parses.
    """
    hint = (entry.tier_hint or "").strip()
    return hint or f"specialist using {entry.model_id}"


def _team_member_sessions_enabled() -> bool:
    """Whether a coordinate-team member delegation runs as its own durable
    child session (navigable card) rather than nested in the team session.
    Default ON (the chosen design); set
    ``OPENAGENT_TEAM_MEMBER_SESSIONS=0`` to revert to the legacy nested
    ``member_responses`` behavior."""
    return runtime_environment().get("OPENAGENT_TEAM_MEMBER_SESSIONS", "1").strip() not in ("0", "false", "no")


def _member_identifier(runtime_id: str) -> str:
    """Build a url-safe runtime member identifier from a runtime_id.

    The runtime's ``get_member_id`` runs the agent's ``name`` (when no explicit
    id is set) through ``url_safe_string`` — which strips colons. Feeding
    it a colon-laden ``specialist:anthropic:claude-opus-4.7``
    collapses the id to ``specialistanthropicclaude-opus-4.7``
    while the system message still surfaces the original name, so the
    leader LLM sees two divergent identifiers for the same member and
    hallucinates placeholder ids when delegating.

    Dashes pass through ``url_safe_string`` unchanged, so a colon-to-dash
    swap yields an id that matches the name byte-for-byte.
    """
    return runtime_id.replace(":", "-")


def _extract_delegated_member_id(tool_call: Any) -> str | None:
    """If a ``delegate_task_to_member`` tool call carries a ``member_id``
    argument, return it. Used by both the collect and stream paths to
    surface the delegated specialist as the chat UI's model badge —
    otherwise the badge stays on the team leader even when the actual
    response came from a specialist.
    """
    name = getattr(tool_call, "tool_name", None)
    if name != "delegate_task_to_member":
        return None
    args = getattr(tool_call, "tool_args", None)
    if isinstance(args, dict):
        member_id = args.get("member_id")
        if isinstance(member_id, str) and member_id:
            return member_id
    return None


def _run_metrics_cache_read(metrics: Any) -> int:
    """Server-side prefix-cache reads for a whole run, robust to the runtime.

    The top-level ``RunMetrics.cache_read_tokens`` is populated by
    ``accumulate_model_metrics`` — but a scrubbed/rebuilt ``run_output.metrics``
    can carry the aggregated ``input_tokens`` while dropping the top-level
    cache-read counter (observed on the Team path). The per-model ``details``
    breakdown keeps a ``ModelMetrics`` per (provider, id) that DOES carry
    ``cache_read_tokens``, so we prefer the top-level value and fall back to
    summing ``details`` — never under-count the discount that keeps the budget
    ledger honest. Returns 0 when nothing is available (a non-caching model).
    """
    if metrics is None:
        return 0
    top = int(getattr(metrics, "cache_read_tokens", 0) or 0)
    if top > 0:
        return top
    total = 0
    try:
        for entries in (getattr(metrics, "details", None) or {}).values():
            for mm in entries or []:
                total += int(getattr(mm, "cache_read_tokens", 0) or 0)
    except Exception:  # noqa: BLE001 — accounting must never break a turn
        return top
    return total


def _messages_cache_read(run_output: Any) -> int:
    """Sum server-side cache-read tokens off a run's assistant messages.

    The per-message ``MessageMetrics`` reliably carry ``cache_read_tokens``
    (``_get_metrics`` sets them), and unlike the top-level ``run_output.metrics``
    the message list survives intact — so this is the in-context capture the
    ContextVar sink couldn't do (the runtime runs model calls off-thread). Walks
    ``run_output.messages``; returns 0 when absent or unreadable.
    """
    total = 0
    try:
        for m in getattr(run_output, "messages", None) or []:
            mm = getattr(m, "metrics", None)
            total += int(getattr(mm, "cache_read_tokens", 0) or 0)
    except Exception:  # noqa: BLE001 — accounting must never break a turn
        return 0
    return total


async def _arun_runtime_collect(
    runtime: Any,
    *,
    prompt: str,
    session_id: str,
    user_id: str,
    error_event: str,
    entry_runtime_id: str,
    on_delegate: Callable[[str], None] | None = None,
    files: list[Any] | None = None,
    images: list[Any] | None = None,
    audio: list[Any] | None = None,
    videos: list[Any] | None = None,
) -> ModelResponse:
    """Drive a runtime ``Team`` / ``Agent``-shaped runtime in non-stream
    mode and translate the resulting ``RunOutput`` into the
    ``ModelResponse`` shape the surrounding pipeline expects.

    Used by ``TeamRouterProvider.generate`` (the Team path) — it calls
    ``runtime.arun(prompt, stream=False)`` and funnels the same five
    fields (content, tool names, input/output tokens, model) into
    ``ModelResponse``.

    Media kwargs (``files``/``images``/``audio``/``videos``) are
    forwarded to ``runtime.arun(..., files=..., images=..., ...)``.
    The runtime propagates the same media to members during
    ``delegate_task_to_member`` — see ``_runner/team/_default_tools.py:713``.
    Splitting by type matches AgentOS's ``process_image/audio/video/document``
    convention.
    """
    arun_kwargs: dict[str, Any] = {
        "session_id": session_id, "user_id": user_id, "stream": False,
    }
    from openagent_core.runtime import current_execution_context, current_run_id
    execution = current_execution_context()
    if execution is not None and execution.session_id == session_id:
        arun_kwargs["run_id"] = current_run_id()
    if files:
        arun_kwargs["files"] = files
    if images:
        arun_kwargs["images"] = images
    if audio:
        arun_kwargs["audio"] = audio
    if videos:
        arun_kwargs["videos"] = videos
    from openagent_core.core.metrics import (
        open_turn_cache_read, close_turn_cache_read, read_turn_cache_read,
    )
    _cr_token = open_turn_cache_read()
    try:
        run_output = await runtime.arun(prompt, **arun_kwargs)
    except Exception as e:  # noqa: BLE001
        elog(error_event, session_id=session_id, error=str(e))
        raise
    finally:
        turn_cache_read = read_turn_cache_read()
        close_turn_cache_read(_cr_token)
    status = getattr(run_output,"status",None)
    status = str(getattr(status,"value",status) or '').upper()
    if status in {'ERROR','FAILED'}:
        from openagent_core.core.public_errors import run_error_from_runtime
        raise run_error_from_runtime(
            getattr(run_output, 'content', None), getattr(run_output, 'error_type', None),
        )
    if status in {'CANCELLED','CANCELED'}:
        raise asyncio.CancelledError(str(getattr(run_output,'content',None) or 'Runtime run was cancelled.'))
    content = str(getattr(run_output, "content", "") or "")
    # Team/Agent runtimes keep tool-produced media typed on RunOutput. Carry
    # it through the same internal boundary NativeProvider uses; StreamSession
    # consumes these markers into CAS-backed structured AttachmentRefs.
    from openagent_core.models.native_provider import _output_media_markers

    output_markers = _output_media_markers(run_output)
    if output_markers:
        content = f"{content.rstrip()}{''.join(output_markers)}"
    tools_used: list[str] = []
    for tc in getattr(run_output, "tools", None) or []:
        name = getattr(tc, "tool_name", None)
        if name:
            tools_used.append(str(name))
        tool_trace.record_execution(tc)
        if on_delegate is not None:
            member_id = _extract_delegated_member_id(tc)
            if member_id:
                on_delegate(member_id)
    metrics = getattr(run_output, "metrics", None)
    input_tokens = int(getattr(metrics, "input_tokens", 0) or 0) if metrics else 0
    output_tokens = int(getattr(metrics, "output_tokens", 0) or 0) if metrics else 0
    # Server-side cache-read, best-effort from whatever the runtime surfaces:
    # the per-turn sink, the top-level/details run metrics, or the messages.
    # Clamp to the prompt so a mismatch never bills a negative miss. When none
    # of them carry it (the Team non-stream path drops cache_read from
    # run_output — see docs/known-issues), this is 0 and cost stays flat, i.e.
    # CONSERVATIVE: the budget over-counts, never under-counts. See the
    # cache-aware pricing in compute_cost.
    cache_read_tokens = min(
        max(turn_cache_read, _run_metrics_cache_read(metrics),
            _messages_cache_read(run_output)), input_tokens,
    )
    return ModelResponse(
        content=content,
        tool_names_called=tools_used,
        input_tokens=input_tokens,
        output_tokens=output_tokens,
        cache_read_tokens=cache_read_tokens,
        model=entry_runtime_id,
        final_answer=completed_final_answer(run_output),
    )


async def _arun_runtime_stream(
    runtime: Any,
    *,
    prompt: str,
    session_id: str,
    user_id: str,
    on_status: Callable[[str], Awaitable[None]] | None,
    error_event: str,
    on_delegate: Callable[[str], None] | None = None,
    on_run_id: Callable[[str], None] | None = None,
    files: list[Any] | None = None,
    images: list[Any] | None = None,
    audio: list[Any] | None = None,
    videos: list[Any] | None = None,
    on_final_answer: Callable[[dict[str, str] | None], Awaitable[None]] | None = None,
) -> AsyncIterator[str]:
    """Drive a runtime ``Team`` / ``Agent``-shaped runtime in stream mode
    and yield string deltas, optionally surfacing tool-call status
    pings via ``on_status``.

    Used by ``TeamRouterProvider.stream`` — it calls
    ``runtime.arun(prompt, stream=True)``.

    Critical: the runtime publishes ``RunContentEvent`` / ``ToolCallStartedEvent``
    under TWO distinct modules — one for plain ``Agent`` runs and one for
    ``Team(mode=route)`` runs. They are NOT the same class, so isinstance
    against just one of them swallows the other side's deltas and triggers
    the ``run_stream`` "no_deltas_yielded" fallback to ``generate()``, which
    then runs the whole turn AGAIN and persists a duplicate row to the
    sessions table. Union both modules below so Team deltas actually
    reach the WS pipe.

    ``IntermediateRunContentEvent`` (team-only) carries deltas from a
    delegated member back to the team leader — also string content,
    also worth surfacing to the user.

    Tool-call frames are emitted as **structured JSON status** (the
    same envelope ``NativeProvider._emit_agno_tool_status`` uses for
    single-agent runs and the rehydration endpoint reconstructs from
    stored ``runs[].tools``). Without this, team-mode turns sent the
    legacy ``"⚙ <name>"`` plain text and the universal app rendered
    them as text-only tool messages while rehydrated sessions for the
    SAME turn produced structured tool chips — the asymmetry users
    reported as "team-member usages sometimes shown as tool components,
    sometimes as text response".
    """
    from openagent_core.core._run_state.agent import (
        RunCancelledEvent as _AgentRunCancelledEvent,
        RunCompletedEvent as _AgentRunCompletedEvent,
        RunContentEvent as _AgentRunContentEvent,
        RunErrorEvent as _AgentRunErrorEvent,
        ToolCallCompletedEvent as _AgentToolCallCompletedEvent,
        ToolCallErrorEvent as _AgentToolCallErrorEvent,
        ToolCallStartedEvent as _AgentToolCallStartedEvent,
    )
    from openagent_core.core._run_state.team import (
        IntermediateRunContentEvent as _TeamIntermediateRunContentEvent,
        RunCancelledEvent as _TeamRunCancelledEvent,
        RunCompletedEvent as _TeamRunCompletedEvent,
        RunContentEvent as _TeamRunContentEvent,
        RunErrorEvent as _TeamRunErrorEvent,
        ToolCallCompletedEvent as _TeamToolCallCompletedEvent,
        ToolCallErrorEvent as _TeamToolCallErrorEvent,
        ToolCallStartedEvent as _TeamToolCallStartedEvent,
    )
    from openagent_core.models import stream_usage
    from openagent_core.models._tool_status import emit_tool_status

    run_completed_event_types = (
        _AgentRunCompletedEvent,
        _TeamRunCompletedEvent,
    )
    run_error_event_types = (
        _AgentRunErrorEvent,
        _TeamRunErrorEvent,
    )
    run_cancelled_event_types = (
        _AgentRunCancelledEvent,
        _TeamRunCancelledEvent,
    )

    content_event_types = (
        _AgentRunContentEvent,
        _TeamRunContentEvent,
        _TeamIntermediateRunContentEvent,
    )
    tool_start_event_types = (
        _AgentToolCallStartedEvent,
        _TeamToolCallStartedEvent,
    )
    tool_complete_event_types = (
        _AgentToolCallCompletedEvent,
        _TeamToolCallCompletedEvent,
    )
    tool_error_event_types = (
        _AgentToolCallErrorEvent,
        _TeamToolCallErrorEvent,
    )
    from openagent_core.models.native_provider import (
        _output_media_failure,
        _output_media_markers,
        _save_agno_output_media,
    )

    async def _emit_status(
        tool: Any, *, error_text: str | None = None, phase: str | None = None,
    ) -> None:
        await emit_tool_status(on_status, tool, error_text=error_text, phase=phase)

    stream_iter = None
    try:
        # ``stream_events=True`` is REQUIRED to receive
        # ``ToolCallStartedEvent`` for the leader's ``delegate_task_to_member``
        # call — without it the runtime only yields ``RunContentEvent`` deltas
        # (the specialist's text) and ``on_delegate`` would never fire,
        # leaving the chat-UI badge pinned to the team leader even when
        # a specialist actually wrote the response.
        #
        # ``files`` is forwarded to ``runtime.arun(..., files=...)``. The
        # runtime propagates the same files to members during
        # ``delegate_task_to_member`` (see
        # ``_runner/team/_default_tools.py:713``).
        stream_kwargs: dict[str, Any] = {
            "session_id": session_id, "user_id": user_id, "stream": True,
            "stream_events": True,
        }
        from openagent_core.runtime import current_execution_context, current_run_id
        execution = current_execution_context()
        if execution is not None and execution.session_id == session_id:
            stream_kwargs["run_id"] = current_run_id()
        if files:
            stream_kwargs["files"] = files
        if images:
            stream_kwargs["images"] = images
        if audio:
            stream_kwargs["audio"] = audio
        if videos:
            stream_kwargs["videos"] = videos
        member_sessions_on = _team_member_sessions_enabled()
        yielded_content = False
        yielded_text = False
        emitted_media: set[tuple[str, str]] = set()
        completion_media: list[str] = []
        suppressed_content: list[str] = []
        # Final answer as reported by the run's own completion event. This is the
        # last-resort source of content: whatever happens to the per-delta events,
        # the completed run always carries the text it produced. See the net at the
        # bottom of this function for why that matters.
        completed_content: str | None = None
        completed_answer = None
        parent_run_id = stream_kwargs.get("run_id")
        # Runtime Agent/Team streams report provider failures as terminal
        # events and then end normally.  If those frames are ignored, the
        # caller sees an empty stream and Agent.run_stream's safety net runs
        # the whole prompt again through generate().  Besides duplicating
        # spend and side effects, a rate-limited scheduled task can then sit
        # in `running` until that second call eventually times out.  Preserve
        # the terminal outcome and raise it after the runtime generator has
        # drained so the ordinary run_stream error/cancellation path owns the
        # final state.
        terminal_error: Exception | None = None
        terminal_cancel_reason: str | None = None
        stream_iter = runtime.arun(prompt, **stream_kwargs)
        async for event in stream_iter:
            # Capture the agno run_id (first event wins) so a barge-in can
            # cooperatively cancel THIS run and let the runner persist it.
            if on_run_id is not None:
                rid = getattr(event, "run_id", None)
                if rid:
                    on_run_id(rid)
                    on_run_id = None
            # Token accounting. The streaming path used to record NOTHING, so a
            # streamed turn — which is every turn that matters — never reached
            # usage_log. Take the metrics off the PARENT run's completion event
            # only: a delegated member's run belongs to its own child session
            # and reports there. (src/models/stream_usage.py)
            parent_event = is_parent_run_event(event, runtime, session_id)
            if parent_event and parent_run_id is None:
                parent_run_id = getattr(event, "run_id", None)
            if isinstance(event, run_completed_event_types):
                ev_sid = getattr(event, "session_id", None)
                if ev_sid is None or ev_sid == session_id:
                    _ev_metrics = getattr(event, "metrics", None)
                    inp, out = stream_usage.metrics_to_tokens(_ev_metrics)
                    cr = stream_usage.metrics_to_cache_read(_ev_metrics)
                    stream_usage.record(
                        input_tokens=inp, output_tokens=out, cache_read_tokens=cr)
                    if parent_event and parent_run_id and getattr(event, "run_id", None) == parent_run_id:
                        completed_answer = getattr(event, "final_answer", None)
                    # Same parent-only guard, same event: keep the final text too.
                    _ev_content = getattr(event, "content", None)
                    if isinstance(_ev_content, str) and _ev_content.strip():
                        completed_content = _ev_content
            if isinstance(event, run_error_event_types):
                ev_sid = getattr(event, "session_id", None)
                if ev_sid is None or ev_sid == session_id:
                    content = getattr(event, "content", None)
                    error_type = getattr(event, "error_type", None)
                    from openagent_core.core.public_errors import run_error_from_runtime
                    terminal_error = run_error_from_runtime(content, error_type, getattr(event, "additional_data", None))
            elif isinstance(event, run_cancelled_event_types):
                ev_sid = getattr(event, "session_id", None)
                if ev_sid is None or ev_sid == session_id:
                    terminal_cancel_reason = str(
                        getattr(event, "reason", None) or "Runtime stream was cancelled"
                    )
            # Suppress a delegated member's OWN content + nested tool events
            # from the PARENT live stream when the member runs in its own child
            # session. That work belongs to the child session (navigable via the
            # delegation card) — streaming it into the parent floods the parent
            # transcript with the sub-agent's reasoning + tool calls (the
            # reported "mid messages"). A member event is identifiable by a
            # session_id that differs from this (parent) run; the team also
            # relays the member's text as ``IntermediateRunContentEvent``
            # (parent session_id) — drop that too. Legacy nested mode
            # (team-member-sessions off) keeps the old inline behavior so the
            # live view still matches its rehydration.
            if member_sessions_on:
                ev_sid = getattr(event, "session_id", None)
                is_member = (
                    isinstance(event, _TeamIntermediateRunContentEvent)
                    or (ev_sid is not None and session_id is not None and ev_sid != session_id)
                )
                if is_member:
                    # Stash the member's text — the silent-leader fallback below
                    # surfaces it ONLY if the leader emitted no synthesis of its
                    # own, so a delegate-and-stop turn still yields content
                    # rather than tripping run_stream's no-deltas fallback
                    # (which would re-run the turn and spawn a DUPLICATE child).
                    c = getattr(event, "content", None)
                    if c:
                        suppressed_content.append(c)
                    continue
            if isinstance(event, content_event_types):
                delta = event.content or ""
                if delta:
                    yielded_content = True
                    yielded_text = True
                    yield delta
                image = getattr(event, "image", None)
                if image is not None:
                    stable_id = (
                        getattr(image, "id", None)
                        or getattr(image, "filepath", None)
                        or getattr(image, "url", None)
                        or f"object:{id(image)}"
                    )
                    key = ("image", str(stable_id))
                    marker = None
                    if key not in emitted_media:
                        emitted_media.add(key)
                        marker = _save_agno_output_media(image, "image")
                        if marker is None:
                            marker = _output_media_failure("image")
                    if marker:
                        yielded_content = True
                        yield marker
            elif isinstance(event, tool_start_event_types):
                tool = getattr(event, "tool", None)
                if on_delegate is not None and tool is not None:
                    member_id = _extract_delegated_member_id(tool)
                    if member_id:
                        on_delegate(member_id)
                await _emit_status(tool, phase="started")
            elif isinstance(event, tool_complete_event_types):
                tool = getattr(event, "tool", None)
                # Recall is recorded by the authorized capability catalog;
                # a provider event alone proves neither provenance nor success.
                tool_trace.record_execution(tool)
                await _emit_status(tool)
                for marker in _output_media_markers(
                    event, emitted=emitted_media,
                ):
                    yielded_content = True
                    yield marker
            elif isinstance(event, tool_error_event_types):
                tool = getattr(event, "tool", None)
                err_text = getattr(event, "error", None)
                # A failed call has one terminal error event (not a preceding
                # fake completion), but it still belongs in the run's compact
                # execution trace. Vault recall intentionally remains
                # success-only in the completed branch above.
                tool_trace.record_execution(tool)
                await _emit_status(tool, error_text=err_text)
            elif isinstance(event, run_completed_event_types):
                # Reconcile media on the parent completion frame in case a
                # runtime omitted the intermediate tool-completed event.
                completion_media.extend(_output_media_markers(
                    event, emitted=emitted_media,
                ))

        if terminal_cancel_reason is not None:
            raise asyncio.CancelledError(terminal_cancel_reason)
        if terminal_error is not None:
            raise terminal_error

        # Silent-leader safety net: a turn that delegated but whose leader
        # emitted NO synthesis of its own would otherwise yield zero content
        # (member text suppressed above) → run_stream's no-deltas fallback
        # re-runs the whole turn via generate(), spawning a DUPLICATE child
        # session. Surface the member's text in that (rare) case so the turn
        # has content. The normal case (leader synthesises) never hits this.
        if member_sessions_on and not yielded_text and suppressed_content:
            yield "".join(suppressed_content)
            yielded_content = True
            yielded_text = True

        # Completed-run safety net: the LAST line of defence before
        # ``run_stream``'s ``no_deltas_yielded`` fallback, which re-runs the
        # entire turn through ``generate()`` — a second full model call, paid at
        # full price, for an answer the runtime had already produced.
        #
        # Why this net and not another isinstance union: the two nets above each
        # cure ONE way of losing the deltas (a content event class that isn't in
        # ``content_event_types``; a leader that delegates and stays silent). Every
        # such fix is a guess about which frame went missing, and the guess has been
        # wrong before — the module split documented at the top of this function was
        # exactly that. The completion event sidesteps the question: whatever
        # happened to the per-delta frames, a run that finished carries its own final
        # text, and both classes are already matched here for token accounting.
        #
        # Measured on production 2026-08-09: the fallback fired on 16% of example-product-a runs
        # and 25% of example-product-b's, single reason ``no_deltas_yielded``, on turns whose
        # leader ran 8 tools and emitted no prose. At ~315k cumulative tokens per run
        # against a weekly quota already ~30% short, those are the most expensive
        # duplicate calls in the system.
        if not yielded_text and completed_content:
            elog(
                "team_stream.completed_content_recovered",
                session_id=session_id,
                chars=len(completed_content),
            )
            yield completed_content
            yielded_content = True
            yielded_text = True

        # A completion-only artifact belongs after the recovered final text.
        # Tool-completed artifacts were already emitted at their true stream
        # position and are removed from this list by stable-id deduplication.
        for marker in completion_media:
            yielded_content = True
            yield marker
    except Exception as e:  # noqa: BLE001
        elog(error_event, session_id=session_id, error=str(e))
        raise
    finally:
        # aclose() the underlying async generator so a mid-stream
        # consumer cancellation (WS close, downstream raise) doesn't
        # leak the cursor / leader SqliteDb transaction that holds
        # writer locks open.
        if stream_iter is not None:
            aclose = getattr(stream_iter, "aclose", None)
            if aclose is not None:
                try:
                    await aclose()
                except Exception:  # noqa: BLE001
                    pass
    if on_final_answer is not None:
        await on_final_answer(completed_answer)


# ════════════════════════════════════════════════════════════════════
#  TeamRouterProvider — per-entry-model Team builder
# ════════════════════════════════════════════════════════════════════


from openagent_core.models.resource_lifecycle import ProviderResources, _provider_call


# Each entry can own a runner, database pool and SDK clients. The inner
# NativeProvider cache limit does not bound the number of providers here.
_MAX_IDLE_SESSIONS = 32
_IDLE_SESSION_SECONDS = 300


class _SessionWindow:
    """Only completed calls enter the eviction order, including streamed calls."""

    def __init__(self):
        self.active: Counter[str] = Counter()
        self.idle: OrderedDict[str, float] = OrderedDict()

    def begin(self, sid: str) -> None:
        self.idle.pop(sid, None)
        self.active[sid] += 1

    def finish(self, sid: str) -> str | None:
        self.active[sid] -= 1
        if self.active[sid]:
            return None
        del self.active[sid]
        self.idle[sid] = monotonic()
        if len(self.idle) > _MAX_IDLE_SESSIONS:
            return self.idle.popitem(last=False)[0]
        return None

    def expired(self) -> Iterator[str]:
        cutoff = monotonic() - _IDLE_SESSION_SECONDS
        for sid in tuple(self.idle):
            # A turn can start or finish while the preceding close awaits.
            last = self.idle.get(sid)
            if last is not None and last <= cutoff:
                yield sid


class TeamRouterProvider(ProviderResources, BaseModel):
    """BaseModel facade over a runtime ``Team(mode=coordinate)`` per session.

    Construction is lazy: the first ``generate`` / ``stream`` for a
    session builds the team. Subsequent turns reuse the cached team.
    Changing ``providers_config`` (hot reload) invalidates the cache so
    the next turn picks up new members / role blurbs.

    The team includes:

    - **Leader**: the entry model for the session. ``team.model`` (the
      routing classifier) is the leader's own model.
    - **Members**: every OTHER enabled LLM model in the DB. Each member
      is a runtime ``Agent`` (api-based via ``NativeProvider``) whose
      ``role`` comes from the DB row's ``tier_hint``.

    When there's no other enabled LLM model (single-model deployment),
    the team is skipped and the leader runs as a single agent.
    """

    history_mode = "platform"

    def __init__(
        self,
        entry_runtime_id: str,
        providers_config: Any = None,
        *,
        history_runs: int = FULL_SESSION_HISTORY_RUNS,
        budget: Any = None,
        budget_guard: Any = None,
        local_fallback: LocalFallbackPolicy | None = None,
        video_frame_extractor: FfmpegVideoFrameExtractor | None = None,
        chat_options: ChatOptions | None = None,
        discovered_model: dict[str, Any] | None = None,
        exact_entry: bool = False,
    ):
        self._initialize_resources()
        self._sessions = _SessionWindow()
        self._entry_runtime_id = entry_runtime_id
        self._exact_entry = exact_entry
        self._chat_options = chat_options
        self._discovered_model = discovered_model
        self._providers_config = include_discovered_model(providers_config or [], discovered_model)
        self._db: Any = None
        self._mcp_pool: Any = None
        self._fallback_config: Any = None
        self._history_runs = history_runs
        # The dispatcher's BudgetGuard, shared so ``record_cost`` can nudge a
        # refresh the moment new spend lands — the over-cap scope drops out of
        # routing on the next turn, not one TTL later. None on a model-pinned
        # run built via ``build_override_model`` (no dispatcher), which is fine:
        # the guard still refreshes on its TTL from the live dispatcher.
        self._budget_guard = budget_guard
        self._local_fallback = local_fallback or LocalFallbackPolicy()
        self._video_frame_extractor = video_frame_extractor
        # Cost telemetry lives HERE, not in ModelDispatcher, because not every
        # run goes through the dispatcher: a model-PINNED run (an Events
        # delivery, a scheduled task with a `model`, a workflow ai-prompt
        # override) is handed this provider directly by
        # ``ModelDispatcher.build_override_model`` and never touches the
        # dispatcher's generate/stream. That is why usage_log held zero rows
        # for the entire external service webhook lane while it burned 412M input tokens.
        self._budget = budget
        self._session_runtime: dict[str, Any] = {}  # session_id → Team or fallback
        # A refreshed system prompt can rebuild the team between two turns.
        self._session_member_refusals: dict[str, dict[str, tuple[str, float]]] = {}
        # session_id → stable hash of the system prompt the cached runtime
        # was built with; used to invalidate when the system prompt
        # changes (e.g. a workflow ai-prompt block with different system).
        self._session_system_key: dict[str, str] = {}
        # Native media requirements are part of a Team's shape: an image turn
        # must never delegate to a text-only member. Changing modalities for a
        # session rebuilds the runtime (history remains durable in SQLite).
        self._session_media_key: dict[str, frozenset[str]] = {}
        # Actual leader selected for the cached runtime. It can differ from
        # ``_entry_runtime_id`` for one media turn when a model-pinned
        # workflow/event needs a configured multimodal fallback.
        self._session_runtime_entry: dict[str, str] = {}
        self._session_handles: dict[str, str] = {}
        # session_id → {member_id (dash form) → runtime_id (canonical
        # colon form)}. Populated at team build time so the per-turn
        # ``delegate_task_to_member`` tool call can be translated back to
        # a runtime_id for the UI badge.
        self._session_member_map: dict[str, dict[str, str]] = {}
        # session_id → runtime_id that handled the most recent turn.
        # Empty until the first delegation fires; ``effective_model_id``
        # prefers this over the entry pick so the chat badge shows the
        # specialist that actually wrote the response, not the leader.
        self._last_delegation_by_session: dict[str, str] = {}
        self._account_models_by_session: dict[str, dict[str, str]] = {}
        # In-flight agno run_id per session is tracked by ``BaseModel`` (see
        # ``_track_run_id`` / ``_coop_cancel``); the TEAM path captures it via
        # the ``on_run_id`` callback wired into ``_arun_runtime_stream``.

    @property
    def model(self) -> str | None:
        return self._entry_runtime_id

    def effective_model_id(self, session_id: str | None = None) -> str | None:
        """Return the specialist/fallback that actually handled the turn."""
        sid = session_id or "default"
        selected = (self._last_delegation_by_session.get(sid)
                    or self._session_runtime_entry.get(sid) or self._entry_runtime_id)
        return account_routes.effective_model(selected, self._account_models_by_session.get(sid))

    # ── wiring ────────────────────────────────────────────────────────

    def set_db(self, db: Any) -> None:
        if db is self._db:
            return
        self._db = db
        self._invalidate_session_cache()

    def set_mcp_pool(self, pool: Any) -> None:
        if pool is self._mcp_pool:
            return
        self._mcp_pool = pool
        self._invalidate_session_cache()

    def set_fallback_config(self, fallback_config: Any) -> None:
        if fallback_config is self._fallback_config:
            return
        self._fallback_config = fallback_config
        self._invalidate_session_cache()

    def set_session_handle(self, session_id: str, handle: str | None) -> None:
        # NOTE: the runtime ``sessions``-row owner is the single stable
        # ``RUNTIME_SESSION_USER_ID`` sentinel (see ``generate``/``stream``),
        # NOT this handle. Binding it here used to drive that column, which
        # made the owner flip mid-session (the gateway wrote the handle, the
        # runtime fell back to "openagent" before this propagated) and the
        # agent forgot the conversation. The map is retained for callers
        # that want the authenticated handle for other purposes; it no
        # longer gates history read/write.
        if not session_id:
            return
        if handle and handle.strip():
            # A host can supply a handle before a turn reaches this router.
            self._session_handles.pop(session_id, None)
            self._session_handles[session_id] = handle.strip()
            if len(self._session_handles) > _MAX_IDLE_SESSIONS:
                # Active handles are outside the budget. In particular, the new
                # caller may be the only idle entry before its stream starts.
                idle = [sid for sid in self._session_handles if sid not in self._sessions.active]
                for sid in idle[:-_MAX_IDLE_SESSIONS]:
                    self._session_handles.pop(sid)
        else:
            self._session_handles.pop(session_id, None)

    def rebuild_routing(self, providers_config: Any = None) -> None:
        """Drop cached teams so the next turn picks up the fresh catalog."""
        if providers_config is not None and providers_config is self._providers_config:
            return
        if providers_config is not None:
            self._providers_config = include_discovered_model(providers_config, self._discovered_model)
        self._invalidate_session_cache()

    def _invalidate_session_cache(self) -> None:
        """Clear all per-session caches so the next turn rebuilds from
        the current db / pool / providers_config.
        """
        self._retired_runtimes.extend(self._session_runtime.values())
        self._session_runtime.clear()
        self._session_member_refusals.clear()
        self._sessions.idle.clear()
        self._session_system_key.clear()
        self._session_media_key.clear()
        self._session_runtime_entry.clear()
        self._session_member_map.clear()
        self._last_delegation_by_session.clear()
        self._account_models_by_session.clear()
        self._run_ids.clear()

    # ── catalog → runtime objects ─────────────────────────────────────

    def _enabled_llm_models(
        self, required_modalities: frozenset[str] = frozenset(),
    ) -> list[CatalogModel]:
        """Return every enabled api-based LLM model.

        Each joins the Team as a runtime ``Agent`` (via ``NativeProvider``)
        so it passes the runtime's ``isinstance(member, Agent)`` check and
        can serve as a Team member or leader.
        """
        out: list[CatalogModel] = []
        for entry in iter_configured_models(self._providers_config):
            if entry.disabled:
                continue
            if framework_of(entry.runtime_id) != FRAMEWORK_API_BASED:
                continue
            if required_modalities.issubset(input_modalities_for(entry)):
                out.append(entry)
        return self._local_fallback.filter_catalog(
            out, explicit_runtime_id=self._entry_runtime_id,
        )

    def _build_api_agent_for(
        self,
        entry: CatalogModel,
        *,
        name: str,
        role: str | None,
        system: str | None = None,
        db: Any = None,
    ) -> Any:
        """Construct a single api-based runtime ``Agent`` for ``entry``.

        Uses the existing ``NativeProvider`` machinery to resolve model
        class + API key + base URL from the providers_config, then
        builds an ``Agent`` configured for membership in a Team — with
        the tool-search toolkit attached so members can actually invoke
        MCP tools after the leader delegates to them.

        ``system`` is the OpenAgent framework prompt + user persona
        prompt (composed upstream by ``Agent._combined_system_prompt``).
        Vision §15 requires that this prompt be injected into every
        agent the user can reach — leader and every team member alike —
        so when the Team coordinator delegates to a member, the member
        still runs with the full OpenAgent identity (vault, MCPs,
        framework guidelines) and the user's persona.
        """
        from openagent_core.models.native_provider import NativeProvider

        provider = NativeProvider(
            model=entry.runtime_id,
            providers_config=self._providers_config,
            db_path=_runtime_db_path(self._db),
            budget_guard=self._budget_guard,
        )
        provider.set_fallback_config(self._fallback_config)
        member_toolkits: list[Any] = []
        if self._mcp_pool is not None:
            member_toolkits = list(self._mcp_pool.runtime_toolkits_tool_search_only())
            provider.set_mcp_toolkits(member_toolkits)
        runtime_model = provider.build_runtime_model()
        from openagent_core.core._runner.agent import Agent as RuntimeAgent

        return RuntimeAgent(
            name=name,
            model=runtime_model,
            tools=member_toolkits or None,
            role=role,
            system_message=system or None,
            fallback_config=self._fallback_config,
            markdown=False,
            # When a db is supplied (members in team-member-session mode), the
            # member persists its run to its OWN child session row — so a
            # delegation surfaces as a navigable child session + card. The
            # leader is built without a db (its turn persists via the Team's
            # own db on the parent session). ``add_history_to_context`` stays
            # False so a fresh per-delegation child id never loads stale state.
            db=db,
        )

    def _build_agent_for(
        self,
        entry: CatalogModel,
        *,
        name: str,
        role: str | None,
        system: str | None = None,
        db: Any = None,
    ) -> Any:
        """Build a runtime ``Agent`` for ``entry``.

        The per-framework member-build seam — currently only the
        ``api-based`` framework ships, so this delegates straight to
        ``_build_api_agent_for``.
        """
        return self._build_api_agent_for(
            entry, name=name, role=role, system=system, db=db,
        )

    def _ensure_runtime(
        self,
        session_id: str,
        system: str | None,
        required_modalities: frozenset[str] = frozenset(),
    ) -> Any:
        """Return the cached Team / single-agent for ``session_id``, building
        it when absent.

        Skips the team build when there's only one enabled LLM model
        (single-model deployment) — the lone leader runs as a single agent.

        Cache key is ``(session_id, system_hash)`` so changing the
        framework prompt mid-session forces a fresh build instead of
        silently reusing the cached Team's baked-in ``instructions``.
        """
        from openagent_core.tool_scope import current_capability_sources
        source_scope = current_capability_sources()
        sys_key = _system_cache_key(system)
        if source_scope is not None:
            sys_key += "\0" + json.dumps(sorted(source_scope), separators=(",", ":"))
        cached = self._session_runtime.get(session_id)
        if (
            cached is not None
            and self._session_system_key.get(session_id) == sys_key
            and self._session_media_key.get(session_id, frozenset()) == required_modalities
        ):
            return cached
        if cached is not None:
            # A prompt/media-shape change replaces the runtime in-place. Close
            # its SqliteDb before overwriting the cache slot; relying on GC is
            # what left old SQLAlchemy pools holding WAL reader snapshots.
            self._retire_runtime(cached)
            self._session_runtime.pop(session_id, None)

        catalog = self._enabled_llm_models(required_modalities)
        if self._entry_runtime_id and not any(e.runtime_id == self._entry_runtime_id for e in catalog):
            # An explicitly chosen model (a session pin) that the locality
            # policy removed: refuse it rather than answer with another
            # model or fail as a generic error. Nothing is sent.
            from openagent_core.models.locality import denies_entry, refusal
            if denies_entry(self._entry_runtime_id, iter_configured_models(self._providers_config)):
                elog("router.locality_refused", level="warning", model=self._entry_runtime_id, reason="pinned_model_not_allowed")
                raise refusal(self._entry_runtime_id)
        entry_runtime = self._entry_runtime_id or (catalog[0].runtime_id if catalog else None)
        if not entry_runtime:
            raise RuntimeError(
                "TeamRouterProvider has no enabled LLM models to dispatch to."
            )
        entry = next(
            (e for e in catalog if e.runtime_id == entry_runtime),
            catalog[0] if catalog else None,
        )
        if entry is None:
            raise RuntimeError(
                f"TeamRouterProvider entry {entry_runtime!r} not in enabled catalog."
            )

        members_catalog = [e for e in catalog if e.runtime_id != entry.runtime_id]
        # Member labels normalize punctuation for the model tool schema. They
        # are not reversible model references and must never alias one another.
        from openagent_core.core._runner.utils.string import url_safe_string
        member_ids = [url_safe_string(_member_identifier(e.runtime_id)) for e in catalog]
        if len(member_ids) != len(set(member_ids)) or "leader" in member_ids:
            raise ValueError("Configured models have ambiguous Team member identifiers")
        from openagent_core.core.execution_profile import lean_local_event_active
        from openagent_core.runtime import current_execution_context
        execution = current_execution_context()
        delegated = execution is not None and execution.parent_run_id is not None
        force_solo = (self._exact_entry or lean_local_event_active() or delegated
                      or source_scope is not None or self._chat_options is not None)
        # Budget gate for MEMBERS (C1). The leader is already gated upstream
        # (``ModelDispatcher._enabled_catalog`` → ``guard.filter_catalog``), but
        # members were built straight from the catalog — so an over-cap provider
        # still got delegated member work, bypassing its own spend cap. Apply
        # the SAME filter here. ``filter_catalog`` carries the never-empty
        # guarantee and the "a global cap must not mask a scope-specific brake"
        # logic, so an all-over-budget member set falls back exactly as the
        # leader does. Off-by-default (no rules) returns the list unchanged, and
        # a model-pinned override run (no guard wired) skips it entirely.
        if self._budget_guard is not None and members_catalog:
            members_catalog = self._budget_guard.filter_catalog(members_catalog)
        entry_framework = framework_of(entry.runtime_id)

        # No other LLM model to delegate to — a Team of one is degenerate
        # (nothing to route TO). Skip Team and dispatch the lone leader as
        # a single agent via NativeProvider.
        if force_solo or not members_catalog:
            from openagent_core.models.native_provider import NativeProvider

            provider = NativeProvider(
                model=entry.runtime_id,
                providers_config=self._providers_config,
                db_path=_runtime_db_path(self._db),
                budget_guard=self._budget_guard,
                chat_options=self._chat_options,
            )
            provider.set_fallback_config(self._fallback_config)
            if self._mcp_pool is not None:
                provider.set_mcp_toolkits(self._mcp_pool.runtime_toolkits_tool_search_only())
            if self._db is not None:
                provider.set_db(self._db)
            self._session_runtime[session_id] = provider
            self._session_system_key[session_id] = sys_key
            self._session_media_key[session_id] = required_modalities
            self._session_runtime_entry[session_id] = entry.runtime_id
            elog(
                "team_router.single_agent",
                session_id=session_id,
                entry=entry.runtime_id,
                reason=("delegated_worker" if delegated else
                        "conversation_options" if self._chat_options else
                        "lean_local_event" if force_solo else "no_other_llm_models"),
            )
            return provider

        # Resolve ``team.model`` — the leader's own model (the Team always
        # invokes team.model for routing decisions).
        leader_agent = self._build_api_agent_for(
            entry, name="leader", role=None, system=system,
        )
        team_model = leader_agent.model

        # Multi-model: build Team(mode=coordinate). See the ``mode=``
        # kwarg below for why coordinate (not route).
        from openagent_core.memory.store.sqlite import SqliteDb
        from openagent_core.core._runner.team import Team, TeamMode

        # The shared runtime DB. Built BEFORE the members so it can be handed
        # to each one: in team-member-session mode a delegated member persists
        # its run to its OWN child session row (a real, navigable session +
        # sidebar card) rather than nested in the parent. The leader stays
        # db-less — its turn is persisted via the Team's own db below.
        db_path = _runtime_db_path(self._db)
        team_db = SqliteDb(db_file=db_path) if db_path else None
        member_db = team_db if _team_member_sessions_enabled() else None

        # Vision §15: every member must run with the framework prompt +
        # user persona injected as its own system_message — the Team's
        # ``instructions=`` only feed the coordinator (team.model), they
        # are NOT inherited by members at delegation time. Each member
        # also gets a short Role suffix so the delegated specialist
        # stays in its lane; the role blurb itself is *additionally*
        # passed via the runtime's ``role=`` so the coordinator's
        # ``<team_members>`` block keeps surfacing it for routing.
        members = [
            self._build_agent_for(
                e,
                name=_member_identifier(e.runtime_id),
                role=f"{_build_role_blurb(e)}. Supported inputs: {', '.join(sorted(input_modalities_for(e)))}.",
                system=_compose_member_system(system, _build_role_blurb(e)),
                db=member_db,
            )
            for e in members_catalog
        ]

        # Stamp each member with child-session linkage so that when a
        # delegation runs the member in its OWN session row (see
        # ``delegate_task_to_member``), ``read_or_create_session`` carries
        # this metadata onto the new row: the app then shows the member run
        # as a delegation card under the team session. ``client_id`` (owner)
        # is intentionally omitted — this sync build site can't resolve it;
        # ``list_all_sessions`` instead inherits visibility from the parent
        # team session (so the child still lands in the owner's list).
        if _team_member_sessions_enabled():
            for member, e in zip(members, members_catalog):
                try:
                    member.metadata = {
                        "parent_session_id": session_id,
                        "origin": "delegation",
                        "kind": e.runtime_id,
                        "title": f"Sub-agent · {e.runtime_id}",
                    }
                except Exception:  # noqa: BLE001 — never block team build on this
                    pass

        # Record member_id → runtime_id so the per-turn delegation tool
        # call can be reflected back to the chat UI as the specialist's
        # canonical runtime_id. ``leader`` maps to the entry runtime so
        # a self-handled turn still surfaces the right badge.
        self._session_member_map[session_id] = {
            _member_identifier(entry.runtime_id): entry.runtime_id,
            "leader": entry.runtime_id,
            **{_member_identifier(e.runtime_id): e.runtime_id for e in members_catalog},
        }
        # ``team_db`` / ``db_path`` were built above (before the members).
        # Pass our OpenAgent system prompt as ``instructions`` — NOT as
        # ``system_message``. The runtime's get_system_message returns early
        # when system_message is set, skipping the <team_members> block
        # AND the mode-specific "how to delegate" instructions.
        # ``coordinate`` mode lets the leader fire multiple delegations
        # per turn (gathered by the runtime via asyncio.gather).
        # Tool-search at the team level so the leader can invoke MCPs
        # directly via ``tool_search_call_tool`` without delegating;
        # each member also has its own toolkit copy.
        team_tools = (
            list(self._mcp_pool.runtime_toolkits_tool_search_only())
            if self._mcp_pool is not None else None
        )
        team = Team(
            mode=TeamMode.coordinate,
            model=team_model,
            members=[leader_agent, *members],
            db=team_db,
            tools=team_tools,
            instructions=[system] if system else None,
            fallback_config=self._fallback_config,
            add_member_tools_to_context=True,
            add_history_to_context=True,
            num_history_runs=self._history_runs,
            enable_session_summaries=True,
            markdown=False,
        )
        # Trusted construction-time binding, separate from legacy/model-visible
        # member metadata. Hosted delegation resolves these exact refs through
        # the public Runtime ModelCatalog instead of calling member.arun.
        team._runtime_member_model_refs = {
            id(leader_agent): entry.runtime_id,
            **{id(member): e.runtime_id for member, e in zip(members, members_catalog)},
        }
        team._runtime_member_refusals = self._session_member_refusals.setdefault(session_id, {})
        self._session_runtime[session_id] = team
        self._session_system_key[session_id] = sys_key
        self._session_media_key[session_id] = required_modalities
        self._session_runtime_entry[session_id] = entry.runtime_id
        elog(
            "team_router.built",
            session_id=session_id,
            mode="coordinate",
            leader=entry.runtime_id,
            leader_framework=entry_framework,
            routing_model_id=getattr(team_model, "id", None),
            routing_model_provider=getattr(team_model, "provider", None),
            members=[e.runtime_id for e in members_catalog],
        )
        return team

    # ── lifecycle ────────────────────────────────────────────────────

    @asynccontextmanager
    async def _call_scope(self, session_id=None):
        sid = session_id or "default"
        async with super()._call_scope():
            self._sessions.begin(sid)
            try:
                yield
            finally:
                evicted = self._sessions.finish(sid)
                if evicted is not None:
                    await self._evict_idle(evicted)

    async def _evict_idle(self, sid: str) -> None:
        # Recheck after each await in cleanup_idle. An unrelated session can
        # still be streaming indefinitely, so waiting for global quiescence
        # here would just move the leak into the retirement queue.
        if sid in self._sessions.active:
            return
        runtime = self._detach_session_state(sid)
        if runtime is not None:
            try:
                await self._close_runtimes([runtime])
            except Exception as exc:
                logger.warning("Idle model cleanup failed (%s)", type(exc).__name__)

    async def invalidate_session_context(self, session_id: str) -> None:
        if not session_id:
            raise ValueError("session_id is required")
        await self._invalidate_context(lambda: self._drop_session_state(session_id))

    async def close_session(self, session_id: str) -> None:
        self._drop_session_state(session_id)
        await self._release_retired()
        # The runtime's Team / Agent don't expose a per-session close in
        # this adapter shape; the SqliteDb persists the session for next
        # boot. Nothing else to tear down.

    async def forget_session(self, session_id: str) -> None:
        self._drop_session_state(session_id)
        await self._release_retired()
        # Erase the persisted session row so the next turn starts fresh.
        db_path = _runtime_db_path(self._db)
        if not db_path:
            return
        await _forget_persisted_runtime_session(db_path, session_id)

    def _drop_session_state(self, session_id: str) -> None:
        runtime = self._detach_session_state(session_id)
        if runtime is not None:
            self._retire_runtime(runtime)

    def _detach_session_state(self, session_id: str) -> Any:
        """Remove every per-session entry for ``session_id``. Without
        this, ``_session_member_map`` / ``_last_delegation_by_session``
        keep stale references after close/forget and slowly leak memory.
        """
        if not session_id:
            return
        self._sessions.idle.pop(session_id, None)
        self._session_handles.pop(session_id, None)
        runtime = self._session_runtime.pop(session_id, None)
        self._session_member_refusals.pop(session_id, None)
        self._session_system_key.pop(session_id, None)
        self._session_media_key.pop(session_id, None)
        self._session_runtime_entry.pop(session_id, None)
        self._session_member_map.pop(session_id, None)
        self._last_delegation_by_session.pop(session_id, None)
        self._account_models_by_session.pop(session_id, None)
        self._clear_run_id(session_id)
        return runtime

    async def request_cancel(self, session_id: str) -> bool:
        # Cooperative cancel so the runner persists the interrupted run. The
        # TEAM path streams through ``_arun_runtime_stream`` (run_id captured
        # here); the single-model path streams through the NativeProvider
        # runtime (run_id captured there). Try the team-captured id first,
        # else forward to the runtime.
        sid = session_id or "default"
        if await self._coop_cancel(session_id):
            return True
        runtime = self._session_runtime.get(sid)
        fn = getattr(runtime, "request_cancel", None) if runtime else None
        if callable(fn):
            try:
                return bool(await fn(session_id))
            except Exception as e:  # noqa: BLE001
                logger.debug("TeamRouterProvider.request_cancel: %s", e)
        return False

    async def cleanup_idle(self) -> None:
        if self._closing:
            return
        async with super()._call_scope():
            for sid in self._sessions.expired():
                await self._evict_idle(sid)
            await self._fan_out_runtimes("cleanup_idle")

    async def shutdown(self) -> None:
        self._closing = True
        await self._idle.wait()
        self._invalidate_session_cache()
        self._session_handles.clear()
        await self._release_retired()

    async def _fan_out_runtimes(self, method_name: str) -> None:
        import asyncio as _asyncio

        coros = []
        for runtime in list(self._session_runtime.values()):
            fn = getattr(runtime, method_name, None)
            if callable(fn):
                coros.append(fn())
        if not coros:
            return
        results = await _asyncio.gather(*coros, return_exceptions=True)
        for result in results:
            if isinstance(result, Exception):
                logger.debug("TeamRouterProvider.%s: %s", method_name, result)

    def known_session_ids(self) -> list[str]:
        return sorted(self._session_runtime.keys())

    def last_delegation_for_session(self, session_id: str | None) -> str | None:
        """Return the runtime_id of the specialist that handled the most
        recent turn for ``session_id``, or ``None`` if no delegation has
        fired yet. Used by ``ModelDispatcher.effective_model_id`` so the
        chat-UI badge follows the actual responder instead of staying
        pinned to the team leader.
        """
        if not session_id:
            return None
        return self._last_delegation_by_session.get(session_id)

    def _finish_team_answer(self, session_id: str, runtime: Any, answer: dict | None) -> None:
        # A coordinating Team can speak again after its last delegation. Only
        # its own terminal assistant message establishes a new answer author.
        if not isinstance(answer, dict) or getattr(runtime, "respond_directly", False):
            return
        text = answer.get("text")
        if (isinstance(text, str) and text and not text.isspace()) or answer.get("native_audio_sha256"):
            self._last_delegation_by_session.pop(session_id, None)

    def _record_delegation(self, session_id: str, member_id: str) -> None:
        """Look up the runtime_id for ``member_id`` (runtime-derived dash form)
        in the per-session map built at team-build time, and stash it as
        the most recent delegation for badge lookup. Skips when the same
        delegation has already been recorded for this turn so the event
        log doesn't fill up on multi-step delegations to the same member.
        """
        member_map = self._session_member_map.get(session_id) or {}
        runtime_id = member_map.get(member_id)
        if not runtime_id:
            return
        if self._last_delegation_by_session.get(session_id) == runtime_id:
            return
        self._last_delegation_by_session[session_id] = runtime_id
        elog(
            "team_router.delegate",
            session_id=session_id,
            member_id=member_id,
            runtime_id=runtime_id,
        )

    # ── cost telemetry ────────────────────────────────────────────────

    async def record_vault_recalls(
        self,
        *,
        sink: dict | None,
        session_id: str | None,
        outcome: str,
        input_tokens: int = 0,
        output_tokens: int = 0,
        runtime_id: str | None = None,
    ) -> None:
        """Attribute this run's outcome to every vault note it recalled.

        Lives HERE, beside ``record_cost``, for the same reason that one does:
        not every run goes through ``ModelDispatcher``. A model-PINNED run —
        an Events delivery, a scheduled task with a ``model``, a workflow
        ai-prompt override — is handed this provider directly by
        ``build_override_model``. Those are precisely the unattended runs (§7)
        whose notes we most want scored, and hanging this off the dispatcher
        would have made every one of them invisible — the exact shape of the
        bug that left usage_log empty while the webhook lane burned 412M
        input tokens.

        Never raises: attribution runs in a ``finally`` that may already be
        unwinding a barge-in.
        """
        try:
            charged_runtime = runtime_id or self._entry_runtime_id
            cost = BudgetTracker.compute_cost(
                charged_runtime, input_tokens, output_tokens,
            )
            written = await vault_recall.flush(
                self._db,
                sink=sink,
                session_id=session_id,
                outcome=outcome,
                model=charged_runtime,
                cost=cost,
            )
            if written:
                elog(
                    "vault.recall_attributed",
                    session_id=session_id,
                    model=charged_runtime,
                    outcome=outcome,
                    notes=written,
                    cost_usd=cost,
                )
        except Exception as e:  # noqa: BLE001
            elog(
                "vault.recall_attribute_error",
                level="warning",
                session_id=session_id,
                error=str(e),
            )

    async def record_cost(
        self,
        *,
        input_tokens: int,
        output_tokens: int,
        session_id: str | None,
        cache_read_tokens: int = 0,
        runtime_id: str | None = None,
    ) -> None:
        """Write one call into ``usage_log`` — the canonical cost ledger.

        Every path that runs a model reaches this provider: the dispatcher's
        routed turns, AND the model-pinned ones that skip the dispatcher
        entirely. Accounting therefore belongs here, or it does not cover the
        traffic that turned out to be the expensive kind.

        ``cache_read_tokens`` (a subset of ``input_tokens``) is priced at the
        cheap prefix-cache-read rate, so the budget ledger reflects the REAL
        spend — a tool-loop turn that re-sends a cached prefix is no longer
        over-charged ~10x, which was silently shrinking a provider's daily cap.
        """
        if not self._budget:
            return
        if not input_tokens and not output_tokens:
            return
        runtime_id = runtime_id or self._entry_runtime_id
        cost = BudgetTracker.compute_cost(
            runtime_id, input_tokens, output_tokens, cache_read_tokens,
        )
        try:
            from openagent_core.core.review_run import observe_cost
            observe_cost(cost)
            await self._budget.record(
                model=runtime_id,
                input_tokens=input_tokens,
                output_tokens=output_tokens,
                cost=cost,
                session_id=session_id,
            )
            # New spend just landed — refresh the budget snapshot so an
            # over-cap scope is excluded from routing on the NEXT turn rather
            # than one TTL later. Non-blocking (schedules a background task) and
            # a no-op when no guard is wired (a pinned run) or no loop is live.
            if self._budget_guard is not None:
                self._budget_guard.schedule_refresh()
            elog(
                "router.cost_recorded",
                session_id=session_id,
                model=runtime_id,
                input_tokens=input_tokens,
                output_tokens=output_tokens,
                # Surface the cache-read subset that ``compute_cost`` already
                # priced cheap, so any downstream cost view can separate a
                # re-sent cached prefix from a genuinely large fresh prompt
                # (the raw ``input_tokens`` sums both across every agentic step).
                cache_read_tokens=cache_read_tokens,
                cost_usd=cost,
            )
            # Per-run cost-anomaly alert (opt-in): page on REAL cost / non-cached
            # input, NEVER on the summed ``input_tokens`` counter, which a cached
            # agentic loop inflates ~10x. No-op when disabled.
            from openagent_core.core import cost_anomaly
            cost_anomaly.note_run(
                session_id=session_id, model=runtime_id, cost_usd=cost,
                input_tokens=input_tokens, output_tokens=output_tokens,
                cache_read_tokens=cache_read_tokens,
            )
        except Exception as e:  # noqa: BLE001
            elog(
                "router.cost_record_error",
                session_id=session_id,
                model=runtime_id,
                error=str(e),
            )

    # ── turn ──────────────────────────────────────────────────────────

    async def _prepare_pinned_media(
        self,
        *,
        messages: list[dict[str, Any]],
        files: list[Any] | None,
        images: list[Any] | None,
        audio: list[Any] | None,
        videos: list[Any] | None,
        session_id: str,
    ) -> Any:
        """Prepare a model-pinned turn, with a per-turn compatible fallback.

        ``TeamRouterProvider`` is also used directly by scheduled/event/
        workflow model overrides, so those lanes do not pass through
        ``ModelDispatcher._prepare_media_route``. Keep their durable model pin
        unchanged while applying the same compatibility policy locally.
        """
        catalog = self._enabled_llm_models()
        entry = next(
            (item for item in catalog if item.runtime_id == self._entry_runtime_id),
            None,
        )
        if entry is None:
            raise MediaCapabilityError(
                f"Configured entry model {self._entry_runtime_id!r} is unavailable"
            )
        selection = await select_media_model(
            entry,
            catalog,
            messages=messages,
            files=files,
            images=images,
            audio=audio,
            videos=videos,
            video_frame_extractor=self._video_frame_extractor,
        )
        if selection.fell_back:
            elog(
                "team_router.media_fallback",
                session_id=session_id,
                selected=self._entry_runtime_id,
                fallback=selection.entry.runtime_id,
                native_modalities=sorted(selection.prepared.native_modalities),
            )
        if selection.prepared.extracted_files:
            elog(
                "team_router.media_text_extracted",
                session_id=session_id,
                model=selection.entry.runtime_id,
                files=selection.prepared.extracted_files,
            )
        return selection

    @_provider_call
    async def generate(
        self,
        messages: list[dict[str, Any]],
        system: str | None = None,
        tools: list[dict[str, Any]] | None = None,
        on_status: Callable[[str], Awaitable[None]] | None = None,
        session_id: str | None = None,
        model_override: str | None = None,
        files: list[Any] | None = None,
        images: list[Any] | None = None,
        audio: list[Any] | None = None,
        videos: list[Any] | None = None,
    ) -> ModelResponse:
        sid = session_id or "default"
        runtime = None
        if files or images or audio or videos:
            try:
                selection = await self._prepare_pinned_media(
                    messages=messages,
                    files=files,
                    images=images,
                    audio=audio,
                    videos=videos,
                    session_id=sid,
                )
            except MediaCapabilityError as exc:
                _mark_no_capacity("media_incompatible")
                return ModelResponse(
                    content=f"Cannot process the attached media: {exc}",
                    stop_reason="error",
                    model=self._entry_runtime_id,
                )
            prepared = selection.prepared
            messages = prepared.messages
            files = prepared.files
            images = prepared.images
            audio = prepared.audio
            videos = prepared.videos
            if prepared.native_modalities:
                runtime = self._ensure_runtime(
                    sid, system, required_modalities=prepared.native_modalities,
                )
        if runtime is None:
            runtime = self._ensure_runtime(sid, system)
        actual_runtime_id = self._session_runtime_entry.get(
            sid, self._entry_runtime_id,
        )
        # Same sink + outcome pairing as ``stream`` below. ``generate`` is the
        # model-PINNED lane (an Events delivery, a scheduled task with a
        # ``model``, a workflow ai-prompt override), so skipping it here would
        # drop attribution for exactly the unattended runs §7 cares about —
        # the ones with the user's seat empty, where a note that misleads has
        # nobody watching to notice.
        account_sink, account_token = account_routes.open_usage()
        self._account_models_by_session.pop(sid, None)
        recall_sink, recall_token = vault_recall.open_sink()
        # Capture the run's tool trace so the quality judge can verify grounding
        # (a cited id present in a tool RESULT is not fabrication). No-op sink
        # when the monitor is off — byte-identical to before.
        trace_sink, trace_token = tool_trace.maybe_open()
        outcome = vault_recall.OUTCOME_OK
        in_tokens = out_tokens = cache_tokens = 0
        try:
            # Plain-NativeProvider single-model path: forward the full args.
            if isinstance(runtime, BaseModel):
                resp = await runtime.generate(
                    messages=messages,
                    system=system,
                    tools=tools,
                    on_status=on_status,
                    session_id=sid,
                    model_override=model_override,
                    files=files, images=images, audio=audio, videos=videos,
                )
                if account_sink["selected"]:
                    resp.model = self.effective_model_id(sid)
            else:
                # Runtime Team path. Translate to the Team's run signature.
                # Clear the previous turn's delegation memo so this turn's badge
                # falls back to the leader when no delegate_task_to_member fires —
                # otherwise the model attribution stays pinned to whichever
                # specialist handled the LAST delegation indefinitely.
                self._last_delegation_by_session.pop(sid, None)
                # Stable sessions-row owner for every surface (see catalog.py);
                # tenancy is carried by ``session_id``, not this column, so the
                # runtime can always read/write the row regardless of which
                # handle (if any) the gateway bound to the session.
                user_id = RUNTIME_SESSION_USER_ID
                resp = await _arun_runtime_collect(
                    runtime,
                    prompt=_last_user_prompt(messages),
                    session_id=sid,
                    user_id=user_id,
                    error_event="team_router.generate_error",
                    entry_runtime_id=actual_runtime_id,
                    on_delegate=lambda mid: self._record_delegation(sid, mid),
                    files=files, images=images, audio=audio, videos=videos,
                )
                self._finish_team_answer(sid, runtime, resp.final_answer)
                resp.model = self.effective_model_id(sid)
            in_tokens, out_tokens = resp.input_tokens, resp.output_tokens
            cache_tokens = resp.cache_read_tokens
            return resp
        except BaseException as exc:
            outcome = vault_recall.outcome_for_exception(exc)
            raise
        finally:
            self._account_models_by_session[sid] = dict(account_sink['selected'])
            account_routes.close_usage(account_token)
            vault_recall.close_sink(recall_token)
            tool_trace.publish(session_id, trace_sink)
            tool_trace.close(trace_token)
            for rid, input_count, output_count, cache_count in account_routes.charge_rows(
                    account_sink, actual_runtime_id, (in_tokens, out_tokens, cache_tokens)):
                await self.record_cost(input_tokens=input_count, output_tokens=output_count,
                    cache_read_tokens=cache_count, session_id=session_id, runtime_id=rid)
            await self.record_vault_recalls(
                sink=recall_sink,
                session_id=session_id,
                outcome=outcome,
                input_tokens=in_tokens,
                output_tokens=out_tokens,
                runtime_id=actual_runtime_id,
            )

    @_provider_call
    async def stream(
        self,
        messages: list[dict[str, Any]],
        system: str | None = None,
        tools: list[dict[str, Any]] | None = None,
        on_status: Callable[[str], Awaitable[None]] | None = None,
        session_id: str | None = None,
        model_override: str | None = None,
        files: list[Any] | None = None,
        images: list[Any] | None = None,
        audio: list[Any] | None = None,
        videos: list[Any] | None = None,
        on_final_answer: Callable[[dict[str, str] | None], Awaitable[None]] | None = None,
    ) -> AsyncIterator[str]:
        sid = session_id or "default"
        runtime = None
        if files or images or audio or videos:
            try:
                selection = await self._prepare_pinned_media(
                    messages=messages,
                    files=files,
                    images=images,
                    audio=audio,
                    videos=videos,
                    session_id=sid,
                )
            except MediaCapabilityError as exc:
                _mark_no_capacity("media_incompatible")
                yield f"Cannot process the attached media: {exc}"
                return
            prepared = selection.prepared
            messages = prepared.messages
            files = prepared.files
            images = prepared.images
            audio = prepared.audio
            videos = prepared.videos
            if prepared.native_modalities:
                runtime = self._ensure_runtime(
                    sid, system, required_modalities=prepared.native_modalities,
                )
        if runtime is None:
            runtime = self._ensure_runtime(sid, system)
        actual_runtime_id = self._session_runtime_entry.get(
            sid, self._entry_runtime_id,
        )
        # Collect the streamed run's tokens. Whatever ends the stream —
        # completion, an error, a barge-in cancel — what was already spent
        # gets billed: an abandoned turn still cost its input tokens.
        sink, sink_token = stream_usage.open_sink()
        # Which vault notes this turn reads, so the outcome below can be
        # attributed to them. Opened next to the usage sink because they are
        # flushed together and share a lifetime.
        account_sink, account_token = account_routes.open_usage()
        self._account_models_by_session.pop(sid, None)
        recall_sink, recall_token = vault_recall.open_sink()
        # Capture the run's tool trace for the quality judge (see generate()).
        # Same lifetime as the recall sink; no-op when the monitor is off.
        trace_sink, trace_token = tool_trace.maybe_open()
        # How the turn ended, from the exception (if any) that unwinds this
        # generator. Assume OK and let the handlers below correct it: a
        # generator that runs to completion never raises at all.
        outcome = vault_recall.OUTCOME_OK
        try:
            if isinstance(runtime, BaseModel):
                import inspect
                try:
                    parameters = inspect.signature(runtime.stream).parameters
                except (TypeError, ValueError):
                    parameters = {}
                final_kwargs = ({"on_final_answer": on_final_answer}
                                if "on_final_answer" in parameters else {})
                async with aclosing(runtime.stream(
                    messages,
                    system=system,
                    tools=tools,
                    on_status=on_status,
                    session_id=sid,
                    model_override=model_override,
                    files=files, images=images, audio=audio, videos=videos,
                    **final_kwargs,
                )) as stream:
                    async for delta in stream:
                        yield delta
                return

            # Runtime Team streaming. Clear the previous turn's delegation memo
            # so a non-delegating turn falls back to the leader's badge
            # instead of staying pinned to the last specialist.
            self._last_delegation_by_session.pop(sid, None)
            # Stable sessions-row owner for every surface (see catalog.py);
            # tenancy is carried by ``session_id``, not this column, so the
            # runtime can always read/write the row regardless of which
            # handle (if any) the gateway bound to the session.
            user_id = RUNTIME_SESSION_USER_ID

            async def finish_team_answer(answer: dict | None) -> None:
                self._finish_team_answer(sid, runtime, answer)
                if on_final_answer is not None:
                    await on_final_answer(answer)

            try:
                async with aclosing(_arun_runtime_stream(
                    runtime,
                    prompt=_last_user_prompt(messages),
                    session_id=sid,
                    user_id=user_id,
                    on_status=on_status,
                    error_event="team_router.stream_error",
                    on_final_answer=finish_team_answer,
                    on_delegate=lambda mid: self._record_delegation(sid, mid),
                    on_run_id=lambda rid: self._track_run_id(sid, rid),
                    files=files, images=images, audio=audio, videos=videos,
                )) as stream:
                    async for delta in stream:
                        yield delta
            finally:
                self._clear_run_id(sid)
        except BaseException as exc:
            # One handler, and the precedence (cancel BEFORE error) lives in
            # ``outcome_for_exception`` rather than in the clause order here —
            # a barge-in arrives as CancelledError, and booking it as a
            # failure is the mistake that would teach the agent to treat users
            # interrupting as a defect (§2). Re-raised unchanged: this is a
            # bystander, not a handler.
            outcome = vault_recall.outcome_for_exception(exc)
            raise
        finally:
            self._account_models_by_session[sid] = dict(account_sink['selected'])
            account_routes.close_usage(account_token)
            stream_usage.close_sink(sink_token)
            vault_recall.close_sink(recall_token)
            tool_trace.publish(session_id, trace_sink)
            tool_trace.close(trace_token)
            for rid, input_count, output_count, cache_count in account_routes.charge_rows(
                    account_sink, actual_runtime_id, (sink.get('input_tokens', 0),
                    sink.get('output_tokens', 0), sink.get('cache_read_tokens', 0))):
                await self.record_cost(input_tokens=input_count, output_tokens=output_count,
                    cache_read_tokens=cache_count, session_id=session_id, runtime_id=rid)
            await self.record_vault_recalls(
                sink=recall_sink,
                session_id=session_id,
                outcome=outcome,
                input_tokens=sink.get("input_tokens", 0),
                output_tokens=sink.get("output_tokens", 0),
                runtime_id=actual_runtime_id,
            )


# ════════════════════════════════════════════════════════════════════
#  ModelDispatcher — entry resolution + lifecycle + budget
# ════════════════════════════════════════════════════════════════════


@dataclass(frozen=True)
class RoutingDecision:
    """Per-call routing record."""
    reason: str
    primary_model: str
    candidates: list[str]
    chat_options: ChatOptions | None = None
    discovered_model: dict[str, Any] | None = None


_CATALOG_FALLBACK_ATTRS = ("on_rate_limit", "on_error")


def _merge_refs(configured: list[Any], catalog: list[str]) -> list[Any]:
    """Configured refs first, then catalog refs not already listed."""
    seen = {value for value in configured if isinstance(value, str)}
    return list(configured) + [value for value in catalog if value not in seen]


class ModelDispatcher(BaseModel):
    """Single dispatcher routing every turn through a TeamRouterProvider.

    Resolves the entry runtime_id for a session (pin → default-leader
    flag → first-enabled), holds one cached :class:`TeamRouterProvider`
    per entry runtime_id, forwards lifecycle hooks (cleanup_idle,
    shutdown, close/forget session) and records cost telemetry against
    the api-based path.

    Entry-model resolution — a deterministic lookup, no classifier LLM
    call (see :meth:`_resolve_entry_model`):

      1. **Per-session pin** (``models.pin_session``) — if the user or
         the agent itself has chosen a specific runtime_id for this
         session, dispatch directly. An unavailable pin remains stored and
         fails explicitly until the host or user changes the selection.
      2. **Default-leader flag** — the first row flagged
         ``is_classifier`` in catalog order. The column name is a
         leftover from the retired classifier router; it means "lead
         the team by default" (see ``catalog.CatalogModel``).
      3. **First enabled** — fresh sessions with neither pin nor flag
         pick the first enabled model in catalog order.

    History is unified in the runtime's sessions SqliteDb across
    every framework, so there's no longer a need to lock a session to
    one framework once it's been served by that side.

    ``history_mode`` is intentionally ``None`` — the gateway's
    ``SessionManager.bind_history_mode`` bails on falsy modes; the
    dispatcher handles binding internally.
    """

    history_mode = None

    def __init__(
        self, providers_config: Any = None, *,
        video_frame_extractor: FfmpegVideoFrameExtractor | None = None,
    ):
        # Providers_config is a flat list of provider entries (v0.12+).
        # Accept both shapes (list or legacy dict) so early-boot / tests
        # that still seed with a dict keep working.
        if providers_config is None:
            providers_config = []
        self._providers_config = providers_config
        self._video_frame_extractor = video_frame_extractor

        self._budget: BudgetTracker | None = None
        # The budget enforcement gate. Created in ``set_db`` (needs the DB) and
        # consulted synchronously by ``_enabled_catalog`` to drop over-cap
        # scopes from routing. None until then → off, byte-identical to before.
        self._budget_guard: BudgetGuard | None = None
        # yaml ``budgets:`` seed rules, stashed by ``set_budget_seed`` before the
        # guard exists and handed over in ``set_db``.
        self._budget_seed: Any = None
        self._db: Any = None
        self._mcp_pool: Any = None
        self._fallback_config: Any = None
        # Keep the operator-authored refs separate from their live runtime
        # objects. Catalog hot reloads can rotate a credential/base URL; each
        # rebuild must recreate fallbacks from the fresh provider rows rather
        # than retaining a model object with stale secrets.
        self._configured_fallback_refs: dict[str, list[Any]] | None = None
        # True while ``_fallback_config`` exists only because catalog models
        # declare ``metadata.fallback_priority`` (no configured chain).
        self._catalog_fallback_owned = False
        self._automatic_fallback_config: Any = None
        self._local_fallback = LocalFallbackPolicy()

        # Per-entry-model TeamRouterProvider. The provider's session
        # cache picks up where this one leaves off, so reusing a single
        # provider instance per entry-model lets us share the Team
        # construction cache across sessions that share an entry.
        self._team_providers: dict[str | tuple[str, str], BaseModel] = {}
        self._retired_providers: list[BaseModel] = []

        # Per-session memo of the last entry model we routed to — used
        # by ``effective_model_id`` so the chat UI's model badge always
        # has something to render.
        self._sessions = _SessionWindow()
        self._last_pick_by_session: dict[str, str] = {}
        self._last_provider_by_session: dict[str, BaseModel] = {}

    def rebuild_routing(self, providers_config: Any = None) -> None:
        """Called by the hot-reload loop when the ``models`` DB table changes.

        Forwards the fresh providers_config to every cached
        TeamRouterProvider so they rebuild their member lists / role
        blurbs on the next turn.
        """
        if providers_config is not None:
            self._providers_config = providers_config
            # Ora che i provider sono noti, la corsia di ripiego si costruisce
            # DAVVERO. Al boot `_build_agent` innesta la corsia quando questo
            # dispatcher ha ancora `providers_config=[]`: senza base_url nessuna
            # riga si costruisce, ogni pedana viene saltata e la catena resta
            # VUOTA. Cosi' un rate limit uccide il run invece di scendere di
            # pedana — misurato il 4-set-2026 su example-product-b ed example-product-a, con otto
            # `router.local_fallback_model_error` (una per pedana, haiku
            # compreso) e zero ripieghi in un giorno intero di quota ChatGPT
            # esaurita. L'ultimo ripiego riuscito risaliva al 28-ago.
            # Qui i provider ci sono: si ri-innesta, ed e' idempotente
            # (`_prioritize_unique` deduplica per id).
            self._refresh_fallback_config()
        # Keep the guard's providers view current so the C2 $0-priced-scope
        # warning tracks a hot-reloaded catalog.
        if self._budget_guard is not None:
            self._budget_guard.set_providers_config(self._providers_config)
        for provider in self._team_providers.values():
            fn = getattr(provider, "rebuild_routing", None)
            if callable(fn):
                fn(providers_config=self._providers_config)
            # La catena appena ricostruita deve arrivare anche ai membri del
            # Team: e' il loro Agent che la consulta su un ModelRateLimitError.
            wire_model_runtime(provider, fallback_config=self._fallback_for_provider(provider))
        elog("router.rebuilt")

    # ── runtime wiring ───────────────────────────────────────────────

    def set_db(self, db: Any) -> None:
        self._db = db
        self._budget = BudgetTracker(db, 0.0)
        # Hand the guard the providers view so it can warn when a cost_usd rule
        # is scoped to a $0-priced provider (e.g. a proxy row) that it can't cap.
        self._budget_guard = BudgetGuard(db, providers_config=self._providers_config)
        self._automatic_fallback_config = None
        if self._budget_seed is not None:
            self._budget_guard.set_seed_rules(self._budget_seed)
        for provider in self._team_providers.values():
            wire_model_runtime(provider, db=db, fallback_config=self._fallback_for_provider(provider))
            # A provider built before the db arrived would otherwise bill into
            # the void for the rest of the process's life.
            provider._budget = self._budget
            provider._budget_guard = self._budget_guard

    def set_budget_seed(self, rules: Any) -> None:
        """Hand the yaml ``budgets:`` block to the guard so it seeds those rules
        (additively, only-if-absent) at its first refresh. Called from
        ``_build_agent`` after the DB is wired. No rules → nothing seeded."""
        self._budget_seed = rules
        if self._budget_guard is not None:
            self._budget_guard.set_seed_rules(rules)

    @property
    def budget_guard(self) -> BudgetGuard | None:
        """The live BudgetGuard, for the gateway (warm at boot, nudge on write)
        and tests. None before ``set_db``."""
        return self._budget_guard

    def set_mcp_pool(self, pool: Any) -> None:
        self._mcp_pool = pool
        for provider in self._team_providers.values():
            wire_model_runtime(provider, mcp_pool=pool)

    @property
    def fallback_config(self) -> Any:
        """La catena EFFETTIVA, dopo l'innesto della corsia locale.

        Serve a chi cabla l'Agent: passare la config grezza significa
        consegnargli una catena senza la corsia, che e' il guasto del
        3-set-2026 (35 run morti su un rate limit con un ripiego configurato
        e mai innestato)."""
        return self._fallback_config

    def set_fallback_config(self, fallback_config: Any) -> None:
        if fallback_config is not self._fallback_config:
            self._configured_fallback_refs = (
                None if fallback_config is None else {
                    attr: list(getattr(fallback_config, attr, None) or [])
                    for attr in (
                        "on_error", "on_rate_limit", "on_context_overflow",
                    )
                }
            )
        self._fallback_config = fallback_config
        self._refresh_fallback_config()
        for provider in self._team_providers.values():
            wire_model_runtime(provider, fallback_config=self._fallback_for_provider(provider))

    def _refresh_fallback_config(self) -> None:
        """Resolve catalog fallback refs through the normal provider runtime.

        ``FallbackConfig.resolve_models`` only knows a small built-in vendor
        map and therefore discarded valid catalog entries such as Moonshot,
        ZAI, OpenRouter, and operator-hosted OpenAI-compatible providers. The
        dispatcher owns the complete catalog (including DB credentials, base
        URLs, and per-model sampling), so it is the only correct resolver.
        Non-catalog refs are retained for the generic built-in resolver.
        """
        self._automatic_fallback_config = None
        catalog_refs = self._catalog_fallback_refs()
        sources = self._configured_fallback_refs
        if sources is None:
            # No configured chain. Catalog models may still declare one; it is
            # rebuilt on every catalog change, so it follows the live models.
            if not catalog_refs:
                if self._catalog_fallback_owned:
                    self._fallback_config = None
                    self._catalog_fallback_owned = False
                return
            from openagent_core.models.providers.fallback import FallbackConfig
            config, sources = FallbackConfig(), {}
            self._catalog_fallback_owned = True
        else:
            config = self._fallback_config
            if config is None:
                return
        sources = {
            attr: _merge_refs(sources.get(attr) or [], catalog_refs if attr in _CATALOG_FALLBACK_ATTRS else [])
            for attr in ("on_error", "on_rate_limit", "on_context_overflow")
        }
        # Already initialized runners retain this object while provider IO is
        # suspended. Rebuilding its lists in place can replace their resolved
        # Models with raw refs immediately before a fallback is selected.
        from copy import copy
        config = copy(config)
        if not self._providers_config:
            # Boot sequence: provider rows arrive during Agent.initialize().
            for attr, values in sources.items():
                setattr(config, attr, list(values))
            self._fallback_config = config
            return

        known = {
            entry.runtime_id
            for entry in iter_configured_models(self._providers_config)
        }
        from openagent_core.core.metrics import ModelType
        from openagent_core.models.native_provider import NativeProvider

        db_path = _runtime_db_path(self._db)
        for attr, values in sources.items():
            resolved: list[Any] = []
            for value in values:
                if not isinstance(value, str) or value not in known:
                    # Preserve direct Model objects and legacy built-in refs;
                    # the runtime's ordinary resolver still owns those.
                    resolved.append(value)
                    continue
                try:
                    model = NativeProvider(
                        model=value,
                        providers_config=self._providers_config,
                        db_path=db_path,
                        budget_guard=self._budget_guard,
                    ).build_runtime_model()
                    model.model_type = ModelType.MODEL
                    resolved.append(model)
                except Exception as exc:  # noqa: BLE001 — one bad rung is skipped
                    elog(
                        "router.catalog_fallback_model_error",
                        level="warning",
                        model=value,
                        error=str(exc) or type(exc).__name__,
                    )
            setattr(config, attr, resolved)

        self._fallback_config = self._local_fallback.augment_fallback_config(
            config, providers_config=self._providers_config,
        )

    def _catalog_fallback_refs(self) -> list[str]:
        """Runtime ids of catalog models that declare ``fallback_priority``.

        Public catalog contract: an enabled language model of an enabled
        provider whose ``metadata.fallback_priority`` is a non-negative integer
        joins the rate-limit and error fallback chains, lowest priority first
        (then runtime id). It follows the live catalog: adding, disabling or
        clearing the key takes effect at the next catalog rebuild, with no
        restart. Configured refs keep precedence and run first.
        """
        ranked: list[tuple[int, str]] = []
        for entry in iter_configured_models(self._providers_config or []):
            metadata = entry.metadata if isinstance(entry.metadata, dict) else {}
            priority = metadata.get("fallback_priority")
            if isinstance(priority, bool) or not isinstance(priority, int) or priority < 0:
                continue
            if entry.disabled or (metadata.get("kind") or "llm") != "llm":
                continue
            ranked.append((priority, entry.runtime_id))
        return [runtime_id for _, runtime_id in sorted(ranked)]

    def _fallback_for_provider(self, provider):
        if getattr(provider, "_exact_entry", False) or getattr(provider, "_chat_options", None):
            return None
        if not getattr(provider, "_automatic_fallback", False):
            return self._fallback_config
        if self._automatic_fallback_config is None:
            from openagent_core.models.automatic_fallback import automatic_fallback_config
            self._automatic_fallback_config = self._local_fallback.apply_locality(automatic_fallback_config(
                self._providers_config, self._fallback_config,
                db_path=_runtime_db_path(self._db), guard=self._budget_guard,
            ), self._providers_config)
        return self._automatic_fallback_config

    def set_locality_policy(self, raw: Any) -> None:
        """Configure where the agent's models may run (``routing.locality``):
        ``any``, ``local_only`` or ``prefer_local`` with named ``reserves``.
        Rows declare ``metadata.locality: "local"``; see models/locality.py."""
        from openagent_core.models.locality import configure_policy
        # A policy set by the host environment is kept: configuration never
        # widens or replaces it.
        self._local_fallback.locality = configure_policy(raw)
        if self._fallback_config is not None:
            self._refresh_fallback_config()
        self._automatic_fallback_config = None
        for provider in self._team_providers.values():
            provider._local_fallback = self._local_fallback
            invalidate = getattr(provider, "_invalidate_session_cache", None)
            if callable(invalidate):
                invalidate()
        self._retired_providers.extend(self._team_providers.values())
        self._team_providers.clear()

    def set_local_fallback_policy(self, raw: Any) -> None:
        """Configure cloud/local standby routing before Agent.initialize()."""
        locality = self._local_fallback.locality
        self._local_fallback = LocalFallbackPolicy(raw)
        self._local_fallback.locality = locality
        if self._fallback_config is not None:
            self._refresh_fallback_config()
        for provider in self._team_providers.values():
            provider._local_fallback = self._local_fallback
            invalidate = getattr(provider, "_invalidate_session_cache", None)
            if callable(invalidate):
                invalidate()
        self._retired_providers.extend(self._team_providers.values())
        self._team_providers.clear()

    def set_session_handle(self, session_id: str, handle: str | None) -> None:
        """Bind a user handle to ``session_id`` across every cached
        TeamRouterProvider so subsequent runtime calls pass it as
        ``user_id``. Gateway calls this when accepting a WS frame.
        """
        for provider in self._team_providers.values():
            fn = getattr(provider, "set_session_handle", None)
            if callable(fn):
                fn(session_id, handle)

    async def cleanup_idle(self) -> None:
        for key in self._sessions.expired():
            self._drop_route(key)
        await self._fan_out_async("cleanup_idle")

    async def shutdown(self) -> None:
        await self._fan_out_async("shutdown")
        for provider in self._retired_providers:
            await provider.shutdown()
        self._retired_providers.clear()
        self._sessions.idle.clear()
        self._last_pick_by_session.clear()
        self._last_provider_by_session.clear()

    def _drop_route(self, key: str) -> None:
        self._sessions.idle.pop(key, None)
        self._last_pick_by_session.pop(key, None)
        self._last_provider_by_session.pop(key, None)

    @asynccontextmanager
    async def _call_scope(self, session_id=None):
        key = session_id or "__default__"
        self._sessions.begin(key)
        try:
            yield
        finally:
            evicted = self._sessions.finish(key)
            if evicted is not None:
                self._drop_route(evicted)

    async def close_session(self, session_id: str) -> None:
        if not session_id:
            return
        self._drop_route(session_id)
        await self._fan_out_async("close_session", session_id)

    async def invalidate_session_context(self, session_id: str) -> None:
        if not session_id:
            raise ValueError("session_id is required")
        # Unlike best-effort lifecycle fan-out, a privacy receipt must retain
        # failure from every active or retired provider.
        providers = list(self._team_providers.values()) + list(self._retired_providers)
        seen = set()
        for provider in providers:
            if id(provider) not in seen:
                seen.add(id(provider))
                await provider.invalidate_session_context(session_id)
        self._drop_route(session_id)

    async def forget_session(self, session_id: str) -> None:
        if not session_id:
            return
        self._drop_route(session_id)
        if self._db is not None:
            # delete_sdk_session is kept callable for back-compat with
            # gateway/clear code; the runtime-side persistence no longer
            # uses it, but legacy installs may still have rows.
            try:
                await self._db.delete_sdk_session(session_id)
            except Exception as e:  # noqa: BLE001
                logger.debug("delete_sdk_session %s: %s", session_id, e)
        await self._fan_out_async("forget_session", session_id, strict=True)
        if not self._team_providers and (db_path := _runtime_db_path(self._db)):
            # No model has run since process startup, but a durable resume row
            # may still exist. Reset must not depend on a warm provider cache.
            await _forget_persisted_runtime_session(db_path, session_id)

    async def request_cancel(self, session_id: str) -> bool:
        """Cooperatively cancel the session's in-flight runtime run so the
        runner persists it (and ``upsert_run`` backfills the interrupted turn
        into history) rather than leaving a poisoned RUNNING shell. Targets
        only the provider that handled the session. Returns True if a run was
        registered for cancellation.
        """
        if not session_id:
            return False
        provider = self._provider_for_session(session_id)
        fn = getattr(provider, "request_cancel", None) if provider else None
        if not callable(fn):
            return False
        try:
            return bool(await fn(session_id))
        except Exception as e:  # noqa: BLE001
            logger.debug("team provider request_cancel: %s", e)
            return False

    def _provider_for_session(self, session_id: str) -> BaseModel | None:
        """Return the TeamRouterProvider that handled ``session_id``,
        falling back to ``None`` when the session hasn't been routed
        yet (or the provider has since been evicted).
        """
        runtime_id = self._last_pick_by_session.get(session_id)
        if not runtime_id:
            return None
        return self._last_provider_by_session.get(session_id) or self._team_providers.get(runtime_id)

    async def _fan_out_async(self, method_name: str, *args: Any, strict: bool = False) -> None:
        """Invoke ``method_name`` on every cached TeamRouterProvider
        concurrently, swallowing per-provider errors so one bad provider
        can't block shutdown / cleanup of the rest. Reset uses strict failure
        propagation after every provider has finished.
        """
        import asyncio as _asyncio

        coros = []
        for provider in self._team_providers.values():
            fn = getattr(provider, method_name, None)
            if callable(fn):
                coros.append(fn(*args))
        if not coros:
            return
        results = await _asyncio.gather(*coros, return_exceptions=True)
        for result in results:
            if isinstance(result, Exception):
                logger.debug("dispatcher.%s: %s", method_name, result)
        if strict:
            for result in results:
                if isinstance(result, BaseException):
                    raise result

    def known_session_ids(self) -> list[str]:
        seen: set[str] = set()
        for provider in self._team_providers.values():
            fn = getattr(provider, "known_session_ids", None)
            if callable(fn):
                try:
                    seen.update(fn())
                except Exception as e:  # noqa: BLE001
                    logger.debug("known_session_ids team: %s", e)
        return sorted(seen)

    def effective_model_id(self, session_id: str | None = None) -> str | None:
        """Return the runtime_id of the model that actually handled the
        most recent turn for ``session_id``.

        Ask only the provider that handled this session. Its resolution
        includes delegation, account rotation and backup models. Scanning
        every cached provider can reuse an older delegation, and returning
        the raw delegation target loses recovery to a different model.
        Before a provider reports a result, retain the last entry pick.
        """
        key = session_id or "__default__"
        provider = self._provider_for_session(key)
        if provider is not None:
            actual = provider.effective_model_id(session_id)
            if actual:
                return actual
        return self._last_pick_by_session.get(key)

    # ── dispatch plumbing ───────────────────────────────────────────

    def _configured_enabled_catalog(self) -> list[CatalogModel]:
        """Every non-disabled configured model, BEFORE the budget gate.

        This is the set a session pin is validated against for *existence*
        (is the model still configured at all?). The budget gate is a
        separate, *temporary* concern layered on top in ``_enabled_catalog``:
        an over-cap model still exists and must not be auto-unpinned.
        """
        out: list[CatalogModel] = []
        for entry in iter_configured_models(self._providers_config):
            if entry.disabled:
                continue
            out.append(entry)
        return out

    def _enabled_catalog(self) -> list[CatalogModel]:
        out = self._configured_enabled_catalog()
        # Budget gate: drop any scope currently over its cap. A pure, cached,
        # allocation-cheap set test (no I/O on this sync hot path). Returns
        # ``out`` untouched when no rule is tripped — so a deployment with no
        # budgets configured is byte-identical to before — and NEVER empties the
        # catalog (a cap must not take the agent fully offline).
        guard = self._budget_guard
        if guard is not None:
            out = guard.filter_catalog(out)
        return self._local_fallback.filter_catalog(out)

    def build_override_model(self, runtime_id: str) -> BaseModel:
        """Construct a BaseModel bound to a specific runtime_id.

        Used by the workflow engine's ``ai-prompt`` block for explicit
        model overrides. Routes through the same dispatch as the
        regular path: every runtime gets a
        TeamRouterProvider keyed on that runtime so the team-as-router
        delegation still applies inside a workflow's ai-prompt block.
        """
        if not runtime_id:
            raise ValueError("runtime_id is required")
        # Validate explicit pins against the configured catalog, before the
        # standby/cooldown router hides local fallback entries from ordinary
        # unpinned selection.  A standby local model is still a valid explicit
        # operator pin (events and scheduled tasks rely on this); filtering it
        # here made the pin fail and silently sent the run to the default.
        known = {m.runtime_id for m in self._configured_enabled_catalog()}
        if runtime_id not in known:
            raise ValueError(
                f"runtime_id {runtime_id!r} is not an enabled model. "
                f"Known ids: {sorted(known)}"
            )
        return self._get_team_provider(runtime_id)

    def _get_team_provider(
        self, entry_runtime_id: str, *, automatic: bool = False, chat_options: ChatOptions | None = None,
        discovered_model: dict[str, Any] | None = None, exact: bool = False,
    ) -> BaseModel:
        """Per-entry-model TeamRouterProvider. Cached so subsequent
        sessions on the same entry model reuse the same Team builder.
        """
        cache_key: str | tuple[str, str]
        if exact:
            cache_key = ("resolved", entry_runtime_id)
        elif chat_options:
            cache_key = chat_options.reference(entry_runtime_id)
        else:
            cache_key = entry_runtime_id if automatic else "manual:" + entry_runtime_id
        if cache_key not in self._team_providers:
            provider = TeamRouterProvider(
                entry_runtime_id=entry_runtime_id,
                providers_config=self._providers_config,
                # The provider bills, not the dispatcher: a model-pinned run
                # (Events delivery, scheduled task, workflow override) gets this
                # object straight from build_override_model and never touches
                # the dispatcher at all.
                budget=self._budget,
                budget_guard=self._budget_guard,
                local_fallback=self._local_fallback,
                video_frame_extractor=self._video_frame_extractor,
                chat_options=chat_options,
                discovered_model=discovered_model,
                exact_entry=exact,
            )
            provider._automatic_fallback = automatic
            wire_model_runtime(
                provider,
                db=self._db,
                mcp_pool=self._mcp_pool,
                fallback_config=self._fallback_for_provider(provider),
            )
            self._team_providers[cache_key] = provider
        return self._team_providers[cache_key]

    async def _read_session_pin(self, session_id: str | None) -> str | None:
        if not session_id or self._db is None:
            return None
        try:
            return await self._db.get_session_pin(session_id)
        except Exception as error:
            raise RuntimeError("The session model selection could not be read") from error

    async def _require_run_model(self, runtime_id: str) -> None:
        """Check a resolved entry against current availability and budget."""
        from openagent_core.core.public_errors import PUBLIC_MESSAGES, RunTurnError

        catalog = self._configured_enabled_catalog()
        if not any(entry.runtime_id == runtime_id for entry in catalog):
            raise RunTurnError(PUBLIC_MESSAGES["model_unavailable"], code="model_unavailable")
        if self._budget_guard is not None:
            await self._budget_guard.ensure_fresh()
            if runtime_id in self._budget_guard.blocked_runtime_ids(catalog):
                raise RunTurnError(PUBLIC_MESSAGES["budget_exhausted"], code="budget_exhausted")

    async def _resolve_entry_model(
        self,
        session_id: str | None,
    ) -> RoutingDecision:
        """Pick the entry runtime_id for this session.

        Order: per-session pin → ``is_classifier``-flagged model → first
        enabled. The ``is_classifier`` flag is the user's persistent
        "default team leader" hint (set in the model_manager UI); the
        first-enabled fallback only kicks in when no model is flagged.
        """
        from openagent_core.run_models import dispatcher_run_model

        run_model = dispatcher_run_model(self, session_id)
        if run_model is not None:
            await self._require_run_model(run_model)
            return RoutingDecision(reason="resolved_run", primary_model=run_model, candidates=[run_model])

        if self._budget_guard is not None:
            await self._budget_guard.ensure_fresh()
        if session_id and self._db is not None:
            pinned_id = await self._read_session_pin(session_id)
            if pinned_id:
                reference = pinned_id
                pinned_id, chat_options = split_reference(reference)
                discovered_model = None
                if chat_options is not None:
                    row, _ = await resolve_row(self._db, reference)
                    if not row or not row["enabled"] or not row["provider_enabled"] or row["kind"] != "llm":
                        raise LookupError("The pinned model is unavailable")
                    if row.get("discovered_chat_model"):
                        discovered_model = row
                pin_catalog = iter_configured_models(include_discovered_model(self._providers_config, discovered_model))
                if not any(entry.runtime_id == pinned_id for entry in pin_catalog):
                    # Preserve the user's pin. An unavailable destination is
                    # an explicit failure, never authority to select another.
                    raise LookupError('The pinned model is unavailable')
                if self._budget_guard is not None:
                    if pinned_id in self._budget_guard.blocked_runtime_ids(pin_catalog):
                        raise PermissionError('The pinned model is currently excluded by its budget')
                return RoutingDecision(
                    reason="session_pin",
                    primary_model=pinned_id,
                    candidates=[pinned_id],
                    chat_options=chat_options,
                    discovered_model=discovered_model,
                )

        catalog = self._enabled_catalog()
        if self._budget_guard is not None:
            blocked = self._budget_guard.blocked_runtime_ids(catalog)
            permitted = [entry for entry in catalog if entry.runtime_id not in blocked]
            if catalog and not permitted:
                from openagent_core.core.public_errors import RunTurnError, PUBLIC_MESSAGES
                raise RunTurnError(PUBLIC_MESSAGES["budget_exhausted"], code="budget_exhausted")
            catalog = permitted
        if not catalog:
            return RoutingDecision(
                reason="no_enabled_model",
                primary_model="",
                candidates=[],
            )

        flagged = next((entry for entry in catalog if entry.is_classifier), None)
        if flagged is not None:
            return RoutingDecision(
                reason="router_flag",
                primary_model=flagged.runtime_id,
                candidates=[flagged.runtime_id],
            )

        primary = catalog[0].runtime_id
        return RoutingDecision(
            reason="first_enabled",
            primary_model=primary,
            candidates=[primary],
        )

    def _remember_pick(self, session_id: str | None, runtime_id: str) -> None:
        key = session_id or "__default__"
        self._last_pick_by_session[key] = runtime_id

    async def _prepare_media_route(
        self,
        *,
        selected_runtime_id: str,
        messages: list[dict[str, Any]],
        files: list[Any] | None,
        images: list[Any] | None,
        audio: list[Any] | None,
        videos: list[Any] | None,
        session_id: str | None,
        chat_options: ChatOptions | None = None,
        discovered_model: dict[str, Any] | None = None,
        exact: bool = False,
    ) -> Any:
        """Resolve a compatible model and provider-ready media payload.

        Manual/session pins remain the first choice. If that model cannot
        consume the turn safely, only enabled configured models that survive
        the ordinary budget/local gates are considered as a per-turn fallback;
        the user's durable pin is never rewritten.
        """
        configured = iter_configured_models(include_discovered_model(self._providers_config, discovered_model))
        selected = next(
            (entry for entry in configured if entry.runtime_id == selected_runtime_id),
            None,
        )
        if selected is None:
            raise MediaCapabilityError(
                f"Selected model {selected_runtime_id!r} is no longer configured"
            )
        selection = await select_media_model(
            selected,
            [selected] if exact or chat_options is not None else self._enabled_catalog(),
            messages=messages,
            files=files,
            images=images,
            audio=audio,
            videos=videos,
            video_frame_extractor=self._video_frame_extractor,
        )
        if selection.fell_back:
            elog(
                "router.media_fallback",
                session_id=session_id,
                selected=selected_runtime_id,
                fallback=selection.entry.runtime_id,
                native_modalities=sorted(selection.prepared.native_modalities),
            )
        if selection.prepared.extracted_files:
            elog(
                "router.media_text_extracted",
                session_id=session_id,
                model=selection.entry.runtime_id,
                files=selection.prepared.extracted_files,
            )
        return selection

    # ── turn ──────────────────────────────────────────────────────────

    @_provider_call
    async def generate(
        self,
        messages: list[dict[str, Any]],
        system: str | None = None,
        tools: list[dict[str, Any]] | None = None,
        on_status: Callable[[str], Awaitable[None]] | None = None,
        session_id: str | None = None,
        files: list[Any] | None = None,
        images: list[Any] | None = None,
        audio: list[Any] | None = None,
        videos: list[Any] | None = None,
    ) -> ModelResponse:
        decision = await self._resolve_entry_model(session_id)
        if not decision.primary_model:
            elog(
                "router.error",
                session_id=session_id,
                reason=decision.reason,
            )
            from openagent_core.core.public_errors import RunTurnError, PUBLIC_MESSAGES
            raise RunTurnError(PUBLIC_MESSAGES["model_not_configured"], code="model_not_configured")

        runtime_id = decision.primary_model
        exact = decision.reason == "resolved_run"
        if files or images or audio or videos:
            try:
                selection = await self._prepare_media_route(
                    selected_runtime_id=runtime_id,
                    messages=messages,
                    files=files,
                    images=images,
                    audio=audio,
                    videos=videos,
                    session_id=session_id,
                    chat_options=decision.chat_options,
                    discovered_model=decision.discovered_model,
                    exact=exact,
                )
            except MediaCapabilityError as exc:
                elog(
                    "router.media_error",
                    level="warning",
                    session_id=session_id,
                    selected=runtime_id,
                    error=str(exc),
                )
                _mark_no_capacity("media_incompatible")
                return ModelResponse(
                    content=f"Cannot process the attached media: {exc}",
                    stop_reason="error",
                    model=runtime_id,
                )
            runtime_id = selection.entry.runtime_id
            messages = selection.prepared.messages
            files = selection.prepared.files
            images = selection.prepared.images
            audio = selection.prepared.audio
            videos = selection.prepared.videos
        self._remember_pick(session_id, runtime_id)
        elog(
            "router.route",
            session_id=session_id,
            reason=decision.reason,
            model=runtime_id,
        )

        provider = self._get_team_provider(
            runtime_id, automatic=not exact and decision.reason != "session_pin",
            chat_options=decision.chat_options, discovered_model=decision.discovered_model, exact=exact,
        )
        if session_id:
            self._last_provider_by_session[session_id] = provider
        resp = await provider.generate(
            messages, system=system, tools=tools,
            on_status=on_status, session_id=session_id,
            files=files, images=images, audio=audio, videos=videos,
        )

        # Cost telemetry is recorded by the provider (TeamRouterProvider
        # .record_cost) — it is the one object EVERY path reaches, including
        # the model-pinned runs that bypass this dispatcher entirely.

        if not resp.model:
            resp.model = runtime_id
        return resp

    async def run_delegated(
        self,
        *,
        model_id: str,
        task: str,
        parent_session_id: str | None,
        pool: Any,
        db: Any,
    ) -> str:
        """SUPERSEDED — delegation now spawns a full child session.

        This method used to run the sub-agent as a bare ``provider.generate``
        with ``system=None`` (no framework/persona prompt — a vision §15
        violation) on a synthetic, non-persisted ``{parent}::sub::{model}``
        id. The delegation MCP (``mcp/servers/delegation/handlers.py``) now
        routes ``delegate_task`` through ``core.child_session.run_child_session``
        instead, so the sub-agent runs through the ordinary ``Agent.run``
        path: full two-layer prompt, full tools, and a real durable session
        row the user can navigate to and continue.

        The method is kept only so the ``hasattr(model, "run_delegated")``
        dispatcher-selection guard (agent.py / workflow/executor.py) is
        undisturbed; it should never be invoked. If it is, fail loudly
        rather than silently re-introduce the §15 violation.
        """
        raise NotImplementedError(
            "ModelDispatcher.run_delegated is superseded by "
            "core.child_session.run_child_session; delegation now spawns a "
            "full child session via the Agent, not a system-less provider call."
        )

    @_provider_call
    async def stream(
        self,
        messages: list[dict[str, Any]],
        system: str | None = None,
        tools: list[dict[str, Any]] | None = None,
        session_id: str | None = None,
        on_status: Callable[[str], Awaitable[None]] | None = None,
        files: list[Any] | None = None,
        images: list[Any] | None = None,
        audio: list[Any] | None = None,
        videos: list[Any] | None = None,
        on_final_answer: Callable[[dict[str, str] | None], Awaitable[None]] | None = None,
    ) -> AsyncIterator[str]:
        decision = await self._resolve_entry_model(session_id)
        if not decision.primary_model:
            elog(
                "router.stream.error",
                session_id=session_id,
                reason=decision.reason,
            )
            from openagent_core.core.public_errors import RunTurnError, PUBLIC_MESSAGES
            raise RunTurnError(PUBLIC_MESSAGES["model_not_configured"], code="model_not_configured")

        runtime_id = decision.primary_model
        exact = decision.reason == "resolved_run"
        if files or images or audio or videos:
            try:
                selection = await self._prepare_media_route(
                    selected_runtime_id=runtime_id,
                    messages=messages,
                    files=files,
                    images=images,
                    audio=audio,
                    videos=videos,
                    session_id=session_id,
                    chat_options=decision.chat_options,
                    discovered_model=decision.discovered_model,
                    exact=exact,
                )
            except MediaCapabilityError as exc:
                elog(
                    "router.stream.media_error",
                    level="warning",
                    session_id=session_id,
                    selected=runtime_id,
                    error=str(exc),
                )
                _mark_no_capacity("media_incompatible")
                yield f"Cannot process the attached media: {exc}"
                return
            runtime_id = selection.entry.runtime_id
            messages = selection.prepared.messages
            files = selection.prepared.files
            images = selection.prepared.images
            audio = selection.prepared.audio
            videos = selection.prepared.videos
        self._remember_pick(session_id, runtime_id)
        elog(
            "router.stream.route",
            session_id=session_id,
            reason=decision.reason,
            model=runtime_id,
        )

        # The provider opens its own usage sink and bills the turn — see
        # TeamRouterProvider.stream / .record_cost.
        provider = self._get_team_provider(
            runtime_id, automatic=not exact and decision.reason != "session_pin",
            chat_options=decision.chat_options, discovered_model=decision.discovered_model, exact=exact,
        )
        if session_id:
            self._last_provider_by_session[session_id] = provider
        async with aclosing(provider.stream(
            messages, system=system, tools=tools,
            on_status=on_status, session_id=session_id,
            files=files, images=images, audio=audio, videos=videos,
            on_final_answer=on_final_answer,
        )) as stream:
            async for chunk in stream:
                yield chunk
