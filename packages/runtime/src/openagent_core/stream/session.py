"""Long-lived stream session — the spine of the unified I/O protocol.

A :class:`StreamSession` owns inbound + outbound queues and the
coroutines that wire them to the agent core: a dispatch loop that
routes inbound events, an STT pump that turns audio into
``TextFinal(source="stt")``, and per-turn :class:`StreamTurnRunner`
tasks that emit token deltas (and optional TTS audio) back out. Barge-in
on a fresh text or :class:`Interrupt` cancels the in-flight turn.

Channel-agnostic: realtime adapters ferry events to/from the queues;
batched adapters push one :class:`TextFinal` and drain until
:class:`TurnComplete`. :meth:`run_one_shot` is the legacy single-turn
shim for callers that don't drive the queues themselves.
"""

from __future__ import annotations

import asyncio
from contextlib import AsyncExitStack
import logging
import tempfile
import weakref
from collections import defaultdict, deque
from dataclasses import dataclass, replace
from typing import Any, Awaitable, Callable

import json

from openagent_core.media import is_reasoning_status, parse_compaction_status
from openagent_core.voice.stt_base import BaseSTT
from openagent_core.voice.tts_base import BaseTTS
from openagent_core.core.identity_context import human_author
from openagent_core.core.on_behalf_context import OnBehalfIdentity
from openagent_core.core.logging import elog
from openagent_core.steering import continuation_input
from openagent_core.stream.events import (
    Attachment,
    AudioChunk,
    Event,
    Interrupt,
    OutAudioChunk,
    ContextReport,
    OutAudioEnd,
    OutAudioStart,
    OutError,
    OutReasoning,
    TURN_END_CANCELLED,
    TURN_END_COMPLETED,
    TURN_END_EMPTY,
    TURN_END_ERROR,
    OutTextDelta,
    OutTextFinal,
    OutToolStatus,
    SessionClose,
    SessionCompacted,
    SessionOpen,
    TextDelta,
    TextFinal,
    TurnComplete,
    VideoFrame,
    now_ms,
)

logger = logging.getLogger(__name__)


VIDEO_RING_SIZE = 8
SPEAKER_DRAIN_TIMEOUT = 20.0
# Upper bound on how long a barge-in waits for the cancelled turn to
# actually finish before detaching it. With a runner that honours
# cancellation this is never hit; it only guards against a provider that
# swallows the cancel — so one misbehaving model can't freeze the session.
BARGE_IN_DRAIN_TIMEOUT = 5.0
# How long to let a COOPERATIVELY-cancelled runtime turn finish on its own
# before falling back to a hard ``task.cancel()``. Cooperative cancel lets the
# runtime (agno) reach its next checkpoint, persist the interrupted run with
# its partial messages, and exit cleanly — so the next turn keeps context. For
# a streaming turn the next checkpoint is sub-second; this only bounds the wait
# when the model is parked in a long non-streaming call.
COOP_CANCEL_DRAIN_TIMEOUT = 4.0

# ``close`` waits this long for a running context measurement. Its worker
# finishes the read it began before the cancellation lands.
CONTEXT_REPORT_CLOSE_DRAIN = 2.0
_EMPTY_TURN_FALLBACK_TEXT = (
    "(No text response — the agent finished without producing any output. "
    "Please retry, and check the model/provider logs if this keeps happening.)"
)
_CANCELLED_TURN_FALLBACK_TEXT = (
    "(The turn was interrupted before a response was ready. Please retry.)"
)
_USE_CURRENT_TURN_INGRESS = object()
_PRINCIPAL_OF_INGRESS = object()

# How much of a message the session journal keeps.
_JOURNAL_USER_CHARS = 4000
_JOURNAL_ANSWER_CHARS = 8000


@dataclass(frozen=True, slots=True)
class _STTInput:
    """One trusted, per-utterance item on the streaming STT queue."""

    data: bytes
    end_of_utterance: bool
    execution_origin: Any
    ingress_identity: Any
    encoding: str = ""
    sample_rate: int = 0


def _same_execution_origin(left: Any, right: Any) -> bool:
    """Compare exact client hosts, including the Gateway registry identity."""

    if left is right:
        return True
    if left is None or right is None:
        return False
    return (
        getattr(left, "device_id", None) == getattr(right, "device_id", None)
        and getattr(left, "client_instance_id", None)
        == getattr(right, "client_instance_id", None)
        and getattr(left, "generation", None) == getattr(right, "generation", None)
        and getattr(left, "auth_epoch", 0) == getattr(right, "auth_epoch", 0)
        and getattr(left, "registry", None) is getattr(right, "registry", None)
    )


def _ingress_key(identity: Any) -> tuple[Any, ...]:
    """Return a stable, non-wire key for trusted per-connection ownership."""

    if identity is None:
        return ("internal",)
    device_id = getattr(identity, "device_id", None)
    connection_id = getattr(identity, "connection_id", None)
    if isinstance(device_id, str) and isinstance(connection_id, str):
        return (
            "gateway",
            device_id,
            connection_id,
            getattr(identity, "client_instance_id", None),
            getattr(identity, "auth_epoch", 0),
        )
    try:
        hash(identity)
    except (TypeError, ValueError):
        return ("opaque", id(identity))
    return ("value", identity)


def _same_ingress(left: Any, right: Any) -> bool:
    return _ingress_key(left) == _ingress_key(right)


def _ingress_device_id(identity: Any) -> str | None:
    """Return the authenticated device owner without trusting wire fields."""

    device_id = getattr(identity, "device_id", None)
    return device_id if isinstance(device_id, str) and device_id else None


def _ingress_auth_epoch(identity: Any) -> int:
    value = getattr(identity, "auth_epoch", 0)
    return value if type(value) is int and value >= 0 else 0


# Tool-name substring → resource category. Substring (not equality)
# because tool names embed the MCP server prefix differently across
# providers (``mcp__scheduler__add_task`` vs ``scheduler_add_task``).
_MCP_PREFIX_TO_RESOURCE: tuple[tuple[str, str], ...] = (
    ("scheduler", "scheduled_task"),
    ("workflow_manager", "workflow"),
    ("events_manager", "event"),
    ("mcp_manager", "mcp"),
    ("vault", "vault"),
)


class StreamSession:
    """Long-lived (client_id, session_id) bus.

    Construct once per session; call :meth:`start` to spin up the pumps,
    :meth:`push_in` to feed inbound events, ``await session.outbound.get()``
    to consume outbound. :meth:`close` shuts everything down.
    """

    # Long enough to merge the parts of one message that a client sends as a
    # burst, short enough that a single message does not visibly wait. A
    # follow-up that arrives later still joins a turn the model has not begun.
    DEFAULT_COALESCE_WINDOW_MS = 200

    def __init__(
        self,
        agent: Any,
        *,
        client_id: str,
        session_id: str,
        profile: str = "realtime",
        language: str | None = None,
        coalesce_window_ms: int | None = None,
        speak_enabled: bool = True,
        handle: str | None = None,
        on_behalf_identity: OnBehalfIdentity | None = None,
        client_kind: str | None = None,
        client_capabilities: dict[str, Any] | None = None,
        allow_local_attachment_paths: bool = False,
    ):
        self._agent = agent
        self._db = getattr(agent, "db", None)
        self.client_id = client_id
        self.session_id = session_id
        # The authenticated user handle (stable across the user's devices;
        # vision §11). Recorded as the per-message human author so the app
        # shows real identity instead of a generic "You" and multi-human /
        # bridge sessions attribute each message. ``None`` on handle-less
        # deployments → author stays unset (today's generic rendering).
        self.handle = handle
        # Authorization is intentionally not reconstructed from ``handle`` or
        # from a TextFinal author.  Only the gateway can supply this value,
        # after verifying the device certificate.  In-process operational
        # search fails closed when it is absent (ACP/local system runs).
        self.on_behalf_identity = on_behalf_identity
        # Synchronous, transport-neutral observer; it must never perform I/O.
        self.on_event = None
        self.client_kind = client_kind
        self.client_capabilities: dict[str, Any] = dict(client_capabilities or {})
        # Set only by the gateway from a verified internal bridge certificate;
        # never derived from the client-advertised capability map.
        self.allow_local_attachment_paths = bool(allow_local_attachment_paths)
        self.profile = profile
        self.language = language
        # ``0`` disables coalescing (legacy preempt-on-each-message);
        # STT/system messages always bypass it regardless.
        if coalesce_window_ms is None:
            coalesce_window_ms = self.DEFAULT_COALESCE_WINDOW_MS
        self.coalesce_window_ms = max(0, int(coalesce_window_ms))
        # When False, replies stay silent even if TTS resolved, including
        # replies to transcribed voice notes.
        self.speak_enabled = bool(speak_enabled)

        self.inbound: asyncio.Queue[Event] = asyncio.Queue()
        self.outbound: asyncio.Queue[Event] = asyncio.Queue()
        # Outbound frames share one session queue, but their transport owner is
        # frozen when each frame is published.  A second authenticated device
        # may open the same durable session while a turn is running; the
        # channel must not infer ownership from whichever websocket touched the
        # holder most recently.
        self._outbound_ingresses: dict[int, Any] = {}
        # Only the installed host publisher can bind a frame to an origin.
        # Weak frame references retain in-flight fences without extending the
        # lifetime of already discarded content.
        self._privacy_frames: dict[int, tuple] = {}

        self._stt: BaseSTT | None = None
        self._tts: BaseTTS | None = None

        self._stt_in: asyncio.Queue[_STTInput | None] = asyncio.Queue()
        # Ingress ownership is per utterance, not session state. A second
        # authenticated device sharing this durable session cannot append to
        # or terminate the first device's audio stream.
        self._stt_utterance_open = False
        self._stt_ingress_origin: Any = None
        self._stt_ingress_identity: Any = None
        self._stt_pump_task: asyncio.Task | None = None
        self._dispatch_task: asyncio.Task | None = None
        self._current_turn: asyncio.Task | None = None
        # Turns whose cancellation a misbehaving provider swallowed: held
        # here so they finish in the background without a "Task was
        # destroyed but it is pending" warning, and don't block barge-in.
        self._detached_turns: set[asyncio.Task] = set()
        # The context measurement that follows a turn. It is not part of the
        # turn: the turn task ends at ``TurnComplete``, so the next message
        # never waits for a measurement of the previous one. Only the task
        # held here may publish; the lock keeps one measurement per session on
        # the shared worker, because a cancelled one still drains there.
        self._context_report_task: asyncio.Task | None = None
        self._context_report_ingress: Any = None
        # Memory review after the answer (``learning/memory_review.py``). A
        # turn whose run took the session's mark sets the first to its own
        # ``TurnComplete`` frame and what a review needs; ``_publish`` reads it
        # for exactly that frame. The other two describe what this session
        # wrote to the journal since the last turn end it wrote there: whether
        # a user message is in it, and whether a frame carried protected
        # origins. Such a stretch is never replayed to a review, also when a
        # follow-up replaced the turn that showed the protected content; the
        # store's coordinator keeps the same by session id for the other
        # session objects of this conversation.
        # ``_memory_stretch`` counts those turn ends, and ``_memory_owed`` keeps
        # the turn whose own end frame was withheld (a stop, a follow-up): the
        # end that closes the same stretch carries it instead.
        # ``_memory_cut`` says the journal kept only the start of a user
        # message of this stretch, and ``_memory_keys`` who wrote its user
        # messages. A stretch that is cut, written by more than one principal
        # or protected is not left to a review: its turn gets the checkpoint.
        # Protected also means a turn that never ended, left in the journal by
        # a process that stopped: nothing is known of what it showed.
        self._memory_turn: tuple[Any, dict[str, Any]] | None = None
        self._memory_owed: dict[str, Any] | None = None
        self._memory_open = False
        self._memory_protected = False
        self._memory_stretch = 0
        self._memory_cut = False
        self._memory_keys: set[str | None] = set()
        self._context_report_lock: asyncio.Lock = asyncio.Lock()

        self._video_buffers: dict[tuple[tuple[Any, ...], str], deque[VideoFrame]] = defaultdict(
            lambda: deque(maxlen=VIDEO_RING_SIZE)
        )
        self._pending_attachments: list[tuple[Any, dict[str, Any]]] = []
        self._pending_burst: list[TextFinal] = []
        # Trusted gateway-origin metadata is kept out of the public Event wire.
        # The map follows each immutable TextFinal through the debounce buffer;
        # a newly-constructed merged event receives the common origin explicitly.
        self._event_origins: dict[int, Any] = {}
        self._event_ingresses: dict[int, Any] = {}
        # Set by the Gateway's live revocation callback. Queued events are
        # checked again at dispatch time so a frame accepted immediately
        # before the callback cannot start work after revocation.
        self._revoked_ingress_epochs: dict[str, int] = {}
        # The part of those that withdrew access (``revoke_ingress_device``):
        # a turn below one of these is left to no memory review.
        self._withdrawn_ingress_epochs: dict[str, int] = {}
        self._burst_timer: asyncio.Task | None = None
        # Serialises the dispatch-loop's TextFinal handler with the
        # burst-drain task. Without it, a fresh TextFinal arriving in
        # the gap between ``_pending_burst = []`` and the merged-turn
        # ``create_task`` would observe ``in_flight=False`` and dispatch
        # a duplicate turn onto the same ``_current_turn`` slot.
        self._dispatch_lock: asyncio.Lock = asyncio.Lock()
        # When True, the runner's terminal frames (``OutTextFinal`` +
        # ``TurnComplete``) are suppressed so the client UI keeps its
        # "Thinking…" indicator alive across a barge-in until the
        # follow-up turn lands.
        self._suppress_runner_completion: bool = False
        # ``_current_turn_msg`` is the TextFinal that triggered the
        # in-flight turn; the runner flips ``_current_turn_started`` on
        # the FIRST event from ``agent.run_stream`` (the engagement
        # signal — soonest reliable indicator that the prompt reached
        # the provider, post runtime arun). Cancels
        # before that point salvage the input back into the burst;
        # cancels after take the partial-commit path.
        self._current_turn_msg: TextFinal | None = None
        self._current_turn_origin: Any = None
        self._current_turn_ingress: Any = None
        # Process-local identity for the runner that currently owns this
        # session. A provider may swallow cancellation and outlive a barge-in;
        # its late frames must never inherit the replacement turn's ingress.
        self._current_turn_token: object | None = None
        self._current_turn_started: bool = False
        self._current_turn_answered = False
        # Reason for the active task cancellation currently being
        # orchestrated by ``_cancel_active_turn``. ``None`` means any
        # CancelledError escaping the runner was unexpected (for
        # example, a provider-side cancel leak) and should be
        # finalised into a terminal frame instead of leaving the
        # bridge collector stuck on "Thinking...".
        self._active_cancel_reason: str | None = None
        self._seq = 0
        self._closed = False
        # Status side-channel for run_one_shot callers.
        self._extra_status_cb: Callable[[str], Awaitable[None]] | None = None

        # ── Optional gateway hooks (set externally) ─────────────────────
        # Returning a non-None string from ``pre_dispatch_hook`` rejects
        # the turn with ``OutError(text=<that string>)`` + ``TurnComplete``.
        self.pre_dispatch_hook: (
            Callable[[TextFinal], Awaitable[str | None]] | None
        ) = None
        # Receives the resource categories tracked during the turn so
        # the gateway can broadcast ``resource_event`` frames.
        self.post_turn_hook: (
            Callable[[set[str]], Awaitable[None]] | None
        ) = None
        self._turn_resources: set[str] = set()

    def update_client_capabilities(
        self, client_kind: str | None, capabilities: dict[str, Any] | None,
    ) -> None:
        """Refresh additive rendering capabilities on reconnect/session-open."""
        self.client_kind = client_kind
        self.client_capabilities = dict(capabilities or {})

    def supports_client_capability(self, name: str, *, version: int = 1) -> bool:
        value = self.client_capabilities.get(name)
        if isinstance(value, bool):
            return value
        if isinstance(value, int):
            return value >= version
        return False

    # ── lifecycle ────────────────────────────────────────────────────

    async def start(
        self,
        *,
        stt_factory: Callable[[Any], Awaitable[BaseSTT | None]] | None = None,
        tts_factory: Callable[[Any], Awaitable[BaseTTS | None]] | None = None,
    ) -> None:
        """Resolve providers, spin up the pumps. Idempotent."""
        if self._dispatch_task is not None:
            return
        self._stt = await stt_factory(self._db) if stt_factory else None
        self._tts = await tts_factory(self._db) if tts_factory else None
        elog(
            "stream.session.start",
            session_id=self.session_id,
            client_id=self.client_id,
            profile=self.profile,
            stt=type(self._stt).__name__ if self._stt else None,
            tts=type(self._tts).__name__ if self._tts else None,
        )
        if self._stt is not None:
            self._stt_pump_task = asyncio.create_task(
                self._stt_pump(),
                name=f"stream-stt:{self.session_id}",
            )
        self._dispatch_task = asyncio.create_task(
            self._dispatch_loop(),
            name=f"stream-dispatch:{self.session_id}",
        )

    async def run_one_shot(
        self,
        text: str,
        *,
        attachments: list[dict] | None = None,
        speak: bool = False,
        tts_factory: Callable[[Any], Awaitable[BaseTTS | None]] | None = None,
        on_status: Callable[[str], Awaitable[None]] | None = None,
    ) -> dict[str, Any]:
        """Drive a single turn without using the inbound queue.

        Used by legacy callers (gateway MESSAGE handler, REST shims,
        batched bridges). Status frames also tee to ``on_status`` for
        callers keeping their existing side-channel.
        """
        await self._preempt_memory_review()
        # Lazy-resolve TTS for callers that skip :meth:`start`.
        if self._tts is None and not self._dispatch_task and tts_factory is not None:
            self._tts = await tts_factory(self._db)

        self._extra_status_cb = on_status
        try:
            runner = StreamTurnRunner(
                self._agent,
                self,
                tts=self._tts,
                language=self.language,
            )
            return await runner.run(
                text,
                client_id=self.client_id,
                session_id=self.session_id,
                attachments=attachments,
                speak=speak,
                author=human_author(self.handle, display=self.handle),
            )
        finally:
            self._extra_status_cb = None

    async def close(self) -> None:
        """Drain in-flight work and tear down the pumps."""
        if self._closed:
            return
        self._closed = True
        # Before anything is awaited: a measurement must not queue a frame on a
        # session that is closing.
        report = self._drop_context_report()
        await self._preempt_review()
        # The client is gone, the turns it completed are not: their memory
        # review outlives this session and starts when the agent is idle, like
        # any other. A new turn on the same session id still stops it.
        self._resume_memory_review()
        # Drop the buffered burst — the WS is going away.
        self._cancel_burst_timer()
        for pending in self._pending_burst:
            self._event_origins.pop(id(pending), None)
            self._event_ingresses.pop(id(pending), None)
        self._pending_burst = []
        self._outbound_ingresses.clear()
        await self._cancel_active_turn()
        if report is not None:
            # The shared worker drains an admitted measurement before the
            # cancellation lands; do not hold the close for a long one.
            await asyncio.wait({report}, timeout=CONTEXT_REPORT_CLOSE_DRAIN)
        if self._stt_pump_task is not None:
            await self._stt_in.put(None)
            try:
                await asyncio.wait_for(self._stt_pump_task, timeout=2.0)
            except (asyncio.TimeoutError, asyncio.CancelledError):
                self._stt_pump_task.cancel()
            except Exception as e:  # noqa: BLE001
                logger.debug("stt pump close error: %s", e)
        if self._dispatch_task is not None:
            self._dispatch_task.cancel()
            try:
                await self._dispatch_task
            except (asyncio.CancelledError, Exception):
                pass
        elog("stream.session.close", session_id=self.session_id)

    # ── inbound surface ─────────────────────────────────────────────

    async def push_in(
        self,
        evt: Event,
        *,
        execution_origin: Any = None,
        ingress_identity: Any = None,
    ) -> None:
        """Append an inbound event, optionally with trusted gateway origin.

        Neither trusted value is decoded from the wire. ``ingress_identity``
        always names the authenticated chat connection; ``execution_origin``
        exists only when that exact client currently advertises local tools.
        """
        ingress_device = _ingress_device_id(ingress_identity)
        if self._ingress_is_revoked(ingress_identity):
            elog(
                "stream.ingress.revoked_drop",
                level="warning",
                session_id=self.session_id,
                device_id=ingress_device,
            )
            return
        # Persist the user's first fact of the turn before dispatch.  The
        # journal is a best-effort witness (``_journal`` never raises), while
        # the trusted origin/ingress maps below keep routing and revocation
        # attached to the exact same event object.
        if isinstance(evt, TextFinal) and getattr(evt, "text", ""):
            self._review_epoch = object()
            memory_key = self._memory_key(ingress_identity)
            if memory_key:
                # Before this message is in the journal: what is there now?
                await self._check_memory_stretch()
            cut = len(evt.text) - _JOURNAL_USER_CHARS
            if await self._journal("user/message", {
                "text": evt.text[:_JOURNAL_USER_CHARS],
                # How much of the message the journal does not hold.
                **({"cut": cut} if cut > 0 else {}),
                # Witness written before dispatch. Only the admission
                # ledger can authenticate it as a particular run.
                "ingress_only": True,
                "run_id": getattr(getattr(ingress_identity, "turn_context", None), "request_id", None),
                "source": getattr(evt, "source", "") or "",
                "handle": self.handle or "",
                # Who wrote it, for the memory review: a review reads the
                # turns of one principal only.
                **({"memory_key": memory_key} if memory_key else {}),
            }):
                self._memory_open = True
                self._memory_keys.add(memory_key)
                if cut > 0:
                    self._memory_cut = True
            # The journal write yields. A live revocation may have installed a
            # barrier while it was in flight, so do not enqueue trusted state
            # from the now-stale socket afterwards.
            if self._ingress_is_revoked(ingress_identity):
                elog(
                    "stream.ingress.revoked_drop",
                    level="warning",
                    session_id=self.session_id,
                    device_id=ingress_device,
                )
                return
        if isinstance(evt, TextFinal):
            self._event_origins[id(evt)] = execution_origin
        elif isinstance(evt, TextDelta):
            # A promoted final/STT transcript must retain the connection that
            # supplied its source media.
            self._event_origins[id(evt)] = execution_origin
        elif isinstance(evt, AudioChunk):
            self._event_origins[id(evt)] = execution_origin
        if isinstance(evt, (TextFinal, TextDelta, AudioChunk, VideoFrame, Attachment, Interrupt)):
            self._event_ingresses[id(evt)] = ingress_identity
        await self.inbound.put(evt)

    def _ingress_is_revoked(self, identity: Any) -> bool:
        device_id = _ingress_device_id(identity)
        if device_id is None:
            return False
        blocked_epoch = self._revoked_ingress_epochs.get(device_id)
        return (
            blocked_epoch is not None
            and _ingress_auth_epoch(identity) < blocked_epoch
        )

    def allow_ingress_device(self, device_id: str, *, auth_epoch: int = 0) -> None:
        """Validate that a fresh ingress is newer than the revocation barrier.

        The barrier is intentionally retained so already-queued frames from an
        older socket remain denied even after a post-reactivation socket joins.
        """

        blocked_epoch = self._revoked_ingress_epochs.get(device_id)
        if blocked_epoch is not None and auth_epoch < blocked_epoch:
            raise PermissionError("device ingress authorization is stale")

    async def revoke_ingress_device(
        self,
        device_id: str,
        *,
        revocation_epoch: int | None = None,
        withdrawn: bool = True,
    ) -> bool:
        """Drop and cancel only work owned by one authenticated device.

        A durable session can be attached by several devices. Revocation must
        cancel A's active turn and buffered media without closing the shared
        holder or disturbing an unrelated turn/burst owned by B.

        ``withdrawn=False`` is for a host that closes a device's transports
        without having withdrawn its access: the device disconnected, or its
        membership could not be read. The work in progress is dropped all the
        same, but the memory of its turns stays with their review: the device
        is expected back.
        """

        affected = False
        every_epoch = revocation_epoch is None
        previous_epoch = self._revoked_ingress_epochs.get(device_id, -1)
        if revocation_epoch is None:
            revocation_epoch = max(1, previous_epoch + 1)
            owned_epochs = [
                _ingress_auth_epoch(identity)
                for identity in self._event_ingresses.values()
                if _ingress_device_id(identity) == device_id
            ]
            if _ingress_device_id(self._current_turn_ingress) == device_id:
                owned_epochs.append(_ingress_auth_epoch(self._current_turn_ingress))
            if _ingress_device_id(self._context_report_ingress) == device_id:
                owned_epochs.append(_ingress_auth_epoch(self._context_report_ingress))
            if owned_epochs:
                revocation_epoch = max(revocation_epoch, max(owned_epochs) + 1)
        revocation_epoch = max(previous_epoch, int(revocation_epoch))
        self._revoked_ingress_epochs[device_id] = revocation_epoch

        def is_revoked_owner(identity: Any) -> bool:
            return (
                _ingress_device_id(identity) == device_id
                and _ingress_auth_epoch(identity) < revocation_epoch
            )

        # The measurement of a finished turn still carries that turn's ingress.
        # Drop it before anything is awaited, so it cannot queue a frame for
        # the revoked device while this call waits for the dispatch lock.
        if (
            self._context_report_task is not None
            and is_revoked_owner(self._context_report_ingress)
            and self._drop_context_report() is not None
        ):
            affected = True
        # The memory review of a finished turn runs for that turn's device
        # too, on this conversation and on every other one of this owner in
        # the store. It goes only when access was withdrawn.
        if withdrawn:
            self._withdrawn_ingress_epochs[device_id] = max(
                self._withdrawn_ingress_epochs.get(device_id, -1), revocation_epoch)
            try:
                from openagent_core.learning.memory_review import revoke_device
                owner = self.handle or None
                if every_epoch:
                    # The host named no epoch: whatever this device has waiting
                    # goes, also what another conversation saw at a later epoch.
                    await revoke_device(self._memory_db(), device_id, None, owner=owner)
                await revoke_device(self._memory_db(), device_id, revocation_epoch, owner=owner)
            except Exception as e:  # noqa: BLE001 - revocation of the turn itself goes on
                logger.debug("memory review revocation failed: %s", type(e).__name__)

        async with self._dispatch_lock:
            kept_burst: list[TextFinal] = []
            for msg in self._pending_burst:
                ingress = self._event_ingresses.get(id(msg))
                if is_revoked_owner(ingress):
                    self._event_origins.pop(id(msg), None)
                    self._event_ingresses.pop(id(msg), None)
                    affected = True
                else:
                    kept_burst.append(msg)
            self._pending_burst = kept_burst
            if not kept_burst:
                self._cancel_burst_timer()

            before_attachments = len(self._pending_attachments)
            self._pending_attachments = [
                (owner, attachment)
                for owner, attachment in self._pending_attachments
                if not is_revoked_owner(owner)
            ]
            affected = affected or len(self._pending_attachments) != before_attachments

            for key in list(self._video_buffers):
                owner_key, _stream = key
                if (
                    len(owner_key) > 1
                    and owner_key[0] == "gateway"
                    and owner_key[1] == device_id
                    and (
                        len(owner_key) < 5
                        or not isinstance(owner_key[4], int)
                        or owner_key[4] < revocation_epoch
                    )
                ):
                    self._video_buffers.pop(key, None)
                    affected = True

            if is_revoked_owner(self._stt_ingress_identity):
                self._stt_utterance_open = False
                self._stt_ingress_origin = None
                self._stt_ingress_identity = None
                affected = True
                # Abort the live transducer so chunks from another device are
                # not consumed as the tail of the revoked utterance.
                if self._stt_pump_task is not None and not self._stt_pump_task.done():
                    self._stt_pump_task.cancel()
                    try:
                        await self._stt_pump_task
                    except (asyncio.CancelledError, Exception):
                        pass
                    queued = getattr(self._stt_in, "_queue", None)
                    if queued is not None:
                        kept_audio = [
                            item for item in queued
                            if item is None
                            or not is_revoked_owner(item.ingress_identity)
                        ]
                        queued.clear()
                        queued.extend(kept_audio)
                    if not self._closed and self._stt is not None:
                        self._stt_pump_task = asyncio.create_task(
                            self._stt_pump(),
                            name=f"stream-stt:{self.session_id}",
                        )

            if (
                self._current_turn is not None
                and not self._current_turn.done()
                and is_revoked_owner(self._current_turn_ingress)
            ):
                affected = True
                await self._cancel_active_turn(reason="device_revoked")
        return affected

    # ── session journal ─────────────────────────────────────────────
    #
    # Append-only, written DURING the turn. ``sessions.runs`` remains the
    # surface the model reads (and the runtime still owns it, written at turn
    # end); this is the record of what happened, for the client, for support,
    # and for anyone asking "what did it do at 14:32". Ordinary journal errors
    # are best-effort; an installed privacy fence remains authoritative.
    _JOURNALLED_TYPES = ("user/message", "assistant/message", "tool/status",
                         "turn/end", "error", "compaction")

    async def _journal(self, event_type: str, data: dict) -> int | None:
        db = (
            getattr(self._agent, "memory_db", None)
            or getattr(self._agent, "db", None)
        )
        append = getattr(db, "append_session_event", None)
        if append is None:
            return
        try:
            return await append(self.session_id, event_type, data)
        except Exception as e:  # noqa: BLE001
            from openagent_core.content_privacy import PrivacyFence, PrivacyConflict
            if isinstance(e, (PrivacyFence, PrivacyConflict)):
                raise
            logger.debug("session journal append failed (%s): %s", event_type, e)

    async def _preempt_review(self):
        from openagent_core.core.review_run import preempt
        self._review_epoch = object()
        task = getattr(self, "_review_task", None)
        self._review_task = None
        await preempt(task)

    def _memory_db(self):
        return (
            getattr(self._agent, "memory_db", None)
            or getattr(self._agent, "db", None)
        )

    def _memory_settings(self):
        from openagent_core.learning.memory_review import MemoryReviewSettings
        return MemoryReviewSettings.from_config(getattr(self._agent, "config", None))

    def _memory_key(self, ingress_identity: Any, principal: Any = _PRINCIPAL_OF_INGRESS) -> str | None:
        """The key of who writes a turn, or ``None`` when this session has no review.

        A session without an owner handle cannot start a review as anybody.
        """
        try:
            if not self.handle or not self._memory_settings().enabled:
                return None
            from openagent_core.learning.memory_review import review_key
            if principal is _PRINCIPAL_OF_INGRESS:
                # What ``_dispatch_turn`` will freeze for the turn of this message.
                context = getattr(ingress_identity, "turn_context", None)
                principal = (context.on_behalf_identity if context is not None
                             else self.on_behalf_identity)
            return review_key(self.handle, principal, ingress_identity)
        except Exception as e:  # noqa: BLE001 - the message is journalled without a key
            logger.debug("memory review key failed: %s", type(e).__name__)
            return None

    def _memory_access_withdrawn(self, turn: dict[str, Any]) -> bool:
        """Whether access was withdrawn from a device of this turn since it began.

        As this session was told, or as the store was by another conversation.
        A device whose transports were only closed keeps the review of its turn.
        """
        ingress = turn.get("ingress")
        device_id = _ingress_device_id(ingress)
        barrier = self._withdrawn_ingress_epochs.get(device_id) if device_id is not None else None
        if barrier is not None and _ingress_auth_epoch(ingress) < barrier:
            return True
        try:
            from openagent_core.learning.memory_review import device_revoked
            return device_revoked(self._memory_db(), ingress, turn.get("principal"),
                                  self.handle or None)
        except Exception as e:  # noqa: BLE001 - what cannot be asked is not reviewed
            logger.debug("memory review revocation check failed: %s", type(e).__name__)
            return True

    async def _preempt_memory_review(self) -> None:
        """A new request stops the memory reviews of this session id."""
        try:
            from openagent_core.learning.memory_review import preempt
            await preempt(self._memory_db(), self.session_id)
        except Exception as e:  # noqa: BLE001 - a review must not block a turn
            logger.debug("memory review preemption failed: %s", type(e).__name__)

    def _mark_memory_turn(self, turn_token: object | None, principal: Any,
                          ingress_identity: Any) -> dict[str, Any] | None:
        """Leave the memory of the turn that is starting to the review after it.

        Returns what the end of the turn needs, or ``None`` when this turn
        cannot be reviewed: the run then gets its in-turn checkpoint as on
        every other path. Writes nothing to the store.
        """
        try:
            from openagent_core.capabilities import procedure_read_only
            from openagent_core.learning.memory_review import (
                device_revoked, mark_turn, turn_context,
            )

            db = self._memory_db()
            if (
                # A runner that a newer turn replaced marks nothing for it.
                (turn_token is not None and self._current_turn_token is not turn_token)
                or self._closed
                # A review reads the journal: without the user's message there
                # it has nothing to read, and it reads nothing of a stretch
                # that holds an unfinished turn or a message cut short.
                or not self._memory_open
                or self._memory_cut
                or self._memory_protected
                or self._memory_turn_was_protected(written=False)
                or db is None
                or procedure_read_only()
                # No review is scheduled for a device the store knows access
                # was withdrawn from.
                or device_revoked(db, ingress_identity, principal, self.handle or None)
            ):
                return None
            key = self._memory_key(ingress_identity, principal)
            if key is None or self._memory_keys - {key}:
                # Nobody to review it as, or somebody else wrote into it too.
                return None
            # Before the mark, which binds itself to this task.
            context = turn_context()
            mark = mark_turn(db, self.session_id, key)
            if mark is None:
                return None
            return {"mark": mark, "key": key, "context": context,
                    "principal": principal, "ingress": ingress_identity,
                    "stretch": self._memory_stretch}
        except Exception as e:  # noqa: BLE001
            logger.debug("memory review mark failed: %s", type(e).__name__)
            return None

    def _settle_memory_turn(self, turn: dict[str, Any] | None) -> dict[str, Any] | None:
        """At the end of a turn: what a review of it needs, if its run took the mark.

        However the turn ended: its run carried the marker in place of the
        checkpoint, so what the user wrote is owed to a review either way.
        """
        if not turn:
            return None
        try:
            from openagent_core.learning.memory_review import settle_mark
            taken, saved = settle_mark(self._memory_db(), self.session_id, turn["mark"])
        except Exception as e:  # noqa: BLE001
            logger.debug("memory review settle failed: %s", type(e).__name__)
            return None
        return {**turn, "saved": saved} if taken else None

    async def _check_memory_stretch(self) -> None:
        """Once per conversation and process: a turn that never ended counts as protected."""
        try:
            from openagent_core.learning.memory_review import check_stretch
            await check_stretch(self._memory_db(), self.session_id)
        except Exception as e:  # noqa: BLE001 - what cannot be checked is not reviewed
            logger.debug("memory review stretch check failed: %s", type(e).__name__)
            self._memory_protected = True

    def _memory_turn_was_protected(self, *, written: bool) -> bool:
        """Whether any session object of this id showed protected content in this turn."""
        try:
            from openagent_core.learning.memory_review import end_of_turn
            return end_of_turn(self._memory_db(), self.session_id, written=written)
        except Exception as e:  # noqa: BLE001
            logger.debug("memory review protection check failed: %s", type(e).__name__)
            return False

    def _schedule_memory_review(self, turn: dict[str, Any], *, parked: bool = False) -> None:
        try:
            from openagent_core.learning.memory_review import schedule
            settings = self._memory_settings()
            if not settings.enabled:
                return
            schedule(
                agent=self._agent, db=self._memory_db(), session_id=self.session_id,
                key=turn["key"], settings=settings, principal=turn.get("principal"),
                ingress=turn.get("ingress"), owner=self.handle or None,
                context=turn.get("context"), parked=parked,
            )
        except Exception as e:  # noqa: BLE001
            logger.debug("memory review scheduling failed: %s", type(e).__name__)

    def _resume_memory_review(self) -> None:
        """No request is being answered on this session: its reviews may start."""
        try:
            from openagent_core.learning.memory_review import resume
            resume(self._memory_db(), self.session_id)
        except Exception as e:  # noqa: BLE001
            logger.debug("memory review resume failed: %s", type(e).__name__)

    async def _maybe_review_turn(self, reason: str, end_seq: int | None) -> None:
        """Hand the turn that just ended to the review fork, if it is on.

        The transcript comes from the journal — the events written DURING the
        turn — rather than from ``sessions.runs``. Two reasons. The journal is
        already the record of what happened, so the reviewer reads the same
        thing a person investigating would read; and ``runs`` is the model's
        surface, which the runtime is rewriting at exactly this moment.

        Everything here is swallowed. The turn is over and the user is reading
        the answer: a reviewer that breaks the next turn would have traded the
        product for the library.
        """
        try:
            from openagent_core.core.config import skills_settings
            from openagent_core.core.skill_review import schedule_review, should_review

            settings = skills_settings(getattr(self._agent, "config", None) or {})
            if not end_seq or not should_review(settings, reason=reason):
                return

            db = (
                getattr(self._agent, "memory_db", None)
                or getattr(self._agent, "db", None)
            )
            epoch = getattr(self, "_review_epoch", None)
            messages = []
            transcript = await self._turn_transcript(db, end_seq, messages)
            if not transcript.strip():
                return

            if epoch is not getattr(self, "_review_epoch", None):
                return
            # A newer request can also arrive while an older reviewer drains.
            from openagent_core.core.review_run import preempt
            previous = getattr(self, "_review_task", None)
            self._review_task = None
            await preempt(previous)
            if getattr(self, "_closed", False) or epoch is not getattr(self, "_review_epoch", None):
                return
            self._review_task = schedule_review(
                messages=messages,
                agent=self._agent,
                db=db,
                parent_session_id=self.session_id,
                transcript=transcript,
                settings=settings,
                parent_model=getattr(self._agent, "current_model_id", None),
            )
        except Exception as e:  # noqa: BLE001
            logger.debug("skill review scheduling failed: %s", type(e).__name__)

    async def _turn_transcript(self, db, end_seq: int, messages=None) -> str:
        """The journal of the turn that just ended, rendered as plain text.

        Walks back to the previous ``turn/end`` and takes everything after it:
        that is this turn and no more. Sending the whole session would make
        every review of a long conversation re-read the same history, and the
        question being asked ("did THIS turn teach anything") is about the
        last stretch, not the whole thread.
        """
        listing = getattr(db, "list_session_events", None)
        if listing is None:
            return ""
        # Read through this exact end marker, even if another turn has begun.
        # Allow one extra row for the previous boundary. Skip incomplete evidence.
        after = max(0, end_seq - 401)
        events = await listing(self.session_id, after_seq=after, limit=end_seq - after)
        if (not events or events[-1].get("seq") != end_seq
                or events[-1].get("type") != "turn/end"
                or (events[-1].get("data") or {}).get("reason") != "completed"):
            return ""
        start = 0
        for i in range(len(events) - 2, -1, -1):
            if events[i].get("seq") != end_seq - (len(events) - 1 - i):
                return ""
            if events[i].get("type") == "turn/end":
                start = i + 1
                break
        if not start and (len(events) != end_seq or end_seq > 400):
            return ""

        # A dropped append need not leave a sequence gap. Two inbound messages
        # can be a burst or a lost end marker. Neither proves a single turn.
        turn = events[start:]
        if (turn[0].get("type") != "user/message"
                or any(row.get("type") == "user/message" for row in turn[1:])):
            return ""
        parts: list[str] = []
        for e in turn:
            kind = e.get("type")
            data = e.get("data") or {}
            roles = {"user/message": "user", "assistant/message": "assistant", "tool/status": "tool", "error": "tool"}
            if messages is not None and kind in roles:
                messages.append({"role": roles[kind], "content": str(data.get("text") or "")})
            if kind == "user/message":
                parts.append("UTENTE: " + str(data.get("text") or ""))
            elif kind == "assistant/message":
                parts.append("AGENT: " + str(data.get("text") or ""))
            elif kind == "tool/status":
                parts.append("TOOL: " + str(data.get("text") or "")[:1200])
            elif kind == "error":
                parts.append("ERRORE: " + str(data.get("text") or ""))
        return "\n\n".join(p for p in parts if p.strip())

    def has_active_turn(self) -> bool:
        """True iff a turn is running or a burst is buffered to dispatch.

        The gateway consults this so a COMMAND ``stop`` / lifecycle wipe
        can report honestly ("Stopped" vs "Nothing running.") and decide
        whether injecting an :class:`Interrupt` into this live session is
        worthwhile. A turn buffered in ``_pending_burst`` but not yet
        dispatched still counts — a ``stop`` issued inside the coalesce
        window must drop it, otherwise the merged turn would still fire.
        """
        if self._current_turn is not None and not self._current_turn.done():
            return True
        return bool(self._pending_burst)

    async def detach_turn_observer(self) -> None:
        """Stop the current reader of an independently owned execution.

        For transports whose stream task only observes a durable run. The
        runtime owns cancellation by run ID, including any steering decision.
        """
        observer = self._current_turn
        async with self._dispatch_lock:
            if observer is not None and observer is self._current_turn:
                await self._cancel_active_turn(reason="detach", cancel_execution=False)

    def next_seq(self) -> int:
        self._seq += 1
        return self._seq

    def take_outbound_ingress(self, evt: Event) -> Any:
        """Return and forget the trusted transport owner of ``evt``."""

        return self._outbound_ingresses.pop(id(evt), None)

    def outbound_origins(self, evt: Event) -> tuple:
        """Read host-bound origins for a frame owned by this stream."""
        entry = self._privacy_frames.get(id(evt))
        return entry[4] if entry is not None and entry[0]() is evt else ()

    async def authorize_outbound(self, evt: Event) -> None:
        """Recheck a dequeued frame immediately before each transport attempt."""
        entry = self._privacy_frames.get(id(evt))
        if entry is not None and entry[0]() is evt:
            await entry[1].origins_for_execution(entry[2], entry[3])

    def release_outbound(self, evt: Event) -> None:
        """Forget a frame only after delivery or an authoritative discard."""
        entry = self._privacy_frames.get(id(evt))
        if entry is not None and entry[0]() is evt:
            self._privacy_frames.pop(id(evt), None)

    def purge_outbound(self, request) -> int:
        """Purge exact pending origins; mixed or in-flight copies block receipt.

        The host enqueues its durable revocation fence before calling this API.
        This operation is synchronous on the owning event loop; it preserves
        human and unmatched frames and never guesses a partition of mixed text.
        """
        from openagent_core.content_privacy import PrivacyRequest, PrivacyConflict, PrivacyFence
        if not isinstance(request, PrivacyRequest) or request.operation != 'redact':
            raise ValueError('A typed redaction request is required')
        queued = {id(event) for event in self.outbound._queue}
        remove = set()
        for identity, entry in tuple(self._privacy_frames.items()):
            event, origins = entry[0](), entry[4]
            if event is None:
                self._privacy_frames.pop(identity, None)
                continue
            matching = tuple(origin for origin in origins if request.matches(origin))
            if not matching:
                continue
            if len(matching) != len(origins) or any(
                    request.subjects and (not origin.subjects or not set(origin.subjects) <= set(request.subjects))
                    for origin in matching):
                raise PrivacyConflict('Pending mixed output has no exact customer partition')
            if identity not in queued:
                raise PrivacyFence('A matching outbound frame is still in flight')
            remove.add(identity)
        retained = deque(event for event in self.outbound._queue if id(event) not in remove)
        self.outbound._queue.clear()
        self.outbound._queue.extend(retained)
        for identity in remove:
            self._privacy_frames.pop(identity, None)
            self._outbound_ingresses.pop(identity, None)
        return len(remove)

    # ── publishing helper for the turn runner ───────────────────────

    async def _publish(
        self,
        evt: Event,
        *,
        ingress_identity: Any = _USE_CURRENT_TURN_INGRESS,
    ) -> None:
        # Suppress the cancelled turn's terminal frames when a
        # follow-up turn is on the way — keeps the client's
        # "Thinking…" / streaming bubble alive across the gap.
        # Intermediate deltas + tool status still flow.
        if self._suppress_runner_completion and isinstance(
            evt, (OutTextFinal, TurnComplete)
        ):
            return
        from openagent_core.runtime import current_runtime, current_execution_context, current_run_id
        from openagent_core.content_privacy import ToolResultPrivacyPublisher
        runtime, context, run_id = current_runtime(), current_execution_context(), current_run_id()
        publisher = runtime.service(ToolResultPrivacyPublisher) if runtime is not None else None
        origins = ()
        if publisher is not None and context is not None and run_id is not None:
            # The public publisher checks the admitted identity and current
            # source fence before a transport or observer receives this frame.
            if context.session_id != self.session_id:
                from openagent_core.content_privacy import PrivacyConflict
                raise PrivacyConflict('Protected stream context belongs to a different session')
            origins = await publisher.origins_for_execution(context, run_id)
            if origins:
                from openagent_core.content_privacy import PrivacyFence
                if not isinstance(evt, (OutTextDelta, OutTextFinal, OutToolStatus, OutError,
                                        TurnComplete, SessionCompacted, OutReasoning, ContextReport)):
                    raise PrivacyFence('Protected media output requires an attested managed sink')
                if isinstance(evt, OutTextFinal) and (evt.attachments or any(
                        part.get('kind') != 'text' for part in evt.parts) or
                        (evt.final_answer and (evt.final_answer.get('attachments') or any(
                            part.get('kind') != 'text' for part in evt.final_answer.get('parts', ()))))):
                    raise PrivacyFence('Protected rich output requires an attested managed sink')
                self._privacy_frames = {identity: entry for identity, entry in self._privacy_frames.items()
                                        if entry[0]() is not None}
                self._privacy_frames[id(evt)] = (weakref.ref(evt), publisher, context, run_id, origins)
                self._memory_protected = True
                try:
                    from openagent_core.learning.memory_review import note_protected
                    note_protected(self._memory_db(), self.session_id)
                except Exception as e:  # noqa: BLE001 - this session's own flag still holds
                    logger.debug("memory review protection note failed: %s", type(e).__name__)
        # ``outbound`` is intentionally unbounded, so queueing the
        # frame never needs to suspend. Enqueue FIRST, synchronously:
        # if the current task is cancellation-poisoned by a provider
        # leak, the bridge/web collector still sees the terminal frame
        # and can clear "Thinking..." before any follow-up callback
        # await (status tee, post_turn_hook) has a chance to trip over
        # the cancellation.
        if ingress_identity is _USE_CURRENT_TURN_INGRESS:
            ingress_identity = self._current_turn_ingress
        if ingress_identity is not None:
            self._outbound_ingresses[id(evt)] = ingress_identity
        observer = getattr(self, "on_event", None)
        if observer is not None and not origins:
            try:
                observer(evt)
            except Exception:
                logger.exception("stream observer failed")
        self.outbound.put_nowait(evt)
        # Journal AFTER the frame is queued, never before: the client's copy
        # must not wait on a disk write, and a journal that is behind by
        # milliseconds is still a journal. Deltas are deliberately not written
        # — they are re-derivable from the final message and would be the bulk
        # of the volume.
        if isinstance(evt, OutTextFinal):
            from openagent_core.memory.artifacts import public_attachment_ref

            answer = evt.text or ""
            await self._journal("assistant/message", {
                "text": answer[:_JOURNAL_ANSWER_CHARS],
                # How much of the answer the journal does not hold.
                **({"cut": len(answer) - _JOURNAL_ANSWER_CHARS}
                   if len(answer) > _JOURNAL_ANSWER_CHARS else {}),
                "model": getattr(evt, "model", None) or "",
                "attachments": [
                    public_attachment_ref(a) for a in (evt.attachments or ())
                ][:20],
                "parts": [
                    (
                        {
                            **dict(part),
                            "attachment": public_attachment_ref(part["attachment"]),
                        }
                        if part.get("kind") == "attachment"
                        and isinstance(part.get("attachment"), dict)
                        else dict(part)
                    )
                    for part in (evt.parts or ())
                ][:100],
                "final_answer": evt.final_answer,
            })
        elif isinstance(evt, TurnComplete):
            epoch = getattr(self, "_review_epoch", None)
            memory_turn = None
            if self._memory_turn is not None and self._memory_turn[0] is evt:
                memory_turn = self._memory_turn[1]
                self._memory_turn = None
            elif self._memory_owed is not None:
                memory_turn = self._memory_owed
            self._memory_owed = None
            if memory_turn is not None and memory_turn.get("stretch") != self._memory_stretch:
                # Its user message is behind an earlier turn end.
                memory_turn = None
            if self._memory_protected or self._memory_turn_was_protected(written=False):
                memory_turn = None
            if memory_turn is not None and self._memory_access_withdrawn(memory_turn):
                # Access was withdrawn from its device while the turn ran:
                # nothing reviews it.
                memory_turn = None
            if memory_turn is not None and self._memory_keys - {memory_turn["key"]}:
                # Somebody else wrote into the stretch after the turn was
                # marked: a review of one principal reads none of it.
                memory_turn = None
            end_seq = await self._journal("turn/end", {
                "reason": evt.reason,
                "error": (evt.error or "")[:500],
                # The run of this turn left its memory to a review of this
                # principal's turns, and whether the model saved in the turn.
                **({"memory_review": memory_turn["key"]} if memory_turn is not None else {}),
                **({"memory_saved": True} if memory_turn is not None and memory_turn.get("saved") else {}),
            })
            if end_seq:
                # The journal has its boundary: what follows is a new stretch.
                self._memory_open = False
                self._memory_protected = False
                self._memory_cut = False
                self._memory_keys = set()
                self._memory_turn_was_protected(written=True)
                self._memory_stretch += 1
            idle = epoch is getattr(self, "_review_epoch", None)
            if idle:
                await self._maybe_review_turn(evt.reason, end_seq)
            if memory_turn is not None and end_seq:
                # With a request already on its way the review is only
                # recorded: the turn of that request releases it when it ends.
                self._schedule_memory_review(memory_turn, parked=not idle)
            if idle or self._closed:
                self._resume_memory_review()
        elif isinstance(evt, OutToolStatus):
            await self._journal("tool/status", {"text": (evt.text or "")[:4000]})
        elif isinstance(evt, OutError):
            await self._journal("error", {"text": (evt.text or "")[:2000]})
        elif isinstance(evt, SessionCompacted):
            await self._journal("compaction", {
                "phase": evt.phase,
                "folded_runs": evt.folded_runs,
                "tokens_before": evt.tokens_before,
                "tokens_after": evt.tokens_after,
            })
        if isinstance(evt, OutToolStatus):
            if self.post_turn_hook is not None:
                self._track_tool_prefix(evt.text)
            if self._extra_status_cb is not None:
                try:
                    await self._extra_status_cb(evt.text)
                except Exception as e:  # noqa: BLE001
                    logger.debug("extra_status_cb raised: %s", e)
        elif isinstance(evt, TurnComplete) and self.post_turn_hook is not None:
            # Reset BEFORE invoking so a hook crash can't poison
            # the next turn's accumulator.
            seen = self._turn_resources
            self._turn_resources = set()
            try:
                await self.post_turn_hook(seen)
            except Exception as e:  # noqa: BLE001
                logger.warning("post_turn_hook raised: %s", e)

    def _track_tool_prefix(self, status_text: str) -> None:
        try:
            data = json.loads(status_text)
        except (ValueError, TypeError):
            return
        if not isinstance(data, dict):
            return
        # API-native wire shape uses ``tool_name``.
        tool = data.get("tool_name")
        if not isinstance(tool, str):
            return
        for needle, resource in _MCP_PREFIX_TO_RESOURCE:
            if needle in tool:
                self._turn_resources.add(resource)

    # ── dispatch loop ───────────────────────────────────────────────

    async def _dispatch_loop(self) -> None:
        try:
            while not self._closed:
                evt = await self.inbound.get()
                await self._dispatch(evt)
        except asyncio.CancelledError:
            return
        except Exception as e:  # noqa: BLE001
            logger.exception("stream dispatch loop crashed: %s", e)

    async def _dispatch(self, evt: Event) -> None:
        ingress = self._event_ingresses.get(id(evt))
        if self._ingress_is_revoked(ingress):
            self._event_origins.pop(id(evt), None)
            self._event_ingresses.pop(id(evt), None)
            return
        if isinstance(evt, AudioChunk):
            # The STT pump promotes utterance finals to
            # ``TextFinal(source="stt")`` and re-feeds them through
            # this dispatch.
            origin = self._event_origins.pop(id(evt), None)
            ingress = self._event_ingresses.pop(id(evt), None)
            if self._stt is None:
                return
            if evt.data:
                if not self._stt_utterance_open:
                    self._stt_utterance_open = True
                    self._stt_ingress_origin = origin
                    self._stt_ingress_identity = ingress
                elif not _same_ingress(ingress, self._stt_ingress_identity):
                    # Never mix audio or accept EOS from another authenticated
                    # host. The other client may start after this utterance's
                    # legitimate owner closes it.
                    elog(
                        "stream.stt.origin_conflict",
                        level="warning",
                        session_id=self.session_id,
                        action="chunk_rejected",
                    )
                    return
                await self._stt_in.put(_STTInput(
                    data=evt.data,
                    end_of_utterance=False,
                    execution_origin=self._stt_ingress_origin,
                    ingress_identity=self._stt_ingress_identity,
                    encoding=evt.encoding,
                    sample_rate=evt.sample_rate,
                ))
            if evt.end_of_speech:
                if not self._stt_utterance_open:
                    return
                if not _same_ingress(ingress, self._stt_ingress_identity):
                    elog(
                        "stream.stt.origin_conflict",
                        level="warning",
                        session_id=self.session_id,
                        action="end_of_speech_rejected",
                    )
                    return
                await self._stt_in.put(_STTInput(
                    data=b"",
                    end_of_utterance=True,
                    execution_origin=self._stt_ingress_origin,
                    ingress_identity=self._stt_ingress_identity,
                ))
                self._stt_utterance_open = False
                self._stt_ingress_origin = None
                self._stt_ingress_identity = None
            return

        if isinstance(evt, VideoFrame):
            ingress = self._event_ingresses.pop(id(evt), None)
            ring = self._video_buffers[(_ingress_key(ingress), evt.stream)]
            ring.append(evt)
            # First frame after an empty ring (initial OR post-snapshot
            # reset) — log once per visible stream activation, not per tick.
            if len(ring) == 1:
                elog(
                    "stream.video.frame_in",
                    session_id=self.session_id,
                    stream=evt.stream,
                    bytes=len(evt.image_bytes),
                    width=evt.width,
                    height=evt.height,
                )
            return

        if isinstance(evt, TextDelta):
            # Promote ``final=True`` deltas to a TextFinal turn trigger;
            # interim deltas are UI-only (typed-text preview).
            if evt.final and evt.text:
                promoted = TextFinal(
                    session_id=self.session_id,
                    seq=self.next_seq(),
                    ts_ms=evt.ts_ms or now_ms(),
                    text=evt.text,
                    source="user_typed",
                )
                origin = self._event_origins.pop(id(evt), None)
                ingress = self._event_ingresses.pop(id(evt), None)
                self._event_origins[id(promoted)] = origin
                self._event_ingresses[id(promoted)] = ingress
                await self._on_user_turn_complete(
                    promoted,
                    execution_origin=origin,
                    ingress_identity=ingress,
                )
            self._event_origins.pop(id(evt), None)
            self._event_ingresses.pop(id(evt), None)
            return

        if isinstance(evt, TextFinal):
            await self._on_user_turn_complete(
                evt, execution_origin=self._event_origins.pop(id(evt), None),
                ingress_identity=self._event_ingresses.pop(id(evt), None),
            )
            return

        if isinstance(evt, Attachment):
            ingress = self._event_ingresses.pop(id(evt), None)
            turn_context = getattr(ingress, "turn_context", None)
            allow_local_attachment_paths = (
                bool(turn_context.allow_local_attachment_paths)
                if turn_context is not None
                else self.allow_local_attachment_paths
            )
            attachment = {
                "type": evt.kind,
                "path": evt.path,
                "filename": evt.filename,
                "mime_type": evt.mime_type,
                "artifact_id": evt.artifact_id,
                "artifact_link_id": evt.artifact_link_id,
                "size_bytes": evt.size_bytes,
                "sha256": evt.sha256,
                "url": evt.url,
            }
            if (
                attachment["path"]
                and not attachment["artifact_id"]
                and not allow_local_attachment_paths
            ):
                # Defence in depth for callers that bypass Gateway dispatch
                # (tests/custom adapters).  The gateway normally either
                # rejects this path or replaces it with a CAS ref first.
                await self.outbound.put(OutError(
                    session_id=self.session_id,
                    seq=self.next_seq(),
                    ts_ms=now_ms(),
                    text="Local attachment paths require a trusted bridge or upload",
                ))
                return
            self._pending_attachments.append((
                ingress,
                {
                    key: value
                    for key, value in attachment.items()
                    if value is not None
                },
            ))
            return

        if isinstance(evt, Interrupt):
            interrupted_ingress = self._event_ingresses.pop(id(evt), None) or self._current_turn_ingress
            # Lock matches ``_on_user_turn_complete`` — prevents the
            # burst-drain task from dispatching a stale turn during the
            # cancel. No completion-suppression: nothing follows.
            async with self._dispatch_lock:
                self._cancel_burst_timer()
                for pending in self._pending_burst:
                    self._event_origins.pop(id(pending), None)
                    self._event_ingresses.pop(id(pending), None)
                self._pending_burst = []
                # A stop also ends what a finished turn left pending: its
                # measurement would describe a conversation the caller is
                # stopping, resetting or clearing. The turn stopped below
                # starts none.
                self._drop_context_report()
                # A task cancelled before its first instruction never reaches
                # the runner's finally block. Own the explicit stop boundary
                # here so every batched observer terminates, including that
                # case and a provider that outlives its bounded drain.
                await self._cancel_active_turn(reason=evt.reason, suppress_completion=True)
                await self._publish(TurnComplete(
                    session_id=self.session_id, seq=self.next_seq(), ts_ms=now_ms(),
                    reason=TURN_END_CANCELLED,
                ), ingress_identity=interrupted_ingress)
            return

        if isinstance(evt, SessionOpen):
            # Channel adapter owns SessionOpen — ignore here so a stray
            # frame can't reset session state.
            return

        if isinstance(evt, SessionClose):
            await self.close()
            return

        logger.debug("stream.session: unhandled inbound %s", type(evt).__name__)

    # ── STT pump ────────────────────────────────────────────────────

    async def _stt_pump(self) -> None:
        """Drive the streaming STT transducer.

        Critical: chunks feed ``stt.stream(...)`` as a LIVE async
        iterator (not pre-buffered). This is what delivers the
        streaming-STT TTFA win — Deepgram sees bytes the instant the
        client produces them and can commit a final inside the user's
        last syllable. A pre-buffered iterator works too but caps
        latency at VAD silence detection.

        ``None`` closes the pump; each ``_STTInput`` otherwise carries its
        trusted utterance origin.  A terminal input ends only that exact
        origin's utterance.
        """
        assert self._stt is not None
        while not self._closed:
            first = await self._stt_in.get()
            if first is None:
                return
            if first.end_of_utterance:
                continue  # stray EOS between utterances
            if (
                self._ingress_is_revoked(first.ingress_identity)
            ):
                continue

            utterance_origin = first.execution_origin
            utterance_ingress = first.ingress_identity
            utterance_encoding = first.encoding or "webm"
            # PCM needs sample_rate for the WAV header / Deepgram params;
            # ``None`` falls through to vendor defaults (16000).
            utterance_sample_rate = first.sample_rate or None

            async def _live_audio(_first: _STTInput = first):
                yield _first.data
                while True:
                    piece = await self._stt_in.get()
                    if piece is None or piece.end_of_utterance:
                        return
                    if (
                        self._ingress_is_revoked(piece.ingress_identity)
                    ):
                        continue
                    if not _same_ingress(piece.ingress_identity, utterance_ingress):
                        # Ingress rejects this already; retain a defensive
                        # boundary in the consumer so a future producer cannot
                        # reintroduce mixed-device audio.
                        elog(
                            "stream.stt.origin_conflict",
                            level="error",
                            session_id=self.session_id,
                            action="queued_chunk_rejected",
                        )
                        continue
                    yield piece.data

            try:
                async for ev in self._stt.stream(
                    _live_audio(),
                    language=self.language,
                    encoding=utterance_encoding,
                    sample_rate=utterance_sample_rate,
                ):
                    if (
                        self._ingress_is_revoked(utterance_ingress)
                    ):
                        break
                    if ev.kind == "final" and ev.text.strip():
                        promoted = TextFinal(
                            session_id=self.session_id,
                            seq=self.next_seq(),
                            ts_ms=now_ms(),
                            text=ev.text.strip(),
                            source="stt",
                        )
                        self._event_origins[id(promoted)] = utterance_origin
                        self._event_ingresses[id(promoted)] = utterance_ingress
                        # Tee to outbound so the universal app can show
                        # the recognised user line without a REST round-trip.
                        await self._publish(
                            promoted, ingress_identity=utterance_ingress,
                        )
                        await self.inbound.put(promoted)
                    elif ev.kind == "partial" and ev.text:
                        await self._publish(OutTextDelta(
                            session_id=self.session_id,
                            seq=self.next_seq(),
                            ts_ms=now_ms(),
                            text=f"[partial] {ev.text}",
                        ), ingress_identity=utterance_ingress)
            except asyncio.CancelledError:
                return
            except Exception as e:  # noqa: BLE001
                logger.warning("stream stt pump error: %s", e)

    # ── turn dispatch + barge-in ────────────────────────────────────

    async def _on_user_turn_complete(
        self,
        msg: TextFinal,
        *,
        execution_origin: Any = None,
        ingress_identity: Any = None,
    ) -> None:
        await self._preempt_review()
        await self._preempt_memory_review()
        # The dispatch lock serialises this with the burst-drain task —
        # see ``_dispatch_lock`` field comment.
        async with self._dispatch_lock:
            # Voice / system messages preempt immediately (matches the
            # voice-call UX where the model stops the instant the user
            # speaks). A typed burst already buffered when STT lands
            # folds into the same merged turn so "typed X then said Y"
            # doesn't split.
            if msg.source != "user_typed":
                self._cancel_burst_timer()
                if self._pending_burst:
                    pending = self._pending_burst
                    origins = [self._event_origins.pop(id(m), None) for m in pending]
                    ingresses = [self._event_ingresses.pop(id(m), None) for m in pending]
                    # Never merge input from two client machines/instances.
                    # Flush the older burst first, then dispatch this voice turn
                    # under its independently frozen origin.
                    if any(
                        not _same_execution_origin(origin, execution_origin)
                        or not _same_ingress(ingress, ingress_identity)
                        for origin, ingress in zip(origins, ingresses)
                    ):
                        self._pending_burst = []
                        await self._dispatch_turn(
                            self._merge_burst(pending),
                            execution_origin=origins[0] if origins else None,
                            ingress_identity=ingresses[0] if ingresses else None,
                        )
                        await self._dispatch_turn(
                            msg,
                            execution_origin=execution_origin,
                            ingress_identity=ingress_identity,
                        )
                        return
                    merged = self._merge_burst(pending + [msg])
                    self._pending_burst = []
                    await self._dispatch_turn(
                        merged,
                        execution_origin=execution_origin,
                        ingress_identity=ingress_identity,
                    )
                else:
                    await self._dispatch_turn(
                        msg,
                        execution_origin=execution_origin,
                        ingress_identity=ingress_identity,
                    )
                return

            if self.coalesce_window_ms <= 0:
                await self._dispatch_turn(
                    msg,
                    execution_origin=execution_origin,
                    ingress_identity=ingress_identity,
                )
                return

            # Typed text ALWAYS funnels through the debounce buffer.
            # An earlier design dispatched the first message immediately
            # and buffered follow-ups, which split bursts like ``a, b,
            # c`` into two turns and orphaned ``a``. Always-buffering
            # costs one debounce window of latency but guarantees the
            # whole burst reaches the agent as ONE merged turn.
            if self._current_turn and not self._current_turn.done():
                msg = await self._steer_active_text(msg, execution_origin, ingress_identity)
            # A burst is scoped to one exact execution host. If another client
            # instance writes into the same durable session during the debounce
            # window, flush the first burst as its own turn rather than ever
            # giving one model call a mixed/ambiguous machine context.
            if self._pending_burst:
                first_origin = self._event_origins.get(id(self._pending_burst[0]))
                first_ingress = self._event_ingresses.get(id(self._pending_burst[0]))
                if (
                    not _same_execution_origin(first_origin, execution_origin)
                    or not _same_ingress(first_ingress, ingress_identity)
                ):
                    pending = self._pending_burst
                    self._pending_burst = []
                    origins = [self._event_origins.pop(id(m), None) for m in pending]
                    ingresses = [self._event_ingresses.pop(id(m), None) for m in pending]
                    await self._dispatch_turn(
                        self._merge_burst(pending),
                        execution_origin=origins[0] if origins else None,
                        ingress_identity=ingresses[0] if ingresses else None,
                    )
            self._event_origins[id(msg)] = execution_origin
            self._event_ingresses[id(msg)] = ingress_identity
            self._pending_burst.append(msg)
            self._restart_burst_timer()

    async def _steer_active_text(
        self, msg: TextFinal, execution_origin: Any, ingress_identity: Any,
    ) -> TextFinal:
        previous = self._current_turn_msg
        previous_context = getattr(self._current_turn_ingress, "turn_context", None)
        current_context = getattr(ingress_identity, "turn_context", None)
        same_source = (
            previous is not None and previous.source == msg.source == "user_typed"
            and previous.author == msg.author
            and _same_execution_origin(self._current_turn_origin, execution_origin)
            and _same_ingress(self._current_turn_ingress, ingress_identity)
            and getattr(previous_context, "on_behalf_identity", None)
            == getattr(current_context, "on_behalf_identity", None)
        )
        # A not-yet-engaged turn can still join the ordinary debounce burst.
        # A running turn leaves tool results in history and needs its
        # unfinished instructions explicitly carried into the successor.
        if same_source and self._current_turn_started and not self._current_turn_answered:
            msg = replace(msg, text=continuation_input((previous.text,), msg.text),
                          attachments=(*previous.attachments, *msg.attachments))
        await self._cancel_active_turn(
            reason="user_text", suppress_completion=True, salvage_to_burst=True,
        )
        return msg

    async def _dispatch_turn(
        self,
        msg: TextFinal,
        *,
        execution_origin: Any = None,
        ingress_identity: Any = None,
    ) -> None:
        """Cancel any in-flight turn, gather context, start a new one."""
        # This turn, or the refusal below, is the newer state of the session.
        self._drop_context_report()
        if self._current_turn and not self._current_turn.done():
            # The caller is about to dispatch fresh — suppress the
            # cancelled runner's terminal frames to bridge the UI gap.
            await self._cancel_active_turn(
                reason="user_text", suppress_completion=True,
            )

        if self.pre_dispatch_hook is not None:
            try:
                err = await self.pre_dispatch_hook(msg)
            except Exception as e:  # noqa: BLE001
                logger.warning("pre_dispatch_hook raised: %s", e)
                err = None
            if err:
                await self._publish(OutError(
                    session_id=self.session_id,
                    seq=self.next_seq(),
                    ts_ms=now_ms(),
                    text=err,
                ), ingress_identity=ingress_identity)
                # Refused before it ever ran: that is an error, and saying so
                # here is what stops the client rendering it as an answer.
                await self._publish(TurnComplete(
                    session_id=self.session_id,
                    seq=self.next_seq(),
                    ts_ms=now_ms(),
                    reason=TURN_END_ERROR,
                    error=err[:500],
                ), ingress_identity=ingress_identity)
                return

        self._turn_resources = set()

        attachments = list(msg.attachments)
        remaining_attachments: list[tuple[Any, dict[str, Any]]] = []
        for owner, attachment in self._pending_attachments:
            if _same_ingress(owner, ingress_identity):
                attachments.append(attachment)
            else:
                remaining_attachments.append((owner, attachment))
        self._pending_attachments = remaining_attachments
        attachments.extend(self._snapshot_video_frames(ingress_identity))

        text = msg.text
        if not text and not attachments:
            return

        # A voice note is input, not a request for a spoken reply: only a
        # session with speech on (a live voice conversation) speaks.
        speak = bool(self._tts) and self.speak_enabled
        runner = StreamTurnRunner(
            self._agent,
            self,
            tts=self._tts,
            language=self.language,
        )
        trusted_turn_context = getattr(ingress_identity, "turn_context", None)
        if trusted_turn_context is None:
            # Direct/embedded StreamSession users do not pass a Gateway ingress
            # object. Snapshot their constructor-level policy now so even a
            # local caller changing session metadata cannot affect this turn.
            from openagent_core.core.execution_origin import TrustedTurnContext

            trusted_turn_context = TrustedTurnContext(
                on_behalf_identity=self.on_behalf_identity,
                client_kind=self.client_kind,
                client_capabilities=tuple(sorted(self.client_capabilities.items())),
                allow_local_attachment_paths=self.allow_local_attachment_paths,
            )
        turn_client_id = _ingress_device_id(ingress_identity) or self.client_id
        # Reset the engagement flag — the runner flips it on the first
        # event from ``run_stream``. See ``_current_turn_msg`` field
        # comment for the salvage rationale.
        self._current_turn_msg = msg
        self._current_turn_origin = execution_origin
        self._current_turn_ingress = ingress_identity
        turn_token = object()
        self._current_turn_token = turn_token
        self._current_turn_started = False
        self._current_turn_answered = False
        # Prefer a per-message author carried on the inbound frame (a
        # bridge multiplexing several humans onto one session sets it so
        # each message attributes to the right person); fall back to the
        # session-owner handle for the common single-user case.
        turn_author = getattr(msg, "author", None) or human_author(
            self.handle, display=self.handle,
        )
        self._current_turn = asyncio.create_task(
            runner.run(
                text,
                client_id=turn_client_id,
                session_id=self.session_id,
                attachments=attachments or None,
                transcribed_audio=msg.source == "stt",
                speak=speak,
                author=turn_author,
                execution_origin=execution_origin,
                ingress_identity=ingress_identity,
                turn_context=trusted_turn_context,
                turn_token=turn_token,
            ),
            name=f"stream-turn:{self.session_id}",
        )

    def _drop_context_report(self) -> asyncio.Task | None:
        """Invalidate the pending context measurement; return it while it drains."""
        task = self._context_report_task
        self._context_report_task = None
        self._context_report_ingress = None
        if task is None or task.done():
            return None
        task.cancel()
        # Its worker finishes the read it began. Keep the task until then, as
        # for a turn that outlives its cancellation.
        self._detached_turns.add(task)
        task.add_done_callback(self._detached_turns.discard)
        return task

    def _report_context_after_turn(
        self,
        turn_token: object,
        ingress_identity: Any,
        build: Callable[[], Awaitable[dict[str, Any] | None]],
    ) -> None:
        """Measure the context window after a turn without holding the turn open.

        Only the session's current turn may start a measurement, and only
        when it ended by itself: a detached turn that finishes late has nothing
        current to report, and a turn that is being stopped, replaced or
        detached would report after its stop was acknowledged. The next turn
        reports instead. The measurement publishes only while it is still the
        pending one. A newer turn, a stop, the revocation of its device and
        ``close`` all drop it.
        """
        if (
            self._closed
            or self._current_turn_token is not turn_token
            or self._active_cancel_reason is not None
        ):
            return
        self._drop_context_report()
        self._context_report_ingress = ingress_identity
        self._context_report_task = asyncio.create_task(
            self._measure_context(ingress_identity, build),
            name=f"context-report:{self.session_id}",
        )

    async def _measure_context(
        self,
        ingress_identity: Any,
        build: Callable[[], Awaitable[dict[str, Any] | None]],
    ) -> None:
        task = asyncio.current_task()

        def pending() -> bool:
            return (
                self._context_report_task is task
                and not self._closed
                and not self._ingress_is_revoked(ingress_identity)
            )

        try:
            # A cancelled measurement keeps its worker until the read ends.
            # Waiting here bounds a session to one worker at a time.
            async with self._context_report_lock:
                if not pending():
                    return
                report = await build()
            # Access and ownership can change while the worker reads.
            if report is None or not pending():
                return
            await self._publish(ContextReport(
                session_id=self.session_id,
                seq=self.next_seq(),
                ts_ms=now_ms(),
                report=report,
            ), ingress_identity=ingress_identity)
        except Exception as e:  # noqa: BLE001 - measuring never breaks a session
            logger.debug("context_report emit failed: %s", e)
        finally:
            if self._context_report_task is task:
                self._context_report_task = None
                self._context_report_ingress = None

    def _restart_burst_timer(self) -> None:
        """(Re)arm the debounce timer. Cancels any prior pending fire."""
        if self._burst_timer and not self._burst_timer.done():
            self._burst_timer.cancel()
        self._burst_timer = asyncio.create_task(
            self._burst_drain(),
            name=f"burst-drain:{self.session_id}",
        )

    def _cancel_burst_timer(self) -> None:
        if self._burst_timer and not self._burst_timer.done():
            self._burst_timer.cancel()
        self._burst_timer = None

    async def _burst_drain(self) -> None:
        try:
            await asyncio.sleep(self.coalesce_window_ms / 1000.0)
        except asyncio.CancelledError:
            return
        # Lock prevents a racing TextFinal from observing
        # ``has_pending=False, in_flight=False`` and dispatching a
        # parallel turn — see ``_dispatch_lock`` field comment.
        async with self._dispatch_lock:
            if not self._pending_burst:
                return
            msgs = self._pending_burst
            self._pending_burst = []
            self._burst_timer = None
            origins = [self._event_origins.pop(id(m), None) for m in msgs]
            ingresses = [self._event_ingresses.pop(id(m), None) for m in msgs]
            await self._dispatch_turn(
                self._merge_burst(msgs),
                execution_origin=origins[0] if origins else None,
                ingress_identity=ingresses[0] if ingresses else None,
            )

    def _merge_burst(self, msgs: list[TextFinal]) -> TextFinal:
        # ``\n\n`` reads as a paragraph break to chunkers + LLMs so the
        # merged messages stay distinguishable. Last source wins so
        # downstream policy sees the most recent modality.
        texts = [m.text.strip() for m in msgs if (m.text or "").strip()]
        merged_atts: list[dict[str, Any]] = []
        for m in msgs:
            merged_atts.extend(m.attachments)
        return TextFinal(
            session_id=self.session_id,
            seq=self.next_seq(),
            ts_ms=now_ms(),
            text="\n\n".join(texts),
            source=msgs[-1].source if msgs else "user_typed",
            attachments=tuple(merged_atts),
            author=msgs[-1].author if msgs else None,
        )

    async def _cancel_active_turn(
        self,
        *,
        reason: str = "manual",
        cancel_execution: bool = True,
        suppress_completion: bool = False,
        salvage_to_burst: bool = False,
    ) -> None:
        task = self._current_turn
        if task is None or task.done():
            return
        elog("stream.barge_in", session_id=self.session_id, reason=reason)
        # Salvage: re-buffer the input if the agent hasn't engaged yet
        # (typed-burst drain race — merged turn was just scheduled but
        # the runner hasn't reached ``run_stream``). Interrupt/close
        # explicitly discard, so the flag gates this.
        salvaged_msg: TextFinal | None = None
        if (
            salvage_to_burst
            and self._current_turn_msg is not None
            and not self._current_turn_started
        ):
            salvaged_msg = self._current_turn_msg
        # Set BEFORE cancel so the runner's finally-block publishes
        # honour the suppression while the cancel propagates.
        if suppress_completion:
            self._suppress_runner_completion = True
        self._active_cancel_reason = reason
        # ROOT of the "stop then continue loses all context" bug: a raw asyncio
        # ``task.cancel()`` poisons the runner coroutine before it reaches a
        # cancellation checkpoint, so the run is abandoned at ``status=RUNNING``
        # with no messages and never persisted. The runner only records an
        # interrupted turn through its COOPERATIVE cancel path. So ask the
        # runtime to cancel cooperatively and let the turn finish on its own —
        # the runner then persists the run and ``upsert_run`` backfills the
        # user's question into history, so "continua" keeps context. Only if
        # cooperative cancel is unavailable or stalls do we hard-cancel.
        # ``salvage`` (typed-burst merge) skips this — that path wants instant
        # preemption and re-merges the input forward.
        cancelled_cleanly = False
        if cancel_execution and salvaged_msg is None:
            try:
                if await self._agent.request_cancel(self.session_id):
                    await asyncio.wait_for(
                        asyncio.shield(task), timeout=COOP_CANCEL_DRAIN_TIMEOUT
                    )
                    cancelled_cleanly = True
                    elog(
                        "stream.barge_in.coop_drained",
                        session_id=self.session_id, reason=reason,
                    )
            except (asyncio.CancelledError, Exception):
                # request_cancel unavailable, the drain timed out, or it
                # failed — fall through to the hard cancel below.
                pass
        if not cancelled_cleanly and not task.done():
            # Hard cancel fallback. A well-behaved runner honours it in
            # milliseconds. If a provider swallows it and keeps generating, do
            # NOT block the dispatch loop (this runs under ``_dispatch_lock``)
            # — detach the task and move on so the next turn can dispatch.
            # ``_suppress_runner_completion`` keeps late zombie frames off the
            # wire.
            task.cancel()
            try:
                await asyncio.wait_for(asyncio.shield(task), timeout=BARGE_IN_DRAIN_TIMEOUT)
            except asyncio.TimeoutError:
                elog(
                    "stream.barge_in.drain_timeout",
                    level="warning",
                    session_id=self.session_id,
                    reason=reason,
                )
                self._detached_turns.add(task)
                task.add_done_callback(self._detached_turns.discard)
            except (asyncio.CancelledError, Exception):
                pass
        self._current_turn = None
        self._current_turn_msg = None
        salvaged_origin = self._current_turn_origin
        salvaged_ingress = self._current_turn_ingress
        self._current_turn_origin = None
        self._current_turn_ingress = None
        self._current_turn_token = None
        self._current_turn_started = False
        self._active_cancel_reason = None
        if suppress_completion:
            self._suppress_runner_completion = False
        if salvaged_msg is not None:
            self._event_origins[id(salvaged_msg)] = salvaged_origin
            self._event_ingresses[id(salvaged_msg)] = salvaged_ingress
            self._pending_burst.insert(0, salvaged_msg)

    def _snapshot_video_frames(self, ingress_identity: Any = None) -> list[dict[str, Any]]:
        """Persist the latest frame per stream as image attachments.

        The ``<stream>-snapshot.jpg`` filename is load-bearing — the
        agent's attachment-context block uses it to tell the LLM
        whether the frame is a webcam or screen feed. Without that
        hint, models reach for an MCP screenshot tool instead of
        reading the attached image.
        """
        out: list[dict[str, Any]] = []
        ingress_key = _ingress_key(ingress_identity)
        consumed: list[tuple[tuple[Any, ...], str]] = []
        for key, ring in list(self._video_buffers.items()):
            owner_key, stream = key
            if owner_key != ingress_key:
                continue
            if not ring:
                continue
            frame = ring[-1]
            if not frame.image_bytes:
                continue
            try:
                tmp = tempfile.NamedTemporaryFile(
                    prefix=f"oa_{stream}_snapshot_",
                    suffix=".jpg",
                    delete=False,
                )
                tmp.write(frame.image_bytes)
                tmp.close()
                path = tmp.name
                friendly_name = f"{stream}-snapshot.jpg"
            except OSError as e:
                logger.warning("video snapshot write failed: %s", e)
                continue
            elog(
                "stream.video.snapshot",
                session_id=self.session_id,
                stream=stream,
                bytes=len(frame.image_bytes),
                path=path,
            )
            out.append({
                "type": "image",
                "path": path,
                "filename": friendly_name,
            })
            consumed.append(key)
        for key in consumed:
            self._video_buffers.pop(key, None)
        return out


class StreamTurnRunner:
    """Single-turn runner for the new stream protocol.

    Drives the agent's :meth:`run_stream` and routes events onto the
    session's outbound queue. Optional TTS is plugged in as a parallel
    transducer — deltas pipe into the TTS's text iterator, audio
    chunks emit on the same queue.
    """

    def __init__(
        self,
        agent: Any,
        session: StreamSession,
        *,
        tts: BaseTTS | None = None,
        language: str | None = None,
    ):
        self._agent = agent
        self._session = session
        self._tts = tts
        self._language = language

    async def run(
        self,
        text: str,
        *,
        client_id: str,
        session_id: str,
        attachments: list[dict] | None = None,
        transcribed_audio: bool = False,
        speak: bool = False,
        author: dict | None = None,
        execution_origin: Any = None,
        ingress_identity: Any = None,
        turn_context: Any = None,
        turn_token: object | None = None,
    ) -> dict[str, Any]:
        async with AsyncExitStack() as stream_cleanup:
            return await self._run(text, client_id=client_id, session_id=session_id,
                attachments=attachments, transcribed_audio=transcribed_audio, speak=speak,
                author=author, execution_origin=execution_origin, ingress_identity=ingress_identity,
                turn_context=turn_context, turn_token=turn_token, stream_cleanup=stream_cleanup)

    async def _run(
        self,
        text: str,
        *,
        stream_cleanup: AsyncExitStack,
        client_id: str,
        session_id: str,
        attachments: list[dict] | None = None,
        transcribed_audio: bool = False,
        speak: bool = False,
        author: dict | None = None,
        execution_origin: Any = None,
        ingress_identity: Any = None,
        turn_context: Any = None,
        turn_token: object | None = None,
    ) -> dict[str, Any]:
        sess = self._session
        if turn_context is None:
            from openagent_core.core.execution_origin import TrustedTurnContext

            turn_context = TrustedTurnContext(
                on_behalf_identity=sess.on_behalf_identity,
                client_kind=sess.client_kind,
                client_capabilities=tuple(sorted(sess.client_capabilities.items())),
                allow_local_attachment_paths=sess.allow_local_attachment_paths,
            )
        turn_principal = turn_context.on_behalf_identity
        # The host maps its authenticated identity to canonical storage ACLs.
        # Keep execution identity separate from these read/write aliases.
        canonical_access = getattr(self._agent, "canonical_access_context", None)
        artifact_principal = canonical_access(turn_principal) if callable(canonical_access) else turn_principal
        artifact_db = (
            getattr(self._agent, "memory_db", None)
            or getattr(self._agent, "db", None)
        )
        sequence_floor = {"user": -1, "assistant": -1}
        if artifact_db is not None:
            try:
                from openagent_core.memory.artifacts import latest_message_sequence

                user_floor, assistant_floor = await asyncio.gather(
                    latest_message_sequence(artifact_db, session_id, role="user"),
                    latest_message_sequence(artifact_db, session_id, role="assistant"),
                )
                sequence_floor = {
                    "user": user_floor,
                    "assistant": assistant_floor,
                }
            except Exception as exc:  # noqa: BLE001
                logger.debug(
                    "message sequence boundary unavailable (%s)",
                    type(exc).__name__,
                )

        async def publish(evt: Event) -> None:
            # A detached provider that ignored cancellation is no longer the
            # session's active runner. Drop every late frame rather than
            # looking at mutable session state, which may now belong to a turn
            # from another authenticated device.
            if turn_token is not None and sess._current_turn_token is not turn_token:
                return
            await sess._publish(evt, ingress_identity=ingress_identity)
        accumulated: list[str] = []
        memory_turn: dict[str, Any] | None = None
        final_answer = None
        canonical_output = None
        canonical_context = None
        response_context = None
        admitted_run = None
        from openagent_core.stream.content_parts import ContentMarkerStreamFilter
        content_stream_filter = ContentMarkerStreamFilter()
        audio_started = False
        audio_chunks = 0
        stream_error: BaseException | None = None
        cancelled = False
        cancel_reason: str | None = None
        spoken_tools: set[str] = set()
        # Tracks whether we've published OutReasoning(active=True) without a
        # matching active=False yet. The agent's "Thinking..."/"Loading
        # context..." statuses become this boolean flag; anything that ends
        # the thinking phase (a tool starting, the first text token, turn
        # end) flips it back via ``_end_reasoning``.
        reasoning_active = False

        text_q: asyncio.Queue[str | None] = asyncio.Queue()

        async def text_iter():
            while True:
                piece = await text_q.get()
                if piece is None:
                    return
                yield piece

        async def speaker_task():
            nonlocal audio_started, audio_chunks
            if self._tts is None:
                return
            try:
                async for chunk in self._tts.synthesize_stream(
                    text_iter(), language=self._language,
                ):
                    if not chunk:
                        continue
                    if not audio_started:
                        fmt, mime = self._tts.audio_format
                        await publish(OutAudioStart(
                            session_id=session_id,
                            seq=sess.next_seq(),
                            ts_ms=now_ms(),
                            format=fmt,
                            mime=mime,
                            voice_id=self._tts.voice_id,
                        ))
                        audio_started = True
                    audio_chunks += 1
                    await publish(OutAudioChunk(
                        session_id=session_id,
                        seq=audio_chunks,
                        ts_ms=now_ms(),
                        data=chunk,
                    ))
            except asyncio.CancelledError:
                raise
            except Exception as e:  # noqa: BLE001
                logger.warning("stream speaker task error: %s", e)

        async def _end_reasoning() -> None:
            """Publish ``OutReasoning(active=False)`` once, if active."""
            nonlocal reasoning_active
            if reasoning_active:
                reasoning_active = False
                await publish(OutReasoning(
                    session_id=session_id,
                    seq=sess.next_seq(),
                    ts_ms=now_ms(),
                    active=False,
                ))

        async def on_status(status_text: str) -> None:
            # Plain "Thinking..."/"Loading context..." → the boolean
            # reasoning flag (the client renders its own indicator; the
            # server does not ship a "Thinking..." UI string). Tool JSON
            # and structured envelopes stay as OutToolStatus — real data.
            nonlocal reasoning_active
            # Session compaction (vision §2) rides the on_status channel as
            # a structured envelope, not tool JSON. Lift it into its own
            # typed frame so clients draw a compaction affordance instead
            # of leaking the raw JSON into a status line. Compaction is
            # visible activity, so it also ends any pending reasoning span.
            comp = parse_compaction_status(status_text)
            if comp is not None:
                await _end_reasoning()
                await publish(SessionCompacted(
                    session_id=session_id,
                    seq=sess.next_seq(),
                    ts_ms=now_ms(),
                    phase=comp["phase"],
                    folded_runs=comp["folded_runs"],
                    kept_runs_count=comp["kept_runs_count"],
                    summary_chars=comp["summary_chars"],
                    tokens_before=comp["tokens_before"],
                    tokens_after=comp["tokens_after"],
                ))
                # After the compaction "done" frame lands, push a fresh
                # ContextReport so the always-visible context panel updates
                # immediately — before the turn completes — showing the
                # freed space. Best-effort: measurement must never block
                # the status handler.
                if comp["phase"] == "done":
                    try:
                        from openagent_core.core.context_report import build_context_report_async
                        report = await build_context_report_async(self._agent, session_id)
                        if report is not None:
                            await publish(ContextReport(
                                session_id=session_id,
                                seq=sess.next_seq(),
                                ts_ms=now_ms(),
                                report=report,
                            ))
                    except Exception:  # noqa: BLE001
                        pass
                return
            if is_reasoning_status(status_text):
                if not reasoning_active:
                    reasoning_active = True
                    await publish(OutReasoning(
                        session_id=session_id,
                        seq=sess.next_seq(),
                        ts_ms=now_ms(),
                        active=True,
                    ))
                return
            # A tool (or other structured update) is the visible activity
            # now, so the thinking phase is over until the next "Thinking..."
            await _end_reasoning()
            await publish(OutToolStatus(
                session_id=session_id,
                seq=sess.next_seq(),
                ts_ms=now_ms(),
                text=status_text,
            ))

        # A spawned child session (a delegated sub-agent) runs inside this
        # turn but is its OWN session to the app. Publish its deltas / tool
        # frames onto THIS turn's outbound queue, tagged with the child's
        # session_id — the app routes them to the child session exactly like
        # any session's stream. Goes through the same serialized pump as the
        # parent's own frames, so there's no concurrent-write race on the
        # client socket. ``ev_sid`` falls back to the parent for safety.
        async def child_emit(frame: dict[str, Any]) -> None:
            # Map via the SAME builder the detached broadcast path uses
            # (``gateway._broadcast_child_frame``) so the two never drift — this
            # inline chain had already fallen behind (no ``response``/``seed``).
            # ``ev_sid`` falls back to the parent for safety.
            if not frame.get("session_id"):
                frame = {**frame, "session_id": session_id}
            evt = child_frame_to_event(frame, seq=sess.next_seq(), ts_ms=now_ms())
            if evt is not None:
                await publish(evt)

        speaker = asyncio.create_task(speaker_task()) if (speak and self._tts) else None
        from openagent_core.stream.child_stream import (
            child_frame_to_event, install_child_stream_emitter, reset_child_stream_emitter,
        )
        from openagent_core.core.on_behalf_context import (
            install_on_behalf_identity,
            reset_on_behalf_identity,
        )
        _child_emit_tok = install_child_stream_emitter(child_emit)
        _on_behalf_tok = install_on_behalf_identity(turn_principal)
        from openagent_core.core.execution_origin import (
            install_execution_origin, reset_execution_origin,
            install_ingress_identity, reset_ingress_identity,
        )
        _execution_origin_tok = install_execution_origin(execution_origin)
        _ingress_tok = install_ingress_identity(ingress_identity)

        # STT has already converted a voice attachment into ``text``. Keep the
        # original attachment for durable history and download, but do not
        # forward its bytes as native audio to a chat model. Most text models
        # (including subscription proxies) cannot consume audio input.
        model_attachments = attachments
        if transcribed_audio and attachments:
            model_attachments = [
                item for item in attachments
                if not (
                    str(item.get("kind") or item.get("type") or "").lower()
                    in {"voice", "audio"}
                    or str(item.get("mime_type") or "").lower().startswith("audio/")
                )
            ]

        try:
            try:
                terminal_text_replaced_stream = False
                memory_turn = sess._mark_memory_turn(turn_token, turn_principal, ingress_identity)
                agent_stream = self._agent.run_stream(
                    message=text,
                    user_id=client_id,
                    session_id=session_id,
                    attachments=model_attachments,
                    on_status=on_status,
                    author=author,
                    **({"run_id": turn_context.request_id} if getattr(turn_context,"request_id",None) else {}),
                )
                # Retain the facade's admitted scope through publication,
                # including privacy fences, and close in this same task.
                close_stream = getattr(agent_stream, "aclose", None)
                if close_stream is not None:
                    stream_cleanup.push_async_callback(close_stream)
                async for event in agent_stream:
                    # Engagement signal — soonest reliable indicator
                    # the prompt reached the provider. Idempotent bool,
                    # safe to set on every event. See ``_dispatch_turn``.
                    if turn_token is None or sess._current_turn_token is turn_token:
                        sess._current_turn_started = True
                    kind = event.get("kind")
                    if kind == "delta":
                        delta = event.get("text") or ""
                        if not delta:
                            continue
                        accumulated.append(delta)
                        visible_delta = content_stream_filter.feed(delta)
                        if visible_delta:
                            # Visible output has started — reasoning is over.
                            await _end_reasoning()
                            await publish(OutTextDelta(
                                session_id=session_id,
                                seq=sess.next_seq(),
                                ts_ms=now_ms(),
                                text=visible_delta,
                            ))
                            if speaker is not None:
                                await text_q.put(visible_delta)
                    elif kind == "iteration_break":
                        # Synthetic newline forces SentenceChunker to
                        # flush the partial sentence (hard break).
                        if speaker is not None:
                            await text_q.put("\n")
                    elif kind == "done":
                        if event.get("errored"):
                            # ``Agent.run_stream`` catches the failure and
                            # reports it here rather than raising, so nothing
                            # set ``stream_error`` and the turn would close as
                            # ``completed`` with the exception text published
                            # as ordinary model output — indistinguishable, to
                            # every client, from an answer. Recording the
                            # failure here is all this branch does; the single
                            # ``OutError`` is published with the other terminal
                            # frames below, so both failure paths — this one
                            # and a generator that actually raised — emit the
                            # same event in the same place.
                            from openagent_core.core.public_errors import RunTurnError
                            detail = str(event.get("text") or "").strip()
                            stream_error = RunTurnError(
                                str(event.get("error_detail") or detail),
                                code=str(event.get("error_code") or "generic"),
                            )
                            break
                        terminal_text = event.get("text")
                        final_answer = event.get("final_answer")
                        from openagent_core.runtime import current_execution_context, current_run_id, current_runtime
                        runtime = current_runtime()
                        context = current_execution_context()
                        if context is not None and context.session_id == session_id:
                            response_context = context
                        run_id = current_run_id()
                        if (run_id is not None and run_id == getattr(turn_context, "request_id", None)
                                and context is not None and context.session_id == session_id and runtime is not None):
                            admitted_run = (context.tenant_id, run_id)
                        if event.get("content_format") == "openagent.canonical-content/v1":
                            if runtime is None or context is None or context.session_id != session_id:
                                raise PermissionError("Canonical output requires its admitted session context")
                            canonical_output = event
                            canonical_context = (runtime, context)
                        if terminal_text is not None:
                            streamed_text = "".join(accumulated)
                            if streamed_text:
                                if terminal_text != streamed_text:
                                    # The pre-send guard revised the draft.
                                    # Keep the terminal frame canonical for
                                    # transcript persistence and batched
                                    # channels instead of silently preferring
                                    # stale deltas.
                                    accumulated[:] = [terminal_text]
                                    terminal_text_replaced_stream = True
                            elif terminal_text:
                                accumulated.append(terminal_text)
                                visible_tail = content_stream_filter.feed(terminal_text)
                                if visible_tail:
                                    await publish(OutTextDelta(
                                        session_id=session_id,
                                        seq=sess.next_seq(),
                                        ts_ms=now_ms(),
                                        text=visible_tail,
                                    ))
                                    if speaker is not None:
                                        await text_q.put(visible_tail)
                        break
                visible_tail = (
                    "" if terminal_text_replaced_stream
                    else content_stream_filter.finish()
                )
                if visible_tail:
                    await publish(OutTextDelta(
                        session_id=session_id,
                        seq=sess.next_seq(),
                        ts_ms=now_ms(),
                        text=visible_tail,
                    ))
                    if speaker is not None:
                        await text_q.put(visible_tail)
                if speaker is not None:
                    await text_q.put(None)
            except asyncio.CancelledError:
                cancelled = True
                cancel_reason = getattr(sess, "_active_cancel_reason", None)
                task = asyncio.current_task()
                if task is not None and hasattr(task, "uncancel"):
                    while task.cancelling():
                        task.uncancel()
                if speaker is not None:
                    await text_q.put(None)
                elog(
                    "stream.turn.cancelled",
                    session_id=session_id,
                    reason=cancel_reason or "unexpected",
                    suppress_completion=sess._suppress_runner_completion,
                )
            except Exception as e:  # noqa: BLE001
                stream_error = e
                if speaker is not None:
                    await text_q.put(None)
                logger.warning("stream turn failed: %s", e)
        finally:
            reset_ingress_identity(_ingress_tok)
            reset_execution_origin(_execution_origin_tok)
            reset_on_behalf_identity(_on_behalf_tok)
            reset_child_stream_emitter(_child_emit_tok)
            if speaker is not None:
                if cancelled:
                    # Barge-in / stop: do NOT drain the TTS tail. The
                    # speaker is a sibling task that is not cancelled by
                    # the runner's own cancellation, so awaiting its full
                    # drain here (up to SPEAKER_DRAIN_TIMEOUT) blocks
                    # ``_cancel_active_turn``'s ``await task`` — and that
                    # runs inside the single dispatch loop holding
                    # ``_dispatch_lock``, so a voice barge-in mid-TTS would
                    # freeze the whole inbound pipeline (no next utterance,
                    # no follow-up interrupt) for up to 20s. Cancel it now.
                    speaker.cancel()
                    try:
                        await speaker
                    except (asyncio.CancelledError, Exception):
                        pass
                else:
                    try:
                        await asyncio.wait_for(speaker, timeout=SPEAKER_DRAIN_TIMEOUT)
                    except asyncio.TimeoutError:
                        speaker.cancel()
                    except (asyncio.CancelledError, Exception) as e:
                        if isinstance(e, asyncio.CancelledError):
                            raise
                        logger.debug("speaker cleanup error: %s", e)

            if audio_started:
                await publish(OutAudioEnd(
                    session_id=session_id,
                    seq=sess.next_seq(),
                    ts_ms=now_ms(),
                    total_chunks=audio_chunks,
                ))

            full_text = "".join(accumulated)
            if not full_text and stream_error is not None:
                full_text = f"Error: {stream_error}"
            elif not full_text and cancelled:
                # Any cancel — an explicit user stop (reason set) or an
                # unexpected provider-side cancel (reason None) — reads as
                # "interrupted", not "the agent produced nothing". The
                # reason is always set for a user Interrupt (wire.py), so
                # gating on ``cancel_reason is None`` showed the wrong
                # "No text response" copy for a deliberate early stop.
                full_text = _CANCELLED_TURN_FALLBACK_TEXT
            elif not full_text:
                full_text = _EMPTY_TURN_FALLBACK_TEXT
                elog(
                    "stream.turn.empty_output",
                    session_id=session_id,
                    speak=speak,
                )

            from openagent_core.stream.content_parts import parse_response_content
            from openagent_core.responses import ResponsePolicy
            response_policy = ResponsePolicy.for_turn(response_context, turn_context)
            allow_inline_ui = response_policy.permits("ui_view")
            attachment_bindings = []
            try:
                if canonical_output is not None and stream_error is None and not cancelled:
                    from openagent_core.contracts import ResourceRef, require_authorized
                    from openagent_core.workspace_administration import SessionInspection
                    runtime, context = canonical_context
                    async def can_publish_canonical():
                        await require_authorized(runtime.services.authorizer, context, "run.publish",
                            ResourceRef("session", context.tenant_id, session_id), audience=context.audience)
                    await can_publish_canonical()
                    # The engine already consumed path markers and selected the
                    # authored final boundary. Re-resolve only its current-session
                    # refs; reparsing clean text here would erase every attachment.
                    frame = await SessionInspection(artifact_db, runtime.services.authorizer, runtime=runtime)._public_output_frame(
                        context, session_id, canonical_output, response_policy=response_policy,
                        include_view_candidates=allow_inline_ui)
                    await can_publish_canonical()
                    clean = frame["text"]
                    att_list = frame["attachments"]
                    content_parts = frame["parts"]
                    final_answer = frame["final_answer"]
                    attachment_bindings = []
                else:
                    parsed_content = parse_response_content(
                        full_text,
                        allow_inline_ui=allow_inline_ui,
                        allow_blocks=True, policy=response_policy,
                    )
                    clean = parsed_content.text
                    sources = [a for a in parsed_content.attachments if response_policy.permits(a["type"])]
                    att_list = [dict(a) for a in sources]
                    content_parts = [dict(part) for part in parsed_content.parts
                                     if part["kind"] != "attachment" or part["attachment"] in sources]
                    attachment_bindings = []
                    if att_list:
                        from openagent_core.memory.artifacts import ArtifactError, persist_output_attachments

                        try:
                            persisted = await persist_output_attachments(
                                artifact_db,
                                session_id,
                                att_list,
                                principal=artifact_principal,
                            )
                            att_list = [dict(item) for item in persisted]
                            if len(att_list) == len(sources):
                                attachment_bindings = list(zip(sources, att_list))
                            attachment_iter = iter(att_list)
                            for part in content_parts:
                                if part.get("kind") == "attachment":
                                    try:
                                        part["attachment"] = next(attachment_iter)
                                    except StopIteration:
                                        part["attachment"] = None
                            content_parts = [
                                part for part in content_parts
                                if part.get("kind") != "attachment" or part.get("attachment")
                            ]
                        except (ArtifactError, OSError) as exc:
                            if isinstance(exc, PermissionError) and exc.errno is None:
                                raise  # The turn was refused, not its file.
                            # Never expose a stale arbitrary path if persistence failed.
                            logger.warning(
                                "output attachment persistence failed (%s)",
                                type(exc).__name__,
                            )
                            att_list = []
                            content_parts = [
                                part for part in content_parts
                                if part.get("kind") != "attachment"
                            ]
                            suffix = "An attachment could not be saved."
                            clean = f"{clean}\n\n({suffix})" if clean else f"({suffix})"
                            content_parts.append({"kind": "text", "text": f"\n\n({suffix})"})

                # Syntactic markers are only carriers.  Recheck the referenced
                # immutable inline revision against the authenticated turn and
                # current session before it reaches the wire, then persist the
                # message-level link used by transcript rehydration. A guessed or
                # cross-session id is simply omitted; the surrounding text remains
                # the backwards-compatible fallback.
                if any(part.get("kind") == "ui_view" for part in content_parts):
                    validated_parts: list[dict[str, Any]] = []
                    validator = getattr(getattr(self._agent, "extensions", None), "content_validator", None)
                    for part in content_parts:
                        if part.get("kind") != "ui_view":
                            validated_parts.append(part)
                        elif validator is not None:
                            validated = await validator(part=part, session_id=session_id,
                                principal=artifact_principal, db=artifact_db, ingress=ingress_identity)
                            if validated is not None:
                                validated_parts.append(dict(validated))
                    content_parts = validated_parts

                # Without a verified terminal frame the latest visible row may
                # belong to a newer turn. Never project a stopped observer's
                # input, partial output or artifact links by sequence alone.
                project_turn = (
                    artifact_db is not None
                    and not cancelled and stream_error is None
                    and (admitted_run is not None or not getattr(turn_context, "request_id", None))
                )
                # Upgrade coarse session links to precise normalized-message links
                # after the provider run has been persisted/projected. New history
                # responses can now hydrate path-free AttachmentRefs in their
                # original message rather than reparsing temporary paths.
                if project_turn and (attachments or att_list):
                    try:
                        from openagent_core.memory.artifacts import link_attachments_to_latest_message

                        await link_attachments_to_latest_message(
                            artifact_db,
                            session_id,
                            attachments,
                            role="user",
                            principal=artifact_principal,
                            after_sequence=sequence_floor["user"],
                            admitted_run=admitted_run,
                        )
                        await link_attachments_to_latest_message(
                            artifact_db,
                            session_id,
                            att_list,
                            role="assistant",
                            principal=artifact_principal,
                            after_sequence=sequence_floor["assistant"],
                            admitted_run=admitted_run,
                        )
                    except Exception as exc:  # noqa: BLE001
                        logger.warning(
                            "message attachment linking failed (%s)",
                            type(exc).__name__,
                        )

                # Persist the exact mixed-content order independently of provider
                # JSON and carrier markers.  The helper waits for normalized v2
                # projection beyond the captured sequence boundary, so a slow
                # projection cannot attach these parts to the preceding turn.
                if project_turn:
                    try:
                        from openagent_core.memory.message_parts import persist_parts_for_latest_message

                        user_parts: list[dict[str, Any]] = []
                        if text:
                            user_parts.append({"kind": "text", "text": text})
                        user_parts.extend(
                            {"kind": "attachment", "attachment": dict(item)}
                            for item in (attachments or ())
                            if isinstance(item, dict)
                        )
                        await persist_parts_for_latest_message(
                            artifact_db,
                            session_id,
                            role="user",
                            parts=user_parts,
                            principal=artifact_principal,
                            after_sequence=sequence_floor["user"],
                            admitted_run=admitted_run,
                        )
                        await persist_parts_for_latest_message(
                            artifact_db,
                            session_id,
                            role="assistant",
                            parts=content_parts,
                            principal=artifact_principal,
                            after_sequence=sequence_floor["assistant"],
                            admitted_run=admitted_run,
                        )
                    except Exception as exc:  # noqa: BLE001
                        # The live answer remains usable and legacy rows remain
                        # readable, but make projection failures diagnosable.
                        logger.warning(
                            "canonical message part persistence failed (%s)",
                            type(exc).__name__,
                        )
            except Exception as exc:  # noqa: BLE001
                # The model has finished. Whatever fails while its output is
                # checked and stored, the turn still ends for its readers, and
                # output that could not be checked is not shown.
                from openagent_core.core.public_errors import RunTurnError
                elog("stream.turn.output_failed", level="error", session_id=session_id,
                     error_type=type(exc).__name__)
                stream_error = stream_error or RunTurnError(
                    "The answer could not be saved or delivered. Please retry.", code="generic")
                clean, att_list, content_parts, attachment_bindings = "", [], [], []
                canonical_output = final_answer = None
            meta_fn = getattr(self._agent, "last_response_meta", None)
            meta: dict = {}
            try:
                if meta_fn is not None:
                    meta = meta_fn(session_id) or {}
            except Exception as e:  # noqa: BLE001
                logger.debug("last_response_meta failed: %s", e)

            # Safety net: clear reasoning before the terminal frames in case
            # the turn produced no deltas (tool-only / empty / errored turn)
            # so the active flag never got flipped off above. Skipped when
            # terminal frames are being suppressed for a barge-in — there
            # the follow-up turn keeps the "thinking" state alive across the
            # gap, exactly like the suppressed OutTextFinal/TurnComplete.
            if not sess._suppress_runner_completion:
                await _end_reasoning()
            from openagent_core.stream.final_answer import project_final_answer
            views = [part for part in content_parts if part.get("kind") == "ui_view"]
            if canonical_output is not None and final_answer and final_answer.get("parts"):
                final_answer = {**final_answer, "parts": [p for p in final_answer["parts"]
                    if p.get("kind") != "ui_view" or p in views]}
            await publish(OutTextFinal(
                session_id=session_id,
                seq=sess.next_seq(),
                ts_ms=now_ms(),
                text=clean,
                attachments=tuple(att_list),
                parts=tuple(content_parts),
                model=meta.get("model"),
                final_answer=((final_answer if canonical_output is not None else
                               project_final_answer(final_answer, attachment_bindings=attachment_bindings,
                                                    verified_views=views, policy=response_policy))
                              if stream_error is None and not cancelled else None),
            ))
            # One ``OutError`` per failed turn, wherever the failure came
            # from: a generator that raised sets ``stream_error`` directly,
            # one that reported an errored ``done`` frame sets it above, and
            # both land here. Published next to the other terminal frames so
            # a client reads the failure in the same place every time, and
            # suppressed on a barge-in for the same reason ``OutTextFinal``
            # and ``TurnComplete`` are — the follow-up turn owns the screen.
            if stream_error is not None and not sess._suppress_runner_completion:
                await publish(OutError(
                    session_id=session_id,
                    seq=sess.next_seq(),
                    ts_ms=now_ms(),
                    text=str(stream_error),
                ))
            # How it ended, not just that it did. All three facts are already
            # in hand here — they were simply dropped on the floor, leaving the
            # client to infer "answered" from an empty frame and "died" from
            # silence. Orthogonal outcomes stay separate: ``cancelled`` wins
            # over ``error`` because a user who pressed Stop does not want to
            # be told about the exception their stop caused.
            if cancelled:
                turn_reason = TURN_END_CANCELLED
                turn_error = cancel_reason or ""
            elif stream_error is not None:
                turn_reason = TURN_END_ERROR
                turn_error = str(stream_error)
            elif not clean and not content_parts:
                turn_reason = TURN_END_EMPTY
                turn_error = ""
            else:
                turn_reason = TURN_END_COMPLETED
                turn_error = ""
            if (turn_reason == TURN_END_COMPLETED and not sess._suppress_runner_completion
                    and sess._current_turn_token is turn_token):
                sess._current_turn_answered = True
            reviewed_later = sess._settle_memory_turn(memory_turn)
            turn_complete = TurnComplete(
                session_id=session_id,
                seq=sess.next_seq(),
                ts_ms=now_ms(),
                reason=turn_reason,
                error=turn_error[:500],
            )
            if reviewed_later:
                sess._memory_turn = (turn_complete, reviewed_later)
            try:
                await publish(turn_complete)
            finally:
                if sess._memory_turn is not None and sess._memory_turn[0] is turn_complete:
                    # The frame was withheld: the end that closes this stretch
                    # of the journal carries the review instead.
                    sess._memory_turn = None
                    sess._memory_owed = reviewed_later

            # Push the fresh context-window composition so a client's
            # always-visible /context panel updates in realtime as the
            # conversation grows. Best-effort — measurement must never
            # break a turn, and text-only channels simply ignore the frame.
            async def build_report() -> dict[str, Any] | None:
                from openagent_core.core.context_report import build_context_report_async

                return await build_context_report_async(self._agent, session_id)

            # A dispatched turn is over once ``TurnComplete`` is out: measuring
            # can take seconds on a long history and the next message must not
            # queue behind it. A one-shot caller owns no later turn and still
            # gets the report before it returns.
            if turn_token is None:
                try:
                    report = await build_report()
                    if report is not None:
                        await publish(ContextReport(
                            session_id=session_id,
                            seq=sess.next_seq(),
                            ts_ms=now_ms(),
                            report=report,
                        ))
                except Exception as e:  # noqa: BLE001
                    logger.debug("context_report emit failed: %s", e)
            else:
                sess._report_context_after_turn(turn_token, ingress_identity, build_report)

            elog(
                "stream.turn.end",
                session_id=session_id,
                response_chars=len(clean),
                audio_chunks=audio_chunks,
                spoken_tools=len(spoken_tools),
                errored=(stream_error is not None) or cancelled,
                cancelled=cancelled,
                cancel_reason=cancel_reason,
            )

        return {
            "text": clean,
            "attachments": att_list,
            "parts": content_parts,
            "audio_chunks": audio_chunks,
            "errored": stream_error is not None,
        }


__all__ = ["StreamSession", "StreamTurnRunner"]
