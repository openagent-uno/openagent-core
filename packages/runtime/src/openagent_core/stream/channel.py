"""Channel profiles — :class:`RealtimeChannel` and :class:`BatchedChannel`.

Channels bridge a client transport (gateway WebSocket, bridge polling
loop, CLI client) to a :class:`StreamSession`. They differ in HOW
events flow, not in WHAT events they speak — every channel uses the
same typed event vocabulary.

* :class:`RealtimeChannel` ferries inbound and outbound events through
  transparently. Inbound wire frames decode via :func:`wire_to_event`
  and push into ``session.inbound``; outbound events from
  ``session.outbound`` encode via :func:`event_to_wire` and ship over
  the transport. Used by the universal app's gateway WS path.
* :class:`BatchedChannel` collects an inbound stream into one
  :class:`TextFinal` (with optional attachments), drains the outbound
  stream until :class:`TurnComplete`, and returns a
  :class:`BatchedReply` shaped exactly like the legacy
  ``BaseBridge.send_message`` return value. Used by the
  telegram/discord/whatsapp bridges, whose transports are intrinsically
  request/response.
"""

from __future__ import annotations

import asyncio
import logging
import time
from collections import deque
from dataclasses import dataclass, field
from typing import Awaitable, Callable

from openagent_core.content_privacy import PrivacyFence, PrivacyConflict
from openagent_core.stream.events import (
    OutAudioChunk,
    OutAudioEnd,
    OutAudioStart,
    OutError,
    OutTextDelta,
    OutTextFinal,
    OutToolStatus,
    TextFinal,
    TurnComplete,
    now_ms,
)
from openagent_core.stream.session import StreamSession, _ingress_key
from openagent_core.stream.reply import BatchedReply

logger = logging.getLogger(__name__)




@dataclass
class _Parked:
    """Frames that wait for one closed connection, in order."""

    since: float
    deadline: float
    frames: deque


class RealtimeChannel:
    """Pass-through channel for full-duplex transports.

    The send callable returns ``True`` when the frame reached the
    transport and ``False`` when the transport is closed (the gateway's
    ``_safe_ws_send_json`` follows that contract). On ``False`` the pump
    holds the frame and retries — without that, a WS reconnect mid-turn
    would silently drop ``OutTextFinal`` / ``TurnComplete`` and leave the
    UI stuck on ``Thinking…``. After ``unrecoverable_after_s`` of failed
    sends we surrender the frame and fire ``on_unrecoverable`` so the
    gateway can reap the orphaned session.
    """

    profile = "realtime"

    UNRECOVERABLE_AFTER_S = 60.0
    RETRY_INTERVAL_S = 0.5

    def __init__(
        self,
        session: StreamSession,
        send_wire: Callable[[dict], Awaitable[bool]],
        *,
        encoder: Callable,
        decoder: Callable,
        on_outbound: Callable[[dict], None] | None = None,
        on_unrecoverable: Callable[[], Awaitable[None]] | None = None,
    ):
        self._session = session
        self._encoder = encoder
        self._decoder = decoder
        self._send = send_wire
        self._route_sends: dict[tuple[object, ...], Callable[[dict], Awaitable[bool]]] = {}
        self._route_identities: dict[tuple[object, ...], object] = {}
        self._pump_task: asyncio.Task | None = None
        self._on_outbound = on_outbound
        self._on_unrecoverable = on_unrecoverable
        # Frames for a connection that is closed wait here, per connection.
        # They hold back neither the other connections nor the session.
        self._parked: dict[tuple[object, ...], _Parked] = {}
        self._delivered_at: dict[tuple[object, ...], float] = {}
        self._retry_task: asyncio.Task | None = None

    def rebind(self, send_wire: Callable[[dict], Awaitable[bool]]) -> None:
        """Swap the send target — used when the WS reconnects.

        Atomic on the asyncio loop: the pump rereads ``self._send`` on
        every retry, so a rebind during a stuck send completes the
        delivery on the new transport without losing the frame.
        """
        self._send = send_wire

    def bind_transport(
        self,
        ingress_identity: object,
        send_wire: Callable[[dict], Awaitable[bool]],
    ) -> None:
        """Bind one authenticated ingress without changing other devices.

        A fresh connection from the same device/client instance also adopts
        frames queued for its previous connection.  Different devices and
        Desktop/CLI instance ids remain separate even when they share a
        durable session and account handle.
        """

        key = _ingress_key(ingress_identity)
        self._route_sends[key] = send_wire
        self._route_identities[key] = ingress_identity
        device_id = getattr(ingress_identity, "device_id", None)
        instance_id = getattr(ingress_identity, "client_instance_id", None)
        if not isinstance(device_id, str) or not isinstance(instance_id, str):
            return
        for old_key, old_identity in list(self._route_identities.items()):
            if (
                getattr(old_identity, "device_id", None) == device_id
                and getattr(old_identity, "client_instance_id", None) == instance_id
            ):
                self._route_sends[old_key] = send_wire

    def _send_for_ingress(
        self, ingress_identity: object | None,
    ) -> Callable[[dict], Awaitable[bool]] | None:
        if ingress_identity is None:
            return self._send
        return self._route_sends.get(_ingress_key(ingress_identity))

    async def start(self) -> None:
        if self._pump_task is None or self._pump_task.done():
            self._pump_task = asyncio.create_task(
                self._pump_outbound(),
                name=f"realtime-out:{self._session.session_id}",
            )

    async def on_wire(self, frame: dict) -> None:
        """Decode an inbound wire frame and push it into the session."""
        evt = self._decoder(frame)
        if evt is None:
            return
        await self._session.push_in(evt)

    async def _pump_outbound(self) -> None:
        try:
            while True:
                evt = await self._session.outbound.get()
                held = False
                try:
                    await _authorize_frame(self._session, evt)
                    ingress_identity = self._session.take_outbound_ingress(evt)
                    try:
                        payload = self._encoder(
                            evt,
                            include_local_attachment_paths=bool(
                                getattr(
                                    self._session,
                                    "allow_local_attachment_paths",
                                    False,
                                )
                            ),
                        )
                    except TypeError as e:
                        logger.debug("realtime: drop unwireable event: %s", e)
                        continue
                    if self._on_outbound is not None and not _frame_origins(self._session, evt):
                        try:
                            self._on_outbound(payload)
                        except Exception as e:  # noqa: BLE001
                            logger.debug("realtime: outbound observer raised: %s", e)
                    key = None if ingress_identity is None else _ingress_key(ingress_identity)
                    if key in self._parked:
                        # Keep the order of this connection's frames.
                        self._parked[key].frames.append((evt, payload))
                        held = True
                        continue
                    deadline = time.monotonic() + self.UNRECOVERABLE_AFTER_S
                    while True:
                        await _authorize_frame(self._session, evt)
                        if await self._deliver(key, payload):
                            break
                        if key is not None:
                            self._parked[key] = _Parked(time.monotonic(), deadline, deque([(evt, payload)]))
                            held = True
                            if self._retry_task is None or self._retry_task.done():
                                self._retry_task = asyncio.create_task(
                                    self._retry_parked(), name=f"realtime-retry:{self._session.session_id}")
                            break
                        if time.monotonic() >= deadline:
                            await self._give_up()
                            return
                        await asyncio.sleep(self.RETRY_INTERVAL_S)
                except (PrivacyFence, PrivacyConflict):
                    logger.debug("realtime: discarded a privacy-fenced frame")
                finally:
                    if not held:
                        _release_frame(self._session, evt)
        except asyncio.CancelledError:
            return

    async def _deliver(self, key: tuple[object, ...] | None, payload: dict) -> bool:
        try:
            send = self._send if key is None else self._route_sends.get(key)
            ok = await send(payload) if send is not None else False
        except Exception as e:  # noqa: BLE001
            logger.debug("realtime: send raised: %s", e)
            ok = False
        if ok and key is not None:
            self._delivered_at[key] = time.monotonic()
        return ok

    async def _give_up(self) -> None:
        logger.warning(
            "realtime: dropping frame, no live ws for %.0fs (session=%s)",
            self.UNRECOVERABLE_AFTER_S, self._session.session_id,
        )
        if self._on_unrecoverable is not None:
            try:
                await self._on_unrecoverable()
            except Exception as e:  # noqa: BLE001
                logger.debug("realtime: on_unrecoverable raised: %s", e)

    async def _retry_parked(self) -> None:
        """Deliver parked frames once their connection is back, or drop them.

        A connection that never returns costs its own frames only. The session
        is given up when no other connection received a frame in the meantime.
        """
        try:
            while self._parked:
                await asyncio.sleep(self.RETRY_INTERVAL_S)
                for key in list(self._parked):
                    parked = self._parked[key]
                    while parked.frames:
                        evt, payload = parked.frames[0]
                        try:
                            await _authorize_frame(self._session, evt)
                            if not await self._deliver(key, payload):
                                break
                        except (PrivacyFence, PrivacyConflict):
                            logger.debug("realtime: discarded a privacy-fenced frame")
                        parked.frames.popleft()
                        _release_frame(self._session, evt)
                    if not parked.frames:
                        del self._parked[key]
                    elif time.monotonic() >= parked.deadline:
                        for evt, _payload in parked.frames:
                            _release_frame(self._session, evt)
                        del self._parked[key]
                        self._route_sends.pop(key, None)
                        self._route_identities.pop(key, None)
                        self._delivered_at.pop(key, None)
                        if not any(at >= parked.since for at in self._delivered_at.values()):
                            await self._give_up()
                            if self._pump_task is not None:
                                self._pump_task.cancel()
                            return
                        logger.info("realtime: dropped frames of a closed connection (session=%s)",
                                    self._session.session_id)
        except asyncio.CancelledError:
            return

    async def close(self) -> None:
        for task in (self._pump_task, self._retry_task):
            if task is not None and not task.done() and task is not asyncio.current_task():
                task.cancel()
                try:
                    await task
                except (asyncio.CancelledError, Exception):
                    pass
        for parked in self._parked.values():
            for evt, _payload in parked.frames:
                _release_frame(self._session, evt)
        self._parked.clear()
        await self._session.close()


async def _authorize_frame(session, event):
    check = getattr(session, 'authorize_outbound', None)
    if callable(check):
        await check(event)


def _frame_origins(session, event):
    lookup = getattr(session, 'outbound_origins', None)
    return lookup(event) if callable(lookup) else ()


def _release_frame(session, event):
    release = getattr(session, 'release_outbound', None)
    if callable(release):
        release(event)


class BatchedChannel:
    """Collect-once / send-once channel for bridge-style transports."""

    profile = "batched"

    def __init__(self, session: StreamSession):
        self._session = session

    async def run_one_shot(
        self,
        text: str,
        *,
        attachments: list[dict] | None = None,
        source: str = "user_typed",
        author: dict | None = None,
        execution_origin=None,
        ingress_identity=None,
    ) -> BatchedReply:
        """Push one user message and drain the outbound stream once."""
        # Discard any frames a prior turn left un-drained (e.g. one that
        # exceeded the caller's timeout and finished AFTER we returned). The
        # turn runs as a separate task on the same per-session outbound queue;
        # without this drain, THIS turn would read the PREVIOUS turn's reply
        # (a permanent one-off desync). Safe: run_one_shot is serialised per
        # session and only runs when no turn is in flight.
        _ob = self._session.outbound
        while not _ob.empty():
            try:
                _release_frame(self._session, _ob.get_nowait())
            except asyncio.QueueEmpty:
                break
        sid = self._session.session_id
        msg = TextFinal(
            session_id=sid,
            seq=self._session.next_seq(),
            ts_ms=now_ms(),
            text=text,
            source=source,  # type: ignore[arg-type]
            attachments=tuple(attachments or ()),
            author=author,
        )
        await self._session.push_in(msg, execution_origin=execution_origin, ingress_identity=ingress_identity)

        reply = BatchedReply()
        text_parts: list[str] = []
        audio_started = False

        protected = []
        try:
            while True:
                evt = await self._session.outbound.get()
                protected.append(evt)
                await _authorize_frame(self._session, evt)
                if isinstance(evt, OutTextDelta):
                    text_parts.append(evt.text)
                elif isinstance(evt, OutTextFinal):
                    reply.text = evt.text
                    reply.attachments = list(evt.attachments)
                    reply.parts = list(evt.parts)
                    reply.final_answer = evt.final_answer
                    reply.model = evt.model
                elif isinstance(evt, OutAudioStart):
                    audio_started = True
                    reply.audio_format = evt.format
                    reply.audio_mime = evt.mime
                    reply.voice_id = evt.voice_id
                elif isinstance(evt, OutAudioChunk):
                    if audio_started:
                        reply.audio_chunks.append(evt.data)
                elif isinstance(evt, (OutAudioEnd, OutToolStatus)):
                    # Audio span end: marker only; chunks already buffered above.
                    # Tool status: bridges render via on_status side-channel; the
                    # event is also still queued for channels that want it.
                    pass
                elif isinstance(evt, OutError):
                    reply.errored = True
                    reply.final_answer = None
                    reply.error_text = evt.text
                elif isinstance(evt, TurnComplete):
                    if evt.reason != "completed":
                        reply.final_answer = None
                    break

            # Prefer the canonical OutTextFinal text when present; fall back
            # to the accumulated deltas (some agents skip the final marker).
            if not reply.text and text_parts:
                reply.text = "".join(text_parts)
            for event in protected:
                await _authorize_frame(self._session, event)
            return reply
        finally:
            for event in protected:
                _release_frame(self._session, event)


    async def close(self) -> None:
        await self._session.close()


__all__ = ["BatchedReply", "RealtimeChannel", "BatchedChannel"]
