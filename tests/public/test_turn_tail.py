"""A turn ends at its completion frame: the context measurement never delays the next message."""
import asyncio
from types import SimpleNamespace
from unittest.mock import patch

import pytest

from openagent_core.stream.events import (
    ContextReport, Interrupt, OutTextFinal, TextFinal, TurnComplete, now_ms,
)
from openagent_core.stream.session import StreamSession

MEASURE = "openagent_core.core.context_report.build_context_report_async"


class Chat:
    name, db = "chat", None

    def __init__(self, stubborn=(), slow=()):
        self.messages, self.cancels = [], 0
        # A message named here ignores cancellation until its event is set,
        # like a provider that keeps generating after a stop.
        self.stubborn = dict(stubborn)
        # A message named here is still generating when the test acts.
        self.slow = set(slow)

    async def run_stream(self, *, message, user_id, session_id, attachments=None, on_status=None, author=None):
        self.messages.append(message)
        yield {"kind": "delta", "text": f"Answer to {message}."}
        if message in self.slow:
            await asyncio.Event().wait()
        release = self.stubborn.get(message)
        while release is not None and not release.is_set():
            try:
                await release.wait()
            except asyncio.CancelledError:
                pass
        yield {"kind": "done", "text": f"Answer to {message}."}

    async def request_cancel(self, _session_id):
        self.cancels += 1
        return False

    def last_response_meta(self, _session_id):
        return {"model": "chat"}


class Worker:
    """A measurement like the shared worker's: a read that began always ends.

    Each call waits for its own gate. A cancellation lands only after the read,
    as ``complete_before_cancelling`` does; ``late`` returns the report even
    then, like a read that finished just as it was cancelled.
    """

    def __init__(self, *, late=False):
        self.calls, self.running, self.late = 0, 0, late
        self.most_at_once = 0
        self.gates = [asyncio.Event() for _ in range(4)]
        self.started = [asyncio.Event() for _ in range(4)]

    async def __call__(self, _agent, _session_id):
        number = self.calls
        self.calls += 1
        self.running += 1
        self.most_at_once = max(self.most_at_once, self.running)
        self.started[number].set()
        read = asyncio.ensure_future(self.gates[number].wait())
        try:
            try:
                await asyncio.shield(read)
            except asyncio.CancelledError:
                await read
                if not self.late:
                    raise
        finally:
            self.running -= 1
        return {"used_tokens": number + 1}


async def none(_db):
    return None


async def opened(agent, **options):
    session = StreamSession(agent, client_id="c", session_id="s", coalesce_window_ms=0, **options)
    await session.start(stt_factory=none, tts_factory=none)
    seen = []

    async def drain():
        while True:
            seen.append(await session.outbound.get())

    return session, seen, asyncio.create_task(drain())


def text(seq, body):
    return TextFinal(session_id="s", seq=seq, ts_ms=now_ms(), text=body, source="user_typed")


async def completed(seen, count):
    async with asyncio.timeout(5):
        while sum(isinstance(e, TurnComplete) for e in seen) < count:
            await asyncio.sleep(.01)


async def settled():
    for _ in range(20):
        await asyncio.sleep(0)


def reports(seen):
    return [e.report for e in seen if isinstance(e, ContextReport)]


@pytest.mark.asyncio
async def test_the_next_message_does_not_wait_for_a_measurement_that_cannot_be_stopped():
    worker, agent = Worker(), Chat()
    session, seen, reader = await opened(agent)
    try:
        with patch(MEASURE, worker):
            await session.push_in(text(1, "A"))
            await completed(seen, 1)
            await asyncio.wait_for(worker.started[0].wait(), 5)
            # The first read is still running and cannot be cancelled.
            await session.push_in(text(2, "B"))
            await completed(seen, 2)
            await settled()
            # The second measurement waits for the worker instead of taking another.
            assert (worker.calls, worker.running) == (1, 1)
            assert reports(seen) == []
            worker.gates[0].set()
            worker.gates[1].set()
            async with asyncio.timeout(5):
                while not reports(seen):
                    await asyncio.sleep(.01)
    finally:
        reader.cancel()
        await session.close()
    # The second message is its own turn and nothing had to be stopped for it.
    assert agent.messages == ["A", "B"]
    assert agent.cancels == 0
    assert [e.text for e in seen if isinstance(e, OutTextFinal)] == ["Answer to A.", "Answer to B."]
    assert [e.reason for e in seen if isinstance(e, TurnComplete)] == ["completed", "completed"]
    assert worker.most_at_once == 1
    # Only the turn that is still current reports its context.
    assert reports(seen) == [{"used_tokens": 2}]


@pytest.mark.asyncio
async def test_a_read_that_ends_after_the_next_turn_began_publishes_nothing():
    worker = Worker(late=True)
    held = asyncio.Event()
    agent = Chat(stubborn={"B": held})
    session, seen, reader = await opened(agent)
    try:
        with patch(MEASURE, worker):
            await session.push_in(text(1, "A"))
            await completed(seen, 1)
            await asyncio.wait_for(worker.started[0].wait(), 5)
            await session.push_in(text(2, "B"))
            async with asyncio.timeout(5):
                while agent.messages != ["A", "B"]:
                    await asyncio.sleep(.01)
            # B is running; the read of A's measurement ends now and returns a report.
            worker.gates[0].set()
            await settled()
            assert reports(seen) == []
            held.set()
            worker.gates[1].set()
            await completed(seen, 2)
            async with asyncio.timeout(5):
                while not reports(seen):
                    await asyncio.sleep(.01)
    finally:
        held.set()
        reader.cancel()
        await session.close()
    assert reports(seen) == [{"used_tokens": 2}]


@pytest.mark.asyncio
async def test_a_detached_turn_that_ends_late_leaves_the_current_measurement_alone():
    worker = Worker()
    release = asyncio.Event()
    agent = Chat(stubborn={"A": release})
    session, seen, reader = await opened(agent)
    try:
        with patch(MEASURE, worker), patch("openagent_core.stream.session.BARGE_IN_DRAIN_TIMEOUT", .05):
            await session.push_in(text(1, "A"))
            async with asyncio.timeout(5):
                while not agent.messages:
                    await asyncio.sleep(.01)
            await settled()
            # A ignores the stop and is detached; B runs and starts to measure.
            await session.push_in(text(2, "B"))
            await asyncio.wait_for(worker.started[0].wait(), 5)
            measurement = session._context_report_task
            release.set()
            async with asyncio.timeout(5):
                while session._detached_turns:
                    await asyncio.sleep(.01)
            await settled()
            assert session._context_report_task is measurement and not measurement.cancelled()
            worker.gates[0].set()
            async with asyncio.timeout(5):
                while not reports(seen):
                    await asyncio.sleep(.01)
            await settled()
    finally:
        release.set()
        reader.cancel()
        await session.close()
    assert worker.calls == 1
    assert reports(seen) == [{"used_tokens": 1}]


@pytest.mark.asyncio
async def test_a_stop_after_the_turn_drops_its_measurement():
    worker = Worker(late=True)
    session, seen, reader = await opened(Chat())
    try:
        with patch(MEASURE, worker):
            await session.push_in(text(1, "A"))
            await completed(seen, 1)
            await asyncio.wait_for(worker.started[0].wait(), 5)
            # The turn is over; a stop, reset or clear arrives while it is measured.
            await session.push_in(Interrupt(session_id="s", seq=2, ts_ms=now_ms()))
            await completed(seen, 2)
            worker.gates[0].set()
            await settled()
    finally:
        reader.cancel()
        await session.close()
    assert [e.reason for e in seen if isinstance(e, TurnComplete)] == ["completed", "cancelled"]
    assert reports(seen) == []


@pytest.mark.asyncio
async def test_a_turn_that_is_stopped_while_it_runs_reports_nothing():
    worker, agent = Worker(), Chat(slow={"A"})
    session, seen, reader = await opened(agent)
    try:
        with patch(MEASURE, worker):
            await session.push_in(text(1, "A"))
            async with asyncio.timeout(5):
                while not agent.messages:
                    await asyncio.sleep(.01)
            await settled()
            await session.push_in(Interrupt(session_id="s", seq=2, ts_ms=now_ms()))
            await completed(seen, 1)
            await settled()
    finally:
        reader.cancel()
        await session.close()
    # Nothing follows the acknowledgement of the stop; the next turn reports.
    assert [e.reason for e in seen if isinstance(e, TurnComplete)] == ["cancelled"]
    assert worker.calls == 0 and reports(seen) == []


def slow_publish(session):
    """Hold a report inside ``_publish``, where a privacy publisher is awaited."""
    original, entered, leave = session._publish, asyncio.Event(), asyncio.Event()

    async def publish(evt, **options):
        if isinstance(evt, ContextReport):
            entered.set()
            await leave.wait()
        await original(evt, **options)

    session._publish = publish
    return entered, leave


@pytest.mark.asyncio
async def test_closing_drops_a_report_that_is_already_on_its_way_out():
    worker = Worker()
    session, seen, reader = await opened(Chat())
    entered, leave = slow_publish(session)

    async def review():
        # ``close`` awaits here first; the report could be queued meanwhile.
        if session._closed:
            leave.set()
            await settled()

    session._preempt_review = review
    try:
        with patch(MEASURE, worker):
            await session.push_in(text(1, "A"))
            await completed(seen, 1)
            worker.gates[0].set()
            await asyncio.wait_for(entered.wait(), 5)
            await session.close()
            await settled()
    finally:
        reader.cancel()
    assert reports(seen) == []


@pytest.mark.asyncio
async def test_revoking_drops_a_report_before_it_waits_for_the_dispatch_lock():
    worker = Worker()
    session, seen, reader = await opened(Chat())
    entered, leave = slow_publish(session)
    phone = SimpleNamespace(device_id="phone", auth_epoch=3)
    try:
        with patch(MEASURE, worker):
            await session.push_in(text(1, "A"), ingress_identity=phone)
            await completed(seen, 1)
            worker.gates[0].set()
            await asyncio.wait_for(entered.wait(), 5)
            async with session._dispatch_lock:
                revoking = asyncio.create_task(session.revoke_ingress_device("phone"))
                await settled()
                leave.set()
                await settled()
            assert await revoking is True
    finally:
        reader.cancel()
        await session.close()
    assert reports(seen) == []


@pytest.mark.asyncio
async def test_revoking_the_device_of_a_finished_turn_drops_its_measurement():
    worker = Worker(late=True)
    session, seen, reader = await opened(Chat())
    phone = SimpleNamespace(device_id="phone", auth_epoch=0)
    try:
        with patch(MEASURE, worker):
            await session.push_in(text(1, "A"), ingress_identity=phone)
            await completed(seen, 1)
            await asyncio.wait_for(worker.started[0].wait(), 5)
            assert await session.revoke_ingress_device("laptop") is False
            assert await session.revoke_ingress_device("phone") is True
            worker.gates[0].set()
            await settled()
    finally:
        reader.cancel()
        await session.close()
    assert reports(seen) == []


@pytest.mark.asyncio
async def test_access_is_checked_again_when_the_read_ends():
    worker = Worker()
    session, seen, reader = await opened(Chat())
    phone = SimpleNamespace(device_id="phone", auth_epoch=0)
    try:
        with patch(MEASURE, worker):
            await session.push_in(text(1, "A"), ingress_identity=phone)
            await completed(seen, 1)
            await asyncio.wait_for(worker.started[0].wait(), 5)
            measurement = session._context_report_task
            # The barrier rises while the worker reads, and nothing dropped the task.
            session._revoked_ingress_epochs["phone"] = 1
            worker.gates[0].set()
            await asyncio.wait({measurement}, timeout=5)
            await settled()
    finally:
        reader.cancel()
        await session.close()
    assert reports(seen) == []


@pytest.mark.asyncio
async def test_a_one_shot_turn_returns_with_its_report_published():
    async def measure(_agent, _session_id):
        await asyncio.sleep(0)
        return {"used_tokens": 7}

    session = StreamSession(Chat(), client_id="c", session_id="s")
    with patch(MEASURE, measure):
        result = await session.run_one_shot("A")
    frames = []
    while not session.outbound.empty():
        frames.append(session.outbound.get_nowait())
    assert result["text"] == "Answer to A."
    kinds = [type(e) for e in frames if isinstance(e, (TurnComplete, ContextReport))]
    assert kinds == [TurnComplete, ContextReport]


@pytest.mark.asyncio
async def test_closing_does_not_wait_for_a_long_read_and_nothing_is_published_after():
    worker = Worker(late=True)
    session, seen, reader = await opened(Chat())
    try:
        with patch(MEASURE, worker), patch("openagent_core.stream.session.CONTEXT_REPORT_CLOSE_DRAIN", .05):
            await session.push_in(text(1, "A"))
            await completed(seen, 1)
            await asyncio.wait_for(worker.started[0].wait(), 5)
            # B overtakes the read of A, which cannot stop, and waits for the worker.
            await session.push_in(text(2, "B"))
            await completed(seen, 2)
            await settled()
            await asyncio.wait_for(session.close(), 2)
            # B's measurement never got the worker and ended at once. The read
            # of A is still running; the session keeps its task until it ends.
            parked = set(session._detached_turns)
            assert len(parked) == 1 and worker.running == 1
            worker.gates[0].set()
            await asyncio.wait(parked, timeout=5)
            await settled()
    finally:
        reader.cancel()
    assert not session._detached_turns
    assert (worker.calls, worker.running) == (1, 0)
    assert reports(seen) == []


@pytest.mark.asyncio
async def test_closing_waits_only_briefly_for_a_read_in_progress():
    worker = Worker(late=True)
    session, seen, reader = await opened(Chat())
    try:
        with patch(MEASURE, worker), patch("openagent_core.stream.session.CONTEXT_REPORT_CLOSE_DRAIN", .05):
            await session.push_in(text(1, "A"))
            await completed(seen, 1)
            await asyncio.wait_for(worker.started[0].wait(), 5)
            await asyncio.wait_for(session.close(), 2)
            parked = set(session._detached_turns)
            assert len(parked) == 1 and worker.running == 1
            worker.gates[0].set()
            await asyncio.wait(parked, timeout=5)
            await settled()
    finally:
        reader.cancel()
    assert not session._detached_turns and worker.running == 0
    assert reports(seen) == []


def test_a_measurement_leaves_the_receipt_of_the_running_turn_alone():
    from openagent_core.engine import Agent

    agent = Agent()
    agent._combined_system_prompt("chat")
    assert agent.prompt_receipt("chat")
    agent._prompt_receipts[agent._response_meta_key("chat")] = ("the running turn",)
    assert agent._measure_system_prompt("chat").startswith("You are an agent running on OpenAgent")
    assert agent._prompt_receipts[agent._response_meta_key("chat")] == ("the running turn",)
    # A session that never ran a turn gets no receipt from being measured.
    agent._measure_system_prompt("never-ran")
    assert agent._response_meta_key("never-ran") not in agent._prompt_receipts
