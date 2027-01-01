"""A session answers first; a review saves what its turns taught once the conversation pauses."""
import asyncio
from contextlib import asynccontextmanager

import pytest

from openagent_core.core import agent as agent_module
from openagent_core.capabilities import procedure_read_only, procedure_reads
from openagent_core.core.agent import Agent
from openagent_core.core.tool_scope import current_tool_allowlist
from openagent_core.engine import MemoryDB
from openagent_core.learning import memory_review
from openagent_core.learning.checkpoint import _REMINDER_TEMPLATE
from openagent_core.models import catalog, dispatcher
from openagent_core.models.native_provider import NativeProvider
from openagent_core.models.providers.base import Model
from openagent_core.models.providers.response import ModelResponse as ProviderResponse
from openagent_core.stream.events import Interrupt, OutTextFinal, TextFinal, TurnComplete, now_ms
from openagent_core.stream.session import StreamSession

CATALOG = [{"name": "openai", "framework": "api-based", "enabled": True,
            "models": [{"model": "fixture", "enabled": True}]}]
CHECKPOINT = _REMINDER_TEMPLATE.split("{n}")[0]
MISSION = "You are the memory review of a conversation."


class Provider(Model):
    """Records every request exactly as a provider would receive it."""

    requests: list
    hold: asyncio.Event | None = None
    hold_turn: asyncio.Event | None = None
    reviewing: asyncio.Event
    answering: asyncio.Event
    fail_review = False
    during_turn = None

    def invoke(self, *args, **kwargs):
        raise AssertionError("Unexpected synchronous inference")

    def invoke_stream(self, *args, **kwargs):
        raise AssertionError("Unexpected synchronous stream")

    async def ainvoke(self, *args, **kwargs):
        texts = [str(m.content) for m in kwargs["messages"]]
        review = any(MISSION in text for text in texts)
        self.requests.append({"texts": texts, "review": review, "tools": current_tool_allowlist(),
                              "read_only": procedure_read_only()})
        if review:
            self.reviewing.set()
            if self.hold is not None:
                await self.hold.wait()
            if self.fail_review:
                raise RuntimeError("provider down")
            return ProviderResponse(role="assistant", content="saved")
        self.answering.set()
        if self.during_turn is not None:
            self.during_turn()
        if self.hold_turn is not None:
            await self.hold_turn.wait()
        return ProviderResponse(role="assistant", content="Answer %d." % sum(not r["review"] for r in self.requests))

    async def ainvoke_stream(self, *args, **kwargs):
        yield await self.ainvoke(*args, **kwargs)

    def _parse_provider_response(self, response, **kwargs):
        return response

    def _parse_provider_response_delta(self, response):
        return response


class Chat:
    """A real agent, session store and stream session around the recording provider."""

    def __init__(self, directory, monkeypatch, *, config=None, modules=("vault",)):
        self.provider = Provider(id="fixture", provider="openai")
        self.provider.requests, self.provider.reviewing = [], asyncio.Event()
        self.provider.answering = asyncio.Event()
        monkeypatch.setattr(catalog, "_maybe_prime_openrouter_cache", lambda: None)
        monkeypatch.setattr(NativeProvider, "_build_runtime_model", lambda _self: self.provider)
        monkeypatch.setattr(Agent, "_active_module_ids", lambda _self: frozenset(modules))
        self.path = str(directory / "state.sqlite")
        self.config = {"memory": {"vault_reminder": {
            "review_idle_seconds": 0, "review_stop_grace_seconds": 0.5, **(config or {})}}}
        self.seen = []

    async def start(self):
        self.db = MemoryDB(self.path)
        await self.db.connect()
        self.model = dispatcher.ModelDispatcher(CATALOG)
        self.model.set_db(self.db)
        self.agent = Agent(name="test", model=self.model, memory=self.db, config=self.config,
                           owns_memory=False)
        self.agent._initialized = True
        return self

    async def session(self, session_id="s"):
        async def none(_db):
            return None

        session = StreamSession(self.agent, client_id="device", session_id=session_id, handle="owner",
                                coalesce_window_ms=5)
        await session.start(stt_factory=none, tts_factory=none)

        async def read():
            while True:
                self.seen.append(await session.outbound.get())

        session._test_reader = asyncio.create_task(read())
        return session

    async def send(self, session, text, *, ingress=None):
        await session.push_in(TextFinal(session_id=session.session_id, seq=now_ms(), ts_ms=now_ms(),
                                        text=text, source="user_typed"), ingress_identity=ingress)

    async def say(self, session, text, *, turns=None, ingress=None):
        """Send one message and wait for its turn to end."""
        done = sum(isinstance(e, TurnComplete) for e in self.seen) + 1 if turns is None else turns
        await self.send(session, text, ingress=ingress)
        await self.turn_over(session, done)

    async def turn_over(self, session, done):
        async with asyncio.timeout(10):
            while sum(isinstance(e, TurnComplete) for e in self.seen) < done:
                await asyncio.sleep(.01)
            # The frame is queued before the turn writes its end to the journal.
            while session._current_turn is not None and not session._current_turn.done():
                await asyncio.sleep(.01)

    async def review_done(self, session_id="s"):
        async with asyncio.timeout(10):
            while session_id in getattr(self.db, "_memory_reviews", {}):
                await asyncio.sleep(.01)

    @property
    def waiting(self):
        """Reviews that wait or run, by session id."""
        return getattr(self.db, "_memory_reviews", {})

    @property
    def turns(self):
        return [r for r in self.provider.requests if not r["review"]]

    @property
    def reviews(self):
        return [r for r in self.provider.requests if r["review"]]

    async def stop(self, *sessions):
        for session in sessions:
            session._test_reader.cancel()
            await session.close()
        await self.agent.drain_memory_reviews()
        await self.model.shutdown()
        await self.db.close()


@asynccontextmanager
async def chat(tmp_path, monkeypatch, **options):
    value = await Chat(tmp_path, monkeypatch, **options).start()
    sessions = []

    async def open_session(session_id="s"):
        sessions.append(await value.session(session_id))
        return sessions[-1]

    value.open = open_session
    try:
        yield value
    finally:
        await value.stop(*sessions)


@pytest.mark.asyncio
async def test_a_session_turn_answers_without_a_checkpoint_and_is_reviewed_after(tmp_path, monkeypatch):
    async with chat(tmp_path, monkeypatch) as c:
        session = await c.open()
        await c.say(session, "My dog is called Otto")
        await c.review_done()
        assert [e.text for e in c.seen if isinstance(e, OutTextFinal)] == ["Answer 1."]
        assert len(c.turns) == 1 and not any(CHECKPOINT in text for text in c.turns[0]["texts"])
        assert c.turns[0]["tools"] is None
        review, = c.reviews
        assert "USER: My dog is called Otto" in review["texts"][-1]
        assert "ASSISTANT: Answer 1." in review["texts"][-1]
        assert review["tools"] == frozenset({"vault", "vault_gate"})
        assert not any(CHECKPOINT in text for text in review["texts"])
        # The next turn reads the conversation only: nothing of the review.
        await c.say(session, "And the cat?")
        await c.review_done()
        later = c.turns[-1]["texts"]
        assert any("My dog is called Otto" in text for text in later)
        assert not any(MISSION in text or text == "saved" for text in later)
        assert not any(CHECKPOINT in text for text in later)


async def journal(c, session_id="s"):
    return await c.db.list_session_events(session_id, limit=2000)


def transcript(request):
    text = request["texts"][-1]
    return text[text.index("--- the turns ---"):]


@pytest.mark.asyncio
async def test_a_run_no_session_owns_keeps_its_checkpoint_and_cadence(tmp_path, monkeypatch):
    async with chat(tmp_path, monkeypatch) as c:
        for _ in range(3):
            await c.agent.run("Scheduled work", session_id="job")
        assert [any(CHECKPOINT in t for t in r["texts"][-1:]) for r in c.turns] == [True, False, True]
        assert not c.reviews
        # The same holds on a session that a stream session also uses: the run of
        # the session's turn takes the mark, the next run does not find one.
        session = await c.open()
        await c.say(session, "First")
        await c.review_done()
        await c.agent.run("Second, not from the session", session_id="s")
        await c.agent.run("Third, not from the session", session_id="s")
        last = [any(CHECKPOINT in t for t in r["texts"][-1:]) for r in c.turns[-3:]]
        assert last == [False, False, True]
        assert len(c.reviews) == 1


@pytest.mark.asyncio
async def test_a_delegated_child_of_a_session_keeps_its_checkpoint(tmp_path, monkeypatch):
    from openagent_core.core.child_session import run_child_session

    async with chat(tmp_path, monkeypatch) as c:
        session = await c.open()
        await c.say(session, "Start the work")
        await c.review_done()
        before = len(c.reviews)
        result = await run_child_session(
            agent=c.agent, db=c.db, parent_session_id="s", origin="delegation",
            origin_ref={"kind": "task"}, title="Sub task", prompt="Do the sub task",
            owner_client_id="owner")
        await asyncio.sleep(.1)
        assert not result.failed
        child = c.turns[-1]
        assert any("Do the sub task" in text for text in child["texts"])
        assert any(CHECKPOINT in text for text in child["texts"])
        assert len(c.reviews) == before and not c.waiting
        rows = await (await c.db._conn.execute("SELECT session_id FROM memory_reviews")).fetchall()
        assert [row[0] for row in rows] == ["s"]


@pytest.mark.asyncio
async def test_a_review_is_never_checkpointed_or_reviewed_itself(tmp_path, monkeypatch):
    async with chat(tmp_path, monkeypatch) as c:
        session = await c.open()
        await c.say(session, "Remember the port is 8443")
        await c.review_done()
        review, = c.reviews
        assert review["texts"][-1].startswith(MISSION)
        rows = await (await c.db._conn.execute("SELECT session_id FROM memory_reviews")).fetchall()
        # Only the conversation keeps a row: the review's own mark is gone.
        assert [row[0] for row in rows] == ["s"]
        children = await (await c.db._conn.execute(
            "SELECT session_id FROM sessions WHERE session_id LIKE 's::sub::%'")).fetchall()
        assert len(children) == 1
        assert not await journal(c, children[0][0])


@pytest.mark.asyncio
async def test_a_quick_follow_up_cancels_the_waiting_review_and_the_next_one_covers_both(tmp_path, monkeypatch):
    async with chat(tmp_path, monkeypatch, config={"review_idle_seconds": 0.4}) as c:
        session = await c.open()
        await c.say(session, "The deadline is 2031-03-01")
        assert "s" in c.db._memory_reviews and not c.reviews
        await c.say(session, "And the budget is 40 thousand")
        assert not c.reviews
        await c.review_done()
        review, = c.reviews
        assert "The deadline is 2031-03-01" in transcript(review)
        assert "And the budget is 40 thousand" in transcript(review)
        assert transcript(review).count("--- next turn ---") == 1
        assert len(c.turns) == 2


@pytest.mark.asyncio
async def test_a_message_stops_a_running_review_and_its_turns_stay_open(tmp_path, monkeypatch):
    async with chat(tmp_path, monkeypatch) as c:
        c.provider.hold = asyncio.Event()
        session = await c.open()
        await c.say(session, "Use tabs, not spaces")
        await asyncio.wait_for(c.provider.reviewing.wait(), 10)
        assert await memory_review.reviewed_seq(c.db, "s") == 0
        running = c.waiting["s"].task
        c.provider.reviewing.clear()
        c.provider.answering.clear()
        c.provider.hold_turn = asyncio.Event()
        await c.send(session, "Also wrap at 100 columns")
        await asyncio.wait_for(c.provider.answering.wait(), 10)
        # The review is gone before the answer to the new message starts.
        assert running.cancelled() and not c.provider.reviewing.is_set()
        c.provider.hold_turn.set()
        await c.turn_over(session, 2)
        # The stopped review moved nothing: the second one reads both turns.
        c.provider.hold.set()
        await c.review_done()
        assert [e.reason for e in c.seen if isinstance(e, TurnComplete)] == ["completed", "completed"]
        assert "Use tabs, not spaces" in transcript(c.reviews[-1])
        assert "Also wrap at 100 columns" in transcript(c.reviews[-1])
        assert await memory_review.reviewed_seq(c.db, "s") == (await journal(c))[-1]["seq"]


@pytest.mark.asyncio
async def test_a_failed_review_is_repeated_by_the_next_one(tmp_path, monkeypatch):
    async with chat(tmp_path, monkeypatch) as c:
        c.provider.fail_review = True
        session = await c.open()
        await c.say(session, "The staging host moved")
        await c.review_done()
        assert len(c.reviews) >= 1 and await memory_review.reviewed_seq(c.db, "s") == 0
        c.provider.fail_review = False
        before = len(c.reviews)
        await c.say(session, "Thanks")
        await c.review_done()
        assert "The staging host moved" in transcript(c.reviews[-1])
        assert len(c.reviews) > before
        assert await memory_review.reviewed_seq(c.db, "s") == (await journal(c))[-1]["seq"]
        # Reviewed turns are not read again.
        await c.say(session, "One more thing")
        await c.review_done()
        assert "The staging host moved" not in transcript(c.reviews[-1])
        assert "One more thing" in transcript(c.reviews[-1])


@pytest.mark.asyncio
async def test_closing_the_session_starts_its_waiting_review_and_keeps_it(tmp_path, monkeypatch):
    async with chat(tmp_path, monkeypatch, config={"review_idle_seconds": 600}) as c:
        session = await c.open()
        await c.say(session, "I prefer short answers")
        assert not c.reviews
        session._test_reader.cancel()
        await session.close()
        await c.review_done()
        assert "I prefer short answers" in transcript(c.reviews[0])
        # A new session object on the same id still stops a review of that id.
        c.provider.hold = asyncio.Event()
        c.provider.reviewing.clear()
        again = await c.open()
        await c.say(again, "And no emoji")
        again._test_reader.cancel()
        await again.close()
        await asyncio.wait_for(c.provider.reviewing.wait(), 10)
        third = await c.open()
        running = c.db._memory_reviews["s"].task
        await c.say(third, "Hello again")
        assert running.cancelled()
        c.provider.hold.set()
        third._test_reader.cancel()
        await third.close()
        await c.review_done()
        assert "And no emoji" in transcript(c.reviews[-1]) and "Hello again" in transcript(c.reviews[-1])


@pytest.mark.asyncio
async def test_a_stop_waits_for_reviews_only_for_its_grace(tmp_path, monkeypatch):
    async with chat(tmp_path, monkeypatch, config={"review_idle_seconds": 600,
                                                   "review_stop_grace_seconds": 0.3}) as c:
        session = await c.open()
        await c.say(session, "The API key rotates monthly")
        # A waiting review starts at the stop and finishes within the grace.
        await c.agent.drain_memory_reviews()
        assert len(c.reviews) == 1 and not c.db._memory_reviews
        assert await memory_review.reviewed_seq(c.db, "s") == (await journal(c))[-1]["seq"]
        # One that does not finish is cancelled, and the stop goes on.
        c.provider.hold = asyncio.Event()
        await c.say(session, "And the region is eu-west")
        running = c.db._memory_reviews["s"].task
        started = asyncio.get_running_loop().time()
        await c.agent.drain_memory_reviews()
        assert asyncio.get_running_loop().time() - started < 3
        assert running.cancelled() and not c.db._memory_reviews
        assert "And the region is eu-west" in transcript(c.reviews[-1])
        assert await memory_review.reviewed_seq(c.db, "s") < (await journal(c))[-1]["seq"]


@pytest.mark.asyncio
async def test_a_stop_is_not_held_by_a_review_that_ignores_cancellation(tmp_path, monkeypatch):
    released = asyncio.Event()

    async def stubborn(**_kwargs):
        while not released.is_set():
            try:
                await asyncio.sleep(30)
            except asyncio.CancelledError:
                pass
        return "reviewed"

    monkeypatch.setattr(memory_review, "run_review", stubborn)
    async with chat(tmp_path, monkeypatch, config={"review_stop_grace_seconds": 0.2}) as c:
        session = await c.open()
        await c.say(session, "Anything")
        started = asyncio.get_running_loop().time()
        await c.agent.drain_memory_reviews()
        assert asyncio.get_running_loop().time() - started < 4
        released.set()


@pytest.mark.asyncio
@pytest.mark.parametrize("config, modules, checkpoint", [
    ({"enabled": False}, ("vault",), False),
    ({"review_after_answer": False}, ("vault",), True),
    ({}, (), False),
])
async def test_without_a_review_the_turn_is_exactly_as_before(tmp_path, monkeypatch, config, modules, checkpoint):
    async with chat(tmp_path, monkeypatch, config=config, modules=modules) as c:
        session = await c.open()
        await c.say(session, "My team is four people")
        await asyncio.sleep(.1)
        assert not c.reviews and not getattr(c.db, "_memory_reviews", None)
        assert any(CHECKPOINT in text for text in c.turns[0]["texts"]) is checkpoint
        end = [e for e in await journal(c) if e["type"] == "turn/end"][-1]
        assert "memory_review" not in end["data"]
        row = await (await c.db._conn.execute("SELECT mark, taken FROM memory_reviews")).fetchone()
        assert row is None or tuple(row) == (None, None)


@pytest.mark.asyncio
async def test_a_read_only_turn_takes_no_mark_and_is_never_reviewed(tmp_path, monkeypatch):
    async with chat(tmp_path, monkeypatch) as c:
        with procedure_reads(()):
            session = await c.open()
        await c.say(session, "Dry run: what would you store?")
        await asyncio.sleep(.1)
        assert not c.reviews
        assert not any(CHECKPOINT in text for text in c.turns[0]["texts"])
        end = [e for e in await journal(c) if e["type"] == "turn/end"][-1]
        assert end["data"]["reason"] == "completed" and "memory_review" not in end["data"]
        # The unused mark is cleared: a later run of the session cannot take it.
        row = await (await c.db._conn.execute("SELECT mark, taken FROM memory_reviews")).fetchone()
        assert tuple(row) == (None, None)
        await c.agent.run("From a schedule", session_id="s")
        assert not c.reviews


@pytest.mark.asyncio
async def test_what_was_reviewed_survives_a_restart(tmp_path, monkeypatch):
    async with chat(tmp_path, monkeypatch) as c:
        session = await c.open()
        await c.say(session, "Before the restart")
        await c.review_done()
        c.provider.hold = asyncio.Event()
        c.provider.reviewing.clear()
        await c.say(session, "Stopped by the restart")
        await asyncio.wait_for(c.provider.reviewing.wait(), 10)
    async with chat(tmp_path, monkeypatch) as c:
        session = await c.open()
        await c.say(session, "After the restart")
        await c.review_done()
        review, = c.reviews
        assert "Before the restart" not in transcript(review)
        assert "Stopped by the restart" in transcript(review)
        assert "After the restart" in transcript(review)


@pytest.mark.asyncio
async def test_a_stale_mark_is_not_taken(tmp_path, monkeypatch):
    async with chat(tmp_path, monkeypatch) as c:
        mark = await memory_review.mark_turn(c.db, "late")
        await c.db._conn.execute("UPDATE memory_reviews SET marked_at = marked_at - ? WHERE session_id = 'late'",
                                 (memory_review.MARK_FRESH_SECONDS + 1,))
        await c.db._conn.commit()
        await c.agent.run("Queued for a long time", session_id="late")
        assert any(CHECKPOINT in text for text in c.turns[0]["texts"])
        assert await memory_review.settle_mark(c.db, "late", mark) is False


@pytest.mark.asyncio
async def test_a_run_executed_outside_the_session_task_still_takes_the_mark(tmp_path, monkeypatch):
    """A host may execute the turn in a worker that shares nothing with the session but the store."""
    import contextvars

    async with chat(tmp_path, monkeypatch) as c:
        real = c.agent
        jobs: asyncio.Queue = asyncio.Queue()

        async def worker():
            while True:
                kwargs, out = await jobs.get()
                try:
                    async for event in real.run_stream(**kwargs):
                        await out.put(event)
                finally:
                    await out.put(None)

        # Started from an empty context, before any session exists.
        executor = asyncio.get_running_loop().create_task(worker(), context=contextvars.Context())

        class Host:
            def __getattr__(self, name):
                return getattr(real, name)

            async def run_stream(self, **kwargs):
                out: asyncio.Queue = asyncio.Queue()
                await jobs.put((kwargs, out))
                while (event := await out.get()) is not None:
                    yield event

        monkeypatch.setattr(Agent, "_active_module_ids", lambda _self: frozenset({"vault"}))
        c.agent = Host()
        try:
            session = await c.open()
            await c.say(session, "The office is in Turin")
            await c.review_done()
        finally:
            c.agent = real
            executor.cancel()
        assert not any(CHECKPOINT in text for text in c.turns[0]["texts"])
        end = [e for e in await journal(c) if e["type"] == "turn/end"][-1]
        assert end["data"]["memory_review"] is True
        assert "The office is in Turin" in transcript(c.reviews[0])


@pytest.mark.asyncio
async def test_a_turn_the_journal_has_no_user_message_for_keeps_its_checkpoint(tmp_path, monkeypatch):
    """A review reads the journal: a turn it could not read is not left to it."""
    async with chat(tmp_path, monkeypatch) as c:
        session = StreamSession(c.agent, client_id="bridge", session_id="s", handle="owner")
        result = await session.run_one_shot("The invoice number is 2031-17")
        await asyncio.sleep(.1)
        assert result["text"] == "Answer 1."
        assert any(CHECKPOINT in text for text in c.turns[0]["texts"])
        assert not c.reviews and not c.waiting and not await marks(c)
        end = [e for e in await journal(c) if e["type"] == "turn/end"][-1]
        assert "memory_review" not in end["data"]
        await session.close()


@pytest.mark.asyncio
async def test_a_turn_that_owes_no_review_starts_the_one_it_stopped_again(tmp_path, monkeypatch):
    async with chat(tmp_path, monkeypatch, config={"review_idle_seconds": 0.3}) as c:
        session = await c.open()
        await c.say(session, "The launch is on 2031-05-02")
        waiting = c.waiting["s"].task
        # A turn without a journal entry of its own, on another session object.
        other = StreamSession(c.agent, client_id="bridge", session_id="s", handle="owner")
        await other.run_one_shot("Ping")
        assert waiting.cancelled() and not c.reviews
        await c.review_done()
        review, = c.reviews
        assert "The launch is on 2031-05-02" in transcript(review) and "Ping" not in transcript(review)
        # An interrupted turn does the same.
        c.provider.hold_turn, c.provider.hold = asyncio.Event(), asyncio.Event()
        c.provider.answering.clear()
        c.provider.hold_turn.set()
        await c.say(session, "And the venue is the old mill")
        c.provider.hold_turn.clear()
        c.provider.answering.clear()
        await c.send(session, "Forget it")
        await asyncio.wait_for(c.provider.answering.wait(), 10)
        assert c.waiting["s"].task is None
        await session.push_in(Interrupt(session_id="s", seq=now_ms(), ts_ms=now_ms()))
        c.provider.hold.set()
        await c.review_done()
        assert "And the venue is the old mill" in transcript(c.reviews[-1])
        assert await memory_review.reviewed_seq(c.db, "s") >= [
            e for e in await journal(c) if e["data"].get("memory_review")][-1]["seq"]
        await other.close()


@pytest.mark.asyncio
async def test_a_review_started_again_by_a_read_only_turn_can_still_write(tmp_path, monkeypatch):
    async with chat(tmp_path, monkeypatch, config={"review_idle_seconds": 0.3}) as c:
        session = await c.open()
        with procedure_reads(()):
            dry = await c.open()
        await c.say(session, "My manager is Ada")
        await c.say(dry, "Dry run: what do you know?")
        await c.review_done()
        assert c.turns[-1]["read_only"] is True
        review, = c.reviews
        assert review["read_only"] is False
        assert "My manager is Ada" in transcript(review) and "Dry run" not in transcript(review)


async def marks(c):
    return [tuple(row) for row in await (await c.db._conn.execute(
        "SELECT mark, taken FROM memory_reviews WHERE session_id = 's'")).fetchall()]


@pytest.mark.asyncio
async def test_an_interrupted_turn_is_not_reviewed_and_leaves_no_mark(tmp_path, monkeypatch):
    async with chat(tmp_path, monkeypatch) as c:
        c.provider.hold_turn = asyncio.Event()
        session = await c.open()
        await c.send(session, "Never mind this one")
        await asyncio.wait_for(c.provider.answering.wait(), 10)
        await session.push_in(Interrupt(session_id="s", seq=now_ms(), ts_ms=now_ms()))
        await c.turn_over(session, 1)
        assert [e.reason for e in c.seen if isinstance(e, TurnComplete)] != ["completed"]
        end = [e for e in await journal(c) if e["type"] == "turn/end"][-1]
        assert "memory_review" not in end["data"]
        assert await marks(c) == [(None, None)]
        assert not c.reviews and not c.waiting
        # A run that comes later on this session finds no mark left behind.
        c.provider.hold_turn = None
        await c.agent.run("From a schedule", session_id="s")
        assert not c.reviews and await marks(c) == [(None, None)]
        # The next turn that completes is reviewed alone.
        await c.say(session, "This one counts")
        await c.review_done()
        assert "This one counts" in transcript(c.reviews[-1])
        assert "ASSISTANT: Answer" in transcript(c.reviews[-1])
        assert transcript(c.reviews[-1]).count("--- next turn ---") == 0


@pytest.mark.asyncio
async def test_a_message_sent_while_the_answer_runs_is_reviewed_with_the_turn_that_replaces_it(tmp_path, monkeypatch):
    async with chat(tmp_path, monkeypatch) as c:
        c.provider.hold_turn = asyncio.Event()
        session = await c.open()
        await c.send(session, "First half")
        await asyncio.wait_for(c.provider.answering.wait(), 10)
        await c.send(session, "Second half")
        async with asyncio.timeout(10):
            while len(c.turns) < 2:
                await asyncio.sleep(.01)
        c.provider.hold_turn.set()
        await c.turn_over(session, 1)
        await c.review_done()
        # The replaced run took a mark too: it is settled, and one turn is reviewed.
        assert [e.reason for e in c.seen if isinstance(e, TurnComplete)] == ["completed"]
        assert await marks(c) == [(None, None)]
        review, = c.reviews
        assert "USER: First half" in transcript(review) and "USER: Second half" in transcript(review)
        assert transcript(review).count("ASSISTANT:") == 1
        assert not any(CHECKPOINT in text for r in c.turns for text in r["texts"][-1:])


@pytest.mark.asyncio
async def test_a_turn_that_showed_protected_content_is_not_reviewed(tmp_path, monkeypatch):
    async with chat(tmp_path, monkeypatch) as c:
        session = await c.open()
        # What the session records when a frame of the turn carries protected origins.
        c.provider.during_turn = lambda: setattr(session, "_memory_turn_protected", True)
        await c.say(session, "Read me the sealed note")
        await asyncio.sleep(.1)
        assert not c.reviews and not c.waiting
        end = [e for e in await journal(c) if e["type"] == "turn/end"][-1]
        assert end["data"]["reason"] == "completed" and "memory_review" not in end["data"]
        assert await marks(c) == [(None, None)]
        # The next turn starts clean and is reviewed without the protected one.
        c.provider.during_turn = None
        await c.say(session, "And the weather?")
        await c.review_done()
        assert "And the weather?" in transcript(c.reviews[-1])
        assert "sealed note" not in transcript(c.reviews[-1])


@pytest.mark.asyncio
async def test_revoking_the_device_of_a_turn_stops_its_review(tmp_path, monkeypatch):
    from openagent_core.core.execution_origin import TrustedIngressIdentity

    async with chat(tmp_path, monkeypatch) as c:
        c.provider.hold = asyncio.Event()
        session = await c.open()
        await c.say(session, "Sent from the phone",
                    ingress=TrustedIngressIdentity(device_id="phone", connection_id="c1"))
        await asyncio.wait_for(c.provider.reviewing.wait(), 10)
        running = c.db._memory_reviews["s"].task
        await session.revoke_ingress_device("laptop")
        assert not running.done()
        await session.revoke_ingress_device("phone")
        assert running.cancelled() and "s" not in c.db._memory_reviews
        assert await memory_review.reviewed_seq(c.db, "s") == 0


@pytest.mark.asyncio
async def test_the_first_review_of_an_old_conversation_starts_after_its_last_turn(tmp_path, monkeypatch):
    async with chat(tmp_path, monkeypatch, config={"review_after_answer": False}) as c:
        session = await c.open()
        await c.say(session, "Said before reviews existed")
        old_end = [e for e in await journal(c) if e["type"] == "turn/end"][-1]["seq"]
        assert not await marks(c)
    async with chat(tmp_path, monkeypatch) as c:
        c.provider.hold = asyncio.Event()
        session = await c.open()
        await c.say(session, "Said after")
        await asyncio.wait_for(c.provider.reviewing.wait(), 10)
        assert await memory_review.reviewed_seq(c.db, "s") == old_end
        c.provider.hold.set()
        await c.review_done()
        assert "Said before reviews existed" not in transcript(c.reviews[-1])
        assert "Said after" in transcript(c.reviews[-1])
        assert await memory_review.reviewed_seq(c.db, "s") > old_end


@pytest.mark.asyncio
async def test_deleting_the_session_deletes_its_review_state(tmp_path, monkeypatch):
    async with chat(tmp_path, monkeypatch) as c:
        session = await c.open()
        await c.say(session, "Keep this until I delete the chat")
        await c.review_done()
        assert await memory_review.reviewed_seq(c.db, "s") > 0
        await c.db.purge_session("s")
        await c.db._conn.commit()
        assert not await marks(c)
        assert await memory_review.reviewed_seq(c.db, "s") == 0


def test_the_transcript_of_a_review_is_bounded_and_says_what_it_left_out():
    text = "a" * 30_000 + "MIDDLE" + "z" * 30_000
    cut = memory_review._digest(text)
    assert len(cut) < memory_review.TRANSCRIPT_CHAR_BUDGET + 100
    assert cut.startswith("aaa") and cut.endswith("zzz") and "MIDDLE" not in cut
    assert "characters in the middle were left out" in cut
    assert memory_review._digest("short") == "short"


def test_settings_come_from_the_reminder_family_and_reject_nonsense():
    settings = memory_review.MemoryReviewSettings.from_config
    assert settings({}) == memory_review.MemoryReviewSettings(True, 15.0, 20.0)
    assert not settings({"memory": {"vault_reminder": {"enabled": False}}}).enabled
    assert not settings({"memory": {"vault_reminder": {"review_after_answer": False}}}).enabled
    tuned = settings({"memory": {"vault_reminder": {"review_idle_seconds": 0, "review_stop_grace_seconds": "5"}}})
    assert (tuned.idle_seconds, tuned.stop_grace_seconds) == (0.0, 5.0)
    odd = settings({"memory": {"vault_reminder": {"review_idle_seconds": -1, "review_stop_grace_seconds": "x"}}})
    assert (odd.idle_seconds, odd.stop_grace_seconds) == (15.0, 20.0)
