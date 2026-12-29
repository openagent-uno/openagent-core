"""A failed or cancelled run keeps its executed tool calls in history."""

import asyncio

import pytest

from openagent_core.core._run_state.agent import RunOutput
from openagent_core.core._run_state.base import RunContext, RunStatus
from openagent_core.memory.sessions.agent import AgentSession
from openagent_core.memory.sessions.interrupted import (
    INTERRUPTED_NOTE,
    STOPPED_NOTE,
    consistent_prefix,
    keep_interrupted_messages,
    recover_interrupted_messages,
)
from openagent_core.models.providers.message import Message


def _call(call_id, name="shell_exec"):
    return {"id": call_id, "type": "function", "function": {"name": name, "arguments": "{}"}}


def _turn(prompt, *, results=True):
    calls = Message(role="assistant", content=None, tool_calls=[_call("a"), _call("b")])
    tail = [
        Message(role="tool", tool_call_id="a", content="cloned"),
        Message(role="tool", tool_call_id="b", content="tests passed"),
    ] if results else [Message(role="tool", tool_call_id="a", content="cloned")]
    return [Message(role="user", content=prompt), calls, *tail]


def test_consistent_prefix_drops_an_unanswered_tool_call_group():
    complete = _turn("work")
    partial = complete + [Message(role="assistant", tool_calls=[_call("c")])]
    assert consistent_prefix(partial) == complete
    assert [m.content for m in consistent_prefix(_turn("work", results=False))] == ["work"]


def test_failed_run_history_keeps_effects_and_closes_with_a_note():
    failed = RunOutput(run_id="r1", session_id="s", status=RunStatus.error, messages=_turn("clone it"))
    done = RunOutput(
        run_id="r2", session_id="s", status=RunStatus.completed,
        messages=[Message(role="user", content="next"), Message(role="assistant", content="ok")],
    )
    session = AgentSession(session_id="s", runs=[failed, done])

    history = session.get_messages()

    contents = [m.content for m in history]
    assert "cloned" in contents and "tests passed" in contents
    assert history[4].role == "assistant" and history[4].content == INTERRUPTED_NOTE
    assert contents[-2:] == ["next", "ok"]
    # The stored run is not mutated by reading history.
    assert failed.messages[-1].content == "tests passed"


def test_paused_runs_and_explicit_skips_are_still_excluded():
    paused = RunOutput(run_id="p", session_id="s", status=RunStatus.paused, messages=_turn("wait"))
    failed = RunOutput(run_id="f", session_id="s", status=RunStatus.error, messages=_turn("x"))
    session = AgentSession(session_id="s", runs=[paused, failed])
    assert all(m.content != "wait" for m in session.get_messages())
    assert session.get_messages(skip_statuses=[RunStatus.paused, RunStatus.error]) == []


def test_interrupted_run_without_user_message_adds_nothing():
    empty = RunOutput(run_id="e", session_id="s", status=RunStatus.cancelled, messages=[])
    assert AgentSession(session_id="s", runs=[empty]).get_messages() == []


def test_recover_keeps_carried_history_and_the_runs_consistent_part():
    carried = Message(role="user", content="old", from_history=True)
    live = [carried, *_turn("now"), Message(role="assistant", tool_calls=[_call("z")])]
    recovered = recover_interrupted_messages(live)
    assert recovered[0] is carried
    assert [m.content for m in recovered[1:]] == ["now", None, "cloned", "tests passed"]


def test_cleanup_persists_the_live_messages_of_a_failed_run():
    run = RunOutput(run_id="r", session_id="s", status=RunStatus.error)
    context = RunContext(run_id="r", session_id="s")
    context.messages = _turn("deploy") + [Message(role="assistant", tool_calls=[_call("q")])]
    keep_interrupted_messages(run, context)
    assert [m.role for m in run.messages] == ["user", "assistant", "tool", "tool"]

    completed = RunOutput(run_id="c", session_id="s", status=RunStatus.completed)
    keep_interrupted_messages(completed, context)
    assert completed.messages is None


def test_a_stopped_run_keeps_the_text_the_person_already_read():
    run = RunOutput(run_id="r", session_id="s", status=RunStatus.cancelled, content="Cloning.The repository has")
    context = RunContext(run_id="r", session_id="s")
    context.messages = _turn("describe it")
    context.messages[1].content = "Cloning."
    keep_interrupted_messages(run, context)
    assert [m.content for m in run.messages][-2:] == ["tests passed", "The repository has"]

    session = AgentSession(session_id="s", runs=[])
    session.upsert_run(run)
    history = session.get_messages()
    assert history[-1].content == f"The repository has\n\n{STOPPED_NOTE}"
    # The stored answer stays what the person saw.
    assert run.messages[-1].content == "The repository has"


def test_a_stop_before_any_text_still_tells_the_model_it_was_interrupted():
    run = RunOutput(run_id="r", session_id="s", status=RunStatus.cancelled, content="Run r was cancelled")
    context = RunContext(run_id="r", session_id="s")
    context.messages = _turn("describe it")
    keep_interrupted_messages(run, context)
    session = AgentSession(session_id="s", runs=[])
    session.upsert_run(run)
    assert [m.content for m in session.get_messages()][-2:] == ["tests passed", INTERRUPTED_NOTE]


@pytest.mark.asyncio
@pytest.mark.parametrize("team", [False, True])
@pytest.mark.parametrize("stream", [False, True])
@pytest.mark.parametrize("reading", [False, True])
async def test_cancelling_the_task_records_the_turn_before_the_next_one(tmp_path, team, stream, reading):
    """A stop, a correction and a deadline all cancel the task, not the run."""
    from openagent_core.core._runner.agent.agent import Agent as RuntimeAgent
    from openagent_core.core._runner.team.team import Team
    from openagent_core.memory.store.sqlite import SqliteDb
    from openagent_core.models.providers.openai.like import OpenAILike
    from openagent_core.models.providers.response import ModelResponse
    from openagent_core.persistence import closing_stream

    if reading and not stream:
        pytest.skip("only a stream has a reader")
    started = asyncio.Event()

    class SlowModel(OpenAILike):
        async def aresponse(self, **kwargs):
            started.set()
            await asyncio.Event().wait()

        async def aresponse_stream(self, **kwargs):
            yield ModelResponse(role="assistant", content="partial work")
            started.set()
            await asyncio.Event().wait()

    def model():
        return SlowModel(id="fixture", api_key="fixture-only")

    store = SqliteDb(db_file=str(tmp_path / "stopped.sqlite"))
    runner = (Team(id="t", members=[RuntimeAgent(id="m", model=model())], model=model(), db=store) if team
              else RuntimeAgent(id="a", model=model(), db=store))

    async def turn():
        if not stream:
            await runner.arun("clone it", session_id="s")
            return
        async with closing_stream(runner.arun("clone it", session_id="s", stream=True)) as events:
            async for event in events:
                if reading and getattr(event, "content", None):
                    # The reader is cancelled while the generators are suspended.
                    started.set()
                    await asyncio.Event().wait()

    task = asyncio.create_task(turn())
    try:
        await asyncio.wait_for(started.wait(), 10)
        await asyncio.sleep(0)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(task, 10)
        stored = store.get_session("s")
        assert stored is not None and len(stored.runs) == 1
        history = stored.get_messages(skip_roles=["system"])
        assert history[0].content == "clone it"
        assert history[-1].content == (f"partial work\n\n{STOPPED_NOTE}" if stream else INTERRUPTED_NOTE)
    finally:
        store.close()
