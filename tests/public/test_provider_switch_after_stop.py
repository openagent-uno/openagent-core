"""One real action, a stop, SQLite reopen, then a different provider."""
import asyncio

import pytest
from openai.types.chat.chat_completion_chunk import ChoiceDeltaToolCall

from openagent_core.core._runner.agent.agent import Agent
from openagent_core.core._runner.team.team import Team
from openagent_core.core.runtime_errors import RunCancelledException
from openagent_core.memory.store.sqlite import SqliteDb
from openagent_core.models.providers.openai.like import OpenAILike
from openagent_core.models.providers.response import ModelResponse


@pytest.mark.asyncio
@pytest.mark.parametrize("team", [False, True])
@pytest.mark.parametrize("reason", ["error", "cancel", "task_cancel", "complete"])
async def test_real_runner_retains_confirmed_effect_once_after_provider_change(tmp_path, team, reason):
    calls, wire = [], []
    waiting = asyncio.Event()

    def record() -> str:
        """Record one observation."""
        calls.append("observed")
        return "effect recorded"

    class LocalModel(OpenAILike):
        async def ainvoke_stream(self, **kwargs):
            if self.id != "initial":
                wire.append(self._format_all_messages(kwargs["messages"]))
                yield ModelResponse(role="assistant", content="ok")
            elif not calls:
                yield ModelResponse(role="assistant", tool_calls=[ChoiceDeltaToolCall(
                    index=0, id="call_write", type="function", function={"name": "record", "arguments": "{}"}
                )])
            else:
                yield ModelResponse(role="assistant", content="streamed reply")
                if reason == "cancel":
                    raise RunCancelledException("cancel diagnostic")
                if reason == "task_cancel":
                    waiting.set()
                    await asyncio.Event().wait()
                if reason == "error":
                    raise RuntimeError("error diagnostic")

    async def stream(model, request):
        db = SqliteDb(db_file=str(tmp_path / "restart.sqlite"), session_table="sessions")
        try:
            options = dict(tools=[record], model=LocalModel(id=model, api_key="fixture"),
                           db=db, add_history_to_context=True, num_history_runs=20)
            if team:
                member = Agent(id="member", model=LocalModel(id="member", api_key="fixture"))
                runner = Team(id="group", members=[member], **options)
            else:
                runner = Agent(id="agent", **options)
            async for _ in runner.arun(request, stream=True, stream_events=True, user_id="owner", session_id="s"):
                pass
        finally:
            db.close()

    if reason == "task_cancel":
        task = asyncio.create_task(stream("initial", "start"))
        try:
            await asyncio.wait_for(waiting.wait(), timeout=5)
        finally:
            task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(task, timeout=5)
    else:
        await stream("initial", "start")
    await stream("next", "continue")
    assert calls == ["observed"]
    assert len(wire) == 1
    messages = [m for m in wire[0] if m["role"] != "system"]
    assert [m["content"] for m in messages if m["role"] == "user"] == ["start", "continue"]
    assert [m["content"] for m in messages if m["role"] == "tool"] == ["effect recorded"]
    assert messages[1]["tool_calls"][0]["id"] == messages[2]["tool_call_id"]
    assert "diagnostic" not in str(messages)
    if reason in {"cancel", "task_cancel"}:
        assert "interrupted" in str(messages)
    if reason in {"cancel", "task_cancel", "complete"}:
        assert str(messages).count("streamed reply") == 1
