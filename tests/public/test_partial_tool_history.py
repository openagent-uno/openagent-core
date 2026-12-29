"""Partial groups retain genuine, unambiguous results across providers."""
import pytest

from openagent_core.core._run_state.agent import RunOutput
from openagent_core.core._run_state.base import RunStatus
from openagent_core.memory.sessions.agent import AgentSession
from openagent_core.memory.sessions.interrupted import consistent_prefix, recover_interrupted_messages
from openagent_core.memory.sessions.team import TeamSession
from openagent_core.models.providers.message import Message
from openagent_core.models.providers.openai.chat import OpenAIChat


def call(key):
    return {"id": key, "type": "function", "function": {"name": "action", "arguments": "{}"}}


def tool(key, text):
    return Message(role="tool", tool_call_id=key, content=text)


@pytest.mark.parametrize("kind", [AgentSession, TeamSession])
@pytest.mark.parametrize("status", [RunStatus.error, RunStatus.cancelled, RunStatus.completed])
def test_interrupted_batch_keeps_only_the_confirmed_result(kind, status):
    user = Message(role="user", content="request")
    assistant = Message(role="assistant", tool_calls=[call("missing"), call("done")])
    source = [user, assistant, tool("done", "observed"), tool("foreign", "unrelated")]
    run = RunOutput(run_id="r", session_id="s", status=status, metadata={"interrupted": True}, messages=source)
    history = kind(session_id="s", runs=[run]).get_messages()
    assert [c["id"] for c in history[1].tool_calls] == ["done"]
    assert history[2].tool_call_id == "done"
    wire = OpenAIChat(id="fixture")._format_all_messages(history)
    assert [row["role"] for row in wire] == ["user", "assistant", "tool", "assistant"]
    assert [c["id"] for c in wire[1]["tool_calls"]] == [wire[2]["tool_call_id"]]
    assert wire[2]["content"] == "observed"
    assert "effects are unknown" in wire[3]["content"]
    assert len(assistant.tool_calls) == 2
    assert run.messages == source
    assert consistent_prefix(source) == [user]
    recovered = recover_interrupted_messages(source)
    assert OpenAIChat(id="fixture")._format_all_messages(recovered) == wire


@pytest.mark.parametrize("duplicates", ["request", "response"])
def test_ambiguous_pairs_are_never_claimed(duplicates):
    user = Message(role="user", content="request")
    calls = [call("id")] * (2 if duplicates == "request" else 1)
    results = [tool("id", "ambiguous")] * (2 if duplicates == "response" else 1)
    group = [user, Message(role="assistant", tool_calls=calls), *results]
    assert recover_interrupted_messages(group) == [user]
