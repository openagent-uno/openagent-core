"""Model history only fills missing answers after complete tool groups."""
from copy import deepcopy

import pytest

from openagent_core.core._run_state.agent import RunOutput
from openagent_core.core._run_state.base import RunStatus
from openagent_core.core._run_state.team import TeamRunOutput
from openagent_core.memory.sessions.agent import AgentSession
from openagent_core.memory.sessions.team import TeamSession
from openagent_core.models.providers.message import Message


@pytest.mark.parametrize("run_cls,session_cls", [(RunOutput, AgentSession), (TeamRunOutput, TeamSession)])
@pytest.mark.parametrize("results", [("a", "b"), ("a",), ("a", "a"), ("a", "foreign")])
def test_completed_tool_boundary_preserves_only_known_effects(run_cls, session_cls, results):
    calls = [{"id": key, "type": "function", "function": {"name": "read", "arguments": "{}"}}
             for key in ("a", "b")]
    messages = [Message(role="user", content="Inspect"),
                Message(role="assistant", tool_calls=calls, content="Inspecting"),
                *(Message(role="tool", tool_call_id=key, content=f"observed {key}") for key in results)]
    run = run_cls(run_id="r", status=RunStatus.completed, content="Inspecting\nReport\n", messages=messages)
    stored = deepcopy(run.messages)
    session = session_cls(session_id="s", runs=[run])
    history = session.get_messages()
    assert run.messages == stored
    expected = [key for key in ("a", "b") if results.count(key) == 1]
    assert [c["id"] for m in history for c in m.tool_calls or ()] == expected
    assert [m.tool_call_id for m in history if m.role == "tool"] == expected
    if len(expected) == 2:
        assert history[-1].content == "Report\n"
    else:
        assert all("Report" not in (m.content or "") for m in history)
        assert "Verify" in history[-1].content
