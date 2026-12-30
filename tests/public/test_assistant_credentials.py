"""Labeled literals stay private without changing the transcript's structure."""

from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

import pytest

from openagent_core.core.agent import Agent
from openagent_core.core._run_state.agent import RunOutput
from openagent_core.memory.sessions.agent import AgentSession
from openagent_core.memory.sessions.team import TeamSession
from openagent_core.models.providers.message import Message
from openagent_core.stream.content_parts import scrub_run_output_carriers_for_storage
from openagent_core.stream.presentation import (
    AssistantCredentialFilter, mask_assistant_content, mask_assistant_credentials,
)


RAW = "The password (`sample-482`) is set."
SAFE = "The password (`••••••••••`) is set."


@pytest.mark.parametrize("original, expected", [
    (RAW, SAFE),
    ("Password: `[x]` and PASSWORD `è☕`", "Password: `•••` and PASSWORD `••`"),
    ("password (`sample", "password (`••••••"),
    ("password (`sample\nNext.", "password (`••••••\nNext."),
    ("[FILE:/docs/" + RAW + "] " + RAW, "[FILE:/docs/" + RAW + "] " + SAFE),
    ("```text\n" + RAW + "\n```\n" + RAW, "```text\n" + RAW + "\n```\n" + SAFE),
    ("``" + RAW + "`` " + RAW, "``" + RAW + "`` " + SAFE),
])
def test_mask_is_immediate_and_invariant_to_fragment_boundaries(original, expected):
    assert mask_assistant_credentials(original) == expected
    assert mask_assistant_credentials(expected) == expected
    for i in range(len(original) + 1):
        scanner = AssistantCredentialFilter()
        assert scanner.feed(original[:i]) == expected[:i]
        assert scanner.feed(original[i:]) == expected[i:]
    scanner = AssistantCredentialFilter()
    assert "".join(scanner.feed(char) for char in original) == expected


def test_code_identifiers_and_tool_markers_are_not_literals():
    text = "obj.password = `name`, `password` field, mypassword (`sample`), [OPENAGENT_UI:view@3]"
    assert mask_assistant_credentials(text) == text


def test_storage_preserves_original_tool_requests_user_text_and_live_output():
    calls = [{"id": "call", "function": {"name": "lookup", "arguments": RAW}}]
    live = Message(role="assistant", content=RAW, tool_calls=calls)
    user = Message(role="user", content=RAW)
    tool = Message(role="tool", content=RAW, tool_call_id="call")
    output = RunOutput(content=RAW + " [FILE:/docs/a]", messages=[user, live, tool])
    scrub_run_output_carriers_for_storage(output)
    assert output.content == SAFE
    assert output.messages[1].content == SAFE
    assert output.messages[1].tool_calls == calls
    assert live.content == user.content == tool.content == RAW
    assert output.messages[0] is user and output.messages[2] is tool


def test_multipart_content_keeps_offsets_and_non_prose_blocks():
    parts = [{"type": "text", "text": RAW[:18]}, {"type": "output_text", "text": RAW[18:]},
             {"type": "tool_use", "text": RAW}]
    result = mask_assistant_content(parts)
    assert result == [{"type": "text", "text": SAFE[:18]}, {"type": "output_text", "text": SAFE[18:]},
                      {"type": "tool_use", "text": RAW}]
    assert parts[0]["text"] == RAW[:18]


@pytest.mark.parametrize("session_type", [AgentSession, TeamSession])
@pytest.mark.parametrize("legacy_messages", [[], [{"role": "assistant", "content": RAW}]])
def test_old_provider_messages_and_completed_fallback_are_masked_on_read(session_type, legacy_messages):
    session = session_type.from_dict({"session_id": "s", "runs": [{
        "run_id": "r", "session_id": "s", "team_id": "t", "status": "COMPLETED",
        "input": {"input_content": RAW}, "content": RAW,
        "messages": [{"role": "user", "content": RAW}, *legacy_messages],
    }]})
    before = session.to_dict()
    messages = session.get_messages(skip_roles=["system"])
    assert [(m.role, m.content) for m in messages] == [("user", RAW), ("assistant", SAFE)]
    assert session.to_dict() == before


@pytest.mark.asyncio
async def test_public_stream_keeps_narration_tool_events_and_clean_final_answer():
    async def stream(*args, **kwargs):
        for char in RAW:
            yield {"kind": "delta", "text": char}
        yield {"kind": "iteration_break"}
        yield {"kind": "delta", "text": " Done."}
        yield {"kind": "done", "text": RAW + " Done.", "final_answer": {"text": "Done."}}

    agent = SimpleNamespace(model=object(), name="fixture", initialize=AsyncMock(),
                            _prepare_model_runtime=Mock(), _ensure_idle_cleanup_task=Mock(),
                            _run_inner_stream=stream)
    with patch("openagent_core.core.reply_guard.guard_reply", AsyncMock(return_value=SAFE + " Done.")):
        events = [event async for event in Agent.run_stream(agent, RAW)]
    assert "".join(e["text"] for e in events if e["kind"] == "delta") == SAFE + " Done."
    assert events[-3] == {"kind": "iteration_break"}
    assert events[-1] == {"kind": "done", "text": SAFE + " Done.", "final_answer": {"text": "Done."}}


def test_tool_boundary_does_not_expose_a_partial_password_or_change_tool_inputs():
    from openagent_core.memory.history_view import conversation_view

    calls = [{"id": "call", "function": {"name": "lookup", "arguments": RAW}}]
    messages = [
        Message(role="user", content=RAW),
        Message(role="assistant", content=RAW[:18], tool_calls=calls),
        Message(role="tool", content=RAW, tool_call_id="call"),
        Message(role="assistant", content=RAW[18:]),
        Message(role="assistant", content="password (`unfinished"),
        Message(role="user", content="continue"),
        Message(role="assistant", content="Keep this text."),
    ]
    output = RunOutput(content=RAW, messages=messages)
    old = {"run_id": "r", "messages": [m.to_dict() for m in messages]}
    saved = conversation_view([old])[0]["messages"]
    scrub_run_output_carriers_for_storage(output)
    assert [m.content for m in output.messages] == [m["content"] for m in saved] == [
        RAW, SAFE[:18], RAW, SAFE[18:], "password (`••••••••••", "continue", "Keep this text.",
    ]
    assert output.messages[1].tool_calls == saved[1]["tool_calls"] == calls


@pytest.mark.asyncio
async def test_last_moment_rewrite_cannot_reintroduce_a_password():
    async def stream(*args, **kwargs):
        yield {"kind": "done", "text": "Draft", "final_answer": {"text": "Draft"}}

    agent = SimpleNamespace(model=object(), name="fixture", initialize=AsyncMock(),
                            _prepare_model_runtime=Mock(), _ensure_idle_cleanup_task=Mock(),
                            _run_inner_stream=stream, _run_inner=AsyncMock(return_value="Draft"),
                            _store_response_meta=Mock())
    with patch("openagent_core.core.reply_guard.guard_reply", AsyncMock(return_value=RAW)):
        assert await Agent.run(agent, "question") == SAFE
        events = [event async for event in Agent.run_stream(agent, "question")]
    assert events == [{"kind": "done", "text": SAFE, "final_answer": None}]


@pytest.mark.parametrize("header", [
    "<openagent-turn-context>", "<SESSION-id>", "Private procedure for this task only.",
    "Personal defaults for this user only.",
])
def test_internal_headers_do_not_expose_values_in_any_fragmentation(header):
    from openagent_core.stream.presentation import ContextFilter, WITHHELD

    raw = "Answer " + header + "fixture-private-value"
    assert mask_assistant_credentials(raw) == WITHHELD
    for i in range(len(raw) + 1):
        stream = ContextFilter()
        assert stream.feed(raw[:i]) + stream.feed(raw[i:]) == "Answer "
        assert stream.blocked and not stream.feed("later")
        assert "fixture-private-value" not in "".join(mask_assistant_content([raw[:i], raw[i:]]))
    plain = "Plan <pre> <session> Paul < 3 P"
    stream = ContextFilter()
    assert "".join(stream.feed(c) for c in plain) + stream.feed("", final=True) == plain


@pytest.mark.asyncio
@pytest.mark.parametrize("location", ["delta", "done", "final", "rewrite"])
async def test_context_echo_is_a_failed_turn(location):
    raw = "<openagent-turn-context>fixture-private-value"

    async def stream(*args, **kwargs):
        if location == "delta":
            for char in raw:
                yield {"kind": "delta", "text": char}
        yield {"kind": "done", "text": raw if location == "done" else "Hi",
               "final_answer": {"text": raw if location == "final" else "Hi"}}

    agent = SimpleNamespace(model=object(), name="fixture", initialize=AsyncMock(),
                            _prepare_model_runtime=Mock(), _ensure_idle_cleanup_task=Mock(),
                            _run_inner_stream=stream)
    with patch("openagent_core.core.reply_guard.guard_reply",
               AsyncMock(return_value=raw if location == "rewrite" else "Hi")):
        events = [event async for event in Agent.run_stream(agent, "hello")]
    assert "fixture-private-value" not in str(events)
    assert events[-1]["errored"] and events[-1]["error_code"] == "generic"


@pytest.mark.asyncio
async def test_exact_vault_checkpoint_echo_removed_from_stream_final_and_replay():
    from openagent_core.learning.checkpoint import CheckpointFilter, _REMINDER_TEMPLATE

    checkpoint = _REMINDER_TEMPLATE.format(n=123) + "\n\n"
    text = checkpoint + "Answer."
    for original, expected in ((text, "Answer."), ("[FILE:/a]", "[FILE:/a]"),
                               ("[Memory notes]", "[Memory notes]"), ("[M", "[M")):
        for i in range(len(original) + 1):
            scanner = CheckpointFilter()
            assert scanner.feed(original[:i]) + scanner.feed(original[i:]) + scanner.feed("", final=True) == expected

    async def stream(*args, **kwargs):
        for char in text:
            yield {"kind": "delta", "text": char}
        yield {"kind": "done", "text": text, "final_answer": {"text": text}}

    agent = SimpleNamespace(model=object(), name="fixture", initialize=AsyncMock(),
                            _prepare_model_runtime=Mock(), _ensure_idle_cleanup_task=Mock(),
                            _run_inner_stream=stream)
    with patch("openagent_core.core.reply_guard.guard_reply", AsyncMock(return_value="Answer.")):
        events = [event async for event in Agent.run_stream(agent, "hello")]
    assert "".join(e["text"] for e in events if e["kind"] == "delta") == "Answer."
    assert events[-1] == {"kind": "done", "text": "Answer.", "final_answer": {"text": "Answer."}}
    assert mask_assistant_content(text) == "Answer."
    assert mask_assistant_content(text, scanner=AssistantCredentialFilter()) == "Answer."
    assert "checkpoint" not in mask_assistant_credentials(checkpoint + "<session-id>s")
