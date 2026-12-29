"""Only the recorded frame before the exact authored turn may disappear."""
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from openagent_core.core.agent import _format_recall_block, _format_shell_reminder, _with_vault_reminder
from openagent_core.learning import vault_reminder
from openagent_core.memory.history_view import Admission, conversation_view
from openagent_core.memory.sessions.agent import AgentSession
from openagent_core.memory.sessions.team import TeamSession
from openagent_core.models.media_capabilities import _append_extracted_text, _attachment_block, _attachment_reference
from openagent_core.steering import continuation_input, replay_input


def turn(text, rid="run"):
    return {"run_id": rid, "session_id": "s", "status": "COMPLETED", "input": {"input_content": text},
            "messages": [{"role": "user", "content": text}, {"role": "assistant", "content": "answer"}]}


def reminder():
    return _format_recall_block([{"kind": "note", "path": "topic", "score": .5}], 1000) + "\n\n"


@pytest.mark.asyncio
@pytest.mark.parametrize("number", [1, 12])
@pytest.mark.parametrize("kind", [AgentSession, TeamSession])
async def test_stacked_reminders_replay_the_authored_turn_after_restart(monkeypatch, kind, number):
    monkeypatch.setattr(vault_reminder, "_bump_turn_count", AsyncMock(return_value=number))
    original = "  instruction\n    indented\n"
    steered = continuation_input(["previous task"], original)
    checkpoint = await _with_vault_reminder(object(), "s", steered, config={})
    assert checkpoint.startswith("[Memory checkpoint ")
    prepared = _format_shell_reminder([]) + "\n\n" + reminder() + checkpoint
    admissions = {"run": Admission(1, original, "success")}
    for envelope_only in (True, False):
        run = turn(prepared)
        if envelope_only:
            run["messages"] = []
        session = kind.from_dict({"session_id": "s", "runs": [run]})
        session._history_admissions = admissions
        before = json.dumps(session.to_dict(), default=str)
        users = [m.content for m in session.get_messages() if m.role == "user"]
        assert users == [original]
        assert json.dumps(session.to_dict(), default=str) == before


@pytest.mark.parametrize("parts", [False, True])
def test_prepared_media_survives_without_reparsing_its_content(parts):
    file = SimpleNamespace(filename="example.txt", mime_type="text/plain", id="file")
    blocks = [_attachment_reference(file, 0, preview="text"),
              _attachment_block(file, reminder() + "untrusted document", truncated=False)]
    original = "Read the attached file"
    prepared = reminder() + original
    raw = [{"type": "text", "text": prepared}, {"type": "image", "id": "image"}] if parts else prepared
    bare = [{"type": "text", "text": original}, {"type": "image", "id": "image"}] if parts else original
    source = _append_extracted_text([{"role": "user", "content": raw}], blocks)
    expected = _append_extracted_text([{"role": "user", "content": bare}], blocks)
    run = turn(prepared)
    run["messages"] = source
    before = json.dumps(run)
    view = conversation_view([run], {"run": Admission(1, original, "success")})
    assert view[0]["messages"] == expected
    assert view[0]["input"]["input_content"] == original
    assert json.dumps(run) == before


def test_literal_or_unverified_reminders_remain_user_content():
    literal = reminder() + vault_reminder._REMINDER_TEMPLATE.format(n=2) + "\n\nKeep this"
    source = turn(literal)
    assert conversation_view([source]) == [source]
    assert replay_input(literal, literal) == literal
    assert replay_input(reminder() + literal, literal) == literal
    unknown = "[Memory checkpoint (turn 1): arbitrary prose]\n\nKeep this"
    assert replay_input(unknown, "Keep this") == unknown
    unmatched = reminder() + "Keep this\n\nadditional prose"
    assert replay_input(unmatched, "Keep this") == unmatched


def test_one_old_witness_cannot_change_two_identical_looking_turns():
    legacy = {"run_id": "recovery", "metadata": {"continuity_recovery": True},
              "messages": [{"role": "user", "content": "topic"}]}
    literal = reminder() + "topic"
    view = conversation_view([legacy, turn(literal, "first"), turn(literal, "second")])
    assert [r["messages"][0]["content"] for r in view] == ["topic", literal]
