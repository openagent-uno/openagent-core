"""The compaction trigger measures what is re-sent, and tool images do not pile up."""
import json
import sqlite3
from types import SimpleNamespace

import pytest

from openagent_core.core import compaction
from openagent_core.models.providers.message import Message
from openagent_core.models.providers.tool_previews import MOST_PREVIEWS, TOOL_PREVIEW_NOTICE, limit_tool_previews
from openagent_core.stream.media import Image


def _tool_run(index, *, results=8, chars=40_000, images=0):
    calls = [{"id": f"{index}-{n}", "type": "function", "function": {"name": "read", "arguments": "{}"}}
             for n in range(results)]
    return {"run_id": f"r{index}", "status": "COMPLETED", "content": "done", "messages": [
        {"role": "user", "content": f"question {index}"},
        {"role": "assistant", "tool_calls": calls},
        *({"role": "tool", "tool_name": "read", "tool_call_id": call["id"], "content": "word " * (chars // 5)}
          for call in calls),
        *({"role": "user", "content": TOOL_PREVIEW_NOTICE, "tool_preview": True,
           "images": [{"content": "x"}]} for _ in range(images)),
        {"role": "assistant", "content": "done"},
    ]}


def _session(tmp_path, runs):
    path = str(tmp_path / "s.sqlite")
    with sqlite3.connect(path) as db:
        db.execute("CREATE TABLE sessions (session_id TEXT PRIMARY KEY, runs TEXT, updated_at INTEGER)")
        db.execute("INSERT INTO sessions VALUES ('s', ?, 0)", (json.dumps(runs),))
    model = SimpleNamespace(model="fixture", max_context=200_000, context_window=200_000)
    agent = SimpleNamespace(_db=SimpleNamespace(db_path=path), db_path=path, model=model)
    return path, model, agent


def test_the_estimate_counts_whole_results_arguments_and_images():
    run = _tool_run(0)
    assert compaction.replayed_tokens([run], None) > 60_000
    added = compaction.replayed_tokens([_tool_run(0, images=2)], None) - compaction.replayed_tokens([run], None)
    assert 2 * compaction._IMAGE_TOKENS <= added < 2 * compaction._IMAGE_TOKENS + 100
    many = compaction.replayed_tokens([_tool_run(i, results=0, images=7) for i in range(10)], None)
    assert many < (MOST_PREVIEWS + 1) * compaction._IMAGE_TOKENS


@pytest.mark.asyncio
async def test_few_large_runs_are_shortened_without_a_summary(tmp_path, monkeypatch):
    monkeypatch.setattr(compaction, "_resolve_db_path", lambda agent: agent.db_path)
    monkeypatch.setattr(compaction, "_resolve_max_context", lambda model: model.max_context)

    async def no_summary(*args):
        raise AssertionError("nothing is old enough to summarise")

    monkeypatch.setattr(compaction, "_summarize_runs", no_summary)
    runs = [_tool_run(i) for i in range(3)]
    path, model, agent = _session(tmp_path, runs)

    assert compaction.should_compact("s", model, agent=agent) is True
    await compaction.compact("s", model, agent)

    stored = compaction._load_runs(path, "s")
    assert [run["run_id"] for run in stored] == ["r0", "r1", "r2"]
    assert all("elided from history" in m["content"] for m in stored[0]["messages"] if m["role"] == "tool")
    assert stored[-1] == runs[-1], "the most recent run stays whole"
    assert compaction.should_compact("s", model, agent=agent) is False


def test_a_short_history_is_left_alone(tmp_path, monkeypatch):
    monkeypatch.setattr(compaction, "_resolve_db_path", lambda agent: agent.db_path)
    monkeypatch.setattr(compaction, "_resolve_max_context", lambda model: model.max_context)
    _path, model, agent = _session(tmp_path, [_tool_run(i, results=1) for i in range(3)])
    assert compaction.should_compact("s", model, agent=agent) is False


def _preview():
    from openagent_core.models.providers.base import Model
    result = Message(role="tool", images=[Image(content=b"x", mime_type="image/png")])
    messages = []
    Model._handle_function_call_media(SimpleNamespace(tool_input_modalities=None), messages, [result])
    return messages[0]


def test_tool_preview_identity_survives_storage_and_human_words_cannot_create_it():
    own = [Message(role="user", content=TOOL_PREVIEW_NOTICE + suffix, author={"kind": "human"},
                   images=[Image(content=b"mine", mime_type="image/png")]) for suffix in ("", " in my photo")]
    previews = [Message.from_dict(_preview().to_dict()) for _ in range(8)]
    messages = [*own, *previews]
    estimated = compaction.replayed_tokens([{"messages": [m.to_dict() for m in messages]}], None)
    assert estimated >= (len(own) + MOST_PREVIEWS) * compaction._IMAGE_TOKENS
    limit_tool_previews(messages)
    assert all(message.images for message in own)
    assert not previews[0].images and previews[-1].images


def test_legacy_preview_requires_a_tool_result_and_no_human_author():
    def unmarked():
        return Message(role="user", content=TOOL_PREVIEW_NOTICE, images=[Image(content=b"x", mime_type="image/png")])

    own, authored, legacy = unmarked(), unmarked(), unmarked()
    authored.author = {"kind": "human"}
    result = Message(role="tool", tool_call_id="call-1", content="ok")
    messages = [own, result, authored, result, legacy, *(_preview() for _ in range(7))]
    limit_tool_previews(messages)
    assert own.images and authored.images and not legacy.images


def test_only_recent_tool_images_are_sent_and_they_leave_in_groups():
    own = Message(role="user", content="look", images=[Image(content=b"mine", mime_type="image/png")])
    messages, kept, prefixes = [own], [], []
    for _ in range(20):
        messages.append(_preview())
        limit_tool_previews(messages)
        kept.append(sum(bool(m.images) for m in messages[1:]))
        prefixes.append([bool(m.images) for m in messages[1:]])
    assert max(kept) == MOST_PREVIEWS and min(kept[3:]) == 4
    assert own.images
    changes = sum(before != after[:-1] for before, after in zip(prefixes, prefixes[1:]))
    assert changes == 4, "the start of the prompt changes once every few steps, not at each one"
    assert "no longer attached" in messages[1].content

    # Reading the same history back removes nothing more.
    before = [m.content for m in messages]
    limit_tool_previews(messages)
    assert [m.content for m in messages] == before


def test_a_note_that_is_sent_again_with_its_message_is_counted():
    plain = {"messages": [{"role": "user", "content": "How many?"}]}
    noted = {"messages": [{"role": "user", "content": "How many?",
                           "provider_data": {"openagent_turn_note": "Save what matters. " * 200}}]}
    assert compaction.replayed_tokens([noted], None) > compaction.replayed_tokens([plain], None) + 500
