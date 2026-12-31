"""Non-persistent model view of local provider sessions."""
from __future__ import annotations

from copy import copy
from typing import Any

from openagent_core.core._run_state.base import RunStatus
from openagent_core.memory.history_view import Admission, conversation_view, text_part
from openagent_core.models.providers.message import Message


def _stalled_checkpoint(run: Any, session_id: str) -> bool:
    meta = run.metadata or {}
    return (run.status == RunStatus.running and run.session_id == session_id
            and not run.parent_run_id and not run.messages
            and not any(meta.get(k) for k in ("privacy_redacted", "continuity_recovery", "compaction")))


def _matches_input(run: Any, text: str) -> bool:
    if not text.strip():
        return False
    if run.input is None:
        return True
    # A provider may have saved the enriched request but no messages. Read
    # only the exact admitted text, never an unrelated input or media block.
    if any(getattr(run.input, name, None) for name in ("images", "audios", "videos", "files")):
        return False
    saved = run.input.input_content
    return isinstance(saved, str) and (saved == text or saved.endswith("\n\n" + text))


def admitted_turns(conn: Any, context: Any, *, runs=None) -> dict[str, Admission]:
    """Collect only visible authored text for the current admitted session.

    No tool arguments, attachments, raw output or other sessions are read.
    The index is attached only to a live, deserialized session and never
    serialized back into its stored fields.
    """
    # Older providers could leave only a RUNNING placeholder on disk after
    # cancellation. Never reconstruct an absent turn or cross a retained recap.
    placeholders = set()
    for run in reversed(runs or ()):
        if (run.metadata or {}).get("compaction"):
            break
        if _stalled_checkpoint(run, context.session_id):
            placeholders.add(run.run_id)
    if placeholders:
        from ..operational.privacy_snapshots import managed_history
        if managed_history(conn, context.session_id):
            placeholders.clear()
    rows = conn.execute(
        """SELECT r.id,r.ordinal,r.status,m.text,
                  CASE WHEN ? AND r.status IN ('interrupted','cancelled','timed_out')
                             AND r.parent_run_id IS NULL AND r.delegated_parent_run_id IS NULL
                             AND m.author_kind='user' AND m.legacy_inferred=0 AND m.status='complete'
                             AND m.content_json IS NULL
                             AND CASE WHEN m.raw_envelope_json IS NULL THEN 1
                                      WHEN json_valid(m.raw_envelope_json)
                                      THEN json_extract(m.raw_envelope_json,'$.privacy_redacted') IS NOT 1 END
                             AND json_extract(r.metadata_json,'$.privacy_redacted') IS NOT 1
                       THEN r.session_id END
           FROM session_runs r
           JOIN sessions_v2 s ON s.id=r.session_id AND s.tenant_id=r.tenant_id
           JOIN session_messages m ON m.run_id=r.id AND m.session_id=s.id AND m.tenant_id=s.tenant_id
           WHERE r.session_id=? AND r.tenant_id=? AND r.agent_id=?
             AND s.deleted_at_ms IS NULL AND s.visibility<>'quarantined'
             AND json_extract(r.metadata_json,'$.runtime_contract')=1
             AND json_extract(r.metadata_json,'$.execution_context.authority.authority')=?
             AND r.status IN ('success','failed','cancelled','interrupted','timed_out')
             AND r.status_raw<>'cancelled_before_accept' AND r.finished_at_ms IS NOT NULL
             AND m.visibility='user_visible' AND m.role='user' AND m.ordinal=0
           ORDER BY r.ordinal DESC LIMIT 2000""",
        (bool(placeholders), context.session_id, context.tenant_id, context.agent_id, context.authority.authority),
    ).fetchall()
    return {rid: Admission(ordinal, text, status, stopped_session_id=scope if rid in placeholders else None)
            for rid, ordinal, status, text, scope in reversed(rows) if isinstance(text, str)}


def _row(run: Any, admission: Admission | None) -> dict:
    # Shallow references, not recursive serialization of the complete tool
    # transcript (which can include media, traces and nested member runs).
    messages = run.messages or ()
    recovering = bool(admission and admission.stopped_session_id
                      and _stalled_checkpoint(run, admission.stopped_session_id)
                      and _matches_input(run, admission.text))
    if recovering and admission is not None:
        from .interrupted import LOST_CHECKPOINT_NOTE
        messages = [Message(role="user", content=admission.text),
                    Message(role="assistant", content=LOST_CHECKPOINT_NOTE)]
    return {
        "_run": run, "_recovered_stop": recovering, "run_id": run.run_id, "metadata": run.metadata,
        "created_at": run.created_at, "content": None if recovering else run.content,
        "input": {"input_content": getattr(run.input, "input_content", None)},
        "messages": [
            {"_source": m, "role": m.role, "content": m.content,
             "from_history": m.from_history, "temporary": m.temporary}
            for m in messages
        ],
    }


def _model_message(item: dict) -> Message:
    source = item["_source"]
    if source.content is item["content"]:
        return source
    return source.model_copy(update={"content": item["content"]})


def _fill_missing(run: Any, messages: list[Message]) -> None:
    # A recap is not a conversation turn. Never infer either side from it.
    if (run.metadata or {}).get("compaction"):
        return
    direct = [m for m in messages if not m.from_history and not m.temporary]
    if not any(m.role == "user" for m in direct):
        if direct:
            return
        content = getattr(run.input, "input_content", None)
        text = content if isinstance(content, str) else text_part(content)
        if not text.strip():
            return
        messages.append(Message(role="user", content=text))
    if run.status != RunStatus.completed or (run.metadata or {}).get("interrupted"):
        return
    if direct and direct[-1].role == "assistant" and not direct[-1].tool_calls:
        return
    # Some completed envelopes end at a tool result. Only trust that
    # boundary when every tool group is complete and unambiguous.
    if any(m.role == "tool" or m.tool_calls for m in direct):
        from .interrupted import PARTIAL_TOOL_NOTE, consistent_prefix, recover_interrupted_messages

        if len(consistent_prefix(direct)) != len(direct):
            messages[:] = recover_interrupted_messages(m for m in messages if not m.temporary)
            if not messages or messages[-1].role != "assistant" or messages[-1].content != PARTIAL_TOOL_NOTE:
                messages.append(Message(role="assistant", content=(
                    "[Incomplete tool history. Verify effects before repeating any action.]"
                )))
            return
    if not isinstance(run.content, str) or not run.content.strip():
        return
    if run.content.strip() in {"Operation cancelled by user", f"Run {run.run_id} was cancelled"}:
        return
    # Keep the exact stored reply, including indentation and final newlines.
    # Only remove a prefix already present as assistant narration.
    tail = run.content
    for m in direct:
        if m.role == "assistant" and isinstance(m.content, str):
            prefix = m.content.strip()
            if prefix and tail.lstrip().startswith(prefix):
                tail = tail.lstrip()[len(prefix):].lstrip()
    if tail:
        messages.append(Message(role="assistant", content=tail))


def model_runs(runs, admissions: dict[str, Admission] | None = None):
    """Filter before any run-count window. Never mutate the persistence copy."""
    result = []
    admissions = admissions or {}
    for row in conversation_view([_row(r, admissions.get(r.run_id)) for r in runs], admissions):
        run = copy(row["_run"])
        run.content = row["content"]
        if run.input is not None and row["input"]["input_content"] is not getattr(run.input, "input_content", None):
            run.input = copy(run.input)
            run.input.input_content = row["input"]["input_content"]
        run.metadata = row.get("metadata")
        run.messages = [_model_message(m) for m in row["messages"]]
        if (run.metadata or {}).get("compaction") and run.messages:
            from openagent_core.core.source_references import notice

            last = run.messages[-1]
            if last.role == "assistant" and isinstance(last.content, str) and (extra := notice(run.metadata)):
                run.messages[-1] = last.model_copy(update={"content": last.content + extra})
        if run.status in (RunStatus.completed, RunStatus.error, RunStatus.cancelled):
            _fill_missing(run, run.messages)
        interrupted = run.status in (RunStatus.error, RunStatus.cancelled) or (run.metadata or {}).get("interrupted")
        if interrupted:
            from .interrupted import INTERRUPTED_NOTE, LOST_CHECKPOINT_NOTE, PARTIAL_TOOL_NOTE, interrupted_history

            run.messages = interrupted_history(run.messages)
            if run.messages and isinstance(run.messages[-1].content, str):
                last = run.messages[-1].content
                if last not in (INTERRUPTED_NOTE, PARTIAL_TOOL_NOTE, LOST_CHECKPOINT_NOTE):
                    run.messages.append(Message(role="assistant", content=(
                        "[This reply was interrupted. Verify existing effects before continuing.]"
                    )))
        if interrupted and run.tools and not row.get("_recovered_stop"):
            known = {m.tool_call_id for m in run.messages if m.role == "tool"}
            missing = sum(1 for tool in run.tools if not tool.tool_call_id or tool.tool_call_id not in known)
            if missing and any(m.role == "user" for m in run.messages):
                run.messages.append(Message(role="assistant", content=(
                    f"[Interrupted turn. {missing} recorded tool calls have no paired result in this history. "
                    "Verify their effects before continuing. Do not repeat actions automatically.]"
                )))
        result.append(run)
    return result
