"""Non-persistent model view of local provider sessions."""
from __future__ import annotations

from copy import copy
from typing import Any

from openagent_core.core._run_state.base import RunStatus
from openagent_core.memory.history_view import Admission, conversation_view, text_part
from openagent_core.models.providers.message import Message


def admitted_turns(conn: Any, context: Any) -> dict[str, Admission]:
    """Collect only visible authored text for the current admitted session.

    No tool arguments, attachments, raw output or other sessions are read.
    The index is attached only to a live, deserialized session and never
    serialized back into its stored fields.
    """
    rows = conn.execute(
        """SELECT r.id,r.ordinal,r.status,m.text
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
        (context.session_id, context.tenant_id, context.agent_id, context.authority.authority),
    ).fetchall()
    return {rid: Admission(ordinal, text, status) for rid, ordinal, status, text in reversed(rows)
            if isinstance(text, str)}


def _row(run: Any) -> dict:
    # Shallow references, not recursive serialization of the complete tool
    # transcript (which can include media, traces and nested member runs).
    return {
        "_run": run, "run_id": run.run_id, "metadata": run.metadata,
        "created_at": run.created_at, "content": run.content,
        "input": {"input_content": getattr(run.input, "input_content", None)},
        "messages": [
            {"_source": m, "role": m.role, "content": m.content,
             "from_history": m.from_history, "temporary": m.temporary}
            for m in run.messages or ()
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
    for row in conversation_view([_row(r) for r in runs], admissions):
        run = copy(row["_run"])
        run.content = row["content"]
        if run.input is not None and row["input"]["input_content"] is not getattr(run.input, "input_content", None):
            run.input = copy(run.input)
            run.input.input_content = row["input"]["input_content"]
        run.metadata = row.get("metadata")
        run.messages = [_model_message(m) for m in row["messages"]]
        if run.status in (RunStatus.completed, RunStatus.error, RunStatus.cancelled):
            _fill_missing(run, run.messages)
        interrupted = run.status in (RunStatus.error, RunStatus.cancelled) or (run.metadata or {}).get("interrupted")
        if interrupted:
            from .interrupted import INTERRUPTED_NOTE, PARTIAL_TOOL_NOTE, interrupted_history

            run.messages = interrupted_history(run.messages)
            if run.messages and isinstance(run.messages[-1].content, str):
                last = run.messages[-1].content
                if last not in (INTERRUPTED_NOTE, PARTIAL_TOOL_NOTE):
                    run.messages.append(Message(role="assistant", content=(
                        "[This reply was interrupted. Verify existing effects before continuing.]"
                    )))
        if interrupted and run.tools:
            known = {m.tool_call_id for m in run.messages if m.role == "tool"}
            missing = sum(1 for tool in run.tools if not tool.tool_call_id or tool.tool_call_id not in known)
            if missing and any(m.role == "user" for m in run.messages):
                run.messages.append(Message(role="assistant", content=(
                    f"[Interrupted turn. {missing} recorded tool calls have no paired result in this history. "
                    "Verify their effects before continuing. Do not repeat actions automatically.]"
                )))
        result.append(run)
    return result
