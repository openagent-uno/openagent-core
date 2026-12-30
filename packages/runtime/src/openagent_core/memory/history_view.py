"""Read-only reconciliation of provider mirrors with admitted conversation order.

Raw runs and event witnesses stay available for audit. In particular a recovery
run may contain both a genuine gap and an echo of a later, enriched request.
"""
from __future__ import annotations

from collections import defaultdict, deque
from dataclasses import dataclass
from typing import Any

from openagent_core.steering import authored_candidate, continuation_input, replay_input
from openagent_core.stream.presentation import AssistantCredentialFilter, mask_assistant_content


@dataclass(frozen=True)
class Admission:
    ordinal: int
    text: str
    status: str
    envelope: str | None = None
    stopped_session_id: str | None = None


def text_part(value: Any) -> str:
    if isinstance(value, str):
        return value.strip()
    if not isinstance(value, list):
        return ""
    return "\n".join(
        item if isinstance(item, str) else item["text"] for item in value
        if isinstance(item, str) or isinstance(item, dict) and isinstance(item.get("text"), str)
    ).strip()


def legacy_recovery(run: dict) -> bool:
    meta = run.get("metadata") or {}
    return bool(meta.get("continuity_recovery") and not meta.get("journal_event_seqs"))


def direct_messages(run: dict):
    for message in run.get("messages") or ():
        if isinstance(message, dict) and not message.get("from_history") and not message.get("temporary"):
            yield message


def original_user(run: dict) -> str:
    for m in direct_messages(run):
        if m.get("role") == "user":
            return text_part(m.get("content"))
    data = run.get("input")
    return text_part(data.get("input_content")) if isinstance(data, dict) else ""


def _stream_inputs(runs: list[dict], admissions: dict[str, Admission]) -> dict[str, Admission]:
    """Undo an interrupted input prefix only with its preceding admitted turn.

    A coalesced burst can salvage the interrupted text without a steering
    wrapper. Require a separate journal witness for its entire remaining input.
    Compare against the original envelopes, including nested corrections.
    """
    if not admissions:
        return admissions
    present = {r.get("run_id") for r in runs if not legacy_recovery(r)}
    stopped = {a.ordinal: a.text for rid, a in admissions.items()
               if rid in present and a.status in ("cancelled", "interrupted") and a.text}
    if not stopped:
        return admissions
    witnesses = {text_part(m.get("content")) for r in runs if legacy_recovery(r)
                 for m in direct_messages(r) if m.get("role") == "user"}
    revised = dict(admissions)
    for rid, a in admissions.items():
        previous = stopped.get(a.ordinal - 1)
        if rid not in present or not previous:
            continue
        latest = authored_candidate(a.text)
        if latest == a.text or continuation_input([previous], latest) != a.text:
            prefix = previous.strip() + "\n\n"
            if not a.text.startswith(prefix):
                continue
            latest = a.text[len(prefix):]
            if not latest or latest not in witnesses:
                continue
        revised[rid] = Admission(a.ordinal, latest, a.status, a.text)
    return revised


def _recovery_groups(old, copies, gaps):
    """Match an exact series of journal messages to a single admitted burst.

    The stream joins messages with blank lines. Never split the input on
    that delimiter: a single witness can itself contain many paragraphs.
    Only the last fragment can carry an answer or tool result.
    """
    result = [(r, list(_turns(r))) for r in old]
    combined = {text: len(indices) for text, indices in copies.items()
                if "\n\n" in text and len(text) < 4000 and text not in gaps}
    if not combined:
        return result
    pending = deque(maxlen=16)
    for _, groups in result:
        for group in groups:
            first = group[0]
            text = text_part(first.get("content")) if first.get("role") == "user" else ""
            if not text or len(text) >= 4000 or text in gaps or text in copies:
                pending.clear()
                continue
            pending.append((text, group))
            parts = []
            for part, _ in reversed(pending):
                parts.append(part)
                if len(parts) < 2:
                    continue
                burst = "\n\n".join(reversed(parts))
                if len(burst) >= 4000:
                    break
                if combined.get(burst):
                    combined[burst] -= 1
                    # Only these temporary lists change. Source messages stay intact.
                    group[0] = {**first, "content": burst}
                    for _, earlier in list(pending)[-len(parts):-1]:
                        earlier.clear()
                    break
            if len(group) > 1 or group[0] is not first:
                pending.clear()
    return result


def _ordered(runs: list[dict], admissions: dict[str, Admission], witnesses: dict[int, str]) -> list[dict]:
    """Move only pre-fix recovery blocks. Never reorder unanchored real turns."""
    real = [r for r in runs if not legacy_recovery(r)]
    old = [r for r in runs if legacy_recovery(r)]
    if admissions:
        # Sort only slots with a proven admission. Legacy-only entries and
        # compaction recaps retain their established relative positions.
        tagged = [i for i, r in enumerate(real) if r.get("run_id") in admissions]
        ordered = sorted((real[i] for i in tagged), key=lambda r: admissions[r["run_id"]].ordinal)
        for i, run in zip(tagged, ordered):
            real[i] = run
    if not old:
        return real
    # A missing but admitted request can be the only genuine item in a
    # multi-message recovery. Assign each absent ordinal at most once.
    present = {r.get("run_id") for r in real}
    # Admissions survive compaction. A newer journal echo of a retained
    # turn must not resurrect an older matching question behind the recap.
    recap = max((r.get("created_at") or 0 for r in real
                 if (r.get("metadata") or {}).get("compaction")), default=0)
    first_retained = min((a.ordinal for k, a in admissions.items() if k in present), default=0)
    gaps = defaultdict(deque)
    for rid, admission in admissions.items():
        if rid not in present:
            gaps[admission.text.strip()[:4000]].append((rid, admission))

    copies = defaultdict(deque)
    for i, run in enumerate(real):
        raw = original_user(run)
        admitted = admissions.get(run.get("run_id"))
        candidate = admitted.text.strip() if admitted else authored_candidate(raw)
        canonical = any(m.get("canonical_input") and m.get("role") == "user" for m in direct_messages(run))
        if canonical:
            candidate = raw
        if admitted or canonical or candidate != raw or len(raw) > 4000:
            copies[candidate[:4000]].append(i)

    old.sort(key=lambda r: (r.get("metadata") or {}).get("journal_from_seq") or 0)
    # Anchor recovered turns by original ordinal when known. A legacy event
    # timestamp can locate a gap, but never determines message identity.
    inserts = defaultdict(list)
    for recovery, groups in _recovery_groups(old, copies, gaps):
        stamp = recovery.get("created_at") or 0
        position = None
        for group in groups:
            if not group:
                continue
            first = group[0]
            text = text_part(first.get("content"))
            recent_copy = (recap and stamp >= recap and copies.get(text) and gaps.get(text)
                           and gaps[text][-1][1].ordinal < first_retained)
            if first.get("role") == "user" and gaps.get(text) and not recent_copy:
                _, anchor = gaps[text].popleft()
                position = next((i for i, r in enumerate(real)
                                 if r.get("run_id") in admissions
                                 and admissions[r["run_id"]].ordinal > anchor.ordinal), len(real))
            elif first.get("role") == "user" and copies.get(text):
                index = copies[text].popleft()
                # Bind this witness to one occurrence only. Do not authorize
                # rewriting another turn with the same apparent suffix.
                witnesses[id(real[index])] = text
                position = index + 1
                recorded = {text_part(m.get("content"))[:8000] for m in direct_messages(real[index])
                            if m.get("role") == "assistant"}
                recorded.add(text_part(real[index].get("content"))[:8000])
                # Keep any otherwise absent answer. Never discard an entire
                # mixed block on the strength of a single matching question.
                group = [m for m in group[1:] if m.get("role") != "assistant"
                         or text_part(m.get("content")) not in recorded]
            if not group:
                continue
            if position is None:
                position = next((i for i, r in enumerate(real)
                                 if (r.get("created_at") or 0) >= stamp), len(real))
            answer = next((m.get("content") for m in reversed(group) if m.get("role") == "assistant"), None)
            inserts[position].append({**recovery, "messages": group, "content": answer})
    result = []
    for i, run in enumerate(real):
        result.extend(inserts.get(i, ()))
        result.append(run)
    result.extend(inserts.get(len(real), ()))
    return result


def _turns(recovery: dict):
    group = []
    for message in direct_messages(recovery):
        if group and message.get("role") == "user":
            yield group
            group = []
        group.append(message)
    if group:
        yield group


def _replay_content(value, admitted: Admission | None, original, witness: str | None):
    """Only the first text part can carry the runtime prefix."""
    if isinstance(value, list):
        for i, part in enumerate(value):
            if isinstance(part, dict) and isinstance(part.get("text"), str) and part.get("type") in ("text", "input_text"):
                text = _replay_content(part["text"], admitted, original, witness)
                if text != part["text"]:
                    return [*value[:i], {**part, "text": text}, *value[i + 1:]]
                break
        return value
    if not isinstance(value, str):
        return value
    if admitted:
        if admitted.envelope:
            cleaned = replay_input(value, admitted.envelope)
            if cleaned == admitted.envelope or (cleaned is not value and cleaned.startswith(admitted.envelope)):
                return admitted.text + cleaned[len(admitted.envelope):]
        return replay_input(value, admitted.text)
    if isinstance(original, str) and original != value:
        return replay_input(value, original)
    return replay_input(value, witness) if witness else value


def conversation_view(runs: list[dict], admissions: dict[str, Admission] | None = None) -> list[dict]:
    """Return conversation turns, keeping original message ordinal and metadata."""
    admissions = _stream_inputs(runs, admissions or {})
    witnesses: dict[int, str] = {}
    result = []
    for run in _ordered(runs, admissions, witnesses):
        witness = witnesses.get(id(run))
        admitted = admissions.get(run.get("run_id"))
        metadata = run.get("metadata") or {}
        if admitted and admitted.status in {"interrupted", "cancelled", "timed_out", "failed"}:
            run = {**run, "metadata": {**metadata, "interrupted": True}}
        if not metadata.get("continuity_recovery") and not metadata.get("compaction"):
            # Only replace the provider's text when it contains the exact
            # admitted input. Preserve media parts and attachment metadata.
            data = run.get("input")
            original = data.get("input_content") if isinstance(data, dict) else None
            if original is not None:
                revised_input = _replay_content(original, admitted, original, witness)
                if revised_input is not original:
                    run = {**run, "input": {**data, "input_content": revised_input}}
            messages = run.get("messages") or ()
            for index, m in enumerate(messages):
                if not isinstance(m, dict) or m.get("from_history") or m.get("role") != "user":
                    continue
                value = m.get("content")
                if not m.get("canonical_input"):
                    candidate = _replay_content(value, admitted, original, witness)
                    if candidate is not value:
                        revised = list(messages)
                        revised[index] = {**m, "content": candidate}
                        run = {**run, "messages": revised}
                break
        # Legacy runs can carry narration in messages and a separate fallback
        # reply in content. Keep the original witnesses and tool calls intact.
        content = run.get("content")
        masked = mask_assistant_content(content)
        if masked is not content:
            run = {**run, "content": masked}
        messages = run.get("messages") or ()
        revised = None
        scanner = AssistantCredentialFilter()
        for index, m in enumerate(messages):
            if not isinstance(m, dict):
                continue
            if m.get("role") == "user":
                scanner = AssistantCredentialFilter()
            elif m.get("role") == "assistant":
                content = m.get("content")
                masked = mask_assistant_content(content, scanner=scanner)
                if masked is not content:
                    if revised is None:
                        revised = list(messages)
                    revised[index] = {**m, "content": masked}
        if revised is not None:
            run = {**run, "messages": revised}
        result.append(run)
    return result


def fork_prefix(rows, boundary_id: str) -> list:
    """Resolve the selected boundary *after* reconciling projected echoes.

    Recovery blocks were prepended to the physical run list. Their message
    sequences alone cannot prove they precede the selected turn. Only visible
    rows from the same authorized session enter this function.
    """
    runs = []
    for row in rows:
        if not runs or runs[-1]["run_id"] != row["run_id"]:
            runs.append({"run_id": row["run_id"], "created_at": row["run_time"],
                         "metadata": {"continuity_recovery": row["legacy_recovery"]},
                         "messages": []})
        runs[-1]["messages"].append({"role": row["role"], "content": row["text"],
                                    "canonical_input": row["canonical_input"], "row": row})
    result = []
    for run in conversation_view(runs):
        for message in run["messages"]:
            row = message["row"]
            result.append({**dict(row), "text": message["content"]})
            if row["id"] == boundary_id:
                return result
    raise LookupError("Message unavailable")
