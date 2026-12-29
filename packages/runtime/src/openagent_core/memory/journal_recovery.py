"""Conservative legacy gap repair. An ingress witness is never an admission."""
from __future__ import annotations

from collections import defaultdict, deque
from uuid import uuid4

from .history_view import direct_messages, text_part
from ..steering import authored_candidate


def _pairs(events, baseline_seq, current_text):
    """Only pair witnesses within one turn. Do not revive rejected ingress."""
    pairs = []
    user = None
    for event in events:
        if event["seq"] <= baseline_seq:
            continue
        kind = event["type"]
        if kind == "user/message":
            user = None if event["data"].get("ingress_only") else event
        elif kind == "assistant/message":
            if user:
                pairs.append((user, event))
            user = None
        elif kind in ("turn/end", "error"):
            user = None
    # A dangling ingress, including the current event or a late arrival
    # during the preceding turn, has no proof of admission.
    if pairs and current_text:
        last, _ = pairs[-1]
        text = text_part(last["data"].get("text"))
        if text == authored_candidate(current_text)[:4000] and not any(
            e["seq"] > last["seq"] and e["type"] in ("turn/end", "user/message") for e in events
        ):
            pairs.pop()
    return pairs


def _stored_pairs(runs):
    for i, run in enumerate(runs):
        if not isinstance(run, dict) or run.get("parent_run_id"):
            continue
        if (run.get("metadata") or {}).get("compaction"):
            continue
        user, answers = "", []
        for m in direct_messages(run):
            value = text_part(m.get("content"))
            if m.get("role") == "user":
                if user:
                    yield i, user, answers
                user, answers = authored_candidate(value)[:4000], []
            elif m.get("role") == "assistant" and value:
                answers.append(value[:8000])
        if not user and isinstance(run.get("input"), dict):
            user = authored_candidate(text_part(run["input"].get("input_content")))[:4000]
        if user:
            content = text_part(run.get("content"))
            if content:
                answers.append(content[:8000])
            yield i, user, answers


def repair_gaps(session_id: str, runs: list[dict], events: list[dict], baseline_seq: int,
                current_text: str | None, budget: int) -> tuple[list[dict], int]:
    """Match one occurrence per turn, then insert whole gaps between anchors."""
    exact, by_user, by_id = defaultdict(deque), defaultdict(deque), {}
    stored = list(_stored_pairs(runs))
    for slot, (i, user, answers) in enumerate(stored):
        by_user[user].append(slot)
        by_id[runs[i].get("run_id")] = slot
        for answer in set(answers):
            exact[user, answer].append(slot)
    # Reserve exact pairs before trying weaker user-only matches. Otherwise
    # a later repetition with a different answer can steal an earlier match.
    pairs = _pairs(events, baseline_seq, current_text)
    matched = {}
    claimed = set()
    for by_answer in (True, False):
        for question, reply in reversed(pairs):
            seq = question["seq"]
            if seq in matched:
                continue
            user = text_part(question["data"].get("text"))
            answer = text_part(reply["data"].get("text"))
            rid = question["data"].get("run_id")
            if rid:
                if rid == reply["data"].get("run_id") and rid in by_id:
                    matched[seq] = by_id[rid]
                    claimed.add(by_id[rid])
                continue
            candidates = exact.get((user, answer)) if by_answer else by_user.get(user)
            while candidates and candidates[-1] in claimed:
                candidates.pop()
            if candidates:
                matched[seq] = candidates.pop()
                claimed.add(matched[seq])

    gaps = []
    anchor = None
    remaining = max(1000, min(int(budget), 128_000))
    for question, reply in reversed(pairs):
        user = text_part(question["data"].get("text"))
        answer = text_part(reply["data"].get("text"))
        if not user or not answer:
            continue
        slot = matched.get(question["seq"])
        if slot is not None:
            i, _, answers = stored[slot]
            anchor = i
            if answers or runs[i].get("status") != "COMPLETED" or len(answer) > remaining:
                continue
            # Fill only an entirely absent final side with an unambiguous
            # matched question. Never attribute a stray assistant fragment.
            if not any(m.get("role") == "user" for m in direct_messages(runs[i])):
                continue
            gaps.append((i, [reply]))
            remaining -= len(answer)
            continue
        if question["data"].get("run_id") or reply["data"].get("run_id"):
            continue
        size = len(user) + len(answer)
        if size > remaining:
            break
        remaining -= size
        gaps.append((anchor, [question, reply]))
    if not gaps:
        return runs, 0

    inserts = defaultdict(list)
    suffix = len(runs) if claimed else 0
    repaired = list(runs)
    count = 0
    for before, group in reversed(gaps):
        if len(group) == 1:
            run = repaired[before]
            message = {"role": "assistant", "content": text_part(group[0]["data"]["text"])}
            repaired[before] = {**run, "messages": [*run["messages"], message]}
        else:
            inserts[before if before is not None else suffix].extend(group)
        count += len(group)
    result = []
    for i in range(len(runs) + 1):
        group = inserts.get(i)
        if group:
            messages = [
                {"role": e["type"].split("/")[0], "content": text_part(e["data"]["text"])}
                for e in group
            ]
            result.append({
                "run_id": f"journal-recovery-{uuid4()}", "session_id": session_id,
                "status": "COMPLETED", "content": messages[-1]["content"], "content_type": "str",
                "messages": messages, "created_at": max(1, group[0]["ts_ms"] // 1000),
                "metadata": {
                    "continuity_recovery": True,
                    "journal_from_seq": group[0]["seq"],
                    "journal_through_seq": group[-1]["seq"],
                    "journal_event_seqs": [event["seq"] for event in group],
                    "events_recovered": len(messages),
                },
            })
        if i < len(runs):
            result.append(repaired[i])
    return result, count
