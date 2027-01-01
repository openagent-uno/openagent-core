"""Read-only timeline details for native runs. Canonical row IDs and cursors
stay stable, including in stores that predate interleaved presentation.
"""
from __future__ import annotations

import json
import re
from collections import defaultdict
from datetime import datetime, timezone

from .operational.access import resource_is_visible
from ..stream.content_parts import parse_response_content
from ..stream.presentation import AssistantCredentialFilter

# Only public lifecycle categories. Arguments, results, diagnostics, private
# paths and provider envelopes have no place in a presentation-only card.
_LOGICAL = frozenset({
    "tool_search_list_tools", "tool_search_list_servers", "tool_search_describe_tool",
    "tool_search_call_named_tool", "tool_search_call_tool", "delegate_task_to_member",
})
# A tool called by its own name that never reached a tool, for example an unknown name.
# It leaves no tool row, so its card would be gone after a reload.
_CALLED_BY_NAME = re.compile(r"[A-Za-z0-9_.:/-]{1,64}")
_LIMIT = 512
_MAX_TEXT = 128 * 1024
_STOP = {"cancelled": "cancelled", "interrupted": "interrupted",
         "timed_out": "interrupted", "failed": "failed", "rejected": "failed"}


async def _visible(conn, access, session_id):
    row = await (await conn.execute(
        """SELECT id AS resource_id, 'session' AS resource_type, tenant_id,
           owner_principal_id, visibility, acl_version FROM sessions_v2
           WHERE id=? AND tenant_id=? AND deleted_at_ms IS NULL""",
        (session_id, access.tenant_id),
    )).fetchone()
    return row is not None and await resource_is_visible(conn, row, access)


def _row(anchor, event, role, status, text=""):
    return {
        "id": "timeline:" + str(event["event_id"]), "role": role,
        "run_id": anchor["run_id"], "session_id": anchor["session_id"],
        "ordinal": anchor["ordinal"], "status": status, "author": {"kind": "agent"},
        "created_at": datetime.fromtimestamp(event["occurred_at_ms"] / 1000, timezone.utc).isoformat(),
        "text": text, "parts": [{"kind": "text", "text": text}] if text else [],
        "completeness": "partial" if role == "assistant" else "complete",
    }


async def _child(conn, access, parent, link):
    child = await (await conn.execute(
        """SELECT id,session_id,status FROM session_runs WHERE id=? AND tenant_id=?
           AND session_id=? AND delegated_parent_run_id=?""",
        (link["child_run"], access.tenant_id, link["child_session"], parent),
    )).fetchone()
    if child is not None and await _visible(conn, access, child["session_id"]):
        return child
    return None


async def transcript_after(conn, *, access, session_id, messages):
    """Project non-invoking calls and incomplete prose onto existing anchors.

    Scan the same bounded run for every page so paging cannot duplicate
    discovery cards or put partial text on an arbitrary page boundary.
    """
    if not messages or len(messages) > 256 or not await _visible(conn, access, session_id):
        return {}
    anchors = {m["id"]: m for m in messages if m.get("session_id") == session_id
               and m.get("run_id") and m["role"] in ("user", "tool")}
    ids = {m["run_id"] for m in anchors.values()}
    if not ids:
        return {}
    runs = await (await conn.execute(
        f"""SELECT id,status,finished_at_ms FROM session_runs
            WHERE session_id=? AND tenant_id=? AND finished_at_ms IS NOT NULL
              AND json_extract(metadata_json,'$.runtime_contract')=1
              AND id IN ({','.join('?' for _ in ids)})""",
        (session_id, access.tenant_id, *ids),
    )).fetchall()
    result = defaultdict(list)
    for run in runs:
        await _append_turn(conn, access, session_id, anchors, run, result)
    return dict(result)


async def _append_turn(conn, access, session_id, page, run, result):
    run_id = run["id"]
    stopped = _STOP.get(run["status"])
    scope = (run_id, access.tenant_id, session_id)
    rows = await (await conn.execute(
        """SELECT id,role,tool_call_id,visibility,legacy_inferred,
                  json_extract(raw_envelope_json,'$.privacy_redacted') AS redacted
           FROM session_messages WHERE run_id=? AND tenant_id=? AND session_id=?
           ORDER BY ordinal LIMIT ?""", (*scope, _LIMIT + 1),
    )).fetchall()
    if not rows or len(rows) > _LIMIT or rows[0]["role"] != "user" or any(
        r["visibility"] != "user_visible" or r["redacted"] or r["legacy_inferred"] for r in rows
    ):
        return
    physical = {r["tool_call_id"]: r["id"] for r in rows if r["role"] == "tool"}
    anchor = rows[0]["id"]
    events = []
    calls = set(physical)
    links = {}
    deltas = []
    size = 0
    # Extract only safe fields in SQLite, especially for large saved results.
    # Skip token events altogether on completed turns.
    query = """
        SELECT event_id,event_type,occurred_at_ms,sensitivity,
               json_extract(metadata_json,'$.privacy_redacted') AS redacted,
               CASE WHEN event_type='run.status' AND length(CAST(metadata_json AS BLOB))<=65536
                    THEN json_extract(metadata_json,'$.text') END AS card,
               CASE WHEN event_type='tool.invoking' THEN json_extract(metadata_json,'$.call_id') END AS intent,
               CASE WHEN event_type='tool.invoking' THEN json_extract(metadata_json,'$.binding.provider_call_id')
                    WHEN event_type='run.child' THEN json_extract(metadata_json,'$.provider_tool_call_id') END AS provider,
               CASE WHEN event_type='run.child' THEN json_extract(metadata_json,'$.child_run_id') END AS child_run,
               CASE WHEN event_type='run.child' THEN json_extract(metadata_json,'$.child_session_id') END AS child_session,
               CASE WHEN event_type='run.stream' AND length(CAST(metadata_json AS BLOB))<=131072
                    AND json_extract(metadata_json,'$.kind')='delta' THEN json_extract(metadata_json,'$.text') END AS delta
        FROM domain_events WHERE run_id=? AND tenant_id=? AND session_id=?
          AND resource_type='run' AND resource_id=?
          AND (event_type IN ('run.status','tool.invoking','run.child') OR
               (? AND event_type='run.stream' AND (json_extract(metadata_json,'$.kind')='delta'
                OR json_extract(metadata_json,'$.privacy_redacted')=1)))
        ORDER BY sequence LIMIT 16385"""
    async with conn.execute(query, (*scope, run_id, bool(stopped))) as cursor:
        count = 0
        async for event in cursor:
            count += 1
            if count > 16384 or event["sensitivity"] != "normal" or event["redacted"]:
                return
            kind = event["event_type"]
            if kind == "run.stream":
                chunk = event["delta"]
                if not isinstance(chunk, str):
                    return
                size += len(chunk.encode())
                if size > _MAX_TEXT:
                    return
                deltas.append((count, anchor, event["event_id"], event["occurred_at_ms"], chunk))
            elif kind == "tool.invoking":
                if event["intent"] not in physical:
                    return
                anchor = physical[event["intent"]]
                if event["provider"]:
                    calls.add(event["provider"])
            elif kind == "run.child":
                links[event["provider"]] = event
            elif event["card"]:
                try:
                    info = json.loads(event["card"])
                except (TypeError, ValueError, RecursionError):
                    continue
                if not isinstance(info, dict):
                    continue
                name, call = info.get("tool_name"), info.get("tool_call_id")
                if not (isinstance(name, str) and isinstance(call, str) and 0 < len(call) <= 256 and (
                        name in _LOGICAL or (info.get("tool_call_error") and _CALLED_BY_NAME.fullmatch(name)))):
                    continue
                outcome = ("error" if info.get("tool_call_error") else
                           "success" if info.get("result") is not None else None)
                events.append((count, anchor, event["event_id"], event["occurred_at_ms"], call, name, outcome))
                if len(events) > _LIMIT * 2:
                    return

    cards = {}
    for position, key, event_id, ts, call, name, status in events:
        if call in calls:
            continue
        if call not in cards:
            cards[call] = (position, key, {"event_id": event_id, "occurred_at_ms": ts}, name, status)
        elif status:
            cards[call] = (*cards[call][:4], status)
    ordered = []
    for call, (position, key, event, name, status) in cards.items():
        if key not in page:
            continue
        row = _row(page[key], event, "tool", "complete")
        summary = {"id": row["id"], "tool_name": name, "tool_call_id": call,
                   "status": status or ("cancelled" if stopped else "interrupted")}
        if name == "delegate_task_to_member" and call in links:
            child = await _child(conn, access, run_id, links[call])
            if child is not None:
                summary.update(child_run_id=child["id"], child_session_id=child["session_id"],
                               status=child["status"])
        row["tool_summary"] = summary
        ordered.append((position, key, row))

    if stopped and not any(r["role"] == "assistant" for r in rows):
        # Validate the entire stream before splitting at visible call boundaries.
        # A marker may span tokens or even straddle a discovery event.
        text = "".join(d[-1] for d in deltas).strip()
        if parse_response_content(text, allow_inline_ui=True).text != text:
            deltas = []
        # Group once per logical card, even for calls with many status updates.
        boundaries = iter(card[0] for card in cards.values())
        boundary = next(boundaries, None)
        groups = []
        for position, key, event_id, ts, chunk in deltas:
            while boundary is not None and boundary < position:
                boundary = next(boundaries, None)
            if not groups or groups[-1][1:3] != (key, boundary):
                groups.append((position, key, boundary, {"event_id": event_id, "occurred_at_ms": ts}, []))
            groups[-1][-1].append(chunk)
        final_text = ""
        scanner = AssistantCredentialFilter()
        for position, key, boundary, event, parts in groups:
            fragment = scanner.feed("".join(parts)).strip()
            if key == anchor and boundary is None:
                final_text = fragment
            elif fragment and key in page:
                ordered.append((position, key, _row(page[key], event, "assistant", "complete", fragment)))
        if anchor in page:
            event = {"event_id": "stop:" + run_id, "occurred_at_ms": run["finished_at_ms"]}
            ordered.append((count + 1, anchor, _row(page[anchor], event, "assistant", stopped, final_text)))

    for _, key, row in sorted(ordered):
        result[key].append(row)
