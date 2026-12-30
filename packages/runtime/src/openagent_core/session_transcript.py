"""Stable transcript expansion shared by embedded hosts and product clients."""
from __future__ import annotations

from .result_attribution import RESULT_ATTRIBUTION_EVENT


def mask_assistant_frame(frame: dict) -> dict:
    """Project assistant prose only, after validating markers, refs and attribution."""
    from .stream.presentation import mask_assistant_content

    def project(message):
        if message.get("role", "assistant") != "assistant":
            return message
        result = message
        for key in ("text", "parts"):
            value = message.get(key)
            masked = mask_assistant_content(list(value) if isinstance(value, tuple) else value)
            if masked is not value:
                if result is message:
                    result = dict(message)
                result[key] = masked
        return result

    result = project(frame)
    answer = frame.get("final_answer")
    if frame.get("role", "assistant") == "assistant" and isinstance(answer, dict):
        selected = project(answer)
        if selected is not answer:
            return {**result, "final_answer": selected}
    return result


def tool_presentation_binding(binding):
    """Copy only saved source presentation hints; these never grant authority."""
    import copy
    if not isinstance(binding, dict):
        return {}
    result = {}
    if isinstance(binding.get("tool_ref"), str):
        result["tool_ref"] = binding["tool_ref"]
    if isinstance(binding.get("metadata"), dict):
        result["metadata"] = copy.deepcopy(binding["metadata"])
    return result


def overlay_tool_presentation(run, envelopes):
    """Decorate exact provider mirror calls with canonical saved bindings.

    Ambiguous call IDs remain undecorated. Legacy name-only matches never turn
    a similarly named tool into an interactive source reference.
    """
    import copy
    bindings = {}
    ambiguous = set()
    for envelope in envelopes:
        binding = envelope.get("binding", {})
        for call in {envelope.get("call_id"), binding.get("provider_call_id")}:
            if not isinstance(call, str) or not call:
                continue
            if call in bindings:
                ambiguous.add(call)
            bindings[call] = binding
    result = copy.deepcopy(run)
    for tool in result.get("tools", ()):
        if not isinstance(tool, dict):
            continue
        call = tool.get("tool_call_id") or tool.get("tool_use_id") or tool.get("id")
        if isinstance(call, str) and call in bindings and call not in ambiguous:
            tool.update(tool_presentation_binding(bindings[call]))
    return result


async def runtime_journal_run(row, events, canonical_messages):
    """Rehydrate an admitted turn when its provider mirror was never saved.

    The caller verifies tenant/session/agent provenance. Only authored stream
    text and durable tool events become messages; terminal error/output objects
    are not invented assistant answers. A completed tool updates its original
    slot instead of appearing twice.
    """
    import json
    metadata = json.loads(row['metadata_json'])
    author = metadata['execution_context']['author']
    messages = [{'role': 'user', 'content': json.loads(row['input_json']),
                 'author': {'kind': author['kind'], 'handle': json.dumps(author, sort_keys=True, separators=(',', ':'))}}]
    tools, slots, completed = {}, {}, set()
    had_deltas = False
    credit_text = None
    async for event in events:
        payload = json.loads(event['metadata_json'])
        kind = event['event_type']
        info = None
        if kind == 'run.status':
            try:
                info = json.loads(payload.get('text', ''))
            except (ValueError, TypeError):
                continue
        elif kind in {'tool.invoking', 'tool.completed'}:
            binding = payload.get('binding', {})
            provider_call = binding.get('provider_call_id')
            call = provider_call if isinstance(provider_call, str) and provider_call else payload.get('call_id')
            info = {'tool_name': binding.get('name'), 'tool_call_id': call,
                    'tool_args': payload.get('arguments', {}),
                    'tool_call_error': payload.get('status') == 'error' or bool(payload.get('error')),
                    **tool_presentation_binding(binding)}
            if kind == 'tool.completed':
                info['result'] = payload.get('error', payload.get('result'))
        elif kind == RESULT_ATTRIBUTION_EVENT:
            credit_text = payload.get('text')
        elif kind == 'run.stream':
            if payload.get('kind') == 'delta' and isinstance(payload.get('text'), str) and payload['text']:
                had_deltas = True
                if messages[-1]['role'] == 'assistant':
                    messages[-1]['content'] += payload['text']
                else:
                    messages.append({'role': 'assistant', 'content': payload['text']})
            elif payload.get('kind') == 'done':
                credit_text = payload.get('result_attribution')
                if not had_deltas and isinstance(payload.get('text'), str) and payload['text']:
                    messages.append({'role': 'assistant', 'content': payload['text']})
                elif messages[-1]['role'] != 'assistant' and isinstance(payload.get('parts'), list) and any(
                        isinstance(p, dict) and p.get('kind') in ('attachment', 'ui_block')
                        for p in payload['parts'][:512]):
                    # No prose delta is emitted for a block or file. Reserve a
                    # slot after the last tool; expansion skips it if revoked.
                    messages.append({'role': 'assistant', 'content': ''})
        if not isinstance(info, dict) or not info.get('tool_name') or not info.get('tool_call_id'):
            continue
        call = str(info['tool_call_id'])
        if kind == 'tool.completed':
            completed.add(call)
        elif call in completed:
            # The canonical outcome wins over delayed provider status frames,
            # including a repr-form result or a late started/result=None frame.
            info = {key:value for key,value in info.items() if key not in {'result', 'tool_call_error'}}
        tools[call] = {**tools.get(call, {}), **info}
        result = tools[call].get('result')
        content = result if isinstance(result, str) else json.dumps(result) if result is not None else ''
        if call not in slots:
            slots[call] = len(messages)
            messages.append({'role': 'tool', 'content': content, 'tool_call_id': call, 'name': info['tool_name']})
        else:
            messages[slots[call]]['content'] = content
    if row['status'] == 'success' and had_deltas and isinstance(credit_text, str) and credit_text:
        if messages[-1]['role'] == 'assistant':
            messages[-1]['content'] += '\n\n' + credit_text
        else:
            messages.append({'role': 'assistant', 'content': credit_text})
    # Non-stream executors persist their successful answer as a canonical
    # message. Do not stringify an interrupted run's diagnostic output.
    if not any(m['role'] == 'assistant' for m in messages):
        messages.extend({'role': 'assistant', 'content': m['text']}
                        for m in canonical_messages if m['role'] == 'assistant')
    run = {'run_id': row['id'], 'status': row['status'], 'created_at': row['created_at_ms'] / 1000,
           'messages': messages, 'tools': list(tools.values()), '_journal_streamed': had_deltas}
    # The model that answered: the run's recorded one, else the provider
    # envelope's, so a turn rebuilt from the journal keeps its label.
    keys = set(row.keys()) if hasattr(row, 'keys') else set()
    model = row['model'] if 'model' in keys else None
    if not model and 'raw_envelope_json' in keys:
        from openagent_core.memory.operational.repository import answering_model
        try:
            model = answering_model(json.loads(row['raw_envelope_json'] or '{}'))[0]
        except (TypeError, ValueError):
            model = None
    if isinstance(model, str) and model.strip():
        run['model'] = model.strip()
    return run


def journal_final_parts(parts, messages, terminal_text):
    """Match the last streamed segment before the reader downgrades any blocks.

    Deltas omit carriers. A terminal frame can contain the last answer alone
    or repeat earlier prose around tools. Remove only the exact echoed prefix
    and leave the ordering of display parts and file references intact.
    """
    deltas = [m["content"] for m in messages if isinstance(m, dict)
              and m.get("role") == "assistant" and isinstance(m.get("content"), str)
              and not m.get("from_history") and not m.get("tool_calls")]
    if not deltas:
        return parts
    parts = [part for part in parts[:512] if isinstance(part, dict)]
    prose = "".join(p["text"] for p in parts if p.get("kind") == "text" and isinstance(p.get("text"), str))
    last = deltas[-1]
    if prose.strip() == last.strip() or (isinstance(terminal_text, str) and terminal_text.strip() == last.strip()):
        return parts
    prefix = "".join(deltas[:-1])
    if prefix and prose.strip() == (prefix + last).strip():
        remaining = len(prose) - len(prose.lstrip()) + len(prefix.lstrip())
        result = []
        for part in parts:
            if remaining and part.get("kind") == "text" and isinstance(part.get("text"), str):
                value = part["text"]
                if len(value) <= remaining:
                    remaining -= len(value)
                    continue
                part = {"kind": "text", "text": value[remaining:]}
                remaining = 0
            result.append(part)
        return result
    # Unrelated aggregate prose must not replace the last streamed answer.
    return ([{"kind": "text", "text": last}] if last else []) + [
        p for p in parts if p.get("kind") in ("attachment", "ui_block")
    ]


def _build_run_tool_index(
    run_tools: list[dict],
) -> tuple[dict[str, dict], dict[str, dict]]:
    """Two lookup maps for ``runs[].tools[]`` entries used by the
    rehydration walk: by tool_call_id (precise — survives duplicate
    calls of the same name in one turn) and by tool_name (legacy
    fallback for rows that didn't persist tool_call_id).

    Each value is the runtime's native ``ToolExecution.to_dict()`` shape — the
    universal app consumes that directly via ``ToolInfo`` and derives
    phase locally from ``tool_call_error`` + ``result`` presence.
    """
    from openagent_core.models._tool_status import stored_tool_to_wire

    by_id: dict[str, dict] = {}
    by_name: dict[str, dict] = {}
    for t in run_tools or []:
        info = stored_tool_to_wire(t)
        if info is None:
            continue
        tid = t.get("tool_call_id") or t.get("tool_use_id") or t.get("id") or ""
        tn = t.get("tool_name") or t.get("name") or info.get("tool_name") or ""
        if tid:
            by_id[str(tid)] = info
        if tn and tn not in by_name:
            by_name[str(tn)] = info
    return by_id, by_name


def _attachments_from_images(imgs: list) -> list[dict]:
    out: list[dict] = []
    for img in imgs or []:
        if not isinstance(img, dict):
            continue
        fp = img.get("filepath") or img.get("url") or ""
        fn = (
            img.get("filename")
            or (fp.split("/")[-1] if "/" in fp else "")
            or "image.png"
        )
        if fp:
            out.append({"type": "image", "path": fp, "filename": fn})
    return out


def expand_run_messages(
    run: dict,
    *,
    timestamp: int,
    msg_counter: list[int],
    parent_model: str | None = None,
    parent_images: list | None = None,
    is_member_run: bool = False,
    parent_session_id: str | None = None,
    child_by_run_id: dict[str, str] | None = None,
    authorized_child_sessions: frozenset[str] = frozenset(),
    canonical_inputs: dict[str, dict] | None = None,
    canonical_messages: dict[tuple[str, int, str], dict] | None = None,
) -> list[dict]:
    """Expand ONE runtime run dict into the flat ``ChatMessage`` shape the
    universal app expects, mirroring the live-wire event ordering.

    Recurses into ``member_responses`` whenever the leader's
    ``delegate_task_to_member`` tool call sits in the message stream —
    so a specialist's nested tool calls and its delegated content
    surface as their own tool chips + assistant messages with the
    specialist's model attribution. This is what the live path
    produces during streaming (specialist deltas via
    ``IntermediateRunContentEvent``, tool calls via the unified
    STATUS frame); the rehydration walk now matches that 1-for-1.

    The recursive design follows the runtime's stored shape exactly — a
    ``TeamRunOutput`` (with ``member_responses``) and a ``RunOutput``
    (without) reuse the same expansion because a member's tool calls
    live in its own ``runs[]``-equivalent ``tools`` list.
    """
    out: list[dict] = []
    # In-session compaction recap (vision §2). ``src.core.compaction``
    # folds the oldest runs into a single recap run tagged
    # ``metadata.compaction``. Surface it as a ``compaction`` message —
    # the same tool-style card the live ``session_compacted`` frame draws
    # — instead of letting the recap paragraph render as a bare assistant
    # bubble. The stats persisted alongside the recap let the reopened
    # transcript rebuild the identical card. This is a terminal shape for
    # the run: it has no user/tool/assistant messages worth expanding.
    meta = run.get("metadata")
    if isinstance(meta, dict) and meta.get("compaction"):
        msg_counter[0] += 1
        out.append({
            "id": f"run-msg-{msg_counter[0]}",
            "role": "compaction",
            "text": "",
            "timestamp": timestamp,
            "compaction": {
                "phase": "done",
                "folded_runs": int(meta.get("folded_runs") or 0),
                "kept_runs_count": int(meta.get("kept_runs_count") or 0),
                "summary_chars": int(
                    meta.get("summary_chars") or len(run.get("content") or "")
                ),
                "tokens_before": int(meta.get("tokens_before") or 0),
                "tokens_after": int(meta.get("tokens_after") or 0),
            },
        })
        return out

    run_tools = run.get("tools") or []
    run_tools_by_id, run_tools_by_name = _build_run_tool_index(run_tools)

    # Per-run model attribution. TeamRunOutput.to_dict() omits the
    # top-level ``model`` for the leader when it's a Team route — the
    # downstream UI then needs the entry_runtime_id we computed for the
    # synthetic ModelResponse. ``parent_model`` lets a recursing caller
    # override (used so member_responses inherit the team's leader
    # badge only when their own ``model`` is absent).
    run_model = run.get("model") or parent_model

    # Index member responses by member_id AND by stored index so we can
    # splice each delegation result inline. the runtime stores ``agent_id`` on
    # the nested RunOutput (the RuntimeAgent's name → url_safe_string),
    # which matches the ``member_id`` argument the leader passed to
    # ``delegate_task_to_member``. ``member_idx_by_run_id`` plus the
    # parallel ``agent_id`` map lets the splicing loop below find the
    # right member by id or by stored child_run_id without re-scanning.
    members_by_index: list[dict] = [
        mr for mr in (run.get("member_responses") or [])
        if isinstance(mr, dict)
    ]
    members_by_id: dict[str, int] = {}
    members_by_run_id: dict[str, int] = {}
    for idx, mr in enumerate(members_by_index):
        aid = str(mr.get("agent_id") or mr.get("team_id") or "")
        if aid:
            members_by_id.setdefault(aid, idx)
        rid = str(mr.get("run_id") or "")
        if rid:
            members_by_run_id.setdefault(rid, idx)

    # Track which member responses we've already spliced so we can
    # tack on any unmatched ones at the end (defensive against odd
    # rows where the leader's messages don't carry the delegate tool
    # results — happens with mid-turn cancellations).
    spliced_member_ids: set[int] = set()

    images_for_assistant = (
        (parent_images if parent_images is not None else run.get("images")) or []
    )

    original = None if is_member_run else (canonical_inputs or {}).get(str(run.get("run_id") or ""))
    original_used = False
    for message_ordinal, m in enumerate(run.get("messages") or []):
        if not isinstance(m, dict):
            continue
        role = m.get("role", "user")
        content = m.get("content", "")
        if role == "system":
            continue
        if m.get("from_history"):
            continue
        # Member runs (nested under member_responses) carry the leader-
        # generated task prompt as their first user message. That's an
        # internal runtime artifact, not the human's input — surfacing it
        # would make the synthetic prompt show up in the chat IN PLACE
        # OF the user's actual message (which lives at the top-level
        # team run). Skip it; the specialist's assistant content and
        # tool calls still appear.
        if is_member_run and role == "user":
            continue

        # Tool-result message — render as a tool chip with the same
        # JSON envelope the live wire uses. Inline the nested member
        # run (if any) right after, so the specialist's own tool
        # calls + content appear in the correct slot in the
        # transcript.
        if role == "tool":
            msg_counter[0] += 1
            tcall_id = m.get("tool_call_id") or m.get("tool_use_id") or ""
            tname = m.get("name") or m.get("tool_name") or ""
            tool_info: dict | None = None
            if tcall_id:
                tool_info = run_tools_by_id.get(str(tcall_id))
            if tool_info is None and tname:
                tool_info = run_tools_by_name.get(str(tname))

            # If this tool result came from a delegate_task_to_member call,
            # resolve the matching member_responses entry. Match by
            # args.member_id → tools[].child_run_id → next un-spliced member.
            is_delegate = bool(
                tool_info
                and tool_info.get("tool_name") == "delegate_task_to_member"
            )
            member_idx: int | None = None
            if is_delegate:
                params = tool_info.get("tool_args") or {}
                member_id_arg = (
                    str(params.get("member_id") or "")
                    if isinstance(params, dict) else ""
                )
                if member_id_arg:
                    member_idx = members_by_id.get(member_id_arg)
                if member_idx is None and tcall_id:
                    matching_tool = next(
                        (t for t in run_tools
                         if str(t.get("tool_call_id")
                                or t.get("tool_use_id") or "") == str(tcall_id)),
                        None,
                    )
                    if matching_tool:
                        child_rid = str(matching_tool.get("child_run_id") or "")
                        if child_rid:
                            member_idx = members_by_run_id.get(child_rid)
                if member_idx is None:
                    member_idx = next(
                        (i for i in range(len(members_by_index))
                         if i not in spliced_member_ids),
                        None,
                    )

            # Did the member run as its OWN child session (a navigable row),
            # or nested in this (team) session (legacy)?
            #   1. Primary, deterministic: the parent delegate tool's
            #      ``child_run_id`` maps to a child session (built above from
            #      the child rows). Parallel-safe; independent of the team
            #      run_response object identity.
            #   2. Fallback (legacy rows): the member_response's session_id
            #      differs from the parent.
            child_member_sid = None
            crid = tool_info.get("child_run_id") if tool_info else None
            if crid and child_by_run_id:
                child_member_sid = child_by_run_id.get(str(crid))
            if child_member_sid is None and member_idx is not None:
                mr_sid = members_by_index[member_idx].get("session_id")
                if mr_sid and mr_sid != parent_session_id:
                    child_member_sid = mr_sid
            runs_as_child = bool(child_member_sid and child_member_sid != parent_session_id)

            # In child-session mode the chip MUST carry child_session_id so the
            # app renders a delegation card that deep-links into the member's
            # own session. Rehydration is the source of truth here — the stored
            # ToolExecution may not have captured the id (the live team-tool
            # object and the persisted one can differ), so backfill it from the
            # member_response. Copy the shared tool_info dict before mutating.
            if runs_as_child and child_member_sid in authorized_child_sessions and tool_info is not None and not tool_info.get("child_session_id"):
                tool_info = {**tool_info, "child_session_id": child_member_sid}

            entry: dict = {
                "id": f"run-msg-{msg_counter[0]}",
                "role": "tool",
                "text": content,
                "timestamp": timestamp,
            }
            if tool_info:
                if tool_info.get("child_session_id") not in authorized_child_sessions:
                    tool_info={k:v for k,v in tool_info.items() if k!="child_session_id"}
                entry["toolInfo"] = tool_info
            if not is_member_run and (canonical_inputs or {}).get(str(run.get('run_id') or '')):
                entry['runId'] = canonical_inputs[str(run['run_id'])]['runId']
            out.append(entry)

            if is_delegate and member_idx is not None:
                spliced_member_ids.add(member_idx)
                # Legacy nested mode: splice the member transcript inline so
                # the specialist's tool calls + content appear in-slot. In
                # child-session mode we DON'T splice — the member's transcript
                # lives in its own row; the parent shows only the card (the
                # member_responses entry exists purely to carry the link).
                if not runs_as_child:
                    out.extend(expand_run_messages(
                        members_by_index[member_idx],
                        timestamp=timestamp,
                        msg_counter=msg_counter,
                        parent_model=run_model,
                        is_member_run=True,
                        parent_session_id=parent_session_id,
                        child_by_run_id=child_by_run_id,
                        authorized_child_sessions=authorized_child_sessions,
                        canonical_inputs=canonical_inputs, canonical_messages=canonical_messages,
                    ))
            continue

        # Empty assistant text without a tool-call carrier payload is
        # noise (an LLM that yielded zero deltas). Tool-call carriers
        # have empty content by design and are dropped here too — the
        # ``tool`` role message that follows carries the structured
        # ``toolInfo`` chip the UI renders.
        canonical = None if is_member_run else (canonical_messages or {}).get((str(run.get("run_id") or ""), message_ordinal, role))
        if not content and role == "assistant" and not (canonical and (canonical.get("parts") or canonical.get("attachments"))):
            continue

        msg_counter[0] += 1
        entry = {
            "id": f"run-msg-{msg_counter[0]}",
            "role": role,
            "text": content,
            "timestamp": timestamp,
        }
        if not is_member_run and (canonical_inputs or {}).get(str(run.get('run_id') or '')):
            entry['runId'] = canonical_inputs[str(run['run_id'])]['runId']
        # Per-message authorship: a human handle/display (so the app shows the
        # real sender instead of a generic "You", and multi-human sessions
        # attribute correctly) or an agent-self seed (the delegated task /
        # scheduled mission / workflow node prompt — rendered as a Mission
        # block). Absent on legacy rows → app falls back to the role label.
        if isinstance(m.get("author"), dict):
            entry["author"] = m["author"]
        if role == "assistant":
            # Specialist (member) runs carry their own model id; fall
            # back to the leader's badge only when the member row
            # lacks one (very old rows, or external-agent shims).
            if run_model:
                entry["model"] = run_model
            # Agent-attached files ride as ``[IMAGE:/p]`` / ``[VIDEO:/p]`` /
            # ``[VOICE:/p]`` / ``[FILE:/p]`` markers embedded in the STORED
            # assistant text — from the attachments MCP's ``send_file_to_user``
            # or auto-emitted for natively generated images. The live turn
            # strips them via ``parse_response_markers`` before the wire
            # ``response`` frame (stream/session.py); rehydration must do the
            # same, else a reopened — or, because the app reconciles the
            # transcript from this endpoint after every ``turn_complete``, even
            # a live — session shows the raw markers as literal text and loses
            # every non-image attachment (only ``run["images"]`` survived).
            atts: list[dict] = []
            if isinstance(content, str) and content:
                from openagent_core.media import parse_response_markers

                clean, marker_atts = parse_response_markers(content)
                entry["text"] = clean
                atts = [
                    {"type": a.type, "path": a.path, "filename": a.filename}
                    for a in marker_atts
                ]
            # Merge the runtime-image attachments, deduped by path so a
            # generated image present BOTH as a ``run["images"]`` entry and as an
            # inline ``[IMAGE:/p]`` marker isn't attached twice.
            seen_paths = {a["path"] for a in atts}
            for a in _attachments_from_images(images_for_assistant):
                if a["path"] not in seen_paths:
                    atts.append(a)
                    seen_paths.add(a["path"])
            if atts:
                entry["attachments"] = atts
            images_for_assistant = []  # only emit once per run
        # Public presentation comes from durable original input / canonical
        # parts, never from provider-only previews or string stripping.
        canonical = None if is_member_run else (canonical_messages or {}).get((str(run.get("run_id") or ""), message_ordinal, role))
        if canonical is not None:
            entry.update(canonical)
        if role == "user" and not original_used and original is not None:
            original_value = dict(original)
            if canonical is not None and not original_value.get("attachments"):
                original_value.pop("attachments", None)
            if canonical is not None and canonical.get("parts") is not None:
                original_value.pop("text", None)
            entry.update(original_value)
            original_used = True
        # Legacy paths are not a public file capability. Keep structured host
        # IDs and canonical CAS references only; never expose local paths/data.
        if entry.get("attachments"):
            entry["attachments"] = public_transcript_attachments(entry["attachments"])
        if "parts" not in entry and (entry.get("attachments") or canonical is not None or original is not None and role == "user"):
            entry["parts"] = ([{"kind": "text", "text": entry["text"]}] if entry["text"] else []) + [
                {"kind": "attachment", "attachment": ref} for ref in entry.get("attachments", ())]
        out.append(mask_assistant_frame(entry) if role == "assistant" else entry)

    # Any member_responses that weren't spliced inline (e.g. the
    # leader's stored messages don't carry the delegate result, which
    # happens when the row was committed mid-turn) get appended after
    # the leader's content so the specialist's contribution still
    # appears in the transcript.
    for idx, mr in enumerate(members_by_index):
        if idx in spliced_member_ids:
            continue
        # A member that ran in its own child session is represented by its
        # card (the delegate chip), not by inlining its transcript here.
        mr_sid = mr.get("session_id")
        if mr_sid and mr_sid != parent_session_id:
            continue
        out.extend(expand_run_messages(
            mr,
            timestamp=timestamp,
            msg_counter=msg_counter,
            parent_model=run_model,
            is_member_run=True,
            parent_session_id=parent_session_id,
            child_by_run_id=child_by_run_id,
            authorized_child_sessions=authorized_child_sessions,
            canonical_inputs=canonical_inputs, canonical_messages=canonical_messages,
        ))

    return out




def public_transcript_attachments(values):
    """Path-free references; opaque host IDs never become CAS artifact IDs."""
    import re
    from .memory.artifacts import public_attachment_ref, safe_attachment_filename
    result = []
    for value in values if isinstance(values, (list, tuple)) else ():
        if not isinstance(value, dict):
            continue
        host_id = value.get("file_id") or value.get("fileId") or (value.get("id") if not value.get("artifact_id") else None)
        if isinstance(host_id, str) and host_id and len(host_id) <= 1024:
            ref = {"file_id" if value.get("file_id") or value.get("fileId") else "id": host_id}
            if isinstance(value.get("filename"), str):
                ref["filename"] = safe_attachment_filename(value["filename"])
            mime = value.get("mime_type")
            if isinstance(mime, str) and re.fullmatch(r"[A-Za-z0-9!#$&^_.+-]+/[A-Za-z0-9!#$&^_.+-]+", mime) and len(mime) <= 255:
                ref["mime_type"] = mime
            size = value.get("size_bytes")
            if isinstance(size, int) and not isinstance(size, bool) and 0 <= size <= 2**53:
                ref["size_bytes"] = size
            if value.get("type") in {"file", "image", "video", "audio", "voice"}:
                ref["type"] = value["type"]
            result.append(ref)
        elif isinstance(value.get("artifact_id"), str) and re.fullmatch(r"art_[0-9a-f]{32}", value["artifact_id"]):
            ref = public_attachment_ref(value)
            # Canonical endpoints are reconstructed, never caller-supplied.
            ref.pop("url", None)
            ref["url"] = f"/api/artifacts/{ref['artifact_id']}/content"
            result.append(ref)
    return result


def defer_tool_message_content(message: dict) -> dict:
    """Keep a linked tool's transcript card while its body is loaded on demand.

    Apply only to an already authorized public projection. The host must expose
    its separately authorized invocation detail operation for the same id.
    User/assistant content, unlinked tools, attachments and ordered UI parts
    remain available. No stored message or invocation is modified.
    """
    summary = message.get('tool_summary')
    identifier = message.get('tool_invocation_id')
    if (message.get('role') != 'tool' or not isinstance(summary, dict)
            or not isinstance(identifier, str) or not identifier
            or summary.get('id') != identifier):
        return message
    result = {**message, 'text': '', 'tool_summary': {**summary, 'details_deferred': True}}
    # A transcript card may also carry the call's arguments and result in its
    # tool info; those are the body too. Name, ids, status and any other card
    # metadata stay, as do attachments and non-text parts. Deferral lightens a
    # transcript; it is not an access boundary (the host still authorizes the
    # detail read).
    if isinstance(message.get('toolInfo'), dict):
        result['toolInfo'] = {key: value for key, value in message['toolInfo'].items()
                              if key not in ('tool_args', 'result', 'output')}
    if isinstance(message.get('parts'), list):
        result['parts'] = [part for part in message['parts']
                           if not isinstance(part, dict) or part.get('kind') != 'text']
    return result
