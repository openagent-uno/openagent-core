"""Host-authorized library and inspection services, independent of an HTTP product."""
from __future__ import annotations
import asyncio
import hashlib
import json
from pathlib import Path
from .contracts import ResourceRef, require_authorized
from .memory.operational.repository import answering_model
from .result_attribution import RESULT_ATTRIBUTIONS_FIELD, validated_attribution_frame
from .runtime import runtime_scope
from .session_transcript import mask_assistant_frame
from .stream.presentation import AssistantCredentialFilter, mask_assistant_credentials


def require_session_not_quarantined(row):
    """Quarantine is a hard read boundary, even for a permissive host policy.

    Historical identity repair never grants an owner or an audience. A later,
    independently authorized resolution is required before normal inspection.
    """
    if row is not None and row['visibility'] == 'quarantined':
        raise PermissionError('Quarantined historical session is not readable')


class SkillsLibrary:
    """One explicitly configured, host-managed corpus; no private note claims."""
    def __init__(self, runtime, authorizer):
        self.runtime, self.authorizer = runtime, authorizer
        configured=dict(runtime.settings.environment).get("OPENAGENT_SKILLS_PATH")
        if not configured or not Path(configured).is_absolute(): raise ValueError("An explicit absolute skills root is required")
        self.root=Path(configured).resolve()
        self._writes=asyncio.Lock()

    async def authorize(self,context,action):
        await require_authorized(self.authorizer,context,action,ResourceRef("agent",context.tenant_id,context.agent_id))

    def registry(self):
        from .mcp.servers.skills.registry import SkillsRegistry
        registry=SkillsRegistry(self.root);registry.load()
        return registry

    def checked(self,meta):
        if not meta.path.resolve().is_relative_to(self.root): raise PermissionError("Skill escapes its registered source")
        return meta

    async def list(self,context,*,include_archived=False):
        await self.authorize(context,"skills.read")
        rows=[self.checked(m).summary() for m in self.registry().skills() if include_archived or not m.is_archived]
        await self.authorize(context,"skills.read")
        return {"skills":sorted(rows,key=lambda r:(r["category"] or "",r["name"]))}

    async def read(self,context,name):
        await self.authorize(context,"skills.read")
        meta=self.registry().get(name)
        if meta is None:raise LookupError("Skill not found")
        self.checked(meta)
        from .mcp.servers.skills.handlers import skill_view
        with runtime_scope(self.runtime):result=await skill_view(name)
        await self.authorize(context,"skills.read")
        return result

    async def search(self,context,query,*,limit=20,include_archived=True):
        await self.authorize(context,"skills.read")
        if not isinstance(query,str) or not query.strip():raise ValueError("Search query is required")
        for meta in self.registry().skills():self.checked(meta)
        from .mcp.servers.skills.handlers import skill_search
        with runtime_scope(self.runtime):result=await skill_search(query,int(limit),include_archived=include_archived)
        await self.authorize(context,"skills.read")
        return result

    async def write(self,context,action,name,fields=None):
        await self.authorize(context,"skills.write")
        if action not in {"create","update","remove","archive","restore"}:raise ValueError("Unknown skill operation")
        if not isinstance(name,str) or not name.strip() or len(name)>200:raise ValueError("Invalid skill name")
        fields=dict(fields or {})
        if set(fields)-{"body","description","category"} or any(not isinstance(v,str) for v in fields.values()):raise ValueError("Invalid skill fields")
        if action not in {"create","update"} and fields:raise ValueError("This operation has no editable fields")
        from .mcp.servers.skills.handlers import skill_manage, _slug
        async with self._writes:
            await self.authorize(context,"skills.write")
            existing=self.registry().get(name)
            if existing:self.checked(existing)
            if action!="create" and existing is None:raise LookupError("Skill not found")
            if action=="create" and (existing is not None or (self.root/_slug(name)).exists()):raise ValueError("A skill already occupies this name")
            with runtime_scope(self.runtime):
                result=await skill_manage(action,name,**fields,human_authored=context.authority.kind=="user")
            result["index_refreshed"]=False
            return result


_LIVE_JOURNAL_ROWS = 20_000
_LIVE_RUN_EVENTS = 2_000


def _joined_deltas(rows):
    """Journal rows as events, with the text of adjacent deltas joined.

    A streamed answer is one row for each fragment. Joined, a long turn fits the
    bound of a live snapshot and is much smaller to send. The joined event keeps
    the time of its first fragment and the cursor of its last.
    """
    events=[]
    for row in rows:
        event={"cursor":row["sequence"],"kind":row["event_type"],"payload":json.loads(row["metadata_json"]),
            "timestamp_ms":row["occurred_at_ms"]}
        last=events[-1] if events else None
        if last is not None and _plain_delta(event) and _plain_delta(last) and last["kind"]==event["kind"]:
            last["payload"]["text"]+=event["payload"]["text"]
            last["cursor"]=event["cursor"]
        else:
            events.append(event)
    scanner = AssistantCredentialFilter()
    for event in events:
        payload = event["payload"]
        if (isinstance(payload, dict) and isinstance(payload.get("text"), str)
                and (event["kind"] == "run.delta" or
                     event["kind"] == "run.stream" and payload.get("kind") == "delta")):
            payload["text"] = scanner.feed(payload["text"])
    return events


def _plain_delta(event):
    payload=event["payload"]
    if not isinstance(payload,dict) or not isinstance(payload.get("text"),str):
        return False
    return (payload.keys()=={"kind","text"} and payload["kind"]=="delta" if event["kind"]=="run.stream"
            else event["kind"]=="run.delta" and payload.keys()=={"text"})


class SessionInspection:
    def __init__(self,db,authorizer,*,agent=None,runtime=None,document_viewer=None):
        self.db,self.authorizer,self.agent=db,authorizer,agent
        self.runtime = runtime
        self.document_viewer = document_viewer

    async def authorize(self,context,session_id,*,connection=None):
        from .dream_evidence import dream_run_id
        if dream_run_id(session_id):
            raise PermissionError("Use the authorized sessions service for document maintenance history")
        await require_authorized(
            self.authorizer, context, "session.read", ResourceRef("session", context.tenant_id, session_id),
            audience=getattr(context, "audience", ()),
        )
        conn=connection if connection is not None else await self.db._ensure_connected()
        row=await (await conn.execute("SELECT * FROM sessions_v2 WHERE id=? AND deleted_at_ms IS NULL",(session_id,))).fetchone()
        if row is not None and row["tenant_id"] != context.tenant_id:raise PermissionError("Session tenant does not match host provenance")
        require_session_not_quarantined(row)
        from .memory.legacy_document_history import marked_session, protected_projection_sessions
        from .contracts import ExecutionContext
        host_scoped = await protected_projection_sessions(conn, {session_id}, host_only=True)
        if host_scoped and not isinstance(context, ExecutionContext):
            if self.runtime is None or self.document_viewer is None:
                raise PermissionError("Host-scoped history requires its live viewer")
            async with self.document_viewer(context, session_id) as viewer:
                if (not isinstance(viewer, ExecutionContext) or viewer.authority != context.authority
                        or viewer.author != context.authority or viewer.initiator != context.authority
                        or viewer.agent_id != context.agent_id or viewer.session_id != session_id):
                    raise PermissionError("The host selected a different session viewer")
                await self.runtime.authorize(viewer, "session.read",
                    ResourceRef("session", viewer.tenant_id, session_id), audience=viewer.audience)
        if await marked_session(conn, session_id):
            from .memory.document_exposure import authorize_document_history
            store = self.runtime.services.store if self.runtime is not None else None
            store_path = getattr(store, "path", None)
            db_path = getattr(self.db, "db_path", None)
            if (row is None or not store_path or not db_path
                    or Path(store_path).resolve() != Path(db_path).resolve()
                    or row["agent_id"] != context.agent_id
                    or not callable(getattr(store, "document_sources", None))):
                raise PermissionError("Document-dependent history requires its authorized runtime")
            if isinstance(context, ExecutionContext):
                await authorize_document_history(self.runtime, context, session_id=session_id)
            elif self.document_viewer is not None:
                async with self.document_viewer(context, session_id) as viewer:
                    if (not isinstance(viewer, ExecutionContext) or viewer.authority != context.authority
                            or viewer.author != context.authority or viewer.initiator != context.authority
                            or viewer.agent_id != context.agent_id or viewer.session_id != session_id):
                        raise PermissionError("The host selected a different document viewer")
                    await authorize_document_history(self.runtime, viewer, session_id=session_id)
            else:
                raise PermissionError("A live document viewer is required")
        return dict(row) if row is not None else None

    async def list(self,context,*,parent=None,limit=50):
        await require_authorized(
            self.authorizer, context, "session.list", ResourceRef("agent", context.tenant_id, context.agent_id),
            audience=getattr(context, "audience", ()),
        )
        if parent:await self.authorize(context,parent)
        conn=await self.db._ensure_connected()
        tenants=(context.tenant_id,)
        placeholders=','.join('?' for _ in tenants)
        sql=f"SELECT * FROM sessions_v2 WHERE tenant_id IN ({placeholders}) AND deleted_at_ms IS NULL"
        params=list(tenants)
        sql+=" AND parent_session_id=?" if parent else " AND parent_session_id IS NULL"
        if parent:params.append(parent)
        rows=await (await conn.execute(sql+" ORDER BY last_activity_at_ms DESC LIMIT 2000",params)).fetchall()
        result=[]
        for row in rows:
            try:await self.authorize(context,row["id"])
            except PermissionError:continue
            legacy=await self.db.get_session(row["id"])
            result.append(legacy or {"session_id":row["id"],"title":row["title"],"origin":row["origin"],"parent_session_id":row["parent_session_id"],"kind":row["kind"],"created_at":row["created_at_ms"]/1000,"last_active_at":row["last_activity_at_ms"]/1000})
            if len(result)>=max(1,min(int(limit),200)):break
        from .memory.legacy_document_history import SessionProjectionGuard
        async def check_source(sid):
            await self.authorize(context, sid)
        allowed = await SessionProjectionGuard(check_source).visible(
            conn, (row["session_id"] for row in result), remember=False)
        return {"sessions":[row for row in result if row["session_id"] in allowed]}

    async def _public_attachment(self, context, session_id, value):
        from .artifacts import session_output_reference

        return await session_output_reference(self.db, tenant_id=context.tenant_id,
            session_id=session_id, value=value,
            authorize_source=lambda conn, sid: self.authorize(context, sid, connection=conn))

    async def _public_input_refs(self, context, session_id, values):
        from .session_transcript import public_transcript_attachments
        result = []
        for value in values if isinstance(values,(list,tuple)) else ():
            if not isinstance(value,dict):
                continue
            if value.get("artifact_id"):
                ref = await self._public_attachment(context, session_id, value)
                if ref is not None:
                    result.append(ref)
            else:
                result.extend(public_transcript_attachments([value]))
        return result

    async def _public_output_frame(self, context, session_id, frame, *, run_status=None,
                                   response_policy=None, include_view_candidates=False, journal_messages=None):
        from .responses import ResponsePolicy, validate_block
        response_policy = response_policy or ResponsePolicy.for_turn(context)
        if not isinstance(frame,dict) or frame.get("kind") != "done":
            return frame
        frame = validated_attribution_frame(frame)
        from .stream.content_parts import parse_response_content
        parts = frame.get("parts")
        if not isinstance(parts,list):
            parsed = parse_response_content(frame.get("text", ""),allow_inline_ui=False)
            parts = list(parsed.parts)
        if journal_messages:
            from .session_transcript import journal_final_parts
            parts = journal_final_parts(parts, journal_messages, frame.get("text"))
        public = []
        for part in parts[:512]:
            if not isinstance(part,dict):
                continue
            if part.get("kind")=="text" and isinstance(part.get("text"),str):
                public.append({"kind":"text","text":part["text"]})
            elif (part.get("kind") == "ui_view" and include_view_candidates
                  and response_policy.permits("ui_view")):
                public.append(part)  # StreamSession validates against the live connection.
            elif part.get("kind") == "ui_block":
                block = validate_block(part.get("block"))
                if block:
                    safe = validate_block(block, response_policy)
                    public.append({"kind": "ui_block", "block": safe} if safe else
                                  {"kind": "text", "text": block["fallback"]})
            elif part.get("kind")=="attachment":
                ref = await self._public_attachment(context, session_id, part.get("attachment"))
                if ref is not None and response_policy.permits(ref.get("type", "file")):
                    public.append({"kind":"attachment","attachment":ref})
        from .stream.final_answer import reauthorize_answer
        from .contracts import TERMINAL_STATUSES
        failed = frame.get("errored") or (run_status in TERMINAL_STATUSES and run_status != "success")
        answer = None if failed else frame.get("final_answer")
        final = None
        if isinstance(answer,dict) and isinstance(answer.get("text"),str):
            selected, unavailable = [], False
            values = answer.get("attachments", ())
            if not isinstance(values,(list,tuple)):
                values, unavailable = (), True
            # The engine already selected the attested final boundary. A live
            # read must reauthorize its own refs, never reattach transcript
            # input/tool previews to an otherwise text-only final answer.
            for value in values[:256]:
                ref = await self._public_attachment(context, session_id, value)
                if ref is None or not response_policy.permits(ref.get("type", "file")):
                    unavailable = True
                else:
                    selected.append(ref)
            final = reauthorize_answer(answer, selected, unavailable=unavailable,
                policy=response_policy, verified_views=[p for p in public if p["kind"] == "ui_view"])
        result = {**frame,"text":"".join(p["text"] if p["kind"]=="text" else p["block"]["fallback"]
            for p in public if p["kind"] in ("text", "ui_block")).strip(),
            "parts":public,"attachments":[p["attachment"] for p in public if p["kind"]=="attachment"],
            "final_answer":final}
        if failed:
            result.pop(RESULT_ATTRIBUTIONS_FIELD, None)
        return mask_assistant_frame(result)

    @staticmethod
    async def _withheld_replies(conn, context, session_id, rows):
        from .memory.operational.privacy_snapshots import withheld_replies
        return await conn._execute(withheld_replies, conn._conn, context.tenant_id, session_id,
                                   [r["id"] for r in rows])

    async def live_state(self,context,session_id,*,limit=8):
        """An opaque value that changes when ``live_runs`` has something new.

        A trusted host compares it to decide whether to read ``live_runs``. It
        carries no content and checks no access: ``live_runs`` does.
        """
        conn=await self.db._ensure_connected()
        rows=await (await conn.execute("SELECT id,status,finished_at_ms,length(output_json),model,"
            "(SELECT max(sequence) FROM domain_events WHERE run_id=session_runs.id) "
            "FROM session_runs WHERE tenant_id=? AND session_id=? AND json_extract(metadata_json,'$.runtime_contract')=1 ORDER BY ordinal DESC LIMIT ?",(context.tenant_id,session_id,max(1,min(int(limit),8))))).fetchall()
        # An erasure rewrites stored content in place, without a new journal row.
        from .memory.operational.privacy_snapshots import erasure_mark
        erased=await conn._execute(erasure_mark,conn._conn)
        return hashlib.sha256(json.dumps([erased,*(tuple(row) for row in rows)]).encode()).hexdigest()

    async def live_runs(self,context,session_id,*,limit=8):
        """Bounded canonical stream snapshots, without authority/credential data.

        This is an observation API; reading or reconnecting never executes a
        run. Authorization is checked before data access and before publication.
        """
        await self.authorize(context,session_id)
        conn=await self.db._ensure_connected()
        # The model that answered: the recorded one, else the provider envelope's
        # (runs stored before the column was filled). Only the envelope's model
        # fields are read, in SQL and for those runs alone.
        rows=await (await conn.execute("SELECT id,status,input_json,output_json,created_at_ms,finished_at_ms,metadata_json,"
            "model AS answered_model,model_provider AS answered_provider,"
            "CASE WHEN model IS NULL AND json_valid(raw_envelope_json) THEN json_object('model',json_extract(raw_envelope_json,'$.model'),"
            "'model_provider',json_extract(raw_envelope_json,'$.model_provider'),'metrics',json_object('details',json_object('model',"
            "json_extract(raw_envelope_json,'$.metrics.details.model')))) END AS envelope_models "
            "FROM session_runs WHERE tenant_id=? AND session_id=? AND json_extract(metadata_json,'$.runtime_contract')=1 ORDER BY ordinal DESC LIMIT ?",(context.tenant_id,session_id,max(1,min(int(limit),8))))).fetchall()
        result=[];revision=0
        withheld = await self._withheld_replies(conn, context, session_id, rows)
        for row in reversed(rows):
            metadata=json.loads(row["metadata_json"])
            author=metadata.get("execution_context",{}).get("author",{})
            answered=answering_model(json.loads(row["envelope_models"]) if row["envelope_models"] else
                {"model":row["answered_model"],"model_provider":row["answered_provider"]})
            # The newest rows: a long turn must keep moving while it is watched.
            journal=[] if row["id"] in withheld else await (await conn.execute("SELECT sequence,event_type,metadata_json,occurred_at_ms FROM domain_events WHERE tenant_id=? AND session_id=? AND run_id=? AND event_type IN ('run.stream','run.status','run.delta') ORDER BY sequence DESC LIMIT ?",(context.tenant_id,session_id,row["id"],_LIVE_JOURNAL_ROWS+1))).fetchall()
            events=_joined_deltas(reversed(journal[:_LIVE_JOURNAL_ROWS]))
            truncated=len(journal)>_LIVE_JOURNAL_ROWS or len(events)>_LIVE_RUN_EVENTS
            # A monotonically increasing journal cursor survives reconnects and
            # restarts. Large streams retain their final canonical output too.
            latest=await (await conn.execute("SELECT max(sequence) FROM domain_events WHERE tenant_id=? AND run_id=?",(context.tenant_id,row["id"]))).fetchone()
            revision=max(revision,int(latest[0] or 0))
            output = json.loads(row["output_json"]) if row["output_json"] and row["id"] not in withheld else None
            if isinstance(output, str):
                output = mask_assistant_credentials(output)
            elif isinstance(output, dict):
                output = mask_assistant_frame(output)
            result.append({"id":row["id"],"status":row["status"],"input":json.loads(row["input_json"]) if row["input_json"] else None,
                "attachments":await self._public_input_refs(context,session_id,metadata.get("attachments", ())),
                "output":output,
                "created_at_ms":row["created_at_ms"],"finished_at_ms":row["finished_at_ms"],
                "model":answered[0],"model_provider":answered[1],
                "author":{key:author[key] for key in ("authority","tenant_id","subject_id","kind") if isinstance(author.get(key),str)},
                "events":[{**e,"payload":await self._public_output_frame(context,session_id,e["payload"],run_status=row["status"])} for e in events[-_LIVE_RUN_EVENTS:]],"truncated":truncated})
        await self.authorize(context,session_id)
        return {"session_id":session_id,"revision":revision,"runs":result}

    async def _public_transcript_sources(self, context, session_id, runs):
        """Exact tenant/session/run linkage; no positional prompt guessing."""
        from .session_transcript import public_transcript_attachments
        from .memory.artifacts import attachment_refs_for_messages_on_connection
        from .memory.legacy_document_history import SessionProjectionGuard
        from .memory.message_parts import canonical_parts_for_messages_on_connection
        conn = await self.db._ensure_connected()
        from .responses import ResponsePolicy, display_text, for_reader
        policy = ResponsePolicy.for_turn(context)
        inputs, messages = {}, {}
        for run in runs:
            run_id = str(run.get("run_id") or "")
            row = await (await conn.execute(
                "SELECT id,input_json,metadata_json,status FROM session_runs WHERE tenant_id=? AND session_id=? AND "
                "(id=? OR (id=? AND (json_extract(raw_envelope_json,'$.run_id')=? OR json_extract(raw_envelope_json,'$.id')=?))) "
                "ORDER BY CASE WHEN id=? THEN 0 ELSE 1 END LIMIT 1",
                (context.tenant_id,session_id,run_id,f"run:{session_id}:{run_id}",run_id,run_id,run_id))).fetchone()
            if row is not None:
                metadata = json.loads(row["metadata_json"] or "{}")
                if metadata.get("runtime_contract") == 1 and row["input_json"] is not None:
                    original = json.loads(row["input_json"])
                    if isinstance(original, str):
                        inputs[run_id] = {"text": original, "runId": run_id,
                            "attachments": await self._public_input_refs(context,session_id,metadata.get("attachments", ()))}
            normalized = await (await conn.execute(
                "SELECT id,ordinal,role,raw_envelope_json,status FROM session_messages WHERE run_id=? AND tenant_id=? AND session_id=? AND visibility='user_visible' ORDER BY ordinal",
                ((row["id"] if row is not None else run_id), context.tenant_id, session_id))).fetchall()
            # Projection ordinal is run-local (projection.py enumerates the
            # original raw list), including system/history/tool slots. Verify
            # role, plus a source message ID when the provider supplied one.
            # Provider content is prepared for inference and deliberately differs
            # from the canonical original; text equality is not identity.
            raw_messages = run.get("messages") or []
            targets = {}
            verified = []
            for message in normalized:
                source = json.loads(message["raw_envelope_json"])
                ordinal = message["ordinal"]
                if row is not None and json.loads(row["metadata_json"] or "{}").get("runtime_contract") == 1 and "author" in source and "role" not in source:
                    # RuntimeStore writes one canonical user input and final
                    # answer, independently of provider history/tool slots.
                    candidates = [i for i,m in enumerate(raw_messages) if isinstance(m,dict)
                        and m.get("role")==message["role"] and not m.get("from_history") and not m.get("tool_calls")]
                    if message["role"] not in {"user","assistant"} or not candidates:
                        continue
                    ordinal = candidates[0] if message["role"]=="user" else candidates[-1]
                if not 0 <= ordinal < len(raw_messages) or not isinstance(raw_messages[ordinal],dict):
                    continue
                raw = raw_messages[ordinal]
                if raw.get("role") != message["role"] or (source.get("id") and raw.get("id") and source["id"] != raw["id"]):
                    continue
                verified.append(message)
                targets[message["id"]] = ordinal
            normalized = verified
            # The durable identity of each finished visible prompt and answer,
            # exactly the rows ``fork_text`` accepts as a boundary, so a client
            # can branch a conversation at the message it shows.
            forkable = {(run_id, targets[m["id"]], m["role"]): m["id"] for m in normalized
                        if m["role"] in {"user", "assistant"} and m["status"] != "streaming"
                        and json.loads(m["raw_envelope_json"]).get("from_history") is not True}
            identifiers = [m["id"] for m in normalized]
            # Deduplicated files can carry receipts from more than this session.
            guard = SessionProjectionGuard(lambda sid: self.authorize(context, sid, connection=conn))
            refs = await attachment_refs_for_messages_on_connection(conn, identifiers, projection=guard)
            ordered = await canonical_parts_for_messages_on_connection(conn, identifiers, access=None, projection=guard)
            await guard.recheck()
            for message in normalized:
                parts = ordered.get(message["id"])
                if parts is None and message["id"] not in refs:
                    continue
                public = {"attachments": [ref for ref in refs.get(message["id"], [])
                                          if policy.permits(ref.get("type", "file"))]}
                if parts is not None and message["role"] in {"user", "assistant"}:
                    parts = list(for_reader(parts, policy))
                    public = {"text": display_text(parts),
                              "parts": parts,
                              "attachments": [p["attachment"] for p in parts if p["kind"] == "attachment"]}
                messages[(run_id, targets[message["id"]], message["role"])] = public
            # AgentExecutor's terminal parts live in the existing exact-run
            # journal. Revalidate every CAS reference against current session
            # links; a revoked/deleted artifact never returns through history.
            terminal = await (await conn.execute(
                "SELECT metadata_json FROM domain_events WHERE tenant_id=? AND session_id=? AND run_id=? "
                "AND event_type='run.stream' AND json_extract(metadata_json,'$.kind')='done' "
                "ORDER BY sequence DESC LIMIT 1",(context.tenant_id,session_id,run_id))).fetchone()
            if terminal is not None:
                frame = await self._public_output_frame(
                    context, session_id, json.loads(terminal[0]), response_policy=policy,
                    run_status=row["status"] if row is not None else None,
                    journal_messages=raw_messages if run.get("_journal_streamed") else None)
                if isinstance(frame.get("parts"),list):
                    final = next((i for i in range(len(raw_messages)-1,-1,-1)
                        if isinstance(raw_messages[i],dict) and raw_messages[i].get("role")=="assistant"
                        and not raw_messages[i].get("from_history") and not raw_messages[i].get("tool_calls")),None)
                    if final is not None:
                        public = {key:frame[key] for key in ("text", "parts", "attachments", RESULT_ATTRIBUTIONS_FIELD)
                                  if key in frame}
                        messages[(run_id,final,"assistant")] = public
            for key, message_id in forkable.items():
                messages[key] = {**messages.get(key, {}), "message_id": message_id}

        return inputs, messages

    async def _transcript_runs(self, context, session_id, limit):
        """Union the provider mirror with exact admitted turns, without replay."""
        from .result_attribution import RESULT_ATTRIBUTION_EVENT
        from .session_transcript import runtime_journal_run, overlay_tool_presentation
        legacy = await self.db.list_session_runs(session_id, limit=limit)
        conn = await self.db._ensure_connected()
        rows = await (await conn.execute(
            "SELECT * FROM session_runs WHERE tenant_id=? AND session_id=? AND agent_id=? "
            "AND json_extract(metadata_json,'$.runtime_contract')=1 "
            "AND json_extract(metadata_json,'$.execution_context.authority.authority')=? "
            "ORDER BY ordinal DESC LIMIT ?",
            (context.tenant_id, session_id, context.agent_id, context.authority.authority, limit))).fetchall()
        withheld = await self._withheld_replies(conn, context, session_id, rows)
        if withheld:
            from .memory.operational.privacy_snapshots import untracked_recovery
            legacy = [r for r in legacy if not untracked_recovery(r)]
        represented = {str(run.get('run_id') or '') for run in legacy}
        additions = []
        aliases = {}
        for row in rows:
            source = json.loads(row['raw_envelope_json'] or '{}')
            attested = next((rid for rid in represented
                if row['id'] == f'run:{session_id}:{rid}' and
                (source.get('run_id') == rid or source.get('id') == rid)), None)
            if row["id"] in withheld or not row["input_json"]:
                legacy = [r for r in legacy if r.get("run_id") not in {row["id"], attested}]
                if row["input_json"]:
                    text = json.loads(row["input_json"])
                    if isinstance(text, str):
                        additions.append({"run_id": row["id"], "status": row["status"],
                                          "created_at": row["created_at_ms"] / 1000, "tools": [],
                                          "messages": [{"role": "user", "content": text}]})
                continue
            if attested is not None:
                aliases[attested] = row['ordinal']
            if row['id'] in represented or attested is not None:
                matched = row['id'] if row['id'] in represented else attested
                bindings = await (await conn.execute(
                    "SELECT raw_envelope_json FROM tool_invocations WHERE tenant_id=? AND session_id=? AND session_run_id=? AND visibility<>'quarantined' ORDER BY ordinal LIMIT 4096",
                    (context.tenant_id, session_id, row['id']))).fetchall()
                envelopes = [json.loads(item['raw_envelope_json'] or '{}') for item in bindings]
                legacy = [overlay_tool_presentation(run, envelopes) if str(run.get('run_id') or '') == matched else run for run in legacy]
                continue
            messages = await (await conn.execute(
                "SELECT role,text FROM session_messages WHERE tenant_id=? AND session_id=? AND run_id=? AND role='assistant' AND visibility='user_visible' ORDER BY ordinal",
                (context.tenant_id, session_id, row['id']))).fetchall()
            events = await conn.execute(
                "SELECT event_type,metadata_json FROM domain_events WHERE tenant_id=? AND session_id=? AND run_id=? "
                "AND (event_type IN ('run.status','tool.invoking','tool.completed',?) OR "
                "(event_type='run.stream' AND json_extract(metadata_json,'$.kind') IN ('delta','done'))) ORDER BY sequence",
                (context.tenant_id, session_id, row['id'], RESULT_ATTRIBUTION_EVENT))
            try:
                additions.append(await runtime_journal_run(row, events, messages))
            finally:
                await events.close()
        # Preserve provider ordering for equal timestamps. New canonical turns
        # use the admission timestamp; one run occupies one limit slot.
        deliveries = await (await conn.execute(
            "SELECT id,text,created_at_ms,raw_envelope_json FROM session_messages "
            "WHERE tenant_id=? AND session_id=? AND run_id IS NULL AND visibility='user_visible' "
            "AND json_extract(raw_envelope_json,'$.delivery') IS NOT NULL ORDER BY sequence DESC LIMIT ?",
            (context.tenant_id, session_id, limit))).fetchall()
        delivered_runs = [{'run_id': row['id'], 'status': 'success', 'created_at': row['created_at_ms'] / 1000,
                           'messages': [{'role': 'assistant', 'content': row['text']}], 'tools': [],
                           'delivery': json.loads(row['raw_envelope_json'])['delivery']}
                          for row in deliveries]
        from .memory.history_view import Admission, conversation_view, legacy_recovery

        admissions = {}
        for row in rows:
            text = json.loads(row["input_json"]) if row["input_json"] else None
            if isinstance(text, str):
                admissions[row["id"]] = Admission(row["ordinal"], text, row["status"])
        for rid in aliases:
            canonical = admissions.get(f"run:{session_id}:{rid}")
            if canonical:
                admissions[rid] = admissions.pop(f"run:{session_id}:{rid}")
        sources = {r["run_id"]: r["messages"] for r in legacy if legacy_recovery(r) and r.get("messages")}
        ordered = conversation_view([*reversed(legacy), *additions], admissions) + delivered_runs
        for run in ordered:
            if legacy_recovery(run) and run.get("run_id") in sources:
                # A mixed recovery can split into multiple turns. Retain the
                # physical ordinals used to resolve fork IDs and attachments.
                kept = {id(m) for m in run["messages"]}
                run["messages"] = [m if id(m) in kept else None for m in sources[run["run_id"]]]
        ordinals = {row['id']:row['ordinal'] for row in rows}
        ordinals.update(aliases)
        ordered.sort(key=lambda run: (float(run.get('created_at') or 0), ordinals.get(str(run.get('run_id') or ''), -1)))
        return list(reversed(ordered[-limit:]))

    async def participants(self, context, session_id):
        """Saved human authors across the session, independent of transcript pages.

        Authorship is descriptive, never a grant or a membership assertion.
        Only visible messages in the exact authorized tenant/session contribute.
        """
        session = await self.authorize(context, session_id)
        if session is None:
            raise LookupError("Session unavailable")
        conn = await self.db._ensure_connected()
        rows = await (await conn.execute(
            "SELECT author_principal_id,author_handle_snapshot,author_display,"
            "min(created_at_ms) AS first_seen,max(created_at_ms) AS last_seen "
            "FROM session_messages WHERE tenant_id=? AND session_id=? "
            "AND visibility='user_visible' AND author_kind='user' AND role='user' "
            "GROUP BY author_principal_id,author_handle_snapshot,author_display "
            "ORDER BY first_seen LIMIT 1025", (session["tenant_id"], session_id))).fetchall()
        people = {}
        for row in rows[:1024]:
            principal = row["author_principal_id"] or row["author_handle_snapshot"]
            if not principal:
                continue
            handle = row["author_handle_snapshot"]
            if not handle:
                try:
                    identity = json.loads(principal)
                    handle = identity["subject_id"] if isinstance(identity, dict) else identity[2]
                except (ValueError, KeyError, IndexError, TypeError):
                    handle = str(principal).removeprefix("user:")
            people[principal] = {"id": principal, "handle": str(handle)[:256],
                "display": str(row["author_display"] or handle)[:256]}
        await self.authorize(context, session_id)
        return {"participants": list(people.values()), "truncated": len(rows) > 1024}


    async def transcript(self,context,session_id,*,limit=20):
        await self.authorize(context,session_id)
        runs=await self._transcript_runs(context,session_id,max(1,min(int(limit),100)))
        conn=await self.db._ensure_connected()
        children=await (await conn.execute("SELECT id FROM sessions_v2 WHERE parent_session_id=? AND deleted_at_ms IS NULL",(session_id,))).fetchall()
        child_by_run={};allowed_children=set()
        legacy_children=await self.db.list_child_sessions(session_id)
        for child in children:
            try:await self.authorize(context,child["id"])
            except PermissionError:continue
            allowed_children.add(child["id"])
            # The legacy row supplies display linkage only after the canonical
            # parent and current child authorization have both been verified.
            for row in legacy_children:
                if row["session_id"]==child["id"] and row.get("child_run_id"):child_by_run[row["child_run_id"]]=child["id"]
        from .session_transcript import expand_run_messages
        originals, canonical = await self._public_transcript_sources(context, session_id, runs)
        messages=[];counter=[0]
        expanded_runs=[]
        for run in reversed(runs):expanded_runs.append((run,expand_run_messages(run,timestamp=int(run.get("created_at",0) or 0),msg_counter=counter,parent_session_id=session_id,child_by_run_id=child_by_run,authorized_child_sessions=frozenset(allowed_children),canonical_inputs=originals,canonical_messages=canonical)))
        await self._link_tool_invocations(conn,context,session_id,expanded_runs)
        for _run,expanded in expanded_runs:messages.extend(expanded)
        await self.authorize(context,session_id)
        return {"session_id":session_id,"messages":messages}

    async def _link_tool_invocations(self, conn, context, session_id, expanded_runs):
        """Link the page's tool messages to their saved invocations, exactly.

        One lookup per page, in chunks of at most 100 exact (run, call) pairs,
        within the same boundary
        ``read_tool_invocation`` applies: this tenant, agent and session, a
        session-rooted invocation of the message's own run, neither the
        invocation nor its session quarantined. A message is linked only when
        exactly one invocation matches its run and provider call id; it then
        gains ``tool_invocation_id`` and a ``tool_summary`` (id, name,
        status), so a host may defer its body with
        ``defer_tool_message_content`` and read it back with
        ``read_tool_invocation``. Deferral is a presentation choice, not an
        access boundary. Historical messages without a saved invocation, and a
        database without saved invocations, are left unchanged; any other
        database error propagates.
        """
        wanted = {}
        for run, expanded in expanded_runs:
            run_id = str(run.get("run_id") or "")
            for message in expanded:
                info = message.get("toolInfo") if message.get("role") == "tool" else None
                call = info.get("tool_call_id") if isinstance(info, dict) else None
                if run_id and isinstance(call, str) and call:
                    wanted.setdefault((run_id, call), []).append(message)
        if not wanted:
            return
        if await (await conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='tool_invocations'")).fetchone() is None:
            return
        found = {}
        pairs = list(wanted)
        prefix = f"run:{session_id}:"
        for start in range(0, len(pairs), 100):
            chunk = pairs[start:start + 100]
            # Each pair matches exactly: its own run (either stored form of the
            # run id) and its own provider call id, never a cross product.
            clauses = " OR ".join(["(t.session_run_id IN (?,?) AND t.tool_call_id=?)"] * len(chunk))
            values = [value for run_id, call in chunk for value in (run_id, prefix + run_id, call)]
            rows = await (await conn.execute(
                "SELECT t.id,t.session_run_id,t.tool_call_id,t.status FROM tool_invocations t "
                "JOIN session_runs r ON r.id=t.session_run_id "
                "LEFT JOIN sessions_v2 s ON s.id=r.session_id "
                "WHERE t.tenant_id=? AND t.session_id=? AND r.tenant_id=? AND r.session_id=? AND r.agent_id=? "
                "AND t.root_kind='session' AND t.root_id=? AND t.visibility<>'quarantined' "
                "AND COALESCE(s.visibility,'')<>'quarantined' "
                f"AND ({clauses})",
                (context.tenant_id, session_id, context.tenant_id, session_id, context.agent_id, session_id,
                 *values))).fetchall()
            for row in rows:
                run_key = str(row["session_run_id"])
                run_id = run_key[len(prefix):] if run_key.startswith(prefix) else run_key
                key = (run_id, str(row["tool_call_id"]))
                if key in wanted:
                    found.setdefault(key, {})[str(row["id"])] = row  # deduplicated by stable id
        for key, messages in wanted.items():
            rows = list(found.get(key, {}).values())
            if len(rows) != 1 or len(messages) != 1:
                continue  # none, or ambiguous: left unlinked
            message, row = messages[0], rows[0]
            message["tool_invocation_id"] = str(row["id"])
            message["tool_summary"] = {"id": str(row["id"]), "name": message["toolInfo"].get("tool_name"), "status": row["status"]}

    async def fork_text(self, context, session_id: str, message_id: str) -> dict:
        """Seed a new private session from the visible text through an exact message.

        No tool is replayed. Private provider envelopes, capabilities, shares,
        summaries and attachment grants are never inherited.
        """
        import re
        from time import time
        from uuid import uuid4

        from .memory.message_parts import canonical_parts_for_messages_on_connection
        from .memory.operational.privacy_snapshots import guard_unscoped_history_transaction
        from .memory.operational.repository import project_legacy_session_async
        from .configuration import sqlite_busy_timeout_ms
        from .stream.content_parts import parse_response_content

        if (context.session_id != session_id or context.authority.kind != "user"
                or context.author != context.initiator or context.initiator != context.authority
                or context.deferred or context.delegation_id or context.parent_run_id):
            raise PermissionError("A fork requires a direct user context")

        resource = ResourceRef("session", context.tenant_id, session_id)
        await require_authorized(self.authorizer, context, "session.fork", resource)
        await self.db._ensure_connected()
        async with self.db._isolated_write(lock_wait_ms=sqlite_busy_timeout_ms()) as conn:
            # Take the storage snapshot first; recheck authority before publishing
            # under the same writer lock so ACL/source changes cannot race the copy.
            await require_authorized(self.authorizer, context, "session.fork", resource)
            from .memory.legacy_document_history import protected_projection_sessions
            from .memory.operational.privacy_snapshots import managed_history
            if await protected_projection_sessions(conn, {session_id}) or await conn._execute(
                    managed_history, conn._conn, session_id):
                raise PermissionError("A text-only fork cannot preserve protected source receipts")
            source = await (await conn.execute(
                "SELECT title,visibility,agent_id FROM sessions_v2 WHERE id=? AND tenant_id=? AND deleted_at_ms IS NULL",
                (session_id, context.tenant_id))).fetchone()
            if source is None or source["agent_id"] not in (None, context.agent_id):
                raise LookupError("Session unavailable")
            require_session_not_quarantined(source)
            boundary = await (await conn.execute(
                "SELECT sequence FROM session_messages WHERE id=? AND tenant_id=? AND session_id=? "
                "AND visibility='user_visible' AND status<>'streaming' AND role IN ('user','assistant') "
                "AND json_extract(raw_envelope_json,'$.from_history') IS NOT 1",
                (message_id, context.tenant_id, session_id))).fetchone()
            if boundary is None:
                raise LookupError("Message unavailable")
            # Pre-fix recovery runs were prepended. Only those sessions
            # require a bounded look ahead to disambiguate their echoes.
            old = await (await conn.execute(
                "SELECT 1 FROM session_runs WHERE session_id=? AND tenant_id=? "
                "AND json_extract(metadata_json,'$.continuity_recovery')=1 "
                "AND json_type(metadata_json,'$.journal_event_seqs') IS NULL LIMIT 1",
                (session_id, context.tenant_id))).fetchone()
            rows = await (await conn.execute(
                "SELECT m.id,m.run_id,m.role,m.text,m.author_kind,m.author_handle_snapshot,m.author_display,"
                "m.created_at_ms,coalesce(r.created_at_ms,m.created_at_ms) AS run_time,"
                "json_extract(r.metadata_json,'$.continuity_recovery')=1 AND "
                "json_type(r.metadata_json,'$.journal_event_seqs') IS NULL AS legacy_recovery,"
                "json_type(m.raw_envelope_json,'$.role') IS NULL AS canonical_input "
                "FROM session_messages m LEFT JOIN session_runs r "
                "ON r.id=m.run_id AND r.session_id=m.session_id AND r.tenant_id=m.tenant_id "
                "WHERE m.tenant_id=? AND m.session_id=? AND (? OR m.sequence<=?) "
                "AND m.visibility='user_visible' AND m.status<>'streaming' AND m.role IN ('user','assistant') "
                "AND json_extract(m.raw_envelope_json,'$.from_history') IS NOT 1 "
                "ORDER BY m.sequence,m.id LIMIT 5001",
                (context.tenant_id, session_id, old is not None, boundary["sequence"]))).fetchall()
            if len(rows) > 5000 or sum(len(row["text"] or "") for row in rows) > 4_000_000:
                raise ValueError("Conversation prefix is too large to fork")
            from .memory.history_view import fork_prefix
            prefix = fork_prefix(rows, message_id)
            await conn._execute(guard_unscoped_history_transaction, conn._conn, session_id, {
                "runs": [{"run_id": rid} for rid in {row["run_id"] for row in prefix} if rid],
            })
            parts = await canonical_parts_for_messages_on_connection(conn, [row["id"] for row in prefix], access=None)
            new_id = uuid4().hex
            title = "Fork of " + (source["title"] or "conversation")[:185]
            runs = []
            last = None
            for row in prefix:
                if row["id"] in parts:
                    from .responses import display_text
                    text = display_text(parts[row["id"]])
                elif row["role"] == "user" and row["canonical_input"]:
                    text = row["text"] or ""
                else:
                    raw = row["text"] or ""
                    if row["role"] == "user":
                        # A legacy provider buffer may only have the augmented
                        # input. Its attachment payload is not authored text.
                        raw = re.sub(r"<attachment_reference>.*?(?:</attachment_reference>|\Z)", "", raw, flags=re.S)
                    text = parse_response_content(raw, allow_inline_ui=False).text
                if not text:
                    continue
                if not runs or row["run_id"] != last:
                    runs.append({"run_id": uuid4().hex, "session_id": new_id, "agent_id": context.agent_id,
                                 "created_at": row["created_at_ms"] // 1000, "status": "COMPLETED", "messages": []})
                    last = row["run_id"]
                author = {"kind": row["author_kind"], "handle": row["author_handle_snapshot"],
                          "display": row["author_display"]}
                runs[-1]["messages"].append({"id": uuid4().hex, "role": row["role"], "content": text,
                    "created_at": row["created_at_ms"] // 1000, "author": author})
            if not runs:
                raise ValueError("No text to fork through this message")

            now = int(time())
            metadata = {"client_id": context.authority.subject_id, "title": title, "origin": "chat"}
            # Seed the same provider history a regular continuation loads and
            # build the normalized transcript before exposing either copy.
            await conn.execute(
                "INSERT INTO sessions(session_id,session_type,agent_id,metadata,runs,created_at,updated_at) "
                "VALUES (?,'agent',?,?,?,?,?)",
                (new_id, context.agent_id, json.dumps(metadata), json.dumps(runs), now, now))
            await project_legacy_session_async(conn, new_id)
            created = await (await conn.execute(
                "SELECT tenant_id,visibility,owner_principal_id,completeness FROM sessions_v2 WHERE id=?", (new_id,)
            )).fetchone()
            if (created is None or created["tenant_id"] != context.tenant_id or created["visibility"] != "private"
                    or created["owner_principal_id"] != "user:" + context.authority.subject_id
                    or created["completeness"] != "complete"):
                raise PermissionError("Fork could not preserve the source tenant and private ownership")
            await require_authorized(self.authorizer, context, "session.fork", resource)
        return {"session_id": new_id, "title": title}

    async def events(self,context,session_id,*,after=0,limit=500):
        await self.authorize(context,session_id)
        if int(after)<0:raise ValueError("Invalid event cursor")
        rows=await self.db.list_session_events(session_id,after_seq=int(after),limit=max(1,min(int(limit),2000)))
        rows = [{**row, "data": mask_assistant_frame(row["data"])}
                if row["type"] == "assistant/message" and isinstance(row.get("data"), dict) else row for row in rows]
        known=self.db.JOURNAL_KNOWN_TYPES;ignorable=self.db.JOURNAL_IGNORABLE_TYPES
        unknown=sorted({e["type"] for e in rows if e["type"] not in known and e["type"] not in ignorable})
        tools={}
        for event in rows:
            if event["type"]!="tool/status":continue
            try:info=json.loads((event.get("data") or {}).get("text") or "{}")
            except (TypeError,ValueError):continue
            if isinstance(info,dict) and info.get("tool_name"):tools[info["tool_name"]]=tools.get(info["tool_name"],0)+(-1 if "result" in info else 1)
        await self.authorize(context,session_id)
        return {"session_id":session_id,"events":rows,"last_seq":rows[-1]["seq"] if rows else int(after),"diagnostics":{"unknown_types":unknown,"reconstructable":not unknown,"unpaired_tool_calls":sorted(n for n,c in tools.items() if c>0)}}

    async def context_report(self,context,session_id):
        await self.authorize(context,session_id)
        if self.agent is None:raise LookupError("Agent unavailable")
        from .core.context_report import build_context_report_async
        report=await build_context_report_async(self.agent,session_id)
        await self.authorize(context,session_id)
        return report or {"session_id":session_id,"sections":[],"context_window":0}

    async def ancestries(self,tenant_id,session_ids):
        """Trusted host attestation endpoint; callers must authenticate workload."""
        if len(session_ids)>64 or len(set(session_ids))!=len(session_ids):raise ValueError("Invalid ancestry batch")
        conn=await self.db._ensure_connected();result={}
        async def row(sid):
            value=await (await conn.execute("SELECT id,tenant_id,parent_session_id,root_session_id FROM sessions_v2 WHERE id=? AND visibility<>'quarantined' AND deleted_at_ms IS NULL",(sid,))).fetchone()
            return value if value is not None and value["tenant_id"] == tenant_id else None
        for sid in session_ids:
            current=await row(sid)
            if current is None or not current["parent_session_id"]:continue
            chain=[];seen={sid};roots={current['root_session_id']} - {None, ''}
            for _ in range(16):
                parent=current["parent_session_id"]
                if not parent or parent in seen:break
                current=await row(parent)
                if current is None:break
                chain.append(parent);seen.add(parent)
                roots.update({current['root_session_id']} - {None, ''})
                if not current["parent_session_id"]:
                    if not roots or roots == {parent}:result[sid]=chain
                    break
        return {"ancestries":result}
