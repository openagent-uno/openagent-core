"""Durable run authority on OpenAgent's existing operational SQLite tables.

No second run ledger is created. Acceptance, messages, status and replay use
sessions_v2/session_runs/session_messages/domain_events from storage v2.
"""
from __future__ import annotations
from contextlib import contextmanager
from dataclasses import asdict
from importlib.resources import files
from pathlib import Path
from typing import Any, Mapping
import json
import os
import sqlite3
import time
import uuid
import hashlib
import asyncio
import functools
import base64
from openagent_core.result_attribution import stored_final_answer
from openagent_core.persistence import run_sync
from openagent_core.content_privacy import PrivacyConflict,PrivacyFence
from openagent_core.configuration import sqlite_busy_timeout_ms, sqlite_busy_timeout_s
from openagent_core.memory.operational.repository import advance_session_history, repair_session_activity
from openagent_core.memory.operational.search_repair import initialize_runtime_search_repair

from .search import enqueue_source
from . import dream_activity, legacy_continuation, operation_resumes
from .ancestry import ensure_delegated_ancestry
from .tool_invocation import read_tool_invocation as _read_saved_tool_invocation, read_tool_invocation_binding as _read_tool_binding

from openagent_core.contracts import (AcceptedRunRequest, PrincipalRef, ExecutionContext, IdempotencyConflict, RunEvent,
    RunRecord, RunRequest, SessionRef, TERMINAL_STATUSES, canonical_json)


# The output of a run withdrawn before it started: nothing ran.
WITHDRAWN_BEFORE_START = {'reason': 'withdrawn_before_start', 'effects': 'none', 'retry_allowed': True}


def _serialized(method):
    @functools.wraps(method)
    async def invoke(self, *args, **kwargs):
        async with self._operation_lock:
            return await run_sync(method, self, *args, **kwargs)
    return invoke



class SqliteRuntimeStore:
    def __init__(self, path: str | Path) -> None:
        self.path = Path(path).absolute()
        self._db: sqlite3.Connection | None = None
        self._lock_fd: int | None = None
        self._operation_lock = asyncio.Lock()
        self._content_privacy_publication = None

    @property
    def connection(self) -> sqlite3.Connection:
        if self._db is None:
            raise RuntimeError("Store has not been started")
        return self._db

    def _start(self) -> None:
        if self._db is not None:
            return
        self.path.parent.mkdir(parents=True, exist_ok=True)
        fd = os.open(str(self.path) + '.runtime.lock', os.O_CREAT | os.O_RDWR, 0o600)
        try:
            if os.name == 'nt':
                import msvcrt
                if os.fstat(fd).st_size == 0:
                    os.write(fd, b'0')
                os.lseek(fd, 0, os.SEEK_SET)
                msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)
            else:
                import fcntl
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            os.close(fd)
            raise RuntimeError("Another runtime owns this database") from None
        self._lock_fd = fd
        existed = self.path.exists() and self.path.stat().st_size > 0
        try:
            self._db = sqlite3.connect(
                str(self.path), isolation_level=None,
                timeout=sqlite_busy_timeout_s(), check_same_thread=False,
            )
            self._db.row_factory = sqlite3.Row
            self._db.execute(f'PRAGMA busy_timeout={sqlite_busy_timeout_ms()}')
            self._db.execute('PRAGMA foreign_keys=ON')
            if existed:
                present = {r[0] for r in self._db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
                if not {'sessions_v2','session_runs','session_messages','domain_events'} <= present:
                    raise RuntimeError("Legacy database requires verified operational migration before starting v1")
            else:
                schema = files('openagent_core.memory.operational.sql').joinpath('operational_storage_v2.sql').read_text()
                self._db.executescript(schema)
                # Fresh embedding stores have no legacy sessions to backfill.
                # Use the final v2 indexes; the immutable legacy migration is
                # still run in full by MemoryDB when that adapter is selected.
                self._db.executescript('''
                    DROP INDEX IF EXISTS uq_tool_invocations_call_context;
                    CREATE UNIQUE INDEX IF NOT EXISTS uq_tool_invocations_session_run_call_context
                      ON tool_invocations(session_run_id, tool_call_id)
                      WHERE root_kind = 'session' AND session_run_id IS NOT NULL AND tool_call_id IS NOT NULL;
                    CREATE UNIQUE INDEX IF NOT EXISTS uq_tool_invocations_session_root_call_context
                      ON tool_invocations(root_kind, root_id, tool_call_id)
                      WHERE root_kind = 'session' AND session_run_id IS NULL AND tool_call_id IS NOT NULL;
                    CREATE UNIQUE INDEX IF NOT EXISTS uq_tool_invocations_non_session_call_context
                      ON tool_invocations(root_kind, root_id, tool_call_id)
                      WHERE root_kind <> 'session' AND tool_call_id IS NOT NULL;
                    CREATE INDEX IF NOT EXISTS idx_session_messages_run_tool_call
                      ON session_messages(session_id,run_id,tool_call_id)
                      WHERE run_id IS NOT NULL AND tool_call_id IS NOT NULL;
                ''')
            self._db.execute('PRAGMA journal_mode=WAL')
            self._db.execute('PRAGMA synchronous=FULL')
            self._db.execute('''CREATE TABLE IF NOT EXISTS durable_operations (
                origin_run_id TEXT PRIMARY KEY REFERENCES session_runs(id) ON DELETE CASCADE,
                current_run_id TEXT NOT NULL REFERENCES session_runs(id) ON DELETE CASCADE,
                segment INTEGER NOT NULL, state TEXT NOT NULL)''')
            self._db.execute('''CREATE TABLE IF NOT EXISTS durable_operation_handoffs (
                source_run_id TEXT PRIMARY KEY REFERENCES session_runs(id) ON DELETE CASCADE,
                origin_run_id TEXT NOT NULL REFERENCES session_runs(id) ON DELETE CASCADE)''')
            operation_resumes.initialize(self._db)
            with self._transaction() as db:
                db.execute("""CREATE UNIQUE INDEX IF NOT EXISTS idx_dream_evidence_receipt
                    ON domain_events(run_id) WHERE event_type='run.dream.evidence'""")
                db.execute('CREATE INDEX IF NOT EXISTS idx_runtime_event_sequence ON domain_events(run_id, sequence)')
                db.execute("""CREATE INDEX IF NOT EXISTS idx_runtime_done_frame ON domain_events(run_id, sequence)
                    WHERE event_type='run.stream' AND (json_extract(metadata_json,'$.kind')='done'
                    OR json_extract(metadata_json,'$.privacy_redacted')=1)""")
                db.execute("""CREATE INDEX IF NOT EXISTS idx_runtime_operation_origin ON session_runs(
                    json_extract(metadata_json,'$.operation_continuation.origin_run_id'))
                    WHERE json_extract(metadata_json,'$.operation_continuation.origin_run_id') IS NOT NULL""")
                db.execute("""CREATE INDEX IF NOT EXISTS idx_runtime_unfinished_runs ON session_runs(id)
                    WHERE finished_at_ms IS NULL AND json_extract(metadata_json,'$.runtime_contract')=1""")
                db.execute("""CREATE INDEX IF NOT EXISTS idx_runtime_attachment_inputs ON session_runs(session_id,ordinal)
                    WHERE json_type(metadata_json,'$.attachments[0]')='object'""")
                db.execute("""CREATE INDEX IF NOT EXISTS idx_runtime_unfinished_tools ON tool_invocations(session_run_id,tool_call_id)
                    WHERE finished_at_ms IS NULL AND session_run_id IS NOT NULL""")
                db.execute("""CREATE TABLE IF NOT EXISTS oa_document_run_sources(
                    run_id TEXT NOT NULL REFERENCES session_runs(id) ON DELETE CASCADE,
                    session_id TEXT NOT NULL, source_id TEXT NOT NULL,
                    PRIMARY KEY(run_id,source_id))""")
                db.execute("""CREATE INDEX IF NOT EXISTS oa_document_session_sources
                    ON oa_document_run_sources(session_id,source_id)""")
                db.execute("""CREATE TRIGGER IF NOT EXISTS oa_document_session_search_invalidate
                    BEFORE INSERT ON oa_document_run_sources
                    WHEN NOT EXISTS(SELECT 1 FROM oa_document_run_sources WHERE session_id=NEW.session_id)
                    BEGIN
                      UPDATE sessions_v2 SET source_version=source_version+1 WHERE id=NEW.session_id;
                      INSERT INTO search_outbox
                        (tenant_id,source_kind,source_id,operation,source_version,acl_version,committed_at_ms)
                      SELECT tenant_id,'session',id,'upsert',source_version,acl_version,
                             CAST((julianday('now')-2440587.5)*86400000 AS INTEGER)
                      FROM sessions_v2 WHERE id=NEW.session_id;
                    END""")
                legacy_continuation.initialize(db)
                ensure_delegated_ancestry(db)
                repair_session_activity(db)
                initialize_runtime_search_repair(db)
        except BaseException:
            self._close()
            raise

    def _close(self) -> None:
        if self._db is not None:
            self._db.close()
            self._db = None
        if self._lock_fd is not None:
            os.close(self._lock_fd)
            self._lock_fd = None

    @contextmanager
    def _transaction(self):
        db = self.connection
        db.execute('BEGIN IMMEDIATE')
        try:
            yield db
            db.execute('COMMIT')
        except BaseException:
            db.execute('ROLLBACK')
            raise

    @staticmethod
    def _record(row) -> RunRecord:
        metadata = json.loads(row['metadata_json'])
        values=(row['id'],row['session_id'],row['tenant_id'],row['status'],
                         metadata.get('request_digest',''), json.loads(row['output_json']) if row['output_json'] else None,
                         metadata.get('cancel_requested',False),row['delegated_parent_run_id'])
        continuation=metadata.get('operation_continuation')
        if continuation:
            from openagent_core.durable_operations import DurableRunRecord
            return DurableRunRecord(*values,continuation['origin_run_id'],row['id'],continuation['segment'])
        return RunRecord(*values)

    def _require_run_not_quarantined(self, run_id: str) -> None:
        from openagent_core.workspace_administration import require_session_not_quarantined
        row = self.connection.execute('SELECT s.visibility FROM session_runs r JOIN sessions_v2 s ON s.id=r.session_id WHERE r.id=?', (run_id,)).fetchone()
        require_session_not_quarantined(row)

    def _get(self, run_id: str) -> RunRecord | None:
        self._require_run_not_quarantined(run_id)
        row = self.connection.execute('SELECT * FROM session_runs WHERE id=?',(run_id,)).fetchone()
        if row:
            return self._record(row)
        reservation = self.connection.execute("SELECT tenant_id,session_id FROM domain_events WHERE run_id=? AND event_type='run.cancel_reserved' ORDER BY sequence LIMIT 1",(run_id,)).fetchone()
        return RunRecord(run_id,reservation['session_id'],reservation['tenant_id'],'cancelled','',cancel_requested=True) if reservation else None

    def _event(self, db, run_id: str, kind: str, payload: Mapping[str, Any]) -> RunEvent:
        row = db.execute('SELECT tenant_id,session_id,metadata_json FROM session_runs WHERE id=?',(run_id,)).fetchone()
        if row is None:
            raise LookupError(run_id)
        actor = json.loads(row['metadata_json']).get('execution_context',{}).get('author',{})
        cursor = db.execute('''INSERT INTO domain_events(event_id,tenant_id,actor_principal_type,
            actor_principal_id,resource_type,resource_id,session_id,run_id,event_type,occurred_at_ms,schema_version,metadata_json)
            VALUES(?,?,?,?,?,?,?,?,?,?,?,?)''', (str(uuid.uuid4()),row['tenant_id'],actor.get('kind'),
            canonical_json(actor),'run',run_id,row['session_id'],run_id,kind,int(time.time()*1000),1,canonical_json(dict(payload)))).lastrowid
        if self._content_privacy_publication is not None and (
                kind == 'run.status' or (kind == 'run.stream' and payload.get('kind') in {'delta','done'})
                or (kind.startswith('run.') and payload.get('output') is not None)):
            event_id=db.execute('SELECT event_id FROM domain_events WHERE sequence=?',(cursor,)).fetchone()[0]
            self._content_privacy_publication.generated(db,'event',event_id,run_id)
        return RunEvent(cursor,run_id,kind,dict(payload))

    def _accept(self, request: RunRequest, context: ExecutionContext) -> tuple[RunRecord,bool]:
        digest=request.fingerprint(context)
        with self._transaction() as db:
            from openagent_core.workspace_administration import require_session_not_quarantined
            require_session_not_quarantined(db.execute('SELECT visibility FROM sessions_v2 WHERE id=?', (request.session_id,)).fetchone())
            historical = legacy_continuation.admit(db,context)
            rows=db.execute('SELECT * FROM session_runs WHERE id=? OR (session_id=? AND idempotency_key=?)',
                            (request.run_id,request.session_id,request.idempotency_key)).fetchall()
            if rows:
                if len(rows)!=1 or rows[0]['id']!=request.run_id or self._record(rows[0]).request_digest!=digest:
                    raise IdempotencyConflict('Idempotency key or run ID already belongs to a different request or author')
                sess=db.execute('SELECT agent_id FROM sessions_v2 WHERE id=?',(request.session_id,)).fetchone()
                if sess and sess[0] is not None and sess[0]!=context.agent_id and not historical:
                    raise PermissionError('Session belongs to another agent')
                if sess and sess[0] is None and not historical:
                    db.execute("UPDATE sessions_v2 SET agent_id=? WHERE id=? AND agent_id IS NULL",(context.agent_id,request.session_id))
                return self._record(rows[0]),False
            reservation=db.execute("SELECT tenant_id,session_id FROM domain_events WHERE run_id=? AND event_type='run.cancel_reserved' ORDER BY sequence LIMIT 1",(request.run_id,)).fetchone()
            if reservation and (reservation['tenant_id']!=context.tenant_id or reservation['session_id']!=request.session_id):
                raise IdempotencyConflict('Cancelled reservation belongs to another context')
            now=int(time.time()*1000)
            existing=db.execute('SELECT tenant_id,parent_session_id,agent_id FROM sessions_v2 WHERE id=?',(request.session_id,)).fetchone()
            if existing and existing[0]!=context.tenant_id:
                raise PermissionError('Session belongs to another tenant')
            if existing and existing[2] is not None and existing[2]!=context.agent_id and not historical:
                raise PermissionError('Session belongs to another agent')
            if not existing:
                db.execute('''INSERT INTO sessions_v2(id,tenant_id,owner_principal_id,visibility,session_type,kind,
                    status,created_at_ms,updated_at_ms,last_activity_at_ms,agent_id,metadata_json)
                    VALUES(?,?,?,?,?,?,?,?,?,?,?,?)''',(request.session_id,context.tenant_id,context.authority.key,
                    'shared' if len(context.audience)>1 else 'private','agent','chat','active',now,now,now,context.agent_id,canonical_json({'runtime_contract':1})))
                for recipient in context.audience:
                    if recipient == context.authority:
                        continue
                    kind = recipient.kind if recipient.kind in {'user','agent','device','system','installation','role'} else 'system'
                    for permission in ('view','search'):
                        db.execute('''INSERT INTO resource_acl(tenant_id,resource_type,resource_id,principal_type,
                            principal_id,permission,acl_version,granted_by_principal_id,granted_at_ms)
                            VALUES(?,?,?,?,?,?,?,?,?)''',(context.tenant_id,'session',request.session_id,kind,
                            recipient.key,permission,1,context.authority.key,now))
            elif not historical:
                # This acceptance is the explicit transition to the public run
                # writer. Claim agent_id on first runtime acceptance (NULL →
                # context.agent_id); preserve existing non-NULL agent_id
                # (idempotent re-acceptance by the same agent, guarded above).
                db.execute("UPDATE sessions_v2 SET agent_id=COALESCE(agent_id,?),metadata_json=json_set(metadata_json,'$.runtime_contract',1) WHERE id=?",(context.agent_id,request.session_id,))
            if context.parent_run_id:
                parent=db.execute("SELECT r.session_id,s.root_session_id FROM session_runs r JOIN sessions_v2 s ON s.id=r.session_id WHERE r.id=? AND r.tenant_id=?",(context.parent_run_id,context.tenant_id)).fetchone()
                if parent is None or parent[0]==request.session_id:
                    raise ValueError("A child requires an existing parent in the same tenant")
                if existing and existing['parent_session_id'] != parent[0]:
                    raise ValueError('An existing session cannot acquire a different parent')
                if not existing:
                    db.execute("UPDATE sessions_v2 SET parent_session_id=?,root_session_id=? WHERE id=?",(parent[0],parent[1] or parent[0],request.session_id))
            ordinal=db.execute('SELECT coalesce(max(ordinal),-1)+1 FROM session_runs WHERE session_id=?',(request.session_id,)).fetchone()[0]
            metadata={'runtime_contract':1,'request_digest':digest,'execution_context':context.snapshot(),
                      'deadline_seconds':request.deadline_seconds,'cancel_requested':bool(reservation),
                      'attachments':request.attachments,'model_ref':request.model_ref,'steer_run_id':request.steer_run_id}
            continuation=getattr(request,'continuation',None)
            if continuation is not None:
                from openagent_core.durable_operations import OperationRunRequest
                if not isinstance(request,OperationRunRequest) or not context.deferred or not context.delegation_id:
                    raise PermissionError('A durable operation requires a delegated runtime request')
                if continuation.segment == 0:
                    count=db.execute("SELECT COUNT(*) FROM durable_operations WHERE state='active'").fetchone()[0]
                    if count >= 100:
                        raise ValueError('The durable operation admission limit was reached')
                    if continuation.handoff_run_id:
                        self._require_run_not_quarantined(continuation.handoff_run_id)
                        source=db.execute('SELECT * FROM session_runs WHERE id=?',(continuation.handoff_run_id,)).fetchone()
                        source_metadata=json.loads(source['metadata_json']) if source else {}
                        original_context=source_metadata.get('execution_context',{})
                        binding=context.snapshot()
                        identity_fields=('author','initiator','authority','session_id','agent_id','audience','scopes','parent_run_id')
                        if (source is None or source['status'] not in {'timed_out','interrupted'}
                                or source['session_id']!=request.session_id
                                or source_metadata.get('operation_continuation')
                                or original_context.get('deferred') or original_context.get('delegation_id')
                                or any(canonical_json(original_context.get(key))!=canonical_json(binding.get(key))
                                       for key in identity_fields)
                                or db.execute('SELECT 1 FROM durable_operation_handoffs WHERE source_run_id=?',
                                              (continuation.handoff_run_id,)).fetchone()
                                or db.execute("SELECT 1 FROM domain_events WHERE event_type='run.operation.started' AND json_extract(metadata_json,'$.resume_run_id')=? LIMIT 1",
                                              (continuation.handoff_run_id,)).fetchone()):
                            raise IdempotencyConflict('The handoff source is unavailable or already claimed')
                else:
                    previous=db.execute('SELECT * FROM session_runs WHERE id=?',(continuation.previous_run_id,)).fetchone()
                    recovering = bool(previous is not None and previous['status'] in {'failed','success'}
                                      and operation_resumes.matches(db, continuation, request.run_id))
                    if previous is None or previous['status'] not in {'timed_out','interrupted'} and not recovering:
                        raise IdempotencyConflict('The previous segment is not resumable')
                    prior=json.loads(previous['metadata_json'])
                    descriptor=prior.get('operation_continuation') or {}
                    immutable=('origin_run_id','name','version','expires_at','segment_seconds','max_segments',
                               'requested_deadline_seconds','handoff_run_id','checkpoint_origin_run_id')
                    if (any(descriptor.get(key)!=getattr(continuation,key) for key in immutable)
                            or descriptor.get('segment')!=continuation.segment-1
                            or canonical_json(prior['execution_context'])!=canonical_json(context.snapshot())
                            or previous['session_id']!=request.session_id
                            or json.loads(previous['input_json'])!=request.input
                            or prior.get('attachments',[])!=list(request.attachments)
                            or prior.get('model_ref')!=request.model_ref):
                        raise IdempotencyConflict('The continuation changed its admitted input or authority')
                metadata['operation_continuation']=asdict(continuation)
            db.execute('''INSERT INTO session_runs(id,tenant_id,session_id,ordinal,idempotency_key,runner_kind,
                agent_id,status,status_raw,input_json,metadata_json,raw_envelope_json,raw_envelope_schema,created_at_ms,delegated_parent_run_id)
                VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)''',(request.run_id,context.tenant_id,request.session_id,ordinal,
                request.idempotency_key,'agent',context.agent_id,'queued','accepted',canonical_json(request.input),
                canonical_json(metadata),'{}',1,now,context.parent_run_id))
            if continuation is not None:
                if continuation.segment == 0:
                    db.execute('INSERT INTO durable_operations VALUES(?,?,?,?)',
                               (request.run_id,request.run_id,0,'cancelled' if reservation else 'active'))
                    if continuation.handoff_run_id:
                        db.execute('INSERT INTO durable_operation_handoffs VALUES(?,?)',
                                   (continuation.handoff_run_id,request.run_id))
                else:
                    changed=db.execute('''UPDATE durable_operations SET current_run_id=?,segment=?
                        WHERE origin_run_id=? AND current_run_id=? AND segment=? AND state='active' ''',
                        (request.run_id,continuation.segment,continuation.origin_run_id,
                         continuation.previous_run_id,continuation.segment-1)).rowcount
                    if changed != 1:
                        raise IdempotencyConflict('The operation continuation was cancelled or already claimed')
                    if recovering:
                        operation_resumes.consume(db, continuation, request.run_id)
            for ancestor in (context.parent_run_id, getattr(continuation, "previous_run_id", None),
                             getattr(continuation, "handoff_run_id", None)):
                if ancestor:
                    db.execute("""INSERT INTO oa_document_run_sources(run_id,session_id,source_id)
                        SELECT ?,?,d.source_id FROM oa_document_run_sources d JOIN session_runs r ON r.id=d.run_id
                        WHERE r.tenant_id=? AND r.agent_id=? AND d.run_id=? ON CONFLICT DO NOTHING""",
                        (request.run_id,request.session_id,context.tenant_id,context.agent_id,ancestor))
            if self._content_privacy_publication is not None:
                self._content_privacy_publication.inherit(db,request.run_id,request.session_id,context.parent_run_id)
            if reservation:
                db.execute("UPDATE session_runs SET status='cancelled',status_raw='cancelled_before_accept',finished_at_ms=? WHERE id=?",(now,request.run_id))
            self._message(db,request.run_id,'user',request.input,context.author.key,context.author.kind,now)
            self._event(db,request.run_id,'run.accepted',{'status':'cancelled' if reservation else 'queued','request_digest':digest})
            row=db.execute('SELECT * FROM session_runs WHERE id=?',(request.run_id,)).fetchone()
            return self._record(row),not bool(reservation)

    def _message(self,db,run_id,role,text,principal,kind,now,*,tool_call_id=None,status='complete'):
        row=db.execute('SELECT tenant_id,session_id FROM session_runs WHERE id=?',(run_id,)).fetchone()
        seq=db.execute('SELECT coalesce(max(sequence),-1)+1 FROM session_messages WHERE session_id=?',(row['session_id'],)).fetchone()[0]
        ordinal=db.execute('SELECT coalesce(max(ordinal),-1)+1 FROM session_messages WHERE run_id=?',(run_id,)).fetchone()[0]
        # The physical legacy enum is narrower than PrincipalRef.kind; the
        # complete abstract author remains in the immutable envelope.
        author_kind=kind if kind in ('user','agent','system') else 'system'
        message_id = str(uuid.uuid4())
        db.execute('''INSERT INTO session_messages(id,tenant_id,session_id,run_id,sequence,ordinal,role,status,
            author_kind,author_principal_id,text,raw_envelope_json,raw_envelope_schema,created_at_ms,updated_at_ms,completed_at_ms,tool_call_id)
            VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)''',(message_id,row['tenant_id'],row['session_id'],run_id,
            seq,ordinal,role,status,author_kind,principal,text if isinstance(text,str) else canonical_json(text),
            canonical_json({'author':json.loads(principal)}),1,now,now,now if status=='complete' else None,tool_call_id))
        db.execute('UPDATE sessions_v2 SET source_version=source_version+1,updated_at_ms=?,last_activity_at_ms=? WHERE id=?', (now,now,row['session_id']))
        advance_session_history(db, row['session_id'], now)
        enqueue_source(db, 'message', message_id, now)
        enqueue_source(db, 'session', row['session_id'], now)
        # The existing typed tool resolver uses the newest visible message as
        # fallback anchor. A new reply must refresh earlier tool references.
        for tool in db.execute('SELECT id FROM tool_invocations WHERE session_run_id=?', (run_id,)).fetchall():
            db.execute('UPDATE tool_invocations SET source_version=source_version+1 WHERE id=?', (tool['id'],))
            enqueue_source(db, 'tool_invocation', tool['id'], now)
        if self._content_privacy_publication is not None and role in {'assistant','compaction'} and status=='complete':
            self._content_privacy_publication.generated(db,'message',message_id,run_id)
        elif self._content_privacy_publication is not None and role=='user' and kind=='agent':
            child=db.execute('SELECT delegated_parent_run_id FROM session_runs WHERE id=?',(run_id,)).fetchone()
            if child and child[0]:
                self._content_privacy_publication.generated(db,'message',message_id,run_id)
        return message_id

    def _transition(self, run_id: str, status: str, *, output: Any = None) -> RunRecord:
        with self._transaction() as db:
            self._require_run_not_quarantined(run_id)
            row=db.execute('SELECT * FROM session_runs WHERE id=?',(run_id,)).fetchone()
            if row is None:
                raise LookupError(run_id)
            current=self._record(row)
            if current.terminal:
                return current
            if status!='running' and status not in TERMINAL_STATUSES:
                raise ValueError('Unsupported run transition')
            if status=='running' and current.status!='queued':
                raise ValueError('Run has already started')
            now=int(time.time()*1000)
            db.execute('UPDATE session_runs SET status=?,status_raw=?,output_json=?,finished_at_ms=? WHERE id=?',
                       (status,status,canonical_json(output) if output is not None else None,
                        now if status in TERMINAL_STATUSES else None,run_id))
            if self._content_privacy_publication is not None and output is not None:
                self._content_privacy_publication.generated(db,'output',run_id,run_id)
            if status=='success' and output is not None:
                context=json.loads(row['metadata_json'])['execution_context']
                principal={'authority':context['authority']['authority'],'tenant_id':row['tenant_id'],
                           'subject_id':context['agent_id'],'kind':'agent'}
                self._message(db,run_id,'assistant',output,canonical_json(principal),'agent',now)
            else:
                advance_session_history(db, row['session_id'], now)
            self._event(db,run_id,'run.'+status,{'status':status,'output':output})
            return self._record(db.execute('SELECT * FROM session_runs WHERE id=?',(run_id,)).fetchone())

    def _request_cancel(self, run_id: str) -> RunRecord:
        with self._transaction() as db:
            return self._request_cancel_in(db,run_id)

    def _request_cancel_in(self,db,run_id):
        self._require_run_not_quarantined(run_id)
        row=db.execute('SELECT * FROM session_runs WHERE id=?',(run_id,)).fetchone()
        if row is None:
            raise LookupError(run_id)
        current=self._record(row)
        if current.terminal or current.cancel_requested:
            return current
        metadata=json.loads(row['metadata_json']); metadata['cancel_requested']=True
        db.execute('UPDATE session_runs SET metadata_json=? WHERE id=?',(canonical_json(metadata),run_id))
        self._event(db,run_id,'run.cancel_requested',{})
        return self._record(db.execute('SELECT * FROM session_runs WHERE id=?',(run_id,)).fetchone())

    def _reserve_cancel(self,run_id: str,context: ExecutionContext) -> RunRecord:
        """Cancel a delayed request through the existing immutable event log.

        No synthetic message, owner or session is created before acceptance.
        The first acceptance creates the run with its real author and a
        terminal cancelled state in the same transaction.
        """
        with self._transaction() as db:
            from openagent_core.workspace_administration import require_session_not_quarantined
            require_session_not_quarantined(db.execute('SELECT visibility FROM sessions_v2 WHERE id=?', (context.session_id,)).fetchone())
            self._require_run_not_quarantined(run_id)
            existing=db.execute('SELECT * FROM session_runs WHERE id=?',(run_id,)).fetchone()
            if existing:
                if existing['tenant_id']!=context.tenant_id or existing['session_id']!=context.session_id:
                    raise PermissionError('Run belongs to another context')
                return self._record(existing)
            reserved=db.execute("SELECT tenant_id,session_id FROM domain_events WHERE run_id=? AND event_type='run.cancel_reserved' ORDER BY sequence LIMIT 1",(run_id,)).fetchone()
            if reserved:
                if reserved['tenant_id']!=context.tenant_id or reserved['session_id']!=context.session_id:
                    raise PermissionError('Run reservation belongs to another context')
            else:
                db.execute('''INSERT INTO domain_events(event_id,tenant_id,actor_principal_type,actor_principal_id,
                    resource_type,resource_id,session_id,run_id,event_type,occurred_at_ms,schema_version,metadata_json)
                    VALUES(?,?,?,?,?,?,?,?,?,?,?,?)''',(str(uuid.uuid5(uuid.NAMESPACE_URL,canonical_json(['cancel',run_id]))),
                    context.tenant_id,context.initiator.kind,context.initiator.key,'run',run_id,context.session_id,
                    run_id,'run.cancel_reserved',int(time.time()*1000),1,canonical_json({'status':'cancelled','cancelled_before_accept':True})))
            return RunRecord(run_id,context.session_id,context.tenant_id,'cancelled','',cancel_requested=True)

    def _append_event(self,run_id: str,kind: str,payload: Mapping[str,Any]) -> RunEvent:
        with self._transaction() as db:
            self._require_run_not_quarantined(run_id)
            return self._event(db,run_id,kind,payload)

    def _begin_tool(self, run_id: str, call_id: str, binding: Mapping[str, Any], arguments: Mapping[str, Any], *, _privacy_intent=None) -> None:
        """Commit the invocation intent before allowing an external effect."""
        with self._transaction() as db:
            self._require_run_not_quarantined(run_id)
            run = db.execute('SELECT * FROM session_runs WHERE id=?', (run_id,)).fetchone()
            if run is None or run['status'] != 'running':
                raise RuntimeError('A tool invocation requires an active run')
            if db.execute('SELECT 1 FROM tool_invocations WHERE session_run_id=? AND tool_call_id=?', (run_id,call_id)).fetchone():
                raise IdempotencyConflict('This invocation already has a durable intent; reconcile its outcome before retrying')
            session = db.execute('SELECT * FROM sessions_v2 WHERE id=?', (run['session_id'],)).fetchone()
            ordinal = db.execute("SELECT coalesce(max(ordinal),-1)+1 FROM tool_invocations WHERE root_kind = 'session' AND root_id=?", (run['session_id'],)).fetchone()[0]
            now = int(time.time()*1000)
            payload = {'call_id':call_id, 'binding':dict(binding), 'arguments':dict(arguments)}
            invocation_id = str(uuid.uuid5(uuid.NAMESPACE_URL,canonical_json([run_id,call_id])))
            db.execute('''INSERT INTO tool_invocations(id,tenant_id,owner_principal_id,visibility,
                root_kind,root_id,session_id,session_run_id,ordinal,tool_call_id,tool_server,tool_name,
                status,status_raw,args_json,raw_envelope_json,raw_envelope_schema,created_at_ms,completeness)
                VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)''',
                (invocation_id,run['tenant_id'],
                 session['owner_principal_id'],session['visibility'],'session',run['session_id'],
                 run['session_id'],run_id,ordinal,call_id,binding['source_id'],binding['name'],
                 'running','invoking',canonical_json(arguments),canonical_json(payload),1,now,'partial'))
            enqueue_source(db, 'tool_invocation', invocation_id, now)
            context=json.loads(run['metadata_json'])['execution_context']
            principal=PrincipalRef(context['authority']['authority'],run['tenant_id'],context['agent_id'],'agent')
            self._message(db,run_id,'tool','',principal.key,'agent',now,tool_call_id=call_id,status='streaming')
            self._event(db,run_id,'tool.invoking',payload)
            if _privacy_intent is not None:
                publisher,origins=_privacy_intent
                if publisher is not self._content_privacy_publication:
                    raise PrivacyConflict('A stale intent publisher cannot write this store')
                publisher.record_invocation_intent(db,run_id,call_id,source_origins=origins)
            elif self._content_privacy_publication is not None:
                self._content_privacy_publication.record_invocation_intent(db,run_id,call_id)

    def _finish_tool(self, run_id: str, call_id: str, *, result: Any = None, error: Mapping[str, Any] | None = None,
                     _privacy_provenance=None) -> None:
        with self._transaction() as db:
            self._require_run_not_quarantined(run_id)
            row = db.execute('SELECT * FROM tool_invocations WHERE session_run_id=? AND tool_call_id=?',(run_id,call_id)).fetchone()
            if row is None:
                raise LookupError('No durable invocation intent')
            if row['finished_at_ms'] is not None:
                raise IdempotencyConflict('The invocation already has a terminal result')
            encoded = canonical_json(result) if error is None else None
            failed = error is not None or (isinstance(result,dict) and bool(result.get('isError')))
            status = 'error' if failed else 'success'
            original=json.loads(row['raw_envelope_json'])
            payload = {'call_id':call_id,'status':status,'binding':original.get('binding',{}),'arguments':original.get('arguments',{})}
            payload['error' if error is not None else 'result'] = dict(error) if error is not None else result
            envelope = original | payload
            db.execute('''UPDATE tool_invocations SET status=?,status_raw=?,result_json=?,
                error_json=?,raw_envelope_json=?,result_sha256=?,result_size_bytes=?,
                result_complete=?,completeness=?,finished_at_ms=?,source_version=source_version+1 WHERE id=?''',
                (status,'effects_unknown' if error else status,encoded,canonical_json(error) if error else None,
                 canonical_json(envelope),hashlib.sha256(encoded.encode()).hexdigest() if encoded else None,
                 len(encoded.encode()) if encoded else None,int(error is None),'partial' if error else 'complete',
                 int(time.time()*1000),row['id']))
            enqueue_source(db, 'tool_invocation', row['id'], int(time.time()*1000))
            now=int(time.time()*1000)
            anchor=db.execute('SELECT id FROM session_messages WHERE run_id=? AND tool_call_id=? AND role=?',(run_id,call_id,'tool')).fetchone()
            if anchor is not None:
                db.execute("UPDATE session_messages SET text=?,status='complete',updated_at_ms=?,completed_at_ms=?,source_version=source_version+1 WHERE id=?",
                    (encoded if error is None else canonical_json(error),now,now,anchor['id']))
                advance_session_history(db, row['session_id'], now)
                enqueue_source(db,'message',anchor['id'],now)
            self._event(db,run_id,'tool.completed',payload)
            if _privacy_provenance is not None:
                publisher,origins=_privacy_provenance
                if publisher is not self._content_privacy_publication:
                    raise PrivacyConflict('A stale provenance publisher cannot write this store')
                publisher.record_completed_tool(db,run_id,call_id,origins)
            elif self._content_privacy_publication is not None:
                publisher=self._content_privacy_publication
                if error is not None:
                    publisher.record_failed_tool(db,run_id,call_id)
                else:
                    publisher.record_completed_tool(db,run_id,call_id,())

    def _events(self,run_id: str,after: int=0,limit: int=-1) -> tuple[RunEvent,...]:
        self._require_run_not_quarantined(run_id)
        rows=self.connection.execute('SELECT sequence,event_type,metadata_json FROM domain_events WHERE run_id=? AND sequence>? ORDER BY sequence LIMIT ?',(run_id,after,limit))
        return tuple(RunEvent(r[0],run_id,r[1],json.loads(r[2])) for r in rows)

    def _final_answer_for_run(self, run_id: str):
        self._require_run_not_quarantined(run_id)
        row = self.connection.execute("""SELECT CASE WHEN json_type(metadata_json,'$.final_answer')='object'
                AND json_extract(metadata_json,'$.kind')='done'
                AND coalesce(json_extract(metadata_json,'$.privacy_redacted'),0)=0
                THEN metadata_json END
            FROM domain_events WHERE run_id=? AND event_type='run.stream'
            AND (json_extract(metadata_json,'$.kind')='done'
                 OR json_extract(metadata_json,'$.privacy_redacted')=1)
            ORDER BY sequence DESC LIMIT 1""", (run_id,)).fetchone()
        return stored_final_answer(json.loads(row[0])) if row and row[0] is not None else None

    def _start_operation(self, run_id: str, payload: Mapping[str, Any]) -> RunEvent:
        from openagent_core.operations import STARTED

        with self._transaction() as db:
            self._require_run_not_quarantined(run_id)
            run = db.execute('SELECT status FROM session_runs WHERE id=?', (run_id,)).fetchone()
            if run is None or run['status'] != 'running':
                raise RuntimeError('An operation checkpoint requires an active run')
            previous = payload.get('resume_run_id')
            claim=db.execute('SELECT origin_run_id FROM durable_operation_handoffs WHERE source_run_id=?',
                             (previous,)).fetchone()
            if claim is not None:
                owner=db.execute("SELECT json_extract(metadata_json,'$.operation_continuation.origin_run_id') FROM session_runs WHERE id=?",(run_id,)).fetchone()
                if owner is None or owner[0]!=claim[0]:
                    raise IdempotencyConflict('The checkpoint is owned by a delegated handoff')
            conflict = db.execute('''SELECT 1 FROM domain_events WHERE event_type=?
                AND (run_id=? OR json_extract(metadata_json,'$.resume_run_id')=?) LIMIT 1''',
                (STARTED, run_id, previous)).fetchone()
            if conflict is not None:
                raise IdempotencyConflict('This operation checkpoint already has a continuation')
            return self._event(db, run_id, STARTED, payload)

    def _operation_events(self, run_id: str) -> tuple[RunEvent, ...]:
        from openagent_core.operations import CHECKPOINT_EVENTS

        self._require_run_not_quarantined(run_id)
        rows = self.connection.execute('''SELECT sequence,event_type,metadata_json FROM domain_events
            WHERE run_id=? AND event_type IN (?,?,?) ORDER BY sequence''', (run_id, *CHECKPOINT_EVENTS))
        return tuple(RunEvent(r[0], run_id, r[1], json.loads(r[2])) for r in rows)

    def _operation_signals(self, origin_run_id):
        from openagent_core.operations import SIGNAL

        self._require_run_not_quarantined(origin_run_id)
        rows = self.connection.execute('''SELECT metadata_json FROM domain_events
            WHERE run_id=? AND event_type=? ORDER BY sequence''', (origin_run_id, SIGNAL))
        events = [json.loads(row[0]) for row in rows]
        return {event['key']: event for event in events}

    def _record_operation_signal(self, origin_run_id, key, payload):
        """Store the first event for a key. Return it and whether this call created it."""
        from openagent_core.operations import SIGNAL

        with self._transaction() as db:
            existing = self._operation_signals(origin_run_id).get(key)
            if existing is not None:
                return existing, False
            row = db.execute('SELECT state FROM durable_operations WHERE origin_run_id=?', (origin_run_id,)).fetchone()
            if row is None or row['state'] != 'active':
                return None, False
            return dict(self._event(db, origin_run_id, SIGNAL, {**payload, 'key': key}).payload), True

    def _durable_operation(self,run_id):
        row=self.connection.execute('''SELECT d.* FROM durable_operations d JOIN session_runs r
            ON r.id=? AND (d.origin_run_id=r.id OR d.origin_run_id=json_extract(r.metadata_json,'$.operation_continuation.origin_run_id'))''',
            (run_id,)).fetchone()
        if row is not None:
            self._require_run_not_quarantined(run_id)
        return dict(row) if row is not None else None

    def _durable_operations(self):
        rows=self.connection.execute('''SELECT d.*,c.finished_at_ms AS segment_finished_at_ms FROM durable_operations d
            JOIN session_runs r ON r.id=d.origin_run_id JOIN sessions_v2 s ON s.id=r.session_id
            JOIN session_runs c ON c.id=d.current_run_id
            WHERE d.state='active' AND s.visibility<>'quarantined' ORDER BY r.created_at_ms,d.origin_run_id LIMIT 100''')
        return tuple(dict(row) for row in rows)

    def _stop_durable_operation(self,origin_run_id,state,*,completed_requirements=False):
        if type(completed_requirements)is not bool:
            raise ValueError('Invalid completed requirements cancellation mode')
        if state not in {'success','failed','cancelled','rejected','skipped','expired','exhausted','revoked'}:
            raise ValueError('Unsupported durable operation outcome')
        with self._transaction() as db:
            self._require_run_not_quarantined(origin_run_id)
            current=db.execute('SELECT current_run_id,state FROM durable_operations WHERE origin_run_id=?',
                               (origin_run_id,)).fetchone()
            if current is None:
                return
            invalidating=state in {'cancelled','expired','exhausted','revoked'}
            if state in {'failed','success'}:
                ticket=operation_resumes.pending(db,origin_run_id,current['current_run_id'])
                if ticket is not None and (state=='failed' or ticket.get('requirements') is not None):
                    return
            eligible=({'active','failed'}|({'success'} if completed_requirements else set())) if invalidating else {'active'}
            changed=0
            if current['state'] in eligible:
                changed=db.execute('UPDATE durable_operations SET state=? WHERE origin_run_id=?',
                                   (state,origin_run_id)).rowcount
            if changed and state=='cancelled':
                current=db.execute('SELECT current_run_id FROM durable_operations WHERE origin_run_id=?',(origin_run_id,)).fetchone()
                self._request_cancel_in(db,current[0])
            if changed and state in {'cancelled','expired','exhausted','revoked'}:
                self._event(db,origin_run_id,'run.operation.finished',
                            {'status':'cancelled' if state=='cancelled' else 'failed',
                             'reason':'operation_'+state,'retry_allowed':False})

    def _durable_operation_events(self,origin_run_id,after,limit=1001):
        self._require_run_not_quarantined(origin_run_id)
        segments = self.connection.execute("""SELECT id FROM session_runs
            WHERE json_extract(metadata_json,'$.operation_continuation.origin_run_id')=?""",
            (origin_run_id,)).fetchall()
        if not segments:
            return ()
        # At most eight segments. Merge their indexed ranges in cursor order;
        # the logical origin can also receive events after a later segment.
        select = 'SELECT sequence,run_id,event_type,metadata_json FROM domain_events WHERE run_id=? AND sequence>?'
        query = ' UNION ALL '.join(select for _ in segments) + ' ORDER BY sequence LIMIT ?'
        parameters = [value for segment in segments for value in (segment[0], after)]
        rows = self.connection.execute(query, (*parameters, limit))
        return tuple(RunEvent(row[0],row[1],row[2],json.loads(row[3])) for row in rows)

    def _recover(self) -> None:
        pending=self.connection.execute("""SELECT t.session_run_id,t.tool_call_id
            FROM tool_invocations t JOIN session_runs r ON r.id=t.session_run_id
            WHERE t.finished_at_ms IS NULL AND t.session_run_id IS NOT NULL
              AND json_extract(r.metadata_json,'$.runtime_contract')=1""").fetchall()
        for row in pending:
            self._finish_tool(row[0],row[1],error={'reason':'runtime_restarted','effects':'unknown','retry_allowed':False})
        rows=self.connection.execute("SELECT id,status FROM session_runs WHERE json_extract(metadata_json,'$.runtime_contract')=1 AND finished_at_ms IS NULL").fetchall()
        for row in rows:
            if row[1]=='queued':
                # Never started: nothing ran, so the same key may admit it again.
                self._transition(row[0],'cancelled',output=dict(WITHDRAWN_BEFORE_START))
            else:
                self._transition(row[0],'interrupted',output={'reason':'runtime_restarted','effects':'unknown','retry_allowed':False})

    def _readmit_withdrawn(self, run_id: str, request_digest: str) -> RunRecord | None:
        """Admit again, under the same key, a run withdrawn before it started.

        Only a run that ended `cancelled` with the withdrawal output and the
        same request digest returns to `queued`; anything else is left as it
        is and None is returned."""
        with self._transaction() as db:
            self._require_run_not_quarantined(run_id)
            row=db.execute('SELECT * FROM session_runs WHERE id=?',(run_id,)).fetchone()
            if row is None:
                return None
            current=self._record(row)
            if (current.status!='cancelled' or not isinstance(current.output,dict)
                    or current.output.get('reason')!=WITHDRAWN_BEFORE_START['reason'] or current.request_digest!=request_digest):
                return None
            db.execute("UPDATE session_runs SET status='queued',status_raw='queued',output_json=NULL,finished_at_ms=NULL WHERE id=?",(run_id,))
            self._event(db,run_id,'run.readmitted',{'status':'queued','request_digest':request_digest})
            return self._record(db.execute('SELECT * FROM session_runs WHERE id=?',(run_id,)).fetchone())

    def _children(self,run_id: str) -> tuple[RunRecord,...]:
        self._require_run_not_quarantined(run_id)
        rows=self.connection.execute("SELECT r.* FROM session_runs r JOIN sessions_v2 s ON s.id=r.session_id WHERE r.delegated_parent_run_id=? AND s.visibility<>'quarantined' ORDER BY r.created_at_ms,r.id",(run_id,))
        return tuple(self._record(row) for row in rows)

    @staticmethod
    def _session_cursor(value) -> str:
        return base64.urlsafe_b64encode(canonical_json(value).encode()).decode().rstrip('=')

    @staticmethod
    def _parse_session_cursor(value: str | None, *, length: int) -> tuple | None:
        if value is None:
            return None
        try:
            padded=value+'='*(-len(value)%4)
            decoded=json.loads(base64.urlsafe_b64decode(padded).decode())
        except Exception as exc:
            raise ValueError('Invalid session cursor') from exc
        if not isinstance(decoded,list) or len(decoded)!=length:
            raise ValueError('Invalid session cursor')
        return tuple(decoded)

    @staticmethod
    def _bounded_session_limit(limit: int) -> int:
        if not isinstance(limit,int) or isinstance(limit,bool) or not 1 <= limit <= 100:
            raise ValueError('Session page limit must be between 1 and 100')
        return limit

    @staticmethod
    def _session_ref(row, authority: str) -> SessionRef:
        return SessionRef(authority,row['tenant_id'],row['agent_id'],row['id'])

    def _session_wire(self,row,authority: str) -> dict[str,Any]:
        reference=self._session_ref(row,authority)
        return {'session_ref':reference.token,'session_id':row['id'],'agent_id':row['agent_id'],
            'title':row['title'],'status':row['status'],'kind':row['kind'],'origin':row['origin'],
            'parent_session_id':row['parent_session_id'],'root_session_id':row['root_session_id'],
            'created_at_ms':row['created_at_ms'],'updated_at_ms':row['updated_at_ms'],
            'last_activity_at_ms':row['last_activity_at_ms'],'archived':row['deleted_at_ms'] is not None}

    @staticmethod
    def _personal_visibility(context, permission):
        # Match the exact verified principal. Host-specific legacy identity
        # aliases belong in a trusted directory, never in a request parameter.
        sql = """(s.owner_principal_id=? OR s.visibility IN ('installation_shared','public')
            OR EXISTS (SELECT 1 FROM resource_acl a WHERE a.resource_type='session'
                AND a.tenant_id=s.tenant_id AND a.resource_id=s.id AND a.acl_version=s.acl_version
                AND a.permission IN (?, 'admin')
                AND ((a.principal_type=? AND a.principal_id=?)
                  OR (a.principal_type='installation' AND a.principal_id=s.tenant_id))))"""
        return sql, [context.initiator.key, permission, context.initiator.kind, context.initiator.key]

    async def personal_session_page(self, context, *, query, limit, cursor, include_archived):
        if query is None:
            return await self.list_sessions(context, include_archived=include_archived,
                                            limit=limit, cursor=cursor, personal=True)
        return await self.search_sessions(context, query=query, limit=limit, cursor=cursor, personal=True)

    async def personal_session_detail(self, reference, context, *, limit, cursor):
        return await self.read_session(reference, context, limit=limit, cursor=cursor, personal=True)

    def _list_sessions(self,context: ExecutionContext,*,include_archived: bool,limit: int,cursor: str|None=None,
                       agent_id:str|None=None,personal:bool=False):
        if agent_id is not None and agent_id != context.agent_id:
            raise PermissionError('This session store is local to one agent')
        limit=self._bounded_session_limit(limit);after=self._parse_session_cursor(cursor,length=2)
        clauses=['tenant_id=?','agent_id=?',"visibility<>'quarantined'"];params:list[Any]=[context.tenant_id,context.agent_id]
        if personal:
            predicate, args = self._personal_visibility(context, "view")
            clauses.append(predicate)
            params.extend(args)
        if not include_archived:clauses.append('deleted_at_ms IS NULL')
        if after is not None:
            clauses.append('(last_activity_at_ms < ? OR (last_activity_at_ms = ? AND id < ?))')
            params.extend([int(after[0]),int(after[0]),str(after[1])])
        rows=self.connection.execute('SELECT s.* FROM sessions_v2 s WHERE '+' AND '.join(clauses)+
            ' ORDER BY last_activity_at_ms DESC,id DESC LIMIT ?',(*params,limit+1)).fetchall()
        page=rows[:limit]
        next_cursor=(self._session_cursor([page[-1]['last_activity_at_ms'],page[-1]['id']])
                     if len(rows)>limit and page else None)
        return {'sessions':[self._session_wire(row,context.authority.authority) for row in page],
                'next_cursor':next_cursor}

    def _search_sessions(self,context: ExecutionContext,*,query: str,limit: int,cursor: str|None=None,
                         agent_id:str|None=None,personal:bool=False):
        if agent_id is not None and agent_id != context.agent_id:
            raise PermissionError('This session store is local to one agent')
        query=str(query or '').strip()
        if not query:raise ValueError('Session search query is required')
        if len(query)>512:raise ValueError('Session search query is too long')
        limit=self._bounded_session_limit(limit);after=self._parse_session_cursor(cursor,length=2)
        clauses=['s.tenant_id=?','s.agent_id=?','s.deleted_at_ms IS NULL',"s.visibility<>'quarantined'",
            "(coalesce(s.title,'') LIKE ? ESCAPE '\\' OR EXISTS (SELECT 1 FROM session_messages m WHERE m.session_id=s.id AND m.visibility='user_visible' AND coalesce(m.text,'') LIKE ? ESCAPE '\\'))"]
        escaped=query.replace('\\','\\\\').replace('%','\\%').replace('_','\\_')
        params:list[Any]=[context.tenant_id,context.agent_id,'%'+escaped+'%','%'+escaped+'%']
        if personal:
            predicate, args = self._personal_visibility(context, "search")
            clauses.append(predicate)
            params.extend(args)
        if after is not None:
            clauses.append('(s.last_activity_at_ms < ? OR (s.last_activity_at_ms = ? AND s.id < ?))')
            params.extend([int(after[0]),int(after[0]),str(after[1])])
        rows=self.connection.execute('SELECT s.* FROM sessions_v2 s WHERE '+' AND '.join(clauses)+
            ' ORDER BY s.last_activity_at_ms DESC,s.id DESC LIMIT ?',(*params,limit+1)).fetchall()
        page=rows[:limit];items=[]
        for row in page:
            item=self._session_wire(row,context.authority.authority)
            hit=self.connection.execute("SELECT text,sequence FROM session_messages WHERE session_id=? AND visibility='user_visible' AND coalesce(text,'') LIKE ? ESCAPE '\\' ORDER BY sequence DESC LIMIT 1",(row['id'],'%'+escaped+'%')).fetchone()
            if hit:item.update(excerpt=(hit['text'] or '')[:500],message_sequence=hit['sequence'])
            items.append(item)
        next_cursor=(self._session_cursor([page[-1]['last_activity_at_ms'],page[-1]['id']])
                     if len(rows)>limit and page else None)
        return {'sessions':items,'next_cursor':next_cursor,'index':{'kind':'canonical','complete':True}}

    def _require_local_session(self,reference:SessionRef,context:ExecutionContext):
        if (reference.tenant_id!=context.tenant_id or reference.agent_id!=context.agent_id
                or reference.authority!=context.authority.authority):
            raise PermissionError('Session reference belongs to another runtime boundary')
        row=self.connection.execute('SELECT * FROM sessions_v2 WHERE id=? AND tenant_id=? AND agent_id=?',
            (reference.session_id,reference.tenant_id,reference.agent_id)).fetchone()
        if row is None:raise LookupError(reference.session_id)
        from openagent_core.workspace_administration import require_session_not_quarantined
        require_session_not_quarantined(row)
        return row

    def _read_session(self,reference:SessionRef,context:ExecutionContext,*,limit:int,cursor:str|None=None,personal=False):
        row=self._require_local_session(reference,context);limit=self._bounded_session_limit(limit)
        if personal:
            predicate, args = self._personal_visibility(context, "view")
            if self.connection.execute("SELECT 1 FROM sessions_v2 s WHERE id=? AND " + predicate,
                                       [reference.session_id, *args]).fetchone() is None:
                raise PermissionError("Session unavailable")
        after=self._parse_session_cursor(cursor,length=1);sequence=int(after[0]) if after else -1
        messages=self.connection.execute('''SELECT id,run_id,sequence,role,status,author_kind,author_principal_id,
            text,content_json,tool_call_id,created_at_ms FROM session_messages
            WHERE session_id=? AND sequence>? AND visibility='user_visible' ORDER BY sequence LIMIT ?''',
            (reference.session_id,sequence,limit+1)).fetchall()
        page=messages[:limit]
        next_cursor=(self._session_cursor([page[-1]['sequence']]) if len(messages)>limit and page else None)
        return {'session':self._session_wire(row,reference.authority),'messages':[dict(message) for message in page],
                'next_cursor':next_cursor}

    def _record_delivery(self, reference, context, delivery, *, source_run_id=None):
        self._require_local_session(reference, context)
        identifier = 'delivered_' + hashlib.sha256((context.tenant_id + ':' + context.session_id + ':' + delivery.key).encode()).hexdigest()
        metadata = delivery.snapshot()
        metadata.pop('text')
        envelope = {'role': 'assistant', 'content': delivery.text, 'delivery': metadata}
        now = int(time.time() * 1000)
        sent_at = delivery.created_at_ms or now
        with self._transaction() as db:
            existing = db.execute('SELECT raw_envelope_json FROM session_messages WHERE id=?', (identifier,)).fetchone()
            if existing:
                if json.loads(existing[0]) != envelope:
                    raise IdempotencyConflict('A provider receipt already records different delivered content')
                return {'message_id': identifier, 'recorded': True, 'duplicate': True}
            if source_run_id is not None:
                source = db.execute('SELECT tenant_id,agent_id FROM session_runs WHERE id=?', (source_run_id,)).fetchone()
                if source is None or source['tenant_id'] != context.tenant_id or source['agent_id'] != context.agent_id:
                    raise PermissionError('Delivery provenance belongs to another runtime')
            sequence = db.execute('SELECT coalesce(max(sequence),-1)+1 FROM session_messages WHERE session_id=?', (context.session_id,)).fetchone()[0]
            author = PrincipalRef(context.authority.authority, context.tenant_id, context.agent_id, 'agent')
            db.execute('''INSERT INTO session_messages(id,tenant_id,session_id,run_id,sequence,ordinal,idempotency_key,
                role,status,author_kind,author_principal_id,text,completeness,raw_envelope_json,raw_envelope_schema,
                created_at_ms,updated_at_ms,completed_at_ms) VALUES(?,?,?,NULL,?,0,?,'assistant','complete','agent',?,?,'complete',?,1,?,?,?)''',
                (identifier,context.tenant_id,context.session_id,sequence,delivery.key,author.key,delivery.text,
                 canonical_json(envelope),sent_at,now,sent_at))
            db.execute('UPDATE sessions_v2 SET source_version=source_version+1,updated_at_ms=?,last_activity_at_ms=? WHERE id=?', (now,now,context.session_id))
            advance_session_history(db, context.session_id, now)
            enqueue_source(db,'message',identifier,now)
            enqueue_source(db,'session',context.session_id,now)
            if self._content_privacy_publication is not None and source_run_id is not None:
                self._content_privacy_publication.generated(db,'message',identifier,source_run_id)
        return {'message_id': identifier, 'recorded': True, 'duplicate': False}

    def _delivery_context(self, reference, context, *, limit=20, max_bytes=65_536):
        try:
            self._require_local_session(reference, context)
        except LookupError:
            return ()
        if type(limit) is not int or not 1 <= limit <= 200 or type(max_bytes) is not int or not 1024 <= max_bytes <= 262_144:
            raise ValueError('Invalid delivered history budget')
        rows = self.connection.execute('''SELECT id,text,raw_envelope_json FROM session_messages
            WHERE tenant_id=? AND session_id=? AND run_id IS NULL AND visibility='user_visible'
            AND json_extract(raw_envelope_json,'$.delivery') IS NOT NULL
            ORDER BY sequence DESC LIMIT ?''',(context.tenant_id,context.session_id,limit)).fetchall()
        result, used = [], 0
        for row in rows:
            delivery = json.loads(row['raw_envelope_json'])['delivery']
            text = row['text']
            available = max_bytes - used - 1024
            if available < 1:
                break
            bounded = text.encode()[:available].decode('utf-8', errors='ignore')
            message = {'message_id': row['id'], 'role': 'assistant', 'text': bounded,
                       'delivery': delivery, 'truncated': bounded != text}
            used += len(canonical_json(message).encode())
            if used > max_bytes:
                break
            result.append(message)
        return tuple(reversed(result))

    def _create_session(self,reference:SessionRef,context:ExecutionContext,*,title:str|None,parent:SessionRef|None=None):
        if reference.tenant_id!=context.tenant_id or reference.agent_id!=context.agent_id or reference.authority!=context.authority.authority:
            raise PermissionError('Session reference belongs to another runtime boundary')
        if self.connection.execute('SELECT 1 FROM sessions_v2 WHERE id=?',(reference.session_id,)).fetchone():
            raise IdempotencyConflict('Session ID already exists')
        parent_id=root_id=None
        if parent is not None:
            parent_row=self._require_local_session(parent,context);parent_id=parent.session_id
            root_id=parent_row['root_session_id'] or parent.session_id
        now=int(time.time()*1000)
        with self._transaction() as db:
            db.execute('''INSERT INTO sessions_v2(id,tenant_id,owner_principal_id,visibility,session_type,kind,
                status,title,parent_session_id,root_session_id,created_at_ms,updated_at_ms,last_activity_at_ms,agent_id,metadata_json)
                VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)''',(reference.session_id,context.tenant_id,context.authority.key,
                'shared' if len(context.audience)>1 else 'private','agent','chat','active',title,parent_id,root_id,
                now,now,now,context.agent_id,canonical_json({'runtime_contract':1,'created_by':'sessions-module'})))
            enqueue_source(db,'session',reference.session_id,now)
        row=self.connection.execute('SELECT * FROM sessions_v2 WHERE id=?',(reference.session_id,)).fetchone()
        return self._session_wire(row,reference.authority)

    def _rename_session(self,reference:SessionRef,context:ExecutionContext,*,title:str):
        self._require_local_session(reference,context);title=str(title or '').strip()
        if not title or len(title)>240:raise ValueError('Session title must contain 1 to 240 characters')
        now=int(time.time()*1000)
        with self._transaction() as db:
            db.execute('UPDATE sessions_v2 SET title=?,updated_at_ms=?,source_version=source_version+1 WHERE id=?',(title,now,reference.session_id))
            enqueue_source(db,'session',reference.session_id,now)
        return self._session_wire(self.connection.execute('SELECT * FROM sessions_v2 WHERE id=?',(reference.session_id,)).fetchone(),reference.authority)

    def _archive_session(self,reference:SessionRef,context:ExecutionContext):
        self._require_local_session(reference,context);now=int(time.time()*1000)
        with self._transaction() as db:
            db.execute("UPDATE sessions_v2 SET status='archived',deleted_at_ms=coalesce(deleted_at_ms,?),updated_at_ms=?,source_version=source_version+1 WHERE id=?",(now,now,reference.session_id))
            enqueue_source(db,'session',reference.session_id,now)
        return self._session_wire(self.connection.execute('SELECT * FROM sessions_v2 WHERE id=?',(reference.session_id,)).fetchone(),reference.authority)

    def _restore_session(self,reference:SessionRef,context:ExecutionContext):
        self._require_local_session(reference,context);now=int(time.time()*1000)
        with self._transaction() as db:
            db.execute("UPDATE sessions_v2 SET status='active',deleted_at_ms=NULL,updated_at_ms=?,source_version=source_version+1 WHERE id=?",(now,reference.session_id))
            enqueue_source(db,'session',reference.session_id,now)
        return self._session_wire(self.connection.execute('SELECT * FROM sessions_v2 WHERE id=?',(reference.session_id,)).fetchone(),reference.authority)

    def _purge_session(self,reference:SessionRef,context:ExecutionContext):
        row=self._require_local_session(reference,context)
        if row['deleted_at_ms'] is None:raise ValueError('Archive a session before purging it')
        active=self.connection.execute("SELECT 1 FROM session_runs WHERE session_id=? AND status NOT IN ('success','failed','cancelled','rejected','interrupted','skipped','timed_out') LIMIT 1",(reference.session_id,)).fetchone()
        if active:raise RuntimeError('A session with active runs cannot be purged')
        if self.connection.execute('SELECT 1 FROM sessions_v2 WHERE parent_session_id=? LIMIT 1',(reference.session_id,)).fetchone():
            raise RuntimeError('A session with child sessions cannot be purged')
        now=int(time.time()*1000)
        with self._transaction() as db:
            messages=db.execute('SELECT id,source_version FROM session_messages WHERE session_id=?',(reference.session_id,)).fetchall()
            for message in messages:
                db.execute("INSERT OR IGNORE INTO search_outbox(tenant_id,source_kind,source_id,operation,source_version,acl_version,committed_at_ms) VALUES(?,?,?,'delete',?,?,?)",
                    (context.tenant_id,'message',message['id'],message['source_version']+1,row['acl_version'],now))
            db.execute("INSERT OR IGNORE INTO search_outbox(tenant_id,source_kind,source_id,operation,source_version,acl_version,committed_at_ms) VALUES(?,?,?,'delete',?,?,?)",
                (context.tenant_id,'session',reference.session_id,row['source_version']+1,row['acl_version'],now))
            db.execute('DELETE FROM sessions_v2 WHERE id=?',(reference.session_id,))

    def _accepted_request(self, run_id: str) -> AcceptedRunRequest:
        row=self.connection.execute("SELECT * FROM session_runs WHERE id=? AND json_extract(metadata_json,'$.runtime_contract')=1",(run_id,)).fetchone()
        return self._decode_accepted_request(row)

    @staticmethod
    def _decode_accepted_request(row) -> AcceptedRunRequest:
        if row is None:
            raise LookupError('No durable request has been accepted for this run')
        if row['input_json'] is None:
            raise PrivacyFence('The accepted derived mission has been redacted and cannot be replayed')
        metadata=json.loads(row['metadata_json']);context=metadata['execution_context']
        request=RunRequest(row['id'],row['session_id'],row['idempotency_key'],json.loads(row['input_json']),
            metadata.get('deadline_seconds'),tuple(metadata.get('attachments',())),
            metadata.get('model_ref'),metadata.get('steer_run_id'))
        if metadata.get('operation_continuation'):
            from openagent_core.durable_operations import OperationContinuation,OperationRunRequest
            request=OperationRunRequest(**asdict(request),continuation=OperationContinuation(**metadata['operation_continuation']))
        return AcceptedRunRequest(request,PrincipalRef(**context['author']),
            PrincipalRef(**context['initiator']),PrincipalRef(**context['authority']),
            tuple(PrincipalRef(**p) for p in context['audience']),tuple(context.get('scopes',())),
            context.get('delegation_id'),context.get('ingress_id'),
            context.get('parent_run_id'),bool(context.get('deferred',False)))

    # Public asynchronous operations share one per-instance transaction lane.
    start = _serialized(_start)
    close = _serialized(_close)
    get = _serialized(_get)
    accept = _serialized(_accept)
    transition = _serialized(_transition)
    request_cancel = _serialized(_request_cancel)
    reserve_cancel = _serialized(_reserve_cancel)
    append_event = _serialized(_append_event)
    begin_tool = _serialized(_begin_tool)
    finish_tool = _serialized(_finish_tool)
    events = _serialized(_events)
    event_window = _serialized(_events)
    final_answer_for_run = _serialized(_final_answer_for_run)
    start_operation = _serialized(_start_operation)
    operation_events = _serialized(_operation_events)
    operation_signals = _serialized(_operation_signals)
    record_operation_signal = _serialized(_record_operation_signal)
    durable_operation = _serialized(_durable_operation)
    durable_operations = _serialized(_durable_operations)
    operation_resume = _serialized(operation_resumes.operation_resume)
    pending_operation_resume = _serialized(operation_resumes.pending_operation_resume)
    operation_resume_for_source = _serialized(operation_resumes.operation_resume_for_source)
    request_operation_resume = _serialized(operation_resumes.request_operation_resume)
    stop_durable_operation = _serialized(_stop_durable_operation)
    durable_operation_events = _serialized(_durable_operation_events)
    durable_operation_event_window = _serialized(_durable_operation_events)
    recover = _serialized(_recover)
    readmit_withdrawn = _serialized(_readmit_withdrawn)
    children = _serialized(_children)
    accepted_request = _serialized(_accepted_request)
    list_sessions = _serialized(_list_sessions)
    search_sessions = _serialized(_search_sessions)
    read_tool_invocation = _serialized(_read_saved_tool_invocation)
    read_tool_invocation_binding = _serialized(_read_tool_binding)
    @_serialized
    def provider_history(self, context, run_id, *, limit, max_bytes):
        from openagent_core.provider_history import ProviderHistoryMessage

        if not (type(limit) is int and 1 <= limit <= 128 and type(max_bytes) is int and 1 <= max_bytes <= 65536):
            raise ValueError("Invalid provider history budget")
        current = self.connection.execute(
            "SELECT ordinal,status FROM session_runs WHERE id=? AND session_id=? AND agent_id=? AND tenant_id=?",
            (run_id, context.session_id, context.agent_id, context.tenant_id)).fetchone()
        if not current or current["status"] != "running":
            raise PermissionError("Provider history requires the current admitted turn")
        members = [p.key for p in {context.initiator, context.authority, *context.audience}]
        legacy_rows = ""
        arguments = [context.tenant_id, context.agent_id, context.session_id, current["ordinal"],canonical_json(members)]
        if legacy_continuation.bound(self.connection,context):
            legacy_rows = legacy_continuation.HISTORY_ROWS
            arguments.extend([context.session_id,context.tenant_id,current["ordinal"]])
        rows = self.connection.execute(f"""
            WITH eligible AS (
                SELECT r.id,r.ordinal,m.sequence,m.role,m.text,NULL AS body_digest,
                       NULL AS author_kind,NULL AS author_principal_id,NULL AS author_device_id,
                       NULL AS agent_id,NULL AS parent_run_id,NULL AS metadata_json FROM session_runs r
                JOIN session_messages m ON m.run_id=r.id
                WHERE r.tenant_id=? AND r.agent_id=? AND r.session_id=? AND r.ordinal<?
                  AND m.role IN ('user','assistant') AND m.status='complete' AND m.visibility='user_visible'
                  AND m.text IS NOT NULL AND json_type(r.metadata_json,'$.execution_context.audience')='array'
                  AND json_type(r.metadata_json,'$.execution_context.authority')='object'
                  AND json_type(r.metadata_json,'$.execution_context.initiator')='object'
                  AND NOT EXISTS (SELECT 1 FROM json_each(?) p
                     WHERE p.value <> json_extract(r.metadata_json,'$.execution_context.authority')
                     AND p.value <> json_extract(r.metadata_json,'$.execution_context.initiator')
                     AND p.value NOT IN (SELECT value FROM json_each(r.metadata_json,'$.execution_context.audience')))
                {legacy_rows}
            ), recent AS (
                SELECT * FROM eligible ORDER BY ordinal DESC,sequence DESC LIMIT ?
            ), bounded AS (
                SELECT *,sum(length(CAST(text AS blob))) OVER (ORDER BY ordinal DESC,sequence DESC) AS n FROM recent
            ) SELECT * FROM bounded WHERE n<=? ORDER BY ordinal,sequence
            """, (*arguments,limit,max_bytes)).fetchall()
        legacy_continuation.verify_bodies(rows)
        return tuple(ProviderHistoryMessage(r["role"],r["text"],r["id"]) for r in rows)

    @_serialized
    def bind_document_sources(self, context, run_id, source_ids):
        with self._transaction() as db:
            row = db.execute("SELECT session_id,status FROM session_runs WHERE id=? AND tenant_id=? AND agent_id=?",
                             (run_id, context.tenant_id, context.agent_id)).fetchone()
            if not row or row["session_id"] != context.session_id or row["status"] != "running":
                raise PermissionError("Document provenance requires an admitted running turn")
            db.executemany("INSERT INTO oa_document_run_sources VALUES(?,?,?) ON CONFLICT DO NOTHING",
                           [(run_id, context.session_id, token) for token in source_ids])
            count = db.execute("SELECT count(*) FROM oa_document_run_sources WHERE run_id=?", (run_id,)).fetchone()[0]
            if count > 2048:
                raise PermissionError("Document provenance exceeds the admitted turn budget")

    @_serialized
    def document_source_runs(self, context, session_id):
        return tuple(r[0] for r in self.connection.execute(
            """SELECT DISTINCT d.run_id FROM oa_document_run_sources d JOIN session_runs r ON r.id=d.run_id
               WHERE d.session_id=? AND r.tenant_id=? AND r.agent_id=? LIMIT 2049""",
            (session_id, context.tenant_id, context.agent_id)))

    @_serialized
    def document_sources(self, context, *, run_id=None, session_id=None):
        if (run_id is None) == (session_id is None):
            raise ValueError("Expected one document-history selector")
        key, value = ("d.run_id", run_id) if run_id is not None else ("d.session_id", session_id)
        return tuple(r[0] for r in self.connection.execute(
            f"""SELECT DISTINCT d.source_id FROM oa_document_run_sources d JOIN session_runs r ON r.id=d.run_id
                WHERE {key}=? AND r.tenant_id=? AND r.agent_id=? LIMIT 2049""",
            (value, context.tenant_id, context.agent_id)))

    check_dream_session = _serialized(dream_activity.check_dream_session)
    dream_session_activity = _serialized(dream_activity.dream_session_activity)
    dream_evidence_receipt = _serialized(dream_activity.dream_evidence_receipt)
    read_session = _serialized(_read_session)
    record_delivery = _serialized(_record_delivery)
    delivery_context = _serialized(_delivery_context)
    create_session = _serialized(_create_session)
    rename_session = _serialized(_rename_session)
    archive_session = _serialized(_archive_session)
    restore_session = _serialized(_restore_session)
    purge_session = _serialized(_purge_session)


from .legacy_child_adoption import (HostAttestation, ExactRow, ParentToolLink,
    LegacyChildAdoptionPlan, legacy_row_sha256, plan_legacy_child_adoption,
    apply_legacy_child_adoption)

from .legacy_empty_child_adoption import (EmptyChildHostAttestation, EmptyChildAdoptionPlan,
    plan_legacy_empty_child_adoption, apply_legacy_empty_child_adoption)
