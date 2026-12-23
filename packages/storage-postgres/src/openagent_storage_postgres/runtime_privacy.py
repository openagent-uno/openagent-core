"""Atomic provenance for the PostgreSQL public run ledger."""
from __future__ import annotations

from dataclasses import asdict
import hashlib

from psycopg import sql
from psycopg.types.json import Jsonb

from openagent_core.content_privacy import (
    ContentOrigin, ContentRevision, PrivacyConflict, PrivacyFence,
    PrivacyRequest, ToolResultProvenance,
)
from openagent_core.privacy_json import encode_path, get as json_get, replace as json_replace
from .content_privacy import PostgresContentPrivacyStore, _json, _origin, _request


# Fixed canonical JSON columns. The ledger contains locators and digests only.
_FIELDS = {
    "tool": ("tool_calls", "id", frozenset({"intent", "result", "error"})),
    "message": ("messages", "id", frozenset({"body"})),
    "event": ("events", "seq", frozenset({"payload"})),
    "run": ("runs", "id", frozenset({"request", "output"})),
}
_ERASED = {"privacy_redacted": True}
_FENCED_FAILURE = {"error_type": "PrivacyFence", "effects": "unknown", "retry_allowed": False}


def _scope(origin):
    return origin.tenant_id, origin.source_id, origin.group_id, origin.generation


def _encoded(origins):
    return sorted((asdict(origin) for origin in set(origins)), key=_json)


def _origins(data):
    return tuple(_origin(value) for value in data)


def _digest(value):
    return hashlib.sha256(_json(value).encode()).hexdigest()


class PostgresToolResultPrivacyPublisher:
    """A trusted storage service, installed before the runtime store starts.

    Guards and provenance publication share the canonical transaction. This
    service owns public run-ledger copies; hosts compose the remaining sinks.
    """

    def __init__(self, runtime_store, ledger: PostgresContentPrivacyStore):
        if ledger.runtime_store is not runtime_store or runtime_store._pool is not None:
            raise ValueError("Install provenance on the canonical store before startup")
        if runtime_store._content_privacy_publication is not None:
            raise ValueError("Only one canonical provenance publisher may bind a store")
        self.runtime_store = runtime_store
        self.ledger = ledger
        runtime_store._content_privacy_publication = self

    async def initialize(self):
        await self.ledger.initialize()
        async with self.ledger._locked_db() as db:
            await db.execute("""
                CREATE TABLE IF NOT EXISTS privacy_runtime_origins(
                    agent text NOT NULL, run_id text NOT NULL, tenant text NOT NULL, origins jsonb NOT NULL,
                    PRIMARY KEY(agent,run_id));
                CREATE TABLE IF NOT EXISTS privacy_runtime_intents(
                    agent text NOT NULL, run_id text NOT NULL, call_id text NOT NULL,
                    source_origins jsonb NOT NULL, argument_origins jsonb NOT NULL,
                    PRIMARY KEY(agent,run_id,call_id));
                CREATE TABLE IF NOT EXISTS privacy_runtime_fragments(
                    tenant text NOT NULL, artifact text NOT NULL, revision text NOT NULL,
                    agent text NOT NULL, run_id text NOT NULL, kind text NOT NULL, locator text NOT NULL,
                    field text NOT NULL, path jsonb NOT NULL,
                    PRIMARY KEY(tenant,artifact,revision),
                    FOREIGN KEY(tenant,artifact,revision) REFERENCES privacy_revisions(tenant,artifact,revision));
                CREATE TABLE IF NOT EXISTS privacy_runtime_erased(
                    tenant text NOT NULL, artifact text NOT NULL, revision text NOT NULL,
                    PRIMARY KEY(tenant,artifact,revision),
                    FOREIGN KEY(tenant,artifact,revision) REFERENCES privacy_runtime_fragments(tenant,artifact,revision));
            """)

    async def _run_origins(self, db, row):
        found = await (await db.execute(
            "SELECT tenant,origins FROM privacy_runtime_origins WHERE agent=%s AND run_id=%s",
            (row["agent"], row["id"]),
        )).fetchone()
        if found is None:
            return ()
        if found["tenant"] != row["tenant"]:
            raise PrivacyConflict("Run lineage crossed tenant authority")
        return _origins(found["origins"])

    async def _merge(self, db, row, incoming):
        merged = set(await self._run_origins(db, row)).union(incoming)
        if any(origin.tenant_id != row["tenant"] for origin in merged):
            raise PrivacyConflict("Run lineage crossed tenant authority")
        if merged:
            await db.execute("""
                INSERT INTO privacy_runtime_origins(agent,run_id,tenant,origins) VALUES(%s,%s,%s,%s)
                ON CONFLICT(agent,run_id) DO UPDATE SET origins=excluded.origins""",
                (row["agent"], row["id"], row["tenant"], Jsonb(_encoded(merged))))
        return tuple(merged)

    async def _requests(self, db, tenant):
        rows = await (await db.execute(
            "SELECT request,status FROM privacy_requests WHERE tenant=%s", (tenant,)
        )).fetchall()
        return [(_request(row["request"]), row["status"]) for row in rows]

    async def _guard(self, db, row, additional=()):
        origins = set(await self._run_origins(db, row)).union(additional)
        if origins:
            for request, _ in await self._requests(db, row["tenant"]):
                if request.operation == "redact" and any(request.matches(origin) for origin in origins):
                    raise PrivacyFence("Revoked run context cannot invoke or publish derived content")
        return tuple(origins)

    async def inherit(self, db, row, ancestors=(), *, record_input=False):
        # A queued turn can acquire protected history after admission. The
        # execution read below repeats this lineage check before model IO.
        current = await self._run_origins(db, row)
        related = await (await db.execute("""
            SELECT r.* FROM runs r JOIN privacy_runtime_origins p
                ON p.agent=r.agent AND p.run_id=r.id AND p.tenant=r.tenant
            WHERE r.agent=%s AND r.tenant=%s AND r.id<>%s
                AND ((r.session_id=%s AND r.ordinal<%s) OR r.id=ANY(%s))""",
            (row["agent"], row["tenant"], row["id"], row["session_id"], row["ordinal"], list(ancestors))
        )).fetchall()
        requests = await self._requests(db, row["tenant"]) if related else ()
        inherited = set()
        for prior in related:
            if prior["id"] in ancestors:
                await self._guard(db, prior)
            for origin in await self._run_origins(db, prior):
                covered = any(request.operation == "redact" and status == "complete" and request.matches(origin)
                              and (not request.subjects or bool(origin.subjects) and
                                   set(origin.subjects).issubset(request.subjects))
                              for request, status in requests)
                if not covered:
                    inherited.add(origin)
        if inherited:
            await self._guard(db, row, inherited)
            await self._merge(db, row, inherited)
            if record_input and row["context"]["author"]["kind"] == "agent":
                await self._record_fragment(db, row, "run", row["id"], "request", row["request"], ("input",),
                                            tuple(set(current).union(inherited)))

    @staticmethod
    def _checked_context(row, context):
        actual = row["context"]
        if ((row["agent"], row["tenant"], row["session_id"]) !=
                (context.agent_id, context.tenant_id, context.session_id)
                or actual.get("initiator") != asdict(context.initiator)
                or actual.get("authority") != asdict(context.authority)
                or actual.get("author") != asdict(context.author)
                or actual.get("audience") != [asdict(member) for member in context.audience]):
            raise PrivacyConflict("Privacy context does not identify this exact admitted run")

    async def origins_for_execution(self, context, run_id):
        async with self.runtime_store._privacy_db() as db:
            row = await self.runtime_store._run(db, run_id)
            self._checked_context(row, context)
            continuation = row["request"].get("continuation") or {}
            ancestors = [value for value in (row["parent_run_id"], continuation.get("previous_run_id"),
                                              continuation.get("handoff_run_id")) if value]
            if row["status"] in {"queued", "running"}:
                await self.inherit(db, row, ancestors)
            return await self._guard(db, row)

    async def validate_tool_admission(self, context, run_id, *, privacy_fenced=False):
        origins = await self.origins_for_execution(context, run_id)
        if origins and not privacy_fenced:
            raise PrivacyFence("This capability has no attested writer for protected-origin context")

    async def _record_fragment(self, db, row, kind, locator, field, root, path, origins):
        if not origins:
            return
        path = encode_path(path)
        # Exact identity includes the agent and run, including for global
        # PostgreSQL sequences. The artifact name contains no raw result.
        artifact = "pg-fragment/" + _digest((row["agent"], row["id"], kind, str(locator), field, path))
        digest = _digest(json_get(root, path))
        revision = ContentRevision(row["tenant"], artifact, digest, "postgres-runtime-ledger", digest)
        await self.ledger._record_transaction(db, revision, tuple(origins))
        await db.execute("""
            INSERT INTO privacy_runtime_fragments(tenant,artifact,revision,agent,run_id,kind,locator,field,path)
            VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING""",
            (revision.tenant_id, revision.artifact_id, revision.revision_id, row["agent"], row["id"],
             kind, str(locator), field, Jsonb(path)))

    async def begin_tool(self, context, run_id, call_id, binding, arguments, origins):
        if (not isinstance(origins, tuple) or not origins or len(origins) > 4096
                or any(not isinstance(origin, ContentOrigin) or origin.tenant_id != context.tenant_id for origin in origins)):
            raise PrivacyConflict("Invocation scope crossed the admitted tenant")
        async with self.runtime_store._privacy_db() as db:
            row = await self.runtime_store._owned(db, run_id)
            self._checked_context(row, context)
            await self._guard(db, row, origins)
            event = await self.runtime_store._begin_tool(db, row, call_id, binding, arguments)
            await self.record_invocation_intent(db, row, event, source_origins=origins)

    async def record_invocation_intent(self, db, row, event, *, source_origins=()):
        await self._guard(db, row, source_origins)
        arguments = await self._merge(db, row, source_origins)
        if not arguments:
            return
        call_id = event.payload["call_id"]
        await db.execute("""
            INSERT INTO privacy_runtime_intents(agent,run_id,call_id,source_origins,argument_origins)
                VALUES(%s,%s,%s,%s,%s)""",
            (row["agent"], row["id"], call_id, Jsonb(_encoded(source_origins)), Jsonb(_encoded(arguments))))
        await self._record_fragment(db, row, "tool", call_id, "intent", event.payload, ("arguments",), arguments)
        await self._record_fragment(db, row, "event", event.cursor, "payload", event.payload, ("arguments",), arguments)

    async def publish_tool_result(self, context, run_id, call_id, result, origins):
        # The result and every provenance fragment enter a single canonical
        # transaction. On a publication denial the intent still closes safely.
        owned = False
        try:
            async with self.runtime_store._privacy_db() as db:
                row = await self.runtime_store._owned(db, run_id)
                self._checked_context(row, context)
                call = await (await db.execute(
                    "SELECT id,intent FROM tool_calls WHERE agent=%s AND run_id=%s AND id=%s",
                    (row["agent"], row["id"], call_id)
                )).fetchone()
                if call is None:
                    raise LookupError("Missing invocation intent")
                owned = True
                await self.runtime_store._finish(db, row, call, result=result, provenance=origins)
        except (PrivacyConflict, PrivacyFence):
            if owned:
                await self.runtime_store.finish_tool(run_id, call_id, error=_FENCED_FAILURE)
            raise

    async def finish_tool_in_transaction(self, db, row, call, *, result=None, error=None, provenance=None):
        try:
            inherited = await self._guard(db, row)
        except PrivacyFence:
            if error is None:
                raise
            # The prior intent has its own recorded arguments. A terminal
            # neutral receipt must remain possible without a fresh copy.
            sanitized = {**call, "intent": {**call["intent"], "arguments": None}}
            return await self.runtime_store._write_tool_result(db, row, sanitized, error=_FENCED_FAILURE)

        intent = await (await db.execute("""
            SELECT source_origins,argument_origins FROM privacy_runtime_intents
            WHERE agent=%s AND run_id=%s AND call_id=%s""", (row["agent"], row["id"], call["id"]))).fetchone()
        source_origins = _origins(intent["source_origins"]) if intent else ()
        arguments = _origins(intent["argument_origins"]) if intent else ()
        partition = provenance if isinstance(provenance, ToolResultProvenance) else None
        declared = partition.origins if partition else provenance
        if declared is not None:
            if not isinstance(declared, tuple) or any(not isinstance(origin, ContentOrigin) for origin in declared):
                raise PrivacyConflict("Result provenance must be a trusted immutable origin tuple")
            admitted = {_scope(origin) for origin in source_origins}
            if admitted and any(_scope(origin) not in admitted for origin in declared):
                raise PrivacyConflict("Result provenance did not match the admitted invocation scope")
        if partition is not None:
            partition.validate_result(result, row["tenant"])
        fragments = ((fragment.path, fragment.origins) for fragment in partition.fragments) if partition else (
            ((), tuple(declared or source_origins or inherited)),
        )
        fragments = tuple(fragments)
        result_origins = set(origin for _, origins in fragments for origin in origins)
        await self._guard(db, row, result_origins)
        await self._merge(db, row, result_origins)
        event = await self.runtime_store._write_tool_result(db, row, call, result=result, error=error)
        field = "error" if error is not None else "result"
        if error is not None:
            fragments = (((), tuple(source_origins or inherited)),)
        if arguments:
            await self._record_fragment(db, row, "event", event.cursor, "payload", event.payload, ("arguments",), arguments)
        if any(origins for _, origins in fragments):
            message = await (await db.execute("""
                SELECT id FROM messages WHERE agent=%s AND run_id=%s AND call_id=%s AND role='tool'""",
                (row["agent"], row["id"], call["id"]))).fetchall()
            if len(message) != 1:
                raise PrivacyConflict("Provider result has no exact canonical message")
            root = error if error is not None else result
            for path, origins in fragments:
                await self._record_fragment(db, row, "tool", call["id"], field, root, path, origins)
                await self._record_fragment(db, row, "message", message[0]["id"], "body", root, path, origins)
                await self._record_fragment(db, row, "event", event.cursor, "payload", event.payload, (field, *path), origins)
        return event

    async def generated_message(self, db, row, identity, body):
        origins = await self._guard(db, row)
        await self._record_fragment(db, row, "message", identity, "body", body, (), origins)

    async def generated_event(self, db, event):
        row = await self.runtime_store._run(db, event.run_id)
        origins = await self._guard(db, row)
        await self._record_fragment(db, row, "event", event.cursor, "payload", event.payload, (), origins)

    async def terminal_output(self, db, row, status, output):
        try:
            await self._guard(db, row)
        except PrivacyFence:
            if status == "success":
                raise
            return None
        return output

    async def generated_output(self, db, row, output):
        origins = await self._guard(db, row)
        await self._record_fragment(db, row, "run", row["id"], "output", output, (), origins)

    async def sessions_for_request(self, request):
        if not isinstance(request, PrivacyRequest):
            raise ValueError("A typed authenticated privacy request is required")
        async with self.runtime_store._db() as db:
            rows = await (await db.execute("""
                SELECT DISTINCT p.origins,r.session_id FROM privacy_runtime_origins p
                    JOIN runs r ON r.agent=p.agent AND r.id=p.run_id AND r.tenant=p.tenant
                WHERE p.agent=%s AND p.tenant=%s""", (self.runtime_store.agent_id, request.tenant_id))).fetchall()
            return tuple(sorted({row["session_id"] for row in rows
                                 if any(request.matches(origin) for origin in _origins(row["origins"]))}))

    async def resource_for_revision(self, revision):
        from openagent_core.contracts import ResourceRef
        if not isinstance(revision, ContentRevision) or revision.sink_id != "postgres-runtime-ledger":
            raise PermissionError("Content resource is unavailable")
        async with self.runtime_store._db() as db:
            row = await (await db.execute("""
                SELECT r.session_id FROM privacy_runtime_fragments f JOIN privacy_revisions p
                    ON p.tenant=f.tenant AND p.artifact=f.artifact AND p.revision=f.revision
                    JOIN runs r ON r.agent=f.agent AND r.id=f.run_id AND r.tenant=f.tenant
                WHERE f.tenant=%s AND f.artifact=%s AND f.revision=%s AND p.digest=%s
                    AND p.sink=%s AND f.agent=%s""", (revision.tenant_id, revision.artifact_id, revision.revision_id,
                        revision.content_sha256, revision.sink_id, self.runtime_store.agent_id))).fetchone()
            if row is None:
                raise PermissionError("Content resource is unavailable")
            return ResourceRef("session", revision.tenant_id, row["session_id"])


class PostgresRuntimeContentPrivacySink:
    """Exact revision CAS of public PostgreSQL run-ledger fragments.

    Host-owned backups, provider copies and derived content in other stores are
    separate canonical sinks and coverage obligations.
    """
    sink_id = "postgres-runtime-ledger"

    def __init__(self, runtime_store, ledger: PostgresContentPrivacyStore, *, export=None):
        if ledger.runtime_store is not runtime_store:
            raise ValueError("Canonical content and provenance must share one transaction database")
        self.runtime_store, self.ledger, self.export = runtime_store, ledger, export

    @staticmethod
    def _location(node):
        kind, field = node["kind"], node["field"]
        if kind not in _FIELDS or field not in _FIELDS[kind][2]:
            raise PrivacyConflict("Invalid canonical fragment locator")
        table, key, _ = _FIELDS[kind]
        if kind == "run" and node["locator"] != node["run_id"]:
            raise PrivacyConflict("Invalid canonical run locator")
        locator = int(node["locator"]) if kind == "event" else node["locator"]
        return table, key, field, locator

    async def apply(self, request, revision):
        if revision.sink_id != self.sink_id or revision.tenant_id != request.tenant_id:
            return "conflict"
        content = None
        async with self.ledger._locked_db() as db:
            persisted = await (await db.execute("SELECT request FROM privacy_requests WHERE id=%s",
                                                (request.request_id,))).fetchone()
            if persisted is None or _json(persisted["request"]) != _json(asdict(request)):
                return "conflict"
            node = await (await db.execute("""
                SELECT f.*,r.origins,r.digest FROM privacy_runtime_fragments f JOIN privacy_revisions r
                    ON r.tenant=f.tenant AND r.artifact=f.artifact AND r.revision=f.revision
                WHERE f.tenant=%s AND f.artifact=%s AND f.revision=%s AND r.sink=%s""",
                (revision.tenant_id, revision.artifact_id, revision.revision_id, self.sink_id))).fetchone()
            if node is None or node["digest"] != revision.content_sha256 or node["agent"] != self.runtime_store.agent_id:
                return "conflict"
            origins = _origins(node["origins"])
            if not origins or any(not request.matches(origin) for origin in origins):
                return "conflict"
            if request.subjects and any(not origin.subjects or not set(origin.subjects).issubset(request.subjects)
                                        for origin in origins):
                return "conflict"
            marker = await (await db.execute("""
                SELECT 1 FROM privacy_runtime_erased WHERE tenant=%s AND artifact=%s AND revision=%s""",
                (revision.tenant_id, revision.artifact_id, revision.revision_id))).fetchone()
            table, key, field, locator = self._location(node)
            if table == "runs":
                select = sql.SQL("SELECT x.{} AS value FROM runs x WHERE x.agent=%s AND x.id=%s AND x.tenant=%s FOR UPDATE OF x").format(
                    sql.Identifier(field))
                values = (node["agent"], node["run_id"], node["tenant"])
            else:
                select = sql.SQL("""SELECT x.{} AS value FROM {} x JOIN runs r ON r.agent=x.agent AND r.id=x.run_id
                    WHERE x.agent=%s AND x.run_id=%s AND x.{}=%s AND r.tenant=%s FOR UPDATE OF x""").format(
                    sql.Identifier(field), sql.Identifier(table), sql.Identifier(key))
                values = (node["agent"], node["run_id"], locator, node["tenant"])
            canonical = await (await db.execute(select, values)).fetchone()
            if marker or canonical is None:
                if request.operation == "redact":
                    return "complete"
                content = b""
            else:
                root, path = canonical["value"], tuple(node["path"])
                try:
                    fragment = json_get(root, path)
                    if _digest(fragment) != revision.content_sha256:
                        return "conflict"
                    if request.operation == "export":
                        content = _json(fragment).encode()
                    else:
                        replacement = json_replace(root, path, _ERASED if table == "events" and not path else None)
                        if table == "runs":
                            update = sql.SQL("UPDATE runs SET {}=%s WHERE agent=%s AND id=%s AND tenant=%s").format(
                                sql.Identifier(field))
                        else:
                            update = sql.SQL("UPDATE {} SET {}=%s WHERE agent=%s AND run_id=%s AND {}=%s").format(
                                sql.Identifier(table), sql.Identifier(field), sql.Identifier(key))
                            values = values[:-1]  # The selected row is locked with the exact tenant join.
                        changed = await db.execute(update, (Jsonb(replacement), *values))
                        if changed.rowcount != 1:
                            raise PrivacyConflict("Canonical fragment changed during erasure")
                        await db.execute("""
                            INSERT INTO privacy_runtime_erased VALUES(%s,%s,%s) ON CONFLICT DO NOTHING""",
                            (revision.tenant_id, revision.artifact_id, revision.revision_id))
                        return "complete"
                except (ValueError, KeyError, IndexError, TypeError):
                    return "conflict"
        if self.export is None:
            return "conflict"
        await self.export(request, revision, content)
        return "complete"
