"""PostgreSQL provenance metadata and leased privacy requests.

The ledger shares a canonical runtime database and transaction ownership.
Hosts still bind verified provenance writers and canonical sinks explicitly.
"""
from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from dataclasses import asdict
import inspect
import json
from uuid import uuid4

from psycopg.types.json import Jsonb

from openagent_core.content_privacy import (
    ContentOrigin, ContentRevision, PrivacyConflict, PrivacyFence,
    PrivacyProgress, PrivacyRequest, REQUIRED_CONTENT_SURFACES,
)
from openagent_core.persistence import run_sync


def _json(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)


def _origin(value):
    return ContentOrigin(**{**value, "subjects": tuple(value["subjects"])})


def _request(value):
    return PrivacyRequest(**{**value, "subjects": tuple(value["subjects"])})


class PostgresContentPrivacyStore:
    """Immutable metadata and retirement fences in a PostgresRuntimeStore.

    Start the runtime store, initialize the ledger, and bind the canonical
    writers before admitting protected data. The host supplies sink coverage.
    """

    def __init__(self, runtime_store, *, required_surfaces=REQUIRED_CONTENT_SURFACES,
                 lease_ms: int = 60_000):
        self.runtime_store = runtime_store
        self.required_surfaces = frozenset(required_surfaces)
        if not self.required_surfaces or not all(isinstance(s, str) and s for s in self.required_surfaces):
            raise ValueError("Explicit content coverage is required")
        if type(lease_ms) is not int or lease_ms < 1000:
            raise ValueError("Privacy worker lease must be at least one second")
        self.lease_ms = lease_ms
        self._lock_key = "openagent:content-privacy:" + runtime_store.schema

    @asynccontextmanager
    async def _locked_db(self):
        async with self.runtime_store._db() as db:
            await self._lock(db)
            yield db

    async def _lock(self, db):
        # Same transaction and schema for all workers, including canonical
        # publishers. A revocation cannot race a lineage publication.
        await db.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s,0))", (self._lock_key,))

    async def initialize(self):
        async with self._locked_db() as db:
            await db.execute("""
                CREATE TABLE IF NOT EXISTS privacy_configuration(
                    id integer PRIMARY KEY CHECK(id=1), surfaces jsonb NOT NULL);
                CREATE TABLE IF NOT EXISTS privacy_revisions(
                    tenant text NOT NULL, artifact text NOT NULL, revision text NOT NULL,
                    sink text NOT NULL, digest text NOT NULL, origins jsonb NOT NULL,
                    parents jsonb NOT NULL, ordinal bigint GENERATED ALWAYS AS IDENTITY,
                    PRIMARY KEY(tenant,artifact,revision));
                CREATE TABLE IF NOT EXISTS privacy_requests(
                    id text PRIMARY KEY, tenant text NOT NULL, request jsonb NOT NULL,
                    status text NOT NULL, lease text, lease_until timestamptz, reason text,
                    CHECK(status IN ('pending','processing','blocked','complete')));
                CREATE INDEX IF NOT EXISTS privacy_requests_tenant ON privacy_requests(tenant);
                CREATE TABLE IF NOT EXISTS privacy_targets(
                    request_id text NOT NULL REFERENCES privacy_requests(id),
                    tenant text NOT NULL, artifact text NOT NULL, revision text NOT NULL,
                    complete boolean NOT NULL DEFAULT false,
                    PRIMARY KEY(request_id,tenant,artifact,revision),
                    FOREIGN KEY(tenant,artifact,revision) REFERENCES privacy_revisions(tenant,artifact,revision));
            """)
            surfaces = sorted(self.required_surfaces)
            previous = await (await db.execute("SELECT surfaces FROM privacy_configuration WHERE id=1")).fetchone()
            if previous is not None and previous["surfaces"] != surfaces:
                raise PrivacyConflict("Required privacy coverage cannot change silently")
            if previous is None:
                await db.execute("INSERT INTO privacy_configuration VALUES(1,%s)", (Jsonb(surfaces),))

    async def record(self, revision, *, origins=(), parents=()):
        async with self.runtime_store._db() as db:
            await self._record_transaction(db, revision, origins, parents)

    async def _record_transaction(self, db, revision, origins=(), parents=()):
        """Join a canonical writer's transaction; retain the fence until commit."""
        if not isinstance(revision, ContentRevision) or not isinstance(origins, tuple) or not isinstance(parents, tuple):
            raise ValueError("Typed immutable provenance required")
        if len(origins) > 4096 or len(parents) > 4096 or any(not isinstance(o, ContentOrigin) for o in origins):
            raise ValueError("Bounded provenance required")
        await self._lock(db)
        inherited = set(origins)
        for parent in parents:
            if not isinstance(parent, tuple) or len(parent) != 2 or parent == (revision.artifact_id, revision.revision_id):
                raise ValueError("Invalid parent revision")
            previous = await (await db.execute(
                "SELECT origins FROM privacy_revisions WHERE tenant=%s AND artifact=%s AND revision=%s",
                (revision.tenant_id, *parent),
            )).fetchone()
            if previous is None:
                raise PrivacyConflict("Parent revision is untracked or belongs to another tenant")
            inherited.update(_origin(value) for value in previous["origins"])
        if any(origin.tenant_id != revision.tenant_id for origin in inherited):
            raise PrivacyConflict("Cross-tenant provenance is forbidden")

        requests = await (await db.execute(
            "SELECT request FROM privacy_requests WHERE tenant=%s", (revision.tenant_id,)
        )).fetchall()
        for row in requests:
            request = _request(row["request"])
            if request.operation == "redact" and any(request.matches(origin) for origin in inherited):
                raise PrivacyFence("Revoked origin cannot publish derived content")
        encoded = sorted((asdict(origin) for origin in inherited), key=_json)
        parent_values = sorted(set(parents))
        identity = (revision.tenant_id, revision.artifact_id, revision.revision_id)
        previous = await (await db.execute(
            "SELECT sink,digest,origins,parents FROM privacy_revisions WHERE tenant=%s AND artifact=%s AND revision=%s",
            identity,
        )).fetchone()
        if previous is not None:
            if (previous["sink"], previous["digest"], _json(previous["origins"]), _json(previous["parents"])) != (
                revision.sink_id, revision.content_sha256, _json(encoded), _json(parent_values)
            ):
                raise PrivacyConflict("Revision metadata is immutable")
            return
        await db.execute(
            "INSERT INTO privacy_revisions(tenant,artifact,revision,sink,digest,origins,parents) VALUES(%s,%s,%s,%s,%s,%s,%s)",
            (*identity, revision.sink_id, revision.content_sha256, Jsonb(encoded), Jsonb(parent_values)),
        )

    async def publish(self, revision, *, publish, origins=(), parents=()):
        if not isinstance(revision, ContentRevision) or not callable(publish) or inspect.iscoroutinefunction(publish):
            raise ValueError("Typed revision and synchronous canonical publication required")
        async with self._locked_db() as db:
            previous = await (await db.execute(
                "SELECT 1 FROM privacy_revisions WHERE tenant=%s AND artifact=%s AND revision=%s",
                (revision.tenant_id, revision.artifact_id, revision.revision_id),
            )).fetchone()
            if not previous:
                raise PrivacyConflict("External publication requires a durable recorded recovery intent")
            await self._record_transaction(db, revision, origins, parents)
            # Drain a started external synchronous writer before cancellation
            # can release the database transaction and its revocation fence.
            result = await run_sync(publish)
            if inspect.isawaitable(result):
                if inspect.iscoroutine(result):
                    result.close()
                raise ValueError("Canonical publication cannot return an awaitable")

    async def enqueue(self, request):
        if not isinstance(request, PrivacyRequest):
            raise ValueError("A typed provider-authenticated privacy request is required")
        encoded = asdict(request)
        async with self._locked_db() as db:
            previous = await (await db.execute(
                "SELECT request FROM privacy_requests WHERE id=%s", (request.request_id,)
            )).fetchone()
            if previous is not None:
                if _json(previous["request"]) != _json(encoded):
                    raise PrivacyConflict("Request identity was reused for another scope")
            else:
                await db.execute(
                    "INSERT INTO privacy_requests(id,tenant,request,status) VALUES(%s,%s,%s,'pending')",
                    (request.request_id, request.tenant_id, Jsonb(encoded)),
                )
                rows = await (await db.execute(
                    "SELECT tenant,artifact,revision,origins FROM privacy_revisions WHERE tenant=%s",
                    (request.tenant_id,),
                )).fetchall()
                for row in rows:
                    if any(request.matches(_origin(value)) for value in row["origins"]):
                        await db.execute(
                            "INSERT INTO privacy_targets(request_id,tenant,artifact,revision) VALUES(%s,%s,%s,%s)",
                            (request.request_id, row["tenant"], row["artifact"], row["revision"]),
                        )
            return await self._progress(db, request.request_id)

    async def progress(self, request_id):
        async with self.runtime_store._db() as db:
            return await self._progress(db, request_id)

    async def completed_redaction(self, request: PrivacyRequest, *,
                                  required_surfaces: frozenset[str]) -> PrivacyProgress | None:
        """Check the durable scope, policy and targets in a single read-only snapshot."""
        if not isinstance(request, PrivacyRequest) or request.operation != "redact":
            raise ValueError("An exact redaction request is required")
        if (not isinstance(required_surfaces, frozenset) or not required_surfaces
                or not all(isinstance(surface, str) and surface for surface in required_surfaces)):
            raise ValueError("Explicit immutable privacy coverage is required")
        if not required_surfaces <= self.required_surfaces:
            return None
        async with self.runtime_store._db() as db:
            await db.execute("SET TRANSACTION READ ONLY")
            row = await (await db.execute("""
                SELECT c.surfaces, r.id, r.tenant, r.request, r.status, r.reason, r.lease, r.lease_until,
                       t.total, t.finished
                FROM privacy_configuration c
                LEFT JOIN privacy_requests r ON r.id=%s
                LEFT JOIN LATERAL (
                    SELECT count(*) AS total,
                           count(*) FILTER (WHERE complete AND tenant=%s) AS finished
                    FROM privacy_targets WHERE request_id=r.id
                ) t ON true
                WHERE c.id=1""", (request.request_id, request.tenant_id))).fetchone()
        if row is None or row["surfaces"] != sorted(self.required_surfaces):
            raise PrivacyConflict("Privacy coverage does not match the host ledger")
        if row["id"] is None:
            return None
        if row["tenant"] != request.tenant_id or _json(row["request"]) != _json(asdict(request)):
            raise PrivacyConflict("Request identity was reused for another scope")
        if (row["status"] != "complete" or row["reason"] is not None
                or row["lease"] is not None or row["lease_until"] is not None
                or row["total"] != row["finished"]):
            return None
        return PrivacyProgress(request.request_id, "complete", row["finished"], 0)

    @staticmethod
    async def _progress(db, request_id):
        row = await (await db.execute("""
            SELECT r.status,r.reason,
                (SELECT count(*) FROM privacy_targets t WHERE t.request_id=r.id AND t.complete) AS completed,
                (SELECT count(*) FROM privacy_targets t WHERE t.request_id=r.id AND NOT t.complete) AS remaining
            FROM privacy_requests r WHERE r.id=%s""", (request_id,))).fetchone()
        if row is None:
            raise LookupError(request_id)
        return PrivacyProgress(request_id, row["status"], row["completed"], row["remaining"], row["reason"])

    async def _claim(self, request_id, covered):
        async with self._locked_db() as db:
            row = await (await db.execute("""
                SELECT request,status,COALESCE(lease_until>clock_timestamp(),false) AS leased
                FROM privacy_requests WHERE id=%s""", (request_id,))).fetchone()
            if row is None:
                raise LookupError(request_id)
            if row["status"] == "complete" or row["leased"]:
                return None
            if self.required_surfaces - covered:
                await db.execute("""
                    UPDATE privacy_requests SET status='blocked',reason='coverage_incomplete',lease=NULL,lease_until=NULL
                    WHERE id=%s""", (request_id,))
                return None
            request = _request(row["request"])
            targets = await (await db.execute("""
                SELECT r.* FROM privacy_targets t JOIN privacy_revisions r
                    ON (t.tenant=r.tenant AND t.artifact=r.artifact AND t.revision=r.revision)
                WHERE t.request_id=%s AND NOT t.complete ORDER BY t.artifact,r.ordinal DESC""", (request_id,))).fetchall()
            if request.subjects and any(
                not origin.subjects and request.matches(origin)
                for target in targets for origin in (_origin(value) for value in target["origins"])
            ):
                await db.execute("""
                    UPDATE privacy_requests SET status='blocked',reason='subject_scope_unknown',lease=NULL,lease_until=NULL
                    WHERE id=%s""", (request_id,))
                return None
            token = uuid4().hex
            await db.execute("""
                UPDATE privacy_requests SET status='processing',reason=NULL,lease=%s,
                    lease_until=clock_timestamp()+%s*interval '1 millisecond'
                WHERE id=%s""", (token, self.lease_ms, request_id))
            revisions = tuple(ContentRevision(
                target["tenant"], target["artifact"], target["revision"], target["sink"], target["digest"]
            ) for target in targets)
            return request, token, revisions

    async def _finish_revision(self, request_id, token, revision):
        async with self._locked_db() as db:
            lease = await db.execute("""
                UPDATE privacy_requests SET lease_until=clock_timestamp()+%s*interval '1 millisecond'
                WHERE id=%s AND lease=%s AND lease_until>clock_timestamp()""", (self.lease_ms, request_id, token))
            if lease.rowcount != 1:
                return False
            target = await db.execute("""
                UPDATE privacy_targets SET complete=true
                WHERE request_id=%s AND tenant=%s AND artifact=%s AND revision=%s""",
                (request_id, revision.tenant_id, revision.artifact_id, revision.revision_id),
            )
            if target.rowcount != 1:
                raise PrivacyConflict("Exact request revision is missing")
            return True

    async def _finish_job(self, request_id, token, reason):
        async with self._locked_db() as db:
            progress = await self._progress(db, request_id)
            complete = reason is None and progress.remaining_revisions == 0
            await db.execute("""
                UPDATE privacy_requests SET status=%s,reason=%s,lease=NULL,lease_until=NULL
                WHERE id=%s AND lease=%s AND lease_until>clock_timestamp()""",
                ("complete" if complete else "blocked",
                 reason or (None if complete else "retry_required"), request_id, token),
            )
            return await self._progress(db, request_id)

    async def process(self, request_id, sinks, *, covered_surfaces):
        if not isinstance(covered_surfaces, frozenset):
            raise ValueError("Coverage must be an immutable host attestation")
        bindings = {sink.sink_id: sink for sink in sinks}
        if len(bindings) != len(sinks):
            raise ValueError("Canonical sink identities must be unique")
        claim = await self._claim(request_id, covered_surfaces)
        if claim is None:
            return await self.progress(request_id)
        request, token, revisions = claim
        reason = None
        try:
            for revision in revisions:
                sink = bindings.get(revision.sink_id)
                if sink is None:
                    reason = "sink_unavailable"
                    break
                if await sink.apply(request, revision) != "complete":
                    reason = "revision_conflict"
                    break
                if not await self._finish_revision(request_id, token, revision):
                    return await self.progress(request_id)
        except asyncio.CancelledError:
            raise
        except Exception:
            reason = "sink_failed"
        return await self._finish_job(request_id, token, reason)
