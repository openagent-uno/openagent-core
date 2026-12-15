"""MongoDB-backed canonical run ledger."""

from __future__ import annotations

import asyncio
import json
from dataclasses import asdict
import logging
from uuid import NAMESPACE_URL, uuid4, uuid5

from bson.errors import BSONError
from pymongo import ReturnDocument, timeout
from pymongo.errors import (
    ConnectionFailure,
    DocumentTooLarge,
    OperationFailure,
    PyMongoError,
)

from openagent_core.contracts import (
    AcceptedRunRequest,
    IdempotencyConflict,
    PrincipalRef,
    RunEvent,
    RunRecord,
    RunRequest,
    SessionRef,
    TERMINAL_STATUSES,
    WITHDRAWN_BEFORE_START,
    WorkerLeaseExpired,
    canonical_json,
)

from openagent_core.runtime import current_run_id

from .db import MongoTransactions, message_body, now_ms, principal_keys, stable_key
from .sessions import MongoSessions

logger = logging.getLogger(__name__)
ACTIVE = ("queued", "running")
# The server can reject either the BSON payload or the resulting
# document after an update. Both are definitive size failures.
BSON_SIZE_FAILURES = frozenset({10334, 17419})


def _record(row):
    return RunRecord(
        row["id"],
        row["session_id"],
        row["tenant"],
        row["status"],
        row["digest"],
        json.loads(row.get("output_json") or "null"),
        row["cancel_requested"],
        row.get("parent_run_id"),
    )


class MongoRuntimeStore(MongoSessions, MongoTransactions):
    """One agent namespace, with durable ownership per worker.

    The host owns the AsyncMongoClient. Closing a store releases its worker
    lease without affecting other stores using that client.
    """

    def __init__(self, database, *, agent_id: str, lease_seconds: int = 30):
        if not isinstance(agent_id, str) or not agent_id.strip():
            raise ValueError("A MongoDB runtime store requires an agent ID")
        if type(lease_seconds) is not int or not 3 <= lease_seconds <= 3600:
            raise ValueError("Invalid worker lease")
        super().__init__(database)
        self.agent_id, self.lease_seconds = agent_id, lease_seconds
        self.worker = None
        self._retiring = False
        self._tasks = ()
        self._executing: dict[str, asyncio.Task] = {}
        self._runs = self.database["oa_runtime_runs"]
        self._sessions = self.database["oa_runtime_sessions"]
        self._messages = self.database["oa_runtime_messages"]
        self._events = self.database["oa_runtime_events"]
        self._calls = self.database["oa_runtime_tools"]
        self._workers = self.database["oa_runtime_workers"]
        self._keys = self.database["oa_runtime_admission_keys"]

    async def start(self):
        if self.worker is not None:
            return
        await self.check_topology()
        await self._build_indexes()
        worker = uuid4().hex
        heartbeat_sent = asyncio.get_running_loop().time()
        await self._workers.update_one(
            {"_id": worker},
            [
                {
                    "$set": {
                        "agent": {"$literal": self.agent_id},
                        "expires": self._expiry(),
                    }
                }
            ],
            upsert=True,
        )
        self.worker = worker
        self._retiring = False
        self._heartbeat_sent = heartbeat_sent
        self._tasks = (
            asyncio.create_task(self._renew(), name="openagent-mongo-lease"),
            asyncio.create_task(self._maintain(), name="openagent-mongo-recovery"),
        )

    async def _build_indexes(self):
        await self._runs.create_index(
            [("agent", 1), ("session_id", 1), ("request_key", 1)], unique=True
        )
        await self._runs.create_index(
            [("agent", 1), ("session_id", 1), ("status", 1), ("ordinal", 1)]
        )
        await self._runs.create_index(
            [("agent", 1), ("worker", 1), ("status", 1), ("cancel_requested", 1)]
        )
        await self._runs.create_index([("agent", 1), ("parent_run_id", 1)])
        await self._sessions.create_index(
            [
                ("agent", 1),
                ("tenant", 1),
                ("authority", 1),
                ("last_activity_at_ms", -1),
                ("id", -1),
            ]
        )
        await self._messages.create_index(
            [("agent", 1), ("session_id", 1), ("sequence", 1)], unique=True
        )
        await self._messages.create_index(
            [("agent", 1), ("run_id", 1), ("sequence", 1)]
        )
        await self._events.create_index(
            [("agent", 1), ("run_id", 1), ("cursor", 1)], unique=True
        )
        await self._events.create_index([("agent", 1), ("session_id", 1)])
        await self._calls.create_index([("agent", 1), ("run_id", 1), ("finished", 1)])
        await self._calls.create_index(
            [("agent", 1), ("session_id", 1), ("invocation_id", 1)]
        )
        await self._keys.create_index([("agent", 1), ("session_id", 1)])
        await self._workers.create_index([("agent", 1), ("expires", 1)])

    def _expiry(self):
        return {
            "$dateAdd": {
                "startDate": "$$NOW",
                "unit": "second",
                "amount": self.lease_seconds,
            }
        }

    def _live_worker(self):
        return {
            "_id": self.worker,
            "agent": self.agent_id,
            "$expr": {"$gt": ["$expires", "$$NOW"]},
        }

    def _stop_executing(self):
        for task in tuple(self._executing.values()):
            task.cancel()

    async def _renew(self):
        interval = self.lease_seconds / 3
        loop = asyncio.get_running_loop()
        warned = False
        while True:
            await asyncio.sleep(interval)
            sent = loop.time()
            try:
                with timeout(interval):
                    renewed = await self._workers.update_one(
                        self._live_worker(),
                        [{"$set": {"expires": self._expiry()}}],
                    )
                if not renewed.matched_count:
                    self._stop_executing()
                    return
                self._heartbeat_sent = sent
                warned = False
            except PyMongoError as error:
                if not warned:
                    logger.warning(
                        "MongoDB worker lease renewal failed (%s)", type(error).__name__
                    )
                    warned = True
                if loop.time() >= self._heartbeat_sent + self.lease_seconds:
                    self._stop_executing()

    async def _maintain(self):
        warned = False
        while True:
            await asyncio.sleep(min(1, self.lease_seconds / 3))
            try:
                if self._executing:
                    requests = self._runs.find(
                        {
                            "agent": self.agent_id,
                            "worker": self.worker,
                            "status": "running",
                            "cancel_requested": True,
                        },
                        {"id": 1},
                    )
                    async for request in requests:
                        task = self._executing.get(request["id"])
                        if task is not None and not task.cancelling():
                            task.cancel()
                await self.recover()
                warned = False
            except PyMongoError as error:
                if not warned:
                    logger.warning(
                        "MongoDB worker recovery failed (%s)", type(error).__name__
                    )
                    warned = True
            except WorkerLeaseExpired:
                self._stop_executing()
                return

    async def worker_lease_ready(self):
        return (
            self.worker is not None
            and not self._retiring
            and await self._workers.find_one(self._live_worker(), {"_id": 1})
            is not None
        )

    async def close(self):
        if self.worker is None:
            return
        for task in self._tasks:
            task.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)
        self._tasks = ()
        worker, self.worker = self.worker, None
        await self._workers.update_one(
            {"_id": worker, "agent": self.agent_id}, {"$currentDate": {"expires": True}}
        )

    async def _fence(self, session):
        if self._retiring:
            raise WorkerLeaseExpired("Worker is retiring after an uncertain admission")
        # An update takes the write lock so a competing lease revocation
        # cannot commit between a snapshot check and the ledger write.
        result = await self._workers.update_one(
            self._live_worker(), {"$inc": {"fence": 1}}, session=session
        )
        if not result.matched_count:
            raise WorkerLeaseExpired("Worker lease expired")

    def _identity(self, ident):
        if not isinstance(ident, str) or not ident:
            raise ValueError("Expected a stable identifier")
        return {"_id": stable_key(self.agent_id, ident), "agent": self.agent_id}

    async def _run(self, ident, session=None):
        row = await self._runs.find_one(self._identity(ident), session=session)
        if row is None:
            raise LookupError(ident)
        return row

    async def _owned(self, ident, session):
        await self._fence(session)
        row = await self._run(ident, session)
        if row["worker"] != self.worker or row["status"] not in ACTIVE:
            raise WorkerLeaseExpired("This run has lost write authority")
        return row

    async def _admission_key(self, ident, session):
        return await self._keys.find_one_and_update(
            self._identity(ident),
            {"$inc": {"version": 1}},
            upsert=True,
            return_document=ReturnDocument.AFTER,
            session=session,
        )

    async def _update_run(self, row, fields, session):
        return await self._runs.find_one_and_update(
            {"_id": row["_id"]},
            {"$set": fields},
            return_document=ReturnDocument.AFTER,
            session=session,
        )

    async def _event(self, ident, kind, payload, session):
        row = await self._runs.find_one_and_update(
            self._identity(ident),
            {"$inc": {"cursor": 1}},
            return_document=ReturnDocument.AFTER,
            projection={"cursor": 1, "session_id": 1},
            session=session,
        )
        cursor = row["cursor"]
        await self._events.insert_one(
            dict(
                agent=self.agent_id,
                session_id=row["session_id"],
                run_id=ident,
                cursor=cursor,
                kind=kind,
                payload_json=canonical_json(dict(payload)),
                is_final=kind == "run.stream" and payload.get("kind") == "done",
                privacy_redacted=payload.get("privacy_redacted") is True,
                tool_outcome=payload["status"]
                if kind == "tool.completed"
                and payload.get("status") in ("success", "error")
                else None,
            ),
            session=session,
        )
        return RunEvent(cursor, ident, kind, payload)

    async def _message(
        self, row, role, author, body, session, *, call_id=None, status="complete"
    ):
        identity = self._identity(row["session_id"])
        stamp = now_ms()
        owner = await self._sessions.find_one_and_update(
            identity,
            {
                "$inc": {"sequence": 1},
                "$max": {"last_activity_at_ms": stamp, "updated_at_ms": stamp},
            },
            return_document=ReturnDocument.AFTER,
            projection={"sequence": 1},
            session=session,
        )
        await self._messages.insert_one(
            dict(
                agent=self.agent_id,
                tenant=row["tenant"],
                session_id=row["session_id"],
                run_id=row["id"],
                ordinal=row["ordinal"],
                members=row["members"],
                id=uuid4().hex,
                sequence=owner["sequence"],
                role=role,
                author=author.key,
                author_kind=author.kind,
                **message_body(body),
                created_at_ms=stamp,
                call_id=call_id,
                status=status,
            ),
            session=session,
        )

    def _agent(self, row):
        return PrincipalRef(row["authority"], row["tenant"], self.agent_id, "agent")

    async def accept(self, request, context):
        return await self.accept_with_profile(request, context, None)

    async def accept_with_profile(self, request, context, profile):
        if type(request) is not RunRequest:
            raise ValueError("Expected an ordinary RunRequest")
        if (
            request.session_id != context.session_id
            or context.agent_id != self.agent_id
        ):
            raise ValueError("Mismatched execution context")
        digest = request.fingerprint(context)
        attempt = uuid4().hex
        members = principal_keys(context)
        snapshot = context.snapshot()
        snapshot.pop("capabilities")

        async def admit(session):
            await self._fence(session)
            key = await self._admission_key(request.run_id, session)
            rows = await self._runs.find(
                {
                    "agent": self.agent_id,
                    "$or": [
                        {"_id": key["_id"]},
                        {
                            "session_id": request.session_id,
                            "request_key": request.idempotency_key,
                        },
                    ],
                },
                session=session,
            ).to_list(2)
            if rows:
                if (
                    len(rows) != 1
                    or rows[0]["id"] != request.run_id
                    or rows[0]["digest"] != digest
                ):
                    raise IdempotencyConflict(
                        "Different request or authority already admitted"
                    )
                return _record(rows[0]), False
            if key.get("retired"):
                raise IdempotencyConflict("Run identifier belongs to a purged session")
            parent_ref, sources = None, []
            if context.parent_run_id:
                parent = await self._run(context.parent_run_id, session)
                self._check_run(parent, context, require_session=False)
                if (
                    parent["session_id"] == request.session_id
                    or parent["status"] != "running"
                ):
                    raise PermissionError("Parent is unavailable")
                parent_ref = SessionRef(
                    context.authority.authority,
                    context.tenant_id,
                    self.agent_id,
                    parent["session_id"],
                )
                sources = parent["document_sources"]
            owner = await self._ensure_session(
                request.session_id, context, session, parent=parent_ref
            )
            if parent_ref and owner["parent_id"] != parent_ref.session_id:
                raise IdempotencyConflict("Session belongs to a different parent")
            if owner["archived"]:
                raise ValueError("Restore the archived session before starting a run")
            reserved = key.get("reservation")
            if reserved is not None and (
                reserved["tenant"] != context.tenant_id
                or reserved["authority"] != context.authority.authority
                or key["session_id"] != context.session_id
                or not set(members).issubset(reserved["members"])
            ):
                raise IdempotencyConflict("Foreign cancellation reservation")
            updated = await self._sessions.find_one_and_update(
                {"_id": owner["_id"]},
                {"$inc": {"ordinal": 1}},
                return_document=ReturnDocument.AFTER,
                projection={"ordinal": 1},
                session=session,
            )
            status = "cancelled" if reserved is not None else "queued"
            row = dict(
                _id=key["_id"],
                agent=self.agent_id,
                id=request.run_id,
                session_id=request.session_id,
                tenant=context.tenant_id,
                authority=context.authority.authority,
                members=members,
                digest=digest,
                request_key=request.idempotency_key,
                admission_attempt=attempt,
                request_json=canonical_json(asdict(request)),
                context=snapshot,
                worker=self.worker,
                status=status,
                cancel_requested=reserved is not None,
                parent_run_id=context.parent_run_id,
                cursor=0,
                ordinal=updated["ordinal"],
                document_sources=sources,
            )
            await self._keys.update_one(
                {"_id": key["_id"]},
                {"$set": {"session_id": request.session_id}},
                session=session,
            )
            await self._runs.insert_one(row, session=session)
            await self._message(row, "user", context.author, request.input, session)
            await self._event(
                request.run_id,
                "run.accepted",
                dict(status=status, request_digest=digest),
                session,
            )
            if profile is not None and reserved is None:
                await self._event(request.run_id, "run.profile", profile, session)
            return _record(row), reserved is None

        try:
            return await self.transact(admit)
        except PyMongoError as error:
            if not (
                isinstance(error, ConnectionFailure)
                or error.timeout
                or error.has_error_label("UnknownTransactionCommitResult")
            ):
                raise
            receipt = await self._reconcile_admission(request, digest, attempt)
            if receipt is not None:
                return receipt
            await self._retire_uncertain_worker()
            raise

    async def _reconcile_admission(self, request, digest, attempt):
        try:
            with timeout(3):
                row = await self._runs.find_one(self._identity(request.run_id))
                if row is None:
                    return None
                if row["digest"] != digest:
                    raise IdempotencyConflict(
                        "Different request or authority already admitted"
                    )
                if row["admission_attempt"] != attempt or row["status"] != "queued":
                    return _record(row), False
                if row["worker"] == self.worker and await self.worker_lease_ready():
                    return _record(row), True
        except PyMongoError:
            return None
        return None

    async def _retire_uncertain_worker(self):
        # A late commit can leave a queued run with no local task. Stop
        # renewing this worker so another worker can withdraw the claim.
        if self._retiring:
            return
        self._retiring = True
        heartbeat = self._tasks[0]
        heartbeat.cancel()
        await asyncio.gather(heartbeat, return_exceptions=True)
        self._stop_executing()
        try:
            with timeout(3):
                await self._workers.update_one(
                    {"_id": self.worker, "agent": self.agent_id},
                    {"$currentDate": {"expires": True}},
                )
        except PyMongoError:
            logger.warning("MongoDB worker retirement will use lease expiry")

    async def get(self, run_id):
        key = self._identity(run_id)
        row = await self._runs.find_one(key)
        if row is not None:
            return _record(row)
        reserved = await self._keys.find_one({**key, "reservation": {"$exists": True}})
        if reserved is not None:
            return RunRecord(
                run_id,
                reserved["session_id"],
                reserved["reservation"]["tenant"],
                "cancelled",
                "",
                cancel_requested=True,
            )
        return None

    def _check_run(self, row, context, *, require_session=True):
        if (
            context.agent_id != self.agent_id
            or row["tenant"] != context.tenant_id
            or row["authority"] != context.authority.authority
            or require_session
            and row["session_id"] != context.session_id
            or not set(principal_keys(context)).issubset(row["members"])
        ):
            raise PermissionError("Run unavailable")

    async def check_run_access(self, context, run_id):
        key = self._identity(run_id)
        run = await self._runs.find_one(key)
        if run is not None:
            self._check_run(run, context, require_session=False)
            return
        reserved = await self._keys.find_one({**key, "reservation": {"$exists": True}})
        if reserved is None:
            raise LookupError(run_id)
        self._check_run(reserved["reservation"], context, require_session=False)

    async def accepted_request(self, run_id):
        row = await self._run(run_id)
        request = json.loads(row["request_json"])
        request["attachments"] = tuple(request["attachments"])
        ctx = row["context"]
        return AcceptedRunRequest(
            RunRequest(**request),
            PrincipalRef(**ctx["author"]),
            PrincipalRef(**ctx["initiator"]),
            PrincipalRef(**ctx["authority"]),
            tuple(PrincipalRef(**value) for value in ctx["audience"]),
            tuple(ctx["scopes"]),
            ctx["delegation_id"],
            ctx["ingress_id"],
            ctx["parent_run_id"],
            ctx["deferred"],
        )

    async def _terminal(self, row, status, output, session):
        final = await self._update_run(
            row,
            dict(
                status=status,
                output_json=canonical_json(output),
                finished_at_ms=now_ms(),
            ),
            session,
        )
        if status == "success" and output is not None:
            await self._message(row, "assistant", self._agent(row), output, session)
        await self._event(
            row["id"], f"run.{status}", dict(status=status, output=output), session
        )
        return _record(final)

    def _earlier(self, row):
        return {
            "agent": self.agent_id,
            "session_id": row["session_id"],
            "ordinal": {"$lt": row["ordinal"]},
            "status": {"$in": list(ACTIVE)},
        }

    async def wait_session_turn(self, run_id):
        while True:
            row = await self._run(run_id)
            if row["status"] != "queued" or row["cancel_requested"]:
                return
            if await self._runs.find_one(self._earlier(row), {"_id": 1}) is None:
                return
            if not await self.worker_lease_ready():
                raise WorkerLeaseExpired(
                    "Worker lease expired while waiting for the session"
                )
            await asyncio.sleep(0.1)

    async def transition(self, run_id, status, *, output=None):
        if status != "running" and status not in TERMINAL_STATUSES:
            raise ValueError("Unsupported transition")

        async def transition(session):
            await self._fence(session)
            row = await self._run(run_id, session)
            if row["status"] in TERMINAL_STATUSES:
                return _record(row)
            if row["worker"] != self.worker:
                raise WorkerLeaseExpired("Foreign worker cannot advance a run")
            if status != "running":
                if status == "success" and row["cancel_requested"]:
                    return await self._terminal(row, "cancelled", None, session)
                return await self._terminal(row, status, output, session)
            await self._sessions.update_one(
                self._identity(row["session_id"]),
                {"$inc": {"fence": 1}},
                session=session,
            )
            blockers = {
                "agent": self.agent_id,
                "session_id": row["session_id"],
                "$or": [
                    {"status": "running"},
                    {"ordinal": {"$lt": row["ordinal"]}, "status": "queued"},
                ],
            }
            if row["status"] != "queued" or await self._runs.find_one(
                blockers, session=session
            ):
                raise RuntimeError("The session has an active or earlier turn")
            if row["cancel_requested"]:
                raise asyncio.CancelledError()
            updated = await self._update_run(row, {"status": "running"}, session)
            await self._event(
                run_id, "run.running", {"status": "running", "output": None}, session
            )
            return _record(updated)

        record = await self.transact(transition)
        if record.status == "running" and current_run_id() == run_id:
            task = asyncio.current_task()
            if task is not None:
                self._executing[run_id] = task
                task.add_done_callback(lambda _: self._executing.pop(run_id, None))
        return record

    async def readmit_withdrawn(self, run_id, request_digest):
        async def admit(session):
            await self._fence(session)
            row = await self._run(run_id, session)
            output = json.loads(row.get("output_json") or "null")
            if (
                row["status"] != "cancelled"
                or row["digest"] != request_digest
                or not isinstance(output, dict)
                or output.get("reason") != WITHDRAWN_BEFORE_START["reason"]
            ):
                return None
            owner = await self._sessions.find_one_and_update(
                {**self._identity(row["session_id"]), "archived": False},
                {"$inc": {"ordinal": 1}},
                return_document=ReturnDocument.AFTER,
                session=session,
            )
            if owner is None:
                raise ValueError("Restore the archived session before starting a run")
            updated = await self._update_run(
                row,
                dict(
                    status="queued",
                    output_json="null",
                    finished_at_ms=None,
                    worker=self.worker,
                    ordinal=owner["ordinal"],
                ),
                session,
            )
            await self._messages.update_many(
                {"agent": self.agent_id, "run_id": run_id},
                {"$set": {"ordinal": owner["ordinal"]}},
                session=session,
            )
            await self._event(
                run_id,
                "run.readmitted",
                dict(status="queued", request_digest=request_digest),
                session,
            )
            return _record(updated)

        return await self.transact(admit)

    async def request_cancel(self, run_id):
        async def cancel(session):
            row = await self._run(run_id, session)
            if row["cancel_requested"] or row["status"] in TERMINAL_STATUSES:
                return _record(row)
            updated = await self._update_run(row, {"cancel_requested": True}, session)
            await self._event(run_id, "run.cancel_requested", {}, session)
            return _record(updated)

        return await self.transact(cancel)

    async def reserve_cancel(self, run_id, context):
        if context.agent_id != self.agent_id:
            raise PermissionError("Foreign agent")

        async def reserve(session):
            key = await self._admission_key(run_id, session)
            if key.get("retired"):
                raise LookupError(run_id)
            run = await self._runs.find_one({"_id": key["_id"]}, session=session)
            if run is not None:
                self._check_run(run, context)
                return _record(run)
            members = principal_keys(context)
            reservation = key.get("reservation")
            if reservation is not None:
                if (
                    reservation["tenant"] != context.tenant_id
                    or reservation["authority"] != context.authority.authority
                    or key["session_id"] != context.session_id
                    or not set(members).issubset(reservation["members"])
                ):
                    raise PermissionError("Foreign cancellation reservation")
            else:
                await self._keys.update_one(
                    {"_id": key["_id"]},
                    {
                        "$set": {
                            "session_id": context.session_id,
                            "reservation": dict(
                                tenant=context.tenant_id,
                                authority=context.authority.authority,
                                members=members,
                            ),
                        }
                    },
                    session=session,
                )
            return RunRecord(
                run_id,
                context.session_id,
                context.tenant_id,
                "cancelled",
                "",
                cancel_requested=True,
            )

        return await self.transact(reserve)

    async def append_event(self, run_id, kind, payload):
        async def append(session):
            await self._owned(run_id, session)
            return await self._event(run_id, kind, payload, session)

        return await self.transact(append)

    async def _window(self, run_id, after, limit=None):
        if (
            type(after) is not int
            or after < 0
            or (limit is not None and (type(limit) is not int or limit < 1))
        ):
            raise ValueError("Invalid event window")
        self._identity(run_id)
        query = self._events.find(
            {"agent": self.agent_id, "run_id": run_id, "cursor": {"$gt": after}}
        ).sort("cursor", 1)
        if limit is not None:
            query.limit(limit)
        return tuple(
            [
                RunEvent(
                    row["cursor"], run_id, row["kind"], json.loads(row["payload_json"])
                )
                async for row in query
            ]
        )

    async def events(self, run_id, after=0):
        return await self._window(run_id, after)

    async def event_window(self, run_id, after, limit):
        return await self._window(run_id, after, limit)

    async def final_answer_for_run(self, run_id):
        self._identity(run_id)
        event = await self._events.find_one(
            {
                "agent": self.agent_id,
                "run_id": run_id,
                "kind": "run.stream",
                "$or": [{"is_final": True}, {"privacy_redacted": True}],
            },
            sort=[("cursor", -1)],
        )
        if event is not None and not event["privacy_redacted"]:
            answer = json.loads(event["payload_json"]).get("final_answer")
            if isinstance(answer, dict):
                return answer
        return None

    async def children(self, run_id):
        self._identity(run_id)
        query = self._runs.find({"agent": self.agent_id, "parent_run_id": run_id}).sort(
            "_id", 1
        )
        return tuple([_record(row) async for row in query])

    def _tool_key(self, run_id, call_id):
        return stable_key(self.agent_id, run_id, call_id)

    async def begin_tool(self, run_id, call_id, binding, arguments):
        async def begin(session):
            row = await self._owned(run_id, session)
            if row["status"] != "running" or row["cancel_requested"]:
                raise RuntimeError("Tool execution is unavailable")
            ident = self._tool_key(run_id, call_id)
            if await self._calls.find_one({"_id": ident}, {"_id": 1}, session=session):
                raise IdempotencyConflict(
                    "This tool invocation already has a durable intent"
                )
            intent = dict(
                call_id=call_id, binding=dict(binding), arguments=dict(arguments)
            )
            await self._calls.insert_one(
                dict(
                    _id=ident,
                    agent=self.agent_id,
                    run_id=run_id,
                    call_id=call_id,
                    session_id=row["session_id"],
                    tenant=row["tenant"],
                    members=row["members"],
                    intent_json=canonical_json(intent),
                    provider_call_id=binding.get("provider_call_id")
                    if isinstance(binding.get("provider_call_id"), str)
                    else None,
                    finished=False,
                    invocation_id=str(
                        uuid5(NAMESPACE_URL, canonical_json([run_id, call_id]))
                    ),
                ),
                session=session,
            )
            await self._message(
                row,
                "tool",
                self._agent(row),
                "",
                session,
                call_id=call_id,
                status="streaming",
            )
            await self._event(run_id, "tool.invoking", intent, session)

        await self.transact(begin)

    async def _finish_tool(self, row, call, session, *, result=None, error=None):
        if call["finished"]:
            raise IdempotencyConflict("Tool invocation already finished")
        await self._calls.update_one(
            {"_id": call["_id"]},
            {
                "$set": {
                    "finished": True,
                    "result_json": canonical_json(result),
                    "error_json": canonical_json(error),
                }
            },
            session=session,
        )
        failed = error is not None or isinstance(result, dict) and result.get("isError")
        event = dict(
            json.loads(call["intent_json"]), status="error" if failed else "success"
        )
        event["error" if error is not None else "result"] = (
            error if error is not None else result
        )
        await self._messages.update_one(
            {
                "agent": self.agent_id,
                "run_id": row["id"],
                "call_id": call["call_id"],
            },
            {
                "$set": {
                    "status": "complete",
                    **message_body(error if error is not None else result),
                }
            },
            session=session,
        )
        await self._event(row["id"], "tool.completed", event, session)

    async def finish_tool(self, run_id, call_id, *, result=None, error=None):
        async def finish(session, *, stored_result=result, stored_error=error):
            row = await self._owned(run_id, session)
            call = await self._calls.find_one(
                {"_id": self._tool_key(run_id, call_id)}, session=session
            )
            if call is None:
                raise LookupError(call_id)
            await self._finish_tool(
                row, call, session, result=stored_result, error=stored_error
            )

        try:
            await self.transact(finish)
        except (
            BSONError,
            DocumentTooLarge,
            OperationFailure,
            OverflowError,
        ) as rejected:
            if isinstance(rejected, OperationFailure) and rejected.code not in BSON_SIZE_FAILURES:
                raise

            # The tool may already have acted. Settle the exact existing
            # intent before surfacing a definite rejection of its payload.
            async def unknown(session):
                await finish(
                    session,
                    stored_result=None,
                    stored_error={
                        "reason": "tool_receipt_rejected",
                        "effects": "unknown",
                        "retry_allowed": False,
                    },
                )

            await self.transact(unknown)
            raise

    async def recover(self):
        expired = {
            "agent": self.agent_id,
            "$expr": {"$lte": ["$expires", "$$NOW"]},
        }
        async for worker in self._workers.find(expired, {"_id": 1}):
            work = {
                "agent": self.agent_id,
                "worker": worker["_id"],
                "status": {"$in": list(ACTIVE)},
            }
            candidates = await self._runs.find(work, {"_id": 1}).limit(128).to_list()
            if not candidates:
                await self._workers.delete_one({**expired, "_id": worker["_id"]})
                continue
            for candidate in candidates:
                await self._recover_one(worker["_id"], candidate["_id"])

    async def _recover_one(self, worker, ident):
        async def recover(session):
            await self._fence(session)
            row = await self._runs.find_one({"_id": ident}, session=session)
            if not row or row["worker"] != worker or row["status"] not in ACTIVE:
                return
            if row["status"] == "queued":
                output = (
                    None if row["cancel_requested"] else dict(WITHDRAWN_BEFORE_START)
                )
                await self._terminal(row, "cancelled", output, session)
                return
            error = dict(
                reason="worker_lease_expired", effects="unknown", retry_allowed=False
            )
            calls = self._calls.find(
                {"agent": self.agent_id, "run_id": row["id"], "finished": False},
                session=session,
            )
            async for call in calls:
                await self._finish_tool(row, call, session, error=error)
            await self._terminal(row, "interrupted", error, session)

        await self.transact(recover)
