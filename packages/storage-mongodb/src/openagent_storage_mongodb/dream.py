"""Durable, consented maintenance queue for MongoDB vaults."""

from __future__ import annotations

import math
from time import time
from uuid import uuid4

from pymongo import ReturnDocument

from openagent_core.contracts import ExecutionContext
from openagent_core.memory.vault.document_jobs import DreamClaim
from openagent_core.runtime import (
    current_execution_context,
    current_run_id,
    current_runtime,
)

from .db import MongoTransactions, stable_key


class MongoDocumentDreamQueue(MongoTransactions):
    """The host supplies a live enrollment check for each vault space."""

    def __init__(
        self,
        database,
        *,
        enrolled,
        delay_seconds=3600,
        lease_seconds=30,
        clock=time,
        next_due=None,
    ):
        if not callable(enrolled):
            raise TypeError("Document maintenance requires a live enrollment check")
        if (
            not math.isfinite(delay_seconds)
            or delay_seconds < 0
            or not math.isfinite(lease_seconds)
            or lease_seconds <= 0
        ):
            raise ValueError("Invalid document dream timing")
        super().__init__(database)
        self.enrolled, self.delay, self.lease = enrolled, delay_seconds, lease_seconds
        self.clock, self.next_due = clock, next_due
        self._spaces = self.database["oa_vault_dream_spaces"]
        self._receipts = self.database["oa_vault_dream_requests"]

    async def initialize(self):
        await self._spaces.create_index(
            [("agent", 1), ("due_at", 1), ("tenant", 1), ("space", 1)]
        )

    @staticmethod
    def _key(scope):
        return {"_id": stable_key(scope["tenant"], scope["agent"], scope["space"])}

    def _next_due(self, scope):
        now = self.clock()
        due = (
            self.next_due(scope, now) if self.next_due is not None else now + self.delay
        )
        if not math.isfinite(due) or due < now:
            raise ValueError("Expected a future maintenance window")
        return due

    async def require_enrollment(self, scope):
        if not await self.enrolled(scope):
            raise PermissionError("This space has not enabled document maintenance")

    async def _mark(self, session, scope, *, manual=False):
        dirty = {"$ifNull": ["$dirty", 0]}
        completed = {"$ifNull": ["$completed", 0]}
        due = self.clock() if manual else self._next_due(scope)
        new_dirty = (
            {"$cond": [{"$eq": [dirty, completed]}, {"$add": [dirty, 1]}, dirty]}
            if manual
            else {
                "$add": [dirty, 1],
            }
        )
        new_due = {
            "$cond": [
                {"$eq": [{"$ifNull": ["$target", None]}, None]}
                if manual
                else {"$eq": [dirty, completed]},
                due,
                "$due_at",
            ]
        }
        await self._spaces.update_one(
            self._key(scope),
            [
                {
                    "$set": {
                        **{key: {"$literal": value} for key, value in scope.items()},
                        "dirty": new_dirty,
                        "completed": completed,
                        "due_at": new_due,
                    }
                }
            ],
            upsert=True,
            session=session,
        )

    async def mark_changed(self, session, scope):
        if await self.enrolled(scope):
            await self._mark(session, scope)

    async def verify_dream_write(self, session, scope, run_id):
        await self.require_enrollment(scope)
        if not run_id:
            raise PermissionError("Document maintenance requires its admitted run")
        result = await self._spaces.update_one(
            {
                **self._key(scope),
                "run_id": run_id,
                "$expr": {"$eq": ["$target", "$dirty"]},
                "evidence_run_id": {"$ne": run_id},
            },
            {"$inc": {"verified_edits": 1}},
            session=session,
        )
        if not result.matched_count:
            raise PermissionError(
                "Document memory changed or this dream entered read-only review"
            )

    async def begin_evidence(self, scope, run_id):
        async def begin(session):
            await self.verify_dream_write(session, scope, run_id)
            await self._spaces.update_one(
                self._key(scope), {"$set": {"evidence_run_id": run_id}}, session=session
            )

        await self.transact(begin)

    async def request_now(self, vault, context, request_id):
        if not isinstance(context, ExecutionContext) or context.deferred:
            raise PermissionError(
                "A manual dream request requires interactive authority"
            )
        if (
            vault.dream_queue is not self
            or not isinstance(request_id, str)
            or not 1 <= len(request_id) <= 200
        ):
            raise ValueError("Expected this vault and a stable manual request ID")
        scope = await vault._scope(context, "memory.dream")
        receipt = stable_key("manual", scope, context.initiator.key, request_id)

        async def request(session):
            await self.require_enrollment(scope)
            result = await self._receipts.update_one(
                {"_id": receipt},
                {"$setOnInsert": scope},
                upsert=True,
                session=session,
            )
            if result.upserted_id is not None:
                await self._mark(session, scope, manual=True)
            await vault._recheck(context, "memory.dream", scope)

        await self.transact(request)
        return receipt

    async def scheduled_run(self, vault, context, occurrence_id):
        if (
            not context.deferred
            or current_execution_context() != context
            or not current_run_id()
            or vault.dream_queue is not self
        ):
            raise PermissionError("An active scheduled occurrence is required")
        if not isinstance(occurrence_id, str) or not 1 <= len(occurrence_id) <= 256:
            raise ValueError("Invalid scheduler occurrence ID")
        owner = await current_runtime().get_run(current_run_id(), context)
        if owner.status != "running" or owner.session_id != context.session_id:
            raise PermissionError("The scheduler occurrence is no longer active")
        scope = await vault._scope(context, "memory.dream")
        key = {
            "_id": stable_key(
                "schedule",
                scope,
                context.authority.key,
                context.delegation_id,
                occurrence_id,
            )
        }
        run_id = uuid4().hex

        async def schedule(session):
            await self.require_enrollment(scope)
            saved = await self._receipts.find_one(key, session=session)
            if saved is None:
                await self._mark(session, scope, manual=True)
                state = await self._spaces.find_one_and_update(
                    self._key(scope),
                    [
                        {
                            "$set": {
                                "run_id": {
                                    "$cond": [
                                        {"$eq": [{"$ifNull": ["$target", None]}, None]},
                                        run_id,
                                        "$run_id",
                                    ]
                                },
                                "target": {"$ifNull": ["$target", "$dirty"]},
                            }
                        }
                    ],
                    return_document=ReturnDocument.AFTER,
                    session=session,
                )
                saved = dict(**key, **scope, run_id=state["run_id"])
                await self._receipts.insert_one(saved, session=session)
            await vault._recheck(context, "memory.dream", scope)
            return scope, saved["run_id"]

        return await self.transact(schedule)

    async def claim(self, agent, *, scope=None):
        if scope is not None and scope["agent"] != agent:
            raise PermissionError("Foreign document dream scope")
        match = {
            "agent": agent,
            "due_at": {"$lte": self.clock()},
            "$expr": {"$lt": ["$completed", "$dirty"]},
        }
        if scope is not None:
            match.update(self._key(scope))
        token, candidate = uuid4().hex, uuid4().hex
        now = self.clock()
        row = await self._spaces.find_one_and_update(
            match,
            [
                {
                    "$set": {
                        "target": {"$ifNull": ["$target", "$dirty"]},
                        "run_id": {
                            "$cond": [
                                {"$eq": [{"$ifNull": ["$target", None]}, None]},
                                candidate,
                                "$run_id",
                            ]
                        },
                        "lease_token": token,
                        "due_at": now + self.lease,
                        "status": "claimed",
                    }
                }
            ],
            sort=[("due_at", 1), ("tenant", 1), ("space", 1)],
            return_document=ReturnDocument.AFTER,
        )
        if row is None:
            return None
        claim = DreamClaim(
            row["tenant"],
            row["agent"],
            row["space"],
            row["target"],
            row["run_id"],
            token,
        )
        if not await self.enrolled(claim.scope):
            await self.finish(claim, "denied")
            return None
        return claim

    async def finish(self, claim, status, *, terminal=True):
        values = {
            "status": status,
            "due_at": self._next_due(claim.scope)
            if terminal
            else self.clock() + self.lease,
        }
        if terminal:
            values.update(completed=claim.target, target=None, lease_token=None)
        result = await self._spaces.update_one(
            {
                **self._key(claim.scope),
                "run_id": claim.run_id,
                "target": claim.target,
                "lease_token": claim.token,
            },
            {"$set": values},
        )
        return bool(result.matched_count)

    async def occurrence_status(self, scope, run_id):
        row = await self._spaces.find_one(
            {**self._key(scope), "run_id": run_id}, {"status": 1}
        )
        return row.get("status") if row else None

    async def finish_occurrence(self, scope, run_id, status):
        await self._spaces.update_one(
            {**self._key(scope), "run_id": run_id, "target": {"$ne": None}},
            [
                {
                    "$set": {
                        "status": {"$literal": status},
                        "completed": "$target",
                        "target": None,
                        "lease_token": None,
                        "due_at": self._next_due(scope),
                    }
                }
            ],
        )
