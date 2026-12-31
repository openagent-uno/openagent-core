"""Transactional origin and segment bookkeeping for OpenAgent's durable runner."""

import math
from uuid import NAMESPACE_URL, uuid5

from openagent_core.contracts import IdempotencyConflict, RunEvent, canonical_json
from openagent_core.operations import CHECKPOINT_EVENTS, PARKED, SIGNAL, STARTED, _digest
from openagent_core.operation_requirements import (
    REQUIREMENT_IDENTITY_FIELDS, REQUIREMENTS_EVENT, requirements_fingerprint, validate_requirements_proof,
)

RESUME_FIELDS = ("origin_run_id", "source_run_id", "idempotency_key", "fingerprint",
                 "next_run_id", "segment", "state", "created_at")


class Operations:
    async def _requirements_source_proof(self, db, source, proof):
        starts = await (await db.execute("""SELECT payload FROM events WHERE agent=%s
            AND run_id=%s AND kind=%s""", (self.agent_id, source["id"], STARTED))).fetchall()
        context = source["context"]
        if (len(starts) != 1 or starts[0]["payload"].get("input_digest") != proof["input_digest"]
                or _digest(source["output"]) != proof["source_output_digest"]
                or any(field not in context for field in REQUIREMENT_IDENTITY_FIELDS)
                or _digest({field: context[field] for field in REQUIREMENT_IDENTITY_FIELDS}) != proof["authority_digest"]):
            raise IdempotencyConflict("Requirements proof does not match its immutable source")

    async def _resume_snapshot(self, db, row):
        if row is None:
            return None
        result = {key: row[key] for key in RESUME_FIELDS}
        source = await self._run(db, row["source_run_id"])
        events = await (await db.execute("""SELECT payload FROM events WHERE agent=%s
            AND run_id=%s AND kind=%s AND payload->>'source_run_id'=%s""",
            (self.agent_id, row["origin_run_id"], REQUIREMENTS_EVENT, row["source_run_id"]))).fetchall()
        if source["status"] != "success":
            if events:
                raise IdempotencyConflict("Requirements recovery source changed")
            return result
        if len(events) != 1:
            raise IdempotencyConflict("Requirements recovery evidence is unavailable")
        try:
            event = events[0]["payload"]
            proof = validate_requirements_proof(event["requirements"])
            expected = requirements_fingerprint(row["origin_run_id"], row["source_run_id"],
                                                row["idempotency_key"], proof)
            if (event.get("source_run_id") != row["source_run_id"]
                    or event.get("next_run_id") != row["next_run_id"] or event.get("segment") != row["segment"]
                    or event.get("fingerprint") != row["fingerprint"] or expected != row["fingerprint"]):
                raise ValueError("Unbound requirements evidence")
            await self._requirements_source_proof(db, source, proof)
        except (KeyError, TypeError, ValueError) as error:
            raise IdempotencyConflict("Requirements recovery evidence is corrupt") from error
        result["requirements"] = proof
        return result

    async def operation_resume(self, origin_run_id, key):
        async with self._db() as db:
            row = await (await db.execute("""SELECT * FROM operation_resumes
                WHERE agent=%s AND origin_run_id=%s AND idempotency_key=%s""",
                (self.agent_id, origin_run_id, key))).fetchone()
            return await self._resume_snapshot(db, row)

    async def operation_resume_for_source(self, origin_run_id, source_run_id):
        async with self._db() as db:
            row = await (await db.execute("""SELECT * FROM operation_resumes
                WHERE agent=%s AND origin_run_id=%s AND source_run_id=%s""",
                (self.agent_id, origin_run_id, source_run_id))).fetchone()
            return await self._resume_snapshot(db, row)

    async def _pending_operation_resume(self, db, origin_run_id, source_run_id):
        row = await (await db.execute("""SELECT t.* FROM operation_resumes t
            JOIN operations d ON d.agent=t.agent AND d.origin_run_id=t.origin_run_id
            JOIN runs r ON r.agent=t.agent AND r.id=t.source_run_id AND r.tenant=t.tenant
            WHERE t.agent=%s AND t.origin_run_id=%s AND t.source_run_id=%s AND t.state='pending'
            AND d.state='active' AND d.current_run_id=t.source_run_id AND d.segment=t.segment-1
            AND r.status IN ('failed','success') AND NOT r.cancel_requested""",
            (self.agent_id, origin_run_id, source_run_id))).fetchone()
        return await self._resume_snapshot(db, row)

    async def pending_operation_resume(self, origin_run_id, source_run_id):
        async with self._db() as db:
            return await self._pending_operation_resume(db, origin_run_id, source_run_id)

    async def request_operation_resume(self, origin_run_id, source_run_id, key, fingerprint, *, now, requirements=None):
        if (any(not isinstance(v, str) or not v for v in (origin_run_id, source_run_id, key, fingerprint))
                or isinstance(now, bool) or not isinstance(now, (int, float)) or not math.isfinite(now)):
            raise ValueError("Invalid operation recovery request")
        if requirements is not None:
            requirements = validate_requirements_proof(requirements)
            if requirements_fingerprint(origin_run_id, source_run_id, key, requirements) != fingerprint:
                raise IdempotencyConflict("Requirements recovery fingerprint changed")
        async with self._db() as db:
            await self._fence(db)
            await db.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s,3))",
                             (str((self.schema, self.agent_id)),))
            existing = await (await db.execute("""SELECT * FROM operation_resumes
                WHERE agent=%s AND origin_run_id=%s AND idempotency_key=%s""",
                (self.agent_id, origin_run_id, key))).fetchone()
            if existing is not None:
                if existing["fingerprint"] != fingerprint:
                    raise IdempotencyConflict("Operation recovery request changed")
                result = await self._resume_snapshot(db, existing)
                if result.get("requirements") != requirements:
                    raise IdempotencyConflict("Operation recovery type changed")
                return result
            op = await (await db.execute("""SELECT * FROM operations
                WHERE agent=%s AND origin_run_id=%s FOR UPDATE""",
                (self.agent_id, origin_run_id))).fetchone()
            source = await self._run(db, source_run_id)
            origin = await self._run(db, origin_run_id)
            descriptor = source["request"].get("continuation") or {}
            competing = await (await db.execute("""SELECT 1 FROM operation_resumes
                WHERE agent=%s AND origin_run_id=%s AND source_run_id=%s""",
                (self.agent_id, origin_run_id, source_run_id))).fetchone()
            allowed = {"failed", "active"} if requirements is None else {"success", "active"}
            status = "failed" if requirements is None else "success"
            if (op is None or op["current_run_id"] != source_run_id
                    or op["state"] not in allowed or source["status"] != status
                    or source["cancel_requested"] or source["tenant"] != origin["tenant"]
                    or descriptor.get("origin_run_id") != origin_run_id
                    or descriptor.get("segment") != op["segment"]
                    or descriptor.get("expires_at", 0) <= now
                    or op["segment"] + 1 >= descriptor.get("max_segments", 0) or competing):
                raise IdempotencyConflict("Operation segment is not recoverable")
            if requirements is not None:
                await self._requirements_source_proof(db, source, requirements)
            if op["state"] != "active":
                count = await (await db.execute("SELECT count(*) AS n FROM operations WHERE agent=%s AND state='active'",
                                               (self.agent_id,))).fetchone()
                if count["n"] >= 100:
                    raise ValueError("Durable operation admission limit exceeded")
            segment = op["segment"] + 1
            next_run_id = str(uuid5(NAMESPACE_URL, f"openagent-operation:{origin_run_id}:{segment}"))
            row = await (await db.execute("""INSERT INTO operation_resumes
                (agent,tenant,origin_run_id,source_run_id,idempotency_key,fingerprint,next_run_id,segment,state,created_at)
                VALUES (%s,%s,%s,%s,%s,%s,%s,%s,'pending',%s) RETURNING *""",
                (self.agent_id, source["tenant"], origin_run_id, source_run_id, key, fingerprint,
                 next_run_id, segment, float(now)))).fetchone()
            await db.execute("UPDATE operations SET state='active',due_at=0 WHERE agent=%s AND origin_run_id=%s",
                             (self.agent_id, origin_run_id))
            payload = {"source_run_id": source_run_id, "next_run_id": next_run_id, "segment": segment}
            if requirements is not None:
                payload.update(fingerprint=fingerprint, requirements=requirements)
            await self._event(db, origin_run_id, REQUIREMENTS_EVENT if requirements is not None else
                              "run.operation.resume_requested", payload)
            await self._notices.publish(db, "operations", self.agent_id)
            await self._notices.publish(db, "run", origin_run_id)
            return await self._resume_snapshot(db, row)

    async def _admit_segment(self, db, request, context, snapshot, reserved):
        descriptor = request.continuation
        if not context.deferred or not context.delegation_id:
            raise PermissionError("Missing operation delegation")
        origin = descriptor.origin_run_id
        if descriptor.segment == 0:
            # Serialize capacity and handoff admission for the small active-operation budget.
            await db.execute(
                "SELECT pg_advisory_xact_lock(hashtextextended(%s,3))",
                (str((self.schema, self.agent_id)),),
            )
            count = await (
                await db.execute(
                    "SELECT count(*) AS n FROM operations WHERE agent=%s AND state='active'",
                    (self.agent_id,),
                )
            ).fetchone()
            if count["n"] >= 100:
                raise ValueError("Durable operation admission limit exceeded")
            if descriptor.handoff_run_id:
                await self._guard_checkpoint(db, descriptor.handoff_run_id)
                source = await self._run(db, descriptor.handoff_run_id)
                identity = (
                    "author",
                    "initiator",
                    "authority",
                    "session_id",
                    "agent_id",
                    "audience",
                    "scopes",
                    "parent_run_id",
                )
                old = source["context"]
                resumed = await (
                    await db.execute(
                        """SELECT 1 FROM events WHERE agent=%s AND kind=%s
                    AND payload->>'resume_run_id'=%s""",
                        (self.agent_id, STARTED, descriptor.handoff_run_id),
                    )
                ).fetchone()
                if (
                    source["status"] not in {"timed_out", "interrupted"}
                    or source["request"].get("continuation")
                    or old.get("deferred")
                    or old.get("delegation_id")
                    or resumed
                    or any(canonical_json(old[k]) != canonical_json(snapshot[k]) for k in identity)
                ):
                    raise IdempotencyConflict("Source checkpoint unavailable")
            await db.execute(
                "INSERT INTO operations(agent,origin_run_id,current_run_id,segment,state) VALUES (%s,%s,%s,%s,%s)",
                (self.agent_id, origin, request.run_id, 0, "cancelled" if reserved else "active"),
            )
            if descriptor.handoff_run_id:
                cur = await db.execute(
                    "INSERT INTO handoffs VALUES (%s,%s,%s) ON CONFLICT DO NOTHING",
                    (self.agent_id, descriptor.handoff_run_id, origin),
                )
                if not cur.rowcount:
                    raise IdempotencyConflict("Source checkpoint already claimed")
            return
        previous = await self._run(db, descriptor.previous_run_id)
        old = previous["request"]
        immutable = (
            "origin_run_id",
            "name",
            "version",
            "expires_at",
            "segment_seconds",
            "max_segments",
            "requested_deadline_seconds",
            "handoff_run_id",
            "checkpoint_origin_run_id",
        )
        prior = old.get("continuation") or {}
        ticket = await self._pending_operation_resume(db, origin, descriptor.previous_run_id)
        recovering = bool(previous["status"] in {"failed", "success"} and ticket is not None
                          and ticket["next_run_id"] == request.run_id and ticket["segment"] == descriptor.segment)
        if (
            previous["status"] not in {"timed_out", "interrupted"} and not recovering
            or previous["session_id"] != request.session_id
            or prior.get("segment") != descriptor.segment - 1
            or old["input"] != request.input
            or old["attachments"] != list(request.attachments)
            or old["model_ref"] != request.model_ref
            or canonical_json(previous["context"]) != canonical_json(snapshot)
            or any(prior.get(k) != getattr(descriptor, k) for k in immutable)
        ):
            raise IdempotencyConflict("Operation continuation changed its admission")
        cur = await db.execute(
            """UPDATE operations SET due_at=NULL,current_run_id=%s,segment=%s WHERE agent=%s AND
            origin_run_id=%s AND current_run_id=%s AND segment=%s AND state='active'""",
            (
                request.run_id,
                descriptor.segment,
                self.agent_id,
                origin,
                descriptor.previous_run_id,
                descriptor.segment - 1,
            ),
        )
        if not cur.rowcount:
            raise IdempotencyConflict("Operation continuation is no longer active")
        if recovering:
            consumed = await db.execute("""UPDATE operation_resumes SET state='admitted'
                WHERE agent=%s AND origin_run_id=%s AND source_run_id=%s AND next_run_id=%s
                AND segment=%s AND state='pending'""",
                (self.agent_id, origin, descriptor.previous_run_id, request.run_id, descriptor.segment))
            if not consumed.rowcount:
                raise IdempotencyConflict("Operation recovery request is no longer pending")

    async def _guard_checkpoint(self, db, ident):
        await db.execute(
            "SELECT pg_advisory_xact_lock(hashtextextended(%s,4))",
            (str((self.schema, self.agent_id, ident)),),
        )

    async def start_operation(self, run_id, payload):
        async with self._db() as db:
            row = await self._owned(db, run_id)
            if row["status"] != "running":
                raise ValueError("Checkpoint requires an active turn")
            previous = payload.get("resume_run_id")
            if previous:
                await self._guard_checkpoint(db, previous)
                claim = await (
                    await db.execute(
                        "SELECT origin_run_id FROM handoffs WHERE agent=%s AND source_id=%s",
                        (self.agent_id, previous),
                    )
                ).fetchone()
                descriptor = row["request"].get("continuation") or {}
                if claim and claim["origin_run_id"] != descriptor.get("origin_run_id"):
                    raise IdempotencyConflict("Checkpoint owned by another handoff")
            conflict = await (
                await db.execute(
                    """SELECT 1 FROM events WHERE agent=%s AND kind=%s
                AND (run_id=%s OR payload->>'resume_run_id'=%s) LIMIT 1""",
                    (self.agent_id, STARTED, run_id, previous),
                )
            ).fetchone()
            if conflict:
                raise IdempotencyConflict("Checkpoint already has a continuation")
            return await self._event(db, run_id, STARTED, dict(payload))

    async def operation_events(self, run_id):
        async with self._db() as db:
            rows = await (
                await db.execute(
                    """SELECT * FROM events WHERE agent=%s AND run_id=%s AND kind=ANY(%s)
                ORDER BY seq""",
                    (self.agent_id, run_id, list(CHECKPOINT_EVENTS)),
                )
            ).fetchall()
        return tuple(RunEvent(r["seq"], run_id, r["kind"], r["payload"]) for r in rows)

    async def _signals(self, db, origin):
        rows = await (await db.execute("SELECT payload FROM events WHERE agent=%s AND run_id=%s AND kind=%s ORDER BY seq",
                                       (self.agent_id, origin, SIGNAL))).fetchall()
        return {row["payload"]["key"]: row["payload"] for row in rows}

    async def operation_signals(self, origin):
        async with self._db() as db:
            return await self._signals(db, origin)

    async def record_operation_signal(self, origin, key, payload):
        """Store the first event for a key. Return it and whether this call created it."""
        async with self._db() as db:
            # Same lock order as a terminal transition: the run row first, then
            # the operation. A concurrent park therefore sees this event, or
            # this event sees the parked segment. A wake-up cannot be lost.
            await db.execute("SELECT 1 FROM runs WHERE agent=%s AND id=%s FOR KEY SHARE", (self.agent_id, origin))
            row = await (await db.execute("""SELECT * FROM operations WHERE agent=%s AND origin_run_id=%s
                FOR UPDATE""", (self.agent_id, origin))).fetchone()
            existing = (await self._signals(db, origin)).get(key)
            if existing is not None:
                return existing, False
            if row is None or row["state"] != "active":
                return None, False
            event = await self._event(db, origin, SIGNAL, {**payload, "key": key})
            output = (await self._run(db, row["current_run_id"]))["output"]
            if row["due_at"] is not None and await self._signals_ready(db, origin, output):
                await db.execute("UPDATE operations SET due_at=0 WHERE agent=%s AND origin_run_id=%s",
                                 (self.agent_id, origin))
                await self._notices.publish(db, "operations", self.agent_id)
            await self._notices.publish(db, "run", origin)
            return dict(event.payload), True

    async def _signals_ready(self, db, origin, output):
        """A parked segment resumes once every event it waits for has arrived."""
        waits = output.get("signals") if isinstance(output, dict) and output.get("reason") == PARKED else None
        return waits is None or waits.keys() <= (await self._signals(db, origin)).keys()

    async def _segment_due(self, db, continuation, status, output, finished):
        """When the runner should next look at a finished segment."""
        if status not in {"interrupted", "timed_out"} or not isinstance(output, dict):
            return 0
        if output.get("reason") == PARKED:
            origin = continuation["origin_run_id"]
            await db.execute("SELECT 1 FROM operations WHERE agent=%s AND origin_run_id=%s FOR UPDATE",
                             (self.agent_id, origin))
            if await self._signals_ready(db, origin, output):
                return 0
            return min(max(output["signals"].values()), continuation["expires_at"])
        delay = output.get("retry_after_seconds", 0) if output.get("reason") == "operation_pending" else 0
        return min(finished + delay, continuation["expires_at"]) if delay else 0

    async def durable_operation(self, ident):
        async with self._db() as db:
            return await (
                await db.execute(
                    """SELECT d.* FROM operations d JOIN runs r ON r.agent=d.agent
                AND d.origin_run_id=coalesce(r.request->'continuation'->>'origin_run_id',r.id)
                WHERE r.agent=%s AND r.id=%s""",
                    (self.agent_id, ident),
                )
            ).fetchone()

    def observe_operations(self):
        return self._notices.observe("operations", self.agent_id)

    async def operation_delay(self, now):
        async with self._db() as db:
            row = await (await db.execute(
                "SELECT min(due_at) AS due FROM operations WHERE agent=%s AND state='active' AND due_at IS NOT NULL",
                (self.agent_id,),
            )).fetchone()
        return max(0, row["due"] - now) if row["due"] is not None else 60

    async def ready_operations(self, now):
        async with self._db() as db:
            return await (await db.execute(
                """SELECT d.*,floor(extract(epoch from r.finished_at)*1000)::bigint AS segment_finished_at_ms
                FROM operations d JOIN runs r ON r.agent=d.agent AND r.id=d.current_run_id
                WHERE d.agent=%s AND d.state='active' AND d.due_at<=%s ORDER BY d.due_at LIMIT 100""",
                (self.agent_id, now),
            )).fetchall()

    async def durable_operations(self):
        async with self._db() as db:
            rows = await (
                await db.execute(
                    """SELECT d.*,extract(epoch from r.finished_at)*1000 AS segment_finished_at_ms
                FROM operations d JOIN runs r ON r.agent=d.agent AND r.id=d.current_run_id WHERE d.agent=%s
                AND d.state='active' ORDER BY r.ordinal LIMIT 100""",
                    (self.agent_id,),
                )
            ).fetchall()
            return tuple(
                dict(row, segment_finished_at_ms=int(row["segment_finished_at_ms"] or 0))
                for row in rows
            )

    async def stop_durable_operation(self, ident, state, *, completed_requirements=False):
        if type(completed_requirements) is not bool:
            raise ValueError("Invalid completed requirements cancellation mode")
        if state not in {
            "success",
            "failed",
            "cancelled",
            "rejected",
            "skipped",
            "expired",
            "exhausted",
            "revoked",
        }:
            raise ValueError("Unsupported operation outcome")
        async with self._db() as db:
            current = await (await db.execute("""SELECT current_run_id,state FROM operations
                WHERE agent=%s AND origin_run_id=%s FOR UPDATE""", (self.agent_id, ident))).fetchone()
            if current is None:
                return
            if state in {"failed", "success"}:
                ticket = await self._pending_operation_resume(db, ident, current["current_run_id"])
                if ticket is not None and (state == "failed" or ticket.get("requirements") is not None):
                    return
            eligible = ({"active", "failed"} | ({"success"} if completed_requirements else set())) if state in {"cancelled", "expired", "exhausted", "revoked"} else {"active"}
            if current["state"] not in eligible:
                return
            cur = await db.execute(
                """UPDATE operations SET state=%s WHERE agent=%s AND origin_run_id=%s
                RETURNING current_run_id""",
                (state, self.agent_id, ident),
            )
            op = await cur.fetchone()
            if op and state in {"cancelled", "expired", "exhausted", "revoked"}:
                if state == "cancelled":
                    await self._cancel_in(db, op["current_run_id"])
                await self._event(
                    db,
                    ident,
                    "run.operation.finished",
                    dict(
                        status="cancelled" if state == "cancelled" else "failed",
                        reason="operation_" + state,
                        retry_allowed=False,
                    ),
                )

    async def durable_operation_events(self, origin, after):
        return await self.durable_operation_event_window(origin, after, 1001)

    async def durable_operation_event_window(self, origin, after, limit):
        async with self._db() as db:
            rows = await (
                await db.execute(
                    """SELECT e.* FROM events e JOIN runs r ON r.agent=e.agent AND r.id=e.run_id
                WHERE r.agent=%s AND r.request->'continuation'->>'origin_run_id'=%s AND e.seq>%s
                ORDER BY e.seq LIMIT %s""",
                    (self.agent_id, origin, after, limit),
                )
            ).fetchall()
        return tuple(RunEvent(r["seq"], r["run_id"], r["kind"], r["payload"]) for r in rows)
