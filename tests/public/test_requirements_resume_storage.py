"""Atomic completed-requirements authority, without a model or executor."""
import asyncio
from dataclasses import replace
import json
import os
import subprocess
from unittest.mock import patch
import unittest
from uuid import uuid4

from openagent_core.contracts import IdempotencyConflict
from openagent_core.durable_operations import OperationContinuation, OperationRunRequest
from openagent_core.operation_requirements import (
    REQUIREMENT_IDENTITY_FIELDS, REQUIREMENTS_EVENT, requirements_fingerprint,
)
from openagent_core.operations import _digest, STARTED
import test_operation_resume_storage as legacy


class RequirementsStoreCases:
    asyncSetUp = legacy.ResumeStoreCases.asyncSetUp
    open_store = legacy.ResumeStoreCases.open_store
    continuation = legacy.ResumeStoreCases.continuation

    async def succeeded(self, ident="origin-a", *, expires=None, max_segments=8):
        descriptor = OperationContinuation(ident, "process-record", 1,
                                           expires or self.now + 3600, 60, max_segments)
        request = OperationRunRequest(ident, "session-a", ident, '{"record":"a"}',
                                      continuation=descriptor)
        await self.store.accept(request, self.context)
        await self.store.transition(ident, "running")
        await self.store.append_event(ident, STARTED, {"name": "process-record", "version": 1,
            "input_digest": _digest({"record": "a"}), "origin_run_id": ident, "resume_run_id": None})
        output = {"result": "requirements pending"}
        await self.store.transition(ident, "success", output=output)
        await self.store.stop_durable_operation(ident, "success")
        proof = {"version": 1, "revision": "review-b", "source_output_digest": _digest(output),
                 "input_digest": _digest({"record": "a"}), "next_step_key": "review-b",
                 "next_step_digest": _digest(["read-b"]),
                 "authority_digest": _digest({k: self.context.snapshot()[k] for k in REQUIREMENT_IDENTITY_FIELDS})}
        return request, proof

    async def reserve(self, origin, proof, *, key="requirements-a", store=None):
        return await (store or self.store).request_operation_resume(origin, origin, key,
            requirements_fingerprint(origin, origin, key, proof), now=self.now, requirements=proof)

    async def test_atomic_ticket_event_and_admission_keep_completed_source_immutable(self):
        request, proof = await self.succeeded()
        original = await self.store.get(request.run_id)
        accepted = await self.store.accepted_request(request.run_id)
        ticket = await self.reserve(request.run_id, proof)
        self.assertEqual(ticket, await self.reserve(request.run_id, proof))
        self.assertEqual(ticket["requirements"], proof)
        self.assertEqual(ticket, await self.store.operation_resume_for_source(request.run_id, request.run_id))
        events = [e for e in await self.store.events(request.run_id) if e.kind == REQUIREMENTS_EVENT]
        self.assertEqual(len(events), 1)
        self.assertEqual(events[0].payload, {"source_run_id": request.run_id,
            "next_run_id": ticket["next_run_id"], "segment": 1,
            "fingerprint": ticket["fingerprint"], "requirements": proof})
        await self.store.stop_durable_operation(request.run_id, "success")  # stale observer
        self.assertEqual(await self.store.pending_operation_resume(request.run_id, request.run_id), ticket)
        record, fresh = await self.store.accept(self.continuation(request, ticket), self.context)
        self.assertTrue(fresh)
        self.assertEqual(record.status, "queued")
        admitted = await self.store.operation_resume_for_source(request.run_id, request.run_id)
        self.assertEqual(admitted, {**ticket, "state": "admitted"})
        self.assertIsNone(await self.store.pending_operation_resume(request.run_id, request.run_id))
        self.assertEqual(await self.store.get(request.run_id), original)
        self.assertEqual(await self.store.accepted_request(request.run_id), accepted)

    async def test_event_failure_rolls_back_ticket_and_reactivation(self):
        request, proof = await self.succeeded()
        original_event = self.store._event
        def fail(*args, **kwargs):
            if args[2] == REQUIREMENTS_EVENT:
                raise RuntimeError("synthetic event persistence failure")
            return original_event(*args, **kwargs)
        with patch.object(self.store, "_event", side_effect=fail):
            with self.assertRaises(RuntimeError):
                await self.reserve(request.run_id, proof)
        self.assertIsNone(await self.store.operation_resume_for_source(request.run_id, request.run_id))
        self.assertEqual((await self.store.durable_operation(request.run_id))["state"], "success")
        self.assertEqual((await self.store.get(request.run_id)).status, "success")

    async def test_source_output_input_and_authority_are_checked_not_only_client_hash(self):
        request, proof = await self.succeeded()
        for field in ("source_output_digest", "input_digest", "authority_digest"):
            with self.subTest(field=field):
                changed = {**proof, field: "f" * 64}
                with self.assertRaises(IdempotencyConflict):
                    await self.reserve(request.run_id, changed)
        self.assertIsNone(await self.store.operation_resume_for_source(request.run_id, request.run_id))
        with self.assertRaises(ValueError):
            await self.reserve(request.run_id, {**proof, "version": True})

    async def test_same_key_changed_proof_and_competing_keys_cannot_fork(self):
        request, proof = await self.succeeded()
        other = self.store if isinstance(self.store, legacy.SqliteRuntimeStore) else await self.open_store()
        results = await asyncio.gather(self.reserve(request.run_id, proof, key="left"),
            self.reserve(request.run_id, proof, key="right", store=other), return_exceptions=True)
        self.assertEqual(sum(isinstance(r, dict) for r in results), 1)
        self.assertEqual(sum(isinstance(r, IdempotencyConflict) for r in results), 1)
        ticket = next(r for r in results if isinstance(r, dict))
        with self.assertRaises(IdempotencyConflict):
            await self.reserve(request.run_id, {**proof, "revision": "review-c"}, key=ticket["idempotency_key"])
        with self.assertRaises(IdempotencyConflict):
            await self.store.request_operation_resume(request.run_id, request.run_id,
                ticket["idempotency_key"], ticket["fingerprint"], now=self.now)

    async def test_no_blanket_completed_admission_or_default_recovery(self):
        request, _ = await self.succeeded()
        with self.assertRaises(IdempotencyConflict):
            await self.store.request_operation_resume(request.run_id, request.run_id, "legacy", "legacy", now=self.now)
        guessed = {"source_run_id": request.run_id, "next_run_id": "guessed-a", "segment": 1}
        with self.assertRaises(IdempotencyConflict):
            await self.store.accept(self.continuation(request, guessed), self.context)

    async def test_missing_duplicate_or_corrupt_event_never_downgrades_to_legacy(self):
        for mode in ("missing", "duplicate", "corrupt"):
            with self.subTest(mode=mode):
                request, proof = await self.succeeded("origin-" + mode)
                ticket = await self.reserve(request.run_id, proof)
                await self.damage_event(request.run_id, mode)
                for read in (self.store.operation_resume(request.run_id, "requirements-a"),
                             self.store.pending_operation_resume(request.run_id, request.run_id),
                             self.store.operation_resume_for_source(request.run_id, request.run_id)):
                    with self.assertRaises(IdempotencyConflict):
                        await read
                with self.assertRaises(IdempotencyConflict):
                    await self.store.accept(self.continuation(request, ticket), self.context)
                self.assertEqual((await self.store.get(request.run_id)).status, "success")

    async def test_expiry_exhaustion_and_original_admission_fields_remain_bound(self):
        for ident, kwargs in (("expired", {"expires": self.now - 1}), ("exhausted", {"max_segments": 1})):
            request, proof = await self.succeeded(ident, **kwargs)
            with self.assertRaises(IdempotencyConflict):
                await self.reserve(request.run_id, proof)
        request, proof = await self.succeeded()
        ticket = await self.reserve(request.run_id, proof)
        next_request = self.continuation(request, ticket)
        for changed in (replace(next_request, input="different"), replace(next_request, model_ref="foreign"),
                        replace(next_request, continuation=replace(next_request.continuation, expires_at=self.now + 7200))):
            with self.assertRaises(IdempotencyConflict):
                await self.store.accept(changed, self.context)
        self.assertEqual((await self.store.operation_resume_for_source(request.run_id, request.run_id))["state"], "pending")

    async def test_cancel_optin_tombstones_completed_source_without_rewriting_it(self):
        for outcome in ("cancelled", "revoked", "expired", "exhausted"):
            request, proof = await self.succeeded("origin-" + outcome)
            original = await self.store.get(request.run_id)
            await self.store.stop_durable_operation(request.run_id, outcome)
            self.assertEqual((await self.store.durable_operation(request.run_id))["state"], "success")
            await self.store.stop_durable_operation(request.run_id, outcome, completed_requirements=True)
            with self.assertRaises(IdempotencyConflict):
                await self.reserve(request.run_id, proof)
            self.assertEqual((await self.store.durable_operation(request.run_id))["state"], outcome)
            self.assertEqual(await self.store.get(request.run_id), original)

    async def test_cancel_pending_ticket_keeps_original_and_blocks_admission(self):
        request, proof = await self.succeeded()
        original = await self.store.get(request.run_id)
        ticket = await self.reserve(request.run_id, proof)
        await self.store.stop_durable_operation(request.run_id, "cancelled")
        self.assertEqual(await self.reserve(request.run_id, proof), ticket)
        self.assertIsNone(await self.store.pending_operation_resume(request.run_id, request.run_id))
        with self.assertRaises(IdempotencyConflict):
            await self.store.accept(self.continuation(request, ticket), self.context)
        self.assertEqual(await self.store.get(request.run_id), original)

    async def test_cancel_racing_consumption_never_changes_completed_source(self):
        request, proof = await self.succeeded()
        original = await self.store.get(request.run_id)
        ticket = await self.reserve(request.run_id, proof)
        results = await asyncio.gather(
            self.store.accept(self.continuation(request, ticket), self.context),
            self.store.stop_durable_operation(request.run_id, "cancelled"), return_exceptions=True)
        self.assertTrue(all(not isinstance(value, BaseException) or
                            isinstance(value, IdempotencyConflict) for value in results))
        self.assertEqual((await self.store.durable_operation(request.run_id))["state"], "cancelled")
        next_run = await self.store.get(ticket["next_run_id"])
        self.assertTrue(next_run is None or next_run.cancel_requested or next_run.status == "cancelled")
        self.assertEqual(await self.store.get(request.run_id), original)
        self.assertIsNone(await self.store.pending_operation_resume(request.run_id, request.run_id))

    async def test_successful_ancestry_proofs_remain_bound_across_two_segments(self):
        request, proof = await self.succeeded()
        original = await self.store.get(request.run_id)
        ticket = await self.reserve(request.run_id, proof)
        next_request = self.continuation(request, ticket)
        await self.store.accept(next_request, self.context)
        await self.store.transition(next_request.run_id, "running")
        await self.store.append_event(next_request.run_id, STARTED, {"name": "process-record", "version": 1,
            "input_digest": proof["input_digest"], "origin_run_id": request.run_id,
            "resume_run_id": request.run_id})
        output = {"result": "a later requirement"}
        await self.store.transition(next_request.run_id, "success", output=output)
        await self.store.stop_durable_operation(request.run_id, "success")
        previous = await self.store.get(next_request.run_id)
        second_proof = {**proof, "revision": "review-c", "source_output_digest": _digest(output),
                        "next_step_key": "review-c", "next_step_digest": _digest(["read-c"])}
        key = "requirements-c"
        second = await self.store.request_operation_resume(request.run_id, next_request.run_id, key,
            requirements_fingerprint(request.run_id, next_request.run_id, key, second_proof),
            now=self.now, requirements=second_proof)
        self.assertEqual(second["segment"], 2)
        await self.store.accept(self.continuation(next_request, second), self.context)
        self.assertEqual((await self.store.operation_resume_for_source(request.run_id, request.run_id))["requirements"], proof)
        self.assertEqual((await self.store.operation_resume_for_source(request.run_id, next_request.run_id))["requirements"], second_proof)
        self.assertEqual(await self.store.get(request.run_id), original)
        self.assertEqual(await self.store.get(next_request.run_id), previous)
        accepted = await self.store.accepted_request(second["next_run_id"])
        self.assertEqual(accepted.request.continuation.expires_at, request.continuation.expires_at)
        self.assertEqual(accepted.request.continuation.max_segments, request.continuation.max_segments)

    async def test_previous_installed_reader_can_read_without_claiming_writer_adoption(self):
        interpreter = os.environ.get("OPENAGENT_REQUIREMENTS_PREVIOUS_PYTHON")
        if not interpreter:
            self.skipTest("previous installed 1.1.3 reader required")
        request, proof = await self.succeeded()
        ticket = await self.reserve(request.run_id, proof)
        original = await self.store.get(request.run_id)
        payload = {"backend": "postgres" if hasattr(self, "schema") else "sqlite",
                   "path": str(self.path), "dsn": os.environ.get("OPENAGENT_TEST_POSTGRES_DSN"),
                   "schema": getattr(self, "schema", None)}
        await self.store.close()
        code = r'''import asyncio,json,sys,importlib.metadata
async def main():
 p=json.load(sys.stdin)
 if p['backend']=='postgres':
  from openagent_storage_postgres import PostgresRuntimeStore
  store=PostgresRuntimeStore(p['dsn'],agent_id='agent-a',schema=p['schema']);package='openagent-storage-postgres'
 else:
  from openagent_storage_sqlite import SqliteRuntimeStore
  store=SqliteRuntimeStore(p['path']);package='openagent-storage-sqlite'
 await store.start()
 try:
  row=await store.get('origin-a');ticket=await store.operation_resume('origin-a','requirements-a')
  print(json.dumps({'version':importlib.metadata.version(package),'status':row.status,'output':row.output,'digest':row.request_digest,'ticket':ticket}))
 finally:await store.close()
asyncio.run(main())'''
        reply = await asyncio.to_thread(subprocess.run, [interpreter, "-I", "-B", "-c", code],
                                        input=json.dumps(payload), text=True, capture_output=True, timeout=30)
        self.assertEqual(reply.returncode, 0, reply.stderr[-2000:])
        observed = json.loads(reply.stdout)
        self.assertEqual(observed["version"], "1.1.3")
        self.assertEqual((observed["status"], observed["output"], observed["digest"]),
                         (original.status, original.output, original.request_digest))
        self.assertEqual(observed["ticket"], {k: v for k, v in ticket.items() if k != "requirements"})
        self.store = await self.open_store()
        self.assertEqual(await self.store.operation_resume_for_source(request.run_id, request.run_id), ticket)

    async def test_restart_retains_proof_and_capacity_cap_is_not_reset(self):
        request, proof = await self.succeeded()
        ticket = await self.reserve(request.run_id, proof)
        await self.store.close()
        self.store = await self.open_store()
        self.assertEqual(await self.store.pending_operation_resume(request.run_id, request.run_id), ticket)
        request, proof = await self.succeeded("quota-origin")
        for index in range(99):
            ident = "busy-" + str(index)
            descriptor = OperationContinuation(ident, "process-record", 1, self.now + 3600, 60, 8)
            await self.store.accept(OperationRunRequest(ident, "session-a", ident, "record",
                                                      continuation=descriptor), self.context)
        with self.assertRaises(ValueError):
            await self.reserve(request.run_id, proof)
        self.assertIsNone(await self.store.operation_resume_for_source(request.run_id, request.run_id))


class SqliteRequirementsStorage(RequirementsStoreCases, unittest.IsolatedAsyncioTestCase):
    make_store = legacy.SqliteOperationResumeStorage.make_store

    async def damage_event(self, origin, mode):
        db = self.store.connection
        row = db.execute("SELECT sequence,metadata_json FROM domain_events WHERE run_id=? AND event_type=?",
                         (origin, REQUIREMENTS_EVENT)).fetchone()
        if mode == "missing":
            db.execute("DELETE FROM domain_events WHERE sequence=?", (row[0],))
        elif mode == "duplicate":
            await self.store.append_event(origin, REQUIREMENTS_EVENT, json.loads(row[1]))
        else:
            payload = json.loads(row[1]);payload["requirements"]["next_step_digest"] = "e" * 64
            db.execute("DELETE FROM domain_events WHERE sequence=?", (row[0],))
            await self.store.append_event(origin, REQUIREMENTS_EVENT, payload)


@unittest.skipUnless(os.environ.get("OPENAGENT_TEST_POSTGRES_DSN"), "disposable PostgreSQL required")
class PostgresRequirementsStorage(RequirementsStoreCases, unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.schema = "oa_requirements_" + uuid4().hex
        await super().asyncSetUp()
        self.addAsyncCleanup(self.drop_schema)

    make_store = legacy.PostgresOperationResumeStorage.make_store
    drop_schema = legacy.PostgresOperationResumeStorage.drop_schema

    async def damage_event(self, origin, mode):
        async with self.store._db() as db:
            row = await (await db.execute("SELECT seq,payload FROM events WHERE agent=%s AND run_id=%s AND kind=%s",
                                          ("agent-a", origin, REQUIREMENTS_EVENT))).fetchone()
            if mode == "missing":
                await db.execute("DELETE FROM events WHERE seq=%s", (row["seq"],))
            elif mode == "duplicate":
                await self.store._event(db, origin, REQUIREMENTS_EVENT, row["payload"])
            else:
                from psycopg.types.json import Jsonb
                payload = row["payload"];payload["requirements"]["next_step_digest"] = "e" * 64
                await db.execute("UPDATE events SET payload=%s WHERE seq=%s", (Jsonb(payload), row["seq"]))
