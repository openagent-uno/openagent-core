"""Storage-level recovery authority, tested without an executor or provider."""
import asyncio
from dataclasses import replace
import os
from pathlib import Path
from tempfile import TemporaryDirectory
import time
import unittest
from uuid import NAMESPACE_URL, uuid4, uuid5

from openagent_core import ExecutionContext, PrincipalRef
from openagent_core.contracts import IdempotencyConflict
from openagent_core.durable_operations import OperationContinuation, OperationRunRequest
from openagent_storage_sqlite import SqliteRuntimeStore


class ResumeStoreCases:
    async def asyncSetUp(self):
        self.temporary = TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.path = Path(self.temporary.name) / "state.sqlite"
        self.stores = []
        self.store = await self.open_store()
        principal = PrincipalRef("host-a", "tenant-a", "owner-a")
        self.context = ExecutionContext(principal, principal, principal, "session-a", "agent-a",
                                        (principal,), deferred=True, delegation_id="grant-a")
        self.now = time.time()

    async def open_store(self):
        store = self.make_store()
        await store.start()
        self.stores.append(store)
        self.addAsyncCleanup(store.close)
        return store

    async def failed(self, ident="origin-a", *, expires=None, max_segments=8, status="failed"):
        descriptor = OperationContinuation(ident, "process-record", 1, expires or self.now + 3600,
                                           60, max_segments)
        request = OperationRunRequest(ident, "session-a", ident, '{"record":"a"}',
                                      continuation=descriptor)
        await self.store.accept(request, self.context)
        await self.store.transition(ident, "running")
        await self.store.transition(ident, status, output={"reason": "synthetic"})
        if status == "failed":
            await self.store.stop_durable_operation(ident, "failed")
        return request

    async def ticket(self, origin="origin-a", source=None, key="recover-a", fingerprint="identity-a"):
        return await self.store.request_operation_resume(origin, source or origin, key, fingerprint, now=self.now)

    def continuation(self, request, ticket):
        descriptor = replace(request.continuation, segment=ticket["segment"],
                             previous_run_id=ticket["source_run_id"])
        return replace(request, run_id=ticket["next_run_id"],
                       idempotency_key="segment-" + str(ticket["segment"]), continuation=descriptor)

    async def test_ticket_replay_and_atomic_admission_preserve_original_failed_receipt(self):
        request = await self.failed()
        original = await self.store.get("origin-a")
        accepted = await self.store.accepted_request("origin-a")
        ticket = await self.ticket()
        self.assertEqual(ticket, await self.ticket())
        events = await self.store.events("origin-a")
        requested = [e for e in events if e.kind == "run.operation.resume_requested"]
        self.assertEqual(len(requested), 1)
        self.assertEqual(requested[0].payload, {"source_run_id": "origin-a", "next_run_id": ticket["next_run_id"], "segment": 1})
        self.assertEqual(ticket["created_at"], self.now)
        self.assertEqual(ticket["next_run_id"], str(uuid5(NAMESPACE_URL, "openagent-operation:origin-a:1")))
        self.assertEqual(await self.store.pending_operation_resume("origin-a", "origin-a"), ticket)
        segment = self.continuation(request, ticket)
        record, fresh = await self.store.accept(segment, self.context)
        self.assertTrue(fresh)
        self.assertEqual(record.status, "queued")
        self.assertEqual((await self.store.durable_operation("origin-a"))["current_run_id"], ticket["next_run_id"])
        admitted = await self.store.operation_resume("origin-a", "recover-a")
        self.assertEqual(admitted, {**ticket, "state": "admitted"})
        self.assertIsNone(await self.store.pending_operation_resume("origin-a", "origin-a"))
        self.assertEqual(await self.store.get("origin-a"), original)
        self.assertEqual(await self.store.accepted_request("origin-a"), accepted)
        self.assertEqual(await self.ticket(source=ticket["next_run_id"]), admitted)
        self.assertFalse((await self.store.accept(segment, self.context))[1])

    async def test_competing_requests_and_changed_fingerprint_do_not_fork(self):
        await self.failed()
        results = await asyncio.gather(self.ticket(key="a"), self.ticket(key="b"), return_exceptions=True)
        self.assertEqual(sum(isinstance(x, dict) for x in results), 1)
        self.assertEqual(sum(isinstance(x, IdempotencyConflict) for x in results), 1)
        winner = next(x for x in results if isinstance(x, dict))
        with self.assertRaises(IdempotencyConflict):
            await self.ticket(key=winner["idempotency_key"], fingerprint="changed-authority")
        self.assertEqual((await self.store.durable_operation("origin-a"))["current_run_id"], "origin-a")

    async def test_no_blanket_failed_admission_and_immutable_fields_still_guard_ticket(self):
        request = await self.failed()
        guessed = {"segment": 1, "source_run_id": "origin-a",
                   "next_run_id": str(uuid5(NAMESPACE_URL, "openagent-operation:origin-a:1"))}
        with self.assertRaises(IdempotencyConflict):
            await self.store.accept(self.continuation(request, guessed), self.context)
        ticket = await self.ticket()
        next_request = self.continuation(request, ticket)
        for changed in (replace(next_request, input="changed"),
                        replace(next_request, model_ref="other-model"),
                        replace(next_request, run_id="unrelated-next"),
                        replace(next_request, continuation=replace(next_request.continuation, version=2)),
                        replace(next_request, continuation=replace(next_request.continuation,
                                                                 expires_at=self.now + 7200))):
            with self.subTest(change=changed):
                with self.assertRaises(IdempotencyConflict):
                    await self.store.accept(changed, self.context)
                self.assertEqual(await self.store.operation_resume("origin-a", "recover-a"), ticket)
        record, fresh = await self.store.accept(next_request, self.context)
        self.assertTrue(fresh)
        self.assertEqual(record.run_id, ticket["next_run_id"])

    async def test_cancel_or_revoke_failed_origin_tombstones_before_any_ticket(self):
        for state in ("cancelled", "revoked", "expired", "exhausted"):
            origin = "origin-" + state
            await self.failed(origin)
            original = await self.store.get(origin)
            await self.store.stop_durable_operation(origin, state)
            with self.assertRaises(IdempotencyConflict):
                await self.ticket(origin)
            self.assertEqual((await self.store.durable_operation(origin))["state"], state)
            self.assertEqual(await self.store.get(origin), original)

    async def test_cancel_after_ticket_does_not_reactivate_on_idempotent_replay(self):
        request = await self.failed()
        ticket = await self.ticket()
        original = await self.store.get("origin-a")
        await self.store.stop_durable_operation("origin-a", "cancelled")
        self.assertEqual(await self.ticket(), ticket)
        self.assertIsNone(await self.store.pending_operation_resume("origin-a", "origin-a"))
        with self.assertRaises(IdempotencyConflict):
            await self.store.accept(self.continuation(request, ticket), self.context)
        self.assertEqual((await self.store.durable_operation("origin-a"))["state"], "cancelled")
        self.assertEqual(await self.store.get("origin-a"), original)

    async def test_cancel_racing_admission_leaves_no_uncancelled_execution(self):
        request = await self.failed()
        ticket = await self.ticket()
        results = await asyncio.gather(self.store.accept(self.continuation(request, ticket), self.context),
                                       self.store.stop_durable_operation("origin-a", "cancelled"),
                                       return_exceptions=True)
        self.assertTrue(all(not isinstance(x, BaseException) or isinstance(x, IdempotencyConflict) for x in results))
        self.assertEqual((await self.store.durable_operation("origin-a"))["state"], "cancelled")
        self.assertIsNone(await self.store.pending_operation_resume("origin-a", "origin-a"))
        next_run = await self.store.get(ticket["next_run_id"])
        self.assertTrue(next_run is None or next_run.cancel_requested or next_run.status == "cancelled")
        self.assertEqual((await self.store.get("origin-a")).status, "failed")

    async def test_failed_cleanup_cannot_erase_a_pending_recovery(self):
        await self.failed()
        ticket = await self.ticket()
        await self.store.stop_durable_operation("origin-a", "failed")
        self.assertEqual((await self.store.durable_operation("origin-a"))["state"], "active")
        self.assertEqual(await self.store.pending_operation_resume("origin-a", "origin-a"), ticket)

    async def test_request_requires_current_failed_segment_and_original_limits(self):
        for name, options in (("success", {"status": "success"}),
                              ("cancelled", {"status": "cancelled"}),
                              ("interrupted", {"status": "interrupted"}),
                              ("expired", {"expires": self.now - 1}),
                              ("exhausted", {"max_segments": 1})):
            await self.failed(name, **options)
            with self.subTest(name=name):
                with self.assertRaises(IdempotencyConflict):
                    await self.ticket(name)

    async def test_restart_retains_ticket_without_mutating_source_or_budget(self):
        await self.failed()
        ticket = await self.ticket()
        await self.store.close()
        self.store = await self.open_store()
        self.assertEqual(await self.store.operation_resume("origin-a", "recover-a"), ticket)
        self.assertEqual(await self.store.pending_operation_resume("origin-a", "origin-a"), ticket)
        self.assertEqual((await self.store.get("origin-a")).status, "failed")
        self.assertEqual((await self.store.durable_operation("origin-a"))["segment"], 0)

    async def test_rearming_respects_initial_active_operation_capacity(self):
        await self.failed()
        for i in range(100):
            descriptor = OperationContinuation("active-" + str(i), "process-record", 1,
                                               self.now + 3600, 60, 8)
            await self.store.accept(OperationRunRequest(descriptor.origin_run_id, "session-a",
                                    descriptor.origin_run_id, "work", continuation=descriptor), self.context)
        with self.assertRaises(ValueError):
            await self.ticket()
        self.assertIsNone(await self.store.operation_resume("origin-a", "recover-a"))
        self.assertEqual((await self.store.durable_operation("origin-a"))["state"], "failed")


class SqliteOperationResumeStorage(ResumeStoreCases, unittest.IsolatedAsyncioTestCase):
    def make_store(self):
        return SqliteRuntimeStore(self.path)


@unittest.skipUnless(os.environ.get("OPENAGENT_TEST_POSTGRES_DSN"), "disposable PostgreSQL required")
class PostgresOperationResumeStorage(ResumeStoreCases, unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.schema = "oa_resume_test_" + uuid4().hex
        await super().asyncSetUp()
        self.addAsyncCleanup(self.drop_schema)

    def make_store(self):
        from openagent_storage_postgres import PostgresRuntimeStore
        return PostgresRuntimeStore(os.environ["OPENAGENT_TEST_POSTGRES_DSN"], agent_id="agent-a", schema=self.schema)

    async def drop_schema(self):
        import psycopg
        from psycopg import sql
        for store in self.stores:
            await store.close()
        async with await psycopg.AsyncConnection.connect(os.environ["OPENAGENT_TEST_POSTGRES_DSN"]) as db:
            await db.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(self.schema)))

    async def test_independent_workers_serialize_one_source_and_agent_namespaces(self):
        await self.failed()
        other = await self.open_store()
        results = await asyncio.gather(self.ticket(key="left"),
            other.request_operation_resume("origin-a", "origin-a", "right", "identity-b", now=self.now),
            return_exceptions=True)
        self.assertEqual(sum(isinstance(x, dict) for x in results), 1)
        self.assertEqual(sum(isinstance(x, IdempotencyConflict) for x in results), 1)
        from openagent_storage_postgres import PostgresRuntimeStore
        foreign = PostgresRuntimeStore(os.environ["OPENAGENT_TEST_POSTGRES_DSN"], agent_id="agent-b", schema=self.schema)
        await foreign.start()
        self.addAsyncCleanup(foreign.close)
        self.assertIsNone(await foreign.operation_resume("origin-a", "left"))
        self.assertIsNone(await foreign.pending_operation_resume("origin-a", "origin-a"))
