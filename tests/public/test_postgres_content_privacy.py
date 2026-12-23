"""PostgreSQL privacy metadata parity on an explicitly disposable database."""
import asyncio
from dataclasses import replace
import hashlib
import os
import threading
import unittest
from uuid import uuid4

from openagent_core.content_privacy import (
    ContentOrigin, ContentRevision, PrivacyConflict, PrivacyFence,
    PrivacyRequest, REQUIRED_CONTENT_SURFACES,
)


class PostgresPrivacy(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        dsn = os.environ.get("OPENAGENT_TEST_POSTGRES_DSN")
        if not dsn:
            self.skipTest("OPENAGENT_TEST_POSTGRES_DSN is not configured")
        from openagent_storage_postgres import PostgresRuntimeStore
        from openagent_storage_postgres.content_privacy import PostgresContentPrivacyStore

        self.runtime = PostgresRuntimeStore(dsn, agent_id="agent", schema="oa_privacy_" + uuid4().hex)
        self.peer = PostgresRuntimeStore(dsn, agent_id="agent", schema=self.runtime.schema)
        await self.runtime.start()
        self.addAsyncCleanup(self.runtime.close)
        await self.peer.start()
        self.addAsyncCleanup(self.peer.close)
        self.store = PostgresContentPrivacyStore(self.runtime)
        self.other = PostgresContentPrivacyStore(self.peer)
        await self.store.initialize()
        await self.other.initialize()
        self.origin = ContentOrigin("tenant-a", "source-a", "grant-a", 3)
        self.request = PrivacyRequest("request-a", "tenant-a", "source-a", "grant-a", 3, "redact")
        self.revision = ContentRevision("tenant-a", "tool-result", "v1", "sink-a", hashlib.sha256(b"value").hexdigest())

    async def test_exact_origin_inheritance_fence_and_sink_coverage(self):
        await self.store.record(self.revision, origins=(self.origin,))
        await self.other.record(replace(self.revision, artifact_id="summary"), parents=(("tool-result", "v1"),))
        await self.store.record(replace(self.revision, artifact_id="unrelated"))
        await self.store.record(replace(self.revision, artifact_id="new-consent"),
                                origins=(replace(self.origin, generation=4),))
        await self.store.record(replace(self.revision, tenant_id="tenant-b"),
                                origins=(replace(self.origin, tenant_id="tenant-b"),))
        with self.assertRaises(PrivacyConflict):
            await self.store.record(self.revision, origins=(replace(self.origin, tenant_id="tenant-b"),))
        with self.assertRaises(PrivacyConflict):
            await self.store.record(replace(self.revision, artifact_id="unknown"),
                                    parents=(("untracked", "v1"),))
        self.assertEqual((await self.other.enqueue(self.request)).remaining_revisions, 2)
        with self.assertRaises(PrivacyFence):
            await self.store.record(replace(self.revision, artifact_id="late"), origins=(self.origin,))
        with self.assertRaises(PrivacyFence):
            await self.store.record(replace(self.revision, artifact_id="late-derived"),
                                    parents=(("summary", "v1"),))
        calls = []

        class Sink:
            sink_id = "sink-a"

            async def apply(self, request, revision):
                calls.append(revision.artifact_id)
                return "complete"

        result = await self.store.process("request-a", (Sink(),), covered_surfaces=frozenset())
        self.assertEqual((result.status, result.reason, calls), ("blocked", "coverage_incomplete", []))
        result = await self.other.process("request-a", (Sink(),), covered_surfaces=REQUIRED_CONTENT_SURFACES)
        self.assertEqual(result.status, "complete")
        self.assertEqual(set(calls), {"summary", "tool-result"})
        self.assertEqual((await self.store.enqueue(self.request)).status, "complete")
        with self.assertRaises(PrivacyConflict):
            await self.store.enqueue(replace(self.request, group_id="grant-b"))

    async def test_external_writer_and_revocation_serialize_across_workers(self):
        entered, release = threading.Event(), threading.Event()

        def publish():
            entered.set()
            if not release.wait(5):
                raise RuntimeError("fixture publication timeout")

        with self.assertRaises(PrivacyConflict):
            await self.store.publish(self.revision, publish=publish, origins=(self.origin,))
        self.assertFalse(entered.is_set())
        await self.store.record(self.revision, origins=(self.origin,))
        publication = asyncio.create_task(self.store.publish(self.revision, publish=publish, origins=(self.origin,)))
        try:
            self.assertTrue(await asyncio.to_thread(entered.wait, 3))
            revocation = asyncio.create_task(self.other.enqueue(self.request))
            await asyncio.sleep(.05)
            self.assertFalse(revocation.done())
            publication.cancel()
            await asyncio.sleep(.05)
            self.assertFalse(revocation.done())
        finally:
            release.set()
        with self.assertRaises(asyncio.CancelledError):
            await publication
        self.assertEqual((await revocation).remaining_revisions, 1)
        with self.assertRaises(PrivacyFence):
            await self.store.publish(self.revision, publish=publish, origins=(self.origin,))

    async def test_uncertain_subject_and_exact_worker_lease(self):
        await self.store.record(self.revision, origins=(self.origin,))
        scoped = replace(self.request, request_id="subject-request", subjects=("subject-a",))
        await self.store.enqueue(scoped)
        calls = []
        entered, release = asyncio.Event(), asyncio.Event()

        class Sink:
            sink_id = "sink-a"

            async def apply(self, request, revision):
                calls.append(request.request_id)
                entered.set()
                await release.wait()
                return "complete"

        denied = await self.store.process(scoped.request_id, (Sink(),), covered_surfaces=REQUIRED_CONTENT_SURFACES)
        self.assertEqual((denied.status, denied.reason, calls), ("blocked", "subject_scope_unknown", []))
        await self.store.enqueue(self.request)
        worker = asyncio.create_task(
            self.store.process(self.request.request_id, (Sink(),), covered_surfaces=REQUIRED_CONTENT_SURFACES)
        )
        try:
            await asyncio.wait_for(entered.wait(), 3)
            rival = await self.other.process(self.request.request_id, (Sink(),), covered_surfaces=REQUIRED_CONTENT_SURFACES)
            self.assertEqual(rival.status, "processing")
            self.assertEqual(calls, ["request-a"])
        finally:
            release.set()
        self.assertEqual((await worker).status, "complete")

    async def test_same_transaction_rollback_and_immutable_coverage(self):
        from openagent_storage_postgres.content_privacy import PostgresContentPrivacyStore
        with self.assertRaises(PrivacyConflict):
            await PostgresContentPrivacyStore(self.peer, required_surfaces=frozenset({"other"})).initialize()
        with self.assertRaises(RuntimeError):
            async with self.runtime._db() as db:
                await self.store._record_transaction(db, self.revision, (self.origin,))
                raise RuntimeError("fixture rollback")
        self.assertEqual((await self.store.enqueue(self.request)).remaining_revisions, 0)
        with self.assertRaises(PrivacyFence):
            await self.store.record(self.revision, origins=(self.origin,))


if __name__ == "__main__":
    unittest.main()
