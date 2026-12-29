"""Fresh, publisher-bound histories on disposable PostgreSQL schemas."""

import asyncio
import os
import unittest
from uuid import uuid4

from openagent_core import ExecutionContext, PrincipalRef, RunRequest
from openagent_core.content_privacy import PrivacyFence


class ProtectedHistory(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.dsn = os.environ.get("OPENAGENT_TEST_POSTGRES_DSN")
        if not self.dsn:
            self.skipTest("OPENAGENT_TEST_POSTGRES_DSN is not configured")
        self.schema = "oa_history_" + uuid4().hex

    def store(self, *, agent="agent", protected=True, publish=True):
        from openagent_storage_postgres import PostgresRuntimeStore
        from openagent_storage_postgres.content_privacy import PostgresContentPrivacyStore
        from openagent_storage_postgres.runtime_privacy import PostgresToolResultPrivacyPublisher

        store = PostgresRuntimeStore(self.dsn, agent_id=agent, schema=self.schema,
                                     protected_history=protected)
        self.addAsyncCleanup(store.close)
        if publish:
            PostgresToolResultPrivacyPublisher(store, PostgresContentPrivacyStore(store))
        return store

    async def submit(self, store):
        p = PrincipalRef("host", "tenant", "owner")
        context = ExecutionContext(p, p, p, "session", "agent", (p,))
        await store.accept(RunRequest("run", "session", "request", "retained text"), context)

    async def test_empty_legacy_schema_cannot_be_adopted(self):
        previous = self.store(protected=False, publish=False)
        await previous.start()
        await previous.close()
        with self.assertRaises(PrivacyFence):
            await self.store().start()
        await self.store(protected=False, publish=False).start()

    async def test_legacy_history_is_preserved(self):
        ordinary = self.store(protected=False, publish=False)
        await ordinary.start()
        await self.submit(ordinary)
        with self.assertRaises(PrivacyFence):
            await self.store().start()
        async with ordinary._db() as db:
            row = await (await db.execute("SELECT id FROM runs")).fetchone()
            self.assertEqual(row["id"], "run")

    async def test_no_publisher_cannot_create_or_reopen(self):
        with self.assertRaises(PrivacyFence):
            await self.store(publish=False).start()
        first = self.store()
        await first.start()
        await first.close()
        with self.assertRaises(PrivacyFence):
            await self.store(publish=False).start()
        with self.assertRaises(PrivacyFence):
            await self.store(protected=False, publish=False).start()
        with self.assertRaises(PrivacyFence):
            await self.store(protected=False).start()
        with self.assertRaises(PrivacyFence):
            await self.store(agent="other").start()

    async def test_matching_publishers_share_schema_and_survive_restart(self):
        a, b = self.store(), self.store()
        await asyncio.gather(a.start(), b.start())
        await self.submit(a)
        await a.close()
        await b.close()
        reopened = self.store()
        await reopened.start()
        async with reopened._db() as db:
            row = await (await db.execute("SELECT id FROM runs")).fetchone()
            self.assertEqual(row["id"], "run")

    async def test_competing_profiles_cannot_share_a_fresh_schema(self):
        clients = self.store(), self.store(protected=False, publish=False)
        outcomes = await asyncio.gather(*(s.start() for s in clients), return_exceptions=True)
        self.assertEqual(outcomes.count(None), 1)
        self.assertEqual(sum(isinstance(item, PrivacyFence) for item in outcomes), 1)

    async def test_requires_boolean_opt_in(self):
        with self.assertRaises(ValueError):
            self.store(protected="off")

    async def test_incomplete_canonical_coverage_cannot_reserve_schema(self):
        from openagent_storage_postgres.content_privacy import PostgresContentPrivacyStore
        from openagent_storage_postgres.runtime_privacy import PostgresToolResultPrivacyPublisher

        partial = self.store(publish=False)
        PostgresToolResultPrivacyPublisher(
            partial, PostgresContentPrivacyStore(partial, required_surfaces={"transcripts"}),
        )
        with self.assertRaises(PrivacyFence):
            await partial.start()
        await self.store().start()
