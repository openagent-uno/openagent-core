"""Exact PostgreSQL canonical publication and erasure in a disposable database."""
from dataclasses import replace
import asyncio
import os
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from uuid import uuid4

from openagent_core import (
    CapabilityCatalog, ExecutionContext, FunctionSource, PrincipalRef, RunRequest,
    Runtime, RuntimeServices, RuntimeSettings, ToolDefinition,
)
from openagent_core.content_privacy import (
    ContentFragment, ContentOrigin, PrivacyConflict, PrivacyFence,
    PrivacyRequest, ToolResultPrivacyPublisher, ToolResultProvenance,
)


class PostgresRuntimePrivacy(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        dsn = os.environ.get("OPENAGENT_TEST_POSTGRES_DSN")
        if not dsn:
            self.skipTest("OPENAGENT_TEST_POSTGRES_DSN is not configured")
        from openagent_storage_postgres import PostgresRuntimeStore
        from openagent_storage_postgres.content_privacy import PostgresContentPrivacyStore
        from openagent_storage_postgres.runtime_privacy import (
            PostgresRuntimeContentPrivacySink, PostgresToolResultPrivacyPublisher,
        )

        self.coverage = frozenset({"terminal-public-run"})
        schema = "oa_runtime_privacy_" + uuid4().hex
        self.store = PostgresRuntimeStore(dsn, agent_id="agent", schema=schema)
        self.ledger = PostgresContentPrivacyStore(self.store, required_surfaces=self.coverage)
        self.publisher = PostgresToolResultPrivacyPublisher(self.store, self.ledger)
        self.sink = PostgresRuntimeContentPrivacySink(self.store, self.ledger)
        await self.store.start()
        self.addAsyncCleanup(self.store.close)
        self.origin = ContentOrigin("tenant", "source", "grant-a", 1)
        self.other = replace(self.origin, group_id="grant-b")
        self.request = PrivacyRequest("erase-a", "tenant", "source", "grant-a", 1, "redact")
        self.principal = PrincipalRef("host", "tenant", "alice")

    def context(self, session):
        p = self.principal
        return ExecutionContext(p, p, p, session, "agent", (p,))

    async def begin(self, run_id, session, origin, private_argument):
        context = self.context(session)
        await self.store.accept(RunRequest(run_id, session, "key", "unrelated human text"), context)
        await self.store.transition(run_id, "running")
        await self.publisher.begin_tool(context, run_id, "call", {"source_id": "read", "name": "read"},
                                        {"query": private_argument}, (origin,))
        return context

    async def publish(self, run, context, origin, private_value):
        result = {"data": private_value, "public": "neutral"}
        partition = ToolResultProvenance((
            ContentFragment(("data",), (origin,)), ContentFragment(("public",), ()),
        ))
        await self.publisher.publish_tool_result(context, run, "call", result, partition)

    async def canonical(self, run):
        async with self.store._db() as db:
            tool = await (await db.execute("SELECT intent,result,error,finished FROM tool_calls WHERE agent=%s AND run_id=%s",
                                           ("agent", run))).fetchone()
            messages = await (await db.execute("SELECT role,body FROM messages WHERE agent=%s AND run_id=%s ORDER BY session_seq",
                                               ("agent", run))).fetchall()
            events = await (await db.execute("SELECT kind,payload FROM events WHERE agent=%s AND run_id=%s ORDER BY seq",
                                             ("agent", run))).fetchall()
            return {"tool": tool, "messages": messages, "events": events}

    async def test_real_canonical_result_erase_preserves_another_grant(self):
        other_context = await self.begin("other", "other-session", self.other, "other-query")
        await self.publish("other", other_context, self.other, "other-private-result")
        await self.store.transition("other", "success", output="other-derived-answer")
        context = await self.begin("selected", "selected-session", self.origin, "selected-private-query")
        await self.publish("selected", context, self.origin, "selected-private-result")
        await self.store.append_event("selected", "run.stream", {"kind": "delta", "text": "selected-private-delta"})
        await self.store.append_event("selected", "run.stream", {"kind": "done", "text": "selected-private-final"})
        await self.store.transition("selected", "success", output="selected-private-answer")
        before = await self.canonical("selected")
        self.assertIn("selected-private-result", str(before["tool"]["result"]))
        self.assertIn("selected-private-result", str(before["messages"]))
        self.assertIn("selected-private-result", str(before["events"]))
        self.assertEqual(await self.publisher.sessions_for_request(self.request), ("selected-session",))
        enqueued = await self.ledger.enqueue(self.request)
        self.assertGreaterEqual(enqueued.remaining_revisions, 11)
        blocked = await self.ledger.process(self.request.request_id, (self.sink,), covered_surfaces=frozenset())
        self.assertEqual(blocked.reason, "coverage_incomplete")
        completed = await self.ledger.process(self.request.request_id, (self.sink,), covered_surfaces=self.coverage)
        self.assertEqual((completed.status, completed.remaining_revisions), ("complete", 0))
        after = await self.canonical("selected")
        self.assertNotIn("selected-private", str(after))
        self.assertEqual(after["tool"]["result"], {"data": None, "public": "neutral"})
        self.assertIn("neutral", str(after["messages"]))
        self.assertIn("unrelated human text", str(after["messages"]))
        self.assertIsNone((await self.store.get("selected")).output)
        self.assertIn("other-private-result", str(await self.canonical("other")))
        self.assertEqual((await self.store.get("other")).output, "other-derived-answer")
        self.assertEqual((await self.ledger.process(self.request.request_id, (self.sink,),
                                                    covered_surfaces=self.coverage)).status, "complete")

    async def test_revoked_after_intent_closes_without_storing_late_result(self):
        context = await self.begin("selected", "selected-session", self.origin, "private-query")
        await self.ledger.enqueue(self.request)
        with self.assertRaises(PrivacyFence):
            await self.publish("selected", context, self.origin, "late-secret")
        await self.store.transition("selected", "failed")
        completed = await self.ledger.process(self.request.request_id, (self.sink,), covered_surfaces=self.coverage)
        self.assertEqual(completed.status, "complete")
        rows = await self.canonical("selected")
        self.assertTrue(rows["tool"]["finished"])
        self.assertIsNone(rows["tool"]["result"])
        self.assertNotIn("late-secret", str(rows))
        self.assertNotIn("private-query", str(rows))

    async def test_capability_catalog_uses_the_canonical_publisher_before_and_after_io(self):
        test = self
        context = self.context("catalog-session")
        calls = []

        class Allow:
            async def authorize(self, *args, **kwargs):
                return True

        async def intent(descriptor, arguments, admitted, call_id):
            self.assertEqual(admitted, context)
            return (self.origin,)

        async def read(arguments, admitted):
            calls.append(arguments)
            before = await self.canonical("catalog-run")
            self.assertEqual(before["tool"]["intent"]["arguments"], arguments)
            async with self.store._db() as db:
                scope = await (await db.execute(
                    "SELECT source_origins FROM privacy_runtime_intents WHERE agent=%s AND run_id=%s",
                    ("agent", "catalog-run"))).fetchone()
            self.assertTrue(scope["source_origins"])
            return {"private": "catalog-qa-result"}

        async def provenance(descriptor, result, admitted, call_id):
            return (self.origin,)

        policy = Allow()
        catalog = CapabilityCatalog(policy)
        source = FunctionSource((ToolDefinition("read", "Read", {}),), {"read": read})
        catalog.register("source", source, source, target_label="Source",
                         invocation_provenance=intent, result_provenance=provenance, privacy_fenced=True)

        async def execute(request, admitted, runtime):
            ref = (await catalog.discover(admitted))[0].tool_ref
            result = await catalog.call_tool(ref, {"query": "catalog-qa-query"}, admitted, call_id="catalog-call")
            test.assertEqual(result, {"private": "catalog-qa-result"})
            return "catalog-qa-derived"

        with tempfile.TemporaryDirectory() as directory:
            services = RuntimeServices(self.store, SimpleNamespace(execute=execute), policy, catalog, owns_store=False)
            services.registry.bind(ToolResultPrivacyPublisher, self.publisher)
            runtime = Runtime(RuntimeSettings("agent", Path(directory)), services)
            await runtime.start()
            try:
                await runtime.submit(RunRequest("catalog-run", context.session_id, "key", "human"), context)
                async with asyncio.timeout(8):
                    self.assertEqual((await runtime.wait("catalog-run", context)).status, "success")
                self.assertEqual(len(calls), 1)
                self.assertIn("catalog-qa-result", str(await self.canonical("catalog-run")))
                await self.ledger.enqueue(self.request)
                progress = await self.ledger.process(self.request.request_id, (self.sink,), covered_surfaces=self.coverage)
                self.assertEqual((progress.status, progress.remaining_revisions), ("complete", 0))
                self.assertNotIn("catalog-qa-", str(await self.canonical("catalog-run")))
                self.assertIsNone((await self.store.get("catalog-run")).output)
            finally:
                await runtime.close()

    async def test_result_only_callback_retains_canonical_result_coverage(self):
        context = self.context("result-only")
        await self.store.accept(RunRequest("result-only", context.session_id, "key", "human"), context)
        await self.store.transition("result-only", "running")
        await self.store.begin_tool("result-only", "call", {"source_id": "read", "name": "read"}, {"page": 1})
        await self.publish("result-only", context, self.origin, "result-only-qa")
        await self.store.transition("result-only", "success", output=None)
        await self.ledger.enqueue(self.request)
        result = await self.ledger.process(self.request.request_id, (self.sink,), covered_surfaces=self.coverage)
        self.assertEqual((result.status, result.remaining_revisions), ("complete", 0))
        after = await self.canonical("result-only")
        self.assertNotIn("result-only-qa", str(after))
        self.assertEqual(after["tool"]["intent"]["arguments"], {"page": 1})

    async def test_foreign_context_cannot_close_a_pending_call_and_changed_fragment_blocks(self):
        context = await self.begin("selected", "selected-session", self.origin, "query")
        with self.assertRaises(PrivacyConflict):
            await self.publish("selected", self.context("foreign-session"), self.origin, "unsafe")
        self.assertFalse((await self.canonical("selected"))["tool"]["finished"])
        await self.publish("selected", context, self.origin, "initial-secret")
        await self.store.transition("selected", "success", output=None)
        await self.ledger.enqueue(self.request)
        async with self.store._db() as db:
            await db.execute("UPDATE tool_calls SET result=%s WHERE agent=%s AND run_id=%s AND id=%s",
                             (self._json({"data": "human replacement", "public": "neutral"}), "agent", "selected", "call"))
        result = await self.ledger.process(self.request.request_id, (self.sink,), covered_surfaces=self.coverage)
        self.assertEqual(result.status, "blocked")
        self.assertIn("human replacement", str((await self.canonical("selected"))["tool"]))

    @staticmethod
    def _json(value):
        from psycopg.types.json import Jsonb
        return Jsonb(value)


if __name__ == "__main__":
    unittest.main()
