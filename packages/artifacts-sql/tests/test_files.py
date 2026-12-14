from dataclasses import replace
from hashlib import sha256
import os
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from uuid import uuid4

import sqlalchemy as sa
from sqlalchemy.ext.asyncio import create_async_engine

from openagent_core.contracts import ExecutionContext, PrincipalRef, RunRequest
from openagent_core.engine import AgentExecutor
from openagent_core.runtime import Runtime, RuntimeServices, RuntimeSettings, ServiceRegistry, execution_scope
from openagent_storage_sqlite import SqliteRuntimeStore
from openagent_artifacts_sql import SqlSessionFiles


class SessionFilesTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.db = create_async_engine(os.getenv("OPENAGENT_TEST_ARTIFACT_SQL_URL", "sqlite+aiosqlite:///:memory:"))
        self.addAsyncCleanup(self.db.dispose)
        self.schema = None
        if self.db.dialect.name == "postgresql":
            self.schema = "test_files_" + uuid4().hex
            async with self.db.begin() as connection:
                await connection.execute(sa.schema.CreateSchema(self.schema))
            self.addAsyncCleanup(self.drop_schema)
        self.files = SqlSessionFiles(self.db, self, schema=self.schema, chunk_bytes=4, max_bytes=64)
        await self.files.initialize()
        await self.files.initialize()
        principal = PrincipalRef("fixture", "one", "alice")
        self.ctx = ExecutionContext(principal, principal, principal, "private", "agent", (principal,))
        self.denied = set()
        root = Path(self.enterContext(TemporaryDirectory()))
        self.runs = SqliteRuntimeStore(root / "runs.sqlite")
        await self.runs.start()
        self.addAsyncCleanup(self.runs.close)
        self.executor = AgentExecutor(self)
        services = RuntimeServices(self.runs, self.executor, self, registry=ServiceRegistry({
            "attachments.publisher": self.files,
        }))
        self.runtime = Runtime(RuntimeSettings("agent"), services)
        self.data = b"%PDF-1.7\n12341234%%EOF"

    async def drop_schema(self):
        async with self.db.begin() as connection:
            await connection.execute(sa.schema.DropSchema(self.schema, cascade=True))

    async def authorize(self, context, action, resource, *, audience=()):
        return resource.tenant_id == context.tenant_id and action not in self.denied

    async def publish(self, ctx, run="run"):
        with execution_scope(self.runtime, ctx, run):
            return await self.files.publish_content(ctx, self.data, filename="manual.pdf", mime_type="application/pdf")

    async def counts(self):
        async with self.files.engine.connect() as connection:
            counts = []
            for name in ("oa_session_artifacts", "oa_session_file_chunks"):
                counts.append(await connection.scalar(sa.select(sa.func.count()).select_from(sa.table(name, schema=self.schema))))
            return counts

    async def test_boundaries_deduplication_and_corruption(self):
        item = await self.publish(self.ctx)
        self.assertEqual(item, await self.publish(self.ctx))
        self.assertEqual((await self.counts())[0], 1)
        ident = item["artifact_id"]
        data = await self.files.read(self.ctx, artifact_id=ident)
        self.assertEqual(data.content, self.data)
        self.assertEqual(data.sha256, sha256(self.data).hexdigest())
        with self.assertRaises(LookupError):
            await self.files.resolve_session_output(self.ctx, "other", ident)
        with self.assertRaises(LookupError):
            await self.files.resolve(replace(self.ctx, session_id="other"), ident)
        bob = PrincipalRef("fixture", "one", "bob")
        with self.assertRaises(LookupError):
            await self.files.resolve(replace(self.ctx, audience=(bob,)), ident)
        self.denied.add("artifact.read")
        with self.assertRaises(PermissionError):
            await self.files.read(self.ctx, artifact_id=ident)
        self.denied.clear()
        async with self.files.engine.begin() as connection:
            table = sa.table("oa_session_file_chunks", sa.column("data", sa.LargeBinary), schema=self.schema)
            await connection.execute(table.update().values(data=b"oops"))
        with self.assertRaises(IOError):
            await self.files.read(self.ctx, artifact_id=ident)
        with self.assertRaises(IOError):
            await self.publish(self.ctx)

    async def test_failed_publications_leave_no_bytes(self):
        with self.assertRaises(PermissionError):
            await self.files.publish_content(self.ctx, self.data, filename="manual.pdf", mime_type="application/pdf")
        self.denied.add("artifact.publish")
        with self.assertRaises(PermissionError):
            await self.publish(self.ctx)
        self.assertEqual(await self.counts(), [0, 0])
        self.denied.clear()

        async def too_large():
            yield self.data
            yield self.data * 4

        with execution_scope(self.runtime, self.ctx, "run"), self.assertRaises(ValueError):
            await self.files.publish_stream(self.ctx, too_large(), filename="manual.pdf", mime_type="application/pdf")
        self.assertEqual(await self.counts(), [0, 0])

    async def test_erasure_participates_in_host_transaction_and_is_tenant_scoped(self):
        other = PrincipalRef("fixture", "two", "alice")
        ctx = ExecutionContext(other, other, other, "private", "agent", (other,))
        one = (await self.publish(self.ctx))["artifact_id"]
        two = (await self.publish(ctx))["artifact_id"]
        before = await self.counts()
        with self.assertRaises(RuntimeError):
            async with self.db.begin() as connection:
                await self.files.erase_tenant("one", connection=connection)
                raise RuntimeError("host transaction rolled back")
        self.assertEqual(await self.counts(), before)
        async with self.db.begin() as connection:
            await self.files.erase_tenant("one", connection=connection)
        self.assertEqual(await self.counts(), [1, before[1] // 2])
        with self.assertRaises(LookupError):
            await self.files.resolve(self.ctx, one)
        self.assertEqual((await self.files.read(ctx, artifact_id=two)).content, self.data)
        await self.files.erase_tenant("two")
        self.assertEqual(await self.counts(), [0, 0])

    async def run_stream(self, *_args, **_kwargs):
        from openagent_core.artifacts import tool_delivery_marker
        marker = await tool_delivery_marker(self.data, "application/pdf", "manual.pdf", verify_bytes=True)
        self.assertIsNotNone(marker)
        self.unselected = await self.files.publish_content(
            self.ctx, b"other", filename="other.pdf", mime_type="application/pdf")
        answer = "Requested manual " + marker
        yield {"kind": "done", "text": answer, "final_answer": {"text": answer}}

    async def test_only_verified_completed_answer_is_downloadable(self):
        request = RunRequest("run", "private", "fixture", "Attach the manual")
        await self.runs.accept(request, self.ctx)
        await self.runs.transition("run", "running")
        with execution_scope(self.runtime, self.ctx, "run"):
            await self.executor.execute(request, self.ctx, self.runtime)
        with self.assertRaises(LookupError):
            await self.files.read_final_attachment(self.runtime, self.ctx, "run", self.unselected["artifact_id"])
        await self.runs.transition("run", "success")
        final = await self.runtime.final_answer("run", self.ctx)
        selected, = final.final_answer["attachments"]
        ident = selected["artifact_id"]
        self.assertEqual((await self.files.read_final_attachment(self.runtime, self.ctx, "run", ident)).content, self.data)
        with self.assertRaises(LookupError):
            await self.files.read_final_attachment(self.runtime, self.ctx, "run", self.unselected["artifact_id"])
        self.denied.add("run.replay")
        with self.assertRaises(PermissionError):
            await self.files.read_final_attachment(self.runtime, self.ctx, "run", ident)
