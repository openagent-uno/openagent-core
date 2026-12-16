"""Isolated publication and replay when logical instances reuse all local IDs."""

import asyncio
import json
import unittest
from contextlib import AsyncExitStack, asynccontextmanager
from dataclasses import replace
from pathlib import Path
from tempfile import TemporaryDirectory

from openagent_instances import InstancePool


class ResponseIsolationTest(unittest.IsolatedAsyncioTestCase):
    async def test_files_and_portable_ui_survive_eviction_and_reopen(self):
        from sqlalchemy.ext.asyncio import create_async_engine

        from openagent_artifacts_sql import SqlSessionFiles
        from openagent_core.artifacts import tool_delivery_marker
        from openagent_core.contracts import ExecutionContext, PrincipalRef, RunRequest
        from openagent_core.engine import AgentExecutor
        from openagent_core.runtime import Runtime, RuntimeServices, RuntimeSettings, ServiceRegistry
        from openagent_storage_sqlite import SqliteRuntimeStore

        base = Path(self.enterContext(TemporaryDirectory()))
        local = PrincipalRef("host", "tenant", "owner")
        ctx = ExecutionContext(local, local, local, "session", "agent", (local,), scopes=("response.ui",))
        outsider = PrincipalRef("host", "tenant", "other")
        denied = replace(ctx, author=outsider, initiator=outsider, authority=outsider, audience=(outsider,))
        request = RunRequest("run", "session", "input", "List and attach the records")
        markers = {"first": "orchid", "second": "lilac"}
        both_active = asyncio.Barrier(2)

        class Policy:
            async def authorize(self, context, action, resource, *, audience=()):
                return context.authority == local and resource.tenant_id == local.tenant_id

        @asynccontextmanager
        async def compose(key):
            root = base / key
            root.mkdir(exist_ok=True)
            policy = Policy()
            marker = markers[key]

            class Agent:
                async def run_stream(self, *_args, **_kwargs):
                    # Hold both execution scopes open through publication.
                    await asyncio.wait_for(both_active.wait(), 5)
                    shared = await tool_delivery_marker(b"header", "text/plain", "header.txt", verify_bytes=True)
                    private = await tool_delivery_marker(marker.encode(), "text/plain", "data.txt", verify_bytes=True)
                    block = {"version": 1, "type": "list", "title": "Records",
                             "fallback": marker, "items": [{"title": marker}]}
                    fence = chr(96) * 3
                    # Both runs publish the header. Only the first selects it for delivery.
                    header = shared if key == "first" else ""
                    text = f"{header}{fence}oa-ui\n{json.dumps(block)}\n{fence}{private}"
                    yield {"kind": "done", "text": text, "final_answer": {"text": text}}

            async with AsyncExitStack() as stack:
                engine = create_async_engine(f"sqlite+aiosqlite:///{root / 'files.sqlite'}")
                stack.push_async_callback(engine.dispose)
                files = SqlSessionFiles(engine, policy, chunk_bytes=3, max_bytes=64)
                await files.initialize()
                services = RuntimeServices(SqliteRuntimeStore(root / "runs.sqlite"), AgentExecutor(Agent()), policy,
                                           registry=ServiceRegistry({"attachments.publisher": files}))
                runtime = Runtime(RuntimeSettings("agent", root), services)
                await runtime.start()
                stack.push_async_callback(runtime.close)
                yield runtime, files

        async def write(pool, key):
            async with pool.acquire(key) as (runtime, _):
                await runtime.submit(request, ctx)
                result = await runtime.wait("run", ctx)
                self.assertEqual(result.status, "success", result)
                final = (await runtime.final_answer("run", ctx)).final_answer
                return [item["artifact_id"] for item in final["attachments"]]

        async with InstancePool(compose, capacity=2) as pool:
            async with asyncio.TaskGroup() as group:
                tasks = [group.create_task(write(pool, key)) for key in ("first", "second")]
            first, second = (task.result() for task in tasks)
        self.assertEqual(len(first), 2)
        self.assertEqual(len(second), 1)
        self.assertNotEqual(first[-1], second[-1])
        ids = {"first": first, "second": second}

        async def assert_replay(runtime, reader, expected_parts, expected_ids, text):
            final = (await runtime.final_answer("run", reader)).final_answer
            events = await runtime.events("run", 0, reader)
            done, = [e.payload for e in events if e.kind == "run.stream" and e.payload.get("kind") == "done"]
            self.assertEqual(done["final_answer"], final)
            for frame in (final, done):
                self.assertEqual(frame["text"], text)
                self.assertEqual(frame["parts"], expected_parts)
                self.assertEqual([a["artifact_id"] for a in frame.get("attachments", ())], expected_ids)
                if not expected_ids:
                    self.assertNotIn("artifact_id", str(frame))

        async with InstancePool(compose, capacity=1) as pool:
            for key in ("first", "second", "first"):
                other = "second" if key == "first" else "first"
                async with pool.acquire(key) as (runtime, files):
                    answer = (await runtime.final_answer("run", ctx)).final_answer
                    kinds = ["ui_block", "attachment"]
                    if key == "first":
                        kinds.insert(0, "attachment")
                    self.assertEqual([p["kind"] for p in answer["parts"]], kinds)
                    self.assertEqual(answer["parts"][-2]["block"]["items"], [{"title": markers[key]}])
                    self.assertEqual(answer["text"], markers[key])
                    self.assertNotIn(markers[other], str(answer))
                    self.assertEqual([a["artifact_id"] for a in answer["attachments"]], ids[key])
                    private = await files.read_final_attachment(runtime, ctx, "run", ids[key][-1])
                    self.assertEqual(private.content, markers[key].encode())
                    with self.assertRaises(LookupError):
                        await files.read(ctx, artifact_id=ids[other][-1])
                    with self.assertRaises(LookupError):
                        await files.read_final_attachment(runtime, ctx, "run", ids[other][-1])

                    # The same artifact ID exists in both stores, but selection is local.
                    header = await files.read(ctx, artifact_id=first[0])
                    self.assertEqual(header.content, b"header")
                    if key == "first":
                        self.assertEqual(header, await files.read_final_attachment(runtime, ctx, "run", first[0]))
                    else:
                        with self.assertRaises(LookupError):
                            await files.read_final_attachment(runtime, ctx, "run", first[0])
                    with self.assertRaises(PermissionError):
                        await runtime.final_answer("run", denied)
                    with self.assertRaises(PermissionError):
                        await files.read_final_attachment(runtime, denied, "run", ids[key][-1])

                    # Project each read independently, including the outer stream frame.
                    plain = [{"kind": "text", "text": markers[key]} if p["kind"] == "ui_block" else p
                             for p in answer["parts"]]
                    await assert_replay(runtime, replace(ctx, scopes=()), plain, ids[key], markers[key])
                    no_files = replace(ctx, scopes=("response.ui", "response.disable.file"))
                    await assert_replay(runtime, no_files, [answer["parts"][-2]], [], markers[key])
                    with self.assertRaises(LookupError):
                        await files.read_final_attachment(runtime, no_files, "run", ids[key][-1])
                    # A restricted replay must not overwrite the stored rich response.
                    await assert_replay(runtime, ctx, answer["parts"], ids[key], markers[key])
