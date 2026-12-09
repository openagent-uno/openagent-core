"""Embedded agent turns retain their host-resolved model across tool work."""
import asyncio
from contextlib import asynccontextmanager
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, patch

from aiohttp import web
from openai import APIStatusError
from openagent_core import (
    ExecutionContext, ModelCatalog, PrincipalRef, RunModelLease, RunModelRequestHeaders, RunModelResolver,
    RunRequest, Runtime, RuntimeServices, RuntimeSettings, ServiceRegistry, current_run_model,
)
from openagent_core.engine import AgentExecutor, AgentModelCatalog, ModelDispatcher
from openagent_core.models.dispatcher import TeamRouterProvider
from openagent_core.models.providers.openai.chat import OpenAIChat
from openagent_storage_sqlite import SqliteRuntimeStore


class RunModelResolution(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = Path(directory.name)
        principal = PrincipalRef("host-a", "tenant-a", "owner-a")
        self.context = ExecutionContext(principal, principal, principal, "session-a", "agent-a", (principal,))
        self.selection = "fixture:release-a"
        self.selected = []
        self.held = []
        self.headers = None
        self.dispatched = []
        self.entered = asyncio.Event()
        self.release = asyncio.Event()
        self.release.set()
        self.after_tool = lambda: None
        self.policy = SimpleNamespace(authorize=AsyncMock(return_value=True))
        self.dispatcher = ModelDispatcher([{"name": "fixture", "models": [
            {"model": "operator-default", "is_classifier": True}, "release-a", "release-b",
        ]}])
        self.dispatcher._db = SimpleNamespace(get_session_pin=AsyncMock(return_value=None))
        self.agent = SimpleNamespace(config={}, capability_pool=None, initialize=AsyncMock(),
                                     model=self.dispatcher, shutdown=AsyncMock(), run_stream=self.agent_stream)
        test = self

        async def provider_stream(provider, *_args, **_kwargs):
            test.dispatched.append((provider._entry_runtime_id, current_run_model(), provider._exact_entry))
            if provider._exact_entry:
                assert provider._fallback_config is None
                assert test.held[-1] == ("acquire", provider._entry_runtime_id)
            test.entered.set()
            await test.release.wait()
            yield "response"

        provider_patch = patch.object(TeamRouterProvider, "stream", provider_stream)
        provider_patch.start()
        self.addCleanup(provider_patch.stop)

    async def resolve(self, request, context):
        self.assertEqual(context, self.context)
        self.selected.append(request.run_id)
        return self.selection

    @asynccontextmanager
    async def hold(self, _request, _context, model_ref):
        self.held.append(("acquire", model_ref))
        try:
            yield self.headers
        finally:
            self.held.append(("release", model_ref))

    async def agent_stream(self, text, *, session_id, model_override, on_status, **_kwargs):
        model = model_override or self.dispatcher
        for _ in range(2):
            async for delta in model.stream([{"role": "user", "content": text}], session_id=session_id):
                yield {"kind": "delta", "text": delta}
            self.after_tool()
            await on_status("Tool finished")
        yield {"kind": "done", "text": "Complete"}

    async def make_runtime(self):
        executor = AgentExecutor(self.agent)
        registry = ServiceRegistry({
            RunModelResolver: self, RunModelLease: self, ModelCatalog: AgentModelCatalog(self.agent, self.policy),
        })
        store = SqliteRuntimeStore(self.path / "runs.sqlite")
        runtime = Runtime(RuntimeSettings("agent-a", self.path),
                          RuntimeServices(store, executor, self.policy, registry=registry), modules=(executor,))
        await runtime.start()
        self.addAsyncCleanup(runtime.close)
        return runtime

    async def submit(self, runtime, run_id, model_ref=None):
        request = RunRequest(run_id, self.context.session_id, run_id, "Hello", model_ref=model_ref)
        return await runtime.submit(request, self.context)

    async def finished(self, runtime, run_id):
        async with asyncio.timeout(5):
            while True:
                record = await runtime.get_run(run_id, self.context)
                if record.terminal:
                    return record
                await asyncio.sleep(.01)

    async def test_promotion_during_a_tool_callback_affects_the_next_run(self):
        runtime = await self.make_runtime()
        self.after_tool = lambda: setattr(self, "selection", "fixture:release-b")
        await self.submit(runtime, "first")
        self.assertEqual((await self.finished(runtime, "first")).status, "success")
        self.assertEqual(self.dispatched, [("fixture:release-a", "fixture:release-a", True)] * 2)
        self.assertEqual(self.held, [("acquire", "fixture:release-a"), ("release", "fixture:release-a")])
        await self.submit(runtime, "second")
        self.assertEqual((await self.finished(runtime, "second")).status, "success")
        self.assertEqual(self.dispatched[-2:], [("fixture:release-b", "fixture:release-b", True)] * 2)
        await runtime.close()

        reopened = await self.make_runtime()
        events = await reopened.events("first", 0, self.context)
        self.assertEqual([row.payload for row in events if row.kind == "run.model_resolved"],
                         [{"model_ref": "fixture:release-a"}])
        self.assertEqual(self.selected, ["first", "second"])
        self.assertIsNone(current_run_model())

    async def test_explicit_session_pin_and_run_override_bypass_the_resolver(self):
        runtime = await self.make_runtime()
        self.dispatcher._db.get_session_pin.return_value = "fixture:release-b"
        await self.submit(runtime, "pinned")
        self.assertEqual((await self.finished(runtime, "pinned")).status, "success")
        self.assertEqual(self.dispatched, [("fixture:release-b", None, False)] * 2)
        await self.submit(runtime, "override", model_ref="fixture:operator-default")
        self.assertEqual((await self.finished(runtime, "override")).status, "success")
        self.assertEqual(self.dispatched[-2:], [("fixture:operator-default", None, False)] * 2)
        self.assertEqual(self.selected, [])

    async def test_unavailable_selection_refuses_before_inference(self):
        runtime = await self.make_runtime()
        self.selection = "fixture:missing"
        await self.submit(runtime, "unavailable")
        record = await self.finished(runtime, "unavailable")
        self.assertEqual((record.status, record.output["error_code"]), ("failed", "model_unavailable"))
        self.assertEqual(self.dispatched, [])
        self.assertEqual(self.held, [("acquire", "fixture:missing"), ("release", "fixture:missing")])

    async def test_cancel_releases_the_retained_model(self):
        runtime = await self.make_runtime()
        self.release.clear()
        await self.submit(runtime, "cancel")
        await asyncio.wait_for(self.entered.wait(), 5)
        await runtime.cancel("cancel", self.context)
        self.assertEqual((await self.finished(runtime, "cancel")).status, "cancelled")
        self.assertEqual(self.held, [("acquire", "fixture:release-a"), ("release", "fixture:release-a")])

    async def test_openai_transport_binds_private_headers_and_rejects_redirects(self):
        seen = []

        async def complete(request):
            seen.append(request.headers.get("X-Model-Lease"))
            raise web.HTTPTemporaryRedirect("/elsewhere")

        async def elsewhere(_request):
            seen.append("redirect followed")
            return web.json_response({})

        app = web.Application()
        app.router.add_post("/v1/chat/completions", complete)
        app.router.add_post("/elsewhere", elsewhere)
        runner = web.AppRunner(app)
        await runner.setup()
        self.addAsyncCleanup(runner.cleanup)
        await web.TCPSite(runner, "127.0.0.1", 0).start()
        endpoint = f"http://127.0.0.1:{runner.addresses[0][1]}/v1"
        self.headers = RunModelRequestHeaders(endpoint, (("X-Model-Lease", "fixture-lease"),))
        model = OpenAIChat(id="release-a", api_key="fixture", base_url=endpoint)
        model._openagent_runtime_id = "fixture:release-a"
        client = model.get_async_client()
        self.addAsyncCleanup(client.close)

        async def stream(*_args, **_kwargs):
            with self.assertRaises(APIStatusError) as response:
                async with model._async_completion(model="release-a", messages=[]):
                    self.fail("The requesting model must see the refused redirect")
            self.assertEqual(response.exception.status_code, 307)
            yield "response"

        provider_patch = patch.object(TeamRouterProvider, "stream", stream)
        provider_patch.start()
        self.addCleanup(provider_patch.stop)
        runtime = await self.make_runtime()
        await self.submit(runtime, "headers")
        self.assertEqual((await self.finished(runtime, "headers")).status, "success")
        self.assertEqual(seen, ["fixture-lease", "fixture-lease"])
        events = await runtime.events("headers", 0, self.context)
        self.assertNotIn("fixture-lease", repr(events))
