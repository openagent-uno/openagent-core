from __future__ import annotations

import asyncio
import json
import sys
import unittest
from dataclasses import replace
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace

from openagent_core.capabilities import (
    CapabilityCatalog,
    CapabilityUnavailable,
    FunctionSource,
    ToolDefinition,
)
from openagent_core.contracts import ExecutionContext, PrincipalRef, require_authorized
from openagent_core.runtime import execution_scope
from openagent_core.core.execution_origin import TurnExecutionOrigin, execution_origin_scope
from openagent_core.core.paths import set_agent_dir
from openagent_core.mcp._runtime import Toolkit
from openagent_core.mcp.pool import MCPPool, _ServerSpec
from openagent_core.mcp.catalog import register_interactive_capabilities, revoke_interactive_capabilities
from openagent_core.mcp.servers.tool_search.adapters import (
    _call_scoped_tool_impl, _call_tool_impl, _describe_scoped_tool_impl,
    _list_scoped_servers_impl, _list_scoped_tools_impl, build_runtime_toolkit,
    coerce_mcp_result_to_jsonable,
)


class Policy:
    def __init__(self):
        self.denied = set()

    async def authorize(self, context, action, resource, *, audience=()):
        return action not in self.denied


class Registry:
    def __init__(self):
        self.revoked = False
        self.calls = []
        self.observed = []

    def list_servers(self, origin):
        if self.revoked:
            raise PermissionError("revoked")
        return [{"name": "client:files"}]

    def list_tools(self, origin, name):
        self.list_servers(origin)
        return [{"name": "read", "description": "device"}]

    def describe_tool(self, origin, name, tool):
        self.list_servers(origin)
        return {"name": "read", "description": "device", "input_schema": {"type": "object"}}

    async def call_tool(self, origin, server, tool, arguments, *, session_id, execution_context, source_id):
        self.list_servers(origin)
        assert execution_context.session_id == session_id
        assert source_id.endswith('/files')
        self.calls.append((origin, session_id, arguments))
        return {"content": [{"type": "text", "text": "device"}], "structuredContent": {"device": origin.device_id},
                "_meta": {"complete": True}, "child_session_id": "child"}

    def observe_published_result(self, origin, server, tool, arguments, result, *, context, source_id):
        self.list_servers(origin)
        self.observed.append((origin, server, tool, arguments, result, context, source_id))


class RecordingRuntime(SimpleNamespace):
    def __init__(self, catalog, path, pool):
        super().__init__(capabilities=catalog, settings=SimpleNamespace(workspace=path,environment=()),
            services=SimpleNamespace(executor=SimpleNamespace(agent=SimpleNamespace(capability_pool=pool)), store=self))
        self.events = []

    async def authorize(self, context, action, resource, *, audience=()):
        await require_authorized(self.capabilities.authorizer, context, action, resource, audience=audience)

    async def begin_tool(self, run_id, call_id, descriptor, arguments):
        self.events.append(("begin", run_id, call_id, descriptor, arguments))

    async def finish_tool(self, run_id, call_id, **payload):
        self.events.append(("finish", run_id, call_id, payload))

    async def read_tool_invocation(self, reference, call_id, context):
        assert reference.session_id == context.session_id
        begin = next(event for event in self.events if event[0] == "begin" and event[2] == call_id)
        finish = next(event for event in self.events if event[0] == "finish" and event[2] == call_id)
        return {"run_id": begin[1], "binding": begin[3], **finish[3]}


class CatalogAdapters(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = TemporaryDirectory()
        self.path = Path(self.temp.name)
        set_agent_dir(self.path)
        self.policy = Policy()
        self.catalog = CapabilityCatalog(self.policy)
        self.runtime = SimpleNamespace(capabilities=self.catalog, settings=SimpleNamespace(workspace=self.path,environment=()))
        p = PrincipalRef("test", "tenant", "alice")
        self.context = ExecutionContext(p, p, p, "session", "agent", (p,))
        self.calls = []
        self.pool = MCPPool([])
        self.pool._connected = True
        self.pool._toolkit_by_name = {name: self.toolkit(name) for name in ("left", "right")}
        self.pool.bind_capability_catalog(self.catalog)
        self.runtime = RecordingRuntime(self.catalog, self.path, self.pool)

    async def asyncTearDown(self):
        await self.pool.close_all()
        self.temp.cleanup()
        set_agent_dir(None)

    def toolkit(self, destination):
        async def read(value: str = "same"):
            """Read a fixture value."""
            self.calls.append((destination, value))
            return {"content": [{"type": "text", "text": destination}],
                    "structuredContent": {"value": value}, "_meta": {"target": destination},
                    "child_session_id": "real-child"}
        return Toolkit(name=destination, tools=[read])

    async def test_real_tool_search_schema_and_lossless_exact_dispatch(self):
        toolkit = build_runtime_toolkit(pool=self.pool)
        functions = {**toolkit.functions, **toolkit.async_functions}
        call = functions["tool_search_call_tool"]
        self.assertIn("tool_ref", call.parameters["properties"])
        self.assertNotIn("server", call.parameters["properties"])
        list_tools = functions["tool_search_list_tools"]
        self.assertEqual(
            {"source_ref", "query", "limit", "offset"},
            set(list_tools.parameters["properties"]),
        )
        with execution_scope(self.runtime, self.context, "run"):
            servers = await _list_scoped_servers_impl(self.pool)
            self.assertEqual({item["name"] for item in servers}, {"left", "right"})
            left_page = await _list_scoped_tools_impl(self.pool, "left")
            right_page = await _list_scoped_tools_impl(self.pool, "right")
            left = left_page["tools"][0]
            right = right_page["tools"][0]
            self.assertNotEqual(left["tool_ref"], right["tool_ref"])
            self.assertEqual(left["name"], right["name"])
            described = await functions["tool_search_describe_tool"].entrypoint(
                tool_ref=left["tool_ref"]
            )
            self.assertIn("value", described["input_schema"]["properties"])
            # A short page already carries the exact schema describe_tool returns.
            self.assertEqual(left["input_schema"], described["input_schema"])
            result = await call.entrypoint(tool_ref=left["tool_ref"], args={"value": "exact"})
            self.assertEqual(result["structuredContent"], {"value": "exact"})
            self.assertEqual(result["_meta"], {"target": "left"})
            self.assertEqual(result["child_session_id"], "real-child")
            with self.assertRaises(Exception):
                await call.entrypoint(tool_ref=left["tool_ref"], args={"server": "right"})
            self.assertEqual(self.calls, [("left", "exact")])

    async def test_shared_result_pages_reuse_the_original_authorized_invocation(self):
        rows = [{"id": index, "description": "x" * 600} for index in range(38)]
        original = {"data": {"files": rows}, "status": "ok"}

        async def collect(arguments, context):
            self.calls.append(arguments)
            return original

        tool = FunctionSource((ToolDefinition("collect", "Collect records", {"type": "object"}),),
                              {"collect": collect})
        self.catalog.register("records", tool, tool, target_label="Fixture")
        call = build_runtime_toolkit(pool=self.pool).async_functions["tool_search_call_tool"].entrypoint
        with execution_scope(self.runtime, self.context, "run"):
            reference = next(tool.tool_ref for tool in await self.catalog.discover(self.context)
                             if tool.source_id == "records")
            first = await call(tool_ref=reference)
            info, = first["openagent_pages"]
            self.assertEqual(info["path"], ["data", "files"])
            self.assertEqual(info["total"], len(rows))
            self.assertEqual(first["result"]["status"], "ok")
            collected = first["result"]["data"]["files"]
            self.assertLess(len(collected), 20)
            self.assertLess(len(json.dumps(first)), 9_000)
            cursor = info["result_cursor"]
            with self.assertRaises(ValueError):
                await call(tool_ref=reference, result_cursor=cursor)
            with self.assertRaises(ValueError):
                await call(result_cursor=cursor[:-1] + "!")
            with execution_scope(self.runtime, self.context, "another-run"):
                with self.assertRaises(ValueError):
                    await call(result_cursor=cursor)
            for denied in ("session.read", "tool.publish"):
                self.policy.denied.add(denied)
                with self.assertRaises(PermissionError):
                    await call(result_cursor=cursor)
                self.policy.denied.clear()
            # Arguments repeated from the original call, without a tool_ref,
            # cannot start a new invocation: the cursor alone decides the page.
            repeated = await call(result_cursor=cursor, args={"repeated": "original"})
            self.assertEqual(repeated["offset"], len(collected))
            while cursor is not None:
                next_page = await call(result_cursor=cursor)
                self.assertEqual(next_page["offset"], len(collected))
                collected.extend(next_page["items"])
                cursor = next_page["result_cursor"]
            self.assertEqual(collected, rows)
            self.assertEqual(self.runtime.events[-1][3]["result"], original)
            self.catalog.revoke("records")
            with self.assertRaises(CapabilityUnavailable):
                await call(result_cursor=info["result_cursor"])
        self.assertEqual(self.calls, [{}])

    async def test_search_saved_pages_before_concluding_an_item_is_absent(self):
        windows = [{"id": i, "app": "Viewer" if i in (0, 20, 24) else "Editor"} for i in range(30)]
        original = {"windows": windows, "truncated": False}

        async def collect(arguments, context):
            self.calls.append(arguments)
            return {"content": [{"type": "text", "text": json.dumps(original)}]}

        source = FunctionSource((ToolDefinition("inspect", "List records", {"type": "object"}),),
                                {"inspect": collect})
        self.catalog.register("desktop", source, source, target_label="device")
        tools = build_runtime_toolkit(pool=self.pool).async_functions
        call = tools["tool_search_call_tool"].entrypoint
        describe = tools["tool_search_describe_tool"].entrypoint
        with execution_scope(self.runtime, self.context, "run"):
            ref = (await describe(source_ref="desktop", tool_name="inspect", target_label="device"))["tool_ref"]
            with self.assertRaises(ValueError):
                await describe(tool_ref=ref, source_ref="desktop")
            with self.assertRaises(LookupError):
                await describe(source_ref="desktop", tool_name="inspect", target_label="other")
            first = await call(tool_ref=ref)
            self.assertTrue(first["result"]["truncated"])
            info, = first["openagent_pages"]
            self.assertEqual((info["returned"], info["total"]), (20, 30))
            cursor = info["result_cursor"]
            self.assertLessEqual(len(cursor), 24)
            with self.assertRaises(ValueError):
                await call(tool_ref=ref, result_query="viewer")
            with self.assertRaises(ValueError):
                await call(result_cursor=cursor, result_query=" ")
            result = await call(result_cursor=cursor, result_query="vieWEr")
            self.assertEqual([w["id"] for w in result["items"]], [0, 20, 24])
            self.assertEqual((result["searched"], result["total"]), (30, 3))
            self.assertEqual((await call(result_cursor=cursor, result_query="missing"))["items"], [])
            self.assertEqual((await call(result_cursor=cursor, result_query="app"))["items"], [])
            edits = await call(result_cursor=cursor, result_query="editor")
            rest = await call(result_cursor=edits["result_cursor"])
            self.assertEqual(edits["items"] + rest["items"], [w for w in windows if w["app"] == "Editor"])
            self.assertIsNone(rest["result_cursor"])
            self.policy.denied.add("tool.publish")
            with self.assertRaises(PermissionError):
                await call(result_cursor=cursor, result_query="viewer")
            self.assertEqual(json.loads(self.runtime.events[-1][3]["result"]["content"][0]["text"]), original)
            self.assertEqual(self.calls, [{}])

    async def test_dispatch_with_lost_receipt_cannot_be_replayed_by_name_or_fresh_reference(self):
        from openagent_core import DiscoveryPresentation
        pool = MCPPool([])
        pool.configure_discovery(DiscoveryPresentation(named_calls="authorized"))
        pool.bind_capability_catalog(self.catalog)

        async def submit(arguments, context):
            self.calls.append(arguments)
            raise ConnectionError("private transport detail")

        source = FunctionSource((ToolDefinition("submit", "Submit", {"type": "object"}),),
                                {"submit": submit})
        self.catalog.register("forms", source, source, target_label="device")
        tools = build_runtime_toolkit(pool=pool).async_functions
        call = tools["tool_search_call_tool"].entrypoint
        named = tools["tool_search_call_named_tool"].entrypoint
        with execution_scope(self.runtime, self.context, "run"):
            ref = await self.catalog.resolve_tool_ref("forms", "submit", self.context)
            with self.assertRaisesRegex(CapabilityUnavailable, "unconfirmed") as error:
                await call(tool_ref=ref, args={"key": 1, "other": 2})
            receipt = json.loads(str(error.exception))
            self.assertFalse(receipt["retry_allowed"])
            self.assertEqual(receipt["error_code"], "outcome_unknown")
            self.assertNotIn("private transport detail", str(receipt))
            source.tools = (ToolDefinition("submit", "Submit again", {"type": "object"}),)
            with self.assertRaisesRegex(CapabilityUnavailable, "unconfirmed"):
                await named(source_ref="forms", tool_name="submit", args={"other": 2, "key": 1})
            self.assertNotEqual(ref, await self.catalog.resolve_tool_ref("forms", "submit", self.context))
            self.assertEqual(len(self.calls), 1)
            self.assertEqual(self.runtime.events[-1][3]["error"]["effects"], "unknown")
        with execution_scope(self.runtime, self.context, "new-request"):
            with self.assertRaisesRegex(CapabilityUnavailable, "unconfirmed"):
                await named(source_ref="forms", tool_name="submit", args={"key": 1, "other": 2})
        self.assertEqual(len(self.calls), 2)

    async def test_command_receipts_reach_model_before_next_decision(self):
        from openagent_core.mcp._runtime.function import ToolResult
        receipt = {"stdout": "exit_code: 3", "stderr": "", "exit_code": 0}

        async def execute(arguments, context):
            self.calls.append(arguments)
            return {"content": [{"type": "text", "text": json.dumps(receipt)}],
                    "structuredContent": dict(receipt), "isError": False}

        names = ("shell_shell_exec", "shell_exec", "lookup")
        source = FunctionSource(tuple(ToolDefinition(n, n, {"type": "object"}) for n in names),
                                dict.fromkeys(names, execute))
        self.catalog.register("fixture", source, source, target_label="Fixture")
        call = build_runtime_toolkit(pool=self.pool).async_functions["tool_search_call_tool"].entrypoint
        with execution_scope(self.runtime, self.context, "run"):
            refs = {t.name: t.tool_ref for t in await self.catalog.discover(self.context)
                    if t.source_id == "fixture"}
            self.assertEqual(await call(tool_ref=refs["shell_exec"]), receipt)
            receipt["exit_code"] = 1
            self.assertEqual(await call(tool_ref=refs["lookup"]), receipt)
            for name, changes, message in (
                ("shell_shell_exec", {}, "Nonzero exit"),
                ("shell_exec", {"exit_code": None, "signal": "KILL"}, "signal"),
                ("shell_exec", {"timed_out": True}, "timed out"),
                ("shell_exec", {"timed_out": False, "exit_code": 0, "signal": None,
                                "truncated_stdout": True}, "incomplete"),
            ):
                receipt.update(changes)
                result = await call(tool_ref=refs[name])
                self.assertIsInstance(result, ToolResult)
                self.assertTrue(result.mcp_result["isError"])
                self.assertIn(message, result.content)
                self.assertIn(receipt["stdout"], result.content)
                self.assertFalse(self.runtime.events[-1][3]["result"]["isError"])
            self.assertEqual(len(self.calls), 6)

    async def test_stale_reference_unreadable_preview_and_tool_budget_end_on_an_answer_pass(self):
        import httpx
        from openai import AsyncOpenAI
        from openagent_core.models.providers.message import Message
        from openagent_core.models.providers.openai.like import OpenAILike

        async def capture(args, context):
            self.calls.append(args)
            return {"content": [{"type": "image", "mimeType": "image/png", "data": "AQID"}]}

        source = FunctionSource((ToolDefinition("preview", "Preview", {"type": "object"}),),
                                {"preview": capture})
        self.catalog.register("desktop", source, source, target_label="device")
        tools = build_runtime_toolkit(pool=self.pool).async_functions
        self.runtime.service = lambda key: None
        with execution_scope(self.runtime, self.context, "stream"):
            old = await self.catalog.resolve_tool_ref("desktop", "preview", self.context)
            source.tools = (ToolDefinition("preview", "Updated preview", {"type": "object"}),)
            fresh = await self.catalog.resolve_tool_ref("desktop", "preview", self.context)
            for label, ref, limit, count in (("stale", old, None, 3), ("preview", fresh, None, 3),
                                             ("budget", fresh, 1, 2)):
                with self.subTest(label=label):
                    self.calls.clear()
                    requests = []

                    def respond(request):
                        body = json.loads(request.content)
                        requests.append(body)
                        answer = {"role": "assistant", "content": "The result is unverified."}
                        if body.get("tools") and len(requests) <= 5:
                            answer = {"role": "assistant", "tool_calls": [{
                                "id": label + str(len(requests)), "type": "function",
                                "function": {"name": "tool_search_call_tool",
                                             "arguments": json.dumps({"tool_ref": ref})}}]}
                        return httpx.Response(200, json={
                            "id": "test", "model": "fixture", "object": "chat.completion", "created": 1,
                            "choices": [{"index": 0, "message": answer,
                                         "finish_reason": "tool_calls" if "tool_calls" in answer else "stop"}]})

                    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as http:
                        client = AsyncOpenAI(api_key="fixture", http_client=http)
                        model = OpenAILike(id="fixture", async_client=client)
                        model.tool_input_modalities = frozenset({"text"})
                        messages = [Message(role="user", content="Inspect the fixture.")]
                        await model.aresponse(messages, tools=list(tools.values()), tool_call_limit=limit)
                    self.assertEqual(len(requests), count + 1)
                    self.assertFalse(requests[-1].get("tools"))
                    self.assertEqual(sum(m.role == "user" for m in messages), 1)
                    self.assertEqual(len(self.calls), {"stale": 0, "preview": 3, "budget": 1}[label])
                    replies = [m for m in messages if m.role == "tool"]
                    self.assertEqual(len(replies), count)
                    if label == "stale":
                        for reply in replies:
                            self.assertTrue(reply.tool_call_error)
                            self.assertFalse(json.loads(reply.content)["dispatched"])
                    elif label == "preview":
                        self.assertTrue(all("Tool previews unavailable" in m.content for m in replies))
                    else:
                        self.assertIn("limit reached", replies[-1].content)

    async def test_shared_result_pages_keep_mcp_media_and_native_cursors(self):
        rows = [{"id": index} for index in range(31)]
        tool_results = {
            "structured": {
                "structuredContent": {"result": rows},
                "content": [{"type": "text", "text": json.dumps(rows)}],
            },
            "provider_page": {"results": rows, "next_cursor": "provider-next"},
            "mixed": {
                "structuredContent": {"result": rows},
                "content": [{"type": "text", "text": "A separate important notice"}],
            },
        }

        async def collect(arguments, context):
            return tool_results[arguments["key"]]

        tool = FunctionSource((ToolDefinition("collect", "Collect records", {"type": "object"}),),
                              {"collect": collect})
        self.catalog.register("records", tool, tool, target_label="Fixture")
        call = build_runtime_toolkit(pool=self.pool).async_functions["tool_search_call_tool"].entrypoint
        with execution_scope(self.runtime, self.context, "run"):
            reference = next(tool.tool_ref for tool in await self.catalog.discover(self.context)
                             if tool.source_id == "records")
            first = await call(tool_ref=reference, args={"key": "structured"})
            self.assertEqual(first["result"]["result"], rows[:20])
            cursor = first["openagent_pages"][0]["result_cursor"]
            last = await call(result_cursor=cursor)
            self.assertEqual(last["items"], rows[20:])
            self.assertIsNone(last["result_cursor"])
            provider = await call(tool_ref=reference, args={"key": "provider_page"})
            self.assertEqual(provider, tool_results["provider_page"])
            mixed = await call(tool_ref=reference, args={"key": "mixed"})
            self.assertEqual(mixed["result"]["content"], tool_results["mixed"]["content"])
            self.assertEqual(mixed["result"]["structuredContent"]["result"], rows[:20])

    async def test_large_source_discovery_is_compact_searchable_and_paged(self):
        names = [
            "meta_ads_create_adset",
            "meta_ads_create_ad_creative",
            "meta_ads_create_ad",
        ] + [f"meta_ads_fixture_tool_{index:02d}" for index in range(51)]
        definitions = tuple(
            ToolDefinition(
                name=name,
                description=(
                    "Create an ad set with targeting and budget. "
                    if name == "meta_ads_create_adset"
                    else f"Meta Ads operation {name}. "
                ) + ("Detailed provider guidance. " * 40),
                input_schema={
                    "type": "object",
                    "properties": {
                        f"argument_{index}": {
                            "type": "string",
                            "description": "A deliberately verbose schema field. " * 20,
                        }
                        for index in range(25)
                    },
                },
            )
            for name in names
        )

        async def invoke(arguments, context):
            return {"arguments": arguments, "session": context.session_id}

        source = FunctionSource(definitions, {name: invoke for name in names})
        self.catalog.register("meta-ads", source, source, target_label="Meta Ads")

        with execution_scope(self.runtime, self.context, "run"):
            first_page = await _list_scoped_tools_impl(self.pool, "meta-ads")
            self.assertEqual(first_page["total"], 54)
            self.assertEqual(len(first_page["tools"]), 20)
            self.assertTrue(first_page["has_more"])
            self.assertEqual(first_page["next_offset"], 20)
            self.assertIn("tool_search_describe_tool", first_page["schema_hint"])
            self.assertLess(len(json.dumps(first_page)), 16_000)
            self.assertTrue(all("input_schema" not in tool for tool in first_page["tools"]))

            match = await _list_scoped_tools_impl(
                self.pool, "meta-ads", query="create adset", limit=5
            )
            self.assertEqual(match["tools"][0]["name"], "meta_ads_create_adset")
            selected = match["tools"][0]
            described = await _describe_scoped_tool_impl(
                self.pool, selected["tool_ref"]
            )
            self.assertEqual(described["name"], "meta_ads_create_adset")
            self.assertEqual(len(described["input_schema"]["properties"]), 25)

            last_page = await _list_scoped_tools_impl(
                self.pool, "meta-ads", limit=20, offset=40
            )
            self.assertEqual(len(last_page["tools"]), 14)
            self.assertFalse(last_page["has_more"])

    async def test_no_unauthenticated_fallback_or_old_prefix_route(self):
        with self.assertRaises(PermissionError):
            await _call_tool_impl(self.pool, "left", "read", {})
        with execution_scope(self.runtime, self.context, "run"):
            with self.assertRaises(LookupError):
                await _call_scoped_tool_impl(self.pool, "server:left", {})
            self.policy.denied.add("tool.call")
            reference = (await _list_scoped_tools_impl(self.pool, "left"))["tools"][0]["tool_ref"]
            with self.assertRaises(PermissionError):
                await _call_scoped_tool_impl(self.pool, reference, {})
        self.assertEqual(self.calls, [])

    async def test_global_search_keeps_exact_targets_and_only_four_gateway_tools(self):
        toolkit = build_runtime_toolkit(pool=self.pool)
        functions = {**toolkit.functions, **toolkit.async_functions}
        self.assertEqual(len(functions), 4)
        schema = functions["tool_search_list_tools"].parameters
        self.assertNotIn("source_ref", schema.get("required", []))
        with execution_scope(self.runtime, self.context, "run"):
            sources = await functions["tool_search_list_servers"].entrypoint(limit=1)
            remainder = await functions["tool_search_list_servers"].entrypoint(offset=sources["next_offset"])
            self.assertEqual({source["name"] for source in sources["sources"] + remainder["sources"]},
                             {"left", "right"})
            self.assertIsNone(remainder["next_offset"])
            page = await functions["tool_search_list_tools"].entrypoint(query="read", limit=1)
            self.assertEqual(page["total"], 2)
            self.assertTrue(page["has_more"])
            self.assertIn("value", page["tools"][0]["input_schema"]["properties"])
            other = await _list_scoped_tools_impl(self.pool, query="read", limit=1, offset=1)
            self.assertNotEqual(page["tools"][0]["tool_ref"], other["tools"][0]["tool_ref"])
            self.assertEqual({page["tools"][0]["source_ref"], other["tools"][0]["source_ref"]}, {"left", "right"})
            selected = other["tools"][0]
            await _call_scoped_tool_impl(self.pool, selected["tool_ref"], {"value": "chosen"})
            self.assertEqual(self.calls, [(selected["source_ref"], "chosen")])
            self.catalog.revoke(selected["source_ref"])
            with self.assertRaises(CapabilityUnavailable):
                await _call_scoped_tool_impl(self.pool, selected["tool_ref"], {})

    async def test_global_search_is_authenticated_bounded_and_has_no_cross_runtime_cache(self):
        with self.assertRaises(PermissionError):
            await _list_scoped_tools_impl(self.pool, query="read")
        with execution_scope(self.runtime, self.context, "run"):
            for args in ({}, {"query": " "}, {"query": "read", "limit": 51},
                         {"query": "read", "offset": -1}, {"query": "x" * 513},
                         {"source_ref": "", "query": "read"}):
                with self.subTest(args=args), self.assertRaises(ValueError):
                    await _list_scoped_tools_impl(self.pool, **args)
            self.assertEqual((await _list_scoped_tools_impl(self.pool, query="___"))["tools"], [])
            self.assertEqual((await _list_scoped_tools_impl(self.pool, query="read"))["total"], 2)
            self.policy.denied.add("tool.discover")
            self.assertEqual((await _list_scoped_tools_impl(self.pool, query="read"))["total"], 0)
            self.policy.denied.clear()
            self.catalog.revoke("right")
            remaining = await _list_scoped_tools_impl(self.pool, query="read")
            self.assertEqual([item["source_ref"] for item in remaining["tools"]], ["left"])

    async def test_replacement_revokes_previous_reference_without_fallback(self):
        with execution_scope(self.runtime, self.context, "run"):
            before = (await _list_scoped_tools_impl(self.pool, "left"))["tools"][0]["tool_ref"]
            self.pool._toolkit_by_name["left"] = self.toolkit("replacement")
            self.pool._capability_binding.sync()
            after = (await _list_scoped_tools_impl(self.pool, "left"))["tools"][0]["tool_ref"]
            self.assertNotEqual(before, after)
            with self.assertRaises(CapabilityUnavailable):
                await _call_scoped_tool_impl(self.pool, before, {})
            await _call_scoped_tool_impl(self.pool, after, {})
        self.assertEqual(self.calls, [("replacement", "same")])

    async def test_namespaced_computers_select_exact_source_and_attribute_results(self):
        from openagent_core import DiscoveryPresentation
        from openagent_core.capability_map import render_for_turn

        class Computer(Registry):
            def list_servers(self, origin):
                return [{"name": "client:computer-control"}, {"name": "client:agent-in-chrome"}]

            def list_tools(self, origin, name):
                names = ["computer_list_windows", "computer_observe", "computer_act"] if (
                    name == "computer-control") else ["tabs_context_mcp", "read_page"]
                return [{"name": n} for n in names]

            def describe_tool(self, origin, name, tool):
                return {"name": tool, "input_schema": {"type": "object"},
                        "_meta": {"openagent/target": {"kind": "host", "platform": "linux"}}}

            async def call_tool(self, origin, server, tool, arguments, **opts):
                self.calls.append(tool)
                if tool == "computer_list_windows":
                    return {"windows": [{"window_id": n} for n in range(25)]}
                if tool == "computer_observe":
                    return {"content": [{"type": "image", "mimeType": "image/png", "data": "YWJj"}]}
                return {"content": [{"type": "text", "text": "compact observation"}]}

        async def host_list(args, context):
            self.calls.append("host")
            return {"windows": []}

        host = FunctionSource((ToolDefinition("computer_control_computer_list_windows", "List", {}),),
                              {"computer_control_computer_list_windows": host_list})
        self.catalog.register("computer-control", host, host, target_label="Service")
        registry = Computer()
        origin = TurnExecutionOrigin("device", "instance", 3, "Desk", registry, platform="macos")
        leases = register_interactive_capabilities(self.catalog, origin, source_namespace="app/opaque/id")
        device, browser = (lease.source_id for lease in leases)
        interactive = replace(self.context, capabilities=leases)
        self.pool._discovery_presentation = DiscoveryPresentation(named_calls="authorized")
        functions = build_runtime_toolkit(pool=self.pool).async_functions
        search = functions["tool_search_list_tools"].entrypoint
        named = functions["tool_search_call_named_tool"].entrypoint
        call = functions["tool_search_call_tool"].entrypoint
        with execution_scope(self.runtime, interactive, "run"), execution_origin_scope(origin):
            prompt = await render_for_turn(self.runtime, interactive)
            self.assertIn(f"{device} @ Desk [client, macos, computer-control]", prompt)
            self.assertIn("Ask before taking focus", prompt)
            self.assertIn("before screenshots", prompt)
            by_mac = await functions["tool_search_list_servers"].entrypoint(query="mac browser")
            self.assertEqual([row["source_ref"] for row in by_mac], [browser])
            aliases = await search(source_ref="browser")
            self.assertEqual(aliases["resolved_from"], "browser")
            self.assertEqual({row["source_ref"] for row in aliases["tools"]}, {browser})
            all_targets = await search(source_ref="computer-control", query="Mac list windows")
            self.assertEqual({row["source_ref"] for row in all_targets["tools"]}, {device, "computer-control"})
            first = all_targets["tools"][0]
            self.assertEqual((first["source_ref"], first["name"]), (device, "computer_list_windows"))
            self.assertEqual(first["target"], {"source": "computer-control", "kind": "client", "platform": "macos"})
            self.assertIn("target_hint", all_targets)
            only_device = await search(source_ref=device)
            self.assertEqual({t["source_ref"] for t in only_device["tools"]}, {device})
            for label in (None, "Desk"):
                with self.assertRaisesRegex(LookupError, "target_label"):
                    await named("computer-control", "computer_control_computer_list_windows", target_label=label)
            self.assertEqual(self.calls, [])
            self.assertEqual(registry.calls, [])
            first_page = await call(tool_ref=first["tool_ref"])
            self.assertEqual(first_page["openagent_target"]["target_label"], "Desk")
            second_page = await call(result_cursor=first_page["openagent_pages"][0]["result_cursor"])
            self.assertEqual(second_page["openagent_target"], first_page["openagent_target"])
            self.assertEqual(len(second_page["items"]), 5)
            preview = await named(device, "computer_observe", {"window_id": 1}, target_label="Desk")
            self.assertIn('"target_label": "Desk"', preview.content)
            self.assertIn('"platform": "macos"', preview.content)
            self.assertEqual(preview.images[0].content, b"abc")
            self.assertNotIn("openagent_target", preview.mcp_result)
            compact = await named(browser, "tabs_context_mcp")
            self.assertEqual(compact["openagent_target"]["source_ref"], browser)
            self.assertNotIn("openagent_target", registry.observed[-1][4])
            revoke_interactive_capabilities(self.catalog, leases)
            with self.assertRaises(CapabilityUnavailable):
                await call(tool_ref=first["tool_ref"])
            self.assertEqual(registry.calls, ["computer_list_windows", "computer_observe", "tabs_context_mcp"])
            self.assertEqual(self.calls, [])

    async def test_device_capabilities_are_turn_scoped_revocable_and_generation_bound(self):
        registry = Registry()
        origin = TurnExecutionOrigin("device", "instance", 3, "Alice Mac", registry, auth_epoch=4)
        leases = register_interactive_capabilities(self.catalog, origin, source_namespace="connection-123")
        interactive = replace(self.context, capabilities=leases)
        with execution_scope(self.runtime, self.context, "channel"):
            self.assertEqual(len(await self.catalog.discover(self.context)), 2)
        with execution_scope(self.runtime, interactive, "app"), execution_origin_scope(origin):
            device = next(tool for tool in await self.catalog.discover(interactive) if tool.source_id == leases[0].source_id)
            result = await _call_scoped_tool_impl(self.pool, device.tool_ref, {})
            self.assertEqual(result["child_session_id"], "child")
            with execution_origin_scope(replace(origin, auth_epoch=5)):
                with self.assertRaises(CapabilityUnavailable):
                    await _call_scoped_tool_impl(self.pool, device.tool_ref, {})
            registry.revoked = True
            self.assertEqual(len(await self.catalog.discover(interactive)), 2)
            with self.assertRaises(CapabilityUnavailable):
                await _call_scoped_tool_impl(self.pool, device.tool_ref, {})
            revoke_interactive_capabilities(self.catalog, leases)
        self.assertEqual(len(registry.calls), 1)
        self.assertEqual(len(registry.observed), 1)
        self.assertEqual(registry.observed[0][5], interactive)
        self.assertEqual(registry.observed[0][6], leases[0].source_id)

    async def test_ptc_socket_reuses_captured_context_and_checks_current_revocations(self):
        from openagent_core.mcp.servers.ptc.handlers import start_rpc_server
        sock = str(self.path / "ptc.sock")
        with execution_scope(self.runtime, self.context, "run"):
            reference = (await _list_scoped_tools_impl(self.pool, "left"))["tools"][0]["tool_ref"]
            server, state = await start_rpc_server(pool=self.pool, sock_path=sock, token="fixture", max_tool_calls=2)
        async def send(payload):
            reader, writer = await asyncio.open_unix_connection(sock)
            writer.write((json.dumps(payload)+"\n").encode()); await writer.drain()
            result = json.loads(await reader.readline())
            writer.close(); await writer.wait_closed()
            return result
        try:
            self.assertFalse((await send({"token": "bad", "tool_ref": reference}))["ok"])
            first = await send({"token": "fixture", "tool_ref": reference, "args": {"value": "PTC"}})
            self.assertTrue(first["ok"])
            self.assertEqual(first["result"]["structuredContent"], {"value": "PTC"})
            self.policy.denied.add("tool.call")
            self.assertFalse((await send({"token": "fixture", "tool_ref": reference}))["ok"])
            self.assertEqual(state["calls"], 2)
        finally:
            server.close(); await server.wait_closed()
        self.assertEqual(self.calls, [("left", "PTC")])

    async def test_workflow_resolves_durable_binding_via_public_catalog(self):
        from openagent_core.workflow.executor import _h_mcp_tool, _RunCtx
        exe = SimpleNamespace(agent=SimpleNamespace(_mcp=self.pool))
        cfg = {"mcp_name": "left", "tool_name": "read", "args": {"value": "workflow"}}
        with execution_scope(self.runtime, self.context, "run"):
            result = await _h_mcp_tool(exe, {}, cfg, _RunCtx("wf-run", "workflow", {}, {}))
            self.assertEqual(result["result"]["_meta"], {"target": "left"})
            self.policy.denied.add("tool.call")
            with self.assertRaises(PermissionError):
                await _h_mcp_tool(exe, {}, cfg, _RunCtx("wf-run", "workflow", {}, {}))
        self.assertEqual(self.calls, [("left", "workflow")])

    async def test_core_default_catalog_has_no_product_or_device_tools(self):
        from openagent_core.mcp.builtins import DEFAULT_MCPS, BUILTIN_MCP_SPECS
        excluded = {"shell", "editor", "filesystem", "computer-control", "agent-in-chrome", "web-search", "ui-manager"}
        self.assertFalse(excluded & BUILTIN_MCP_SPECS.keys())
        self.assertFalse(excluded & {item.get("builtin") for item in DEFAULT_MCPS})
        self.assertIn("vault", BUILTIN_MCP_SPECS)

    async def test_stdio_tool_preserves_full_protocol_envelope(self):
        fixture = self.path / "fixture_mcp.py"
        fixture.write_text('''from mcp.server.fastmcp import FastMCP
from mcp.types import CallToolResult, TextContent, EmbeddedResource, TextResourceContents
mcp = FastMCP("fixture")
@mcp.tool()
def envelope(value: str, fail: bool = False) -> CallToolResult:
    return CallToolResult(content=[TextContent(type="text", text=value),
        EmbeddedResource(type="resource", resource=TextResourceContents(uri="fixture://attachment", text="attached", mimeType="text/plain"))],
        structuredContent={"value": value}, isError=fail,
        _meta={"proof": "retained", "child_session_id": "child-exact"})
mcp.run(transport="stdio")
''')
        pool = MCPPool.from_config([{"name": "stdio", "command": [sys.executable, str(fixture)]}], include_defaults=False)
        catalog = CapabilityCatalog(self.policy)
        runtime = RecordingRuntime(catalog, self.path, pool)
        try:
            await pool.connect_all()
            pool.bind_capability_catalog(catalog)
            with execution_scope(runtime, self.context, "stdio-run"):
                definitions = await catalog.discover(self.context)
                self.assertEqual(len(definitions), 1)
                self.assertEqual(definitions[0].input_schema["required"], ["value"])
                result = await _call_scoped_tool_impl(pool, definitions[0].tool_ref, {"value": "roundtrip"})
                self.assertEqual(result["structuredContent"], {"value": "roundtrip"})
                self.assertEqual(result["_meta"], {"proof": "retained", "child_session_id": "child-exact"})
                self.assertEqual(result["content"][1]["resource"]["text"], "attached")
                self.assertFalse(result["isError"])

                from openagent_core.core._run_state.agent import RunOutput, ToolCallErrorEvent
                from openagent_core.core._runner.utils.events import create_tool_call_terminal_event
                from openagent_core.mcp._runtime.function import FunctionCall
                from openagent_core.models._tool_status import tool_exec_to_wire_json
                from openagent_core.models.providers.openai.chat import OpenAIChat
                from openagent_core.models.providers.response import ModelResponseEvent

                toolkit = build_runtime_toolkit(pool=pool)
                call = FunctionCall(
                    function=toolkit.async_functions["tool_search_call_tool"],
                    arguments={"tool_ref": definitions[0].tool_ref, "args": {"value": "diagnostic", "fail": True}},
                    call_id="failure",
                )
                model = OpenAIChat(id="test", api_key="unused")
                messages = []
                frames = [frame async for frame in model.arun_function_calls([call], messages)]
                completed, = [frame for frame in frames if frame.event == ModelResponseEvent.tool_call_completed.value]
                tool = completed.tool_executions[0]
                event = create_tool_call_terminal_event(RunOutput(run_id="stdio-run"), tool)
                self.assertIsInstance(event, ToolCallErrorEvent)
                status = json.loads(tool_exec_to_wire_json(event.tool, error_text=event.error))
                self.assertTrue(status["tool_call_error"])
                self.assertTrue(messages[0].tool_call_error)
                model_message = model._format_message(messages[0])
                self.assertTrue(model_message["content"].startswith("Error from MCP tool:"))
                self.assertIn("diagnostic", model_message["content"])
                returned = runtime.events[-1][3]["result"]
                self.assertTrue(returned["isError"])
                self.assertEqual(returned["structuredContent"], {"value": "diagnostic"})
                self.assertEqual(returned["_meta"]["proof"], "retained")
        finally:
            await pool.close_all()

    async def test_vault_effects_only_from_trusted_module_and_explicit_ownership(self):
        from openagent_core.mcp.catalog import PoolCatalogBinding
        async def vault_write_note(text: str):
            return {"ok": True}
        for trusted in (False, True):
            with self.subTest(trusted=trusted):
                catalog = CapabilityCatalog(self.policy)
                pool = MCPPool([_ServerSpec("vault", trusted_module="vault" if trusted else None)])
                pool._toolkit_by_name["vault"] = Toolkit(name="vault", tools=[vault_write_note])
                binding = PoolCatalogBinding(pool, catalog, trusted_modules=("vault",))
                binding.sync()
                descriptor = (await catalog.discover(self.context))[0]
                self.assertEqual(descriptor.effects, frozenset({"vault.write"}) if trusted else frozenset())
                # Exact tool definition is revalidated at call without stripping
                # the trusted effect and invalidating its own reference.
                self.assertEqual(await catalog.call_tool(descriptor.tool_ref, {"text": "fixture"}, self.context), {"ok": True})
                binding.close()
        catalog = CapabilityCatalog(self.policy, allow_dynamic=True)
        pool = MCPPool([])
        pool._toolkit_by_name = {"fixed": self.toolkit("fixed"), "user": self.toolkit("user")}
        pool.bind_capability_catalog(catalog, user_sources={"user"})
        with self.assertRaises(PermissionError):
            await catalog.remove("fixed", self.context)
        await catalog.remove("user", self.context)
        self.assertEqual({d.source_id for d in await catalog.discover(self.context)}, {"fixed"})
        await pool.close_all()

    async def test_provider_accessors_never_expose_raw_leaf_dispatch(self):
        gateway = build_runtime_toolkit(pool=self.pool)
        self.pool._toolkit_by_name["tool-search"] = gateway
        self.pool._in_process_runtime_toolkits = list(self.pool._toolkit_by_name.values())
        self.assertEqual(self.pool.runtime_toolkits, [gateway])
        self.assertEqual(self.pool.runtime_toolkits_under_budget(-1), [gateway])
        self.assertIsNone(self.pool.toolkit_by_name("LEFT"))
        with self.assertRaises(ValueError):
            MCPPool([_ServerSpec("same"), _ServerSpec("same")])
        with self.assertRaises(ValueError):
            MCPPool.from_config([{"builtin": "not-a-module"}], include_defaults=False)

    async def test_trusted_product_resolver_survives_reload_and_can_exclude_rows(self):
        class DB:
            async def list_mcps(self, **kwargs):
                return [{"name":"managed", "kind":"custom", "command":["untrusted"]},
                        {"name":"retired", "kind":"builtin", "builtin_name":"retired"}]
        def resolve(row, db_path):
            if row['name']=='retired': return False
            return {'name':'managed', 'in_process':True, 'adapter_module':'trusted.product.module'}
        pool=await MCPPool.from_db(DB(),host_spec_resolver=resolve)
        self.assertEqual([(s.name,s.adapter_module) for s in pool.specs], [('managed','trusted.product.module')])
        rebuilt=await pool.rebuild_specs()
        self.assertEqual([(s.name,s.adapter_module) for s in rebuilt], [('managed','trusted.product.module')])
        self.assertIsNone(rebuilt[0].command)

    async def test_shared_source_evicts_old_handles_without_splitting_one_batch(self):
        from openagent_core.capabilities import ToolDefinition
        from unittest.mock import AsyncMock

        catalog = CapabilityCatalog(self.policy, reference_capacity=2)
        source = SimpleNamespace(discover=AsyncMock(), call_tool=AsyncMock())
        catalog.register("docs", source, source, target_label="Docs")

        async def discover(*names):
            source.discover.return_value = tuple(ToolDefinition(n, n, {"type": "object"}) for n in names)
            return await catalog.discover(self.context)

        a, b = await discover("a", "b")
        self.assertEqual(a.tool_ref, (await discover("a"))[0].tool_ref)
        await discover("c")
        self.assertIn(a.tool_ref, catalog._refs)
        self.assertNotIn(b.tool_ref, catalog._refs)
        with self.assertRaises(CapabilityUnavailable):
            await catalog.call_tool(b.tool_ref, {}, self.context)
        source.call_tool.assert_not_called()
        batch = await discover("a", "b", "c")
        self.assertEqual(set(catalog._refs), {d.tool_ref for d in batch})
        self.assertNotEqual(b.tool_ref, batch[1].tool_ref)
        await discover("d")
        self.assertEqual(2, len(catalog._refs))
        catalog.revoke("docs")
        self.assertFalse(catalog._refs)

    async def test_withdrawn_connection_is_never_reregistered_as_managed(self):
        catalog = CapabilityCatalog(self.policy, allow_dynamic=True)
        pool = MCPPool([])
        pool._toolkit_by_name = {"docs": self.toolkit("docs")}
        def wrap(name, source, user_owned):
            self.assertTrue(user_owned)
            return source
        pool.bind_capability_catalog(catalog, user_sources={"docs"}, source_wrapper=wrap)
        old = (await catalog.discover(self.context))[0]
        pool.set_catalog_user_sources(set())
        pool._toolkit_by_name = {"docs": self.toolkit("docs")}
        pool.set_catalog_user_sources(set())
        self.assertEqual([], list(await catalog.discover(self.context)))
        with self.assertRaises(CapabilityUnavailable):
            await catalog.call_tool(old.tool_ref, {}, self.context)
        pool._toolkit_by_name = {}
        pool.set_catalog_user_sources(set())
        pool._toolkit_by_name = {"docs": self.toolkit("docs")}
        pool.set_catalog_user_sources({"docs"})
        current = (await catalog.discover(self.context))[0]
        self.assertNotEqual(old.tool_ref, current.tool_ref)

    async def test_trusted_ownership_change_revokes_existing_handles(self):
        catalog=CapabilityCatalog(self.policy,allow_dynamic=True)
        pool=MCPPool([])
        pool._toolkit_by_name={'installed':self.toolkit('installed')}
        pool.bind_capability_catalog(catalog)
        before=(await catalog.discover(self.context))[0]
        pool.set_catalog_user_sources({'installed'})
        after=(await catalog.discover(self.context))[0]
        self.assertNotEqual(before.tool_ref,after.tool_ref)
        with self.assertRaises(CapabilityUnavailable):
            await catalog.call_tool(before.tool_ref,{},self.context)
        await catalog.remove('installed',self.context)


if __name__ == "__main__":
    unittest.main()
