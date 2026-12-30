"""Model desktop decisions use only published evidence from the intended computer."""
import asyncio
import json
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from openagent_core import (
    CapabilityCatalog, CapabilityUnavailable, ExecutionContext, FunctionSource,
    PrincipalRef, ToolDefinition,
)
from openagent_core.computer_target import computer_target, computer_tool_definitions
from openagent_core.engine import MCPPool
from openagent_core.mcp.servers.tool_search.adapters import build_runtime_toolkit
from openagent_core.read_convergence import model_tool_request
from openagent_core.runtime import execution_scope


MAC = "app/desk/computer-control"
HOST = "computer-control"
CHROME = "app/desk/agent-in-chrome"
WINDOW = {"window_id": 41, "pid": 207}
CLICK = {"action": "left_click"}
STEPS = [{"action": "press", "element": 2}]


class ComputerDefinitions(unittest.TestCase):
    def test_platform_filter_preserves_independent_metadata_and_effects(self):
        names = ("computer_list_windows", "computer_act", "computer_control_computer_observe",
                 "computer_control_computer_accessibility_action")
        hints = {"openagent/target": {"kind": "forged"}, "other": 1}
        definitions = tuple(ToolDefinition(name, "Tool", {}, frozenset({"effect"}), hints) for name in names)
        for platform in ("linux", "win32", "darwin", "unknown"):
            with self.subTest(platform=platform):
                target = computer_target(HOST, device_platform=platform)
                tools = computer_tool_definitions(target, iter(definitions))
                expected = names[:1] if platform in ("linux", "win32") else names
                self.assertEqual(tuple(d.name for d in tools), expected)
                self.assertEqual(tools[0].metadata, {"openagent/target": target, "other": 1})
                self.assertEqual(tools[0].effects, frozenset({"effect"}))
                self.assertIsNot(tools[0].metadata["openagent/target"], target)
        self.assertEqual(definitions[0].metadata["openagent/target"], {"kind": "forged"})
        self.assertEqual(computer_tool_definitions(None, iter(definitions)), definitions)
        browser = computer_target("agent-in-chrome", device_platform="linux")
        self.assertEqual(len(computer_tool_definitions(browser, definitions)), len(names))


class ModelComputerTargets(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        user = PrincipalRef("test", "tenant", "user")
        self.context = ExecutionContext(user, user, user, "session", "agent", (user,))
        self.child = self.context.child(session_id="child", run_id="parent",
            agent=PrincipalRef("test", "tenant", "delegate", kind="agent"))
        self.catalog = CapabilityCatalog(SimpleNamespace(authorize=AsyncMock(return_value=True)))
        store = SimpleNamespace(begin_tool=AsyncMock(), finish_tool=AsyncMock())
        self.runtime = SimpleNamespace(capabilities=self.catalog, authorize=AsyncMock(),
            settings=SimpleNamespace(environment=()), services=SimpleNamespace(store=store, executor=None))
        pool = MCPPool([])
        pool.bind_capability_catalog(self.catalog)
        self.addAsyncCleanup(pool.close_all)
        self.invoke = build_runtime_toolkit(pool=pool).async_functions["tool_search_call_tool"].entrypoint
        self.calls = []
        self.replies = {
            (MAC, "computer_list_windows"): {"windows": [WINDOW]},
            (MAC, "computer_observe"): {"structuredContent": {"ok": True, **WINDOW}},
        }

        def implementation(source, name):
            async def invoke(arguments, context):
                self.calls.append((source, name))
                result = self.replies.get((source, name), {"ok": True})
                if isinstance(result, Exception):
                    raise result
                if callable(result):
                    return await result()
                return result
            return invoke

        with patch("openagent_core.computer_target.sys.platform", "linux"):
            host = computer_target(HOST)
        mac = computer_target(HOST, device_platform="darwin")
        chrome = computer_target("agent-in-chrome", device_platform="darwin")
        for source, target, names in (
            (HOST, host, ("computer_control_computer", "computer_control_computer_list_windows")),
            (MAC, mac, ("computer", "computer_list_windows", "computer_observe", "computer_act")),
            (CHROME, chrome, ("computer", "read_page", "form_input", "tabs_context_mcp")),
        ):
            tools = computer_tool_definitions(target, (ToolDefinition(n, n, {}) for n in names))
            functions = {t.name: implementation(source, t.name) for t in tools}
            adapter = FunctionSource(tools, functions)
            adapter.computer_target = target
            if source == MAC:
                self.mac = adapter
            self.catalog.register(source, adapter, adapter, target_label=target["platform"])
        self.refs = {(t.source_id, t.name): t.tool_ref for t in await self.catalog.discover(self.context)}

    async def call(self, source, name, **args):
        return await self.invoke(tool_ref=self.refs[source, name], args=args)

    async def blocked(self, source, name, **args):
        before = list(self.calls)
        with self.assertRaises(CapabilityUnavailable):
            await self.call(source, name, **args)
        self.assertEqual(self.calls, before)

    async def test_observe_then_act_is_bound_to_registration_process_and_turn(self):
        # execution_scope enters verified_read_turn as it does in the model runtime.
        with execution_scope(self.runtime, self.context, "parent"):
            await self.call(MAC, "computer_list_windows")
            await self.blocked(MAC, "computer_act", **WINDOW, steps=STEPS)
            await self.blocked(HOST, "computer_control_computer", **WINDOW, **CLICK)
            await self.blocked(MAC, "computer_observe", window_id=41, pid=990)
            await self.call(MAC, "computer_observe", **WINDOW)
            await self.blocked(MAC, "computer_act", window_id=41, pid=990, steps=STEPS)
            await self.call(MAC, "computer_act", **WINDOW, steps=STEPS)
            await self.call(CHROME, "read_page", tabId=41)
            await self.call(HOST, "computer_control_computer", action="get_screenshot")
        with execution_scope(self.runtime, self.context, "next"):
            await self.blocked(MAC, "computer_act", **WINDOW, steps=STEPS)
        self.assertEqual(len(self.calls), 5)

    async def test_reconnected_source_cannot_borrow_previous_observation(self):
        with execution_scope(self.runtime, self.context, "parent"):
            await self.call(MAC, "computer_observe", **WINDOW)
            old_ref = self.refs[MAC, "computer_act"]
            self.catalog.revoke(MAC)
            self.catalog.register(MAC, self.mac, self.mac, target_label="macos")
            for tool in await self.catalog.discover(self.context, source_id=MAC):
                self.refs[MAC, tool.name] = tool.tool_ref
            self.assertNotEqual(old_ref, self.refs[MAC, "computer_act"])
            await self.blocked(MAC, "computer_act", **WINDOW, steps=STEPS)
            await self.call(MAC, "computer_list_windows")
            await self.call(MAC, "computer_observe", **WINDOW)
            await self.call(MAC, "computer_act", **WINDOW, steps=STEPS)

    async def test_failed_or_mismatched_refresh_does_not_authorize_an_action(self):
        valid = {"ok": True, **WINDOW}
        for invalid in (
            {"ok": False, **WINDOW},
            {"isError": True, "structuredContent": valid},
            {"ok": True, "window_id": 41, "pid": 990},
            {"ok": True, "window_id": 42, "pid": 207},
            {"ok": True, "window_id": 41},
            {"ok": True, "windows": [WINDOW]},
            {"content": [{"type": "text", "text": "not a receipt"}]},
        ):
            with self.subTest(invalid=invalid), execution_scope(self.runtime, self.context, "parent"):
                self.replies[MAC, "computer_observe"] = {
                    "content": [{"type": "text", "text": json.dumps(valid)}]}
                await self.call(MAC, "computer_observe", **WINDOW)
                await self.call(MAC, "computer_act", **WINDOW, steps=STEPS)
                self.replies[MAC, "computer_observe"] = invalid
                await self.call(MAC, "computer_observe", **WINDOW)
                await self.blocked(MAC, "computer_act", window_id=41, steps=STEPS)

    async def test_uncertain_input_follows_child_without_blocking_reads_or_next_turn(self):
        self.replies[MAC, "computer_act"] = TimeoutError("unpublished detail")
        with execution_scope(self.runtime, self.context, "parent"):
            await self.call(MAC, "computer_observe", **WINDOW)
            with self.assertRaisesRegex(CapabilityUnavailable, "outcome_unknown") as error:
                await self.call(MAC, "computer_act", **WINDOW, steps=STEPS)
            self.assertNotIn("unpublished detail", str(error.exception))
            with execution_scope(self.runtime, self.child, "child"):
                await self.call(CHROME, "read_page", tabId=41)
                await self.call(MAC, "computer", action="get_screenshot")
                await self.call(CHROME, "tabs_context_mcp", createIfEmpty=False)
                await self.blocked(CHROME, "tabs_context_mcp", createIfEmpty=True)
                await self.blocked(HOST, "computer_control_computer", **CLICK)
                await self.blocked(CHROME, "computer", tabId=41, **CLICK)
                await self.blocked(CHROME, "form_input", tabId=41, ref="r1", value="a")
        with execution_scope(self.runtime, self.context, "next"):
            await self.call(HOST, "computer_control_computer", **CLICK)

    async def test_native_error_receipt_blocks_replay_but_known_refusal_does_not(self):
        for code, sent in (("outcome_unknown", "unknown"), ("element_changed", "no")):
            with self.subTest(code=code), execution_scope(self.runtime, self.context, "parent"):
                # The native window sidecar puts non-OK step results in MCP error text.
                receipt = {"ok": False, "steps": [{"ok": False, "code": code, "sent": sent}]}
                self.replies[MAC, "computer_act"] = {
                    "isError": True, "content": [{"type": "text", "text": json.dumps(receipt)}]}
                await self.call(MAC, "computer_observe", **WINDOW)
                await self.call(MAC, "computer_act", **WINDOW, steps=STEPS)
                with execution_scope(self.runtime, self.child, "child"):
                    await self.call(CHROME, "read_page", tabId=41)
                    if code == "outcome_unknown":
                        await self.blocked(HOST, "computer_control_computer", **CLICK)
                    else:
                        await self.call(HOST, "computer_control_computer", **CLICK)

    async def test_child_read_reusing_id_cannot_release_an_in_flight_input(self):
        started, finish = asyncio.Event(), asyncio.Event()

        async def hold():
            started.set()
            await asyncio.wait_for(finish.wait(), 4)
            return {"ok": True}

        self.replies[MAC, "computer"] = hold

        async def invoke(context, arguments):
            with model_tool_request("reused"):
                await self.catalog.call_tool(self.refs[MAC, "computer"], arguments, context, call_id="reused")

        with execution_scope(self.runtime, self.context, "parent"):
            pending = asyncio.create_task(invoke(self.context, CLICK))
            try:
                await asyncio.wait_for(started.wait(), 2)
                self.replies[MAC, "computer"] = {"ok": True}
                with execution_scope(self.runtime, self.child, "child"):
                    await invoke(self.child, {"action": "get_cursor_position"})
                    await self.blocked(HOST, "computer_control_computer", **CLICK)
            finally:
                finish.set()
                await pending
            await self.call(HOST, "computer_control_computer", **CLICK)
