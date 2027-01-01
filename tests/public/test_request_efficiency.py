"""Cheaper requests that keep every result: shared cache keys, parallel calls, text pages, exact names."""

import asyncio
import json

import pytest
import test_mcp_catalog as fixture
from openagent_core.capabilities import CapabilityUnavailable, FunctionSource, ToolDefinition
from openagent_core.core.exact_details import HEADER, LIMIT, missing, with_exact_details
from openagent_core.mcp.servers.tool_search.adapters import build_runtime_toolkit
from openagent_core.models.providers.message import Message
from openagent_core.prompts import PromptBlock, PromptComposer
from openagent_core.read_convergence import decision_after_reads
from openagent_core.runtime import execution_scope
from openagent_core.subscriptions.codex.translate import _CACHE_LANES, openai_to_responses

TOOL = {"type": "function", "function": {"name": "find", "parameters": {"type": "object"}}}


def _request(session, text="Hello", rules="Be brief.", tools=(TOOL,), **extra):
    prompt = PromptComposer().compose(framework=[PromptBlock("core.a", "1", rules, "core")],
                                      dynamic={"turn": session}, session_id=session).text
    return openai_to_responses({"model": "m", "tools": list(tools), **extra, "messages": [
        {"role": "system", "content": prompt}, {"role": "user", "content": text}]})[0]


def test_conversations_with_the_same_rules_share_a_few_cache_keys():
    keys = {_request(f"session-{i}")["prompt_cache_key"] for i in range(60)}
    assert 1 < len(keys) <= _CACHE_LANES
    # The first message can leave a long history. The conversation keeps its key.
    assert _request("one", "Hello")["prompt_cache_key"] == _request("one", "Later")["prompt_cache_key"]
    # One-shot calls have no session. They still share the keys of their own rules.
    shots = {openai_to_responses({"model": "m", "messages": [
        {"role": "system", "content": "Pick passages."}, {"role": "user", "content": str(i)}]})[0]["prompt_cache_key"]
        for i in range(60)}
    assert 1 < len(shots) <= _CACHE_LANES
    assert not shots & keys
    other = {"type": "function", "function": {"name": "other", "parameters": {"type": "object"}}}
    for changed in (_request("one", rules="Be thorough."), _request("one", tools=(other,))):
        assert changed["prompt_cache_key"] not in keys


def test_independent_calls_are_allowed_unless_the_caller_refuses():
    assert _request("one")["parallel_tool_calls"] is True
    assert _request("one", parallel_tool_calls=False)["parallel_tool_calls"] is False


class ToolResults(fixture.CatalogAdapters):
    """Reuses the catalog, ledger and policy of the catalog tests, not the tests themselves."""

    def source(self, name, function, *, effects=(), desktop=False, schema=None):
        tools = FunctionSource((ToolDefinition(name, name, schema or {"type": "object"}, effects=frozenset(effects)),),
                               {name: function})
        if desktop:
            tools.computer_target = {"source": "computer-control", "kind": "host", "platform": "linux"}
        self.catalog.register(name, tools, tools, target_label="Fixture", trusted_effects=frozenset(effects))

    async def caller(self):
        call = build_runtime_toolkit(pool=self.pool).async_functions["tool_search_call_tool"].entrypoint
        refs = {t.source_id: t.tool_ref for t in await self.catalog.discover(self.context)}
        return call, refs

    async def test_a_large_text_is_paged_and_searched_without_a_second_call(self):
        rows = [f"line {i} is ordinary" for i in range(6000)]
        rows[3000] = "job sync FAILED with code QX-7731"
        rows[3001] = "retried by Mara"
        text = "\n".join(rows)

        async def read(arguments, context):
            self.calls.append(arguments)
            return {"content": [{"type": "text", "text": text}], "truncated": False}

        self.source("log", read)
        with execution_scope(self.runtime, self.context, "run"):
            call, refs = await self.caller()
            first = await call(tool_ref=refs["log"])
            info, = first["openagent_pages"]
            self.assertEqual((info["total"], info["unit"]), (len(text), "characters"))
            self.assertLess(len(json.dumps(first)), 10_000)
            self.assertEqual(list(first)[-1], "openagent_next")  # behind the text, where it is read last
            self.assertIn(info["result_cursor"], first["openagent_next"])
            self.assertIn(f"Only {100 * info['returned'] // info['total']}% of the text", first["openagent_next"])
            cursor, seen = info["result_cursor"], first["result"]["content"][0]["text"]
            found = await call(result_cursor=cursor, result_query="qx-7731")
            self.assertEqual(found["total"], 1)
            self.assertIn("retried by Mara", found["items"][0])
            self.assertIsNone(found["result_cursor"])
            self.assertNotIn("openagent_notice", found)
            self.assertEqual((await call(result_cursor=cursor, result_query="absent"))["items"], [])
            # Nobody wrote this phrase, but one line has two of its words.
            loose = await call(result_cursor=cursor, result_query="failed sync of the code")
            self.assertEqual(loose["total"], 1)
            self.assertIn("QX-7731", loose["items"][0])
            self.assertIn("does not contain this exact phrase", loose["openagent_notice"])
            with execution_scope(self.runtime, self.context, "another-run"):
                with self.assertRaises(ValueError):
                    await call(result_cursor=cursor)
            self.policy.denied.add("session.read")
            with self.assertRaises(PermissionError):
                await call(result_cursor=cursor)
            self.policy.denied.clear()
            while cursor:
                page = await call(result_cursor=cursor)
                self.assertEqual(page["offset"], len(seen))
                seen, cursor = seen + page["text"], page["result_cursor"]
            self.assertEqual(seen, text)
        self.assertEqual(self.calls, [{}])

    async def test_text_that_fits_is_unchanged_and_one_long_line_is_searched_across_its_parts(self):
        short = "x" * 40_000
        line = "a" * 80_997 + "needle" + "b" * 9_000
        replies = {"short": short, "line": {"rows": [{"id": 1, "body": line}]}}
        for name in replies:
            async def read(arguments, context, name=name):
                return replies[name]
            self.source(name, read)
        with execution_scope(self.runtime, self.context, "run"):
            call, refs = await self.caller()
            self.assertEqual(await call(tool_ref=refs["short"]), short)
            first = await call(tool_ref=refs["line"])
            info, = first["openagent_pages"]
            self.assertEqual(info["path"], ["rows", 0, "body"])
            self.assertEqual(first["result"]["rows"][0]["id"], 1)
            found = await call(result_cursor=info["result_cursor"], result_query="needle")
            self.assertEqual(found["total"], 1)
            self.assertIn("needle", found["items"][0])

    async def test_input_and_effects_keep_the_requested_order_while_reads_overlap(self):
        log = []

        def slow(name):
            async def act(arguments, context):
                log.append((name, "start", arguments["n"]))
                await asyncio.sleep(0.02 / arguments["n"])
                log.append((name, "stop", arguments["n"]))
                return "ok"
            return act

        self.source("desktop", slow("desktop"), desktop=True)
        self.source("write", slow("write"), effects=("external_write",))
        self.source("read", slow("read"))
        with execution_scope(self.runtime, self.context, "run"):
            call, refs = await self.caller()
            for name, ordered in (("desktop", True), ("write", True), ("read", False)):
                await asyncio.gather(*(call(tool_ref=refs[name], args={"n": n}) for n in (1, 2, 3)))
                mine = [entry[1:] for entry in log if entry[0] == name]
                one_by_one = [(step, n) for n in (1, 2, 3) for step in ("start", "stop")]
                self.assertEqual(mine == one_by_one, ordered, mine)

    async def test_a_call_without_a_required_argument_is_corrected_before_it_runs(self):
        schema = {"type": "object", "required": ["parcel", "unit"], "properties": {
            "parcel": {"type": "string"}, "unit": {"type": "string", "default": "kg"}, "note": {"type": "string"}}}

        async def weigh(arguments, context):
            self.calls.append(arguments)
            return {"weight": 13}

        self.source("scale", weigh, effects=("external_write",), schema=schema)
        with execution_scope(self.runtime, self.context, "run"):
            call, refs = await self.caller()
            reply = await call(tool_ref=refs["scale"], args={"parcel_id": "P03"})
            told = json.loads(reply.content)
            self.assertTrue(reply.mcp_result["isError"])
            self.assertEqual((told["status"], told["dispatched"]), ("invalid_arguments", False))
            self.assertEqual((told["missing"], told["unknown"]), (["parcel"], ["parcel_id"]))
            self.assertEqual(told["input_schema"], schema)
            self.assertNotIn("P03", reply.content)
            self.assertEqual(self.calls, [])
            # Nothing ran, so the corrected call is not an uncertain repeat.
            self.assertEqual(await call(tool_ref=refs["scale"], args={"parcel": "P03"}), {"weight": 13})
            self.assertEqual(self.calls, [{"parcel": "P03"}])
            # The reply shows only what discovery still shows to this person.
            self.policy.denied.update({"tool.call", "tool.discover"})
            with self.assertRaises(PermissionError) as denied:
                await call(tool_ref=refs["scale"], args={})
            self.assertNotIn("parcel", str(denied.exception))
            self.assertEqual(len(self.calls), 1)

    async def test_a_name_used_as_reference_is_answered_with_the_right_call(self):
        async def read(arguments, context):
            self.calls.append(arguments)
            return "ok"

        self.source("list_parcels", read)
        with execution_scope(self.runtime, self.context, "run"):
            call, refs = await self.caller()
            told = json.loads((await call(tool_ref="list_parcels")).content)
            self.assertEqual((told["status"], told["dispatched"], told["total"]), ("invalid_reference", False, 1))
            self.assertIn(refs["list_parcels"], told["recovery"])
            self.assertEqual(self.calls, [])
            self.assertEqual(await call(tool_ref=refs["list_parcels"]), "ok")
            other = FunctionSource((ToolDefinition("list_parcels", "Other", {"type": "object"}),), {"list_parcels": read})
            self.catalog.register("other", other, other, target_label="Second")
            told = json.loads((await call(tool_ref="list_parcels")).content)
            self.assertEqual({tool["target_label"] for tool in told["tools"]}, {"Fixture", "Second"})
            self.assertNotIn("Call it with", told["recovery"])
            with self.assertRaisesRegex(CapabilityUnavailable, "Unknown or revoked"):
                await call(tool_ref="invented")
            self.policy.denied.add("tool.discover")
            with self.assertRaisesRegex(CapabilityUnavailable, "Unknown or revoked"):
                await call(tool_ref="list_parcels")
        self.assertEqual(self.calls, [{}])

    async def test_compact_lists_name_the_required_and_the_optional_arguments(self):
        async def read(arguments, context):
            return "ok"

        for n in range(5):
            self.source(f"scale_{n}", read, schema={"type": "object", "required": ["parcel"], "properties": {
                "note": {"type": "string"}, "parcel": {"type": "string"}, **{f"x{i}": {} for i in range(n * 4)}}})
        with execution_scope(self.runtime, self.context, "run"):
            kit = build_runtime_toolkit(pool=self.pool).async_functions
            listed = await kit["tool_search_list_tools"].entrypoint(query="scale")
            tools = {tool["name"]: tool for tool in listed["tools"]}
            self.assertEqual(tools["scale_0"]["required_arguments"], ["parcel"])
            self.assertEqual(tools["scale_0"]["optional_arguments"], ["note"])
            self.assertEqual(len(tools["scale_4"]["optional_arguments"]), 12)
            self.assertNotIn("input_schema", tools["scale_0"])

    async def test_a_repeated_search_says_how_to_run_the_tool(self):
        async def read(arguments, context):
            return "ok"

        self.source("list_shops", read)
        self.source("close_shops", read)
        with execution_scope(self.runtime, self.context, "run"):
            search = build_runtime_toolkit(pool=self.pool).async_functions["tool_search_list_tools"].entrypoint
            for _ in range(2):  # words can be searched again, for example after an installation
                self.assertNotIn("hint", await search(query="shops"))
            self.assertNotIn("hint", await search(query="list_shops"))
            again = await search(query="list_shops", source_ref="list_shops")
            tool, = again["tools"]
            self.assertIn(f'tool_search_call_tool with {{"tool_ref": "{tool["tool_ref"]}"}}', again["hint"])
        with execution_scope(self.runtime, self.context, "another-run"):
            self.assertNotIn("hint", await search(query="list_shops"))

    async def test_an_invented_cursor_does_not_block_a_first_call(self):
        async def read(arguments, context):
            self.calls.append(arguments)
            return "\n".join(f"line {i} is ordinary" for i in range(6000)) if arguments else "short"

        self.source("log", read)
        with execution_scope(self.runtime, self.context, "run"):
            call, refs = await self.caller()
            self.assertEqual(await call(tool_ref=refs["log"], result_cursor="abc", result_query="x"), "short")
            with self.assertRaises(ValueError):
                await call(result_cursor="abc")
            cursor = (await call(tool_ref=refs["log"], args={"all": True}))["openagent_pages"][0]["result_cursor"]
            # A page now exists, so the intent is ambiguous and nothing is dispatched.
            with self.assertRaisesRegex(ValueError, "leave result_cursor out"):
                await call(tool_ref=refs["log"], result_cursor=cursor)
        self.assertEqual(self.calls, [{}, {"all": True}])

    async def noticed(self, *decisions, tools=(TOOL,), **extra):
        """What a model reads after these decisions, each a list of (tool_ref, arguments)."""
        messages = [Message(role="user", content="Compare the shops.")]
        for number, calls in enumerate(decisions):
            entries = [{"id": f"c{number}-{i}", "type": "function", "function": {
                "name": "tool_search_call_tool", "arguments": json.dumps({"tool_ref": ref, "args": args})}}
                for i, (ref, args) in enumerate(calls)]
            messages.append(Message(role="assistant", tool_calls=entries))
            messages += [Message(role="tool", tool_call_id=e["id"], content="42" if not args.get("unknown") else
                                 str({"error": "Unknown shop"}) if args["unknown"] == "text" else '{"error": "Unknown shop"}',
                                 tool_call_error=bool(args.get("bad")))
                         for e, (_, args) in zip(entries, calls)]
        request = {"messages": messages, "tools": list(tools), **extra}
        guided, final = await decision_after_reads(request)
        self.assertFalse(final)
        self.assertNotIn("openagent_notice", str([m.content for m in messages]))  # nothing is stored
        self.assertNotIn("openagent_notice", str([m.content for m in guided["messages"][:-1]]))
        return guided["messages"][-1].content.partition("openagent_notice: ")[2]

    async def test_a_list_worked_through_one_by_one_is_asked_for_together(self):
        async def act(arguments, context):
            return "ok"

        self.source("shop", act)
        self.source("desktop", act, desktop=True)
        self.source("order", act, effects=("external_write",))
        with execution_scope(self.runtime, self.context, "run"):
            call, refs = await self.caller()
            shop = refs["shop"]
            one = [[(shop, {"n": n})] for n in range(6)]
            self.assertEqual(await self.noticed(*one[:1]), "")
            for count in (2, 3, 4):
                self.assertIn("together in your next reply, unless one depends", await self.noticed(*one[:count]))
            self.assertEqual(await self.noticed(*one[:5]), "")
            for quiet in ([one[0], one[0]], [one[0], [(refs["order"], {"n": 1})]], [one[0], one[1] + one[2]],
                          [one[0], [(shop, {"bad": 1})]], [one[0], [(shop, {"unknown": 1})]], [one[0], [(shop, {"unknown": "text"})]]):
                self.assertEqual(await self.noticed(*quiet), "", quiet)
            self.assertEqual(await self.noticed(*one[:2], tool_choice="none"), "")
            for name in ("desktop", "order"):  # each step can depend on the one before
                self.assertEqual(await self.noticed(*([(refs[name], {"n": n})] for n in range(2))), "", name)
        self.assertEqual(await self.noticed(*one[:2]), "")

    async def test_results_of_a_batch_name_their_call_when_they_do_not_name_the_item(self):
        def call(number, args, name="tool_search_call_tool", ref="shop"):
            given = {"tool_ref": ref, "args": args} if name.startswith("tool_search") else args
            return {"id": f"c{number}", "type": "function", "function": {"name": name, "arguments": json.dumps(given)}}

        def result(number, content):
            return Message(role="tool", tool_call_id=f"c{number}", content=content)

        messages = [
            Message(role="user", content="Weigh them."),
            Message(role="assistant", tool_calls=[call(1, {"parcel": "P01"}), call(2, {"parcel": "P02"}),
                                                  call(3, {"parcel": "P03"}), call(4, {"n": 1}, ref="other")]),
            result(1, '{"weight": 7}'), result(2, '{"parcel": "P02", "weight": 7}'), result(3, "x" * 9), result(4, "one"),
            Message(role="assistant", tool_calls=[call(5, {"parcel": "P04"})]), result(5, "single"),
            Message(role="assistant", tool_calls=[call(6, {"id": 6}, "weigh"), call(7, {"id": "y" * 500}, "weigh")]),
            result(6, "6 kg"), result(7, "7 kg"),
        ]
        request = {"messages": messages, "tools": [TOOL]}
        self.assertIs((await decision_after_reads(request))[0], request)  # outside an execution nothing changes
        with execution_scope(self.runtime, self.context, "run"):
            guided, _ = await decision_after_reads(request)
            final, _ = await decision_after_reads({"messages": messages[:6]})  # an answer pass without tools
        read = [m.content for m in guided["messages"] if m.role == "tool"]
        self.assertEqual(read[:6], ['openagent_call: {"parcel": "P01"}\n{"weight": 7}', '{"parcel": "P02", "weight": 7}',
                                    'openagent_call: {"parcel": "P03"}\nxxxxxxxxx', "one", "single",
                                    'openagent_call: {"id": 6}\n6 kg'])
        self.assertLess(len(read[6]), 250)
        self.assertEqual([m.content for m in final["messages"][2:]], read[:4])
        self.assertNotIn("openagent_call", str([m.content for m in messages]))


# Run the inherited tests in their own file only.
for _name in [n for n in dir(fixture.CatalogAdapters) if n.startswith("test_")]:
    setattr(ToolResults, _name, None)


def test_exact_names_missing_from_a_summary_are_listed_with_their_context():
    blocks = [
        "User: Send order ORD-58213 again and read finance/2027/plan.xlsx.\nAssistant: Done, see v4.11.2.",
        "User: Order ORD-58213 is late.\nTool (log): ERR_IMPORT_417 at node-kr7-04",
        "User: it is 10km and/or 3rd, see it at 18h, thanks.",
    ]
    lines = missing(blocks, "The user asked about finance/2027/plan.xlsx.")
    text = "\n".join(lines)
    for name in ("ORD-58213", "v4.11.2", "ERR_IMPORT_417", "node-kr7-04"):
        assert name in text
    assert "is late" in text and "again" not in text  # the latest mention
    assert not any("plan.xlsx" in line and "ORD" not in line for line in lines)
    assert "10km" not in text and "3rd" not in text
    assert with_exact_details("", blocks) == "" and with_exact_details("All of it.", ["User: hello"]) == "All of it."
    assert HEADER in with_exact_details("A summary.", blocks)
    assert missing(["User: do step-2 before phase-13 and/or part-4."], "") == []


@pytest.mark.parametrize("line", [
    "the password is hunter2-A1", "api key: abcd-1234-ef", "sk-live12345678 works", "https://me:pw1@host.test/x1",
    "https://files.test/a1?signature=9f8e7d", "Authorization: Bearer ab12cd34", "id " + "a1" * 30,
])
def test_a_line_that_can_hold_a_credential_is_never_listed(line):
    assert missing(["User: " + line], "") == []


def test_the_list_is_bounded_and_prefers_what_people_said():
    blocks = ["Tool (x): " + " ".join(f"tool-{i}-id" for i in range(50))] + [f"User: keep case-{i}-a now" for i in range(LIMIT)]
    lines = missing(blocks, "")
    assert len(lines) == LIMIT and all("case-" in line for line in lines)
    assert "case-0-a" in lines[0] and f"case-{LIMIT - 1}-a" in lines[-1]
