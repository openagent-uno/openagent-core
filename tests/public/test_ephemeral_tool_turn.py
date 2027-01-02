"""The public ephemeral path uses caller-owned context and real HTTP exchanges."""
import asyncio
import json
import logging
import os
from pathlib import Path
from types import MappingProxyType
import tempfile
import time
import unittest
from unittest.mock import patch

from aiohttp import web
from aiohttp.test_utils import TestServer

from openagent_core.capabilities import ToolDefinition
from openagent_core.contracts import PrincipalRef
from openagent_core.ephemeral import (
    EphemeralProviderReply, EphemeralToolTurn, EphemeralTurnContext, EphemeralTurnError, EphemeralTurnRequest,
    OpenAIChatTurnProvider, ScopedMcpTurnTools,
)
from openagent_core.mcp.scoped_http import McpHttpGrant, ScopedHttpMcpSource


TOOL = ToolDefinition("lookup", "Look up a synthetic value", {
    "type": "object", "properties": {"item": {"type": "string"}}, "required": ["item"],
    "additionalProperties": False,
})
SECRET = "private-test-content-9f31"


def context(tenant="one"):
    return EphemeralTurnContext("op", PrincipalRef("issuer", tenant, "caller"))


def request(**kwargs):
    return EphemeralTurnRequest(({"role": "user", "content": SECRET},), instructions="summarize",
                                allowed_tools=("lookup",), **kwargs)


def call(ident="c1", name="lookup", args=None):
    return {"type": "function", "id": ident, "function": {
        "name": name, "arguments": json.dumps({"item": "x"} if args is None else args),
    }}


def answer(*calls):
    if calls:
        return {"role": "assistant", "tool_calls": list(calls)}
    return {"role": "assistant", "content": "done"}


class Script:
    def __init__(self, *steps):
        self.steps = list(steps)

    async def reply(self, context, messages, tools):
        return self.steps.pop(0)


class Tools:
    def __init__(self):
        self.calls = []

    async def discover(self, context):
        return (TOOL,)

    async def invoke(self, context, name, arguments, call_key):
        self.calls.append((context.authority.tenant_id, name, call_key))
        return {"value": "x"}


class EphemeralTurns(unittest.IsolatedAsyncioTestCase):
    async def test_assessment_reads_the_actual_transcript_without_tools(self):
        checked = []

        class Reviewer(Script):
            async def reply(self, principal, messages, tools):
                if len(self.steps) == 1:
                    checked.append((json.loads(messages[1]["content"]), tools))
                reply = await super().reply(principal, messages, tools)
                return EphemeralProviderReply(reply, usage={"total_tokens": 4})

        verdict = {"role": "assistant", "content": '{"fitness":0.97,"grounding":0.85,"compliance":1}'}
        provider = Reviewer(answer(call()), answer(), verdict)
        result = await EphemeralToolTurn(provider, Tools()).run(request(assess_response=True), context())
        review, tools = checked[0]
        self.assertEqual(tools, ())
        self.assertEqual(review["candidate"], result.text)
        self.assertEqual(json.loads(review["transcript"][-1]["content"]), {"value": "x"})
        self.assertEqual(result.confidence, 0.85)
        self.assertEqual(result.total_tokens, 12)

    async def test_missing_or_invalid_assessment_preserves_answer(self):
        for verdict in ([], [answer(call())], [{"role": "assistant", "content": "not a verdict"}]):
            result = await EphemeralToolTurn(Script(answer(), *verdict), Tools()).run(request(assess_response=True), context())
            self.assertIsNone(result.confidence)
            self.assertEqual(result.text, "done")
        from openagent_core.response_assessment import read_confidence
        for value in ("true", "1.2", "NaN", "null", '"0.9"'):
            self.assertIsNone(read_confidence({"role": "assistant", "content":
                '{"fitness":1,"compliance":1,"grounding":' + value + '}'}))

    async def test_provider_and_scoped_mcp_exchange_without_persistent_state(self):
        operations, models, issued = [], [], []
        principal = context()
        permitted = True

        class Grants:
            async def issue(self, ctx, tool):
                self_test.assertEqual(ctx, principal)
                issued.append(tool)
                return McpHttpGrant("permit", time.time() + 60, tool or "catalog")

            async def valid(self, ctx, tool, binding):
                return permitted and ctx == principal and binding == "permit"

        self_test = self

        async def mcp(request):
            if request.method != "POST":
                return web.Response(status=405)
            body = await request.json()
            if "id" not in body:
                return web.Response(status=202)
            if body["method"] == "initialize":
                result = {"protocolVersion": body["params"]["protocolVersion"],
                          "capabilities": {"tools": {}}, "serverInfo": {"name": "fixture", "version": "1"}}
            elif body["method"] == "tools/list":
                result = {"tools": [{"name": "lookup", "description": TOOL.description,
                                     "inputSchema": TOOL.input_schema}]}
            elif body["method"] == "tools/call":
                self.assertEqual(request.headers["Authorization"], "Bearer lookup")
                operations.append(body["params"])
                result = {"content": [{"type": "text", "text": SECRET}],
                          "_meta": {"private": "do-not-forward"}}
            else:
                return web.Response(status=400)
            event = json.dumps({"jsonrpc": "2.0", "id": body["id"], "result": result})
            return web.Response(content_type="text/event-stream", text="event: message\ndata: " + event + "\n\n")

        async def model(request):
            body = await request.json()
            models.append(body)
            self.assertEqual(request.headers["Authorization"], "Bearer fixture")
            self.assertNotIn("Cookie", request.headers)
            self.assertIs(body["store"], False)
            self.assertEqual(body["model"], "example")
            self.assertFalse({"conversation", "previous_response_id", "metadata"} & body.keys())
            message = answer(call()) if body["messages"][-1]["role"] == "user" else answer()
            usage = {"prompt_tokens": 7 if len(models) == 1 else 11, "completion_tokens": 3,
                     "total_tokens": 10 if len(models) == 1 else 14, "extra": "usage-only-detail"}
            return web.json_response({"usage": usage, "choices": [{"finish_reason": "tool_calls" if "tool_calls" in message else "stop",
                                                   "message": message}]}, headers={"Set-Cookie": "state=bad"})

        app = web.Application()
        app.router.add_route("*", "/mcp", mcp)
        app.router.add_post("/completions", model)
        with tempfile.TemporaryDirectory() as directory, patch.dict(os.environ, {
            "OPENAGENT_STATE_DIR": directory, "OPENAGENT_AGENT_DIR": directory, "HOME": directory
        }), patch("sqlite3.connect", side_effect=AssertionError("unexpected database")), self.assertLogs("mcp.client.streamable_http", "DEBUG") as records:
            async with TestServer(app) as server:
                source = ScopedHttpMcpSource(str(server.make_url("/mcp")), Grants())
                provider = OpenAIChatTurnProvider(str(server.make_url("/completions")), "example", bearer="fixture")
                result = await EphemeralToolTurn(provider, ScopedMcpTurnTools(source)).run(request(), principal)
            self.assertEqual(list(Path(directory).rglob("*")), [])
        self.assertNotIn(SECRET, str(records.output))
        self.assertNotIn("do-not-forward", str(records.output))
        self.assertEqual(result.text, "done")
        self.assertEqual(result.tool_calls, 1)
        self.assertEqual(result.usage, {"prompt_tokens": 18, "completion_tokens": 6, "total_tokens": 24})
        self.assertNotIn("usage-only-detail", str(models))
        self.assertNotIn("usage-only-detail", str(records.output))
        self.assertEqual(len(operations), 1)
        self.assertEqual(operations[0]["_meta"]["idempotencyKey"], principal.call_key(1))
        self.assertEqual(operations[0]["arguments"], {"item": "x"})
        self.assertEqual(issued, [None, "lookup"])
        self.assertEqual(len(models), 2)
        self.assertIn(SECRET, models[1]["messages"][-1]["content"])
        self.assertNotIn("do-not-forward", str(models))
        self.assertNotIn(SECRET, repr(request()))

    async def test_only_complete_integer_counters_enter_the_result(self):
        first = EphemeralProviderReply(answer(call()), usage={"prompt_tokens": 12, "total_tokens": 15,
                                                              "completion_tokens": False, "nested": SECRET})
        second = EphemeralProviderReply(answer(), usage={"prompt_tokens": 0, "completion_tokens": 4,
                                                         "total_tokens": "16"})
        result = await EphemeralToolTurn(Script(first, second), Tools()).run(request(), context())
        self.assertEqual(result.usage, {"prompt_tokens": 12})
        self.assertNotIn("usage", first)
        self.assertNotIn(SECRET, repr(result))

        # Unmetered providers can return any Mapping. Never guess missing tokens
        # from text or from a similarly named field inside a model message.
        first = MappingProxyType({**answer(call()), "usage": {"completion_tokens": 99}})
        result = await EphemeralToolTurn(Script(first, second), Tools()).run(request(), context())
        self.assertEqual(result.usage, {})
        self.assertEqual(result.text, "done")
        self.assertEqual(EphemeralProviderReply(answer(), usage={"prompt_tokens": -1}).usage, {})

    async def test_rejects_entire_malformed_batch_before_any_dispatch(self):
        for invalid in (call("c2", "unlisted"), call("c2", args={"key": "unknown"}), call("c1")):
            tools = Tools()
            turn = EphemeralToolTurn(Script(answer(call(), invalid)), tools)
            with self.assertRaises(EphemeralTurnError):
                await turn.run(request(), context())
            self.assertEqual(tools.calls, [])

    async def test_enforces_total_budget_before_dispatch_and_before_reentry(self):
        tools = Tools()
        turn = EphemeralToolTurn(Script(answer(call(), call("c2"))), tools)
        with self.assertRaisesRegex(EphemeralTurnError, "tool_budget_exhausted"):
            await turn.run(request(max_tool_calls=1), context())
        self.assertEqual(tools.calls, [])
        turn = EphemeralToolTurn(Script(answer(call()), answer(call("c2"))), tools)
        with self.assertRaisesRegex(EphemeralTurnError, "tool_budget_exhausted"):
            await turn.run(request(max_tool_calls=1), context())
        self.assertEqual(len(tools.calls), 1)

    async def test_no_shared_state_for_same_external_id_under_two_principals(self):
        seen = []

        class Provider:
            async def reply(self, ctx, messages, tools):
                await asyncio.sleep(0)
                if messages[-1]["role"] == "user":
                    return answer(call(ident=ctx.authority.tenant_id))
                seen.append((ctx.authority.tenant_id, len(messages), messages[-1]["tool_call_id"]))
                return answer()

        tools = Tools()
        turn = EphemeralToolTurn(Provider(), tools)
        await asyncio.gather(*(turn.run(request(), context(tenant)) for tenant in ("one", "two")))
        self.assertEqual(sorted(seen), [("one", 4, "one"), ("two", 4, "two")])
        self.assertEqual(len({key for _, _, key in tools.calls}), 2)

    async def test_ambiguous_effect_is_not_retried_even_when_timeout_expires(self):
        for use_timeout in (True, False):
            calls = []

            class Fault(Tools):
                async def invoke(self, ctx, name, args, key):
                    calls.append(key)
                    if use_timeout:
                        await asyncio.Future()
                    raise OSError(SECRET)

            with self.assertRaises(EphemeralTurnError) as failure:
                await EphemeralToolTurn(Script(answer(call())), Fault()).run(
                    request(timeout_seconds=0.09 if use_timeout else 10), context())
            self.assertEqual(failure.exception.reason, "tool_outcome_unavailable")
            self.assertEqual(calls, [context().call_key(1)])
            self.assertEqual(calls[0], failure.exception.call_key)
            self.assertNotIn(SECRET, str(failure.exception))

    async def test_revocation_before_call_and_provider_failures(self):
        class Denied(Tools):
            async def invoke(self, ctx, name, args, key):
                raise PermissionError(SECRET)

        with self.assertRaisesRegex(EphemeralTurnError, "tool_outcome_unavailable"):
            await EphemeralToolTurn(Script(answer(call())), Denied()).run(request(), context())
        for unexpected in ({"role": "assistant", "content": ""}, {"role": "tool", "content": SECRET},
                           {"role": "assistant", "content": "x"*1_100_000}):
            with self.assertRaises(EphemeralTurnError):
                await EphemeralToolTurn(Script(unexpected), Tools()).run(request(), context())

    async def test_model_only_turn_skips_discovery(self):
        class NoTools:
            async def discover(self, ctx):
                raise AssertionError("unexpected discovery")

        turn = EphemeralToolTurn(Script(answer()), NoTools())
        self.assertEqual((await turn.run(request(max_tool_calls=0), context())).tool_calls, 0)


class DeliveryChecks(unittest.IsolatedAsyncioTestCase):
    async def test_one_repair_keeps_original_limits_authority_and_accounting(self):
        seen = []

        async def verify(ctx, candidate):
            self.assertEqual(ctx, context())
            seen.append(candidate)
            return candidate.tool_calls == 2

        class Counted(Script):
            async def reply(self, ctx, messages, tools):
                if len(self.steps) == 2:
                    self_check = [row["role"] for row in messages]
                    assert self_check == ["system", "user", "assistant", "tool", "assistant", "user"]
                return EphemeralProviderReply(await super().reply(ctx, messages, tools), usage={"total_tokens": 2})

        tools = Tools()
        provider = Counted(answer(call()), answer(), answer(call("next")), answer())
        result = await EphemeralToolTurn(provider, tools, verify=verify, allow_repair=True).run(
            request(max_tool_calls=2), context())
        self.assertEqual([x.total_tokens for x in seen], [4, 8])
        self.assertEqual(result, seen[-1])
        self.assertEqual([key for _, _, key in tools.calls], [context().call_key(1), context().call_key(2)])

    async def test_bounded_fail_closed_without_replaying_calls(self):
        for verdict, repair, expected, remaining in (
            (False, False, "verification_failed", 2), (False, True, "verification_failed", 1),
            (None, True, "verification_failed", 2), (1, True, "verification_failed", 2),
            (Exception(SECRET), True, "verification_unavailable", 2),
        ):
            async def verify(ctx, candidate):
                if isinstance(verdict, Exception):
                    raise verdict
                return verdict

            provider, tools = Script(answer(call()), answer(), answer(), answer()), Tools()
            with self.assertRaisesRegex(EphemeralTurnError, expected) as caught:
                await EphemeralToolTurn(provider, tools, verify=verify, allow_repair=repair).run(request(), context())
            self.assertEqual(len(tools.calls), 1)
            self.assertEqual(len(provider.steps), remaining)
            self.assertNotIn(SECRET, str(caught.exception))

    async def test_repair_cannot_spend_another_tool_budget(self):
        async def verify(*args):
            return False

        tools = Tools()
        provider = Script(answer(call()), answer(), answer(call("again")))
        with self.assertRaisesRegex(EphemeralTurnError, "tool_budget_exhausted"):
            await EphemeralToolTurn(provider, tools, verify=verify, allow_repair=True).run(
                request(max_tool_calls=1), context())
        self.assertEqual(len(tools.calls), 1)

    async def test_thinking_is_explicit_only_for_compatible_provider(self):
        for setting in (True, False, None):
            provider = OpenAIChatTurnProvider("http://localhost/v1/chat/completions", "model",
                                              template_thinking=setting)
            with patch("openagent_core.ephemeral._request_json", return_value={
                "choices": [{"message": answer(), "finish_reason": "stop"}],
            }) as send:
                await provider.reply(context(), [], ())
                body = send.await_args.args[2]
                if setting is None:
                    self.assertNotIn("chat_template_kwargs", body)
                else:
                    self.assertEqual(body["chat_template_kwargs"], {"enable_thinking": setting})


class ArtifactDelivery(unittest.IsolatedAsyncioTestCase):
    async def test_complete_batch_and_accounting(self):
        async def verify(ctx, result):
            self.assertEqual(ctx, context())
            self.assertEqual(result.tool_calls, 2)
            return True

        script = Script(EphemeralProviderReply(answer(call(), call("c2")), usage={"total_tokens": 19}))
        result = await EphemeralToolTurn(script, Tools(), verify=verify, artifact_reply="Saved").run(request(), context())
        self.assertEqual((result.text, result.total_tokens), ("Saved", 19))

    async def test_one_correction_only_and_no_unverified_text(self):
        with self.assertRaises(ValueError):
            EphemeralToolTurn(Script(), Tools(), artifact_reply="Saved")
        for value, count in [(False, 2), (1, 1), (None, 1)]:
            async def verify(ctx, result):
                return value
            tools = Tools()
            script = Script(answer(call()), answer(call("next")), answer(call("third")))
            with self.assertRaisesRegex(EphemeralTurnError, "verification_failed"):
                await EphemeralToolTurn(script, tools, verify=verify, allow_repair=True,
                                        artifact_reply="Saved").run(request(), context())
            self.assertEqual(len(tools.calls), count)
        with self.assertRaisesRegex(EphemeralTurnError, "verification_failed"):
            await EphemeralToolTurn(Script(answer()), Tools(), verify=verify, artifact_reply="Saved").run(request(), context())

    def test_strategy_is_bounded_static_guidance(self):
        from openagent_core.task_strategy import Strategy, guidance, select_strategy
        self.assertEqual(guidance("ciao"), "")
        for text, expected in (("fix the code", Strategy.CODE), ("analizza i log", Strategy.DIAGNOSE),
                               ("scrivi report.json", Strategy.TRANSFORM), ("triage inbox", Strategy.TRIAGE)):
            self.assertEqual(select_strategy(text), expected)
            self.assertNotIn(SECRET, guidance(text + SECRET + " " + text))

    async def test_artifact_checks_do_not_retry_an_unknown_outcome(self):
        async def verify(*args):
            raise RuntimeError(SECRET)
        tools = Tools()
        script = Script(answer(call()), answer(call("again")))
        with self.assertRaisesRegex(EphemeralTurnError, "verification_unavailable") as error:
            await EphemeralToolTurn(script, tools, verify=verify, allow_repair=True,
                                    artifact_reply="Saved").run(request(), context())
        self.assertNotIn(SECRET, str(error.exception))
        self.assertEqual(len(tools.calls), 1)
