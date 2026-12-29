"""Private, bounded retries of a verdict, independent of actions and answer generation."""
import asyncio
import json
import unittest
from unittest.mock import AsyncMock

from openagent_core.ephemeral import (
    EphemeralProviderReply, EphemeralToolTurn, EphemeralTurnContext, EphemeralTurnError, EphemeralTurnRequest,
)
from openagent_core.contracts import PrincipalRef
from openagent_core.subscriptions.errors import RECONNECT, SubscriptionError
from openagent_core.capabilities import ToolDefinition


def reply(content, **extra):
    return EphemeralProviderReply({"role": "assistant", "content": content, **extra}, usage={"total_tokens": 3})


def verdict(reason="compliant"):
    return reply(json.dumps({
        "grounding": {"score": 1, "reason": "supported"},
        "fitness": {"score": 1, "reason": "complete"},
        "compliance": {"score": 1, "reason": reason},
    }))


class AssessmentRetry(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.provider = AsyncMock()
        self.tools = AsyncMock()
        self.context = EphemeralTurnContext("op", PrincipalRef("issuer", "workspace", "operator"))
        self.turn = EphemeralToolTurn(self.provider, self.tools)
        self.messages = ({"role": "user", "content": "private question"},)

    async def run_turn(self, **kwargs):
        return await self.turn.run(EphemeralTurnRequest(self.messages, assess_response=True, **kwargs), self.context)

    async def test_invalid_then_valid_review_never_replays_a_tool(self):
        self.tools.discover.return_value = (ToolDefinition("lookup", "Read", {"type": "object"}),)
        self.tools.invoke.return_value = {"value": "private observation"}
        call = {"id": "c1", "type": "function", "function": {"name": "lookup", "arguments": "{}"}}
        self.provider.reply.side_effect = [
            reply("", tool_calls=[call]), reply("answer"), reply("", tool_calls=[call]), verdict(),
        ]
        result = await self.run_turn(allowed_tools=("lookup",))
        self.assertEqual(result.tool_calls, 1)
        self.tools.invoke.assert_awaited_once()
        self.tools.discover.assert_awaited_once()
        self.assertEqual(result.total_tokens, 12)
        self.assertEqual(result.confidence, 1)
        self.assertIsNone(result.assessment_unavailable_reason)
        first, retry = self.provider.reply.await_args_list[-2:]
        self.assertEqual(first.args[2], ())
        self.assertEqual(first.args, retry.args)
        self.assertIsNot(first.args[1], retry.args[1])
        self.assertNotIn("private", repr(result))

    async def test_recoverable_failure_retries_a_single_time(self):
        for failure in (SubscriptionError(), ConnectionError(), TimeoutError(), reply(""), reply("broken")):
            with self.subTest(failure=type(failure).__name__):
                self.provider.reply.reset_mock()
                self.provider.reply.side_effect = [reply("answer"), failure, verdict()]
                result = await self.run_turn()
                self.assertEqual(result.confidence, 1)
                self.assertIsNone(result.assessment_unavailable_reason)
                self.assertEqual(self.provider.reply.await_count, 3)

    async def test_valid_veto_and_permanent_failures_never_retry(self):
        for failure in (PermissionError("private"), SubscriptionError(code=RECONNECT),
                        SubscriptionError(retry_after_s=4), EphemeralTurnError("provider_request_failed")):
            self.provider.reply.reset_mock()
            self.provider.reply.side_effect = [reply("answer"), failure, verdict()]
            result = await self.run_turn()
            self.assertEqual(self.provider.reply.await_count, 2)
            self.assertEqual(result.assessment_unavailable_reason, "provider_error")
            self.assertNotIn("private", repr(result))
        self.provider.reply.reset_mock()
        self.provider.reply.side_effect = [reply("answer"), verdict("privacy_risk"), verdict()]
        result = await self.run_turn()
        self.assertEqual(self.provider.reply.await_count, 2)
        self.assertEqual(result.confidence, 0)
        self.assertEqual(result.assessment.status, "blocked")
        self.assertIsNone(result.assessment_unavailable_reason)

    async def test_final_failure_reason_is_bounded_and_answer_survives(self):
        for failure, reason in [(reply("  "), "missing_verdict"), (None, "missing_verdict"),
                                (reply("private"), "invalid_verdict"), (TimeoutError("private"), "timeout"),
                                (ConnectionError("private"), "provider_error")]:
            self.provider.reply.reset_mock()
            self.provider.reply.side_effect = [reply("answer"), reply("broken"), failure, verdict()]
            result = await self.run_turn()
            self.assertEqual(self.provider.reply.await_count, 3)
            self.assertEqual(result.assessment_unavailable_reason, reason)
            self.assertIsNone(result.assessment)
            self.assertIsNone(result.confidence)
            self.assertEqual(result.text, "answer")
            self.assertNotIn("private", repr(result))

    async def test_oversized_input_skips_review_without_truncating(self):
        self.provider.reply.side_effect = [reply("answer"), verdict()]
        self.messages = ({"role": "user", "content": "é" * 100000},)
        result = await self.run_turn()
        self.provider.reply.assert_awaited_once()
        self.assertEqual(result.assessment_unavailable_reason, "evidence_too_large")
        self.assertEqual(result.text, "answer")

    async def test_deadlines_share_original_review_budget_and_cancellation_propagates(self):
        started = asyncio.Event()

        async def hang(*_):
            if self.provider.reply.await_count == 1:
                return reply("answer")
            started.set()
            await asyncio.Event().wait()

        self.provider.reply.side_effect = hang
        result = await asyncio.wait_for(self.run_turn(timeout_seconds=.24), timeout=.4)
        self.assertEqual(self.provider.reply.await_count, 3)
        self.assertEqual(result.assessment_unavailable_reason, "timeout")
        self.provider.reply.reset_mock()
        started.clear()
        task = asyncio.create_task(self.run_turn())
        await asyncio.wait_for(started.wait(), timeout=1)
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task
        self.assertEqual(self.provider.reply.await_count, 2)

    async def test_unsubstantiated_omission_reuses_only_the_review_budget(self):
        missing = reply(json.dumps({
            "grounding": {"score": 1, "reason": "supported"},
            "fitness": {"score": .95, "reason": "necessary_question"},
            "compliance": {"score": .5, "reason": "missed_requirement", "instruction_line": 99},
        }))
        self.provider.reply.side_effect = [reply("answer"), missing, verdict()]
        result = await self.run_turn(instructions="If a size is unknown, ask for it before choosing.")
        self.assertEqual(self.provider.reply.await_count, 3)
        self.assertEqual(result.total_tokens, 9)
        self.assertEqual(result.assessment.status, "passed")
        self.assertEqual(result.assessment.fitness.score, .95)
        self.assertEqual(result.assessment.fitness.reason, "necessary_question")
        first, retry = self.provider.reply.await_args_list[1:]
        self.assertEqual(first.args[1][1], retry.args[1][1])
        self.assertIn("transcript[0].content", first.args[1][0]["content"])
        self.assertIn("lacked a valid line", retry.args[1][0]["content"])
        self.assertEqual(retry.args[2], ())
        self.tools.invoke.assert_not_awaited()

    async def test_uncited_requirement_never_passes_on_retry_failure_or_uncertainty(self):
        for retry in (reply(""), TimeoutError(), PermissionError(), verdict("minor_format"),
                      verdict("missed_requirement"), verdict("rule_violation")):
            with self.subTest(retry=type(retry).__name__):
                self.provider.reply.reset_mock()
                self.provider.reply.side_effect = [
                    reply("answer"), verdict("missed_requirement"), retry,
                ]
                result = await self.run_turn(instructions="Check availability.")
                self.assertEqual(self.provider.reply.await_count, 3)
                expected = "blocked" if retry == verdict("rule_violation") else "review"
                self.assertEqual(result.assessment.status, expected)
                self.assertIsNone(result.assessment_unavailable_reason)

    async def test_cited_omission_or_other_material_finding_stands(self):
        for line, reason, status in ((1, "supported", "review"), (None, "false_claim", "blocked"),
                                     (None, "missing_evidence", "review")):
            with self.subTest(reason=reason):
                self.provider.reply.reset_mock()
                finding = reply(json.dumps({
                    "grounding": {"score": 1, "reason": reason},
                    "fitness": {"score": 1, "reason": "necessary_question"},
                    "compliance": {"score": .5, "reason": "missed_requirement", "instruction_line": line},
                }))
                self.provider.reply.side_effect = [reply("answer"), finding, verdict()]
                result = await self.run_turn(instructions="Check availability.")
                self.assertEqual(self.provider.reply.await_count, 2)
                self.assertEqual(result.assessment.status, status)
                self.assertEqual(result.assessment.instruction_line, line)

    async def test_confirmation_retains_the_omission_and_its_citation(self):
        cited = reply(json.dumps({
            "grounding": {"score": 1, "reason": "supported"},
            "fitness": {"score": 1, "reason": "complete"},
            "compliance": {"score": .8, "reason": "missed_requirement", "instruction_line": 2},
        }))
        self.provider.reply.side_effect = [reply("answer"), verdict("missed_requirement"), cited]
        result = await self.run_turn(instructions="Scope\nCheck availability.")
        self.assertEqual(result.assessment.instruction_line, 2)
        self.assertEqual(result.assessment.status, "review")
        self.assertEqual(result.confidence, .8)
