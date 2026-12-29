"""Public collaboration contract. No service, model, session or durable store is needed."""
import asyncio
import json
import unittest
from unittest.mock import AsyncMock, patch

from openagent_core.capabilities import ToolDefinition
from openagent_core.contracts import PrincipalRef
from openagent_core.ephemeral import (
    CollaborationPeer, EphemeralCollaboration, EphemeralProviderReply, EphemeralToolTurn,
    EphemeralTurnContext, EphemeralTurnError, EphemeralTurnRequest,
)


def call(action="consult", target="peer-1", *, reason="Verify the facts", ident="a"):
    return {"type": "function", "id": ident, "function": {"name": "collaborate",
            "arguments": json.dumps({"target": target, "action": action, "reason": reason})}}


def batch(*calls):
    return EphemeralProviderReply({"role": "assistant", "content": "private", "tool_calls": list(calls)},
                                  usage={"total_tokens": 10})


def request(**kwargs):
    return EphemeralTurnRequest(({"role": "user", "content": "question"},), **kwargs)


def context(tenant="one"):
    return EphemeralTurnContext("op", PrincipalRef("issuer", tenant, "caller"))


class EphemeralCollaborationTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.provider = AsyncMock()
        self.tools = AsyncMock()
        self.consult = AsyncMock(return_value={"fact": "verified"})
        self.handoff = AsyncMock(return_value=True)
        self.peers = (CollaborationPeer("peer-1", "First", "Checks facts"),
                      CollaborationPeer("peer-2", "Second", "Takes ownership", can_consult=False, can_handoff=True))
        self.config = EphemeralCollaboration(peers=self.peers, consult=self.consult,
                                              handoff=self.handoff, max_consults=1)
        self.turn = EphemeralToolTurn(self.provider, self.tools, collaboration=self.config)
        self.answer = {"role": "assistant", "content": "done"}

    async def test_internal_consult_and_public_answer_are_separate(self):
        self.provider.reply.side_effect = [batch(call()), self.answer]
        with patch("sqlite3.connect", side_effect=AssertionError("unexpected persistence")):
            result = await self.turn.run(request(), context())
        self.assertEqual(result.text, "done")
        self.assertIsNone(result.handoff_target)
        self.assertEqual(result.tool_calls, 1)
        self.consult.assert_awaited_once_with(context(), "peer-1", "Verify the facts", context().call_key(1))
        first, second = self.provider.reply.await_args_list
        self.assertEqual([tool.name for tool in first.args[2]], ["collaborate"])
        self.assertIn("Checks facts", first.args[2][0].description)
        self.assertEqual(second.args[2][0].input_schema["properties"]["target"]["enum"], ["peer-2"])
        self.assertIn("verified", second.args[1][-1]["content"])
        self.tools.invoke.assert_not_awaited()
        self.handoff.assert_not_awaited()

    async def test_handoff_discards_text_stops_turn_and_preserves_usage(self):
        self.provider.reply.side_effect = [batch(call()), batch(call("handoff", "peer-2", ident="b"))]
        result = await self.turn.run(request(assess_response=True), context())
        self.assertEqual(result.handoff_target, "peer-2")
        self.assertEqual(result.text, "")
        self.assertEqual(result.total_tokens, 20)
        self.assertEqual(result.tool_calls, 2)
        self.assertIsNone(result.assessment)
        self.assertEqual(self.provider.reply.await_count, 2)
        self.handoff.assert_awaited_once_with(context(), "peer-2", "Verify the facts", context().call_key(2))

    async def test_refused_handoff_does_not_transfer_or_offer_another_attempt(self):
        self.provider.reply.side_effect = [batch(call("handoff", "peer-2")), self.answer]
        self.handoff.return_value = False
        result = await self.turn.run(request(), context())
        self.assertEqual(result.text, "done")
        self.assertIsNone(result.handoff_target)
        next_step = self.provider.reply.await_args_list[1]
        self.assertIn("declined", next_step.args[1][-1]["content"])
        self.assertEqual(next_step.args[2][0].input_schema["properties"]["action"]["enum"], ["consult"])

    async def test_malformed_or_overbudget_batches_have_no_partial_effects(self):
        ordinary = {"type": "function", "id": "ord", "function": {"name": "ordinary", "arguments": "{}"}}
        self.tools.discover.return_value = (ToolDefinition("ordinary", "Ordinary action", {"type": "object"}),)
        for calls in ((call(target="absent"),), (call("handoff"),), (call(target="peer-2"),),
                      (call(), call(ident="b")), (call(reason=" "),), (call(reason="a"*1201),),
                      (ordinary, call("handoff", "peer-2")), (call("handoff", "peer-2"), ordinary)):
            with self.subTest(calls=calls):
                self.provider.reply.return_value = batch(*calls)
                with self.assertRaises(EphemeralTurnError):
                    await self.turn.run(request(allowed_tools=("ordinary",)), context())
        self.handoff.assert_not_awaited()
        self.consult.assert_not_awaited()
        self.tools.invoke.assert_not_awaited()

    async def test_receiver_exception_and_uncertain_transfer_fail_closed(self):
        for callback, proposal in ((self.consult, call()), (self.handoff, call("handoff", "peer-2"))):
            self.provider.reply.return_value = batch(proposal)
            callback.side_effect = [PermissionError("private"), {"accepted": True} if callback is self.handoff else None]
            for _ in range(2):
                with self.assertRaisesRegex(EphemeralTurnError, "^tool_outcome_unavailable$") as caught:
                    await self.turn.run(request(), context())
                self.assertEqual(caught.exception.call_key, context().call_key(1))

    async def test_children_cannot_reenter_collaboration(self):
        async def nested(*args):
            with self.assertRaisesRegex(EphemeralTurnError, "nested_collaboration"):
                await self.turn.run(request(), context())
            provider = AsyncMock()
            provider.reply.return_value = self.answer
            child = await EphemeralToolTurn(provider, self.tools).run(request(), context())
            return {"fact": child.text}

        self.consult.side_effect = nested
        self.provider.reply.side_effect = [batch(call()), self.answer]
        self.assertEqual((await self.turn.run(request(), context())).text, "done")
        self.assertEqual(self.consult.await_count, 1)

    async def test_parallel_turns_do_not_share_quotas_or_identity(self):
        async def reply(ctx, messages, tools):
            await asyncio.sleep(0)
            return batch(call()) if messages[-1]["role"] == "user" else self.answer

        self.provider.reply.side_effect = reply
        await asyncio.gather(*(self.turn.run(request(), context(tenant)) for tenant in ("one", "two")))
        self.assertEqual({a.args[3] for a in self.consult.await_args_list},
                         {context(tenant).call_key(1) for tenant in ("one", "two")})

    async def test_collision_and_zero_tool_budget(self):
        self.tools.discover.return_value = (ToolDefinition("collaborate", "shadow", {}),)
        with self.assertRaisesRegex(EphemeralTurnError, "ambiguous_tool"):
            await self.turn.run(request(allowed_tools=("collaborate",)), context())
        self.provider.reply.return_value = self.answer
        await self.turn.run(request(max_tool_calls=0), context())
        self.assertEqual(self.provider.reply.await_args.args[2], ())

    def test_bad_configuration_rejected_before_provider_access(self):
        for options in ({"peers": self.peers}, {"peers": (self.peers[0],) * 2, "consult": self.consult},
                        {"peers": (self.peers[0],), "consult": self.consult, "max_consults": True}):
            with self.assertRaises(ValueError):
                EphemeralCollaboration(**options)

    async def test_timeout_and_cancellation_preserve_call_scope(self):
        started = asyncio.Event()
        async def hold(*args):
            started.set()
            await asyncio.Event().wait()

        self.provider.reply.return_value = batch(call())
        self.consult.side_effect = hold
        with self.assertRaisesRegex(EphemeralTurnError, "tool_outcome_unavailable") as caught:
            await self.turn.run(request(timeout_seconds=.2), context())
        self.assertEqual(caught.exception.call_key, context().call_key(1))
        started.clear()
        task = asyncio.create_task(self.turn.run(request(), context()))
        await asyncio.wait_for(started.wait(), timeout=1)
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task
        self.provider.reply.return_value = self.answer
        self.assertEqual((await self.turn.run(request(), context())).text, "done")

    async def test_oversized_evidence_and_untrusted_transfer_signal(self):
        self.provider.reply.side_effect = [batch(call()), self.answer]
        self.consult.return_value = {"handoff": True, "target": "peer-2"}
        result = await self.turn.run(request(), context())
        self.assertIsNone(result.handoff_target)
        self.handoff.assert_not_awaited()
        self.consult.return_value = {"secret": "a" * 32769}
        self.provider.reply.side_effect = [batch(call())]
        with self.assertRaisesRegex(EphemeralTurnError, "tool_outcome_unavailable") as caught:
            await self.turn.run(request(), context())
        self.assertEqual(caught.exception.call_key, context().call_key(1))
