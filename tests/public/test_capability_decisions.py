import asyncio
from dataclasses import asdict, replace
from datetime import datetime, timedelta, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest import IsolatedAsyncioTestCase, TestCase

from openagent_core import (
    CapabilityCatalog,
    CapabilityDecision,
    CapabilityDecisionHost,
    CapabilityDecisionOption,
    CapabilityDecisionPrompt,
    CapabilityDecisionResponse,
    CapabilityDecisionUnavailable,
    ExecutionContext,
    FunctionSource,
    PrincipalRef,
    RunRequest,
    Runtime,
    RuntimeServices,
    RuntimeSettings,
    ToolDefinition,
    request_capability_decision,
    request_tool_capability_decision,
)
from openagent_storage_sqlite import SqliteRuntimeStore


def prompt():
    return CapabilityDecisionPrompt(
        "Private fixture details\nReview the proposed operation.",
        "Which option do you choose?",
        (CapabilityDecisionOption("Allow this operation", True), CapabilityDecisionOption("Skip", False)),
        datetime.now(timezone.utc) + timedelta(seconds=15),
    )


def tool_prompt():
    typed = prompt()
    return SimpleNamespace(
        message=typed.message, question=typed.question, expires_at=typed.expires_at,
        options=tuple(SimpleNamespace(label=option.label, allows=option.allows) for option in typed.options),
    )


class FixtureHost:
    def __init__(self):
        self.pending = asyncio.Queue()
        self.withdrawn = asyncio.Event()

    async def wait_for_decision(self, request):
        response = asyncio.get_running_loop().create_future()
        self.pending.put_nowait((request, response))
        try:
            return await response
        finally:
            self.withdrawn.set()


class PromptContract(TestCase):
    def test_rejects_links_control_text_ambiguous_options_and_invalid_decisions(self):
        fields = {"message": "Follow https://provider.invalid/secret", "question": "a\x00b",
                  "options": (CapabilityDecisionOption("Same", True), CapabilityDecisionOption("Same", False)),
                  "expires_at": datetime.now()}
        for key, value in fields.items():
            with self.subTest(key=key), self.assertRaises(ValueError):
                replace(prompt(), **{key: value})
        with self.assertRaises(ValueError):
            CapabilityDecisionOption("[Open](javascript:confirm(1))", True)
        for action, option in (("accept", None), ("accept", True), ("cancel", 0), ("unknown", None)):
            with self.subTest(action=action, option=option), self.assertRaises(ValueError):
                CapabilityDecision(action, option)


class DurableRuntimeDecisions(IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.workspace = TemporaryDirectory()
        self.addCleanup(self.workspace.cleanup)
        path = Path(self.workspace.name)
        self.store = SqliteRuntimeStore(path / "state.sqlite3")
        self.alice = PrincipalRef("host", "tenant", "alice")
        self.context = ExecutionContext(self.alice, self.alice, self.alice, "session", "agent", (self.alice,))
        self.denied = set()
        self.checks = []
        policy = SimpleNamespace(authorize=self.authorize)
        self.catalog = CapabilityCatalog(policy, allow_dynamic=True)
        self.host = FixtureHost()
        self.invocations = []
        self.continuations = []
        self.services = RuntimeServices(self.store, SimpleNamespace(execute=self.execute), policy, self.catalog)
        self.services.registry.bind(CapabilityDecisionHost, self.host)
        self.runtime = Runtime(RuntimeSettings("agent", path), self.services)
        self.addAsyncCleanup(self.runtime.close)

    async def authorize(self, context, action, resource, *, audience=()):
        self.checks.append((action, resource, audience))
        return action not in self.denied

    async def execute(self, request, context, runtime):
        reference, = await runtime.capabilities.discover(context)
        return await runtime.capabilities.call_tool(reference.tool_ref, {}, context, call_id="same-call")

    async def invoke(self, arguments, context):
        self.invocations.append(context)
        decision = await request_capability_decision(prompt())
        self.continuations.append(decision)
        return {"continued": decision.action == "accept"}

    async def start(self, *, executor=None, managed=True, deadline_seconds=None, name="run"):
        source = FunctionSource((ToolDefinition("operation", "Fixture operation", {}),),
                                {"operation": executor or self.invoke})
        register = self.catalog.register if managed else self.catalog.register_user_source
        register("fixture", source, source, target_label="Fixture")
        await self.runtime.start()
        await self.runtime.submit(RunRequest(name, "session", name, "input", deadline_seconds), self.context)

    async def pending(self):
        return await asyncio.wait_for(self.host.pending.get(), 3)

    async def terminal(self, name="run"):
        return await asyncio.wait_for(self.runtime.wait(name, self.context), 3)

    async def test_structural_tool_prompt_uses_the_admitted_recipient_and_shared_attempt(self):
        display = tool_prompt()
        other_context = replace(self.context, initiator=replace(self.alice, subject_id="other"))

        async def invoke(arguments, context):
            decision = await request_tool_capability_decision(other_context, display)
            with self.assertRaises(CapabilityDecisionUnavailable):
                await request_capability_decision(prompt())
            return {"continued": decision.action == "accept"}

        await self.start(executor=invoke)
        request, responder = await self.pending()
        self.assertEqual((request.recipient, request.run_id, request.call_id), (self.alice, "run", "same-call"))
        self.assertIs(type(request.prompt), CapabilityDecisionPrompt)
        self.assertEqual(request.prompt.message, display.message)
        self.assertEqual(request.prompt.expires_at, display.expires_at)
        self.assertEqual(request.prompt.options, (
            CapabilityDecisionOption("Allow this operation", True), CapabilityDecisionOption("Skip", False),
        ))
        responder.set_result(CapabilityDecisionResponse(request.request_id, self.alice, CapabilityDecision("accept", 0)))
        self.assertEqual((await self.terminal()).output, {"continued": True})
        self.assertTrue(self.host.pending.empty())
        transcript = str(await self.runtime.events("run", 0, self.context))
        self.assertNotIn(display.message, transcript)
        self.assertNotIn(request.request_id, transcript)

    async def test_structural_prompt_outside_invocation_is_rejected_before_reading_display(self):
        accesses = []

        class UnexpectedPrompt:
            @property
            def options(self):
                accesses.append("read")
                return ()

        with self.assertRaises(CapabilityDecisionUnavailable):
            await request_tool_capability_decision(self.context, UnexpectedPrompt())
        self.assertFalse(accesses)
        self.assertTrue(self.host.pending.empty())

    async def test_malformed_structural_prompt_consumes_attempt_without_exposing_details(self):
        class MalformedPrompt:
            @property
            def options(self):
                raise RuntimeError("private fixture failure")

        async def invoke(arguments, context):
            with self.assertRaisesRegex(CapabilityDecisionUnavailable, "^The capability decision is unavailable$"):
                await request_tool_capability_decision(context, MalformedPrompt())
            with self.assertRaises(CapabilityDecisionUnavailable):
                await request_tool_capability_decision(context, tool_prompt())
            return {"continued": False}

        await self.start(executor=invoke)
        self.assertEqual((await self.terminal()).output, {"continued": False})
        self.assertTrue(self.host.pending.empty())

    async def test_structural_prompt_withdraws_when_invocation_is_cancelled(self):
        async def invoke(arguments, context):
            decision = await request_tool_capability_decision(context, tool_prompt())
            self.continuations.append(decision)

        await self.start(executor=invoke)
        _, responder = await self.pending()
        await self.runtime.cancel("run", self.context)
        self.assertEqual((await self.terminal()).status, "cancelled")
        self.assertTrue(self.host.withdrawn.is_set())
        self.assertTrue(responder.cancelled())
        self.assertFalse(self.continuations)

    async def test_admitted_invocation_waits_then_resumes_in_place_without_publishing_prompt(self):
        await self.start()
        request, responder = await self.pending()
        self.assertEqual((request.recipient, request.run_id, request.call_id, request.session_id,
                          request.source_id, request.tool_name),
                         (self.alice, "run", "same-call", "session", "fixture", "operation"))
        self.assertEqual(set(asdict(request.prompt)), {"message", "question", "options", "expires_at"})
        self.assertEqual((await self.runtime.get_run("run", self.context)).status, "running")
        row = self.store.connection.execute("SELECT status FROM tool_invocations").fetchone()
        self.assertEqual(row[0], "running")
        self.assertFalse(self.continuations)

        responder.set_result(CapabilityDecisionResponse(request.request_id, self.alice, CapabilityDecision("accept", 0)))
        record = await self.terminal()
        self.assertEqual((record.status, record.output), ("success", {"continued": True}))
        self.assertEqual(self.invocations, [self.context])
        self.assertEqual(self.continuations, [CapabilityDecision("accept", 0)])
        checks = [(resource.resource_id, audience) for action, resource, audience in self.checks if action == "tool.decide"]
        self.assertEqual(checks, [("fixture/operation", (self.alice,))] * 2)
        transcript = str(await self.runtime.events("run", 0, self.context))
        self.assertNotIn(request.prompt.message, transcript)
        self.assertNotIn(request.request_id, transcript)
        self.assertNotIn(request.prompt.options[0].label, transcript)

    async def test_decline_is_explicit_and_a_second_prompt_fails_closed(self):
        async def invoke(arguments, context):
            result = await request_capability_decision(prompt())
            with self.assertRaises(CapabilityDecisionUnavailable):
                await request_capability_decision(prompt())
            return {"choice": result.action}

        await self.start(executor=invoke)
        request, responder = await self.pending()
        responder.set_result(CapabilityDecisionResponse(request.request_id, self.alice, CapabilityDecision("decline")))
        self.assertEqual((await self.terminal()).output, {"choice": "decline"})
        self.assertTrue(self.host.pending.empty())

    async def test_alternate_principal_cannot_answer(self):
        await self.start()
        request, responder = await self.pending()
        other = replace(self.alice, subject_id="bob")
        responder.set_result(CapabilityDecisionResponse(request.request_id, other, CapabilityDecision("accept", 0)))
        self.assertEqual((await self.terminal()).status, "failed")
        self.assertFalse(self.continuations)

    async def test_other_request_id_cannot_be_reused(self):
        await self.start()
        _, responder = await self.pending()
        responder.set_result(CapabilityDecisionResponse("other-prompt", self.alice, CapabilityDecision("accept", 0)))
        self.assertEqual((await self.terminal()).status, "failed")
        self.assertFalse(self.continuations)

    async def test_non_allowing_option_cannot_be_accepted(self):
        await self.start()
        request, responder = await self.pending()
        responder.set_result(CapabilityDecisionResponse(request.request_id, self.alice, CapabilityDecision("accept", 1)))
        self.assertEqual((await self.terminal()).status, "failed")
        self.assertFalse(self.continuations)

    async def test_capability_revoked_during_wait_blocks_continuation(self):
        await self.start()
        request, responder = await self.pending()
        self.catalog.revoke("fixture")
        responder.set_result(CapabilityDecisionResponse(request.request_id, self.alice, CapabilityDecision("accept", 0)))
        self.assertEqual((await self.terminal()).status, "failed")
        self.assertFalse(self.continuations)

    async def test_policy_revoked_during_wait_blocks_continuation(self):
        await self.start()
        request, responder = await self.pending()
        self.denied.add("tool.decide")
        responder.set_result(CapabilityDecisionResponse(request.request_id, self.alice, CapabilityDecision("accept", 0)))
        self.assertEqual((await self.terminal()).status, "failed")
        self.assertFalse(self.continuations)

    async def test_worker_lease_loss_during_wait_blocks_continuation(self):
        ready = True

        async def lease_ready():
            return ready

        self.store.worker_lease_ready = lease_ready
        await self.start()
        request, responder = await self.pending()
        ready = False
        responder.set_result(CapabilityDecisionResponse(request.request_id, self.alice, CapabilityDecision("accept", 0)))
        self.assertEqual((await self.terminal()).status, "failed")
        self.assertFalse(self.continuations)

    async def test_host_replaced_during_wait_cannot_return_decision(self):
        await self.start()
        request, responder = await self.pending()
        self.services.registry.bind(CapabilityDecisionHost, FixtureHost(), replace=True)
        responder.set_result(CapabilityDecisionResponse(request.request_id, self.alice, CapabilityDecision("accept", 0)))
        self.assertEqual((await self.terminal()).status, "failed")
        self.assertFalse(self.continuations)

    async def test_run_cancellation_withdraws_prompt(self):
        await self.start()
        _, responder = await self.pending()
        await self.runtime.cancel("run", self.context)
        self.assertEqual((await self.terminal()).status, "cancelled")
        self.assertTrue(self.host.withdrawn.is_set())
        self.assertTrue(responder.cancelled())
        self.assertFalse(self.continuations)

    async def test_runtime_shutdown_interrupts_unanswered_invocation(self):
        await self.start()
        _, responder = await self.pending()
        await self.runtime.close()
        self.assertTrue(responder.cancelled())
        self.assertTrue(self.host.withdrawn.is_set())

        reopened = SqliteRuntimeStore(self.store.path)
        await reopened.start()
        self.addAsyncCleanup(reopened.close)
        self.assertEqual((await reopened.get("run")).status, "interrupted")
        row = reopened.connection.execute("SELECT status_raw FROM tool_invocations").fetchone()
        self.assertEqual(row[0], "effects_unknown")
        self.assertEqual(self.invocations, [self.context])
        self.assertFalse(self.continuations)

    async def test_expired_prompt_never_reaches_host(self):
        expired = replace(prompt(), expires_at=datetime.now(timezone.utc) - timedelta(seconds=1))

        async def invoke(arguments, context):
            return await request_capability_decision(expired)

        await self.start(executor=invoke)
        self.assertEqual((await self.terminal()).status, "failed")
        self.assertTrue(self.host.pending.empty())

    async def test_live_prompt_expires_and_the_host_withdraws_it(self):
        async def invoke(arguments, context):
            deadline = datetime.now(timezone.utc) + timedelta(seconds=1)
            return await request_capability_decision(replace(prompt(), expires_at=deadline))

        await self.start(executor=invoke)
        _, responder = await self.pending()
        self.assertEqual((await self.terminal()).status, "failed")
        self.assertTrue(self.host.withdrawn.is_set())
        self.assertTrue(responder.cancelled())

    async def test_user_source_cannot_open_host_prompt(self):
        await self.start(managed=False)
        self.assertEqual((await self.terminal()).status, "failed")
        self.assertTrue(self.host.pending.empty())

    async def test_detached_task_cannot_inherit_admitted_invocation(self):
        async def invoke(arguments, context):
            return await asyncio.create_task(request_capability_decision(prompt()))

        await self.start(executor=invoke)
        self.assertEqual((await self.terminal()).status, "failed")
        self.assertTrue(self.host.pending.empty())

    async def test_missing_host_has_no_default_decision(self):
        self.services.registry.unbind(CapabilityDecisionHost)
        await self.start()
        self.assertEqual((await self.terminal()).status, "failed")
        self.assertEqual(self.invocations, [self.context])
        self.assertFalse(self.continuations)
