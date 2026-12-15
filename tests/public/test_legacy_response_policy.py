"""An explicit UI denial also covers previously verified dashboard revisions."""
from dataclasses import replace
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock

from openagent_core.administration import ManagementContext
from openagent_core.capabilities import CapabilityCatalog, CapabilityUnavailable, ToolDefinition
from openagent_core.contracts import ExecutionContext, PrincipalRef
from openagent_core.core.execution_origin import (
    TrustedIngressIdentity, TrustedTurnContext, ingress_identity_scope,
)
from openagent_core.engine import AgentExecutor
from openagent_core.responses import ResponsePolicy, for_reader, response_instructions
from openagent_core.runtime import Runtime, RuntimeServices, RuntimeSettings, execution_scope
from openagent_core.stream.events import OutTextFinal
from openagent_core.stream.final_answer import project_final_answer, reauthorize_answer
from openagent_core.stream.session import StreamSession, StreamTurnRunner

VIEW = {"kind": "ui_view", "view_id": "board", "revision": 2}
TEXT = {"kind": "text", "text": "Summary"}
RAW = "Summary[OPENAGENT_UI:board@2]"
DENY = "response.disable.ui"


class LegacyResponsePolicy(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        user = PrincipalRef("test", "tenant", "reader")
        self.context = ExecutionContext(user, user, user, "session", "agent", (user,))
        self.turn = TrustedTurnContext(None, client_capabilities=(("inline_ui", True),))
        self.restricted = replace(self.context, scopes=(DENY,))
        self.validator = AsyncMock(return_value=VIEW)
        self.events = []

        async def append(run, kind, payload):
            self.events.append(payload)

        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.runtime = Runtime(RuntimeSettings("agent", Path(directory.name)), RuntimeServices(
            executor=None, authorizer=SimpleNamespace(authorize=AsyncMock(return_value=True)),
            store=SimpleNamespace(append_event=append)))

    def test_only_explicitly_supported_revisions_are_projected(self):
        legacy = ResponsePolicy.for_turn(self.context, self.turn)
        self.assertFalse(response_instructions(legacy))
        self.assertTrue(legacy.permits("ui_view"))
        for policy in (
            ResponsePolicy(frozenset({"ui"})),
            ResponsePolicy.for_turn(self.restricted, self.turn),
            ResponsePolicy.for_turn(turn=TrustedTurnContext(None, client_capabilities=(("response_ui", 1),))),
            ResponsePolicy.for_turn(turn=TrustedTurnContext(None)),
        ):
            with self.subTest(policy=policy):
                self.assertFalse(policy.permits("ui_view"))
                self.assertEqual(list(for_reader([TEXT, VIEW], policy)), [TEXT])
                answer = project_final_answer({"text": RAW}, verified_views=[VIEW], policy=policy)
                self.assertEqual(answer["parts"], [TEXT])
                replay = reauthorize_answer({**answer, "parts": [TEXT, VIEW]}, [],
                                            unavailable=False, policy=policy, verified_views=[VIEW])
                self.assertEqual(replay["parts"], [TEXT])

    def test_history_preserves_previously_verified_revisions_until_disabled(self):
        reader = ManagementContext(self.context.authority, "agent")
        parts = [TEXT, VIEW]
        self.assertEqual(list(for_reader(parts, ResponsePolicy.for_turn(reader))), parts)
        limited = replace(reader, scopes=("response.ui", DENY))
        self.assertEqual(list(for_reader(parts, ResponsePolicy.for_turn(limited))), [TEXT])
        self.assertFalse(ResponsePolicy.for_turn(self.context).permits("ui_view"))

    async def test_legacy_tool_discovery_and_reused_handles(self):
        class Source:
            async def discover(self, context):
                return (ToolDefinition("ui_snapshot_to_chat", "Snapshot", {}),
                        ToolDefinition("present", "Preview", {}, metadata={"response_kind": "ui_view"}))

            async def call_tool(self, *args, **kwargs):
                raise AssertionError("A restricted tool ran")

        host = self.runtime.services.authorizer
        catalog = CapabilityCatalog(host)
        catalog.register("views", Source(), host, target_label="Views")
        with ingress_identity_scope(TrustedIngressIdentity("d", "c", turn_context=self.turn)):
            handles = await catalog.discover(self.context)
            self.assertEqual(len(handles), 2)
            self.assertFalse(await catalog.discover(self.restricted))
            for handle in handles:
                with self.assertRaises(CapabilityUnavailable):
                    await catalog.call_tool(handle.tool_ref, {}, self.restricted)

    async def test_engine_applies_scope_before_validating_or_journaling(self):
        class Agent:
            extensions = SimpleNamespace(content_validator=self.validator)

            async def run_stream(inner, *args, **kwargs):
                yield {"kind": "done", "text": RAW, "final_answer": {"text": RAW}}

        request = SimpleNamespace(run_id="r", session_id="session", model_ref=None,
                                  input="test", attachments=())
        with ingress_identity_scope(TrustedIngressIdentity("d", "c", turn_context=self.turn)):
            for context, parts in ((self.restricted, [TEXT]), (self.context, [TEXT, VIEW])):
                await AgentExecutor(Agent()).execute(request, context, self.runtime)
                self.assertEqual(self.events[-1]["parts"], parts)
                self.assertEqual(self.events[-1]["final_answer"]["parts"], parts)
        self.validator.assert_awaited_once()

    async def test_live_session_raw_and_canonical_paths(self):
        disabled = replace(self.turn, client_capabilities=(
            ("inline_ui", True), ("response_ui", 1), (DENY, True)))
        for canonical in (False, True):
            for context, turn, parts in ((self.context, self.turn, [TEXT, VIEW]),
                                         (self.restricted, self.turn, [TEXT]),
                                         (self.context, disabled, [TEXT])):
                with self.subTest(canonical=canonical, scopes=context.scopes, turn=turn):
                    await self.check_stream(context, turn, canonical, parts)
        self.assertEqual(self.validator.await_count, 2)

    async def check_stream(self, context, turn, canonical, parts):
        class Agent:
            name = "fixture"
            extensions = SimpleNamespace(content_validator=self.validator)

            async def run_stream(inner, **kwargs):
                with execution_scope(self.runtime, context, "r"):
                    if canonical:
                        answer = {"text": "Summary", "parts": [TEXT, VIEW], "attachments": []}
                        yield {"kind": "done", "content_format": "openagent.canonical-content/v1",
                               **answer, "final_answer": answer}
                    else:
                        yield {"kind": "done", "text": RAW, "final_answer": {"text": RAW}}

        agent = Agent()
        session = StreamSession(agent, client_id="d", session_id="session")
        self.addAsyncCleanup(session.close)
        await StreamTurnRunner(agent, session).run(
            "test", client_id="d", session_id="session", turn_context=turn,
            ingress_identity=TrustedIngressIdentity("d", "c", turn_context=turn))
        events = [session.outbound.get_nowait() for _ in range(session.outbound.qsize())]
        final, = [event for event in events if isinstance(event, OutTextFinal)]
        self.assertEqual(final.text, TEXT["text"])
        self.assertEqual(list(final.parts), parts)
        self.assertEqual(final.final_answer["parts"], parts)
