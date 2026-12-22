import asyncio
from contextlib import asynccontextmanager
from dataclasses import replace
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest import IsolatedAsyncioTestCase

from aiohttp import ClientSession, web
from openagent_core import (
    CapabilityCatalog, CapabilityDecisionHandoff, CapabilityDecisionHost, CapabilityDecisionOption,
    CapabilityDecisionPrompt, ExecutionContext, FunctionSource, PrincipalRef, Runtime, RuntimeServices,
    RuntimeSettings, ToolDefinition, handoff_capability_decision, request_capability_decision,
)
from openagent_gateway import CapabilityDecisionGateway, create_app
from openagent_core.runtime import current_run_id
from openagent_storage_sqlite import SqliteRuntimeStore


class GatewayCapabilityDecisions(IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        workspace = TemporaryDirectory()
        self.addCleanup(workspace.cleanup)
        path = Path(workspace.name)
        alice = PrincipalRef("fixture-idp", "tenant", "alice")
        bob = replace(alice, subject_id="bob")
        outsider = replace(alice, tenant_id="other-tenant")
        self.alice = ExecutionContext(alice, alice, alice, "session", "agent", (alice,))
        self.identities = {
            "alice": self.alice,
            "bob": ExecutionContext(bob, bob, bob, "session", "agent", (bob,)),
            "other-tenant": ExecutionContext(outsider, outsider, outsider, "session", "agent", (outsider,)),
            "other-session": replace(self.alice, session_id="another"),
            "observer": replace(self.alice, scopes=("observer",)),
        }
        self.binding_checks = []
        self.calls = []
        self.resolved = []
        self.choices = []
        self.tool_results = []
        self.lifetime = 15
        self.choice_message = "Private capability fixture prompt."
        self.denied = set()
        self.revoke_in_run = False
        self.forward_decision = False
        self.store = SqliteRuntimeStore(path / "state.sqlite3")
        policy = SimpleNamespace(authorize=self.authorize)
        self.catalog = CapabilityCatalog(policy)
        source = FunctionSource((ToolDefinition("operation", "Operate", {}),), {"operation": self.invoke})
        self.catalog.register("fixture", source, source, target_label="Fixture")
        self.runtime = Runtime(RuntimeSettings("agent", path), RuntimeServices(
            self.store, SimpleNamespace(execute=self.execute), policy, self.catalog,
        ))

    async def authorize(self, context, action, resource, *, audience=()):
        if action == "tool.decide":
            self.binding_checks.append((context.initiator, resource.kind, resource.resource_id, audience))
            if "observer" in context.scopes or (self.revoke_in_run and current_run_id() is not None):
                return False
        return action not in self.denied

    @asynccontextmanager
    async def identity(self, request, action, run_id, session_id):
        user = request.headers.get("Authorization", "").removeprefix("Bearer ")
        context = self.identities.get(user)
        if context is None or (session_id is not None and session_id != context.session_id):
            raise PermissionError("Unverified fixture identity")
        self.resolved.append((action, run_id, session_id, user))
        yield context

    async def execute(self, request, context, runtime):
        if request.input == "ordinary":
            return {"ordinary": True}
        tool, = await self.catalog.discover(context)
        result = await runtime.capabilities.call_tool(tool.tool_ref, {}, context, call_id="source-call")
        self.tool_results.append(result)
        return result

    async def invoke(self, arguments, context):
        self.calls.append(context)
        prompt = CapabilityDecisionPrompt(
            self.choice_message, "Do you want to continue?",
            (CapabilityDecisionOption("Allow", True), CapabilityDecisionOption("Skip", False)),
            datetime.now(timezone.utc) + timedelta(seconds=self.lifetime),
        )
        response = await request_capability_decision(prompt)
        self.choices.append(response.action)
        if self.forward_decision and response.action == "accept":
            await handoff_capability_decision(response, arguments)
        return {"completed": response.action == "accept"}

    async def start(self, *, opted_in=True, prefix="/api/v1/runs"):
        self.gateway = CapabilityDecisionGateway() if opted_in else None
        app = create_app(self.runtime, self.identity, capability_decisions=self.gateway, prefix=prefix)
        self.runner = web.AppRunner(app)
        self.addAsyncCleanup(self.runner.cleanup)
        await self.runner.setup()
        site = web.TCPSite(self.runner, "127.0.0.1", 0)
        await site.start()
        self.client = ClientSession()
        self.addAsyncCleanup(self.client.close)
        self.url = f"http://127.0.0.1:{self.runner.addresses[0][1]}{prefix}"

    async def http(self, method, path, *, user="alice", extra_headers=None, **kwargs):
        headers = {"Authorization": f"Bearer {user}"} if user else {}
        headers.update(extra_headers or {})
        async with self.client.request(method, self.url + path, headers=headers, **kwargs) as response:
            body = await response.text()
            if response.content_type == "application/json":
                body = json.loads(body)
            return response.status, body, response.headers

    async def submit(self, run_id="run", *, input_text="decide"):
        status, _, _ = await self.http("POST", "", json={
            "run_id": run_id, "session_id": "session", "idempotency_key": run_id, "input": input_text,
        })
        self.assertEqual(status, 202)

    async def pending(self, run_id="run"):
        async with asyncio.timeout(3):
            while True:
                status, listing, headers = await self.http("GET", f"/{run_id}/capability-decisions")
                self.assertEqual(status, 200)
                self.assertIn("no-store", headers["Cache-Control"])
                if listing["request_ids"]:
                    identifier, = listing["request_ids"]
                    return f"/{run_id}/capability-decisions/{identifier}", identifier
                await asyncio.sleep(0.01)

    async def terminal(self, run_id="run"):
        return await asyncio.wait_for(self.runtime.wait(run_id, self.alice), 3)

    async def test_authenticated_answer_consumes_original_call_and_keeps_payload_off_replay(self):
        await self.start(prefix="/custom/runs")
        await self.submit()
        path, identifier = await self.pending()
        status, detail, headers = await self.http("GET", path)
        self.assertEqual(status, 200)
        self.assertEqual(set(detail), {"request_id", "message", "question", "options", "expires_at"})
        self.assertEqual(detail["request_id"], identifier)
        self.assertEqual(detail["message"], self.choice_message)
        self.assertEqual(detail["options"][0], {"label": "Allow", "allows": True})
        self.assertIn("no-store", headers["Cache-Control"])
        self.assertEqual(self.calls, [self.alice])
        self.assertEqual(self.choices, [])
        self.assertEqual((await self.runtime.get_run("run", self.alice)).status, "running")

        async def accept():
            return (await self.http("POST", path, json={"action": "accept", "option_index": 0}))[0]

        self.assertEqual(sorted(await asyncio.gather(accept(), accept())), [204, 404])
        result = await self.terminal()
        self.assertEqual((result.status, result.output), ("success", {"completed": True}))
        self.assertEqual(self.tool_results, [{"completed": True}])
        self.assertEqual(self.choices, ["accept"])
        self.assertEqual(self.calls, [self.alice])
        expected_check = (self.alice.author, "tool", "fixture/operation", (self.alice.author,))
        self.assertEqual(set(self.binding_checks), {expected_check})
        self.assertIn(("tool.decide", "run", None, "alice"), self.resolved)
        status, replay, _ = await self.http("GET", "/run/events")
        self.assertEqual(status, 200)
        result_row = self.store.connection.execute("SELECT result_json FROM tool_invocations").fetchone()[0]
        self.assertEqual(json.loads(result_row), {"completed": True})
        for data in (json.dumps(replay), result_row):
            for private in (identifier, self.choice_message, detail["question"], '"option_index"', '"respondent"', '"accept"'):
                self.assertNotIn(private, data)
        self.assertEqual((await self.http("GET", path))[0], 404)

    async def test_host_handoff_preserves_the_public_answer_and_replay_contract(self):
        receipts = []

        async def deliver(receipt):
            receipts.append(receipt)

        self.runtime.services.registry.bind(CapabilityDecisionHandoff, SimpleNamespace(deliver=deliver))
        self.forward_decision = True
        await self.start()
        await self.submit()
        path, identifier = await self.pending()
        answer = {"action": "accept", "option_index": 0}
        self.assertEqual((await self.http("POST", path, user="bob", json=answer))[0], 404)
        self.assertEqual(receipts, [])
        status, body, _ = await self.http("POST", path, json=answer)
        self.assertEqual((status, body), (204, ""))
        self.assertEqual((await self.terminal()).output, {"completed": True})

        receipt, = receipts
        self.assertEqual((receipt.request_id, receipt.run_id, receipt.call_id), (identifier, "run", "source-call"))
        self.assertEqual((await self.http("POST", path, json=answer))[0], 404)
        status, replay, _ = await self.http("GET", "/run/events")
        self.assertEqual(status, 200)
        for private in (receipt.protocol, receipt.arguments_sha256, identifier):
            self.assertNotIn(private, json.dumps(replay))
        self.assertEqual(receipts, [receipt])

    async def test_other_recipient_session_tenant_or_run_never_receives_prompt(self):
        await self.start()
        await self.submit()
        await self.submit("other-run", input_text="ordinary")
        path, identifier = await self.pending()
        status, listing, _ = await self.http("GET", "/run/capability-decisions", user="bob")
        self.assertEqual((status, listing), (200, {"request_ids": []}))
        for user, want in (("bob", 404), ("other-tenant", 403), ("other-session", 403), ("", 403), ("observer", 403)):
            for method in ("GET", "POST"):
                with self.subTest(user=user, method=method):
                    kwargs = {"json": {"action": "cancel"}} if method == "POST" else {}
                    status, body, headers = await self.http(method, path, user=user, **kwargs)
                    self.assertEqual(status, want)
                    self.assertIn("no-store", headers["Cache-Control"])
                    self.assertNotIn(self.choice_message, str(body))
        self.assertEqual((await self.http("GET", f"/other-run/capability-decisions/{identifier}"))[0], 404)
        self.assertEqual((await self.http("GET", "/run/capability-decisions/" + "A" * 32))[0], 404)
        self.assertEqual((await self.http("POST", path, json={"action": "cancel"}))[0], 204)
        self.assertEqual((await self.terminal()).output, {"completed": False})
        self.assertEqual(self.choices, ["cancel"])

    async def test_closed_schema_rejects_ambiguous_payloads_without_consuming_prompt(self):
        await self.start()
        await self.submit()
        path, _ = await self.pending()
        for body in (
            {"action": "decline", "recipient": "alice"}, {"action": "decline", "option_index": None},
            {"action": "accept"}, {"action": "accept", "option_index": True}, {"action": "unknown"},
            {"action": "accept", "option_index": 1}, {"action": "accept", "option_index": 2},
        ):
            with self.subTest(body=body):
                self.assertEqual((await self.http("POST", path, json=body))[0], 400)
        duplicate = b'{"action":"decline","action":"cancel"}'
        self.assertEqual((await self.http("POST", path, data=duplicate))[0], 415)
        self.assertEqual((await self.http("POST", path, data=duplicate,
                                         extra_headers={"Content-Type": "application/json"}))[0], 400)
        self.assertEqual((await self.http("GET", path + "?recipient=alice"))[0], 400)
        self.assertEqual(self.choices, [])
        self.assertEqual((await self.http("POST", path, json={"action": "decline"}))[0], 204)
        self.assertEqual((await self.terminal()).output, {"completed": False})
        self.assertEqual(self.choices, ["decline"])

    async def test_revocation_of_exact_source_withdraws_prompt(self):
        await self.start()
        await self.submit()
        path, _ = await self.pending()
        self.catalog.revoke("fixture")
        self.assertEqual((await self.http("GET", path))[0], 404)
        self.assertEqual((await self.http("POST", path, json={"action": "accept", "option_index": 0}))[0], 404)
        self.assertEqual((await self.terminal()).status, "failed")
        self.assertEqual(self.choices, [])

    async def test_policy_revocation_blocks_read_and_answer(self):
        await self.start()
        await self.submit()
        path, _ = await self.pending()
        self.denied.add("tool.decide")
        self.assertEqual((await self.http("GET", path))[0], 403)
        self.assertEqual((await self.http("POST", path, json={"action": "accept", "option_index": 0}))[0], 403)
        self.assertEqual(self.choices, [])

    async def test_revocation_in_the_invocation_blocks_an_http_authorized_answer(self):
        await self.start()
        await self.submit()
        path, _ = await self.pending()
        self.revoke_in_run = True
        self.assertEqual((await self.http("POST", path, json={"action": "accept", "option_index": 0}))[0], 404)
        self.assertEqual((await self.terminal()).status, "failed")
        self.assertEqual(self.choices, [])

    async def test_expired_prompt_withdraws_and_cannot_accept_an_answer(self):
        self.lifetime = 1
        await self.start()
        await self.submit()
        path, _ = await self.pending()
        self.assertEqual((await self.terminal()).status, "failed")
        self.assertEqual((await self.http("GET", path))[0], 404)
        self.assertEqual((await self.http("POST", path, json={"action": "accept", "option_index": 0}))[0], 404)
        self.assertEqual(self.choices, [])

    async def test_route_stays_tied_to_the_same_gateway_host(self):
        await self.start()
        await self.submit()
        path, _ = await self.pending()
        replacement = CapabilityDecisionGateway()
        with self.assertRaises(ValueError):
            create_app(self.runtime, self.identity, capability_decisions=replacement)
        self.runtime.services.registry.bind(CapabilityDecisionHost, replacement, replace=True)
        self.assertEqual((await self.http("GET", path))[0], 404)
        self.assertEqual((await self.http("POST", path, json={"action": "accept", "option_index": 0}))[0], 404)
        self.assertEqual(self.choices, [])

    async def test_default_gateway_omits_decision_routes(self):
        await self.start(opted_in=False)
        await self.submit(input_text="ordinary")
        self.assertEqual((await self.terminal()).output, {"ordinary": True})
        self.assertEqual((await self.http("GET", "/run/capability-decisions"))[0], 404)
        self.assertFalse(self.runtime.services.registry.has(CapabilityDecisionHost))
