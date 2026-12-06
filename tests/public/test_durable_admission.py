"""Admission prerequisites through the public gateway and durable runner."""
import asyncio
from contextlib import asynccontextmanager
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock

from aiohttp.test_utils import TestClient, TestServer
from openagent_core import (CapabilityCatalog, ExecutionContext, PrincipalRef,
                            RunAdmissionReadiness, RunRequest, Runtime, RuntimeServices, RuntimeSettings)
from openagent_core.durable_operations import DurableOperationRunner, OperationGrant
from openagent_core.engine import AgentExecutor
from openagent_core.inference import StatelessInference
from openagent_core.operations import (CompleteOperation, CompletionStep,
                                      OperationInvocation, OperationPending, StagedOperation)
from openagent_gateway import create_app
from openagent_storage_sqlite import SqliteRuntimeStore


class DurableAdmissionTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temporary = TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.path = Path(self.temporary.name)
        principal = PrincipalRef('host-a', 'tenant-a', 'owner-a')
        self.context = ExecutionContext(principal, principal, principal, 'session-a', 'agent-a', (principal,))
        self.ready = False
        self.allowed = True
        self.denied = set()
        self.probes, self.captures, self.inferences = [], [], []
        self.probe_entered, self.probe_release = asyncio.Event(), asyncio.Event()
        self.pause_probe = False
        self.pending_once = False
        self.grants = {}
        outer = self

        class Policy:
            async def authorize(self, context, action, resource, *, audience=()):
                return (outer.allowed and action not in outer.denied and context.authority == principal
                        and (resource.kind != 'session' or resource.resource_id == context.session_id))

        class Delegations:
            async def capture(self, request, context, **binding):
                outer.captures.append(request.run_id)
                grant = OperationGrant('grant-' + request.run_id, binding['expires_at'])
                outer.grants[grant.id] = grant
                return grant

            async def validate(self, context):
                return context.deferred and context.delegation_id in outer.grants

        class Readiness:
            async def retry_after(self, request, context):
                outer.probes.append((request.run_id, context.session_id))
                if outer.pause_probe:
                    outer.probe_entered.set()
                    await outer.probe_release.wait()
                return None if outer.ready else 15

        async def infer(request):
            self.inferences.append(request)
            if self.pending_once:
                self.pending_once = False
                raise OperationPending(retry_after_seconds=.1)
            return SimpleNamespace(content='{"summary":"A concise summary."}')

        def select(request, context):
            body = json.loads(request.input)
            return OperationInvocation('summarize-record', inputs=body['record'])

        def next_step(state):
            if 'summarize' not in state.results:
                return CompletionStep('summarize', 'Summarize the record in one sentence.',
                                      {'type': 'object', 'properties': {'summary': {'type': 'string'}},
                                       'required': ['summary'], 'additionalProperties': False}, max_attempts=1)
            return CompleteOperation(state.results['summarize']['summary'])

        self.policy, self.delegations = Policy(), Delegations()
        self.readiness = Readiness()
        self.definitions = (StagedOperation('summarize-record', 1, next_step),)
        self.select = select
        self.inference = StatelessInference(SimpleNamespace(infer=infer))
        await self.start_runtime()

    async def start_runtime(self):
        agent = SimpleNamespace(config={}, capability_pool=None, initialize=AsyncMock(), shutdown=AsyncMock())
        executor = AgentExecutor(agent, operations=self.definitions, resolve_operation=self.select,
                                 operation_inference=self.inference)
        self.runner = DurableOperationRunner(operations=self.definitions, resolve_operation=self.select,
                                             delegation=self.delegations, operation_inference=self.inference,
                                             poll_seconds=.01)
        self.runtime = Runtime(RuntimeSettings('agent-a', self.path),
                               RuntimeServices(self.make_store(), executor,
                                               self.policy, CapabilityCatalog(self.policy), delegations=self.delegations),
                               modules=(executor, self.runner))
        self.runtime.services.registry.bind(RunAdmissionReadiness, self.readiness)
        await self.runtime.start()
        self.addAsyncCleanup(self.runtime.close)

        @asynccontextmanager
        async def identity(request, action, run_id, session_id):
            if request.headers.get('Authorization') != 'Bearer owner-a' or session_id not in (None, 'session-a'):
                raise PermissionError('Unverified identity or session')
            yield self.context

        self.client = TestClient(TestServer(create_app(self.runtime, identity, durable_operations=self.runner,
                                                       manage_lifecycle=False)))
        await self.client.start_server()
        self.addAsyncCleanup(self.client.close)

    def make_store(self):
        return SqliteRuntimeStore(self.path / 'state.sqlite')

    def body(self, **changes):
        return {'run_id': 'run-a', 'session_id': 'session-a', 'idempotency_key': 'request-a',
                'input': json.dumps({'record': {'text': 'A short source record.'}}),
                'deadline_seconds': 1200, 'admission_policy': 'defer-unready', **changes}

    async def submit(self, **changes):
        return await self.client.post('/api/v1/runs', headers={'Authorization': 'Bearer owner-a'},
                                      json=self.body(**changes))

    async def finished(self):
        async with asyncio.timeout(4):
            while True:
                response = await self.client.get('/api/v1/runs/run-a', headers={'Authorization': 'Bearer owner-a'})
                result = await response.json()
                if result['status'] in {'success', 'failed', 'cancelled'}:
                    return result
                await asyncio.sleep(.01)

    async def test_cold_public_durable_completion_captures_nothing_then_same_id_succeeds_once(self):
        for _ in range(2):
            response = await self.submit()
            self.assertEqual(response.status, 503)
            self.assertEqual(response.headers['Retry-After'], '15')
            self.assertEqual((await response.json())['error'], 'run_admission_pending')
            self.assertIsNone(await self.runtime.services.store.get('run-a'))
            self.assertIsNone(await self.runtime.services.store.durable_operation('run-a'))
            self.assertEqual((self.captures, self.inferences), ([], []))
        self.ready = True
        responses = await asyncio.gather(self.submit(), self.submit())
        self.assertEqual([r.status for r in responses], [202, 202])
        result = await self.finished()
        self.assertEqual((result['run_id'], result['origin_run_id'], result['status'], result['output']),
                         ('run-a', 'run-a', 'success', 'A concise summary.'))
        self.ready = False
        response = await self.submit()
        self.assertEqual((await response.json())['status'], 'success')
        self.assertEqual((len(self.probes), len(self.captures), len(self.inferences)), (3, 1, 1))

    async def test_cancel_reservation_during_ready_probe_prevents_grant_and_late_submission(self):
        self.pause_probe, self.ready = True, True
        submitting = asyncio.create_task(self.submit())
        await asyncio.wait_for(self.probe_entered.wait(), 2)
        response = await self.client.post('/api/v1/runs/run-a/cancel', headers={'Authorization': 'Bearer owner-a'},
                                          json={'session_id': 'session-a'})
        self.assertEqual((await response.json())['status'], 'cancelled')
        self.probe_release.set()
        response = await submitting
        self.assertEqual((await response.json())['status'], 'cancelled')
        response = await self.submit()
        self.assertEqual((await response.json())['status'], 'cancelled')
        self.assertEqual((len(self.probes), self.captures, self.inferences), (1, [], []))
        self.assertIsNone(await self.runtime.services.store.durable_operation('run-a'))

    async def test_revoked_authority_after_probe_cannot_capture_a_grant(self):
        self.pause_probe, self.ready = True, True
        submitting = asyncio.create_task(self.submit())
        await asyncio.wait_for(self.probe_entered.wait(), 2)
        self.allowed = False
        self.probe_release.set()
        response = await submitting
        self.assertEqual(response.status, 403)
        self.assertEqual((self.captures, self.inferences), ([], []))
        self.assertIsNone(await self.runtime.services.store.get('run-a'))

    async def test_operation_authority_alone_revoked_during_probe_denies_grant_capture(self):
        self.pause_probe, self.ready = True, True
        submitting = asyncio.create_task(self.submit())
        await asyncio.wait_for(self.probe_entered.wait(), 2)
        self.denied.add('operation.continue')
        self.probe_release.set()
        response = await submitting
        self.assertEqual(response.status, 403)
        self.assertEqual((self.captures, self.inferences), ([], []))
        self.assertIsNone(await self.runtime.services.store.get('run-a'))

    async def test_accepted_receipt_survives_restart_without_another_prerequisite_or_completion(self):
        self.ready = True
        self.assertEqual((await self.submit()).status, 202)
        self.assertEqual((await self.finished())['status'], 'success')
        await self.client.close()
        await self.runtime.close()
        self.ready = False
        await self.start_runtime()
        response = await self.submit()
        self.assertEqual((await response.json())['status'], 'success')
        self.assertEqual((len(self.probes), len(self.captures), len(self.inferences)), (1, 1, 1))

    async def test_automatic_continuation_keeps_grant_without_renewing_interactive_prerequisite(self):
        self.ready, self.pending_once = True, True
        self.assertEqual((await self.submit()).status, 202)
        self.ready = False
        result = await self.finished()
        self.assertEqual((result['status'], result['segment']), ('success', 1))
        self.assertEqual((len(self.probes), len(self.captures), len(self.inferences)), (1, 1, 2))

    async def test_legacy_submission_without_defer_keeps_existing_behavior(self):
        body = self.body()
        del body['admission_policy']
        response = await self.client.post('/api/v1/runs', headers={'Authorization': 'Bearer owner-a'}, json=body)
        self.assertEqual(response.status, 202)
        self.assertEqual((await self.finished())['status'], 'success')
        self.assertEqual((self.probes, len(self.captures), len(self.inferences)), ([], 1, 1))

    async def test_legacy_cancelled_submission_retains_its_original_digest_behavior(self):
        response = await self.client.post('/api/v1/runs/run-a/cancel', headers={'Authorization': 'Bearer owner-a'},
                                          json={'session_id': 'session-a'})
        self.assertEqual((await response.json())['request_digest'], '')
        body = self.body()
        del body['admission_policy']
        response = await self.client.post('/api/v1/runs', headers={'Authorization': 'Bearer owner-a'}, json=body)
        result = await response.json()
        self.assertEqual(result['status'], 'cancelled')
        self.assertTrue(result['request_digest'])
        self.assertEqual((self.probes, len(self.captures), self.inferences), ([], 1, []))

    async def test_missing_prerequisite_fails_closed_without_a_grant(self):
        self.runtime.services.registry.unbind(RunAdmissionReadiness)
        response = await self.submit()
        self.assertEqual(response.status, 503)
        self.assertEqual((await response.json())['error'], 'run_admission_pending')
        self.assertEqual((self.probes, self.captures, self.inferences), ([], [], []))
        self.assertIsNone(await self.runtime.services.store.get('run-a'))

    async def test_another_runner_admitted_during_cold_probe_returns_canonical_durable_receipt(self):
        self.pause_probe = True
        submitting = asyncio.create_task(self.submit())
        await asyncio.wait_for(self.probe_entered.wait(), 2)
        # An independent runner can win admission while this host waits for a
        # prerequisite. Both share the one canonical runtime ledger.
        other = DurableOperationRunner(operations=self.definitions, resolve_operation=self.select,
                                       delegation=self.delegations, operation_inference=self.inference,
                                       poll_seconds=.01)
        await other.start(self.runtime)
        self.addAsyncCleanup(other.close)
        body = self.body()
        request = RunRequest(body['run_id'], body['session_id'], body['idempotency_key'],
                             body['input'], deadline_seconds=body['deadline_seconds'])
        await other.submit(request, self.context)
        self.probe_release.set()
        response = await submitting
        self.assertEqual(response.status, 202)
        self.assertEqual((await self.finished())['status'], 'success')
        self.assertEqual((len(self.probes), len(self.captures), len(self.inferences)), (1, 1, 1))
