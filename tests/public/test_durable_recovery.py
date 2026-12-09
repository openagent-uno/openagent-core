"""Authenticated recovery keeps the original authority, receipt and effect keys."""
import asyncio
from contextlib import asynccontextmanager
from dataclasses import asdict, replace
import os
import unittest
from uuid import uuid4

from aiohttp import ClientSession
from aiohttp.test_utils import TestServer
from openagent_gateway import create_app
from openagent_core import PrincipalRef
from openagent_core.durable_operations import DurableOperationPolicy
import test_durable_operations as base


class DurableRecoveryTests(unittest.IsolatedAsyncioTestCase):
    asyncSetUp = base.DurableOperationsTests.asyncSetUp
    make_store = base.DurableOperationsTests.make_store
    runtime = base.DurableOperationsTests.runtime
    request = base.DurableOperationsTests.request
    finished = base.DurableOperationsTests.finished

    async def gateway(self, runtime, runner):
        @asynccontextmanager
        async def identity(request, action, run_id, session_id):
            context = self.context
            if request.headers.get('X-Owner') == 'other':
                owner = PrincipalRef('host-a', 'tenant-a', 'owner-b')
                context = replace(context, author=owner, initiator=owner, authority=owner, audience=(owner,))
            if request.headers.get('X-Tenant'):
                owner = PrincipalRef('host-a', 'tenant-b', 'owner-a')
                context = replace(context, author=owner, initiator=owner, authority=owner, audience=(owner,))
            if request.headers.get('X-Session'):
                context = replace(context, session_id=request.headers['X-Session'])
            yield context
        server = TestServer(create_app(runtime, identity, durable_operations=runner, manage_lifecycle=False))
        await server.start_server()
        self.addAsyncCleanup(server.close)
        return server

    async def failed(self, *, unsafe=False, policy=None):
        calls = []
        async def read(args, context):
            calls.append(args)
            if len(calls) == 1:
                raise RuntimeError('Observation temporarily unavailable')
            return {'ready': True}
        async def submit_failure():
            raise RuntimeError('Unconfirmed write')
        runtime, runner = await self.runtime(read, policy=policy,
            submit_behavior=submit_failure if unsafe else None, submit_idempotent=not unsafe)
        await runner.submit(self.request(), self.context)
        result = await self.finished(runner)
        self.assertEqual(result.status, 'failed')
        return runtime, runner, calls

    async def test_trusted_wait_transport_ledger_is_repeatable_but_write_uncertainty_is_preserved(self):
        from openagent_core import TransientToolTransportError
        reads = []
        async def read(args, context):
            reads.append(args)
            if len(reads) == 1:
                raise TransientToolTransportError()
            return {'ready': True}
        runtime, runner = await self.runtime(read)
        await runner.submit(self.request(), self.context)
        self.assertEqual((await self.finished(runner)).status, 'success')
        errors = [event.payload['error'] for event in await runtime.events('run-a', 0, self.context)
                  if event.kind == 'tool.completed' and 'error' in event.payload]
        self.assertEqual(errors, [{'error_type': 'TransientToolTransportError', 'effects': 'none', 'retry_allowed': True}])
        self.assertEqual(len(self.submissions), 1)
        await runtime.close()
        # An ordinary idempotent write is NOT automatically retried, and a
        # missing transport response still does not attest that no effect ran.
        self.path = self.path / 'second'
        if hasattr(self, 'schema'):
            self.schema = 'oa_recovery_' + uuid4().hex
        async def fail_write():
            raise TransientToolTransportError()
        runtime, runner = await self.runtime(read, submit_behavior=fail_write)
        await runner.submit(self.request(), self.context)
        self.assertEqual((await self.finished(runner)).status, 'failed')
        errors = [event.payload['error'] for event in await runtime.events('run-a', 0, self.context)
                  if event.kind == 'tool.completed' and 'error' in event.payload]
        self.assertEqual(errors, [{'error_type': 'TransientToolTransportError', 'effects': 'unknown', 'retry_allowed': False}])

    async def test_http_recovery_replays_same_checkpoint_and_never_repeats_submission(self):
        runtime, runner, calls = await self.failed()
        old = asdict(await runtime.get_run('run-a', self.context))
        server = await self.gateway(runtime, runner)
        url = server.make_url('/api/v1/runs/run-a/resume')
        body = {'session_id': 'session-a', 'idempotency_key': 'recovery-a'}
        async with ClientSession() as client:
            async def resume():
                async with client.post(url, json=body) as response:
                    self.assertEqual(response.status, 202, await response.text())
                    return await response.json()
            accepted = await asyncio.gather(resume(), resume())
            self.assertTrue(all(row['origin_run_id'] == 'run-a' for row in accepted))
            final = await self.finished(runner)
            self.assertEqual((final.status, final.segment, final.origin_run_id), ('success', 1, 'run-a'))
            self.assertNotEqual(final.segment_run_id, 'run-a')
            self.assertEqual(len(calls), 2)
            self.assertEqual(len(self.submissions), 1)
            self.assertEqual(self.grants.calls, 1)
            self.assertEqual(asdict(await runtime.get_run('run-a', self.context)), old)
            from openagent_sdk import RunClient
            sdk = RunClient(str(server.make_url('/')).rstrip('/'), lambda: {})
            sdk_result = await sdk.resume('run-a', 'session-a', 'recovery-a')
            self.assertEqual(sdk_result.segment_run_id, final.segment_run_id)
            await resume()  # lost-response replay returns the original logical operation
            self.assertEqual(len(calls), 2)
            physical = await runtime.accepted_request(final.segment_run_id, self.context)
            original = await runtime.accepted_request('run-a', self.context)
            self.assertEqual(physical.request.continuation.origin_run_id, 'run-a')
            self.assertEqual(physical.request.continuation.expires_at, original.request.continuation.expires_at)
            self.assertEqual(physical.delegation_id, original.delegation_id)

    async def test_http_authority_session_and_revocation_deny_before_ticket(self):
        runtime, runner, calls = await self.failed()
        server = await self.gateway(runtime, runner)
        url = server.make_url('/api/v1/runs/run-a/resume')
        body = {'session_id': 'session-a', 'idempotency_key': 'recovery-a'}
        async with ClientSession() as client:
            for headers in ({'X-Owner': 'other'}, {'X-Session': 'session-b'}, {'X-Tenant': 'tenant-b'}):
                async with client.post(url, json=body, headers=headers) as response:
                    self.assertEqual(response.status, 403)
            self.grants.revoked = True
            async with client.post(url, json=body) as response:
                self.assertEqual(response.status, 403)
            self.grants.revoked = False
            async with client.post(url, json=body) as response:
                self.assertEqual(response.status, 403)  # persisted revocation cannot be reopened
        self.assertIsNone(await runtime.services.store.operation_resume('run-a', 'recovery-a'))
        self.assertEqual(len(calls), 1)
        self.assertEqual(len(self.submissions), 1)

    async def test_cancel_failed_operation_irreversibly_denies_later_recovery(self):
        runtime, runner, calls = await self.failed()
        old = asdict(await runtime.get_run('run-a', self.context))
        cancelled = await runner.cancel('run-a', self.context)
        self.assertEqual(cancelled.status, 'cancelled')
        with self.assertRaises(PermissionError):
            await runner.resume('run-a', self.context, idempotency_key='recovery-a')
        self.assertEqual(asdict(await runtime.get_run('run-a', self.context)), old)
        self.assertEqual(len(calls), 1)

    async def test_unconfirmed_nonrepeatable_effect_cannot_be_resumed(self):
        runtime, runner, calls = await self.failed(unsafe=True)
        with self.assertRaises(PermissionError):
            await runner.resume('run-a', self.context, idempotency_key='recovery-a')
        self.assertIsNone(await runtime.services.store.operation_resume('run-a', 'recovery-a'))
        self.assertEqual(len(self.submissions), 1)
        self.assertEqual(calls, [])

    async def test_a_changed_definition_cannot_skip_an_unfinished_intent(self):
        from openagent_core.operations import StagedOperation, CompleteOperation
        runtime, runner, calls = await self.failed(unsafe=True)
        runner.operations['process-record'] = StagedOperation('process-record', 1, lambda state: CompleteOperation('Done'))
        with self.assertRaises(PermissionError):
            await runner.resume('run-a', self.context, idempotency_key='recovery-a')
        self.assertIsNone(await runtime.services.store.operation_resume('run-a', 'recovery-a'))
        self.assertEqual(len(self.submissions), 1)

    async def test_expired_original_lifetime_cannot_be_renewed(self):
        runtime, runner, calls = await self.failed()
        accepted = await runtime.accepted_request('run-a', self.context)
        runner.now = lambda: accepted.request.continuation.expires_at + 1
        with self.assertRaises(PermissionError):
            await runner.resume('run-a', self.context, idempotency_key='recovery-a')
        self.assertIsNone(await runtime.services.store.operation_resume('run-a', 'recovery-a'))
        self.assertEqual(len(calls), 1)

    async def test_competing_public_keys_cannot_claim_the_same_failed_source(self):
        runtime, runner, calls = await self.failed()
        await runner.close()  # keep the accepted ticket pending for this race
        server = await self.gateway(runtime, runner)
        async with ClientSession() as client:
            url = server.make_url('/api/v1/runs/run-a/resume')
            async with client.post(url, json={'session_id': 'session-a', 'idempotency_key': 'recovery-a'}) as response:
                self.assertEqual(response.status, 202)
                pending = await response.json()
                self.assertEqual((pending['status'], pending['segment_run_id'], pending['segment']), ('running', 'run-a', 0))
            async with client.post(url, json={'session_id': 'session-a', 'idempotency_key': 'competing'}) as response:
                self.assertEqual(response.status, 409)
        await runner.tick()
        result = await self.finished(runner)
        self.assertEqual((result.status, result.segment), ('success', 1))
        self.assertEqual((len(calls), len(self.submissions)), (2, 1))

    async def test_original_segment_budget_cannot_be_renewed(self):
        runtime, runner, calls = await self.failed(policy=DurableOperationPolicy(max_segments=1))
        with self.assertRaises(PermissionError):
            await runner.resume('run-a', self.context, idempotency_key='recovery-a')
        self.assertEqual(len(calls), 1)
        self.assertIsNone(await runtime.services.store.operation_resume('run-a', 'recovery-a'))


@unittest.skipUnless(os.environ.get('OPENAGENT_TEST_POSTGRES_DSN'), 'requires disposable PostgreSQL')
class PostgresDurableRecoveryTests(DurableRecoveryTests):
    async def asyncSetUp(self):
        await super().asyncSetUp()
        self.schema = 'oa_recovery_' + uuid4().hex

    def make_store(self):
        from openagent_storage_postgres import PostgresRuntimeStore
        return PostgresRuntimeStore(os.environ['OPENAGENT_TEST_POSTGRES_DSN'],
                                    agent_id='agent-a', schema=self.schema)
