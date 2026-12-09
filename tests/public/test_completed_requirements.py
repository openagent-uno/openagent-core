"""Owner-approved requirements evolve within the same immutable operation bounds."""
import asyncio
from dataclasses import asdict, replace
import os
import unittest
from uuid import uuid4
from unittest.mock import patch
from aiohttp import ClientSession
from openagent_core import PrincipalRef
from openagent_core.contracts import IdempotencyConflict
from openagent_core.operations import CompleteOperation, StagedOperation, ToolStep
import test_durable_operations as base
import test_durable_recovery as recovery


class RequirementsCases:
    asyncSetUp = base.DurableOperationsTests.asyncSetUp
    runtime = base.DurableOperationsTests.runtime
    request = base.DurableOperationsTests.request
    finished = base.DurableOperationsTests.finished
    gateway = recovery.DurableRecoveryTests.gateway

    async def succeeded(self, *, policy=None, unsafe_history=False):
        self.reads = []
        async def read(args, context):
            self.reads.append(args)
            if unsafe_history:
                from openagent_core.operations import STEP_STARTED, _step_digest
                await runtime.services.store.append_event('run-a', STEP_STARTED,
                    {'key':'unknown-write', 'step_digest':_step_digest(ToolStep('unknown-write', 'records', 'submit'))})
            return {'ready': True}
        runtime, runner = await self.runtime(read, policy=policy)
        await runner.submit(self.request(), self.context)
        self.assertEqual((await self.finished(runner)).status, 'success')
        await runner.close()  # Deterministically exercise pending admission before tick.
        await runner.tick()
        self.original = await runtime.get_run('run-a', self.context)
        return runtime, runner

    def evolve(self, runner, *, revision='revision-b', key='review-b', args=None):
        self.selections = 0
        def select(state):
            self.selections += 1
            if key not in state.results:
                return ToolStep(key, 'records', 'read', args or {'id': 'receipt-a'}, idempotent=True)
            return CompleteOperation('Revised requirements met')
        runner.operations['process-record'] = StagedOperation('process-record', 1, select,
                                                             completed_resume_revision=revision)

    async def reserve(self, runner, *, key='revision-request', source='run-a', revision='revision-b'):
        return await runner.resume('run-a', self.context, idempotency_key=key, intent='requirements',
                                   expected_segment_run_id=source, requirements_revision=revision)

    async def test_public_http_discovery_pending_lost_response_and_immutable_bounds(self):
        runtime, runner = await self.succeeded()
        self.evolve(runner)
        before_events = await runtime.services.store.events('run-a')
        server = await self.gateway(runtime, runner)
        from openagent_sdk import RunClient
        client = RunClient(str(server.make_url('/')).rstrip('/'), lambda: {})
        options = await client.resume_options('run-a', 'session-a')
        self.assertEqual(asdict(options), dict(origin_run_id='run-a', segment_run_id='run-a',
            tenant_id='tenant-a', session_id='session-a', status='success', eligible=True,
            intent='requirements', requirements_revision='revision-b', reason=None))
        self.assertEqual(await runtime.services.store.events('run-a'), before_events)
        self.assertEqual(len(self.reads), 1)
        accepted = await client.resume_requirements('run-a', 'session-a', 'revision-request',
            expected_segment_run_id='run-a', requirements_revision='revision-b')
        self.assertEqual((accepted.status, accepted.segment_run_id), ('running', 'run-a'))
        pending = await client.resume_options('run-a', 'session-a')
        self.assertEqual((pending.status, pending.reason, pending.requirements_revision),
                         ('running', 'resume_pending', 'revision-b'))
        self.assertEqual(await self.reserve(runner), accepted)
        await runner.tick()
        final = await self.finished(runner)
        self.assertEqual((final.status, final.segment, final.output), ('success', 1, 'Revised requirements met'))
        self.assertEqual(await self.reserve(runner), final)
        self.assertEqual(await runtime.get_run('run-a', self.context), self.original)
        old = await runtime.accepted_request('run-a', self.context)
        new = await runtime.accepted_request(final.segment_run_id, self.context)
        self.assertEqual(new.delegation_id, old.delegation_id)
        for field in ('origin_run_id', 'expires_at', 'max_segments', 'segment_seconds'):
            self.assertEqual(getattr(new.request.continuation, field), getattr(old.request.continuation, field))
        self.assertEqual(self.grants.calls, 1)
        self.assertEqual(len(self.submissions), 1)
        self.assertEqual(len(self.reads), 2)
        options = await client.resume_options('run-a', 'session-a')
        self.assertEqual((options.eligible, options.reason), (False, 'requirements_unchanged'))

    async def test_default_deny_stale_revision_source_and_unchanged_completion(self):
        runtime, runner = await self.succeeded()
        self.assertEqual((await runner.resume_options('run-a', self.context)).reason, 'not_opted_in')
        with self.assertRaises(IdempotencyConflict):
            await self.reserve(runner)
        self.evolve(runner)
        for changes in ({'source': 'stale'}, {'revision': 'stale'}):
            with self.assertRaises(IdempotencyConflict):
                await self.reserve(runner, **changes)
        runner.operations['process-record'] = StagedOperation('process-record', 1,
            lambda state: CompleteOperation('Still complete'), completed_resume_revision='revision-b')
        self.assertEqual((await runner.resume_options('run-a', self.context)).reason, 'requirements_unchanged')
        with self.assertRaises(IdempotencyConflict):
            await self.reserve(runner)
        self.assertEqual(len(self.reads), 1)

    async def test_authority_before_selector_and_get_is_read_only_even_on_revocation(self):
        runtime, runner = await self.succeeded()
        self.evolve(runner)
        server = await self.gateway(runtime, runner)
        url = server.make_url('/api/v1/runs/run-a/resume?session_id=session-a')
        async with ClientSession() as client:
            for headers in ({'X-Owner':'other'}, {'X-Tenant':'other'}, {'X-Session':'other'}):
                async with client.get(url, headers=headers) as response:
                    self.assertEqual(response.status, 403)
            self.assertEqual(self.selections, 0)
            self.grants.revoked = True
            before = await runtime.services.store.durable_operation('run-a')
            async with client.get(url) as response:
                self.assertEqual(response.status, 403)
            self.assertEqual(await runtime.services.store.durable_operation('run-a'), before)
            self.assertEqual(self.selections, 0)
        self.assertEqual(len(self.reads), 1)

    async def test_concurrent_requests_reserve_only_one_next_segment(self):
        runtime, runner = await self.succeeded()
        self.evolve(runner)
        results = await asyncio.gather(self.reserve(runner, key='left'), self.reserve(runner, key='right'),
                                       return_exceptions=True)
        self.assertEqual(sum(isinstance(x, IdempotencyConflict) for x in results), 1)
        await runner.tick()
        self.assertEqual((await self.finished(runner)).segment, 1)
        self.assertEqual(len(self.reads), 2)

    async def test_revision_or_plan_drift_ends_new_segment_without_first_effect(self):
        runtime, runner = await self.succeeded()
        self.evolve(runner)
        await self.reserve(runner)
        self.evolve(runner, args={'id':'changed-record'})
        await runner.tick()
        final = await self.finished(runner)
        self.assertEqual((final.status, final.segment), ('failed', 1))
        self.assertEqual(final.output['error_type'], 'OperationRequirementsChanged')
        self.assertEqual(len(self.reads), 1)
        self.assertEqual(await runtime.get_run('run-a', self.context), self.original)
        self.assertIsNone(await runtime.services.store.pending_operation_resume('run-a', 'run-a'))

    async def test_cancel_before_or_after_reservation_never_reopens_success(self):
        runtime, runner = await self.succeeded()
        self.evolve(runner)
        await self.reserve(runner)
        self.assertEqual((await runner.cancel('run-a', self.context)).status, 'cancelled')
        with self.assertRaises(PermissionError):
            await self.reserve(runner)
        await runner.tick()
        self.assertEqual(len(self.reads), 1)
        self.assertEqual(await runtime.get_run('run-a', self.context), self.original)

    async def test_expiry_and_original_segment_cap_are_not_renewed(self):
        runtime, runner = await self.succeeded()
        self.evolve(runner)
        accepted = await runtime.accepted_request('run-a', self.context)
        runner.now = lambda: accepted.request.continuation.expires_at + 1
        self.assertEqual((await runner.resume_options('run-a', self.context)).reason, 'expired')
        with self.assertRaises(IdempotencyConflict):
            await self.reserve(runner)
        self.assertEqual(len(self.reads), 1)

    async def test_original_segment_cap_denies_completed_requirements(self):
        from openagent_core.durable_operations import DurableOperationPolicy
        runtime, runner = await self.succeeded(policy=DurableOperationPolicy(max_segments=1))
        self.evolve(runner)
        self.assertEqual((await runner.resume_options('run-a', self.context)).reason, 'segment_limit')
        with self.assertRaises(IdempotencyConflict):
            await self.reserve(runner)
        self.assertEqual(len(self.reads), 1)

    async def test_cancel_completed_opt_in_before_ticket_is_irreversible(self):
        runtime, runner = await self.succeeded()
        self.evolve(runner)
        await runner.cancel('run-a', self.context)
        with self.assertRaises(IdempotencyConflict):
            await self.reserve(runner)
        self.assertEqual(await runtime.get_run('run-a', self.context), self.original)
        self.assertEqual(len(self.reads), 1)

    async def test_definition_opt_out_after_reservation_fails_without_effect(self):
        runtime, runner = await self.succeeded()
        self.evolve(runner)
        await self.reserve(runner)
        runner.operations['process-record'] = StagedOperation('process-record', 1,
            lambda state: CompleteOperation('Changed definition'))
        await runner.tick()
        final = await self.finished(runner)
        self.assertEqual((final.status, final.output['error_type']), ('failed', 'OperationRequirementsChanged'))
        self.assertEqual(len(self.reads), 1)

    async def test_revoked_post_tombstones_completed_authority_without_changing_receipt(self):
        runtime, runner = await self.succeeded()
        self.evolve(runner)
        self.grants.revoked = True
        with self.assertRaises(PermissionError):
            await self.reserve(runner)
        self.grants.revoked = False
        with self.assertRaises(IdempotencyConflict):
            await self.reserve(runner)
        self.assertEqual((await runtime.services.store.durable_operation('run-a'))['state'], 'revoked')
        self.assertEqual(await runtime.get_run('run-a', self.context), self.original)

    async def test_drift_while_persisting_first_intent_cannot_dispatch_an_effect(self):
        runtime, runner = await self.succeeded()
        self.evolve(runner)
        await self.reserve(runner)
        append = runtime.services.store.append_event
        async def change_after_intent(run_id, kind, payload):
            result = await append(run_id, kind, payload)
            if kind == 'run.operation.step.started' and payload['key'] == 'review-b':
                self.evolve(runner, revision='revision-c')
            return result
        with patch.object(runtime.services.store, 'append_event', side_effect=change_after_intent):
            await runner.tick()
            final = await self.finished(runner)
        self.assertEqual((final.status, final.output['error_type']), ('failed', 'OperationRequirementsChanged'))
        self.assertEqual(len(self.reads), 1)

    async def test_unknown_intent_in_completed_history_is_not_skipped(self):
        runtime, runner = await self.succeeded(unsafe_history=True)
        self.evolve(runner)
        self.assertEqual((await runner.resume_options('run-a', self.context)).reason, 'unsafe_checkpoint')
        with self.assertRaises(IdempotencyConflict):
            await self.reserve(runner)
        self.assertEqual(len(self.reads), 1)

    async def test_pending_ticket_survives_runtime_restart_and_uses_same_new_step(self):
        runtime, runner = await self.succeeded()
        self.evolve(runner)
        definition = runner.operations['process-record']
        await self.reserve(runner)
        await runtime.close()
        async def read(args, context):
            self.reads.append(args)
            return {'ready':True}
        with patch.object(base, 'StagedOperation', side_effect=lambda *args, **kwargs: definition):
            recovered, successor = await self.runtime(read)
        final = await self.finished(successor)
        self.assertEqual((final.status, final.segment), ('success', 1))
        self.assertEqual(len(self.reads), 2)
        self.assertEqual(len(self.submissions), 1)
        self.assertEqual(self.grants.calls, 1)
        self.assertEqual(await recovered.get_run('run-a', self.context), self.original)

    async def test_unopted_completed_cancel_does_not_require_optional_recovery_port(self):
        runtime, runner = await self.succeeded()
        with patch.object(runtime.services.store, 'pending_operation_resume', None):
            self.assertEqual((await runner.cancel('run-a', self.context)).status, 'success')
        self.assertEqual(await runtime.get_run('run-a', self.context), self.original)

    async def test_default_definition_retains_one_selection_and_original_authorization_trace(self):
        async def read(args, context):
            return {'ready':True}
        runtime, runner = await self.runtime(read)
        original = runner.operations['process-record']
        selections, authorizations = [], []
        def select(state):
            selections.append(tuple(state.results))
            return original.next_step(state)
        runner.operations['process-record'] = StagedOperation('process-record', 1, select)
        authorize = runtime.authorize
        async def checked(context, action, resource, **kwargs):
            if action != 'run.read':  # Concurrent status polling is read-only and timing-dependent.
                authorizations.append(action)
            return await authorize(context, action, resource, **kwargs)
        with patch.object(runtime, 'authorize', side_effect=checked):
            await runner.submit(self.request(), self.context)
            self.assertEqual((await self.finished(runner)).status, 'success')
        self.assertEqual(selections, [(), ('submit',), ('submit','wait')])
        self.assertEqual(authorizations, ['operation.continue','run.submit','run.execute','run.execute',
            'run.execute','tool.call','tool.publish','run.publish','run.execute','tool.call',
            'tool.publish','run.publish','run.publish'])

    async def test_failed_child_with_unfulfilled_requirements_cannot_consume_another_segment_until_restore(self):
        runtime, runner = await self.succeeded()
        self.evolve(runner)
        await self.reserve(runner)
        self.evolve(runner, revision='revision-c')
        await runner.tick()
        child = await self.finished(runner)
        self.assertEqual((child.status, child.segment), ('failed', 1))
        ticket = await runtime.services.store.operation_resume('run-a', 'revision-request')
        before = await runtime.services.store.durable_operation('run-a')
        denied = await runner.resume_options('run-a', self.context)
        self.assertEqual((denied.eligible, denied.reason), (False, 'requirements_changed'))
        with self.assertRaises(IdempotencyConflict):
            await runner.resume('run-a', self.context, idempotency_key='failed-child',
                                expected_segment_run_id=child.segment_run_id)
        self.assertIsNone(await runtime.services.store.operation_resume('run-a', 'failed-child'))
        self.assertEqual(await runtime.services.store.durable_operation('run-a'), before)
        self.assertEqual(await runtime.services.store.operation_resume('run-a', 'revision-request'), ticket)
        self.evolve(runner)  # Restore exactly the already approved requirement, not a replacement proof.
        options = await runner.resume_options('run-a', self.context)
        self.assertEqual((options.eligible, options.intent, options.requirements_revision), (True, 'failed', None))
        await runner.resume('run-a', self.context, idempotency_key='failed-child',
                            expected_segment_run_id=child.segment_run_id)
        await runner.tick()
        final = await self.finished(runner)
        self.assertEqual((final.status, final.segment), ('success', 2))
        self.assertEqual(len(self.reads), 2)
        self.assertEqual(self.grants.calls, 1)
        self.assertEqual(await runtime.get_run('run-a', self.context), self.original)


class CompletedRequirementsSqlite(RequirementsCases, unittest.IsolatedAsyncioTestCase):
    make_store = base.DurableOperationsTests.make_store


@unittest.skipUnless(os.environ.get('OPENAGENT_TEST_POSTGRES_DSN'), 'An isolated PostgreSQL database is required')
class CompletedRequirementsPostgres(RequirementsCases, unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        await super().asyncSetUp()
        self.schema = 'oa_requirements_http_' + uuid4().hex
        self.addAsyncCleanup(self.drop_schema)
    def make_store(self):
        from openagent_storage_postgres import PostgresRuntimeStore
        return PostgresRuntimeStore(os.environ['OPENAGENT_TEST_POSTGRES_DSN'], schema=self.schema, agent_id='agent-a')
    async def drop_schema(self):
        import psycopg
        from psycopg import sql
        async with await psycopg.AsyncConnection.connect(os.environ['OPENAGENT_TEST_POSTGRES_DSN']) as db:
            await db.execute(sql.SQL('DROP SCHEMA IF EXISTS {} CASCADE').format(sql.Identifier(self.schema)))
