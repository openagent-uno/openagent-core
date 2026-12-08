"""The public scheduler admits, resumes and stops one scoped durable child."""
import asyncio
from dataclasses import replace
import json
import time
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from openagent_core import CapabilityCatalog, ExecutionContext, FunctionSource, PrincipalRef
from openagent_core import RunRequest, Runtime, RuntimeServices, RuntimeSettings, ToolDefinition
from openagent_core.automation_runtime import AutomationRuntime
from openagent_core.contracts import IdempotencyConflict
from openagent_core.durable_operations import DurableOperationRunner, OperationContinuation, OperationGrant, OperationRunRequest
from openagent_core.memory.db import MemoryDB
from openagent_core.operations import CompleteOperation, CompletionStep, OperationInvocation, StagedOperation
from openagent_core.operations import ToolStep, WaitStep
from openagent_core.scheduled_operations import current_scheduled_occurrence
from openagent_storage_sqlite import SqliteRuntimeStore


pytestmark = pytest.mark.asyncio
REVISION = 'a' * 64


class Policy:
    async def authorize(self, context, action, resource, *, audience=()):
        return (context.authority.subject_id == 'owner' and context.tenant_id == resource.tenant_id
                and (resource.kind != 'session' or context.session_id == resource.resource_id))


class Host:
    def __init__(self, path):
        self.path = path
        self.db = MemoryDB(str(path / 'schedules.sqlite'))
        self.principal = PrincipalRef('issuer', 'tenant', 'owner')
        self.grants = {}
        self.captures = []
        self.effects = []
        self.reads = []
        self.reading = asyncio.Event()
        self.release = asyncio.Event()
        self.infer = AsyncMock(side_effect=AssertionError('recurrence must not use a model'))
        self.capture = AsyncMock(side_effect=AssertionError('interactive capture is not scheduled capture'))
        self.parent_requests = []
        self.handler = None

    async def authorized_definition_ids(self, kind):
        return ()

    async def definition_authorized(self, kind, definition):
        return kind == 'task' and definition['prompt'] == REVISION

    async def validate(self, context):
        return self.grants.get(context.delegation_id) == context

    async def capture_occurrence(self, occurrence, parent, request, context, *, revision, **binding):
        if (revision != REVISION or parent.request.input != REVISION
                or (context.authority, context.scopes) != (self.principal, ('records:limited',))):
            raise PermissionError('Occurrence approval mismatch')
        assert context.parent_run_id == occurrence.parent_run_id
        assert request == occurrence.request(request.input, revision=REVISION)
        grant = OperationGrant('approved-child-' + occurrence.run_id, binding['expires_at'])
        self.grants[grant.id] = replace(context, delegation_id=grant.id)
        self.captures.append(occurrence)
        return grant

    async def run_task(self, scheduler, row, *, trigger, request_id, payload, execute):
        occurrence = row['_preclaimed_run_id']
        session = 'schedule-parent:' + occurrence
        principal = self.principal
        context = ExecutionContext(principal, principal, principal, session, 'agent', (principal,),
                                   ('records:limited',), 'approved-schedule-' + occurrence, deferred=True)
        self.grants[context.delegation_id] = context
        request = RunRequest('schedule-parent:' + occurrence, session, occurrence, row['prompt'])

        async def run(request, context, runtime):
            await execute(row, trigger=trigger, request_id=request_id, context=payload)
            projection = await scheduler.db.get_task_run(occurrence)
            if projection['status'] != 'success':
                raise RuntimeError('The scheduler projection did not complete successfully')

        self.parent_requests.append((request, context))
        await self.runtime.execute_operation(request, context, SimpleNamespace(execute=run))
        await self.runtime.wait(request.run_id, context)

    async def effect(self, args, context):
        assert context == self.grants[context.delegation_id]
        self.effects.append(args['key'])
        return {'ready': True}

    async def read(self, args, context):
        self.reads.append(context.parent_run_id)
        self.reading.set()
        await self.release.wait()
        return {'ready': True}

    async def schedule_handler(self, **kwargs):
        occurrence = current_scheduled_occurrence()
        if self.handler is not None:
            return await self.handler(occurrence)
        assert occurrence is not None
        request = occurrence.request(json.dumps({'kind': 'records'}), revision=REVISION)
        return await self.runner.run_scheduled(request, revision=REVISION)

    async def start(self, *, enabled=True, run_gate=None):
        def next_step(state):
            if state.inputs['kind'] == 'model':
                return CompletionStep('choose', 'Decide', {'type': 'object'})
            if 'write' not in state.results:
                return ToolStep('write', 'records', 'write', {'key': state.idempotency_key('write')}, idempotent=True)
            if 'wait' not in state.results:
                return WaitStep('wait', 'records', 'read', {}, until=lambda result: result['ready'], interval_seconds=.1)
            if state.inputs['kind'] == 'restricted' and 'other' not in state.results:
                return ToolStep('other', 'other', 'write', {'key': 'forbidden'}, idempotent=True)
            return CompleteOperation('verified')

        def select(request, context):
            return OperationInvocation('process-record', inputs=json.loads(request.input))

        policy = Policy()
        catalog = CapabilityCatalog(policy)
        source = FunctionSource(tuple(ToolDefinition(name, name, {}) for name in ('write', 'read')),
                                {'write': self.effect, 'read': self.read})
        catalog.register('records', source, source, target_label='Records')
        catalog.register('other', source, source, target_label='Other')
        self.runner = DurableOperationRunner(
            operations=(StagedOperation('process-record', 1, next_step),), resolve_operation=select, delegation=self,
            operation_inference=SimpleNamespace(complete=self.infer), poll_seconds=.01,
            **({'scheduled_delegation': self, 'scheduled_store': self.db} if enabled else {}),
        )
        agent = SimpleNamespace(refresh_registries=AsyncMock(), extensions=SimpleNamespace(scheduled_handler=self.schedule_handler))
        self.automations = AutomationRuntime(self.db, agent, self, enabled_domains=('scheduler',))
        class TestStore(SqliteRuntimeStore):
            async def wait_session_turn(store, run_id):
                if run_gate is not None:
                    record = await store.get(run_id)
                    if record.session_id.startswith('scheduled-operation:'):
                        await run_gate(run_id)

        self.store = TestStore(self.path / 'runtime.sqlite')
        self.runtime = Runtime(RuntimeSettings('agent', self.path),
                               RuntimeServices(self.store, SimpleNamespace(execute=AsyncMock()), policy, catalog, delegations=self),
                               modules=(self.runner, self.automations))
        await self.runtime.start()

    async def fire(self, *, policy=None):
        definition, = await self.fire_many(1, policy=policy)
        return definition

    async def fire_many(self, count, *, policy=None):
        definitions = [await self.db.add_task('Approved recurrence', '0 9 * * *', REVISION, next_run=time.time() - 1,
                                             execution_policy=policy)
                       for _ in range(count)]
        await self.automations.drain()
        return definitions

    async def close(self):
        await self.runtime.close()
        await self.db.close()

    async def projection(self, definition, status):
        async with asyncio.timeout(5):
            while True:
                rows = await self.db.list_task_runs(definition)
                if rows and rows[0]['status'] == status:
                    return rows[0]
                await asyncio.sleep(.01)


async def test_same_occurrence_resumes_checkpoint_after_restart(tmp_path):
    host = Host(tmp_path)
    await host.start()
    try:
        definition = await host.fire()
        await asyncio.wait_for(host.reading.wait(), 5)
        occurrence, = host.captures
        assert occurrence.definition_id == definition
        assert len(host.effects) == 1
        await host.runtime.close()
        assert await host.db.reap_orphan_task_runs() == 0
        assert (await host.db.get_task_run(occurrence.occurrence_id))['status'] == 'running'
        await host.db.close()

        await host.start()
        host.release.set()
        projection = await host.projection(definition, 'success')
        assert projection['id'] == occurrence.occurrence_id
        assert projection['durable_child_run_id'] == occurrence.run_id
        record = await host.store.durable_operation(occurrence.run_id)
        assert record['state'] == 'success' and record['segment'] == 1
        assert len(host.effects) == 1
        assert host.reads == [occurrence.parent_run_id, occurrence.parent_run_id]
        assert host.captures == [occurrence]
        assert len(host.parent_requests) == 1
        host.infer.assert_not_awaited()
        host.capture.assert_not_awaited()
    finally:
        await host.close()


@pytest.mark.parametrize('restart', [False, True])
async def test_stop_fences_only_the_requested_scheduled_child(tmp_path, restart):
    host = Host(tmp_path)
    await host.start()
    try:
        first, second = await host.fire_many(2)
        await host.projection(first, 'running')
        async with asyncio.timeout(5):
            while len(host.reads) < 2:
                await asyncio.sleep(.01)
        target = next(item for item in host.captures if item.definition_id == first)
        other = next(item for item in host.captures if item.definition_id == second)
        assert await host.automations.cancel_runs('scheduled_task', first, [other.occurrence_id]) == []
        if restart:
            await host.runtime.close()
            assert await host.db.flag_automation_runs_cancelling('scheduled_task', first, [target.occurrence_id]) == [target.occurrence_id]
            assert await host.db.reap_orphan_task_runs() == 0
            await host.start()
        else:
            assert await host.automations.cancel_runs('scheduled_task', first, [target.occurrence_id]) == [target.occurrence_id]
        await host.projection(first, 'cancelled')
        assert (await host.store.durable_operation(target.run_id))['state'] == 'cancelled'
        assert (await host.store.durable_operation(other.run_id))['state'] == 'active'
        host.release.set()
        await host.projection(second, 'success')
        assert len(host.effects) == 2
        assert host.reads.count(target.parent_run_id) == 1
        host.infer.assert_not_awaited()
    finally:
        await host.close()


async def test_untrusted_stale_and_cross_occurrence_requests_cannot_admit(tmp_path):
    host = Host(tmp_path)
    failures = []

    async def handler(occurrence):
        exact = occurrence.request('{"kind":"records"}', revision=REVISION)
        async def nested():
            assert current_scheduled_occurrence() is None
            with pytest.raises(PermissionError, match='live scheduler'):
                await host.runner.run_scheduled(exact, revision=REVISION)
        await asyncio.create_task(nested())
        with pytest.raises(PermissionError, match='exact occurrence'):
            await host.runner.run_scheduled(replace(exact, run_id='another-child'), revision=REVISION)
        with pytest.raises(PermissionError, match='exact occurrence'):
            await host.runner.run_scheduled(replace(exact, model_ref='other-model'), revision=REVISION)
        stale = 'b' * 64
        with pytest.raises(PermissionError, match='approval mismatch'):
            await host.runner.run_scheduled(occurrence.request(exact.input, revision=stale), revision=stale)
        failures.append(occurrence)
        raise PermissionError('All requests rejected')

    host.handler = handler
    await host.start()
    try:
        definition = await host.fire()
        await host.projection(definition, 'failed')
        occurrence, = failures
        request, context = host.parent_requests[0]
        arbitrary = replace(request, run_id='ordinary', input='{"kind":"records"}')
        with pytest.raises(PermissionError, match='interactive authority'):
            await host.runner.submit(arbitrary, context)
        with pytest.raises(PermissionError, match='live scheduler'):
            await host.runner.run_scheduled(occurrence.request(arbitrary.input, revision=REVISION), revision=REVISION)
        assert await host.store.durable_operation(occurrence.run_id) is None
        assert not host.effects and not host.captures
        host.infer.assert_not_awaited()
        host.capture.assert_not_awaited()
    finally:
        await host.close()


async def test_no_model_and_immutable_same_occurrence_replay(tmp_path):
    host = Host(tmp_path)
    results = []

    async def handler(occurrence):
        exact = occurrence.request('{"kind":"model"}', revision=REVISION)
        first = await host.runner.run_scheduled(exact, revision=REVISION)
        again = await host.runner.run_scheduled(exact, revision=REVISION)
        assert first == again
        mismatch = occurrence.request('{"kind":"records"}', revision=REVISION)
        with pytest.raises(IdempotencyConflict):
            await host.runner.run_scheduled(mismatch, revision=REVISION)
        results.append(first.status)

    host.handler = handler
    await host.start()
    try:
        definition = await host.fire()
        await host.projection(definition, 'failed')
        await host.automations.settle()
        assert results == ['failed']
        assert len(host.captures) == 1 and not host.effects
        host.infer.assert_not_awaited()
    finally:
        await host.close()


async def test_live_occurrence_without_explicit_child_grant_port_fails(tmp_path):
    host = Host(tmp_path)
    await host.start(enabled=False)
    try:
        definition = await host.fire()
        projection = await host.projection(definition, 'failed')
        assert projection['durable_child_run_id'] is None
        assert 'host grant port' in projection['error']
        assert not host.captures and not host.effects
        host.infer.assert_not_awaited()
        host.capture.assert_not_awaited()
    finally:
        await host.close()


async def test_revoked_grant_never_executes_a_restarted_segment(tmp_path):
    host = Host(tmp_path)
    await host.start()
    try:
        definition = await host.fire()
        await asyncio.wait_for(host.reading.wait(), 5)
        occurrence, = host.captures
        await host.runtime.close()
        del host.grants['approved-child-' + occurrence.run_id]
        await host.start()
        host.release.set()
        await host.projection(definition, 'failed')
        record = await host.store.durable_operation(occurrence.run_id)
        assert record['state'] == 'revoked' and record['segment'] == 0
        assert len(host.effects) == 1 and len(host.reads) == 1
        host.infer.assert_not_awaited()
    finally:
        await host.close()


async def test_withdrawn_queued_segment_readmits_same_origin_without_fresh_grant(tmp_path):
    host = Host(tmp_path)
    queued = asyncio.Event()

    async def gate(run_id):
        queued.set()
        await asyncio.Future()

    await host.start(run_gate=gate)
    try:
        definition = await host.fire()
        await asyncio.wait_for(queued.wait(), 5)
        occurrence, = host.captures
        assert (await host.store.get(occurrence.run_id)).status == 'queued'
        await host.runtime.close()
        assert not host.effects
        await host.start()
        host.release.set()
        await host.projection(definition, 'success')
        record = await host.store.durable_operation(occurrence.run_id)
        assert record['state'] == 'success' and record['segment'] == 0
        assert len(host.effects) == 1 and host.captures == [occurrence]
        host.infer.assert_not_awaited()
    finally:
        await host.close()


async def test_next_due_occurrence_waits_for_linked_child(tmp_path):
    host = Host(tmp_path)
    await host.start()
    try:
        definition = await host.fire()
        await asyncio.wait_for(host.reading.wait(), 5)
        await host.db.update_task(definition, next_run=time.time() - 1)
        await host.automations.drain()
        assert len(await host.db.list_task_runs(definition)) == 1
        host.release.set()
        await host.projection(definition, 'success')
        await host.automations.drain()
        await host.automations.settle()
        async with asyncio.timeout(5):
            while True:
                rows = await host.db.list_task_runs(definition)
                if len(rows) == 2 and all(row['status'] == 'success' for row in rows):
                    break
                await asyncio.sleep(.01)
        assert len({item.run_id for item in host.captures}) == len(set(host.effects)) == 2
        for request, _ in host.parent_requests:
            assert (await host.store.get(request.run_id)).status == 'success'
        host.infer.assert_not_awaited()
    finally:
        await host.close()


async def test_stop_does_not_cancel_unrelated_ledger_run_with_colliding_id(tmp_path):
    host = Host(tmp_path)
    collision = asyncio.Event()
    unrelated_started = asyncio.Event()
    origin = []

    async def capture_occurrence(occurrence, parent, request, context, **binding):
        unrelated = replace(context, session_id='other-session', delegation_id='other-grant', parent_run_id=None)
        host.grants[unrelated.delegation_id] = unrelated
        segment = OperationContinuation(request.run_id, 'other-operation', 1, time.time() + 60, 60, 1)
        other = OperationRunRequest(request.run_id, unrelated.session_id, 'other-key', '{}', continuation=segment)

        async def execute(request, context, runtime):
            unrelated_started.set()
            await asyncio.Future()

        await host.runtime.execute_operation(other, unrelated, SimpleNamespace(execute=execute))
        origin.append(occurrence)
        collision.set()
        await asyncio.Future()

    host.capture_occurrence = capture_occurrence
    await host.start()
    try:
        definition = await host.fire()
        await asyncio.wait_for(collision.wait(), 5)
        await asyncio.wait_for(unrelated_started.wait(), 5)
        occurrence, = origin
        assert await host.automations.cancel_runs('scheduled_task', definition, [occurrence.occurrence_id]) == [occurrence.occurrence_id]
        await host.projection(definition, 'cancelled')
        unrelated = await host.store.get(occurrence.run_id)
        assert unrelated.status == 'running' and not unrelated.cancel_requested
        assert (await host.store.durable_operation(occurrence.run_id))['state'] == 'active'
        assert not host.effects
    finally:
        await host.close()


async def test_restarted_child_preserves_scheduler_tool_narrowing(tmp_path):
    host = Host(tmp_path)

    async def handler(occurrence):
        request = occurrence.request('{"kind":"restricted"}', revision=REVISION)
        return await host.runner.run_scheduled(request, revision=REVISION)

    host.handler = handler
    await host.start()
    try:
        definition = await host.fire(policy={'allowed_tool_families': ['records']})
        await asyncio.wait_for(host.reading.wait(), 5)
        occurrence, = host.captures
        await host.runtime.close()
        await host.start()
        host.release.set()
        await host.projection(definition, 'failed')
        record = await host.store.durable_operation(occurrence.run_id)
        assert record['state'] == 'failed' and record['segment'] == 1
        assert len(host.effects) == 1 and host.reads == [occurrence.parent_run_id, occurrence.parent_run_id]
        host.infer.assert_not_awaited()
    finally:
        await host.close()
