"""Delegated continuation of registered operations through the runtime ledger."""
from __future__ import annotations

import asyncio
from dataclasses import dataclass, replace
import math
import logging
import time
from types import MappingProxyType
from typing import Any, Mapping, Protocol
from uuid import NAMESPACE_URL, uuid5

from .contracts import WITHDRAWN_BEFORE_START, ExecutionContext, ResourceRef, RunEvent, RunEventPage, RunFinalAnswer, RunRecord, RunRequest
from .operations import (
    PARKED, STARTED, CompleteOperation, OperationError, OperationInvocation, OperationState, StagedOperation,
    ParallelSteps, _STAGES, _check_requirements, _continues_safely, _digest, _resume, _step_digest,
    resolve_operation, run_operation, signal_value,
)
from .operation_requirements import OperationResumeOptions, OperationSignal, REQUIREMENT_IDENTITY_FIELDS, requirements_fingerprint


def _withdrawn(record) -> bool:
    """A segment that a closing or lost runtime accepted and never started. Nobody cancelled it."""
    return (record.status == 'cancelled' and not record.cancel_requested and isinstance(record.output, dict)
            and record.output.get('reason') == WITHDRAWN_BEFORE_START['reason'])


class _RecoveryUnavailable(Exception):
    def __init__(self, reason):
        self.reason = reason


@dataclass(frozen=True, slots=True)
class OperationHandoff(OperationInvocation):
    """Explicit host selection of an existing legacy checkpoint for delegation."""

    def __post_init__(self):
        if not self.resume_run_id:
            raise ValueError('A handoff requires its source run')


@dataclass(frozen=True, slots=True)
class DurableOperationPolicy:
    lifetime_seconds: float = 86400
    segment_seconds: float = 21600
    max_segments: int = 8

    def __post_init__(self):
        if (isinstance(self.max_segments, bool) or not isinstance(self.max_segments, int)
                or not 1 <= self.max_segments <= 8):
            raise ValueError('An operation requires one to eight execution segments')
        for value, maximum in ((self.lifetime_seconds, 172800), (self.segment_seconds, 21600)):
            if (isinstance(value, bool) or not isinstance(value, (int, float))
                    or not math.isfinite(value) or not 0.1 <= value <= maximum):
                raise ValueError('Operation lifetime and segment duration must be bounded')


@dataclass(frozen=True, slots=True)
class OperationContinuation:
    origin_run_id: str
    name: str
    version: int
    expires_at: float
    segment_seconds: float
    max_segments: int
    segment: int = 0
    previous_run_id: str | None = None
    requested_deadline_seconds: float | None = None
    handoff_run_id: str | None = None
    checkpoint_origin_run_id: str | None = None

    def __post_init__(self):
        if (not self.origin_run_id or not self.name or type(self.version) is not int or self.version < 1
                or not math.isfinite(self.expires_at) or self.expires_at <= 0
                or type(self.segment) is not int or not 0 <= self.segment < self.max_segments
                or bool(self.previous_run_id) != bool(self.segment)
                or bool(self.handoff_run_id) != bool(self.checkpoint_origin_run_id)):
            raise ValueError('Invalid operation continuation')
        DurableOperationPolicy(segment_seconds=self.segment_seconds, max_segments=self.max_segments)


@dataclass(frozen=True, slots=True)
class OperationRunRequest(RunRequest):
    continuation: OperationContinuation | None = None

    def __post_init__(self):
        RunRequest.__post_init__(self)
        if not isinstance(self.continuation, OperationContinuation) or self.steer_run_id is not None:
            raise ValueError('An operation segment requires its continuation descriptor')
        if self.continuation.segment == 0 and self.continuation.origin_run_id != self.run_id:
            raise ValueError('The initial operation segment must own its origin')


@dataclass(frozen=True, slots=True)
class DurableRunRecord(RunRecord):
    origin_run_id: str = ''
    segment_run_id: str = ''
    segment: int = 0


@dataclass(frozen=True, slots=True)
class OperationGrant:
    id: str
    expires_at: float

    def __post_init__(self):
        if (not isinstance(self.id, str) or not self.id or len(self.id) > 300
                or not math.isfinite(self.expires_at) or self.expires_at <= 0):
            raise ValueError('A captured operation grant requires its fixed expiry')


class OperationDelegation(Protocol):
    async def capture(self, request: RunRequest, context: ExecutionContext, *, operation_name: str,
                      operation_version: int, input_digest: str, expires_at: float,
                      handoff_run_id: str | None = None) -> OperationGrant:
        """Capture an idempotent durable grant under the current interactive authority."""
        ...


class DurableOperationResumeStore(Protocol):
    """Optional atomic recovery port; records contain IDs, state and a digest only."""

    async def operation_resume(self, origin_run_id: str, idempotency_key: str) -> Mapping[str, Any] | None: ...

    async def pending_operation_resume(self, origin_run_id: str, source_run_id: str) -> Mapping[str, Any] | None: ...

    async def operation_resume_for_source(self, origin_run_id: str, source_run_id: str) -> Mapping[str, Any] | None: ...

    async def request_operation_resume(self, origin_run_id: str, source_run_id: str,
                                       idempotency_key: str, fingerprint: str, *, now: float,
                                       requirements: Mapping[str, Any] | None = None) -> Mapping[str, Any]:
        """Rearm one failed or proof-qualified completed segment, within its original budget.

        Exact origin/key/fingerprint replay returns its immutable ticket. A
        competing key for the same source, cancellation, revocation, expiry or
        exhausted segment limit cannot admit a new segment. Admission consumes
        a pending ticket in the same transaction as the original segment CAS.
        """
        ...


class _SegmentExecutor:
    def __init__(self, runner):
        self.runner = runner

    async def execute(self, request, context, runtime):
        descriptor = request.continuation
        operation = self.runner.definition(descriptor)
        selected = await resolve_operation(self.runner.resolve_operation, request, context)
        if (selected is None or selected.name != operation.name
                or selected.resume_run_id != descriptor.handoff_run_id):
            raise PermissionError('The admitted operation is no longer selected')
        previous = descriptor.previous_run_id or descriptor.handoff_run_id
        invocation = (OperationInvocation(operation.name, inputs=selected.inputs, resume_run_id=previous)
                      if previous else selected)
        return await run_operation(runtime, request, context, operation, invocation,
                                   self.runner.resolve_operation, self.runner.operation_inference,
                                   definition_provider=lambda: self.runner.definition(descriptor),
                                   now=self.runner.now)


class DurableOperationRunner:
    def __init__(self, *, operations, resolve_operation, delegation: OperationDelegation,
                 operation_inference=None, policy=None, poll_seconds=5, now=time.time):
        definitions = tuple(operations)
        if not definitions or any(not isinstance(operation, StagedOperation) for operation in definitions):
            raise TypeError('The runner requires registered staged operation definitions')
        self.operations = {operation.name: operation for operation in definitions}
        if len(self.operations) != len(definitions):
            raise ValueError('Operation names must be unique')
        self.resolve_operation = resolve_operation
        self.delegation = delegation
        self.operation_inference = operation_inference
        self.policy = policy or DurableOperationPolicy()
        if not isinstance(self.policy, DurableOperationPolicy):
            raise TypeError('The runner requires a durable operation policy')
        if not callable(resolve_operation) or not 0.01 <= poll_seconds <= 60:
            raise ValueError('The runner requires a selector and bounded observation interval')
        self.poll_seconds, self.now = poll_seconds, now
        self.runtime = None
        self._lock = asyncio.Lock()
        self._task = None
        self._stopping = False
        self._executor = _SegmentExecutor(self)

    def definition(self, descriptor):
        operation = self.operations.get(descriptor.name)
        if operation is None or operation.version != descriptor.version:
            raise PermissionError('The registered operation definition changed')
        return operation

    async def start(self, runtime):
        if self.runtime is not None:
            raise RuntimeError('The operation runner is already bound')
        for method in ('durable_operation', 'durable_operations', 'stop_durable_operation', 'durable_operation_events'):
            if not callable(getattr(runtime.services.store, method, None)):
                raise TypeError('The runtime store does not support durable operation continuation')
        self.runtime = runtime
        self._stopping = False
        self._task = asyncio.create_task(self._observe(), name='openagent-operation-continuations')

    async def close(self):
        self._stopping = True
        if self._task is not None:
            self._task.cancel()
            await asyncio.gather(self._task, return_exceptions=True)
            self._task = None

    async def _observe(self):
        store = self.runtime.services.store
        observe = getattr(store, "observe_operations", None)
        if observe:
            with observe() as changed:
                while not self._stopping:
                    changed.clear()
                    try:
                        await self.tick()
                        timeout = min(60, max(self.poll_seconds, await store.operation_delay(self.now())))
                        try:
                            async with asyncio.timeout(timeout):
                                await changed.wait()
                        except TimeoutError:
                            pass
                    except Exception:
                        logging.getLogger(__name__).warning("Durable operation observation will retry")
                        await asyncio.sleep(self.poll_seconds)
        while not self._stopping:
            await asyncio.sleep(self.poll_seconds)
            try:
                await self.tick()
            except Exception:
                logging.getLogger(__name__).warning('Durable operation observation will retry')

    @staticmethod
    def _context(accepted, agent_id):
        return ExecutionContext(accepted.author, accepted.initiator, accepted.authority,
                                accepted.request.session_id, agent_id, accepted.audience, accepted.scopes,
                                accepted.delegation_id, (), None, accepted.parent_run_id, accepted.deferred)

    async def _existing_origin(self, request, context, *, include_cancelled=False):
        existing = await self.runtime.services.store.durable_operation(request.run_id)
        if existing is None:
            if not include_cancelled:
                return None
            record = await self.runtime.services.store.get(request.run_id)
            if (record is not None and record.cancel_requested and record.status == 'cancelled'
                    and not record.request_digest and record.tenant_id == context.tenant_id
                    and record.session_id == context.session_id):
                return await self.runtime.get_run(request.run_id, context)
            return None
        accepted = await self.runtime.accepted_request(request.run_id, context)
        # An origin is stored as its delegated segment. Compare its original
        # request and interactive authority, never an ordinary-run fingerprint.
        original = RunRequest(**{field: getattr(accepted.request, field) for field in RunRequest.__dataclass_fields__})
        original = replace(original, deadline_seconds=accepted.request.continuation.requested_deadline_seconds)
        fields = ('author', 'initiator', 'authority', 'session_id', 'agent_id', 'audience', 'scopes', 'parent_run_id')
        restored = self._context(accepted, self.runtime.settings.agent_id)
        if original != request or any(getattr(context, field) != getattr(restored, field) for field in fields):
            from .contracts import IdempotencyConflict
            raise IdempotencyConflict('The operation origin belongs to another request or authority')
        return await self.get_run(request.run_id, context)

    async def submit(self, request, context, *, policy=None, defer_unready=False):
        if isinstance(request, OperationRunRequest):
            raise ValueError('Continuation descriptors are created by the operation runner')
        selected = await resolve_operation(self.resolve_operation, request, context)
        handoff = isinstance(selected, OperationHandoff)
        if selected is None or selected.resume_run_id is not None and not handoff:
            return await self.runtime.submit(request, context, defer_unready=defer_unready)
        operation = self.operations.get(selected.name)
        if operation is None or context.deferred or context.delegation_id or request.steer_run_id:
            raise PermissionError('A new durable operation requires its interactive authority')
        await self.runtime.authorize(context, 'operation.continue',
                                     ResourceRef('session', context.tenant_id, context.session_id), audience=context.audience)
        chosen = policy or self.policy
        async with self._lock:
            existing = await self._existing_origin(request, context, include_cancelled=defer_unready)
            if existing is not None:
                return existing
            checkpoint_origin = None
            if handoff:
                await self.runtime.authorize(context, 'operation.handoff',
                                             ResourceRef('session', context.tenant_id, context.session_id), audience=context.audience)
                source = await self.runtime.get_run(selected.resume_run_id, context)
                accepted = await self.runtime.accepted_request(source.run_id, context)
                fields = ('author', 'initiator', 'authority', 'session_id', 'agent_id', 'audience', 'scopes', 'parent_run_id')
                restored = self._context(accepted, self.runtime.settings.agent_id)
                events = await self.runtime.services.store.operation_events(source.run_id)
                if (source.status not in {'timed_out', 'interrupted'}
                        or accepted.deferred or accepted.delegation_id
                        or isinstance(accepted.request, OperationRunRequest)
                        or any(getattr(context, field) != getattr(restored, field) for field in fields)
                        or not events or events[0].kind != STARTED
                        or events[0].payload.get('name') != operation.name
                        or events[0].payload.get('version') != operation.version):
                    raise PermissionError('The handoff checkpoint does not match this interactive authority and operation')
                try:
                    checkpoint_origin, inputs, _, _, _ = await _resume(
                        self.runtime, self.runtime.services.store, request, context, operation,
                        OperationInvocation(operation.name, inputs=selected.inputs, resume_run_id=source.run_id),
                        self.resolve_operation,
                    )
                except OperationError:
                    raise PermissionError('The handoff checkpoint does not match its canonical operation inputs') from None
                selected = replace(selected, inputs=inputs)
            if defer_unready:
                delay = await self.runtime.admission_readiness_delay(request, context)
                previous = await self._existing_origin(request, context, include_cancelled=True)
                if previous is not None:
                    return previous
                if delay is not None:
                    from .contracts import RunAdmissionPending
                    raise RunAdmissionPending(delay)
                await self.runtime.authorize(context, 'operation.continue',
                                             ResourceRef('session', context.tenant_id, context.session_id), audience=context.audience)
                if handoff:
                    await self.runtime.authorize(context, 'operation.handoff',
                                                 ResourceRef('session', context.tenant_id, context.session_id), audience=context.audience)
            expires = self.now() + chosen.lifetime_seconds
            binding = {'operation_name': operation.name, 'operation_version': operation.version,
                       'input_digest': _digest(selected.inputs), 'expires_at': expires}
            if handoff:
                binding['handoff_run_id'] = selected.resume_run_id
            grant = await self.delegation.capture(request, context, **binding)
            if not isinstance(grant, OperationGrant) or not self.now() < grant.expires_at <= expires:
                raise PermissionError('The host did not capture a durable operation delegation')
            delegated = replace(context, deferred=True, delegation_id=grant.id, capabilities=(), ingress_id=None)
            descriptor = OperationContinuation(request.run_id, operation.name, operation.version, grant.expires_at,
                                               chosen.segment_seconds, chosen.max_segments,
                                               requested_deadline_seconds=request.deadline_seconds,
                                               handoff_run_id=selected.resume_run_id if handoff else None,
                                               checkpoint_origin_run_id=checkpoint_origin)
            segment = OperationRunRequest(request.run_id, request.session_id, request.idempotency_key, request.input,
                                          min(chosen.segment_seconds, grant.expires_at-self.now()), request.attachments,
                                          request.model_ref, continuation=descriptor)
            return await self.runtime.execute_operation(segment, delegated, self._executor)

    async def _recovery_authority(self, run_id, context, *, invalidate=False):
        if context.deferred or context.delegation_id:
            raise PermissionError('Recovery requires the original interactive authority')
        row = await self.runtime.services.store.durable_operation(run_id)
        if row is None or row['origin_run_id'] != run_id:
            raise PermissionError('Recovery requires the exact logical operation origin')
        accepted = await self.runtime.accepted_request(run_id, context)
        restored = self._context(accepted, self.runtime.settings.agent_id)
        if any(getattr(context, key) != getattr(restored, key) for key in REQUIREMENT_IDENTITY_FIELDS):
            raise PermissionError('The operation belongs to another interactive authority')
        session = ResourceRef('session', context.tenant_id, context.session_id)
        await self.runtime.authorize(context, 'operation.continue', session, audience=context.audience)
        # This read-only check deliberately never writes a revocation tombstone.
        try:
            await self.runtime.authorize(restored, 'operation.continue', session, audience=restored.audience)
        except PermissionError:
            if invalidate:
                source = await self.runtime.services.store.accepted_request(row['current_run_id'])
                definition = self.operations.get(source.request.continuation.name)
                pending = await self.runtime.services.store.pending_operation_resume(run_id, row['current_run_id'])
                completed = bool(definition and definition.completed_resume_revision is not None
                                 or pending and pending.get('requirements'))
                await self.runtime.services.store.stop_durable_operation(run_id, 'revoked',
                    **({'completed_requirements': True} if completed else {}))
            raise
        return row, session

    async def _recovery_plan(self, row, context, session, *, requirements):
        current = await self.runtime.get_run(row['current_run_id'], context)
        allowed = {'active', 'success'} if requirements else {'active', 'failed'}
        if row['state'] not in allowed or current.cancel_requested:
            raise _RecoveryUnavailable('not_terminal')
        if current.status != ('success' if requirements else 'failed'):
            raise _RecoveryUnavailable('not_terminal')
        source = await self.runtime.accepted_request(current.run_id, context)
        descriptor = source.request.continuation
        remaining = descriptor.expires_at - self.now()
        if remaining <= 0:
            raise _RecoveryUnavailable('expired')
        if row['segment'] + 1 >= descriptor.max_segments:
            raise _RecoveryUnavailable('segment_limit')
        operation = self.definition(descriptor)
        if requirements and operation.completed_resume_revision is None:
            raise _RecoveryUnavailable('not_opted_in')
        delegated = self._context(source, self.runtime.settings.agent_id)
        await self.runtime.authorize(delegated, 'operation.continue', session, audience=delegated.audience)
        selected = await resolve_operation(self.resolve_operation, source.request, delegated)
        if selected is None or selected.name != operation.name or selected.resume_run_id != descriptor.handoff_run_id:
            raise _RecoveryUnavailable('definition_unavailable')
        next_request = self._next_request(row, source, remaining)
        requirement_plans = []
        try:
            origin, inputs, started, results, result_ids = await _resume(
                self.runtime, self.runtime.services.store, next_request, delegated, operation,
                OperationInvocation(operation.name, inputs=selected.inputs, resume_run_id=current.run_id),
                self.resolve_operation, completed_source=current.run_id if requirements else None,
                requirement_plans=requirement_plans)
        except OperationError:
            raise _RecoveryUnavailable('unsafe_checkpoint') from None
        state = OperationState(origin, next_request.run_id, next_request.session_id,
                               MappingProxyType(inputs), MappingProxyType(results), MappingProxyType(result_ids))
        step = operation.next_step(state)
        try:
            _check_requirements(operation, step, started, results, requirement_plans)
        except OperationError:
            raise _RecoveryUnavailable('requirements_changed') from None
        if requirements:
            if set(started) - set(results):
                raise _RecoveryUnavailable('unsafe_checkpoint')
            if isinstance(step, CompleteOperation) or getattr(step, 'key', None) in results:
                raise _RecoveryUnavailable('requirements_unchanged')
            if not isinstance(step, _STAGES):
                raise _RecoveryUnavailable('unsafe_checkpoint')
        elif not _continues_safely(step, started, results):
            raise _RecoveryUnavailable('unsafe_checkpoint')
        return current, source, delegated, operation, inputs, step

    async def resume_options(self, run_id, context):
        if any(not callable(getattr(self.runtime.services.store, name, None)) for name in (
                'operation_resume', 'pending_operation_resume', 'operation_resume_for_source', 'request_operation_resume')):
            raise ValueError('This store does not support requirements recovery discovery')
        row, session = await self._recovery_authority(run_id, context)
        logical = await self.get_run(run_id, context)
        base = dict(origin_run_id=run_id, segment_run_id=logical.segment_run_id,
                    tenant_id=logical.tenant_id, session_id=logical.session_id, status=logical.status)
        pending = await self.runtime.services.store.pending_operation_resume(run_id, row['current_run_id'])
        if pending:
            proof = pending.get('requirements')
            return OperationResumeOptions(**base, eligible=False, intent='requirements' if proof else 'failed',
                                          requirements_revision=proof['revision'] if proof else None,
                                          reason='resume_pending')
        if logical.status not in {'success', 'failed'}:
            return OperationResumeOptions(**base, eligible=False, reason='not_terminal')
        intent = 'requirements' if logical.status == 'success' else 'failed'
        try:
            plan = await self._recovery_plan(row, context, session, requirements=intent == 'requirements')
        except _RecoveryUnavailable as error:
            return OperationResumeOptions(**base, eligible=False, reason=error.reason)
        return OperationResumeOptions(**base, eligible=True, intent=intent,
            requirements_revision=plan[3].completed_resume_revision if intent == 'requirements' else None)

    async def _resume_requirements(self, run_id, context, *, idempotency_key,
                                   expected_segment_run_id, requirements_revision):
        from .contracts import IdempotencyConflict
        store = self.runtime.services.store
        async with self._lock:
            row, session = await self._recovery_authority(run_id, context, invalidate=True)
            previous = await store.operation_resume(run_id, idempotency_key)
            if previous is not None:
                proof = previous.get('requirements')
                if (not proof or previous['source_run_id'] != expected_segment_run_id
                        or proof['revision'] != requirements_revision
                        or previous['fingerprint'] != requirements_fingerprint(
                            run_id, expected_segment_run_id, idempotency_key, proof)):
                    raise IdempotencyConflict('Recovery key belongs to another requirements request')
                if row['state'] in {'cancelled', 'revoked', 'expired', 'exhausted'}:
                    raise PermissionError('The original continuation authority is closed')
                return await self.get_run(run_id, context)
            if row['current_run_id'] != expected_segment_run_id:
                raise IdempotencyConflict('The requirements source changed')
            try:
                current, source, delegated, operation, inputs, step = await self._recovery_plan(
                    row, context, session, requirements=True)
            except _RecoveryUnavailable as error:
                raise IdempotencyConflict(error.reason) from None
            if operation.completed_resume_revision != requirements_revision:
                raise IdempotencyConflict('The requirements revision changed')
            proof = dict(version=1, revision=requirements_revision, source_output_digest=_digest(current.output),
                         input_digest=_digest(inputs), next_step_key=step.key, next_step_digest=_step_digest(step),
                         authority_digest=_digest({key: delegated.snapshot()[key] for key in REQUIREMENT_IDENTITY_FIELDS}))
            fingerprint = requirements_fingerprint(run_id, current.run_id, idempotency_key, proof)
            await self.runtime.authorize(context, 'operation.continue', session, audience=context.audience)
            await self._authorize_recovery_delegation(run_id, delegated, session, completed_requirements=True)
            await store.request_operation_resume(run_id, current.run_id, idempotency_key, fingerprint,
                                                 now=self.now(), requirements=proof)
            return await self.get_run(run_id, context)

    async def resume(self, run_id, context, *, idempotency_key, intent=None,
                     expected_segment_run_id=None, requirements_revision=None):
        """Authorize one new segment of the same failed logical operation.

        This never grants a new lifetime or delegation and never rewrites a
        failed physical receipt. Reconcile an uncertain response with the exact
        same key; a competing key cannot claim the same source checkpoint.
        """
        if (context.deferred or context.delegation_id or not isinstance(idempotency_key, str)
                or not idempotency_key or len(idempotency_key) > 300):
            raise PermissionError('Failed operation recovery requires its interactive authority')
        store = self.runtime.services.store
        required = ('operation_resume', 'pending_operation_resume', 'request_operation_resume')
        if intent == 'requirements':
            required += ('operation_resume_for_source',)
        if any(not callable(getattr(store, name, None)) for name in required):
            raise ValueError('This store does not support operation recovery')
        if intent == 'requirements':
            if not expected_segment_run_id or not requirements_revision:
                raise ValueError('Requirements recovery needs its source and revision')
            return await self._resume_requirements(run_id, context, idempotency_key=idempotency_key,
                expected_segment_run_id=expected_segment_run_id, requirements_revision=requirements_revision)
        if intent not in {None, 'failed'} or requirements_revision is not None:
            raise ValueError('Invalid recovery intent')
        async with self._lock:
            row = await store.durable_operation(run_id)
            if row is None or row['origin_run_id'] != run_id:
                raise PermissionError('Recovery requires the exact logical operation origin')
            accepted = await self.runtime.accepted_request(run_id, context)
            restored = self._context(accepted, self.runtime.settings.agent_id)
            fields = ('author', 'initiator', 'authority', 'session_id', 'agent_id', 'audience', 'scopes', 'parent_run_id')
            if any(getattr(context, key) != getattr(restored, key) for key in fields):
                raise PermissionError('The operation belongs to another interactive authority')
            session = ResourceRef('session', context.tenant_id, context.session_id)
            await self.runtime.authorize(context, 'operation.continue', session, audience=context.audience)
            await self._authorize_recovery_delegation(run_id, restored, session)
            fingerprint = _digest(['failed-operation-resume', run_id, idempotency_key,
                                   {key: context.snapshot()[key] for key in fields}])
            previous = await store.operation_resume(run_id, idempotency_key)
            if previous is not None:
                from .contracts import IdempotencyConflict
                if (previous['fingerprint'] != fingerprint
                        or expected_segment_run_id is not None and previous['source_run_id'] != expected_segment_run_id):
                    raise IdempotencyConflict('Recovery key belongs to another authority')
                return await self.get_run(run_id, context)
            current = await self.runtime.get_run(row['current_run_id'], context)
            if expected_segment_run_id is not None and current.run_id != expected_segment_run_id:
                from .contracts import IdempotencyConflict
                raise IdempotencyConflict('The failed source changed')
            if row['state'] not in {'active', 'failed'} or current.status != 'failed' or current.cancel_requested:
                raise PermissionError('Only a non-cancelled failed operation can be recovered')
            source = await self.runtime.accepted_request(current.run_id, context)
            descriptor = source.request.continuation
            remaining = descriptor.expires_at - self.now()
            if remaining <= 0 or row['segment'] + 1 >= descriptor.max_segments:
                raise PermissionError('The original operation continuation budget expired')
            operation = self.definition(descriptor)
            delegated = self._context(source, self.runtime.settings.agent_id)
            await self._authorize_recovery_delegation(run_id, delegated, session)
            selected = await resolve_operation(self.resolve_operation, source.request, delegated)
            if selected is None or selected.name != operation.name or selected.resume_run_id != descriptor.handoff_run_id:
                raise PermissionError('The original operation selection changed')
            next_request = self._next_request(row, source, remaining)
            requirement_plans = []
            origin, inputs, started, results, result_ids = await _resume(
                self.runtime, store, next_request, delegated, operation,
                OperationInvocation(operation.name, inputs=selected.inputs, resume_run_id=current.run_id),
                self.resolve_operation, requirement_plans=requirement_plans)
            state = OperationState(origin, next_request.run_id, next_request.session_id,
                                   MappingProxyType(inputs), MappingProxyType(results), MappingProxyType(result_ids))
            step = operation.next_step(state)
            try:
                _check_requirements(operation, step, started, results, requirement_plans)
            except OperationError:
                from .contracts import IdempotencyConflict
                raise IdempotencyConflict('Reserved requirements changed') from None
            if not _continues_safely(step, started, results):
                if isinstance(step, CompleteOperation):
                    raise PermissionError('A failed intent cannot be skipped to declare completion')
                if not isinstance(step, (*_STAGES, ParallelSteps)) or getattr(step, 'key', None) in results:
                    raise PermissionError('The failed checkpoint no longer selects a valid next stage')
                raise PermissionError('The failed checkpoint contains an unconfirmed non-repeatable effect')
            # Authorization is checked again after definition/checkpoint reads;
            # the store atomically fences cancel, competing requests and limits.
            await self.runtime.authorize(context, 'operation.continue', session, audience=context.audience)
            await self._authorize_recovery_delegation(run_id, delegated, session)
            await store.request_operation_resume(run_id, current.run_id, idempotency_key, fingerprint, now=self.now())
            return await self.get_run(run_id, context)

    async def signal(self, run_id, key, value, context) -> OperationSignal:
        """Record one declared external event, exactly once, and wake its operation.

        The host authorizes `operation.signal` separately from reading or
        continuing. An event may arrive before the operation reaches its wait.
        It grants no lifetime: continuation still validates the original
        delegation and its fixed expiry before any stage runs.
        """
        store = self.runtime.services.store
        if any(not callable(getattr(store, name, None)) for name in ('operation_signals', 'record_operation_signal')):
            raise ValueError('This store does not support operation signals')
        await self.runtime.get_run(run_id, context)
        await self.runtime.authorize(context, 'operation.signal',
                                     ResourceRef('session', context.tenant_id, context.session_id), audience=context.audience)
        row = await store.durable_operation(run_id)
        if row is None or row['origin_run_id'] != run_id:
            raise LookupError(run_id)
        accepted = await store.accepted_request(run_id)
        operation = self.definition(accepted.request.continuation)
        if key not in operation.signals:
            return OperationSignal(run_id, str(key)[:120], 'not_found')
        try:
            value = signal_value(operation, key, value)
        except (ValueError, TypeError, RecursionError, OperationError):
            return OperationSignal(run_id, key, 'invalid')
        event = (await store.operation_signals(run_id)).get(key)
        if event is None:
            current = await store.get(row['current_run_id'])
            now, deadline = self.now(), self._parked(current).get(key)
            if (row['state'] != 'active' or current.cancel_requested
                    or current.terminal and current.status not in {'timed_out', 'interrupted'} and not _withdrawn(current)
                    or now >= accepted.request.continuation.expires_at or deadline is not None and now >= deadline):
                return OperationSignal(run_id, key, 'closed')
            event, created = await store.record_operation_signal(
                run_id, key, {'status': 'delivered', 'output': value, 'at': now, 'sender': context.initiator.key})
            if event is None:
                return OperationSignal(run_id, key, 'closed')
            if created:
                return OperationSignal(run_id, key, 'delivered')
        if event['status'] == 'expired':
            return OperationSignal(run_id, key, 'closed')
        return OperationSignal(run_id, key, 'duplicate' if event['output'] == value else 'conflict')

    @staticmethod
    def _parked(record) -> Mapping[str, float]:
        output = record.output if record.terminal else None
        return output['signals'] if isinstance(output, dict) and output.get('reason') == PARKED else {}

    async def _authorize_recovery_delegation(self, origin, context, session, *, completed_requirements=False):
        try:
            await self.runtime.authorize(context, 'operation.continue', session, audience=context.audience)
        except PermissionError:
            # Like automatic continuation, a confirmed rejection of the
            # original delegated authority permanently closes this operation.
            # Interactive caller denial alone must never revoke another run.
            options = {'completed_requirements': True} if completed_requirements else {}
            await self.runtime.services.store.stop_durable_operation(origin, 'revoked', **options)
            raise

    @staticmethod
    def _next_request(row, accepted, remaining):
        descriptor = accepted.request.continuation
        segment = row['segment'] + 1
        next_id = str(uuid5(NAMESPACE_URL, f'openagent-operation:{row["origin_run_id"]}:{segment}'))
        return replace(accepted.request, run_id=next_id,
                       idempotency_key=f'operation:{row["origin_run_id"]}:{segment}',
                       deadline_seconds=min(descriptor.segment_seconds, remaining),
                       continuation=replace(descriptor, segment=segment, previous_run_id=row['current_run_id']))

    async def get_run(self, run_id, context):
        original = await self.runtime.get_run(run_id, context)
        row = await self.runtime.services.store.durable_operation(run_id)
        if row is None or run_id != row['origin_run_id']:
            return original
        current = await self.runtime.get_run(row['current_run_id'], context)
        state = current.status
        pending = getattr(self.runtime.services.store, 'pending_operation_resume', None)
        if row['state'] == 'active' and state in {'failed', 'success'} and pending is not None:
            recovery = await pending(row['origin_run_id'], current.run_id)
            if recovery is None:
                # A different writer may have consumed the ticket between the
                # row and receipt reads. Never expose the old terminal segment
                # as the logical result after that atomic continuation.
                latest = await self.runtime.services.store.durable_operation(run_id)
                if latest != row:
                    return await self.get_run(run_id, context)
            elif recovery:
                state = 'running'
        if row['state'] == 'active' and (state in {'timed_out', 'interrupted'} or _withdrawn(current)):
            state = 'running'
        elif row['state'] == 'cancelled':
            state = 'cancelled'
        elif row['state'] in {'expired', 'exhausted', 'revoked'}:
            state = 'failed'
        output = current.output if current.terminal and state == current.status else None
        if row['state'] in {'expired', 'exhausted', 'revoked'}:
            output = {'reason': 'operation_' + row['state'], 'retry_allowed': False}
        return DurableRunRecord(row['origin_run_id'], original.session_id, original.tenant_id, state,
                                original.request_digest, output,
                                row['state'] == 'cancelled', original.parent_run_id,
                                row['origin_run_id'], current.run_id, row['segment'])

    async def cancel(self, run_id, context, *, reserve=False):
        try:
            original = await self.runtime.get_run(run_id, context)
        except LookupError:
            return await self.runtime.cancel(run_id, context, reserve=reserve)
        row = await self.runtime.services.store.durable_operation(run_id)
        if row is None:
            return await self.runtime.cancel(run_id, context, reserve=reserve)
        await self.runtime.authorize(context, 'run.cancel',
                                     ResourceRef('session', original.tenant_id, original.session_id), audience=context.audience)
        from .persistence import complete_before_cancelling
        return await complete_before_cancelling(self._cancel_operation(run_id, context))

    async def _cancel_operation(self, run_id, context):
        async with self._lock:
            row = await self.runtime.services.store.durable_operation(run_id)
            current = await self.runtime.get_run(row['current_run_id'], context)
            completed = False
            if current.status == 'success':
                source = await self.runtime.services.store.accepted_request(current.run_id)
                try:
                    completed = self.definition(source.request.continuation).completed_resume_revision is not None
                except PermissionError:
                    pass
                lookup = getattr(self.runtime.services.store, 'pending_operation_resume', None)
                pending = await lookup(row['origin_run_id'], current.run_id) if callable(lookup) else None
                completed = completed or bool(pending and pending.get('requirements'))
            if (current.terminal and current.status not in {'timed_out', 'interrupted', 'failed'}
                    and not _withdrawn(current) and not completed):
                return await self.get_run(row['origin_run_id'], context)
            options = {'completed_requirements': True} if completed else {}
            await self.runtime.services.store.stop_durable_operation(row['origin_run_id'], 'cancelled', **options)
            if current.status != 'success':
                await self.runtime.cancel(row['current_run_id'], context)
        return await self.get_run(row['origin_run_id'], context)

    async def events(self, run_id, after, context):
        await self.runtime.authorize_replay(run_id, context)
        store = self.runtime.services.store
        row = await store.durable_operation(run_id)
        if row is None or run_id != row['origin_run_id']:
            return await self.runtime.events(run_id, after, context)
        rows = await store.durable_operation_events(run_id, after)
        for ident in {event.run_id for event in rows}:
            await self.runtime.authorize_replay(ident, context)
        return self._origin_events(run_id, rows)

    async def events_page(self, run_id, after, context, *, limit=1000):
        RunEventPage.validate(after, limit)
        await self.runtime.authorize_replay(run_id, context)
        row = await self.runtime.services.store.durable_operation(run_id)
        if row is None or run_id != row['origin_run_id']:
            return await self.runtime.events_page(run_id, after, context, limit=limit)
        store = self.runtime.services.store
        window = getattr(store, 'durable_operation_event_window', None)
        rows = await window(run_id, after, limit + 1) if window else await store.durable_operation_events(run_id, after)
        rows = rows[:limit + 1]
        for ident in {event.run_id for event in rows}:
            await self.runtime.authorize_replay(ident, context)
        return RunEventPage.from_window(self._origin_events(run_id, rows), after, limit)

    @staticmethod
    def _origin_events(origin_id, events):
        result = []
        for event in events:
            kind = event.kind
            output = event.payload.get('output') if kind == 'run.cancelled' else None
            withdrawn = isinstance(output, dict) and output.get('reason') == WITHDRAWN_BEFORE_START['reason']
            if kind in {'run.timed_out', 'run.interrupted'} or withdrawn:
                kind = 'run.operation.segment.' + kind.removeprefix('run.')
            elif kind == 'run.operation.finished':
                kind = 'run.' + event.payload['status']
            result.append(RunEvent(event.cursor, origin_id, kind,
                                   {**event.payload, 'segment_run_id': event.run_id}))
        return tuple(result)

    async def final_answer(self, run_id, context):
        await self.runtime.authorize_replay(run_id, context)
        record = await self.get_run(run_id, context)
        segment_id = getattr(record, 'segment_run_id', run_id)
        if record.status != 'success':
            return RunFinalAnswer(run_id, segment_id, None)
        answer = await self.runtime.final_answer(segment_id, context)
        return replace(answer, run_id=run_id)

    async def tick(self):
        if self.runtime is None or self.runtime._closing or not self.runtime._started:
            return
        async with self._lock:
            store = self.runtime.services.store
            ready = getattr(store, "ready_operations", None)
            rows = await ready(self.now()) if ready else await store.durable_operations()
            for row in rows:
                current = await self.runtime.services.store.get(row['current_run_id'])
                if current is None or not current.terminal:
                    continue
                pending = getattr(store, 'pending_operation_resume', None)
                resumed_failure = (current.status in {'failed', 'success'} and pending is not None
                                   and await pending(row['origin_run_id'], current.run_id))
                # Admit the same segment again under its own key. Nothing of it
                # ran, so it uses no further segment of the policy.
                withdrawn = _withdrawn(current) and callable(getattr(store, 'readmit_withdrawn', None))
                if current.status not in {'timed_out', 'interrupted'} and not resumed_failure and not withdrawn:
                    await self.runtime.services.store.stop_durable_operation(row['origin_run_id'], current.status)
                    continue
                accepted = await self.runtime.services.store.accepted_request(current.run_id)
                descriptor = accepted.request.continuation
                remaining = descriptor.expires_at - self.now()
                if remaining <= 0 or not withdrawn and row['segment'] + 1 >= descriptor.max_segments:
                    await self.runtime.services.store.stop_durable_operation(row['origin_run_id'],
                                                                             'expired' if remaining <= 0 else 'exhausted')
                    continue
                if (isinstance(current.output, dict) and current.output.get('reason') == 'operation_pending'
                        and self.now() < row['segment_finished_at_ms'] / 1000 + current.output['retry_after_seconds']):
                    continue
                waits = self._parked(current)
                if (waits and self.now() < max(waits.values())
                        and not waits.keys() <= (await store.operation_signals(row['origin_run_id'])).keys()):
                    continue
                request = accepted.request if withdrawn else self._next_request(row, accepted, remaining)
                context = self._context(accepted, self.runtime.settings.agent_id)
                try:
                    self.definition(descriptor)
                    if resumed_failure:
                        await self.runtime.authorize(context, 'operation.continue',
                            ResourceRef('session', context.tenant_id, context.session_id), audience=context.audience)
                    await self.runtime.execute_operation(request, context, self._executor)
                except PermissionError:
                    await self.runtime.services.store.stop_durable_operation(row['origin_run_id'], 'revoked')
