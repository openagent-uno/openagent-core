# Durable operation continuation

This beta124 contract lets a trusted host opt selected staged operations
into delegated continuation. Core observes the existing runtime ledger and
admits another bounded execution segment after a timeout or runtime interruption.
Each segment uses the original accepted input, operation definition and domain
idempotency keys. Ordinary interactive runs retain their current lifecycle.

```python
from openagent_core.durable_operations import (
    DurableOperationPolicy, DurableOperationRunner, OperationGrant,
)

runner = DurableOperationRunner(
    operations=registered_operations,
    resolve_operation=select_operation,
    operation_inference=configured_inference,
    delegation=host_delegations,
    policy=DurableOperationPolicy(
        lifetime_seconds=86400, segment_seconds=21600, max_segments=8,
    ),
)
# Include runner after the agent executor in Runtime(..., modules=(executor, runner)).
# Supply the host delegation service through RuntimeServices(delegations=...).
app = create_app(runtime, resolve_context, durable_operations=runner)
```

The host's pure selector must return the same initial `OperationInvocation`
for the original request. A selector result of `None` uses ordinary chat.
Explicit legacy resume requests also retain the interactive resume contract.
The operation registry and selector must remain available across restart.
Changing the registered definition version prevents automatic continuation.

## Capturing authority

`OperationDelegation.capture(request, context, *, operation_name,
operation_version, input_digest, expires_at, handoff_run_id=None)` captures an explicit host grant
under the live interactive authority and returns `OperationGrant(id, expires_at)`.
Capture must be idempotent for the full original request and execution identity,
definition and input digest. A lost admission must return the original grant
and its original expiry. Retrying must never extend it. The effective expiry
must be positive, unexpired and no later than the requested expiry.

The runner first authorizes `operation.continue` on the session. It admits the
initial segment through `Runtime.execute_operation` with the original author,
initiator, authority, session, audience and scopes, a captured delegation ID,
`deferred=True`, and empty temporary capabilities. The host's existing
`DelegationService.validate` and optional credential scope validate that grant
throughout execution and on every continuation. Credentials and capability
leases are never stored as reusable authority. The grant should restrict the
operation, its input and authorized resources, in addition to the session.

The grant service owns durable grant storage and revocation policy. The runner
and scheduling logic belong in Core. Consumers supply domain data, identity and
authorization adapters. They do not copy the runner or schedule synthetic chat
messages to resume operations.

## Scheduled model-free operations

A host can supply `scheduled_delegation` and `scheduled_store` to the runner
to execute a durable operation from an approved cron occurrence. Use the same
scheduling store object passed to `AutomationRuntime`. The canonical runtime
store still owns admission, results and checkpoints. Existing `submit` calls
require interactive authority to capture a durable grant.

Inside the host's `EngineExtensions.scheduled_handler`, obtain
`current_scheduled_occurrence()` from `openagent_core.scheduled_operations`.
The scope exists in the scheduler's current handler task under the admitted
deferred parent. It does not transfer to spawned tasks. Fetch the current
approved revision from the host before creating the request.

```python
occurrence = current_scheduled_occurrence()
if occurrence is None:
    raise PermissionError('A claimed cron occurrence is required')
request = occurrence.request(canonical_input, revision=approved_revision)
result = await runner.run_scheduled(request, revision=approved_revision)
```

`ScheduledOperationDelegation.capture_occurrence` receives the immutable
accepted parent, exact request and requested child context. The host must
verify its approved schedule revision, occurrence, original owner and scopes,
operation name and version, and input digest. Return a distinct
`OperationGrant` for that child with an absolute expiry no later than either
the requested expiry or the host approval. Grant capture is idempotent and
must preserve the first expiry. The regular host `DelegationService` verifies
that binding and honors revocation on execution and continuation. It must
retain the grant across restart. The child inherits the original author,
initiator, authority, audience and scopes. Its distinct session prevents it
from waiting behind its own parent.

Core binds the reserved cron projection to a stable child ID. The request's
idempotency key pins the reviewed revision without changing that child ID.
Changing the input, revision or authority of an accepted occurrence fails
closed. Completion steps cannot access inference in scheduled execution, even
with an inference service configured for interactive runs. Registry selectors
and stage selection remain pure host callbacks. Any capability they select
remains subject to the verified operation's scope and grant. Core retains any
narrower scheduler tool families and exact capability sources across restart.

After an interruption, a new runtime continues the same child from the
canonical checkpoint under its existing grant. A proven unstarted withdrawal
can readmit the same segment. A crash between projection binding and child
admission settles the old projection without starting an unadmitted child.
The schedule can admit a later occurrence under its own current approval.
Stop requests persist against the projection and reach its exact durable
child, including after restart. Scheduled origins use this approval and
continuation path and cannot be rearmed through interactive recovery.

The linked projection shows the runtime result of that child's occurrence.
It does not expose the child's output. Read the canonical child under normal
per-run authorization for its report and domain evidence. Use a single
compatible writer cohort after enabling scheduled operations.

## Atomic admission and recovery

The SQLite adapter records a logical origin cursor in the same transaction as
the segment's ordinary run acceptance. Segment IDs and keys are deterministic.
An interrupted initial segment that had not started its first checkpoint can
recover under the same logical origin. The existing staged-operation checks
protect completed steps and uncertain external effects. Only a read or a tool
declared idempotent may replay its uncompleted intent. A failed segment stops automatic continuation. From Core 1.1.2, an explicit
authenticated recovery can admit one safe next segment under the same logical
origin; it does not silently retry a failed operation. An uncertain non-idempotent effect requires reconciliation.

The lifetime is bounded to two days, each segment to six hours, and the chain
to eight segments. Receipt waits retain their own step deadline and poll limit.
An expired lifetime, exhausted segment count or revoked grant ends continuation.
At most 100 logical operations can be active in one runtime store. The cursor
contains run IDs and lifecycle state. Inputs, checkpoints and results continue
to belong to the runtime run ledger. Session deletion cascades to its cursor.

`runner.start` and `runner.close` follow Runtime's module lifecycle. Closing
the runtime leaves work interrupted for authorized recovery. It does not mark
it cancelled. An operation cancellation is persisted before stopping the current
segment, and prevents a later restart from creating another segment.

The interactive request's `deadline_seconds` is retained as
`OperationContinuation.requested_deadline_seconds` for exact request comparison.
It does not replace the host's `DurableOperationPolicy`: the initial physical
segment, like later segments, uses the bounded segment duration and captured
grant expiry. Hosts must choose that policy explicitly when its defaults
(a six-hour segment and one-day lifetime) exceed their intended execution budget.
From beta125, the logical stop and the current segment's cancellation intent
are persisted in the same transaction. Once authorized cancellation begins,
Core drains that critical section and stops the local segment even if the
requesting caller disconnects. Provider-side cancellation remains the domain
adapter's responsibility; the runtime does not infer that an external job was
cancelled from a local task's terminal status.

## Gateway and SDK

The optional `durable_operations=runner` argument on `create_app` uses the
standard submit, read, event and cancel routes. Wire callers cannot supply
delegations or continuation descriptors. Those are created only by the host's
runner. The original run ID remains the logical status endpoint.

A logical read returns `origin_run_id`, `segment_run_id` and `segment` alongside
the ordinary run fields. Its status stays `running` between resumable segments
and carries the final segment's output when it succeeds. Reading a physical
segment returns that exact run and its verified `origin_run_id`. Domain asset
adapters can check this provenance when an artifact belongs to a later segment.
They must verify that the origin belongs to the authorized project or resource.

The HTTP gateway pages the combined event stream across segments. Its
[final-answer endpoint](final-answer.md#reading-the-final-answer-directly)
returns the attestation from the successful producing segment when present.

Logical events retain the store's monotonic global cursor. They identify the
physical segment in `payload.segment_run_id`. Intermediate timeout and
interruption events use `run.operation.segment.*`, so they do not report the
logical operation as finished. Reading a physical segment retains its original
events. Expiry, exhaustion, revocation and cancellation append an idempotent
logical terminal event atomically with stopping the cursor; event-only clients
receive `run.failed` or `run.cancelled`. The Python and TypeScript SDKs expose
the extra provenance fields.

`runner.cancel(origin_or_segment, context)` authorizes cancellation and stops
the entire logical operation. Cancelling a completed operation preserves its
physical terminal result; an explicitly opted-in requirements continuation can
also be irreversibly withdrawn, as described below. Hosts using another transport should use these same public
submit, get, events and cancel methods.

## Explicit handoff of an existing checkpoint

An existing interactive operation cannot acquire reusable authority implicitly.
A host may explicitly select
`OperationHandoff(name, resume_run_id=source_run_id)`
instead of an ordinary `OperationInvocation`. The runner additionally authorizes
`operation.handoff` on the exact session before grant capture. The source must
be a nondelegated legacy operation in that session, timed out or interrupted,
with the same original author, initiator, authority, audience, scopes and parent,
and matching definition version and input digest. Capture must bind the source
run ID as well as the new full request and identity.

From beta126, inputs may be omitted. Core resolves the canonical accepted input
and checkpoint origin through its existing read-only ancestry validation before
capturing the grant. It verifies the full chain's identity, definition version
and input digest. Explicit inputs, when supplied, must match those canonical
inputs. A consumer only opts its selected resume into `OperationHandoff`; it
does not walk run history, decode checkpoints or reconstruct operation inputs.

Admission claims that source checkpoint atomically and exactly once. The
ordinary checkpoint writer also respects this claim, preventing a concurrent
legacy resume from forking after a crash before the handoff's first checkpoint.
The new request owns the logical origin; `checkpoint_origin_run_id` preserves
the old operation origin and its domain idempotency keys. Existing receipts and
completed steps are resumed, without submitting a replacement external job.
No legacy request, checkpoint or execution authority is rewritten. An uncertain
effect still fails closed. The complete ancestry retains its existing limit.

## Pending readiness versus failed or uncertain effects

A trusted readiness adapter can raise
`OperationPending(retry_after_seconds=15)` when a read-only readiness observation
has not completed and no external effect has been submitted. This public signal
is distinct from a generic provider error. Its delay is bounded from 0.1 seconds
to one hour. Core records a timed-out segment with `reason=operation_pending`
and the retry delay. The runner waits that delay, revalidates authority and
continues under the same total lifetime and segment budget.

The step must independently satisfy the existing replay contract. A pending
signal from a non-idempotent `ToolStep` becomes a failure and cannot authorize
retrying an effect. A visual completion's evidence tool must also be idempotent.
Adapters must not translate arbitrary provider errors, failed receipts, model
schema failures or unknown submission outcomes into pending readiness. A raw
`TimeoutError` already maps to a timed-out segment; generic failures terminate
the operation. No interpretation of error strings grants retry authority.

Source tests exercise timeout continuation without another user message,
restart with and without a checkpoint, one domain submission across segments,
revocation, lifetime and segment bounds, cancellation, authority replay,
uncertain effects, lost admission and authenticated gateway/SDK polling.
Live provider and consumer acceptance are separate qualification steps.

## Release and adoption

Use the beta126 or later cohort for the complete contract, including canonical
source-only handoff and beta125 cancellation draining. The kernel, SQLite, gateway and
Python SDK changes ship together. Publication requires the official Core release
qualification gates.
Build the clean candidate with `packaging/build.py`, then run
`packaging/qualify.py` against that immutable wheel manifest and an independent
environment, as described in [USAGE](USAGE.md#reproducible-engine-qualification).
Reserve a fresh version against the current upstream before publication; never
replace existing release assets. Hosts install the versioned released cohort
and opt in through the public runner, selector and delegation ports above.
Source or installed-fixture evidence does not establish consumer/provider
production acceptance.

### Waiting before an ordinary run

A service with a durable request queue can call `Runtime.submit(request, context, defer_unready=True)` or send `admission_policy: "defer-unready"` with its authenticated HTTP submission. Bind a `RunAdmissionReadiness` in the runtime's service registry. Its asynchronous `retry_after(request, context)` returns `None` or an integer delay in seconds from 1 through 3600. It must only check a prerequisite, perform bounded I/O and avoid model calls, tools and user content publication. Core checks submit authority first, limits concurrent probes separately from execution and durable writes, and bounds each probe to ten seconds. A missing binding delays new opted-in work. The executor can call `deferred_admission_requested(request.run_id)` to select its already-checked route. Requests without the option follow the existing execution path.

HTTP 503 with the exact error `run_admission_pending`, integer `retry_after_seconds` and matching `Retry-After` indicates that this attempt stopped before admitting a run. The SDK exposes `RunAdmissionPending`. Other network or 5xx failures may follow acceptance. Reconcile the same UUID, immutable request, session and idempotency key on every retry. An authorized existing receipt wins over readiness and has the same digest whether the option was present or absent. The ordinary run deadline starts at admission. The calling service owns its durable waiting state, absolute admission deadline, poll schedule, cancellation and user-visible status.

### Waiting before a new durable operation

The same `defer_unready=True` option and gateway `admission_policy` also apply
when the host selector chooses a new durable operation. The runner checks the
authorized existing logical receipt first, then calls
`Runtime.admission_readiness_delay(request, context)` before capturing its
delegation. A cold or missing prerequisite therefore leaves no new run,
operation cursor, delegation capture or provider inference. Authority is checked
again after the bounded probe. A concurrent cancellation reservation wins before
capture, including when the probe has just become ready.

`admission_readiness_delay` returns `None` when ready or an integer retry delay.
The runner reconciles its canonical original request and authority again after
the probe, so an operation admitted by another runner wins even when this probe
is still cold. It returns an existing or cancelled receipt, or raises
`RunAdmissionPending` without capturing a grant. Trusted callers of the probe
must likewise reconcile their canonical receipt before and after it. The probe
reserves no execution capacity and provides a point-in-time check,
not a lease guaranteeing that a provider remains ready during execution.

Replaying an accepted operation and automatically continuing one do not renew
the interactive prerequisite or capture a second grant. They retain the
operation's original authority, policy and checkpoint semantics. Hosts may still
check an execution prerequisite before a particular completion, using its
existing bounded pending/recovery contract. Such an execution check is separate
from pre-admission waiting. Requests without the opt-in preserve their existing
behavior. See the unreleased qualification in
[the durable admission evidence](evidence/durable-admission-2026-12-06.md).

At expiry, POST `/api/v1/runs/{id}/cancel-unadmitted` with `{"session_id":"..."}`. Its transaction returns either a reservation blocking future execution or the run that already won admission, including running and successful results. To withdraw an active or future run, use the regular cancellation endpoint with the verified session. Reconcile ambiguous responses under the same UUID. A terminal executor failure after readiness becomes unavailable is still a result of the original admitted run. Automatic retries of that executor could repeat model charges or tools. Services that need to accept work while offline must provide durable admission and scheduling themselves or select a versioned staged operation with its own replay semantics.

## Explicit recovery of a failed durable operation (1.1.2)

Use `await runner.resume(origin_run_id, interactive_context, idempotency_key=key)`
or `POST /api/v1/runs/{origin_run_id}/resume` with exactly
`{"session_id":"session-a","idempotency_key":"recovery-a"}`. The host context
resolver receives action `operation.continue`, the exact origin and session.
HTTP 202 returns the ordinary logical `DurableRunRecord`, with the same
`run_id` and `origin_run_id`, `Location` pointing to that same status resource,
and `Cache-Control: no-store`. The Python SDK exposes
`await client.resume(run_id, session_id, idempotency_key)`; TypeScript exposes
`await client.resume(runId, sessionId, idempotencyKey, signal?)`.

The caller must be interactive and match the original author, initiator,
authority, agent, session, audience, scopes and parent. Both current interactive
policy and the original captured delegation must still authorize
`operation.continue`. The runner reconstructs the canonical accepted checkpoint
and requires its next stage to match the recorded intent and existing safe-replay
rules. An unconfirmed non-idempotent effect remains forbidden. A complete
checkpoint can finish without replaying completed stages. The original definition
version, input, attachments, model, delegation, expiry, segment duration and
maximum segment count are unchanged. Recovery uses the next deterministic
physical segment, consumes that original segment allowance, and captures no grant.

SQLite and PostgreSQL atomically persist one immutable recovery ticket per failed
source segment. A retry under the same key and identity returns that accepted
logical operation; another key cannot fork it. Cancellation, revocation, expiry,
segment exhaustion and admission of the next segment are checked transactionally.
A cancelled logical operation cannot be rearmed, including cancellation requested
after failure but before any recovery ticket exists. The failed physical receipt
and its events remain intact. A fresh cancelled or revoked state wins over a
pending ticket; continuation rechecks the original delegation before execution.

On a lost response, network failure or 5xx, the SDK raises
`AcceptanceUncertain` for the **same** origin. Reconcile its GET status or retry
the identical recovery key. There is no automatic SDK replay and no replacement
chat request. Validation errors are 400, unauthorized or unsafe recovery is 403,
and conflicting keys or atomic segment claims are 409. This endpoint is separate
from `OperationHandoff`; it does not relax the legacy handoff contract.

Upgrade SQLite or explicitly migrate PostgreSQL before switching the runtime
cohort. Drain the old writer when activating recovery. An older runner does not
understand pending recovery tickets: do not mix old and new writers for the same
agent after first use, or roll back while a ticket exists. Rollback qualification
before use must verify that the recovery-ticket table is empty. This is separate
from read compatibility of historical runs and unchanged failed receipts.

## Explicit completed-requirements continuation (1.1.4 candidate)

Completion is the registered operation's answer, not a framework judgment of
business success. A definition may explicitly permit later requirements to evolve:

```python
StagedOperation('process-record', 1, next_requirement,
                completed_resume_revision='review-b')
```

The default is `None`: successful operations cannot be reopened. A revision is
a bounded owner-controlled compatibility token, not a new operation version.
The same pure `next_requirement(OperationState)` selects the next requirement.
It must perform no I/O, model calls or tools. Explicit continuation is eligible
only when that selector returns a new, uncached declared stage and the retained
checkpoint contains no unfinished intent. An unchanged `CompleteOperation` is
ineligible; Core never interprets final-answer text to infer a business block.

Read `GET /api/v1/runs/{origin}/resume?session_id=session-a` or call
`runner.resume_options(origin, interactive_context)`. Authentication and both
interactive and original delegated `operation.continue` authorization precede
the selector. This read-only endpoint writes no tickets, events or revocations;
the framework dispatches no tools, models or stages. As in the existing durable
contract, both the host's invocation resolver and its requirements selector must
be pure. Canonical legacy inputs are reconstructed through that trusted resolver
and verified against their stored digest; the framework does not sandbox arbitrary
host callbacks that violate this contract. `OperationResumeOptions` contains `origin_run_id`,
`segment_run_id`, `tenant_id`, `session_id`, canonical logical `status`,
`eligible`, `intent`, `requirements_revision` and `reason`. Failed recovery has
intent `failed` and a null revision. Eligible completed recovery has intent
`requirements` and the registered revision. The
[OpenAPI contract](api/operation-resume.openapi.json) describes both endpoints.

Explicitly accept that offered source and revision:

```json
{"session_id":"session-a","idempotency_key":"revision-request",
 "intent":"requirements","expected_segment_run_id":"segment-a",
 "requirements_revision":"review-b"}
```

The Python SDK exposes `resume_options(run_id, session_id)` and
`resume_requirements(run_id, session_id, idempotency_key,
expected_segment_run_id=..., requirements_revision=...)`. TypeScript exposes
`resumeOptions` and `resumeRequirements` with the corresponding arguments.
The existing failed-recovery body and SDK `resume` methods remain unchanged.
A stale source/revision or competing request returns 409. A 202 means an
immutable ticket is accepted; the logical status is `running` even while its
physical `segment_run_id` still identifies the original successful receipt.
Discovery then returns `eligible=false`, `reason=resume_pending` and the
ticket's intent/revision. A lost response is reconciled using that same origin
and key, never a replacement user turn. SDKs never replay automatically.

The stores atomically bind the existing ticket, operation reactivation and
`run.operation.requirements_resume_requested` event. Its proof hashes the
source output, original inputs, execution identity, revision and exact next
stage. Missing, duplicated or corrupt proof fails closed. No schema change is
needed beyond the 1.1.2 recovery-ticket table. The physical successful source,
its output, captured grant, input, lifetime, segment duration and segment limit
remain immutable. An accepted continuation consumes the next original segment
and does not reset any domain counter in checkpoint results.

Before dispatching the new stage, Core reauthorizes the original grant and
checks the current registered revision and exact selected stage again. Drift,
opt-out or revocation after reservation cannot execute the first effect. The
next physical segment may instead fail observably (for example with
`OperationRequirementsChanged`), consuming its original segment allowance;
it cannot leave a permanently pending ticket. Cancellation of an opted-in
completed operation persists a logical tombstone without rewriting the
successful physical receipt, including when no ticket exists yet.
If a new segment failed before satisfying its bound requirement, failed-mode
discovery and admission retain that proof too. A changed revision or stage is
ineligible before reserving another segment; restoring the approved definition
can make ordinary safe failed recovery eligible again. A new revision never
silently supersedes an unfulfilled accepted proof.

Use one new-cohort writer for this ledger after enabling the contract. The
qualified 1.1.3 **reader** can still read immutable historical runs, but its
runner does not understand successful-source requirements tickets. That does
not qualify a writer rollback with pending or admitted 1.1.4 continuations.
Release publication, installed-wheel qualification and live model/domain
acceptance remain separate from source CPU tests.
