<!-- Concrete host labels in this historical record are anonymized; original bytes and hashes are retained in the protected operator audit. -->
# Automation host contract

A host composes `AutomationRuntime` with an execution service; the scheduler never creates an identity or default delegation. Every firing is admitted using `Runtime.execute_operation`, and each model turn uses the same runtime and its canonical child relation. The automation tables are projections and durable input queues; `session_runs` remains the run authority.

## Discovering scheduled tasks in a conversation

`list_scheduled_tasks` returns `results` and `next_cursor`. Each page holds
20 task summaries by default, with a configurable `limit` from 1 to 50.
Pass the returned cursor and the same filters to continue until the cursor is
null. Summaries include schedule metadata and task IDs. Prompts are opt-in.
Use `query` to match a case-insensitive substring of a task name across the
authorized catalog before pagination, including disabled tasks by default. Use `enabled_only`
to restrict the results to active schedules. Use `get_scheduled_task` with a
returned ID to inspect the complete definition, or opt in with
`include_prompt=true` for a narrow list query. The host's read authorization
applies to both tools.

Workflow run history and event delivery history return the same
`results` and `next_cursor` fields. Reuse the cursor with the same
definition and status filters. Pages are ordered by start time with a stable
ID tiebreaker. The shared character budget can shorten a page before its
item limit, so the cursor determines whether more rows are available.

## Approving a reviewed revision

The approval tools for scheduled tasks, workflows and events pass the reviewed
digest and the current execution identity to the host. An optional `sources`
array names the exact durable capability sources the user approved. An empty
array grants no durable sources. Omitting the field uses the host's usual
selection and calls its existing four-argument approval method.

To support a selection, declare `sources` as a keyword parameter on
`approve_authorization(kind, definition_id, digest, context, *, sources=None)`.
Validate every selected ID against the caller's current grantable catalog and
the current definition digest before capturing the grant. A host without
explicit selection support receives no approval call for a supplied array.

## Running and cancelling an automation

`AutomationRuntime.launch(kind, row, request_id=..., inputs=...)` starts a tracked manual firing without attaching its lifetime to HTTP. `cancel_runs(kind, definition_id, run_ids)` flags only the exact host-authorized projected IDs and preserves the scheduler's cancellation drain. Hosts check each execution's immutable access scope before exposing output or stopping it. Cancellation has been verified on both the workflow projection and canonical run.

The host must authorize the original request and every observation. In the agent's
definition store, a manual key binds to one kind, definition ID, input digest,
trigger and projected run ID. A concurrent or completed retry returns without
executing again or disclosing the earlier output. The host reads the projection
under current per-run authority. A changed binding raises `ValueError`. A
pre-existing projection without a matching receipt also fails closed. The
default projection is UUIDv5 under the URL namespace using
`task:{definition_id}:{request_id}` or `workflow:{definition_id}:{request_id}`.
Use the optional `run_id` for an established host-specific projection convention.
The trigger defaults to `manual`. A workflow can preserve `trigger="api"`.

The claim and projection use the same SQLite scheduling queue as other manual
requests. The canonical runtime may use SQLite or PostgreSQL. The execution
service receives the original external key, including after recovery, and must
exchange its current grant before doing work. A claimed task also supplies
`_manual_request_id` and its reserved physical `_preclaimed_run_id`.
Schedule-node authorization remains independent of a grant for the whole
workflow. A stopped queued occurrence cannot begin. A claim interrupted before
dispatch can transfer under the existing compare-and-swap. Once execution starts,
generic queue recovery cannot repeat effects with an unknown outcome.

### Recurring deterministic operations

A host can use the [scheduled durable operation contract](durable-operations.md#scheduled-model-free-operations)
from its registered scheduler handler. Every cron claim has its own immutable
occurrence and child. The scheduler keeps a newly due claim pending while the
same definition's linked child is active. Pausing the definition prevents
future claims. Use the ordinary exact `cancel_runs` operation to stop a
current occurrence. The durable runner consumes its cancellation after
restart even when no original handler task exists.

A dry-run or manual launch supplies no cron occurrence authority. A handler for
an enrolled deterministic schedule must handle that mode explicitly. Returning
`None` from an unbound handler allows the normal scheduler fallback, which can
include a model turn. An admitted deterministic child owns the projection and
the scheduler cannot fall back to a model in that occurrence.

## Durable cancellation on the scheduling store

The scheduling store passed to `AutomationRuntime` implements the public
`AutomationRunCancellationStore` method
`flag_automation_runs_cancelling(kind, definition_id, run_ids)`. Both the
cancellation request and the worker draining it use the same durable
projection store and host scope. SQLite `MemoryDB` implements the method
using one guarded update in its isolated writer transaction. A queued
projection becomes `cancelled` and receives its finish time. A starting
or running projection becomes `cancelling`, which the owning scheduler
observes and acts on. The returned IDs are the rows changed by this
request, in input order. Repeated requests and unrelated IDs change
nothing. A reserved workflow that reaches its executor after a stop
propagates cancellation to the canonical run before entering its graph.
The scheduler also checks a preclaimed task for cancellation when its
executor takes ownership, before invoking its handler or agent.
The host authorizes the request before recording the intent.
Callers read canonical run status to confirm when execution stops. See the
[source qualification](qualification/durable-automation-cancellation-2026-11-24.json).

This is one part of the scheduling store contract. The PostgreSQL
`RuntimeStore` serves canonical runs. Scheduler definitions, queues,
atomic occurrence claims, and their run projections still use the legacy
SQLite implementation. Moving those together requires a scheduling-store
adapter and durable worker ownership for draining cancellations in a
multi-worker deployment. A worker cannot infer that a projection is an
orphan from its absence in that process's task registry. Hosts must send
cancellation requests to the worker's projection store.

## Interrupted execution and projection limits

On startup the scheduler recalculates the next occurrence of enabled tasks.
If a concurrent SQLite write leaves the runtime's shared reader on an older
WAL snapshot, the task update retries on a dedicated writer using the
configured SQLite timeout. The reader's transaction stays open and the
scheduler can complete startup once the update commits.

`SqliteRuntimeStore.recover()` settles unfinished canonical runtime runs as
`interrupted`, with external effects unknown and automatic retry forbidden.
It does not reconcile the separate `task_runs` or `workflow_runs` projections.
The current `AutomationRuntime` worker startup does not invoke the legacy orphan
reapers either. A synthetic restart can therefore leave a projected task row
`running` after its canonical run has become terminal. A dashboard's running
badge, or a durable session remaining active, is not proof of a live execution.

The scheduler records terminal task status before returning, but its projection
write is best effort: a failed write is logged as `task.run_finish_failed`.
A crash cannot run that finalizer. The periodic lease/stale sweep concerns event
deliveries; it does not settle old task projections. Scheduled-task occurrence
claims use the definition's enabled flag and exact next occurrence, not the old
task row's running badge. That badge alone does not prove later schedules are
blocked.

Recovery must retain the exact tenant, definition, occurrence, canonical root and
child relation before assigning a terminal projection result. The public
`RunRecord` exposes canonical run/session/tenant/parent identity, but the current
automation facade has no explicit projection-to-canonical reconciliation port.
Matching display names, timestamps, age, or unverified run IDs is insufficient.
This is an unresolved lifecycle boundary, not permission for a host-side SQL
repair, copied reaper or bulk retry. In particular, the legacy
`requeue_interrupted_task_runs` must not be used to infer that an interrupted
firing had no external effects.

A cancelled, timed-out or interrupted run may already have published externally.
Provider delivery evidence and the run's terminal lifecycle are separate facts.
Reconciliation must preserve both; it must neither claim a confirmed publication
was undone nor retry the occurrence merely to clear a stale projection.

`execution_service.schedule_authorized(workflow, schedule)` is an optional policy check before a scheduled occurrence is advanced or dispatched. Hosts that use distinct trigger owners implement it; otherwise the scheduler uses `definition_authorized("workflow", row)`. The resulting firing must retain that exact trigger reference during credential renewal. Manual occurrence references are separate from the definition grant.

`EventAdministration.enqueue` accepts one or several payloads under one transaction. With `capture_delivery`, the host captures each occurrence's delegation before any queue row becomes visible. Failure rolls back the entire batch and `last_triggered_at`. `capture` remains the fallback for hosts whose current contract captures the definition at manual trigger. Encrypted webhook secrets and definition ownership remain unchanged when the host uses occurrence capture.

`WebhookIngress` verifies original bytes and a fresh host policy, then serializes deduplication, rate limits, timestamp update and unclaimed delivery creation in one transaction. Transport/workload authentication belongs to the host. It creates no session, actor or execution credential. `webhook_auth` imports without model, database or cryptography initialization; encryption is loaded only when authenticating.

`automation_definitions` exposes graph validation, block specifications and timezone-aware schedule calculations/projection. `workflow_schedules.timezone` is an additive nullable column. Migration retains previous IDs and deadlines; synchronizing an unchanged cron and timezone retains the deadline. Changing the timezone recalculates the next occurrence using IANA/DST rules. Historical rows without a zone retain UTC behavior.

Evidence: public webhook authentication 4 tests, event administration 5 tests including batch rollback, workflow timezone 3 tests including migration/reopen and DST. embedding-host's native HTTP test also runs a queued event, disabled task manually, workflow AI block, exact retry, cancellation, and a scheduled trigger authorized by a different actor through the real scheduler and NativeProvider with a deterministic authenticated local HTTP model endpoint. This does not assert commercial-provider or Kubernetes acceptance.
