# Public history after interrupted execution

`SessionInspection.transcript` is the shared history reader used by embedding
hosts and the standalone server. Session authorization is checked before access
and again before publication. Reading history never executes or recovers a run.

Hosts using canonical operational rows can use the [fresh ACL batch reader](operational-acl.md)
after fetching candidates and before publishing a selected page. It retains the
scalar ACL rules and does not replace these host authorization checks or cursor
validation.

The runtime's admitted `session_runs`, message anchors and event journal are
durable independently of the provider's legacy session mirror. If execution
ends before that mirror is saved, public history includes the exact admitted
input, authored stream segments and completed or interrupted tool records.
Canonical additions require the current tenant, authority namespace, agent and
session. An exact matching provider run remains the detailed presentation;
unrelated prompts are never matched by their text. Both sources share the
existing bounded run limit, chronological ordering and canonical run IDs.

On acceptance, the SQLite runtime binds a legacy session whose agent was unset
to the authenticated runtime agent. An exact idempotent replay can repair the
same missing binding after validating the original request fingerprint. A
session already bound to another agent cannot be claimed. Quarantined sessions
continue to require the separate owner-approved adoption flow.

When a follow-up interrupts a running turn, the runtime verifies cancellation
authority and current document access before signalling that exact turn.
Reading the target for this check does not attribute its documents to a
queued follow-up. The new executor records protected sources when it actually
uses the history. Revoked access still prevents steering.

An executor owns the members it starts with `Runtime.spawn`. Cancellation,
timeout or closing a provider tool stream stops its outstanding iterator
workers and waits for cleanup. If a provider started a member in a separate
task, the runtime also drains that member before the next turn can use the
session. Cancellation during admission waits for the actual accepted child
ID. A caller stopping itself or its ancestor receives the cancellation
request immediately so that it can unwind. Independent submissions retain
their own lifetimes. Detaching a chat reader leaves execution active.

Stopping a tool cannot undo work already accepted by an external service.
Inspect the destination before retrying an action with an uncertain result.

A detached, failed or cancelled stream must not bind text or attachments to
a later turn by sequence. For older conversations the reader can recognize
a lone stale text part from the preceding question. It displays the current
accepted input only when the visible message and its own admitted run agree.
This does not rewrite history or restore redacted content.

Cancellation does not erase an already recorded user, partial answer or tool.
Interrupted/cancelled output diagnostics are not assistant answers. The model's
own working history keeps a failed or cancelled run as well: its user message
and every tool call whose results were recorded are replayed, an unanswered
trailing tool call is dropped, and the run closes with a fixed note that it
ended without a final answer and that the tool effects did happen. Before this,
a run that failed while generating its final answer was stored without its
executed tools and skipped entirely, so the next turn forgot (and could repeat)
real side effects. Paused runs remain outside history. A repeated
terminal stream frame does not duplicate earlier deltas. File references still
pass through the normal fresh session/CAS validation; local paths do not become
public file capabilities.

Tool journal events bind their internal invocation ID to the exact provider
call ID persisted in the binding. Provider status frames update that same
tool slot; a delayed started/empty status cannot erase the canonical completed
result or error. Relevant journal events are consumed incrementally in cursor
order, without loading a second full token/event list or silently truncating it.

`SessionInspection.ancestries` follows persisted parent/root links, regardless
of a display origin label such as `chat`. It rejects cycles, inconsistent roots,
foreign tenants, deleted or quarantined links. It does not infer a parent from
a title, prompt, session-ID prefix or host-supplied display metadata.

Deterministic regressions in `tests/public/test_session_history_restart.py`
cover reopening a real SQLite runtime store, cancellation, exact mirror
deduplication, ordering/limits, authorship, CAS revocation, fresh authorization,
cross-agent/authority isolation and ordinary `Runtime.spawn` ancestry. Published
Core29 reproduces the three original gaps; source tests verify the correction.
This evidence does not assert loss of an embedding host's data and does not
qualify a new published wheel, installer, live provider or production migration.

## Optional compatibility metadata (beta138)

A newly admitted session may have SQL NULL, JSON `null`, or another non-object
value in its legacy metadata mirror. These values do not request a rename and
must not fail canonical reconciliation or block history readiness. An explicit
object title still propagates to the canonical feed and search journal, including
the legacy reader's supported double-encoded JSON object form. Canonical run
identity, authorship, ACLs and transcript contents retain their existing owners.

`tests/public/test_runtime_session_rename.py` exercises the real pending-change
reconciler, readiness coverage, invalid/non-object metadata and explicit renames.

## Headless ordered message storage

Core stores ordered text and attachment parts even when the host omits the
Custom Views module. It binds the view revision foreign key when the host
installs that module's catalog. SQLite could previously block stale-message
deletion and leave journaled compatibility changes unprojected when the
completed message-parts migration referenced an absent view catalog.

On open, Core repairs that table in a SQLite transaction, preserving existing
parts and other constraints. The existing bounded startup reconciler replays
pending compatibility changes. Back up the database before the upgrade and
check the pending and failed session counts in projection coverage after
startup. Additional pending pages can use the normal reconciliation worker.

## Lifetime of cached model sessions

Each entry model's router keeps up to 32 idle sessions, ordered by the last
completed model call. The dispatcher applies the same bound to its routing
records. A call in progress stays outside the idle count until its last
overlapping call or stream has finished. The agent checks for idle sessions
once a minute and closes those unused for at least five minutes. Hosts using
a router directly can call `await router.cleanup_idle()` for the time limit.
The count limit applies as calls finish, even without a maintenance task.

Eviction releases the runner's owned database connections and provider clients.
It leaves stored history and background jobs alone. The next authorized turn
rebuilds the runner from the current catalog and reads the same session's
history. A dispatcher lookup for a recently selected model is a cache lookup
and may return `None` after eviction. Read the saved turn for durable attribution.

Run `python benchmarks/routed_sessions.py --trace` in a separate process for
each source revision with the engine and SQLite adapter installed. It warms
one session, drives 192 independent sessions through Runtime and AgentExecutor,
counts reachable providers after collection and verifies that the first
session resumes. The model response is scripted and no catalog is fetched.
Run again without `--trace` to sample process RSS without tracing overhead.
Allocation and RSS totals vary with the interpreter and operating system.

In the local Python 3.11 source comparison on 2026-12-16, revision
`0b75480c` retained 193 providers and 50,020 KiB of traced allocations after
192 sessions. The bounded cache retained 32 providers and 8,888 KiB.
Both runs resumed the original conversation. The overlap regression holds
40 streams open while checking caller handles and running idle cleanup.

## Resuming a conversation and recovering omitted details

Durable history, the model's working context and curated Vault notes are distinct
surfaces. Merely storing a transcript does not prove that a provider received it
on its next call. A host must keep the same session identity and storage, preserve
its current authorization, and select the ordinary history-enabled engine path.
Core does not create a fresh chat merely because it has been inactive for days.
Explicit resets, deletion, identity/audience changes and host retention policy
are separate boundaries; history tools do not bypass them.

The engine's in-place compaction is enabled by default. Its ordinary trigger is
75% of the resolved model context or the configured history cost ceiling
(150,000 tokens by default), whichever is smaller. The trigger and the context
report measure what the next call re-sends: whole tool results, tool arguments
and a fixed estimate per image. It preserves the latest four runs and summarizes
the older span. When the preserved runs alone are over budget, tool results above
4,000 characters are replaced by a pointer in all of them but the most recent;
`OPENAGENT_COMPACTION_HISTORY_TOOL_RESULT_CHARS` sets that ceiling for every
compaction instead, and `0` disables it. In a session whose content is tracked for
selective erasure, results always stay whole: an erasure finds a stored value by its
exact content.

The request to the summarizing model has its own ceiling (16,000 tokens by
default, `OPENAGENT_COMPACTION_SUMMARY_MAX_INPUT_TOKENS`), usually smaller than the
span. The beginning is kept first: the previous recap, up to half of the ceiling,
or otherwise the opening turn, up to an eighth. The newest turns fill the rest. If
turns between them are left out, the recap itself says how many, so that the agent
looks them up or asks instead of assuming that nothing happened.

A stored conversation that cannot be read is not an empty one. The turn fails with
a message that it did not start and nothing is written; earlier versions started an
empty conversation, whose save replaced the stored one. A store that is only busy
is asked again first. Core reports exhausted read and write failures as
`runtime.session.read_failed` and `runtime.session.write_failed`. If output
validation or delivery fails unexpectedly, the stream reports
`stream.turn.output_failed` and ends the turn with an error. In full diagnostics,
these three events record only the session ID and exception type. Exception
messages and tracebacks can include private query parameters or file paths.

Core retains the latest four to seven tool image previews for the model. A
stored marker distinguishes them from user uploads, even with identical
captions. For older messages without a marker, Core recognizes only an exact
unauthored preview notice immediately following a tool result. Earlier tool
images become a short text note.

When a stream ends after a tool call without any text, the follow-up asking
for an answer from the recorded results runs with an empty capability scope.
An empty stream before any tool activity retains the caller's original scope.

A run stopped from outside (stop, correction, deadline, end of the parent run) is
stored before its cancellation continues, with the tool results it already has
and the text already streamed. The next turn reads that text followed by a note
that the answer was stopped. The background end-of-turn pass and
start-of-turn safety check share the per-session lock. These defaults are
configurable through `OPENAGENT_COMPACTION_ENABLED`,
`OPENAGENT_COMPACTION_THRESHOLD`, `OPENAGENT_COMPACTION_MAX_HISTORY_TOKENS` and
`OPENAGENT_COMPACTION_KEEP_RUNS`. A summary is lossy; it is not a claim that every
identifier or decision is still in the model's context.

For runtime-admitted native sessions, the canonical original messages remain
available through the optional Sessions module when the provider's compatibility
conversation buffer is compacted. This is not an archival guarantee for historical
legacy-only sessions whose transcript was already replaced or purged.

The unreleased source candidate lets `sessions_read` omit `session_ref`. Core
then resolves the current session from the trusted execution context, keeping the
same read and publish authorization checks. An explicitly supplied reference is
still parsed exactly; invalid or foreign references never fall back to the current
chat. Existing explicit-reference callers are unchanged. The result is paginated
in chronological order; follow returned cursors rather than inventing one.

Sessions prompt revision 2 directs the model to use current context first, read
the current session when a continuation lacks enough detail, and use a narrow
`sessions_search` plus the exact returned reference for another conversation.
It must check authorized history before claiming it cannot remember or asking
for a repetition, and must clarify genuinely ambiguous references. This is
model guidance, not a guarantee that every model follows it. The module remains
optional; Core does not turn on Vault, unscoped recall or cross-chat access.

`tests/public/test_session_resume_tools.py` covers current-session resolution,
pagination, read/publication denial, foreign/invalid references, a four-day aged
canonical transcript reopened through a new runtime, and a real buffer compaction
with an intentionally lossy **stub** summarizer followed by exact history recovery.
These are deterministic storage/tool tests, not real-model or live-channel QA.

## Text around tools in a transcript page

The async SQLite helper
`openagent_core.memory.transcript_layout.transcript_segments` accepts a database
connection, the viewer's `AccessContext`, a session ID and the already-authorized
public rows of one page, up to 256 rows. It returns optional display segments
keyed by those message IDs. A tool row's segment precedes its card. The terminal assistant row
gets the remaining suffix, which can be empty. A missing key uses the ordinary
message presentation. Keep the original row IDs and content for navigation,
pagination and actions that operate on the complete message.

The helper verifies the visible tool order, text deltas and final frame of a
successful run against the current canonical public text. It can compute a
segment for a tool on an earlier page without returning the rest of the reply. Display
segments are slices of the canonical answer. Attachments and inline Views come
from the canonical parts reader with its current access checks. A rich part at
a text boundary belongs to the following segment. Text-only native rows
without ordered parts are eligible when their public projection is identical
and there are no rich links. Legacy, revised, incomplete, inaccessible and
oversized turns keep their usual presentation. The same run has the same layout
on every page. Bounds apply to each run independently and diagnostics do not
count toward its journal limit. Tool inputs and results stay out of the segments.


## Optional summary latency

By default every turn replays the whole stored transcript, which compaction
shortens when it nears the context limit. No rolling summary is made then: it
would repeat the transcript, bill one more call over the whole conversation after
each answer and hold the turn open until that call ends. A provider built with a
smaller `history_runs` leaves older turns out, so it still keeps a summary of
them. The rest of this section applies to that case and to hosts that configure
their own manager.

`SessionSummaryManager.acreate_session_summary` has a ten-second default
`async_timeout_seconds` budget for the provider call, including retries. On expiry
it cancels and awaits the call and preserves the previous summary. It starts no
background task that could mutate a persisted turn later. Hosts can configure a
positive finite budget on their manager, or explicitly set `None` to opt out.
Caller cancellation propagates. Synchronous summary generation continues to use
the model's own transport timeout. This optional maintenance budget does not
truncate the user's model response or its tool execution.

Runtime adapter failures retain the provider error category even when the
runtime has converted the exception into a terminal event. Only stable error
codes and constant public messages should be displayed to end users; provider
diagnostics remain private.

## Branching a conversation at a message

`SessionInspection.fork_text(context, session_id, message_id)` creates a
private SQLite session with the visible user and agent text through an exact
persisted message ID. The host must authorize `session.fork` for a direct
authenticated user. Core checks the source tenant, agent and access inside the
write transaction, and builds both the visible transcript and the provider's
history in the same transaction. A fork uses new IDs; it does not copy ACLs,
tools, execution state, summaries, files or attachment grants. It refuses
protected history requiring a provenance-aware copy and prefixes too large to
copy in one transaction.

`SessionInspection.transcript` gives each finished visible prompt and answer
a `message_id`: the durable row `fork_text` accepts as its boundary. The
entry `id` stays a presentation ordinal (`run-msg-N`). Streaming rows, history
imported into the run and non-text rows carry no `message_id`, because a fork
cannot start there.

Canonical `run.child` events can carry `provider_tool_call_id` in addition to
`child_run_id` and `child_session_id`. This optional field comes from the
executing provider call after child admission. A host can correlate it with a
tool ledger binding's `provider_call_id` or a provider status frame. Hosts
should check the viewer's access to the child separately before sending a
link or child stream. Observing the child does not run it again.

Provider tool identities are retained while consuming lazy tool generators.
A live delegation event therefore carries the exact calling tool ID even for a
streamed team tool. Parallel tool generators each keep their own identity.

The unreleased deferred-dispatch fix also passes this identity into the internal
`FunctionCall` used to execute a discovered runtime tool. That call is another
hop of the same invocation, not a new provider call. Without it, the inner
wrapper cleared the identity even though `tool.invoking` had already recorded
it: `run.child` then lacked the key needed to open the still-running child from
its card. Child execution scopes still clear the parent's identity; parallel
delegations do not share it. See the [source qualification](qualification/deferred-child-link-2026-11-12.json).


## Transport-confirmed outgoing messages

`Runtime.record_delivery(ConfirmedDelivery(...), context, source_run_id=...)`
records an already accepted provider message in the recipient's canonical
conversation. The trusted host verifies the provider receipt and maps its exact
account, destination and currently authorized principal before calling Core.
Core rechecks `run.submit` and `run.publish`; an optional source run must be the
current admitted execution in the same runtime. It does not run a model or
invent a user message. A provider/account/conversation/event key is idempotent;
reusing that receipt with different content is refused.

SQLite stores the outgoing text as an independent assistant message, includes
it in paginated history and transcript inspection, and preserves it across
provider history writes and restarts. The next engine prompt receives at most
the latest 20 confirmed messages within 64 KiB, marked as quoted history rather
than instructions. Truncation is explicit; older complete messages remain
available through authorized paginated session history. Native provider
snapshots cannot remove these independently recorded messages.

This generic contract does not grant cross-conversation access, validate a
provider token, or retry an external send. A host must distinguish accepted
delivery from history-recording failure so it cannot accidentally send twice.

## Reset under SQLite contention (beta82)

Team-router session erasure runs its synchronous SQLite store on a worker
thread. This lets the runtime loop finish another connection's pending commit
instead of blocking its own writer for the full SQLite busy timeout. Reset
storage errors propagate through all dispatcher providers: command handlers
report failure rather than acknowledging a reset that did not complete.

The regression holds a real SQLite write transaction whose commit needs the
same event loop, then verifies that forget completes and the stored resume row
is gone. Additional checks cover failed storage and completion of every provider
before a dispatcher error is reported. Long-term memory is outside this operation.

Beta83 also clears persisted resume state before any model has run after
startup. Reset correctness does not depend on a populated provider cache. The
regression starts a dispatcher with no cached model over an existing SQLite
session, then checks that its resume row is erased.

Each run records the model that answered it (`session_runs.model`, filled from
the provider run envelope when the run completes), so a client can label a turn
after a reload. Cancelled and interrupted runs may have no recorded model.
A turn rebuilt from the run journal carries that model too, falling back to
the provider run envelope for runs stored before the column was filled.
`SessionInspection.live_runs` returns the same `model` (and `model_provider`)
on each run of the live view.

`live_runs` joins the text of adjacent streamed fragments into one event with the
time of the first and the cursor of the last. It returns the newest 2,000 events
of each run, from at most its newest 20,000 journal rows; `truncated` is true when
earlier ones were left out. Before this it returned the first 2,000 rows, so a
long turn stopped changing on screen until it finished.

A host that keeps a live view open can call
`SessionInspection.live_state(context, session_id)` first. It returns an opaque
value that changes whenever `live_runs` has something new, including content that
was erased in place, at the cost of a few indexed lookups. It carries no content and makes no access decision: compare it
with the previous value, and call `live_runs`, which authorizes the reader, only
when it differs. Read it before `live_runs`, so that a change made in between
is found at the next look.

The envelope names the model the run started with. When that model failed and
a backup answered, the recorded model is the backup: the one that wrote the
most output in the run's per-model usage (`metrics.details.model`). The model
the run started with keeps the provider label the envelope gives it. History,
the rebuilt journal and the live view use the same rule
(`memory.operational.repository.answering_model`).

## SQLite sessions with a live host grant

When a session's visibility depends on an external resource grant, register its ID in the canonical SQLite database before publishing any transcript. Use the same SQLAlchemy transaction as the host's admission record. The ID is unique within this database. The registry contains no transcript content.

```python
from sqlalchemy.dialects.sqlite import insert
from openagent_core.memory.host_scoped_sessions import host_scoped_sessions, initialize_host_scoped_sessions

async with engine.begin() as connection:
    await initialize_host_scoped_sessions(connection)
    await connection.execute(
        insert(host_scoped_sessions).values(session_id=session_id).on_conflict_do_nothing()
    )
    await record_host_admission(connection, session_id)
```

Bind the host's current viewer to `SessionProjectionGuard`. The scalar and batch ACL readers consult it for marked sessions, including administrative operations. The response publisher rechecks access before releasing the result. Search without a viewer suppresses these sessions even if it still holds an earlier cached hit. A plain session fork cannot carry the source grant. Keep the marker with the transcript when backing up or transferring state, and retain the host's resource authorization when restoring it.

### Short-lived session locks

Compaction and bound event delivery share a lock implementation. Their
lock pools remain separate. Compaction uses the current runtime's registry,
and event delivery keys include the event loop. An owner keeps the lock
alive until release. Queued callers retain the same mutex during handoff,
even if the first waiter is cancelled. Once the last reference is gone,
the pool forgets the ID. Background compaction and event delivery therefore
need no subsequent foreground turn to release an idle lock.

## Interleaved history and activity

In the SQLite operational reader, `transcript_after` returns optional
presentation rows keyed by the ID of an authorized user or tool message.
Append them immediately after that message. Keep the parent ID and ordinal
for pagination, and use each supplemental ID for display identity only.
These rows describe discovery, delegation and unfinished replies. They
are never model input, executable tool requests or editable messages.
On a stopped turn, earlier fragments keep their place between calls and
carry `completeness: partial`. Only the last row marks the terminal outcome.
A terminal turn without a saved answer can show its interrupted state even
when no public prose survived. The reader omits private or ambiguous evidence,
and checks a child session independently before exposing a link. If the
journal exceeds the per-turn limits, the stored messages still stand.

New native writes advance the history revision and update existing activity
entries in the same transaction. On first open, a one-time repair catches
up stale activity times for listed native sessions. It does not create feed
entries for internal work, resurrect withdrawn entries or rewrite messages.
See [history continuity](history-continuity.md) for the separate model view.
