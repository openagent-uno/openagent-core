<!-- Concrete host labels in this historical record are anonymized; original bytes and hashes are retained in the protected operator audit. -->
# Embedding architecture

## Packages and products

`openagent-core` contains the runtime contracts and the existing agent engine.
Its minimum installation has no third-party dependencies and starts no services
on import or construction. The optional `engine`, `providers`, `modules`,
`retrieval`, and other extras are selected by the host. SQLite operational
storage and the generic capability host are separate distributions.

`openagent-tools` owns independent computer tools and sidecars. The core does not
import a computer tool or install a binary. A tool provider can be used without
the agent engine. The product monorepo `openagent` owns the standalone server,
app, CLI, MCP bridge, native identity, dashboards, configuration, installers,
updaters, and support integrations.

An embedding host imports pinned library distributions into its own worker.
Its control plane owns authentication, delivery, projections, connector policy,
resources, isolation, limits, credentials and persistence provisioning. Core does
not require a particular control-plane language or orchestration platform.
The runtime accepts resources already prepared by the host and has no Kubernetes
dependency. A minimal host can supply an external identity authority
and a fixed capability catalog without standalone product services.

## Lifecycle and ownership

Optional behavior follows the uniform descriptor and surface contract documented
in [modules-v1.1.md](modules-v1.1.md). The runtime receives an explicit
`RuntimeProfile`; installed wheels are inert until that profile selects them.

```python
runtime = Runtime(settings, services, modules)
await runtime.start()
try:
    accepted = await runtime.submit(request, verified_context)
    result = await runtime.wait(accepted.run_id, verified_context)
finally:
    await runtime.close()
```

A host may construct `RuntimeSettings(agent_id)` with no local workspace.
The kernel runs against the supplied store and executor. File-based services
must be explicitly provisioned with an absolute workspace. Inside a workspace-free
runtime, resolving default config, DB, or vault directories raises an error
instead of using the operating system user's home. File-backed executors and
modules still need their own storage configuration.

Construction does no I/O. `start` opens only explicitly owned storage and modules;
it recovers incomplete runs without repeating effects. Module startup must clean
up a partially opened module. `close` cancels its exact runs and closes only its
owned resources. `AgentExecutor` adapts the preserved algorithm to this service.
Provider selection, model catalog loading, builtin selection, identity setup,
dashboard migrations, voice factories, and warmups are product bootstrap work.

Per-agent paths, cancellation, compaction, credentials, hooks, vault services,
provenance, and child execution limits belong to the runtime instance. Host code
converts environment configuration to explicit settings. Provider constructors
receive their own credentials; they do not export keys into `os.environ`.

Hosted Team delegation uses `Runtime.spawn`, including delegation to all members.
The dispatcher binds each actual member object to the exact configured model
reference; the host's `ModelCatalog` reauthorizes and resolves it. Display labels,
legacy session metadata and provider arguments cannot select an identity or
recover a model reference. Missing bindings or mismatched execution contexts fail
before model I/O, with no legacy storage fallback. Child requests inherit the
parent's accepted attachment references, authority, audience, scopes and temporary
leases; the mission is authored by the host agent. The legacy member-session flag
does not disable canonical child sessions in a hosted Runtime.

`Runtime.spawn` derives depth and root from admitted run lineage and enforces
instance-local depth, per-depth concurrency and per-chain concurrency limits. The default depth is one: a main run may fan out to workers, but a worker cannot admit grandchildren. Workers use a single model with their normal authorized tools, without an implicit routing team. A host must deliberately opt into a deeper envelope.
Separate depth tiers allow a parent to wait for its child without exhausting that
child's slots. Authorization is rechecked after waiting for capacity, and parent
cancellation cancels the exact admitted child. Child failures remain failures.

## Identities, audience, and ingress

`PrincipalRef` contains `authority`, `tenant_id`, `subject_id`, and `kind`.
`ExecutionContext` separately records the immutable author, run initiator,
execution authority, audience, scopes, delegation, and temporary capability
leases. Only authenticated host code constructs this context. An HTTP body cannot
choose it. The core has no signup, password, user directory, or organization model.

The same session can receive multiple users' messages. Different author/context
pairs never merge into a turn or inherit each other's credentials. Children keep
the initiating authority while their author is the agent. Read, replay, execution,
tool output, and final publication are separately authorized against current
policy. Shared output requires authorization for its actual audience.

An authenticated host may preserve an external sender as `author` and
`initiator` while selecting a distinct channel-granted `authority` and an
explicit channel/session audience. Every principal still uses the same host
tenant; an external identity namespace does not permit cross-tenant execution.
The host owns sender verification and grant policy, including revisions and
revocation. Core carries that context through admission, tool invocation and
publication, and rechecks current policy for replay without rebinding the
original admission. The neutral regression
[`test_external_channel_authority.py`](../tests/public/test_external_channel_authority.py)
qualifies this existing public contract through Runtime, SQLite and a function
capability. It does not qualify a live channel, provider or released package.

Device capabilities are tied to a verified ingress instance and generation.
App dashboard registration is independent from the local-device consent. CLI and
channel turns do not acquire dashboard tools merely because an app is connected.
Disconnect, revocation, or generation replacement prevents new calls. A delayed
disconnect cannot revoke a newer lease. Synchronous children may inherit the
turn's lease; durable automation cannot retain it.

## One tool dispatcher

Discovery returns descriptive names, schemas, target labels, and opaque
`tool_ref` values. Calling a tool requires its exact reference. Source, target,
identity, and generation are registered by the host and cannot be replaced by
tool arguments. Two sources may expose the same name; execution never falls back
to another source. Full MCP content, structured output, errors, and metadata are
retained through the public dispatcher.

Product registrations are immutable through user management APIs. Mutable user
registrations are restored through a distinct trusted host path. REST, marketplace
imports, MCP manager tools, PTC, and workflow calls must use the same catalog and
management services. Runtime tool dispatch persists invocation intent before
executing the effect and persists its authorized result afterwards. An uncertain
or interrupted effect cannot be silently repeated.

Background job notifications contain a logical source, output tool, arguments,
and result summary. The core does not own the computer process. Queues are scoped
to the full execution context so another user/device cannot receive those results.

## Run authority and delivery

The host allocates `run_id` and `idempotency_key` before sending. Acceptance,
input author, terminal transitions, events, and invocation receipts use the
canonical runtime store. The same key with different input or author
is a conflict. Disconnecting an observer does not cancel an accepted run.

Within a runtime, turns and deferred provider-session release actions share a
lock per tenant and session. The lock stays registered while an action holds
it or waits for it, and is reclaimed as soon as the last action leaves.
Session history remains available in the durable store after the lock is gone.

Cancellation targets an exact run. A host may reserve cancellation for an
authorized run whose HTTP acceptance is uncertain. The reservation uses the
existing immutable domain event log; it invents neither a message nor a session
owner. If the delayed request arrives, its real author and input are stored with
terminal cancelled status and no executor starts.

embedding-host's delivery record tracks attempts, leases, frozen input, acceptance,
and uncertainty. Its runtime projection consumes durable events with a cursor.
The 16-minute execution deadline belongs to the runtime; the acceptance request
has a short timeout. A failed HTTP read triggers reconciliation of the same run.
`cancel_requested` remains an intention until the runtime confirms the outcome.

`AgentExecutor` treats a terminal `run_stream` frame with `errored: true` as a
failed durable run. The frame's `error_public` may explain the failure to the
caller, but its `text` is never persisted as a successful assistant reply.
Hosts should use this public adapter for ordinary engine execution rather than
copying its stream loop into product code.

A child run that fails or is cancelled is never returned as an answer.
`delegate_task` reports `status: "error"` with the public reason of the child, its
partial text if any and its session. A Team leader, a workflow AI node and a
scheduled task receive the same reason and record their own failure.

## Prompts and memory

Every agent execution composes the mandatory framework, applicable module rules,
host instructions, and verified dynamic context. The host system prompt cannot
replace framework blocks. Block revisions and hashes are recorded in each run;
stable and dynamic blocks have separate cache identities. Tool documentation is
not silently promoted to framework authority.

The inventory maps original tool and vault rules to explicit tests. Vault recall,
successful saves, note patches, deduplication, quality gates, links, rename,
frontmatter, dream child sessions, provenance, Git history, citations, and end-of-
turn reminders move together. The initial reminder and every-third-turn cadence
are preserved. Only successful writes from trusted module semantic effects count
as a save; a custom MCP cannot forge that effect. Read-only or restricted-audience
memory never imposes an unauthorized write requirement.

### Host-owned document vault

The host binds a `DocumentVault` independently of the `RuntimeStore`. The
document tools, personal catalog and provenance checks share that binding.
Hosts can supply the [MongoDB vault and runtime adapters](mongodb-storage.md)
independently of each other and of the settings and model catalogs.

A host can bind a database-backed vault to a workspace-free runtime. Install
the engine dependencies and the vault module. Supply an async SQLAlchemy engine
for SQLite (aiosqlite) or PostgreSQL (psycopg 3), a trusted space resolver, and
the same authorizer used for the runtime.

```python
from openagent_core import DocumentVault
from openagent_core.memory.vault.documents import SqlDocumentVault
from openagent_core.modules import ModuleConfig, ServiceRegistry

vault = SqlDocumentVault(engine, authorizer, resolve_space)
await vault.initialize()  # provisioning, before workers start
registry = ServiceRegistry({DocumentVault: vault})
vault_config = ModuleConfig(frozenset({"service", "agent_tools", "host_api"}),
                            {"backend": "documents"})
```

Pass the registry to `RuntimeServices` and select `vault_config` in the
runtime profile. The host owns engine shutdown. Resolve the space from verified
identity and grants on each call. One space is a single access domain within a
tenant and agent. Personal and group vaults need distinct space IDs. The
authorizer must evaluate the complete audience on `memory.publish` and the
initiator on `memory.read` or `memory.write` for a `vault-space` resource.

With the agent tools enabled, the module instructs the agent to record a
lasting preference or correction volunteered in conversation, subject to the
turn's write grant. One-time choices, credentials and statements excluded by
the user are outside that instruction. A successful note revision carries its
originating run and session. Hosts can inspect the revision and qualify this
behavior with their configured model.

The module exposes Markdown CRUD, revisioned reads, full-text search, cursor
pagination and incoming links by full vault-relative path. Revision zero creates a
note. Edits require the observed revision. Forgetting erases all logical revisions
and search entries and retains a tombstone against stale writes. The host applies
its own backup retention. Active content, revisions, outgoing links and search
state change in the same transaction. Agent recall and federated search consult
the authorized document service. A local vault continues to use the files backend
and the existing Git and quality tools.

### Shared passage retrieval

The [passage retrieval contract](vault-retrieval.md) lets a trusted host select
live revisions and individual Markdown blocks across private and shared spaces.
The SQL adapter indexes passages at publication and supports independent
full-text and semantic ranking through one bounded read. Embedding and query
calls use the caller's existing identity and audience.

### Personal API

The HTTP gateway accepts an optional `resolve_personal_context(request, catalog)`
async context manager. Authenticate every request and yield a context for one
principal and that same audience. Its session ID is a routing context only.
Browsing creates no session or run. Pass `personal_prefix` to mount a custom
route. Python and TypeScript export `PersonalClient`.

* `GET /api/v1/me/sessions` lists active authorized conversations. Use `q` to
  search, `ref` for the exact session detail and `cursor` to continue.
* `GET /api/v1/me/memories` lists the document space selected by the host. Use
  `q` to search, `path` to read one exact Markdown document and `cursor` to
  continue an ordered list or search. Both catalogs support limits from 1 to 100.

### Automatic recall from document memory

With automatic recall enabled, the document backend searches for bounded lexical
overlap in the caller’s authorized space before the provider request. Explicit
`vault_search` keeps its exact all-term query and pagination. Automatic recall
uses up to 12 literal terms, excluding function words in English, Italian,
Spanish, French, German and Portuguese, and returns up to eight references with
at least one shared term. The SQL adapters rank by the number of distinct matching
terms and use path order for a single term. MongoDB uses its indexed text score.
Each adapter breaks score ties by path.

An embedded host can bind `openagent_core.memory_access.DocumentRecallQuery`
in its service registry and implement `async select_query(context, raw_input)`.
Return the last verified user message from the host's envelope, or `None` to skip
the search. This text selects references; the model still receives the original
turn. Without a selector, the existing configured query marker is honored, and a
long prompt is sampled from both ends. Both the space and each returned note
require read and publication rights for the audience. The run revalidates the
notes before sending to the provider and on subsequent publication.
`await vault.contains(context, path)` checks live space membership without
loading Markdown or binding its contents to a read receipt.

### Scheduled document-vault dreams

The optional document worker sends a memory-maintenance turn through the
configured runtime executor. It reads and edits notes with the native vault
tools. The files backend keeps its existing standalone maintenance and Git
behavior. Document maintenance uses the vault's durable queue and works
without a filesystem, browser, editor, or connected personal device.

Use `DocumentDreamQueue` with the vault's SQLAlchemy async engine, or
`MongoDocumentDreamQueue` with its MongoDB database. Pass the queue as
`dream_queue=` and call `vault.initialize()` at provisioning time. Construct `DocumentDreamWorker(queue, resolve_context,
vault.resolve_space)`, bind it under its type in the service registry and
select the vault surfaces `service`, `agent_tools` and `workers`. Omit the
worker surface on an API-only instance. A host-managed task pool can call
`worker.run_due_once(runtime)` directly. Each tick admits or observes at
most one eligible space. Configure fleet capacity, model account and token
budget through the host's normal admission policy.
The model's document-maintenance decisions can include a bounded sample of
current authorized notes. The native provider reads at most four excerpts of
768 characters from indexed notes in the selected space. Current
membership, vault grants and note provenance apply to publication. A populated
sample starts a tool step on providers offering document reads or the tool
catalog. The model can then inspect related notes, preserve text, add a supported
link or finish without an edit. The durable request retains the same input
across worker replacement.


Document tools preserve case, spaces and Unicode in a supplied vault-relative
Markdown path. Their catalog checks malformed arguments after authorization and
before recording a tool invocation. A failed conditional note write returns a
structured `revision_conflict` with `effects=none` after transaction rollback.
Read the exact path and reconcile before a new conditional write. External
executor and publication failures retain their usual uncertain-effect handling.

SQL hosts can supply an asynchronous `enrolled(connection, scope)` callback
to read consent inside the note transaction. MongoDB hosts supply asynchronous
`enrolled(scope)` to check live consent through their host service. In both
cases the queue marker and document update commit together. Edits in spaces
without consent leave the maintenance queue empty. Manual requests, scheduled
occurrences, live work and historical evidence reads recheck current consent
and the relevant host grants.

Document changes mark their space dirty inside the same transaction. Writes
in one maintenance pass share a generation. A foreground edit or deletion
invalidates pending derived writes from that pass. The next pass observes
the new revision. Worker leases coordinate claims across hosts; after a lost
receipt a successor reconciles the same run ID through the runtime ledger.
Terminal failures and denied grants are recorded without replaying effects.
The next admitted change or explicit request can schedule another pass.
Supply a host `next_due(scope, now)` callback returning a Unix timestamp to
select maintenance windows or use the default delay after the first edit.
A manual `await queue.request_now(vault, interactive_context, request_id)`
checks the caller's grant and deduplicates the request. Additional manual
requests join an active pass. Foreground note mutations schedule a new pass.

The trusted `resolve_context(claim)` callback reconstructs a stable, live
delegation for `claim.tenant`, `claim.agent`, `claim.space` and
`claim.session_id`, with `claim.context_scope` in its scopes, the authorized
result audience, `deferred=True` and no interactive device leases. Return
only a context whose credential scope and tools are restricted to this
vault; apply that restriction in the host authorizer on every discovery,
call and publication. The worker checks the catalog at admission and
requires `memory.dream`, read, write and publication permission. Every vault
operation rechecks its bound space and live delegation. The maintenance
session records the engine's answer under the same audience. Note edits
retain the observed revision and run provenance in the vault history.


### Reviewing canonical activity in a document dream

For a second mission, bind `openagent_core.dream_evidence.DocumentDreamEvidence`
under its type on the worker and every API replica that serves dream history.
The constructor takes an async `resolve_sessions(context, scope)` callback.
The scope contains `tenant`, `agent` and `space`. The context is the original
deferred grant with the maintenance session ID and the complete result audience.

Return `None` for an opted-out space, or a tuple of `SessionRef` objects for
that occurrence. An empty tuple authorizes a review with no sources. Select
the references using trusted host ownership and sharing records. Materialize
a stable selection per occurrence when choosing recent sessions. Perform live
consent checks on every resolution, including when an API worker reconstructs
the original grant after a restart. Grant `memory.dream.review` on the vault
space and `session.read` and `run.replay` on each source for the full audience.

```python
from openagent_core.dream_evidence import DocumentDreamEvidence

registry.bind(DocumentDreamEvidence, DocumentDreamEvidence(
    resolve_sessions,
    max_sessions=4,
    runs_per_session=4,
    lookback_seconds=86400,
    max_bytes=16384,
))
```

The second mission uses one parameterless tool, `vault_review_activity`. Its
queue receipt serializes the transition from editing notes to reviewing
activity. Further note mutations and duplicate reads in that pass fail.
The catalog confines document dreams to the native vault source for the whole
turn. Workflow and schedule proposals are text for the authorized recipient.
The runtime withholds intermediate model output after the review begins and
publishes the authorized conclusion in the maintenance session.

SQLite, PostgreSQL and MongoDB examine each selected session's last 16 admitted turns
and return eligible terminal runs inside the lookback window. Each run
contributes up to four recent user/assistant excerpts of 256 characters and
eight recent lifecycle/tool event kinds with classified outcomes. The adapters
enforce the session and original turn audience. SQLite skips legacy turns
without admission identity. Provider diagnostics, tool arguments, tool result
bodies and private reasoning fields are excluded from the projection. The
sample covers the selected conversations. It can establish an observed
failure, while a fleet-wide failure rate requires separate telemetry.

Hosts may choose 1–8 sessions, 1–8 returned runs per session, 256–65,536
encoded response bytes and a 1-second to 7-day window. Whole runs are omitted
when they would exceed the byte limit. The response signals truncation.
Each occurrence consumes at most one review budget across competing tools.
Source authorization and bounded checks may reread those same rows for
publication or replay. A durable receipt records the binding and hashes of
the exact excerpts and outcomes shown. The personal catalog, session search,
run/event APIs and final answer check the original delegation, the current
viewer, the live selection, source ACLs and current sample before returning
evidence. Redacting a sampled message or withdrawing the grant makes the
derived history unavailable. New unrelated turns leave the receipt readable.
Serve this history through the authorized run and session APIs. The legacy
operational search index and saved application displays omit dream content.

## Automations

The existing scheduling, timezone/DST, workflow, and delivery algorithms remain.
Definition mutations and delegation capture share one transaction through
`AutomationRepository` and the host management service. Enqueue/commit/poll
operations use a separate repository session so waiting cannot hold a write lock
against the scheduler.

An unattended operation uses an explicit revocable grant for a particular
definition digest/revision. `Runtime.execute_operation` admits a trusted host
executor through the same run authority. Its versioned definition is part of the
request fingerprint. Tokens are resolved in an ephemeral execution scope; they
are never stored in the context. Existing definitions need their actual historical
authority resolved during migration; the installation owner is never guessed.

## Standalone document management

The document administration adapter uses the same space resolution and
revision checks as agent tools. Opening a graph or running the quality gate
constructs a transient in-memory index for that authorized space. An ordinary
note deletion retains its revisions. The explicit forget operation also erases
the revision bodies. Concurrent writes using a stale revision return a conflict.

### Cloud attachment bytes

Bind `SqlObjectArtifacts(engine, S3Chunks(client, private_bucket), authorizer)`
to `attachments.publisher` after calling `initialize()`. The host owns the
async S3 client and SQLAlchemy engine. Uploads stream into bounded chunks with
SHA-256 integrity checks. Content keys are namespaced by tenant and agent. One
SQL row publishes the ordered manifest and binds the artifact to its producing
run, session and recipient list. The byte store stays private after a failed
upload. Retention procedures may collect unreferenced chunks after in-flight
uploads have drained. During delivery the reader checks authorization and
integrity for each chunk. Set the gateway's `resolve_artifact_context` callback
to serve the artifact content URL using the caller's current verified session.

A runtime bounds the number of locally admitted active runs with
`RuntimeSettings.max_active_runs`. At capacity, the authenticated gateway
returns HTTP 429 and a retry interval. An exact retry still reads its original
receipt. PostgreSQL workers share one LISTEN connection per process/store.
Run completion and session turn handoff wake interested observers after commit.
Every observer rereads the durable record and live policy on wake or timeout.

PostgreSQL stores the due time of an active operation when its current segment
finishes. A worker uses the indexed deadline and transaction notifications to
wake for a continuation. A periodic durable read covers notification loss.

During an admitted turn the document vault records the paths and revisions it
returns via read, search, list and backlinks. A write records those dependencies
in the same transaction. Forgetting a source removes the dependent revision
tails transitively, restores the last independent content where available and
refreshes search and history. Provenance is scoped to the selected memory space.

Hosts with personal and shared vaults bind `PersonalMemoryCatalog` to their
live space directory. The personal memory endpoint then returns an ordered
page across all readable spaces. Each note includes its space ID and
visibility. Send the space ID alongside the logical path for detail reads.
The directory selects a scope on the original verified identity and the vault
rechecks that scope before returning rows. Equal paths in different spaces
are independent identities.

An existing host scheduler can drive the same queue with
`DocumentDreamWorker.run_occurrence`. It supplies an already admitted scheduled
context and its stable occurrence ID. Retries join the same durable receipt and
the caller observes the actual terminal status of the delegated vault turn.
