# Product-local derived content privacy

These are opt-in public Core contracts. The host authenticates the
provider receipt, checks local access, binds provider/app/store/consent identities,
and owns its durable delivery queue. Core supplies provenance, canonical writers,
local export/redaction and durable per-revision progress. Core exposes no internal
HTTP service and the OAuth broker receives no exported customer content.

## Trusted provenance and admission

`ContentOrigin` binds tenant, source, group and original consent generation.
Generation is independent of a rotating credential version. Customer and order
subjects must come from verified provider schemas. `nonpersonal=True` retains
app/store provenance for inventory and technical metadata: customer redaction
preserves it, while whole-store redaction selects it. Unknown subject scope blocks
customer-specific completion; it does not authorize deleting another customer.

`ContentRevision` identifies an exact canonical artifact, revision and digest.
Parents propagate lineage within the same tenant. Missing or changed parents fail
closed. `ToolResultProvenance` partitions every normalized JSON leaf using typed
`ContentFragment` paths; `JsonStringBoundary` addresses duplicated JSON encoded
inside a text result without deleting unrelated records. Overlaps, unclassified
leaves, duplicate encoded keys and changed digests are rejected.

The host registers `invocation_provenance` and `result_provenance` on
`CapabilityCatalog.register`. Invocation scope is written durably before API IO;
result fragments are validated before canonical publication. These callbacks are
host APIs, not tool arguments or model-controlled annotations. Both local
publication authorization and the exact registration are checked after IO and
again after an asynchronous result callback. A replaced source cannot publish its
private response. Tool failures retain bounded type/effect metadata and do not
silently retry a possible mutation.

A host explicitly binds `ToolResultPrivacyPublisher`,
`EngineContentPrivacyWriter` and `SessionJournalPrivacyWriter` in Runtime services
before recovery and capability admission. A source requiring provenance cannot
execute without the canonical publisher. Protected runs refuse capabilities
without an explicitly qualified canonical writer before IO. This preserves
ordinary custom MCP discovery and ordinary unprotected calls.

## Canonical SQLite services

The ledger and canonical RuntimeStore share one local database. Public adapters:

- `SqliteContentPrivacyStore`: immutable requests, source fences, parent lineage,
  leased jobs, exact revision targets and durable progress.
- `SqliteToolResultPrivacyPublisher`: invocation/result publication, generated
  run/replay provenance, admitted execution origins and source-session resources.
- `SqliteRuntimeContentPrivacySink`: exact public invocation/message/event/output
  export and erasure, retaining run identities and unrelated human/provider data.
- `SqliteEngineContentPrivacy`: canonical legacy/public transcript, recap, child
  mission, rolling summary and changed state-leaf copies. Stale archived runs
  cannot resurrect erased fields. Unscoped restore of an already protected
  session or protected run is fenced; unrelated human sessions are retained.
- `SqliteSessionJournalContentPrivacy`: atomic MemoryDB journal publication and
  selective export/redaction. Generated tool status accepts only the shipped
  bounded `{text: string}` schema; raw tool payloads require a trusted partition.
- `SqliteOperationalSearchPrivacy`: canonical outbox/index/FTS refresh and checked
  erasure. External indexes require their own qualified adapter.

Sinks compare exact revisions and preserve changed human content on conflict.
SQLite cell erasure and a successful truncating WAL checkpoint are required;
blocked readers prevent completion. The ledger snapshots export targets at
request admission and fences matching late redaction writes. Replays are
idempotent only for the same immutable request.

For an authenticated host to acknowledge a completed redaction,
both `SqliteContentPrivacyStore` and `PostgresContentPrivacyStore` implement
`ContentPrivacyCompletionReader`.
Call `completed_redaction(request, required_surfaces=...)` on the canonical
storage owner. Supply the entire expected `PrivacyRequest` and the minimum
surface set required by the host. A read-only database snapshot compares the
persisted request, immutable ledger coverage, terminal job state and every
recorded revision target. It returns progress only for the exact completed
redaction with zero remaining revisions. Missing work, partial erasure and
insufficient coverage yield no completion. A reused identity with a different
request raises `PrivacyConflict`. PostgreSQL reads the scope, policy and
target counts in one transaction set to read-only, with one query and no
worker lease. A job with no targets still requires a persisted terminal
request. The caller must attest the configured storage surfaces before
processing any job, including jobs with no targets.

The readback does not enqueue a job or run a sink. The host must authenticate
the storage owner and match the expected request before using this result to
update its own durable delivery record. A progress payload supplied by a
caller is not evidence from the storage owner.

## PostgreSQL ledger and canonical public-run publisher

Start `PostgresRuntimeStore` and initialize
`openagent_storage_postgres.content_privacy.PostgresContentPrivacyStore` for its
schema. It implements the same `ContentPrivacyStore` contract, persists immutable
provenance and requests, and uses the database clock to lease erasure processing
across workers. Writers and request admission serialize on the same transactional
metadata lock. External synchronous publication requires a previously recorded
recovery intent and retains the lock until the admitted writer finishes, including
on cancellation. Parent revisions, generation bounds, tenant isolation and
required sink coverage follow the existing contract.

To bind the canonical public-run adapter, construct
`PostgresContentPrivacyStore` and
`openagent_storage_postgres.runtime_privacy.PostgresToolResultPrivacyPublisher`
before the runtime store starts. Register that same publisher as the
`ToolResultPrivacyPublisher` in the runtime services. The store initializes its
ledger and provenance schema before recovery. Its public-run writer and the
ledger use the same PostgreSQL transaction, including invocation scope,
tool results, canonical tool messages/events, generated output, and lineage
from previous or parent runs. Known invocation scope must be supplied before
provider IO to protect the initial arguments and fence dispatch. A result-only
callback binds provenance from its trusted result at publication.

`PostgresRuntimeContentPrivacySink` redacts or exports exact logical JSON
fragments from this public-run storage, retaining unchanged identities and
unrelated fragments. A changed canonical revision blocks erasure. PostgreSQL
MVCC, backups and physical WAL retention remain host custody. Complete
runtime-content coverage additionally requires qualification of engine context,
compaction, journal, managed files, Vault, in-memory context, and enabled external
copies. Bind those adapters and qualify the history baseline before admitting
protected tool execution or reporting an erasure complete. A metadata ledger,
including an empty target list, needs the same immutable coverage attestation.

## Pending text delivery and cached context

`StreamSession` binds output frames to origins read from the installed host
publisher. It checks the current source fence before observer/queue publication.
Its public transport methods are `outbound_origins`, `authorize_outbound`,
`release_outbound` and `purge_outbound`. A host enqueues the durable redaction fence
before purging. Matching queued frames are removed; human and unmatched frames
remain. Mixed or unknown customer scope and matching in-flight frames block the
receipt until resolved. A channel revalidates dequeued frames before egress.

Canonical RealtimeChannel rechecks every transport retry and releases pins after
delivery/discard. Its actual sender still receives authorized protected text;
unattested observer/replay-cache callbacks do not receive a second protected copy.
Canonical BatchedChannel checks collected frames and rechecks before returning
its reply. External channel copies require their own delivery/erasure policy.
Protected media and rich attachment output require a managed sink and are fenced.
This text qualification does not attest a media subsystem or arbitrary observers.

`SessionControl.invalidate_context` drains known cached model context while
preserving persistent sessions. The host invokes it after source fencing and
before reporting completion. Unsupported provider resume state or cleanup failure
blocks the request; destructive `forget_session` is not a substitute.

## Coverage and historical baseline

The immutable default required surfaces are transcripts, compaction, children,
Vault, attachments, files, search, run replay and session journal. A host must add
its enabled external persistent surfaces. Missing coverage blocks even a request
with no tracked targets. Configuration or model labels cannot attest coverage.

`SqliteContentPrivacyStore.qualify_empty_history()` admits a new canonical cohort
only after reading the known history/copy tables, configurable legacy session
schemas and the canonical `backups` directory. Nonempty unknown history, orphan
copies, unreadable snapshots and symlinks are retained and block admission. The
baseline result is durable across restart; it is not a retrospective classifier
or permission to delete historical data. Actual writer/fence qualification is
still necessary. A blocked baseline cannot silently become admitted by deleting
its history.

For a fresh PostgreSQL history, set `protected_history=True` on
`PostgresRuntimeStore` and install the canonical tool result publisher with
full required coverage before startup. Use a new, dedicated schema. The
first start creates the schema and records its agent in the same transaction
as the runtime tables. Existing unreserved schemas are rejected even when
empty. A concurrent ordinary startup and a protected startup cannot both
claim the namespace. Compatible workers can reopen it after restart.

This policy applies to workers using the current storage implementation.
Keep old binaries, direct writers and independent roles out of the schema.
The reservation proves how the history started. It does not attest backups,
model caches, other services or completion of any redaction. Include their
coverage in the host policy and verify actual withdrawal separately. The
default remains ordinary operation on unreserved schemas.

Protected pre-DDL and migration snapshots are fenced before destination creation.
Vault/Git/Node, attachment delivery, unmanaged files, shell/editor writes and
external MCP/channel caches without exact lineage remain unsupported for
protected runs. Registering a filesystem root or relying on a temporal origin
cannot attest arbitrary files or old Git revisions. Managed file/attachment
adapters require trusted exact pins, parent revisions, shared admission locking,
and conflict checks. They do not repair untracked historical copies.

## Encrypted exports and durable completion

`EncryptedPrivacyExports` uses a host-supplied cipher, request authorization and
mandatory per-source revision authorization. Export copies inherit exact parents
in the same source fence and remain encrypted locally. `resource_for_revision`
resolves canonical source sessions; hosts check current `run.read` authority and
bound parent walks for earlier encrypted exports. One inaccessible bundle part
blocks the whole delivery before any plaintext is released.

`seal` means staging is ready, not that the recipient received it. `download`
rechecks access and revocation; `acknowledge` rechecks again before durable delivery
completion. Later erasure also selects earlier encrypted export copies. The host
only marks its provider action complete after all canonical sinks, cache/queue
cleanup and authorized export delivery have succeeded. A broker transport ACK
means durable receipt only.

## Qualification boundary

Source tests use actual Runtime/SqliteDb/MemoryDB writers, catalog invocation,
selective schemas, compaction/children, search, snapshots and encrypted spool APIs.
Consumer tests use owned product routes and text transport with synthetic provider
fixtures. These are distinct from installed wheel qualification and real provider
consent, multi-server credential rotation and privacy-webhook acceptance.

The beta 22 / product beta 39 candidates still require exact installed dependency
closure and release review. Common Shopify enrollment remains disabled until
product-local actions and the real two-server/provider gates pass. No source-unit
receipt alone authorizes activation.

## SQL document revisions in a run

The SQLite and PostgreSQL runtime stores commit opaque revision receipts before a document read, search result, graph, backlink or revision list reaches an admitted turn. The vault owns the mapping from each receipt to a tenant, agent, space, path and immutable revision. Writes derived from a protected conversation inherit the revisions verified for that turn. Child and durable continuation admissions copy their parent's receipts in the transaction that records the new mission. A restart reloads these bindings before execution.

Core rechecks the current vault binding, space, audience, authority and surviving revisions when publishing, replaying and returning a final answer. Forgetting a revision, including a derived revision, blocks historical run output and tool replay. A rolled-back forget leaves both the note and the authorized history accessible. Whole-session projections and search hits require every contributing document grant. Native model history checks individual earlier turns, omits inaccessible turns and can continue with independent messages in the same session. A model using a retained earlier turn inherits its receipts before receiving its text. SQL document profiles use this canonical conversation history on both storage adapters, including when the worker has a local workspace.

The host must route readers through these Core services. Backups, database administrators, external recipients, arbitrary custom observers and model-provider retention have separate custody. The canonical run ledger retains the original payload behind the live authorization checks. A backup restore or binary downgrade must retain the vault mappings, run receipts, current revocations and a reader that enforces them before reopening access.

### Interrupted session recovery

Repairing a stale turn can create a second copy of generated text under a
different JSON path. Both legacy repair writers therefore check for engine,
journal and runtime provenance under the same SQLite write lock as the
conditional update. A managed session keeps its original paths so an
in-place erasure remains effective. Historical, untracked repair blocks stay
out of provider and transcript reads for managed sessions. Compaction skips
such mixed sources until they can be handled by a managed writer.

A redaction marker can replace the entire terminal payload, including its
event kind. Neither the live view nor the reopened transcript may infer that
reply from earlier deltas. A new provider request also excludes runs with
withheld output. This does not remove independent user messages from the
transcript or rewrite stored history.
