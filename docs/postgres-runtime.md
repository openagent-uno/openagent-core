# PostgreSQL run and session storage

Install the matching `openagent-storage-postgres` wheel alongside the runtime. The authenticated host resolves principals and audience, provides an authorizer and executor, and injects the store.

```python
from openagent_core import Runtime, RuntimeServices, RuntimeSettings
from openagent_storage_postgres import PostgresRuntimeStore

store = PostgresRuntimeStore(dsn, agent_id=agent_id, schema="openagent_runtime")
runtime = Runtime(settings, RuntimeServices(store, executor, authorizer))
await runtime.start()
```

Use a dedicated database or private schema with a trusted database role and transport. The role must own or be permitted to create the selected schema and its objects. Each running process creates a data pool (8 connections maximum by default) and a fresh worker identity. Budget one dedicated lease-renewal connection and one notification listener per runtime in addition to the data pool and any optional serving-generation pool. Configure one data pool per runtime and close the runtime during normal shutdown. Schema selection belongs to host configuration. Session IDs are unique within an agent namespace. User identity comes from the host's authenticated execution context.

This adapter stores canonical runs and sessions. Automation definitions, queues,
and scheduler run projections have their own [scheduling store contract](automation-host-contract.md#durable-cancellation-on-the-scheduling-store).

## Worker health and replacement

The worker renews its existing identity against the PostgreSQL clock during idle
periods and while requests are running. Run cancellation and orphan recovery
use a different task and connection, so a slow ledger query cannot pause
renewal. The heartbeat never revives an expired or missing identity.

`await store.worker_lease_ready()` checks the exact worker, including while
another worker for the same agent is healthy. It returns false for a stopped
store or an expired or missing identity. A failed database observation raises.
To monitor these conditions over HTTP, create the optional gateway with
`worker_health=True`. Its two GET endpoints return `worker_lease` and disable
caching.

| Observation | /health/ready | /health/live |
| --- | --- | --- |
| Valid worker and serving generation | 200 ready | 200 ready |
| Expired or missing worker | 503 expired | 503 expired |
| Database check failed or exceeded two seconds | 503 unknown | 200 unknown |
| Valid worker with unavailable serving generation | 503 ready with serving_generation | 200 ready |

Route traffic using readiness. A supervisor may replace a process after confirmed
lease loss. The replacement starts a new runtime and identity. Recovery marks
ambiguous work interrupted and records unfinished effects as unknown. Retrying
under the original run ID can return an authorized existing receipt. A deferred
request fenced before admission can receive the regular retryable pending result.
A fenced write otherwise returns HTTP 503 with `worker_lease_expired`.

## Ownership and ordering

The runtime admits independent submissions concurrently. `max_active_runs` counts
durable writes in progress and registered executions against the same per-worker
capacity. `RuntimeSettings.max_admission_writes` separately limits concurrent
durable admissions (default 2). Authorization can run concurrently while
storage capacity remains available for execution, cancellation and readers.
A concurrent retry waits for the first admission for its run ID and rechecks
access to the receipt. Shutdown and profile swaps wait for admissions that
entered before them to finish registering on the original profile.

PostgreSQL commits the accepted run and its profile event together. A queued
turn observes its own cancellation and the immediately preceding live turn.
After a predecessor changes, the worker queries the durable queue again.
`benchmarks/session_load.py` measures these paths with distinct sessions or one
contended session, and reports latency, RSS and retained runtime resources. The mixed scenario drives a noisy shared session alongside another tenant’s independent sessions and times the first authenticated read of persisted output.

On a local PostgreSQL 17 instance with 24 concurrent clients, 360 mixed turns per run, eight pool connections per worker and a controlled 12 ms executor, one, two and four worker instances in the same process reached 158, 158 and 156 turns/second. First visible output p95 was 376, 363 and 372 ms respectively. Every sampled worker drained its tasks and database connections in use after traffic stopped. In a separate two-worker, 32-client comparison, bounded concurrent admission improved admission p95 from 101 to 59 ms while end-to-end p95 for independent sessions with a fast policy increased from 127 to 164 ms. The shared-session p95 decreased from 585 to 407 ms. These measurements exclude the network and model provider.

Admission records an idempotency key, request digest, user message and acceptance event in a single transaction. The original process runs the request. Workers execute turns of one session in admission order and can run separate sessions concurrently. Host authorization is checked before submission, execution, replay and publication. Database checks additionally bind session access to tenant, authority, agent and the admitted participants. Session listings, searches and public transcript pages share these boundaries. Session-scoped message IDs and sequences support stable history; event replay uses a separate increasing cursor. Text search uses an authorized substring scan and its cost grows with the selected user’s history.

Every productive writer checks its worker lease using the database clock. A new worker only interrupts work belonging to an expired worker. Recovery closes incomplete tool intents with unknown effects and records a terminal interruption. Interactive work with uncertain side effects requires a new, explicitly authorized request. Named checkpointed operations may use the durable runner to continue at a distinct segment after checking the stored request, segment, operation, grant and checkpoint. The active-operation limit is 100 per agent.

Recovery, remote cancellation and waiting use bounded polling. Remote cancellation is checked approximately once a second. Queue waiting checks approximately every 100 ms per blocked turn. The default lease is 30 seconds. A long database or event-loop stall can expire the worker. Fencing prevents stale writes to the ledger. The host must give external effects their own idempotency keys or fencing when supported by the destination. Keep startup migrations under a single schema owner.

## Coverage and migration

### Recovery-ticket upgrade from 1.1.1

Version 1.1.2 adds the `operation_resumes` table. An existing ledger must be
upgraded explicitly by its operator before starting the new adapter. Startup
rejects a missing or incompatible ticket table or missing ticket DML grants;
it does not silently upgrade an existing ledger. A fresh schema retains the
normal bootstrap behavior and existing schema-creation privileges remain
required. A role without DDL privileges is not qualified by this release.

Fence runtime writers for the upgrade and run the packaged helper with a
trusted operator connection and the exact application role:

```sh
python -m openagent_storage_postgres.operation_resume_migration \
  --dsn-env OPENAGENT_OPERATOR_DSN --schema openagent_runtime --runtime-role runtime_app
```

The helper adds only the new table and grants its SELECT, INSERT, UPDATE and
DELETE privileges to that role. It verifies the columns, keys, cascading foreign
keys and allowed ticket states. It never changes existing ledger rows or
host-owned tables. It can be rerun to verify the contract and restore those
specific grants. Provisioning, fencing and role selection remain operator duties.

The upgrade fixture preserves all fourteen existing canonical tables and two
additional host tables, using a non-superuser role with the historical database
CREATE privilege and its own schema. An installed 1.1.1 reader is qualified
against that upgraded ledger only while the new table is empty. After a recovery
ticket has been requested, an older runtime does not understand its pending
authority: rolling back is not qualified. Keep the newer runtime or separately
qualify an operator-controlled rollback; never discard tickets to enable one.

SQLite history staging seals recovery tickets with the other runtime history.
The offline SQLite-to-PostgreSQL runtime projection rejects a source containing
any ticket before creating a candidate. Ticket projection is not supported;
an empty ticket table preserves the pre-use transfer path.

The adapter supports canonical sessions and transcripts, run admission, cancellation, events, bounded replay, final answers, tool intents, recovery and durable operations. The SQL store in this package owns this ledger. A vault, attachment service, provider state, private data erasure workflow and environment provisioning have separate contracts. An embedding host must bind the services its profile uses.

Qualify against a disposable PostgreSQL instance by setting `OPENAGENT_TEST_POSTGRES_DSN` and running `pytest tests/public/test_postgres_runtime.py tests/public/test_postgres_durable_operations.py`. Each test creates a unique schema. Tests cover two HTTP gateways, duplicate admission, ordering, revocation, cross-principal denial, cross-worker cancellation, process death, and the shared durable-operation suite. The wheel release jobs run these suites on PostgreSQL 17.

## Model history without a local workspace

Construct an `Agent` with a `NativeProvider`, wrap it in `AgentExecutor`, and register that executor both as the execution service and as a lifecycle module. A diskless runtime reads prior canonical messages from PostgreSQL when its Agent or Team builds an interactive model request. This works for streaming and non-streaming turns. The runner retains the current request's normal system instructions, user role, tools and typed inputs.

```python
executor = AgentExecutor(Agent(model=provider, config={"skills": {"enabled": False}}))
runtime = Runtime(RuntimeSettings(agent_id), RuntimeServices(store, executor, authorizer),
                  modules=(executor,))
```

The history window contains the most recent suffix of completed user/assistant text, up to 128 messages and 65,536 UTF-8 bytes. A query uses the current turn's durable admission order. It includes an earlier turn’s reply even when the current user input was queued before that reply committed. Later queued turns, raw tool results and non-text bodies are excluded. Narrower turns in shared sessions remain visible only to their admitted principals. The host's live authorization is checked on either side of the read. No automatic summary is generated by the default SQL reader. An embedding host may register a `ProviderHistory` service producing bounded, authorized `ProviderHistoryMessage` objects if it has a permission-aware summary store. Diskless subscription inference requires an explicitly remote subscription service.

For native output media, bind a publisher under `attachments.publisher` with `publish_content(context, content, *, filename, mime_type)` and `resolve_session_output(context, run_id, artifact_id)`. The publisher stores authorized bytes and returns a reference including the canonical artifact ID, SHA-256 and byte length. The resolver must recheck the exact run, active session, agent, tenant, audience and current permissions whenever a result is delivered. Only admitted in-memory bytes enter this path. URL-only and path-only model output cannot trigger a host file read or a download. The public transcript carries path-free references. A model-authored audio reply can select only the exact bytes from its final assistant message. Tool preview media is separate from that selection.

## Publishing references from a host asset service

A host with its own asset service can also bind `OpaqueOutputPublisher` from `openagent_core.artifacts`. Declare the admitted namespaces in `reference_schemes`. The model can cite a reference such as `[IMAGE:library:asset-17]`. The host resolves that opaque ID with the current project or user grants, publishes it and verifies the resulting object belongs to the producing run. Filesystem paths and URLs cannot enter this port.

## Shared provider accounts

A cloud host can set `RuntimeSettings(require_provider_admission=True)` and bind both `ProviderAdmission` and `CredentialResolver` in the service registry. The admission policy selects a `ProviderRoute` for the authenticated context and exact model. Its provider identifier represents the physical endpoint across replicas. Its ordered `ProviderAccount` entries identify eligible physical accounts and opaque secret references. The host owns the endpoint URL, account inventory and secret resolution. Secrets are resolved only after a slot is acquired and are excluded from the ledger. Each call uses a separate SDK client. Removing a required policy or changing a selected account blocks dispatch.

PostgreSQL enforces the endpoint, account and optional tenant capacity within the shared schema. For example, a route with endpoint capacity 20, tenant capacity 4 and two accounts of capacity 10 admits at most four calls from one authority/tenant. All processes sharing an endpoint or account identifier must agree on its capacity. Capacity changes require an administrative update and matching host policy. Waiting has a host-selected deadline and uses 100 ms polling. An alternative account is eligible while the first is busy or cooling down. HTTP 429 and 529 share the provider's Retry-After across workers. The ordinary fallback is one hour, bounded between one second and 31 days. Secret rotation belongs to the host resolver. Physical provider quotas, token billing and monthly budgets have separate semantics.

A slot covers the whole HTTP response or stream. Cancellation closes the client before releasing the slot. Lost database heartbeat cancels an in-process call when its previously confirmed lease reaches the local deadline. A surviving worker can reconcile abandoned permits using the database clock. A remote provider may continue work after TCP closure and will apply its own accounting rules. Distributed admission supports asynchronous API-key inference on Chat Completions, OpenAI Responses, Anthropic Messages, Groq and Gemini API keys. Standalone account custody continues to use its configured admission path. Vertex and provider requests with custom transport credentials require their own scoped implementations.

The repeatable local suite runs in `tests/public/test_provider_admission.py`. For an operator-approved real Chat Completions endpoint, `examples/provider-admission-probe.py --model MODEL --endpoint URL` uses `OPENAGENT_PROBE_API_KEY` and a disposable `OPENAGENT_TEST_POSTGRES_DSN`. It sends one synthetic nonce with a 64-token completion limit, creates a fresh namespace and prints only the check result, status and elapsed time.

For workloads that compete with live chat, set `ProviderRoute.interactive_reserve` to the number of endpoint slots reserved for interactive calls. Deferred turns and delegated children use the background pool. The host can classify other work, such as a media job, with `background=True`. For example, with capacity four and a reserve of one, three background calls can run while chat can use any free slot.

Use `ProviderAccount.starts_per_minute` for a physical account and `ProviderRoute.tenant_starts_per_minute` for each authority and tenant. A database-clock window of sixty seconds starts on its first permit. The account and tenant counters commit with the permit, survive fast completion and worker loss, and reset on the first permit after expiry. Exhausting one account leaves other eligible accounts available within the tenant allowance. All workers using a boundary must agree on its limits.
