# OpenAgent core documentation

[Core 1.2.29](releases/v1.2.29.md) adds verified artifact delivery and task-specific guidance.

[Core 1.2.28](releases/v1.2.28.md) adds host verification for ephemeral turns and checks shell receipts before reporting.

[Core 1.2.27](releases/v1.2.27.md) makes notes saved by a file tool visible to the next vault search.

[Core 1.2.26](releases/v1.2.26.md) gives foreground requests priority over memory reviews and supports optional local prefix warming.

[Core 1.2.25](releases/v1.2.25.md) answers a session turn first and saves what it taught afterwards, in a memory review that runs when the agent is idle. See [memory review](memory-review.md) and the [measurements](qualification/efficiency.md#core-1225).

[Core 1.2.23](releases/v1.2.23.md) fixes a close of the store that never returned when it was cancelled while the catalog connection closed. Hosts on 1.2.22 should upgrade. See [catalog concurrency](model-catalog-concurrency.md#reading-back-what-was-just-written).

[Core 1.2.22](releases/v1.2.22.md) reads a catalog row back as soon as it is written, bounds the load of the token vocabulary and starts subprocess MCP servers without a pause. See [catalog concurrency](model-catalog-concurrency.md#reading-back-what-was-just-written), the [context report](context-report.md#token-vocabulary-on-a-host-without-outbound-access) and [turn latency](turn-latency.md).

[Core 1.2.21](releases/v1.2.21.md) removes waits around the model: the next message starts when the turn completes, typed messages wait 200 ms and a host can warm the first turn. See [turn latency](turn-latency.md) and the [measurements](qualification/efficiency.md#fixed-costs-of-a-turn).

[Core 1.2.20](releases/v1.2.20.md) keeps the start of a request the same, calls frequent tools without a search and writes memory notes in one call. See the [measurements](qualification/efficiency.md#core-1220).

[Core 1.2.19](releases/v1.2.19.md) adapts output limits and recovers interrupted text answers. See [final answers](final-answer.md#when-a-model-reaches-its-output-limit).

[Core 1.2.17](releases/v1.2.17.md) needs fewer calls and tokens, and keeps large results and exact names available. See the [measurements](qualification/efficiency.md).

[Core 1.2.16](releases/v1.2.16.md) reads long private files, checks answers against passages, waits for events and refuses cut-off actions. See the [qualification](qualification/verified-work.md).

[Core 1.2.15](releases/v1.2.15.md) cross-checks multi-document answers. See the [paired model trials](qualification/semantic-reading.md).

[Core 1.2.14](releases/v1.2.14.md) recovers missing tool-loop answers and preserves completed actions.

[Core 1.2.13](releases/v1.2.13.md) adds evidence checks and independent answers across private documents.

[Core 1.2.12](releases/v1.2.12.md) adds private workspaces and automatic team routing.

[Core 1.2.11](releases/v1.2.11.md) adds contextual learning, review and delivery controls.

[Core 1.2.7](releases/v1.2.7.md) masks explicitly labeled password literals in assistant prose.

[Core 1.2.6](releases/v1.2.6.md) keeps failed tool previews out of text-only delivery warnings.

[Core 1.2.5](releases/v1.2.5.md) scopes computer discovery, observations and input to verified targets.

[Core 1.2.4](releases/v1.2.4.md) bounds conversation history and isolates tool discovery and recovery.

[Core 1.2.3](releases/v1.2.3.md) restores authorized requests left in incomplete cancellation checkpoints.

[Core 1.2.2](releases/v1.2.2.md) was withheld during qualification. Use 1.2.3.

[Core 1.2.1](releases/v1.2.1.md) keeps disabled models out of backup routes.

[Core 1.2.0](releases/v1.2.0.md) introduced the stable embedding release.

[Core 1.2.0 beta 29](releases/v1.2.0-beta.29.md) handles stacked reminders and buffered corrections.

[Core 1.2.0 beta 28](releases/v1.2.0-beta.28.md) reconciles admitted turns, interrupted tool groups and device observations.

[Core 1.2.0 beta 27](releases/v1.2.0-beta.27.md) can publish
structured credits alongside plain text and validate them during replay.

[Core 1.2.0 beta 26](releases/v1.2.0-beta.26.md) supports durable redaction
confirmation, protected PostgreSQL history and severity-only diagnostics.

[Core 1.2.0 beta 25](releases/v1.2.0-beta.25.md) advances missed slots before scheduling starts.

[Core 1.2.0 beta 22](releases/v1.2.0-beta.22.md) keeps the shared transaction probe off the event loop.

[Core 1.2.0 beta 21](releases/v1.2.0-beta.21.md) adds automatic skill qualification and transactional history pages.

[Core 1.2.0 beta 20](releases/v1.2.0-beta.20.md) fixes review scheduling and adds scoped procedure replay.

[Core 1.2.0 beta 19](releases/v1.2.0-beta.19.md) adds evidence-based skill review and approved procedure history.

[Core 1.2.0 beta 8](releases/v1.2.0-beta.8.md) unifies scoped retrieval,
revocable tool catalogs, authorized response delivery and logical instances.

[Logical runtime instances](../packages/instances/README.md) covers bounded
runtime composition, shared schedulers and private external tool registries.
See the [local isolation checks](instance-qualification.md).

[Core 1.2.0 beta 7 candidate](releases/v1.2.0-beta.7.md) preserves verified
source credit when an authorized tool result is projected as an attachment.

[Core 1.2.0 beta 6](releases/v1.2.0-beta.6.md) adds host-authorized
document-space erasure and qualifies Artifacts SQL 0.1.1 in the same
embedding build.

[Private SQL session files](../packages/artifacts-sql/README.md) adds bounded transactional storage for verified output attachments.

[Core 1.2.0 beta 5 candidate](releases/v1.2.0-beta.5.md) preserves
literal brackets in verified source credit.

[Core 1.2.0 beta 4 release](releases/v1.2.0-beta.4.md) reauthorizes the
exact read before source credit enters final answers and durable replay.

[Core 1.2.0 beta 2](releases/v1.2.0-beta.2.md) adds authenticated private
decisions and a shared tool-source callback.

[Core 1.2.0 beta 1](releases/v1.2.0-beta.1.md) adds MongoDB storage for embedding hosts.

[Core 1.1.4](releases/v1.1.4.md) adds explicit, default-deny
[completed-requirements continuation](durable-operations.md#explicit-completed-requirements-continuation-114-candidate)
with authenticated read-only discovery and unchanged original execution bounds.

[Core 1.1.3](releases/v1.1.3.md) corrects password authentication in the migration qualification fixture; the failed 1.1.2 tag is retained without a wheel publication.

[Core 1.1.2 source candidate](releases/v1.1.2.md) adds [explicit failed-operation recovery](durable-operations.md#explicit-recovery-of-a-failed-durable-operation-112) and [bounded transient wait transport recovery](staged-operations.md#transient-failures-of-a-read-only-wait-112). Publication and installed-cohort qualification are separate release gates.

[Core 1.1.0](releases/v1.1.0.md) introduced the stable 1.1 series.
[Embedding beta 193](releases/v1.1.0-beta.193.md) qualifies the remote controller and private files on Windows.

[Embedding beta 190](releases/v1.1.0-beta.190.md) adds native Windows locks and record replacement for computer state.

[Embedding beta 189](releases/v1.1.0-beta.189.md) combines owned and remote computer contracts with lower-cost operational search maintenance.

[Embedding beta 188](releases/v1.1.0-beta.188.md) reduces the CPU cost of validating the operational search index.

[Embedding beta 187](releases/v1.1.0-beta.187.md) publishes owned computers, remote placements with fenced moves, durable controller state, locality policy and run withdrawal.

[Embedding beta 186](releases/v1.1.0-beta.186.md) preserves the original message when images arrive as native input.

[Embedding beta 185](releases/v1.1.0-beta.185.md) corrects native image and PDF input guidance.

[Embedding beta 184](releases/v1.1.0-beta.184.md) describes subscription account selection after a streamed provider error.

[Embedding beta 183](releases/v1.1.0-beta.183.md) covers startup recovery for module-owned capabilities.

[Embedding beta 182](releases/v1.1.0-beta.182.md) covers recovery of slow local MCP sources.

[Embedding beta 181](releases/v1.1.0-beta.181.md) clarifies structured tool decisions and literal final answers.

[Embedding beta 180](releases/v1.1.0-beta.180.md) covers on-demand loading of the LiteLLM speech SDK and streaming speech synthesis.

[Embedding beta 179](releases/v1.1.0-beta.179.md) covers model attribution and paragraph boundaries in coordinated replies.

[Embedding beta 178](releases/v1.1.0-beta.178.md) covers delegated replies with inherited document history and cancellation of starting automations.

[Embedding beta 177](releases/v1.1.0-beta.177.md) covers file names and attachments in saved runtime conversations.

[Embedding beta 176](releases/v1.1.0-beta.176.md) covers the return of original attachments in document-aware conversations.

[Embedding beta 175](releases/v1.1.0-beta.175.md) covers model selection in conversations with an authorized audience.

[Embedding beta 174](releases/v1.1.0-beta.174.md) covers transcript layout across pages, verified tool files, and idle provider streams.

[Embedding beta 172](releases/v1.1.0-beta.172.md) covers live desktop authorization and durable automation cancellation.

[Embedding beta 171](releases/v1.1.0-beta.171.md) adds transactional observers for SQL vault mutations.

[Embedding beta 170](releases/v1.1.0-beta.170.md) covers manual automation request identity and recovery.

[Core 1.2.0 beta 11](releases/v1.2.0-beta.11.md) preserves actionable subscription model failures.
[Core 1.2.0 beta 12](releases/v1.2.0-beta.12.md) preserves optional logo references in verified result attributions.
[Core 1.2.0 beta 16](releases/v1.2.0-beta.16.md) drains delegated tools before the next turn.
[Core 1.2.0 beta 17](releases/v1.2.0-beta.17.md) adds transactional PostgreSQL provenance, public run content erasure and source-scoped inventory discovery.

[Core 1.2.0 beta 14](releases/v1.2.0-beta.14.md) keeps interrupted turns distinct and improves exact tool discovery.

[Core 1.2.0 beta 13](releases/v1.2.0-beta.13.md) adds private delivery of accepted capability decisions.

## Architecture and use

- [Private methods, reminders, analysis plans and file history](private-workroom.md)

- [Private procedures learned from instructions and verified demonstrations](personal-procedures.md)
- [Contextual procedures, review, evidence and maintenance](procedure-lifecycle.md)
- [Personal learning and preference controls](personal-learning.md)
  ([local qualification](qualification/personal-learning-and-automation.md))
- [Session goals and independent verification](session-goal.md)
- [Change-only scheduled work](change-monitors.md)
- [Optional local edit history](../packages/capability-host/README.md#local-edit-history)

- [Beta169 SQLite writer contention and MCP recovery](releases/v1.1.0-beta.169.md).

- [Beta168 PostgreSQL worker renewal, health and replacement](releases/v1.1.0-beta.168.md).

- [Beta167 optional readiness checks before run admission](releases/v1.1.0-beta.167.md).

- [Beta158 exact engine envelope attestation](releases/v1.1.0-beta.158.md).
- [Beta157 archived engine history and canonical run associations](releases/v1.1.0-beta.157.md).

- [Beta156 scoped HTTP MCP grants](releases/v1.1.0-beta.156.md).

- [Beta155 document-backed run mirrors and vault editor metadata](releases/v1.1.0-beta.155.md).

- [Beta154 historical attachments, document maintenance and reversible cloud deployment](releases/v1.1.0-beta.154.md).

- [Beta153 embedding, document memory and scoped computers](releases/v1.1.0-beta.153.md).

- [Independent embedding storage and MongoDB](mongodb-storage.md)
- [PostgreSQL run and session storage for embedding hosts](postgres-runtime.md)
- [External model catalog: forbidding the cross-vendor lookup](external-model-catalog.md)
- [Model locality and unknown outcomes](locality.md)

- [Beta152: current requests and untrusted material](system-prompt.md#structure).

- [Beta151: tool previews follow the responding model’s input capabilities](attachments.md#visual-previews-of-mcp-tool-results).

- [Beta150: streaming responder identity](releases/v1.1.0-beta.150.md).

- [Beta149: SQLite commits and conversation history](releases/v1.1.0-beta.149.md),
  [journal/state concurrency](sqlite-commit-concurrency.md) and
  [fallback history](fallback-conversation-history.md).

- [Embedding beta 166](releases/v1.1.0-beta.166.md) covers host-authorized session projections and grounded document maintenance.
- [Embedding beta 165](releases/v1.1.0-beta.165.md) covers resource admission and recoverable suspension for private task computers.
- [Embedding beta 164](releases/v1.1.0-beta.164.md) covers streamed message projection on redelivery.
- [Core beta 163 — verified document reads in the model loop](releases/v1.1.0-beta.163.md)
- [Core beta 162 — scoped tools, ranked recall and volunteered preferences](releases/v1.1.0-beta.162.md)
- [Core beta 161 — per-turn call authorization for model shortcuts](releases/v1.1.0-beta.161.md)
- [Core beta 160 — scoped document recall, conditional note receipts and dream enrollment](releases/v1.1.0-beta.160.md)
- [Beta159: tool decisions for JSON Schema endpoints](releases/v1.1.0-beta.159.md).
- [Beta148: terminal provider failures and safe cooldown categories](releases/v1.1.0-beta.148.md).

- [Beta147: automatic catalog recovery](releases/v1.1.0-beta.147.md).

- [Beta138: nullable compatibility metadata keeps history available](releases/v1.1.0-beta.138.md).

- [Beta136: explicit shared subscription custody](releases/v1.1.0-beta.136.md).

- [Beta135: explicit account failover and deferred tool transcripts](releases/v1.1.0-beta.135.md).
- [Beta134: validated host subscription completions](releases/v1.1.0-beta.134.md).

- [Beta133: host-authorized subscription grants](releases/v1.1.0-beta.133.md).

- [Beta127: image refusals name their cause, a backup's answer is labelled with the backup](releases/v1.1.0-beta.127.md).
- [Beta126: canonical source-only operation handoff](releases/v1.1.0-beta.126.md),
  [Beta125: durable operation cancellation draining](releases/v1.1.0-beta.125.md),
  [Beta124: durable operation continuation](releases/v1.1.0-beta.124.md), and
  [the embedding contract](durable-operations.md).
- [System prompt](system-prompt.md): structure, purpose-ordered sections, the size budget and how to add a block.
- [Turn latency](turn-latency.md): what a message waits for besides the model: the completion frame, the typed-message window and the first-turn warm-up.
- [Built-in subscriptions and provider connections](subscriptions.md): exact accounts, typed models, shared budgets and offline migration.
- [Provider accounts and backup models](provider-accounts-and-backups.md): several accounts per provider rotate on the provider's Retry-After and on rejected credentials; catalog models declare live backups.
- [Default router model](default-router-model.md): one default router at most, only an enabled model of an enabled provider, repaired on open.
- [Provider failure messages](provider-failure-messages.md): empty provider accounts (402) and oversized requests (413) reach chat users as such, with correct retry advice.
- [Compaction summary fallback](compaction-summary-fallback.md): which fallback a failed compaction summary may use, by kind of failure.
- [Run output previews](run-output-preview.md): stored previews of scheduled and event runs keep the conclusion, not the opening narration.
- [Session retention](session-retention.md): what retention deletes and why interactive conversations are only bounded by `days`.
- [Unreleased deferred-tool child-card provenance](session-history.md#branching-a-conversation-at-a-message)
  ([source qualification](qualification/deferred-child-link-2026-11-12.json)).
- [Owned computers, delegated access and fenced moves between placements](remote-capabilities.md#owned-computers-and-delegated-access)
  ([compatibility and host qualification](remote-capabilities.md#compatibility-of-the-ownership-candidate)).
- [Durable controller state and one active controller](remote-capabilities.md#controller-state-in-a-database-and-one-active-controller)
  (lease, fenced writes and migration, exercised with processes on one host).
- [Local process computers and the guest protocol](remote-capabilities.md#local-process-computers)
  (single trusted host reference).

- [Beta81: explicit stream stop terminal boundary](releases/v1.1.0-beta.81.md).

- [Beta80: confirmed outgoing conversation history](releases/v1.1.0-beta.80.md).

- [Beta79: one-level delegation and isolated fallback refresh](releases/v1.1.0-beta.79.md).

- [Beta78: destination discovery and session-linked tool images](releases/v1.1.0-beta.78.md).

- [Beta66: find and resend original session attachments](releases/v1.1.0-beta.66.md).
- [Beta65: opt-in native JSON Schema for staged inference](releases/v1.1.0-beta.65.md).
- [Beta64: host-selected speech synthesis deadline](releases/v1.1.0-beta.64.md).
- [Beta63: bounded retries for structured staged completions](releases/v1.1.0-beta.63.md).
- [Beta61: image evidence in staged completions](releases/v1.1.0-beta.61.md).
- [Beta60: desktop interaction for authorized host viewers](releases/v1.1.0-beta.60.md).

- [Beta59: bounded video preview resolution for staged operations](releases/v1.1.0-beta.59.md).

- [Beta58: checkpointed staged operations](releases/v1.1.0-beta.58.md) and the
  [embedding contract](staged-operations.md).

- [Beta57: opt-in named calls through the authorized tool catalog](releases/v1.1.0-beta.57.md).

- [Beta56: optional visual previews of tool videos and speech synthesis](releases/v1.1.0-beta.56.md).

- [Author and discover skills](skills.md).

- [MCP marketplace in agent sessions](mcp-marketplace.md).

- [Agent activation of reviewed MCP integrations](reviewed-mcp-installations.md).

- [Optional current-user notification capability](notifications.md).
- [Optional channel message capability](channel-messages.md).
- [Host secret references in MCP sources](mcp-secret-references.md).
- [Changing MCP sources while the agent runs](mcp-catalog-changes.md)

- [Beta54: optional video frame previews for image models](releases/v1.1.0-beta.54.md).

- [Beta53: complete isolated engine qualification and current-session recovery](releases/v1.1.0-beta.53.md)
  ([qualification procedure](USAGE.md#reproducible-engine-qualification)).

- [Unreleased compact cross-source BM25 discovery](tool-catalog.md#lexical-retrieval-unreleased-source-candidate)
  and [current-conversation history recovery](session-history.md#resuming-a-conversation-and-recovering-omitted-details).
- [Model stream recovery](model-stream-recovery.md): transient zero-output retry, in-place recovery, pool rotation and fallback order.
- [Vault history](vault-history.md): per-change commits, stale `index.lock` recovery and fresh-note link validation.

- [Beta52: lightweight configured OpenAI speech route](audio-host-contract.md).
- [MCP transport recovery and optional per-server read deadlines](mcp-transport-recovery.md)

- [Beta50: bounded optional summaries and preserved provider failures](releases/v1.1.0-beta.50.md) ([qualification](qualification/async-summary-2026-11-06-b50.json)).

- [Core beta44: discovery and optional-import contracts](releases/v1.1.0-beta.44.md)

- [Agnostic architecture: mandatory in every OpenAgent repository](AGNOSTICISM.md)
- [Component responsibilities, organization and communication](COMPONENTS.md)
- [Using the kernel, clients, tools and runners](USAGE.md)

- [Discovery presentation API v1: authorized bounded hints and descriptions, unreleased source](discovery-presentation.md)


- [Local MCP startup recovery and credential-free diagnostics candidate](mcp-startup-diagnostics.md)

- [Beta42 local release preparation: shared chat commands](releases/v1.1.0-beta.42.md)

- [Shared chat commands: one catalogue, deferred cleanup ordering and local review](chat-commands.md)

- [Beta41: same-task MCP partial-entry rollback](releases/v1.1.0-beta.41.md) — full and installed-wheel qualifications recorded.

- [Bounded completion of explicitly requested file delivery](final-answer.md#prepared-files-omitted-by-the-final-answer)

- [Interactive tool budgets and final delivery](interactive-tool-budgets.md)

In the historical `1.1.0b54` cohort, Core, SQLite, gateway and Python SDK
pinned the same Core wheel. The independent capability host was `1.0.0b3` and
used tool protocol `1.0.0b2`. The optional `capabilities` extra required
capability-host `1.0.0b3`. The stable embedding package still has no mandatory
MCP dependency.
See [the beta40 SQLite resource lifetime fix](releases/v1.1.0-beta.40.md).
It retains [beta39 connection-generation protections](releases/v1.1.0-beta.39.md)
and [the beta38 integration boundary](releases/v1.1.0-beta.38.md). Publication,
installed-consumer qualification and signed product bundles remain separate.
Beta27 adds an optional authoritative `final_answer` envelope while preserving
the complete transcript. Concurrent upstream canonical-session indexing and
retention fixes are included; host, provider and live-channel acceptance remain
separate from deterministic package qualification.
Beta31 recognizes exactly verified legacy projection domains beside canonical
runtime rows, including normal retained deletion tombstones, without granting
the legacy namespace runtime authority or rewriting storage identity. Foreign
canonical rows and unbacked projections remain denied.
Beta30 restores exact admitted inputs and partial tools to public history after
an interrupted provider write, preserves cancelled turns and attests canonical
child ancestry independently of display origin. Both embedded hosts and the
standalone server use this shared read-only service.
Beta29 prevents full-transcript input/tool preview media from being echoed as
final-answer attachments. Both Engine and StreamSession bind exact authored
final markers to normally authorized canonical refs; live snapshots recheck
only those selected final refs. The complete transcript remains unchanged.
An optional trusted post-publication executor hook acknowledges terminal jobs
already read through tools; unobserved internal reminders request a complete
final answer rather than assuming earlier narration was delivered.
Beta28 fixes the isolated audio worker stdout contract. It keeps vendor asynchronous and interpreter-shutdown
logs off its single-result JSON pipe; see the audio host contract.
The neutral [minimal runtime example](../examples/minimal-runtime.py)
uses the public kernel without engine or standalone services. Product
qualification and production cutover remain owned by each host because the core
does not ship product credentials or create infrastructure.

Automation toolkits expose explicit read-only revision review and exact-digest
approval operations. Historical scheduled tasks, workflows and events remain
paused until an authenticated product host captures that approval; Core never
assigns them an owner during startup or migration.

Core infers image input for recognised Claude model IDs even when an
OpenAI-compatible subscription proxy is registered under a custom provider
name. Explicit `models.metadata.input_modalities` declarations remain
authoritative. Existing rows already persisted as text-only must be reviewed
and updated by their host after verifying that the proxy accepts images.
Discovery preserves `input_modalities`, `capabilities`, and optional
`image_model_id` advertised by OpenAI-compatible `/v1/models` endpoints,
including custom providers with a configured base URL. A base URL ending in
`/v1` resolves to `/v1/models` once. Core reports the provider contract;
the standalone product or embedding host owns persistence and reconciliation.

The optional OpenRouter catalog for discovery and pricing uses the engine's
HTTPX dependency and a single ten-second deadline across redirects. It accepts
both catalog response shapes and caches only successful responses. The catalog
request sends no model prompt or credentials.

The public product guide is at [openagent.uno](https://openagent.uno/); this
repository remains the canonical source for Core contracts and evidence.

- [Architecture and ownership](architecture.md)
- [Opt-in instance-owned management transport and source qualification](management-inprocess.md)
- [Symmetric module contract and product profiles](modules-v1.1.md)
- [Implementation and acceptance ledger](migration/implementation.md)
- [Uniform capability catalog](tool-catalog.md)
- [Complete MCP catalogs and live local refresh, unreleased source qualification](mcp-catalog-refresh.md)
- [Attachment admission, previews, canonical history and explicit output delivery](attachments.md)
- [Core b24 canonical attachment history/delivery evidence](evidence/attachments-b24-2026-10-19.md)
- [Core b23 deterministic attachment/delegation evidence](evidence/attachments-b23-2026-10-19.md)
- [Image model and attachment contract](image-generation.md)
- [Audio host and transcribed attachment contract](audio-host-contract.md)
- [Authoritative final answers and the complete stream](final-answer.md)
- [Core b29 final media boundary source evidence](evidence/final-answer-media-b29-2026-10-23.json)
- [Core b29 official public package qualification](evidence/core-b29-public-summary-2026-10-23.json)
- [Core b30 official public package qualification](evidence/core-b30-public-2026-10-23.json)
- [Core b31 official public package and isolated restart qualification](evidence/core-b31-public-2026-10-23.json)
- [Selective quarantined legacy-child adoption](legacy-child-adoption.md)
- [Empty legacy-placeholder namespace adoption](legacy-empty-child-adoption.md)
- [Sessions and exact run controls](../packages/module-sessions/README.md)
- [Storage tenant checks and verified legacy projection domains](storage-tenant-domains.md)
- [Public history after interrupted execution and canonical ancestry](session-history.md)
- [Memory visibility and durable indexing](memory-access.md)
- [Memory review after the answer](memory-review.md): a session turn answers first and leaves its memory to a review that follows.
- [Incremental operational maintenance and idle resource bounds](operational-maintenance.md)
- [Derived content privacy contracts and current coverage](content-privacy.md)
- [Authorized vault administration](vault-administration.md)
- [Vault/tool parity evidence](migration/vault-tool-parity.md)
- [Prompt rule inventory](migration/prompts.md)
- [Source and Git provenance](migration/sources.json) (paths are relative to the maintainers' workspace, written `<workspace>`)
- [Historical documentation](legacy/) describes the pre-extraction standalone server.

Start with the architecture, then check the acceptance ledger before using a
component in a deployment. A successful deterministic test does not qualify an
installer, a physical device, a real provider, or a live data migration.
The run observer now waits for terminal state across worker processes as well
as within one runtime; the Sessions module limits model-facing waits to 30 seconds.

- [Optional MCP Apps host service and memory bounds](mcp-apps.md)

- [Native private state permission checks](private-state-permissions.md)

The hosted wheel qualification uses PostgreSQL 17 and a MongoDB 8.0.17
replica set from [Docker Official Images on Amazon ECR Public](https://docs.aws.amazon.com/AmazonECR/latest/public/docker-pull-ecr-image.html).
The image digests fix the test service versions, and the pulls use public access.
The S3 tests use the checksum-verified SeaweedFS release on a local endpoint.

The beta45 candidate adds the dependency-free native permission API; its
source and wheel workflows distinguish platform contracts from host acceptance.

- [Optional remote capabilities, inventory and media](remote-capabilities.md)

- [Beta128: built-in subscription connections](releases/v1.1.0-beta.128.md).

- [Beta129: stable subscription renewal](releases/v1.1.0-beta.129.md).

- [Core beta 130: stateless account-bound probes](releases/v1.1.0-beta.130.md)

- [Core beta 131: versioned Claude aliases](releases/v1.1.0-beta.131.md)

- [Core beta 132: subscription identity and negotiated JSON compression](releases/v1.1.0-beta.132.md)
