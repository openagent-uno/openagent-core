# Using Core, the engine, gateway and SDK

Read [components](COMPONENTS.md) and [agnostic architecture](AGNOSTICISM.md).

## Choose the ownership boundary

A single installation can compose one runtime directly. For multiple
independent environments, use the optional [instance pool](../packages/instances/README.md).
Resolve the storage key from the current authenticated grant and bind all
stateful modules together. Keep actor and audience authorization on every
operation. The [PostgreSQL MCP registry](../packages/instances/POSTGRES_MCP.md)
can share a database engine across logical instances.

## Reproducible engine qualification

Use a clean checkout with Python 3.11+, Node/npm and `uv==0.11.14` available in
the build toolchain. No standalone product or existing agent environment is
needed. Output and environment directories must be new, task-owned directories:

```sh
python packaging/build.py --out /path/to/new-wheel-directory
python packaging/qualify.py --wheels /path/to/new-wheel-directory --environment /path/to/new-environment
```

Two builds of one commit give the same wheel bytes. `packaging/build.py` takes
the archive timestamps from the commit (`SOURCE_DATE_EPOCH`, since the source
snapshot is written anew on every build) and builds every package with the
backends fixed in `packaging/build-constraints.txt` (`uv build
--build-constraints`). The pinned versions of setuptools, wheel and Hatchling
keep the generator metadata reproducible. The manifest
records the builder (`uv` version, epoch, digest of the constraints). Change the
pinned backend deliberately and requalify.

The runner checks candidate wheel hashes/metadata and exact source files before
creating an isolated environment. It installs the entire candidate cohort,
including independently versioned optional modules, and checksum-pinned public
Tools contracts. It checks dependency consistency and the isolated Python import
versions, installs the SDK lockfile, then runs Node SDK, Python public/prompt
and private SQL attachment tests. `installed-environment.json`, `public-engine-tests.xml` and
`engine-qualification.json` record the actual scope. A receipt is written only
after all commands succeed. `--allow-dirty-source` is a development-only opt-in;
it never records release qualification. Existing environments are never modified.

If direct release-asset downloads are unavailable, fetch the test wheels from
the GitHub Release API and pass their directory as `--test-wheelhouse`. The
qualification runner checks each file against the same test dependency lock
before installing it. The official release workflow uses this path.

A stable tag must match the Core version in `pyproject.toml` and the coupled
wheel metadata. The tag-triggered embedding workflow publishes the release
after the native platform contracts and the installed public engine suite
pass on that commit.

Do not mix a source checkout with an older installed Core: audio workers use
`python -I`, deliberately ignoring source `PYTHONPATH`. Likewise, do not replace
the SDK compiler with a global `tsc`; run `npm --prefix sdk/typescript ci`.
Version mismatches are preparation failures, not evidence of a current runtime
regression. This gate performs no model inference or real messaging-provider IO.

Python examples require **Python 3.11+**. Exact dependency versions come from the
reviewed wheel manifest and each distribution's `pyproject.toml`, not a moving
README version. A source candidate is not automatically a published release.

## Steering an active turn

A runtime client submits a new `RunRequest` with `steer_run_id` set to the
exact run it observed. Use a new stable request ID for the new input and
reuse it on redelivery. The runtime authorizes cancellation of that target,
then executes the successor with completed tool results available in session history. The default engine presents the successor with the unfinished
instructions from its steering ancestry, plus the latest instruction.
Earlier input is read under the successor's exact session, author, authority
and audience. A custom executor can read that input through
`await runtime.steering_inputs(request, context)`. Its original admitted
request remains independently inspectable.

The shared text stream applies the same continuation behavior when
consecutive inputs come from the same authenticated conversation and
execution origin. An explicit stop discards the pending continuation.

When a `StreamSession` only reads an independently owned run, configure
that reader to leave execution running on cancellation. After admitting
the successor, call `await stream.detach_turn_observer()` to release the
old reader. Core skips session-wide provider cancellation on this path.
Only the runtime decides whether to cancel the targeted run. Use
`await runtime.wait(run_id, context)` to observe its durable outcome.
For a stream that directly executes an agent, keep the ordinary interrupt
path so the agent can persist its interrupted turn.

## Model stream inactivity

Asynchronous model calls bound each wait for provider output to 480 seconds.
The timer restarts for each provider frame and does not run while a tool is
executing or a client is consuming a frame. Set
`OPENAGENT_PROVIDER_STREAM_IDLE_TIMEOUT_S` to tune the window for a host
or to zero to defer to the provider's timeout. A timeout cannot replay
already-streamed output or completed tools.

## Publish verified source links separately from answer text

Set `RuntimeSettings("agent", structured_result_attributions=True)` if a
presenter needs typed source links for every verified result credit, including
sources without a logo. The default `False` preserves previous envelopes.
The flag controls publication. It cannot grant a tool publication rights or
recover typed metadata from a historical text-only message. See
[credits from a tool result](final-answer.md#credits-from-a-tool-result).

## Limit structured diagnostic content per runtime

Set `RuntimeSettings("agent", diagnostic_event_detail="severity")` when the host
needs severity counts without diagnostic content. In the bound runtime,
`elog` emits `diagnostic.redacted` with the original severity and the logging
timestamp. It discards the supplied event name, fields and exception before
creating the record, including for console and host handlers. The default
`"full"` preserves detailed diagnostics. Unknown values fail at construction.

This setting covers new structured diagnostics in the active runtime context.
Run events, durable history, third-party logging, calls outside the runtime
context and previous log files have separate retention policies. Hosts must
account for those copies independently before reporting erasure.

## Account-state evidence for lean event replies

Set `OPENAGENT_REPLY_GUARD_ACCOUNT_STATE_TOOLS` in `RuntimeSettings.environment`
to a comma-separated list of exact tool names as recorded in the trusted tool
trace. Choose dedicated readers whose results attest the scoped account's
current state. The guard accepts a claim only when a same-turn successful result
from one of those tools supports it. Tool arguments, other tools and ambient
configuration outside that runtime cannot supply this evidence. With the list
empty, the guard replaces unsupported claims with a request to verify the
account details.

## Minimal in-process kernel

Install the exact compatible `openagent-core` and `openagent-storage-sqlite`
release set into an isolated environment. No standalone server, network identity,
provider key or computer tool is needed for this demo. The kernel itself has no
third-party dependencies; the selected storage adapter has its own import boundary.

Run [examples/minimal-runtime.py](../examples/minimal-runtime.py). It constructs
an explicit principal/context, a policy, a SQLite store and a custom echo
executor, then starts Runtime, submits a run, waits and closes it. The database
lives in an owned temporary directory, which the example removes. It does not
contact a model or represent a real identity provider.

For independent cloud storage, including a MongoDB runtime and document
vault, see the [embedding storage guide](mongodb-storage.md).

### Minimal SQLite dependency boundary

SQLite imports and synchronous migration/privacy guards do not load the optional
engine. Select the engine extra only for reasoning or asynchronous memory APIs.
The isolated import regression runs with Python site packages disabled and
checks that protected snapshots remain fenced.

From a source checkout on a POSIX shell, use a Python 3.11+ interpreter in that
prepared development environment and these source paths:

```sh
PYTHONPATH=packages/runtime/src:packages/storage-sqlite/src \
  python3 examples/minimal-runtime.py
```

Expected output: `hello from a generic runtime`. This verifies wiring with the selected adapter, not model
reasoning or production authorization. Production hosts construct contexts only
after authentication and supply their actual policy; never trust caller JSON for it.

## Enable the reasoning engine and optional modules

Select `openagent-core[engine]`, adding only required provider/retrieval/audio
extras and module wheels from the verified release set. Supply a configured
`Agent`, storage/model services and explicit capability sources, then wrap the
agent with `openagent_core.engine.AgentExecutor` as the Runtime executor.
The lifecycle/admission boundary stays the same as the demo. Engine bootstrap
details are in [architecture](architecture.md); a complete standalone composition
is in `openagent/apps/server`, not a code fragment to copy into an embedded host.

### Resolve an exact model when a run starts

A host can register `RunModelResolver` in `RuntimeServices.registry` when the
agent uses `AgentExecutor` and `ModelDispatcher`. Its async
`resolve(request, context)` returns a configured model's exact runtime ID or
`None` for normal routing. Explicit run overrides and session pins take
precedence. Core checks model eligibility, budget and host authorization
before inference. It uses the selected model for the run's entry and tool
loop, with automatic provider substitutions disabled for that selection.

The optional `RunModelLease.hold(request, context, model_ref)` async context
manager retains a revision until the run ends or is cancelled. It can yield
`RunModelRequestHeaders` for a verified loopback connector. The asynchronous
OpenAI chat transport sends those headers only for the selected model and
exact endpoint. A leased request rejects redirects and ignores proxy
environment variables. The headers are scoped to the running process.

`current_run_model()` reads the active selection inside the run. The
credential-free `run.model_resolved` event records the runtime ID before the
first model request. Reconnecting to the run replays that event. A following
user turn is a fresh resolution and an interrupted run follows the runtime's
normal non-replay rule.

Use `RuntimeProfile` plus a ModuleCatalog to select module IDs/surfaces. Installing
Vault, Workflows or MCP does not enable it; omitting a module removes its tools,
workers and instructions. Use [the module contract](modules-v1.1.md) and the
individual package READMEs rather than adding product feature switches to Core.

## Optional remote run API

Install the exact `openagent-gateway` wheel and its dependencies. Trusted host
code supplies `resolve_context` and calls:

```python
from openagent_gateway import create_app

# runtime and resolve_context are supplied by the authenticated host.
app = create_app(runtime, resolve_context)
```

`create_app` builds routes; the host explicitly starts its aiohttp listener.
Its default lifecycle integration starts/closes Runtime with the app. If Runtime
is already managed elsewhere, select `manage_lifecycle=False` and keep one owner.
The resolver receives `(request, action, run_id, session_id)` and yields a verified
ExecutionContext. Verify attachment references through `resolve_attachments`
when that route admits attachments.

A host can resolve verified bytes with the public `ModelAttachmentReader`.
Models with the required capabilities consume native images and PDFs as part
of the current model input. Images delivered as bytes keep the user's message
free of attachment-reference instructions. An image available only by
reference needs an available, host-authorized reader. The reference grants
no access.

| Operation | Default HTTP route |
| --- | --- |
| Submit | `POST /api/v1/runs` |
| Read current state | `GET /api/v1/runs/{run_id}` |
| Replay after cursor | `GET /api/v1/runs/{run_id}/events?after={cursor}` |
| Cancel exact run | `POST /api/v1/runs/{run_id}/cancel` |
| List children | `GET /api/v1/runs/{run_id}/children` |

### Private capability decisions

To present [live capability prompts](tool-catalog.md#live-capability-decisions-unreleased-source-candidate)
through the remote Gateway, explicitly supply a single worker-owned
`CapabilityDecisionGateway` when constructing the app.

```python
from openagent_gateway import CapabilityDecisionGateway, create_app

app = create_app(runtime, resolve_context, capability_decisions=CapabilityDecisionGateway())
```

For a tool source that exposes an async decision callback, supply
`openagent_core.request_tool_capability_decision` as described in the
[tool catalog contract](tool-catalog.md#live-capability-decisions-unreleased-source-candidate).

The optional Gateway binds its `CapabilityDecisionHost` to that runtime and
mounts the following routes under the run prefix. The authenticated resolver
receives the action `tool.decide` and the exact run ID. Use the same identity
resolution as for run access, including the host's authenticated request and
CSRF protections. The HTTP context requires access to that run and permission
to decide for the exact tool binding. The live tool task independently
revalidates its authorization, binding and lease when handing over the prompt
or consuming a decision.

| Operation | Default HTTP route | Response |
| --- | --- | --- |
| Discover pending IDs for this recipient and run | `GET /api/v1/runs/{run_id}/capability-decisions` | `200` with `request_ids` |
| Read the exact pending prompt | `GET /api/v1/runs/{run_id}/capability-decisions/{request_id}` | `200` with `request_id`, `message`, `question`, `options` and `expires_at` |
| Submit one explicit answer | `POST /api/v1/runs/{run_id}/capability-decisions/{request_id}` | `204` for the answer handed to the live invocation |

Render all returned prompt strings as plain text. Option indexes start at
zero and correspond to the returned order. An explicit selection of an
allowing option uses the JSON body `{"action":"accept","option_index":0}`.
To end without acceptance send `{"action":"decline"}` or
`{"action":"cancel"}`. Each body uses `Content-Type: application/json`.
The resolver supplies the recipient from the authenticated context. Keep the
request ID private and route the decision calls to the worker owning the run.
The worker holds outstanding prompts in memory. Expired, answered or
withdrawn IDs and IDs from another run or recipient return `404`. Missing run
or tool authority returns `403` where applicable. The tool result follows the
usual invocation lifecycle, including fresh authorization after the answer.

Run replay and model tool results retain the regular tool invocation and its
authorized outcome. The private prompt and submitted answer use these opt-in
routes with private, non-cacheable responses.

For applications with a separate trusted dispatcher, Core offers a
[private handoff of the accepted decision](tool-catalog.md#private-handoff-of-an-accepted-decision).
The Gateway returns HTTP 204 for a submitted answer. The optional handoff
stays within the trusted host.

## Python and TypeScript remote clients

The Python SDK supplies `openagent_sdk.RunClient`. In an authenticated async
host/client integration:

```python
from openagent_core import RunRequest
from openagent_sdk import AcceptanceUncertain, RunClient

# These are provided by the embedding integration, not literals in this guide.
client = RunClient(runtime_origin, authenticated_headers)
request = RunRequest(run_id, session_id, idempotency_key, "Summarize this input")
try:
    record = await client.submit(request)
except AcceptanceUncertain:
    record = await client.get(request.run_id)
result = await client.wait(record.run_id)
events = await client.events(record.run_id, after=0)
```

This is an integration fragment, not a standalone authentication implementation.
If reconciliation returns not-found while admission remains uncertain, follow
the host's bounded same-request reconciliation policy; do not allocate a second
run ID or blindly retry a tool effect. Persist replay cursors and inspect terminal status.

The TypeScript package `@openagent/sdk` exports the same `RunClient` operations;
its header callback may be asynchronous. See [Python source](../sdk/python/src/openagent_sdk/__init__.py),
[TypeScript source](../sdk/typescript/src/index.ts) and the
[authenticated gateway fixture](../tests/public/test_gateway_sdk.py).
SDK use is separate from installing OpenAgent App or CLI and from model-provider SDKs.

## Ephemeral tool-enabled inference

The main source checkout lets a trusted host supply conversation context and an authorized set of tools for one in-memory turn. See [ephemeral tool turns](ephemeral-tool-turns.md) for setup from source, provider requirements and handling uncertain effects.

## Tools without a reasoning runtime

`openagent-capability-host` is an optional, engine-free host for explicit tool
providers and MCP processes. Configure its paths, providers and consent; it does
not install the tools or authenticate the application's users. Tools may also
be called directly without this host. See its [README](../packages/capability-host/README.md)
and the [Tools usage guide](https://github.com/openagent-uno/openagent-tools/blob/main/docs/USAGE.md).

## Sending a file in a reply

For an existing upload, a new text export or a binary file, follow the
[delivery mode guide](attachments.md#choosing-a-delivery-mode). Hosts that
enable automatic document recall should also configure the
[private document sink](attachments.md#generated-files-in-a-protected-document-turn)
if they want to support generated attachments in those turns.

### Binary files returned by tools

A tool can offer a bounded embedded MCP resource with a base64 `blob` and
`_meta["openagent/file-delivery"] = {"filename": "..."}` on the content block.
The model-facing capability catalog publishes those bytes through the host's
`attachments.publisher` service under the current run and session authority.
The model and the durable tool result receive a session artifact reference
instead of binary data. The attachment service verifies the reference against
the stored byte count, digest and authorized session. The existing completion
check prompts for a missing delivery marker without repeating the file tool.
Publication requires current tool and session authorization, honors
protected-content rules, and is limited to 32 MiB per result. Hosts without
the local CAS can verify delivery through the run-scoped
`resolve_session_output` publisher contract.

## Engine-free SQLite import

The SQLite adapter no longer eagerly loads MemoryDB or aiosqlite through
migration/privacy helpers. Install the engine extra only when selecting the
reasoning engine or its asynchronous memory API.

- [Optional remote capabilities, inventory and media](remote-capabilities.md)

## Negotiated buffered JSON compression

The optional `openagent_gateway.json_compression` aiohttp middleware is enabled
by `create_app` and may be reused by host HTTP gateways. It compresses buffered
JSON GET responses from 8 KiB through 64 MiB at gzip level 1, only when the client
explicitly accepts gzip (including quality weights). Compression runs off the
event loop. Unadvertised clients keep identity encoding. Prepared streams, SSE,
ranges, validators, `no-transform`, pre-encoded bodies and non-200 responses retain
their representation. Cookies, status and other headers are preserved; compressed
variants declare `Vary: Accept-Encoding`. Decoding is the client's HTTP stack's
responsibility; byte-blind Iroh tunnels need no protocol change.

Payload reduction is not an end-to-end session-opening speedup. Measure projection,
transfer and client rendering separately on the intended authenticated route.


Install the `javascript_sdk.file` asset from the selected Core release in a JavaScript or TypeScript host. Verify its SHA-256 against the release manifest and keep the integrity in the application's package lock. Use `RunClient.iterEvents(runId, after, limit, signal)` or Python's `RunClient.iter_events(run_id, after, limit=...)` for sequential replay. The cursor advances after each page, and a viewer can stop iterating without fetching later pages.

### Provider and completion contracts for TypeScript hosts

Build the TypeScript SDK from `sdk/typescript` in the main source checkout
with `npm ci` and `npm run build` to use these helpers. The SDK exports
`classifyModelFailure(status, body)` for HTTP provider adapters. Quota exhaustion is terminal for the same account, even
when a provider uses HTTP 429. Retry transient failures within the host's
budget. A host may relax a forced tool choice only for an explicit
`unsupported_tool_choice` classification.

Subscription relays preserve an explicit model refusal as `model_unavailable`
in the durable run. Other provider request refusals use
`provider_request_refused`. The two outcomes also survive errors carried
inside an HTTP 200 stream. Both advise changing the input or model before
trying again. Provider diagnostics stay out of public run records.

Use `reconcileTurnCompletion` with the authored final text and committed
effect receipts. When no final text was authored, the contract keeps
confirmed, pending and uncertain effects available for a localized host
reply. Rejected effects alone cannot justify a success claim. A delivery
receipt attests only the transport outcome it records.

## Deferred tool transcripts on SQLite

`SessionInspection.transcript` links the tool messages of each page to their
saved invocations in one lookup over exact (run, call) pairs, in chunks of at
most 100 pairs, within the boundary
`read_tool_invocation` applies: the same tenant, agent and session, a
session-rooted invocation of the message's own run, and neither the invocation
nor its session quarantined. A message is linked only when exactly one
invocation matches its run and provider call id. It then gains
`tool_invocation_id` and a `tool_summary` (id, name, status).

A host that wants lighter transcripts applies
`session_transcript.defer_tool_message_content` to linked messages. The text,
text parts and the call's arguments and result inside `toolInfo` are
deferred; name, ids, status, other card metadata, attachments and non-text
parts stay. Deferral is a presentation choice, not an access boundary. The
host serves the body through its own detail operation: authorize
`session.read`, call `read_tool_invocation(reference, tool_invocation_id,
context)` and authorize again, as the MCP Apps reader does.

Historical messages without a saved invocation, ambiguous matches and
databases without saved invocations are left unchanged; other database errors
propagate. Reading a transcript writes nothing.

## Host references in OA-UI

A version 1 list item can carry a declarative entity reference. Enable the
response UI as usual and describe only the host's available kinds, verified ID
sources and supported filters in the domain instructions. For example, a host
that offers record navigation could return a block like this one.

```oa-ui
{"version":1,"type":"list","title":"Matches","fallback":"Entry 12","items":[{"title":"Entry 12","entity":{"kind":"record","id":"obj_12","params":{"category":"active"}}}]}
```

Kind is a lowercase identifier of at most 48 characters. The opaque ID is
bounded to 256 UTF-16 units. Optional params contain up to eight named strings
of at most 160 UTF-16 units each. Validation copies only this data and removes
item follow-up actions. Malformed or disabled references leave display text.
Use response.disable.entity to strip references in a reader projection.
Older readers see ordinary list content. Revalidate at render and navigation,
including after replay. The host resolves current authorized state and owns
all actions and confirmations. Never dispatch the kind as a route or spread
params into navigation arguments. No URLs, commands, credentials or grants
belong in a reference. The TypeScript contract is exported by
@openagent/response-ui 0.2.0 as EntityReference.

See [compatibility builds and verification](entity-qualification.md).

## Embedded TypeScript tool turns

Use `runHostedToolTurn` from `@openagent/sdk` for bounded in-process execution
when the host already owns admission, durable history and authorization.
The remote client and durable Python Runtime remain independently selectable.
Supply a request, a positive step budget, a per-step `prepare` snapshot, a model
port and an authorized `invoke` port. The catalog defaults to the offered names.
For deferred discovery pass the exact authorized set as `allowedNames`.
Revalidate permissions and deadlines in the ports, propagate the abort signal
through transport and persist effect receipts before acknowledging writes.

Only streamed prose is replayed with calls. The executor serializes effects,
rejects invalid batches before dispatch, and never retries a tool. An explicit
unsupported-choice decision permits one buffered retry before any output.
Use `replaceContext` after invalidating evidence to discard old history,
staged files and unexecuted calls. A successful `finalReply` ends the turn.
On cancellation, reconcile any operations already dispatched with their owner.
A limit result has no final text. Never interpret it as a success receipt.
See `sdk/typescript/test/hosted-tool-turn.test.mjs` for executable examples.
