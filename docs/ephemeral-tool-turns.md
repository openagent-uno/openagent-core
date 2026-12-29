# Tool-enabled inference with caller-owned context

Set `assess_response=True` on an ephemeral request to assess its final answer before using it. Core asks the same provider for an independent, tool-free review of the original instructions, transcript, actual tool results and candidate. Read the versioned verdict from `result.assessment.as_dict()`. Each dimension (grounding, fitness and compliance) contains a score from 0 to 1 and one reason from the [closed vocabulary](../packages/runtime/src/openagent_core/response_assessment.py). The provider selects findings. Core determines their severity and computes `confidence`, a model estimate.

Check the status before applying thresholds. A `blocked` finding (a material false claim, unverified completed action, critical violation, unauthorized act, privacy risk or unsafe advice) sets confidence to zero and the host must withhold the candidate even at a zero threshold. Missing evidence, an essential omission, an off-topic answer, a missed requirement or any score below 0.5 requires `review` and uses the lowest score. A `quality` finding such as unclear wording or minor formatting and a `passed` verdict both use the arithmetic mean. A necessary clarification can fully answer the current request.

For compliance findings the reviewer can cite an `instruction_line`. This is a one-based
index into `request.instructions.splitlines()`. The response generator sees the original
instructions. Only the reviewer sees line numbers. Missing, blank or invalid references
have no effect on severity. A host may associate the index with a source it authorized
for the turn. Never expose private system text through a citation.

Only version 2 responses with all three findings qualify. Free-form reasons, duplicate fields and legacy score-only responses are invalid. The separate `read_confidence` helper still reads stored legacy scores. Never authorize operations based on the rating. The host must enforce its own permissions and delivery policy.

Assessment has a separate budget of up to 30 seconds, bounded by the configured
turn timeout. Core reserves one third of that budget for a possible second
attempt. A timeout, temporary transport failure, or missing or malformed verdict
permits a single retry using the same evidence and an empty tool catalog.
The original generation, tool calls and peer operations run only once. Every
valid verdict stands, including a veto. Cancellation propagates to the caller.
Credential, access and quota errors, provider backoff requests and oversized
evidence skip the retry.

An isolated `missed_requirement` needs a valid line citation from the numbered
instructions in `transcript[0].content`. The reviewer distinguishes obligations
at the current stage from downstream actions, examples and suggestions. If the
first response omits that reference or it is invalid, and instructions exist
and both other dimensions passed, Core uses the same single retry slot to
check applicability against unchanged evidence. The response stays under
review if the recheck fails or is ambiguous. A second assessment can block
the answer. Only an explicit pass can clear the unsupported omission, keeping
the lower factual and fitness scores. This adds no retry for a cited omission,
another material failure, a blocking verdict or a completed retry.

An unavailable verdict leaves the answer available for human review with
`confidence=None` and `assessment=None`. Read `result.assessment_unavailable_reason`
for the last failure. This field defaults to `None` on success and when no
assessment was requested or a transfer ended the turn.

| Code | Meaning |
| --- | --- |
| `timeout` | The provider timed out or the review budget expired. |
| `provider_error` | A provider request failed. |
| `missing_verdict` | The reviewer supplied no answer or blank content. |
| `invalid_verdict` | The reply failed the assessment contract. |
| `evidence_too_large` | The complete encoded review would exceed 192 KiB. |
| `invalid_evidence` | Core could not encode the review. |

Token counters include every returned review with reported usage, including
malformed verdicts. The reason code carries no provider response, exception
text or transcript. Core persists neither the transcript nor the verdict.
The local tests in `tests/public/test_ephemeral_assessment_retry.py` exercise
retry limits, usage, failure codes, privacy, cancellation and veto preservation
using scripted providers.

The main source checkout provides `openagent_core.ephemeral.EphemeralToolTurn` for a bounded operation whose conversation and effect receipts belong to the caller. Install `python -m pip install ".[ephemeral]"` from that checkout for the Chat Completions, native Anthropic Messages and streamable HTTP MCP adapters. The regular durable Runtime and tool-free StatelessInference remain independent entry points.

The host authenticates the operation, selects the provider and constructs its trusted context, allowed tool names and expiring MCP grants. Never accept these values from model output. An operation ID must be unique per logical operation and principal across apps. Reuse that ID only when reconciling the same operation. A receiver must bind each authenticated call key to the tool name, arguments and scope and reject conflicting reuse.

```python
from openagent_core.ephemeral import (
    EphemeralToolTurn, EphemeralTurnContext, EphemeralTurnRequest,
    OpenAIChatTurnProvider, ScopedMcpTurnTools,
)
from openagent_core.mcp.scoped_http import ScopedHttpMcpSource

# Endpoint, model, grants, bearer and verified principal are supplied by the host.
turn = EphemeralToolTurn(
    OpenAIChatTurnProvider(endpoint, model, bearer=bearer),
    ScopedMcpTurnTools(ScopedHttpMcpSource(mcp_endpoint, grants)),
)
context = EphemeralTurnContext(operation_id, verified_principal)
request = EphemeralTurnRequest(
    messages=({"role": "user", "content": question},),
    instructions=instructions,
    allowed_tools=("lookup",),
    max_tool_calls=2,
    timeout_seconds=20,
)
result = await turn.run(request, context)
```

The model sees the supplied transcript, allowed definitions and model-visible tool results. The limit applies to total tool calls across rounds. A batch is validated against the allowlist, schema and remaining budget before the first call. Calls run sequentially. The MCP adapter requests fresh authority on each exchange and checks revocation before disclosing the result. It forwards a stable `_meta.idempotencyKey`; MCP itself does not enforce application idempotency. For an interrupted call or lost response reconcile with the receiver using `EphemeralTurnError.call_key` or the operation's ordinal keys. Do not blindly replay an uncertain operation. A client cancellation ends the wait, and the receiver may still have accepted the effect.

No agent instance, session ID, database, journal, filesystem cache, summary or vault participates in this API. Both HTTP providers start each step without cookies, remote conversation IDs or previous-response handles. `OpenAIChatTurnProvider` uses Chat Completions and sends `store:false`. `AnthropicMessagesTurnProvider` uses the native Messages API and translates tool calls and results inside the turn. The host selects an endpoint with the retention and logging policy it requires. Effect receipts may live in the authorized tool owner's system.

`SubscriptionTurnProvider(service, account_id, model)` uses an exact account
from an embedded Claude or Codex [subscription service](subscriptions.md).
Install the `subscriptions` extra alongside `ephemeral` for this provider. A
host with an existing authorized access credential can use
`SubscriptionService.from_access_token` with the exact account and a private
`admission_path`. The service keeps the credential in memory. The admission
files coordinate pacing and concurrency. For a one-turn policy, the host
creates a service for the turn, limits its use to that turn and closes the
service in a `finally` block.

`EphemeralTurnProvider.reply(context, messages, tools)` returns one assistant chat message. `EphemeralToolPort.discover(context)` returns authorized `ToolDefinition` objects, and `invoke(context, name, arguments, call_key)` returns a JSON-serializable result after verifying current authority. The caller receives final text, the number of dispatched tool calls and `result.usage`. The standard HTTP adapter reports `prompt_tokens`, `completion_tokens` and `total_tokens` from the provider's response. Each result counter is the sum over all model requests in the completed turn. A counter is present only if every response reported a non-negative integer for it. A reported zero is preserved. Custom ports may return their existing assistant message mapping or attach official counters with `EphemeralProviderReply(message, usage=usage)`. Usage stays out of the model transcript and transport logs. There is no run listing or replay API.

The provider adapters accept an optional synchronous `on_quota` observer for quota headers reported on a response. It receives only the provider's quota-header families, including on rate-limit responses. The host owns normalization, storage and admission policy.

`openagent_core.provider_catalog.provider_presets()` supplies connection presets. `discover_connection_models(vendor, base_url, credential, auth_scheme=...)` reads the connected endpoint's catalog without a completion, redirect or third-party catalog fallback. The host authorizes the endpoint before calling discovery.


When an embedding host adds independently configured services, supply its
network policy through `ScopedHttpMcpSource(client_factory=…)`. The factory
receives credential headers and a timeout and must return a fresh HTTPX client
context manager with redirects disabled. A grant can carry validated
authentication headers instead of a bearer. Unauthenticated services require
explicit `allow_anonymous` and still go through the same grant resolver.
`response_limit_bytes` bounds each streamed MCP response. The host remains
responsible for deciding which services and tools each principal may use and
for retaining any operation receipts.

## Consult a peer or transfer responsibility

A host can supply a per-operation peer catalog through `openagent_core.ephemeral`.
Opting in registers a single `collaborate` function. Leave that name out of
`allowed_tools` and the ordinary tool port. Without this option a turn behaves
as before.

```python
from openagent_core.ephemeral import CollaborationPeer, EphemeralCollaboration, EphemeralToolTurn

peers = (
    CollaborationPeer("analyst", "Analyst", "Checks measurements"),
    CollaborationPeer("planner", "Planner", "Plans timelines", can_handoff=True),
)
collaboration = EphemeralCollaboration(
    peers=peers, consult=ask_peer, handoff=transfer, max_consults=2,
)
result = await EphemeralToolTurn(provider, tools, collaboration=collaboration).run(request, context)
if result.handoff_target is not None:
    return  # The host has already committed the change of owner.
```

The host resolves up to 32 distinct peers for this authenticated operation.
Only advertise names and descriptions the current model may see. The model
supplies only an action, a listed target id and a reason of 1–1200 characters.
Core validates permitted pairs and the complete tool batch before dispatch.
Both async receivers take `(context, target, reason, call_key)`. Recheck the
principal, target, operation and current grant inside the receiver. Bind the
key to the action and payload to reconcile interruptions safely.

* `consult` returns a JSON dictionary. Provide concise, authorized evidence
  only. The wrapper with `peer` and `internal_evidence` must fit in 32 KiB.
  The original model and its optional reviewer see this evidence. Treat it
  as untrusted and exclude secrets and information outside their grants.
  A host may run a separate read-only ephemeral turn with fresh scoped tools,
  its own operation id and no collaboration grant. No transcript is implicitly
  copied. Recheck permissions before returning evidence.
* `handoff` must be the sole call in its batch. Return exactly `True` after
  atomically changing ownership and revoking the old execution grant. Core
  then discards assistant text, skips assessment and returns an empty answer,
  the committed target and the original provider's usage. Return `False`
  only for a known refusal. The model may continue the original task but
  cannot retry the transfer. Reconcile uncertain outcomes on the host.

Both actions consume normal tool slots and share the outer turn timeout.
Budget time for the child provider and account for its usage separately.
Consultations are limited to two by default and eight at most. A callback
cannot start another collaboration-enabled turn in its async context.
For transfers across workers the host must persist a request-wide hop limit
and exclude previous owners on subsequent turns. Core stores no sessions,
ownership state or receipts.

The public tests in `tests/public/test_ephemeral_collaboration.py` cover
private evidence, token counters, concurrent grants, refusals, cancellation,
timeout, malformed batches, reentry, and terminal handoff.
