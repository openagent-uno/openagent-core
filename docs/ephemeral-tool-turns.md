# Tool-enabled inference with caller-owned context

Set `assess_response=True` on an ephemeral request to assess its final answer before using it. Core asks the same provider for an independent, tool-free review of the original instructions, transcript, actual tool results and candidate. The result exposes the lowest of the grounding, fitness and compliance scores as `confidence`. This is a model estimate. The host owns delivery policy and thresholds.

Assessment has a separate timeout of up to 30 seconds, bounded by the configured turn timeout. An unavailable verdict, oversized review input or invalid score leaves the answer available for human review with `confidence=None`. Token counters include the review when reported. Core persists neither the transcript nor the verdict.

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

## Host verification before delivery

Supply an async `verify(context, candidate)` to `EphemeralToolTurn` when the
caller can check the actual outcome. The callback runs under the original
turn timeout, before optional assessment. Only a literal `True` accepts
the answer. An exception yields `verification_unavailable` and an invalid
verdict yields `verification_failed`. The host must authorize its reads,
use bounded checks and treat output as untrusted. Neither expected data
nor validator diagnostics enter the conversation.

By default a rejection ends the turn. For a disposable, reversible task,
`allow_repair=True` allows one correction after a literal `False`. The
model sees a fixed rejection notice. It retains the original conversation,
call IDs, ordinal keys, allowlist, remaining tool budget and token accounting.
The correction can call tools again. Keep it disabled for external effects,
uncertain writes or any operation where another action is unsafe.

```python
async def check(context, candidate):
    receipt = await host.read_authorized_receipt(context)
    return candidate.tool_calls > 0 and receipt.matches_requested_state

turn = EphemeralToolTurn(provider, tools, verify=check)
```

For compatible local engines only, `OpenAIChatTurnProvider(..., template_thinking=False)`
sets `chat_template_kwargs.enable_thinking` to false. Omit the argument on
other endpoints. The default leaves the field out of the request. This is
a provider setting and also applies to an optional assessment by that provider.

## Artifact delivery

For a tool-only operation, a caller can pass a fixed `artifact_reply` and
an async `verify` to `EphemeralToolTurn`. After a complete tool batch the
host must independently check the expected outcome and return exactly
True. The runner then returns the fixed message without a final model
request. The verifier receives that host message and the cumulative counters,
not a model's description of success. Never rely on counters alone. Inspect
the effect and the tool receipt using caller-owned state.

A text-only proposal fails. Explicit False allows at most one correction
when enabled, within the original time, authority and tool limits. A verifier
exception or unknown verdict cannot trigger a retry. Optional response
assessment still makes an extra request. Do not select this mode for
conversational responses or uncertain non-repeatable effects.
