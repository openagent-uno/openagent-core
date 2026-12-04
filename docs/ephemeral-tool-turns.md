# Tool-enabled inference with caller-owned context

Use `openagent_core.ephemeral.EphemeralToolTurn` for a bounded operation whose conversation and effect receipts belong to the caller. Install the `ephemeral` extra for the chat-completions and streamable HTTP MCP adapters. The regular durable Runtime and tool-free StatelessInference remain independent entry points.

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

No agent instance, session ID, database, journal, filesystem cache, summary or vault participates in this API. The supplied HTTP provider starts each step without cookies, remote conversation IDs or previous-response handles, uses standard chat completions and sends `store:false`. The host must select a provider that honors that contract and its retention requirements, including request-body logging. A provider endpoint or proxy that records requests cannot be made private by this library. Custom ports must likewise keep turn payloads out of persistent storage and telemetry. Effect receipts may live in the authorized tool owner's system.

`EphemeralTurnProvider.reply(context, messages, tools)` returns one assistant chat message. `EphemeralToolPort.discover(context)` returns authorized `ToolDefinition` objects, and `invoke(context, name, arguments, call_key)` returns a JSON-serializable result after verifying current authority. The caller receives final text, the number of dispatched tool calls and `result.usage`. The standard HTTP adapter reports `prompt_tokens`, `completion_tokens` and `total_tokens` from the provider's response. Each result counter is the sum over all model requests in the completed turn. A counter is present only if every response reported a non-negative integer for it. A reported zero is preserved. Custom ports may return their existing assistant message mapping or attach official counters with `EphemeralProviderReply(message, usage=usage)`. Usage stays out of the model transcript and transport logs. There is no run listing or replay API.
