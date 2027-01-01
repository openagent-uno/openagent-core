# MCP and connected-client catalog

`Runtime.capabilities` is the model-facing authority for discovery and invocation.
Hosts can call `CapabilityCatalog.has_source(source_id, context)` to verify that
a source is a trusted registration in the current run snapshot before applying
their own audience policy. The check observes the admitted catalog revision,
module generation, temporary lease and revocation; it does not grant access.
Trusted hosts may configure [discovery presentation API v1](discovery-presentation.md)
before connecting an MCP pool. It adds bounded, authorized source hints and
description metadata without replacing adapters, schemas or invocation routing.

By default, the model receives four discovery functions:

- `tool_search_list_servers()` returns authorized source references and target labels.
  A `query` that matches no source returns a hint to search the tools instead.
- `tool_search_list_tools(source_ref?, query?, limit?, offset?)` returns a compact,
  ranked page of opaque references. [Short pages and unique exact names](discovery-presentation.md#schemas-in-short-pages-and-exact-searches)
  can include `input_schema`. Narrow large sources with an exact name or
  capability words such as `create adset`. Omit `source_ref` and provide `query` to
  search across all currently authorized sources. Start with `limit=5` rather
  than listing each server. An empty query is allowed only for a selected source.
- `tool_search_describe_tool(tool_ref)` resolves one current definition. It also
  accepts an exact `source_ref` and `tool_name` pair without a reference. Supply
  `target_label` if several destinations match. Discovery alone enables no actions.
- `tool_search_call_tool(tool_ref, args)` invokes that exact instance and generation.

The list response includes `total`, `has_more` and the current page. When more
matches exist, pass `next_offset` as the next request's `offset`. Page size
defaults to 20 and is bounded at 50, so a server with dozens of verbose schemas
cannot truncate later references inside a provider result. Describe the selected
entry if needed and call its exact reference in the same run. A revoked
or replaced registration invalidates the reference immediately and requires a
fresh discovery; pagination never creates or persists an authorization grant.

Hosts can opt into [exact named calls for selected pairs](discovery-presentation.md#opt-in-named-calls)
starting with Core `1.1.0b57`. Each named call resolves an authorized opaque
binding and uses the same invocation and result path.

## Live capability decisions (unreleased source candidate)

A managed capability can ask the authenticated host's user to make one choice
after `begin_tool` records its invocation. The embedding host opts in by binding
its `CapabilityDecisionHost` implementation in the live `RuntimeServices.registry`.
Its authorizer grants `tool.decide` on the exact `tool` resource to the
interactive recipient, in addition to the ordinary run and tool permissions.
The [opt-in HTTP Gateway](USAGE.md#private-capability-decisions) implements
this host service for authenticated run clients.

The adapter calls `await request_capability_decision(prompt)` inside its active
`call_tool` task. The prompt consists of bounded display text, an expiry, and
an ordered tuple of labeled options that declare whether they allow the
operation. The adapter supplies only display fields and holds any remote
identifiers, grant revisions, credentials and continuation state in its own
trusted execution boundary. Use option indexes to map the chosen option back
to that same remote invocation. Treat decline and cancel as decisions to end
the operation and relay them to the underlying service when it supports them.

For a tool source that accepts an async `(context, prompt)` callback, pass
`openagent_core.request_tool_capability_decision` directly. The structural
prompt supplies `message`, `question`, a timezone-aware `expires_at`, and an
ordered `options` tuple with `label` and `allows` on each option. The callback
reconstructs the Core prompt and uses the same validation, one-attempt limit
and authorization as the typed API. It derives identity and authority from
the admitted Core task. The callback context and the prompt carry no authority.
Call it within the same task and map the returned action and option index to
the source's original private request.

The host receives a Core-generated request ID, the exact session, run and
call, the capability binding and the authenticated recipient. The host
authorizes access to the prompt for that recipient, displays the supplied
strings as plain text, and derives `CapabilityDecisionResponse.respondent`
from the authenticated session when the user answers. A response carries the
same request ID and one explicit accept, decline or cancel. Accept also
requires an index for an allowing option. The host withdraws the prompt when
the wait exits, including cancellation, and treats a disconnected user or host
as unavailable. The adapter and host keep prompt fields and response routing
private to this interaction.

Core checks the respondent, live `tool.call` and `tool.decide` authority, the
exact registered definition and the active run before returning the choice to
the same capability call. The regular tool result then uses the normal
publication checks and invocation ledger. Missing host service, expiry, a
stale response and revoked access fail closed. The invocation must come from
a directly authored user context. Detached tasks, probes, deferred
runs and user-managed sources are ineligible.

The live wait occupies the run's existing slot and obeys both the prompt
expiry and any earlier run cancellation or deadline. Runtime shutdown or lost
execution interrupts the admitted invocation and retains the existing
unknown-effects treatment. For a decision that must survive process loss, the
runtime and provider loop would need to checkpoint the exact pending tool
call and its provider message position. A durable decision admission must
atomically consume a choice for that recipient and checkpoint, revalidate the
current binding and permissions, and resume through the original adapter's
same-invocation reconciliation. A terminal tool receipt must precede any
provider-loop continuation. The pre-dispatch approval flags and staged
operation checkpoints retain their existing contracts.

### Private handoff of an accepted decision

A host with a separate trusted dispatcher can bind a
`CapabilityDecisionHandoff` implementation through
`runtime.services.registry.bind(CapabilityDecisionHandoff, bridge)` before the
tool call starts. The managed adapter calls
`await handoff_capability_decision(decision, arguments)` in the same tool task
after an allowing answer, using the original decision object and the exact
admitted arguments. Core rechecks the run, caller, tool and lease, and claims
the decision once before forwarding it to the registered bridge.

The bridge receives a private `CapabilityDecisionReceipt` for the
authenticated recipient, session, run, call, agent, exact tool reference,
trusted effects and selected option. The receipt carries only the SHA-256
digest of the canonical argument JSON encoded as UTF-8. The bridge stages a
transient claim and keeps receipt fields inside the trusted host boundary,
outside tool results, transcripts and logs. At dispatch, the host checks the
exact source, option, effect, current domain permissions and original expiry,
then atomically consumes the claim before any side effect.

An adapter can pass its own arguments over its existing trusted dispatch
channel. Use `openagent_core.contracts.canonical_json` to encode the argument
object. A separate dispatcher compares the digest over those exact bytes
before decoding them for execution. This avoids dependence on another
language's JSON re-encoding.

```python
from openagent_core import (
    CapabilityDecisionHandoff, handoff_capability_decision, request_capability_decision,
)
from openagent_core.contracts import canonical_json
from openagent_core.runtime import current_run_id, current_tool_call_id

runtime.services.registry.bind(CapabilityDecisionHandoff, bridge)


async def approved_call(arguments, context):
    payload = canonical_json(arguments).encode("utf-8")
    decision = await request_capability_decision(prompt)
    if decision.action != "accept":
        return {"completed": False}
    await handoff_capability_decision(decision, arguments)
    return await dispatcher.claim_and_dispatch(
        context, current_run_id(), current_tool_call_id(), payload,
    )
```

In this example, the host supplies the prompt, the receipt-staging bridge and
the dispatcher. The authenticated context and live run and call identifiers
select the stored claim. The dispatcher still validates the bound effect and
arguments before acting.

Delivery runs inside the registered host through this in-process API.
Decline, cancellation, expiry, a changed binding and a lost authorization
prevent delivery. A failure after the claim consumes its one delivery slot.
When the dispatcher may already have acted, reconcile the original tool
invocation before any new attempt.

### Lexical retrieval (unreleased source candidate)

Discovery ranks authorized candidates in-process with dependency-free BM25,
preferring an exact tool name or contiguous name phrase. Searchable text includes
tool names, descriptions and top-level argument names, not argument-description
prose or whole JSON schemas. Unicode words and camelCase argument names are
normalized. This is lexical retrieval, not translation or semantic matching.
Keep queries narrow; a miss is not proof that a capability is absent.

The ranking corpus is rebuilt from the current authorized snapshot, never a
cross-tenant cache of tool references. Both corpus statistics and returned counts
therefore exclude undisclosed sources. Removing a source or revoking a device
lease takes effect through the existing catalog, and invocation remains bound to
the exact source, executor and registration generation. A query cannot grant
access or authorize substitution of another target.

The default still exposes four model-facing gateway functions. Results remain
paginated (20 by default, 50 maximum). Global searches require a nonblank query
of at most 512 characters. No embeddings, additional model calls or vector database
are required. Dynamic replacement of the cached skills/system prefix is not part
of this change. Token savings for complete tasks require a separate provider A/B
measurement including cache reads, retries, discovery turns and task success.

No model argument selects client/server routing. A source name is a durable
logical binding; a tool reference is a short-lived handle and is not persisted
as workflow authorization. Workflow steps call the public `engine.call_tool`
resolver with their persisted source/tool pair. Missing, ambiguous, replaced,
revoked or unauthorized destinations fail; there is no destination fallback.

## Pages for structured tool results

Source discovery accepts `tool_search_list_servers(query=...)` to filter current
authorized source names and destination labels before paging. Use it to locate
a connected device without walking unrelated sources. A partial page is never
evidence that a device is absent. Permission failures and retries do not permit
substituting another destination; retain the requested target label and rediscover
its exact current reference after a reconnect.

Image previews from successful tool results can also provide a delivery marker
when the host's selected `attachments.publisher` implements `publish_content`.
The publisher receives the admitted, bounded bytes, verifies the current run and
audience, and returns a session-linked artifact. Core verifies the link and
rechecks publication authority before showing the marker. The model must include
that exact marker in its final answer to deliver the image. Failed tools,
protected executions and unavailable publishers provide no delivery marker;
image viewing retains its existing wire contract. No device-local path is read
on the server. Unavailable aggregate previews cannot fail an otherwise valid
text answer or become final attachments through inference.

Tool discovery pagination controls how many tool descriptions the model sees.
Result pagination controls the records returned after a tool executes. These
are separate from the provider's emergency output ceiling.

Discovery uses offsets for tool descriptions and long lists of capability
sources. Session history and MCP marketplace queries use their own cursors.
Tools can page their own data at the source. The scheduler, for example,
filters by name before it builds a page. A result that includes an existing
provider continuation is passed through, so the model can use the tool's own
cursor and filters.

Use the shared SQLite keyset helper for native queries that limit rows before
returning them. Scheduled task discovery, workflow run history, event delivery
history and skill-data browsing use it. It binds the cursor to the original
filters, applies a stable ID tiebreaker and uses the same character budget as
model result pages.

The shared model gateway also pages structured collections returned by tools
that have no native pagination. This applies to exact and named model calls.
The first response announces partial coverage before the projected `result`.
Each shortened collection has an `openagent_pages` entry with its path,
`returned` count, `total` and an opaque `result_cursor`. The projection
adjusts adjacent boolean `truncated` and `complete` flags to describe what
is visible. The stored source result remains intact.

Pass the cursor alone to `tool_search_call_tool` to read more of the same
collection. To search all saved rows including those on earlier pages, pass
`result_query` alongside the cursor. A case-insensitive substring of up to
128 characters matches values at any depth. The response reports `searched`
rows and the number of matches in `total`. Continue with its cursor alone
or change the query to search again. A miss applies only to the saved rows.
The source itself might have returned a subset.

Pages hold up to 20 items and aim for an 8,000-character budget. Items stay
intact and the provider ceiling still applies to an exceptionally large item
or a response whose scalar fields already exceed the ceiling.

Since 1.2.17 a long text is paged as well, for example a complete log or
document. Text stays whole while the result fits the provider ceiling (50,000
characters by default). Past it, earlier versions cut the middle out for good.
Now the model receives the first 8,000 characters and a cursor. The entry
carries `"unit": "characters"`. The next page returns `text`, `offset` and
`total`. With `result_query` each item is a match with two lines on each side,
from anywhere in the saved text. If no line contains the whole phrase, the lines
with the most of its words are returned, and a notice says so. The exact next
call is repeated after the text, where the model sees it last. The same run, authority and binding rules
apply, and no file is written.

The runtime stores the original result in its invocation ledger. Reading a
page uses that saved result, revalidates session access and the exact live tool
binding, and never repeats the action. Cursors belong to the originating run
and authority and expire when it ends. Hosts without a saved-invocation
reader keep the original response. Programmatic calls, artifacts and media
keep their existing wire contracts.

## Several calls in one reply

A model can ask for several tools in one reply, and they run at the same time.
Since 1.2.17 calls in one reply that act on a computer, or whose definition
declares trusted effects, run one after the other for each source, in the order the
model wrote them. Reads still overlap.

Small models often ask for the items of a list one at a time and send the whole
conversation again for each item. After two such decisions with the same tool,
Core adds one line behind the newest result that asks for the remaining items
together. The line is not stored. Since 1.2.20 it stays behind that result in every
later request, and a series gets it once. Tools called by their own name count
too, and a change of the catalog during the run does not change earlier lines. In 1.2.17 it moved with the newest
result. The removed line changed text that the provider had already read, and
some engines then drop their whole prompt cache. Core leaves the line out for
tools on a computer or with declared effects, for arguments longer than 200
characters such as scripts, and after a result that reports an error.

A result of such a batch often does not say which item it belongs to. Providers
link a result to its call by an ID, but the chat templates of many open models
drop the ID, and the model then mixes up similar results. When one reply holds
several calls to the same tool, Core puts a line such as
`openagent_call: {"parcel": "P03"}` above each result that does not name its
arguments itself. This line exists only in the model request. The stored result
stays as the tool returned it.

## Calls by the name of the tool (1.2.20)

The [hot tools](discovery-presentation.md#hot-tools) of the host are now real
functions of the model, next to the discovery tools. The model calls them without
a search, and its provider checks the arguments against their schema. Their list
is the same authorized list as before. Two tools with the same name are both left
out, and so is a name that a provider does not accept as a function name. The
capability map lists exactly the tools that are declared.

Core discovers these tools once per run and asks the policy before every request.
So a source that does not answer delays a run once, not every request, and a tool
that is refused during the run leaves the function list at once. The declared
schema has no `pattern` and no `format`: some local engines refuse a whole request
when they cannot turn one of them into a grammar. The tool still checks its
arguments.

The prompt names more tools that are not in the function list. Many models call
those directly too, with correct arguments. Earlier this failed, and the model
searched for a tool it already knew. When the host allows
[named calls for every authorized tool](discovery-presentation.md#named-calls-for-every-authorized-tool),
Core now runs such a call as the named call it stands for. Authorization, tool
families, revocation and the invocation record are the same. The names
`tool` and `source/tool` both work, and the argument values stay exactly as the
model wrote them.

Nothing runs when no authorized tool has the name, or when several targets have
it. The error then lists the `source_ref` and `target_label` of each target. Core
also refuses a bare name while a source does not answer, because that source
could hold the same tool for another account or computer. With `source/tool`, that
refusal covers only tools on a computer or with declared effects. A hot
tool is exempt, because the host chose its source.

Some providers refuse a whole conversation when an earlier call has a name such as
`source/tool`. Core sends such a name without the source. The stored message does
not change.

`tool_search_call_named_tool` and `tool_search_call_tool` accept `arguments` as
another name for `args`.

## One copy of each result (1.2.20)

MCP servers often send structured content and repeat it as JSON text for older
clients. The model used to read both, again in every later request of the run. It
now reads the structured content once, or the plain text when there is nothing
else. Both stay when they differ, and also when a block has annotations or
the result has its own `_meta`. The stored result, events, programmatic calls and
MCP apps keep the complete envelope.

## Calls with a missing argument (1.2.17)

A call that leaves out a required argument does not run. The reply has
`status: invalid_arguments`, `dispatched: false`, the missing and unknown names
and the schema, so the model can correct it at once. Earlier the tool ran, its
failure counted as an unconfirmed outcome, and the model was told not to repeat
the action. An argument with a default is not required. The check looks at names
only. The tool still validates the values.

A call that passes the name of a tool as `tool_ref` does not run either. The reply
has `status: invalid_reference` and the current reference of each authorized tool
with that name. Core never chooses the tool itself.

Compact list entries without `input_schema` carry the names in
`required_arguments` and `optional_arguments`, at most twelve in each. The full
schema stays one call away.

A second search for the exact name of a tool in one turn returns a `hint` with the
call that runs it. Some small models otherwise keep searching for the tool and
never call it.

A `result_cursor` sent together with a `tool_ref` is ignored while the run has no
saved page, because it can only be invented. Once a page exists the call is
refused as ambiguous, as before.

## Recovering from failed model requests

A stale reference or an authorized source outage detected before execution
produces a failed provider tool message with `dispatched: false`. Refresh
discovery and check the same target. Programmatic lookup retains its status
contract. A transport or publication exception after dispatch leaves the effect
uncertain. During the turn the gateway blocks an identical request even through
a named call or a newly issued reference. Verify current state before any
further action. Hosts must still reconcile outstanding effects across turns.

In the runtime's automatic asynchronous tool loop, two consecutive identical
failed requests or missing previews prompt a change of approach. After three,
the next decision is answer-only. A rejected request past the explicit tool
budget also leads to an answer-only decision. A corrected argument or a
different target breaks the repetition sequence. This guard does not convert
an error into proof of success.

Source tests in `tests/public/test_mcp_catalog.py` exercise a 30-row saved
result, changing authorization, an uncertain effect across a reference
refresh and a local provider simulation of repeated calls.

## Pool composition

`MCPPool.bind_capability_catalog(catalog, trusted_modules=(), user_sources=())`
registers each connected module/tool source. The pool owns the raw leaf executor;
legacy provider accessors expose only the catalog gateway. A pool cannot belong
to two runtime catalogs. Replacement or shutdown revokes its registered handles.
Bindings require an authenticated `Runtime` execution context; no context means
no discovery or call. The host must classify user-owned sources explicitly from
its trusted registry, and the catalog must permit dynamic installation. Fields
inside an MCP import or a mutable database row do not decide ownership.

Vault write semantics are attached only to the resolved official vault module,
when selected by the host. A custom source named `vault`, arbitrary MCP metadata,
or a tool named `write_note` cannot acquire the privileged write effect. The
runtime observer interprets full success/error envelopes before satisfying a
vault-save reminder.

## Observing published terminal results

A trusted executor may implement the optional asynchronous hook
`observe_published_result(name, arguments, result, context) -> None`.
The catalog awaits it only after normal `tool.publish` authorization, current
source/lease checks, durable result publication and the existing observers.
It cannot replace the result or grant a capability. Denied, revoked or failed
publication never invokes the hook.

Hosts that track background jobs use this boundary to acknowledge an explicit,
successful terminal output read. `BackgroundJobs.observe_terminal(job_id,
session_id, context_key) -> bool` runs synchronously on its owning event loop.
The host must verify the normal result's authoritative terminal state and its
registered job, session and current execution context first; a guessed ID or a
model claim is insufficient. The method removes only that scoped running/queued
notification, preserving other jobs. A completion racing after acknowledgement
cannot recreate an unregistered job. Unknown or revoked contexts consume
nothing. Input/output tool history remains intact.

## Connected clients

Authenticated ingress calls `register_interactive_capabilities(catalog, origin,
source_namespace=...)`, then places the returned leases in its trusted
`ExecutionContext`. The namespace comes from the host connection registry.
The adapter binds the exact device, client instance, generation, authorization
epoch and registry identity. Every discovery/call checks the current verified
origin and registry. Other channels and deferred work have no such lease.
Disconnect/revocation must also revoke the registered source IDs; even before
that cleanup, the registry and origin checks deny new calls.

### A device lent to its owner's automations

Deferred work never carries leases, so an automation never reaches a device
through the interactive path. When a device's owner explicitly allows one of
their automations to use it, the host calls
`register_delegated_device_capabilities(catalog, origin, source_namespace=...,
owner=..., agent_id=...)` and keeps the returned source IDs. These
`DelegatedDeviceSource` registrations have no lease and never ride inside an
`ExecutionContext`: every discovery and call requires a deferred run with a
delegation, no ingress, and exactly that owner as initiator and authority on
that agent. The host's source authorizer must additionally refuse them unless
the run's delegation is one the owner's consent names, rechecked each time.
`revoke_delegated_device_capabilities` ends the loan; a disconnected device
answers nothing even before that, because the registry no longer reaches it.

## PTC and envelopes

The Python bridge accepts `call_tool(tool_ref, args)`. Its socket and container
file transports share the same dispatcher, which captures trusted runtime,
authority, run, origin and policy before starting. The child request carries
only its capability reference, arguments and per-execution RPC token. It cannot
supply or replace principal, audience or destination. Each request rechecks the
current catalog, permissions, configured allowlist and nested-call limit.

MCP results retain `content`, `structuredContent`, `isError`, `_meta`, embedded
resources, child-session references and other extension fields. Function-call
hooks remain in the pool's private leaf executor. The public catalog is the
single place for runtime effects and durable invocation events.
When an MCP result includes image blocks, the runtime `tool-search` adapter
passes their decoded pixels to the model as image content. The full MCP envelope
remains available to durable invocations and programmatic callers; the model's
text result contains only bounded text and a visible image marker, not base64.
A returned MCP envelope with `isError: true` produces a failed tool status and
an explicit error message to the model. The returned diagnostic content,
attachments and complete receipt remain available, including when the server
successfully sent a response that reports an unsuccessful operation.

## Optional vault packaging

`openagent-module-vault` owns the compiled vault resources. Run `npm ci` in the
preserved vault TypeScript source and `node scripts/build-module-assets.mjs`
before building that optional wheel. `resolve_builtin_entry("vault")` uses its
installed assets. Runtime resolution never installs dependencies or compiles
code. The host supplies Node.js, vault directory and explicit configuration.

`tests/public/test_mcp_catalog.py` exercises compact query and pagination over a
54-tool source, exact schema retrieval after selection, same-name destinations,
revocation/replacement, device/channel separation, model schemas, PTC Unix
socket dispatch, workflow dispatch, actual MCP stdio full envelopes, semantic
effect provenance and fixed/user catalog ownership. `tests/modules` exercises
an installed resource wheel from outside the repository, including real vault
write/read/patch quality and guarded local trash. These deterministic tests do
not qualify authenticated product UI, real model providers, container PTC,
signed installers, system-trash helpers or supported-platform updater paths.
