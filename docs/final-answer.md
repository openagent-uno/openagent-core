# Final answers and the complete stream

The additive `final_answer` envelope distinguishes a completed answer from the
complete transcript. It does not change existing `text`, delta, tool, reasoning,
session or attachment history. A quiet channel can acknowledge an incoming
message and deliver this answer once; the app can continue showing all work.

The engine's successful `run.stream` `done` frame contains either:

```json
{
  "kind": "done",
  "text": "I will check. The result is 41.",
  "final_answer": {
    "text": "The result is 41.",
    "parts": [{"kind": "text", "text": "The result is 41."}],
    "attachments": []
  }
}
```

or `final_answer: null` when no authoritative answer boundary is available.
Older frames may omit the field. Neither case authorizes a consumer to extract
the last line, classify paragraphs, strip progress by regex, or substitute the
aggregate `text` as an attested final answer.

With `AgentExecutor(require_final_answer=True)`, a verified attachment selected
in the attested final answer satisfies the completion check. A file-only reply
keeps its empty text and the authorized attachment part. Empty replies and
unselected tool previews alone still fail the check.

## When a tool loop ends without an answer

Progress before the last tool call stays in the transcript. A stream that
stops there still needs a conclusion. The asynchronous native runner requests
one tool-free answer using the current turn's messages and results before
saving the run. This works with local and external history. The reminder is
temporary. It creates no additional user message, and the original tool calls
and results keep their run ID. The model should distinguish completed work
from anything still pending.

A provider that supplies a terminal answer without text deltas can deliver
that answer directly. Legacy providers can still stream text after the last
tool without attesting it. Unselected tool previews alone do not suffice.
If a streaming adapter needs to recover from session history, Core disables
tools and asks for the conclusion only. It fails closed when external history
cannot supply the current results. Cancellation takes priority throughout.

An empty, failed or tool-requesting synthesis ends the run with
`incomplete_after_tools`. Check the recorded results before continuing.
Automatic retries could repeat a completed action. The strict executor also
rejects an explicitly empty answer even when the transcript contains progress.

The regression cases in `tests/public/test_long_tool_runs.py` exercise the
native runner, executor and durable run API with local and external history.
They script only the provider responses, count tool calls, reopen SQLite
and check that a failed synthesis publishes no successful completion.
`test_native_empty_answer.py`, `test_final_answer.py` and
`test_engine_executor.py` cover retries, cancellation, legacy streams,
selected files, previews and missing deltas.

## When a model reaches its output limit

Core uses a model's discovered `output_token_limit` or a known family limit
on a supported transport. Without either, it keeps the provider default.
A configured model limit takes priority and disables automatic extension.
The context window also contains the prompt and tool results. It cannot
serve as a model's output capacity.

On an explicit token stop, the native runner can request the missing text
with tools disabled, up to three requests including the original. It starts
at most at 8,192, 16,384 or 32,768 tokens for capacities up to 32,768, up to
65,536 or larger, respectively. Each recovery can double that allowance up
to the known model ceiling. Available context and active token and cost
budgets can reduce it further. Core skips additional requests if a finite
budget cannot be enforced on the transport. Every request contributes usage.

The original text stays visible while the continuation is buffered. Core
joins the suffix to the prefix, discards exact restarts and removes
substantial exact overlaps. Rephrased text may still overlap. Only the
combined answer enters history. The extra instruction stays private.
A normal stop, a refusal, a context error or a network interruption is
insufficient evidence of a token cut. Core never stitches partial JSON,
media or tool arguments. See [failure handling](provider-failure-messages.md).

## Reading the final answer directly

`GET /api/v1/runs/{id}/final-answer` requires the same read and replay grants
as the event history. The response contains the requested `run_id`, the
producing `segment_run_id`, and the stored `final_answer` envelope. The field
is null until that run succeeds and whenever its latest done frame lacks an
attestation. Plain-text executors can continue returning their ordinary output
through the run status endpoint. A durable origin uses its current segment;
attachment references resolve against that segment under the host's existing
artifact authorization. These identifiers confer no additional grants.

The Python and TypeScript clients expose `final_answer` and `finalAnswer`.
For full transcripts, `events_page` and `eventsPage` return `events`, `cursor`
and `has_more`. The HTTP events route accepts the exclusive `after` cursor
and an optional `limit` from 1 to 1000 (default 1000). An empty page returns
the caller's cursor. Continue with the returned cursor while `has_more` is
true. The original SDK `events` methods still return one page's events.

SQLite uses indexed cursor ranges with one lookahead row. A custom runtime
store may implement `event_window(run_id, after, limit)` and
`durable_operation_event_window(origin_run_id, after, limit)` to bound its
reads. These store limits already include the lookahead. Its optional
`final_answer_for_run(run_id)` returns the latest done frame's attested
envelope or null. Existing adapters retain their historical replay behavior.

The boundary comes from the completed run's terminal structured assistant
message, with no outstanding tool calls and `from_history` false. Agent and Team
completion events carry it separately from their accumulated `content`. Missing
messages, a terminal tool/user message, history-only data or unsupported output
content produce no attestation. Typed text/output-text blocks are supported.
An empty attested message is distinct from an unknown answer.

In a tool loop, the complete transcript retains each assistant message. When
consecutive messages have no whitespace at their boundary, Core inserts a
paragraph break in the combined text. Token chunks within an individual
message and the stored provider messages retain their original text.

The completed response identifies the model that authored the answer. A
coordinating team reports its leader when the leader synthesizes a final
answer. A directly relayed member answer retains the specialist's model.
Account or model recovery resolves the author's actual route.

Native and routed providers forward this boundary through a per-call callback.
There is no provider-global “last answer”. Parent session and run identities
exclude delegated children and unrelated completions. Autoloop iterations clear
the previous boundary. A generate fallback uses its own structured completion;
custom providers can opt into `ModelResponse.final_answer` and the optional
`stream(on_final_answer=...)` callback. Providers that do not opt in remain
compatible and explicitly unattested. Cancellation and failed terminal events
do not publish an attested answer. If the pre-send integrity guard rewrites the
aggregate draft, the old final attestation is invalidated rather than reused.

`Agent.run_stream` carries the raw textual boundary. `AgentExecutor` and
`StreamSession` resolve output using their normal authorization, persistence and
attachment paths before constructing the public envelope. Its `parts` contain
the final text followed only by media explicitly selected by a supported
`[FILE:...]`, `[IMAGE:...]`, `[VOICE:...]` or `[VIDEO:...]` marker in that attested
message. Exact internal marker-to-reference bindings come from the normal
authorized resolution of the complete output; names, hashes and filesystem
path similarity are never used to infer that a file should be sent. A
text-only final therefore has no media, even when earlier narration or a tool
preview referenced an admitted input image. Explicit final forwarding of an
admitted file and generated output remain supported through the same normal
permissions. An unbound or unavailable final marker produces an explicit
unavailable notice, without reading an arbitrary path. If access to an
intermediate preview is denied, the transcript shows a delivery warning only
when the final answer selected that exact marker. Legacy streams without a
separate final answer keep the original warning. Final media retain
their authored order and canonical duplicate refs are sent once. The original
mixed-content transcript keeps its full ordering.
Attachment references are path-free; markers do not grant filesystem access.
Media-only output uses an attested marker-only message; its rendered text is
empty and its selected media remain explicit.

`OutTextFinal`, `BatchedReply`, `StreamCollector.to_legacy_reply()` and the
authorized Sessions live snapshot preserve the field. Snapshot reads resolve
only the references already selected in that final envelope again, so deleted
or no-longer-linked artifacts cannot survive solely inside it. Snapshot
rehydration never repopulates a final answer from full-transcript media.
Product-owned wire encoders must
forward the additive field; this library does not import a product transport.

An internal background completion is not a new human message or proof that
earlier assistant output was delivered. Terminal results already read through
an authorized tool are acknowledged at the catalog's post-publication boundary,
so a later notification does not spuriously reopen the model loop. Unobserved
completions still continue normally. Their internal reminder requires a
self-contained answer to the original task, in the original user's language,
without claiming previous narration was posted unless delivery was actually
confirmed. The final boundary remains the model's actual terminal message;
Core never selects an earlier paragraph by language or prose heuristics.

## Credits from a tool result

A host-managed executor can define the synchronous
`verified_result_attributions(name, arguments, result, context)` hook.
Return a tuple of `openagent_core.ResultAttribution` values or mappings for a
successful result that must carry credit, or `()` when no credit applies.
Each entry provides a plain-text `label` and a public HTTPS `url`. It may also
provide a `detail` describing the projection and a public HTTPS `logo_url`
identifying a stable source logo. A mapping accepts only these keys, so an
independent adapter can implement the hook without importing Core. Core checks
URL syntax and rejects embedded credentials. The trusted adapter ensures the
URLs are public and consistent with the source contract, and supplies credit
without account links, credentials or recipient identifiers. Tool payload
fields and remote metadata alone do not declare credit.

Details may contain literal square brackets, such as a year or an edition
in a credit notice. The structured input retains the original plain text.
In terminal text and replay, Core represents punctuation in these details
as Markdown character references so the brackets display as text, including
when surrounding prose defines a reference link. Plain-text presenters that
work with the structured credit may use its original detail directly. The
separate HTTPS URL supplies the credit's destination.

Core reads this hook after the managed invocation has passed publication
authorization and the result has been stored. Both attribution hooks receive
the executor's original result object, including when an attachment offer is
projected to a session delivery marker. The model, tool observers and durable
history receive the projected result, with offered binary bytes removed.
Credits apply to the current execution and audience. User-installed
registrations, reported tool errors, and other run contexts cannot contribute
through this hook. Core deduplicates
displayed credits and bounds them to eight per invocation and 32 per run,
with at most 64 credited invocations in one run. It rechecks each credited
invocation separately, including those that display identical credit. It
rejects out-of-contract credits before returning the result to the model.

When discovery alone cannot detect a replacement of the binding, the same
managed executor can also implement
`async reauthorize_result_attributions(name, arguments, result, context)`.
The hook runs with the original result and context at the point Core admits
the credit and again before completing the run. The executor rechecks the
host-owned binding of that specific invocation and raises `PermissionError`
if the result is no longer authorized. Keep transport receipts and binding
references private to the executor. The hook adds to the usual publication
and catalog checks.
Embeddings can check `CapabilityCatalog.supports_result_attribution_reauthorization`
before enabling an adapter that requires this hook.

On the `AgentExecutor` path, Core revalidates the credited bindings before
completing the run. It appends their plain-text credit to the canonical done
frame and its attested final answer when present. The terminal output and
durable replay carry the credit even if the model's prose omitted it. The
journal stores the separately authorized credit for successful runs.
History reconstructed from deltas places it once after the tools and
assistant text while preserving the original message order. A missing model boundary stays null;
an errored or cancelled run has no attested final answer. Successful runs
without credits retain the existing wire format and text. Custom executors
and direct, non-admitted streams retain their own presentation paths.

By default, the authorized done event and any attested `final_answer` carry
a `result_attributions` array only if at least one verified credit has a logo.
With `RuntimeSettings("agent", structured_result_attributions=True)`, they
also carry this array when all verified credits lack a logo. Both modes keep
the same plain credit in `text` and `parts`. When there are no credits,
the field remains absent. The flag accepts only a boolean.

The array preserves verified order. It contains each credit's `label` and
`url`, plus `detail` and `logo_url` when supplied. A presenter can display
the label as a source link beside the result, independently of the answer's
Markdown. Keep the detail visible where present. The host owns link handling.
Treat model-authored claims, prose and tool payloads as unverified.

An authorized reader of a stored terminal frame or final answer receives
the validated metadata as published, even after a restart. Changing the
setting leaves existing records untouched. Replay never infers source
metadata from fallback text. For typed credits with or without a logo, replay checks
the verified suffix against the published text and the last part when present.
When both a terminal frame and a selected answer carry credits, their arrays
must agree. Invalid or conflicting metadata is omitted without changing the
answer text. For a delta-only run the array travels on
`run.result_attribution`. This event preserves the separate credit without
creating an attested answer.

```json
{
  "result_attributions": [
    {
      "label": "Fixture Data Office",
      "url": "https://example.org/dataset",
      "detail": "Units normalized."
    }
  ]
}
```

Core carries the logo URL as metadata. It does not resolve or fetch the asset,
add an attachment, or authorize loading remote content. A consumer can render
a recognized asset under its own presentation and network policy.

Deterministic regressions in `tests/public/test_final_answer.py` and
`tests/public/test_final_answer_media_scope.py` cover the real
NativeProvider/runtime tool loop with scripted provider IO, separate parent and
child completions, concurrent calls, fallback, cancellation, guard revision,
Engine and StreamSession delivery, collector failure, and durable SQLite
snapshot/media revocation. These checks do not qualify a real provider or a live
Slack/Discord installation. No package release or host upgrade is implied by
the source change.
`tests/public/test_background_job_observation.py` additionally exercises real
Agent/Executor one- and two-iteration paths, completion/join ordering, scoped
acknowledgement, unrelated jobs and publication revocation.


Core29 public package qualification is recorded in
[the public qualification summary](evidence/core-b29-public-summary-2026-10-23.json):
all 26 anonymous release assets passed full-byte SHA256 verification; a fresh
normal public-wheel installation passed pip check, installed version/prefix and
RECORD checks plus 174 tests and 30 subtests, zero skips. This qualifies the
component boundary, separately from native host adoption or live channel
acceptance.

## Prepared files omitted by the final answer

A successful authenticated `attachments.send_file_to_user` call records its
normally published, session-linked marker in a bounded execution-local scope.
If an attested terminal answer omits a marker requested by that tool, Agent
asks the same model for a corrected complete final answer, without re-running
the tools or regenerating the file. At most two repairs are allowed, and the
configured autoloop cap still applies. Persistent omission fails the turn;
cancellation does not deliver a file. Unsupported unattested stream providers
retain their existing contract.

The model still authors the exact final markers. Core neither appends a marker
to an attestation nor selects files from names, prose, images, read-tool
previews, old turns or child sessions. The scope is bound to the runtime,
authenticated execution and run identity; nested/concurrent runs and late tasks
cannot add deliveries to another scope. A final marker still crosses the same
publication, artifact/session and recipient authorization checks. Preparing a
file is not a receipt that a messaging platform has accepted its upload.

`tests/public/test_attachment_completion.py` covers the actual Agent streaming
and generate loops with the built-in tool, normal SQLite artifact publication,
model-authored correction, persistent omission, configured limits,
cancellation and scope isolation. Product/channel delivery remains a separate
live acceptance gate.

## Interactive answer parts

The [response UI contract](response-ui.md) defines eight portable
block types. Each `ui_block` is versioned and includes a readable fallback in
the answer's text. A saved `ui_view` still references a separately authorized
revision. Content in a block never selects a file, even when a title contains
a file marker. For streams the parser holds partial fences until it can validate
the terminal response. Text and speech consumers receive no raw program.
For a rich reader preserve `parts` in order and avoid appending the same flat
attachment list again.

SQLite stores the fallback as a v1 text part and binds its typed data to the
same message in `session_response_blocks`. The migration preserves prior ledger
checksums. Deleting a message cascades to its block data. Missing parts may
only be recovered from the admitted, visible successful run and its attested
answer. A management reader uses its own current output preferences. Reading
a result never refreshes prices or invokes its actions automatically.

[Source qualification for structured credits](qualification/structured-result-attributions-2026-12-27.json)
covers the opt-in and default paths, publication failures, mixed lists, recipient
isolation and selected-answer replay. The storage adapters validate the terminal
envelope before selecting the answer. A malformed credit cannot promote itself
through a separate read of the final answer.

## Labeled passwords in assistant prose

A final reply may omit text that appeared earlier as a progress update.
Treat both as public surfaces. The presentation filter masks a password
explicitly marked as an inline literal after its label. This is a narrow
safeguard for accidental disclosure. It cannot identify arbitrary secrets,
prevent a model from seeing its inputs or revoke a disclosed credential.
Keep sensitive values out of model context and use a credential manager.

Do not rewrite historical records during an upgrade. Use the same filter
when presenting existing assistant messages. Preserve role and part boundaries
and leave tool arguments and user-authored text unchanged.
