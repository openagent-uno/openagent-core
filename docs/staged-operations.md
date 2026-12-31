# Staged operations in authenticated runs

Starting with Core `1.1.0b58`, an embedding host can register versioned
operation definitions on `AgentExecutor`.
The host selects one from a verified `RunRequest` and its `ExecutionContext`.
Ordinary requests still use the agent's chat path. Selection runs inside the
normal request scope and cannot change the admitted run's authority or session.

```python
from openagent_core.engine import AgentExecutor
from openagent_core.inference import StatelessInference
from openagent_core.operations import (
    CompleteOperation, OperationInvocation, StagedOperation, ToolStep,
)

def next_step(state):
    if 'submit' in state.results:
        return CompleteOperation('The request has been accepted.')
    return ToolStep('submit', 'records', 'records_submit', {
        'session': state.session_id,
        'key': state.idempotency_key('submit'),
        'payload': state.inputs['payload'],
    }, idempotent=True)

def select(request, context):
    # A trusted host parses its admitted request and validates the input.
    selected = resolve_verified_request(request, context)
    return OperationInvocation('submit-record', selected) if selected is not None else None

executor = AgentExecutor(
    agent,
    operations=(StagedOperation('submit-record', 1, next_step),),
    resolve_operation=select,
    operation_inference=StatelessInference(configured_model),
)
```

`next_step` is a synchronous data-mapping function. It receives a detached
snapshot of the original inputs, completed results and the run that produced
each result (`result_run_ids`). It returns the next declared stage, without
calling tools, starting tasks or mutating storage. Increase the definition
version when a stage's behavior changes.

- `ToolStep` invokes an exact authorized catalog destination. It checkpoints
  the JSON result envelope and stops when the tool returns an MCP error.
- `WaitStep` polls one exact read-only tool with fixed arguments and a pure
  terminal predicate. Waits of up to one hour allow up to 128 reads. A host
  can wait on an already submitted job for up to three hours by setting
  `timeout_seconds` and spacing reads at least 15 seconds apart. Extended
  waits allow up to 720 reads. The run deadline and cancellation still apply.
  This extended bound requires a Core release that includes this change.
- `CompletionStep` invokes the configured `StatelessInference` provider.
  It supplies the stage prompt and JSON Schema with no chat transcript or
  tools. The engine parses and validates the output before checkpointing it.
  An optional `video_tool` must return one authorized embedded MP4. The bound
  FFmpeg extractor supplies chronological images and timestamps. A missing or
  unreviewable video fails the stage before inference. The video is retained
  through the canonical tool receipt. The stage stores only the validated JSON.
  Starting with Core `1.1.0b59`, bind `media.operation_video_frame_extractor`
  to configure resolution and sample positions independently for these steps.
  If that binding is absent, the operation uses `media.tool_video_frame_extractor`.
  Starting with Core `1.1.0b61`, `image_tool` accepts one exact authorized
  catalog tool that returns between one and 24 inline MCP image blocks, with
  optional text in the same order.
  Evidence must be JPEG, PNG or WebP, with at most 8 MiB of decoded image data
  in total. A missing image, invalid inline data or linked resource fails the
  stage before inference. The canonical tool receipt retains the evidence and
  the stage checkpoints the validated JSON. Choose at most one evidence tool
  per completion step.
  The default is one inference attempt. Starting with Core `1.1.0b63`, set
  `max_attempts` to two or three to retry output that fails JSON or schema
  validation. Attempts share the
  step deadline and use the same authorized evidence fetched once. The
  provider receives a formatting reminder on retry, without earlier model
  output. Provider failures and cancellation follow the enclosing run policy.
  Starting with Core `1.1.0b65`, `InferenceRequest.response_schema` carries the
  same schema separately from the prompt. For a verified OpenAI-compatible
  endpoint that accepts native JSON Schema, an embedding host can configure
  `NativeProvider(..., stateless_json_schema=True)` on its operation provider.
  This forwards object schemas in `response_format`. The setting defaults to
  false. The runtime continues to validate all completions locally and keeps
  the same checkpoint and retry contracts.
- `CompleteOperation` returns ordinary final answer text. The plan must only
  select publish stages after its relevant business checks, and the domain
  publish tool should revalidate them at the mutation boundary.

Canonical tool receipts retain the normal catalog source, invocation and result
authorization. A bounded stage intent is persisted before execution and the
result is checkpointed after it returns. The SQLite runtime store implements
the optional `StagedOperationStore` port on its existing event table. Existing
gateway clients submit, wait, read and cancel the ordinary run unchanged.

An interrupted, timed-out or failed operation can continue via a new run
selected with `OperationInvocation(name, resume_run_id=previous_run_id)`.
The engine verifies the same execution authority, session, definition version
and original accepted input. The selector is called on the original accepted
request to reconstruct inputs. Each prior run can be continued once, and a
continuation uses current permissions. A completed stage is not replayed.
If a tool stage has an intent without a completed result, it can be attempted
again only when the host declared the exact stage idempotent. Supply the
stable `state.idempotency_key(step)` to a domain tool that supports it. Mark
read-only evidence tools idempotent to replay an interrupted visual stage. Manual
cancellation is terminal. Restart preserves the checkpoints and leaves the
old run interrupted until a new authorized request continues it.

This interface caps operation results at 256 KiB per stage and 4 MiB in total,
with at most 256 completed stages and eight continuation links. Tool and
completion deadlines range from 0.1 to 3,600 seconds. Receipt waits can extend
to 10,800 seconds as described above, under the enclosing run deadline.
Stateless planning receives its explicit prompt and any declared visual evidence.

## Continuing unattended work

The host must admit a run with a deadline that covers its complete operation
and select an extended wait when a submitted job can exceed an hour. Existing
checkpoints keep their original stage digest. Adopting the new Core does not
change the accepted timeout of a stage already in progress.

The receipt wait runs inside the admitted task. A timeout ends that run, and
runtime shutdown leaves it interrupted. Recovery preserves checkpoints but
requires a new authorized continuation. This contract does not schedule that
continuation automatically or restore expired execution authority. A host that
needs unattended continuation after restart can opt into the
[durable operation runner](durable-operations.md), which captures and revalidates
an explicit delegation before continuing execution.

## Transient failures of a read-only wait (1.1.2)

A registered `WaitStep` asserts that its exact tool and fixed arguments are a
repeatable read. Core retries `TransientToolTransportError` inside the existing
wait loop, poll bound and `asyncio.timeout`; a network retry does not reset that
timeout. Segment continuation retains its existing independent policy and total
operation lifetime. No new cross-segment wait deadline is introduced.

`ScopedHttpMcpSource` emits that sanitized type only for known transient network
exceptions or HTTP 408, 429, 502, 503 and 504. Exception groups qualify only when
every leaf is a known transient transport error. Authorization, cancellation,
permanent HTTP/protocol errors and mixed groups are not retried. Every poll
performs normal current authorization, grant resolution and exact binding checks.
A tool with declared trusted effects cannot be invoked as a wait probe.

An empty effects list alone grants no retry permission: only the trusted wait
execution scope can record a transient tool failure as `effects: none` and
`retry_allowed: true`. Outside that scope, including an ordinary write, a lost
transport response retains `effects: unknown` and `retry_allowed: false`.
The runtime never automatically retries an uncertain write.

## External events and parallel stages (1.2.16)

A definition can declare up to 16 named events, each with a JSON Schema for
its value. `SignalStep` waits for one of them.

```python
from openagent_core.operations import (
    CompleteOperation, ParallelSteps, SignalStep, StagedOperation, ToolStep,
)

def next_step(state):
    if 'approval' not in state.results:
        return SignalStep('approval', timeout_seconds=86400)
    if state.results['approval']['status'] != 'delivered':
        return CompleteOperation('No decision arrived in time.')
    children = tuple(
        ToolStep(f'send-{name}', 'mail', 'send', {
            'to': name, 'key': state.idempotency_key(f'send-{name}'),
        }, idempotent=True)
        for name in state.inputs['recipients']
    )
    if any(child.key not in state.results for child in children):
        return ParallelSteps(children, max_parallel=4)
    return CompleteOperation('All messages were accepted.')

operation = StagedOperation('notify', 1, next_step, signals={
    'approval': {'type': 'object', 'required': ['approved'],
                 'properties': {'approved': {'type': 'boolean'}}},
})
```

- The checkpoint of a `SignalStep` is `{"status": "delivered", "value": ...}`
  or `{"status": "expired"}`. The deadline is at most 48 hours and is fixed
  when the wait first starts. A restart or a later segment never extends it.
- An event can arrive before the operation reaches its wait. It counts once.
- `ParallelSteps` runs 1 to 16 ordinary stages, up to 8 at a time. Each child
  has its own key, checkpoint, idempotency key and approval. If one child
  fails or the segment stops, completed children keep their results. Only a
  child without a result can run again, under the same rules as any stage: a
  tool with an unknown outcome repeats only if the host declared it idempotent.
- A group can mix tools, waits, completions and events. Children that can
  progress finish before the operation parks for the missing events.
- Groups cannot be nested. A group cannot be the first stage of a
  [requirements continuation](durable-operations.md), which binds one exact stage.

Waiting for an event requires the
[durable runner](durable-operations.md#waiting-for-an-external-event-1216), which
releases the process while it waits. An ordinary run stops with an
error at a `SignalStep` or a group that contains one, before any part of that
stage runs. `ParallelSteps` works in both.
