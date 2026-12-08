# Typed programs on staged operations

Unreleased source candidate after Core `1.1.4`. A typed program is JSON data
that names host-registered capabilities. `openagent_core.programs.TypedPrograms`
validates it and exposes one versioned `StagedOperation` whose pure selector
interprets the program from its checkpoints. Execution, authorization,
deadlines, checkpoints and restart recovery are the existing
[staged](staged-operations.md) and [durable](durable-operations.md) operation
contracts. This module adds no runner, scheduler, store or tool path, and it
never evaluates generated code.

```python
from openagent_core.durable_operations import DurableOperationRunner
from openagent_core.engine import AgentExecutor
from openagent_core.programs import (
    ProgramBudget, ProgramCapabilities, ProgramCapability, TypedPrograms,
)

capabilities = ProgramCapabilities((
    ProgramCapability('shelf.read', 'records', 'read_shelf', shelf_schema,
                      scopes=('records.read',)),
    ProgramCapability('shelf.take', 'records', 'take', move_schema, effect='write',
                      idempotent=True, idempotency_argument='effect',
                      bound_arguments=('ledger',), scopes=('records.take',),
                      outcomes=('busy', 'shelf_locked'), retryable_outcomes=('busy',)),
))
programs = TypedPrograms(capabilities, max_budget=ProgramBudget(decisions=2, steps=64))

executor = AgentExecutor(agent, operations=(programs.operation,),
                         resolve_operation=programs.select,
                         operation_inference=configured_inference)
runner = DurableOperationRunner(operations=(programs.operation,),
                                resolve_operation=programs.select,
                                delegation=host_delegations,
                                operation_inference=configured_inference)

envelope = programs.envelope(program, parameters={'quantity': 2},
                             scopes=verified_scopes, bindings={'ledger': ledger_id},
                             budget=ProgramBudget(decisions=0, steps=32))
await runner.submit(RunRequest(run_id, session_id, key, programs.request_input(envelope)),
                    interactive_context)
```

## Capabilities

A `ProgramCapability` binds one public name to one exact catalog source and
tool. Programs cannot name a tool directly, select another source or dispatch
by a computed name.

| Field | Meaning |
| --- | --- |
| `effect` | `read` or `write`. Only read capabilities are accepted in waits and postconditions. |
| `idempotent`, `idempotency_argument` | The tool attests that replaying the supplied key applies no second effect. Only then is its `ToolStep` marked idempotent. Any other interrupted write keeps the staged rule and is never retried. |
| `bound_arguments` | Arguments the host envelope supplies on every call. A program that sets one is rejected. |
| `scopes` | Permission scopes the capability needs. Every capability a program names must fit inside the scopes the host verified for that admission. |
| `outcomes`, `retryable_outcomes` | Typed failure codes. Only codes the tool attests as applied-nothing can be retried by a program. |
| `revision` | Contract revision, pinned by [procedures](procedures.md). |
| `settlement` | Optional provider-declared `ProgramSettlement` for a finite write that returns a verified start receipt. |
| `output_schema` | Optional JSON Schema for the normalized tool receipt. The capability description and admitted contract include it. |

Arguments are validated against `input_schema` before dispatch. Literal
arguments are checked when the envelope is built. References still allow the
validator to reject missing or unexpected keys in literal objects at admission.
An object supplied entirely by a reference and requirements that depend on a
referenced value are checked after resolution. Schema validation uses
`jsonschema` from the `engine` extra.

When a provider declares `output_schema`, use the whole receipt shape,
including any receipt fields such as `ok` and `data`. Admission checks literal
paths in call expectations, wait predicates (including retry waits), and
postcondition expectations. If a path names a missing field in a closed object
(`additionalProperties: false`), `invalid_receipt_path` identifies the field
and lists declared fields at that point. Known properties of open objects can
lead to closed objects deeper in the receipt. Unknown fields in open objects,
schema references and compositions, and predicates that read program references
remain deferred. Returned receipts keep their existing runtime interpretation.

### Finite writes

A provider can declare how to observe the conclusion of a started write.
The settlement read is registered separately and must be inside the admitted
scopes. Core pins both contracts. The program has no control over the read
target, handle mapping, terminal states or timing.

```python
from openagent_core.programs import ProgramSettlement

settlement = ProgramSettlement(
    capability='job.read',
    argument='job_id',
    receipt_path='job.id',
    state_path='data.state',
    success=('completed',),
    failure=('cancelled', 'failed'),
    timeout_seconds=60,
    interval_seconds=2,
)
```

Pass the descriptor as `settlement` on the write capability. When the call
returns `ok: true` and `status: started`, Core resolves the handle from that
receipt and durably waits for a terminal state. Dependent calls and the final
postcondition run after successful settlement. An explicit terminal failure
selects `on.settlement_failed` if declared, or stops the program. Unknown or
failed status reads leave the wait pending within its existing deadline.
Recovery preserves the completed start checkpoint and its original receipt.

An optional `apply_when=(receipt_path, expected_text)` can distinguish
finite work from an explicitly reported persistent mode. A missing selector
or handle blocks the call. Capabilities without a settlement declaration
keep their existing call and explicit wait behavior. Procedures that use a
settled write pin the revision of its status read as well.

## Program data

```json
{
  "objective": "Move the requested units to the out shelf",
  "on_undeclared": "stop",
  "steps": [
    {"id": "take", "do": "call", "capability": "shelf.take",
     "args": {"shelf": "a", "quantity": {"$input": "quantity"}},
     "on": {"shelf_locked": [
       {"id": "take_b", "do": "call", "capability": "shelf.take",
        "args": {"shelf": "b", "quantity": {"$input": "quantity"}}}]},
     "retry": {"on": ["busy"], "attempts": 3,
               "wait": {"capability": "job.read",
                        "until": {"path": "state", "op": "eq", "value": "idle"}}}},
    {"id": "put", "do": "call", "capability": "shelf.put",
     "args": {"shelf": "out", "quantity": {"$input": "quantity"}}}
  ],
  "postcondition": {"capability": "shelf.read", "args": {"shelf": "out"},
                    "expect": {"path": "count", "op": "ge", "value": {"$input": "quantity"}}}
}
```

| Node | Compiles to | Behavior |
| --- | --- | --- |
| `call` | `ToolStep` | Invokes a capability. `expect` checks its receipt. `on` maps typed failure codes to declared alternatives. `retry` allows two to four attempts for attested applied-nothing codes, with an optional read wait between them. |
| `wait` | `WaitStep` | Polls one read capability until a typed predicate holds. A timeout ends the segment; the durable runner continues it within its own bounds. |
| `branch` | none | Chooses `then` or `else` from a predicate over earlier receipts. |
| `repeat` | none | Runs a body up to 64 times, optionally until a predicate holds. The cursor is the set of checkpointed keys, so a restart continues at the same iteration. |
| `foreach` | none | Runs a body for each item in an ordered array referenced from a prior receipt or input, within an explicit item limit. |
| `decide` | `CompletionStep` | A declared model checkpoint, counted against the decision budget. |
| `finish` | `CompleteOperation` | Ends early as `done` (the postcondition is then read), `partial`, `blocked` or `stopped`. |

References are exact objects: `{"$input": "name.path"}` reads an envelope
parameter and `{"$ref": "node.path"}` reads an earlier receipt. Predicates are
data: `path` or `ref`, an operator (`eq`, `ne`, `gt`, `ge`, `lt`, `le`, `in`,
`contains`, `exists`, `absent`, `truthy`, `falsy`) and a value, combined with
`all`, `any` and `not`. A `path` reads the subject receipt of a call expectation,
wait, or postcondition. `branch.when` and `repeat.until` read earlier receipts
with `ref`, for example `{"ref":"check.count","op":"ge","value":1}`. Admission
rejects a nonempty `path` in those controls with `invalid_guard_path`. A
control with unresolved evidence stops with `guard_unresolved`. An unresolved
argument produces `unresolved_reference` before dispatch.

A receipt is the tool's structured result. `"ok": false` is a failure whose
`code` selects a declared alternative. A program holds at most 128 nodes,
64 KiB, two nested repetitions and identifiers of up to 20 characters. Step
keys stay inside the staged-operation key contract.

For a data-dependent loop, set `items` to one exact `$ref` or `$input` and
`max_items` to an integer from 1 to 64. This example reads the array at
`inventory.items` and inspects each item by ID.

```json
{"id":"each","do":"foreach","items":{"$ref":"inventory.items"},"max_items":32,
 "body":[{"id":"inspect","do":"call","capability":"item.read",
          "args":{"id":{"$ref":"each.item.id"}}}]}
```

The body can also read `each.index`, the one-based ordinal. After the
loop, `each.iterations` records the count and the item and index are out of
scope. Missing evidence, a nonarray, or a list over `max_items` blocks before
the first iteration. An empty array performs zero iterations. Iteration keys
include the ordinal, and the admitted input or checkpointed receipt supplies
the same item after restart. Tool calls obey the same grants, receipts and
total stage budget as other nodes. `repeat` and `foreach` share the nesting
bound.

## Outcome

The final answer is a JSON report with `status`, `code`, `step`, `reason`,
`steps`, `decisions`, `failures` and the last receipt.

| Status | Meaning |
| --- | --- |
| `achieved` | The postcondition was read back and holds. An acknowledgement alone never yields this status. |
| `completed` | A program without writes or postcondition ended. |
| `unverified` | Writes were applied and no postcondition was declared. |
| `partial` | The postcondition does not hold, or the program declared a partial exit. |
| `blocked` | A typed impediment had no declared alternative, or a budget ended. |
| `stopped` | A decision ended the program without an impediment. |

## Decisions and budget

`ProgramBudget(decisions, steps)` is part of the admitted envelope and is
bound by the input digest captured with the durable grant. The interpreter
selects a `CompletionStep` only for a `decide` node, or for an undeclared
failure when the program sets `on_undeclared` to `decide`. It never selects
one when the admitted decisions are used. With `decisions=0` the program
follows its declared alternatives and reports every other impediment.

Decisions used are counted from checkpoints, so the count survives restart and
continuation without another model call. The same impediment (node and code)
reuses its recorded decision in later iterations. A decision returns
`continue`, `stop` or `replan` with up to 16 revision steps. Revision steps are
validated with the same registry and the admitted scopes, cannot name a
host-bound argument and cannot contain another decision. An invalid revision
ends the program as `blocked` with `invalid_revision`.

The decision prompt is built only from the objective, parameters, the
impediment, recent step outcomes and the descriptions of capabilities inside
the admitted scopes. Host bindings and idempotency keys are not included.

## Envelope, selection and idempotency

`programs.envelope(...)` returns the canonical operation input. Validating a
canonical envelope returns it unchanged, so the selector reconstructs the same
input and digest on every continuation. `programs.request_input(envelope)` is
the run input. Only trusted host code creates it. `programs.select` returns
`None` for any other input, and an optional pure `admit(request, context,
envelope)` predicate lets the host reject an envelope for that authority.

Each write receives `program-<digest>` of the origin run and the step key
through its `idempotency_argument`. A host can set `effect_scope` to a stable
domain identity instead of the origin run. A program admitted again for the
same durable objective then reuses the keys of effects it already applied,
and the domain tool returns their recorded receipts.

## Reading progress

`programs.status(inputs, events)` folds checkpoint events into the state
(`observing`, `acting`, `waiting`, `deciding` or `finished`), the current step,
decisions used and typed failures. It dispatches nothing and writes nothing.
Read events through `DurableOperationRunner.events`, which authorizes replay
only. A status read does not touch the grant, the continuation budget or the
program.

`programs.trace(inputs, results)` returns the capability calls of a recorded
run, and `programs.simulate(envelope, oracle)` interprets a program against
recorded receipts with no I/O and no model. [Procedures](procedures.md) use
both to admit and version reusable bodies.

## Source tests

`tests/public/test_typed_programs.py` covers validation, declared and
undeclared failures, postcondition-based achievement, repetition cursors,
attested retries, bounded and deduplicated decisions, scope-preserving
revisions, canonical envelopes, stable effect keys, zero inference on a durable
run, and restart recovery without a second effect. Installed-cohort
qualification and consumer acceptance are separate gates.
