# Versioned procedures

Unreleased source candidate after Core `1.1.4`. A procedure is a
[typed program](typed-programs.md) body stored with the contract it was
verified against. `openagent_core.procedures.ProcedureLibrary` admits, versions,
promotes and retires procedures from recorded evidence. It is separate from
[Markdown skills](skills.md), which hold instructions for the model.

```python
from openagent_core.procedures import (
    ProcedureContract, ProcedureLibrary, recording_from_run,
)

library = ProcedureLibrary(shared_path, programs, origin='agent-a',
                           verify_evidence=host_proves_run)
contract = ProcedureContract(
    family='shelf.move', parameters=parameter_schema, scopes=verified_scopes,
    capabilities={'shelf.read': '1', 'shelf.take': '1', 'shelf.put': '1'},
    postcondition=postcondition, invariants=('other-shelves-untouched',),
    failures=('shelf_locked',),
)
evidence = recording_from_run(programs, inputs, results, identifier=run_id, origin='agent-a')
revision = library.record(contract, body, evidence)
```

## Contract and digest

`ProcedureContract` holds the goal family, the parameter schema, permission
scopes, the pinned revision of every capability the body uses, the
postcondition, declared invariants, the failure taxonomy and the observations
to refresh before reuse. Its digest is the SHA-256 of that canonical data. A
contract without a postcondition is refused: a procedure must be verifiable by
reading the result.

## The versioning rule

The rule is mechanical and depends only on the contract digest and the body.

| Contract | Body | Result |
| --- | --- | --- |
| Same digest | Same | The existing revision gains the evidence. No new version. |
| Same digest | Different | The next version, admitted only when every verified recording of the previous version still replays as `achieved`. Otherwise `regression`. |
| Different digest | Any | A variant with `variant_of` pointing to its parent. The parent stays intact. |

Evidence is a recording of one run: parameters, capability calls with their
program-visible arguments and receipts, and the final status. Host bindings and
idempotency keys are not recorded. `record` accepts evidence only when the run
ended `achieved` and replays as `achieved` against the body. Replay uses
`TypedPrograms.simulate`, the same interpreter that executes programs, with no
I/O and no model. `record_failure` keeps a failed trial beside the evidence,
never among it.

## Provenance and ownership

Replay shows what a body would do against a recording. It does not show that
the recording happened. Two host callables decide trust, and both fail closed:
absent, raising or returning anything but `True` rejects, and nothing is stored.

- `verify_evidence(claim)` is asked before a recording is stored. The claim
  binds the intent, the library origin, the revision (`family`,
  `contract_digest`, `body_digest`) and the run (`run_id`, `run_digest`). The
  host looks the run up in its own authorized store, rebuilds the recording
  with `recording_from_run` from the durable inputs and checkpoints, and
  returns `True` only when `recording_digest` of that equals `run_digest`.
- `authorize_foreign(claim)` is asked before one origin changes a revision that
  another origin recorded: adding evidence, recording a failure, promoting or
  retiring. Without it, only the recording origin changes its revisions.

Reading promoted revisions stays shared. A private candidate of another origin
is neither extended nor used as a parent.

## Promotion, retirement and reuse

A new revision is a `candidate`, offered only to the origin that recorded it.
`promote` makes it available to every origin when:

- its recorded evidence still replays as `achieved`;
- its pinned capability revisions match the current registry;
- its contract needs no scope outside its parent's scopes;
- every protection case holds. A case is a recording with `expect`, the status
  the body must reach, and `forbidden`, capabilities it must not call.

A revision that widens scopes or fails a protection case stays a candidate.
`retire` withdraws a revision from reuse. Its evidence and history remain.

`find(family, scopes=...)` returns revisions for the explicit goal family of
the current request, promoted first. It never matches by similarity. A
revision is withheld when a pinned capability revision changed or its scopes
exceed the granted ones. `instantiate(revision, parameters)` validates the
parameters and returns the program. The host admits it through
`TypedPrograms.envelope` with the scopes and bindings of the current
authorization, so reuse runs under fresh permissions and reads the world again.

## Storage

The library is one JSON file replaced atomically, with an exclusive lock file
for writers. Several runtimes can share it as a common catalog. It holds at
most 512 revisions, eight recordings per revision and 256 KiB per recording.
Situated facts, conversations and preferences belong to the host's own memory.

## Source tests

`tests/public/test_procedures.py` covers admission on verified evidence,
evidence-only reuse, regression refusal, variants, scope widening, protection
cases, sharing after promotion, pinned capability revisions, retirement and
failed trials.
