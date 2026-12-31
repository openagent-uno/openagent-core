# Private workspace

This is a development feature. Hosts opt in with `EngineExtensions(personal_workroom=True)` on an agent with MemoryDB, the [private preference policy](personal-learning.md) and a trusted direct execution context. The user must be the author, initiator, authority and sole recipient. A host-supplied procedure context further partitions the storage. The host can disable everything with `personal_learning=False`.

## Learning

Typed [personal procedures](personal-procedures.md) retain their existing semantics. For new domains, multi-step instructions create a reviewable draft. A demonstration such as `Per la chiusura cassa: Conta le scatole; Controlla la tara` contributes only after a successful private run. Repeating it on another run raises the priority of the draft. The observer retains steps and hashed run references. It never mines tool results. The heuristic filters common secret patterns and temporary instructions. It cannot certify that arbitrary free text is safe to retain.

The user can explicitly teach a method with `Learn method Stock check: Count boxes; Verify totals`. Approval is a separate operation. An invocation such as `Use Stock check: 3 boxes` makes the approved steps available for analysis, with a read scope containing zero tools. Unrecognized phrases and unrelated tasks continue through normal routing. A manual example can be distilled by the host model on request. The result always needs review. No examples are used for model training.

A correction keeps the active steps in place until the user approves the draft. Undo swaps the two approved versions. Three negative results in the most recent five pause an unpinned method. A plan exhausting its reserved calls counts as a failure. A successful model review never counts as user approval. The next eligible private turn archives unused active methods after 90 days. Pins and pending edits are protected. Archive and pause are reversible. Dismissing a briefing item suppresses its current signal only.

Deleting a supporting conversation conservatively removes the linked method, including its plans and other revisions. Forgetting all procedures also clears free-form methods. Files and separately created reminders have their own erasure controls. The storage limits are 48 methods, 16 plans, 64 reminders and 16 managed files per partition.

## Host API

```python
from openagent_core.workroom import Workroom, briefing, commands

room = Workroom(agent, runtime, authenticated_context)
view = await briefing.snapshot(room)
view = await commands.execute(room, {
    "op": "propose", "title": "Stock check", "revision": "",
    "steps": ["Count boxes | Count bags", "Check totals"],
})
```

Mutations require the opaque current revision. Creation takes an empty revision where applicable. A stale mutation raises `Conflict`. Re-read before asking the user to decide again. A file preview returns the selected text and a bounded diff. Snapshots expose file metadata only. Treat responses, plan input, worker output and reminder labels as private. Never pass the command API to the model as a tool.

| Operation | Input beyond op |
| --- | --- |
| propose, distill | title, revision, steps or example |
| method | key, revision, action among approve, reject, undo, active, paused, archived, pinned, helpful, failed and forget |
| plan | key and revision of approved method, context and budget |
| advance, finish | plan key and revision, plus accept or forget as the finish action |
| remind, complete | label, due in UTC seconds and repeat in seconds (0, 86400 or 604800), or key, revision and remove |
| seen | tokens from the current inbox |
| save | name, UTF-8 text up to 32 KiB and revision |
| file, preview | key, revision, version and for file only an action of restore, forget or watch |

## Execution and recovery

The authenticated caller needs memory read, publication and write permission. Model calls also require an admitted private session with run execution and model-use permissions. The host must supply a stateless generation interface honoring an empty tool list. The runtime rejects provider-owned history. Each role receives a fresh inference session using the configured model. A separate context reduces cross-talk. The reviewer may use the same underlying model and can still be wrong.

Each line depends on all entries in the previous line. A vertical bar creates parallel branches. There are at most three workers per stage and 32 entries in a plan. The host advances one stage per call. Workers receive only the input, task and direct parent results. A failed stage can be retried by a different role. A new review requires exact PASS or a matching independent recalculation for scalar tasks. The user decides whether to accept the result.

Two logical model calls per attempted task are reserved before dispatch. The cap is 128 per plan. A provider failure, cancellation or crash can consume the whole reservation. This cap measures calls, not tokens or provider cost. Never replay a stale revision. An expired 105-second lease exposes an interrupted plan for explicit recovery within its remaining budget. A changed method or revoked grant blocks new work. Partial attempts have no external tool effects.

Run the workroom, personal learning, personal procedure and history reminder suites under tests/public. For the separate native host recovery mechanism use packages/capability-host/tests/test_file_history.py.

Model-assisted drafting accepts a short example with up to 12 sentence-like segments. Use direct step entry for longer procedures. The [local qualification record](qualification/private-workroom.md) describes the coverage and limitations.
