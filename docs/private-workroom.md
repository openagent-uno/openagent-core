# Private workspace

Available with Core 1.2.12. Hosts opt in with `EngineExtensions(personal_workroom=True)` on an agent with MemoryDB, the [private preference policy](personal-learning.md) and a trusted direct execution context. The user must be the author, initiator, authority and sole recipient. A host-supplied procedure context further partitions the storage. The host can disable everything with `personal_learning=False`.

## Learning

Typed [personal procedures](personal-procedures.md) retain their existing semantics. For new domains, multi-step instructions create a reviewable draft. A demonstration such as `Per la chiusura cassa: Conta le scatole; Controlla la tara` contributes only after a successful private run. Repeating it on another run raises the priority of the draft. The observer retains steps and hashed run references. It never mines tool results. The heuristic filters common secret patterns and temporary instructions. It cannot certify that arbitrary free text is safe to retain.

The user can explicitly teach a method with `Learn method Stock check: Count boxes; Verify totals`. Approval is a separate operation. An invocation such as `Use Stock check: 3 boxes` makes the approved steps available for analysis, with a read scope containing zero tools. Unrecognized phrases and unrelated tasks continue through normal routing. A manual example can be distilled by the host model on request. The result always needs review. No examples are used for model training.

A correction keeps the active steps in place until the user approves the draft. Undo swaps the two approved versions. Three negative results in the most recent five pause an unpinned method. A plan exhausting its reserved calls counts as a failure. A successful model review never counts as user approval. The next eligible private turn archives unused active methods after 90 days. Pins and pending edits are protected. Archive and pause are reversible. Dismissing a briefing item suppresses its current signal only.

Deleting a supporting conversation conservatively removes the linked method, including its plans and other revisions. Forgetting all procedures also clears free-form methods. Files and separately created reminders have their own erasure controls. The storage limits are 48 methods, 16 plans, 12 teams, 64 reminders and 16 managed files per partition.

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
| coordinate | goal, context and integer budget, using the original authenticated private session |
| team | key, revision and action among pause, resume, accept and forget |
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

## Automatic teams

A direct private chat can launch a team with `Avvia un team (13): Confronta le opzioni` followed by a newline and source data. The English form is `Start a team: Compare the proposals`. A missing budget defaults to 17. Without a separate source, the goal is also the input. The host can issue `coordinate` with an explicit input instead. Manual launches require a user action. The [automatic route](releases/v1.2.12.md) also recognizes direct requests with evidence. The agent cannot create a team from tool output, a delegated session or a scheduled run.

The server submits one coordinator. For an open-ended task, it asks the configured model for a dependency graph, validates at least two independent roots, backward edges, distinct instructions, size and budget, then adds a final task for the original goal. Invalid plans use two independent perspectives. Up to eight proposed tasks and the final task are allowed. The scheduler launches up to three ready tasks concurrently. Finishing a review can unlock a dependent while an unrelated task is still running.

For a simple choice among named alternatives, the host can use a fixed comparison plan. This skips the planner call. Two independent workers assess different aspects of the same decision. A conservative parser recognizes a leading integer quantity requirement followed by two to sixteen named options using the same unit. It checks explicit upper bounds, minimum quantities and simple requirements contradicted by a matching denial. The grammar covers short English and Italian sentences. Ambiguous units, duplicate names, decimals or unsupported sentence structures skip the check. For explicit name-only formats it rejects unknown labels. A recognized conflict triggers a retry or blocks the task even if the reviewer approved it. After a conflicting name-only answer, the replacement sees the original requirement and only alternatives that have not been excluded. The reviewer keeps the full source. A passing quantity alone cannot verify the other criteria. For example, try a private team with this input.

\`\`\`text
Start a team: Choose the suitable device. Return only the name.
We require 8 ports and a fan. Alpha has 9 ports without a fan. Beta has 6 ports and a fan. Gamma has 8 ports and a fan.
\`\`\`

A worker and its reviewer each run in a separate native child session under the coordinator. They receive only the relevant instruction, supplied source and required results or feedback. The coordinator can obtain scoped data for the automatic route. Generation itself uses no tools. The coordinator and the children must remain authorized. The runtime records lineage and status. Treat private results as model input. Automatic answers also appear in the private chat. Hosts must authorize `run.delegate` in addition to the normal plan grants. The reserved run prefixes `private-team-v1-` and `private-member-v1-` are internal. A member must have a matching live registration in the same executor process.

Scalar answers require agreement with an independent recalculation. Other answers require an exact PASS from a reviewer who sees the candidate. A rejection can trigger one specialist retry per task per dispatch. Only checked results flow forward. In review, only the user can accept. Two agents using the same model can share the same mistake.

The minimum budget is seven logical calls and the maximum is 49. A generated plan reserves one call and each assignment reserves two before spawning. A page that one reader settles returns the second call to the budget. A stopped or interrupted attempt still consumes its reservation. The original private session can pause a team or resume paused, blocked or interrupted work with sufficient remaining budget. The server continues when the view closes. A process loss requires explicit resume after the 150-second lease expires. A new owner and revision fence late results. Forget removes an inactive board. Purging its source session removes the linked board.

## Answer fidelity

The prompt preserves the approved text. A separate final step specifying a single number or uppercase word gets explicit output instructions. For simple missing-field decisions both labels stay visible. A compact private summary of one inline fact falls back to the supplied sentence if its date, quantity or definite subject is lost. For self-contained report requests, label and value pairs remain usable when learning is paused. These heuristics have limited language coverage and cannot verify arbitrary prose. See [team and recall qualification](qualification/private-teams.md).

## Long documents (1.2.16)

A private document question accepts sources up to the 32 KiB file limit. A
source above 4,000 characters or 80 passages is read in pages.

- Every passage appears on at least one page. Consecutive pages repeat one
  passage. A page holds up to 4,000 characters and 60 passages, and a
  question can use up to 22 pages in total.
- One reader checks each page. A valid selection stands (since 1.2.17). A
  second reader follows only when the first answers NONE or gives an unusable
  reply. If the second selects a passage, the passage stays. A page that no
  reader could answer for stays whole.
- The final answer receives the selected passages, the passages next to them
  and other passages of the long source that share a rare name, code or word
  with them or with the question, up to 16,000 characters. Short sources remain complete. Added context
  can be dropped to respect the limit. A selected passage cannot.
- The page position is internal. The board pins the version and the content
  hash of every source. Permissions and versions are checked before every call,
  and all contents are read again before the answer is accepted. A change in
  any source invalidates every page, and the old board cannot be resumed.
- The default budget grows to the calls that the pages need, up to 49. A value
  that the host sets in `automatic_team_budget` is never raised.
- When a question exceeds a limit the user receives an explicit message. There
  is no partial answer and no fallback to a shell or another tool.

A question that asks for a number still needs a table, or a short document.

## Claims and passages (1.2.16)

An open answer passes two checks before delivery.

1. **Each sentence against exact passages.** The reviewer maps every claim to
   passage numbers, or marks it as unsupported. Core then compares numbers,
   dates, names and cited files with the literal text of those passages. A
   reviewer cannot approve a detail that the text does not contain. A valid
   file name alone proves nothing. Core accepts a number that the claim derives
   from its passages: a half, a double, a percentage, or a sum, difference or
   product with both operands shown. It recomputes comparisons and "within N
   days" between two dates.
2. **The whole answer.** Every sentence can repeat a passage while the
   conclusion contradicts them. A second call answers RIGHT or WRONG. Anything
   but a clear RIGHT rejects the draft.

After a rejection the writer gets another attempt with the reasons and without
the rejected draft. When no attempt passes, the task stops without an answer.
Style is separate from truth: a missing citation or a sentence over the
requested length causes one correction, and if the rewrite fails, the supported
draft is delivered.

The board keeps the references, for example `crew.md:2`, in `support`. It never
stores rejected text. `verification` reads `documents+claims+conclusion`, or
`documents+claims` when the budget has no call left for the second check. The
same checks apply to an open question about a single document, which previously
had no review.

These checks find errors. They do not prove an answer. The second check uses the
configured model, which can repeat its own mistake. A real name in the wrong
role can pass when the sources describe both roles in similar words, and one
wrong half of a sentence can pass beside a right one. The
[qualification report](qualification/verified-work.md) gives the measured rates.
