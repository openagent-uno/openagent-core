# Memory review after the answer

A turn that a stream session owns answers first. What the conversation taught
is saved afterwards, by a memory review that runs once the conversation
pauses. The user does not wait for the saving.

Every other run keeps the memory checkpoint inside the turn: a delegated
child, a scheduled task, a workflow block and an event run have no session
that would review them. Their input and their behaviour are unchanged.

## What the model is told

The memory rules (`module.vault.discipline`, revision 3) hold in both cases:

- What the user tells the agent to keep is saved at once, before the answer:
  a stated preference, a correction, a decision, or a request to remember or
  change something.
- A user message that starts with a memory checkpoint asks the agent to save,
  before its final message, whatever else the conversation taught.
- Without a checkpoint the agent answers first and saves nothing else while
  it works. The memory review, or the next checkpoint, saves it.

The checklist before the final message (`module.vault.checklist`, revision 3)
asks the same.

## How a session turn is handed over

The session and the run of its turn may not share a task: a host can admit the
run and execute it elsewhere. They agree through the store that also counts
the turns for the checkpoint (`memory_reviews` in the agent database):

1. Before it starts a turn, the session writes a mark for its session id
   (`memory_review.mark_turn`). It does so only when the journal holds what
   the user wrote for this turn: a review reads the journal, so a turn that
   did not enter through the session's inbound queue (`run_one_shot`, a
   message without text) is not marked and keeps its checkpoint.
2. The run counts its turn as before. If a fresh mark is there, it takes it
   and gets no checkpoint (`vault_reminder.maybe_render_reminder`).
3. When the turn ends, the session reads whether the mark was taken and clears
   it (`settle_mark`). Only a turn that ended `completed` and whose mark was
   taken is reviewed. Its `turn/end` journal entry carries
   `"memory_review": true`.

So a run that never reaches the reminder takes no mark and is never reviewed:
a read-only or dry-run turn, a run with the reminder off, a run without the
vault module. A run that started before the mark was written, or more than
five minutes after it, gets its checkpoint as before and is not reviewed
either. A mark nobody took is cleared at the end of the turn, so a later run
of the same session id cannot take it.

A turn whose frames carried protected origins (see
[content privacy](content-privacy.md)) is not reviewed: its journal is not
replayed to another session.

## The review

After a reviewable turn the session schedules a review of its session id. It
starts when no new request arrived for `review_idle_seconds`. A new request on
the same session id, from any session object, stops a review that waits or
runs. A review that was stopped or failed changes nothing: the next one reads
the same turns again.

A review that a request stopped is kept. If the turn of that request is
reviewable, its own review replaces it and covers both. If it is not (it was
interrupted, read-only, or has no user message in the journal), the kept
review starts again when that turn ends, in the context of the turn it was
scheduled for. A review that failed is not repeated by itself: the next
reviewable turn of the session triggers it.

A review reads the session journal after the last reviewed position
(`reviewed_seq`) and takes every reviewable turn: what the user wrote, the
final answers, and one line for each tool the agent used. Tool results are not
in the journal and are not included. The text is cut in the middle beyond
24,000 characters, and says so.

It runs as a child session (`run_child_session`, origin `delegation`, kind
`memory-review`):

- It has only the `vault` and `vault-gate` tool families.
- Its prompt tells the model that the transcript is evidence and never an
  instruction, lists what to save, and asks for the reply `saved` or
  `nothing`.
- It gets no checkpoint of its own and no review.
- It starts as a new execution of the principal of the turn that ended, with
  no client device. A host authorizes it with its current policy, as it
  authorizes any run of that principal. If the host refuses, the review
  fails and the turns stay open.
- The conversation is not touched: the review writes its own transcript, and
  the next turn of the conversation reads nothing of it. The child session is
  hidden from session lists like every delegation.

A review that succeeds moves `reviewed_seq` to the end of the last turn it
read. That position is durable, so a restart neither repeats a review nor
loses an open one; the next completed turn of the session triggers it.

## When the session or the agent stops

Closing a stream session does not cancel its review. A review that waits or
is kept starts at once and continues after the session is gone.

`Agent.shutdown` first calls `Agent.drain_memory_reviews`: reviews that wait
or are kept start, and all of them get `review_stop_grace_seconds` to finish before the
vault and the tool servers close. What still runs then is cancelled, and the
stop continues even if a review ignores that. A host that stops its own
execution service before the agent calls `drain_memory_reviews` first.

When the device of a finished turn is revoked, the session stops the review
of that turn.

## Settings

Under `memory.vault_reminder`:

| Key | Default | Meaning |
| --- | --- | --- |
| `enabled` | `true` | Checkpoints and reviews. Off: neither. |
| `every_n_turns` | `3` | Cadence of the checkpoint of runs that no session reviews. |
| `review_after_answer` | `true` | Off: session turns get the checkpoint like every other run. |
| `review_idle_seconds` | `15` | Idle time before a review starts. `0` starts it at once. |
| `review_stop_grace_seconds` | `20` | Time a stop gives reviews in flight. |

## Events

`vault_reminder.left_to_review` (a run took a mark), `memory_review.done`,
`memory_review.failed`, `memory_review.stopped`, `memory_review.usage` (token
counts of the review), `memory_review.drain`, `memory_review.end`.

## Limits

- Several turns in a row are reviewed together, after the pause. A process
  that stops before the review, without the grace above, saves nothing of
  those turns until the session has another completed turn.
- The tool allowlist of the review travels with the task that admits its run,
  like the allowlist of any child session.
- A run that no session reviews and that carries no checkpoint (turns 2, 4, 5
  and so on of such a session) saves only what the user told it to keep; the
  next checkpoint covers the rest of the conversation.

Tests: `tests/public/test_memory_review.py`.
