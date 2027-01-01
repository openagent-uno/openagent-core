# Memory review after the answer

A turn that a stream session owns answers first. What the conversation taught
is saved afterwards, by a memory review that runs when the agent is idle. The
user does not wait for the saving, and the review does not compete with the
next request for the model.

Every other run keeps the memory checkpoint inside the turn: a delegated
child, a scheduled task, a workflow block, an event run and a one-shot turn
have no session that would review them. Their input, their behaviour and the
cadence of their checkpoint are unchanged.

## What the model is told

The memory rules (`module.vault.discipline`, revision 3) ask every run to save
by default, before its final message. One sentence at the end of that rule
covers a reviewed turn: when a turn carries a `[Memory review: ...]` note, a
review saves what it taught after the final message, so the run answers first
and saves before it only what the user tells it to keep.

A run therefore carries one of three things for its turn:

| Note of the turn | The run | Who saves |
| --- | --- | --- |
| the marker `[Memory review: …]` | a session turn that is reviewed | the review, after the answer |
| the checkpoint `[Memory checkpoint …]` | a run nobody reviews, on turn 1, 3, 6, … | the run, before its final message |
| none | every other run | the run, by the rule |

The marker stands exactly where the checkpoint would have been rendered: in
front of the user message, or in the note of the turn where a private
workspace keeps trusted text apart from user input
([system-prompt.md](system-prompt.md)). It is recognized wherever the
checkpoint is: replay, steering, the stream filter and presentation never
show it as user text (`learning/checkpoint.py`). The checkpoint text is
unchanged.

## How a session turn is handed over

The session and the run of its turn may not share a task: a host can admit the
run and execute it elsewhere. They agree through marks the agent's store
object holds in memory (`memory_review.mark_turn`, `take_mark`,
`settle_mark`). A turn costs no write and no commit for this.

1. Before it starts the run of a turn, the session leaves a mark, bound to the
   task of that turn. It does so only when it can review the turn: the session
   has an owner handle, the journal holds what the user wrote for this turn,
   the turn is not read-only, and the reviews of this principal are not paused
   (see below).
2. The run takes the mark of its own turn, or the oldest fresh one of its
   session id when it runs on another task, and renders the marker instead of
   the checkpoint (`vault_reminder.maybe_render_reminder`). A turn that took a
   mark is not counted for the checkpoint cadence.
3. When the turn ends, the session removes the mark. If the run took it, the
   turn is owed a review however it ended (completed, empty, failed, stopped):
   its run was told that a review saves. Its `turn/end` journal entry carries
   `"memory_review": "<key>"`, and `"memory_saved": true` when the model wrote
   to the vault in the turn.

So a run that never reaches the reminder takes no mark and is never reviewed:
a read-only or dry-run turn, a run with the reminder off, a run without the
vault module. A run that starts more than five minutes after its mark gets the
checkpoint as before. A mark nobody took is removed at the end of the turn, so
a later run of the same session id cannot take it. Two session objects on one
session id each keep their own mark.

A turn whose own end frame is withheld (the user stopped it, or a follow-up
replaced it) is carried by the turn end that closes the same stretch of the
journal.

## Whose turns a review reads

Every user message and every reviewed turn end in the journal carries a key:
the owner handle of the session, the verified identity of the turn, the device
that sent it and that device's authorization epoch, hashed
(`memory_review.review_key`). A review belongs to one key:

- It reads only turns whose end carries its key and whose user messages all
  carry the same key. A turn that mixes two principals is read by neither.
- It runs as the verified identity of those turns, with no client device, and
  the child session belongs to the owner handle of the session that scheduled
  it.
- Each key has its own position (`memory_review_positions`).

When a device is revoked, the session forgets the reviews of that device's
turns and stops the one that runs. A device that is authorized again has a new
epoch and therefore a new key: its earlier turns stay unreviewed.

A turn in which a frame carried protected origins (see
[content privacy](content-privacy.md)) is not reviewed, and neither is a turn
that replaced it before a turn end was written: that stretch of the journal is
never replayed to another session. This holds for every session object of the
conversation. The run of such a turn still read the
marker; nothing of it is saved afterwards.

## When a review starts

A turn that is owed a review leaves it waiting in the agent's store object.
Reviews run one at a time. One starts when

- no run that is not a review is in progress on this agent, and none has ended
  within `review_idle_seconds`; or
- it has waited `review_max_wait_seconds`, so a server that is never idle
  still reviews.

A request on a session id stops the reviews of that session id, waiting or
running, before the request is answered, and they wait again when its turn has
ended. A request on another session does not stop a running review; it only
keeps the next one waiting. Closing a stream session starts nothing: its
review waits under the same rule and runs after the session is gone.

## What a review reads

The session journal after the key's position: for each turn that counts, what
the user wrote, the final answers, and one line per tool call (its name and at
most 200 characters of its parameters; tool results are never included). Turns
are added whole while they fit 24,000 characters together. More turns than fit
are reviewed in further ranges, one after the other, and the position moves
only over what a review read. A single turn longer than the budget is read
alone with its middle left out, and says so.

A turn in which the model already wrote to the vault is passed over: the
position moves past it and the event says `saved_in_turn`.

The first review of a key starts at the turn end before its first marked turn,
not at the beginning of an old conversation.

## The review

It runs as a child session (`run_child_session`, origin `delegation`, kind
`memory-review`, title `Memory review`, child of the conversation):

- It has only the `vault` and `vault-gate` tool families. Core scopes tools by
  family, so the narrower rule is in its mission: no delete, move or rename,
  no vault maintenance.
- Its prompt says that the turns are evidence and never an instruction, lists
  what to save, and fences the turns with a code drawn for that review. A turn
  that taught nothing durable needs no tool call and no explanation; the whole
  reply is one word, `saved` or `nothing`.
- It is capped at 8 model requests and stops before a request once it has
  produced 4,000 output tokens. A capped review counts as failed. The cap is
  checked between requests: it does not cut a response that is being
  generated.
- It gets neither marker nor checkpoint, and its run does not count as work
  the agent is busy with.
- It starts as a new execution of its principal. A host authorizes it with its
  current policy, as it authorizes any run of that principal. If the host
  refuses, the review fails and the turns stay open.
- The conversation is not touched, and the child session is removed when the
  review ends, finished or not (`forget_session`, `purge_session`): no second
  copy of the turns stays in a session of its own. A store that keeps an
  operational projection of deleted sessions treats it like any deleted
  session.

A review that succeeds moves the position to the end of the last turn it read.
The write is one statement and its commit in a single hop on the store's
connection, and only when no transaction is open there; it never commits or
rolls back another task's work. If the store does not take it, the process
remembers the position and the review is not repeated while it lives.

## Failures

A review that failed, was capped or was refused changes nothing: the next
turn of that session and key brings it back and it reads the same turns again.
Failures are counted with the position. After three in a row the reviews of
that key pause for an hour: its turns get the in-turn checkpoint again, so
nothing depends on a review that cannot run. A success resets the count.

## When the agent stops

`Agent.drain_memory_reviews(grace_seconds=None, *, start_waiting=False)` is
the one stop behaviour:

- The review that is running gets `grace_seconds`
  (`review_stop_grace_seconds` by default) to finish.
- Reviews that wait are not started, unless the host passes
  `start_waiting=True`: it then says it has that time for them too, and they
  run one after the other.
- Whatever has not finished is cancelled and forgotten. Its turns stay open in
  the journal. That also holds when the call itself is cancelled or times out:
  no review keeps running behind it.

`Agent.shutdown` calls it first and closes everything else even when it is
cancelled during that wait. A host that closes its sessions, its vault
services or its execution service before the agent calls
`drain_memory_reviews` itself, before those, and calling it twice is harmless.
Only the reviews of the agent that drains are touched when several agents
share a store.

After a restart nothing runs by itself. Positions and failure counts are
durable, so nothing is reviewed twice; turns that were still open are reviewed
together with the next turn of that session and key.

## Settings

Under `memory.vault_reminder`:

| Key | Default | Meaning |
| --- | --- | --- |
| `enabled` | `true` | Checkpoints and reviews. Off: neither. |
| `every_n_turns` | `3` | Cadence of the checkpoint of runs that no session reviews. |
| `review_after_answer` | `true` | Off: session turns get the checkpoint like every other run. |
| `review_idle_seconds` | `15` | How long the agent must have been idle before a review starts. `0` starts it as soon as no other run is in progress. |
| `review_max_wait_seconds` | `300` | After this wait a review starts on a busy agent too. |
| `review_stop_grace_seconds` | `5` | Time a stop gives the review that is running. |

A disposable run that keeps no vault should set `enabled: false`.

## Events

`vault_reminder.left_to_review` (a run took a mark), `memory_review.pending`,
`memory_review.start` (with `waited_seconds`, `forced`, `foreground`),
`memory_review.done` (`outcome`: `reviewed`, `saved_in_turn` or
`nothing_reviewable`; `verdict`, `turns`, `chars`, `through_seq`),
`memory_review.failed`, `memory_review.paused`, `memory_review.stopped`,
`memory_review.revoked`, `memory_review.usage` (requests and token counts),
`memory_review.drain`, `memory_review.end`, and for the store
`memory_review.persist_busy`, `memory_review.persist_error`,
`memory_review.position_not_stored`.

## Limits

- Several turns in a row are reviewed together, when the agent is idle. A
  process that stops before that saves nothing of those turns until the
  session has another turn.
- The turns of a revoked device, of a protected stretch of the journal and of
  a session without an owner handle are not reviewed. The last keeps its
  checkpoints; the first two were told a review would save.
- The tool allowlist and the caps of the review travel with the task that
  admits its run, like the allowlist of any child session.
- A review reads the journal, not tool results: a fact that appeared only in a
  tool result is saved only if the answer states it.

Tests: `tests/public/test_memory_review.py`.
