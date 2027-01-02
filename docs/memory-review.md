# Memory review after the answer

A turn that a stream session owns answers first. What the conversation taught
is saved afterwards, by a memory review that runs when the agent is idle. The
user does not wait for the saving. A request on the same conversation stops
its review before it is answered; a request on another conversation can run
beside a review that has already started (see [Limits](#limits)).

Every other run keeps the memory checkpoint inside the turn: a delegated
child, a scheduled task, a workflow block, an event run and a one-shot turn
have no session that would review them. Their input, their behaviour and the
cadence of their checkpoint are unchanged.

## What the model is told

The memory rules (`module.vault.discipline`, revision 3) ask every run to save
by default, before its final message. The end of that rule covers a reviewed
turn. When a turn carries a `[Memory review: ...]` note, its memory is left to
a review that follows the final message, so the run answers first. The rule
says what that review reads: what the user wrote and what the run answered, a
long answer in part. It says what the review does not see: tool results and
files, and a turn that showed protected content. Before its final message the
run saves only what the user tells it to keep and what matters that the review
cannot see.

Neither the rule nor the marker says that something will be saved. They say
that a review follows, and they name what it cannot see so that the run saves
that itself.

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
   task of that turn. It does so only when a review can read the turn whole:
   the session has an owner handle, the journal holds everything the user
   wrote for this turn (a message over 4,000 characters is cut in the journal
   and is therefore not left to a review), one principal wrote it, the stretch
   of the journal it belongs to showed no protected content and holds no turn
   that never ended, the turn is not read-only, and reviews are not paused
   (see [Failures](#failures)).
2. The run takes the mark of its own turn, or the oldest fresh one of its
   session id when it runs on another task, and renders the marker instead of
   the checkpoint (`vault_reminder.maybe_render_reminder`). A turn that took a
   mark is not counted for the checkpoint cadence.
3. When the turn ends, the session removes the mark. If the run took it, the
   turn is owed a review however it ended (completed, empty, failed, stopped):
   its run was told that a review follows. Its `turn/end` journal entry
   carries `"memory_review": "<key>"`, and `"memory_saved": true` when the
   model wrote to the vault in the turn. The entry carries neither when,
   while the turn ran, it showed protected content, its device was revoked or
   another principal wrote into it.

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
  carry the same key. A turn that mixes two principals is read by neither:
  the run that answers a message another principal wrote into gets the
  checkpoint, and the end of such a stretch carries no key.
- It runs as the verified identity of those turns, with no client device, and
  the child session belongs to the owner handle of the session that scheduled
  it.
- Each key has its own position (`memory_review_positions`).

Nothing about a principal is stored. A review runs only from a turn that a
verified request of that principal has just ended, with the identity that
request carried.

### A revoked device

`StreamSession.revoke_ingress_device` forgets the reviews of that device's
turns on the whole store, not only on its own conversation, and stops the one
that runs (`memory_review.revoke_device`). From then on no review is scheduled
for a turn of that device below the revocation epoch: the turn that the
revocation cut off ends without a key, and so does any turn of the old
authorization that ends later. One that starts later, on a session that never
saw the revocation, gets the checkpoint and no marker. A revocation that
names no epoch drops everything the device has waiting, whatever epoch each
conversation saw. A host that revokes a device whose sessions
are closed calls `Agent.revoke_memory_reviews(device_id, revocation_epoch)`:
a review waits on the store, not on a session. A device that is authorized
again has a new epoch and therefore a new key: its earlier turns stay
unreviewed for good. The barrier lives in memory, like the reviews it stops:
after a restart no review of the old key is waiting, and none is scheduled
because no request of the old authorization is admitted.

### Protected content and turns that never ended

A turn in which a frame carried protected origins (see
[content privacy](content-privacy.md)) is not reviewed, and neither is a turn
that replaced it before a turn end was written: a review reads nothing of
that stretch of the journal. This holds for every session object of the
conversation. The run of the turn that showed the content had read the
marker before the content appeared; a turn that starts later in the same
stretch gets the checkpoint.

That a turn showed protected content is known only while its process lives.
What is durable is the journal, so the journal decides after a restart:
content that stands after the last turn end was written by a turn that never
ended, and what it showed is not known. Such a stretch counts as protected.
The session asks the journal once per conversation and process, before it
writes the first message (`memory_review.check_stretch`); the turn that closes
the stretch gets the checkpoint and its end carries no key. A journal that
cannot be asked counts the same way. A review itself never reads past the
last turn end, so the content of an unfinished turn reaches no review by any
path.

## When a review starts

A turn that is owed a review leaves it waiting in the agent's store object.
Reviews run one at a time. One starts when

- no run that is not a review is in progress on this agent, and none has ended
  within `review_idle_seconds`; or
- it has waited `review_max_wait_seconds`, so a server that is never idle
  still reviews.

A request on a session id stops the reviews of that session id, waiting or
running, before the request is answered, and they wait again when its turn has
ended. The request waits at most half a second for a running review to stop
and then goes on; a review that takes longer is cancelled and logged
(`memory_review.stop_slow`). A review that was stopped reads its turns again
from the start when it runs next. A request on another session does not stop
a running review; it only keeps the next one waiting. Closing a stream session
starts nothing: its review waits under the same rule and runs after the
session is gone.

## What a review reads

The session journal after the key's position: for each turn that counts, what
the user wrote, the final answers, and one line per tool call (its name and at
most 200 characters of its parameters; tool results are never included). Turns
are added whole while they fit 24,000 characters together. More turns than fit
are reviewed in further ranges, one after the other, and the position moves
only over what a review read. A single turn longer than the budget is read
alone with its middle left out, and says so.

The journal keeps the first 8,000 characters of an answer and records how
many it left out (`cut`). The review is shown that number where the text
ends. A user message is never shown cut: a turn with a message over 4,000
characters is not left to a review at all.

A turn in which the model already wrote to the vault is read like the others
and carries a line that starts with `SAVED`: the review saves only what that
turn left out. The event counts such turns as `saved_in_turn`.

The first review of a key starts at the turn end before its first marked turn,
not at the beginning of an old conversation.

## The review

It runs as a child session (`run_child_session`, origin `delegation`, kind
`memory-review`, title `Memory review`, child of the conversation):

- It has only the `vault` and `vault-gate` tool families, and within them it
  is refused the tools that remove or move a note or run maintenance on the
  whole vault (`REVIEW_DENIED_TOOLS`: `vault_delete_note`, `vault_move_note`,
  `vault_rename_note`, `vault_dream`, `vault_init`). The refusal is
  `capabilities.denied_tools`: it holds where the capability catalog executes
  a tool and where a model's function call reaches its entrypoint, whatever
  serves the tool. The mission says the same.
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
  session: the rows of the child, with the review's prompt, stay deleted in
  that projection until the store prunes deleted sessions.
- A host admits the review as it admits a run: with a host runtime the
  prompt is recorded as a message of the review's principal in that child
  session, since the run has no parent run it could be a delegation of.

A review that succeeds moves the position to the end of the last turn it read.
The write is one statement and its commit in a single hop on the store's
connection, and only when no transaction is open there; it never commits or
rolls back another task's work. If the store does not take it, the process
remembers the position and the review is not repeated while it lives.

## Failures

A review that failed, was capped or was refused changes nothing: the next
turn of that session and key brings it back and it reads the same turns again.
A review whose task is cancelled without anybody having asked it to stop has
failed too; only a request, a stop or a revocation stops a review without a
failure.

Failures are counted with the position, and in memory when the store does not
take the count. After three in a row the reviews of that key on that
conversation pause for an hour: its turns get the in-turn checkpoint again, so
nothing depends on a review that cannot run. A success resets the count. Six
failed reviews in a row on the whole store, whatever the conversation, pause
every review of that store for an hour in the same way; that count is kept in
memory only.

## When the agent stops

`Agent.drain_memory_reviews(grace_seconds=None, *, start_waiting=False,
stopping=False)` is the one stop behaviour:

- The review that is running gets `grace_seconds`
  (`review_stop_grace_seconds` by default) to finish.
- Reviews that wait are not started, unless the host passes
  `start_waiting=True`: it then says it has that time for them too, and they
  run one after the other.
- Whatever has not finished is cancelled and forgotten. Its turns stay open in
  the journal. That also holds when the call itself is cancelled or times out:
  no review keeps running behind it.
- With `stopping=True` the agent is going away: a turn that still ends on it
  schedules no review, and stays open. `Agent.initialize` lifts that when the
  same agent is started again.

`Agent.shutdown` calls it first, with `stopping=True`, and closes everything
else even when it is cancelled during that wait. A host that closes its
sessions, its vault services or its execution service before the agent calls
`drain_memory_reviews` itself, before those, and calling it twice is harmless.
Only the reviews of the agent that drains are touched when several agents
share a store.

A review belongs to the agent, whatever object the host gave the session. A
host may put a stand-in in front of its agent and hand that to its sessions;
the reviews they schedule are still found by the agent's own
`drain_memory_reviews` and `shutdown`, because an agent names itself through
`Agent.memory_review_scope` and a stand-in that forwards attributes forwards
that one too.

## Turns left open

A turn stays open when its review did not finish: the process stopped, the
review failed, or a stop cancelled it. Positions and failure counts are
durable, and nothing about who wrote a turn is stored, so nothing runs by
itself after a restart. Open turns are reached again in two ways:

- The next turn of the same conversation and key brings its review back, and
  that review reads the open turns together with the new one.
- The first turn of a key that ends in a process, and the first after each
  stop, looks through the twelve most recently used conversations of its
  owner for turns of the same key that still owe a review
  (`memory_review._sweep`, event `memory_review.sweep`). Each one found gets
  a review under the same verified identity and the same rule for an idle
  agent. Only journal positions are read to find them.

A position moves only when a review succeeded. A review that was stopped or
failed therefore reads the same turns again: a turn can be read more than
once, and the mission has the review search the vault before it writes.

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

Fixed in `learning/memory_review.py`: three failures before a key pauses and
six before the store does, a pause of one hour, half a second for a request to
wait for the review it stops, twelve conversations looked through for open
turns, 24,000 characters of turns per review.

## Events

`vault_reminder.left_to_review` (a run took a mark), `memory_review.pending`,
`memory_review.start` (with `waited_seconds`, `forced`, `foreground`),
`memory_review.done` (`outcome`: `reviewed` or `nothing_reviewable`;
`verdict`, `turns`, `chars`, `through_seq`, `saved_in_turn`),
`memory_review.failed` (`cause`, `cancelled` for a review that stopped
unasked), `memory_review.paused` (`session_id` is empty when the whole store
pauses), `memory_review.stopped`, `memory_review.stop_slow`,
`memory_review.revoked`, `memory_review.not_scheduled` (`error_type` is
`stopping` for an agent that is going away), `memory_review.unfinished_turn`,
`memory_review.sweep` (`found`), `memory_review.sweep_error`,
`memory_review.usage` (requests and token counts), `memory_review.drain`,
`memory_review.end`, and for the store `memory_review.persist_busy`,
`memory_review.persist_error`, `memory_review.read_error`,
`memory_review.position_not_stored`.

## Limits

- Several turns in a row are reviewed together, when the agent is idle. A
  process that stops before that saves nothing of those turns until their
  principal has another turn, on that conversation or on any other while the
  conversation is among the owner's twelve most recent. A principal that does
  not come back under the same key (the owner never writes again, or the
  device is authorized anew) leaves them unreviewed.
- These turns are not reviewed: the turns of a revoked device; a stretch of
  the journal that showed protected content or holds a turn that never ended;
  a turn with a user message the journal cut; a turn two principals wrote
  into; a turn of a session without an owner handle. All of them get the
  checkpoint, except a turn whose run had the marker before the protected
  content, the revocation or the second principal appeared.
- Two session objects on one session id that interleave the turns of two
  devices write one stretch: neither turn is reviewed.
- Whether the agent is idle is known per store, not per conversation. A
  request on another conversation can start while a review runs; the review
  goes on beside it. A review that does not stop within half a second of a
  request on its own conversation is cancelled and goes on until the
  cancellation reaches it, beside that request.
- The caps of a review are checked between requests: the response that is
  being generated when a cap is reached is not cut.
- The tool allowlist, the refused tools and the caps of the review travel
  with the task that admits its run, like the allowlist of any child session.
- A review reads the journal, not tool results: a fact that appeared only in a
  tool result is saved only if the answer states it.

Tests: `tests/public/test_memory_review.py`.
