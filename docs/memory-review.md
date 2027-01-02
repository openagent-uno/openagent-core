# Memory review after the answer

A turn that a stream session owns answers first. What the conversation taught
is saved afterwards, by a memory review that runs when the agent is idle. The
user does not wait for the saving. A request on any conversation of the agent
stops the review that is running before it is answered (see
[When a review starts](#when-a-review-starts) for the two cases in which a
review goes on beside a request of another conversation).

Every other run keeps the memory checkpoint inside the turn: a delegated
child, a scheduled task, a workflow block, an event run and a one-shot turn
have no session that would review them. Their input, their behaviour and the
cadence of their checkpoint are unchanged.

## What the model is told

The memory rules (`module.vault.discipline`, revision 4) ask every run to save
by default, before its final message. The end of that rule covers a reviewed
turn. When a turn carries a `[Memory review: ...]` note, its memory is left to
a review that is due after the final message, so the run answers first. The
rule says what that review reads: what the user wrote and what the run
answered, a long answer in part. It says what the review does not see: tool
results and files. And it says that the review is not certain: none follows a
turn that showed protected content, that a second person wrote into or whose
device lost its access meanwhile, and after a stop of the agent it comes at
the earliest when that user writes again. Before its final message the run
saves only what the user tells it to keep and what matters that the review
cannot see.

Neither the rule nor the marker says that something will be saved, or that a
review will run. They say that one is due, when none follows, and what it
cannot see, so that the run saves that itself.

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
   while the turn ran, it showed protected content, access was withdrawn from its device or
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
the owner handle of the session, the verified identity of the turn and the
device that sent it, hashed (`memory_review.review_key`). The authorization
epoch of the device is not part of it: a host may count epochs in memory and
advance them on any disconnect, and a device that comes back, also after a
restart, must find the turns it left open. A review belongs to one key:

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

### Access withdrawn from a device

Two things can happen to a device, and a host tells them apart:

- **Its access is withdrawn** (it was removed or denied).
  `StreamSession.revoke_ingress_device(device_id, revocation_epoch=...)`
  forgets the reviews of that device's turns on every conversation of the
  session's owner in the store, not only on its own conversation, and stops
  the one that runs
  (`memory_review.revoke_device`). A host that withdraws access from a device
  whose sessions are closed calls
  `Agent.revoke_memory_reviews(device_id, revocation_epoch, owner=...)`: a
  review waits on the store, not on a session.
- **Its transports were closed without that** (it disconnected, or its
  membership could not be read). The host passes `withdrawn=False`: the work
  in progress is dropped all the same, but the reviews of the device stay,
  and the turn that was cut short keeps its key. The device is expected back,
  and since its key does not name an epoch it finds its open turns at
  whatever epoch it returns.

What a withdrawal forbids is kept in the store and holds after a restart.
The store keeps the moment of the withdrawal (`memory_review_barriers`: an
opaque key of owner and device, and a time; nothing that names either). No
review reads a turn whose first user message was written at or before that
moment: such a turn is passed over, also when the device is authorized again,
in the same process or a later one. The moment is the server's clock at the
withdrawal and never before the newest entry of the journal. A store that
did not take the write keeps the moment in memory, writes it before the next
review reads anything and when the agent stops, and logs
`memory_review.barrier_not_stored`; a process that ends before the store took
it loses that withdrawal. A review that cannot read the table fails: what is
not known to be allowed is not read.

This design was chosen over treating every device as withdrawn after a
restart: it never reviews what a withdrawal forbade, and a restart or a
disconnect loses no review.

In the running process the epoch is used as well. No review is scheduled for
a turn the device sent below the revocation epoch: the turn that the
withdrawal cut off ends without a key, and so does a turn of the old
authorization that ends later. One that starts later, on a session that
never saw the withdrawal, gets the checkpoint and no marker. A withdrawal
that names no epoch drops everything the device has waiting, whatever epoch
each conversation saw.

A withdrawal covers every turn that names the device: the ones it sent, and
the ones whose verified identity carries its id without an ingress of that
device. Such an identity has no epoch, so in the running process its turns
are left to no review from the withdrawal on, and get the checkpoint.

A device belongs to an owner. A session withdraws the device of its own
owner handle, so another owner's device with the same id keeps its reviews.
`Agent.revoke_memory_reviews` without `owner` means the device of that id
whoever owns it.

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
from the start when it runs next. Closing a stream session starts nothing: its
review waits under the same rule and runs after the session is gone.

A request on another session id of the agent stops the running review too
(`review_yield_to_requests`, on by default), within the same half second: one
request waits once, whichever review is running. The review is not parked and
keeps the time it has already waited. It is held until that request has been
answered and then starts again under the rule above. Two things bound what a
busy agent can throw away:

- A review gives way to requests of other conversations twice. From its third
  run on it goes on beside them until it has run to an end; its own
  conversation, a stop of the agent and a withdrawal still stop it.
- A review that has waited `review_max_wait_seconds` in all, before or after
  giving way, starts on the busy agent and does not give way to other
  conversations any more.

A review that is only waiting is not touched by a request on another
conversation; the request keeps it waiting, as any run does. With
`review_yield_to_requests: false` a request on another session never stops a
running review: it is answered beside it.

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
  may call only the tools on one list of exact names (`REVIEW_TOOLS`): the
  ones that search, list and read notes (`vault_search`, `vault_search_notes`,
  `vault_read_note`, `vault_read_multiple_notes`, `vault_list_directory`,
  `vault_list_notes`, `vault_get_notes_info`, `vault_get_frontmatter`,
  `vault_list_all_tags`, `vault_backlinks`, `vault_history`,
  `vault_validate_note`), the ones that write or update one
  (`vault_write_note`, `vault_patch_note`, `vault_update_frontmatter`), and
  the five tools of the discovery gateway a host may serve them through.
  Every other tool is refused when it is called
  (`capabilities.only_tools`), on every route: where the capability catalog
  executes a tool, which is also where a script's call ends; where a model's
  function call reaches its entrypoint; and where the discovery gateway
  resolves a name to a toolkit's function or runs a workflow. So a tool that
  deletes, moves, renames or forgets a note, that changes tags across notes,
  or that runs over the whole vault is out of reach, and so is any tool a
  vault gains later until it is put on the list. The mission says the same.
  The test calls every tool of both vaults' own catalogs on every route.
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
failed too; only a request, a stop or a withdrawal stops a review without a
failure.

A pause means that the turns it covers get the in-turn checkpoint again, so
nothing depends on a review that cannot run. There are three, each of one
hour, and each as narrow as what failed:

| What failed | Pause |
| --- | --- |
| 3 reviews in a row of one key on one conversation | that key on that conversation; each further failure after the hour pauses it for another hour |
| 6 reviews in a row of one key, on more than one conversation | every conversation of that key |
| 6 reviews in a row on the store, at least 2 from each of two keys | every review of the store: the provider is down |

A success resets the count it belongs to. The count of a conversation is kept
with its position, and in memory when the store does not take it; the other
two are kept in memory only. Every review run counts, whatever started it:
the turn that ended, or the look for open turns. The failing conversations of
one user on one device therefore never pause another user: a store-wide pause
needs failures of two principals. A principal is an owner and a device, so
failures on two devices of one user do pause the store, for every user, for
that hour.

A failed review also lets the next turn of its principal look for open turns
again (see [Turns left open](#turns-left-open)).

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
share a store, and the ones that name no agent (below).

A review that was told to stop and finishes all the same stores no position:
a model call that swallows its cancellation runs to its end, and the position
stays where it was (`memory_review.late`). That holds for a stop, a
withdrawal and a request alike; the turns stay open as for a review that did
stop. Its tools are not taken away, though: a note that such a call still
writes is written.

A review belongs to the agent, whatever object the host gave the session. A
host may put a stand-in in front of its agent and hand that to its sessions;
the reviews they schedule are still found by the agent's own
`drain_memory_reviews` and `shutdown`, because an agent names itself through
`Agent.memory_review_scope` and a stand-in that forwards attributes forwards
that one too. A stand-in that does not forward it names no agent: its reviews
are logged once per kind of object (`memory_review.scope_unknown`) and belong
to no agent in particular, so the stop of any agent of the store drains them,
and nothing is scheduled behind such a stand-in once an agent of the store is
stopping and no agent that named itself is still up.

## Turns left open

A turn stays open when its review did not finish: the process stopped, the
review failed, or a stop cancelled it. Positions and failure counts are
durable, and nothing about who wrote a turn is stored, so nothing runs by
itself after a restart. Open turns are reached again in two ways:

- The next turn of the same conversation and key brings its review back, and
  that review reads the open turns together with the new one.
- The first turn of a key that ends in a process, the first after each stop
  and the first after a failed review of that key looks through the twelve
  most recently used conversations of its owner for turns of the same key
  that still owe a review (`memory_review._sweep`, event
  `memory_review.sweep`). Each one found gets a review under the same
  verified identity and the same rule for an idle agent. Only journal
  positions are read to find them.

The look finds a conversation only when its session row names the owner the
turn's session has (`sessions.metadata.client_id`, as
`list_all_sessions(owner)` lists it). A host that creates its conversations
through a session store which stamps the owner handle has that; a
conversation whose row names no owner, or another name than the session's
handle, is reached only by its own next turn. Sessions of delegated,
scheduled and workflow work are passed over, so they do not crowd a
conversation out of the twelve.

### What one turn may start

The end of a turn gives its principal an allowance of review work: 4 review
runs, and no new run once the runs since that turn end have read 48,000
characters of turns (a run reads at most 24,000, so at most 72,000 are
read). It covers the review of the turn itself and everything the look
found. Reviews beyond it wait (`memory_review.held`) until the next turn of
that principal ends in this process, oldest first; another principal is not
held back by them. A stop that has time for waiting reviews
(`start_waiting=True`) starts them regardless; otherwise they are forgotten
at the stop and their turns stay open for the next look. So a principal that
comes back to many open conversations has them reviewed four at a time, over
its next turns, and not all at once behind the first answer.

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
| `review_yield_to_requests` | `true` | A request on another conversation of the agent stops the running review, twice per review at most. Off: only a request on its own conversation does. |

A disposable run that keeps no vault should set `enabled: false`.

Fixed in `learning/memory_review.py`: three failures before a conversation
pauses, six before a principal or the store does (the store: at least two
from each of two principals), a pause of one hour, half a second for a
request to wait for the review it stops, two times that a review gives way to
requests of other conversations, twelve conversations looked through
for open turns, 24,000 characters of turns per review, and per turn end four
review runs and 48,000 characters.

## Events

`vault_reminder.left_to_review` (a run took a mark), `memory_review.pending`,
`memory_review.start` (with `waited_seconds`, `forced`, `foreground`),
`memory_review.done` (`outcome`: `reviewed` or `nothing_reviewable`;
`verdict`, `turns`, `chars`, `through_seq`, `saved_in_turn`),
`memory_review.failed` (`cause`, `cancelled` for a review that stopped
unasked), `memory_review.paused` (`scope`: `conversation`, `principal` or
`store`; `session_id` is empty when the whole store pauses),
`memory_review.stopped` (`reason`: `own_request`, `other_request`, `stop` or
`withdrawal`; `yields`: how many times the review has given way to another
conversation since it last ran to an end), `memory_review.stop_slow`,
`memory_review.late` (a
review finished after it was told to stop and stored no position),
`memory_review.held` (`runs`, `chars`: reviews wait for the next turn end of
their principal), `memory_review.revoked`, `memory_review.not_scheduled`
(`error_type` is `stopping` for an agent that is going away),
`memory_review.scope_unknown` (`agent_type`), `memory_review.unfinished_turn`,
`memory_review.sweep` (`found`), `memory_review.sweep_error`,
`memory_review.usage` (requests and token counts), `memory_review.drain`,
`memory_review.end`, and for the store `memory_review.persist_busy`,
`memory_review.persist_error`, `memory_review.read_error`,
`memory_review.position_not_stored`, `memory_review.barrier_not_stored`.

## Limits

- Several turns in a row are reviewed together, when the agent is idle. A
  process that stops before that saves nothing of those turns until their
  principal has another turn, on that conversation or on any other while the
  conversation is among the owner's twelve most recent and its row names that
  owner. A principal that does not come back under the same key (the owner
  never writes again, or writes from another device) leaves them unreviewed.
  Many open conversations are reviewed four runs per turn end.
- These turns are not reviewed: the turns a device wrote before its access
  was withdrawn, for good; a stretch of the journal that showed protected
  content or holds a turn that never ended; a turn with a user message the
  journal cut; a turn two principals wrote into; a turn of a session without
  an owner handle. All of them get the checkpoint, except a turn whose run
  had the marker before the protected content, the withdrawal or the second
  principal appeared: that run was told a review is not certain
  ([What the model is told](#what-the-model-is-told)).
- The moment of a withdrawal is a time of the server's clock. A clock that is
  set back is covered as far as the newest journal entry shows it; a
  withdrawal the store never took is lost with its process.
- A stored moment of withdrawal that lies ahead of the clock (the clock was
  set back after it was stored) covers the turns written until the clock
  reaches it: they carry the marker, no review reads them, and the position
  moves past them.
- A withdrawal that no running process was told about, such as a device
  suspended while the host was down, stores no moment. A withdrawal waits
  for the store like any write; until it is written it is held in memory.
- Waiting reviews start oldest first. With a backlog after a restart, the
  review of the turn that just ended waits behind the older conversations,
  for up to three more turn ends of that principal.
- After a withdrawal, turns whose identity names the device without an
  ingress of it get the checkpoint until the process restarts.
- Two session objects on one session id that interleave the turns of two
  devices write one stretch: neither turn is reviewed.
- Whether the agent is idle is known per store, not per conversation, and a
  request is a message that a stream session receives: a run that starts
  another way (a schedule, a workflow, an event, a one-shot turn) keeps
  reviews waiting and stops none. A review that has given way twice, one that
  started after `review_max_wait_seconds`, and every review with
  `review_yield_to_requests: false` goes on beside a request of another
  conversation. A review that does not stop within half a second of the
  request that stops it is cancelled and goes on until the cancellation
  reaches it, beside that request.
- A review that gave way reads its turns again from the start: the model time
  of the stopped run is spent. Each run, stopped or not, counts towards the
  four runs a turn end may start.
- The caps of a review are checked between requests: the response that is
  being generated when a cap is reached is not cut.
- The tool families, the list of tools a review may call and the caps of the
  review travel with the task that admits its run, like the allowlist of any
  child session.
- A review reads the journal, not tool results: a fact that appeared only in a
  tool result is saved only if the answer states it.

Tests: `tests/public/test_memory_review.py`.

## Prompt scope since 1.2.26

Only a live memory child registered with the store gets the dedicated
`core.memory_review` block. An ordinary delegation or a transcript that
mentions a review still gets its ordinary prompt. The child keeps framework
rules, host policy, identity, date, vault instructions and third-party blocks.
It skips the built-in directions for foreground operations such as scheduling,
delegation, history, file delivery and computer control. The runtime still
checks the tool allowlist independently of the prompt.

### Idle acknowledgments

An isolated greeting or courtesy exchange such as “Grazie!” followed by
“Prego.” has no new fact to index. The journal cursor can pass this pair
without a model request. The test uses an exact list for both complete
messages. A decision, correction, extra sentence, additional message,
truncation notice, saved marker or tool status keeps the normal review.
Other pending turns still run. This saves no inference on a substantive task.

### Optional local reasoning control

On a dedicated engine that supports the chat template switch, the host may
set `OPENAGENT_LOCAL_REVIEW_NO_THINK_URL` to its exact Chat Completions base
URL (including /v1). This requests `chat_template_kwargs.enable_thinking=false`
only for live memory reviews on that async endpoint. Ordinary turns,
skill reviews, account routes, explicit reasoning effort, custom headers
and custom request bodies keep their own settings. The default is off.
An incompatible endpoint can reject this request. Remove the setting to
restore the provider default. Compare recall as well as model time before
enabling the switch.
