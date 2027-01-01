# Turn latency: what a message waits for besides the model

Measured on the complete standalone stack with a scripted model that answers
at once, so every second below is the framework's own. The reference numbers
are in [Efficiency](qualification/efficiency.md#fixed-costs-of-a-turn).

## The turn ends at its completion frame

After `TurnComplete` a stream session measures the context window and
publishes a `ContextReport` for an always-visible context panel. Until 1.2.20
the measurement ran inside the turn task. A message that arrived meanwhile
found a turn "in flight", asked it to stop and waited for the measurement to
drain, up to `COOP_CANCEL_DRAIN_TIMEOUT` (4 s). The first measurement of a
process also loads the tokenizer, so the second message of a new chat waited
about 3.5 seconds.

The measurement is now a session-owned task (`context-report:<session>`):

- The turn task ends when `TurnComplete` is published. The next message is
  dispatched at once and nothing is cancelled for it.
- Only the session's current turn starts a measurement. A detached turn that
  ends late starts none and leaves the current one alone.
- A turn that is stopped, replaced or detached while it runs starts none: the
  next turn that completes reports the window.
- A measurement publishes only while it is the pending one. A newer turn, a
  stop (`Interrupt`), the revocation of the device that owns the measured turn
  and `StreamSession.close()` drop it. Access is checked again when the read
  ends, before the frame is queued.
- One post-turn measurement per session reads at a time. A dropped one keeps
  the shared worker until its read ends, and the next one waits for it. The
  report after a compaction and the one of `run_one_shot` are measured inside
  their own operation and do not take this turn.
- `close()` waits at most `CONTEXT_REPORT_CLOSE_DRAIN` (2 s) for a running
  read and never publishes its result.
- The measurement composes the prompt with `Agent._measure_system_prompt`,
  which records no prompt receipt: the receipt of a session belongs to the
  turn that composes its request.
- `run_one_shot` owns no later turn and still publishes the report before it
  returns.
- The measurement runs on a worker thread and may overlap the next turn of the
  same session. A host prompt provider is therefore called from that thread
  while the next turn composes its own request, and must be safe to call from
  two threads at once.

The report stays a passive frame after the completion, as before. It can now
arrive while the next turn has begun; it then carries the ingress of the turn
it measured. Regression coverage: `tests/public/test_turn_tail.py`.

## Typed messages wait 200 ms, not 500 ms

Typed text goes through a debounce buffer so that the parts of one message a
client sends as a burst reach the model as one turn.
`StreamSession.DEFAULT_COALESCE_WINDOW_MS` is 200 (500 until 1.2.20). A
follow-up that arrives after the window still joins a turn the model has not
begun (`salvage_to_burst`), and steers a running one, so a shorter window loses
no input. A client that sends one complete message per request sets
`coalesce_window_ms: 0` in `session_open` and waits for nothing; a bridge that
forwards a human's rapid messages keeps its own longer window.

## First-turn warm-up

The first model call of a process imports the session store, the runtime agent
and the provider client on the event loop (2.8 s + 1.0 s measured). The first
context measurement loads a tokenizer, which is read from the network when its
cache is empty (5.8 s measured in a new container).

`await openagent_core.warmup.warm_first_turn(agent)` pays these costs before a
chat arrives. It imports `FIRST_TURN_MODULES`, completes the request tree of a
client library that a configured provider already imported
(`LAZY_CLIENT_TREES`) and loads the tokenizer of the agent's model. Work runs
on worker threads, one step at a time. Every step is best-effort: a failed
step is logged at debug level and the first turn pays for it as before. The
call returns the seconds per completed step and logs `warmup.first_turn.done`.

Importing the package or constructing an Agent never warms anything: the host
decides. A host that serves chats calls it once after start; a host that runs
one short operation can skip it. `modules=` names further modules the host's
first turn needs.

Before any turn the agent has picked no model, so the tokenizer loaded is the
one of its default model. Most models share that tokenizer. A host whose chats
use a model with its own, such as a Llama 3 or Command R model, names the
model ids in `models=`.

The warm-up imports modules on a worker thread while the host serves. A host
whose own start-up imports the same modules on the event loop at that moment
awaits the warm-up first. Regression coverage:
`tests/public/test_first_turn_warmup.py`.

## Subprocess MCP servers start without a pause once the previous one has answered

`MCPPool.connect_all` starts subprocess servers one after the other; that
order is unchanged. Between two starts it used to wait 0.25 s in every case,
to give a subprocess that was still bootstrapping room on the disk. It now
waits only after a start that did not settle: a failed or timed-out
handshake, or a server that came up without its tool catalog. A server that
answered the handshake and listed its tools is taken to have finished
bootstrapping, so the next one starts at once (this follows from the order of
the steps; it was not measured again on the host with twenty servers where
the pause was introduced). A host with four subprocess servers starts
0.75 s sooner; one with twenty, 4.75 s. After a failure the pause is the same
as before, and it repeats for as long as starts keep failing. Regression
coverage: `tests/public/test_mcp_startup_stagger.py` and the legacy
`test_mcp_pool_resilience` module.
