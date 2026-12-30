# Session goals

A goal turns one conversation into an autonomous task: the agent keeps working
on it, turn after turn, until it is achieved, blocked or out of budget.

## Using it

| Command | Effect |
| --- | --- |
| `/goal <objective>` | Set (or replace) the conversation's goal. The next message starts the work. |
| `/goal` or `/goal status` | Show the goal, its state, continuations used, last note and outcome. |
| `/goal pause` / `/goal resume` | Stop or restart automatic continuation. Resume restores the budget. |
| `/goal verify <check...>` | Require one or more named host checks for the current goal. |
| `/goal done` | Mark the goal achieved yourself. |
| `/goal max <n>` | Change the continuation budget (0–500, default 20). |
| `/goal clear` | Remove the goal. |

The command is in the shared catalogue (`openagent_core.chat_commands`), so it
works in every host that runs session commands (app, CLI, messaging channels).
Hosts can also drive goals through `openagent_core.session_goal.GoalStore`.

An objective can be up to 4000 characters. A longer one is refused with a
message that gives its length; it is never cut short.

## How it works

`openagent_core.session_goal` stores one row per session in `session_goals`
(objective, status `active`/`paused`/`achieved`, `max_continuations`,
`continuations`, note, outcome, pause reason, timestamps). Reads and writes use
a dedicated connection, so a change from a command or an API is visible to the
running turn immediately.

While the goal is active:

- every turn in that session gets a `<session-goal>` block appended to its
  system prompt (stable while the goal is unchanged, so prompt caching holds);
- when the agent loop would end the turn (no pending background shell work),
  `after_reply` takes one continuation from the budget and continues the same
  run in the same session with a short reminder, emitting `iteration_break`
  between iterations like the existing shell autoloop;
- a standalone final line `[goal: achieved] <outcome>` can end a free-form
  goal. `[goal: blocked] <reason>` waits for user input. Quoted examples,
  Markdown fences and markers followed by more text are ignored. Both
  streaming and non-streaming paths bind the goal revision before inference
  and remove control syntax from the published answer.
- when the budget is spent the goal pauses itself with a reason.

## Independent checks

A host can require up to eight named read-only checks when setting the
goal, or register choices for `/goal verify`. Treat the binding as part of
the trusted host configuration. Pin the expected artifact, operation or
revision independently of the model's answer. Verify current authority on
every read, including scheduler polls after a restart. Supply a short
public receipt safe for the conversation and the next inference.

```python
from openagent_core.extensions import EngineExtensions
from openagent_core.session_goal import CheckResult, GoalStore

async def inspect_build(goal):
    # The host resolves the exact authorized job for this session and revision.
    job = await lookup_authorized_build(goal.session_id, goal.revision)
    if job.running:
        return CheckResult("process", "Build running", retry_seconds=60)
    if job.failed:
        return CheckResult("failed", "Tests failed")
    return CheckResult("passed", job.public_receipt)

extensions = EngineExtensions(goal_checks={"build": inspect_build})
goal = await GoalStore(db).set(session_id, "Verify the build", checks=("build",))
```

Pass `extensions` to the agent and enroll the specific job before work begins.
A goal change invalidates stale results. A check can wait for an external
event even if the answer contains no marker. No model statement can satisfy
a required check. The first unresolved check determines the next action.

| Result | Next action |
| --- | --- |
| All `passed` | Store the receipts and mark completion as `verified`. |
| `failed` | Spend a continuation on a repair while active. A failed background check waits for a user. |
| `external` / `process` | Save the wait and its next due time. Recheck without invoking a model. |
| `user`, missing check, invalid result or callback error | Pause for a user. |

A check has ten seconds. Retry delays are clamped to 5–3600 seconds and
follow the scheduler's tick. Waiting expires after 24 hours. An enabled
scheduler with registered checks polls due goals in bounded batches.
Hosts that own scheduling can call `await poll_checks(db, checks)` from
`openagent_core.session_goal`. Multiple workers can perform the same
read. The final state transition checks the original snapshot atomically.
A user can explicitly override with `/goal done`. The stored `completed_by`
field distinguishes `user`, `model` and `verified`.

`tests/public/test_verified_goals.py` covers migration, concurrent changes,
late replies, real agent generation and streaming with fixture providers,
control lines split across deltas, explicit overrides and durable waits.

The stop button cancels the running turn as usual; the goal stays active and
continues with the next message. A paused or achieved goal never continues.

A paused goal still reaches the prompt: every turn gets a `<session-goal>`
block that presents the objective (and the pause reason) as the standing
context of the conversation, without the instruction to keep working. So when
the user writes during a pause, the agent still knows its role and rules. An
achieved goal adds nothing to the prompt.

## After a runtime restart

A restart (a deploy, a crash, the process running out of memory) ends the turn
that was working on the goal. Nothing inside that turn can continue it, so the
host does. Once it has started, a host calls
`session_goal.resume_after_restart(db, authority=..., submit=...)`:

- it looks at every active goal whose latest run a restart interrupted;
- `authority(session_id)` returns the durable delegation the goal's owner gave
  the host for deferred work (an `ExecutionContext`), or `None`;
- with a delegation, the goal uses one continuation and a new run is admitted
  through `submit`. Its prompt tells the agent that the earlier turn was
  interrupted, that commands in flight never reported back, and to check the
  actual state before repeating anything. The run's idempotency key is
  `goal-restart:<interrupted run id>`, so a goal resumes at most once per
  interrupted run;
- without a delegation the goal pauses with the reason, so it never reads as
  active while nothing works on it;
- when the interrupted run was itself such a resume, the goal pauses instead
  of resuming again: a step that keeps crashing the runtime cannot loop.

To capture the delegation, a host implements `ChatCommandHost.goal_changed`:
Core calls it, in the verified scope of the person who ran `/goal`, after
every change (set, pause, resume, done, clear, max). A host that edits goals
through its own API calls the same logic there. A goal a person did not set
through one of these paths has no delegation.
