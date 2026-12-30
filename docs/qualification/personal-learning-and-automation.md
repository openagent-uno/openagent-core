# Local qualification of personal learning and automation

Unreleased development build based on Core `75335dca`, tested on macOS with
Python 3.11.9, Node 22.18.0 and local Tools providers from `c4058ba`.
The engine and capability host were installed in an isolated environment
with the repository's build constraints. All 15 changed Python implementation
modules matched the installed files byte for byte.

## Focused coverage

| Test file | Cases | Behavior exercised |
| --- | ---: | --- |
| `tests/public/test_personal_learning.py` | 26 | Runtime admission, separate users and chats, authority, corrections, feedback, exact undo, pause, deletion, restart and authenticated selections |
| `tests/public/test_verified_goals.py` | 24 | Goal migration, stale replies, budget, independent evidence, streaming boundaries, retries, deadlines and user intervention |
| `tests/public/test_task_monitor.py` | 7 | Observation claims, scheduling, failed and cancelled work, private errors, restart, polling and blocking tools with declared effects |
| `packages/capability-host/tests/test_file_history.py` | 7 | Real editor and filesystem calls, consent, ownership, change conflicts, retention, dry runs, replay and restoration |

These cases passed in the installed environment. The monitor sequence
A, A, read failure, A, B, B invoked the agent twice. The direct-learning
fixture exercises ordinary chat without a second inference and confirms
that a one-off language change leaves the stored choice intact.

## First cycle results

The installed Python suite collected 2,809 distinct cases. Across the groups
below, 2,489 passed and 320 were skipped. One additional module was skipped
before collection because it requires a disposable MongoDB replica set.
Optional integration checks, including those requiring a PostgreSQL test
database, remain unqualified. The TypeScript SDK passed all 17 tests.

| Python group | Passed | Skipped after collection |
| --- | ---: | ---: |
| Public tests A through L, including the handoff rerun | 948 | 147 |
| Public tests M through Z and instances, excluding three remote cases | 1,500 | 173 |
| Three remote computer cases run separately | 3 | 0 |
| Prompts and capability host | 38 | 0 |

The first group initially had one failure in a handoff setup that relied
on reaching a persisted operation within 150 ms. The failure reproduced
on the unmodified base. Three handoff fixtures now signal a pending
operation directly and verify the receipt was submitted exactly once.
All 26 cases in the affected file passed on rerun, and the three adjusted
cases also passed three consecutive repeat runs. Runtime deadlines were
unchanged. Counts include each case once, excluding repeated focused runs
and subtests.

## Reproduction

Install the Core cohort, test dependencies, optional audio providers,
local filesystem and editor providers, and the locked TypeScript SDK
compiler. In the installed environment, clear source path overrides
and run the following from the repository root.

```sh
npm --prefix sdk/typescript ci --ignore-scripts
npm --prefix sdk/typescript test
PYTHONPATH= python -m pytest -o pythonpath= -q \
  tests/public tests/prompts packages/instances/tests packages/capability-host/tests
```

The local model fixtures supply deterministic replies. No production
services, real customer messages, paid inference, release publication or
application UI are part of this check. Hosts must bind the permission
policy, checks, probes and local file history as documented in
[personal learning](../personal-learning.md), [goals](../session-goal.md),
[monitors](../change-monitors.md) and [edit history](../../packages/capability-host/README.md#local-edit-history).
