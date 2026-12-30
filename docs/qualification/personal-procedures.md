# Local qualification of private procedures

This development build extends [the first cycle](personal-learning-and-automation.md)
on Core `75335dca`. No release tag or host adoption is implied.

## Installed engine

The test environment used Python 3.11.9, the pinned build backends, Core and
its optional packages, the audio extra, and local Tools providers from
`c4058ba`. All 510 Python files under `openagent_core` matched the installed
package byte for byte. `uv pip check` found no conflicts. The TypeScript SDK
used its lockfile and passed all 17 tests.

The installed focused run passed 190 tests. It exercised the real executor,
SQLite, authorized run replay, a local capability source and a deterministic
model. No real user conversations, external providers or paid models were
used. Model adherence to an injected checklist is outside this test.

| Area | Passed |
| --- | ---: |
| Procedures, including bilingual examples, edits, confirmations, session purge, concurrency, failures and negative controls | 51 |
| Scalar preferences | 26 |
| Skill review integration and workflow | 19 |
| Goal checks, continuation and restart | 44 |
| Scheduled monitors | 7 |
| Memory access | 5 |
| Prompt contracts | 25 |
| Capability host and file history | 13 |

In the tool demonstration a real registered source performed two serial
reads. No checklist existed before the user confirmed the result. A new
session received only the two approved step descriptions. Invocation
arguments and returned record data were absent. Denying replay prevented
adoption. A separate live permission change blocked publication after the
model had received the checklist.

## Upgrade exercise

A separate Python process loaded the unmodified runtime from `75335dca`
and initialized a fresh SQLite memory database. It added one titled
conversation, an hourly task targeting that conversation and an active goal
with one of three continuations used. Two successive processes opened the
same database using the installed candidate. Each checked the title, task
name and prompt, goal objective, budget and used count. The first stored
a report procedure and the second verified all three ordered steps remained.
SQLite integrity and foreign key checks passed after each process.

## Reproduce focused checks

In the installed environment, clear source path overrides and run the
following from the repository root.

```sh
PYTHONPATH= python -m pytest -o pythonpath= -q \
  tests/public/test_personal_procedures.py tests/public/test_personal_learning.py \
  tests/public/test_review_integration.py tests/public/test_review_workflow.py \
  tests/public/test_verified_goals.py tests/public/test_task_monitor.py \
  tests/public/test_session_goal.py tests/public/test_session_goal_restart.py \
  tests/public/test_memory_access.py packages/capability-host/tests tests/prompts
```

## Broader regression coverage

The broader suite ran in two groups with separate databases on a local
PostgreSQL 17 cluster listening on a private Unix socket. It included
`tests/public`, `tests/prompts`, and the instances, capability host and SQL
artifacts packages. This run began before the final phrasing, question and
nested result refinements. The 190-case installed check above covered the
final learning package. A separate 146-case run against that package
covered learning, skill review, diagnostics, audio and durable operations
together. All 146 passed.

Three issues in the first group were checked again in that combined run.

- A cold audio worker exceeded a fixture deadline during the first HTTP
  fallback. All 18 audio cases passed twice on retry with no changes to
  the worker or the deadline.
- The diagnostic test's synthetic marker was present in the temporary
  installation directory name recorded by Python's logger. Renaming that
  environment resolved the failure with the same package and assertions.
- A readiness test observed segment one because the 150 ms retry window
  elapsed before it could inspect segment zero. The test now uses the
  runner's injected clock, checks one millisecond before and after the
  persisted deadline, and still requires one submission. It passed five
  consecutive repetitions. Runtime timing was unchanged.

Across the grouped runs, 2,821 distinct Python cases passed and 43 were
skipped out of 2,864 collected. One MongoDB module was skipped before
collection. These counts use the final result per case and omit subtests.
The second broad group passed 1,707 cases without a failure. Four PostgreSQL
text retrieval checks skipped with the C locale passed on a separate local
UTF-8 database with `en_US.UTF-8`. Remaining exclusions include optional
MongoDB, S3, Chrome sidecar, virtual machine and old reader fixtures, plus
tests specific to a different storage implementation or transport. This is
local regression evidence. It does not qualify a production deployment.
