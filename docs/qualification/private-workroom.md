# Private workspace qualification

Local development evidence on macOS and Python 3.11.9, based on Core
`d1436ee3`. The [host contract](../private-workroom.md) is opt-in. The
local build identifier `1.2.11+cycle3` belongs to disposable QA packaging.
Stable package versions and dependency hashes are unchanged.

## Tested boundaries

| Area | Coverage |
| --- | --- |
| Private learning | Separate users, private turns, repeated demonstrations, resumable history, fixed procedure precedence, pause, deletion with a source chat, rejected edits, duplicate signals, feedback, pinning and undo |
| Analysis | Dependency barriers, parallel execution, distinct model sessions, reviewer failure, retries, expired leases, charge before dispatch, budget exhaustion and revocation during generation |
| Briefing | Due time, recurrence, acknowledgement, changes, paused learning, conversational reminders and cross-user visibility |
| Files | Version retention, file names, byte limits, stale revisions, preview, restore, deletion and change signals |

Run `python -m pytest -q tests/public/test_workroom.py tests/public/test_personal_learning.py tests/public/test_personal_procedures.py tests/public/test_history_reminders.py packages/capability-host/tests/test_file_history.py`
from a checkout with the workspace test dependencies. The capability host
suite tests its native history path separately from private text copies.

The broad run during development covered public and prompt tests plus
the capability host, SQL artifacts and instances. It recorded 2,877 passes,
44 skips, 523 passing subtests and one failure. The live gateway TypeScript
SDK test lacked its local compiler. Installing the locked SDK dependencies
and rerunning that suite gave 9 passes including the failing case. Its
Node suite passed 17 tests. Optional services and platform cases remain
unqualified where skipped. The broad run preceded final refinements.

After the final extraction change, 135 tests passed against locally
installed wheels. This set combines workspace, personal learning, procedure
and history reminder tests with signed host gateway tests. The local Core
wheel SHA-256 is `036aadb1e4be528ff364531a5ba198dafd51127d3846c7139af86910c2aaa81b`.

## Limits

Real local inference exposed a truncated draft with a fixed two-element
format example. The editor now sizes the example to the input, screens for
truncated output and rejects a literal copy of the format. Punctuation is
an approximation. A sentence may contain multiple actions or a date with
periods. Users must review meaning and completeness before approval.
Analysis roles have separate contexts and may share the same model.
A matching recalculation is evidence only for the specific calculation.
There is no provider diversity or general correctness guarantee.
