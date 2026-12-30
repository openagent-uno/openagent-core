# Contextual procedure qualification

Development run based on Core `a9c6ad52`. This is local evidence for the
[private procedure contract](../procedure-lifecycle.md). It does not publish
a package or attest that a host has adopted the new contract.

## Runtime cases

Python 3.11.9, a deterministic recording model, the real AgentExecutor and
a SQLite runtime store exercise private turns without a paid model or live
customer data. The observed outputs are saved state, rendered instructions,
tool invocations and runtime status. Model adherence to the instructions
requires separate qualification with the selected provider.

A separate replay exercised 21 turns in four synthetic accounts. The
post-change assertions covered the following cases.

| Scenario | Observed result |
| --- | --- |
| General report plus a sales-specific method | The sales prompt received totals and changes. The marketing prompt retained collection and table. |
| Two topics, a temporary override or another user | No saved checklist was selected. |
| Check whether a reply exists before drafting | The prompt retained history, the reply check and the draft in that order. |
| Two failed inferences followed by a fresh chat | Neither failure produced a method. The new prompt had no learned checklist. |
| Approval without a recognized plan or attested reads | No invented procedure appeared. |

Tests in `tests/public/test_personal_procedures.py` also cover cancellation,
duplicate result receipts, actual capability reads, project and tenant
isolation, subsequent corrections, proposal rejection, permission changes,
unavailable facts, old revisions, document edits and deletion. The host
management tests use the same policy and revision fences as the chat
commands. The dormant-method check ages a fixture to exercise a review
signal without deleting it.

## Upgrade across processes

A process using unmodified `a9c6ad52` created an active report procedure, a
single unverified support example and a personal learning pause. A second
process opened the same database, confirmed the pause, resumed learning and
supplied one verified example. The old candidate did not corroborate it.
A second independent receipt promoted the procedure. After adding a sales
variant, a third process reopened the database and verified all three
procedures. SQLite integrity and foreign key checks passed at each stage.
Only disposable local databases were used.

## Reproduction

Use an isolated installation, the [qualification setup](../USAGE.md#reproducible-engine-qualification)
and the independent filesystem and editor providers for the optional file
history tests. Run the following in a checkout matching the installed
candidate.

~~~sh
PYTHONPATH= python -m pytest -o pythonpath= -q \
  tests/public/test_personal_procedures.py tests/public/test_personal_learning.py \
  tests/public/test_review_integration.py tests/public/test_review_workflow.py \
  tests/public/test_verified_goals.py tests/public/test_task_monitor.py \
  tests/public/test_session_goal.py tests/public/test_session_goal_restart.py \
  tests/public/test_memory_access.py packages/capability-host/tests tests/prompts \
  tests/public/test_mcp_catalog_refresh.py tests/public/test_mcp_dead_session_reconnect.py \
  tests/public/test_mcp_incremental_reload.py tests/public/test_mcp_initial_timeout.py
~~~

## Results

The installed candidate used the repository's build backend constraints
and local provider packages from Tools `c4058bad`. All 513 Core Python
files matched their source bytes and the isolated environment passed
`uv pip check`. All 262 cases in the focused command above passed,
including 68 private procedure and 26 preference cases. The locked
TypeScript SDK passed 17 tests.

For the wider regression run, two separate databases on a disposable
local PostgreSQL 17 cluster used UTF-8 and a private Unix socket. The two
groups covered `tests/public`, `tests/prompts`, instances, capability host
and SQL artifacts. This run used an intermediate build. Subsequent
changes to proposal review, conversation replay, qualifier recognition,
feedback, source retention and the management API were exercised by the
installed focused suite. The full suite was not repeated for each edit.

The first pass across both groups recorded 2,824 passes, four failures
and 45 skips. The initial environment lacked the optional editor
provider. The focused run included it and passed the file history case.
Other skips include the MongoDB replica set, S3, a Chrome sidecar,
sealed virtual machines, platform-specific tests, old readers and
backend-specific cases. One MongoDB module was skipped before collection.

Four time-sensitive tests initially failed. Three involve process startup
with a 250 ms test deadline. The fourth expected three attempts in a 250 ms
polling window and observed two. The polling case passed on rerun.
The two timed MCP suites remained intermittent. In a separate comparison
of six unchanged cases using the same interpreter and dependencies, two
MCP tests failed on `a9c6ad52` and five on the candidate. The three
additional cases reported extra initialize attempts after startup timeouts
and also passed in a separate run of the same installed candidate. The
machine was under heavy load. This result cannot rule out a timing
regression. No handshake timeout or assertion was relaxed.

Across the grouped run and the later focused and timing runs, the latest
pytest result per distinct case was 2,833 passes, 44 skips and five
failures. Subtests are excluded. This is not a clean release qualification.

A separate control ran the same six tests through standard-library
`unittest` in reverse build order. The candidate passed five of six and
the earlier build passed four of six. Both observed a missing startup
retry during foreground reconnect. These results are recorded separately
from the pytest counts.
