# Automatic private team qualification

Local checks on macOS, Python 3.11, 31 December 2026. Run from the Core root
with the workspace test dependencies installed.

```sh
python -m pytest -q tests/public/{test_private_teams,test_team_runtime_delegation,test_team_model_catalog_delegation,test_runtime_effects,test_workroom,test_personal_learning,test_personal_procedures,test_history_reminders,test_capability_decisions}.py
```

270 tests and 15 subtests passed. The 66 private team cases include
repeated submission, same-session execution, cancellation, withheld and
stale data, file and real catalog reads in a single team, changed executors,
revoked policy, rejection of effect declarations, malformed tables, duplicate
names, opt-out, versioned settings and ambiguous reader topics. Fixture models
are used in this suite. The catalog test uses a real local TSV file and the
private workspace uses SQLite. No production service was queried.

The first automatic implementation waited for a second top-level run in its
own session. The native session lock prevented progress. The admitted turn
now owns its children. The automatic reader also rechecks policy without
recursively invoking its own publication guard. Earlier topic tests caught
incorrect string escaping. The final run includes those regressions.

In a separate signed HTTP experiment with local Qwen3 1.7B, a single filtered
file returned 5 without inference. The initial multi-source synthesis repeated
5 and 7 instead of adding them. After removing duplicated evidence, the result
and independent check both gave 12 in six total calls. This is a narrow
integration check. Consult the product qualification for paired comparisons
and the tagged workflow for the complete installed engine test result.

Read [the operating contract](../releases/v1.2.12.md) before registering
readers. The executor and its data retention policy remain trusted. An older
private result may already have been delivered before a source changes.

A preflight against ten new synthetic cases exposed a calculation defect
before release. Each source must be summed in full before computing the
absolute difference. A second issue affected a question followed by a format
clause. Both have dedicated regression tests. The counts above include them.

A small model repeated the first subtotal when reviewing a multi-operand
expression. In the revised coordinator a failed numerical join can use
the exact calculator on previously reviewed subtotals for its one retry.
The activity history records this choice. The original source calculation
still checks the final value. A document worker extracts facts from its
own source and a source reviewer must still give an exact PASS.
