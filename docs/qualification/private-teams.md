# Automatic teams and answer fidelity

This local development build follows `edd6d926`. The [private workroom contract](../private-workroom.md) defines the opt-in boundary. The stable package version is unchanged.

## Runtime checks

From the repository root with the workspace test dependencies installed, run

```sh
python -m pytest -q tests/public/{test_private_teams,test_team_runtime_delegation,test_team_model_catalog_delegation,test_runtime_effects,test_workroom,test_personal_learning,test_personal_procedures,test_history_reminders}.py
```

All 192 tests and seven subtests passed on Python 3.11.9. The original streamed cancellation test timed out before child admission during a cold import. Preparing the provider fixture before submission preserved its three-second deadlines for child startup and cancellation. The final run included this test.

The 17 private-team cases cover actual Runtime admission, isolated child sessions, overlapping branches, unlocking only ready successors, invalid and cyclic proposals, quota exhaustion, reviewer disagreement, reassignment, denied delegation, registration forgery, a changed model route, live permission loss, duplicate submission, concurrent resume, stale owners, partition boundaries and source removal. Their provider responses are deterministic fixtures. Paused and interrupted states were exercised against persisted data. An operating system crash was not injected.

The method tests preserve original steps, both outcomes of a simple absent-field rule and explicit output requirements. The summary checks cover changed dates and omitted subjects. The report hint uses only current input and never reads a paused preference store.

## Packaging and boundaries

The locally built `openagent-core==1.2.11+precision` wheel has SHA-256 `2c829ba9f0cf9eb5cecb3ac3263a083ac5eda6351e701c2e3500615858360a67`. It includes the coordinator, private store changes and answer handling. Product-side qualification uses this wheel with a matching host and two real quantized models.

The schedule runs within one server executor. Concurrent tasks can serialize at the provider. A reviewer can agree with an incorrect result. The host must enforce isolation, limit costs and prevent generation from using tools. Neither cross-host dispatch nor a distinct model per role has been qualified.
