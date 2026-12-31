# Private document reasoning checks

Run the following checks from the Core root with Python 3.11 and the engine
test dependencies.

```sh
python -m pytest -q tests/public/{test_private_teams,test_document_reasoning,test_team_runtime_delegation,test_team_model_catalog_delegation,test_runtime_effects,test_workroom,test_personal_learning,test_personal_procedures,test_history_reminders,test_capability_decisions}.py
```

The document tests include permutations, 120 generated comparisons against
an independent decimal calculation, mixed units, duplicate labels, omitted
facts, ambiguous dates, ties, conflicting answers and malformed references.
The runtime tests cover registered child sessions, unchanged call budgets,
isolation, withheld guesses, review of complete texts and an incorrect
unanimous answer followed by a separate check of the calculation.

These are local tests with scripted model responses. For paired real-model
trials see the [product report](https://github.com/openagent-uno/openagent/blob/main/docs/qualification/document-reasoning.md).
