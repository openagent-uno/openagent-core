# Logical instance qualification

Local source verification on 16 December 2026. The independently built
`openagent-instances` 0.1.0 wheel had SHA-256
`6aabd88780b0544efd0fffb1f4a8345cc6fc1802c85435b51486d134da530391`.
The runtime changes to catalog references, connection withdrawal and replay
live in the engine source. They require an engine update independently of
installing the optional wheel.

## Reproduction

Use the engine test dependencies and the module paths in
[the package guide](../packages/instances/README.md). Use temporary databases
for these checks. The PostgreSQL registry suite needs a SQLAlchemy URL in
`OPENAGENT_INSTANCES_TEST_DSN`.

```sh
python -m pytest packages/instances/tests
python -m pytest tests/public/test_mcp_catalog.py tests/public/test_response_ui.py \
  tests/public/test_response_journal_replay.py tests/public/test_legacy_response_policy.py \
  tests/public/test_final_answer.py tests/public/test_final_answer_media_scope.py
```

The combined run passed 87 tests and 80 subtests. The instance suite passed
all 21 tests against the wheel, including the following cases.

| Boundary | Exercised path |
| --- | --- |
| Runtime lifecycle | Concurrent first use, cancellation of one borrower, abandoned opening, idle eviction, draining, teardown failure and a fresh worker |
| Durable state | Two roots with overlapping run IDs, same named models, providers, MCPs, settings, budgets, skill and vault entries |
| Background work | Claimed jobs, due timers, authenticated webhook ingress, delivery deduplication, workflow execution and child runs |
| Attachments and responses | Independent SQL file repositories, equal artifact IDs, reader policy changes, final selection and ordered stream replay |
| Remote MCP | Two instances sharing one PostgreSQL table, encrypted credentials, tool selection, catalog changes, withdrawal, and concurrent install and erasure |

A separate read-only public HTTPS probe discovered three tools, denied an
unauthorized request and used one approved search tool. A synthetic pool
exercise acquired 30,000 leases across 10,000 distinct keys in batches of
300. A capacity of 32 held the peak at 32 open resources. All 10,000 opened
resources closed. The exercise measured lifecycle bounds with a lightweight
factory. It gives no model throughput or production capacity guarantee.

The automated tests use deterministic model responses. A local event loop
cannot prove distributed fencing or storage ownership across replicas.
Hosts must verify their own authentication, resource mapping and job claims.
