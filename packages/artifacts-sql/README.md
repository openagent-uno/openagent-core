# Private SQL session files 0.1.0

This optional Core storage package publishes small output files in a private
PostgreSQL schema or SQLite database. It uses Core 1.2.0b4 for admission,
scoped content addresses, the attachment index, final answers and integrity
checks. Index and file chunks use one transaction. No object storage or
filesystem path is needed.

The local qualification cohort uses version `0.1.1.dev1` with the exact
Core `1.2.0b5+vault.1` pin. This cohort is reserved for isolated verification.
The installation descriptions for release 0.1.0 remain below.

## Install and initialize

Build from this directory with `uv build --wheel`. Install the pinned Core
wheel with engine dependencies, the selected async SQLAlchemy driver and
`openagent_artifacts_sql-0.1.0-py3-none-any.whl`. This package has an
independent release cycle from the main engine wheel cohort.

```python
from openagent_artifacts_sql import SqlSessionFiles
from openagent_core.runtime import ServiceRegistry

files = SqlSessionFiles(engine, policy, schema="private_outputs")
await files.initialize()
registry = ServiceRegistry({"attachments.publisher": files})
```

Use a dedicated host-owned PostgreSQL schema created before initialization.
Omit the schema for SQLite or an engine with a dedicated default namespace.
Serialize initial provisioning. The package creates `oa_session_artifacts`
and `oa_session_file_chunks` and their indexes. Select a private schema for
this publisher only. The output limit defaults to 10 MiB and can be lowered
via `max_bytes`. The default `chunk_bytes` is 1 MiB. Include the authorizer's
concurrent queries when sizing the connection pool. Keep ingress uploads in
a separate store.

Register the publisher on the runtime processing the request. Core's model
tool dispatcher accepts an explicit, authorized file resource, validates the
published size and SHA-256, and replaces its binary payload with a session
file reference. The assistant must select that reference in its final answer.
A prepared file alone does not establish delivery.

## Download and removal

Bind the request to a trusted execution context. Authorize the live session,
run and audience on every download. Core checks `run.read`, `run.replay`,
`artifact.read` and `artifact.publish` on the session. Publication also
requires `run.publish`, `artifact.write`, `session.read` and the normal tool
permissions.

```python
file = await files.read_final_attachment(runtime, context, run_id, artifact_id)
```

Use `file.content`, `file.mime_type` and `file.filename` in the authenticated
response. Serve downloads privately with caching disabled and content type
sniffing disabled. Treat the filename as untrusted when encoding headers.
Handle missing or denied reads without exposing file existence. The helper
checks the selected file against the completed answer, its producing run,
metadata, session and verified bytes. It repeats the check before release.
Never accept an arbitrary file URL or marker as authorization.

For tenant removal, revoke access and stop all writers for that tenant first.
Invoke `await files.erase_tenant(tenant_id, connection=connection)` from the
host's privileged deletion transaction on the same database. The optional
SQLAlchemy AsyncConnection must have an active transaction. Without it the
publisher owns the transaction. Keep this lifecycle hook out of agent tools.

## Qualification

On 2026-12-14, the four tests passed on both SQLite in memory and an isolated
PostgreSQL 17.9 instance with separate private schemas. Tests used Python
3.11, Core and SQLite storage 1.2.0b4, the real AgentExecutor and a scripted
model. They cover attachment selection, session, run and audience boundaries,
revocation, corrupt chunks, deduplication, rollback and tenant erasure.

With the installed wheel and `openagent-storage-sqlite==1.2.0b4` available,
run `python -m unittest discover -s tests`. For PostgreSQL, set
`OPENAGENT_TEST_ARTIFACT_SQL_URL` to the async URL of a disposable test
database where the runner can create and drop its own random test schemas.
