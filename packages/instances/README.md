# Logical runtime instances

A host maps a verified request to one opaque storage key. The caller still
provides an authorized `ExecutionContext` on every operation. Two people can
share one key. One person can also be authorized to use several keys.

Install the optional `openagent-instances` wheel from the Core release manifest
or build it independently with `uv build --wheel` in this
directory. The pool uses Python 3.11+ and the standard library. Install the
engine and selected storage drivers separately. For a remote tool source,
see [approved HTTP installations](POSTGRES_MCP.md).

## One composition per active key

The host supplies an async context manager. It selects the module profile,
mounts storage, constructs the runtime and releases everything it owns in
reverse order. Use immutable IDs from trusted records. Never turn arbitrary
request strings into filesystem paths, SQL identifiers or access decisions.

```python
from contextlib import asynccontextmanager
from openagent_instances import InstancePool

@asynccontextmanager
async def compose(key):
    async with resources.open_for(key) as bound:
        runtime = bound.create_runtime()
        try:
            await runtime.start()
            yield runtime
        finally:
            await runtime.close()

async def handle(pool, request, context):
    key = await directory.authorized_key(context)
    async with pool.acquire(key) as runtime:
        await runtime.submit(request, context)
        return await runtime.wait(request.run_id, context)

async def serve():
    async with InstancePool(compose, capacity=32, idle_seconds=90) as pool:
        await serve_requests_and_jobs(pool)
```

Here `resources`, `directory` and `serve_requests_and_jobs` belong to the host.
The factory sees only the key. It runs on a clean context in a single owner
task so request credentials do not leak into shared resources. Multiple leases
for the same key share startup and the live instance. Keep the lease through
stream completion, tool calls and publication. Apply a host deadline while
waiting for capacity. The least recently idle entry drains first. No active
entry is evicted. A failed close quarantines that key until the worker is
replaced. Invalidate changed configuration from outside the affected lease
with `await pool.invalidate(key)`. Revoke permissions immediately at the
authorizer, independently of draining and cache expiry.

For a shared scheduler, claim a durable job once and use
`await pool.dispatch(job, resolve=authorized_job_key, run=execute_claim)`.
The two async callbacks take a job and a runtime plus job, respectively.
Resolution runs before and after acquisition. The callback must check the
original owner, current grants and claim generation. A changed key fails
before execution. Keep the claim alive until publication. The host owns
acknowledgement, partition routing and cross-process fencing. The pool
coordinates a single event loop. It never retries a side effect or creates a
polling loop per key.

## Storage boundaries

| Resource | Binding at composition |
| --- | --- |
| Sessions, runs, messages, operations and child runs | A scoped store and current authorization for each reader |
| Vault, search, skills, files and generated artifacts | Separate roots or a scoped object repository, including indexes and byte reads |
| Tasks, workflows, events and webhooks | Instance-owned definitions, deduplication records, trigger secrets and job claims |
| Providers, models, settings, budgets and MCPs | Private catalog and credentials where identifiers are local |
| Portable answers | Stored selection plus current reader policy on events and final answers |

An SQLite store with local names requires separate databases. Sharing a
database engine is safe only when each participating repository supports the
corresponding partition or separate schema. Keep existing stateless workers
and their shared connection pools where native repositories already enforce
that boundary. A module with an unpartitioned table needs a private store.
Changing the execution context alone does not partition that table.

## Verification

From the repository root with engine, SQLite, SQL artifacts, scheduler,
workflow and MCP dependencies available, add `packages/instances/src` and
`packages/artifacts-sql/src` to the Python path and run
`python -m pytest packages/instances/tests`. Supply an isolated
`OPENAGENT_INSTANCES_TEST_DSN` in SQLAlchemy async PostgreSQL URL form for
registry tests. They create and remove test-owned rows.

The suite exercises concurrent cold starts, cancellation, serial eviction,
reopen after shutdown, same-name definitions and overlapping IDs. It executes
real local workflows, timer and webhook deliveries, child operations, vault
search, file reads and response replay. Remote schemas and credentials use a
controlled transport in automated tests. It does not certify throughput,
multi-process fencing or arbitrary shared storage layouts.
