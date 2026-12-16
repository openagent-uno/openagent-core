# Approved MCP installations with PostgreSQL

Install `openagent-instances[postgres]` and provide a SQLAlchemy async
PostgreSQL engine. Use the existing pool and one stable 32-byte secret
from secure host storage. Losing or changing this key makes bearer tokens
unreadable. Reconnect affected installations after rotation. Back up the
key separately from the database.

```python
from openagent_instances.postgres_mcp import PostgresMCPRegistry, mount_mcp_routes

sources = PostgresMCPRegistry(engine, key, resolve=resolve)
await sources.prepare()
catalog.register("external", sources, sources, target_label="External tools",
                 network_egress="remote")
mount_mcp_routes(app, "/sources", sources, authorize=authorize)
```

The two async callbacks resolve the same opaque logical instance key.
`resolve(context)` checks the live identity, audience, delegation and caller
permissions for this turn and returns the key or None. The host catalog
also controls discovery, invocation and publication. `authorize(request,
operation, digest, ident)` authenticates a management request, checks its
permission and returns the key or raises PermissionError. Its digest is the
hex SHA-256 of the raw request body. Bind any proxy mandate to that digest,
the operation and the installation ID. The callbacks may run multiple times.
Scope the key across all products and identities sharing the database.
Require explicit consent for external data sharing before selecting tools.

| Request | Operation | Result |
| --- | --- | --- |
| GET /sources | list | Current installations and selected tools |
| POST /sources/inspect | inspect | Tool names, descriptions and digest for the supplied HTTPS url and optional token |
| POST /sources | install | A new installation after validating the same url, optional token, name, enabled_tools and digest |
| DELETE /sources/{id} | remove | Idempotent removal inside the verified instance |

Only send credentials in the token field over a confidential transport.
Exclude body logging and caching. Management responses omit credentials.
Each installation has an immutable random revision and is removed before
replacement. Review tool descriptions as untrusted data and account for
write operations. A published name does not authorize an operation.
Catalog discovery uses the selected stored schemas locally. The remote
catalog, revision and permissions are checked again for actual use.
Remove all installations during instance deletion with
`await sources.erase(key, connection=connection)` in the host transaction.

Run `tests/test_postgres_mcp.py` with `OPENAGENT_INSTANCES_TEST_DSN`
pointing to an isolated PostgreSQL database. The tests exercise setup,
HTTP management, credential isolation, repeated names and revocation
against PostgreSQL with a controlled MCP transport.

When authorization reads from the registry's SQL pool, pass
`authorize_locked=authorize_in_transaction` to `mount_mcp_routes`. This
callback receives the four usual arguments followed by the active connection.
Reuse that connection for the final check to avoid a second pool checkout.
Erase and install take the same transaction lock. Revoke the host identity
before permitting any new installation following erasure.

Each instance can have up to eight installations and each installation can
select up to 24 tools. A changed catalog or name conflict returns HTTP 409
and a JSON error. Inspection and use support public HTTPS Streamable HTTP
and an optional bearer token. Model discovery excludes app-only tools.
Inspecting does not approve tools. No transport stays open between requests.
Provider mutations that completed before revocation cannot be reversed by
discarding the response. Never retry an ambiguous write automatically.
