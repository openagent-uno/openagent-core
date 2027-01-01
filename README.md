<!-- Concrete host labels in this historical record are anonymized; original bytes and hashes are retained in the protected operator audit. -->
# OpenAgent core

[Core 1.2.21](docs/releases/v1.2.21.md) is the stable embedding release.
It removes waits around the model: the next message no longer waits for the
context measurement of the previous turn, and a host can load what the first
turn needs before a chat arrives.

Read [agnostic architecture](docs/AGNOSTICISM.md), [components](docs/COMPONENTS.md)
and [usage](docs/USAGE.md) before integration or development.

OpenAgent is an embeddable Python agent runtime. The minimum package exposes
identity, authorization, capability, prompt, lifecycle, and durable run contracts
without installing the standalone product or computer tools.

The optional engine preserves OpenAgent's agent algorithms and memory vault.
Products supply authentication, system instructions, resources, tools, and policy.
An embedding host builds its own worker and sandbox from pinned Core packages; the
standalone app/CLI/server are maintained in the `openagent` product monorepo.

Embedding hosts can compose [MongoDB runtime and document storage](docs/mongodb-storage.md)
with host-owned settings and catalogs. Use version `1.2.21` of Core, Gateway,
the Python SDK and any SQLite, PostgreSQL or MongoDB adapter you select.
Optional modules retain independent versions. See the [module contract](docs/modules-v1.1.md)
and [acceptance ledger](docs/migration/implementation.md) for integration details.

Public architecture and product installation guides are published at
[openagent.uno](https://openagent.uno/guide/architecture). Download the exact
Core wheel set and manifest from
[`v1.2.21`](https://github.com/openagent-uno/openagent-core/releases/tag/v1.2.21).

```sh
pip install --no-index --find-links /path/to/verified-wheelhouse \
  openagent-core==1.2.21 openagent-storage-sqlite==1.2.21
# Include the extras' third-party dependencies in the verified wheelhouse.
pip install --no-index --find-links /path/to/verified-wheelhouse \
  'openagent-core[engine,providers,modules,retrieval]==1.2.21'
```

Packages shown above are independent distribution names. Hosts pin exact wheel
versions and build their own worker images; they never need a standalone
OpenAgent server release or a source checkout at runtime.

The optional [explicit subscription custody host](docs/subscriptions.md#explicit-shared-custody-http-host-beta136) shares rotating accounts through Core-owned protocols without embedding a standalone proxy.
