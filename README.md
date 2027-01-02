<!-- Concrete host labels in this historical record are anonymized; original bytes and hashes are retained in the protected operator audit. -->
# OpenAgent core

[Core 1.2.29](docs/releases/v1.2.29.md) adds verified artifact delivery and task-specific guidance.

[Core 1.2.28](docs/releases/v1.2.28.md) adds host verification for ephemeral turns and checks shell receipts before reporting.

[Core 1.2.27](docs/releases/v1.2.27.md) makes notes saved by a file tool visible to the next vault search.

[Core 1.2.26](docs/releases/v1.2.26.md) gives foreground requests priority over memory reviews and supports optional local prefix warming.

[Core 1.2.25](docs/releases/v1.2.25.md) introduced deferred memory review.
A turn of a stream session answers first; what it taught is saved afterwards
by a [memory review](docs/memory-review.md) that runs when the agent is idle.
Core 1.2.23 fixed a close of the store that never returned when it was
cancelled midway, a defect of 1.2.22.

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
with host-owned settings and catalogs. Use version `1.2.25` of Core, Gateway,
the Python SDK and any SQLite, PostgreSQL or MongoDB adapter you select.
Optional modules retain independent versions. See the [module contract](docs/modules-v1.1.md)
and [acceptance ledger](docs/migration/implementation.md) for integration details.

Public architecture and product installation guides are published at
[openagent.uno](https://openagent.uno/guide/architecture). Download the exact
Core wheel set and manifest from
[`v1.2.25`](https://github.com/openagent-uno/openagent-core/releases/tag/v1.2.25).

```sh
pip install --no-index --find-links /path/to/verified-wheelhouse \
  openagent-core==1.2.25 openagent-storage-sqlite==1.2.25
# Include the extras' third-party dependencies in the verified wheelhouse.
pip install --no-index --find-links /path/to/verified-wheelhouse \
  'openagent-core[engine,providers,modules,retrieval]==1.2.25'
```

Packages shown above are independent distribution names. Hosts pin exact wheel
versions and build their own worker images; they never need a standalone
OpenAgent server release or a source checkout at runtime.

The optional [explicit subscription custody host](docs/subscriptions.md#explicit-shared-custody-http-host-beta136) shares rotating accounts through Core-owned protocols without embedding a standalone proxy.
