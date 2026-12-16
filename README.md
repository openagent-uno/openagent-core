<!-- Concrete host labels in this historical record are anonymized; original bytes and hashes are retained in the protected operator audit. -->
# OpenAgent core

[Core 1.2.0 beta 10](docs/releases/v1.2.0-beta.10.md) supports verified file-only
final answers and pins the release qualification images.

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
with host-owned settings and catalogs in Core 1.2.0 beta 1.

The [Core 1.2.0 beta 5 candidate](docs/releases/v1.2.0-beta.5.md) preserves
literal brackets in verified source credits in final answers and replay.

The [Core 1.2.0 beta 4 release](docs/releases/v1.2.0-beta.4.md) keeps
required source credits in final answers and replay and adds a host hook to
reauthorize the exact read before completion.

The [Core 1.2.0 beta 2 release](docs/releases/v1.2.0-beta.2.md) adds an
opt-in Gateway and a shared callback for private decisions inside already-admitted tool invocations.

The stable `1.1.0` cohort aligns Core, the gateway, the SQLite and PostgreSQL
stores, and the Python SDK. See [the release notes](docs/releases/v1.1.0.md)
for the included runtime changes. Optional modules retain independent versions.

The `1.1.0b36` kernel, SQLite adapter, gateway and SDK add bounded completion
repair when an authenticated send-file call is omitted from the terminal reply.
The same model must author the exact markers; publication and recipient checks
remain in force. Beta29 confines final-answer media to exact markers authored
in the attested final message, preserving input/tool previews only in the full
transcript. Observed terminal background results no longer reopen the model
loop; unobserved reminders request a complete answer to the original task.
Beta28 isolates the audio worker protocol from vendor
asynchronous/shutdown logging. Beta27 adds authoritative completed-run final answers alongside
the unchanged full transcript; see [the contract](docs/final-answer.md).
Beta24 added canonical original-input history and explicit
host-authorized output attachment delivery to the beta23 previews/delegation
contract. Deterministic source tests are recorded separately from live
provider/product qualification, which remains owned by the embedding host.
The module compatibility and full-profile packages are `1.1.0b11`. See the
[documentation](docs/README.md), [module contract](docs/modules-v1.1.md), and
[acceptance ledger](docs/migration/implementation.md) for verified behavior and
the boundaries that still require product-specific qualification.

Public architecture and product installation guides are published at
[openagent.uno](https://openagent.uno/guide/architecture). Download the exact
Core wheel set and manifest from
[`v1.1.0`](https://github.com/openagent-uno/openagent-core/releases/tag/v1.1.0).

```sh
pip install --no-index --find-links /path/to/verified-wheelhouse \
  openagent-core==1.1.0 openagent-storage-sqlite==1.1.0
# Include the extras' third-party dependencies in the verified wheelhouse.
pip install --no-index --find-links /path/to/verified-wheelhouse \
  'openagent-core[engine,providers,modules,retrieval]==1.1.0'
```

Packages shown above are independent distribution names. Hosts pin exact wheel
versions and build their own worker images; they never need a standalone
OpenAgent server release or a source checkout at runtime.

The optional [explicit subscription custody host](docs/subscriptions.md#explicit-shared-custody-http-host-beta136) shares rotating accounts through Core-owned protocols without embedding a standalone proxy.
