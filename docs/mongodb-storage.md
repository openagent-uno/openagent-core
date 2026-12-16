# MongoDB storage for embedded OpenAgent

An embedding host chooses the runtime ledger, document vault and settings
independently. `MongoRuntimeStore` owns sessions, transcripts, runs, events and
tool intents. `MongoDocumentVault` owns Markdown notes, links and revisions.
Each adapter takes a database from a host-owned PyMongo `AsyncMongoClient`.
They can use the same database, different databases or separate replica sets.

The first release supports new embedded deployments and is qualified on
MongoDB Community 8.0 in replica-set mode. Install the matching
`openagent-storage-mongodb` wheel alongside Core. For the vault, install its
`vault` extra for the Markdown parser. The composition below also uses the
`openagent-module-vault`, `openagent-module-models` and `openagent-module-sessions`
wheels from the release manifest. Use `openagent-gateway` for HTTP clients.
The Python and TypeScript SDKs use the existing gateway routes and wire types.

## Compose a host

This fragment assumes that the host already provides an authenticated
authorizer, a verified vault-space resolver, an `AgentExecutor` and the catalog
services. Provision service credentials and indexes in dedicated databases.
The MongoDB client and its connection URI belong to the host. The
`run_gateway` callback serves this already-started runtime until shutdown.
Build its app with `create_app(..., manage_lifecycle=False)` and the host's
context resolver. Set `resolve_personal_context` to expose SDK session and
memory browsing.

```python
import os

from pymongo import AsyncMongoClient

from openagent_core import (
    CredentialResolver, DocumentVault, ModelCatalog, ModelCatalogManagement,
    ModuleCatalog, ModuleConfig, Runtime, RuntimeProfile, RuntimeServices,
    RuntimeSettings, ServiceRegistry,
)
from openagent_module_models import descriptor as models
from openagent_module_sessions import descriptor as sessions
from openagent_module_vault import descriptor as vault_module
from openagent_storage_mongodb import MongoDocumentVault, MongoRuntimeStore


async def serve(executor, authorizer, resolve_space, model_catalog, model_writes, credentials, run_gateway):
    async with AsyncMongoClient(os.environ["OPENAGENT_MONGODB_URI"]) as mongo:
        runtime_store = MongoRuntimeStore(mongo["agent_sessions"], agent_id="agent")
        vault = MongoDocumentVault(mongo["agent_memory"], authorizer, resolve_space)
        await vault.initialize()
        registry = ServiceRegistry({
            DocumentVault: vault,
            ModelCatalog: model_catalog,
            ModelCatalogManagement: model_writes,
            CredentialResolver: credentials,
        })
        profile = RuntimeProfile(1, {
            "sessions": ModuleConfig(frozenset({"service", "host_api"})),
            "vault": ModuleConfig(frozenset({"service", "agent_tools", "host_api"}), {"backend": "documents"}),
            "models": ModuleConfig(frozenset({"service", "agent_tools"}), {"backend": "host"}),
        })
        runtime = Runtime(
            RuntimeSettings("agent"), RuntimeServices(runtime_store, executor, authorizer, registry=registry),
            profile=profile, module_catalog=ModuleCatalog((sessions, vault_module, models)),
            modules=(executor,),
        )
        await runtime.start()
        try:
            await run_gateway(runtime)
        finally:
            await runtime.close()
```

A host can use an existing `SqlDocumentVault` with the MongoDB runtime
or `SqliteRuntimeStore` with the MongoDB vault. The vault adapter publishes
its revision receipts before a consuming run can release content. Core
revalidates the reference and current audience at publication and replay.
Use one canonical storage owner for each domain when provisioning an agent.

## Host settings and catalog management

The host reads agent options from its own settings backend and supplies them
to `Agent`, `RuntimeSettings` and `RuntimeProfile`. The Models module with
`backend="host"` uses `ModelCatalog` to list and resolve models.
`ModelCatalogManagement` lists providers and writes provider and model records.
Provider changes accept a credential reference. Use the host's
`CredentialResolver` in `ModelCatalog.resolve` to retrieve the credential for
inference. The default Models backend is `legacy`. Select `documents` explicitly
for the Vault module, whose default backend is `files`.
The runtime and vault stores are independent of this catalog. Managed and
dynamic MCP continue to use the host's `catalog_management` service.
Standalone composition uses its SQLite-backed services.

## Behavior and qualification

- Workers share a runtime database and use replica-set transactions with
  majority writes. Admission commits the turn, transcript row and initial
  events together. Expired workers cannot publish writes. Recovery distinguishes
  work that never started from work with an uncertain external effect.
- The vault uses indexed lexical search on MongoDB Community and keeps
  revisions, backlinks and deletion in the owning space. Search and recall
  lowercase query words in Python like SQL recall instead of case-folding
  them, so `Straße` keeps its `ß`, and spell a final sigma `σ`; explicit
  search, which also requires each word literally, accepts it in either
  spelling and compares accents as written, while recall uses only the text
  index, which ignores diacritics. A word with the capital `İ` is missed, as
  in SQL recall (see [vault retrieval](vault-retrieval.md)). The adapter
  also imports with the earlier `1.2.0b1+vault` runtimes that its
  `openagent-core==1.2.0b1` requirement admits.
  Forgetting a note
  invalidates its receipts and removes derived revisions, restoring independent
  earlier versions when available. SQL-specific historical import and
  administration have separate entry points.
- For Dream, construct `MongoDocumentDreamQueue` on the vault database with
  a live enrollment check. Pass it to the vault, bind `DocumentDreamWorker`
  with the host's delegation and space resolvers, and enable the Vault
  `workers` surface. The note mutation and its pending maintenance marker
  share a transaction.
- The MongoDB adapter serves ordinary and delegated runs. Scheduler
  definitions and queues, provider credentials and attachments have their own
  host contracts. Distributed provider slots and checkpointed operation
  continuations use storage adapters that expose those capabilities. Existing
  installation transfers follow their backend-specific procedures.

Set `OPENAGENT_TEST_MONGODB_URI` to a disposable replica set and run
`pytest tests/public/test_mongodb_storage.py tests/public/test_document_dream_evidence.py tests/public/test_document_run_lineage.py`.
The release workflow provisions a separate replica set for installed-wheel
qualification.
