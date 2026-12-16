<!-- Concrete host labels in this historical record are anonymized; original bytes and hashes are retained in the protected operator audit. -->
# Vault administration for embedding hosts

`openagent_core.vault_administration.VaultAdministration` exposes the same vault
service to standalone and embedded management interfaces. A host supplies an
explicit corpus path, an authorizer and either its runtime or an explicit index
path. Construction performs no I/O. Runtime-backed instances borrow the runtime's
vault service; independent instances own their service and must be closed.

Call `execute(context, operation, path=..., query=..., body=...)` with a verified
`ManagementContext`. The service checks current `vault.read` or `vault.write`
permission on the exact agent before accessing the corpus and again before
returning. The host decides whether this corpus is private or shared. Results
are returned only to the management caller; publishing memory into a conversation
continues to require the separate runtime memory and audience contracts.

Supported operations are note listing/read/write/delete, graph, full-text/file/
in-file search, gate, stats, history, commit detail, restore, reset, doctor,
derived artifacts, move, taxonomy initialization and index synchronization.
`reset` requires `confirm: true`; it is distinct from non-destructive restore.
Paths must be relative Markdown paths without hidden components or symlinks.
Whole-corpus mutations reject symlinks and the index excludes them. Regex search
has a two-second deadline, a result bound and bounded returned lines.

Writes go through the shared validation service. Rejection or validator failure
never falls back to a raw file write. The host must preserve the submitted editor
text when displaying these failures. Provenance uses the verified principal key,
not request-supplied origin fields. Git is initialized before the first mutation
so its baseline cannot swallow that mutation's author. Maintenance commits its
own changes under the vault mutation lock; dream calls pass their trusted origin
through both repairs and generated artifacts. Empty scaffold directories are
excluded from Git pathspecs so they cannot prevent template commits.

Verification on temporary data includes five public service tests, three
authenticated embedding-host HTTP tests and the existing 130 vault/tool parity
cases. The historical checks now target the public service for graph, path and
frontmatter behavior. Commit-count expectations explicitly include the initial
baseline and separately verify the first note's provenance. These tests do not
qualify a real provider or deployment.

## Hosts using a SQL document vault

Construct `DocumentVaultAdministration(store, authorizer, execution)` with the
verified execution for the management caller. Its operations use the space
selected by the host. The same canonical notes, revisions, ACL and full-text
index serve both management requests and model tools. Each maintenance request
requires live read, publication and write permission. After planning a change,
the service verifies both the space and the management grant inside the
transaction. The space head serializes moves with other writes. Every changed
note and backlink in the move receives one attributed commit.

The doctor previews mechanical repairs by default and applies them with
`apply=true`. Taxonomy initialization creates virtual folders and missing
templates. Regeneration writes `llms.txt` and `_showcase/showcase.md` with
dependencies on the current source revisions. Forgetting a source also removes
affected generated revisions, invalidates read receipts and follows renames in
both directions. Independently recreated documents at an earlier name survive
forgetting the moved document. Run regeneration to publish updated outputs.
Normal SQL writes maintain search and links in the same transaction.

A host can pass `mutation_observer` to `SqlDocumentVault` to update its own
SQL projections in the same transaction as an individual note mutation. The
async observer receives the active SQLAlchemy connection and a
`DocumentVaultMutation` from `openagent_core.memory.vault.documents`. Its
fields identify the verified execution context, space, path, operation,
previous revision and new revision. The opaque `mutation_id` identifies the
applied mutation and can be stored in a host receipt. The event contains no
note text.

The observer runs for successful create, replace, delete and forget operations
through the public single-note methods, including delegated calls through those
methods. A rejected revision does not invoke it. If the observer raises or the
final authorization check fails, the vault and observer SQL changes roll back
together. The observer can update tables in the same database and must leave
transaction ownership with the vault. Bulk imports, history restore and graph
maintenance are separate contracts. For forget, the event identifies the
requested note and invalidation can be scoped to the affected vault space,
which also covers derived revisions erased by the same transaction.
`index/sync?force=true` rebuilds these indexes from the canonical contents
without writing a new content revision.

Whole-space maintenance plans execute in memory. Defaults admit up to 100,000
live documents and 64 MiB of UTF-8 contents per space. Hosts can configure
`max_maintenance_notes` and `max_maintenance_bytes` at construction. Exceeding
the budget fails the request before loading the corpus or changing notes.


Set `validate_on_write=True` on SQL management interfaces that enforce editor
quality gates. Both storage backends then run the same deterministic mechanical
repairs and reject invalid structure before committing. Direct document storage
continues to preserve the caller's submitted Markdown.

### Erase a retired SQL document space

A trusted host can call `await administration.erase_space(management_context,
connection=connection)` for the execution context already bound to
`DocumentVaultAdministration`. This requires direct host management authority
for the same tenant and agent and a separate `vault.erase` grant on the
resolved `vault-space`. The resolver must identify the same space throughout
the operation. This method is available on the SQL vault and is reserved for
host lifecycle code.

Fence writes, publications and maintenance submissions for the owner before
calling. Keep that fence until the transaction commits. Hold the host's
lifecycle lock across erasure and any subsequent reopening. The vault shares
its normal space write lock and checks the management grant again after
acquiring the lock and before completion. With an active connection from the
vault engine, the host may erase its own projections in the same transaction.
Omit the connection to let the vault commit. Authorization failure rolls back
the vault changes even when a caller catches it inside its transaction.

Erasure includes live notes, revision bodies, history, links, derived
references, search passages, embeddings, read receipts, folder entries and active SQL document maintenance
state for the selected space. The method retains an empty row for locking and
leaves the space empty when called again. It emits no individual note mutation
events. A host removes its own projections, files, session or backup copies
through their respective retention APIs.
