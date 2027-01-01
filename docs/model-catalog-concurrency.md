# Catalog writes alongside runtime persistence

Model-manager keeps a shared read connection. A still-open catalog reader can retain a WAL snapshot while another runtime connection commits. Promoting that snapshot into a writer raises SQLITE_BUSY_SNAPSHOT immediately; increasing busy_timeout or replaying the same tool call cannot repair it.

Provider/model upserts, enable/default flags and removals now use short dedicated BEGIN IMMEDIATE transactions with the configured SQLite lock timeout. Validation, mutation and ID lookup share that transaction, which commits or rolls back before closing. Existing atomic model/provider edits retain their dedicated transactions. Other MemoryDB writers are unchanged. Concurrent first MCP calls wait until the singleton database has finished initialization; failed initialization is closed and never published.

Regression tests retain a live reader, advance the WAL on an independent connection, then exercise additions and catalog mutations. Parallel MCP additions and a rejected provider reference verify subsequent writes remain usable. Initial MCP connection publication is tested separately.

## Reading back what was just written

A catalog write commits on its own connection. The code that made it then reloads the catalog and reads the row back. Those reads used the shared `MemoryDB` connection. A connection in WAL mode reads one snapshot for as long as any of its statements is unfinished, and that snapshot holds for every coroutine that uses the connection. The driver runs `execute` and the following fetch as two steps, so every reader leaves its statement unfinished between them, and a cursor that is read in part and kept does so for longer. A provider committed in that interval was missing from `get_provider`, `list_providers` and the catalog reload: creating a provider could answer that the provider did not exist.

Two changes, in `memory/db.py` and `memory/shared_reads.py`:

- **The catalog has a connection of its own.** Reads of providers, models and MCP servers (`list_providers`, `get_provider`, `get_provider_by_name`, `list_models`, `list_models_enriched`, `get_model`, `get_model_enriched`, `get_model_by_ref`, `get_model_by_runtime_id`, `latest_audio_model`, `materialise_providers_config`, `list_mcps`, `get_mcp`, `registry_status` and the three `*_max_updated` probes) use a second long-lived connection. It reads each result whole in the step that runs the statement, whatever its size, so it never has an open statement and each read sees every commit made before it. It is opened read-only (`query_only`) after the start-up migrations. A private in-memory database and a connection borrowed with `from_connection` keep reading the catalog on their one connection: the first has no WAL snapshot to fall behind, the second reads inside its host's transaction.
- **The shared connection reads ahead.** `execute` on it, on its cursors and on a cursor that is run again reads up to about 4 MiB of rows, and at least one row, in the step that runs the statement. SQLite ends a statement when it reports the last row, so a result that fits is finished before another coroutine can use the connection.

What the shared connection can still miss. It keeps its snapshot, and so can hide a later commit from every coroutine reading through it and refuse a write with SQLITE_BUSY_SNAPSHOT, while any of these is open on it:

- a result larger than the read-ahead, until its last row is read or its cursor is closed or released. A read of that size that is cancelled while it starts counts until the event loop has dropped its result;
- a transaction (`BEGIN`, `SAVEPOINT`, or a write that is not committed yet);
- a statement that code left open by driving the raw connection itself.

A read outside the catalog that must see a commit made by another connection therefore uses a connection on which none of these happens, as the scheduler does with a new connection for each read.

What changed for callers of the shared connection:

- An error in the rows that are read ahead is raised by `execute`, not by the first fetch.
- `rowcount` of a write with `RETURNING` is complete after `execute` when its rows fit the read-ahead. Before, it was complete only after the rows were fetched.
- A caller that runs `execute` and fetches one row of a large result holds up to about 4 MiB of rows it did not ask for.
- Fetching rows that were read ahead needs no step of the worker. It still lets other coroutines run.

The change uses private parts of aiosqlite (`Connection._execute`, `Connection._conn`, the `Cursor` constructor, `context.Result`). The first connection of a process proves them on a scratch in-memory database: every way of reading must return each row once and in order. If the proof fails, connections keep the driver's own cursors, one warning is logged, and the two-step window described above is back. The proof passes on aiosqlite 0.20.0 and 0.22.1.

The regression (`tests/public/test_shared_connection_reads.py`) uses a real database file. It starts a read on the shared connection, creates a provider, and requires the read-back, the listing and a later write on the shared connection to succeed while the first reader still receives its row. It keeps a read larger than the read-ahead, and separately a savepoint, open on the shared connection and requires the shared connection to be behind and the catalog to be current. It reads providers back while five coroutines run large reads on the shared connection and two list a catalog of 100 models.
