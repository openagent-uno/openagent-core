# Catalog writes alongside runtime persistence

Model-manager keeps a shared read connection. A still-open catalog reader can retain a WAL snapshot while another runtime connection commits. Promoting that snapshot into a writer raises SQLITE_BUSY_SNAPSHOT immediately; increasing busy_timeout or replaying the same tool call cannot repair it.

Provider/model upserts, enable/default flags and removals now use short dedicated BEGIN IMMEDIATE transactions with the configured SQLite lock timeout. Validation, mutation and ID lookup share that transaction, which commits or rolls back before closing. Existing atomic model/provider edits retain their dedicated transactions. Other MemoryDB writers are unchanged. Concurrent first MCP calls wait until the singleton database has finished initialization; failed initialization is closed and never published.

Regression tests retain a live reader, advance the WAL on an independent connection, then exercise additions and catalog mutations. Parallel MCP additions and a rejected provider reference verify subsequent writes remain usable. Initial MCP connection publication is tested separately.

## Reading back what was just written

A catalog write commits on its own connection. The code that made it then reloads the catalog and reads the row back. Those reads used the shared `MemoryDB` connection. A connection in WAL mode reads one snapshot for as long as any of its statements is unfinished, and that snapshot holds for every coroutine that uses the connection. The driver runs `execute` and the following fetch as two steps, so every reader leaves its statement unfinished between them, and a cursor that is read in part and kept does so for longer. A provider committed in that interval was missing from `get_provider`, `list_providers` and the catalog reload: creating a provider could answer that the provider did not exist.

Two changes, in `memory/db.py` and `memory/shared_reads.py`:

- **The catalog has a connection of its own.** Reads of providers, models and MCP servers (`list_providers`, `get_provider`, `get_provider_by_name`, `list_models`, `list_models_enriched`, `get_model`, `get_model_enriched`, `get_model_by_ref`, `get_model_by_runtime_id`, `latest_audio_model`, `materialise_providers_config`, `list_mcps`, `get_mcp`, `registry_status`, the three `*_max_updated` probes and the two counts of the model-manager tools) and of the model pinned to a session (`get_session_pin`) use a second long-lived connection. It reads each result whole in the step that runs the statement, whatever its size, so it never has an open statement and each read sees every commit made before it.
  - It refuses writes through `PRAGMA query_only`. This is a guard on the connection, not a read-only open of the file: code that holds the connection could switch it off.
  - The driver opens no transaction on it (`isolation_level=None`). With the driver's default, a write refused by the guard left the `BEGIN` that Python sends before it; the next read then kept its snapshot for good, the catalog stopped seeing commits and the write-ahead log could not be truncated. A `BEGIN` or `SAVEPOINT` sent to this connection by hand would still hold it. No code sends one.
  - It is opened after the start-up migrations, so a migration that reads the catalog sees the rows it has written and not yet committed.
  - A private in-memory database and a connection borrowed with `from_connection` keep reading the catalog on their one connection: the first has no WAL snapshot to fall behind, the second reads inside its host's transaction.
- **The shared connection reads ahead.** `execute` on it, on its cursors and on a cursor that is run again reads ahead, at least one row, in the step that runs the statement. SQLite ends a statement when it reports the last row, so a result that fits is finished before another coroutine can use the connection. The limit is a count, not a size in memory: each row counts 64 plus the length of its text and blob values, text in characters, and the read-ahead stops when the count reaches 4,194,304. Eight rows of 1 MiB of ASCII text stop it after four rows. Numbers count nothing, so a table of twelve numeric columns stops it after 65,536 rows, measured at 34.5 MiB held. Text of four-byte characters held 16 MiB.

What the shared connection can still miss. It keeps its snapshot, and so can hide a later commit from every coroutine reading through it and refuse a write with SQLITE_BUSY_SNAPSHOT, while any of these is open on it:

- a result larger than the read-ahead, until its last row is read or its cursor is closed or released. Dropping the cursor without `close`, or cancelling its `execute`, does not release it at once: the driver's worker keeps the result of its last step. The next step on the connection releases it, so a read issued on the raw connection as that step still reads the old snapshot and the read after it is current. Every `MemoryDB` method begins with a step of its own on the shared connection (`_ensure_connected`), so a read made through a method is current;
- a transaction (`BEGIN`, `SAVEPOINT`, or a write that is not committed yet);
- a statement that code left open by driving the raw connection itself.

A read outside the catalog that must see a commit made by another connection therefore uses a connection on which none of these happens, as the scheduler does with a new connection for each read.

Catalog reads and the other reads no longer share one snapshot: while the shared connection is behind, the catalog is current. The only rows outside the catalog that name catalog rows and change with them are the session pins, which a rename of a model or provider rewrites in its own transaction. A pin read on the shared connection while that one was behind kept the old name, the catalog had only the new one, and the turn of that pinned session failed with "The pinned model is unavailable" (an explicit failure: the pin is never rewritten and no other model is chosen). `get_session_pin` therefore reads with the catalog. A catalog write rewrites no other table outside the catalog, so no other read on the shared connection can disagree with the catalog in this way.

What changed for callers of the shared connection:

- An error in the rows that are read ahead is raised by `execute`, not by the first fetch. This includes a row that Python cannot decode; the statement is ended before the error is raised, and a cursor that is kept can run its next statement.
- The rows read ahead are fixed at `execute`. A write on the same connection between `execute` and the fetch does not change them.
- `cursor.row_factory` set after `execute` does not apply to the rows read ahead. The factory of the connection at `execute` does.
- An `execute` that is cancelled still runs and reads ahead on the worker; its result is dropped.
- `executemany` or `executescript` run on a cursor discards the rows that cursor had read ahead. After a script the driver's own cursor still returns the unread rows of the earlier statement.
- `execute` followed by `fetchone` on a result with no limit reads ahead before it returns: 50 to 180 ms on the worker for 4 MiB of rows, against under 1 ms before. No call in `memory/db.py` does this on a large result.
- Catalog reads do not see writes that the shared connection has not committed. Catalog writes commit on their own connections, so none is pending there.
- `rowcount` of a write with `RETURNING` is complete after `execute` when its rows fit the read-ahead. Before, it was complete only after the rows were fetched.
- A caller that runs `execute` and fetches one row of a large result holds the rows read ahead that it did not ask for: 4 MiB for ASCII text, more for numbers and wide characters as measured above.
- Fetching rows that were read ahead needs no step of the worker. It still lets other coroutines run.

The change uses private parts of aiosqlite (`Connection._execute`, `Connection._conn`, the `Cursor` constructor, `context.Result`). The first connection of a process proves them on a scratch in-memory database: every way of reading must return each row once and in order. If the proof fails, or the driver no longer offers `context.Result`, connections keep the driver's own cursors, one warning is logged, and the two-step window described above is back. The proof passes on aiosqlite 0.20.0 and 0.22.1.

`MemoryDB.close` closes both connections, also when it is cancelled while one of them closes, and a `connect` that fails closes whichever it had opened.

The regression (`tests/public/test_shared_connection_reads.py`) uses a real database file. It starts a read on the shared connection, creates a provider, and requires the read-back, the listing and a later write on the shared connection to succeed while the first reader still receives its row. It keeps a read larger than the read-ahead, and separately a savepoint, open on the shared connection and requires the shared connection to be behind while every catalog read, the two model-manager counts and the session pin are current. It reads providers back while five coroutines run large reads on the shared connection and two list a catalog of 100 models. It also covers a write refused on the catalog connection, a row that cannot be decoded, a large cursor that is dropped or cancelled, a cancelled `close`, a failed `connect`, and a driver without `context.Result`.
