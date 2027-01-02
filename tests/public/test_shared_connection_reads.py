"""Reads of a MemoryDB against commits of its other connections, on a real database file.

The shared connection finishes a read that fits its read-ahead in the step that
runs it. The catalog (providers, models, MCP servers) is read through a
connection of its own, which a long read elsewhere cannot hold back. A read
larger than the read-ahead and an open transaction still keep the snapshot of
the shared connection: those limits are tested here as limits.
"""
import asyncio
import os
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from contextlib import closing
from pathlib import Path
from unittest.mock import patch

import aiosqlite

from openagent_core.memory import shared_reads
from openagent_core.memory.db import MemoryDB

MIB = 1024 * 1024


class SharedConnectionReads(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.db = await self._database("state.db")
        self.conn = await self.db._ensure_connected()
        self.first = await self._provider("one")

    async def _database(self, name: str) -> MemoryDB:
        db = MemoryDB(str(Path(self.temp.name) / name))
        await db.connect()
        self.addAsyncCleanup(db.close)
        return db

    async def _provider(self, name: str, db: MemoryDB | None = None) -> int:
        return await (db or self.db).upsert_provider(
            name=name, framework="api-based", api_key="k", base_url="http://x")

    async def _numbers(self, count: int) -> None:
        await self.conn.execute("CREATE TABLE numbers (n INTEGER PRIMARY KEY, label TEXT)")
        await self.conn.executemany(
            "INSERT INTO numbers (n, label) VALUES (?, ?)", [(n, f"row {n}") for n in range(count)])
        await self.conn.commit()

    async def _large(self) -> None:
        """Eight rows of 1 MiB: twice the read-ahead of the shared connection."""
        await self.conn.execute("CREATE TABLE large (n INTEGER PRIMARY KEY, body TEXT)")
        await self.conn.executemany(
            "INSERT INTO large (n, body) VALUES (?, ?)", [(n, "x" * MIB) for n in range(8)])
        await self.conn.commit()

    async def _names_on_the_shared_connection(self) -> list[str]:
        cursor = await self.conn.execute("SELECT name FROM providers ORDER BY name")
        return [row["name"] for row in await cursor.fetchall()]

    async def _hold_the_snapshot_of_the_shared_connection(self):
        """Start a read larger than the read-ahead on the shared connection and keep it."""
        await self._large()
        reader = await self.conn.execute("SELECT n, body FROM large ORDER BY n")
        self.assertEqual((await reader.fetchone())["n"], 0)
        return reader

    async def _marks(self) -> list[str]:
        cursor = await self.conn.execute("SELECT name FROM marks ORDER BY name")
        return [row["name"] for row in await cursor.fetchall()]

    def _commit_a_mark_elsewhere(self, name: str) -> None:
        """A commit by another connection that runs no step on the shared one."""
        with closing(sqlite3.connect(self.db.db_path)) as other, other:
            other.execute("INSERT INTO marks (name) VALUES (?)", (name,))

    def _open_files(self, db: MemoryDB) -> list[str]:
        """The files of *db* (database, write-ahead log, its index) this process holds open."""
        found = []
        for number in os.listdir("/proc/self/fd"):
            try:
                target = os.readlink(f"/proc/self/fd/{number}")
            except OSError:
                continue
            if target.startswith(str(db.db_path)):
                found.append(target)
        return found

    async def _released(self, db: MemoryDB, threads: int) -> None:
        """A closed driver connection ends its thread a moment after ``close`` returns."""
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline and (threading.active_count() > threads or self._open_files(db)):
            await asyncio.sleep(0.01)
        self.assertEqual(self._open_files(db), [])
        self.assertLessEqual(threading.active_count(), threads)

    # ── a read that fits the read-ahead ────────────────────────────────

    async def test_a_reader_between_its_two_steps_does_not_hide_a_new_provider(self):
        # Any reader is in this state after ``execute`` and before its fetch.
        reader = await self.conn.execute("SELECT * FROM providers WHERE id = ?", (self.first,))

        created = await self._provider("new")

        self.assertEqual(await self._names_on_the_shared_connection(), ["new", "one"])
        self.assertEqual((await self.db.get_provider(created))["name"], "new")
        self.assertEqual([p["name"] for p in await self.db.list_providers()], ["new", "one"])
        self.assertEqual((await self.db.get_provider_by_name("new", "api-based"))["id"], created)
        # The reader still gets the row it asked for.
        self.assertEqual((await reader.fetchone())["name"], "one")
        self.assertIsNone(await reader.fetchone())

    async def test_a_cursor_read_in_part_and_kept_does_not_hide_a_new_provider(self):
        await self._provider("two")
        await self._provider("three")
        kept = await self.conn.execute("SELECT * FROM providers ORDER BY name")
        self.assertEqual((await kept.fetchone())["name"], "one")

        await self._provider("new")

        self.assertEqual(await self._names_on_the_shared_connection(), ["new", "one", "three", "two"])
        self.assertEqual([row["name"] for row in await kept.fetchall()], ["three", "two"])

    async def test_a_write_after_a_started_read_is_not_refused_for_an_old_snapshot(self):
        reader = await self.conn.execute("SELECT * FROM providers WHERE id = ?", (self.first,))
        await self._provider("new")

        # Core 1.2.21 refused this with SQLITE_BUSY_SNAPSHOT: the reader's snapshot was behind.
        await self.conn.execute("UPDATE providers SET base_url = ? WHERE id = ?", ("http://y", self.first))
        await self.conn.commit()

        self.assertEqual((await self.db.get_provider(self.first))["base_url"], "http://y")
        self.assertEqual((await reader.fetchone())["base_url"], "http://x")

    async def test_a_reused_cursor_and_a_cursor_of_the_connection_finish_their_reads_too(self):
        reused = await self.conn.execute("SELECT 1")
        await reused.execute("SELECT * FROM providers WHERE id = ?", (self.first,))
        async with self.conn.cursor() as own:
            await own.execute("SELECT * FROM providers ORDER BY name")

            await self._provider("new")

            self.assertEqual(await self._names_on_the_shared_connection(), ["new", "one"])
            self.assertEqual((await reused.fetchone())["name"], "one")
            self.assertEqual([row["name"] for row in await own.fetchall()], ["one"])

    async def test_an_error_while_reading_ahead_comes_from_execute_and_leaves_the_connection_current(self):
        await self._numbers(10)

        def third_fails(n):
            if n == 3:
                raise ValueError("no")
            return n

        await self.conn.create_function("third_fails", 1, third_fails)
        with self.assertRaises(sqlite3.OperationalError):
            await self.conn.execute("SELECT third_fails(n) FROM numbers ORDER BY n")

        await self._provider("new")
        self.assertEqual(await self._names_on_the_shared_connection(), ["new", "one"])

    async def test_a_row_that_cannot_be_decoded_fails_execute_and_leaves_the_connection_current(self):
        # SQLite ends a statement that fails itself. This one fails in Python,
        # on its second row, with four rows still unread.
        await self.conn.execute("CREATE TABLE texts (n INTEGER PRIMARY KEY, body TEXT)")
        await self.conn.executemany(
            "INSERT INTO texts (n, body) VALUES (?, CAST(? AS TEXT))",
            [(n, b"\xff\xfe" if n == 1 else b"text") for n in range(6)])
        await self.conn.commit()
        query = "SELECT n, body FROM texts ORDER BY n"
        kept = await self.conn.execute("SELECT 1")
        own = await self.conn.cursor()
        catalog = self.db._catalog_conn

        # Each exception is kept with its traceback, and so with the frame of
        # the worker that ran its statement and the cursor in it.
        failures = []
        for number, run in enumerate((
            lambda: self.conn.execute(query), lambda: kept.execute(query), lambda: own.execute(query),
            lambda: catalog.execute(query),
        )):
            try:
                await run()
            except sqlite3.OperationalError as error:
                failures.append(error)
            self.assertEqual(len(failures), number + 1)
            self.assertIsNotNone(failures[number].__traceback__)
            created = await self._provider(f"new{number}")
            self.assertIn(f"new{number}", await self._names_on_the_shared_connection())
            self.assertEqual((await self.db.get_provider(created))["name"], f"new{number}")

        # A cursor that is kept can run its next statement.
        for cursor in (kept, own):
            await cursor.execute("SELECT n FROM texts WHERE n = 0")
            self.assertEqual([row["n"] for row in await cursor.fetchall()], [0])

    async def test_a_read_cancelled_while_it_runs_leaves_the_connection_current(self):
        await self._numbers(10)
        await self.conn.create_function("slow", 1, lambda n: time.sleep(0.05 if n == 0 else 0) or n)

        task = asyncio.ensure_future(self.conn.execute("SELECT slow(n) FROM numbers ORDER BY n"))
        await asyncio.sleep(0.01)
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task

        await self._provider("new")
        self.assertEqual(await self._names_on_the_shared_connection(), ["new", "one"])

    async def test_returned_rows_of_a_write_are_read_before_its_commit(self):
        await self._numbers(200)

        written = await self.conn.execute("UPDATE numbers SET label = 'x' RETURNING n")
        self.assertEqual(written.rowcount, 200)
        await self.conn.commit()

        self.assertFalse(self.conn.in_transaction)
        self.assertEqual(sorted(row["n"] for row in await written.fetchall()), list(range(200)))

    # ── the catalog reads through a connection of its own ──────────────

    async def test_every_catalog_read_sees_a_commit_while_a_large_read_is_open_on_the_shared_connection(self):
        old = await self.db.upsert_model(provider_id=self.first, model="old")
        await self.db.upsert_mcp("before", kind="custom", command=["run"])
        await self.db.pin_session_model("session", (await self.db.get_model_enriched(old))["runtime_id"])
        before = await self.db.registry_status()
        updated_before = (
            await self.db.mcps_max_updated(), await self.db.models_max_updated(),
            await self.db.providers_max_updated())
        await asyncio.sleep(0.02)  # the writes below carry a later time
        reader = await self._hold_the_snapshot_of_the_shared_connection()

        created = await self._provider("new")
        model = await self.db.upsert_model(provider_id=created, model="m")
        voice = await self.db.upsert_model(provider_id=created, model="voice", kind="tts")
        await self.db.upsert_mcp("tool", kind="custom", command=["run"])
        await self.db.update_model_fields(old, {"model": "renamed"})

        # The limit of the shared connection: it still reads the snapshot of the open reader.
        self.assertEqual(await self._names_on_the_shared_connection(), ["one"])
        # What writes the catalog and reads it back does not depend on that connection.
        db = self.db
        self.assertEqual((await db.get_provider(created))["name"], "new")
        self.assertEqual([p["name"] for p in await db.list_providers()], ["new", "one"])
        self.assertEqual((await db.get_provider_by_name("new", "api-based"))["id"], created)
        self.assertEqual(
            sorted(p["name"] for p in await db.materialise_providers_config()), ["new", "one"])
        self.assertEqual((await db.get_model(model))["model"], "m")
        self.assertEqual((await db.get_model_by_ref(created, "m"))["id"], model)
        enriched = await db.get_model_enriched(model)
        self.assertEqual((enriched["model"], enriched["provider_name"]), ("m", "new"))
        self.assertEqual((await db.get_model_by_runtime_id(enriched["runtime_id"]))["id"], model)
        self.assertEqual(
            sorted(m["model"] for m in await db.list_models(provider_id=created)), ["m", "voice"])
        self.assertEqual(
            sorted(m["model"] for m in await db.list_models_enriched(kind="llm")), ["m", "renamed"])
        self.assertEqual((await db.latest_audio_model("tts"))["id"], voice)
        self.assertEqual((await db.get_mcp("tool"))["name"], "tool")
        self.assertEqual(
            sorted({"before", "tool"} & {m["name"] for m in await db.list_mcps()}), ["before", "tool"])
        # The probes that tell a host to reload its catalog all moved.
        self.assertGreater(await db.mcps_max_updated(), updated_before[0])
        self.assertGreater(await db.models_max_updated(), updated_before[1])
        self.assertGreater(await db.providers_max_updated(), updated_before[2])
        after = await db.registry_status()
        self.assertGreater(after[0], before[0])
        self.assertGreater(after[1], before[1])
        self.assertEqual(after[2], before[2] + 2)
        self.assertGreater(after[3], before[3])
        # A pin follows the rename of its model and is read with the catalog:
        # the old name on one side and the new one on the other fail the turn.
        renamed = await db.get_model_enriched(old)
        self.assertEqual(await db.get_session_pin("session"), renamed["runtime_id"])
        self.assertEqual((await db.get_model_by_runtime_id(await db.get_session_pin("session")))["id"], old)

        self.assertEqual([row["n"] for row in await reader.fetchall()], list(range(1, 8)))
        self.assertEqual(await self._names_on_the_shared_connection(), ["new", "one"])

    async def test_the_model_manager_tools_count_models_while_the_shared_connection_is_behind(self):
        from openagent_core.mcp.servers.model_manager import server

        only = await self.db.upsert_model(provider_id=self.first, model="only")
        reader = await self._hold_the_snapshot_of_the_shared_connection()
        await self.db.upsert_model(provider_id=self.first, model="second")

        with patch.object(server, "_db", self.db):
            listed = {p["name"]: p["configured_model_count"] for p in await server.list_providers()}
            self.assertEqual(listed, {"one": 2})
            # In the snapshot of the shared connection "only" is the last enabled
            # model, and the last enabled model is not removed.
            await server.remove_model(model_id=only)
        self.assertIsNone(await self.db.get_model(only))
        await reader.close()

    async def test_a_pin_written_on_the_shared_connection_is_read_back_at_once(self):
        model = await self.db.upsert_model(provider_id=self.first, model="m")
        runtime_id = (await self.db.get_model_enriched(model))["runtime_id"]

        await self.db.pin_session_model("session", runtime_id)
        self.assertEqual(await self.db.get_session_pin("session"), runtime_id)
        await self.db.unpin_session_model("session")
        self.assertIsNone(await self.db.get_session_pin("session"))

    async def test_an_open_transaction_keeps_the_snapshot_of_the_shared_connection_only(self):
        await self.conn.execute("SAVEPOINT held")
        self.assertEqual(await self._names_on_the_shared_connection(), ["one"])

        created = await self._provider("new")

        self.assertEqual(await self._names_on_the_shared_connection(), ["one"])
        self.assertEqual((await self.db.get_provider(created))["name"], "new")
        await self.conn.execute("RELEASE held")
        self.assertEqual(await self._names_on_the_shared_connection(), ["new", "one"])

    async def test_a_large_cursor_dropped_or_cancelled_is_released_by_the_next_step_on_the_connection(self):
        # The driver's worker keeps the result of its last step. A cursor whose
        # result did not fit the read-ahead is therefore still open after the
        # event loop dropped it, until the worker runs its next step: that step
        # reads the old snapshot, the one after it is current.
        await self._large()
        await self.conn.execute("CREATE TABLE marks (name TEXT)")
        await self.conn.commit()
        await self.conn.create_function("slow", 1, lambda n: time.sleep(0.05 if n == 0 else 0) or n)

        dropped = await self.conn.execute("SELECT n, body FROM large ORDER BY n")
        self.assertEqual((await dropped.fetchone())["n"], 0)
        del dropped
        self._commit_a_mark_elsewhere("a")
        self.assertEqual(await self._marks(), [])
        self.assertEqual(await self._marks(), ["a"])

        task = asyncio.ensure_future(self.conn.execute("SELECT slow(n), body FROM large ORDER BY n"))
        await asyncio.sleep(0.01)
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task
        await asyncio.sleep(0.1)  # the worker has started the statement nobody awaits
        self._commit_a_mark_elsewhere("b")
        self.assertEqual(await self._marks(), ["a"])
        self.assertEqual(await self._marks(), ["a", "b"])

        # Every MemoryDB method starts with a step of its own on the shared
        # connection, so a read made through one is current.
        dropped = await self.conn.execute("SELECT n, body FROM large ORDER BY n")
        self.assertEqual((await dropped.fetchone())["n"], 0)
        del dropped
        self._commit_a_mark_elsewhere("c")
        await self.db._ensure_connected()
        self.assertEqual(await self._marks(), ["a", "b", "c"])

    async def test_providers_are_read_back_while_large_reads_run_on_the_shared_connection(self):
        await self._large()
        done = asyncio.Event()

        async def read_all():
            while not done.is_set():
                await (await self.conn.execute("SELECT n, body FROM large ORDER BY n")).fetchall()

        async def iterate():
            while not done.is_set():
                async with self.conn.execute("SELECT n, body FROM large ORDER BY n") as cursor:
                    async for _ in cursor:
                        await asyncio.sleep(0)

        for index in range(100):
            await self.db.upsert_model(provider_id=self.first, model=f"m{index:03d}")

        async def list_the_catalog():
            while not done.is_set():
                self.assertEqual(len(await self.db.list_models()), 100)
                self.assertEqual(len(await self.db.list_models_enriched()), 100)

        readers = [asyncio.ensure_future(read_all()) for _ in range(4)] + [
            asyncio.ensure_future(iterate()),
            asyncio.ensure_future(list_the_catalog()), asyncio.ensure_future(list_the_catalog())]
        missing = []
        try:
            for index in range(40):
                created = await self._provider(f"p{index:02d}")
                if await self.db.get_provider(created) is None:
                    missing.append(("get", index))
                if f"p{index:02d}" not in {p["name"] for p in await self.db.list_providers()}:
                    missing.append(("list", index))
        finally:
            done.set()
            await asyncio.gather(*readers)
        self.assertEqual(missing, [])

    async def test_reads_that_fit_the_read_ahead_do_not_hold_back_the_shared_connection(self):
        await self._numbers(5000)
        done = asyncio.Event()

        async def read_all():
            while not done.is_set():
                await (await self.conn.execute("SELECT * FROM numbers WHERE n < 200")).fetchall()

        async def iterate():
            while not done.is_set():
                async with self.conn.execute("SELECT * FROM numbers") as cursor:
                    async for _ in cursor:
                        pass

        readers = [asyncio.ensure_future(read_all()) for _ in range(8)] + [asyncio.ensure_future(iterate())]
        missing = refused = 0
        try:
            for index in range(60):
                await self._provider(f"p{index:03d}")
                if f"p{index:03d}" not in await self._names_on_the_shared_connection():
                    missing += 1
                try:
                    await self.conn.execute("UPDATE numbers SET label = ? WHERE n = 0", (str(index),))
                    await self.conn.commit()
                except sqlite3.OperationalError:
                    refused += 1
                    await self.conn.rollback()
        finally:
            done.set()
            await asyncio.gather(*readers)
        self.assertEqual((missing, refused), (0, 0))

    async def test_the_catalog_connection_reads_a_result_whole_whatever_its_size(self):
        for name in ("a", "b", "c"):
            await self.db.upsert_provider(
                name=name, framework="api-based", api_key="k", metadata={"note": "x" * (2 * MIB)})
        # More than the read-ahead of the shared connection, and not fetched.
        started = await self.db._catalog_conn.execute("SELECT * FROM providers ORDER BY name")

        created = await self._provider("new")

        self.assertEqual((await self.db.get_provider(created))["name"], "new")
        self.assertEqual([row["name"] for row in await started.fetchall()], ["a", "b", "c", "one"])

    async def test_a_private_memory_database_reads_the_catalog_on_its_one_connection(self):
        db = MemoryDB(":memory:")
        await db.connect()
        self.addAsyncCleanup(db.close)
        self.assertIsNone(db._catalog_conn)

        created = await self._provider("new", db)
        self.assertEqual((await db.get_provider(created))["name"], "new")

    async def test_the_catalog_connection_only_reads_and_a_refused_write_does_not_hold_it(self):
        with self.assertRaises(sqlite3.OperationalError):
            await self.db._catalog_conn.execute("DELETE FROM providers")
        # No transaction is left behind: a read inside one would keep its snapshot for good.
        self.assertFalse(self.db._catalog_conn.in_transaction)
        self.assertEqual([p["name"] for p in await self.db.list_providers()], ["one"])

        created = await self._provider("new")

        self.assertEqual((await self.db.get_provider(created))["name"], "new")
        self.assertEqual([p["name"] for p in await self.db.list_providers()], ["new", "one"])
        busy = (await (await self.conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")).fetchone())[0]
        self.assertEqual(busy, 0)

    async def test_a_start_up_migration_reads_the_catalog_rows_it_has_not_committed_yet(self):
        # The catalog connection is opened after the start-up migrations. Opened
        # before them, it would hide from a migration the rows it is writing.
        db = MemoryDB(str(Path(self.temp.name) / "migrated.db"))
        self.addAsyncCleanup(db.close)
        seen = {}

        async def migration(conn):
            await conn.execute(
                "INSERT INTO providers (name, framework, created_at, updated_at) VALUES ('draft', 'api-based', 1, 1)")
            seen["uncommitted"] = conn.in_transaction
            seen["row"] = await db.get_provider_by_name("draft", "api-based")
            seen["listed"] = [p["name"] for p in await db.list_providers()]
            await conn.commit()

        db.add_migration(migration)
        await db.connect()

        self.assertTrue(seen["uncommitted"])
        self.assertEqual(seen["row"]["name"], "draft")
        self.assertEqual(seen["listed"], ["draft"])
        self.assertIsNotNone(db._catalog_conn)
        self.assertEqual([p["name"] for p in await db.list_providers()], ["draft"])

    # ── both connections are released ──────────────────────────────────

    @unittest.skipUnless(os.path.isdir("/proc/self/fd"), "counts open files through /proc")
    async def test_close_leaves_no_thread_and_no_file_of_the_database(self):
        threads = threading.active_count()
        db = MemoryDB(str(Path(self.temp.name) / "closed.db"))
        await db.connect()
        self.assertEqual(threading.active_count(), threads + 2)  # the shared connection and the catalog one
        self.assertTrue(self._open_files(db))
        shared, catalog = db._conn, db._catalog_conn  # kept, so that only a close can end their threads

        await db.close()

        self.assertIsNone(db._conn)
        self.assertIsNone(db._catalog_conn)
        for connection in (shared, catalog):
            with self.assertRaises(ValueError):
                await connection.execute("SELECT 1")
        await self._released(db, threads)

    async def test_a_host_that_closes_the_shared_connection_itself_releases_the_catalog_one_too(self):
        threads = threading.active_count()
        db = MemoryDB(str(Path(self.temp.name) / "host-closed.db"))
        await db.connect()
        shared, catalog = db._conn, db._catalog_conn

        await shared.close()  # what a host does that knows only the shared connection

        self.assertIsNone(db._catalog_conn)
        for connection in (shared, catalog):
            with self.assertRaises(ValueError):
                await connection.execute("SELECT 1")
        await self._released(db, threads)
        await db.close()  # and a later close() finds nothing left to do
        self.assertIsNone(db._conn)

    async def test_an_old_shared_connection_closed_late_leaves_the_new_catalog_connection_open(self):
        db = MemoryDB(str(Path(self.temp.name) / "reopened.db"))
        await db.connect()
        self.addAsyncCleanup(db.close)
        old_shared = db._conn
        await db.close()
        await db.connect()
        reader = db._catalog_conn

        await old_shared.close()

        self.assertIs(db._catalog_conn, reader)
        created = await self._provider("after", db)
        self.assertEqual((await db.get_provider(created))["name"], "after")

    async def test_a_process_whose_host_closed_only_the_shared_connection_exits(self):
        script = (
            "import asyncio, sys\n"
            "from openagent_core.memory.db import MemoryDB\n"
            "async def main():\n"
            "    db = MemoryDB(sys.argv[1])\n"
            "    await db.connect()\n"
            "    await db.upsert_provider(name='p', framework='api-based', api_key='k', base_url='http://x')\n"
            "    await db._conn.close()\n"
            "    print('closed')\n"
            "asyncio.run(main())\n"
        )
        path = str(Path(self.temp.name) / "exits.db")
        ran = await asyncio.to_thread(
            subprocess.run, [sys.executable, "-c", script, path], capture_output=True, text=True, timeout=60)
        self.assertEqual((ran.returncode, ran.stdout.strip()), (0, "closed"), ran.stderr[-2000:])

    @unittest.skipUnless(os.path.isdir("/proc/self/fd"), "counts open files through /proc")
    async def test_a_cancelled_close_still_releases_both_connections(self):
        threads = threading.active_count()
        db = MemoryDB(str(Path(self.temp.name) / "cancelled.db"))
        await db.connect()
        shared, catalog = db._conn, db._catalog_conn

        task = asyncio.ensure_future(db.close())
        await asyncio.sleep(0)  # the close of the catalog connection is under way
        task.cancel()
        done, _ = await asyncio.wait({task}, timeout=10)
        self.assertTrue(done, "the cancelled close never returned")
        self.assertTrue(task.cancelled())

        # Neither connection is left for a catalog read to fall back on.
        self.assertIsNone(db._conn)
        self.assertIsNone(db._catalog_conn)
        await self._released(db, threads)
        for connection in (shared, catalog):
            with self.assertRaises(ValueError):
                await connection.execute("SELECT 1")

    @unittest.skipUnless(os.path.isdir("/proc/self/fd"), "counts open files through /proc")
    async def test_a_close_cancelled_while_the_catalog_worker_is_busy_closes_each_connection_once(self):
        # Core 1.2.22 hung here. The cancelled close went on to the shared
        # connection, whose close releases the catalog connection too: a second
        # close of it, overlapping the first. The driver ends its worker thread
        # with the first and the second then waits for that thread for good.
        # The busy worker makes the overlap certain instead of one run in six.
        threads = threading.active_count()
        db = MemoryDB(str(Path(self.temp.name) / "cancelled-busy.db"))
        await db.connect()
        catalog = db._catalog_conn
        busy = asyncio.ensure_future(catalog._execute(time.sleep, 0.3))
        await asyncio.sleep(0)

        task = asyncio.ensure_future(db.close())
        await asyncio.sleep(0)
        task.cancel()
        done, _ = await asyncio.wait({task}, timeout=10)
        self.assertTrue(done, "the cancelled close never returned")
        self.assertTrue(task.cancelled())
        await busy
        await self._released(db, threads)

    @unittest.skipUnless(os.path.isdir("/proc/self/fd"), "counts open files through /proc")
    async def test_closes_that_overlap_from_a_host_and_from_close_share_one_close(self):
        threads = threading.active_count()
        db = MemoryDB(str(Path(self.temp.name) / "overlap.db"))
        await db.connect()
        shared, catalog = db._conn, db._catalog_conn
        busy = asyncio.ensure_future(catalog._execute(time.sleep, 0.2))
        await asyncio.sleep(0)

        # A host closes the shared connection itself, twice, as a task and as
        # a plain await, while close() runs as well.
        closes = [asyncio.create_task(shared.close()), asyncio.ensure_future(shared.close()),
                  asyncio.ensure_future(db.close())]
        done, pending = await asyncio.wait(closes, timeout=10)
        self.assertFalse(pending, "a close that overlapped another never returned")
        for close in closes:
            self.assertIsNone(close.result())
        await busy
        await self._released(db, threads)
        await shared.close()  # a close after the close returns at once
        for connection in (shared, catalog):
            with self.assertRaises(ValueError):
                await connection.execute("SELECT 1")

    @unittest.skipUnless(os.path.isdir("/proc/self/fd"), "counts open files through /proc")
    async def test_a_cancelled_caller_returns_after_the_close_and_leaves_it_to_the_others(self):
        threads = threading.active_count()
        db = MemoryDB(str(Path(self.temp.name) / "one-cancelled.db"))
        await db.connect()
        shared, catalog = db._conn, db._catalog_conn
        busy = asyncio.ensure_future(catalog._execute(time.sleep, 0.8))
        await asyncio.sleep(0)

        first = asyncio.ensure_future(shared.close())
        second = asyncio.ensure_future(shared.close())
        await asyncio.sleep(0.05)
        self.assertFalse(first.done())
        first.cancel()
        done, _ = await asyncio.wait({first}, timeout=10)
        self.assertTrue(done, "the cancelled caller never returned")
        self.assertTrue(first.cancelled())
        # It did not return early: nobody comes back from a close while a
        # connection is still open, a host may delete the file next.
        self.assertIsNone(catalog._connection)
        self.assertIsNone(shared._connection)
        # The other caller was not cancelled with it.
        self.assertIsNone(await asyncio.wait_for(second, 10))
        await busy
        await self._released(db, threads)

    async def test_a_store_in_memory_shares_one_close_too(self):
        # It has no catalog connection, and its close is shared all the same.
        threads = threading.active_count()
        db = MemoryDB(":memory:")
        await db.connect()
        shared = db._conn
        self.assertIsNone(db._catalog_conn)
        busy = asyncio.ensure_future(shared._execute(time.sleep, 0.2))
        await asyncio.sleep(0)

        closes = [asyncio.ensure_future(shared.close()), asyncio.ensure_future(db.close())]
        done, pending = await asyncio.wait(closes, timeout=10)
        self.assertFalse(pending, "a close that overlapped another never returned")
        for close in closes:
            self.assertIsNone(close.result())
        await busy
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline and threading.active_count() > threads:
            await asyncio.sleep(0.01)
        self.assertLessEqual(threading.active_count(), threads)

    @unittest.skipUnless(os.path.isdir("/proc/self/fd"), "counts open files through /proc")
    async def test_two_closes_of_the_store_both_return_when_the_connections_are_closed(self):
        threads = threading.active_count()
        db = MemoryDB(str(Path(self.temp.name) / "two-closes.db"))
        await db.connect()
        shared, catalog = db._conn, db._catalog_conn
        busy = asyncio.ensure_future(catalog._execute(time.sleep, 0.3))
        await asyncio.sleep(0)

        closes = [asyncio.ensure_future(db.close()), asyncio.ensure_future(db.close())]
        open_at_return = []
        for close in closes:
            close.add_done_callback(
                lambda _: open_at_return.append((catalog._connection, shared._connection)))
        done, pending = await asyncio.wait(closes, timeout=10)
        self.assertFalse(pending)
        for close in closes:
            self.assertIsNone(close.result())
        await asyncio.sleep(0)
        self.assertEqual(open_at_return, [(None, None), (None, None)])
        self.assertEqual(db._closing, [])
        await busy
        await self._released(db, threads)

    @unittest.skipUnless(os.path.isdir("/proc/self/fd"), "counts open files through /proc")
    async def test_a_close_cancelled_while_it_waits_for_its_reads_still_closes_both_connections(self):
        threads = threading.active_count()
        db = MemoryDB(str(Path(self.temp.name) / "cancelled-early.db"))
        await db.connect()
        shared, catalog = db._conn, db._catalog_conn

        async def slow_to_stop():
            try:
                await asyncio.sleep(30)
            except asyncio.CancelledError:
                await asyncio.sleep(0.8)
                raise

        read = asyncio.ensure_future(slow_to_stop())
        await asyncio.sleep(0)
        db._scope_tasks.add(read)
        close = asyncio.ensure_future(db.close())
        await asyncio.sleep(0.05)
        close.cancel()  # while close() waits for the read to stop
        done, _ = await asyncio.wait({close}, timeout=10)
        self.assertTrue(done)
        self.assertTrue(close.cancelled())
        self.assertEqual((db._conn, db._catalog_conn), (None, None))
        self.assertEqual((catalog._connection, shared._connection), (None, None))
        await asyncio.gather(read, return_exceptions=True)
        await self._released(db, threads)

    @unittest.skipUnless(os.path.isdir("/proc/self/fd"), "counts open files through /proc")
    async def test_a_close_begun_on_a_loop_that_is_gone_is_started_again_on_the_next(self):
        threads = threading.active_count()
        path = str(Path(self.temp.name) / "two-loops.db")
        seen: dict = {}

        def scenario() -> None:
            first = asyncio.new_event_loop()
            db = MemoryDB(path)
            first.run_until_complete(db.connect())
            shared, catalog = db._conn, db._catalog_conn

            async def begin() -> None:
                asyncio.ensure_future(catalog._execute(time.sleep, 0.2))
                asyncio.ensure_future(shared.close())
                await asyncio.sleep(0.05)

            first.run_until_complete(begin())  # the loop stops with the close under way
            second = asyncio.new_event_loop()
            try:
                second.run_until_complete(asyncio.wait_for(db.close(), 10))
                seen["closed"] = (catalog._connection, shared._connection)
            finally:
                second.close()
                for task in asyncio.all_tasks(first):
                    task.cancel()
                first.run_until_complete(asyncio.sleep(0))
                first.close()

        await asyncio.to_thread(scenario)
        self.assertEqual(seen.get("closed"), (None, None))
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline and threading.active_count() > threads:
            await asyncio.sleep(0.01)
        self.assertLessEqual(threading.active_count(), threads)

    async def test_a_close_that_fails_after_its_caller_was_cancelled_is_not_reported_to_the_loop(self):
        from openagent_core.memory.db import _once
        import gc

        reported = []
        loop = asyncio.get_running_loop()
        handler = loop.get_exception_handler()
        loop.set_exception_handler(lambda _loop, context: reported.append(context))
        try:
            async def close():
                await asyncio.sleep(0.05)
                raise OSError("disk")

            once = _once(close)
            waiter = asyncio.ensure_future(once())
            await asyncio.sleep(0)
            waiter.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await waiter  # it waited for the close to end first
            del once, waiter, close
            gc.collect()
            await asyncio.sleep(0)
        finally:
            loop.set_exception_handler(handler)
        self.assertEqual(reported, [])

    @unittest.skipUnless(os.path.isdir("/proc/self/fd"), "counts open files through /proc")
    async def test_a_close_of_the_store_that_comes_late_waits_for_the_one_under_way(self):
        threads = threading.active_count()
        db = MemoryDB(str(Path(self.temp.name) / "late-close.db"))
        await db.connect()
        shared = db._conn
        busy = asyncio.ensure_future(shared._execute(time.sleep, 0.8))
        await asyncio.sleep(0)

        first = asyncio.ensure_future(db.close())
        deadline = time.monotonic() + 5
        while db._conn is not None and time.monotonic() < deadline:
            await asyncio.sleep(0.005)
        # The first close has forgotten both connections and still closes the
        # shared one. A second close finds nothing of its own to close.
        self.assertEqual((db._conn, db._catalog_conn), (None, None))
        self.assertIsNotNone(shared._connection)
        await db.close()
        self.assertIsNone(shared._connection, "the late close returned while the store was still open")
        await first
        await busy
        await self._released(db, threads)

    @unittest.skipUnless(os.path.isdir("/proc/self/fd"), "counts open files through /proc")
    async def test_an_operation_during_a_close_leaves_a_store_that_the_next_close_closes(self):
        threads = threading.active_count()
        db = MemoryDB(str(Path(self.temp.name) / "used-while-closing.db"))
        await db.connect()
        shared = db._conn
        busy = asyncio.ensure_future(shared._execute(time.sleep, 0.8))
        await asyncio.sleep(0)

        first = asyncio.ensure_future(db.close())
        deadline = time.monotonic() + 5
        while db._conn is not None and time.monotonic() < deadline:
            await asyncio.sleep(0.005)
        self.assertIsNotNone(shared._connection)  # the first close is still at work
        await db.list_providers()  # connects again
        again, catalog_again = db._conn, db._catalog_conn
        self.assertIsNotNone(again)
        await first
        await busy
        # The close that was under way did not forget the new connections.
        self.assertIs(db._conn, again)
        self.assertIs(db._catalog_conn, catalog_again)
        await db.close()
        self.assertEqual((again._connection, catalog_again._connection), (None, None))
        await self._released(db, threads)

    @unittest.skipUnless(os.path.isdir("/proc/self/fd"), "counts open files through /proc")
    async def test_a_time_limit_ends_a_close_that_cannot_finish(self):
        from openagent_core.memory import db as db_module

        threads = threading.active_count()
        db = MemoryDB(str(Path(self.temp.name) / "stuck.db"))
        await db.connect()
        shared, catalog = db._conn, db._catalog_conn
        stuck = asyncio.Event()

        async def never() -> None:
            await stuck.wait()

        real_close = catalog._openagent_close_once
        catalog._openagent_close_once = db_module._once(never)
        began = time.monotonic()
        with patch.object(db_module, "_CANCELLED_CLOSE_WAIT_SECONDS", 0.2):
            with self.assertRaises(asyncio.TimeoutError):
                await asyncio.wait_for(db.close(), 0.3)
        self.assertLess(time.monotonic() - began, 3)
        # The shared connection was closed all the same, and both forgotten.
        self.assertIsNone(shared._connection)
        self.assertEqual((db._conn, db._catalog_conn), (None, None))
        # The connection it gave up on stays listed until its close has ended.
        self.assertEqual(db._closing, [catalog])
        stuck.set()
        await db.close()
        self.assertEqual(db._closing, [])
        await real_close()
        await self._released(db, threads)

    @unittest.skipUnless(os.path.isdir("/proc/self/fd"), "counts open files through /proc")
    async def test_a_close_cancelled_on_the_first_connection_waits_a_bounded_time_for_a_second_that_is_stuck(self):
        from openagent_core.memory import db as db_module

        threads = threading.active_count()
        db = MemoryDB(str(Path(self.temp.name) / "second-stuck.db"))
        await db.connect()
        shared, catalog = db._conn, db._catalog_conn
        stuck = asyncio.Event()

        async def never() -> None:
            await stuck.wait()

        real_close = shared._openagent_close_once
        shared._openagent_close_once = db_module._once(never)
        busy = asyncio.ensure_future(catalog._execute(time.sleep, 0.3))
        await asyncio.sleep(0)
        with patch.object(db_module, "_CANCELLED_CLOSE_WAIT_SECONDS", 0.2):
            close = asyncio.ensure_future(db.close())
            await asyncio.sleep(0.05)
            close.cancel()  # while the catalog connection closes
            done, _ = await asyncio.wait({close}, timeout=5)
        self.assertTrue(done, "a cancelled close waited without end for the second connection")
        self.assertTrue(close.cancelled())
        self.assertEqual((db._conn, db._catalog_conn), (None, None))
        stuck.set()
        await busy
        await real_close()
        await self._released(db, threads)

    @unittest.skipUnless(os.path.isdir("/proc/self/fd"), "counts open files through /proc")
    async def test_a_close_cancelled_while_it_waits_for_its_reads_is_bounded_too_and_a_later_close_waits(self):
        from openagent_core.memory import db as db_module

        threads = threading.active_count()
        db = MemoryDB(str(Path(self.temp.name) / "reads-then-stuck.db"))
        await db.connect()
        shared, catalog = db._conn, db._catalog_conn
        stuck = asyncio.Event()

        async def never() -> None:
            await stuck.wait()

        async def slow_to_stop():
            try:
                await asyncio.sleep(30)
            except asyncio.CancelledError:
                await asyncio.sleep(0.8)
                raise

        real_close = shared._openagent_close_once
        shared._openagent_close_once = db_module._once(never)
        read = asyncio.ensure_future(slow_to_stop())
        await asyncio.sleep(0)
        db._scope_tasks.add(read)
        began = time.monotonic()
        with patch.object(db_module, "_CANCELLED_CLOSE_WAIT_SECONDS", 0.2):
            with self.assertRaises(asyncio.TimeoutError):
                await asyncio.wait_for(db.close(), 0.1)
        self.assertLess(time.monotonic() - began, 4)
        self.assertIsNone(catalog._connection)
        # The close gave up on the shared connection, which is still open. A
        # later close() has nothing of its own to close and waits for it.
        self.assertEqual(db._closing, [shared])
        later = asyncio.ensure_future(db.close())
        await asyncio.sleep(0.2)
        self.assertFalse(later.done(), "a later close returned while a connection was still closing")
        stuck.set()
        await asyncio.wait_for(later, 10)
        self.assertEqual(db._closing, [])
        await asyncio.gather(read, return_exceptions=True)
        await real_close()
        await self._released(db, threads)

    async def test_a_limit_also_ends_the_wait_for_a_close_on_another_threads_loop(self):
        from openagent_core.memory.db import _once

        stuck = threading.Event()

        async def never() -> None:
            while not stuck.is_set():
                await asyncio.sleep(0.01)

        once = _once(never)
        other = asyncio.new_event_loop()
        thread = threading.Thread(target=other.run_forever, daemon=True)
        thread.start()
        try:
            begun = asyncio.run_coroutine_threadsafe(once(), other)
            await asyncio.sleep(0.05)
            began = time.monotonic()
            await once(0.2)
            self.assertLess(time.monotonic() - began, 3)
            self.assertFalse(begun.done())
            stuck.set()
            await asyncio.wait_for(once(), 10)  # and without a limit it waits for the end
            begun.result(10)
        finally:
            stuck.set()
            other.call_soon_threadsafe(other.stop)
            thread.join(10)
            other.close()

    async def test_a_cancelled_caller_waits_a_bounded_time_for_a_close_that_does_not_end(self):
        from openagent_core.memory import db as db_module

        stuck = asyncio.Event()

        async def never() -> None:
            await stuck.wait()

        once = db_module._once(never)
        with patch.object(db_module, "_CANCELLED_CLOSE_WAIT_SECONDS", 0.3):
            waiter = asyncio.ensure_future(once())
            await asyncio.sleep(0.05)
            began = time.monotonic()
            waiter.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await waiter
            waited = time.monotonic() - began
            self.assertGreaterEqual(waited, 0.25)  # it did wait for the close
            self.assertLess(waited, 3)
            # A second cancellation lets a caller go at once.
            waiter = asyncio.ensure_future(once())
            await asyncio.sleep(0.05)
            began = time.monotonic()
            waiter.cancel()
            await asyncio.sleep(0.02)
            waiter.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await waiter
            self.assertLess(time.monotonic() - began, 0.25)
            # With a limit a caller returns although the close has not ended.
            began = time.monotonic()
            await once(0.1)
            self.assertLess(time.monotonic() - began, 2)
            # A caller cancelled during a wait with a limit goes at once too:
            # that wait is already the one a cancellation granted.
            waiter = asyncio.ensure_future(once(5))
            await asyncio.sleep(0.05)
            began = time.monotonic()
            waiter.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await waiter
            self.assertLess(time.monotonic() - began, 0.25)
        stuck.set()
        await once()

    async def test_a_close_that_was_itself_cancelled_cancels_the_callers_waiting_for_it(self):
        from openagent_core.memory.db import _once

        runs = []

        async def close() -> None:
            runs.append(asyncio.current_task())
            await asyncio.sleep(30)

        once = _once(close)
        waiter = asyncio.ensure_future(once())
        await asyncio.sleep(0.01)
        runs[0].cancel()
        with self.assertRaises(asyncio.CancelledError):
            await waiter

    async def test_a_failing_close_of_one_connection_still_closes_the_other_and_is_raised(self):
        db = MemoryDB(str(Path(self.temp.name) / "failing.db"))
        await db.connect()
        shared, catalog = db._conn, db._catalog_conn

        async def refuse(*_args, **_kwargs):
            raise OSError("disk")

        catalog._execute = refuse
        with self.assertRaises(OSError):
            await db.close()
        self.assertIsNone(shared._connection)
        self.assertEqual((db._conn, db._catalog_conn), (None, None))
        self.assertEqual(db._closing, [])

    @unittest.skipUnless(os.path.isdir("/proc/self/fd"), "counts open files through /proc")
    async def test_a_close_begun_on_the_loop_of_another_thread_is_waited_for_from_here(self):
        threads = threading.active_count()
        path = str(Path(self.temp.name) / "other-thread.db")
        other = asyncio.new_event_loop()
        thread = threading.Thread(target=other.run_forever, daemon=True)
        thread.start()
        try:
            db = MemoryDB(path)
            asyncio.run_coroutine_threadsafe(db.connect(), other).result(10)
            shared, catalog = db._conn, db._catalog_conn

            async def begin() -> None:
                asyncio.ensure_future(catalog._execute(time.sleep, 0.5))
                asyncio.ensure_future(shared.close())
                await asyncio.sleep(0.05)

            asyncio.run_coroutine_threadsafe(begin(), other).result(10)
            self.assertIsNotNone(shared._connection)
            await asyncio.wait_for(db.close(), 10)
            self.assertEqual((catalog._connection, shared._connection), (None, None))
        finally:
            other.call_soon_threadsafe(other.stop)
            thread.join(10)
            other.close()
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline and threading.active_count() > threads:
            await asyncio.sleep(0.01)
        self.assertLessEqual(threading.active_count(), threads)

    async def test_a_close_that_failed_is_started_again_by_the_next_caller(self):
        from openagent_core.memory.db import _once

        calls = []

        async def close():
            calls.append(len(calls))
            if len(calls) == 1:
                raise OSError("disk")

        once = _once(close)
        with self.assertRaises(OSError):
            await once()
        await once()
        await once()
        self.assertEqual(calls, [0, 1])

    @unittest.skipUnless(os.path.isdir("/proc/self/fd"), "counts open files through /proc")
    async def test_a_connect_that_fails_leaves_no_thread_and_no_file_of_the_database(self):
        threads = threading.active_count()
        opened = MemoryDB._open_catalog_reader
        finish = shared_reads.finish_started_reads
        readers = []  # kept, so that only a close can end their threads

        async def fails_after_the_reader_opened(db):
            await opened(db)
            readers.append(db._catalog_conn)
            raise RuntimeError("the step after the reader failed")

        async def fails_for_the_reader(conn, *, budget=shared_reads.AHEAD_BYTES):
            if budget is None:
                readers.append(conn)
                raise RuntimeError("the reader could not be prepared")
            return await finish(conn, budget=budget)

        for number, change in enumerate((
            patch.object(MemoryDB, "_open_catalog_reader", fails_after_the_reader_opened),
            patch.object(shared_reads, "finish_started_reads", fails_for_the_reader),
        )):
            db = MemoryDB(str(Path(self.temp.name) / f"failed-{number}.db"))
            with change, self.assertRaises(RuntimeError):
                await db.connect()
            self.assertIsNone(db._conn)
            self.assertIsNone(db._catalog_conn)
            self.assertEqual(len(readers), number + 1)
            with self.assertRaises(ValueError):
                await readers[number].execute("SELECT 1")
            await self._released(db, threads)

    # ── the cursor keeps the driver's contract ─────────────────────────

    async def test_every_way_of_reading_returns_each_row_once_and_in_order(self):
        await self._numbers(200)
        await self._large()
        for query, expected in (
            ("SELECT n FROM numbers ORDER BY n", list(range(200))),   # read whole with its statement
            ("SELECT n, body FROM large ORDER BY n", list(range(8))),  # larger than the read-ahead
        ):
            cursor = await self.conn.execute(query)
            self.assertEqual([row["n"] for row in await cursor.fetchall()], expected)
            self.assertEqual(await cursor.fetchall(), [])

            cursor = await self.conn.execute(query)
            one_by_one = []
            while (row := await cursor.fetchone()) is not None:
                one_by_one.append(row["n"])
            self.assertEqual(one_by_one, expected)

            async with self.conn.execute(query) as cursor:
                self.assertEqual([row["n"] async for row in cursor], expected)

            cursor = await self.conn.execute(query)
            mixed = [(await cursor.fetchone())["n"]]
            mixed += [row["n"] for row in await cursor.fetchmany(2)]
            mixed += [row["n"] for row in await cursor.fetchmany(3)]
            mixed += [row["n"] for row in await cursor.fetchmany()]
            mixed += [row["n"] for row in await cursor.fetchall()]
            self.assertEqual(mixed, expected)
            self.assertEqual(await cursor.fetchmany(5), [])

    async def test_execute_reads_ahead_no_more_than_its_limit(self):
        await self._large()
        seen = []
        await self.conn.create_function("seen", 1, lambda n: seen.append(n) or n)

        cursor = await self.conn.execute("SELECT seen(n) AS value, body FROM large ORDER BY n")
        # Four rows of 1 MiB reach the limit of 4 MiB; the driver steps one row further.
        self.assertLessEqual(len(seen), 5)
        self.assertEqual((await cursor.fetchone())["value"], 0)
        self.assertLessEqual(len(seen), 5)
        await cursor.close()
        self.assertLess(len(seen), 8)

    async def test_a_fetch_of_rows_already_read_still_lets_other_coroutines_run(self):
        await self._numbers(3)
        cursor = await self.conn.execute("SELECT n FROM numbers ORDER BY n")
        ran = []

        for fetch in (cursor.fetchone, lambda: cursor.fetchmany(1), cursor.fetchall, cursor.fetchone):
            ran.clear()
            asyncio.get_running_loop().call_soon(ran.append, True)
            await fetch()
            self.assertEqual(ran, [True])

    async def test_a_size_that_is_not_positive_does_what_the_driver_does(self):
        await self._numbers(10)
        plain = await aiosqlite.connect(self.db.db_path)
        self.addAsyncCleanup(plain.close)

        async def outcome(connection, size):
            cursor = await connection.execute("SELECT n FROM numbers ORDER BY n")
            await cursor.fetchone()
            try:
                taken = len(await cursor.fetchmany(size))
            except ValueError as error:
                taken = type(error).__name__
            return taken, len(await cursor.fetchall())

        for size in (0, -1):
            self.assertEqual(await outcome(self.conn, size), await outcome(plain, size), size)

    async def test_the_cursor_keeps_the_contract_of_the_driver(self):
        await self._numbers(3)

        cursor = await self.conn.execute("SELECT n, label FROM numbers WHERE n = ?", (1,))
        self.assertIsInstance(cursor, aiosqlite.Cursor)
        self.assertEqual([column[0] for column in cursor.description], ["n", "label"])
        row = await cursor.fetchone()
        self.assertEqual((row["n"], row["label"], row[1]), (1, "row 1", "row 1"))

        written = await self.conn.execute("INSERT INTO numbers (n, label) VALUES (?, ?)", (7, "seven"))
        self.assertIsNone(written.description)
        self.assertEqual((written.lastrowid, written.rowcount), (7, 1))
        self.assertIsNone(await written.fetchone())
        returned = await self.conn.execute("UPDATE numbers SET label = 'x' WHERE n < 2 RETURNING n")
        self.assertEqual(sorted(row["n"] for row in await returned.fetchall()), [0, 1])
        await self.conn.commit()
        self.assertFalse(self.conn.in_transaction)

        reused = await self.conn.execute("SELECT n FROM numbers ORDER BY n")
        await reused.execute("SELECT label FROM numbers WHERE n = 7")
        self.assertEqual([row["label"] for row in await reused.fetchall()], ["seven"])

        closed = await self.conn.execute("SELECT n FROM numbers ORDER BY n")
        await closed.close()
        with self.assertRaises(sqlite3.ProgrammingError):
            await closed.fetchone()
        with self.assertRaises(sqlite3.OperationalError):
            await self.conn.execute("SELECT missing FROM numbers")
        self.assertEqual(
            [row["n"] for row in await (await self.conn.execute("SELECT n FROM numbers ORDER BY n")).fetchall()],
            [0, 1, 2, 7])

    async def test_a_batch_or_a_script_run_on_a_cursor_discards_the_rows_it_had_read_ahead(self):
        # Not the driver's behaviour for a script: there the unread rows of the
        # earlier statement are still returned after it.
        await self._numbers(3)
        cursor = await self.conn.execute("SELECT n FROM numbers ORDER BY n")

        await cursor.executemany("INSERT INTO numbers (n, label) VALUES (?, ?)", [(8, "a"), (9, "b")])
        self.assertEqual(await cursor.fetchall(), [])
        self.assertIsNone(await cursor.fetchone())

        await cursor.execute("SELECT n FROM numbers WHERE n > 7 ORDER BY n")
        await cursor.executescript("DELETE FROM numbers WHERE n = 9;")
        self.assertEqual(await cursor.fetchall(), [])
        await self.conn.commit()

        await cursor.execute("SELECT n FROM numbers ORDER BY n")
        self.assertEqual([row["n"] for row in await cursor.fetchall()], [0, 1, 2, 8])

    # ── a driver that changed ──────────────────────────────────────────

    async def _with_a_changed_driver(self, change):
        """Connect two databases while the driver does not pass the proof."""
        with patch.object(shared_reads, "_PROVEN", None), change, \
                self.assertLogs("openagent_core.memory.shared_reads", "WARNING") as logged:
            first = await self._database("changed-1.db")
            await self._database("changed-2.db")
            conn = await first._ensure_connected()
            cursor = await conn.execute("SELECT 1 AS value")
            # The driver's own cursor: nothing was replaced and no row is dropped.
            self.assertIs(type(cursor), aiosqlite.Cursor)
            self.assertEqual((await cursor.fetchone())["value"], 1)
            created = await self._provider("new", first)
            self.assertEqual((await first.get_provider(created))["name"], "new")
            self.assertIs(type(await first._catalog_conn.execute("SELECT 1")), aiosqlite.Cursor)
        self.assertEqual(len(logged.records), 1)
        self.assertIn(aiosqlite.__version__, logged.output[0])

    async def test_a_driver_that_refuses_the_patch_keeps_its_own_cursors(self):
        await self._with_a_changed_driver(
            patch.object(shared_reads, "Result", side_effect=TypeError("the helper takes other arguments")))

    async def test_a_driver_that_would_lose_rows_keeps_its_own_cursors(self):
        async def loses_rows(self, size=None):
            return (await aiosqlite.Cursor.fetchmany(self, size))[1:]

        await self._with_a_changed_driver(patch.object(shared_reads._StartedCursor, "fetchmany", loses_rows))

    async def test_a_driver_without_the_helper_for_awaitable_results_keeps_its_own_cursors(self):
        # The helper is looked up when the module is imported, so this needs a process of its own.
        script = (
            "import asyncio, logging, sys, types\n"
            "import aiosqlite\n"
            "# The driver keeps working; its module no longer offers the helper by that name.\n"
            "sys.modules['aiosqlite.context'] = types.ModuleType('aiosqlite.context')\n"
            "logging.basicConfig(level=logging.WARNING, stream=sys.stderr)\n"
            "from openagent_core.memory.db import MemoryDB\n"
            "async def main():\n"
            "    db = MemoryDB(sys.argv[1])\n"
            "    await db.connect()\n"
            "    try:\n"
            "        created = await db.upsert_provider(name='new', framework='api-based', api_key='k')\n"
            "        cursor = await (await db._ensure_connected()).execute('SELECT 1')\n"
            "        print(type(cursor) is aiosqlite.Cursor, (await db.get_provider(created))['name'])\n"
            "    finally:\n"
            "        await db.close()\n"
            "asyncio.run(main())\n"
        )
        path = str(Path(self.temp.name) / "no-helper.db")
        ran = await asyncio.to_thread(
            subprocess.run, [sys.executable, "-c", script, path], capture_output=True, text=True, timeout=120)
        self.assertEqual((ran.returncode, ran.stdout.strip()), (0, "True new"), ran.stderr[-2000:])
        self.assertEqual(ran.stderr.count("does not behave as the read-ahead of database connections expects"), 1)

    async def test_the_installed_driver_passes_the_proof(self):
        self.assertIsInstance(await self.conn.execute("SELECT 1"), shared_reads._StartedCursor)
        self.assertIsInstance(await self.db._catalog_conn.execute("SELECT 1"), shared_reads._StartedCursor)
        self.assertTrue(shared_reads._PROVEN)


if __name__ == "__main__":
    unittest.main()
