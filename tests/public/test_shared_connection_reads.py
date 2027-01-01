"""Reads of a MemoryDB against commits of its other connections, on a real database file.

The shared connection finishes a read that fits its read-ahead in the step that
runs it. The catalog (providers, models, MCP servers) is read through a
connection of its own, which a long read elsewhere cannot hold back. A read
larger than the read-ahead and an open transaction still keep the snapshot of
the shared connection: those limits are tested here as limits.
"""
import asyncio
import sqlite3
import tempfile
import time
import unittest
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

    async def test_the_catalog_sees_a_commit_while_a_large_read_is_open_on_the_shared_connection(self):
        await self._large()
        reader = await self.conn.execute("SELECT n, body FROM large ORDER BY n")
        self.assertEqual((await reader.fetchone())["n"], 0)

        created = await self._provider("new")
        model = await self.db.upsert_model(provider_id=created, model="m")
        await self.db.upsert_mcp("tool", kind="custom", command=["run"])

        # The limit of the shared connection: it still reads the snapshot of the open reader.
        self.assertEqual(await self._names_on_the_shared_connection(), ["one"])
        # What creates a provider and reads it back does not depend on that connection.
        self.assertEqual((await self.db.get_provider(created))["name"], "new")
        self.assertEqual([p["name"] for p in await self.db.list_providers()], ["new", "one"])
        self.assertEqual((await self.db.get_model(model))["model"], "m")
        self.assertEqual([m["model"] for m in await self.db.list_models_enriched()], ["m"])
        self.assertEqual(
            sorted(p["name"] for p in await self.db.materialise_providers_config()), ["new", "one"])
        self.assertEqual((await self.db.get_mcp("tool"))["name"], "tool")
        self.assertGreater((await self.db.registry_status())[3], 0)

        self.assertEqual([row["n"] for row in await reader.fetchall()], list(range(1, 8)))
        self.assertEqual(await self._names_on_the_shared_connection(), ["new", "one"])

    async def test_an_open_transaction_keeps_the_snapshot_of_the_shared_connection_only(self):
        await self.conn.execute("SAVEPOINT held")
        self.assertEqual(await self._names_on_the_shared_connection(), ["one"])

        created = await self._provider("new")

        self.assertEqual(await self._names_on_the_shared_connection(), ["one"])
        self.assertEqual((await self.db.get_provider(created))["name"], "new")
        await self.conn.execute("RELEASE held")
        self.assertEqual(await self._names_on_the_shared_connection(), ["new", "one"])

    async def test_a_large_read_cancelled_while_it_starts_releases_its_snapshot(self):
        await self._large()
        await self.conn.create_function("slow", 1, lambda n: time.sleep(0.05 if n == 0 else 0) or n)

        task = asyncio.ensure_future(self.conn.execute("SELECT slow(n), body FROM large ORDER BY n"))
        await asyncio.sleep(0.01)
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task
        created = await self._provider("new")
        self.assertEqual((await self.db.get_provider(created))["name"], "new")

        # The statement stays open until the loop has dropped the result nobody awaits.
        for _ in range(100):
            if await self._names_on_the_shared_connection() == ["new", "one"]:
                break
            await asyncio.sleep(0.01)
        self.assertEqual(await self._names_on_the_shared_connection(), ["new", "one"])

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

    async def test_the_catalog_connection_only_reads(self):
        with self.assertRaises(sqlite3.OperationalError):
            await self.db._catalog_conn.execute("DELETE FROM providers")
        self.assertEqual([p["name"] for p in await self.db.list_providers()], ["one"])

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
        await reused.executemany("INSERT INTO numbers (n, label) VALUES (?, ?)", [(8, "a"), (9, "b")])
        self.assertEqual(await reused.fetchall(), [])
        await reused.execute("SELECT n FROM numbers WHERE n > 7 ORDER BY n")
        await reused.executescript("DELETE FROM numbers WHERE n = 9;")
        self.assertEqual(await reused.fetchall(), [])
        await self.conn.commit()

        closed = await self.conn.execute("SELECT n FROM numbers ORDER BY n")
        await closed.close()
        with self.assertRaises(sqlite3.ProgrammingError):
            await closed.fetchone()
        with self.assertRaises(sqlite3.OperationalError):
            await self.conn.execute("SELECT missing FROM numbers")
        self.assertEqual(
            [row["n"] for row in await (await self.conn.execute("SELECT n FROM numbers ORDER BY n")).fetchall()],
            [0, 1, 2, 7, 8])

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

    async def test_the_installed_driver_passes_the_proof(self):
        self.assertIsInstance(await self.conn.execute("SELECT 1"), shared_reads._StartedCursor)
        self.assertIsInstance(await self.db._catalog_conn.execute("SELECT 1"), shared_reads._StartedCursor)
        self.assertTrue(shared_reads._PROVEN)


if __name__ == "__main__":
    unittest.main()
