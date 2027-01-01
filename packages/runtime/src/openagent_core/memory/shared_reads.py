"""Read the first rows of a result in the worker step that runs its statement.

In WAL mode a connection reads one snapshot for as long as any of its statements
is unfinished, and the snapshot belongs to the connection: every coroutine that
reads through it gets the same one. ``aiosqlite`` runs ``execute`` and the fetch
that follows as two steps of its worker, so between them the statement is
unfinished. A row committed meanwhile by another connection
(``MemoryDB._isolated_write``) is then missing from the next read on this
connection, and a write on it is refused with ``SQLITE_BUSY_SNAPSHOT``.

``finish_started_reads`` makes ``execute`` read ahead in the same step. SQLite
ends a statement when it reports its last row, so a result that fits the
read-ahead is finished before another coroutine can use the connection.

What still keeps the snapshot of a connection, for every coroutine that uses it:

- a result larger than the read-ahead, until its last row is read or its cursor
  is closed or released. The driver's worker keeps the result of its last step,
  so a cursor of such a result that is dropped without ``close``, or whose
  ``execute`` was cancelled, is released by the next step on the connection:
  that step can still read the old snapshot, the one after it does not. Every
  ``MemoryDB`` method starts with a step of its own (``_ensure_connected``);
- an open transaction (``BEGIN``, ``SAVEPOINT``, or a write not yet committed),
  until it ends. This is what a transaction is for;
- a statement that code left open by driving the raw connection itself.

A read that must see every commit therefore needs a connection on which none of
these happens. ``MemoryDB`` keeps one for the catalog (providers, models, MCP
servers and the model pinned to a session), with no limit on the read-ahead.

The patch uses private parts of ``aiosqlite`` (``Connection._execute``,
``Connection._conn``, ``Cursor(conn, cursor)``, ``context.Result``). Before the
first use it proves them on a scratch database. If the proof fails, connections
are left as the driver made them and one warning is logged.
"""

from __future__ import annotations

import asyncio
import logging
import sqlite3
from collections import deque
from collections.abc import Iterable
from typing import Any, Optional

import aiosqlite

try:
    from aiosqlite.context import Result
except ImportError:  # a driver that moved the helper: the proof fails and says so
    Result = None  # type: ignore[assignment,misc]

logger = logging.getLogger(__name__)

# How much ``execute`` reads ahead on the shared connection, and always at
# least one row. The figure is an estimate of the rows, not their memory: each
# row counts 64 plus the length of its text and blob values, text in characters.
# Numbers count nothing, so 65,536 rows of twelve numeric columns stop the
# read-ahead at this figure and hold about 35 MiB, and text of four-byte
# characters holds four times its count. A caller that runs ``execute`` and
# reads a single row of a large result holds that much more than it asked for.
AHEAD_BYTES = 4 * 1024 * 1024
_ROW_OVERHEAD = 64
_CHUNK_FALLBACK = 64


def _size_zero_reads_all() -> bool:
    # Until Python 3.12 ``fetchmany`` of a size that is not positive returns every
    # remaining row. Later versions return none for 0 and refuse a negative size.
    probe = sqlite3.connect(":memory:")
    try:
        return bool(probe.execute("SELECT 1").fetchmany(0))
    finally:
        probe.close()


_SIZE_ZERO_READS_ALL = _size_zero_reads_all()


def _weight(row: Any) -> int:
    try:
        return _ROW_OVERHEAD + sum(len(value) for value in row if isinstance(value, (str, bytes)))
    except TypeError:
        return _ROW_OVERHEAD


def _run(cursor: sqlite3.Cursor, sql: str, parameters: Any, budget: Optional[int]):
    """Run a statement on a cursor that is kept and read ahead.

    Returns the rows and whether the result ended. SQLite ends a statement that
    fails itself. A failure in Python while the rows are read (a text value that
    cannot be decoded) leaves the statement open for as long as the cursor
    lives, so the statement is ended here and the cursor stays usable.
    """
    try:
        return _read(cursor, sql, parameters, budget)
    except BaseException:
        try:
            # Running another statement is the only way to end the first one
            # without closing the cursor. This one reads nothing.
            cursor.execute("SELECT 1 WHERE 0")
        except Exception:  # noqa: BLE001 - the connection is closed or interrupted
            pass
        raise


def _read(cursor: sqlite3.Cursor, sql: str, parameters: Any, budget: Optional[int]):
    cursor.execute(sql, parameters)
    if cursor.description is None:
        return None, False
    if budget is None:
        return cursor.fetchall(), True
    rows: list = []
    held = 0
    while True:
        row = cursor.fetchone()
        if row is None:
            return rows, True
        rows.append(row)
        held += _weight(row)
        if held >= budget:
            return rows, False


def _start(connection: sqlite3.Connection, sql: str, parameters: Any, budget: Optional[int]):
    cursor = connection.cursor()
    try:
        return (cursor, *_read(cursor, sql, parameters, budget))
    except BaseException:
        # Nobody gets this cursor, but the traceback of the exception keeps it,
        # and with it a statement that failed in Python while its rows were read.
        cursor.close()
        raise


class _StartedCursor(aiosqlite.Cursor):
    """A cursor that holds the rows read together with its statement."""

    def __init__(self, conn, cursor, rows, ended: bool, budget: Optional[int]) -> None:
        super().__init__(conn, cursor)
        self._budget = budget
        self._ahead: deque = deque(rows or ())
        self._ended = ended

    def _restart(self) -> None:
        self._ahead.clear()
        self._ended = False

    def __aiter__(self):
        return self._in_chunks()

    async def _in_chunks(self):
        chunk = getattr(self, "iter_chunk_size", None) or _CHUNK_FALLBACK
        while True:
            rows = await self.fetchmany(chunk)
            if not rows:
                return
            for row in rows:
                yield row

    async def execute(self, sql: str, parameters: Optional[Iterable[Any]] = None):
        self._restart()
        if parameters is None:
            parameters = []
        rows, ended = await self._conn._execute(_run, self._cursor, sql, parameters, self._budget)
        self._ahead.extend(rows or ())
        self._ended = ended
        return self

    async def executemany(self, sql: str, parameters: Iterable[Iterable[Any]]):
        self._restart()
        return await super().executemany(sql, parameters)

    async def executescript(self, sql_script: str):
        self._restart()
        return await super().executescript(sql_script)

    async def fetchone(self):
        if self._ahead:
            row = self._ahead.popleft()
            await asyncio.sleep(0)  # a fetch stays a point where other coroutines run
            return row
        if self._ended:
            await asyncio.sleep(0)
            return None
        return await super().fetchone()

    async def fetchmany(self, size: Optional[int] = None):
        if size is None:
            size = self.arraysize
        if size <= 0:
            if _SIZE_ZERO_READS_ALL:
                return await self.fetchall()
            # The driver returns no row for 0 and refuses a negative size.
            return await super().fetchmany(size)
        rows = [self._ahead.popleft() for _ in range(min(size, len(self._ahead)))]
        if len(rows) < size and not self._ended:
            wanted = size - len(rows)
            more = await super().fetchmany(wanted)
            self._ended = len(more) < wanted
            rows.extend(more)
        else:
            await asyncio.sleep(0)
        return rows

    async def fetchall(self):
        rows = list(self._ahead)
        self._ahead.clear()
        if not self._ended:
            rows.extend(await super().fetchall())
            self._ended = True
        else:
            await asyncio.sleep(0)
        return rows

    async def close(self) -> None:
        # A closed sqlite3 cursor refuses every later fetch; so does this one.
        self._restart()
        await super().close()


def _patch(conn: aiosqlite.Connection, budget: Optional[int]) -> None:
    async def start(sql: str, parameters: Optional[Iterable[Any]] = None) -> aiosqlite.Cursor:
        if parameters is None:
            parameters = []
        cursor, rows, ended = await conn._execute(_start, conn._conn, sql, parameters, budget)
        return _StartedCursor(conn, cursor, rows, ended, budget)

    async def new_cursor() -> aiosqlite.Cursor:
        return _StartedCursor(conn, await conn._execute(conn._conn.cursor), None, False, budget)

    def awaited_or_entered(step) -> Result:
        try:
            return Result(step)
        except BaseException:
            step.close()
            raise

    def execute(sql: str, parameters: Optional[Iterable[Any]] = None) -> Result:
        return awaited_or_entered(start(sql, parameters))

    def cursor() -> Result:
        return awaited_or_entered(new_cursor())

    conn.execute = execute  # type: ignore[method-assign]
    conn.cursor = cursor  # type: ignore[method-assign]


async def _prove() -> None:
    """Fail unless the patched driver reads every row once, in order, on a scratch database."""
    numbers = list(range(150))
    conn = await aiosqlite.connect(":memory:")
    try:
        await conn.executescript("CREATE TABLE proof (n INTEGER PRIMARY KEY)")
        await conn.executemany("INSERT INTO proof (n) VALUES (?)", [(n,) for n in numbers])
        await conn.commit()
        query = "SELECT n FROM proof ORDER BY n"
        for budget in (1, 40 * _ROW_OVERHEAD, None):
            _patch(conn, budget)
            cursor = await conn.execute(query)
            if not isinstance(cursor, aiosqlite.Cursor) or not cursor.description:
                raise RuntimeError("cursor")
            read = [row[0] for row in await cursor.fetchall()]
            cursor = await conn.execute(query)
            one = []
            while (row := await cursor.fetchone()) is not None:
                one.append(row[0])
            async with conn.execute(query) as cursor:
                iterated = [row[0] async for row in cursor]
            cursor = await conn.execute(query)
            mixed = [(await cursor.fetchone())[0]]
            mixed += [row[0] for row in await cursor.fetchmany(70)]
            mixed += [row[0] for row in await cursor.fetchall()]
            await cursor.execute("SELECT n FROM proof WHERE n < ? ORDER BY n", (5,))
            reused = [row[0] for row in await cursor.fetchmany(10)]
            async with conn.cursor() as cursor:
                await cursor.execute(query)
                own = [row[0] async for row in cursor]
            written = await conn.execute("UPDATE proof SET n = n WHERE n = ?", (3,))
            await conn.rollback()
            if ([read, one, iterated, mixed, own] != [numbers] * 5 or reused != numbers[:5]
                    or written.description is not None or written.rowcount != 1):
                raise RuntimeError("rows")
    finally:
        await conn.close()


_PROVEN: Optional[bool] = None


async def _proven() -> bool:
    global _PROVEN
    if _PROVEN is None:
        try:
            await _prove()
            _PROVEN = True
        except Exception as error:  # noqa: BLE001 - any difference means the driver changed
            _PROVEN = False
            logger.warning(
                "aiosqlite %s does not behave as the read-ahead of database connections expects (%s). "
                "Connections keep the driver's own cursors: a read can miss a row that another "
                "connection committed while a statement was open.",
                getattr(aiosqlite, "__version__", "?"), type(error).__name__,
            )
    return _PROVEN


async def finish_started_reads(conn: aiosqlite.Connection, *, budget: Optional[int] = AHEAD_BYTES) -> bool:
    """Make ``conn.execute`` read ahead, up to ``budget`` bytes of rows or without a limit.

    Returns whether the connection was changed. It is left as it is when the
    installed driver does not pass the proof.
    """
    if not await _proven():
        return False
    _patch(conn, budget)
    return True
