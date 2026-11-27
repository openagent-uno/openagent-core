"""Durable, replaceable state for a computer controller, with one active controller at a time.

A controller of task computers (`RemoteComputers` with its `TaskComputerBroker`)
keeps two kinds of state:

- **decisions**: the volume records of `SealedVolumes` (writer of record,
  generation floor, retired placements, transfers and their proofs) and the
  broker's tables;
- **data**: the sealed archives, the canonical disk of each computer.

By default both live on the controller's own disk (`FileVolumeStore`, the
layout used before this module) and in the broker's SQLite file, which ties
the controller to one host. This module lets a host keep them in a database
it already operates (SQLite or PostgreSQL through SQLAlchemy) so that another
controller process can take over:

- `ControllerAuthority` is a lease in that database, one row per controller
  scope. Taking over an expired lease increments its **token**; the token
  never goes back. A controller is active only while its lease is current,
  by the database's clock, and by its own monotonic clock with a safety
  margin, so it stops acting before anyone else can take over.
- Every write of the state checks, **in the same transaction**, that the lease
  row still names this holder and token and has not expired. A controller
  that paused, was partitioned or came back after a takeover has its writes
  refused (`StaleAuthority`), whatever it believes. On PostgreSQL the check
  takes a share lock on the lease row, so a takeover waits for writes already
  under way and every later write sees it. No consensus of its own: the
  database's transactions decide.
- `SqlVolumeStore` keeps the volume records there; their archives go to an
  archive store the host chooses: the same database (`SqlVolumeStore` itself)
  or another one. Decisions and data are separate on purpose: a takeover with
  the records but without the archive a record names refuses to start the
  computer (`volume_unavailable`) instead of starting it empty.
- `ControllerAuthority.fence(engine)` applies the same check to every
  transaction of another engine, for the broker.
- `migrate_volumes` and `migrate_tables` copy an existing controller's
  state into the database once, leaving the source untouched.

What it does not do: fence the nodes. A placement still connected to a
controller that lost its lease keeps its connection until that controller
closes it (it does so as soon as it sees the loss) or the host's node lease
ends; one node serves a placement to one connection at a time.
"""

from __future__ import annotations

import contextlib
import hashlib
import json
import os
import secrets
import socket
import time
from pathlib import Path
from typing import Any, Callable, Iterator

import sqlalchemy as sa
from sqlalchemy import event

from .capabilities import CapabilityUnavailable

# Version of this contract. A host reads it to know whether the installed
# runtime can keep a controller's state in its database (1) or only on the
# controller's own disk (no constant).
CONTROLLER_STORE_CONTRACT = 1

schema = sa.MetaData()
leases = sa.Table(
    "oa_controller_lease",
    schema,
    sa.Column("scope", sa.String(200), primary_key=True),
    sa.Column("holder", sa.String(200), nullable=False),
    sa.Column("token", sa.BigInteger, nullable=False),
    sa.Column("endpoint", sa.Text),
    sa.Column("expires_at", sa.Float, nullable=False),
    sa.Column("acquired_at", sa.Float, nullable=False),
)
volume_records = sa.Table(
    "oa_volume_record",
    schema,
    sa.Column("allocation", sa.String(256), primary_key=True),
    sa.Column("record", sa.Text, nullable=False),
    sa.Column("version", sa.BigInteger, nullable=False),
    sa.Column("token", sa.BigInteger, nullable=False),
)
volume_archives = sa.Table(
    "oa_volume_archive",
    schema,
    sa.Column("allocation", sa.String(256), primary_key=True),
    sa.Column("sha256", sa.String(64), primary_key=True),
    sa.Column("data", sa.LargeBinary, nullable=False),
)


class StaleAuthority(CapabilityUnavailable):
    """This controller is not the active one: its lease ended or was taken over."""

    code = "stale_authority"


class VolumeUnavailable(CapabilityUnavailable):
    code = "volume_unavailable"


def default_record(allocation: str) -> dict[str, Any]:
    return {"allocation": allocation, "floor": 0, "epoch": 0, "writer": None, "admitted": None,
            "retired": [], "latest": None, "archives": {}, "transfers": {}, "revoked": False}


def _untouched(record: dict[str, Any]) -> bool:
    return record == default_record(record.get("allocation"))


def initialize(engine) -> None:
    """Create the tables once; concurrent controllers serialize the DDL."""
    with engine.begin() as con:
        if con.dialect.name == "postgresql":
            con.execute(sa.text("SELECT pg_advisory_xact_lock(689358472606998102)"))
        schema.create_all(con)


def _database_now(con) -> float:
    """The database's wall clock: every controller compares leases to the same one."""
    if con.dialect.name == "postgresql":
        return float(con.execute(sa.text("SELECT extract(epoch from clock_timestamp())")).scalar_one())
    return time.time()


def _insert_ignore(con, table, values):
    if con.dialect.name == "postgresql":
        from sqlalchemy.dialects.postgresql import insert
    else:
        from sqlalchemy.dialects.sqlite import insert
    con.execute(insert(table).values(**values).on_conflict_do_nothing())


def _locked(con, query, *, share=False):
    if con.dialect.name == "postgresql":
        query = query.with_for_update(read=share)
    return con.execute(query).first()


def holder_name(prefix: str | None = None) -> str:
    """A holder identity unique to this process: host, process and a random part."""
    base = prefix or socket.gethostname()
    return f"{base[:120]}/{os.getpid()}/{secrets.token_hex(6)}"


class ControllerAuthority:
    """One active controller per scope, by a lease with a monotonic token in the database.

    `acquire()` takes an expired or free lease (token + 1) or renews this
    holder's own; it returns whether this controller is active. Call it at
    least every `ttl / 3`. `active` is False as soon as the lease may have
    ended by this process's monotonic clock (`ttl - margin` after the last
    successful renewal began), before the database lets anyone take over.
    """

    def __init__(self, engine, scope: str, holder: str, *, ttl: float = 15.0, margin: float = 3.0,
                 endpoint: str | None = None, clock: Callable[[], float] = time.monotonic):
        if engine.dialect.name not in {"sqlite", "postgresql"}:
            raise ValueError("A controller lease requires SQLite or PostgreSQL")
        if not isinstance(scope, str) or not scope or len(scope.encode()) > 200:
            raise ValueError("Invalid controller scope")
        if not isinstance(holder, str) or not holder or len(holder.encode()) > 200:
            raise ValueError("Invalid controller holder")
        if not 0 < margin < ttl <= 300:
            raise ValueError("The margin must be positive and shorter than the lease")
        self.engine, self.scope, self.holder = engine, scope, holder
        self.ttl, self.margin, self.endpoint, self.clock = float(ttl), float(margin), endpoint, clock
        self.token: int | None = None
        self._deadline = 0.0
        self.transitions: list[dict[str, Any]] = []

    @property
    def active(self) -> bool:
        return self.token is not None and self.clock() < self._deadline

    def _lose(self, reason: str):
        if self.token is not None:
            self.transitions.append({"event": "lost", "token": self.token, "reason": reason, "at": time.time()})
        self.token = None
        self._deadline = 0.0

    def acquire(self) -> bool:
        started = self.clock()
        try:
            with self.engine.begin() as con:
                _insert_ignore(con, leases, {"scope": self.scope, "holder": "", "token": 0, "endpoint": None,
                                             "expires_at": 0.0, "acquired_at": 0.0})
                row = _locked(con, sa.select(leases).where(leases.c.scope == self.scope))
                now = _database_now(con)
                mine = row.holder == self.holder and self.token is not None and row.token == self.token
                if mine and row.expires_at > now:
                    con.execute(leases.update().where(leases.c.scope == self.scope)
                                .values(expires_at=now + self.ttl, endpoint=self.endpoint))
                    token = row.token
                elif row.expires_at <= now:
                    token = row.token + 1
                    con.execute(leases.update().where(leases.c.scope == self.scope)
                                .values(holder=self.holder, token=token, expires_at=now + self.ttl,
                                        acquired_at=now, endpoint=self.endpoint))
                else:
                    self._lose("held_by_another")
                    return False
        except sa.exc.SQLAlchemyError:
            # Unknown outcome: act as not active until a renewal succeeds.
            self._lose("store_unavailable")
            return False
        if token != self.token:
            self.transitions.append({"event": "acquired", "token": token, "at": time.time()})
        self.token, self._deadline = token, started + self.ttl - self.margin
        return True

    def release(self) -> None:
        """End this holder's lease now (the token stays, the next holder takes the next one)."""
        token, self.token, self._deadline = self.token, None, 0.0
        if token is None:
            return
        with contextlib.suppress(sa.exc.SQLAlchemyError), self.engine.begin() as con:
            con.execute(leases.update().where(leases.c.scope == self.scope, leases.c.holder == self.holder,
                                              leases.c.token == token).values(expires_at=0.0))

    def current(self) -> dict[str, Any] | None:
        """The lease row as stored: holder, token, endpoint, expiry (database clock)."""
        with self.engine.connect() as con:
            row = con.execute(sa.select(leases).where(leases.c.scope == self.scope)).first()
            return None if row is None else dict(row._mapping) | {"now": _database_now(con)}

    def check(self, con) -> int:
        """Inside a writing transaction: refuse unless this holder's lease is current. Returns the token."""
        token = self.token
        if token is None or not self.active:
            raise StaleAuthority("This controller is not the active one")
        row = _locked(con, sa.select(leases.c.holder, leases.c.token, leases.c.expires_at)
                      .where(leases.c.scope == self.scope), share=True)
        if row is None or row.holder != self.holder or row.token != token or row.expires_at <= _database_now(con):
            self._lose("superseded")
            raise StaleAuthority("This controller's lease was taken over or expired")
        return token

    def fence(self, engine) -> None:
        """Check this lease at the start of every transaction of `engine` (sync or async)."""
        target = getattr(engine, "sync_engine", engine)

        @event.listens_for(target, "begin")
        def _begin(connection):
            self.check(connection)

    async def maintain(self, interval: float, on_change: Callable[[bool], Any] | None = None):
        """Renew (or try to take) the lease every `interval` seconds; report transitions."""
        import asyncio

        if not 0 < interval <= (self.ttl - self.margin) / 2:
            raise ValueError("Renew at least twice within the lease less its margin")
        was = None
        while True:
            now = await asyncio.to_thread(self.acquire)
            if now != was and on_change is not None:
                result = on_change(now)
                if asyncio.iscoroutine(result):
                    await result
            was = now
            await asyncio.sleep(interval)


class FileVolumeStore:
    """Volume records and archives on the controller's disk: the layout of earlier releases.

    Records are updated under an exclusive file lock, so controllers on
    this host agree; it does not let a controller on another host take over.
    """

    def __init__(self, root):
        self.root = Path(root)
        self.root.mkdir(mode=0o700, parents=True, exist_ok=True)

    def _dir(self, allocation, create=True):
        path = self.root / hashlib.sha256(allocation.encode()).hexdigest()[:32]
        if create:
            (path / "archives").mkdir(mode=0o700, parents=True, exist_ok=True)
        return path

    @contextlib.contextmanager
    def record(self, allocation) -> Iterator[tuple[dict, Callable[[], None]]]:
        import fcntl

        path = self._dir(allocation)
        with (path / "record.lock").open("a+b") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            file = path / "record.json"
            record = json.loads(file.read_text()) if file.exists() else default_record(allocation)

            def save():
                temporary = file.with_suffix(".tmp")
                temporary.write_text(json.dumps(record, sort_keys=True))
                os.replace(temporary, file)

            yield record, save

    def write_archive(self, allocation, sha256: str, data: bytes) -> None:
        path = self._dir(allocation) / "archives" / sha256
        if not path.exists():
            temporary = path.with_suffix(".tmp")
            temporary.write_bytes(data)
            os.replace(temporary, path)

    def read_archive(self, allocation, sha256: str) -> bytes:
        try:
            return (self._dir(allocation, create=False) / "archives" / sha256).read_bytes()
        except FileNotFoundError:
            raise VolumeUnavailable("The sealed archive of this computer is not available here") from None

    def has_archive(self, allocation, sha256: str) -> bool:
        return (self._dir(allocation, create=False) / "archives" / sha256).is_file()

    def allocations(self) -> Iterator[str]:
        for file in sorted(self.root.glob("*/record.json")):
            with contextlib.suppress(OSError, ValueError, KeyError, TypeError):
                yield json.loads(file.read_text())["allocation"]


class SqlVolumeStore:
    """Volume records in a database, written only under the controller's current lease.

    `archives` is where sealed archives go: by default this database (the
    data then follows the records), or another archive store, for example a
    `FileVolumeStore` or an object store adapter with the same three methods.
    """

    def __init__(self, engine, authority: ControllerAuthority | None = None, *, archives=None):
        if engine.dialect.name not in {"sqlite", "postgresql"}:
            raise ValueError("Volume records require SQLite or PostgreSQL")
        self.engine, self.authority = engine, authority
        self.archives = self if archives is None else archives

    def _fenced(self, con) -> int:
        return self.authority.check(con) if self.authority is not None else 0

    @contextlib.contextmanager
    def record(self, allocation) -> Iterator[tuple[dict, Callable[[], None]]]:
        with self.engine.begin() as con:
            _insert_ignore(con, volume_records, {"allocation": allocation, "record": json.dumps(default_record(allocation)),
                                                 "version": 0, "token": 0})
            row = _locked(con, sa.select(volume_records).where(volume_records.c.allocation == allocation))
            record = json.loads(row.record)
            changes = []

            def save():
                changes.append(True)

            yield record, save
            if changes:
                token = self._fenced(con)
                if token < row.token:
                    raise StaleAuthority("A later controller already wrote this record")
                con.execute(volume_records.update().where(volume_records.c.allocation == allocation)
                            .values(record=json.dumps(record, sort_keys=True), version=row.version + 1, token=token))

    def peek(self, allocation) -> dict[str, Any] | None:
        """The stored record without locking or writing, None when there is none."""
        with self.engine.connect() as con:
            row = con.execute(sa.select(volume_records).where(volume_records.c.allocation == allocation)).first()
            return None if row is None else json.loads(row.record) | {"_version": row.version, "_token": row.token}

    # The archive store of this database.

    def write_archive(self, allocation, sha256: str, data: bytes) -> None:
        with self.engine.begin() as con:
            self._fenced(con)
            _insert_ignore(con, volume_archives, {"allocation": allocation, "sha256": sha256, "data": data})

    def read_archive(self, allocation, sha256: str) -> bytes:
        with self.engine.connect() as con:
            data = con.execute(sa.select(volume_archives.c.data).where(
                volume_archives.c.allocation == allocation, volume_archives.c.sha256 == sha256)).scalar()
        if data is None:
            raise VolumeUnavailable("The sealed archive of this computer is not in the store")
        return bytes(data)

    def has_archive(self, allocation, sha256: str) -> bool:
        with self.engine.connect() as con:
            return con.execute(sa.select(sa.func.count()).select_from(volume_archives).where(
                volume_archives.c.allocation == allocation, volume_archives.c.sha256 == sha256)).scalar_one() > 0


def migrate_volumes(source: FileVolumeStore, target: SqlVolumeStore) -> list[str]:
    """Copy each record of `source` that `target` does not have yet, archives first.

    Run once by the active controller before it serves; idempotent, and the
    source is left as it was. Returns the allocations copied."""
    copied = []
    for allocation in source.allocations():
        with source.record(allocation) as (original, _):
            original = json.loads(json.dumps(original))
        for sha256 in original.get("archives", {}):
            if not target.archives.has_archive(allocation, sha256):
                target.archives.write_archive(allocation, sha256, source.read_archive(allocation, sha256))
        with target.record(allocation) as (record, save):
            if _untouched(record):
                record.clear()
                record.update(original)
                save()
                copied.append(allocation)
    return copied


async def migrate_tables(source, target, tables) -> dict[str, int]:
    """Copy `tables` (SQLAlchemy tables) from the `source` engine into the `target` engine.

    Only into empty target tables: a target that already holds state is never
    overwritten. Both are async engines; the target must already have the
    tables. Returns the rows copied per table."""
    counts = {}
    async with source.connect() as reading:
        rows = {table.name: [dict(row._mapping) for row in await reading.execute(sa.select(table))] for table in tables}
    async with target.begin() as con:
        for table in tables:
            present = (await con.execute(sa.select(sa.func.count()).select_from(table))).scalar_one()
            if present or not rows[table.name]:
                counts[table.name] = 0
                continue
            await con.execute(table.insert(), rows[table.name])
            counts[table.name] = len(rows[table.name])
    return counts
