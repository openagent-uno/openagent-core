"""Durable controller state: one active controller by a lease with a monotonic token.

Runs on SQLite files; with ``OPENAGENT_TEST_POSTGRES_URL`` (a disposable
PostgreSQL database the test may create tables in) the same cases also run
on PostgreSQL.
"""

import asyncio
import hashlib
import json
import os
import threading
import unittest
import uuid
from pathlib import Path
from tempfile import TemporaryDirectory

import sqlalchemy as sa

from openagent_core.controller_store import (
    CONTROLLER_STORE_CONTRACT,
    ControllerAuthority,
    FileVolumeStore,
    MigrationConflict,
    ScopeMismatch,
    SqlVolumeStore,
    StaleAuthority,
    initialize,
    migrate_tables,
    migrate_volumes,
)
from openagent_core.remote_computers import SealedVolumes, VolumeRefused

POSTGRES = os.environ.get("OPENAGENT_TEST_POSTGRES_URL")


class Clock:
    def __init__(self):
        self.now = 1000.0

    def __call__(self):
        return self.now


class Cases:
    """Shared by the SQLite and PostgreSQL variants: `self.url` names a fresh database."""

    def engine(self):
        engine = sa.create_engine(self.url, poolclass=sa.pool.NullPool)
        self.addCleanup(engine.dispose)
        return engine

    def authority(self, holder, *, ttl=4.0, margin=1.0, clock=None):
        return ControllerAuthority(self.engine(), self.scope, holder, ttl=ttl, margin=margin, clock=clock or Clock())

    def setUp(self):
        self.scope = "installation-1/agent-" + uuid.uuid4().hex[:8]
        initialize(self.engine(), self.scope)

    def expire(self, authority):
        """End `authority`'s lease in the database, as its expiry would."""
        with authority.engine.begin() as con:
            con.execute(sa.text("UPDATE oa_controller_lease SET expires_at = 0 WHERE scope = :s"), {"s": self.scope})

    def test_one_holder_at_a_time_and_the_token_only_grows(self):
        self.assertEqual(CONTROLLER_STORE_CONTRACT, 1)
        a, b = self.authority("a"), self.authority("b")
        self.assertTrue(a.acquire())
        first = a.token
        self.assertFalse(b.acquire())
        self.assertTrue(a.acquire())
        self.assertEqual(a.token, first)  # a renewal keeps the token
        self.expire(a)
        self.assertTrue(b.acquire())
        self.assertGreater(b.token, first)
        # A comes back: its renewal finds another holder, it is not active.
        self.assertFalse(a.acquire())
        self.assertFalse(a.active)
        self.assertEqual(a.current()["holder"], "b")
        # A release ends the lease at once, the next holder takes the next token.
        second = b.token
        b.release()
        self.assertTrue(a.acquire())
        self.assertEqual(a.token, second + 1)

    def test_a_controller_stops_acting_before_its_lease_can_be_taken(self):
        clock = Clock()
        a = self.authority("a", ttl=4.0, margin=1.0, clock=clock)
        self.assertTrue(a.acquire())
        clock.now += 2.9
        self.assertTrue(a.active)
        clock.now += 0.2  # ttl - margin after the renewal began
        self.assertFalse(a.active)
        # Not active by its own clock: its writes are refused even if the row is still its own.
        store = SqlVolumeStore(self.engine(), a)
        with self.assertRaises(StaleAuthority):
            with store.record("desk") as (record, save):
                record["floor"] = 1
                save()

    def test_concurrent_controllers_one_wins(self):
        authorities = [self.authority(f"c{index}") for index in range(6)]
        results, barrier = {}, threading.Barrier(len(authorities))

        def race(authority):
            barrier.wait()
            results[authority.holder] = authority.acquire()

        threads = [threading.Thread(target=race, args=(authority,)) for authority in authorities]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        self.assertEqual(sum(results.values()), 1, results)

    def test_a_stale_controller_cannot_change_the_volume_record(self):
        a, b = self.authority("a"), self.authority("b")
        self.assertTrue(a.acquire())
        volumes_a = SealedVolumes(SqlVolumeStore(self.engine(), a))
        volumes_a.begin("desk", "machine-1", 1)
        data = b"sealed disk"
        sha = hashlib.sha256(data).hexdigest()
        self.expire(a)  # A pauses; B takes over
        self.assertTrue(b.acquire())
        volumes_b = SealedVolumes(SqlVolumeStore(self.engine(), b))
        before = volumes_b.state("desk")
        # A still believes it is active (its own clock): the database refuses.
        self.assertTrue(a.active)
        with self.assertRaises(StaleAuthority):
            volumes_a.seal("desk", "machine-1", 1, data, sha)
        with self.assertRaises(StaleAuthority):
            volumes_a.attest("desk", "machine-1", 1, 7)  # would raise the admission epoch
        with self.assertRaises(StaleAuthority):
            volumes_a.revoke("desk")
        self.assertFalse(a.active)
        self.assertEqual(volumes_b.state("desk"), before)
        self.assertEqual(before["writer"], {"machine": "machine-1", "generation": 1})
        # B continues the same writer of record, then seals it.
        self.assertIsNone(volumes_b.begin("desk", "machine-1", 1))
        volumes_b.seal("desk", "machine-1", 1, data, sha)
        self.assertEqual(volumes_b.read("desk", sha), data)
        self.assertEqual(volumes_b.state("desk")["writer"], None)

    def test_records_without_their_archive_never_start_a_computer_empty(self):
        a = self.authority("a")
        self.assertTrue(a.acquire())
        root = Path(self.enterContext(TemporaryDirectory()))
        # Decisions in the database, data on the first host's disk.
        volumes = SealedVolumes(SqlVolumeStore(self.engine(), a, archives=FileVolumeStore(root / "host-a")))
        volumes.begin("desk", "machine-1", 1)
        data = b"only on host a"
        sha = hashlib.sha256(data).hexdigest()
        volumes.seal("desk", "machine-1", 1, data, sha)
        # Host A is lost with its disk; another controller has the records only.
        b = self.authority("b")
        self.expire(a)
        self.assertTrue(b.acquire())
        survivor = SealedVolumes(SqlVolumeStore(self.engine(), b, archives=FileVolumeStore(root / "host-b")))
        with self.assertRaises(VolumeRefused) as refused:
            survivor.begin("desk", "machine-2", 2)
        self.assertEqual(refused.exception.code, "volume_unavailable")
        self.assertIsNone(survivor.state("desk")["writer"])
        with self.assertRaises(VolumeRefused):
            survivor.read("desk", sha)

    def test_existing_file_state_moves_into_the_store_once(self):
        root = Path(self.enterContext(TemporaryDirectory()))
        local = SealedVolumes(root / "volumes")  # an existing controller's directory
        local.begin("desk", "machine-1", 1)
        data = b"before the migration"
        sha = hashlib.sha256(data).hexdigest()
        local.seal("desk", "machine-1", 1, data, sha)
        local.begin("other", "machine-9", 3)
        source_bytes = {path: path.read_bytes() for path in (root / "volumes").rglob("*") if path.is_file()}
        a = self.authority("a")
        self.assertTrue(a.acquire())
        target = SqlVolumeStore(self.engine(), a)
        self.assertEqual(migrate_volumes(FileVolumeStore(root / "volumes"), target), {"state": "copied", "records": 2, "archives": 1})
        self.assertEqual(migrate_volumes(FileVolumeStore(root / "volumes"), target)["state"], "already_complete")
        moved = SealedVolumes(target)
        self.assertEqual(moved.state("desk"), local.state("desk"))
        self.assertEqual(moved.state("other")["writer"], {"machine": "machine-9", "generation": 3})
        self.assertEqual(moved.read("desk", sha), data)
        self.assertEqual({path: path.read_bytes() for path in (root / "volumes").rglob("*") if path.is_file()}, source_bytes)

    def test_the_broker_engine_is_fenced_by_the_same_lease(self):
        from sqlalchemy.ext.asyncio import create_async_engine

        async def scenario():
            url = self.url.replace("sqlite://", "sqlite+aiosqlite://").replace("postgresql+psycopg://", "postgresql+psycopg://")
            engine = create_async_engine(url, poolclass=sa.pool.NullPool)
            table = sa.Table("broker_probe_" + uuid.uuid4().hex[:6], sa.MetaData(), sa.Column("id", sa.Integer, primary_key=True))
            async with engine.begin() as con:
                await con.run_sync(table.metadata.create_all)
            a, b = self.authority("a"), self.authority("b")
            self.assertTrue(a.acquire())
            a.fence(engine)
            async with engine.begin() as con:
                await con.execute(table.insert().values(id=1))
            self.expire(a)
            self.assertTrue(b.acquire())
            with self.assertRaises(StaleAuthority):
                async with engine.begin() as con:
                    await con.execute(table.insert().values(id=2))
            async with engine.connect() as con:
                pass  # a connection without a transaction is not a write
            await engine.dispose()
            reader = sa.create_engine(self.url, poolclass=sa.pool.NullPool)
            with reader.connect() as con:
                self.assertEqual([row.id for row in con.execute(sa.select(table))], [1])
            reader.dispose()

        asyncio.run(scenario())

    def test_tables_are_copied_once_in_batches_and_conflicts_stop(self):
        from sqlalchemy.ext.asyncio import create_async_engine

        async def scenario():
            root = Path(self.enterContext(TemporaryDirectory()))
            table = sa.Table("copied_" + uuid.uuid4().hex[:6], sa.MetaData(), sa.Column("id", sa.Integer, primary_key=True),
                             sa.Column("value", sa.Text))
            source = create_async_engine("sqlite+aiosqlite:///" + str(root / "source.db"))
            target = create_async_engine(self.url.replace("sqlite://", "sqlite+aiosqlite://"), poolclass=sa.pool.NullPool)
            for engine in (source, target):
                async with engine.begin() as con:
                    await con.run_sync(table.metadata.create_all)
            rows = [{"id": index, "value": f"row {index}"} for index in range(1, 1201)]
            async with source.begin() as con:
                await con.execute(table.insert(), rows)
            inserts = []

            @sa.event.listens_for(target.sync_engine, "before_cursor_execute")
            def count(conn, cursor, statement, parameters, context, executemany):
                if statement.startswith("INSERT INTO " + table.name):
                    inserts.append(len(parameters) if executemany else 1)

            report = await migrate_tables(source, target, [table], name="broker", batch=100)
            self.assertEqual(report, {table.name: {"state": "copied", "rows": 1200}})
            self.assertEqual(inserts, [100] * 12)  # streamed in batches, never all rows at once
            # A retry recognizes the completed copy, even after the target moved on.
            async with target.begin() as con:
                await con.execute(table.delete().where(table.c.id == 1))
            self.assertEqual((await migrate_tables(source, target, [table], name="broker"))[table.name]["state"], "already_complete")
            # The earlier source changed after its copy: a conflict, nothing written.
            async with source.begin() as con:
                await con.execute(table.insert().values(id=5000, value="later"))
            with self.assertRaises(MigrationConflict):
                await migrate_tables(source, target, [table], name="broker")
            async with source.connect() as con:
                self.assertEqual((await con.execute(sa.select(sa.func.count()).select_from(table))).scalar_one(), 1201)
            # Another target table that already holds different rows: a conflict, untouched.
            other = sa.Table("other_" + uuid.uuid4().hex[:6], sa.MetaData(), sa.Column("id", sa.Integer, primary_key=True))
            for engine in (source, target):
                async with engine.begin() as con:
                    await con.run_sync(other.metadata.create_all)
            async with source.begin() as con:
                await con.execute(other.insert(), [{"id": 1}, {"id": 2}])
            async with target.begin() as con:
                await con.execute(other.insert(), [{"id": 7}])
            with self.assertRaises(MigrationConflict) as conflict:
                await migrate_tables(source, target, [other], name="broker")
            self.assertEqual(conflict.exception.details["table"], other.name)
            async with target.connect() as con:
                self.assertEqual([row.id for row in await con.execute(sa.select(other))], [7])
            # The same rows already there (a copy that stopped before its marker): recognized.
            async with target.begin() as con:
                await con.execute(other.delete())
                await con.execute(other.insert(), [{"id": 1}, {"id": 2}])
            self.assertEqual((await migrate_tables(source, target, [other], name="broker"))[other.name]["state"], "already_complete")
            await source.dispose()
            await target.dispose()

        asyncio.run(scenario())

    def test_volume_migration_stops_on_unreadable_or_conflicting_state(self):
        root = Path(self.enterContext(TemporaryDirectory()))
        local = SealedVolumes(root / "volumes")
        local.begin("desk", "machine-1", 1)
        data = b"sealed"
        sha = hashlib.sha256(data).hexdigest()
        local.seal("desk", "machine-1", 1, data, sha)
        local.begin("broken", "machine-2", 1)
        broken = root / "volumes" / hashlib.sha256(b"broken").hexdigest()[:32] / "record.json"
        broken.write_text("{not json")
        a = self.authority("a")
        self.assertTrue(a.acquire())
        target = SqlVolumeStore(self.engine(), a)
        with self.assertRaises(MigrationConflict) as unreadable:
            migrate_volumes(FileVolumeStore(root / "volumes"), target)
        self.assertEqual(unreadable.exception.details["unreadable"], [str(broken)])
        self.assertIsNone(target.peek("desk"))  # nothing written before the stop
        broken.write_text(json.dumps({"allocation": "broken", "floor": 0, "epoch": 0, "writer": None, "admitted": None,
                                      "retired": [], "latest": None, "archives": {}, "transfers": {}, "revoked": False}))
        # The target already holds this computer differently: stop, keep both.
        with target.record("desk") as (record, save):
            record["floor"] = 9
            save()
        with self.assertRaises(MigrationConflict) as conflict:
            migrate_volumes(FileVolumeStore(root / "volumes"), target)
        self.assertEqual(conflict.exception.details["allocation"], "desk")
        self.assertEqual(target.peek("desk")["floor"], 9)
        self.assertEqual(local.state("desk")["latest"], sha)
        # A corrupted earlier archive is never copied as the computer's disk.
        fresh = SqlVolumeStore(self.engine(), a)
        with fresh.record("desk") as (record, save):
            record.clear()
            record.update(json.loads(json.dumps(__import__("openagent_core.controller_store", fromlist=["x"]).default_record("desk"))))
            save()
        archive = root / "volumes" / hashlib.sha256(b"desk").hexdigest()[:32] / "archives" / sha
        archive.write_bytes(b"tampered")
        with self.assertRaises(MigrationConflict) as tampered:
            migrate_volumes(FileVolumeStore(root / "volumes"), fresh)
        self.assertEqual(tampered.exception.details["archive"], sha)

    def test_a_schema_serves_one_scope(self):
        # The same allocation under two synthetic installation identities on one schema.
        a = self.authority("a")
        self.assertTrue(a.acquire())
        SealedVolumes(SqlVolumeStore(self.engine(), a)).begin("shared-allocation", "machine-1", 1)
        with self.assertRaises(ScopeMismatch):
            initialize(self.engine(), "another-installation/workspace/agent")
        intruder = ControllerAuthority(self.engine(), "another-installation/workspace/agent", "x", ttl=4, margin=1, clock=Clock())
        self.assertFalse(intruder.acquire())
        self.assertEqual(intruder.transitions, [])
        self.assertEqual(SqlVolumeStore(self.engine()).peek("shared-allocation")["writer"], {"machine": "machine-1", "generation": 1})
        engine = self.engine()
        with engine.connect() as con:
            self.assertEqual([row.scope for row in con.execute(sa.text("SELECT scope FROM oa_controller_lease"))], [self.scope])


class SqliteStore(Cases, unittest.TestCase):
    def setUp(self):
        self.url = "sqlite:///" + str(Path(self.enterContext(TemporaryDirectory())) / "controller.db")
        super().setUp()


@unittest.skipUnless(POSTGRES, "set OPENAGENT_TEST_POSTGRES_URL to a disposable PostgreSQL database")
class PostgresStore(Cases, unittest.TestCase):
    def setUp(self):
        # One schema per case, as a host gives one to each controller.
        name = "case_" + uuid.uuid4().hex[:12]
        admin = sa.create_engine(POSTGRES, poolclass=sa.pool.NullPool)
        with admin.begin() as con:
            con.execute(sa.text(f"CREATE SCHEMA {name}"))
        admin.dispose()
        self.url = POSTGRES + ("&" if "?" in POSTGRES else "?") + "options=-csearch_path%3D" + name
        super().setUp()


class FileStoreKeepsItsLayout(unittest.TestCase):
    def test_the_default_store_reads_and_writes_the_earlier_layout(self):
        root = Path(self.enterContext(TemporaryDirectory()))
        volumes = SealedVolumes(root)
        volumes.begin("desk", "machine-1", 1)
        directory = root / hashlib.sha256(b"desk").hexdigest()[:32]
        self.assertEqual(json.loads((directory / "record.json").read_text())["writer"], {"machine": "machine-1", "generation": 1})
        data = b"disk"
        sha = hashlib.sha256(data).hexdigest()
        volumes.seal("desk", "machine-1", 1, data, sha)
        self.assertEqual((directory / "archives" / sha).read_bytes(), data)
