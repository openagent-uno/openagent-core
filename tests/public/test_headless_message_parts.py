import json
import sqlite3
import tempfile
import unittest
from importlib.resources import files
from pathlib import Path

from openagent_core.memory.db import MemoryDB
from openagent_core.memory.message_parts import (
    canonical_parts_for_messages_on_connection,
    persist_parts_for_latest_message,
)
from openagent_core.memory.message_parts_migration import MIGRATION_ID, migration_sql
from openagent_core.memory.operational.access import AccessContext
from openagent_core.memory.operational.repository import (
    project_legacy_session_async,
    projection_coverage_async,
    reconcile_pending_async,
)


class HeadlessMessageParts(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = Path(directory.name) / "history.sqlite"

    async def open(self, migration=None):
        db = MemoryDB(str(self.path))
        self.addAsyncCleanup(db.close)
        if migration is not None:
            db.add_migration(migration)
        await db.connect()
        assert db._conn is not None
        return db, db._conn

    async def write_runs(self, conn, session_id, number):
        run = {
            "run_id": f"{session_id}-run-{number}",
            "status": "COMPLETED",
            "created_at": 1_700_000_000 + number,
            "content": f"Answer {number}",
            "messages": [
                {"id": f"user-{number}", "role": "user", "content": f"Question {number}"},
                {"id": f"assistant-{number}", "role": "assistant", "content": f"Answer {number}"},
            ],
        }
        await conn.execute(
            "UPDATE sessions SET runs=?, updated_at=? WHERE session_id=?",
            (json.dumps([run]), 1_700_000_000 + number, session_id),
        )
        await conn.commit()

    async def project(self, db, conn, session_id, number):
        await db.upsert_session(session_id, client_id="reader", title=session_id)
        await self.write_runs(conn, session_id, number)
        await project_legacy_session_async(conn, session_id)
        await conn.commit()

    async def rows(self, conn, query, params=()):
        return [tuple(row) for row in await (await conn.execute(query, params)).fetchall()]

    async def foreign_key_targets(self, conn):
        return {row[2] for row in await self.rows(conn, "PRAGMA foreign_key_list(session_message_parts)")}

    async def test_boot_recovers_existing_projection_failures_and_preserves_parts(self):
        db, conn = await self.open()
        await self.project(db, conn, "changing", 1)
        await self.project(db, conn, "stable", 2)
        original = await self.rows(
            conn, "SELECT * FROM schema_migrations WHERE migration_id=?", (MIGRATION_ID,),
        )

        # Recreate the exact v1 table an older headless Core shipped. Keep the
        # completed ledger entry and materialized history from the first boot.
        await conn.execute("DROP TABLE session_message_parts")
        await conn.executescript(migration_sql())
        self.assertIn("ui_view_revisions", await self.foreign_key_targets(conn))
        await conn.execute("PRAGMA foreign_keys=OFF")
        await conn.execute(
            "INSERT INTO session_message_parts "
            "(id,tenant_id,session_id,message_id,ordinal,kind,text_content,created_at_ms) "
            "SELECT 'stable-text',tenant_id,session_id,id,0,'text',text,1 "
            "FROM session_messages WHERE session_id='stable' AND role='assistant'",
        )
        await conn.commit()
        await conn.execute("PRAGMA foreign_keys=ON")
        await self.write_runs(conn, "changing", 3)
        with self.assertRaisesRegex(sqlite3.OperationalError, "no such table: main.ui_view_revisions"):
            await conn.execute("DELETE FROM session_messages WHERE session_id='changing'")
        await conn.rollback()
        self.assertFalse(await reconcile_pending_async(conn))
        await conn.commit()
        self.assertEqual((await projection_coverage_async(conn))["failed_sessions"], 1)
        await db.close()

        _, conn = await self.open()
        self.assertEqual(await self.foreign_key_targets(conn), {"session_messages", "artifact_links"})
        self.assertEqual(
            await self.rows(conn, "SELECT * FROM schema_migrations WHERE migration_id=?", (MIGRATION_ID,)),
            original,
        )
        self.assertEqual(await self.rows(conn, "SELECT name FROM sqlite_schema WHERE name LIKE 'ui_%'"), [])
        self.assertEqual(
            await self.rows(conn, "SELECT role,text FROM session_messages WHERE session_id='changing' ORDER BY ordinal"),
            [("user", "Question 3"), ("assistant", "Answer 3")],
        )
        self.assertEqual(
            await self.rows(conn, "SELECT id,ordinal,text_content FROM session_message_parts"),
            [("stable-text", 0, "Answer 2")],
        )
        self.assertTrue((await projection_coverage_async(conn))["complete"])

    async def test_interactive_reply_reopens_and_old_readers_get_plain_text(self):
        db, conn = await self.open()
        await self.project(db, conn, "session", 1)
        parts = [{"kind": "text", "text": "Answer "}, {"kind": "ui_block", "block": {
            "version": 1, "type": "places", "fallback": "1", "title": "Places",
            "items": [{"title": "Example", "lat": 10, "lon": 20}],
        }}]
        mid = await persist_parts_for_latest_message(db, "session", role="assistant", parts=parts)
        self.assertIsNotNone(mid)
        self.assertEqual(mid, await persist_parts_for_latest_message(
            db, "session", role="assistant", parts=parts))
        tenant = (await self.rows(conn, "SELECT tenant_id FROM session_messages WHERE id=?", (mid,)))[0][0]
        principal = "user:reader"
        access = AccessContext(tenant, principal, "user", "reader", "device", frozenset({principal}), frozenset())
        await db.close()
        _, conn = await self.open()
        self.assertEqual(await canonical_parts_for_messages_on_connection(
            conn, [mid], access=access), {mid: parts})
        self.assertEqual(await self.rows(conn, "SELECT text_content FROM session_message_parts "
                                        "WHERE message_id=? ORDER BY ordinal", (mid,)), [("Answer ",), ("1",)])
        await conn.execute("DELETE FROM session_messages WHERE id=?", (mid,))
        self.assertEqual(await self.rows(conn, "SELECT * FROM session_response_blocks"), [])

    async def test_text_round_trip_and_later_view_module_install(self):
        db, conn = await self.open()
        await self.project(db, conn, "session", 1)
        text = {"kind": "text", "text": "Answer 1"}
        parts = [text, {"kind": "ui_view", "view_id": "view_abcdefgh", "revision": 1}]
        message_id = await persist_parts_for_latest_message(db, "session", role="assistant", parts=parts)
        self.assertIsNotNone(message_id)
        self.assertEqual(
            message_id,
            await persist_parts_for_latest_message(db, "session", role="assistant", parts=parts),
        )
        tenant = (await self.rows(conn, "SELECT tenant_id FROM session_messages WHERE id=?", (message_id,)))[0][0]
        principal = "user:reader"
        access = AccessContext(tenant, principal, "user", "reader", "device", frozenset({principal}), frozenset())
        self.assertEqual(
            await canonical_parts_for_messages_on_connection(conn, [message_id], access=access),
            {message_id: [text]},
        )
        await db.close()

        async def install_views(conn):
            sql = files("openagent_core.memory.operational.sql").joinpath("custom_views_v1.sql")
            await conn.executescript(sql.read_text(encoding="utf-8"))

        _, conn = await self.open(install_views)
        self.assertEqual(
            await self.foreign_key_targets(conn),
            {"session_messages", "artifact_links", "ui_view_revisions"},
        )
        self.assertEqual(
            await canonical_parts_for_messages_on_connection(conn, [message_id], access=access),
            {message_id: [text]},
        )
        with self.assertRaises(sqlite3.IntegrityError):
            await conn.execute(
                "INSERT INTO session_message_parts "
                "(id,tenant_id,session_id,message_id,ordinal,kind,ui_view_id,ui_revision,created_at_ms) "
                "VALUES ('orphan',?,'session',?,1,'ui_view','view_missing',1,1)",
                (tenant, message_id),
            )
        await conn.rollback()
        await conn.execute("DELETE FROM session_messages WHERE id=?", (message_id,))
        self.assertEqual(await self.rows(conn, "SELECT id FROM session_message_parts"), [])

    async def test_wrong_text_part_from_previous_turn_cannot_hide_accepted_input(self):
        db, conn = await self.open()
        await db.upsert_session("session", client_id="reader", title="chat")
        await self.write_runs(conn, "session", 1)
        runs = json.loads((await self.rows(conn, "SELECT runs FROM sessions"))[0][0])
        runs.insert(0, {
            "run_id": "previous", "status": "COMPLETED", "created_at": 1_700_000_000,
            "messages": [{"id": "previous-user", "role": "user", "content": "Earlier input"}],
        })
        await conn.execute("UPDATE sessions SET runs=?", (json.dumps(runs),))
        await project_legacy_session_async(conn, "session")
        await conn.commit()
        mid = await persist_parts_for_latest_message(
            db, "session", role="user", parts=[{"kind": "text", "text": "Earlier input"}]
        )
        self.assertIsNotNone(mid)
        await conn.execute("UPDATE session_messages SET source_version=1, legacy_inferred=0 "
                           "WHERE id=?", (mid,))
        await conn.execute("UPDATE session_runs SET metadata_json=?,input_json=? "
                           "WHERE id=(SELECT run_id FROM session_messages WHERE id=?)",
                           (json.dumps({"runtime_contract": 1}), json.dumps("Question 1"), mid))
        await conn.commit()
        self.assertEqual(await canonical_parts_for_messages_on_connection(
            conn, [mid], access=None), {mid: [{"kind": "text", "text": "Question 1"}]})
        self.assertEqual(await self.rows(conn, "SELECT text_content FROM session_message_parts "
                                        "WHERE message_id=?", (mid,)), [("Earlier input",)])
        for value in ({"privacy_redacted": True}, {"from_history": True}):
            await conn.execute("UPDATE session_messages SET raw_envelope_json=? WHERE id=?",
                               (json.dumps(value), mid))
            self.assertEqual(await canonical_parts_for_messages_on_connection(
                conn, [mid], access=None), {mid: [{"kind": "text", "text": "Earlier input"}]})
        await conn.execute("UPDATE session_messages SET raw_envelope_json='{}' WHERE id=?", (mid,))
        await conn.execute("UPDATE session_message_parts SET text_content='Edited' WHERE message_id=?", (mid,))
        self.assertEqual(await canonical_parts_for_messages_on_connection(
            conn, [mid], access=None), {mid: [{"kind": "text", "text": "Edited"}]})
