"""Public history additions must survive paging without making a second ledger."""
import json
import tempfile
import unittest
from pathlib import Path

import aiosqlite

from openagent_core import ExecutionContext, PrincipalRef, RunRequest
from openagent_core.memory.operational.access import AccessContext
from openagent_core.memory.operational.repository import repair_session_activity
from openagent_core.memory.transcript_activity import transcript_after
from openagent_storage_sqlite import SqliteRuntimeStore


class Activity(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        path = Path(tmp.name) / "activity.db"
        self.store = SqliteRuntimeStore(path)
        await self.store.start()
        self.addAsyncCleanup(self.store.close)
        self.db = self.store.connection
        self.reader = await aiosqlite.connect(path)
        self.reader.row_factory = aiosqlite.Row
        self.addAsyncCleanup(self.reader.close)
        p = self.principal = PrincipalRef("test", "tenant", "user")
        self.access = AccessContext("tenant", p.key, "user", "user", "device",
                                    frozenset({p.key}), frozenset({("user", p.key)}))
        ctx = ExecutionContext(p, p, p, "chat", "agent", (p,))
        await self.store.accept(RunRequest("r", "chat", "key", "Start"), ctx)
        await self.store.transition("r", "running")

    async def read(self, indices=None):
        rows = [dict(r) for r in self.db.execute(
            "SELECT id,session_id,run_id,sequence AS ordinal,role FROM session_messages "
            "WHERE session_id='chat' ORDER BY sequence")]
        if indices is not None:
            rows = [rows[i] for i in indices]
        after = await transcript_after(self.reader, access=self.access, session_id="chat", messages=rows)
        return [item for row in rows for item in after.get(row["id"], [])]

    async def status(self, name, call, **kwargs):
        await self.store.append_event("r", "run.status", {"text": json.dumps({
            "tool_name": name, "tool_call_id": call, "tool_args": {"private": "hidden"}, **kwargs,
        })})

    async def test_cancelled_turn_attests_once_across_page_boundary(self):
        await self.status("tool_search_list_tools", "find")
        await self.status("tool_search_list_tools", "find", result="hidden")
        await self.status("tool_search_call_tool", "outer")
        await self.store.begin_tool("r", "actual", {"source_id": "src", "name": "read",
                                                   "provider_call_id": "outer"}, {})
        await self.store.finish_tool("r", "actual", result="hidden")
        await self.status("tool_search_call_tool", "outer", result="hidden")
        await self.status("tool_search_describe_tool", "schema", tool_call_error=True, result="hidden")
        await self.store.append_event("r", "run.stream", {"kind": "delta", "text": "Public text"})
        self.assertEqual(await self.read(), [])
        await self.store.transition("r", "cancelled")
        all_rows = await self.read()
        self.assertEqual(all_rows, await self.read([0]) + await self.read([1]))
        self.assertEqual(len(set(m["id"] for m in all_rows)), 3)
        first, second, partial = all_rows
        self.assertEqual(first["tool_summary"]["status"], "success")
        self.assertEqual(second["tool_summary"]["status"], "error")
        self.assertEqual((partial["text"], partial["status"]), ("Public text", "cancelled"))
        self.assertNotIn("hidden", json.dumps(all_rows))
        self.db.execute("UPDATE sessions_v2 SET visibility='quarantined'")
        self.assertEqual(await self.read(), [])

    async def test_a_call_by_name_that_reached_no_tool_keeps_its_card(self):
        await self.status("shop_find", "unknown")
        await self.status("shop_find", "unknown", tool_call_error=True, result="hidden")
        await self.status("shop_read", "reached")
        await self.store.begin_tool("r", "actual", {"source_id": "shop", "name": "shop_read",
                                                   "provider_call_id": "reached"}, {})
        await self.store.finish_tool("r", "actual", result="hidden")
        await self.status("shop_read", "reached", result="hidden")
        await self.status("not a name", "odd", tool_call_error=True)
        await self.store.transition("r", "success")
        cards = [row["tool_summary"] for row in await self.read() if row.get("tool_summary")]
        self.assertEqual([(card["tool_name"], card["tool_call_id"], card["status"]) for card in cards],
                         [("shop_find", "unknown", "error")])
        self.assertNotIn("hidden", json.dumps(cards))

    async def test_partial_text_stays_on_its_side_of_each_call(self):
        async def say(text):
            await self.store.append_event("r", "run.stream", {"kind": "delta", "text": text})
        await say("Before")
        await say(" discovery.")
        await self.status("tool_search_list_tools", "list")
        await self.status("tool_search_list_tools", "list", result="hidden")
        await say("Before execution.")
        await self.store.begin_tool("r", "physical", {"source_id": "src", "name": "read"}, {})
        await self.store.finish_tool("r", "physical", result="ok")
        await say("After execution.")
        await self.status("tool_search_list_tools", "another")
        await self.store.transition("r", "cancelled")
        left, right = await self.read([0]), await self.read([1])
        self.assertEqual(await self.read(), left + right)
        self.assertEqual([r["text"] for r in left], ["Before discovery.", "", "Before execution."])
        self.assertEqual([r["text"] for r in right], ["After execution.", "", ""])
        self.assertEqual([r["status"] for r in right], ["complete", "complete", "cancelled"])
        self.assertEqual(right[0]["completeness"], "partial")

    async def test_partial_credential_split_at_discovery_is_masked_before_grouping(self):
        await self.store.append_event("r", "run.stream", {"kind": "delta", "text": "The password (`"})
        await self.status("tool_search_list_tools", "find")
        await self.store.append_event("r", "run.stream", {"kind": "delta", "text": "example-482`) was provided."})
        await self.store.transition("r", "cancelled")
        before, tool, after = await self.read()
        self.assertEqual([before["role"], tool["role"], after["role"]], ["assistant", "tool", "assistant"])
        self.assertNotIn("example-482", json.dumps([before, after]))
        self.assertTrue(after["text"].endswith("was provided."))

    async def test_missing_prose_has_terminal_state_without_diagnostics(self):
        await self.store.transition("r", "failed", output={"diagnostics": "hidden"})
        only, = await self.read()
        self.assertEqual((only["status"], only["text"]), ("failed", ""))
        self.assertNotIn("hidden", json.dumps(only))

    async def test_child_requires_exact_link_and_current_visibility(self):
        p = self.principal
        child = ExecutionContext(p, p, p, "inner", "agent", (p,), parent_run_id="r")
        await self.status("delegate_task_to_member", "delegate", child_run_id="invented", result="hidden")
        await self.store.accept(RunRequest("child", "inner", "child-key", "Read"), child)
        await self.store.transition("child", "running")
        await self.store.transition("child", "success", output="hidden")
        await self.store.append_event("r", "run.child", {"provider_tool_call_id": "delegate",
                                      "child_session_id": "inner", "child_run_id": "child"})
        await self.store.transition("r", "success", output="Finished")
        row, = await self.read()
        self.assertEqual(row["tool_summary"]["child_run_id"], "child")
        self.db.execute("UPDATE sessions_v2 SET visibility='quarantined' WHERE id='inner'")
        row, = await self.read()
        self.assertNotIn("child_run_id", row["tool_summary"])
        self.assertNotIn("child_session_id", row["tool_summary"])

    async def test_suppressed_or_redacted_evidence_cannot_reappear(self):
        await self.status("tool_search_list_tools", "list", result="hidden")
        await self.store.append_event("r", "run.stream", {"kind": "delta", "text": "Prose"})
        await self.store.transition("r", "cancelled")
        self.db.execute("""INSERT INTO domain_events(event_id,tenant_id,resource_type,resource_id,
          session_id,run_id,event_type,occurred_at_ms,schema_version,metadata_json,sensitivity)
          VALUES ('secret','tenant','run','r','chat','r','run.stream',1,1,
                  '{"kind":"delta","text":"private"}','secret')""")
        self.assertEqual(await self.read(), [])

    async def test_redaction_drops_prior_public_chunks(self):
        await self.store.append_event("r", "run.stream", {"kind": "delta", "text": "Prose"})
        await self.store.append_event("r", "run.stream", {"privacy_redacted": True})
        await self.store.transition("r", "cancelled")
        self.assertEqual(await self.read(), [])

    async def test_revision_and_activity_are_transactional_and_preserve_history(self):
        def revision():
            return self.db.execute("SELECT history_revision FROM operational_storage_state").fetchone()[0]
        self.assertFalse(self.db.execute("SELECT 1 FROM activity_items").fetchone())
        self.db.execute("""INSERT INTO activity_items
          (activity_id,kind,resource_type,resource_id,session_id,tenant_id,owner_principal_id,visibility,
           acl_version,occurred_at_ms,updated_at_ms,source_version,created_revision,updated_revision)
          SELECT 'active','chat','session',id,id,tenant_id,owner_principal_id,visibility,
           acl_version,1,1,1,1,1 FROM sessions_v2""")
        before = revision()
        self.db.execute("DELETE FROM runtime_storage_migrations WHERE migration='session-activity-v1'")
        repair_session_activity(self.db)
        repair_session_activity(self.db)
        self.assertEqual(revision(), before + 1)
        await self.store.begin_tool("r", "c", {"source_id": "src", "name": "read"}, {})
        start = revision()
        await self.store.finish_tool("r", "c", result="ok")
        self.assertGreater(revision(), start)
        await self.store.transition("r", "success", output="Done")
        row = self.db.execute("""SELECT a.occurred_at_ms,s.last_activity_at_ms,a.status,
            a.created_revision,a.updated_revision FROM activity_items a JOIN sessions_v2 s
            ON a.session_id=s.id""").fetchone()
        self.assertEqual(tuple(row), (row[1],row[1],"success",1,revision()))
        self.assertEqual(self.db.execute("SELECT count(*) FROM session_messages").fetchone()[0],3)
