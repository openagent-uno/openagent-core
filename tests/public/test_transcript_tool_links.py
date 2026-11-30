"""SQLite transcripts link tool messages to their saved invocations.

A host can then defer a tool card's body with ``defer_tool_message_content``
and load it with ``read_tool_invocation`` under its own session.read check.
"""
import sqlite3
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from openagent_core import ExecutionContext, PrincipalRef, RunRequest
from openagent_core.administration import ManagementContext
from openagent_core.contracts import SessionRef
from openagent_core.engine import MemoryDB
from openagent_core.session_transcript import defer_tool_message_content
from openagent_core.workspace_administration import SessionInspection
from openagent_storage_sqlite import SqliteRuntimeStore


class Policy:
    async def authorize(self, context, action, resource, *, audience=()):
        return context.authority.subject_id == "alice"


class TranscriptToolLinks(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temporary = TemporaryDirectory()
        self.path = Path(self.temporary.name) / "state.sqlite"
        self.db = MemoryDB(str(self.path))
        await self.db.connect()
        self.store = SqliteRuntimeStore(self.path)
        await self.store.start()
        self.alice = PrincipalRef("host", "tenant", "alice", "user")
        self.context = ExecutionContext(self.alice, self.alice, self.alice, "parent", "agent", (self.alice,))
        self.inspection = SessionInspection(self.db, Policy())

    async def asyncTearDown(self):
        await self.store.close()
        await self.db.close()
        self.temporary.cleanup()

    async def turn(self, run, call, result="synthetic result", session="parent", context=None):
        context = context or self.context
        await self.store.accept(RunRequest(run, session, run, "Question " + run), context)
        await self.store.transition(run, "running")
        binding = {"source_id": "fixture", "name": "counter", "tool_ref": "opaque-ref", "provider_call_id": call}
        await self.store.begin_tool(run, call, binding, {"n": 1})
        await self.store.finish_tool(run, call, result={"content": [{"type": "text", "text": result}]})
        await self.store.transition(run, "success", output="Answer " + run)

    async def tools(self):
        result = await self.inspection.transcript(ManagementContext(self.alice, "agent"), "parent")
        return [message for message in result["messages"] if message["role"] == "tool"]

    async def test_a_tool_message_is_linked_and_its_body_deferred_and_read_back(self):
        await self.turn("run-1", "call-1")
        [message] = await self.tools()
        identifier = message["tool_invocation_id"]
        self.assertEqual({"id": identifier, "name": "counter", "status": "success"}, message["tool_summary"])
        deferred = defer_tool_message_content(message)
        self.assertEqual("", deferred["text"])
        self.assertTrue(deferred["tool_summary"]["details_deferred"])
        self.assertNotIn("result", deferred["toolInfo"])
        self.assertNotIn("tool_args", deferred["toolInfo"])
        self.assertEqual(("counter", "call-1"), (deferred["toolInfo"]["tool_name"], deferred["toolInfo"]["tool_call_id"]))
        self.assertIn("synthetic result", message["text"], "the stored projection itself is not changed")
        detail = await self.store.read_tool_invocation(SessionRef("host", "tenant", "agent", "parent"), identifier, self.context)
        self.assertEqual(({"n": 1}, "success"), (detail["arguments"], detail["status"]))
        self.assertIn("synthetic result", str(detail["result"]))

    async def test_the_same_call_id_in_two_runs_links_each_to_its_own_run(self):
        await self.turn("run-1", "call-1", result="first")
        await self.turn("run-2", "call-1", result="second")
        messages = await self.tools()
        self.assertEqual(2, len(messages))
        ids = {message["tool_invocation_id"] for message in messages}
        self.assertEqual(2, len(ids))
        for message in messages:
            detail = await self.store.read_tool_invocation(SessionRef("host", "tenant", "agent", "parent"), message["tool_invocation_id"], self.context)
            self.assertIn("first" if "first" in message["text"] else "second", str(detail["result"]))

    async def test_a_historical_message_without_a_saved_invocation_is_unchanged(self):
        await self.turn("run-1", "call-1")
        connection = sqlite3.connect(self.path)
        connection.execute("DELETE FROM tool_invocations")
        connection.commit()
        connection.close()
        [message] = await self.tools()
        self.assertNotIn("tool_invocation_id", message)
        self.assertNotIn("tool_summary", message)
        self.assertIn("result", message["toolInfo"])
        self.assertEqual(message, defer_tool_message_content(message), "an unlinked card is never deferred")


if __name__ == "__main__":
    unittest.main()
