"""Replay of filtered stream deltas and pre-parts attachment links."""
from dataclasses import replace
import unittest
from unittest.mock import patch

from openagent_core import RunRequest
import test_session_history_restart as history


def text(value):
    return {"kind": "text", "text": value}


BLOCK = {"kind": "ui_block", "block": {
    "version": 1, "type": "list", "title": "Options", "fallback": "A or B",
    "items": [{"title": "A"}, {"title": "B"}],
}}


class ResponseJournal(unittest.IsolatedAsyncioTestCase):
    asyncSetUp = history.DurablePublicHistory.asyncSetUp
    asyncTearDown = history.DurablePublicHistory.asyncTearDown

    async def begin(self):
        await self.store.accept(RunRequest("stream", "parent", "stream", "Input"), self.context)
        await self.store.transition("stream", "running")

    async def delta(self, value):
        await self.store.append_event("stream", "run.stream", {"kind": "delta", "text": value})

    async def tool(self):
        await self.store.begin_tool("stream", "internal", {"source_id": "fixture", "name": "lookup",
                                                          "provider_call_id": "provider"}, {})
        await self.store.finish_tool("stream", "internal", result="OK")

    async def finish(self, parts):
        value = "".join(p.get("text", p.get("block", {}).get("fallback", "")) for p in parts)
        await self.store.append_event("stream", "run.stream", {"kind": "done", "text": value, "parts": parts})
        await self.store.transition("stream", "success", output=value)

    async def messages(self, *scopes):
        result = await self.inspection.transcript(replace(self.management, scopes=scopes), "parent")
        return result["messages"]

    async def assert_order(self):
        rich = (await self.messages("response.ui"))[-1]
        self.assertEqual([text("First "), BLOCK, text(" last")], rich["parts"])
        for scopes in [(), ("response.ui", "response.disable.list")]:
            plain = (await self.messages(*scopes))[-1]
            self.assertEqual("First A or B last", plain["text"])
            self.assertEqual(rich["text"], plain["text"])
            self.assertEqual(["text"] * 3, [p["kind"] for p in plain["parts"]])

    async def test_restore_filter_hides_block_in_deltas_but_keeps_order_on_replay(self):
        await self.begin()
        await self.delta("First ")
        await self.delta(" last")
        await self.finish([text("First "), BLOCK, text(" last")])
        await self.assert_order()

    async def test_legacy_deltas_already_including_fallback_do_not_repeat_it(self):
        await self.begin()
        await self.delta("First A or B last")
        await self.finish([text("First "), BLOCK, text(" last")])
        await self.assert_order()

    async def test_aggregate_done_keeps_last_order_after_a_tool_without_repeating_prose(self):
        await self.begin()
        await self.delta("Checking")
        await self.tool()
        await self.delta("First  last")
        await self.finish([text("CheckingFirst "), BLOCK, text(" last")])
        messages = await self.messages("response.ui")
        self.assertEqual(["Input", "Checking", "OK", "First A or B last"], [m["text"] for m in messages])
        await self.assert_order()

    async def test_only_block_after_tool_belongs_after_the_tool(self):
        await self.begin()
        await self.delta("Checking")
        await self.tool()
        await self.finish([text("Checking"), BLOCK])
        messages = await self.messages("response.ui")
        self.assertEqual(["Input", "Checking", "OK", "A or B"], [m["text"] for m in messages])
        self.assertEqual([BLOCK], messages[-1]["parts"])

    async def test_removed_file_after_tool_leaves_no_empty_assistant(self):
        await self.begin()
        await self.delta("Checking")
        await self.tool()
        await self.finish([text("Checking"), {"kind": "attachment", "attachment": {
            "type": "file", "artifact_id": "art_" + "d" * 32,
        }}])
        messages = await self.messages()
        self.assertEqual(["Input", "Checking", "OK"], [m["text"] for m in messages])

    async def test_old_links_without_ordered_parts_obey_output_policy(self):
        await self.begin()
        await self.store.transition("stream", "success", output="Finished")
        conn = await self.db._ensure_connected()
        row = await (await conn.execute("SELECT id FROM session_messages WHERE role='assistant'")).fetchone()
        refs = [{"artifact_id": "art_" + char * 32, "type": kind, "filename": name}
                for char, kind, name in [("a", "image", "input.png"), ("b", "file", "report.txt")]]
        with patch("openagent_core.memory.artifacts.attachment_refs_for_messages_on_connection",
                   return_value={row["id"]: refs}), patch(
                   "openagent_core.memory.message_parts.canonical_parts_for_messages_on_connection", return_value={}):
            visible = (await self.messages())[-1]
            self.assertEqual(["image", "file"], [a["type"] for a in visible["attachments"]])
            narrowed = (await self.messages("response.disable.image"))[-1]
            self.assertEqual(["file"], [a["type"] for a in narrowed["attachments"]])
            self.assertNotIn(refs[0]["artifact_id"], str(narrowed))
