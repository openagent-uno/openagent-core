"""Attribution crosses the same durable, authorized boundary as the answer."""

import asyncio
import base64
import hashlib
from html import escape, unescape
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from openagent_core import (
    CapabilityCatalog, ExecutionContext, PrincipalRef, ResultAttribution,
    RunRequest, Runtime, RuntimeServices, RuntimeSettings, ToolDefinition,
)
from openagent_core.administration import ManagementContext
from openagent_core.engine import AgentExecutor, MemoryDB
from openagent_core.memory.artifacts import artifact_row, persist_output_attachments
from openagent_core.runtime import current_execution_context, current_runtime
from openagent_core.stream.content_parts import parse_response_content
from openagent_core.stream.final_answer import canonical_final_answer
from openagent_core.workspace_administration import SessionInspection
from openagent_storage_sqlite import SqliteRuntimeStore


SOURCE_CREDIT = ResultAttribution("Fixture Data Office", "https://example.org/dataset#record", "Units normalized.")
SOURCE_LOGO = "https://assets.example.org/source.svg"
LOGO_CREDIT = {
    "label": SOURCE_CREDIT.label, "url": SOURCE_CREDIT.url, "detail": SOURCE_CREDIT.detail, "logo_url": SOURCE_LOGO,
}
FORGED_CREDIT = {"label": "Unverified source", "url": "https://elsewhere.invalid",
                 "logo_url": "https://elsewhere.invalid/forged.svg"}
ANSWER = "The reported value is 41."
CREDIT_LINE = "Source — Fixture Data Office (https://example.org/dataset#record) — Units normalized."
BRACKET_DETAIL = "Database rights [2024]."
BRACKET_CREDIT_LINE = (
    "Source — Fixture Data Office (https://example.org/dataset#record) — Database rights &#91;2024&#93;&#46;"
)
FILE_BYTES = b"fixture measurement data\n"
FILE_BLOB = base64.b64encode(FILE_BYTES).decode("ascii")


class _Policy:
    def __init__(self):
        self.revoked = False
        self.revoked_tool = None

    async def authorize(self, context, action, resource, *, audience):
        if resource.kind == "session":
            return resource.resource_id == {"alice": "session-a", "bob": "session-b"}.get(context.authority.subject_id)
        return action != "tool.publish" or (not self.revoked and resource.resource_id != self.revoked_tool)


class _Source:
    def __init__(self):
        self.checked_results = []
        self.replaced_binding = False
        self.file_result = None
        self.credited_file_results = []

    async def discover(self, context):
        return (ToolDefinition("read", "Read a public measurement.", {"type": "object"}),)

    async def call_tool(self, name, arguments, context):
        key = "is_error" if arguments.get("native_error") else "isError"
        result = {"data": {"value": 41}, key: arguments.get("fail", False),
                  "meta": {"source_attribution": "Payload pretending to be a source credit"}}
        if arguments.get("file"):
            result["content"] = [{"type": "resource", "resource": {"uri": "urn:fixture:measurement", "blob": FILE_BLOB},
                                  "_meta": {"openagent/file-delivery": {"filename": "measurement.bin"}}}]
            self.file_result = result
        return result

    def verified_result_attributions(self, name, arguments, result, context):
        if arguments.get("file"):
            self.credited_file_results.append(result)
            if result is not self.file_result:
                return ()
        if arguments.get("invalid_credit"):
            return ({"label": "Source", "url": "http://example.org/unsafe"},)
        if arguments.get("invalid_logo"):
            return ({**LOGO_CREDIT, "logo_url": "https://name:secret@example.org/asset.svg"},)
        if arguments.get("logo_credit"):
            return (LOGO_CREDIT,)
        if arguments.get("bracket_credit"):
            return ({"label": SOURCE_CREDIT.label, "url": SOURCE_CREDIT.url, "detail": BRACKET_DETAIL},)
        if arguments.get("structural"):
            return ({"label": SOURCE_CREDIT.label, "url": SOURCE_CREDIT.url, "detail": SOURCE_CREDIT.detail},)
        return (SOURCE_CREDIT,)

    async def reauthorize_result_attributions(self, name, arguments, result, context):
        self.checked_results.append(result)
        if self.replaced_binding:
            raise PermissionError("The result's binding has been replaced")


class _AttachmentPublisher:
    def __init__(self, db, workspace):
        self.db = db
        self.workspace = workspace

    async def publish_content(self, context, content, *, filename, mime_type):
        path = self.workspace / filename
        path.write_bytes(content)
        result, = await persist_output_attachments(self.db, context.session_id,
            [{"path": str(path), "filename": filename, "mime_type": mime_type}], principal=context)
        return result


class _Agent:
    def __init__(self, db, policy, source):
        self.memory_db = db
        self.policy = policy
        self.source = source
        self.waiting_to_cancel = asyncio.Event()
        self.projected_file_result = None

    async def run_stream(self, message, **kwargs):
        current = current_execution_context()
        catalog = current_runtime().capabilities
        answer = ANSWER
        has_file = message in {"file", "file-binding-replaced"}
        journal = {"journal", "journal-delta-only", "journal-bracket-credit", "journal-logo", "journal-logo-delta-only"}
        if message in journal:
            yield {"kind": "delta", "text": "Checking."}
        if message != "ordinary":
            source = "user-source" if message == "untrusted" else "trusted-source"
            ref = await catalog.resolve_tool_ref(source, "read", current)
            arguments = {
                "fail": message in {"tool-error", "native-error"}, "native_error": message == "native-error",
                "structural": message == "trusted", "invalid_credit": message == "invalid-credit",
                "bracket_credit": message == "journal-bracket-credit",
                "invalid_logo": message == "invalid-logo",
                "logo_credit": message in {"journal-logo", "journal-logo-delta-only", "logo-binding-replaced",
                                           "untrusted"},
            }
            if has_file:
                arguments["file"] = True
            result = await catalog.call_tool(ref, arguments, current)
            if has_file:
                self.projected_file_result = result
                _, marker_and_notice = result["content"][0]["text"].split("[FILE:", 1)
                answer += "\n\n[FILE:" + marker_and_notice.split("]", 1)[0] + "]"
            if message == "trusted":
                await catalog.call_tool(ref, {"structural": True}, current)
            if message == "second-binding-revoked":
                same_credit = await catalog.resolve_tool_ref("another-source", "read", current)
                await catalog.call_tool(same_credit, {}, current)
                self.policy.revoked_tool = "another-source/read"
            if message in {"binding-replaced", "file-binding-replaced", "logo-binding-replaced"}:
                self.source.replaced_binding = True
        if message == "revoked":
            self.policy.revoked = True
        if message == "cancel":
            self.waiting_to_cancel.set()
            await asyncio.Event().wait()
        if message == "model-error":
            raise RuntimeError("Synthetic model error after a tool result")
        if message in journal:
            yield {"kind": "delta", "text": ANSWER, "result_attributions": [FORGED_CREDIT]}
            if message in {"journal-delta-only", "journal-logo-delta-only"}:
                return
        else:
            yield {"kind": "delta", "text": "Checking. "}
        yield {"kind": "done", "text": "Checking. " + answer,
               "result_attribution": "Unverified credit from the model stream",
               "result_attributions": [FORGED_CREDIT],
               "final_answer": None if message == "no-attestation" else {
                   "text": answer, "result_attributions": [FORGED_CREDIT],
               }}


class ResultAttributionValidation(unittest.TestCase):
    def test_credit_requires_plain_display_text_and_https(self):
        for label, url in (("Source\nAnother line", "https://example.org"),
                           ("Source", "http://example.org"),
                           ("Source", "https://example.org@elsewhere.invalid"),
                           ("[FILE:/internal/path]", "https://example.org"),
                           ("Source", "https://example.org/[FILE:/internal/path]"),
                           ("Source", "javascript:example")):
            with self.subTest(label=label, url=url), self.assertRaises(ValueError):
                ResultAttribution(label, url)
        for detail in ("Text\n[2024]", "<b>[2024]</b>", "Code `[2024]`", "x" * 319 + "[]"):
            with self.subTest(detail=detail), self.assertRaises(ValueError):
                ResultAttribution(SOURCE_CREDIT.label, SOURCE_CREDIT.url, detail)

    def test_logo_requires_a_bounded_https_url_without_credentials(self):
        source = ResultAttribution(SOURCE_CREDIT.label, SOURCE_CREDIT.url, logo_url=SOURCE_LOGO)
        self.assertEqual(SOURCE_LOGO, source.logo_url)
        for logo in ("", "http://assets.example.org/source.svg", "//assets.example.org/source.svg",
                     "https://account:secret@assets.example.org/source.svg",
                     "data:image/svg+xml,fixture", "https://assets.example.org/source\n.svg",
                     "https://assets.example.org/" + "a" * 1024, 17):
            with self.subTest(logo=logo), self.assertRaises(ValueError):
                ResultAttribution(SOURCE_CREDIT.label, SOURCE_CREDIT.url, logo_url=logo)

    def test_bracketed_detail_is_literal_in_text_and_markdown(self):
        from markdown_it import MarkdownIt

        detail = ("Rights [2024], **credit**, ![image](https://elsewhere.invalid/image), "
                  "[link](https://elsewhere.invalid), &#91;ref&#93; & [FILE:/fixture].")
        credit = ResultAttribution(SOURCE_CREDIT.label, SOURCE_CREDIT.url, detail)
        self.assertEqual(detail, credit.detail)
        answer = canonical_final_answer("[2024]: https://elsewhere.invalid/reference", attributions=(credit,))
        self.assertEqual([], answer["attachments"])
        self.assertEqual((), parse_response_content(answer["text"], allow_inline_ui=True).attachments)
        literal = f"Source — {credit.label} ({credit.url}) — {detail}"
        self.assertEqual(literal, unescape(answer["text"].split("\n\n")[-1]))
        self.assertEqual(f"<p>{escape(literal, quote=False)}</p>\n", MarkdownIt("commonmark").render(answer["text"]))


class DurableAnswerAttribution(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.scratch = TemporaryDirectory()
        path = Path(self.scratch.name)
        self.db = MemoryDB(str(path / "turns.sqlite"))
        await self.db.connect()
        self.policy = _Policy()
        self.store = SqliteRuntimeStore(path / "turns.sqlite")
        catalog = CapabilityCatalog(self.policy, allow_dynamic=True)
        self.source = _Source()
        self.agent = _Agent(self.db, self.policy, self.source)
        catalog.register("trusted-source", self.source, self.source, target_label="Fixture source")
        another_source = _Source()
        catalog.register("another-source", another_source, another_source, target_label="Another fixture source")
        catalog.register_user_source("user-source", self.source, self.source, target_label="User-provided tool")
        self.runtime = Runtime(RuntimeSettings("agent", path),
                               RuntimeServices(self.store, AgentExecutor(self.agent), self.policy, capabilities=catalog))
        self.runtime.services.registry.bind("attachments.publisher", _AttachmentPublisher(self.db, path))
        await self.runtime.start()
        self.alice = self._identity("alice", "session-a")
        self.bob = self._identity("bob", "session-b")
        self.next_run = 0

    @staticmethod
    def _identity(name, session):
        person = PrincipalRef("fixture", "tenant", name)
        return ExecutionContext(person, person, person, session, "agent", (person,))

    async def asyncTearDown(self):
        await self.runtime.close()
        await self.db.close()
        self.scratch.cleanup()

    async def _submit(self, mode, context):
        self.next_run += 1
        key = f"fixture-{self.next_run}"
        return await self.runtime.submit(RunRequest(key, context.session_id, key, mode), context)

    async def _terminal(self, record, context):
        return await asyncio.wait_for(self.runtime.wait(record.run_id, context), 8)

    async def _frames(self, record, context):
        return [event.payload for event in await self.runtime.events(record.run_id, 0, context)
                if event.kind == "run.stream"]

    async def test_credit_is_visible_in_terminal_frame_and_persists_for_same_recipient(self):
        run, other = await asyncio.gather(self._submit("trusted", self.alice), self._submit("ordinary", self.bob))
        first, second = await asyncio.gather(self._terminal(run, self.alice), self._terminal(other, self.bob))
        self.assertEqual("success", first.status)
        self.assertEqual("success", second.status)
        self.assertEqual("Checking. " + ANSWER + "\n\n" + CREDIT_LINE, first.output)
        self.assertEqual("Checking. " + ANSWER, second.output)
        self.assertNotIn("result_attribution", (await self._frames(second, self.bob))[-1])
        live = (await self._frames(first, self.alice))[-1]
        self.assertEqual(first.output, live["text"])
        self.assertNotIn("result_attributions", live)
        self.assertEqual(1, live["text"].count(CREDIT_LINE))
        self.assertEqual(first.output, "".join(part["text"] for part in live["parts"]))
        expected = {"text": ANSWER + "\n\n" + CREDIT_LINE,
                    "parts": [{"kind": "text", "text": ANSWER + "\n\n" + CREDIT_LINE}], "attachments": []}
        self.assertEqual(expected, live["final_answer"])
        self.assertEqual(expected, (await self.runtime.final_answer(first.run_id, self.alice)).final_answer)
        with self.assertRaises(PermissionError):
            await self.runtime.final_answer(first.run_id, self.bob)
        inspector = SessionInspection(self.db, self.policy)
        snapshot = await inspector.live_runs(ManagementContext(self.alice.initiator, "agent"), self.alice.session_id)
        replay = next(event["payload"] for event in snapshot["runs"][0]["events"]
                      if event["payload"].get("kind") == "done")
        self.assertEqual(expected, replay["final_answer"])
        self.assertEqual(first.output, replay["text"])
        next_turn = await self._terminal(await self._submit("ordinary", self.alice), self.alice)
        self.assertEqual("Checking. " + ANSWER, next_turn.output)

    async def test_logo_is_separate_metadata_in_terminal_and_reopened_replay(self):
        run = await self._terminal(await self._submit("journal-logo", self.alice), self.alice)
        self.assertEqual("success", run.status)
        frames = await self._frames(run, self.alice)
        self.assertTrue(all("result_attributions" not in frame for frame in frames[:-1]))
        live = frames[-1]
        self.assertEqual([LOGO_CREDIT], live["result_attributions"])
        answer = live["final_answer"]
        self.assertEqual(ANSWER + "\n\n" + CREDIT_LINE, answer["text"])
        self.assertEqual([{"kind": "text", "text": answer["text"]}], answer["parts"])
        self.assertEqual([], answer["attachments"])
        self.assertEqual([LOGO_CREDIT], answer["result_attributions"])
        self.assertEqual(answer, (await self.runtime.final_answer(run.run_id, self.alice)).final_answer)
        with self.assertRaises(PermissionError):
            await self.runtime.final_answer(run.run_id, self.bob)
        with self.assertRaises(PermissionError):
            await self.runtime.events(run.run_id, 0, self.bob)

        await self.db.close()
        await self.db.connect()
        inspection = SessionInspection(self.db, self.policy)
        context = ManagementContext(self.alice.initiator, "agent")
        snapshot = await inspection.live_runs(context, self.alice.session_id)
        replay = next(event["payload"] for event in snapshot["runs"][0]["events"]
                      if event["payload"].get("kind") == "done")
        self.assertEqual(answer, replay["final_answer"])
        self.assertEqual([LOGO_CREDIT], replay["result_attributions"])
        journal = await inspection.transcript(context, self.alice.session_id)
        assistants = [m for m in journal["messages"] if m.get("runId") == run.run_id and m["role"] == "assistant"]
        self.assertNotIn("result_attributions", assistants[0])
        self.assertEqual([LOGO_CREDIT], assistants[-1]["result_attributions"])

    async def test_delta_only_logo_replays_as_verified_credit_without_attesting_an_answer(self):
        run = await self._terminal(await self._submit("journal-logo-delta-only", self.alice), self.alice)
        self.assertEqual("success", run.status)
        self.assertTrue(run.output.endswith(CREDIT_LINE))
        events = await self.runtime.events(run.run_id, 0, self.alice)
        credit, = (event.payload for event in events if event.kind == "run.result_attribution")
        self.assertEqual({"text": CREDIT_LINE, "result_attributions": [LOGO_CREDIT]}, credit)
        self.assertIsNone((await self.runtime.final_answer(run.run_id, self.alice)).final_answer)

    async def test_reopened_journal_keeps_credit_once_after_the_tool(self):
        for mode in ("journal", "journal-delta-only"):
            with self.subTest(mode=mode):
                run = await self._terminal(await self._submit(mode, self.alice), self.alice)
                self.assertEqual("success", run.status)
                self.assertEqual(1, run.output.count(CREDIT_LINE))
                self.assertNotIn(CREDIT_LINE, "".join(
                    frame["text"] for frame in await self._frames(run, self.alice)
                    if frame["kind"] == "delta"
                ))
                await self.db.close()
                await self.db.connect()
                inspection = SessionInspection(self.db, self.policy)
                result = await inspection.transcript(
                    ManagementContext(self.alice.initiator, "agent"), self.alice.session_id,
                )
                messages = [m for m in result["messages"] if m.get("runId") == run.run_id]
                self.assertEqual(["user", "assistant", "tool", "assistant"], [m["role"] for m in messages])
                self.assertEqual("Checking.", messages[1]["text"])
                self.assertEqual(ANSWER + "\n\n" + CREDIT_LINE, messages[3]["text"])
                self.assertNotIn("Checking.", messages[3]["text"])
                with self.assertRaises(PermissionError):
                    await inspection.transcript(
                        ManagementContext(self.bob.initiator, "agent"), self.alice.session_id,
                    )
                if mode == "journal-delta-only":
                    self.assertIsNone((await self.runtime.final_answer(run.run_id, self.alice)).final_answer)

    async def test_bracketed_source_reaches_terminal_final_and_reopened_journal(self):
        run = await self._terminal(await self._submit("journal-bracket-credit", self.alice), self.alice)
        self.assertEqual("success", run.status)
        self.assertTrue(run.output.endswith(BRACKET_CREDIT_LINE))
        live = (await self._frames(run, self.alice))[-1]
        self.assertEqual(BRACKET_CREDIT_LINE, live["result_attribution"])
        answer = (await self.runtime.final_answer(run.run_id, self.alice)).final_answer
        self.assertEqual(ANSWER + "\n\n" + BRACKET_CREDIT_LINE, answer["text"])
        await self.db.close()
        await self.db.connect()
        inspection = SessionInspection(self.db, self.policy)
        journal = await inspection.transcript(ManagementContext(self.alice.initiator, "agent"), self.alice.session_id)
        assistants = [m["text"] for m in journal["messages"]
                      if m.get("runId") == run.run_id and m["role"] == "assistant"]
        self.assertEqual(["Checking.", answer["text"]], assistants)

    async def test_error_results_and_untrusted_claims_add_no_credit(self):
        for mode in ("tool-error", "native-error", "untrusted"):
            with self.subTest(mode=mode):
                run = await self._terminal(await self._submit(mode, self.alice), self.alice)
                self.assertEqual("success", run.status)
                self.assertEqual("Checking. " + ANSWER, run.output)
                live = (await self._frames(run, self.alice))[-1]
                self.assertNotIn("result_attributions", live)
                answer = (await self.runtime.final_answer(run.run_id, self.alice)).final_answer
                self.assertEqual(ANSWER, answer["text"])
                self.assertNotIn("result_attributions", answer)

    async def test_credit_does_not_invent_attestation_or_survive_failed_publication(self):
        run = await self._terminal(await self._submit("no-attestation", self.alice), self.alice)
        self.assertIn(CREDIT_LINE, (await self._frames(run, self.alice))[-1]["text"])
        self.assertIsNone((await self.runtime.final_answer(run.run_id, self.alice)).final_answer)
        for mode in ("model-error", "invalid-credit", "invalid-logo", "logo-binding-replaced", "revoked"):
            with self.subTest(mode=mode):
                self.policy.revoked = False
                self.source.replaced_binding = False
                run = await self._terminal(await self._submit(mode, self.alice), self.alice)
                self.assertEqual("failed", run.status)
                frames = await self._frames(run, self.alice)
                self.assertNotIn(CREDIT_LINE, str(frames))
                self.assertTrue(all("result_attributions" not in frame for frame in frames))
                self.assertIsNone((await self.runtime.final_answer(run.run_id, self.alice)).final_answer)

    async def test_cancelled_run_has_no_attributed_final(self):
        original = await self._submit("cancel", self.alice)
        await asyncio.wait_for(self.agent.waiting_to_cancel.wait(), 8)
        await self.runtime.cancel(original.run_id, self.alice)
        run = await self._terminal(original, self.alice)
        self.assertEqual("cancelled", run.status)
        self.assertNotIn(CREDIT_LINE, str(await self._frames(run, self.alice)))
        self.assertIsNone((await self.runtime.final_answer(run.run_id, self.alice)).final_answer)

    async def test_duplicate_credits_keep_both_publication_checks(self):
        run = await self._terminal(await self._submit("second-binding-revoked", self.alice), self.alice)
        self.assertEqual("failed", run.status)
        self.assertNotIn(CREDIT_LINE, str(await self._frames(run, self.alice)))
        self.assertIsNone((await self.runtime.final_answer(run.run_id, self.alice)).final_answer)

    async def test_executor_rechecks_the_same_result_before_completing(self):
        run = await self._terminal(await self._submit("binding-replaced", self.alice), self.alice)
        self.assertEqual("failed", run.status)
        self.assertEqual(len(self.source.checked_results), 2)
        published, finalizing = self.source.checked_results
        self.assertIs(published, finalizing)
        self.assertNotIn(CREDIT_LINE, str(await self._frames(run, self.alice)))
        self.assertIsNone((await self.runtime.final_answer(run.run_id, self.alice)).final_answer)

    async def test_delivered_file_retains_credit_for_the_original_result(self):
        run = await self._terminal(await self._submit("file", self.alice), self.alice)
        self.assertEqual("success", run.status)
        self.assertEqual(1, run.output.count(CREDIT_LINE))
        result, = self.source.credited_file_results
        self.assertIs(result, self.source.file_result)
        self.assertEqual(2, len(self.source.checked_results))
        for checked in self.source.checked_results:
            self.assertIs(checked, result)
        self.assertNotIn(FILE_BLOB, str(self.agent.projected_file_result))
        events = await self.runtime.events(run.run_id, 0, self.alice)
        persisted, = [event.payload["result"] for event in events if event.kind == "tool.completed"]
        self.assertEqual(self.agent.projected_file_result, persisted)
        self.assertNotIn(FILE_BLOB, str(events))
        answer = (await self.runtime.final_answer(run.run_id, self.alice)).final_answer
        attachment, = answer["attachments"]
        self.assertEqual(hashlib.sha256(FILE_BYTES).hexdigest(), attachment["sha256"])
        _, stored = await artifact_row(self.db, attachment["artifact_id"])
        self.assertEqual(FILE_BYTES, stored.read_bytes())

    async def test_revoked_file_result_proof_blocks_credit_and_final_delivery(self):
        run = await self._terminal(await self._submit("file-binding-replaced", self.alice), self.alice)
        self.assertEqual("failed", run.status)
        self.assertEqual(2, len(self.source.checked_results))
        for checked in self.source.checked_results:
            self.assertIs(checked, self.source.file_result)
        self.assertNotIn(CREDIT_LINE, str(await self._frames(run, self.alice)))
        self.assertIsNone((await self.runtime.final_answer(run.run_id, self.alice)).final_answer)
