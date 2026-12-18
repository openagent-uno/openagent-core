import json
import unittest
from types import SimpleNamespace

from openagent_core.stream.content_parts import ContentMarkerStreamFilter, parse_response_content
from openagent_core.stream.final_answer import project_final_answer
from openagent_core.capability_map import group_sources

FENCE = chr(96) * 3
BLOCK = {"version": 1, "type": "places", "title": "Nearby", "fallback": "Park",
         "items": [{"title": "Park", "lat": 40, "lon": 10}]}


def fenced(block):
    return FENCE + "oa-ui\n" + json.dumps(block) + "\n" + FENCE


class ResponseUITests(unittest.TestCase):
    def test_replay_projects_outer_frame_and_nested_answer_without_mutating_storage(self):
        from openagent_core.responses import ResponsePolicy, replay_for_reader
        media = {"type": "image", "artifact_id": "original"}
        answer = {"text": "Park", "parts": [{"kind": "ui_block", "block": BLOCK},
                  {"kind": "attachment", "attachment": media}], "attachments": [media]}
        done = {"kind": "done", **answer, "final_answer": answer}
        filtered = replay_for_reader(done, ResponsePolicy(frozenset({"places", "image"})))
        for message in [filtered, filtered["final_answer"]]:
            self.assertEqual([{"kind": "text", "text": "Park"}], message["parts"])
            self.assertEqual([], message["attachments"])
        self.assertEqual("ui_block", done["final_answer"]["parts"][0]["kind"])
        self.assertEqual(done, replay_for_reader(done, ResponsePolicy()))

    def test_authored_mixed_order(self):
        text = "first[FILE:/original]between[FILE:/original]last"
        answer = project_final_answer({"text": text}, attachment_bindings=[
            ({"type": "file", "path": "/original"}, {"artifact_id": "a"})])
        self.assertEqual([p["kind"] for p in answer["parts"]], ["text", "attachment", "text"])
        self.assertEqual(answer["parts"][-1]["text"], "betweenlast")

    def test_multiline_text_alternative_survives_downgrade_and_replay(self):
        from openagent_core.responses import ResponsePolicy, read_block
        from openagent_core.stream.final_answer import reauthorize_answer
        fallback = "Park\nLake\t5 km"
        block = dict(BLOCK, fallback=fallback)
        message = {"text": fenced(block)}
        rich = project_final_answer(message, policy=ResponsePolicy())
        self.assertEqual(rich["parts"], [{"kind": "ui_block", "block": block}])
        self.assertEqual(rich["text"], fallback)
        plain = project_final_answer(message)
        self.assertEqual(plain["parts"], [{"kind": "text", "text": fallback}])
        replay = reauthorize_answer(rich, [], unavailable=False, policy=ResponsePolicy.for_turn())
        self.assertEqual(replay["parts"], plain["parts"])
        bad = json.dumps(dict(block, fallback="unsafe\x01"))
        self.assertEqual(read_block(bad, ResponsePolicy()), (None, ""))

    def test_snapshot_fields_are_optional_and_never_tool_grants(self):
        from openagent_core.responses import validate_block
        block = dict(BLOCK, checkedAt="2026-06-01T13:31:15Z", refreshAsk="Check again",
                     items=[dict(BLOCK["items"][0], color="#467F9A")])
        self.assertEqual(validate_block(block), block)
        invalid = dict(BLOCK, checkedAt="2026-02-31T12:00:00Z", refreshAsk={"tool": "x"},
                       items=[dict(BLOCK["items"][0], color="url(x)")])
        self.assertEqual(validate_block(invalid), BLOCK)

    def test_scoped_list_references_survive_history_and_replay(self):
        from openagent_core.responses import ResponsePolicy, replay_for_reader, validate_block

        ref = {"kind": "record", "id": "obj_1", "params": {"category": "next"}}
        block = {"version": 1, "type": "list", "title": "Results", "fallback": "One",
                 "items": [{"title": "One", "entity": ref, "ask": "do it", "label": "act"}]}
        answer = project_final_answer({"text": fenced(block)}, policy=ResponsePolicy())
        expected = [{"title": "One", "entity": ref}]
        self.assertEqual(answer["parts"][0]["block"]["items"], expected)
        for disabled in (frozenset(), frozenset({"entity"}), frozenset({"ui"})):
            frame = replay_for_reader({"final_answer": answer}, ResponsePolicy(disabled))
            part = frame["final_answer"]["parts"][0]
            if "ui" in disabled:
                self.assertEqual(part, {"kind": "text", "text": "One"})
            else:
                self.assertEqual(part["block"]["items"], [{"title": "One"}] if disabled else expected)
        self.assertEqual(answer["parts"][0]["block"]["items"], expected)
        for invalid in [None, [], dict(ref, id="https://invalid"), dict(ref, kind="/route"),
                        dict(ref, id="a\nb"), dict(ref, action="go"), dict(ref, params={"x": 1}),
                        dict(ref, params={"__proto__": "bad"}), dict(ref, params={"x": "y" * 161})]:
            block["items"][0]["entity"] = invalid
            self.assertEqual(validate_block(block)["items"], [{"title": "One"}])

    def test_discovery(self):
        group, = group_sources([SimpleNamespace(source_id="media-gen", name="generate_image")])
        self.assertNotIn("audio", group["description"])
        self.assertNotIn("video", group["description"])

    def test_no_new_authority(self):
        from openagent_core.responses import ResponsePolicy
        text = "Before " + fenced({**BLOCK, "script": "[FILE:/never]"}) + " after"
        parsed = parse_response_content(text, allow_inline_ui=False, allow_blocks=True)
        self.assertEqual([p["kind"] for p in parsed.parts], ["text", "ui_block", "text"])
        self.assertEqual(parsed.parts[1]["block"], BLOCK)
        self.assertEqual(parsed.attachments, ())
        for policy in [ResponsePolicy(frozenset(["ui"])), ResponsePolicy(frozenset(["places"]))]:
            answer = project_final_answer({"text": text}, policy=policy)
            self.assertEqual(answer["parts"], [{"kind": "text", "text": "Before Park after"}])
        self.assertNotIn("oa-ui", project_final_answer({"text": text})["text"])

    def test_stream_never_reads_markup(self):
        message = "Head" + fenced(BLOCK) + "Tail"
        for size in range(1, len(message)):
            f = ContentMarkerStreamFilter()
            self.assertEqual("".join(f.feed(message[i:i+size]) for i in range(0,len(message),size)) + f.finish(),
                             "HeadTail")
        for partial in [FENCE+"oa-ui\n"+'x'*50000, fenced(BLOCK)[:-1]]:
            f = ContentMarkerStreamFilter()
            self.assertEqual(f.feed("Hi"+partial)+f.finish(),"Hi")

    def test_validate_and_normalize(self):
        from openagent_core.responses import validate_block, ResponsePolicy, response_instructions
        for bad in ({"version": True}, {"items": [{"title":"bad","lat":91,"lon":0}]},
                    {"items": BLOCK["items"]*41},{"type":{}},{"items":[None]}, {"type":"future"}):
            self.assertIsNone(validate_block({**BLOCK,**bad}))
        self.assertEqual(response_instructions(ResponsePolicy.for_turn(None)), "")
        self.assertTrue(response_instructions(ResponsePolicy.for_turn(SimpleNamespace(scopes=("response.ui",)))))
        self.assertFalse(ResponsePolicy.for_turn(SimpleNamespace(scopes=("response.ui", "response.disable.places"))).permits("places"))

    def test_only_validated_revisions(self):
        ref = {"kind":"ui_view","view_id":"board","revision":1}
        answer = {"text":"[OPENAGENT_UI:board@1]ok[OPENAGENT_UI:board@2]"}
        self.assertEqual(project_final_answer(answer)["parts"], [{"kind":"text","text":"ok"}])
        self.assertEqual(project_final_answer(answer, verified_views=[ref])["parts"], [ref,{"kind":"text","text":"ok"}])


class ResponseRecovery(unittest.IsolatedAsyncioTestCase):
    def test_recover_attested_answer_only(self):
        from openagent_core.memory.runtime_message_parts import _admitted_parts
        parts = [{"kind": "ui_block", "block": BLOCK}]
        answer = {"text": "Park", "parts": parts, "attachments": []}
        frame = dict(answer, kind="done", final_answer=answer)
        row = {"role": "assistant", "text": "Park", "source": json.dumps(frame)}
        self.assertEqual(_admitted_parts(row, 512), parts)
        del frame["final_answer"]
        self.assertEqual(_admitted_parts(dict(row, source=json.dumps(frame)), 512), [])

    async def test_restricted_reader_and_previous_tool_handle(self):
        from dataclasses import replace
        from openagent_core.administration import ManagementContext
        from openagent_core.capabilities import CapabilityCatalog, ToolDefinition, CapabilityUnavailable
        from openagent_core.contracts import PrincipalRef, ExecutionContext
        from openagent_core.responses import for_reader, ResponsePolicy

        class Host:
            async def authorize(self, *args, **kwargs):
                return True
            async def discover(self, context):
                return (ToolDefinition("generate_image", "Draw", {}),)
            async def call_tool(self, *args, **kwargs):
                raise AssertionError("restricted generation was executed")

        host = Host()
        principal = PrincipalRef("test", "tenant", "reader")
        ctx = ExecutionContext(principal, principal, principal, "session", "agent", (principal,))
        catalog = CapabilityCatalog(host)
        catalog.register("draw", host, host, target_label="Draw")
        descriptor, = await catalog.discover(ctx)
        limited = replace(ctx, scopes=("response.disable.image",))
        self.assertFalse(await catalog.discover(limited))
        with self.assertRaises(CapabilityUnavailable):
            await catalog.call_tool(descriptor.tool_ref, {}, limited)
        parts = [{"kind":"ui_block","block":BLOCK}]
        reader = ManagementContext(principal, "agent", scopes=("response.ui",))
        self.assertEqual(list(for_reader(parts,ResponsePolicy.for_turn(reader))), parts)
        older = replace(reader, scopes=())
        self.assertEqual(list(for_reader(parts,ResponsePolicy.for_turn(older))), [{"kind":"text","text":"Park"}])
