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
    def test_authored_mixed_order(self):
        text = "first[FILE:/original]between[FILE:/original]last"
        answer = project_final_answer({"text": text}, attachment_bindings=[
            ({"type": "file", "path": "/original"}, {"artifact_id": "a"})])
        self.assertEqual([p["kind"] for p in answer["parts"]], ["text", "attachment", "text"])
        self.assertEqual(answer["parts"][-1]["text"], "betweenlast")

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

