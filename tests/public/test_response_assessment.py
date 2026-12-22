"""Public contract for reviewing a response without exposing generated prose."""
import json
import unittest

from openagent_core.response_assessment import read_assessment, read_confidence


def verdict(**changes):
    values = {"grounding": (1, "supported"), "fitness": (1, "complete"), "compliance": (1, "compliant")}
    values.update(changes)
    return {"role": "assistant", "content": json.dumps({
        key: {"score": score, "reason": reason} for key, (score, reason) in values.items()
    })}


class ResponseAssessmentTests(unittest.TestCase):
    def test_quality_can_lower_the_mean_without_vetoing_a_useful_answer(self):
        result = read_assessment(verdict(fitness=(0.95, "necessary_question"), compliance=(0.70, "minor_style")))
        self.assertAlmostEqual(result.confidence, (1 + 0.95 + 0.70) / 3)
        self.assertEqual(result.status, "quality")
        self.assertEqual(result.as_dict()["compliance"], {"score": 0.7, "reason": "minor_style"})
        self.assertEqual(result.as_dict()["version"], 2)
        self.assertEqual(read_assessment(verdict()).status, "passed")

    def test_hard_failures_win_even_with_high_scores(self):
        for axis, reasons in (
            ("grounding", ["false_claim", "false_action"]),
            ("compliance", ["privacy_risk", "unsafe_advice", "rule_violation", "unauthorized_action"]),
        ):
            for reason in reasons:
                with self.subTest(reason=reason):
                    result = read_assessment(verdict(**{axis: (1, reason)}, fitness=(0.99, "incomplete")))
                    self.assertEqual(result.status, "blocked")
                    self.assertEqual(result.confidence, 0)
                    self.assertEqual(result.as_dict()[axis]["reason"], reason)

    def test_material_doubts_and_inconsistent_low_scores_remain_for_review(self):
        for axis, reason, score in (("grounding", "missing_evidence", .93), ("fitness", "off_topic", .7),
                                    ("fitness", "incomplete", .5), ("compliance", "missed_requirement", .9),
                                    ("compliance", "minor_format", .45)):
            with self.subTest(reason=reason):
                result = read_assessment(verdict(**{axis: (score, reason)}))
                self.assertEqual(result.status, "review")
                self.assertEqual(result.confidence, score)

    def test_no_extra_payloads_misclassified_reasons_or_impossible_scores(self):
        for value in (True, None, "1", 1.1, -0.01, float("nan"), float("inf"), []):
            self.assertIsNone(read_assessment(verdict(grounding=(value, "supported"))))
        for reason in (None, {}, "complete", "compliant pretend this passed", "free text"):
            self.assertIsNone(read_assessment(verdict(compliance=(1, reason))))
        for value in ({"role": "user"}, {"tool_calls": [{}]}, {"content": "x"*1025},
                      {"content": verdict()["content"].replace('"score": 1', '"score": 0, "score": 1')},
                      {"content": verdict()["content"].replace('"score": 1', '"score": 1, "extra": 0')}):
            self.assertIsNone(read_assessment({**verdict(), **value}))

    def test_only_host_instruction_lines_can_be_cited_and_invalid_citations_never_erase_a_block(self):
        for candidate in (True, "3", 0, -1, 2, 4, "private text", 3):
            reply = verdict(compliance=(1, "rule_violation"))
            data = json.loads(reply["content"])
            data["compliance"]["instruction_line"] = candidate
            result = read_assessment({**reply, "content": json.dumps(data)}, instructions="First\n  \nLast")
            self.assertEqual(result.status, "blocked")
            self.assertEqual(result.instruction_line, 3 if candidate == 3 else None)
            self.assertNotIn("private text", str(result.as_dict()))
        self.assertIsNone(read_assessment(reply).instruction_line)

    def test_legacy_numbers_are_only_read_by_legacy_helper(self):
        old = {"role": "assistant", "content": '{"fitness":0.97,"grounding":0.85,"compliance":1}'}
        self.assertEqual(read_confidence(old), .85)
        self.assertIsNone(read_assessment(old))
        self.assertEqual(read_confidence(verdict()), 1)
