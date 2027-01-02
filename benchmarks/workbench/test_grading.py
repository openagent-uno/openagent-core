import json
import tempfile
from unittest.mock import patch
import unittest
from pathlib import Path

from tasks import check, suite


class Grading(unittest.TestCase):
    @patch.dict("os.environ", WORKBENCH_EXTENDED="0")
    def test_roundtrip(self):
        with tempfile.TemporaryDirectory() as root:
            work = Path(root)
            for seed in (471, 839, 1447):
                jobs = suite(seed)
                self.assertEqual(len(jobs), 30)
                for case in jobs.values():
                    (work / "input.json").write_text(case[0])
                    (work / "result.json").write_text(json.dumps(case[2]))
                    self.assertTrue(check(work, case))

    def test_wrong_or_unsafe_result(self):
        case = ("{}", "", {"k": 1})
        with tempfile.TemporaryDirectory() as root:
            work = Path(root)
            (work / "input.json").write_text(case[0])
            p = work / "result.json"
            for value in (
                '{"k":true}',
                '{"k":1,"k":1}',
                '{"k":1,"extra":[]}',
                '{"k": NaN}',
                "{}",
                "[1]",
                "",
            ):
                p.write_text(value)
                self.assertFalse(check(work, case))
            p.write_text('{"k":1}')
            self.assertTrue(check(work, case))
            (work / "input.json").write_text('{"k":1}')
            self.assertFalse(check(work, case))
            p.unlink()
            p.symlink_to(work / "input.json")
            self.assertFalse(check(work, ('{"k":1}', "", {"k": 1})))


class AdditionalFamilies(unittest.TestCase):
    def test_distinct_and_roundtrip(self):

        with (
            patch.dict("os.environ", WORKBENCH_EXTENDED="1"),
            tempfile.TemporaryDirectory() as root,
        ):
            a, b = suite(3743), suite(5701)
            self.assertEqual(len(a), 8)
            for name, case in a.items():
                self.assertNotEqual(case[0], b[name][0])
                work = Path(root)
                (work / "input.json").write_text(case[0])
                (work / "result.json").write_text(json.dumps(case[2]))
                self.assertTrue(check(work, case))
