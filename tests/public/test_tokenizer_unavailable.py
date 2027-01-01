"""Counting tokens on a host that cannot fetch the vocabulary: bounded, estimated, not retried by every count."""
import threading
import time
import unittest
from unittest.mock import patch

from openagent_core.core._runner.utils import tokens


class _Encoding:
    def encode(self, text, disallowed_special=()):
        return list(range(len(text.split())))


class TokenizerUnavailableTests(unittest.TestCase):
    def setUp(self):
        saved = (dict(tokens._tiktoken_encodings), tokens._tiktoken_retry_at)
        tokens._tiktoken_encodings.clear()
        tokens._tiktoken_loads.clear()
        tokens._tiktoken_retry_at = 0.0

        def restore():
            tokens._tiktoken_loads.clear()
            tokens._tiktoken_encodings.clear()
            tokens._tiktoken_encodings.update(saved[0])
            tokens._tiktoken_retry_at = saved[1]

        self.addCleanup(restore)
        self.calls = []

    def _loader(self, behaviour):
        def load(model_id):
            self.calls.append(model_id)
            return behaviour()
        return patch.object(tokens, "_load_tiktoken_encoding", load)

    def test_a_loaded_vocabulary_counts_and_is_kept(self):
        with self._loader(_Encoding):
            self.assertEqual(tokens.count_text_tokens("one two three", "some-model"), 3)
            self.assertEqual(tokens.count_text_tokens("one two", "SOME-MODEL"), 2)
        self.assertEqual(self.calls, ["some-model"])

    def test_a_failed_download_gives_the_estimate_and_is_not_repeated_by_the_next_count(self):
        def refused():
            raise ConnectionError("no route")

        with self._loader(refused), patch.object(tokens, "log_warning") as warned:
            self.assertEqual(tokens.count_text_tokens("x" * 40, "some-model"), 10)
            self.assertEqual(tokens.count_text_tokens("x" * 80, "other-model"), 20)
            self.assertEqual(tokens.count_text_tokens("x" * 40, "some-model"), 10)
        self.assertEqual(self.calls, ["some-model"])
        self.assertEqual(warned.call_count, 1)
        self.assertIn("TIKTOKEN_CACHE_DIR", warned.call_args.args[0])

    def test_the_vocabulary_is_asked_for_again_after_the_pause(self):
        state = {"fail": True}

        def sometimes():
            if state["fail"]:
                raise OSError("offline")
            return _Encoding()

        with self._loader(sometimes), patch.object(tokens, "log_warning"):
            self.assertEqual(tokens.count_text_tokens("a b c d", "some-model"), 1)
            self.assertGreater(tokens._tiktoken_retry_at, time.monotonic() + tokens._TIKTOKEN_RETRY_SECONDS - 5)
            state["fail"] = False
            self.assertEqual(tokens.count_text_tokens("a b c d", "some-model"), 1)
            tokens._tiktoken_retry_at = time.monotonic() - 1
            self.assertEqual(tokens.count_text_tokens("a b c d", "some-model"), 4)
        self.assertEqual(len(self.calls), 2)

    def test_a_download_that_does_not_end_holds_a_count_for_the_bounded_wait_only(self):
        release = threading.Event()
        self.addCleanup(release.set)

        def stuck():
            release.wait(30)
            return _Encoding()

        with self._loader(stuck), patch.object(tokens, "_TIKTOKEN_LOAD_SECONDS", 0.2), \
                patch.object(tokens, "log_warning") as warned:
            started = time.monotonic()
            self.assertEqual(tokens.count_text_tokens("x" * 40, "some-model"), 10)
            first = time.monotonic() - started
            started = time.monotonic()
            self.assertEqual(tokens.count_text_tokens("x" * 40, "some-model"), 10)
            second = time.monotonic() - started
            self.assertLess(first, 2.0)
            self.assertGreaterEqual(first, 0.2)
            self.assertLess(second, 0.1)
            self.assertIn("no answer", warned.call_args.args[0])
            # The download ends later: its result is used without waiting for the pause.
            release.set()
            deadline = time.monotonic() + 5
            while "some-model" not in tokens._tiktoken_encodings and time.monotonic() < deadline:
                time.sleep(0.01)
            self.assertEqual(tokens.count_text_tokens("a b c", "some-model"), 3)
        self.assertEqual(len(self.calls), 1)

    def test_counts_that_arrive_together_share_one_download_and_one_warning(self):
        release = threading.Event()
        self.addCleanup(release.set)

        def stuck():
            release.wait(30)
            return _Encoding()

        results = []
        with self._loader(stuck), patch.object(tokens, "_TIKTOKEN_LOAD_SECONDS", 0.3), \
                patch.object(tokens, "log_warning") as warned:
            counters = [
                threading.Thread(target=lambda: results.append(tokens.count_text_tokens("x" * 40, "some-model")))
                for _ in range(6)
            ]
            for counter in counters:
                counter.start()
            for counter in counters:
                counter.join(5)
            self.assertEqual(results, [10] * 6)
            self.assertEqual(warned.call_count, 1)
            # The pause ends while the first download still hangs: no second one starts beside it.
            tokens._tiktoken_retry_at = time.monotonic() - 1
            self.assertEqual(tokens.count_text_tokens("x" * 40, "some-model"), 10)
            self.assertEqual(len(self.calls), 1)
            release.set()
            deadline = time.monotonic() + 5
            while "some-model" not in tokens._tiktoken_encodings and time.monotonic() < deadline:
                time.sleep(0.01)
            self.assertEqual(tokens.count_text_tokens("a b c", "some-model"), 3)
        self.assertEqual(len(self.calls), 1)
        self.assertEqual(tokens._tiktoken_loads, {})

    def test_a_failed_download_leaves_no_load_behind(self):
        def refused():
            raise ConnectionError("no route")

        with self._loader(refused), patch.object(tokens, "log_warning"):
            tokens.count_text_tokens("x" * 40, "some-model")
        self.assertEqual(tokens._tiktoken_loads, {})

    def test_a_missing_package_is_reported_once_for_a_model(self):
        def missing():
            raise ImportError("No module named 'tiktoken'")

        with self._loader(missing), patch.object(tokens, "log_warning") as warned:
            self.assertEqual(tokens.count_text_tokens("x" * 40, "some-model"), 10)
            self.assertEqual(tokens.count_text_tokens("x" * 40, "some-model"), 10)
        self.assertEqual(self.calls, ["some-model"])
        self.assertEqual(warned.call_count, 1)
        # A missing package is not a network pause: other models still ask.
        self.assertEqual(tokens._tiktoken_retry_at, 0.0)


if __name__ == "__main__":
    unittest.main()
