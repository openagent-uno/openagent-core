"""Public run error codes for an unavailable model server, a locality refusal
and an unknown outcome. Neutral fixtures; no network."""
import unittest

from openagent_core.core.public_errors import PUBLIC_MESSAGES, classify_run_error, is_retryable
from openagent_core.core.runtime_errors import ModelProviderError


def provider_error(status, code=None, message="upstream"):
    error = ModelProviderError(message, status_code=status)
    error.code = code
    return error


class PublicErrorsTest(unittest.TestCase):
    def test_an_unavailable_server_is_named_and_retryable(self):
        self.assertEqual(classify_run_error(provider_error(503, "host_memory_pressure")).code, "provider_unavailable")
        self.assertEqual(classify_run_error(RuntimeError("Error code: 503 - {'error': {}}")).code, "provider_unavailable")
        self.assertTrue(is_retryable("provider_unavailable"))

    def test_a_locality_refusal_is_named_and_not_retried(self):
        self.assertEqual(classify_run_error(provider_error(403, "locality_refused")).code, "locality_refused")
        refused = RuntimeError("The locality policy (local_only) does not allow this model's destination; nothing was sent.")
        self.assertEqual(classify_run_error(refused).code, "locality_refused")
        self.assertFalse(is_retryable("locality_refused"))

    def test_an_unknown_outcome_is_named_and_not_offered_for_retry(self):
        self.assertEqual(classify_run_error(provider_error(504, "request_outcome_unknown")).code, "outcome_unknown")
        self.assertFalse(is_retryable("outcome_unknown"))

    def test_messages_say_what_to_do_without_provider_detail(self):
        for code in ("provider_unavailable", "locality_refused", "outcome_unknown"):
            self.assertNotIn("http", PUBLIC_MESSAGES[code].lower())
        # Earlier classifications are unchanged.
        self.assertEqual(classify_run_error(provider_error(429)).code, "rate_limit")
        self.assertEqual(classify_run_error(provider_error(401)).code, "auth")


if __name__ == "__main__":
    unittest.main()
