"""Locality policy: where an agent's models may run, and no replay of a
request whose outcome is unknown. Neutral fixtures; no network, no model."""
import unittest
from types import SimpleNamespace

from openagent_core.core.runtime_errors import ContextWindowExceededError, ModelProviderError
from openagent_core.models.local_fallback import LocalFallbackPolicy
from openagent_core.models.locality import LocalityPolicy, outcome_unknown
from openagent_core.models.providers.fallback import FallbackConfig, get_fallback_models


def entry(runtime_id, local=False, **metadata):
    if local:
        metadata["locality"] = "local"
    return SimpleNamespace(runtime_id=runtime_id, metadata=metadata)


CATALOG = [entry("onsite:small-q4@" + "a" * 64, local=True), entry("vendor:large"), entry("other:medium")]
LOCAL, CLOUD, RESERVE = CATALOG[0].runtime_id, "vendor:large", "other:medium"


def chains():
    model = lambda ref: SimpleNamespace(id=ref.split(":", 1)[1])
    return FallbackConfig(on_error=[model(CLOUD), model(LOCAL), model(RESERVE)],
                          on_rate_limit=[CLOUD, RESERVE], on_context_overflow=[model(CLOUD)])


class LocalityPolicyTest(unittest.TestCase):
    def test_any_changes_nothing(self):
        policy = LocalityPolicy()
        self.assertFalse(policy.active)
        self.assertEqual(policy.filter_catalog(CATALOG), CATALOG)
        config = chains()
        self.assertIs(policy.filter_fallback_config(config, CATALOG), config)

    def test_local_only_keeps_only_local_rows_everywhere(self):
        policy = LocalityPolicy({"mode": "local_only"})
        self.assertEqual([e.runtime_id for e in policy.filter_catalog(CATALOG)], [LOCAL])
        config = chains()
        filtered = policy.filter_fallback_config(config, CATALOG)
        self.assertEqual([m.id for m in filtered.on_error], [LOCAL.split(":", 1)[1]])
        self.assertEqual(filtered.on_rate_limit, [])
        # A local request beyond its window never moves to a cloud model.
        self.assertEqual(filtered.on_context_overflow, [])
        # The original configuration is left as it was.
        self.assertEqual(len(config.on_error), 3)

    def test_prefer_local_allows_only_the_named_reserves(self):
        policy = LocalityPolicy({"mode": "prefer_local", "reserves": [RESERVE]})
        self.assertEqual([e.runtime_id for e in policy.filter_catalog(CATALOG)], [LOCAL, RESERVE])
        filtered = policy.filter_fallback_config(chains(), CATALOG)
        self.assertEqual([m.id for m in filtered.on_error], [LOCAL.split(":", 1)[1], "medium"])
        self.assertEqual(filtered.on_rate_limit, [RESERVE])
        self.assertEqual(filtered.on_context_overflow, [])

    def test_an_unknown_mode_does_not_widen_where_data_goes(self):
        self.assertEqual(LocalityPolicy({"mode": "anywhere"}).mode, "local_only")
        self.assertEqual(LocalityPolicy("prefer_local").mode, "prefer_local")

    def test_an_address_is_not_a_locality(self):
        private = SimpleNamespace(runtime_id="proxy:model", metadata={"base_url": "http://127.0.0.1:9000/v1"})
        self.assertEqual(LocalityPolicy({"mode": "local_only"}).filter_catalog([private]), [])


def object_chains():
    model = lambda name: SimpleNamespace(id=name)
    return FallbackConfig(on_error=[model("large"), model("medium")], on_context_overflow=[model("large")])


class OutcomeUnknownTest(unittest.TestCase):
    def test_a_request_whose_outcome_is_unknown_is_never_replayed_elsewhere(self):
        error = ModelProviderError("outcome unknown", status_code=504)
        error.code = "request_outcome_unknown"
        self.assertTrue(outcome_unknown(error))
        self.assertIsNone(get_fallback_models(object_chains(), error))
        # Without that code a 5xx still uses the configured chain, as before.
        plain = ModelProviderError("bad gateway", status_code=502)
        self.assertEqual([m.id for m in get_fallback_models(object_chains(), plain)], ["large", "medium"])
        # A typed overflow still uses the overflow chain when policy allows it.
        overflow = ContextWindowExceededError("too long", status_code=400)
        self.assertEqual([m.id for m in get_fallback_models(object_chains(), overflow)], ["large"])


class SharedPolicyTest(unittest.TestCase):
    def test_the_shared_policy_applies_locality_after_the_standby_lane(self):
        shared = LocalFallbackPolicy()
        shared.locality = LocalityPolicy({"mode": "local_only"})
        self.assertEqual([e.runtime_id for e in shared.filter_catalog(CATALOG)], [LOCAL])
        providers = [{"id": 1, "name": "onsite", "framework": "api-based", "enabled": True,
                      "models": [{"id": 10, "model": "small-q4@" + "a" * 64, "enabled": True, "kind": "llm", "metadata": {"locality": "local"}}]},
                     {"id": 2, "name": "vendor", "framework": "api-based", "enabled": True,
                      "models": [{"id": 20, "model": "large", "enabled": True, "kind": "llm"}]}]
        filtered = shared.augment_fallback_config(chains(), providers_config=providers)
        self.assertEqual([m.id for m in filtered.on_error], ["small-q4@" + "a" * 64])


class EnvironmentTest(unittest.TestCase):
    def test_the_host_chooses_the_policy_through_the_runtime_environment(self):
        from unittest.mock import patch
        from openagent_core.models import locality
        self.addCleanup(locality._reset_for_tests)
        with patch.object(locality, "runtime_environment", return_value={}):
            self.assertEqual(locality.policy_from_environment().mode, "any")
        locality._reset_for_tests()
        with patch.object(locality, "runtime_environment", return_value={"OPENAGENT_LOCALITY": "local_only"}):
            self.assertEqual(LocalFallbackPolicy().locality.mode, "local_only")
        with patch.object(locality, "runtime_environment",
                          return_value={"OPENAGENT_LOCALITY": "prefer_local", "OPENAGENT_LOCALITY_RESERVES": "other:medium, vendor:large"}):
            policy = locality.policy_from_environment()
            self.assertEqual((policy.mode, policy.reserves), ("prefer_local", ("other:medium", "vendor:large")))


if __name__ == "__main__":
    unittest.main()
