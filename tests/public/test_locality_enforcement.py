"""Locality enforcement where requests leave the runtime: model attempts,
audio rows and the embedding endpoint. Neutral fixtures; no network."""
import asyncio
import unittest
from types import SimpleNamespace
from unittest.mock import patch

from openagent_core.core.runtime_errors import ModelProviderError
from openagent_core.models import locality
from openagent_core.provider_admission import provider_attempt, require_async_admission

RELAY = "http://127.0.0.1:7441/internal/v1/relay/agent-one/v1"
LOCAL_ID = "onsite:small-q4@" + "a" * 64


def host(**environment):
    """Run with this host environment, read afresh."""
    locality._reset_for_tests()
    return patch.object(locality, "runtime_environment", return_value=environment)


def model(base_url, runtime_id=None, catalog_local=None):
    built = SimpleNamespace(id="m", base_url=base_url)
    if catalog_local is not None:
        locality.stamp_model(built, SimpleNamespace(runtime_id=runtime_id, metadata={"locality": "local"} if catalog_local else {}))
    if runtime_id:
        built._openagent_runtime_id = runtime_id
    return built


async def attempt(candidate):
    async with provider_attempt(candidate) as admitted:
        return admitted


class ModelAttemptTest(unittest.TestCase):
    def tearDown(self):
        locality._reset_for_tests()

    def refused(self, call):
        with self.assertRaises(ModelProviderError) as caught:
            call()
        self.assertEqual((caught.exception.code, caught.exception.status_code), (locality.REFUSED, 403))

    def test_local_only_sends_only_to_a_host_declared_endpoint(self):
        with host(OPENAGENT_LOCALITY="local_only", OPENAGENT_LOCALITY_ENDPOINTS=RELAY):
            local = model(RELAY + "/", LOCAL_ID, catalog_local=True)
            self.assertIs(asyncio.run(attempt(local)), local)
            require_async_admission(local)
            # A cloud row, even one whose catalog metadata claims to be local:
            # the host's endpoints decide.
            spoofed = model("https://api.vendor.example/v1", "vendor:large", catalog_local=True)
            self.refused(lambda: asyncio.run(attempt(spoofed)))
            self.refused(lambda: require_async_admission(spoofed))
            # A model built from a bare string carries no runtime identity.
            self.refused(lambda: asyncio.run(attempt(model("https://api.vendor.example/v1"))))
            # Same host, a path outside the declared endpoint.
            self.refused(lambda: asyncio.run(attempt(model("http://127.0.0.1:7441/internal/v1/relay/agent-two/v1", "x:y"))))

    def test_prefer_local_admits_only_the_named_reserves(self):
        with host(OPENAGENT_LOCALITY="prefer_local", OPENAGENT_LOCALITY_RESERVES="vendor:large", OPENAGENT_LOCALITY_ENDPOINTS=RELAY):
            asyncio.run(attempt(model("https://api.vendor.example/v1", "vendor:large", catalog_local=False)))
            self.refused(lambda: asyncio.run(attempt(model("https://api.other.example/v1", "other:medium", catalog_local=False))))

    def test_without_host_endpoints_the_catalog_row_decides_for_its_own_endpoint(self):
        with host(OPENAGENT_LOCALITY="local_only"):
            local = model("http://10.0.0.5:8080/v1", LOCAL_ID, catalog_local=True)
            asyncio.run(attempt(local))
            # The same object later pointed elsewhere is refused.
            local.base_url = "https://api.vendor.example/v1"
            self.refused(lambda: asyncio.run(attempt(local)))
            self.refused(lambda: asyncio.run(attempt(model("https://api.vendor.example/v1", "vendor:large", catalog_local=False))))

    def test_any_changes_nothing(self):
        with host():
            asyncio.run(attempt(model("https://api.vendor.example/v1")))

    def test_the_hosts_policy_is_locked_against_configuration(self):
        with host(OPENAGENT_LOCALITY="local_only", OPENAGENT_LOCALITY_ENDPOINTS=RELAY):
            self.assertEqual(locality.configure_policy({"mode": "any"}).mode, "local_only")
            self.refused(lambda: asyncio.run(attempt(model("https://api.vendor.example/v1", "vendor:large"))))
            self.assertEqual(locality.attestation(), {"contract": 1, "mode": "local_only", "reserves": [], "source": "environment",
                                                      "hostLocked": True, "localEndpoints": 1,
                                                      "enforcement": ["model_attempts", "audio", "embeddings", "images", "subprocesses"]})
        # Without a host choice, configuration applies, and also to models
        # built before it changed.
        with host():
            built = model("https://api.vendor.example/v1", "vendor:large", catalog_local=False)
            asyncio.run(attempt(built))
            locality.configure_policy({"mode": "local_only"})
            self.refused(lambda: asyncio.run(attempt(built)))
            self.assertEqual(locality.attestation()["source"], "configuration")

    def test_an_unreadable_endpoint_declaration_widens_nothing(self):
        with host(OPENAGENT_LOCALITY="local_only", OPENAGENT_LOCALITY_ENDPOINTS="not a url"):
            self.refused(lambda: asyncio.run(attempt(model(RELAY, LOCAL_ID, catalog_local=True))))


class AudioAndEmbeddingTest(unittest.TestCase):
    def tearDown(self):
        locality._reset_for_tests()

    def test_audio_rows_follow_the_policy(self):
        from openagent_core.audio import VoiceService

        class Store:
            async def latest_audio_model(self, kind):
                return None

        rows = [{"provider_name": "openai", "model": "whisper-fixture", "api_key": "k", "base_url": RELAY, "metadata": {}},
                {"provider_name": "openai", "model": "cloud-stt", "api_key": "k", "base_url": "https://api.vendor.example/v1", "metadata": {"locality": "local"}}]

        async def configured(db, kind):
            return [dict(row) for row in rows]

        service = VoiceService(Store())
        with patch("openagent_core.models.catalog_routes.catalog_routes", configured):
            service.db.list_models_enriched = lambda: None
            with host(OPENAGENT_LOCALITY="local_only", OPENAGENT_LOCALITY_ENDPOINTS=RELAY):
                self.assertEqual([row["model"] for row in asyncio.run(service.rows("stt"))], ["whisper-fixture"])
            with host():
                self.assertEqual(len(asyncio.run(service.rows("stt"))), 2)

    def test_transcription_never_falls_back_to_an_environment_key_under_a_policy(self):
        from openagent_core.voice import stt_base

        environment = {"OPENAGENT_LOCALITY": "local_only", "OPENAI_API_KEY": "sk-test"}
        with host(**environment), patch.object(stt_base, "runtime_environment", return_value=environment), \
                patch.dict("sys.modules", {"faster_whisper": None}):
            self.assertIsNone(asyncio.run(stt_base.resolve_stt(None)))

    def test_embeddings_go_only_to_a_host_declared_endpoint(self):
        from openagent_core.memory import semantic_index

        cloud = {"OPENAGENT_EMBEDDING_MODEL": "openai:text-embedding-3-small", "OPENAGENT_EMBEDDING_BASE_URL": "https://api.vendor.example/v1",
                 "OPENAGENT_LOCALITY": "local_only", "OPENAGENT_LOCALITY_ENDPOINTS": RELAY}
        local = dict(cloud, OPENAGENT_EMBEDDING_BASE_URL=RELAY)
        for environment, expected in ((cloud, None), (local, RELAY)):
            with host(**environment), patch.object(semantic_index, "runtime_environment", return_value=environment):
                embedder = semantic_index.resolve_embedder()
                self.assertEqual(embedder and embedder.base_url, expected)


class PinnedModelTest(unittest.TestCase):
    """A session pinned to a model the policy removed is refused, never
    answered by another model and never a generic failure."""

    def tearDown(self):
        locality._reset_for_tests()

    def providers(self, with_local=True):
        rows = [{"id": 2, "name": "vendor", "framework": "api-based", "enabled": True, "base_url": "https://api.vendor.example/v1",
                 "models": [{"id": 20, "model": "large", "enabled": True, "kind": "llm"}]}]
        if with_local:
            rows.insert(0, {"id": 1, "name": "onsite", "framework": "api-based", "enabled": True, "base_url": RELAY,
                            "models": [{"id": 10, "model": "small", "enabled": True, "kind": "llm", "metadata": {"locality": "local"}}]})
        return rows

    def test_a_pinned_remote_model_is_refused_with_or_without_a_local_model(self):
        from openagent_core.models.dispatcher import TeamRouterProvider
        from openagent_core.models.local_fallback import LocalFallbackPolicy

        for with_local in (True, False):
            with host(OPENAGENT_LOCALITY="local_only", OPENAGENT_LOCALITY_ENDPOINTS=RELAY):
                router = TeamRouterProvider("vendor:large", self.providers(with_local), local_fallback=LocalFallbackPolicy())
                with self.assertRaises(ModelProviderError) as caught:
                    router._ensure_runtime("session-1", None)
                self.assertEqual(caught.exception.code, locality.REFUSED)

    def test_prefer_local_allows_a_pinned_reserve(self):
        from openagent_core.models.dispatcher import TeamRouterProvider
        from openagent_core.models.local_fallback import LocalFallbackPolicy

        with host(OPENAGENT_LOCALITY="prefer_local", OPENAGENT_LOCALITY_RESERVES="vendor:large", OPENAGENT_LOCALITY_ENDPOINTS=RELAY):
            self.assertFalse(locality.denies_entry("vendor:large", []))
            self.assertTrue(locality.denies_entry("other:model", []))


class ImageAndSubprocessTest(unittest.TestCase):
    """Visual generation and builtin subprocesses follow the same policy."""

    def tearDown(self):
        locality._reset_for_tests()

    def test_typed_catalog_routes_keep_only_allowed_destinations(self):
        from openagent_core.models.catalog_routes import catalog_routes

        rows = [
            {"id": 1, "kind": "image", "provider_name": "onsite", "model": "img-local", "runtime_id": "onsite:img-local", "provider_id": 1,
             "base_url": RELAY, "metadata": {}, "enabled": True, "provider_enabled": True},
            {"id": 2, "kind": "image", "provider_name": "vendor", "model": "img-cloud", "runtime_id": "vendor:img-cloud", "provider_id": 2,
             "base_url": "https://api.vendor.example/v1", "metadata": {"locality": "local"}, "enabled": True, "provider_enabled": True},
            {"id": 3, "kind": "image", "provider_name": "other", "model": "img-reserve", "runtime_id": "other:img-reserve", "provider_id": 3,
             "base_url": "https://api.other.example/v1", "metadata": {}, "enabled": True, "provider_enabled": True},
        ]

        class Store:
            async def list_models_enriched(self, enabled_only=True):
                return [dict(row) for row in rows]

        class Guard:
            async def ensure_fresh(self):
                pass

            def blocked_runtime_ids(self, entries):
                return set()

        def routed(**environment):
            with host(**environment):
                return [row["model"] for row in asyncio.run(catalog_routes(Store(), "image", guard=Guard()))]

        self.assertEqual(routed(), ["img-local", "img-cloud", "img-reserve"])
        self.assertEqual(routed(OPENAGENT_LOCALITY="local_only", OPENAGENT_LOCALITY_ENDPOINTS=RELAY), ["img-local"])
        self.assertEqual(routed(OPENAGENT_LOCALITY="prefer_local", OPENAGENT_LOCALITY_ENDPOINTS=RELAY,
                                OPENAGENT_LOCALITY_RESERVES="other:img-reserve"), ["img-local", "img-reserve"])

    def test_image_and_video_generation_never_fall_back_to_a_remote_service(self):
        from openagent_core.mcp.servers.media_gen import server

        environment = {"OPENAGENT_LOCALITY": "local_only", "OPENAGENT_LOCALITY_ENDPOINTS": RELAY, "OPENAI_API_KEY": "sk-test",
                       "OPENAGENT_IMAGE_BASE_URL": "https://api.vendor.example/v1", "FAL_KEY": "fal-test"}

        async def no_catalog(*args, **kwargs):
            return None

        with host(**environment), patch.object(server, "runtime_environment", return_value=environment), \
                patch.object(server, "_capability_backend", no_catalog):
            backend, reason = asyncio.run(server._image_backend(""))
            self.assertIsNone(backend)
            self.assertIn("locality policy", reason)
            video = asyncio.run(server.generate_video("a cat"))
            self.assertFalse(video["ok"])
            self.assertIn("locality policy", video["reason"])
        # A host-declared local image endpoint stays usable.
        local = dict(environment, OPENAGENT_IMAGE_BASE_URL=RELAY)
        with host(**local), patch.object(server, "runtime_environment", return_value=local):
            backend, _ = asyncio.run(server._image_backend(""))
            self.assertTrue(backend[0].startswith(RELAY))

    def test_builtin_subprocesses_receive_the_policy(self):
        from openagent_core.mcp import builtins

        environment = {"OPENAGENT_LOCALITY": "local_only", "OPENAGENT_LOCALITY_ENDPOINTS": RELAY}
        with patch.object(builtins, "runtime_environment", return_value=environment):
            entry = builtins.resolve_default_entry({"name": "media-gen", "builtin": "media-gen"}, db_path="/tmp/agent.sqlite")
        self.assertIsNotNone(entry)
        self.assertEqual(entry["env"]["OPENAGENT_LOCALITY"], "local_only")
        self.assertEqual(entry["env"]["OPENAGENT_LOCALITY_ENDPOINTS"], RELAY)


if __name__ == "__main__":
    unittest.main()
