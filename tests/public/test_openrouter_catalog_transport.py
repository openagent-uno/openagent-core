import asyncio
import unittest
from functools import partial
from unittest.mock import patch

import httpx

from openagent_core.models import discovery


class OpenRouterCatalogTransport(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.enterContext(patch.object(discovery, "_OPENROUTER_CACHE", None))
        self.enterContext(patch.dict("os.environ", {"OPENAGENT_EXTERNAL_MODEL_CATALOG": "on"}))

    def use_transport(self, handler):
        client = partial(httpx.AsyncClient, transport=httpx.MockTransport(handler))
        self.enterContext(patch.object(httpx, "AsyncClient", client))

    async def test_public_redirect_unlabelled_json_and_cache(self):
        requests = []
        entries = [{"id": "example/model", "pricing": {"prompt": "0.000001"}}]

        def respond(request):
            requests.append(request)
            if request.url.path == "/api/v1/models":
                return httpx.Response(302, headers={"Location": "/catalog"})
            return httpx.Response(200, headers={"Content-Type": "text/plain"}, json={"data": entries})

        self.use_transport(respond)
        self.assertEqual(await discovery._fetch_openrouter_catalog(), entries)
        self.assertEqual(await discovery._fetch_openrouter_catalog(), entries)
        self.assertEqual([request.url.path for request in requests], ["/api/v1/models", "/catalog"])
        self.assertFalse(any("Authorization" in request.headers for request in requests))

    async def test_http_failure_leaves_cache_empty_and_bare_catalog_array_is_supported(self):
        responses = iter([httpx.Response(503), httpx.Response(200, json=[{"id": "example/model"}])])
        self.use_transport(lambda request: next(responses))

        with self.assertRaisesRegex(RuntimeError, "openrouter catalog returned 503"):
            await discovery._fetch_openrouter_catalog()

        self.assertIsNone(discovery._OPENROUTER_CACHE)
        self.assertEqual(await discovery._fetch_openrouter_catalog(), [{"id": "example/model"}])

    async def test_total_deadline_cancels_a_stalled_catalog_request(self):
        async def respond(request):
            await asyncio.sleep(5)

        self.use_transport(respond)
        with patch.object(discovery, "_OPENROUTER_TIMEOUT_SECONDS", 0.02):
            with self.assertRaises(TimeoutError):
                await discovery._fetch_openrouter_catalog()

        self.assertIsNone(discovery._OPENROUTER_CACHE)
