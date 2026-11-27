"""A host can forbid the third-party model catalog; configured providers keep working.

The "catalog" here is a loopback fixture that counts requests, so the test
proves which endpoint is contacted without touching any external network.
"""
import asyncio
import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

from openagent_core.configuration import external_model_catalog_allowed
from openagent_core.models import catalog, discovery


@pytest.fixture
def endpoints(monkeypatch):
    hits = {"catalog": 0, "provider": 0}

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def do_GET(self):
            if self.path == "/catalog":
                hits["catalog"] += 1
                value = {"data": [{"id": "anthropic/fixture-model", "name": "Fixture",
                                   "pricing": {"prompt": "0.000001", "completion": "0.000002"}}]}
            elif self.path == "/v1/models":
                hits["provider"] += 1
                if self.headers.get("Authorization") != "Bearer configured-key":
                    self.send_response(401)
                    self.end_headers()
                    return
                value = {"object": "list", "data": [{"id": "fixture-instruct"}]}
            else:
                self.send_response(404)
                self.end_headers()
                return
            data = json.dumps(value).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    origin = f"http://127.0.0.1:{server.server_port}"
    monkeypatch.setattr(discovery, "_OPENROUTER_CATALOG", origin + "/catalog")
    monkeypatch.setattr(discovery, "_OPENROUTER_CACHE", None)
    monkeypatch.delenv("OPENAGENT_EXTERNAL_MODEL_CATALOG", raising=False)
    try:
        yield origin, hits
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=2)


def test_only_an_explicit_off_value_forbids_the_catalog(monkeypatch):
    monkeypatch.delenv("OPENAGENT_EXTERNAL_MODEL_CATALOG", raising=False)
    assert external_model_catalog_allowed()
    for value in ("off", "OFF", " false ", "0", "no", "disabled"):
        monkeypatch.setenv("OPENAGENT_EXTERNAL_MODEL_CATALOG", value)
        assert not external_model_catalog_allowed(), value
    for value in ("on", "1", "true", "", "anything-else"):
        monkeypatch.setenv("OPENAGENT_EXTERNAL_MODEL_CATALOG", value)
        assert external_model_catalog_allowed(), value


@pytest.mark.asyncio
async def test_the_default_still_consults_the_cross_vendor_catalog(endpoints):
    _origin, hits = endpoints
    await discovery.list_provider_models("anthropic")
    assert hits["catalog"] == 1


@pytest.mark.asyncio
async def test_a_host_that_forbids_the_catalog_makes_no_request_to_it(endpoints, monkeypatch):
    _origin, hits = endpoints
    monkeypatch.setenv("OPENAGENT_EXTERNAL_MODEL_CATALOG", "off")
    assert await discovery.list_provider_models("anthropic") == []
    assert await discovery._fetch_openrouter_catalog() == []
    assert await catalog.warm_pricing_cache() is False
    # The pricing path's lazy background prime schedules nothing either.
    catalog._maybe_prime_openrouter_cache()
    await asyncio.sleep(0.2)
    assert hits["catalog"] == 0
    assert discovery._OPENROUTER_CACHE is None


@pytest.mark.asyncio
async def test_a_configured_providers_own_endpoint_is_still_discovered(endpoints, monkeypatch):
    origin, hits = endpoints
    monkeypatch.setenv("OPENAGENT_EXTERNAL_MODEL_CATALOG", "off")
    models = await discovery.list_provider_models("fixture-local", api_key="configured-key", base_url=origin + "/v1")
    assert [model["id"] for model in models] == ["fixture-instruct"]
    assert hits == {"catalog": 0, "provider": 1}
    # A failing configured endpoint is an empty answer, not a reason to ask a third party.
    assert await discovery.list_provider_models("fixture-local", api_key="rejected-key", base_url=origin + "/v1") == []
    assert hits["catalog"] == 0
