import asyncio
import json

import httpx
import pytest

from openagent_core.capabilities import ToolDefinition
from openagent_core.contracts import PrincipalRef
from openagent_core.ephemeral import (
    AnthropicMessagesTurnProvider,
    EphemeralToolTurn,
    EphemeralTurnContext,
    EphemeralTurnRequest,
)
from openagent_core.provider_catalog import CatalogUnavailable, discover_connection_models, provider_presets


def test_discovery_reads_only_the_selected_endpoint_and_preserves_model_ids(monkeypatch):
    real_client = httpx.AsyncClient

    def handler(request):
        assert str(request.url) == "https://tenant.example/custom/v1/models"
        assert request.headers["authorization"] == "Bearer connection-token"
        return httpx.Response(200, json={"data": [{"id": "link/actual-model", "capabilities": ["tools"]}]})

    monkeypatch.setattr(httpx, "AsyncClient", lambda **kw: real_client(transport=httpx.MockTransport(handler), **kw))
    models = asyncio.run(discover_connection_models("custom", "https://tenant.example/custom/v1", "connection-token"))
    assert models == [{"id": "link/actual-model", "display_name": "link/actual-model", "capabilities": ["tools"], "kind": "llm"}]
    assert {"google", "azure", "moonshot", "qwen", "openai", "anthropic", "local"} <= {p.vendor for p in provider_presets()}


def test_discovery_does_not_follow_redirects_with_a_credential(monkeypatch):
    real_client = httpx.AsyncClient
    seen = []

    def handler(request):
        seen.append(request.url.host)
        return httpx.Response(302, headers={"location": "https://unrelated.example/models"})

    monkeypatch.setattr(httpx, "AsyncClient", lambda **kw: real_client(transport=httpx.MockTransport(handler), **kw))
    with pytest.raises(CatalogUnavailable, match="302"):
        asyncio.run(discover_connection_models("custom", "https://account.example/v1", "connection-token"))
    assert seen == ["account.example"]


def test_native_messages_runs_tools_and_reports_tokens_and_quota(monkeypatch):
    real_client = httpx.AsyncClient
    rounds = []
    quota = []

    def handler(request):
        assert request.headers["x-api-key"] == "native-key"
        assert "cookie" not in request.headers
        body = json.loads(request.content)
        rounds.append(body)
        assert body["system"] == "Use the available lookup."
        assert body["tools"][0]["input_schema"]["type"] == "object"
        if len(rounds) == 1:
            return httpx.Response(200, headers={"anthropic-ratelimit-unified-5h-utilization": "0.25"}, json={
                "content": [{"type": "tool_use", "id": "toolu_1", "name": "lookup", "input": {}}],
                "stop_reason": "tool_use",
                "usage": {"input_tokens": 5, "output_tokens": 4, "cache_read_input_tokens": 2},
            })
        assert body["messages"][-1]["content"] == [
            {"type": "tool_result", "tool_use_id": "toolu_1", "content": '{"known":true}'},
        ]
        return httpx.Response(200, json={
            "content": [{"type": "text", "text": "Found."}], "stop_reason": "end_turn",
            "usage": {"input_tokens": 6, "output_tokens": 3},
        })

    class Tools:
        async def discover(self, context):
            return (ToolDefinition("lookup", "Read one value", {"type": "object"}),)

        async def invoke(self, context, name, arguments, call_key):
            assert name == "lookup" and arguments == {}
            return {"known": True}

    monkeypatch.setattr(httpx, "AsyncClient", lambda **kw: real_client(transport=httpx.MockTransport(handler), **kw))
    provider = AnthropicMessagesTurnProvider("https://tenant.example/v1/messages", "native-model",
                                            api_key="native-key", on_quota=quota.append)
    turn = EphemeralToolTurn(provider, Tools())
    result = asyncio.run(turn.run(
        EphemeralTurnRequest(({"role": "user", "content": "Read it."},),
                             instructions="Use the available lookup.", allowed_tools=("lookup",)),
        EphemeralTurnContext("an-operation", PrincipalRef("space", "test-tenant", "test-actor", "agent")),
    ))
    assert result.text == "Found."
    assert result.usage == {"prompt_tokens": 13, "completion_tokens": 7, "total_tokens": 20}
    assert dict(quota[0]) == {"anthropic-ratelimit-unified-5h-utilization": "0.25"}
