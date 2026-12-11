import json
import time

import httpx
import pytest

from openagent_core.capabilities import CapabilityUnavailable
from openagent_core.mcp.scoped_http import McpHttpGrant, ScopedHttpMcpSource, validate_mcp_headers


class Grants:
    async def issue(self, context, tool):
        return McpHttpGrant(str(context), time.time() + 30, headers={"X-Service-Key": "fixture"})

    async def valid(self, context, tool, binding):
        return binding == str(context)


@pytest.mark.asyncio
async def test_host_client_handles_catalog_and_carries_scoped_authentication():
    calls = []

    async def serve(request):
        assert request.url.host == "tools.example.test"
        assert request.headers["x-service-key"] == "fixture"
        assert request.headers["accept-encoding"] == "identity"
        body = json.loads(await request.aread())
        calls.append(body)
        if "id" not in body:
            return httpx.Response(202)
        if body["method"] == "initialize":
            result = {"protocolVersion": body["params"]["protocolVersion"], "capabilities": {"tools": {}},
                      "serverInfo": {"name": "fixture", "version": "1"}}
        elif body["method"] == "tools/list":
            result = {"tools": [{"name": "set_value", "inputSchema": {"type": "object"}}]}
        else:
            assert body["params"]["_meta"]["idempotencyKey"] == "receipt"
            result = {"content": [{"type": "text", "text": "Saved"}]}
        return httpx.Response(200, json={"jsonrpc": "2.0", "id": body["id"], "result": result})

    def client(headers, timeout):
        return httpx.AsyncClient(transport=httpx.MockTransport(serve), headers=headers, timeout=timeout)

    source = ScopedHttpMcpSource(
        "https://tools.example.test/mcp", Grants(), client_factory=client, response_limit_bytes=4096,
    )
    assert [tool.name for tool in await source.discover("agent")] == ["set_value"]
    assert (await source.call_tool("set_value", {}, "agent", idempotency_key="receipt"))["content"][0]["text"] == "Saved"
    assert sum(item["method"] == "tools/call" for item in calls) == 1


@pytest.mark.asyncio
async def test_host_client_cannot_follow_redirects_and_bounds_responses():
    async def serve(_):
        return httpx.Response(200, content=b"a" * 5000, headers={"Content-Type": "application/json"})

    def client(headers, timeout):
        return httpx.AsyncClient(transport=httpx.MockTransport(serve), headers=headers, timeout=timeout)

    source = ScopedHttpMcpSource(
        "https://tools.example.test/mcp", Grants(), client_factory=client, response_limit_bytes=4096, timeout=1,
    )
    with pytest.raises(BaseExceptionGroup) as raised:
        await source.discover("agent")
    assert raised.value.subgroup(CapabilityUnavailable) is not None

    def redirects(headers, timeout):
        return httpx.AsyncClient(headers=headers, timeout=timeout, follow_redirects=True)

    source = ScopedHttpMcpSource("https://tools.example.test/mcp", Grants(), client_factory=redirects)
    with pytest.raises(ValueError, match="disable redirects"):
        await source.discover("agent")
    with pytest.raises(ValueError):
        validate_mcp_headers({"Host": "elsewhere.example.test"})
    with pytest.raises(ValueError):
        validate_mcp_headers({"X-Key": "invalid\r\nvalue"})
