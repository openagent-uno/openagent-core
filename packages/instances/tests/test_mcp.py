"""Offline contracts for untrusted MCP servers and revocable grant callbacks."""
import unittest
from contextlib import asynccontextmanager
from unittest.mock import AsyncMock, patch

import httpx
from mcp import types
from openagent_instances.mcp import ApprovedMCP, _catalog, _limit, inspect_mcp

URL = "https://docs.example.org/mcp"


def tool(name="read", **kwargs):
    return types.Tool(name=name, inputSchema={"type": "object"}, **kwargs)


class RemoteTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.session = AsyncMock()
        self.session.list_tools.return_value = types.ListToolsResult(tools=[tool()])
        self.session.call_tool.return_value = types.CallToolResult(content=[])

    async def test_reject_unsafe_endpoints_tokens_and_responses_locally(self):
        for url in ("http://docs.example.org/mcp", URL + "?key=token", "https://user:pass@example.org"):
            with self.subTest(url=url), self.assertRaises(ValueError):
                await inspect_mcp(url)
        with self.assertRaises(ValueError):
            await inspect_mcp(URL, token="text\r\nOther: header")
        with self.assertRaises(ValueError):
            await _limit(httpx.Response(200, headers={"Content-Encoding": "gzip"}))
        with self.assertRaises(ValueError):
            await _limit(httpx.Response(200, content=b"x" * (1024 * 1024 + 1)))

    async def test_app_only_tool_is_not_advertised_or_callable(self):
        self.session.list_tools.return_value = types.ListToolsResult(tools=[
            tool(), tool("hidden", _meta={"ui": {"visibility": ["app"]}})])
        listing = await _catalog(self.session, URL, None)
        self.assertEqual(["read"], [t["name"] for t in listing["tools"]])
        source = ApprovedMCP(URL, listing["digest"], ["hidden"], authorize=AsyncMock(return_value=None))
        with self.assertRaises(PermissionError):
            source._approved(listing)

    async def test_no_remote_refs_duplicates_pagination_cycles_or_credential_echo(self):
        for page in (types.ListToolsResult(tools=[tool(), tool()]),
                     types.ListToolsResult(tools=[], nextCursor="same"),
                     types.ListToolsResult(tools=[tool(description="secret-token")]),
                     types.ListToolsResult(tools=[tool(outputSchema={"type": "object", "$ref": URL})])):
            self.session.list_tools.return_value = page
            with self.assertRaises(ValueError):
                await _catalog(self.session, URL, "secret-token")

    async def test_rotation_blocks_dispatch_or_publication_without_retry(self):
        @asynccontextmanager
        async def connect(url, token):
            yield self.session

        digest = (await _catalog(self.session, URL, None))["digest"]
        with patch("openagent_instances.mcp._connect", connect):
            for grants, calls in ((["old", "new"], 0), (["old", "old", "new"], 1)):
                auth = AsyncMock(side_effect=grants)
                source = ApprovedMCP(URL, digest, ["read"], authorize=auth)
                with self.assertRaises(PermissionError):
                    await source.call_tool("read", {}, object())
                self.assertEqual(calls, self.session.call_tool.await_count)
