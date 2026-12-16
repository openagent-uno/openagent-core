"""Public, reviewed Streamable HTTP tools with host-authorized credentials."""
from __future__ import annotations

import asyncio
import hashlib
import json
import re
from contextlib import asynccontextmanager

import httpx
from mcp import ClientSession, types
from mcp.client.streamable_http import streamable_http_client
from openagent_core.capabilities import CapabilityUnavailable, ToolDefinition, tool_visible
from openagent_core.mcp.public_https import public_https_client, validate_public_https

_NAME = re.compile(r"[a-zA-Z0-9_.-]{1,128}")
_BODY_LIMIT = 1024 * 1024
_CATALOG_LIMIT = 256 * 1024


class _LimitedStream(httpx.AsyncByteStream):
    def __init__(self, source):
        self.source = source

    async def __aiter__(self):
        remaining = _BODY_LIMIT
        async for chunk in self.source:
            remaining -= len(chunk)
            if remaining < 0:
                raise ValueError("MCP response too large")
            yield chunk

    async def aclose(self):
        await self.source.aclose()


async def _limit(response):
    if response.headers.get("content-encoding", "identity").lower() != "identity":
        raise ValueError("MCP response must use identity encoding")
    if response.is_stream_consumed:
        if len(response.content) > _BODY_LIMIT:
            raise ValueError("MCP response too large")
    else:
        response.stream = _LimitedStream(response.stream)


def _endpoint(url):
    try:
        return str(validate_public_https(url))
    except (ValueError, httpx.InvalidURL, UnicodeError):
        raise ValueError("Expected a public HTTPS MCP URL without credentials or query") from None


def _json(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False)


def _check_schema(value, depth=0):
    if depth > 32:
        raise ValueError("MCP schema is too deeply nested")
    if isinstance(value, dict):
        for key, item in value.items():
            if key in ("$ref", "$dynamicRef", "$recursiveRef") and not (
                    isinstance(item, str) and item.startswith("#")):
                raise ValueError("External schema references are unavailable")
            _check_schema(item, depth + 1)
    elif isinstance(value, list):
        for item in value:
            _check_schema(item, depth + 1)


@asynccontextmanager
async def _connect(url, token):
    headers = {"Accept-Encoding": "identity"}
    if token is not None:
        if not isinstance(token, str) or not re.fullmatch(r"[a-zA-Z0-9._~+/-]{1,8192}={0,8}", token):
            raise ValueError("Invalid bearer token")
        headers["Authorization"] = "Bearer " + token
    try:
        async with asyncio.timeout(25):
            async with public_https_client(url, headers=headers, timeout=15) as client:
                client.event_hooks["response"].append(_limit)
                async with streamable_http_client(url, http_client=client) as (read, write, _):
                    async with ClientSession(read, write) as session:
                        await session.initialize()
                        yield session
    except Exception as exc:
        # Task groups can wrap local authorization failures together with
        # transport errors. Never relay untrusted exception text or headers.
        if isinstance(exc, PermissionError) or (
            isinstance(exc, ExceptionGroup) and exc.subgroup(PermissionError)
        ):
            raise PermissionError("MCP authorization changed") from None
        raise CapabilityUnavailable("MCP exchange unavailable. Check its status before retrying.") from None


async def _catalog(session, url, token):
    cursor = None
    seen = set()
    entries = {}
    size = 0
    for _ in range(16):
        page = await session.list_tools(params=types.PaginatedRequestParams(cursor=cursor))
        for tool in page.tools:
            if (not _NAME.fullmatch(tool.name) or tool.name in entries or len(entries) >= 256
                    or tool.inputSchema.get("type") != "object"):
                raise ValueError("Invalid MCP catalog")
            _check_schema(tool.inputSchema)
            _check_schema(tool.outputSchema)
            spec = tool.model_dump(mode="json", by_alias=True, exclude_none=True)
            encoded = _json(spec)
            size += len(encoded.encode())
            if size > _CATALOG_LIMIT or (token and token in encoded):
                raise ValueError("Unsafe MCP catalog")
            entries[tool.name] = spec
        cursor = page.nextCursor
        if not cursor:
            break
        if cursor in seen:
            raise ValueError("Repeated MCP catalog cursor")
        seen.add(cursor)
    else:
        raise ValueError("Too many MCP catalog pages")
    digest = hashlib.sha256(_json([url, entries]).encode()).hexdigest()
    return {"digest": digest, "tools": [
        {"name": name, "description": spec.get("description", ""), "input_schema": spec["inputSchema"]}
        for name, spec in entries.items() if tool_visible(spec.get("_meta", {}), "model")
    ]}


async def inspect_mcp(url: str, *, token: str | None = None) -> dict:
    """Inspect the catalog only. Bind approval to the exact endpoint and schemas."""
    url = _endpoint(url)
    async with _connect(url, token) as session:
        return await _catalog(session, url, token)


class ApprovedMCP:
    """Short-lived sessions. The host checks the current identity and revision."""

    def __init__(self, url, digest, enabled_tools, *, authorize, name_prefix=""):
        self.url = _endpoint(url)
        self.digest = digest
        self.prefix = name_prefix
        if isinstance(enabled_tools, (str, bytes)):
            raise ValueError("Expected a collection of tools")
        self.enabled = frozenset(enabled_tools)
        if (not re.fullmatch("[a-f0-9]{64}", digest) or not self.enabled
                or any(not _NAME.fullmatch(name) or not _NAME.fullmatch(name_prefix + name)
                       for name in self.enabled)):
            raise ValueError("Invalid MCP approval")
        self.authorize = authorize

    def _approved(self, catalog):
        if catalog["digest"] != self.digest:
            raise PermissionError("Review the updated MCP catalog")
        selected = [t for t in catalog["tools"] if t["name"] in self.enabled]
        if len(selected) != len(self.enabled):
            raise PermissionError("Invalid MCP selection")
        return selected

    async def discover(self, context):
        token = await self.authorize(context, None)
        selected = self._approved(await inspect_mcp(self.url, token=token))
        if await self.authorize(context, None) != token:
            raise PermissionError("Credentials changed")
        return tuple(ToolDefinition(self.prefix + t["name"], t["description"], t["input_schema"])
                     for t in selected)

    async def call_tool(self, name, arguments, context, *, idempotency_key=None):
        remote = name.removeprefix(self.prefix)
        if not name.startswith(self.prefix) or remote not in self.enabled:
            raise PermissionError("MCP tool has no approval")
        token = await self.authorize(context, remote)
        async with _connect(self.url, token) as session:
            self._approved(await _catalog(session, self.url, token))
            if await self.authorize(context, remote) != token:
                raise PermissionError("Credentials changed")
            meta = {"idempotencyKey": idempotency_key} if idempotency_key is not None else None
            result = await session.call_tool(remote, dict(arguments), meta=meta)
            output = result.model_dump(by_alias=True, mode="json", exclude_none=True)
            if token and token in _json(output):
                raise ValueError("MCP returned credentials")
        if await self.authorize(context, remote) != token:
            raise PermissionError("Credentials changed")
        return output
