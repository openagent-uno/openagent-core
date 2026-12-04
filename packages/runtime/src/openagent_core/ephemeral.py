"""Bounded, tool-enabled inference with caller-owned context and no runtime store."""
from __future__ import annotations

import asyncio
import hashlib
import json
import math
from contextvars import ContextVar
import logging
import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from types import MappingProxyType
from typing import Any, Protocol
from urllib.parse import urlsplit

from .capabilities import ToolDefinition
from .contracts import PrincipalRef, canonical_json
from .inference import InferenceRequest
from .mcp.scoped_http import ScopedHttpMcpSource


_MAX_BYTES = 1024 * 1024
_TOKEN_COUNTS = ("prompt_tokens", "completion_tokens", "total_tokens")
_NAME = re.compile(r"[A-Za-z0-9_-]{1,64}")


# The MCP SDK logs decoded SSE records at DEBUG and raw invalid replies at WARNING.
# Keep severity and origin available to operators, while protecting this turn only.
_private_io = ContextVar("openagent_ephemeral_private_io", default=False)


class _PrivateTransportFilter(logging.Filter):
    def filter(self, record):
        if _private_io.get():
            record.msg = "Ephemeral transport activity"
            record.args = ()
            record.exc_info = record.exc_text = record.stack_info = None
        return True


_transport_filter = _PrivateTransportFilter()


def _arm_private_transport_logs():
    # Exact SDK / wire loggers. The same filter is registered only once.
    for name in ("mcp.client.streamable_http", "mcp.shared.session", "client", "httpx",
                 "httpcore.connection", "httpcore.http11", "httpcore.http2",
                 "httpcore.proxy", "httpcore.socks"):
        logging.getLogger(name).addFilter(_transport_filter)


class EphemeralTurnError(Exception):
    """Payload-free failure. Reconcile a supplied call key with its tool owner."""

    def __init__(self, reason: str, *, call_key: str | None = None):
        super().__init__(reason)
        self.reason = reason
        self.call_key = call_key


def _encode(value: Any, limit: int = _MAX_BYTES) -> str:
    try:
        encoded = canonical_json(value)
        if len(encoded.encode("utf-8")) <= limit:
            return encoded
    except (TypeError, ValueError, RecursionError, OverflowError):
        pass
    raise EphemeralTurnError("invalid_or_oversized_payload")


@dataclass(frozen=True, slots=True)
class EphemeralTurnContext:
    """Trusted caller identity and operation key. Neither creates a session."""

    operation_id: str
    authority: PrincipalRef
    scopes: tuple[str, ...] = ()

    def __post_init__(self):
        if not isinstance(self.operation_id, str) or not 0 < len(self.operation_id) <= 256:
            raise ValueError("A bounded operation ID is required")
        if not isinstance(self.authority, PrincipalRef) or not isinstance(self.scopes, tuple):
            raise ValueError("A verified principal and immutable scopes are required")
        if len(self.scopes) > 64 or any(not isinstance(s, str) or not 0 < len(s) <= 256 for s in self.scopes):
            raise ValueError("Invalid authority scopes")

    def call_key(self, ordinal: int) -> str:
        """A stable slot within the operation. The receiver binds it to name and arguments."""
        if type(ordinal) is not int or ordinal < 1:
            raise ValueError("Tool call ordinals start at one")
        binding = [self.authority.key, self.operation_id, ordinal]
        return hashlib.sha256(canonical_json(binding).encode()).hexdigest()


@dataclass(frozen=True, slots=True)
class EphemeralTurnRequest:
    messages: tuple[Mapping[str, str], ...] = field(repr=False)
    instructions: str = field(default="", repr=False)
    allowed_tools: tuple[str, ...] = ()
    max_tool_calls: int = 4
    timeout_seconds: float = 30

    def __post_init__(self):
        InferenceRequest(self.messages, self.instructions)
        if len(self.messages) > 128:
            raise ValueError("Too many input messages")
        if not isinstance(self.allowed_tools, tuple) or len(self.allowed_tools) > 64:
            raise ValueError("An immutable bounded tool allowlist is required")
        if any(not isinstance(n, str) or not _NAME.fullmatch(n) for n in self.allowed_tools):
            raise ValueError("Invalid allowed tool name")
        if len(set(self.allowed_tools)) != len(self.allowed_tools):
            raise ValueError("Duplicate allowed tool")
        if type(self.max_tool_calls) is not int or not 0 <= self.max_tool_calls <= 32:
            raise ValueError("Tool limit must be between zero and 32")
        if not isinstance(self.timeout_seconds, (int, float)) or not math.isfinite(self.timeout_seconds) or not 0 < self.timeout_seconds <= 300:
            raise ValueError("Timeout must be positive and at most 300 seconds")


class EphemeralProviderReply(dict[str, Any]):
    """An assistant message with out-of-band, provider-reported token counters."""

    __slots__ = ("usage",)

    def __init__(self, message: Mapping[str, Any], *, usage: Mapping[str, Any] | None = None):
        super().__init__(message)
        counts = {}
        if isinstance(usage, Mapping):
            for key in _TOKEN_COUNTS:
                value = usage.get(key)
                if type(value) is int and value >= 0:
                    counts[key] = value
        self.usage: Mapping[str, int] = MappingProxyType(counts)


@dataclass(frozen=True, slots=True)
class EphemeralTurnResult:
    text: str = field(repr=False)
    tool_calls: int
    prompt_tokens: int | None = None
    completion_tokens: int | None = None
    total_tokens: int | None = None

    @property
    def usage(self) -> dict[str, int]:
        return {key: value for key in _TOKEN_COUNTS if (value := getattr(self, key)) is not None}


class EphemeralToolPort(Protocol):
    """The host authorizes catalog access and each invocation under the current grant."""

    async def discover(self, context: EphemeralTurnContext) -> tuple[ToolDefinition, ...]: ...
    async def invoke(self, context: EphemeralTurnContext, name: str, arguments: dict, call_key: str) -> Any: ...


class EphemeralTurnProvider(Protocol):
    """Return one chat-completions assistant message using only the supplied in-memory history."""

    async def reply(self, context: EphemeralTurnContext, messages: list[dict],
                    tools: tuple[ToolDefinition, ...]) -> Mapping[str, Any]: ...


class ScopedMcpTurnTools:
    """Use a trusted MCP endpoint with fresh grants for discovery and for each tool call."""

    def __init__(self, source: ScopedHttpMcpSource):
        self.source = source

    async def discover(self, context: EphemeralTurnContext) -> tuple[ToolDefinition, ...]:
        return await self.source.discover(context)

    async def invoke(self, context: EphemeralTurnContext, name: str, arguments: dict, call_key: str) -> Any:
        result = await self.source.call_tool(name, arguments, context, idempotency_key=call_key)
        # MCP result metadata belongs to the client and may carry private view data.
        return {key: value for key, value in result.items() if key in {"content", "structuredContent", "isError"}}


def _wire_tools(tools: tuple[ToolDefinition, ...]) -> list[dict]:
    return [{"type": "function", "function": {
        "name": t.name, "description": t.description, "parameters": t.input_schema,
    }} for t in tools]


class OpenAIChatTurnProvider:
    """An explicit chat-completions endpoint. Sends store=false with no continuity handles."""

    def __init__(self, endpoint: str, model: str, *, bearer: str = ""):
        url = urlsplit(endpoint)
        if url.scheme not in {"https", "http"} or not url.hostname or url.username or url.password or url.query or url.fragment:
            raise ValueError("A trusted chat completions endpoint is required")
        if not isinstance(model, str) or not model.strip():
            raise ValueError("A model is required")
        self.endpoint, self.model, self._bearer = endpoint, model, bearer

    async def reply(self, context: EphemeralTurnContext, messages: list[dict],
                    tools: tuple[ToolDefinition, ...]) -> Mapping[str, Any]:
        import httpx

        body = {"model": self.model, "messages": messages, "store": False, "stream": False}
        if tools:
            body["tools"] = _wire_tools(tools)
        headers = {"Accept-Encoding": "identity"}
        if self._bearer:
            headers["Authorization"] = "Bearer " + self._bearer
        # A fresh client sends no cookie from another step, tenant or turn.
        async with httpx.AsyncClient(trust_env=False, follow_redirects=False, timeout=None) as client:
            async with client.stream("POST", self.endpoint, headers=headers, json=body) as response:
                if response.status_code != 200:
                    raise EphemeralTurnError("provider_request_failed")
                encoded = bytearray()
                async for chunk in response.aiter_bytes(chunk_size=65536):
                    if len(encoded) + len(chunk) > _MAX_BYTES:
                        raise EphemeralTurnError("provider_response_too_large")
                    encoded.extend(chunk)
        data = json.loads(encoded)
        choices = data["choices"]
        if len(choices) != 1 or choices[0].get("finish_reason") not in {"stop", "tool_calls"}:
            raise EphemeralTurnError("incomplete_provider_response")
        message = choices[0]["message"]
        if not isinstance(message, Mapping):
            raise EphemeralTurnError("invalid_provider_message")
        return EphemeralProviderReply(message, usage=data.get("usage"))


def _prepare_calls(calls: list, definitions: dict[str, ToolDefinition], used_ids: set[str]):
    from jsonschema.validators import validator_for
    from referencing import Registry

    resolved = []
    for item in calls:
        if not isinstance(item, dict) or item.get("type") != "function":
            raise EphemeralTurnError("invalid_tool_call")
        fn, ident = item.get("function"), item.get("id")
        if not isinstance(fn, dict) or not isinstance(ident, str) or not 0 < len(ident) <= 256 or ident in used_ids:
            raise EphemeralTurnError("invalid_tool_call")
        name = fn.get("name")
        if not isinstance(name, str) or name not in definitions:
            raise EphemeralTurnError("tool_not_allowed")
        try:
            raw = fn["arguments"]
            arguments = json.loads(raw) if isinstance(raw, str) else None
            if not isinstance(arguments, dict):
                raise ValueError
            schema = definitions[name].input_schema
            # An unregistered remote reference is rejected without network access.
            validator_for(schema)(schema, registry=Registry()).validate(arguments)
            original = _encode(arguments)
        except Exception:
            raise EphemeralTurnError("invalid_tool_arguments") from None
        used_ids.add(ident)
        resolved.append((ident, name, arguments, original))
    return resolved


class EphemeralToolTurn:
    """One bounded turn. No Runtime, database, journal, vault, provider session or automatic replay."""

    def __init__(self, provider: EphemeralTurnProvider, tools: EphemeralToolPort):
        self.provider, self.tools = provider, tools

    async def run(self, request: EphemeralTurnRequest, context: EphemeralTurnContext) -> EphemeralTurnResult:
        if not isinstance(context, EphemeralTurnContext) or not isinstance(request, EphemeralTurnRequest):
            raise ValueError("An ephemeral request and verified operation context are required")
        outstanding = []
        _arm_private_transport_logs()
        privacy = _private_io.set(True)
        try:
            async with asyncio.timeout(request.timeout_seconds):
                return await self._run(request, context, outstanding)
        except TimeoutError:
            if outstanding:
                raise EphemeralTurnError("tool_outcome_unavailable", call_key=outstanding[0]) from None
            raise EphemeralTurnError("turn_timeout") from None
        except PermissionError:
            raise EphemeralTurnError("authorization_refused") from None
        except EphemeralTurnError:
            raise
        except Exception:
            raise EphemeralTurnError("turn_failed") from None
        finally:
            _private_io.reset(privacy)

    async def _run(self, request, context, outstanding):
        messages = json.loads(_encode([dict(message) for message in request.messages]))
        # Validate the snapshot as callers may retain their original mutable mappings.
        InferenceRequest(tuple(messages), request.instructions)
        if request.instructions:
            messages.insert(0, {"role": "system", "content": request.instructions})
        _encode(messages)
        definitions = {}
        if request.allowed_tools and request.max_tool_calls:
            for item in await self.tools.discover(context):
                if item.name in request.allowed_tools:
                    if item.name in definitions:
                        raise EphemeralTurnError("ambiguous_tool")
                    definitions[item.name] = item
            if set(request.allowed_tools) != set(definitions):
                raise EphemeralTurnError("tool_unavailable")
        catalog = tuple(definitions.values())
        _encode(_wire_tools(catalog))
        used_ids = set()
        consumed = 0
        totals: dict[str, int] | None = None
        while True:
            step = await self.provider.reply(context, messages, catalog if consumed < request.max_tool_calls else ())
            # Totals are authoritative only for counters supplied by every model request.
            if not isinstance(step, Mapping):
                raise EphemeralTurnError("invalid_provider_message")
            counts = step.usage if isinstance(step, EphemeralProviderReply) else {}
            totals = (dict(counts) if totals is None else
                      {key: value + counts[key] for key, value in totals.items() if key in counts})
            step = json.loads(_encode(dict(step)))
            if not isinstance(step, dict) or step.get("role") != "assistant":
                raise EphemeralTurnError("invalid_provider_message")
            content, calls = step.get("content"), step.get("tool_calls", [])
            if (content is not None and not isinstance(content, str)) or not isinstance(calls, list):
                raise EphemeralTurnError("invalid_provider_message")
            if not calls:
                if not content or not content.strip():
                    raise EphemeralTurnError("empty_provider_message")
                return EphemeralTurnResult(content, consumed, **totals)
            if len(calls) > request.max_tool_calls - consumed:
                raise EphemeralTurnError("tool_budget_exhausted")
            pending = _prepare_calls(calls, definitions, used_ids)
            messages.append({"role": "assistant", "content": content, "tool_calls": [
                {"id": ident, "type": "function", "function": {"name": name, "arguments": original}}
                for ident, name, _, original in pending
            ]})
            for ident, name, arguments, _ in pending:
                consumed += 1
                key = context.call_key(consumed)
                outstanding.append(key)
                try:
                    result = await self.tools.invoke(context, name, arguments, key)
                    encoded = _encode(result)
                except asyncio.CancelledError:
                    raise
                except Exception:
                    raise EphemeralTurnError("tool_outcome_unavailable", call_key=key) from None
                outstanding.clear()
                messages.append({"role": "tool", "tool_call_id": ident, "content": encoded})
            _encode(messages)
