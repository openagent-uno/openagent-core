"""Optional HTTP transport for private decisions in an active capability call."""
from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from dataclasses import asdict, dataclass, field
import json
import re

from aiohttp import web
from openagent_core import (
    CapabilityDecision, CapabilityDecisionHost, CapabilityDecisionRequest, CapabilityDecisionResponse,
    CapabilityDecisionUnavailable, Runtime, authorize_live_capability_decision,
)
from openagent_core.runtime import current_runtime


_PRIVATE = {"Cache-Control": "private, no-store, no-transform"}
_RUN_ID = re.compile(r"[^/\\?#\x00]{1,300}")
_REQUEST_ID = re.compile(r"[A-Za-z0-9_-]{32}")


def _unique_fields(pairs):
    fields = dict(pairs)
    if len(fields) != len(pairs):
        raise ValueError("Duplicate decision fields")
    return fields


def _decision_json(value):
    return json.loads(value, object_pairs_hook=_unique_fields)


@dataclass(slots=True)
class _Access:
    response: CapabilityDecisionResponse | None
    authorized: asyncio.Future[None]

    def withdraw(self) -> None:
        if not self.authorized.done():
            self.authorized.set_exception(LookupError("Capability decision is no longer pending"))


@dataclass(slots=True)
class _Pending:
    request: CapabilityDecisionRequest
    accesses: asyncio.Queue[_Access] = field(default_factory=lambda: asyncio.Queue(maxsize=8))

    async def access(self, response: CapabilityDecisionResponse | None = None) -> None:
        signal = asyncio.get_running_loop().create_future()
        try:
            self.accesses.put_nowait(_Access(response, signal))
        except asyncio.QueueFull:
            raise web.HTTPTooManyRequests() from None
        await signal


class CapabilityDecisionGateway:
    """A single Gateway worker owns discovery, display and answers for its live prompts."""

    def __init__(self) -> None:
        self._runtime: Runtime | None = None
        self._pending: dict[tuple[str, str], _Pending] = {}

    async def wait_for_decision(self, request: CapabilityDecisionRequest) -> CapabilityDecisionResponse:
        key = (request.run_id, request.request_id)
        if self._runtime is None or current_runtime() is not self._runtime or key in self._pending:
            raise CapabilityDecisionUnavailable()
        pending = _Pending(request)
        self._pending[key] = pending
        active = None
        try:
            while True:
                active = await pending.accesses.get()
                if active.authorized.cancelled():
                    continue
                await authorize_live_capability_decision(request, self)
                if active.authorized.cancelled():
                    continue
                response = active.response
                active.authorized.set_result(None)
                if response is not None:
                    return response
        finally:
            self._pending.pop(key)
            if active is not None:
                active.withdraw()
            while not pending.accesses.empty():
                pending.accesses.get_nowait().withdraw()

    def install(self, app, runtime, resolve_context, *, prefix):
        registry = runtime.services.registry
        if self._runtime is not None or registry.has(CapabilityDecisionHost):
            raise ValueError("The gateway requires its own capability decision host binding")
        registry.bind(CapabilityDecisionHost, self)
        self._runtime = runtime
        route = prefix + "/{run_id}/capability-decisions"

        @asynccontextmanager
        async def viewer(request):
            run_id = request.match_info["run_id"]
            if not _RUN_ID.fullmatch(run_id) or request.query:
                raise ValueError("Invalid capability decision scope")
            async with resolve_context(request, "tool.decide", run_id, None) as context:
                record = await runtime.get_run(run_id, context)
                if (context.session_id != record.session_id or context.author != context.initiator
                        or context.initiator.kind != "user" or context.deferred):
                    raise PermissionError("Capability decision recipient scope mismatch")
                yield run_id, context

        def visible(pending, context):
            request = pending.request
            return request.recipient == context.initiator and request.session_id == context.session_id

        def still_owned(pending):
            current = runtime.services.registry
            request = pending.request
            if (current.owner(CapabilityDecisionHost) != "host" or current.optional(CapabilityDecisionHost) is not self
                    or self._pending.get((request.run_id, request.request_id)) is not pending):
                raise LookupError("Capability decision is no longer pending")

        async def authorize(pending, context):
            if not visible(pending, context):
                raise LookupError("Capability decision is unavailable")
            still_owned(pending)
            request = pending.request
            await runtime.authorize(context, "tool.decide", request.tool_resource, audience=(request.recipient,))
            still_owned(pending)

        def exact(request, run_id):
            request_id = request.match_info["request_id"]
            if not _REQUEST_ID.fullmatch(request_id):
                raise ValueError("Invalid capability decision identifier")
            pending = self._pending.get((run_id, request_id))
            if pending is None:
                raise LookupError("Capability decision is no longer pending")
            return pending

        async def discover(request):
            async with viewer(request) as (run_id, context):
                request_ids = []
                for (owner, request_id), pending in tuple(self._pending.items()):
                    if owner != run_id or not visible(pending, context):
                        continue
                    try:
                        await authorize(pending, context)
                        await pending.access()
                        still_owned(pending)
                    except (PermissionError, LookupError):
                        continue
                    request_ids.append(request_id)
                return web.json_response({"request_ids": request_ids}, headers=_PRIVATE)

        async def read(request):
            async with viewer(request) as (run_id, context):
                pending = exact(request, run_id)
                await authorize(pending, context)
                await pending.access()
                still_owned(pending)
                prompt = pending.request.prompt
                return web.json_response({
                    "request_id": pending.request.request_id,
                    "message": prompt.message,
                    "question": prompt.question,
                    "options": [asdict(option) for option in prompt.options],
                    "expires_at": prompt.expires_at.isoformat(),
                }, headers=_PRIVATE)

        async def decide(request):
            async with viewer(request) as (run_id, context):
                if request.content_type != "application/json":
                    raise web.HTTPUnsupportedMediaType()
                body = await request.json(loads=_decision_json)
                if (type(body) is not dict or set(body) not in ({"action"}, {"action", "option_index"})
                        or ("option_index" in body) != (body.get("action") == "accept")):
                    raise ValueError("Invalid capability decision fields")
                decision = CapabilityDecision(body["action"], body.get("option_index"))
                pending = exact(request, run_id)
                await authorize(pending, context)
                pending.request.prompt.validate_decision(decision)
                await pending.access(CapabilityDecisionResponse(pending.request.request_id, context.author, decision))
                return web.Response(status=204, headers=_PRIVATE)

        async def private_headers(request, response):
            if request.match_info.handler in (discover, read, decide):
                response.headers.update(_PRIVATE)

        app.router.add_get(route, discover, allow_head=False)
        app.router.add_get(route + "/{request_id}", read, allow_head=False)
        app.router.add_post(route + "/{request_id}", decide)
        app.on_response_prepare.append(private_headers)
