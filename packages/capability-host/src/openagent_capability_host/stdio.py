"""Serve one capability host over the guest NDJSON protocol.

Each request is one JSON line with a string `id` and a `type`:

- `catalog` returns `{"servers": [...]}` of the manifests callable now.
- `call` runs `server`/`tool` with `args` for `principal`, forwarding the
  optional `ceiling` and `control_epoch` that the trusted gateway admitted.
- `read_resource` reads `uri` of `server` for `principal`.
- `outcome` reports what the host's at-most-once ledger knows of
  `idempotency_key` for `principal` (`absent`, `executing`, `done` with its
  result, `indeterminate`), without running anything.

A `call` may carry `idempotency_key`: a key that stays the same when the
caller presents the same call again (after a lost connection or a change of
controller). The host then runs a mutation at most once for that key and
returns the recorded result to a repeated request.
- `cancel` cancels the running request named by `target`. It has no answer.

Each answer is `{"type": "response", "id": ..., "ok": true, "result": ...}`
or `{"type": "response", "id": ..., "ok": false, "error": {"code", "message"}}`
with the host's error code. Requests run concurrently. When the input closes
every running request is cancelled. The launcher that builds the host, its
providers and its consent is owned by the operator.
"""

from __future__ import annotations

import asyncio
import json
import sys
from typing import Any

from openagent_tool_protocol import HostError

MAX_FRAME = 4 * 1024 * 1024


def _frame(rid, value=None, error=None) -> bytes:
    body: dict[str, Any] = {"type": "response", "id": rid, "ok": error is None}
    if error is None:
        body["result"] = value
    else:
        body["error"] = error
    return (json.dumps(body, separators=(",", ":"), sort_keys=True) + "\n").encode()


def _key(value):
    if value is None:
        return None
    if not isinstance(value, str) or not value or len(value) > 128:
        raise HostError("invalid_request", "Invalid idempotency key")
    return value


async def _run(host, request: dict[str, Any]) -> Any:
    kind = request.get("type")
    if kind == "catalog":
        return {"servers": await host.catalog()}
    if kind == "call":
        result = await host.call(
            request.get("server"),
            request.get("tool"),
            request.get("args"),
            principal=request.get("principal"),
            call_id=request["id"],
            idempotency_key=_key(request.get("idempotency_key")),
            ceiling=request.get("ceiling"),
            control_epoch=request.get("control_epoch"),
        )
        return result.to_wire()
    if kind == "outcome":
        key = _key(request.get("idempotency_key"))
        if key is None:
            raise HostError("invalid_request", "An idempotency key is required")
        return await host.outcome(request.get("principal"), key)
    if kind == "read_resource":
        return await host.read_resource(
            request.get("server"), request.get("uri"), principal=request.get("principal"), call_id=request["id"]
        )
    if kind == "activity":
        return await host.activity()
    raise HostError("invalid_request", "Unknown request type")


async def serve(host, reader: asyncio.StreamReader, writer) -> None:
    """Answer requests from `reader` on `writer` until the input closes."""
    running: dict[str, asyncio.Task] = {}
    lock = asyncio.Lock()

    async def send(raw: bytes) -> None:
        async with lock:
            writer.write(raw)
            await writer.drain()

    async def answer(rid: str, request: dict[str, Any]) -> None:
        try:
            raw = _frame(rid, await _run(host, request))
        except asyncio.CancelledError:
            raw = _frame(rid, error={"code": "cancelled", "message": "The request was cancelled"})
        except HostError as error:
            raw = _frame(rid, error=error.to_wire())
        except Exception:
            raw = _frame(rid, error={"code": "internal_error", "message": "The capability host failed"})
        finally:
            running.pop(rid, None)
        try:
            await send(raw)
        except (BrokenPipeError, ConnectionResetError):
            pass

    try:
        while line := await reader.readline():
            try:
                request = json.loads(line)
                rid = request["id"]
                if not isinstance(rid, str) or not rid or len(rid) > 128:
                    raise ValueError
            except (ValueError, KeyError, TypeError):
                continue
            if request.get("type") == "cancel":
                task = running.get(request.get("target"))
                if task is not None:
                    task.cancel()
                continue
            if rid in running:
                await send(_frame(rid, error={"code": "duplicate_request", "message": "The request is running"}))
                continue
            running[rid] = asyncio.create_task(answer(rid, request))
    finally:
        for task in list(running.values()):
            task.cancel()
        await asyncio.gather(*running.values(), return_exceptions=True)


async def serve_stdio(host) -> None:
    """Serve on this process's standard input and output."""
    loop = asyncio.get_running_loop()
    reader = asyncio.StreamReader(limit=MAX_FRAME)
    await loop.connect_read_pipe(lambda: asyncio.StreamReaderProtocol(reader), sys.stdin)
    transport, protocol = await loop.connect_write_pipe(asyncio.streams.FlowControlMixin, sys.stdout)
    writer = asyncio.StreamWriter(transport, protocol, reader, loop)
    try:
        await serve(host, reader, writer)
    finally:
        transport.close()
