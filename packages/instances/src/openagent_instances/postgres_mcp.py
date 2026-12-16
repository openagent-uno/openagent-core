"""Host-selected logical instances with signed-in MCP management and revocable tools."""

from __future__ import annotations

import asyncio
import hashlib
import hmac
import json
import os
import re
from uuid import uuid4

from aiohttp import web
from cryptography.hazmat.primitives.ciphers.aead import AESGCM
import sqlalchemy as sa

from openagent_core.capabilities import ToolDefinition
from .mcp import ApprovedMCP, inspect_mcp


_metadata = sa.MetaData()
_entries = sa.Table(
    "openagent_mcp_installations", _metadata,
    sa.Column("instance", sa.String(512), primary_key=True),
    sa.Column("id", sa.String(32), primary_key=True),
    sa.Column("name", sa.String(60), nullable=False),
    sa.Column("url", sa.String(2000), nullable=False),
    sa.Column("tools", sa.JSON, nullable=False),
    sa.Column("digest", sa.String(128), nullable=False),
    sa.Column("credential", sa.LargeBinary, nullable=True),
    sa.UniqueConstraint("instance", "name"),
)
_ID = re.compile("[a-f0-9]{32}")


def _instance(key: str) -> str:
    if not isinstance(key, str) or not key.strip() or len(key) > 512 or "\x00" in key:
        raise PermissionError("An authorized instance is required")
    return key


def _public_tools(tools):
    return [{"name": t["name"], "description": t.get("description", "")} for t in tools]


def _item(row):
    return dict(id=row["id"], revision=row["id"], name=row["name"], url=row["url"],
                enabled_tools=[t["name"] for t in row["tools"]], tools=_public_tools(row["tools"]))


def _tool_name(ident, name):
    # Include an installation nonce even when the replacement has an identical schema.
    suffix = hashlib.sha256(name.encode()).hexdigest()[:10]
    return "mcp_" + ident[:16] + "_" + re.sub("[^a-zA-Z0-9_-]", "_", name)[:32] + "_" + suffix


def _aad(row):
    return json.dumps([row["instance"], row["id"], row["url"], row["digest"],
                       [t["name"] for t in row["tools"]]], separators=(",", ":")).encode()


class PostgresMCPRegistry:
    """One stateless catalog source over a host's existing SQLAlchemy engine.

    resolve(context) must produce the current authorized instance key for this
    exact caller and audience. Return None if this source should be hidden.
    Supply a stable 32-byte host secret independent of endpoint credentials.
    """

    def __init__(self, engine, key: bytes, *, resolve):
        if not isinstance(key, bytes) or len(key) != 32:
            raise ValueError("Expected a 32-byte encryption key")
        self._cipher = AESGCM(hmac.digest(key, b"openagent-mcp-token-v1", "sha256"))
        self.engine = engine
        self.resolve = resolve

    async def prepare(self):
        async with self.engine.begin() as connection:
            await connection.execute(sa.text("SELECT pg_advisory_xact_lock(hashtext('openagent_mcp_installations'))"))
            await connection.run_sync(_metadata.create_all)

    async def _rows(self, instance, ident=None, *, secret=False):
        query = sa.select(*(col for col in _entries.c if secret or col.name != "credential"))
        query = query.where(_entries.c.instance == _instance(instance)).order_by(_entries.c.name)
        if ident is not None:
            query = query.where(_entries.c.id == ident)
        async with self.engine.connect() as connection:
            return (await connection.execute(query)).mappings().all()

    async def list(self, instance):
        return [_item(row) for row in await self._rows(instance)]

    @staticmethod
    async def _inspect(body):
        url, token = body.get("url"), body.get("token")
        if not isinstance(url, str) or len(url) > 2000 or (
            token is not None and (not isinstance(token, str) or not re.fullmatch("[!-~]{1,2048}", token))
        ):
            raise ValueError("Invalid connection settings")
        return await inspect_mcp(url, token=token)

    @staticmethod
    async def _lock(connection, instance):
        # Also used by host deletion transactions, so an in-flight install
        # cannot commit after an erase based on an earlier consent check.
        await connection.execute(sa.text("SELECT pg_advisory_xact_lock(hashtext(:instance))"),
                                 {"instance": _instance(instance)})

    async def install(self, instance, body, *, reauthorize, reauthorize_locked=None):
        instance = _instance(instance)
        name, enabled = body.get("name"), body.get("enabled_tools")
        if (not isinstance(name, str) or not name.strip() or name != name.strip() or len(name) > 60
                or not name.isprintable() or not isinstance(enabled, list) or not 1 <= len(enabled) <= 24
                or not all(isinstance(item, str) for item in enabled) or len(set(enabled)) != len(enabled)):
            raise ValueError("Invalid installation")
        actual = await self._inspect(body)
        if actual["digest"] != body.get("digest"):
            raise web.HTTPConflict()
        selected = [t for t in actual["tools"] if t["name"] in enabled]
        if len(selected) != len(enabled):
            raise ValueError("Unknown tool")
        row = dict(instance=instance, id=uuid4().hex, name=name, url=body["url"],
                   tools=selected, digest=actual["digest"], credential=None)
        if body.get("token"):
            nonce = os.urandom(12)
            row["credential"] = nonce + self._cipher.encrypt(nonce, body["token"].encode(), _aad(row))
        if await reauthorize() != instance:
            raise PermissionError("Access changed")
        async with self.engine.begin() as connection:
            await self._lock(connection, instance)
            names = (await connection.scalars(sa.select(_entries.c.name).where(_entries.c.instance == instance))).all()
            if len(names) >= 8 or name in names:
                raise web.HTTPConflict()
            # A concurrent install or erasure can hold the advisory lock long
            # enough for this request's authorization to have been withdrawn.
            async with asyncio.timeout(5):
                current = (await reauthorize_locked(connection) if reauthorize_locked
                           else await reauthorize())
                if current != instance:
                    raise PermissionError("Access changed")
            await connection.execute(_entries.insert().values(**row))
        return _item(row)

    async def remove(self, instance, ident):
        async with self.engine.begin() as connection:
            await connection.execute(_entries.delete().where(
                _entries.c.instance == _instance(instance), _entries.c.id == ident))

    async def erase(self, instance, *, connection):
        await self._lock(connection, instance)
        await connection.execute(_entries.delete().where(_entries.c.instance == _instance(instance)))

    async def discover(self, context):
        instance = await self.resolve(context)
        if instance is None:
            return ()
        # Listing tools is local. No remote provider learns about unrelated conversations.
        rows = await self._rows(instance)
        if await self.resolve(context) != instance:
            return ()
        return tuple(
            ToolDefinition(_tool_name(row["id"], tool["name"]),
                           f'{row["name"]} / {tool["name"]}. {tool.get("description", "")}',
                           tool["input_schema"])
            for row in rows for tool in row["tools"]
        )

    async def call_tool(self, name, arguments, context, *, idempotency_key=None):
        instance = _instance(await self.resolve(context))
        matches = [(row, tool["name"]) for row in await self._rows(instance)
                   for tool in row["tools"] if _tool_name(row["id"], tool["name"]) == name]
        if len(matches) != 1:
            raise PermissionError("Installation changed")
        row, original = matches[0]

        async def authorize(active, tool):
            if tool not in (None, original) or await self.resolve(active) != instance:
                raise PermissionError("Access changed")
            current = await self._rows(instance, row["id"], secret=True)
            if not current or _aad(current[0]) != _aad(row):
                raise PermissionError("Installation changed")
            encrypted = current[0]["credential"]
            if encrypted is not None:
                return self._cipher.decrypt(encrypted[:12], encrypted[12:], _aad(row)).decode()
            return None

        source = ApprovedMCP(row["url"], row["digest"], [original], authorize=authorize)
        return await source.call_tool(original, arguments, context, idempotency_key=idempotency_key)


def mount_mcp_routes(app, prefix, registry, *, authorize, authorize_locked=None):
    """Mount bounded management routes. The host authenticates the exact operation,
    SHA-256 of raw body bytes and optional installation ID, and resolves its instance.
    If the authorizer queries the same SQL pool, provide authorize_locked with
    the same signature plus the active connection as its last argument.
    """
    def handler(operation):
        async def request_handler(request):
            try:
                ident = request.match_info.get("ident")
                if (ident and not _ID.fullmatch(ident)) or request.query_string:
                    raise ValueError
                raw = bytearray()
                async for chunk in request.content.iter_chunked(16384):
                    raw.extend(chunk)
                    if len(raw) > 16384:
                        raise ValueError
                if request.method != "POST" and raw:
                    raise ValueError
                digest = hashlib.sha256(raw).hexdigest()

                async def owner():
                    return _instance(await authorize(request, operation, digest, ident))

                instance = await owner()
                if operation == "list":
                    data = {"items": await registry.list(instance)}
                elif operation == "remove":
                    await registry.remove(instance, ident)
                    data = {"ok": True}
                else:
                    body = json.loads(raw)
                    fields = {"url", "token"}
                    if operation == "install":
                        fields.update({"name", "enabled_tools", "digest"})
                    if request.content_type != "application/json" or not isinstance(body, dict) or set(body) - fields:
                        raise ValueError
                    if operation == "inspect":
                        actual = await registry._inspect(body)
                        data = dict(tools=_public_tools(actual["tools"]), digest=actual["digest"])
                    else:
                        async def locked(connection):
                            return _instance(await authorize_locked(request, operation, digest, ident, connection))

                        data = {"item": await registry.install(
                            instance, body, reauthorize=owner,
                            reauthorize_locked=locked if authorize_locked is not None else None,
                        )}
                if await owner() != instance:
                    raise PermissionError
                return web.json_response(data, headers={"Cache-Control": "no-store"})
            except PermissionError:
                return web.json_response({"error": "access_denied"}, status=403)
            except web.HTTPConflict:
                return web.json_response({"error": "mcp_conflict"}, status=409)
            except web.HTTPException:
                raise
            except (ValueError, TypeError, RecursionError):
                return web.json_response({"error": "invalid_request"}, status=400)
            except Exception:
                # Provider and database diagnostics may contain private headers or bodies.
                return web.json_response({"error": "mcp_unavailable"}, status=502)
        return request_handler

    app.router.add_get(prefix, handler("list"), allow_head=False)
    app.router.add_post(prefix + "/inspect", handler("inspect"))
    app.router.add_post(prefix, handler("install"))
    app.router.add_delete(prefix + "/{ident}", handler("remove"))
