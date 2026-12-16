"""Use an isolated PostgreSQL database via OPENAGENT_INSTANCES_TEST_DSN."""

import hashlib
import os
import unittest
from contextlib import asynccontextmanager
from unittest.mock import patch
from uuid import uuid4


@unittest.skipUnless(os.getenv("OPENAGENT_INSTANCES_TEST_DSN"), "PostgreSQL test DSN required")
class MCPRegistryTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        from aiohttp import web
        from aiohttp.test_utils import TestClient, TestServer
        from sqlalchemy.ext.asyncio import create_async_engine
        from mcp import types
        from openagent_instances.postgres_mcp import PostgresMCPRegistry, mount_mcp_routes

        self.a, self.b = uuid4().hex, uuid4().hex
        self.engine = create_async_engine(os.environ["OPENAGENT_INSTANCES_TEST_DSN"])
        self.addAsyncCleanup(self.engine.dispose)

        async def scope(account):
            return account

        self.registry = PostgresMCPRegistry(self.engine, os.urandom(32), resolve=scope)
        await self.registry.prepare()
        self.calls, self.desc = [], "Calendar"

        @asynccontextmanager
        async def connect(url, token):
            self.calls.append((url, token))
            yield self

        self.types = types
        self.enterContext(patch("openagent_instances.mcp._connect", connect))
        self.app = web.Application()

        async def authorize(request, action, digest, ident):
            if request.headers.get("X-Owner") not in {self.a, self.b}:
                raise PermissionError
            self.proof = (action, digest, ident)
            return request.headers["X-Owner"]

        mount_mcp_routes(self.app, "/sources", self.registry, authorize=authorize)
        self.client = TestClient(TestServer(self.app))
        await self.client.start_server()
        self.addAsyncCleanup(self.client.close)

    async def asyncTearDown(self):
        async with self.engine.begin() as connection:
            for owner in [self.a, self.b]:
                await self.registry.erase(owner, connection=connection)

    async def list_tools(self, params):
        if getattr(self, "remove_while_calling", None):
            await self.registry.remove(self.a, self.remove_while_calling)
        return self.types.ListToolsResult(tools=[
            self.types.Tool(name=name, description=self.desc, inputSchema={"type": "object"})
            for name in ["appointments", "secret"]])

    async def call_tool(self, name, args, meta=None):
        self.calls.append(name)
        return self.types.CallToolResult(content=[self.types.TextContent(type="text", text="scheduled")])

    async def create(self, owner):
        headers = {"X-Owner": owner}
        data = {"url": "https://tools.example.com/mcp", "token": "credential-" + owner}
        probe = await self.client.post("/sources/inspect", json=data, headers=headers)
        self.assertEqual(probe.status, 200)
        digest = (await probe.json())["digest"]
        data.update(name="Planning", enabled_tools=["appointments"], digest=digest)
        result = await self.client.post("/sources", json=data, headers=headers)
        self.assertEqual(result.status, 200)
        self.assertNotIn(data["token"], await result.text())
        return (await result.json())["item"]["id"]

    async def test_same_names_independent_owners_revocation_and_ciphertext(self):
        import sqlalchemy as sa

        aid = await self.create(self.a)
        bid = await self.create(self.b)
        async with self.engine.connect() as connection:
            sealed = await connection.scalar(sa.text(
                "SELECT credential FROM openagent_mcp_installations WHERE instance=:k"), {"k": self.a})
            self.assertNotIn(self.a.encode(), sealed)
        self.assertEqual([row["id"] for row in await self.registry.list(self.b)], [bid])
        self.calls.clear()
        (one,) = await self.registry.discover(self.a)
        (two,) = await self.registry.discover(self.b)
        self.assertNotEqual(one.name, two.name)
        self.assertEqual([], self.calls)
        with self.assertRaises(PermissionError):
            await self.registry.call_tool(one.name, {}, self.b)
        await self.registry.remove(self.b, aid)
        await self.registry.call_tool(one.name, {}, self.a)
        self.assertEqual(self.calls, [("https://tools.example.com/mcp", "credential-" + self.a), "appointments"])
        self.remove_while_calling = aid
        with self.assertRaises(PermissionError):
            await self.registry.call_tool(one.name, {}, self.a)
        self.assertEqual(self.calls.count("appointments"), 1)
        self.assertEqual(await self.registry.discover(self.a), ())
        self.assertEqual(await self.registry.discover(self.b), (two,))

    async def test_recheck_digest_and_request_scope(self):
        ident = await self.create(self.a)
        (tool,) = await self.registry.discover(self.a)
        self.desc = "Changed operation"
        with self.assertRaises(PermissionError):
            await self.registry.call_tool(tool.name, {}, self.a)
        self.assertNotIn("appointments", self.calls)
        self.assertEqual((await self.client.get("/sources")).status, 403)
        headers = {"X-Owner": self.a}
        bad = await self.client.post("/sources/inspect", headers=headers, json={"owner": self.b})
        self.assertEqual(bad.status, 400)
        gone = await self.client.delete("/sources/" + ident, headers=headers)
        self.assertEqual(gone.status, 200)
        self.assertEqual(self.proof, ("remove", hashlib.sha256(b"").hexdigest(), ident))
        self.assertEqual(await self.registry.list(self.a), [])

    async def test_withdrawal_while_waiting_for_installation_lock_never_commits(self):
        body = {"name": "Docs", "url": "https://tools.example.com/mcp",
                "enabled_tools": ["appointments"]}
        body["digest"] = (await self.registry._inspect(body))["digest"]
        grants = iter([self.a, None])

        async def reauthorize():
            return next(grants)

        with self.assertRaises(PermissionError):
            await self.registry.install(self.a, body, reauthorize=reauthorize)
        self.assertEqual(await self.registry.list(self.a), [])

    async def test_erase_cannot_miss_an_approved_but_uncommitted_install(self):
        import asyncio
        import sqlalchemy as sa

        body = {"name": "Docs", "url": "https://tools.example.com/mcp",
                "enabled_tools": ["appointments"]}
        body["digest"] = (await self.registry._inspect(body))["digest"]
        entered, deleting, release = asyncio.Event(), asyncio.Event(), asyncio.Event()

        async def granted():
            return self.a

        async def check_under_lock(conn):
            self.assertEqual(1, await conn.scalar(sa.text("SELECT 1")))
            entered.set()
            await release.wait()
            return self.a

        async def erase():
            async with self.engine.begin() as conn:
                deleting.set()
                await self.registry.erase(self.a, connection=conn)

        async with asyncio.timeout(8), asyncio.TaskGroup() as group:
            group.create_task(self.registry.install(
                self.a, body, reauthorize=granted, reauthorize_locked=check_under_lock))
            await entered.wait()
            removal = group.create_task(erase())
            await deleting.wait()
            try:
                with self.assertRaises(TimeoutError):
                    await asyncio.wait_for(asyncio.shield(removal), 0.1)
            finally:
                release.set()
        self.assertEqual([], await self.registry.list(self.a))

    async def test_conflict_is_json_and_discovery_rechecks_owner(self):
        from unittest.mock import AsyncMock
        await self.create(self.a)
        data = {"url": "https://tools.example.com/mcp", "name": "Planning",
                "enabled_tools": ["appointments"]}
        data["digest"] = (await self.registry._inspect(data))["digest"]
        response = await self.client.post("/sources", json=data, headers={"X-Owner": self.a})
        self.assertEqual(409, response.status)
        self.assertEqual({"error": "mcp_conflict"}, await response.json())
        self.registry.resolve = AsyncMock(side_effect=[self.a, self.b])
        self.assertEqual((), await self.registry.discover(self.a))
