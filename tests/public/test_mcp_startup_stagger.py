"""The cold-start pause between subprocess MCP spawns follows only a spawn that did not settle.

A server that answered the handshake and listed its tools has finished
bootstrapping, so the next one starts at once. A spawn that failed, timed out
or came up without a catalog may still be working the disk, so the next one
waits ``_STARTUP_STAGGER_SECONDS``. The tests read the order of pauses and
spawns, not wall time.
"""
from __future__ import annotations

import unittest

from openagent_core.mcp import pool as pool_module
from openagent_core.mcp.pool import MCPPool, _ServerSpec


class _Toolkit:
    def __init__(self, name: str, *, tools: int = 1, fails: bool = False) -> None:
        self.name = name
        self.tool_name_prefix = name
        self.fails = fails
        self.tools = tools
        self.functions: dict[str, object] = {}

    async def __aenter__(self):
        if self.fails:
            raise RuntimeError("handshake failed")
        self.functions = {f"{self.name}_tool_{i}": object() for i in range(self.tools)}
        return self

    async def __aexit__(self, exc_type, exc, tb) -> None:
        return None


class StartupStaggerTests(unittest.IsolatedAsyncioTestCase):
    async def _connect(self, toolkits: list[_Toolkit], *, in_process: frozenset[str] = frozenset()) -> list[str]:
        """Connect a pool over *toolkits* and return the pauses and spawns in order."""
        order: list[str] = []
        by_name = {toolkit.name: toolkit for toolkit in toolkits}
        pool = MCPPool([_ServerSpec(name=toolkit.name, command=["/bin/true"]) for toolkit in toolkits])

        async def build(spec):
            order.append(spec.name)
            return await pool._safe_enter(by_name[spec.name], spec)

        pool._build_and_enter_toolkit = build
        real_sleep = pool_module.asyncio.sleep

        async def sleep(seconds, *args, **kwargs):
            if seconds == pool_module._STARTUP_STAGGER_SECONDS:
                order.append("pause")
                return await real_sleep(0)
            return await real_sleep(seconds, *args, **kwargs)

        saved = pool_module._STARTUP_STAGGER_SECONDS
        # A value no other wait of the pool uses, so the pause is recognised.
        pool_module._STARTUP_STAGGER_SECONDS = 0.123456
        self.addCleanup(setattr, pool_module, "_STARTUP_STAGGER_SECONDS", saved)

        class _Asyncio:
            def __getattr__(self, name):
                return sleep if name == "sleep" else getattr(_asyncio, name)

        _asyncio = pool_module.asyncio
        pool_module.asyncio = _Asyncio()
        try:
            await pool.connect_all()
        finally:
            pool_module.asyncio = _asyncio
        self.addAsyncCleanup(pool.close_all)
        self.pool = pool
        return order

    async def test_servers_that_settle_start_one_after_the_other_without_a_pause(self):
        order = await self._connect([_Toolkit("a"), _Toolkit("b", tools=2), _Toolkit("c")])
        self.assertEqual(order, ["a", "b", "c"])
        self.assertEqual(self.pool.server_summary(), {"a": 1, "b": 2, "c": 1})

    async def test_the_spawn_after_a_failed_one_waits(self):
        order = await self._connect([_Toolkit("a"), _Toolkit("bad", fails=True), _Toolkit("c"), _Toolkit("d")])
        self.assertEqual(order, ["a", "bad", "pause", "c", "d"])
        self.assertEqual(self.pool.server_summary(), {"a": 1, "bad": 0, "c": 1, "d": 1})

    async def test_every_spawn_after_a_failed_one_waits_while_failures_last(self):
        order = await self._connect([_Toolkit("x", fails=True), _Toolkit("y", fails=True), _Toolkit("z")])
        self.assertEqual(order, ["x", "pause", "y", "pause", "z"])

    async def test_a_server_that_came_up_without_tools_is_not_settled(self):
        saved = pool_module._DORMANT_RECOVERY_ATTEMPTS
        pool_module._DORMANT_RECOVERY_ATTEMPTS = 0
        self.addCleanup(setattr, pool_module, "_DORMANT_RECOVERY_ATTEMPTS", saved)
        order = await self._connect([_Toolkit("empty", tools=0), _Toolkit("b")])
        self.assertEqual(order, ["empty", "pause", "b"])

    async def test_a_single_server_and_a_first_failure_start_without_a_pause(self):
        self.assertEqual(await self._connect([_Toolkit("only")]), ["only"])
        self.assertEqual(await self._connect([_Toolkit("bad", fails=True)]), ["bad"])


if __name__ == "__main__":
    unittest.main()
