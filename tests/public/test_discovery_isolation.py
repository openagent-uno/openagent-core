"""One capability source can neither fail nor hide the others."""
from __future__ import annotations

import asyncio
import unittest
from types import SimpleNamespace
from unittest.mock import patch

from openagent_core import CapabilityCatalog, ExecutionContext, FunctionSource, PrincipalRef, ToolDefinition
from openagent_core import capabilities
from openagent_core.capability_map import render_for_turn
from openagent_core.core import logging as events


class Policy:
    def __init__(self):
        self.denied, self.failure = set(), None

    async def authorize(self, context, action, resource, *, audience=()):
        if self.failure:
            raise self.failure
        return resource.resource_id not in self.denied


class Source(FunctionSource):
    def __init__(self, *names, failure=None, wait=None):
        async def run(arguments, context):
            return {"ok": True}
        super().__init__(tuple(ToolDefinition(name, "Read " + name, {}) for name in dict.fromkeys(names)),
                         {name: run for name in names})
        self.names, self.failure, self.wait, self.visits = names, failure, wait, 0

    async def discover(self, context):
        self.visits += 1
        if self.wait is not None:
            await self.wait()
        if self.failure is not None:
            raise self.failure
        return tuple(ToolDefinition(name, "Read " + name, {}) for name in self.names)


class DiscoveryIsolationContract(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.policy = Policy()
        self.catalog = CapabilityCatalog(self.policy)
        principal = PrincipalRef("host-a", "tenant-a", "person-a")
        self.context = ExecutionContext(principal, principal, principal, "session-a", "agent-a", (principal,))
        self.logged = []
        log = patch.object(events, "elog", lambda event, **data: self.logged.append((event, data)))
        log.start()
        self.addCleanup(log.stop)

    def add(self, name, source):
        self.catalog.register(name, source, source, target_label="Host")
        return source

    async def test_the_other_sources_stay_available_and_the_failed_one_is_named(self):
        self.add("before", Source("first"))
        self.add("broken", Source(failure=ConnectionError("https://private.invalid/token")))
        self.add("ambiguous", Source("same", "same"))
        self.add("after", Source("last"))
        tools = await self.catalog.discover(self.context)
        self.assertEqual([("before", "first"), ("after", "last")], [(tool.source_id, tool.name) for tool in tools])
        self.assertEqual(("broken", "ambiguous"), tools.failed_sources)
        self.assertEqual([("capability.discovery_failed", "broken", "ConnectionError"),
                          ("capability.discovery_failed", "ambiguous", "ValueError")],
                         [(event, data["source_id"], data["error_type"]) for event, data in self.logged])
        self.assertNotIn("private.invalid", repr(self.logged))
        self.assertIn("before", await render_for_turn(SimpleNamespace(capabilities=self.catalog), self.context))

    async def test_a_source_addressed_by_name_reports_its_own_error(self):
        self.add("broken", Source(failure=ConnectionError("down")))
        with self.assertRaises(ConnectionError):
            await self.catalog.discover(self.context, source_id="broken")

    async def test_sources_are_read_together_and_a_slow_one_is_left_behind(self):
        started, both = [], asyncio.Event()

        async def meet():
            started.append(1)
            if len(started) == 2:
                both.set()
            await both.wait()
        self.add("a", Source("one", wait=meet))
        self.add("b", Source("two", wait=meet))
        async with asyncio.timeout(5):
            self.assertEqual(2, len(await self.catalog.discover(self.context)))
        self.add("slow", Source("never", wait=asyncio.Event().wait))
        with patch.object(capabilities, "_SOURCE_DISCOVERY_SECONDS", .05):
            tools = await self.catalog.discover(self.context)
        self.assertEqual((2, ("slow",)), (len(tools), tools.failed_sources))

    async def test_a_denied_source_is_neither_read_nor_named(self):
        hidden = self.add("hidden", Source(failure=ConnectionError("down")))
        self.policy.denied.add("hidden")
        tools = await self.catalog.discover(self.context)
        self.assertEqual(((), (), 0), (tuple(tools), tools.failed_sources, hidden.visits))

    async def test_no_decision_of_the_host_is_not_an_empty_catalog(self):
        self.add("a", Source("one"))
        self.policy.failure = PermissionError("authority unavailable")
        with self.assertRaises(PermissionError):
            await self.catalog.discover(self.context)
        self.assertEqual("", await render_for_turn(SimpleNamespace(capabilities=self.catalog), self.context))
        self.assertEqual("capability.map_unavailable", self.logged[-1][0])

    async def test_work_on_one_source_does_not_visit_the_others(self):
        wanted, other = self.add("wanted", Source("read")), self.add("other", Source("else"))
        reference = (await self.catalog.discover(self.context, source_id="wanted"))[0].tool_ref
        self.assertEqual("wanted", self.catalog.reference_source(reference))
        self.assertEqual("read", (await self.catalog.discover_reference(reference, self.context)).name)
        self.assertEqual(reference, await self.catalog.resolve_tool_ref("wanted", "read", self.context))
        self.assertEqual((3, 0), (wanted.visits, other.visits))
        self.assertIsNone(await self.catalog.discover_reference("unknown", self.context))
        self.policy.denied.add("wanted")
        self.assertIsNone(await self.catalog.discover_reference(reference, self.context))


if __name__ == "__main__":
    unittest.main()
