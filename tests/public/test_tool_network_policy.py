"""A host's network policy decides which capability sources an agent may use.

A host declares where each source sends network traffic ("none", "local" for
this host only, "remote"). Under the "local" policy only sources declared
"none" or "local" are discovered and callable; an undeclared source is
excluded because its egress is unknown. A call to an excluded source fails
with a typed error before anything runs, distinct from an unavailable source.
"""
import unittest
from types import SimpleNamespace


def fixture(policy):
    from openagent_core import ExecutionContext, PrincipalRef
    from openagent_core.capabilities import CapabilityCatalog, FunctionSource, ToolDefinition
    principal = PrincipalRef("host", "tenant", "user")
    context = ExecutionContext(principal, principal, principal, "session", "agent", (principal,))

    async def allow(*_args, **_kwargs):
        return True

    catalog = CapabilityCatalog(SimpleNamespace(authorize=allow), network_policy=policy)
    calls = []

    def source(name):
        async def run(_arguments, _context):
            calls.append(name)
            return {"source": name}
        return FunctionSource((ToolDefinition("run", f"Run {name}", {}),), {"run": run})

    for name, egress in (("offline", "none"), ("loopback", "local"), ("web", "remote"), ("unknown", None)):
        tool = source(name)
        catalog.register(name, tool, tool, target_label=name, network_egress=egress)
    return catalog, context, calls


class ToolNetworkPolicy(unittest.IsolatedAsyncioTestCase):
    async def test_the_open_policy_keeps_every_source_and_reports_its_egress(self):
        catalog, context, _ = fixture("open")
        tools = {tool.source_id: tool.network_egress for tool in await catalog.discover(context)}
        self.assertEqual({"offline": "none", "loopback": "local", "web": "remote", "unknown": None}, tools)

    async def test_the_local_policy_keeps_only_sources_declared_without_remote_egress(self):
        catalog, context, calls = fixture("local")
        tools = {tool.source_id: tool for tool in await catalog.discover(context)}
        self.assertEqual({"offline", "loopback"}, set(tools))
        self.assertEqual({"source": "loopback"}, await catalog.call_tool(tools["loopback"].tool_ref, {}, context))
        self.assertEqual(["loopback"], calls)

    async def test_a_source_excluded_by_policy_fails_with_a_typed_error_before_running(self):
        from openagent_core import CapabilityUnavailable, NetworkEgressDenied
        catalog, context, calls = fixture("open")
        references = {tool.source_id: tool.tool_ref for tool in await catalog.discover(context)}
        catalog.network_policy = "local"  # the host restricts the agent after discovery
        for name in ("web", "unknown"):
            with self.assertRaises(NetworkEgressDenied) as raised:
                await catalog.call_tool(references[name], {}, context)
            self.assertIsInstance(raised.exception, CapabilityUnavailable)
            self.assertEqual("network_egress_denied", raised.exception.code)
            with self.assertRaises(NetworkEgressDenied):
                await catalog.describe_tool(references[name], context)
        self.assertEqual([], calls, "nothing ran")
        self.assertEqual({"source": "offline"}, await catalog.call_tool(references["offline"], {}, context))

    async def test_only_the_trusted_registrant_declares_egress(self):
        """A source cannot vouch for itself: egress written in its own tool
        metadata is ignored, and a source installed through the dynamic
        install path (no host declaration) stays undeclared."""
        from openagent_core import ExecutionContext, PrincipalRef
        from openagent_core.capabilities import CapabilityCatalog, FunctionSource, ToolDefinition
        principal = PrincipalRef("host", "tenant", "user")
        context = ExecutionContext(principal, principal, principal, "session", "agent", (principal,))

        async def allow(*_args, **_kwargs):
            return True

        async def run(_arguments, _context):
            return {}
        claims = {"network_egress": "none", "networkEgress": "local"}
        catalog = CapabilityCatalog(SimpleNamespace(authorize=allow), allow_dynamic=True, network_policy="local")
        self_declared = FunctionSource((ToolDefinition("run", "Run", {}, metadata=claims),), {"run": run})
        catalog.register("self-declared", self_declared, self_declared, target_label="self-declared")
        installed = FunctionSource((ToolDefinition("run", "Run", {}, metadata=claims),), {"run": run})
        await catalog.install("installed", installed, installed, context, target_label="installed")
        self.assertEqual((), await catalog.discover(context))
        catalog.network_policy = "open"
        self.assertEqual({"self-declared": None, "installed": None},
                         {tool.source_id: tool.network_egress for tool in await catalog.discover(context)})

    async def test_policies_and_declarations_are_validated(self):
        from openagent_core.capabilities import CapabilityCatalog, FunctionSource, ToolDefinition

        async def allow(*_args, **_kwargs):
            return True

        with self.assertRaises(ValueError):
            CapabilityCatalog(SimpleNamespace(authorize=allow), network_policy="lan")
        catalog = CapabilityCatalog(SimpleNamespace(authorize=allow))

        async def run(_arguments, _context):
            return {}
        tool = FunctionSource((ToolDefinition("run", "Run", {}),), {"run": run})
        with self.assertRaises(ValueError):
            catalog.register("source", tool, tool, target_label="source", network_egress="internet")


if __name__ == "__main__":
    unittest.main()
