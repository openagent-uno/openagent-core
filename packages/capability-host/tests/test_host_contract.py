import asyncio
import sys
import subprocess
from pathlib import Path

import pytest

from openagent_capability_host import CapabilityHost, HostPaths, PluginSpec
from openagent_tool_protocol import HostError, ServerManifest, ToolClassification, ToolManifest, ToolResult


class Echo:
    manifest = ServerManifest("echo", "1", "Injected fixture", (
        ToolManifest("read", "Return fixture value", {"type": "object"}),
    ))

    def __init__(self, value):
        self.value = value
        self.calls = 0
        self.closed = False

    async def call(self, name, arguments):
        self.calls += 1
        return ToolResult(content=[{"type": "text", "text": self.value}],
                          structured_content={"value": self.value}, meta={"fixture": True})

    async def close(self):
        self.closed = True


def test_construction_has_no_resources_or_implicit_tools(tmp_path):
    home = tmp_path / "not-created"
    host = CapabilityHost(paths=HostPaths(home))
    assert not home.exists()
    assert host._servers == {}
    subprocess.run([sys.executable, "-c", "import sys; import openagent_capability_host; assert not any(name in sys.modules for name in ('openagent_filesystem', 'openagent_host_tools', 'openagent_core'))"], check=True)


@pytest.mark.asyncio
async def test_overlapping_principals_and_keys_are_isolated_and_close_is_owned(tmp_path):
    left, right = Echo("left"), Echo("right")
    a = CapabilityHost(paths=HostPaths(tmp_path / "a"), servers=(left,))
    b = CapabilityHost(paths=HostPaths(tmp_path / "b"), servers=(right,))
    principal = {"authority": "host", "tenant_id": "one", "subject_id": "same", "kind": "person"}
    await a.start()
    await b.start()
    await a.set_consent(True)
    await b.set_consent(True)
    try:
        for host, expected in ((a, "left"), (b, "right")):
            result = await host.call("echo", "read", {}, principal=principal, call_id="same")
            assert result.structured_content == {"value": expected}
            assert result.meta["fixture"] is True
            assert "openagent/location" not in result.meta
        await a.close()
        assert left.closed and not right.closed
        assert (await b.call("echo", "read", {}, principal=principal, call_id="same")).meta["openagent/replayed"]
        await b.set_consent(False)
        with pytest.raises(HostError, match="disabled"):
            await b.call("echo", "read", {}, principal=principal)
        assert right.calls == 1
    finally:
        await b.close()


@pytest.mark.asyncio
async def test_fixed_catalog_does_not_load_persisted_plugins(tmp_path):
    home = tmp_path / "fixed"
    host = CapabilityHost(paths=HostPaths(home), servers=(Echo("fixed"),))
    host.plugin_store.save([PluginSpec("unexpected", ("this-command-must-never-run",))])
    await host.start()
    await host.set_consent(True)
    try:
        assert [item["name"] for item in await host.catalog()] == ["echo"]
    finally:
        await host.close()


def test_duplicate_registration_is_rejected_before_side_effects(tmp_path):
    home = tmp_path / "duplicate"
    with pytest.raises(ValueError, match="unique"):
        CapabilityHost(paths=HostPaths(home), servers=(Echo("a"), Echo("b")))
    assert not home.exists()


class Desk:
    manifest = ServerManifest("desk", "1", "Injected fixture", (
        ToolManifest("look", "Read the fixture", {"type": "object"}),
        ToolManifest("change", "Change the fixture", {"type": "object"}, ToolClassification.MUTATING),
        ToolManifest("computer", "Capture or type", {"type": "object"}, ToolClassification.MUTATING,
                     classification_by_argument={"action": {"get_screenshot": ToolClassification.READ_ONLY}}),
    ))

    def __init__(self):
        self.calls = []

    async def call(self, name, arguments):
        self.calls.append(name)
        return ToolResult.text("done")

    async def close(self):
        pass


@pytest.mark.asyncio
async def test_a_gateway_ceiling_and_control_epoch_refuse_before_any_effect(tmp_path):
    desk = Desk()
    host = CapabilityHost(paths=HostPaths(tmp_path / "desk"), servers=(desk,))
    await host.start()
    await host.set_consent(True)
    try:
        # Admitted only to read: this host's own manifest decides each exact call.
        await host.call("desk", "look", {}, principal="owner", ceiling="read_only")
        await host.call("desk", "computer", {"action": "get_screenshot"}, principal="owner", ceiling="read_only")
        for tool, arguments in (("change", {}), ("computer", {"action": "type", "text": "x"}), ("computer", {})):
            with pytest.raises(HostError) as refused:
                await host.call("desk", tool, arguments, principal="owner", ceiling="read_only")
            assert refused.value.code == "classification_exceeded"
        assert desk.calls == ["look", "computer"]
        with pytest.raises(HostError, match="ceiling"):
            await host.call("desk", "look", {}, principal="owner", ceiling="harmless")

        # A change admitted under an earlier holder of the computer arrives too late.
        for epoch in (5, 5, 7):
            await host.call("desk", "change", {}, principal="owner", control_epoch=epoch)
        with pytest.raises(HostError) as stale:
            await host.call("desk", "change", {}, principal="owner", control_epoch=6)
        assert (stale.value.code, stale.value.data) == ("stale_control", {"epoch": 7})
        # Reading is never fenced, and a caller without an epoch behaves as before.
        await host.call("desk", "look", {}, principal="owner", control_epoch=1)
        await host.call("desk", "change", {}, principal="owner")
        assert desk.calls == ["look", "computer", "change", "change", "change", "look", "change"]
        with pytest.raises(HostError, match="control_epoch"):
            await host.call("desk", "change", {}, principal="owner", control_epoch=0)
    finally:
        await host.close()

    restarted = CapabilityHost(paths=HostPaths(tmp_path / "desk"), servers=(Desk(),))
    await restarted.start()
    try:
        with pytest.raises(HostError) as stale:
            await restarted.call("desk", "change", {}, principal="owner", control_epoch=6)
        assert stale.value.code == "stale_control"
        await restarted.call("desk", "change", {}, principal="owner", control_epoch=8)
    finally:
        await restarted.close()
