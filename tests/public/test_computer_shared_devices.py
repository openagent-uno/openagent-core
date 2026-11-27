"""A shared computer served by real providers: who may read it, change it and direct it.

The machine is a real capability host with the filesystem and shell providers,
and a dedicated Chrome sidecar when one is configured. Only enrollment is a fixture.
"""

import asyncio
import importlib.util
import json
import os
import shutil
import threading
import time
import unittest
from hashlib import sha256
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

from sqlalchemy.ext.asyncio import create_async_engine

from openagent_core import ExecutionContext, PrincipalRef, RunRequest, Runtime, RuntimeServices, RuntimeSettings
from openagent_core.capabilities import CapabilityUnavailable
from openagent_core.computer_tasks import COMPUTER_OPERATE, ComputerConnection, ComputerTask, TaskComputerBroker
from openagent_core.contracts import canonical_json
from openagent_storage_sqlite import SqliteRuntimeStore
from test_computer_ownership import Policy

PROVIDERS = all(
    importlib.util.find_spec(name)
    for name in ("openagent_capability_host", "openagent_filesystem", "openagent_shell")
)
BROWSER = bool(os.getenv("OPENAGENT_TEST_CHROME_SIDECAR") and os.getenv("OPENAGENT_CHROME_BINARY"))
CHANGES = {"write_file", "edit_file", "create_directory", "move_file", "shell_exec", "shell_input", "shell_kill"}


class Page(BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.end_headers()
        self.wfile.write(b"<html><body><main>Quarterly report ready</main></body></html>")

    def log_message(self, *args):
        pass


class Machines:
    """Fixture enrollment. Every call runs in a real capability host under the owner's account."""

    def __init__(self, root):
        self.root = root
        self.broker = None
        self.hosts = {}
        self.generations = {}

    async def ensure(self, allocation):
        from openagent_capability_host import CapabilityHost, HostPaths, MCPStdioServer, PluginSpec
        from openagent_filesystem.server import FilesystemServer
        from openagent_shell.server import ShellServer

        machine = "machine-" + allocation.key[:32]
        if machine in self.hosts:
            return machine
        disk = self.root / machine
        disk.mkdir(exist_ok=True)
        environment = {"PATH": os.environ["PATH"], "HOME": str(disk)}
        servers = [FilesystemServer(disk, allowed_roots=[disk]), ShellServer(disk, environment=environment)]
        sidecar = None
        if BROWSER:
            sidecar = MCPStdioServer(
                PluginSpec(
                    "agent-in-chrome", (shutil.which("node"), os.environ["OPENAGENT_TEST_CHROME_SIDECAR"])
                ),
                environment={
                    **environment,
                    "OPENAGENT_CHROME_HEADLESS": "true",
                    "OPENAGENT_CHROME_PROFILE_DIR": str(self.root / "profiles" / machine),
                    "OPENAGENT_CHROME_TRANSPORT": "pipe",
                    "OPENAGENT_CHROME_BINARY": os.environ["OPENAGENT_CHROME_BINARY"],
                },
            )
            await sidecar.start()
            servers.append(sidecar)
        try:
            host = CapabilityHost(paths=HostPaths(self.root / "state" / machine), servers=tuple(servers))
            await host.set_consent(True)
        except BaseException:
            if sidecar is not None:
                await sidecar.close()
            raise
        self.hosts[machine] = host
        self.generations[machine] = 1
        return machine

    async def connection(self, allocation, machine):
        return ComputerConnection(machine, machine, self.generations[machine], time.time() + 120)

    async def catalog(self, context, selectors):
        machine = selectors["host_id"]
        rows = []
        for manifest in await self.hosts[machine].catalog():
            if selectors.get("server", manifest["name"]) == manifest["name"]:
                rows.append(
                    {
                        "host_id": machine,
                        "generation": self.generations[machine],
                        "server": manifest["name"],
                        "version": manifest["version"],
                        "tools": manifest["tools"],
                        "catalog_digest": sha256(canonical_json(manifest).encode()).hexdigest(),
                    }
                )
        return {"servers": rows}

    async def call(self, context, scope, name, arguments):
        # The device edge admits the caller, then passes on what the broker admitted.
        lease = await self.broker.admit_target(context, scope["host_id"], scope["generation"])
        admission = scope.get("admission") or {}
        result = await self.hosts[lease.machine_id].call(
            scope["server"],
            name,
            arguments,
            principal=lease.owner.key,
            ceiling=admission.get("ceiling"),
            control_epoch=admission.get("control"),
        )
        return result.to_wire()

    async def scopes(self, context, lease):
        rows = (await self.catalog(context, {"host_id": lease.host_id}))["servers"]
        return {
            row["server"]: {key: row[key] for key in ("host_id", "generation", "server", "catalog_digest")}
            for row in rows
        }

    async def close(self):
        await asyncio.gather(*(host.close() for host in self.hosts.values()))


class Steps:
    """A deterministic turn: named tools in order. `wait` pauses until the test resumes it."""

    def __init__(self):
        self.paused = asyncio.Event()
        self.resume = asyncio.Event()

    async def execute(self, request, context, runtime):
        outputs = []
        for name, arguments in json.loads(request.input):
            if name == "wait":
                self.paused.set()
                await self.resume.wait()
                self.resume.clear()
                continue
            tools = {tool.name: tool.tool_ref for tool in await runtime.capabilities.discover(context)}
            outputs.append(await runtime.capabilities.call_tool(tools[name], arguments, context))
        return outputs


@unittest.skipUnless(PROVIDERS, "Requires the capability host with the filesystem and shell providers")
class SharedDevices(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory())).resolve()
        self.machines = Machines(self.root)
        self.addAsyncCleanup(self.machines.close)
        self.policy, self.steps = Policy(), Steps()
        self.engine = create_async_engine(
            os.getenv("OPENAGENT_TEST_POSTGRES_URL") or "sqlite+aiosqlite:///" + str(self.root / "control.db")
        )
        self.addAsyncCleanup(self.engine.dispose)
        self.broker = self.machines.broker = TaskComputerBroker(
            self.engine,
            self.policy,
            self.machines,
            self.machines,
            control_hold_seconds=60,
            reviewed_servers=("filesystem", "shell", "agent-in-chrome"),
        )
        await self.broker.initialize()
        self.runtime = Runtime(
            RuntimeSettings("agent"),
            RuntimeServices(SqliteRuntimeStore(self.root / "runs.db"), self.steps, self.policy),
        )
        await self.runtime.start()
        self.addAsyncCleanup(self.runtime.close)
        self.tenant = uuid4().hex
        self.desk = ComputerTask(
            "project", "desk", "sealed-base", owner=PrincipalRef("host", self.tenant, "agent", "agent")
        )
        self.admin = self.context("admin")

    def context(self, user):
        p = PrincipalRef("host", self.tenant, user)
        return ExecutionContext(p, p, p, "room-" + user, "agent", (p,))

    async def admit(self, context, actions):
        return await self.broker.grant_access(
            self.admin, self.desk, context.initiator, actions, session_id=context.session_id
        )

    async def turn(self, context, steps):
        """A normal agent turn: the host mounts the computer, then submits the run."""
        await self.broker.provision(context, self.desk)
        lease = await self.broker.attach(context, self.desk)
        async with self.broker.tools(self.runtime.capabilities, context, lease) as bound:
            record = await self.runtime.submit(
                RunRequest(uuid4().hex, bound.session_id, uuid4().hex, json.dumps(steps)), bound
            )
            done = await asyncio.wait_for(self.runtime.wait(record.run_id, bound), 90)
            self.assertEqual(done.status, "success", done)
            return lease, done.output

    @staticmethod
    def text(result):
        return result["content"][0]["text"]

    async def test_a_reader_opens_the_agent_s_files_and_can_change_nothing(self):
        from openagent_tool_protocol import HostError

        alice, bob = self.context("alice"), self.context("bob")
        await self.admit(alice, COMPUTER_OPERATE)
        await self.admit(bob, {"computer.read:filesystem", "computer.publish"})
        lease, outputs = await self.turn(
            alice,
            [
                ["write_file", {"path": "report.txt", "content": "quarterly figures"}],
                ["shell_exec", {"command": "printf built > artifact.txt"}],
            ],
        )
        self.assertFalse(any(output.get("isError") for output in outputs), outputs)
        disk = self.root / lease.machine_id
        host = self.machines.hosts[lease.machine_id]
        owner = lease.owner.key

        seen = await self.broker.current_lease(bob, self.desk)
        self.assertEqual((seen.machine_id, seen.epoch), (lease.machine_id, lease.epoch))
        async with self.broker.tools(self.runtime.capabilities, bob, seen) as reading:
            offered = {tool.name: tool.tool_ref for tool in await self.runtime.capabilities.discover(reading)}
            self.assertLessEqual({"read_text_file", "list_directory", "get_file_info"}, set(offered))
            self.assertFalse(CHANGES & set(offered))
            self.assertFalse([name for name in offered if name.startswith("shell_")])

            async def read(path):
                return self.text(
                    await self.runtime.capabilities.call_tool(offered["read_text_file"], {"path": path}, reading)
                )

            self.assertEqual(await read("artifact.txt"), "built")
            self.assertEqual(await read("report.txt"), "quarterly figures")

            # The broker refuses every change, whatever scope a caller presents.
            scopes = await self.machines.scopes(reading, seen)
            for server, tool, arguments in (
                ("filesystem", "write_file", {"path": "report.txt", "content": "tampered"}),
                ("filesystem", "move_file", {"source": "report.txt", "destination": "gone.txt"}),
                ("shell", "shell_exec", {"command": "printf tampered > report.txt"}),
                ("shell", "shell_which", {"command": "sh"}),
            ):
                with self.assertRaises(PermissionError):
                    await self.broker.call(reading, scopes[server], tool, arguments)
            # So does the device by its own manifest, had a gateway admitted more than a read.
            for server, tool, arguments in (
                ("filesystem", "write_file", {"path": "report.txt", "content": "tampered"}),
                ("filesystem", "edit_file", {"path": "report.txt", "edits": []}),
                ("filesystem", "create_directory", {"path": "extra"}),
                ("filesystem", "move_file", {"source": "report.txt", "destination": "gone.txt"}),
                ("shell", "shell_exec", {"command": "printf tampered > report.txt"}),
            ):
                with self.assertRaises(HostError) as refused:
                    await host.call(server, tool, arguments, principal=owner, ceiling="read_only")
                self.assertEqual(refused.exception.code, "classification_exceeded")
            self.assertEqual((disk / "report.txt").read_text(), "quarterly figures")
            self.assertEqual(sorted(p.name for p in disk.iterdir()), ["artifact.txt", "report.txt"])

            # A reference already presented ends with the grant and is not revived by a later one.
            await self.broker.revoke_access(self.admin, self.desk, bob.initiator, session_id=bob.session_id)
            with self.assertRaises((PermissionError, CapabilityUnavailable)):
                await read("report.txt")
            await self.admit(bob, {"computer.read:filesystem", "computer.publish"})
            with self.assertRaises(CapabilityUnavailable):
                await read("report.txt")
        again = await self.broker.current_lease(bob, self.desk)
        async with self.broker.tools(self.runtime.capabilities, bob, again) as reading:
            tools = {tool.name: tool.tool_ref for tool in await self.runtime.capabilities.discover(reading)}
            result = await self.runtime.capabilities.call_tool(tools["read_text_file"], {"path": "report.txt"}, reading)
            self.assertEqual(self.text(result), "quarterly figures")

    async def test_revoking_a_visitor_stops_its_running_command_on_the_device(self):
        alice, bob = self.context("alice"), self.context("bob")
        await self.admit(alice, COMPUTER_OPERATE)
        await self.admit(bob, COMPUTER_OPERATE)
        lease, _ = await self.turn(alice, [["write_file", {"path": "plan.txt", "content": "alice"}]])
        disk = self.root / lease.machine_id
        seen = await self.broker.current_lease(bob, self.desk)
        async with self.broker.tools(self.runtime.capabilities, bob, seen) as visiting:
            tools = {tool.name: tool.tool_ref for tool in await self.runtime.capabilities.discover(visiting)}
            command = "printf started > started.txt; sleep 4; printf finished > late.txt"
            running = asyncio.create_task(
                self.runtime.capabilities.call_tool(
                    tools["shell_exec"], {"command": command, "timeout": 30000}, visiting
                )
            )
            for _ in range(200):
                if (disk / "started.txt").exists():
                    break
                await asyncio.sleep(0.05)
            self.assertTrue((disk / "started.txt").exists())
            began = time.monotonic()
            await self.broker.revoke_access(self.admin, self.desk, bob.initiator, session_id=bob.session_id)
            with self.assertRaises((PermissionError, CapabilityUnavailable)):
                await asyncio.wait_for(running, 10)
            self.assertLess(time.monotonic() - began, 3.5)
        await asyncio.sleep(5)
        self.assertFalse((disk / "late.txt").exists())
        self.assertEqual((disk / "plan.txt").read_text(), "alice")

    async def test_rooms_change_the_computer_in_one_order_and_the_device_refuses_a_late_holder(self):
        from openagent_tool_protocol import HostError

        alice, erin = self.context("alice"), self.context("erin")
        for member in (alice, erin):
            await self.admit(member, COMPUTER_OPERATE)
        working = asyncio.create_task(
            self.turn(
                alice,
                [
                    ["write_file", {"path": "plan.txt", "content": "alice"}],
                    ["wait", {}],
                    ["write_file", {"path": "plan.txt", "content": "alice again"}],
                ],
            )
        )
        await asyncio.wait_for(self.steps.paused.wait(), 60)
        self.steps.paused.clear()
        # Another room's turn reads freely and is told, without effect, that it cannot change.
        _, outputs = await self.turn(
            erin,
            [
                ["write_file", {"path": "plan.txt", "content": "erin"}],
                ["read_text_file", {"path": "plan.txt"}],
            ],
        )
        receipt = outputs[0]["structuredContent"]
        self.assertEqual((receipt["error_type"], receipt["effects"]), ("computer_input_busy", "none"))
        self.assertEqual(self.text(outputs[1]), "alice")
        self.steps.resume.set()
        lease, outputs = await asyncio.wait_for(working, 60)
        self.assertFalse(any(output.get("isError") for output in outputs), outputs)
        disk = self.root / lease.machine_id
        self.assertEqual((disk / "plan.txt").read_text(), "alice again")

        # The finished turn handed the computer on; the next holder raises the device's epoch.
        _, outputs = await self.turn(erin, [["write_file", {"path": "plan.txt", "content": "erin"}]])
        self.assertFalse(outputs[0].get("isError"), outputs)
        host = self.machines.hosts[lease.machine_id]
        late = {"path": "plan.txt", "content": "late"}
        with self.assertRaises(HostError) as stale:
            await host.call("filesystem", "write_file", late, principal=lease.owner.key, control_epoch=1)
        self.assertEqual((stale.exception.code, stale.exception.data), ("stale_control", {"epoch": 2}))
        self.assertEqual((disk / "plan.txt").read_text(), "erin")

    @unittest.skipUnless(BROWSER, "Requires a dedicated Chrome MCP sidecar")
    async def test_a_reader_reads_the_agent_s_browser_page_and_cannot_drive_it(self):
        web = ThreadingHTTPServer(("127.0.0.1", 0), Page)
        thread = threading.Thread(target=web.serve_forever, daemon=True)
        thread.start()
        self.addCleanup(web.server_close)
        self.addCleanup(thread.join)
        self.addCleanup(web.shutdown)
        alice, bob = self.context("alice"), self.context("bob")
        await self.admit(alice, COMPUTER_OPERATE)
        await self.admit(bob, {"computer.read:agent-in-chrome", "computer.publish"})
        _, outputs = await self.turn(alice, [["tabs_context_mcp", {"createIfEmpty": True}]])
        tab = json.loads(self.text(outputs[0]).splitlines()[0])["availableTabs"][0]["tabId"]
        page = f"http://127.0.0.1:{web.server_port}/report"
        _, outputs = await self.turn(alice, [["navigate", {"tabId": tab, "url": page}]])
        self.assertFalse(outputs[0].get("isError"), outputs)

        seen = await self.broker.current_lease(bob, self.desk)
        async with self.broker.tools(self.runtime.capabilities, bob, seen) as reading:
            offered = {tool.name: tool.tool_ref for tool in await self.runtime.capabilities.discover(reading)}
            self.assertIn("get_page_text", offered)
            self.assertFalse({"navigate", "javascript_tool", "form_input", "tabs_create_mcp"} & set(offered))
            text = await self.runtime.capabilities.call_tool(offered["get_page_text"], {"tabId": tab}, reading)
            self.assertIn("Quarterly report ready", self.text(text))
            scope = (await self.machines.scopes(reading, seen))["agent-in-chrome"]
            for tool, arguments in (
                ("navigate", {"tabId": tab, "url": page + "?changed"}),
                ("javascript_tool", {"action": "javascript_exec", "text": "document.title='x'", "tabId": tab}),
            ):
                with self.assertRaises(PermissionError):
                    await self.broker.call(reading, scope, tool, arguments)
            await self.broker.revoke_access(self.admin, self.desk, bob.initiator, session_id=bob.session_id)
            with self.assertRaises((PermissionError, CapabilityUnavailable)):
                await self.runtime.capabilities.call_tool(offered["get_page_text"], {"tabId": tab}, reading)
