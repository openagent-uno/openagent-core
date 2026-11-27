"""Two admitted people and an agent's runs share one desktop over the public routes; a third is refused."""

import asyncio
from contextlib import AsyncExitStack, asynccontextmanager

from aiohttp.test_utils import TestClient, TestServer
from sqlalchemy.ext.asyncio import create_async_engine

from openagent_core import ExecutionContext, PrincipalRef, RunRequest, Runtime, RuntimeServices, RuntimeSettings
from openagent_core.computer_tasks import (
    COMPUTER_CONTROL,
    COMPUTER_OPERATE,
    COMPUTER_VIEW,
    ComputerTask,
    TaskComputerBroker,
)
from openagent_gateway import ComputerViewerGateway, create_app
from openagent_storage_sqlite import SqliteRuntimeStore
from test_computer_ownership import REVIEWED, Desks, Policy


class DeskTurn:
    """A deterministic turn. Each step names a tool; `wait` pauses until the test resumes it."""

    def __init__(self):
        self.paused = asyncio.Event()
        self.resume = asyncio.Event()

    async def execute(self, request, context, runtime):
        results = []
        for step in request.input.split(" | "):
            verb, _, text = step.partition(" ")
            if verb == "wait":
                self.paused.set()
                await self.resume.wait()
                self.resume.clear()
                continue
            tools = {tool.name: tool.tool_ref for tool in await runtime.capabilities.discover(context)}
            name, arguments = ("computer", {"action": "type", "text": text}) if verb == "type" else (verb, {"text": text})
            results.append(await runtime.capabilities.call_tool(tools[name], arguments, context))
        return results[0] if len(results) == 1 else results


class Clock:
    now = 1000.0

    def __call__(self):
        return self.now


def test_two_admitted_people_share_the_agent_desktop_and_a_third_is_refused(tmp_path):
    async def run():
        async with AsyncExitStack() as stack:
            engine = create_async_engine("sqlite+aiosqlite:///" + str(tmp_path / "control.db"))
            stack.push_async_callback(engine.dispose)
            clock, policy, turns = Clock(), Policy(), DeskTurn()
            fleet = Desks(clock)
            rooms = {"alice": "room-a", "bob": "room-b", "carol": "room-c", "dave": "room-d", "erin": "room-e"}

            def person(name, kind="user"):
                return PrincipalRef("host-a", "tenant-a", name, kind)

            def context(name, session):
                p = person(name)
                return ExecutionContext(p, p, p, session, "agent", (p,))

            desk = ComputerTask("workspace", "desk", "base-1", owner=person("agent", "agent"))
            admin = context("admin", "administration")

            @asynccontextmanager
            async def identity(request, action, run_id, session):
                user = request.headers.get("Authorization", "").removeprefix("Bearer ")
                if rooms.get(user) != session:
                    raise PermissionError("Unverified viewer")
                yield context(user, session)

            async def resolve(request, context, alias):
                return desk if alias == "desk" else None

            async def gateway(runtime):
                """One gateway process: its own broker over the shared database."""
                broker = TaskComputerBroker(
                    engine, policy, fleet, fleet, clock=clock, control_hold_seconds=5, reviewed_servers=REVIEWED
                )
                await broker.initialize()
                app = create_app(
                    runtime, identity, manage_lifecycle=False,
                    computer_viewer=ComputerViewerGateway(broker, resolve),
                )
                http = TestClient(TestServer(app))
                await http.start_server()
                stack.push_async_callback(http.close)
                return broker, http

            runtime = Runtime(
                RuntimeSettings("agent", tmp_path),
                RuntimeServices(SqliteRuntimeStore(tmp_path / "runs.db"), turns, policy),
            )
            await runtime.start()
            stack.push_async_callback(runtime.close)
            viewer_only = Runtime(
                RuntimeSettings("agent"), RuntimeServices(object(), None, policy, owns_store=False)
            )
            broker, first = await gateway(runtime)
            fleet.broker, second = await gateway(viewer_only)

            def path(user):
                return "/api/v1/sessions/" + rooms[user] + "/computers/desk"

            def auth(user):
                return {"Authorization": "Bearer " + user}

            async def targets(http, user):
                async with http.get(path(user) + "/targets", headers=auth(user)) as response:
                    assert response.headers.get("Cache-Control") == "no-store" or response.status != 200
                    return response.status, await response.json()

            async def act(http, user, handle, action, **fields):
                body = {**handle, "action": action, **fields}
                async with http.post(path(user) + "/interact", headers=auth(user), json=body) as response:
                    return response.status, await response.json()

            async def release(http, user, handle):
                body = {key: value for key, value in handle.items() if key != "target_id"}
                async with http.post(path(user) + "/release", headers=auth(user), json=body) as response:
                    return response.status, await response.json()

            def handle_of(selection):
                (desktop,) = selection["targets"]
                versions = {key: selection[key] for key in ("epoch", "generation", "access") if key in selection}
                return {**versions, "target_id": desktop["target_id"]}

            async def turn(user, run_id, text):
                """The host mounts the computer for the turn's initiator and room."""
                member = context(user, rooms[user])
                await broker.provision(member, desk)
                lease = await broker.attach(member, desk)
                async with broker.tools(runtime.capabilities, member, lease) as bound:
                    record = await runtime.submit(RunRequest(run_id, rooms[user], "request-" + run_id, text), bound)
                    done = await asyncio.wait_for(runtime.wait(record.run_id, bound), 30)
                    assert done.status == "success", done
                    hosts = {
                        (host["instance_id"], host["generation"], host["catalog_partition"])
                        for event in await runtime.events(run_id, 0, bound)
                        if event.kind == "tool.invoking"
                        for host in [event.payload["binding"]["execution_host"]]
                    }
                    assert hosts == {(lease.host_id, str(lease.generation), lease.partition)}
                    return lease, done.output

            def busy(result):
                receipt = result["structuredContent"]
                assert result["isError"] and receipt["effects"] == "none", result
                return receipt["error_type"]

            await broker.grant_access(
                admin, desk, person("alice"), COMPUTER_OPERATE | COMPUTER_CONTROL, session_id="room-a"
            )
            await broker.grant_access(admin, desk, person("bob"), COMPUTER_CONTROL, session_id="room-b")
            await broker.grant_access(admin, desk, person("dave"), COMPUTER_CONTROL, session_id="room-d")
            policy.denied |= {("dave", "computer.viewer.capture"), ("dave", "computer.viewer.input")}

            # The agent works for alice in her room; the client can go away meanwhile.
            lease, output = await turn("alice", "run-1", "write the agenda is ready")
            assert output == "saved" and not broker._mounts

            # She reopens the desktop; bob opens the same one from another device and worker.
            status, selection = await targets(first, "alice")
            assert status == 200 and selection["access"] == 1, selection
            mine = handle_of(selection)
            status, shared = await targets(second, "bob")
            assert status == 200, shared
            theirs = handle_of(shared)
            assert (shared["epoch"], shared["generation"]) == (selection["epoch"], selection["generation"])
            assert theirs["target_id"] != mine["target_id"]
            status, screen = await act(second, "bob", theirs, "get_screenshot")
            assert status == 200 and screen["machine"] == lease.machine_id, screen
            assert screen["note"] == "the agenda is ready"

            # One person directs the desktop at a time; the other keeps watching.
            assert (await act(first, "alice", mine, "type", text="hello"))[0] == 200
            status, held = await act(second, "bob", theirs, "type", text="from bob")
            assert (status, held) == (409, {"error": "computer_input_busy", "retry_after_seconds": 5})
            assert (await act(second, "bob", theirs, "get_screenshot"))[0] == 200
            # She hands direction over explicitly instead of letting her hold lapse.
            assert await release(first, "alice", mine) == (200, {"released": True})
            status, screen = await act(second, "bob", theirs, "type", text="from bob")
            assert status == 200 and screen["typed"] == ["hello", "from bob"], screen

            # A person without a grant, and one the host's own policy refuses, never reach it.
            assert await targets(first, "carol") == (404, {"error": "not_found"})
            assert await act(second, "carol", mine, "get_screenshot") == (404, {"error": "not_found"})
            assert await targets(first, "dave") == (403, {"error": "not_authorized"})
            # A handle moves between workers with its own viewer and names nobody else's desktop.
            assert (await act(first, "bob", theirs, "get_screenshot"))[0] == 200
            assert await act(first, "alice", theirs, "get_screenshot") == (404, {"error": "not_found"})
            assert {who for who, _, _ in fleet.calls} == {"alice", "bob"}

            # A running turn and the people share the same direction of the computer.
            clock.now += 6
            await broker.grant_access(admin, desk, person("erin"), COMPUTER_OPERATE, session_id="room-e")
            working = asyncio.create_task(
                turn("alice", "run-2", "write draft | wait | type blocked | wait | type resumed | read")
            )
            await asyncio.wait_for(turns.paused.wait(), 30)
            turns.paused.clear()
            # Another room's turn cannot change the computer under the one that holds it.
            _, refused = await turn("erin", "run-3", "write other")
            assert busy(refused) == "computer_input_busy"
            # Watching continues, and a person takes direction from the turn at once.
            status, screen = await act(second, "bob", theirs, "get_screenshot")
            assert status == 200 and screen["note"] == "draft", screen
            status, screen = await act(second, "bob", theirs, "type", text="taking over")
            assert status == 200 and screen["typed"] == ["hello", "from bob", "taking over"], screen
            # The turn's next change is refused without effect and it carries on.
            turns.resume.set()
            await asyncio.wait_for(turns.paused.wait(), 30)
            assert fleet.disks[lease.allocation]["typed"] == ["hello", "from bob", "taking over"]
            clock.now += 6
            turns.resume.set()
            _, outputs = await asyncio.wait_for(working, 30)
            assert outputs[0] == "saved" and busy(outputs[1]) == "computer_input_busy", outputs
            assert outputs[2]["typed"] == ["hello", "from bob", "taking over", "resumed"], outputs
            assert outputs[3] == "draft"
            # The device edge saw one growing epoch across turns and people.
            controls = [admitted["control"] for admitted in fleet.admitted if admitted and "control" in admitted]
            assert controls == [1, 2, 3, 4, 5, 6], controls

            # Closing bob's room stops him at once while alice continues on her handle.
            reached = [who for who, _, _ in fleet.calls]
            await broker.revoke_access(admin, desk, person("bob"), session_id="room-b")
            assert await act(second, "bob", theirs, "get_screenshot") == (403, {"error": "not_authorized"})
            assert await targets(second, "bob") == (403, {"error": "not_authorized"})
            status, screen = await act(first, "alice", mine, "type", text="alice again")
            assert status == 200 and screen["typed"][-1] == "alice again", screen
            assert [who for who, _, _ in fleet.calls].count("bob") == reached.count("bob")

            # Readmitted to watch only: the earlier handle is stale, the new one cannot type.
            await broker.grant_access(admin, desk, person("bob"), COMPUTER_VIEW, session_id="room-b")
            assert await act(second, "bob", theirs, "get_screenshot") == (409, {"error": "stale_computer_target"})
            status, renewed = await targets(second, "bob")
            assert status == 200 and renewed["access"] == 3, renewed
            watching = handle_of(renewed)
            assert (await act(second, "bob", watching, "get_screenshot"))[0] == 200
            assert await act(second, "bob", watching, "type", text="x") == (403, {"error": "not_authorized"})
            assert await release(second, "bob", watching) == (200, {"released": False})

            # The machine restarts. Old handles end; the reopened desktop is the same computer.
            assert await broker.disconnected(lease)
            fleet.restart(lease.machine_id)
            assert (await act(first, "alice", mine, "get_screenshot"))[0] == 404
            resumed = await broker.attach(context("alice", "room-a"), desk)
            assert await act(first, "alice", mine, "get_screenshot") == (409, {"error": "stale_computer_target"})
            status, reopened = await targets(second, "alice")
            assert status == 200 and (reopened["epoch"], reopened["access"]) == (resumed.epoch, 1), reopened
            status, screen = await act(second, "alice", handle_of(reopened), "get_screenshot")
            assert status == 200 and screen["machine"] == lease.machine_id, screen
            assert screen["note"] == "draft" and screen["typed"][-2:] == ["resumed", "alice again"], screen

            # Another person in another room starts a turn: the agent finds its own computer.
            clock.now += 6
            later, output = await turn("erin", "run-4", "read")
            assert output == "draft"
            assert (later.allocation, later.machine_id) == (lease.allocation, lease.machine_id)
            assert len(fleet.machines) == 1
            assert {who for who, _, _ in fleet.calls} == {"alice", "bob", "erin"}

    asyncio.run(run())
