"""A computer controller process whose state lives in a shared database.

It stands for one coordinator of a host: `RemoteComputers`, its broker and a
runtime, with the volume records and the broker's tables in the database
named by the configuration and a `ControllerAuthority` naming the one active
controller of the scope. Several of these processes may run against the same
database; only the active one serves.

Arguments: home directory, configuration file (JSON: ``url``, ``scope``,
``holder``, ``tenant``, ``nodes`` {name: order port}, ``assignments`` file
shared by the coordinators, ``ttl``, ``margin``, ``control`` file that
receives the control port). The control port takes one JSON line per
connection: ``status``, ``setup``, ``turn`` (``steps``), ``stale_write``,
``broker_write``, ``turn_async`` / ``result``, ``outcome`` (``key``) and
``replay_call`` (``key``, ``command``).

Fault injection (test only): every call this coordinator sends is logged to
``calls.jsonl`` in its home with its idempotency key and token; a call whose
arguments contain ``PAUSE_BEFORE_SEND`` stops this process (SIGSTOP) after
every local check and just before the frame is written, leaving ``paused``.
"""
import asyncio
import json
import os
import sys
import traceback
from pathlib import Path
from uuid import uuid4

import sqlalchemy as sa
from sqlalchemy.ext.asyncio import create_async_engine

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from openagent_core import ExecutionContext, PrincipalRef, RunRequest, Runtime, RuntimeServices, RuntimeSettings  # noqa: E402
from openagent_core.computer_tasks import COMPUTER_OPERATE, ComputerTask, TaskComputerBroker  # noqa: E402
from openagent_core.controller_store import ControllerAuthority, SqlVolumeStore, initialize  # noqa: E402
from openagent_core.remote_computers import RemoteComputers, SealedVolumes  # noqa: E402
from openagent_storage_sqlite import SqliteRuntimeStore  # noqa: E402
from test_computer_ownership import Policy  # noqa: E402
from test_computer_shared_devices import Steps  # noqa: E402


class Dispatcher:
    """The host's dispatcher: node order ports, and which node holds which placement (shared file)."""

    def __init__(self, nodes, assignments):
        self.nodes, self.assignments = nodes, Path(assignments)

    def _read(self):
        try:
            return json.loads(self.assignments.read_text())
        except (OSError, ValueError):
            return {}

    async def send(self, name, request):
        nodes = self.nodes
        if isinstance(nodes, str):  # a shared file: nodes may restart on new ports
            nodes = json.loads(Path(nodes).read_text())
        reader, writer = await asyncio.open_connection("127.0.0.1", nodes[name])
        writer.write((json.dumps(request) + "\n").encode())
        await writer.drain()
        await reader.readline()
        writer.close()

    async def start(self, order):
        with (self.assignments.parent / "orders.jsonl").open("a") as log:
            log.write(json.dumps(order.to_wire()) + "\n")
        held = self._read()
        name = held.get(order.machine_id) if order.resume else (order.target or "node-a")
        held[order.machine_id] = name
        temporary = self.assignments.with_suffix(".tmp")
        temporary.write_text(json.dumps(held))
        os.replace(temporary, self.assignments)
        await self.send(name, {"op": "start", "order": order.to_wire()})

    async def stop(self, allocation, machine_id):
        name = self._read().get(machine_id)
        if name:
            await self.send(name, {"op": "stop", "machine": machine_id})


def inject_faults(home: Path):
    import signal

    from openagent_core import _guest_channel

    original = _guest_channel.GuestChannel.request

    async def request(self, body):
        if body.get("type") == "call":
            with (home / "calls.jsonl").open("a") as log:
                log.write(json.dumps({"key": body.get("idempotency_key"), "fence": body.get("fence"), "args": body.get("args")}) + "\n")
            if "PAUSE_BEFORE_SEND" in json.dumps(body.get("args")):
                (home / "paused").write_text("1")
                os.kill(os.getpid(), signal.SIGSTOP)
            if "KILL_AFTER_SEND" in json.dumps(body.get("args")) and not body.get("replay"):
                # Delivered; the node runs it; this controller dies before its answer.
                sending = asyncio.ensure_future(original(self, body))
                await asyncio.sleep(1.0)
                os.kill(os.getpid(), signal.SIGKILL)
                return await sending
        return await original(self, body)

    _guest_channel.GuestChannel.request = request


async def main(home: Path, config: dict):
    home.mkdir(mode=0o700, parents=True, exist_ok=True)
    inject_faults(home)
    (home / "controller").mkdir(mode=0o700, exist_ok=True)
    engine = sa.create_engine(config["url"], poolclass=sa.pool.NullPool)
    initialize(engine, config["scope"])
    authority = ControllerAuthority(engine, config["scope"], config["holder"], ttl=config["ttl"], margin=config["margin"])
    volumes = SealedVolumes(SqlVolumeStore(engine, authority))
    machines = RemoteComputers(home / "controller", Dispatcher(config["nodes"], config["assignments"]), plaintext=True,
                               connect_seconds=config.get("connect", 15), authorize_seconds=1,
                               volumes=volumes, authority=authority, authority_interval=config.get("interval", 1.0))
    broker_engine = create_async_engine(config["url"], poolclass=sa.pool.NullPool)
    policy, steps = Policy(), Steps()
    broker = TaskComputerBroker(broker_engine, policy, machines, machines, control_hold_seconds=60,
                                reviewed_servers=("filesystem", "shell"), running_recheck_seconds=0.2)
    machines.bind(broker)
    await broker.initialize()  # DDL before the fence: a standby controller prepares too
    authority.fence(broker_engine)
    runtime = Runtime(RuntimeSettings("agent"), RuntimeServices(SqliteRuntimeStore(home / "runs.db"), steps, policy))
    await runtime.start()
    await machines.start()

    tenant = config["tenant"]
    desk = ComputerTask("project", "desk", "sealed-base", owner=PrincipalRef("host", tenant, "agent", "agent"))

    def context(user):
        p = PrincipalRef("host", tenant, user)
        return ExecutionContext(p, p, p, "room-" + user, "agent", (p,))

    alice, admin = context("alice"), context("admin")

    async def turn(steps_):
        await broker.provision(alice, desk)
        lease = await broker.attach(alice, desk)
        async with broker.tools(runtime.capabilities, alice, lease) as bound:
            record = await runtime.submit(RunRequest(uuid4().hex, bound.session_id, uuid4().hex, json.dumps(steps_)), bound)
            done = await asyncio.wait_for(runtime.wait(record.run_id, bound), 60)
        texts = [output["content"][0]["text"] if output.get("content") else None for output in (done.output or [])]
        return {"status": done.status, "texts": texts, "allocation": lease.allocation, "machine": lease.machine_id,
                "generation": lease.generation}

    pending = {}

    async def bound_rpc(body):
        """One guest request as a mounted computer-only execution would send it."""
        await broker.provision(alice, desk)
        lease = await broker.attach(alice, desk)
        async with broker.tools(runtime.capabilities, alice, lease) as bound:
            return await machines._rpc(bound, {"host_id": lease.host_id, "generation": lease.generation}, body)

    async def handle(reader, writer):
        request = json.loads(await reader.readline())
        try:
            op = request["op"]
            if op == "status":
                answer = {"active": machines.active, "token": authority.token, "holder": authority.holder,
                          "endpoint": machines.address, "transitions": authority.transitions, "refusals": machines.refusals}
            elif op == "setup":
                await broker.grant_access(admin, desk, alice.initiator, COMPUTER_OPERATE, session_id=alice.session_id)
                answer = {"ok": True}
            elif op == "turn":
                answer = await turn(request["steps"])
            elif op == "stale_write":
                # Write the volume record as if still in charge: raise the admission epoch of its writer.
                allocation = request["allocation"]
                state = await asyncio.to_thread(volumes.state, allocation)
                writer_ = state["writer"] or {"machine": request["machine"], "generation": request["generation"]}
                await asyncio.to_thread(volumes.attest, allocation, writer_["machine"], writer_["generation"], state["epoch"] + 1)
                answer = {"ok": True}
            elif op == "turn_async":
                name = uuid4().hex
                pending[name] = asyncio.create_task(turn(request["steps"]))
                answer = {"id": name}
            elif op == "result":
                task = pending[request["id"]]
                if not task.done():
                    answer = {"pending": True}
                elif task.exception() is not None:
                    error = task.exception()
                    answer = {"error": type(error).__name__, "code": getattr(error, "code", None), "message": str(error)[:300]}
                else:
                    answer = task.result()
            elif op == "outcome":
                answer = await bound_rpc({"type": "outcome", "idempotency_key": request["key"]})
            elif op == "replay_call":
                body = {"type": "call", "server": "shell", "tool": "shell_exec", "args": {"command": request["command"]},
                        "idempotency_key": request["key"], "replay": True}
                answer = {"result": await bound_rpc(body)}
            elif op == "broker_write":
                await broker.provision(alice, desk)
                answer = {"ok": True}
            else:
                answer = {"error": "unknown_op"}
        except Exception as error:  # Reported to the test, never fatal.
            answer = {"error": type(error).__name__, "code": getattr(error, "code", None), "message": str(error)[:300],
                      "trace": traceback.format_exc()[-600:]}
        writer.write((json.dumps(answer) + "\n").encode())
        await writer.drain()
        writer.close()

    server = await asyncio.start_server(handle, "127.0.0.1", 0)
    Path(config["control"]).write_text(str(server.sockets[0].getsockname()[1]))
    async with server:
        await server.serve_forever()


if __name__ == "__main__":
    asyncio.run(main(Path(sys.argv[1]), json.loads(Path(sys.argv[2]).read_text())))
