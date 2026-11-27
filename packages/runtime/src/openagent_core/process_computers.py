"""Task computers as operator-launched processes on one host, each writing a fenced local volume.

`LocalProcessComputers` is a reference provider and transport for a single
trusted host. Each placement is one process started from an operator-owned
launcher. The launcher claims the computer's `LocalVolume`, builds a
capability host over the volume's disk and serves it with
`openagent_capability_host.stdio`. Compose it with `VolumeFencedProvider`, so
that the storage record decides which machine, generation and epoch may
write:

    machines = LocalProcessComputers(home, launcher)
    provider = VolumeFencedProvider(machines, machines.volumes)
    broker = TaskComputerBroker(engine, authorizer, provider, machines)
    machines.bind(broker)

A process is not a sandbox. Use it for development, local qualification and
single-user hosts that already trust the tools they run. A move stops the
previous process; when its commands may outlive it, the launcher claims the
volume with `contained=False` and the move completes only after a clean stop
or a host restart.
"""

from __future__ import annotations

import asyncio
import hashlib
import os
import time
from pathlib import Path

from ._guest_channel import GuestChannel
from .capabilities import CapabilityUnavailable
from .computer_tasks import ComputerConnection
from .contracts import canonical_json

_CAP = 16 * 1024 * 1024


class _Machine:
    def __init__(self, channel, generation):
        self.channel, self.generation = channel, generation

    @property
    def alive(self):
        return self.channel.proc.returncode is None and not self.channel.reader.done()


class LocalProcessComputers:
    """One process per placement, started from `launcher` with fixed trailing arguments.

    The launcher receives the volume's fence directory, its disk directory,
    the allocation, the machine identity and the generation. It must claim
    the volume before serving and exit if the claim is refused.
    """

    def __init__(self, home, launcher, *, lease_seconds=60, stop_seconds=15, environment=None):
        self.home = Path(home).resolve(strict=True)
        if self.home.stat().st_uid != os.getuid() or self.home.stat().st_mode & 0o077:
            raise PermissionError("Local computers require a private operator-owned directory")
        if not launcher or not all(isinstance(part, str) and part for part in launcher):
            raise ValueError("An operator launcher command is required")
        if not 0 < lease_seconds <= 300 or not 0 < stop_seconds <= 300:
            raise ValueError("Invalid lease or stop duration")
        self.launcher, self.lease_seconds, self.stop_seconds = tuple(launcher), lease_seconds, stop_seconds
        self.environment = dict(environment if environment is not None else os.environ)
        self.volumes = self.home / "volumes"
        for directory in (self.volumes, self.home / "disks", self.home / "transport"):
            directory.mkdir(mode=0o700, exist_ok=True)
        self.broker = None
        self._machines = {}
        self._opening = asyncio.Lock()

    def bind(self, broker):
        if broker.transport is not self:
            raise ValueError("The broker must use these machines as its transport")
        self.broker = broker

    @staticmethod
    def _name(key, suffix):
        return "local-" + key[:24] + "-" + suffix

    def _disk(self, key):
        disk = self.home / "disks" / key
        disk.mkdir(mode=0o700, exist_ok=True)
        return disk

    async def ensure(self, allocation):
        self._disk(allocation.key)
        return self._name(allocation.key, "a")

    async def place(self, allocation, transfer):
        return self._name(allocation.key, hashlib.sha256(transfer.transfer_id.encode()).hexdigest()[:12])

    async def _start(self, allocation, machine_id):
        from .computer_volumes import LocalVolume

        floor = (await asyncio.to_thread(LocalVolume(self.volumes / allocation.key, allocation.key).state))["floor"]
        generation = floor + 1
        transport = self.home / "transport" / machine_id
        transport.mkdir(mode=0o700, exist_ok=True)
        lock = (transport / "transport.lock").open("a+b")
        try:
            proc = await asyncio.create_subprocess_exec(
                *self.launcher,
                str(self.volumes / allocation.key),
                str(self._disk(allocation.key)),
                allocation.key,
                machine_id,
                str(generation),
                env=self.environment,
                stdin=asyncio.subprocess.PIPE,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.DEVNULL,
                limit=_CAP,
                start_new_session=True,
            )
        except BaseException:
            lock.close()
            raise

        def remove(closed):
            known = self._machines.get(machine_id)
            if known is not None and known.channel is closed:
                self._machines.pop(machine_id, None)

        # The process is the machine: its input stays open while it may serve.
        channel = GuestChannel(proc, lock, (machine_id, generation), 10**7, remove, _CAP)
        machine = _Machine(channel, generation)
        self._machines[machine_id] = machine
        try:
            # The launcher answers only after it holds the volume.
            await channel.request({"type": "catalog"})
        except BaseException:
            await self._stop(machine_id, machine)
            raise
        return machine

    async def connection_at(self, allocation, machine_id, *, admission_epoch, stale_generation=None):
        async with self._opening:
            machine = self._machines.get(machine_id)
            if machine is not None and machine.alive and stale_generation is not None:
                if machine.generation <= stale_generation:
                    # The broker fenced this registration; enroll again under
                    # a new generation after a clean stop of the old one.
                    await self._stop(machine_id, machine)
                    machine = None
            if machine is None or not machine.alive:
                machine = await self._start(allocation, machine_id)
        return ComputerConnection(machine_id, machine_id, machine.generation, time.time() + self.lease_seconds)

    async def connection(self, allocation, machine_id):
        return await self.connection_at(allocation, machine_id, admission_epoch=None)

    async def _stop(self, machine_id, machine):
        """Close the machine's input and wait for its clean stop, killing it only after the deadline."""
        proc = machine.channel.proc
        if proc.returncode is None and not proc.stdin.is_closing():
            proc.stdin.close()
        try:
            async with asyncio.timeout(self.stop_seconds):
                await proc.wait()
        except TimeoutError:
            # A killed launcher never records a clean stop, so the volume
            # keeps refusing a successor whose writer was not contained.
            try:
                proc.kill()
            except ProcessLookupError:
                pass
            await proc.wait()
        await asyncio.gather(machine.channel.reader, return_exceptions=True)
        self._machines.pop(machine_id, None)

    async def halt(self, allocation, machine_id):
        """Stop a placement this controller started. Proof that it stopped is the volume's."""
        machine = self._machines.get(machine_id)
        if machine is not None:
            await self._stop(machine_id, machine)

    async def fence(self, allocation):
        for machine_id in [name for name in self._machines if name.startswith(self._name(allocation.key, ""))]:
            await self.halt(allocation, machine_id)

    async def close(self):
        for machine_id, machine in list(self._machines.items()):
            await self._stop(machine_id, machine)

    def crash(self, machine_id):
        """Kill a placement without letting it stop cleanly, as a failure would."""
        machine = self._machines.get(machine_id)
        if machine is not None and machine.channel.proc.returncode is None:
            machine.channel.proc.kill()

    async def _rpc(self, context, scope, body):
        if self.broker is None:
            raise CapabilityUnavailable("Local computers have no bound access controller")
        lease = await self.broker.admit_target(context, scope.get("host_id"), scope.get("generation"))
        machine = self._machines.get(lease.machine_id)
        if machine is None or not machine.alive or machine.generation != lease.generation:
            raise CapabilityUnavailable("The assigned machine is not running this generation")
        if body["type"] in {"call", "read_resource"}:
            owner = lease.owner if lease.visitor is not None and lease.owner else context.initiator
            body = {**body, "principal": owner.key}
        return await machine.channel.request(body)

    async def catalog(self, context, selectors):
        result = await self._rpc(context, selectors, {"type": "catalog"})
        rows = []
        for manifest in result["servers"]:
            if selectors.get("server", manifest["name"]) == manifest["name"]:
                rows.append(
                    {
                        "host_id": selectors["host_id"],
                        "generation": selectors["generation"],
                        "server": manifest["name"],
                        "version": manifest["version"],
                        "tools": manifest["tools"],
                        "catalog_digest": hashlib.sha256(canonical_json(manifest).encode()).hexdigest(),
                    }
                )
        return {"servers": rows}

    async def _exact(self, context, scope):
        rows = (await self.catalog(context, scope))["servers"]
        if len(rows) != 1 or rows[0]["catalog_digest"] != scope.get("catalog_digest"):
            raise CapabilityUnavailable("The exact remote catalog changed")

    async def call(self, context, scope, name, arguments):
        await self._exact(context, scope)
        body = {"type": "call", "server": scope["server"], "tool": name, "args": arguments}
        admission = scope.get("admission") or {}
        if "ceiling" in admission:
            body["ceiling"] = admission["ceiling"]
        if "control" in admission:
            body["control_epoch"] = admission["control"]
        return await self._rpc(context, scope, body)

    async def read(self, context, scope, uri):
        await self._exact(context, scope)
        return await self._rpc(context, scope, {"type": "read_resource", "server": scope["server"], "uri": uri})
