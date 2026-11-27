"""A durable single-writer fence for a computer's volume on a local POSIX filesystem.

Core's task row says which placement may be used. This record lives with the
volume and says which machine may write it, the lowest generation it may
present and the highest admission epoch already issued. It stays
authoritative when the authority database is restored to an earlier point or
lost, so a retired placement, a superseded generation or a reused epoch is
refused by the storage side on its own.

A writer holds an exclusive kernel lock for as long as its process, or any
process that inherited the handle, lives. Exclusion of a previous writer is
proven by obtaining that lock, never by waiting for a lease to expire or by a
machine's absence from an inventory. The guarantee is exactly as strong as
`flock` on the filesystem that holds the fence directory: a local disk
qualifies, a network filesystem without reliable locks, a block device
attached to several hosts or a remote hypervisor does not and needs the
host's own storage authority behind the same provider hooks.
"""

from __future__ import annotations

import asyncio
import fcntl
import hashlib
import json
import os
import subprocess
import sys
import tempfile
from contextlib import contextmanager
from pathlib import Path

from .capabilities import CapabilityUnavailable
from .contracts import canonical_json

FORMAT = 1


def boot_id():
    """This host's boot identity, or None where it cannot be read."""
    try:
        if sys.platform.startswith("linux"):
            return Path("/proc/sys/kernel/random/boot_id").read_text().strip() or None
        if sys.platform == "darwin":
            value = subprocess.run(
                ["/usr/sbin/sysctl", "-n", "kern.bootsessionuuid"], capture_output=True, text=True, timeout=5
            ).stdout.strip()
            return value or None
    except (OSError, subprocess.SubprocessError):
        return None
    return None


class VolumeBusy(CapabilityUnavailable):
    """A live writer still holds this volume."""


class VolumeClaim:
    """The writer's hold on a volume. Keep it open for as long as the machine may write."""

    def __init__(self, handle, machine_id, generation, volume=None):
        self._handle, self.machine_id, self.generation = handle, machine_id, generation
        self._volume = volume

    def stop(self):
        """Record a clean stop, after every process this writer started has ended, then release."""
        if self._handle is not None and self._volume is not None:
            with self._volume._record() as (record, save):
                writer = record["writer"]
                if writer is not None and (writer["machine"], writer["generation"]) == (
                    self.machine_id,
                    self.generation,
                ):
                    writer["stopped"] = True
                    save()
        self.close()

    def close(self):
        if self._handle is not None:
            self._handle.close()
            self._handle = None

    def __enter__(self):
        return self

    def __exit__(self, *error):
        self.close()


class LocalVolume:
    """The fence of one computer's volume, kept in a private directory."""

    def __init__(self, directory, allocation):
        if not isinstance(allocation, str) or not allocation:
            raise ValueError("A volume belongs to one allocation")
        self.directory, self.allocation = Path(directory), allocation
        self.directory.mkdir(mode=0o700, parents=True, exist_ok=True)

    @contextmanager
    def _record(self):
        """Serialize short record updates across processes and save them durably."""
        path = self.directory / "fence.json"
        with (self.directory / "record.lock").open("a+b") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            record = (
                json.loads(path.read_bytes())
                if path.exists()
                else {
                    "format": FORMAT,
                    "allocation": self.allocation,
                    "writer": None,
                    "floor": 0,
                    "epoch": 0,
                    "retired": {},
                    "admitted": None,
                    "transfers": {},
                    "sealed": False,
                }
            )
            if record.get("format") != FORMAT or record.get("allocation") != self.allocation:
                raise CapabilityUnavailable("This volume belongs to another computer")

            def save():
                with tempfile.NamedTemporaryFile(dir=self.directory, delete=False) as output:
                    output.write(canonical_json(record).encode())
                    output.flush()
                    os.fsync(output.fileno())
                os.replace(output.name, path)
                directory = os.open(self.directory, os.O_RDONLY)
                try:
                    os.fsync(directory)
                finally:
                    os.close(directory)

            yield record, save

    def _hold(self):
        handle = (self.directory / "writer.lock").open("a+b")
        try:
            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            handle.close()
            raise VolumeBusy("A live writer still holds this volume") from None
        return handle

    def _live(self):
        try:
            self._hold().close()
        except VolumeBusy:
            return True
        return False

    def state(self):
        """The storage side's own record."""
        with self._record() as (record, _):
            return json.loads(json.dumps(record))

    def _unproven(self, writer):
        """Whether a writer that released the lock may still have processes that write."""
        if writer is None or writer.get("contained", True) or writer.get("stopped"):
            return False
        current = boot_id()
        return current is None or current == writer.get("boot")

    def claim(self, machine_id, generation, *, contained=True, resume=False):
        """Become the single writer for this machine and generation, or refuse.

        A machine process calls this before it writes and keeps the claim
        open. A sealed volume, a retired placement, a generation that is not
        above every one seen, a machine other than the admitted successor and
        a volume that a live writer still holds are all refused.

        Pass `contained=False` when processes the machine starts can outlive
        it, such as commands in their own sessions on a shared host. Such a
        writer is then excluded only after `VolumeClaim.stop()` or after the
        host restarted, never merely because its own process exited.

        Pass `resume=True` to continue the recorded writer itself: the same
        machine at the same generation, after its previous process released
        the volume and is proven stopped. Nothing newer can have written,
        since the floor is still that generation.
        """
        if not isinstance(machine_id, str) or not machine_id or type(generation) is not int:
            raise ValueError("A machine identity and integer generation are required")
        handle = self._hold()
        try:
            with self._record() as (record, save):
                writer, admitted = record["writer"], record["admitted"]
                successor = admitted is not None and admitted["machine"] == machine_id
                fresh = writer is None and not record["retired"] and record["floor"] == 0
                same = writer is not None and writer["machine"] == machine_id
                if record["sealed"]:
                    raise CapabilityUnavailable("This computer was revoked")
                continuing = bool(resume) and same and writer["generation"] == generation == record["floor"]
                if generation <= record["floor"] and not continuing:
                    raise CapabilityUnavailable("This generation of the computer was already superseded")
                if machine_id in record["retired"] and not successor:
                    raise CapabilityUnavailable("This placement of the computer was retired")
                if not (fresh or same or successor):
                    raise CapabilityUnavailable("This machine is not the computer's admitted placement")
                if self._unproven(writer):
                    raise CapabilityUnavailable("Processes of the previous writer cannot be proven stopped")
                record["writer"] = {
                    "machine": machine_id,
                    "generation": generation,
                    "contained": bool(contained),
                    "boot": boot_id(),
                    "stopped": False,
                }
                record["floor"] = generation
                record["admitted"] = None
                save()
        except BaseException:
            handle.close()
            raise
        return VolumeClaim(handle, machine_id, generation, self)

    def attest(self, machine_id, generation, admission_epoch):
        """Confirm that this live machine and generation write the volume at this epoch.

        The authority calls this before it admits a connection. An epoch
        below one already recorded means the authority forgot admissions it
        issued, as after a restore, and is refused until a transfer
        activates the computer above them.
        """
        with self._record() as (record, save):
            if record["sealed"]:
                raise CapabilityUnavailable("This computer was revoked")
            writer = record["writer"] or {}
            if (writer.get("machine"), writer.get("generation")) != (machine_id, generation):
                raise CapabilityUnavailable("This placement does not hold the computer's volume")
            if type(admission_epoch) is not int or admission_epoch < record["epoch"]:
                raise CapabilityUnavailable("The authority is behind an epoch this volume already admitted")
            if not self._live():
                raise CapabilityUnavailable("The computer's writer is not running")
            if admission_epoch > record["epoch"]:
                record["epoch"] = admission_epoch
                save()

    def exclude(self, transfer, *, kind="fenced"):
        """Prove that no previous placement can write any more, and retire it.

        The proof is the kernel lock: it is obtained only when no process
        holds the volume. Otherwise this raises and nothing changes. Both the
        transfer's source and any writer recorded here are retired, so an
        authority that lost track of the current writer still cannot admit
        a second one. Use `stopped` when the provider also observed the
        machine stop. The same transfer returns the same proof again.
        """
        from .computer_tasks import ComputerExclusion

        subject = [transfer.transfer_id, transfer.source_machine]
        with self._record() as (record, save):
            known = record["transfers"].get(transfer.transfer_id)
            if known is not None:
                if known["subject"] != subject:
                    raise CapabilityUnavailable("This transfer already excluded another placement")
                return ComputerExclusion(known["kind"], known["evidence"], record["epoch"])
            if record["sealed"]:
                raise CapabilityUnavailable("This computer was revoked")
            self._hold().close()
            writer = record["writer"]
            if self._unproven(writer):
                raise CapabilityUnavailable("Processes of the previous writer cannot be proven stopped")
            retired = {transfer.source_machine: transfer.source_generation or 0}
            if writer is not None:
                retired[writer["machine"]] = max(retired.get(writer["machine"], 0), writer["generation"])
            for machine, generation in retired.items():
                record["retired"][machine] = {"generation": generation, "transfer": transfer.transfer_id}
                record["floor"] = max(record["floor"], generation)
            record["writer"], record["admitted"] = None, None
            record["epoch"] = max(record["epoch"], transfer.epoch)
            evidence = hashlib.sha256(
                canonical_json(
                    [self.allocation, subject, kind, sorted(retired.items()), record["floor"], record["epoch"]]
                ).encode()
            ).hexdigest()
            record["transfers"][transfer.transfer_id] = {"subject": subject, "kind": kind, "evidence": evidence}
            save()
            return ComputerExclusion(kind, evidence, record["epoch"])

    def admit(self, transfer, machine_id):
        """Name the one machine that may claim next, after this transfer's exclusion."""
        with self._record() as (record, save):
            known = record["transfers"].get(transfer.transfer_id)
            if known is None or known["subject"] != [transfer.transfer_id, transfer.source_machine]:
                raise CapabilityUnavailable("The previous placement was not excluded for this transfer")
            if record["sealed"]:
                raise CapabilityUnavailable("This computer was revoked")
            writer = record["writer"]
            if writer is not None and writer["machine"] == machine_id:
                return
            if writer is not None:
                raise VolumeBusy("Another placement already writes this volume")
            if machine_id in record["retired"]:
                raise CapabilityUnavailable("This placement of the computer was retired")
            admitted = record["admitted"]
            wanted = {"machine": machine_id, "transfer": transfer.transfer_id}
            if admitted is not None and admitted != wanted:
                raise CapabilityUnavailable("Another successor was already admitted to this volume")
            record["admitted"] = wanted
            save()

    def seal(self):
        """Refuse every later claim, admission and transfer. A live writer must still be stopped."""
        with self._record() as (record, save):
            if not record["sealed"]:
                record["sealed"], record["admitted"] = True, None
                save()


class VolumeFencedProvider:
    """A placement provider whose machines write one `LocalVolume` per computer.

    `machines` provisions and connects machines and names the next one in
    `place`. A machine must claim its volume before it writes; this wrapper
    makes the storage record decide which machine, generation and epoch are
    admitted, and provides the `exclude` hook from the kernel lock alone. It
    never exposes an unchecked `reconnect`.
    """

    _FORWARDED = frozenset(
        {"initialize_capacity", "reserve_allocation_capacity", "capacity", "checkpoint", "read_checkpoint", "suspend_at"}
    )

    def __init__(self, machines, root):
        self.machines, self.root = machines, Path(root)

    def __getattr__(self, name):
        if name in self._FORWARDED:
            return getattr(self.machines, name)
        raise AttributeError(name)

    def volume(self, allocation):
        return LocalVolume(self.root / allocation.key, allocation.key)

    async def ensure(self, allocation):
        return await self.machines.ensure(allocation)

    async def connection(self, allocation, machine_id):
        raise CapabilityUnavailable("A volume-fenced computer connects only at an admission epoch")

    async def connection_at(self, allocation, machine_id, *, admission_epoch, stale_generation=None):
        connect = getattr(self.machines, "connection_at", None)
        if callable(connect):
            conn = await connect(
                allocation, machine_id, admission_epoch=admission_epoch, stale_generation=stale_generation
            )
        else:
            conn = await self.machines.connection(allocation, machine_id)
        await asyncio.to_thread(
            self.volume(allocation).attest, conn.machine_id, conn.generation, admission_epoch
        )
        return conn

    async def exclude(self, allocation, transfer):
        volume = self.volume(allocation)
        halt = getattr(self.machines, "halt", None)
        state = await asyncio.to_thread(volume.state)
        if callable(halt) and transfer.transfer_id not in state["transfers"]:
            # A planned move stops the previous placement first. The volume
            # still decides whether that stop is proven.
            names = {transfer.source_machine}
            if state["writer"] is not None:
                names.add(state["writer"]["machine"])
            for name in sorted(names):
                await halt(allocation, name)
        return await asyncio.to_thread(volume.exclude, transfer)

    async def place(self, allocation, transfer):
        machine = await self.machines.place(allocation, transfer)
        await asyncio.to_thread(self.volume(allocation).admit, transfer, machine)
        return machine

    async def fence(self, allocation):
        await asyncio.to_thread(self.volume(allocation).seal)
        stop = getattr(self.machines, "fence", None)
        if callable(stop):
            await stop(allocation)
