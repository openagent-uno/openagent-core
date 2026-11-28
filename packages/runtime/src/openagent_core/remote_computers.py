"""Task computers placed on remote nodes, moved between them through a sealed canonical volume.

`RemoteComputers` is a placement provider and transport for machines that run
on other hosts ("nodes"). The host decides which node runs a placement: Core
hands it a `PlacementOrder` through the host's `PlacementDispatcher` and never
chooses, trusts or reaches a node by itself. The node then connects back to
this controller (connections start at the node), proves the order with an
HMAC of its secret, and serves the computer over the guest protocol.

Each node writes only its own disk. The authority's copy of a computer is
the canonical volume kept by `SealedVolumes` next to this controller: a move
is a planned transfer in which the previous placement stops, archives its
disk and hands the archive over ("seals"); the next placement starts from
that exact archive. The record admits one writer at a time, refuses retired
placements and generations at or below its floor, and accepts a seal only
from the current writer, once. An old node that comes back after a move can
neither serve the computer again nor replace the canonical volume.

A placement that stopped without sealing (a crashed, powered-off or
partitioned node) cannot be proven stopped: its disk may still be written.
`exclude` raises, the transfer stays in `fencing` and the computer stays
closed, as for any unproven move. Recovering it needs isolation of that node
by the host or an operator's explicit decision outside this contract.

The guarantee is exactly that of the planned move: the archive is what the
previous writer held when it stopped, and nothing it does afterwards reaches
the canonical volume or a turn. It does not provide fencing of a node that
keeps running unobserved, egress closure or live migration of processes.

The connection is TLS in the ordinary configuration: the controller
presents its certificate and requires one from the node, both from the
host's own trust chain (`ssl` contexts the host builds); a node refuses a
controller outside that chain and the controller refuses a node without a
valid certificate. The node's certificate is handed to the host's
`authenticate` with the attestation. Plain TCP exists only when both sides
pass `plaintext=True`, on a loopback address, for a laboratory.

Wire protocol (one JSON object per line on the node's connection):

1. node -> controller ``{"type": "hello", "allocation", "machine",
   "generation", "mac"}``, ``mac = HMAC-SHA256(secret,
   "allocation\\nmachine\\ngeneration")``;
2. controller -> node ``{"type": "welcome", "restore": sha256 | null,
   "archive": base64 | null}`` or ``{"type": "refused", "code"}``;
3. then the guest protocol of `openagent_capability_host.stdio`, plus
   ``{"id", "type": "seal"}`` whose answer carries ``{"sha256", "archive"}``
   after the node stopped its capability host and every process it started.
"""

from __future__ import annotations

import asyncio
import base64
import collections
import contextlib
import fcntl
import hashlib
import hmac
import inspect
import io
import ipaddress
import json
import os
import secrets
import shutil
import ssl as _ssl
import tarfile
import time
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any, Awaitable, Callable, Protocol

from ._guest_channel import GuestChannel
from ._guest_transport import GuestTransport
from .capabilities import CapabilityUnavailable
from .computer_fencing import FenceChallenge, FenceRefused, FencingPolicy, FencingProvider, verify_exclusion
from .computer_tasks import ComputerConnection, ComputerExclusion

# One frame carries a whole archive in this reference transport.
MAX_FRAME = 32 * 1024 * 1024
MAX_ARCHIVE = 24 * 1024 * 1024
# How long a placement of a later controller waits for the earlier
# connection's host to stop before it gives up.
TAKEOVER_WAIT_SECONDS = 30


@dataclass(frozen=True)
class PlacementOrder:
    """What a node needs to run one placement. `secret` never leaves the host's channel to that node."""

    allocation: str
    machine_id: str
    generation: int
    controller: str
    secret: str
    restore_sha256: str | None = None
    target: str | None = None
    # A resumed placement continues the disk its node already holds, at the
    # same generation. The host must deliver it to that node; a node without
    # that disk refuses it instead of starting empty.
    resume: bool = False
    # The issuing controller's lease token (`controller_store.ControllerAuthority`).
    # A node persists the highest token it confirmed for this placement and
    # refuses lower ones; None for a controller without an authority.
    controller_token: int | None = None

    def to_wire(self) -> dict[str, Any]:
        wire = asdict(self)
        if wire["controller_token"] is None:
            # Nodes from before the recipient fencing contract know no such field.
            del wire["controller_token"]
        return wire

    @classmethod
    def from_wire(cls, wire: dict[str, Any]) -> "PlacementOrder":
        known = {name for name in cls.__dataclass_fields__}
        return cls(**{key: value for key, value in wire.items() if key in known})


class PlacementDispatcher(Protocol):
    """The host's side: choose a node it authorizes, deliver the order, release it."""

    async def start(self, order: PlacementOrder) -> None:
        """Deliver the order to a node. Idempotent for (machine_id, generation).

        A `resume` order goes to the node that already ran this machine and
        generation; any other order to a node the host authorizes for it."""
        ...

    async def stop(self, allocation: str, machine_id: str) -> None:
        """Release a placement's node resources once it sealed, or on revocation."""
        ...

    # Optional:
    # async def authenticate(self, order: PlacementOrder, attestation: Any) -> bool
    #     The host's proof of which node connected for `order` (for example a
    #     document its node registry signed for the node that took the order).
    #     When present, a connection is accepted only if it returns True.
    #
    # async def authorized(self, order: PlacementOrder) -> bool
    #     Whether the placement serving `order` may keep producing effects now
    #     (its order still current, its node still admitted). When present it
    #     is asked every `authorize_seconds` for each open channel: False
    #     closes the channel, and so does a whole lease without True.


# Version of the open-channel authorization contract: 1 means RemoteComputers
# asks a dispatcher's `authorized(order)` for every open channel and closes
# the channel on False or after a lease without an answer. A host reads it
# to know whether a withdrawn permission ends channels already open; with an
# older runtime (no constant) it does not.
CHANNEL_AUTHORIZATION_CONTRACT = 1

# Version of the recipient fencing contract: 1 means a node persists the
# highest controller token it confirmed for a placement, confirms it in its
# hello, refuses orders and requests with a lower token, and lets a higher one
# take the placement over once the previous connection's host stopped.
RECIPIENT_FENCING_CONTRACT = 1

# Version of the recoverability contract: 1 means `SealedVolumes.verify`
# reads a computer's canonical archive from the controller's store, checks
# its digest and that it opens, and says whether the computer can start from
# it on any node now (see its docstring for the states).
RECOVERABILITY_CONTRACT = 1

# Version of the idle release contract: 1 means a node seals on
# `{"type": "seal", "if_idle": true}` only when its capability host reports
# nothing running (`CapabilityHost.activity()`), and otherwise answers
# `{"busy": true}` and keeps serving. A controller with `idle_seconds` then
# seals placements nobody uses and stops their nodes; the computer is
# `suspended` and starts again from that seal on its next use. A host reads
# it to know whether idle computers release their nodes.
IDLE_SEAL_CONTRACT = 1

# Version of the streamed archive contract: 1 means a node seals on
# `{"type": "seal", "stream": true}` into an archive file of any size and
# serves it in bounded pieces (`chunk`), and restores from pieces sent after
# its welcome; the controller writes pieces to its store resumably. A disk
# larger than MAX_ARCHIVE then leaves its node: a move or a drain carries it.
ARCHIVE_STREAM_CONTRACT = 1
STREAM_CHUNK = 1024 * 1024


class StaleController(CapabilityUnavailable):
    code = "stale_controller"


class ComputerBusy(CapabilityUnavailable):
    """The computer is running work, so it is not stopped as idle."""

    code = "computer_busy"


class RecipientFence:
    """A node's record of the highest controller token it confirmed for one placement.

    `admit(token)` is the takeover boundary on the node: under an exclusive
    lock it refuses a token below the recorded one and persists a higher one
    (written, synced and renamed) before the node answers. `holding(token)`
    keeps a shared lock while a request of that token is handed to the host,
    so a request is either admitted before a later token was recorded or
    refused after it, never in between.
    """

    def __init__(self, directory):
        self.directory = Path(directory)
        self.directory.mkdir(mode=0o700, parents=True, exist_ok=True)
        self.file = self.directory / "controller.json"

    @contextlib.contextmanager
    def _locked(self, mode):
        with (self.directory / "controller.lock").open("a+b") as lock:
            fcntl.flock(lock, mode)
            yield

    def _read(self) -> int:
        try:
            value = json.loads(self.file.read_text())["token"]
        except FileNotFoundError:
            return 0
        if type(value) is not int or value < 0:
            raise CapabilityUnavailable("The node's controller fence record is unreadable")
        return value

    def current(self) -> int:
        with self._locked(fcntl.LOCK_SH):
            return self._read()

    def admit(self, token: int) -> int:
        if type(token) is not int or token < 1:
            raise ValueError("A controller token is a positive integer")
        with self._locked(fcntl.LOCK_EX):
            recorded = self._read()
            if token < recorded:
                raise StaleController("A later controller holds this placement")
            if token > recorded:
                temporary = self.file.with_suffix(".tmp")
                with temporary.open("w") as handle:
                    handle.write(json.dumps({"token": token, "at": round(time.time(), 3)}))
                    handle.flush()
                    os.fsync(handle.fileno())
                os.replace(temporary, self.file)
                directory = os.open(self.directory, os.O_RDONLY)
                try:
                    os.fsync(directory)
                finally:
                    os.close(directory)
            return token

    @contextlib.contextmanager
    def holding(self, token: int):
        with self._locked(fcntl.LOCK_SH):
            if token < self._read():
                raise StaleController("A later controller holds this placement")
            yield


def order_mac(secret: str, allocation: str, machine: str, generation: int) -> str:
    message = f"{allocation}\n{machine}\n{generation}".encode()
    return hmac.new(secret.encode(), message, hashlib.sha256).hexdigest()


class ArchiveTooLarge(ValueError):
    """The disk does not fit this transport's archive limit; nothing larger was held in memory."""


class _BoundedBuffer(io.BytesIO):
    def __init__(self, limit):
        super().__init__()
        self.limit = limit

    def write(self, data):
        if self.tell() + len(data) > self.limit:
            raise ArchiveTooLarge("The computer's disk exceeds this transport's archive limit")
        return super().write(data)


def disk_bytes(directory: Path, stop_above: int | None = None) -> int:
    """The bytes of a disk's regular files, from metadata only (nothing is read)."""
    total = 0
    for path in Path(directory).rglob("*"):
        if path.is_file() and not path.is_symlink():
            total += path.stat().st_size
            if stop_above is not None and total > stop_above:
                break
    return total


def archive_directory(directory: Path) -> bytes:
    """A deterministic archive of a disk: sorted entries, fixed owner and times.

    Bounded: a disk whose files alone exceed `MAX_ARCHIVE` is refused before
    anything is read, and the archive itself never grows past the limit in
    memory (`ArchiveTooLarge`)."""
    if disk_bytes(directory, stop_above=MAX_ARCHIVE) > MAX_ARCHIVE:
        raise ArchiveTooLarge("The computer's disk exceeds this transport's archive limit")
    buffer = _BoundedBuffer(MAX_ARCHIVE)
    _write_archive(directory, buffer)
    return buffer.getvalue()


def _sorted_tree(directory: Path):
    """Every entry under directory in a fixed order, one directory listed at a time."""
    with os.scandir(directory) as listing:
        entries = sorted(listing, key=lambda entry: entry.name)
    for entry in entries:
        path = Path(entry.path)
        yield path
        if entry.is_dir(follow_symlinks=False):
            yield from _sorted_tree(path)


def _write_archive(directory: Path, fileobj) -> None:
    with tarfile.open(fileobj=fileobj, mode="w", format=tarfile.PAX_FORMAT) as archive:
        for path in _sorted_tree(Path(directory)):
            if path.is_symlink() or not (path.is_file() or path.is_dir()):
                continue
            info = archive.gettarinfo(str(path), arcname=str(path.relative_to(directory)))
            info.uid = info.gid = 0
            info.uname = info.gname = ""
            info.mtime = 0
            info.mode &= 0o755
            if path.is_file():
                with path.open("rb") as stream:
                    archive.addfile(info, stream)
            else:
                archive.addfile(info)
            archive.members = []


def archive_directory_to(directory: Path, target: Path) -> tuple[str, int]:
    """The same deterministic archive, written to a file of any size: (sha256, bytes).

    The same disk gives the same bytes, so an interrupted transfer resumes
    where it stopped."""
    target = Path(target)
    with target.open("wb") as stream:
        _write_archive(directory, stream)
    digest, size = hashlib.sha256(), 0
    with target.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1 << 20), b""):
            digest.update(chunk)
            size += len(chunk)
    return digest.hexdigest(), size


def restore_archive_file(path: Path, sha256: str, directory: Path) -> None:
    """Restore a disk from an archive file, read as a stream."""
    digest = hashlib.sha256()
    with Path(path).open("rb") as stream:
        for chunk in iter(lambda: stream.read(1 << 20), b""):
            digest.update(chunk)
    if digest.hexdigest() != sha256:
        raise ValueError("The archive does not match its digest")
    directory = Path(directory)
    # Read as a stream, one entry at a time: the entries' metadata is never
    # held as a whole list, however many files the disk has.
    with Path(path).open("rb") as stream, tarfile.open(fileobj=stream, mode="r|") as archive:
        for member in archive:
            if not (member.isfile() or member.isdir()) or member.name.startswith("/") or ".." in Path(member.name).parts:
                raise ValueError("The archive holds an entry outside the disk")
            archive.extract(member, directory, filter="data")
            # TarFile keeps every entry read; a disk of many files must not.
            archive.members = []


def restore_archive(data: bytes, sha256: str, directory: Path) -> None:
    if hashlib.sha256(data).hexdigest() != sha256:
        raise ValueError("The archive does not match its digest")
    directory = Path(directory)
    with tarfile.open(fileobj=io.BytesIO(data), mode="r") as archive:
        for member in archive.getmembers():
            if not (member.isfile() or member.isdir()) or member.name.startswith("/") or ".." in Path(member.name).parts:
                raise ValueError("The archive holds an entry outside the disk")
        archive.extractall(directory, filter="data")


class VolumeRefused(CapabilityUnavailable):
    def __init__(self, code: str, message: str):
        super().__init__(message)
        self.code = code


class SealedVolumes:
    """The canonical volume of each computer, in the authority's volume store.

    The record keeps the admitted successor, the live writer, retired
    placements, the generation floor, the highest admission epoch, every
    sealed archive and the proof of each transfer. By default the store is
    the authority's own disk (`FileVolumeStore`: records under an exclusive
    file lock, so concurrent controllers on this host agree). A host can pass
    a `controller_store.SqlVolumeStore` instead: the records are then written
    only under that controller's current lease, and another controller can
    take over from the same database.
    """

    def __init__(self, root_or_store):
        from .controller_store import FileVolumeStore

        if isinstance(root_or_store, (str, os.PathLike)):
            self.store = FileVolumeStore(root_or_store)
            self.root = Path(root_or_store)
        else:
            self.store = root_or_store
        self.archives = getattr(self.store, "archives", self.store)

    def _record(self, allocation):
        return self.store.record(allocation)

    def state(self, allocation) -> dict[str, Any]:
        with self._record(allocation) as (record, _):
            return json.loads(json.dumps(record))

    def begin(self, allocation, machine, generation) -> str | None:
        """Admit `machine` at `generation` as the only writer. Returns the archive it starts from."""
        with self._record(allocation) as (record, save):
            if record["revoked"]:
                raise VolumeRefused("revoked", "The computer was revoked")
            if machine in record["retired"]:
                raise VolumeRefused("retired", "This placement was retired by a move")
            if generation <= record["floor"]:
                raise VolumeRefused("stale_generation", "This generation is at or below the volume's floor")
            writer = record["writer"]
            if writer is not None and writer["machine"] != machine:
                raise VolumeRefused("busy", "Another placement writes this computer")
            if record["admitted"] is not None and record["admitted"] != machine:
                raise VolumeRefused("not_admitted", "Another placement is admitted next")
            if writer is not None:
                # The same placement reconnecting continues its own disk: never
                # restarted from an older archive, never at another generation.
                if writer["generation"] != generation:
                    raise VolumeRefused("stale_generation", "This placement continues at its own generation")
                if record.pop("parked", None) is not None:
                    save()
                return None
            if record["latest"] is not None and not self.archives.has_archive(allocation, record["latest"]):
                # The decisions say which archive the computer continues from;
                # without those bytes it is never started empty instead.
                raise VolumeRefused("volume_unavailable", "The sealed archive this computer continues from is not available")
            if record["latest"] is not None:
                # Intact before anyone is admitted: a damaged archive leaves
                # no writer behind, so the computer starts once it is repaired.
                self.check(allocation, record["latest"])
            record["writer"] = {"machine": machine, "generation": generation}
            record["admitted"] = machine
            record["floor"] = max(record["floor"], generation - 1)
            save()
            return record["latest"]

    def attest(self, allocation, machine, generation, epoch) -> None:
        with self._record(allocation) as (record, save):
            writer = record["writer"]
            if writer != {"machine": machine, "generation": generation}:
                raise VolumeRefused("not_writer", "Only the live writer may be admitted")
            if epoch is not None:
                if epoch < record["epoch"]:
                    raise VolumeRefused("stale_epoch", "This admission epoch is below one already issued")
                record["epoch"] = epoch
            save()

    def seal(self, allocation, machine, generation, data: bytes, sha256: str) -> str:
        """Accept the stopped writer's archive once, retire it, and make it canonical."""
        return self._seal(allocation, machine, generation, data, sha256, retire=True)

    def suspend(self, allocation, machine, generation, data: bytes, sha256: str) -> str:
        """Accept an idle writer's archive and make it canonical, keeping its placement.

        The generation is closed (the floor rises to it) but the placement is
        not retired: the same computer starts again from this archive at a
        higher generation when it is next used, on whichever node the host
        chooses. A move away from it later retires it then."""
        return self._seal(allocation, machine, generation, data, sha256, retire=False)

    def _seal(self, allocation, machine, generation, data, sha256, *, retire):
        if hashlib.sha256(data).hexdigest() != sha256:
            raise VolumeRefused("digest_mismatch", "The archive does not match its digest")
        # Content-addressed, written first and outside the record's
        # transaction: an archive no record names is never used.
        with self._record(allocation) as (record, _):
            if record["writer"] != {"machine": machine, "generation": generation}:
                raise VolumeRefused("not_writer", "Only the live writer may seal the computer")
        self.archives.write_archive(allocation, sha256, data)
        with self._record(allocation) as (record, save):
            if record["writer"] != {"machine": machine, "generation": generation}:
                raise VolumeRefused("not_writer", "Only the live writer may seal the computer")
            record["archives"][sha256] = {"machine": machine, "generation": generation, "at": round(time.time(), 3),
                                          **({} if retire else {"suspended": True})}
            record["latest"] = sha256
            if retire:
                record["retired"] = sorted({*record["retired"], machine})
            record["writer"] = None
            record["admitted"] = None
            record["floor"] = max(record["floor"], generation)
            save()
            return sha256

    @property
    def streams(self) -> bool:
        """Whether the archive store takes archives in bounded, resumable pieces."""
        return callable(getattr(self.archives, "append_archive", None))

    def park(self, allocation, machine, generation) -> None:
        """Record that the live writer stopped on its own disk (too large to carry)."""
        with self._record(allocation) as (record, save):
            if record["writer"] != {"machine": machine, "generation": generation}:
                raise VolumeRefused("not_writer", "Only the live writer may be parked")
            record["parked"] = {"machine": machine, "generation": generation, "at": round(time.time(), 3)}
            save()

    def seal_streamed(self, allocation, machine, generation, sha256: str, *, retire: bool = True) -> str:
        """Make an archive already received in pieces (and committed) canonical, as seal does."""
        if not self.archives.has_archive(allocation, sha256):
            raise VolumeRefused("volume_unavailable", "The streamed archive was not committed")
        with self._record(allocation) as (record, save):
            if record["writer"] != {"machine": machine, "generation": generation}:
                raise VolumeRefused("not_writer", "Only the live writer may seal the computer")
            record["archives"][sha256] = {"machine": machine, "generation": generation, "at": round(time.time(), 3), "streamed": True,
                                          **({} if retire else {"suspended": True})}
            record["latest"] = sha256
            if retire:
                record["retired"] = sorted({*record["retired"], machine})
            record["writer"] = None
            record["admitted"] = None
            record.pop("parked", None)
            record["floor"] = max(record["floor"], generation)
            save()
            return sha256

    def check(self, allocation, sha256) -> int:
        """The archive's size once its bytes are read and match their digest (bounded memory)."""
        from .controller_store import VolumeUnavailable

        if not self.streams:
            return len(self.read(allocation, sha256))
        digest, size = hashlib.sha256(), 0
        try:
            with self.archives.open_archive(allocation, sha256) as stream:
                for chunk in iter(lambda: stream.read(1 << 20), b""):
                    digest.update(chunk)
                    size += len(chunk)
        except VolumeUnavailable as exc:
            raise VolumeRefused("volume_unavailable", str(exc)) from None
        if digest.hexdigest() != sha256:
            raise VolumeRefused("corrupt", "A sealed archive no longer matches its digest")
        return size

    def read(self, allocation, sha256) -> bytes:
        from .controller_store import VolumeUnavailable

        try:
            data = self.archives.read_archive(allocation, sha256)
        except VolumeUnavailable as exc:
            raise VolumeRefused("volume_unavailable", str(exc)) from None
        if hashlib.sha256(data).hexdigest() != sha256:
            raise VolumeRefused("corrupt", "A sealed archive no longer matches its digest")
        return data

    def verify(self, allocation) -> dict[str, Any]:
        """Whether this computer can be recovered now from this controller's store alone.

        Reads the canonical archive the record names from the store (never
        from a node), checks its digest and that it opens as an archive. The
        answer separates what is known:

        - ``state``: ``verified`` (present, intact, readable), ``missing``
          (the store does not have it or cannot be reached now), ``corrupt``
          (its bytes no longer match), ``unreadable`` (intact bytes that do
          not open), or ``no_seal`` (never sealed: its data exist only on the
          disk of its node);
        - ``recoverable``: verified and no live writer, so the computer
          starts from these bytes on any node with nothing written after
          them; with a live writer, writes since the seal exist only on its
          node (``writesSinceSealOnNode``).

        It changes nothing and is safe to call at any time
        (``RECOVERABILITY_CONTRACT``).
        """
        record = self.state(allocation)
        latest, writer = record["latest"], record["writer"]
        report: dict[str, Any] = {"contract": RECOVERABILITY_CONTRACT, "latest": latest, "checkedAt": round(time.time(), 3),
                                  "writer": writer, "revoked": bool(record.get("revoked"))}
        if latest is None:
            report.update(state="no_seal", recoverable=False, writesSinceSealOnNode=writer is not None)
            return report
        entry = record["archives"].get(latest, {})
        report.update(sealedAt=entry.get("at"), generation=entry.get("generation"), suspended=bool(entry.get("suspended")))
        try:
            size = self.check(allocation, latest)
        except VolumeRefused as exc:
            report.update(state="corrupt" if exc.code == "corrupt" else "missing", recoverable=False, reason=exc.code,
                          writesSinceSealOnNode=writer is not None)
            return report
        except Exception:
            report.update(state="missing", recoverable=False, reason="store_unreachable", writesSinceSealOnNode=writer is not None)
            return report
        try:
            # Listed as a stream: a large archive is never held in memory.
            with (self.archives.open_archive(allocation, latest) if self.streams
                  else contextlib.nullcontext(io.BytesIO(self.read(allocation, latest)))) as stream:
                with tarfile.open(fileobj=stream, mode="r|*") as archive:
                    entries = sum(1 for _ in archive)
        except (tarfile.TarError, OSError, EOFError):
            report.update(state="unreadable", recoverable=False, bytes=size, writesSinceSealOnNode=writer is not None)
            return report
        report.update(state="verified", bytes=size, entries=entries, recoverable=writer is None and not report["revoked"],
                      writesSinceSealOnNode=writer is not None)
        return report

    def proof(self, allocation, transfer) -> ComputerExclusion | None:
        """The transfer's proof once its source sealed; also records it."""
        with self._record(allocation) as (record, save):
            known = record["transfers"].get(transfer.transfer_id)
            if known is not None:
                return ComputerExclusion(known.get("kind", "stopped"), known["sha256"], epoch=known["epoch"])
            source = transfer.source_machine
            sealed = [sha for sha, row in record["archives"].items()
                      if row["machine"] == source and (transfer.source_generation is None or row["generation"] == transfer.source_generation)]
            if record["latest"] not in sealed:
                return None
            if source not in record["retired"]:
                if record["writer"] is not None:
                    return None
                # Suspended while idle: its last seal is canonical and nothing
                # writes it. Moving it away retires that placement now.
                record["retired"] = sorted({*record["retired"], source})
            record["transfers"][transfer.transfer_id] = {"sha256": record["latest"], "epoch": record["epoch"]}
            save()
            return ComputerExclusion("stopped", record["latest"], epoch=record["epoch"])

    def challenge(self, allocation, transfer, policy: FencingPolicy) -> FenceChallenge:
        """The fencing challenge of this transfer's lost writer, kept with the record."""
        with self._record(allocation) as (record, save):
            if record["revoked"]:
                raise VolumeRefused("revoked", "The computer was revoked")
            fences = record.setdefault("fences", {})
            known = fences.get(transfer.transfer_id)
            if known is not None:
                challenge = FenceChallenge.from_wire(known)
                if challenge.machine == transfer.source_machine and time.time() <= challenge.expires_at:
                    return challenge
            writer = record["writer"]
            generation = transfer.source_generation if transfer.source_generation is not None else (writer or {}).get("generation")
            if writer is None or writer["machine"] != transfer.source_machine or writer["generation"] != generation:
                raise VolumeRefused("not_writer", "Only the volume's writer of record can be fenced")
            challenge = FenceChallenge.issue(policy, allocation=allocation, transfer_id=transfer.transfer_id,
                                             machine=transfer.source_machine, generation=generation, epoch=record["epoch"])
            fences[transfer.transfer_id] = challenge.to_wire()
            save()
            return challenge

    def fence(self, allocation, transfer, challenge: FenceChallenge, digest: str) -> ComputerExclusion:
        """Retire the excluded writer after a verified proof; the same transfer returns the same exclusion."""
        with self._record(allocation) as (record, save):
            known = record["transfers"].get(transfer.transfer_id)
            if known is not None:
                return ComputerExclusion(known.get("kind", "stopped"), known["sha256"], epoch=known["epoch"])
            stored = record.get("fences", {}).get(transfer.transfer_id)
            if stored is None or stored["nonce"] != challenge.nonce:
                raise VolumeRefused("unknown_challenge", "The proof answers a challenge this record did not issue")
            if record["writer"] != {"machine": challenge.machine, "generation": challenge.generation}:
                raise VolumeRefused("not_writer", "The writer of record changed since the challenge")
            record["retired"] = sorted({*record["retired"], challenge.machine})
            record["writer"] = None
            record["admitted"] = None
            record["floor"] = max(record["floor"], challenge.generation)
            record["transfers"][transfer.transfer_id] = {"sha256": digest, "epoch": record["epoch"], "kind": "fenced",
                                                         "continuity": challenge.continuity, "resumesFrom": record["latest"]}
            save()
            return ComputerExclusion("fenced", digest, epoch=record["epoch"])

    def admit(self, allocation, transfer, machine) -> None:
        with self._record(allocation) as (record, save):
            if record["revoked"]:
                raise VolumeRefused("revoked", "The computer was revoked")
            if transfer.transfer_id not in record["transfers"]:
                raise VolumeRefused("unproven", "The transfer has no proof yet")
            if record["admitted"] not in (None, machine):
                raise VolumeRefused("not_admitted", "Another placement is admitted next")
            record["admitted"] = machine
            save()

    def revoke(self, allocation) -> None:
        with self._record(allocation) as (record, save):
            record["revoked"], record["admitted"] = True, None
            save()


class _SocketProcess:
    """The proc-like face `GuestChannel` expects, over a node's network connection."""

    class _Input:
        def __init__(self, writer):
            self.writer = writer

        def write(self, data):
            self.writer.write(data)

        async def drain(self):
            await self.writer.drain()

        def is_closing(self):
            return self.writer.is_closing()

        def close(self):
            self.writer.close()

    def __init__(self, reader, writer):
        self.stdout, self.stdin = reader, self._Input(writer)
        self._writer = writer
        self.returncode = None

    def kill(self):
        self._writer.close()

    async def wait(self):
        with contextlib.suppress(Exception):
            await self._writer.wait_closed()
        self.returncode = 0
        return 0


class _NoLock:
    def close(self):
        pass


class _Machine:
    def __init__(self, channel, generation, allocation, order=None):
        self.channel, self.generation, self.allocation, self.order = channel, generation, allocation, order
        # The token every request carries, confirmed by the node in its hello.
        self.fence = None if order is None else order.controller_token
        # When the host last confirmed this placement may keep serving.
        self.confirmed = time.monotonic()
        # Whether its node seals only when idle (`IDLE_SEAL_CONTRACT`).
        self.idle_seal = False
        # Whether its node seals and restores archives in pieces.
        self.archive_stream = False

    @property
    def alive(self):
        return not self.channel.reader.done() and not self.channel.proc.stdin.is_closing()


class RemoteComputers(GuestTransport):
    """Placements on nodes chosen by the host, with a canonical volume sealed between them.

        dispatcher = HostDispatcher(...)        # the host's adapter
        machines = RemoteComputers(home, dispatcher, listen=("0.0.0.0", 7700), advertise="ctl.example:7700")
        await machines.start()
        broker = TaskComputerBroker(engine, authorizer, machines, machines)
        machines.bind(broker)
    """

    def __init__(self, home, dispatcher: PlacementDispatcher, *, listen=("127.0.0.1", 0), advertise=None,
                 lease_seconds=60, connect_seconds=60, seal_seconds=60, ssl=None, plaintext=False,
                 fencing: FencingProvider | None = None, fencing_policy: FencingPolicy | None = None,
                 authorize_seconds=5, volumes: "SealedVolumes | None" = None, authority=None,
                 authority_interval: float | None = None, idle_seconds: float | None = None):
        self.home = Path(home).resolve(strict=True)
        if self.home.stat().st_uid != os.getuid() or self.home.stat().st_mode & 0o077:
            raise PermissionError("Remote computers require a private operator-owned directory")
        if not 0 < lease_seconds <= 300 or not 0 < connect_seconds <= 600 or not 0 < seal_seconds <= 600:
            raise ValueError("Invalid lease, connect or seal duration")
        if not 0 < authorize_seconds <= lease_seconds:
            raise ValueError("The authorization check runs at least once per lease")
        self.authorize_seconds = authorize_seconds
        if idle_seconds is not None and (type(idle_seconds) not in (int, float) or not 1 <= idle_seconds <= 86400):
            raise ValueError("An idle release waits between one second and one day")
        # How long a placement stays without requests or turns before it is
        # sealed and its node released; None keeps placements until moved.
        self.idle_seconds = idle_seconds
        self._idler = None
        # What the idle release did, for the host's view and its tests.
        self.releases = collections.deque(maxlen=256)
        # Streamed archive transfers (where each began), for the host's view.
        self.transfers = collections.deque(maxlen=256)
        self._watch = None
        if ssl is None:
            if not plaintext or not _loopback(listen[0]):
                raise ValueError("Remote computers require TLS; plain TCP is a loopback laboratory option only")
        elif not isinstance(ssl, _ssl.SSLContext) or ssl.verify_mode != _ssl.CERT_REQUIRED:
            raise ValueError("The controller's TLS context must require the node's certificate")
        self.ssl = ssl
        if fencing_policy is not None and fencing_policy.reliable and fencing_policy.continuity != "last-seal":
            raise ValueError("Remote placements keep only their own disks: they resume from the last seal")
        self.fencing, self.fencing_policy = fencing, fencing_policy
        self.dispatcher, self.listen, self.advertise = dispatcher, listen, advertise
        self.lease_seconds, self.connect_seconds, self.seal_seconds = lease_seconds, connect_seconds, seal_seconds
        # The volume records: on this host's disk by default, or the host's
        # durable store (`controller_store.SqlVolumeStore`) under `authority`,
        # a `controller_store.ControllerAuthority` naming the one active
        # controller of this scope. Without an authority this controller is
        # always active, as before.
        self.volumes = volumes if volumes is not None else SealedVolumes(self.home / "volumes")
        self.authority = authority
        if authority is not None:
            interval = authority_interval if authority_interval is not None else (authority.ttl - authority.margin) / 3
            if not 0 < interval <= (authority.ttl - authority.margin) / 2:
                raise ValueError("Renew the controller lease at least twice within its lease less the margin")
            self.authority_interval = interval
        self._hold = None
        self.broker = None
        self._machines: dict[str, _Machine] = {}
        self._orders: dict[str, tuple[PlacementOrder, asyncio.Future]] = {}
        self._targets: dict[str, str | None] = {}
        self._opening = asyncio.Lock()
        self._server = None
        self.refusals: list[dict[str, Any]] = []

    def bind(self, broker):
        if broker.transport is not self:
            raise ValueError("The broker must use these machines as its transport")
        self.broker = broker

    async def start(self):
        self._server = await asyncio.start_server(self._accept, *self.listen, limit=MAX_FRAME, ssl=self.ssl)
        host, port = self._server.sockets[0].getsockname()[:2]
        self.address = self.advertise or f"{host}:{port}"
        self._watch = asyncio.create_task(self._watch_authorization())
        if self.idle_seconds is not None:
            self._idler = asyncio.create_task(self._watch_idle())
        if self.authority is not None:
            # The endpoint nodes reach while this controller is the active one.
            self.authority.endpoint = self.address
            self._hold = asyncio.create_task(self.authority.maintain(self.authority_interval, self._authority_changed))
        return self.address

    @property
    def active(self) -> bool:
        """Whether this controller may act now (always, without an authority)."""
        return self.authority is None or self.authority.active

    def _require_active(self):
        if not self.active:
            raise CapabilityUnavailable("This computer controller is not the active one")

    def _token(self):
        """The lease token orders carry; None without an authority (one controller, as before)."""
        if self.authority is None:
            return None
        token = self.authority.token
        if token is None:
            raise CapabilityUnavailable("This computer controller is not the active one")
        return token

    def _authority_changed(self, active):
        if not active:
            # Taken over, expired or the store is unreachable: nothing this
            # controller holds may keep producing effects.
            for machine_id, machine in list(self._machines.items()):
                self._deauthorize(machine_id, machine, "controller_inactive")
            for machine_id, (order, ready) in list(self._orders.items()):
                if not ready.done():
                    ready.set_exception(CapabilityUnavailable("This computer controller is no longer the active one"))

    async def _watch_authorization(self):
        """Close open channels whose placement the host no longer authorizes.

        The host's `authorized(order)` answers whether the placement serving
        this order may keep producing effects (its order is still current,
        its node still admitted). False closes the channel at once; without
        a positive answer for a whole lease the channel is closed too. This
        is the end of a permission, not proof that the node stopped: moving
        the computer still needs its seal or an exclusion proof."""
        while True:
            await asyncio.sleep(self.authorize_seconds if self.authority is None else min(self.authorize_seconds, self.authority_interval))
            if not self.active:
                # Seen here too, between two renewals: a paused or partitioned
                # controller closes its channels before anyone can take over.
                self._authority_changed(False)
                continue
            authorized = getattr(self.dispatcher, "authorized", None)
            if not callable(authorized):
                continue
            for machine_id, machine in list(self._machines.items()):
                if not machine.alive or machine.order is None:
                    continue
                try:
                    async with asyncio.timeout(self.authorize_seconds):
                        answer = await authorized(machine.order)
                except asyncio.CancelledError:
                    raise
                except Exception:
                    answer = None
                if answer is True:
                    machine.confirmed = time.monotonic()
                elif answer is False:
                    self._deauthorize(machine_id, machine, "deauthorized")
                elif time.monotonic() - machine.confirmed >= self.lease_seconds:
                    self._deauthorize(machine_id, machine, "authorization_lapsed")

    async def _watch_idle(self):
        """Release placements nobody uses: sealed, node stopped, computer suspended.

        A placement is a candidate once it has had no request for
        `idle_seconds`, its node supports the idle seal and nothing is
        pending on its channel. The broker decides (no turn holds the
        computer) and the node seals only if its host reports nothing
        running: no admitted call, no work kept on purpose such as a
        background shell. Anything else leaves it serving."""
        interval = min(self.idle_seconds / 4, 5.0)
        while True:
            await asyncio.sleep(interval)
            if not self.active or self.broker is None:
                continue
            now = time.monotonic()
            for machine_id, machine in list(self._machines.items()):
                if (not machine.alive or not machine.idle_seal or machine.channel.pending
                        or now - machine.channel.used < self.idle_seconds):
                    continue
                try:
                    outcome = await self.broker.release_idle(machine.allocation, idle_seconds=self.idle_seconds)
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    outcome = "failed:" + (getattr(exc, "code", None) or type(exc).__name__)
                if outcome is not None:
                    self.releases.append({"allocation": machine.allocation, "machine": machine_id,
                                          "generation": machine.generation, "outcome": outcome,
                                          "at": round(time.time(), 3)})

    async def suspend_at(self, allocation, epoch):
        """Seal an idle placement and release its node; the computer keeps its identity.

        Refused with `ComputerBusy` while its host is running anything, and
        with `CapabilityUnavailable` when its placement is not connected (its
        unsealed writes exist only on its node). Repeated after a seal, it
        changes nothing."""
        self._require_active()
        key = allocation.key
        live = [(machine_id, machine) for machine_id, machine in self._machines.items()
                if machine.allocation == key and machine.alive]
        if not live:
            state = await asyncio.to_thread(self.volumes.state, key)
            if state["writer"] is None:
                return
            raise CapabilityUnavailable("The computer's placement is not connected, so it cannot be sealed now")
        machine_id, machine = live[0]
        if not machine.idle_seal:
            raise ComputerBusy("The computer's node cannot confirm that nothing is running")
        try:
            async with asyncio.timeout(self.seal_seconds):
                result = await machine.channel.request(_fenced({"type": "seal", "if_idle": True}, machine.fence))
        except TimeoutError as exc:
            raise ComputerBusy("The computer's node did not answer the idle seal in time") from exc
        if result.get("busy"):
            raise ComputerBusy("The computer is still running work")
        if result.get("parked"):
            # Too large to carry: the node ended the placement and kept its
            # disk. The writer stays recorded, so the computer resumes on
            # that node, exclusively, at the same generation.
            await asyncio.to_thread(self.volumes.park, key, machine_id, machine.generation)
            machine.channel.proc.kill()
            await asyncio.gather(machine.channel.reader, return_exceptions=True)
            with contextlib.suppress(Exception):
                async with asyncio.timeout(self.seal_seconds):
                    await self.dispatcher.stop(key, machine_id)
            return "parked"
        data = base64.b64decode(result["archive"], validate=True)
        await asyncio.to_thread(self.volumes.suspend, key, machine_id, machine.generation, data, result["sha256"])
        machine.channel.proc.kill()
        await asyncio.gather(machine.channel.reader, return_exceptions=True)
        with contextlib.suppress(Exception):
            async with asyncio.timeout(self.seal_seconds):
                await self.dispatcher.stop(key, machine_id)

    def _deauthorize(self, machine_id, machine, code):
        self.refusals.append({"code": code, "machine": machine_id, "generation": machine.generation})
        if self._machines.get(machine_id) is machine:
            self._machines.pop(machine_id, None)
        machine.channel.proc.kill()

    async def close(self):
        for task in (self._watch, self._hold, self._idler):
            if task is not None:
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)
        if self.authority is not None:
            await asyncio.to_thread(self.authority.release)
        for machine_id, machine in list(self._machines.items()):
            machine.channel.proc.kill()
            await asyncio.gather(machine.channel.reader, return_exceptions=True)
        self._machines.clear()
        if self._server is not None:
            self._server.close()
            await self._server.wait_closed()

    @staticmethod
    def _name(key, suffix):
        return "remote-" + key[:24] + "-" + suffix

    # Provider hooks

    async def ensure(self, allocation):
        return self._name(allocation.key, "a")

    async def place(self, allocation, transfer):
        machine = self._name(allocation.key, hashlib.sha256(transfer.transfer_id.encode()).hexdigest()[:12])
        await asyncio.to_thread(self.volumes.admit, allocation.key, transfer, machine)
        self._targets[machine] = transfer.target
        return machine

    async def connection(self, allocation, machine_id):
        raise CapabilityUnavailable("A remote computer connects only at an admission epoch")

    async def connection_at(self, allocation, machine_id, *, admission_epoch, stale_generation=None):
        self._require_active()
        async with self._opening:
            machine = self._machines.get(machine_id)
            if machine is not None and stale_generation is not None and machine.generation <= stale_generation:
                # The broker fenced this registration: it is never served again.
                machine.channel.proc.kill()
                machine = None
            if machine is None or not machine.alive:
                machine = await self._open(allocation, machine_id, stale_generation)
        await asyncio.to_thread(self.volumes.attest, allocation.key, machine_id, machine.generation, admission_epoch)
        return ComputerConnection(machine_id, machine_id, machine.generation, time.time() + self.lease_seconds)

    async def renew(self, allocation, machine_id, generation):
        """A fresh lease for the same placement while it is connected at `generation`."""
        self._require_active()
        machine = self._machines.get(machine_id)
        if machine is None or not machine.alive or machine.generation != generation or machine.allocation != allocation.key:
            raise CapabilityUnavailable("The placement is not connected at this generation")
        return ComputerConnection(machine_id, machine_id, generation, time.time() + self.lease_seconds)

    async def _open(self, allocation, machine_id, stale_generation):
        self._require_active()
        state = await asyncio.to_thread(self.volumes.state, allocation.key)
        writer = state["writer"]
        if writer is not None and writer["machine"] == machine_id and (stale_generation is None or writer["generation"] > stale_generation):
            # Its unsealed writes exist only on its node: resume there.
            order = PlacementOrder(allocation.key, machine_id, writer["generation"], self.address, secrets.token_hex(32),
                                   None, self._targets.get(machine_id), resume=True, controller_token=self._token())
        else:
            generation = max(state["floor"], stale_generation or 0) + 1
            order = PlacementOrder(allocation.key, machine_id, generation, self.address, secrets.token_hex(32),
                                   state["latest"], self._targets.get(machine_id), controller_token=self._token())
        ready = asyncio.get_running_loop().create_future()
        self._orders[machine_id] = (order, ready)
        try:
            try:
                await self.dispatcher.start(order)
            except CapabilityUnavailable:
                raise
            except Exception as exc:
                # The host could not deliver the order (its registry refused
                # or did not answer): the computer is unavailable now.
                raise CapabilityUnavailable("The host could not deliver the placement's order") from exc
            async with asyncio.timeout(self.connect_seconds):
                return await ready
        except TimeoutError as exc:
            raise CapabilityUnavailable("The placement's node did not connect in time") from exc
        finally:
            if self._orders.get(machine_id, (None, None))[1] is ready:
                self._orders.pop(machine_id, None)

    async def exclude(self, allocation, transfer):
        proof = await asyncio.to_thread(self.volumes.proof, allocation.key, transfer)
        if proof is not None:
            return proof
        machine = self._machines.get(transfer.source_machine)
        resumed_parked = False
        if (machine is None or not machine.alive) and self.volumes.streams:
            # Suspended on its own node (parked) or disconnected: its writes
            # are only there. Its node is asked to resume it, to be evacuated.
            state = await asyncio.to_thread(self.volumes.state, allocation.key)
            parked = state.get("parked") or {}
            if (state["writer"] or {}).get("machine") == transfer.source_machine and parked.get("machine") == transfer.source_machine:
                with contextlib.suppress(CapabilityUnavailable):
                    async with self._opening:
                        machine = await self._open(allocation, transfer.source_machine, None)
                    resumed_parked = True
        if machine is None or not machine.alive:
            return await self._fence(allocation, transfer)
        try:
            if machine.archive_stream and self.volumes.streams:
                await self._pull_streamed_seal(allocation.key, transfer.source_machine, machine)
            else:
                async with asyncio.timeout(self.seal_seconds):
                    sealed = await machine.channel.request(_fenced({"type": "seal"}, machine.fence))
                data = base64.b64decode(sealed["archive"], validate=True)
                await asyncio.to_thread(self.volumes.seal, allocation.key, transfer.source_machine, machine.generation,
                                        data, sealed["sha256"])
        except (TimeoutError, CapabilityUnavailable, ConnectionError, ValueError):
            # Connected but not answering (partitioned or hung), or the
            # transfer was cut: not proven stopped; a retry resumes it.
            machine.channel.proc.kill()
            if resumed_parked:
                # Its disk stays on its node, as before the attempt.
                await asyncio.gather(machine.channel.reader, return_exceptions=True)
                with contextlib.suppress(VolumeRefused):
                    await asyncio.to_thread(self.volumes.park, allocation.key, transfer.source_machine, machine.generation)
                with contextlib.suppress(Exception):
                    await self.dispatcher.stop(allocation.key, transfer.source_machine)
                raise CapabilityUnavailable("The computer's transfer was interrupted; it stays on its node and the next attempt resumes it")
            return await self._fence(allocation, transfer)
        machine.channel.proc.kill()
        await asyncio.gather(machine.channel.reader, return_exceptions=True)
        with contextlib.suppress(Exception):
            await self.dispatcher.stop(allocation.key, transfer.source_machine)
        proof = await asyncio.to_thread(self.volumes.proof, allocation.key, transfer)
        if proof is None:
            raise CapabilityUnavailable("The previous placement's seal was not recorded")
        return proof

    async def _pull_streamed_seal(self, key, machine_id, machine):
        """Seal the placement and receive its archive in pieces, resuming a cut transfer.

        Memory holds one piece at a time. The store keeps what arrived; the
        same disk gives the same archive, so the next attempt continues from
        there. Only a complete archive whose digest is the announced one is
        committed and becomes canonical."""
        async with asyncio.timeout(self.seal_seconds):
            sealed = await machine.channel.request(_fenced({"type": "seal", "stream": True}, machine.fence))
        digest, size = sealed["sha256"], int(sealed["bytes"])
        store = self.volumes.archives
        discard = getattr(store, "discard_partials", None)
        if callable(discard):
            # A partial of another archive of this computer is abandoned now.
            await asyncio.to_thread(discard, key, digest)
        offset = await asyncio.to_thread(store.archive_partial, key, digest)
        free = getattr(store, "free_bytes", None)
        if callable(free) and await asyncio.to_thread(free, key) < size - offset + (64 << 20):
            raise ValueError("The controller's store has no room for this computer's archive")
        self.transfers.append({"allocation": key, "machine": machine_id, "sha256": digest, "bytes": size, "resumedAt": offset})
        while offset < size:
            async with asyncio.timeout(self.seal_seconds):
                piece = await machine.channel.request(_fenced({"type": "chunk", "offset": offset, "length": min(STREAM_CHUNK, size - offset)},
                                                              machine.fence))
            data = base64.b64decode(piece["data"], validate=True)
            if len(data) != min(STREAM_CHUNK, size - offset):
                raise ValueError("The node sent a piece of another size")
            offset = await asyncio.to_thread(store.append_archive, key, digest, offset, data)
        await asyncio.to_thread(store.commit_archive, key, digest)
        await asyncio.to_thread(self.volumes.seal_streamed, key, machine_id, machine.generation, digest, retire=True)
        with contextlib.suppress(Exception):
            await machine.channel.request(_fenced({"type": "sealed_done"}, machine.fence))

    async def _fence(self, allocation, transfer):
        """A lost writer: only a verified exclusion proof lets the computer move."""
        if self.fencing is None or self.fencing_policy is None or not self.fencing_policy.reliable:
            raise CapabilityUnavailable(
                "The previous placement cannot be proven stopped: it did not seal its volume and this topology has no reliable fencing")
        challenge = await asyncio.to_thread(self.volumes.challenge, allocation.key, transfer, self.fencing_policy)
        proof = await self.fencing.fence(challenge)
        try:
            digest = verify_exclusion(challenge, proof)
        except FenceRefused as exc:
            self.refusals.append({"code": "fence_" + exc.code, "machine": challenge.machine, "generation": challenge.generation})
            raise
        lost = self._machines.pop(transfer.source_machine, None)
        if lost is not None:
            lost.channel.proc.kill()
        exclusion = await asyncio.to_thread(self.volumes.fence, allocation.key, transfer, challenge, digest)
        # Releasing the lost node's resources is best effort: it may never answer.
        with contextlib.suppress(Exception):
            async with asyncio.timeout(self.seal_seconds):
                await self.dispatcher.stop(allocation.key, transfer.source_machine)
        return exclusion

    async def fence(self, allocation):
        await asyncio.to_thread(self.volumes.revoke, allocation.key)
        for machine_id, machine in list(self._machines.items()):
            if machine.allocation == allocation.key:
                machine.channel.proc.kill()
                with contextlib.suppress(Exception):
                    await self.dispatcher.stop(allocation.key, machine_id)

    # The node's connection

    async def _accept(self, reader, writer):
        async def refuse(code, detail=None):
            self.refusals.append({"code": code, **(detail or {})})
            with contextlib.suppress(Exception):
                writer.write((json.dumps({"type": "refused", "code": code}) + "\n").encode())
                await writer.drain()
                writer.close()

        try:
            async with asyncio.timeout(10):
                hello = json.loads(await reader.readline())
            allocation, machine_id, generation = hello["allocation"], hello["machine"], int(hello["generation"])
        except Exception:
            return await refuse("invalid_hello")
        detail = {"machine": machine_id, "generation": generation}
        if not self.active:
            return await refuse("not_active_controller", detail)
        pending = self._orders.get(machine_id)
        if pending is None:
            # No order is open for it: an old placement coming back by itself.
            return await refuse("no_order", detail)
        order, ready = pending
        if (order.allocation, order.generation) != (allocation, generation) or not hmac.compare_digest(
                order_mac(order.secret, allocation, machine_id, generation), str(hello.get("mac", ""))):
            return await refuse("unauthenticated", detail)
        if order.controller_token is not None:
            # The node must confirm it recorded this controller's token before
            # serving it; a node without the contract cannot be fenced and is
            # not used by a controller that can be taken over.
            if not isinstance(hello.get("recipient_fencing"), int) or hello["recipient_fencing"] < RECIPIENT_FENCING_CONTRACT:
                if not ready.done():
                    ready.set_exception(CapabilityUnavailable("The node does not support recipient fencing"))
                return await refuse("recipient_fencing_unsupported", detail)
            if hello.get("fence") != order.controller_token:
                return await refuse("fence_unconfirmed", detail)
        authenticate = getattr(self.dispatcher, "authenticate", None)
        if callable(authenticate):
            tls = writer.get_extra_info("ssl_object")
            peer = tls.getpeercert(binary_form=True) if tls is not None else None
            try:
                if _accepts_peer(authenticate):
                    attested = await authenticate(order, hello.get("attestation"), peer=peer)
                else:
                    attested = await authenticate(order, hello.get("attestation"))
            except Exception:
                attested = False
            if attested is not True:
                return await refuse("unattested", detail)
        from .controller_store import StaleAuthority

        try:
            restore = await asyncio.to_thread(self.volumes.begin, allocation, machine_id, generation)
            streams = (restore is not None and self.volumes.streams and isinstance(hello.get("archive_stream"), int)
                       and hello["archive_stream"] >= ARCHIVE_STREAM_CONTRACT)
            size = await asyncio.to_thread(self.volumes.archives.archive_size, allocation, restore) if streams else 0
            streams = streams and size > STREAM_CHUNK
            archive = None if restore is None or streams else base64.b64encode(
                await asyncio.to_thread(self.volumes.read, allocation, restore)).decode()
        except (VolumeRefused, StaleAuthority) as exc:
            if not ready.done():
                ready.set_exception(exc)
            return await refuse(exc.code, detail)
        welcome = {"type": "welcome", "restore": restore, "archive": archive}
        if streams:
            welcome["stream_bytes"] = size
        writer.write((json.dumps(welcome) + "\n").encode())
        await writer.drain()
        if streams:
            # The archive in bounded pieces, read from the store as it goes.
            stream = await asyncio.to_thread(self.volumes.archives.open_archive, allocation, restore)
            try:
                while piece := await asyncio.to_thread(stream.read, STREAM_CHUNK):
                    writer.write((json.dumps({"type": "restore_chunk", "data": base64.b64encode(piece).decode()}) + "\n").encode())
                    await writer.drain()
            finally:
                stream.close()
            writer.write(b'{"type": "restore_end"}\n')
            await writer.drain()

        def remove(closed):
            known = self._machines.get(machine_id)
            if known is not None and known.channel is closed:
                self._machines.pop(machine_id, None)

        channel = GuestChannel(_SocketProcess(reader, writer), _NoLock(), (machine_id, generation), 10**7, remove, MAX_FRAME)
        machine = _Machine(channel, generation, allocation, order)
        machine.idle_seal = isinstance(hello.get("idle_seal"), int) and hello["idle_seal"] >= IDLE_SEAL_CONTRACT
        machine.archive_stream = isinstance(hello.get("archive_stream"), int) and hello["archive_stream"] >= ARCHIVE_STREAM_CONTRACT
        self._machines[machine_id] = machine
        try:
            # The node answers only after it restored its disk and holds it.
            await channel.request(_fenced({"type": "catalog"}, machine.fence))
        except Exception as exc:
            channel.proc.kill()
            if not ready.done():
                ready.set_exception(CapabilityUnavailable("The node could not serve the computer"))
            return
        if not ready.done():
            ready.set_result(machine)


async def _receive_streamed_restore(reader, size, sha256, staged):
    """Receive an announced archive in pieces into `staged`, check it and extract it there.

    Returns a refusal code, or None once `staged / "disk"` holds the restore.
    The announced size, the bytes received and the free space are checked
    before and while pieces arrive."""
    if size <= 0 or shutil.disk_usage(staged).free < 2 * size + (64 << 20):
        return "insufficient_space"
    incoming, received = staged / "restore.tar", 0
    with incoming.open("wb") as stream:
        while True:
            piece = json.loads(await reader.readline() or b"{}")
            if piece.get("type") == "restore_end":
                break
            if piece.get("type") != "restore_chunk":
                return "restore_interrupted"
            data = base64.b64decode(piece["data"], validate=True)
            received += len(data)
            if received > size:
                return "restore_oversized"
            stream.write(data)
    if received != size:
        return "restore_incomplete"
    await asyncio.to_thread(restore_archive_file, incoming, sha256, staged / "disk")
    incoming.unlink()
    return None


async def _serve_streamed_seal(root, disk, request_id, reader, writer, token):
    """Seal into an archive file and serve it in pieces until the controller has it all.

    The host has stopped and the disk is unchanged. If the connection ends
    before `sealed_done` the placement is not sealed: its disk stays and the
    same disk gives the same archive, so a later attempt resumes."""
    archive = root / "seal.tar"
    digest, size = await asyncio.to_thread(archive_directory_to, disk, archive)

    async def answer(rid, result):
        writer.write((json.dumps({"type": "response", "id": rid, "ok": True, "result": result}, separators=(",", ":")) + "\n").encode())
        await writer.drain()

    await answer(request_id, {"sha256": digest, "bytes": size, "streamed": True})
    with archive.open("rb") as stream:
        while True:
            try:
                line = await reader.readline()
            except (ConnectionError, _ssl.SSLError):
                return {"outcome": "disconnected"}
            if not line:
                return {"outcome": "disconnected"}
            try:
                request = json.loads(line)
            except ValueError:
                continue
            if token is not None and request.get("fence") != token:
                return {"outcome": "superseded"}
            if request.get("type") == "chunk":
                offset, length = int(request.get("offset", -1)), int(request.get("length", 0))
                if not 0 <= offset <= size or not 0 < length <= STREAM_CHUNK:
                    return {"outcome": "disconnected"}
                stream.seek(offset)
                await answer(request.get("id"), {"data": base64.b64encode(stream.read(length)).decode()})
            elif request.get("type") == "sealed_done":
                await answer(request.get("id"), {"done": True})
                break
    archive.unlink()
    return {"outcome": "sealed", "sha256": digest}


def _fenced(body, token):
    """A request carrying the controller's token, when it has one."""
    return body if token is None else {**body, "fence": token}


def _loopback(host):
    if host == "localhost":
        return True
    try:
        return ipaddress.ip_address(host).is_loopback
    except ValueError:
        return False


def _accepts_peer(function):
    try:
        parameters = inspect.signature(function).parameters
    except (TypeError, ValueError):
        return False
    return "peer" in parameters or any(p.kind is p.VAR_KEYWORD for p in parameters.values())


# The node's side


class _Answers:
    """The host's writer, noting which requests were answered."""

    def __init__(self, writer, inflight):
        self.writer, self.inflight = writer, inflight

    def write(self, data):
        for line in bytes(data).splitlines():
            with contextlib.suppress(ValueError, AttributeError):
                frame = json.loads(line)
                if frame.get("type") == "response":
                    self.inflight.discard(frame.get("id"))
        self.writer.write(data)

    async def drain(self):
        await self.writer.drain()

    def __getattr__(self, name):
        return getattr(self.writer, name)


async def serve_placement(order: dict[str, Any], home, build_host: Callable[[Path, Path], Awaitable[Any]], *,
                          ssl=None, plaintext=False):
    """Run one placement on this node until it is sealed or its connection ends.

    `build_host(disk, state)` returns a capability host (with providers over
    `disk`) owned by the node's operator. The disk of each placement is its
    own directory under `home`; a placement that ended without sealing keeps
    its directory, which is never canonical.

    `ssl` is the node's client context: it must verify the controller's
    certificate and name (the host's trust chain) and carry the node's own
    certificate. Plain TCP needs `plaintext=True` and a loopback controller.
    """
    from openagent_capability_host.stdio import serve

    from .computer_volumes import LocalVolume, VolumeBusy

    order = dict(order)
    # The host's proof of this node's identity for the order, presented as is.
    attestation = order.pop("attestation", None)
    order = PlacementOrder.from_wire(order)
    home = Path(home)
    root = home / "placements" / hashlib.sha256(order.allocation.encode()).hexdigest()[:32] / f"{order.machine_id}-{order.generation}"
    disk, fence, state = root / "disk", root / "fence", root / "state"
    if order.resume and not disk.is_dir():
        return {"outcome": "refused", "code": "no_disk"}
    for directory in (disk, fence, state):
        directory.mkdir(mode=0o700, parents=True, exist_ok=True)
    # A token below the recorded one is refused before connecting; a higher
    # one is recorded (the takeover boundary) only once its controller was
    # reached over the verified channel and welcomed this placement: an
    # unreachable controller or a wrong certificate never moves the boundary.
    recipient, token = RecipientFence(fence), order.controller_token
    recorded = await asyncio.to_thread(recipient.current)
    if token is None and recorded > 0:
        # Fenced once, never again without a token: no downgrade.
        return {"outcome": "refused", "code": "controller_token_required"}
    if token is not None and token < recorded:
        return {"outcome": "refused", "code": "stale_controller"}
    host_name, port = order.controller.rsplit(":", 1)
    if ssl is None:
        if not plaintext or not _loopback(host_name):
            return {"outcome": "refused", "code": "tls_required"}
    elif not isinstance(ssl, _ssl.SSLContext) or ssl.verify_mode != _ssl.CERT_REQUIRED or not ssl.check_hostname:
        return {"outcome": "refused", "code": "tls_unverified"}
    try:
        reader, writer = await asyncio.open_connection(host_name, int(port), limit=MAX_FRAME, ssl=ssl,
                                                       server_hostname=host_name if ssl is not None else None)
    except (_ssl.SSLError, ConnectionError):
        # Either side refused the other's certificate.
        return {"outcome": "refused", "code": "tls_refused"}
    try:
        writer.write((json.dumps({"type": "hello", "allocation": order.allocation, "machine": order.machine_id,
                                  "generation": order.generation, "attestation": attestation,
                                  "mac": order_mac(order.secret, order.allocation, order.machine_id, order.generation),
                                  # The token this node records once welcomed.
                                  "recipient_fencing": RECIPIENT_FENCING_CONTRACT, "fence": token,
                                  # It seals on request only when its host is idle.
                                  "idle_seal": IDLE_SEAL_CONTRACT,
                                  # It seals and restores archives of any size in pieces.
                                  "archive_stream": ARCHIVE_STREAM_CONTRACT})
                      + "\n").encode())
        try:
            await writer.drain()
            welcome = json.loads(await reader.readline() or b"{}")
        except (_ssl.SSLError, ConnectionError):
            # Under TLS 1.3 a controller that refuses this node's certificate
            # is seen here, after the handshake.
            return {"outcome": "refused", "code": "tls_refused"}
        if welcome.get("type") != "welcome":
            return {"outcome": "refused", "code": welcome.get("code", "closed")}
        if token is not None:
            try:
                await asyncio.to_thread(recipient.admit, token)
            except StaleController:
                return {"outcome": "refused", "code": "stale_controller"}
        # A restore goes to a staging directory of this attempt only; the disk
        # receives it after this node's own fence, never half extracted.
        staged = None
        if welcome.get("archive") or welcome.get("stream_bytes"):
            staged = root / ("staging-" + secrets.token_hex(8))
            staged.mkdir(mode=0o700)
            try:
                if welcome.get("archive"):
                    await asyncio.to_thread(restore_archive, base64.b64decode(welcome["archive"]), welcome["restore"], staged / "disk")
                else:
                    refusal = await _receive_streamed_restore(reader, int(welcome["stream_bytes"]), welcome["restore"], staged)
                    if refusal is not None:
                        shutil.rmtree(staged, ignore_errors=True)
                        return {"outcome": "refused", "code": refusal}
            except BaseException:
                shutil.rmtree(staged, ignore_errors=True)
                raise
        # This node's own fence: one writer process for this placement's disk.
        # A later controller's placement waits for the earlier connection's
        # host to stop (it does once it sees the recorded token).
        waited_until = time.monotonic() + TAKEOVER_WAIT_SECONDS
        while True:
            try:
                claim = await asyncio.to_thread(LocalVolume(fence, order.allocation).claim, order.machine_id, order.generation,
                                                contained=False, resume=order.resume)
                break
            except VolumeBusy:
                if token is None or time.monotonic() > waited_until:
                    raise
                if await asyncio.to_thread(recipient.current) > token:
                    return {"outcome": "superseded"}
                await asyncio.sleep(0.2)
        if staged is not None:
            # Fenced: promote the complete restore. The disk of a new
            # placement is empty; a disk with content is never replaced.
            try:
                if any(disk.iterdir()):
                    raise ValueError("The placement's disk is not empty")
                disk.rmdir()
                os.replace(staged / "disk", disk)
            except BaseException:
                claim.stop()
                raise
            finally:
                shutil.rmtree(staged, ignore_errors=True)
        try:
            host = await build_host(disk, state)
        except BaseException:
            # Nothing was started for this placement: its stop is clean, so
            # the same placement can resume instead of staying unproven.
            claim.stop()
            raise
        inner = asyncio.StreamReader(limit=MAX_FRAME)
        # Requests handed to the host and not yet answered: the idle seal is
        # decided in this loop, so nothing handed over is still running.
        inflight: set = set()
        serving = asyncio.create_task(serve(host, inner, _Answers(writer, inflight)))
        sealed, superseded, parked, streamed = None, False, False, False

        async def watch():
            # A later controller's token was recorded: end this connection, so
            # its host stops and the later placement can take the disk.
            nonlocal superseded
            while True:
                await asyncio.sleep(0.2)
                if await asyncio.to_thread(recipient.current) > token:
                    superseded = True
                    writer.close()
                    return

        watcher = asyncio.create_task(watch()) if token is not None else None
        try:
            while True:
                try:
                    line = await reader.readline()
                except (ConnectionError, _ssl.SSLError):
                    break
                if not line:
                    break
                try:
                    request = json.loads(line)
                except ValueError:
                    continue
                if token is not None:
                    try:
                        with recipient.holding(token):
                            if request.get("fence") != token:
                                raise StaleController("The request does not carry this placement's controller token")
                            if request.get("type") != "seal":
                                if request.get("type") != "cancel":
                                    inflight.add(request.get("id"))
                                inner.feed_data(line)
                    except StaleController:
                        # Refused before the host saw it: nothing ran.
                        superseded = True
                        with contextlib.suppress(Exception):
                            writer.write((json.dumps({"type": "response", "id": request.get("id"), "ok": False,
                                                      "error": {"code": "stale_controller",
                                                                "message": "A later controller holds this placement"}})
                                          + "\n").encode())
                            await writer.drain()
                        break
                if request.get("type") == "seal":
                    if request.get("if_idle"):
                        report = getattr(host, "activity", None)
                        try:
                            activity = await report() if callable(report) else {"busy": True, "reason": "unsupported"}
                        except Exception:
                            activity = {"busy": True, "reason": "unknown"}
                        if inflight:
                            activity = {**activity, "busy": True, "inflight": len(inflight)}
                        if not activity.get("busy", True) and await asyncio.to_thread(disk_bytes, disk, MAX_ARCHIVE) > MAX_ARCHIVE:
                            # Larger than the archive transport: suspended on
                            # its own disk instead, nothing read into memory.
                            with contextlib.suppress(Exception):
                                writer.write((json.dumps({"type": "response", "id": request.get("id"), "ok": True,
                                                          "result": {"parked": True}}) + "\n").encode())
                                await writer.drain()
                            parked = True
                            break
                        if activity.get("busy", True):
                            # Something runs or is kept running: keep serving.
                            with contextlib.suppress(Exception):
                                writer.write((json.dumps({"type": "response", "id": request.get("id"), "ok": True,
                                                          "result": {"busy": True, "activity": activity}})
                                              + "\n").encode())
                                await writer.drain()
                            continue
                    sealed = request.get("id")
                    streamed = bool(request.get("stream"))
                    break
                if token is None:
                    if request.get("type") != "cancel":
                        inflight.add(request.get("id"))
                    inner.feed_data(line)
        finally:
            if watcher is not None:
                watcher.cancel()
            inner.feed_eof()
            await asyncio.gather(serving, return_exceptions=True)
            await host.close()
            # Every process the providers started has ended with the host.
            claim.stop()
        if superseded:
            return {"outcome": "superseded"}
        if parked:
            return {"outcome": "parked"}
        if sealed is None:
            return {"outcome": "disconnected"}
        if streamed:
            return await _serve_streamed_seal(root, disk, sealed, reader, writer, token)
        data = await asyncio.to_thread(archive_directory, disk)
        digest = hashlib.sha256(data).hexdigest()
        writer.write((json.dumps({"type": "response", "id": sealed, "ok": True,
                                  "result": {"sha256": digest, "archive": base64.b64encode(data).decode()}},
                                 separators=(",", ":")) + "\n").encode())
        await writer.drain()
        return {"outcome": "sealed", "sha256": digest}
    finally:
        writer.close()
        with contextlib.suppress(Exception):
            await writer.wait_closed()
