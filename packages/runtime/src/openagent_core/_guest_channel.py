"""Multiplex the guest capability protocol over one authenticated device connection."""

import asyncio
import json
import time
from uuid import uuid4

from ._computer_file_state import lock_file
from .capabilities import CapabilityUnavailable
from .contracts import canonical_json


class GuestRejected(CapabilityUnavailable):
    """The guest refused the operation. `code` is the guest capability host's error code."""

    def __init__(self, code, data=None):
        super().__init__("The assigned guest rejected the operation")
        self.code, self.data = code, data or {}


class GuestChannel:
    """A single controller owns the capability-host socket for a running task VM."""

    answer_seconds = 120.0

    def __init__(self, proc, lock, identity, ttl, remove, limit):
        self.proc = proc
        self.lock = lock
        self.identity = identity
        self.ttl = ttl
        self.remove = remove
        self.limit = limit
        self.pending = {}
        self.idle = None
        # When a request last started or ended: an idle release reads it.
        self.used = time.monotonic()
        self.reader = asyncio.create_task(self._read())

    @classmethod
    async def open(cls, argv, env, directory, identity, ttl, remove, limit):
        lock = (directory / "transport.lock").open("a+b")
        try:
            try:
                lock_file(lock, blocking=False)
            except BlockingIOError as exc:
                raise CapabilityUnavailable("Another controller owns this device connection") from exc
            proc = await asyncio.create_subprocess_exec(
                *argv,
                env=env,
                stdin=asyncio.subprocess.PIPE,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.DEVNULL,
                limit=limit,
            )
            return cls(proc, lock, identity, ttl, remove, limit)
        except BaseException:
            lock.close()
            raise

    def _stop_timer(self):
        if self.idle is not None:
            self.idle.cancel()
            self.idle = None

    async def _read(self):
        try:
            while raw := await self.proc.stdout.readline():
                frame = json.loads(raw)
                if frame.get("type") == "response":
                    future = self.pending.get(frame.get("id"))
                    if future is not None and not future.done():
                        future.set_result(frame)
        except (OSError, ValueError):
            pass
        finally:
            self._stop_timer()
            for future in self.pending.values():
                if not future.done():
                    future.set_exception(CapabilityUnavailable("Device connection was lost"))
            if self.proc.returncode is None:
                try:
                    self.proc.kill()
                except ProcessLookupError:
                    pass
            await self.proc.wait()
            self.lock.close()
            self.remove(self)

    async def request(self, body):
        rid = uuid4().hex
        raw = (canonical_json({"id": rid, **body}) + "\n").encode()
        if len(raw) > self.limit:
            raise ValueError("Computer request exceeds its size limit")
        self._stop_timer()
        self.used = time.monotonic()
        future = asyncio.get_running_loop().create_future()
        self.pending[rid] = future
        try:
            async with asyncio.timeout(self.answer_seconds):
                self.proc.stdin.write(raw)
                await self.proc.stdin.drain()
                frame = await future
            if not frame.get("ok"):
                error = frame.get("error") if isinstance(frame.get("error"), dict) else {}
                code = error.get("code") if isinstance(error.get("code"), str) else "rejected"
                raise GuestRejected(code[:64], error.get("data") if isinstance(error.get("data"), dict) else None)
            return frame["result"]
        except (BrokenPipeError, ConnectionResetError) as exc:
            raise CapabilityUnavailable("The device connection is unavailable") from exc
        except (asyncio.CancelledError, TimeoutError):
            # The caller stopped waiting, for example after a revocation or a
            # deadline. The guest stops the same request rather than finishing
            # it unseen, with the computer still reserved for it.
            if not self.proc.stdin.is_closing():
                try:
                    self.proc.stdin.write((canonical_json({"id": uuid4().hex, "type": "cancel", "target": rid}) + "\n").encode())
                except (BrokenPipeError, ConnectionResetError):
                    pass
            raise
        finally:
            self.pending.pop(rid)
            self.used = time.monotonic()
            future.cancel()
            if not self.pending and not self.reader.done() and not self.proc.stdin.is_closing():
                self.idle = asyncio.get_running_loop().call_later(self.ttl, self.proc.stdin.close)

    async def close(self):
        self._stop_timer()
        self.proc.stdin.close()
        try:
            async with asyncio.timeout(5):
                await asyncio.shield(self.reader)
        except TimeoutError:
            self.reader.cancel()
            await asyncio.gather(self.reader, return_exceptions=True)
