"""A bounded, single-event-loop pool of host-composed logical instances."""
from __future__ import annotations

import asyncio
import contextvars
import math
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from dataclasses import dataclass, field
from typing import Generic, TypeVar

K = TypeVar("K", str, tuple[str, ...])
T = TypeVar("T")
J = TypeVar("J")
R = TypeVar("R")


@dataclass
class _Entry(Generic[T]):
    ready: asyncio.Future[T]
    idle_since: float = 0
    users: int = 0
    retiring: bool = False
    started: bool = False
    stop: asyncio.Event = field(default_factory=asyncio.Event)
    expiry: asyncio.TimerHandle | None = None
    owner: asyncio.Task[None] | None = None


class InstancePool(Generic[K, T]):
    """Share one live resource per verified key, never one current user.

    The factory receives only the key. It owns startup, recovery and shutdown.
    Keep the lease through result publication or the last streaming consumer.
    """

    def __init__(self, open_instance: Callable[[K], AbstractAsyncContextManager[T]], *,
                 capacity: int = 32, idle_seconds: float = 120):
        if type(capacity) is not int or capacity < 1:
            raise ValueError("capacity must be a positive integer")
        if not math.isfinite(idle_seconds) or idle_seconds < 0:
            raise ValueError("idle_seconds must be finite and nonnegative")
        self._open = open_instance
        self._capacity = capacity
        self._idle_seconds = idle_seconds
        self._entries: dict[K, _Entry[T]] = {}
        self._changed = asyncio.Event()
        self._closed = False
        self._loop = None
        self._failed: set[K] = set()

    def _bind(self):
        loop = asyncio.get_running_loop()
        if self._loop is None:
            self._loop = loop
        elif loop is not self._loop:
            raise RuntimeError("InstancePool belongs to another event loop")
        return loop

    def _notify(self):
        self._changed.set()
        self._changed = asyncio.Event()

    def _retire(self, entry):
        entry.retiring = True
        if entry.expiry:
            entry.expiry.cancel()
            entry.expiry = None
        if not entry.users and not entry.stop.is_set():
            entry.stop.set()
            if entry.started and not entry.ready.done():
                entry.owner.cancel()

    async def _own(self, key, entry):
        # Keep entry/exit on the same task, even for task-affine transports.
        try:
            if entry.stop.is_set():
                entry.ready.cancel()
                return
            entry.started = True
            async with self._open(key) as resource:
                entry.ready.set_result(resource)
                await entry.stop.wait()
        except BaseException as exc:
            if not entry.ready.done():
                entry.ready.set_exception(exc)
                entry.ready.exception()  # Last waiting caller may have cancelled.
            else:
                # Do not open a second writer for a key whose shutdown failed.
                self._failed.add(key)
                self._loop.call_exception_handler({
                    "message": "Failed to close a logical instance", "exception": exc,
                })
            if not isinstance(exc, Exception):
                raise
        finally:
            if entry.expiry:
                entry.expiry.cancel()
            del self._entries[key]
            self._notify()

    async def _reserve(self, key):
        loop = self._bind()
        parts = key if type(key) is tuple else (key,)
        if not parts or not all(type(part) is str and part.strip() for part in parts):
            raise ValueError("Expected an opaque string or tuple of nonempty strings")
        while not self._closed:
            # No suspension between lookup and reservation, or between release
            # and notification. Wait for teardown before reusing a key or slot.
            if key in self._failed:
                raise RuntimeError("Previous instance did not close cleanly")
            entry = self._entries.get(key)
            if entry is None and len(self._entries) < self._capacity:
                entry = _Entry(loop.create_future())
                self._entries[key] = entry
                entry.owner = loop.create_task(self._own(key, entry), context=contextvars.Context())
            if entry is not None and not entry.retiring:
                if entry.expiry:
                    entry.expiry.cancel()
                    entry.expiry = None
                entry.users += 1
                return entry
            if entry is None and not any(e.retiring and not e.users for e in self._entries.values()):
                victim = min((e for e in self._entries.values() if not e.users),
                             key=lambda e: e.idle_since, default=None)
                if victim:
                    self._retire(victim)
            await self._changed.wait()
        raise RuntimeError("InstancePool is closed")

    @asynccontextmanager
    async def acquire(self, key: K) -> AsyncIterator[T]:
        entry = await self._reserve(key)
        try:
            yield await asyncio.shield(entry.ready)
        finally:
            entry.users -= 1
            if not entry.users:
                if entry.retiring or self._closed or not self._idle_seconds or not entry.ready.done():
                    self._retire(entry)
                elif not entry.ready.exception():
                    entry.idle_since = self._loop.time()
                    entry.expiry = self._loop.call_later(
                        self._idle_seconds, self._retire, entry, context=contextvars.Context())
                self._notify()

    async def dispatch(
        self, job: J, *, resolve: Callable[[J], Awaitable[K]],
        run: Callable[[T, J], Awaitable[R]],
    ) -> R:
        """Route a claimed job through the same pool as interactive requests.

        Resolve from trusted, current storage. Reject changed ownership rather
        than silently moving a queued run. The host owns job leases, fencing
        and acknowledgements. This helper never retries the operation.
        """
        key = await resolve(job)
        async with self.acquire(key) as instance:
            if await resolve(job) != key:
                raise PermissionError("Job ownership changed during acquisition")
            return await run(instance, job)

    async def invalidate(self, key: K) -> None:
        """Drain one generation before the next acquisition can rebuild it."""
        self._bind()
        if entry := self._entries.get(key):
            self._retire(entry)
            await asyncio.shield(entry.owner)
        if key in self._failed:
            raise RuntimeError("Instance did not close cleanly")

    async def close(self) -> None:
        """Reject new leases and wait for all existing users and teardown."""
        self._bind()
        self._closed = True
        self._notify()
        for entry in self._entries.values():
            self._retire(entry)
        while self._entries:
            await self._changed.wait()
        if self._failed:
            raise RuntimeError("One or more logical instances did not close cleanly")

    async def __aenter__(self):
        self._bind()
        return self

    async def __aexit__(self, *_):
        await self.close()
