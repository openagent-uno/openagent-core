"""Locks for ephemeral session keys, with safe handoff to queued tasks."""
import asyncio
from collections.abc import Hashable
from weakref import WeakValueDictionary


class _SessionLock(asyncio.Lock):
    def __init__(self, held: set):
        super().__init__()
        self._held = held

    async def acquire(self) -> bool:
        await super().acquire()
        # Support acquire() and release() through separate lookups, even
        # when the owner does not keep the lock in a local variable.
        self._held.add(self)
        return True

    def release(self) -> None:
        super().release()
        self._held.discard(self)


class SessionLocks:
    """Retain keys only while the lock is held, awaited or referenced.

    A waiter keeps its lock alive through acquire(), including the gap after
    release() wakes it and before it resumes. Testing locked() in that gap
    and removing the entry would let a new caller obtain a second mutex.
    """

    def __init__(self):
        self._held: set[_SessionLock] = set()
        self._locks: WeakValueDictionary[Hashable, _SessionLock] = WeakValueDictionary()

    def get(self, key: Hashable) -> asyncio.Lock:
        lock = self._locks.get(key)
        if lock is None:
            lock = self._locks[key] = _SessionLock(self._held)
        return lock
