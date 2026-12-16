"""Retired session IDs must not accumulate, even without a foreground turn."""
import asyncio
import gc
import weakref

import pytest

from openagent_core.core import compaction
from openagent_core.core.event_dispatcher import _bound_session_lock


@pytest.mark.asyncio
@pytest.mark.parametrize("lookup", [compaction.session_lock, _bound_session_lock])
async def test_unreferenced_locks_are_released_after_a_background_pass(lookup):
    refs = []
    for index in range(256):
        key = f"session-{index}"
        async with lookup(key):
            refs.append(weakref.ref(lookup(key)))
            assert lookup(key).locked()
    gc.collect()
    assert all(ref() is None for ref in refs)


@pytest.mark.asyncio
@pytest.mark.parametrize("lookup", [compaction.session_lock, _bound_session_lock])
async def test_waiters_cannot_be_bypassed_during_handoff(lookup):
    key = "handoff"
    await lookup(key).acquire()
    ref = weakref.ref(lookup(key))
    assert ref() is not None and ref().locked()
    entered = []
    release_second = asyncio.Event()
    second_acquired = asyncio.Event()

    async def wait(index):
        async with lookup(key):
            assert lookup(key) is ref()
            entered.append(index)
            if index == 2:
                second_acquired.set()
                await release_second.wait()

    compaction.mark_turn_active(key)
    first = asyncio.create_task(wait(1))
    second = asyncio.create_task(wait(2))
    await asyncio.sleep(0)
    lookup(key).release()
    # The first waiter was awakened but has not yet resumed. A synchronous
    # turn completion must not delete the lock and split this queue.
    compaction.mark_turn_done(key)
    assert lookup(key) is ref()
    first.cancel()
    with pytest.raises(asyncio.CancelledError):
        await first
    await asyncio.wait_for(second_acquired.wait(), 2)
    third = asyncio.create_task(wait(3))
    await asyncio.sleep(0)
    assert entered == [2]
    release_second.set()
    await asyncio.gather(second, third)
    assert entered == [2, 3]
    assert not lookup(key).locked()


@pytest.mark.asyncio
async def test_turn_completion_keeps_a_preempting_callers_lock():
    lock = compaction.session_lock("next")
    async with lock:
        compaction.mark_turn_active("next")
    compaction.mark_turn_done("next")
    assert compaction.session_lock("next") is lock
