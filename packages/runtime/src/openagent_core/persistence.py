"""Run synchronous database operations without blocking their async writers."""
from __future__ import annotations
import asyncio
from contextlib import asynccontextmanager
from functools import partial


async def run_sync(operation, /, *args, **kwargs):
    """Drain a started operation before cancellation releases its ownership.

    SQLite may wait on a transaction whose commit needs the event loop. The
    worker receives a copy of the verified runtime context via to_thread.
    Cancellation cannot kill a Python thread, so it must wait for that worker
    before closing storage or recording the final interrupted run state.
    """
    return await complete_before_cancelling(asyncio.to_thread(partial(operation, *args, **kwargs)))


async def complete_before_cancelling(operation):
    """Finish an admitted critical section before propagating cancellation."""
    task = asyncio.ensure_future(operation)
    try:
        return await asyncio.shield(task)
    except asyncio.CancelledError:
        while not task.done():
            try:
                await asyncio.shield(task)
            except asyncio.CancelledError:
                continue
            except Exception:
                break
        if not task.cancelled():
            task.exception()
        raise


@asynccontextmanager
async def closing_stream(stream):
    """Close an async stream in the task that read it, whatever ended the read.

    A reader cancelled between two items leaves the generators below it
    suspended. Left to the garbage collector they finish later, in another
    task: an interrupted run would be recorded after its successor started.
    """
    try:
        yield stream
    finally:
        close = getattr(stream, "aclose", None)
        if close is not None:
            await close()
