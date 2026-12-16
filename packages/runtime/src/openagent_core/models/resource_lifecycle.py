"""Resource lifetime shared by direct and routing model adapters."""
from __future__ import annotations
import asyncio
import contextlib
import functools
import inspect

def _provider_call(method):
    """Hold cached resources until every overlapping model call has finished."""
    signature = inspect.signature(method)

    def scope(self, args, kwargs):
        # Calls can bind session_id by position or keyword. Acquire the lease
        # before the first await and hold it through async generator close.
        sid = signature.bind(self, *args, **kwargs).arguments.get("session_id")
        return self._call_scope(sid)

    if inspect.isasyncgenfunction(method):
        @functools.wraps(method)
        async def stream(self, *args, **kwargs):
            async with scope(self, args, kwargs):
                iterator = method(self, *args, **kwargs)
                try:
                    async for item in iterator:
                        yield item
                finally:
                    await iterator.aclose()
        return stream
    @functools.wraps(method)
    async def complete(self, *args, **kwargs):
        async with scope(self, args, kwargs):
            return await method(self, *args, **kwargs)
    return complete


class ProviderResources:
    def _initialize_resources(self):
        self._retired_runtimes = []
        self._active_calls = 0
        self._closing = False
        self._idle = asyncio.Event()
        self._idle.set()
        self._context_ready = asyncio.Event()
        self._context_ready.set()
        self._context_invalidation = asyncio.Lock()

    async def _invalidate_context(self, drop_cached_context) -> None:
        """Drain calls and discard memory without erasing persistent history.

        Hosts invoke this outside an active model call. New calls wait until
        cached resources have closed; cleanup failures reach the privacy job.
        """
        async with self._context_invalidation:
            self._context_ready.clear()
            try:
                await self._idle.wait()
                drop_cached_context()
                await self._release_retired()
            finally:
                self._context_ready.set()

    def _retire_runtime(self, runtime) -> None:
        self._retired_runtimes.append(runtime)

    async def _release_retired(self) -> None:
        if self._active_calls:
            return
        retired, self._retired_runtimes = self._retired_runtimes, []
        await self._close_runtimes(retired)

    @staticmethod
    async def _close_runtimes(retired) -> None:
        """Dispose only detached runtimes that no active call can still use."""
        from openagent_core.models.runtime_db_lifecycle import close_runtime_clients, close_runtime_databases
        seen = set()
        for runtime in retired:
            if id(runtime) not in seen:
                seen.add(id(runtime))
                shutdown = getattr(runtime, "shutdown", None)
                if callable(shutdown):
                    result = shutdown()
                    if inspect.isawaitable(result):
                        await result
                close_runtime_databases(runtime)
                await close_runtime_clients(runtime)

    @contextlib.asynccontextmanager
    async def _call_scope(self, session_id=None):
        await self._context_ready.wait()
        if self._closing:
            raise RuntimeError("Model provider is closed")
        self._active_calls += 1
        self._idle.clear()
        try:
            yield
        finally:
            self._active_calls -= 1
            if not self._active_calls:
                try:
                    await self._release_retired()
                finally:
                    if not self._active_calls:
                        self._idle.set()

