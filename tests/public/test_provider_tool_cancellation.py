"""Async tool iterators belong to the response stream driving them."""
import asyncio
import unittest

from openagent_core.mcp._runtime.function import Function, FunctionCall
from openagent_core.models.providers.openai.chat import OpenAIChat
from openagent_core.runtime import current_provider_tool_call_id


def tool_stream(*functions):
    calls = [
        FunctionCall(function=Function(name=fn.__name__, entrypoint=fn, show_result=True),
                     arguments={}, call_id=f"call-{index}")
        for index, fn in enumerate(functions)
    ]
    return OpenAIChat(id="fixture").arun_function_calls(calls, [])


async def drain(stream):
    async for _ in stream:
        pass


class ProviderToolCancellation(unittest.IsolatedAsyncioTestCase):
    async def test_cancel_drains_parallel_tools_even_if_cancelled_again(self):
        started, cleaning, release = asyncio.Event(), asyncio.Event(), asyncio.Event()
        workers, closed = {}, set()

        async def hold():
            call_id = current_provider_tool_call_id()
            workers[call_id] = asyncio.current_task()
            if len(workers) == 2:
                started.set()
            try:
                yield "working"
                await asyncio.Event().wait()
            finally:
                cleaning.set()
                await release.wait()
                closed.add(current_provider_tool_call_id())

        reader = asyncio.create_task(drain(tool_stream(hold, hold)))
        try:
            async with asyncio.timeout(3):
                await started.wait()
                reader.cancel()
                await cleaning.wait()
                reader.cancel()
                await asyncio.sleep(0)
                self.assertFalse(reader.done())
                release.set()
                with self.assertRaises(asyncio.CancelledError):
                    await reader
            self.assertEqual(closed, {"call-0", "call-1"})
            self.assertTrue(all(worker.done() for worker in workers.values()))
        finally:
            release.set()
            for task in [reader, *workers.values()]:
                if not task.done():
                    task.cancel()
            await asyncio.gather(reader, *workers.values(), return_exceptions=True)

    async def test_close_at_a_yield_joins_the_live_iterator(self):
        closed = asyncio.Event()

        async def work():
            try:
                yield "partial"
                await asyncio.Event().wait()
            finally:
                closed.set()

        stream = tool_stream(work)
        async with asyncio.timeout(3):
            async for event in stream:
                if event.content == "partial":
                    break
            self.assertFalse(closed.is_set())
            await stream.aclose()
            self.assertTrue(closed.is_set())

    async def test_timeout_waits_for_iterator_cleanup(self):
        closed = asyncio.Event()

        async def work():
            try:
                deadline.reschedule(asyncio.get_running_loop().time())
                yield "working"
                await asyncio.Event().wait()
            finally:
                await asyncio.sleep(0)
                closed.set()

        with self.assertRaises(TimeoutError):
            async with asyncio.timeout(3) as deadline:
                await drain(tool_stream(work))
        self.assertTrue(closed.is_set())

    async def test_an_independently_cancelled_tool_wakes_reader_and_stops_sibling(self):
        started, closed = asyncio.Event(), asyncio.Event()

        async def sibling():
            try:
                started.set()
                yield "working"
                await asyncio.Event().wait()
            finally:
                closed.set()

        async def interrupted():
            await started.wait()
            yield "started"
            raise asyncio.CancelledError

        async with asyncio.timeout(3):
            with self.assertRaises(asyncio.CancelledError):
                await drain(tool_stream(sibling, interrupted))
        self.assertTrue(closed.is_set())
