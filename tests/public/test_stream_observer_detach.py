"""Value: protects=exact run ownership through observer detachment;
fails_when=stream cancellation targets the provider by session;
why_new=ordinary interrupt tests require the opposite behavior;
seam=scripted stream and independent execution; no_claim=provider behavior.
"""

import asyncio
import unittest

from openagent_core.stream.events import TextFinal
from openagent_core.stream.session import StreamSession


class StreamObserverDetachTests(unittest.IsolatedAsyncioTestCase):
    async def test_detach_stops_reader_but_normal_interrupt_stops_execution(self):
        started = asyncio.Event()
        stopped = asyncio.Event()
        provider_cancelled = asyncio.Event()

        class Reader:
            name = "fixture"
            memory_db = None

            async def run_stream(self, *args, **kwargs):
                try:
                    started.set()
                    await provider_cancelled.wait()
                    yield {"kind": "done", "text": "Stopped"}
                finally:
                    stopped.set()

            async def request_cancel(self, session_id):
                provider_cancelled.set()
                return False

        async def no_provider(_db):
            return None

        stream = StreamSession(Reader(), client_id="device", session_id="chat",
                               coalesce_window_ms=0, speak_enabled=False)
        await stream.start(stt_factory=no_provider, tts_factory=no_provider)
        self.addAsyncCleanup(stream.close)
        await stream.push_in(TextFinal(session_id="chat", text="First"))
        await asyncio.wait_for(started.wait(), 2)
        await stream.detach_turn_observer()
        self.assertTrue(stopped.is_set())
        self.assertFalse(stream.has_active_turn())
        self.assertFalse(provider_cancelled.is_set())

        started.clear()
        stopped.clear()
        await stream.push_in(TextFinal(session_id="chat", text="Second"))
        await asyncio.wait_for(started.wait(), 2)
        await stream.close()
        self.assertTrue(stopped.is_set())
        self.assertTrue(provider_cancelled.is_set())

    async def test_delayed_detach_cannot_cancel_the_next_reader(self):
        stream = StreamSession(object(), client_id="device", session_id="chat")
        prior = asyncio.create_task(asyncio.sleep(0))
        successor = asyncio.create_task(asyncio.sleep(30))
        try:
            async with stream._dispatch_lock:
                stream._current_turn = prior
                detach = asyncio.create_task(stream.detach_turn_observer())
                await asyncio.sleep(0)
                await prior
                stream._current_turn = successor
            await detach
            self.assertFalse(successor.done())
        finally:
            successor.cancel()
            await asyncio.gather(successor, return_exceptions=True)
