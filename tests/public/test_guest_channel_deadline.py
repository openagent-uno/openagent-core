"""A computer that does not answer in time is told to stop the same request."""
import asyncio
import json
from types import SimpleNamespace

import pytest

from openagent_core._guest_channel import GuestChannel


class Pipe:
    def __init__(self):
        self.frames = []
        self.closed = False

    def write(self, raw):
        self.frames += [json.loads(line) for line in raw.decode().splitlines()]

    async def drain(self):
        pass

    def is_closing(self):
        return self.closed

    def close(self):
        self.closed = True


def test_a_deadline_cancels_the_request_on_the_computer():
    async def run():
        ended = asyncio.Event()

        async def wait():
            await ended.wait()
            return 0

        reader = asyncio.StreamReader()
        proc = SimpleNamespace(stdin=Pipe(), stdout=reader, returncode=0, wait=wait)
        channel = GuestChannel(proc, SimpleNamespace(close=lambda: None), "id", 60, lambda _channel: None, 1 << 20)
        channel.answer_seconds = 0.05
        with pytest.raises(TimeoutError):
            await channel.request({"type": "call"})
        call, cancel = proc.stdin.frames
        assert (cancel["type"], cancel["target"]) == ("cancel", call["id"])
        # The connection still serves the next request.
        channel.answer_seconds = 5
        pending = asyncio.create_task(channel.request({"type": "call"}))
        await asyncio.sleep(0)
        await asyncio.sleep(0)
        reader.feed_data((json.dumps({"type": "response", "id": proc.stdin.frames[-1]["id"], "ok": True,
                                      "result": "done"}) + "\n").encode())
        assert await pending == "done"
        reader.feed_eof()
        ended.set()
        await channel.reader

    asyncio.run(run())
