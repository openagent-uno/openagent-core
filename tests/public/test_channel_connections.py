"""A closed connection must not hold back the other connections of a session."""
import asyncio

from openagent_core.core.execution_origin import TrustedIngressIdentity
from openagent_core.stream.channel import RealtimeChannel


class _Session:
    session_id = "shared"

    def __init__(self):
        self.outbound = asyncio.Queue()
        self.owners = {}
        self.closed = False

    def send(self, text, owner):
        frame = {"text": text}
        self.owners[id(frame)] = owner
        self.outbound.put_nowait(frame)

    def take_outbound_ingress(self, frame):
        return self.owners.pop(id(frame), None)

    async def close(self):
        self.closed = True


class _Connection:
    def __init__(self, open_=True):
        self.open, self.got = open_, []

    async def send(self, payload):
        if self.open:
            self.got.append(payload["text"])
        return self.open


def _channel(session, gave_up):
    async def unrecoverable():
        gave_up.append(True)
    channel = RealtimeChannel(session, _Connection(False).send, encoder=lambda frame, **_: frame,
                              decoder=lambda frame: frame, on_unrecoverable=unrecoverable)
    channel.RETRY_INTERVAL_S, channel.UNRECOVERABLE_AFTER_S = 0.02, 0.2
    return channel


async def _until(done, seconds=2.0):
    for _ in range(int(seconds / 0.01)):
        if done():
            return
        await asyncio.sleep(0.01)
    raise AssertionError("condition not reached")


FIRST = TrustedIngressIdentity("device", "connection-1")
SECOND = TrustedIngressIdentity("device", "connection-2")


def test_a_late_frame_for_a_closed_connection_does_not_stop_the_next_one():
    async def run():
        session, gave_up = _Session(), []
        channel = _channel(session, gave_up)
        first, second = _Connection(), _Connection()
        channel.bind_transport(FIRST, first.send)
        await channel.start()
        session.send("answer 1", FIRST)
        await _until(lambda: first.got == ["answer 1"])
        first.open = False                       # The client left after its answer.
        session.send("late note", FIRST)         # Emitted after the turn ended.
        channel.bind_transport(SECOND, second.send)
        session.send("answer 2", SECOND)
        await _until(lambda: second.got == ["answer 2"], 0.1)
        await asyncio.sleep(0.4)                 # Past the deadline of the closed connection.
        session.send("answer 3", SECOND)
        await _until(lambda: second.got == ["answer 2", "answer 3"])
        assert not gave_up and not session.closed and first.got == ["answer 1"]
        await channel.close()
    asyncio.run(run())


def test_a_session_whose_only_connection_stays_closed_is_given_up():
    async def run():
        session, gave_up = _Session(), []
        channel = _channel(session, gave_up)
        channel.bind_transport(FIRST, _Connection(False).send)
        await channel.start()
        session.send("answer", FIRST)
        await _until(lambda: gave_up)
        await channel.close()
    asyncio.run(run())


def test_the_same_client_gets_its_waiting_frames_in_order_after_it_reconnects():
    async def run():
        session, gave_up = _Session(), []
        channel = _channel(session, gave_up)
        channel.UNRECOVERABLE_AFTER_S = 5
        old = TrustedIngressIdentity("device", "connection-1", "desktop")
        channel.bind_transport(old, _Connection(False).send)
        await channel.start()
        for text in ("one", "two", "three"):
            session.send(text, old)
        await asyncio.sleep(0.1)
        again = _Connection()
        channel.bind_transport(TrustedIngressIdentity("device", "connection-2", "desktop"), again.send)
        await _until(lambda: again.got == ["one", "two", "three"])
        assert not gave_up
        await channel.close()
    asyncio.run(run())
