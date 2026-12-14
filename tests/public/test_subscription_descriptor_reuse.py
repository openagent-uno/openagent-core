"""A cancelled stream must never leave its descriptor number to another file.

Closing a TLS connection under a thread that is still reading it frees the
descriptor number OpenSSL goes on using. A credential store saved at that
moment received the number and, after its JSON, a 24-byte TLS alert.
"""
import os
import socket
import stat
import threading

import httpx
import pytest
from openagent_core.subscriptions import blocking
from openagent_core.subscriptions.claude import cc_anthropic
from openagent_core.subscriptions.codex import codex_backend
from openagent_core.subscriptions.credential_storage import write_credentials


@pytest.fixture
def stalled_stream():
    """An upstream that answers, sends one line and then goes silent."""
    listener = socket.create_server(('127.0.0.1', 0))
    done = threading.Event()

    def serve():
        connection, _ = listener.accept()
        with connection:
            connection.recv(65536)
            connection.sendall(b'HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\n\r\ndata: {}\n')
            done.wait(10)

    server = threading.Thread(target=serve, daemon=True)
    server.start()
    yield f'http://127.0.0.1:{listener.getsockname()[1]}/stream'
    done.set()
    listener.close()
    server.join(2)


def _codex(url, cancelled):
    _, _, lines, close = codex_backend._post_httpx(url, {}, b'{}', timeout=10)
    token = blocking._cancel.set(cancelled)
    try:
        blocking.close_on_cancel(close)
    finally:
        blocking._cancel.reset(token)
    return lines


def _claude(url, cancelled):
    _, _, lines = cc_anthropic._post_httpx(url, {}, b'{}', stream=True, timeout=10, cancel_event=cancelled)
    return lines


@pytest.mark.parametrize('open_stream', [_codex, _claude])
def test_only_the_reading_thread_frees_a_cancelled_connection(stalled_stream, monkeypatch, open_stream):
    closing_threads = []
    real_close = httpx.Response.close

    def recorded_close(response):
        closing_threads.append(threading.get_ident())
        real_close(response)

    monkeypatch.setattr(httpx.Response, 'close', recorded_close)
    cancelled, first_line = threading.Event(), threading.Event()
    lines = open_stream(stalled_stream, cancelled)

    def read():
        try:
            for _ in lines:
                first_line.set()
        except httpx.TransportError:
            pass

    reader = threading.Thread(target=read, daemon=True)
    reader.start()
    assert first_line.wait(5)
    cancelled.set()
    reader.join(5)
    assert not reader.is_alive(), 'The cancelled read was not interrupted'
    assert closing_threads and set(closing_threads) == {reader.ident}


class _Response:
    """A response whose read can be held between the wake-up and the release."""

    def __init__(self, connection):
        self.connection = connection
        self.extensions = {'network_stream': self}
        self.reading, self.woken, self.resume = (threading.Event() for _ in range(3))
        self.closed_by = None

    def get_extra_info(self, name):
        return self.connection if name == 'socket' else None

    def iter_lines(self):
        self.reading.set()
        self.connection.recv(1)
        self.woken.set()
        assert self.resume.wait(5)
        yield from ()

    def close(self):
        self.closed_by = threading.get_ident()
        self.connection.close()


def test_a_file_opened_during_a_cancelled_read_gets_another_descriptor(tmp_path):
    local, peer = socket.socketpair()
    response, number = _Response(local), local.fileno()
    upstream = blocking.ReaderOwnedResponse(response, httpx.Client())
    reader = threading.Thread(target=lambda: list(upstream.lines()), daemon=True)
    reader.start()
    try:
        assert response.reading.wait(5)
        upstream.close()
        assert response.woken.wait(5), 'close() did not wake the reader'
        # The reader is still inside its read: the number must stay a socket.
        with open(tmp_path / 'credentials.json', 'wb') as store:
            assert store.fileno() != number
            assert stat.S_ISSOCK(os.fstat(number).st_mode)
        assert response.closed_by is None
    finally:
        response.resume.set()
        reader.join(5)
        peer.close()
    assert response.closed_by == reader.ident
    upstream.close()  # Already released: nothing left to free.


def test_close_before_the_first_read_releases_at_once():
    local, peer = socket.socketpair()
    response = _Response(local)
    upstream = blocking.ReaderOwnedResponse(response, httpx.Client())
    upstream.close()
    assert response.closed_by == threading.get_ident()
    assert list(upstream.lines()) == [] and not response.reading.is_set()
    peer.close()


def _stray_write(monkeypatch, *, times):
    """Append a TLS alert record to the open temporary file, as the race did."""
    real_fsync, remaining = os.fsync, [times]

    def fsync(fd):
        if remaining[0]:
            remaining[0] -= 1
            os.write(fd, b'\x17\x03\x03\x00\x13' + bytes(19))
        real_fsync(fd)

    monkeypatch.setattr(os, 'fsync', fsync)


def test_credentials_with_stray_bytes_are_written_again(tmp_path, monkeypatch):
    store = tmp_path / '1-codex.json'
    write_credentials(store, {'accounts': []})
    clean = store.read_bytes()
    store.unlink()
    _stray_write(monkeypatch, times=1)
    write_credentials(store, {'accounts': []})
    assert store.read_bytes() == clean
    assert os.listdir(tmp_path) == [store.name]


def test_credentials_that_never_verify_keep_the_existing_store(tmp_path, monkeypatch):
    store = tmp_path / '1-codex.json'
    write_credentials(store, {'accounts': ['kept']})
    before = store.read_bytes()
    _stray_write(monkeypatch, times=99)
    with pytest.raises(OSError, match='existing data was preserved'):
        write_credentials(store, {'accounts': ['new']})
    assert store.read_bytes() == before
    assert os.listdir(tmp_path) == [store.name]
