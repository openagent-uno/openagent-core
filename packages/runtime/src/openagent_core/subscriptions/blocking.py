"""Keep a blocking protocol iterator and its leases on one cancellable worker."""
from __future__ import annotations

import asyncio
import contextvars
import queue
import socket
import threading
import time

_cancel = contextvars.ContextVar('subscription-request-cancel', default=None)


class UpstreamCancelled(RuntimeError):
    pass


def cancel_event():
    return _cancel.get()


def check_cancelled():
    event = cancel_event()
    if event is not None and event.is_set():
        raise UpstreamCancelled('Subscription request cancelled')


def sleep(seconds):
    event = cancel_event()
    if event is None:
        time.sleep(seconds)
    elif event.wait(max(0, seconds)):
        check_cancelled()


def acquire(semaphore, timeout):
    event = cancel_event()
    if event is None:
        return semaphore.acquire(timeout=timeout)
    deadline = time.monotonic() + max(0, timeout)
    while True:
        check_cancelled()
        remaining = deadline - time.monotonic()
        if semaphore.acquire(timeout=min(0.05, max(0, remaining))):
            if event.is_set():
                semaphore.release()
                check_cancelled()
            return True
        if remaining <= 0:
            return False


class ReaderOwnedResponse:
    """A streamed httpx response whose descriptor only its reading thread frees.

    Closing a TLS socket while another thread is still reading it frees a
    descriptor number the reader goes on using. The next file this process
    opens gets that number: OpenSSL then reads an end of file from it and
    writes its 24-byte closing alert into it, which is how a shared credential
    store ended with bytes after its JSON. ``close`` may be called from any
    thread: while a read is in progress it only shuts the connection down,
    which wakes the reader, and the reader releases the response.
    """

    def __init__(self, response, client):
        self._response, self._client = response, client
        self._lock = threading.Lock()
        self._reader = None
        self._released = False
        self._wake = _connection_handle(response)

    def lines(self):
        with self._lock:
            if self._released:
                return
            self._reader = threading.get_ident()
        try:
            yield from self._response.iter_lines()
        finally:
            with self._lock:
                self._reader = None
            self.close()

    def close(self):
        with self._lock:
            if self._reader not in (None, threading.get_ident()):
                if self._wake is not None:
                    try:
                        self._wake.shutdown(socket.SHUT_RDWR)
                    except OSError:
                        pass  # The peer already disconnected.
                return
            released, self._released = self._released, True
        if released:
            return
        try:
            self._response.close()
        finally:
            self._client.close()
            if self._wake is not None:
                self._wake.close()


def _connection_handle(response):
    """A private handle on the response's connection, or None without a socket.

    The duplicate keeps its own descriptor: shutting it down reaches the shared
    connection and can never reach whatever reuses the original number.
    """
    stream = response.extensions.get('network_stream')
    connection = stream.get_extra_info('socket') if stream is not None else None
    if not isinstance(connection, socket.socket):
        return None
    try:
        return socket.fromfd(connection.fileno(), connection.family, connection.type)
    except OSError:
        return None


def close_on_cancel(close):
    """Interrupt a blocking response read without retaining a watcher afterward.

    ``close`` runs on the watcher thread, so it must not free a descriptor the
    reader may still be using (see ``ReaderOwnedResponse``).
    """
    event = cancel_event()
    finished = threading.Event()
    if event is not None:
        def watch():
            while not finished.wait(0.05):
                if event.is_set():
                    try:
                        close()
                    except Exception:
                        pass
                    return
        threading.Thread(target=watch, name='subscription-response-cancel', daemon=True).start()
    return finished


async def iterate(iterator, *, heartbeat_s=1.0):
    """Run every next/close on one thread, with bounded buffering and cancellation.

    Moving a suspended generator between thread-pool workers loses ownership of
    thread-local file locks. The producer must close that same generator even
    when a consumer leaves between chunks. No default executor shutdown wait is
    introduced by a blocked external socket.
    """
    event = threading.Event()
    output = queue.Queue(maxsize=8)
    done = object()
    def put(item):
        while not event.is_set():
            try:
                output.put(item, timeout=0.05)
                return True
            except queue.Full:
                pass
        return False
    def produce():
        token = _cancel.set(event)
        try:
            try:
                for item in iterator:
                    check_cancelled()
                    if not put((True, item)):
                        break
            except BaseException as exc:
                put((False, exc))
            finally:
                close = getattr(iterator, 'close', None)
                if close is not None:
                    try:
                        close()
                    except BaseException as exc:
                        put((False, exc))
        finally:
            _cancel.reset(token)
            put(done)
    context = contextvars.copy_context()
    threading.Thread(target=context.run, args=(produce,), name='subscription-stream', daemon=True).start()
    next_heartbeat = time.monotonic() + heartbeat_s if heartbeat_s else None
    try:
        while True:
            try:
                item = output.get_nowait()
            except queue.Empty:
                if next_heartbeat is not None and time.monotonic() >= next_heartbeat:
                    next_heartbeat = time.monotonic() + heartbeat_s
                    yield ': keepalive\n\n'
                await asyncio.sleep(0.01)
                continue
            if item is done:
                return
            success, value = item
            if not success:
                raise value
            yield value
    finally:
        event.set()


async def run(function, *args):
    def result():
        yield function(*args)
    stream = iterate(result(), heartbeat_s=None)
    try:
        return await anext(stream)
    finally:
        await stream.aclose()
