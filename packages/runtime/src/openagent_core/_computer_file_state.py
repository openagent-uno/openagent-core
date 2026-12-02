"""Kernel locks and record replacement for local, host-owned computer state."""

import errno
import os
import time


def lock_file(handle, *, shared=False, blocking=True):
    """Hold the lock until this handle closes. Windows serializes readers too."""
    if os.name != "nt":
        import fcntl

        mode = fcntl.LOCK_SH if shared else fcntl.LOCK_EX
        fcntl.flock(handle, mode if blocking else mode | fcntl.LOCK_NB)
        return

    import msvcrt

    handle.seek(0)
    while True:
        try:
            msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
            return
        except OSError as error:
            if error.errno != errno.EACCES:
                raise
            if not blocking:
                raise BlockingIOError(errno.EAGAIN, "Another process holds this file lock") from error
            time.sleep(0.05)


def replace_record(temporary, path):
    """Publish a flushed file from the same directory using the native filesystem."""
    if os.name == "nt":
        import ctypes
        from ctypes import wintypes

        move = ctypes.WinDLL("kernel32", use_last_error=True).MoveFileExW
        move.argtypes = [wintypes.LPCWSTR, wintypes.LPCWSTR, wintypes.DWORD]
        move.restype = wintypes.BOOL
        replace_existing, write_through = 0x01, 0x08
        if not move(os.fspath(temporary), os.fspath(path), replace_existing | write_through):
            raise ctypes.WinError(ctypes.get_last_error())
        return

    os.replace(temporary, path)
    directory = os.open(path.parent, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
    try:
        os.fsync(directory)
    finally:
        os.close(directory)
