"""Atomic replacement of credential files; no provider or network operations."""

import json
import os
import tempfile
from pathlib import Path


_WRITE_ATTEMPTS = 3


def write_credentials(path: Path, data: dict) -> None:
    """Replace ``path`` only with bytes read back from the finished file.

    A store that cannot be parsed takes every account in it out of service, so
    a temporary file that holds anything but the payload is never published:
    the write is repeated, then fails and leaves the existing store in place.
    """
    # Serialize first: invalid data must not touch an existing credential file.
    payload = json.dumps(data, indent=2).encode("utf-8")
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    for _ in range(_WRITE_ATTEMPTS):
        # mkstemp creates mode 0600 on POSIX before any secret is written.
        # On Windows, access is controlled by the containing directory's ACL.
        fd, temporary = tempfile.mkstemp(prefix=f".{path.name}.", suffix=".tmp", dir=path.parent)
        try:
            with os.fdopen(fd, "wb") as stream:
                stream.write(payload)
                stream.flush()
                os.fsync(stream.fileno())
            # Read it back by name, after its writable descriptor is gone.
            if Path(temporary).read_bytes() == payload:
                os.replace(temporary, path)
                return
        finally:
            try:
                os.unlink(temporary)
            except FileNotFoundError:
                pass
    raise OSError("Subscription credential file failed verification; existing data was preserved")
