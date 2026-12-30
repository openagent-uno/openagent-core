"""Reading and writing the stored conversation without losing it.

A session row holds the whole conversation and every save replaces it. A read
that fails therefore must never look like a conversation that does not exist:
the turn would start empty and its save would replace what was stored.
"""

from __future__ import annotations

import asyncio
import sqlite3
from typing import Any, Awaitable, Callable, Optional

from openagent_core.core.logging import elog

# A write that upgrades a WAL read transaction is refused at once, without the
# busy timeout. It succeeds when it is simply made again.
_RETRY_DELAYS = (0.2, 1.0)


class SessionUnavailable(RuntimeError):
    """The stored conversation could not be read, so the turn did not start."""

    def __init__(self) -> None:
        super().__init__(
            "The conversation history could not be read, so this turn did not start. "
            "The stored history is unchanged. Try again."
        )


def _transient(exc: BaseException) -> bool:
    if isinstance(exc, (sqlite3.OperationalError, ConnectionError, TimeoutError)):
        return True
    try:
        from sqlalchemy.exc import InterfaceError, OperationalError
    except ImportError:  # pragma: no cover - optional storage dependency
        return False
    return isinstance(exc, (InterfaceError, OperationalError))


def report(action: str, session_id: Optional[str], exc: BaseException) -> None:
    # Driver messages and tracebacks can include the serialized conversation.
    elog(
        f"runtime.session.{action}_failed",
        level="error",
        session_id=session_id,
        error_type=type(exc).__name__,
    )


async def attempt(operation: Callable[[], Awaitable[Any]]) -> Any:
    """Run a storage operation, repeating it when the store was only busy."""
    for delay in _RETRY_DELAYS:
        try:
            return await operation()
        except Exception as exc:
            if not _transient(exc):
                raise
            await asyncio.sleep(delay)
    return await operation()
