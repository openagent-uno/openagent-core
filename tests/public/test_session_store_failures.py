"""A store that cannot answer must not look like an empty conversation."""

import sqlite3
import unittest
from types import SimpleNamespace
from unittest import mock

from openagent_core.core._runner import _session_io
from openagent_core.core._runner.agent import _storage as agent_storage
from openagent_core.core._runner.team import _storage as team_storage


class _Store:
    """A synchronous store whose first calls fail."""

    def __init__(self, failures: int, error: Exception) -> None:
        self.failures, self.error, self.calls, self.saved = failures, error, 0, []

    def _answer(self):
        self.calls += 1
        if self.calls <= self.failures:
            raise self.error

    def get_session(self, **_):
        self._answer()
        return None

    def upsert_session(self, session):
        self._answer()
        self.saved.append(session)
        return session


def _owner(store):
    return SimpleNamespace(
        db=store, id="a", name="a", model=None, metadata=None, session_state=None, introduction=None,
        cache_session=False, _cached_session=None, team_id=None, workflow_id=None, parent_team_id=None,
        members=[], mode=None,
    )


class SessionStoreFailures(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        patch = mock.patch.object(_session_io, "_RETRY_DELAYS", (0, 0))
        patch.start()
        self.addCleanup(patch.stop)

    async def test_a_failed_read_does_not_start_an_empty_conversation(self) -> None:
        for error in (ValueError("damaged row"), sqlite3.OperationalError("database is locked")):
            for read in (agent_storage.aread_or_create_session, team_storage._aread_or_create_session):
                with self.subTest(error=error, read=read.__qualname__):
                    store = _Store(99, error)
                    with self.assertRaises(_session_io.SessionUnavailable) as raised:
                        await read(_owner(store), session_id="s", user_id="u")
                    self.assertIs(raised.exception.__cause__, error)
                    self.assertNotIn(str(error), str(raised.exception))
                    # A damaged row does not improve by being read again.
                    self.assertEqual(store.calls, 1 if isinstance(error, ValueError) else 3)

    def test_the_synchronous_paths_refuse_too(self) -> None:
        for read in (agent_storage.read_or_create_session, team_storage._read_or_create_session):
            with self.assertRaises(_session_io.SessionUnavailable):
                read(_owner(_Store(99, ValueError("damaged row"))), session_id="s", user_id="u")

    async def test_a_store_that_was_only_busy_is_asked_again(self) -> None:
        store = _Store(2, sqlite3.OperationalError("database is locked"))
        with mock.patch.object(agent_storage, "get_agent_data", return_value={}):
            session = await agent_storage.aread_or_create_session(_owner(store), session_id="s", user_id="u")
        self.assertEqual((session.session_id, store.calls), ("s", 3))
        for write in (agent_storage.aupsert_session, team_storage._aupsert_session):
            store = _Store(2, sqlite3.OperationalError("database is locked"))
            await write(_owner(store), session)
            self.assertEqual(store.saved, [session])

    async def test_a_turn_that_cannot_be_saved_is_reported(self) -> None:
        for write in (agent_storage.aupsert_session, team_storage._aupsert_session):
            with mock.patch.object(_session_io, "elog") as log:
                await write(_owner(_Store(99, sqlite3.OperationalError("disk I/O error"))), SimpleNamespace(session_id="s"))
            self.assertEqual(log.call_args.args, ("runtime.session.write_failed",))
            self.assertEqual((log.call_args.kwargs["level"], log.call_args.kwargs["session_id"]), ("error", "s"))

    def test_store_diagnostics_omit_query_parameters_and_traceback(self) -> None:
        # A driver's exception text can include the entire serialized conversation.
        for action in ("read", "write"):
            with self.assertLogs("openagent.events", level="ERROR") as captured:
                try:
                    raise sqlite3.OperationalError("query parameters: private turn body")
                except sqlite3.OperationalError as exc:
                    _session_io.report(action, "s", exc)
            [record] = captured.records
            self.assertEqual(record.msg, f"runtime.session.{action}_failed")
            self.assertEqual(record.event_data, {"session_id": "s", "error_type": "OperationalError"})
            self.assertFalse(record.exc_info)


if __name__ == "__main__":
    unittest.main()
