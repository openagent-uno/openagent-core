"""Requeued event deliveries hold no lease; a failed turn can declare it may rerun."""

import os
from pathlib import Path
import tempfile
import time
from types import SimpleNamespace
import unittest
from unittest import mock

from openagent_core.core import event_dispatcher
from openagent_core.memory.db import MemoryDB


class RequeueDropsTheLeaseTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.environment = mock.patch.dict(os.environ, {
            "OPENAGENT_EVENT_LEASE_TTL_SECONDS": "1",
            "OPENAGENT_EVENT_RETRY_DELAY_SECONDS": "0",
        })
        self.environment.start()
        self.temp = tempfile.TemporaryDirectory()
        self.db = MemoryDB(db_path=str(Path(self.temp.name) / "state.sqlite3"))
        await self.db.connect()
        self.event_id = await self.db.add_event(
            name="Inbound", slug="inbound", action_kind="prompt",
            prompt_template="handle it", secret_enc="encrypted-placeholder")

    async def asyncTearDown(self):
        await self.db.close()
        self.temp.cleanup()
        self.environment.stop()

    async def _claimed(self, **update):
        delivery = await self.db.add_event_delivery(
            event_id=self.event_id, source="webhook", payload={}, claimed=True)
        if update:
            await self.db.update_event_delivery(delivery, **update)
        return delivery

    async def _assert_requeued_once(self, delivery):
        row = await self.db.get_event_delivery(delivery)
        self.assertEqual(row["status"], "received")
        self.assertIsNone(row["claim_expires"])
        # The old claim's expired lease must not count the same retry again.
        with mock.patch("time.time", return_value=time.time() + 60):
            self.assertEqual(await self.db.reap_expired_event_leases(), 0)
        self.assertEqual((await self.db.get_event_delivery(delivery))["reenqueue_count"], 1)

    async def test_capacity_retry(self):
        delivery = await self._claimed(
            status="failed", finished_at=time.time() - 1,
            error=f"{MemoryDB._RETRYABLE_TURN_MARK}: 429")
        await self.db.reap_stale_event_deliveries(min_claim_age_seconds=1800)
        await self._assert_requeued_once(delivery)

    async def test_stale_in_flight_row(self):
        delivery = await self._claimed(status="running")
        with mock.patch("time.time", return_value=time.time() + 3600):
            await self.db.reap_stale_event_deliveries(min_claim_age_seconds=1800)
        await self._assert_requeued_once(delivery)

    async def test_startup_orphan(self):
        delivery = await self._claimed(status="running")
        await self.db.reap_orphan_event_deliveries()
        await self._assert_requeued_once(delivery)


class SafeToRerunTests(unittest.IsolatedAsyncioTestCase):
    async def _turn(self, **result):
        async def handler(**kwargs):
            return SimpleNamespace(session_id=kwargs["session_id"], text="", **result)

        async def update_event_delivery(*args, **kwargs):
            return None

        authority = SimpleNamespace(
            deferred=True, delegation_id="grant",
            authority=SimpleNamespace(subject_id="alice"))
        agent = SimpleNamespace(
            extensions=SimpleNamespace(event_handler=handler, execution_profile_selector=None))
        with mock.patch("openagent_core.runtime.current_execution_context", return_value=authority):
            return await event_dispatcher._dispatch_prompt(
                agent=agent, db=SimpleNamespace(update_event_delivery=update_event_delivery),
                event={"id": "event", "name": "Inbound"}, payload={},
                delivery_id="delivery", source="webhook")

    async def test_declared_on_a_passing_failure(self):
        outcome = await self._turn(failed=True, error="429", safe_to_rerun=True)
        self.assertIs(outcome["safe_to_rerun"], True)

    async def test_absent_unless_declared(self):
        outcome = await self._turn(failed=True, error="429")
        self.assertNotIn("safe_to_rerun", outcome)

    async def test_absent_on_a_genuine_failure(self):
        outcome = await self._turn(failed=True, error="bad template", safe_to_rerun=True)
        self.assertNotIn("safe_to_rerun", outcome)

    async def test_absent_on_success(self):
        outcome = await self._turn(failed=False, safe_to_rerun=True)
        self.assertNotIn("safe_to_rerun", outcome)


if __name__ == "__main__":
    unittest.main()
