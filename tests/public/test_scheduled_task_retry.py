import asyncio
import os
import tempfile
import time
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import aiosqlite

from openagent_core.core.scheduler import Scheduler
from openagent_core.memory.db import MemoryDB


class ScheduledTaskRetryTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.db = MemoryDB(str(Path(self.temp.name) / "openagent.db"))
        await self.db.connect()
        self.addAsyncCleanup(self.db.close)
        self.task_id = await self.db.add_task(
            "Morning work", "0 9 * * *", "do the work",
        )
        self.task = await self.db.get_task(self.task_id)
        self.scheduler = Scheduler(
            db=self.db,
            agent=SimpleNamespace(name="test", model=None),
        )
        self.previous_delays = os.environ.get(
            "OPENAGENT_SCHEDULED_TASK_RETRY_DELAYS_SECONDS",
        )
        os.environ["OPENAGENT_SCHEDULED_TASK_RETRY_DELAYS_SECONDS"] = "60,120"
        self.addCleanup(self._restore_delays)

    def _restore_delays(self):
        if self.previous_delays is None:
            os.environ.pop(
                "OPENAGENT_SCHEDULED_TASK_RETRY_DELAYS_SECONDS", None,
            )
        else:
            os.environ[
                "OPENAGENT_SCHEDULED_TASK_RETRY_DELAYS_SECONDS"
            ] = self.previous_delays

    async def _failed_run(self, error, *, trigger="schedule"):
        run_id = await self.db.add_task_run(
            task_id=self.task_id,
            trigger=trigger,
        )
        await self.db.update_task_run(
            run_id,
            status="failed",
            finished_at=time.time(),
            error=error,
        )
        return await self.db.get_task_run(run_id)

    async def _request_count(self):
        conn = await self.db._ensure_connected()
        row = await (
            await conn.execute("SELECT COUNT(*) FROM task_run_requests")
        ).fetchone()
        return int(row[0])

    async def test_first_unattended_failure_reaches_the_host_once_per_streak(self):
        reported = []

        async def failed(kind, definition, run):
            reported.append((kind, definition["id"], run["id"]))

        self.scheduler.execution_service = SimpleNamespace(unattended_run_failed=failed)
        permanent = "ModelProviderError: The selected model is not available"

        # A transient failure with a retry queued is not final yet.
        first = await self._failed_run("TimeoutError: upstream timed out")
        await self.scheduler._settle_failed_task(self.task, first)
        self.assertEqual(await self._request_count(), 1)
        self.assertEqual(reported, [])
        # The last attempt of the same chain is one failure, not a second one.
        last = await self._failed_run(permanent, trigger=f"automatic-retry:2:{first['id']}")
        await self.scheduler._settle_failed_task(self.task, last)
        self.assertEqual(reported, [("scheduled_task", self.task_id, last["id"])])
        # The definition keeps failing: the host already knows.
        await self.scheduler._settle_failed_task(self.task, await self._failed_run(permanent))
        self.assertEqual(len(reported), 1)
        # After a success, a new failure is news again.
        run_id = await self.db.add_task_run(task_id=self.task_id, trigger="schedule")
        await self.db.update_task_run(run_id, status="success", finished_at=time.time())
        again = await self._failed_run(permanent)
        await self.scheduler._settle_failed_task(self.task, again)
        self.assertEqual([entry[2] for entry in reported], [last["id"], again["id"]])

    async def test_scheduled_workflow_failure_is_reported_but_a_manual_one_is_not(self):
        workflow = {"id": "wf", "name": "Nightly"}
        rows = {}

        async def run_workflow(scheduler, wf, *, run_id, **_):
            rows[run_id] = {"id": run_id, "status": "failed", "error": "node failed", "trigger": "schedule"}
            return rows[run_id]

        service = SimpleNamespace(unattended_run_failed=AsyncMock(), run_workflow=run_workflow)
        db = SimpleNamespace(
            begin_requested_workflow_run=AsyncMock(return_value=True),
            get_workflow=AsyncMock(return_value=workflow),
            get_workflow_run=AsyncMock(side_effect=lambda run_id: rows[run_id]),
            list_workflow_runs=AsyncMock(side_effect=lambda *a, **k: list(rows.values())),
        )
        scheduler = Scheduler(db=db, agent=SimpleNamespace(name="test", model=None), execution_service=service)
        await scheduler._run_requested_workflow({"id": "manual", "run_id": "one"}, workflow)
        service.unattended_run_failed.assert_not_awaited()
        rows.clear()
        await scheduler._run_requested_workflow(
            {"id": "due", "run_id": "two", "trigger": "schedule", "schedule": {"node_id": "start"}}, workflow)
        service.unattended_run_failed.assert_awaited_once_with(
            "workflow", workflow, {**rows["two"], "entry_node_id": "start"})

    async def test_a_failing_report_never_changes_the_recorded_outcome(self):
        self.scheduler.execution_service = SimpleNamespace(
            unattended_run_failed=AsyncMock(side_effect=RuntimeError("offline")))
        run = await self._failed_run("ValueError: invalid input")
        await self.scheduler._settle_failed_task(self.task, run)
        self.assertEqual((await self.db.get_task_run(run["id"]))["status"], "failed")

    async def test_a_slow_task_does_not_run_beside_itself(self):
        started, release = [], asyncio.Event()

        async def work(request, task, **_):
            started.append(request["run_id"])
            await release.wait()

        async def due():
            await self.db.update_task(self.task_id, next_run=time.time() - 1)
            await self.scheduler._dispatch_due()
            await asyncio.sleep(0)

        self.scheduler.execution_service = SimpleNamespace(definition_authorized=AsyncMock(return_value=True))
        self.scheduler._run_requested_task = work
        await due()
        await due()
        self.assertEqual(len(started), 1)
        # The occurrence is passed over, not queued behind the slow one.
        self.assertGreater((await self.db.get_task(self.task_id))["next_run"], time.time())
        runs = await self.db.list_task_runs(self.task_id)
        self.assertEqual([run["id"] for run in runs], started)
        release.set()
        await asyncio.gather(*self.scheduler._workflow_tasks)
        await asyncio.sleep(0)
        await due()
        self.assertEqual(len(started), 2)

    async def test_late_scheduler_enable_cannot_dispatch_a_missed_slot(self):
        await self.db.update_task(self.task_id, next_run=time.time() - 600)
        entered, resume = asyncio.Event(), asyncio.Event()

        async def allow(_kind, _task):
            if not entered.is_set():
                entered.set()
                await resume.wait()
            return True

        scheduler = self.scheduler
        scheduler.execution_service = SimpleNamespace(definition_authorized=allow)
        await scheduler.set_enabled_domains({"events"})
        # The events worker already has a live loop. Drive a single tick
        # while startup is suspended in the first definition check.
        scheduler._task = asyncio.current_task()
        spawned = []
        def capture(coro):
            spawned.append(True)
            coro.close()
        scheduler._spawn_workflow = capture
        enable = asyncio.create_task(scheduler.set_enabled_domains({"events", "scheduler"}))
        try:
            await asyncio.wait_for(entered.wait(), 3)
            await scheduler._dispatch_due()
            self.assertFalse(spawned)
            self.assertFalse(scheduler.domain_enabled("scheduler"))
        finally:
            resume.set()
            await enable
            scheduler._task = None
        self.assertTrue(scheduler.domain_enabled("scheduler"))
        self.assertGreater((await self.db.get_task(self.task_id))["next_run"], time.time())
        await scheduler._dispatch_due()
        self.assertFalse(spawned)
        await self.db.update_task(self.task_id, next_run=time.time() - 1)
        await scheduler._dispatch_due()
        self.assertEqual(spawned, [True])

    async def test_failed_activation_keeps_new_domain_closed(self):
        scheduler = self.scheduler
        scheduler.execution_service = SimpleNamespace(
            definition_authorized=AsyncMock(return_value=True),
        )
        await scheduler.set_enabled_domains({"events"})
        scheduler._task = asyncio.current_task()
        try:
            with patch.object(self.db, "update_task", side_effect=OSError):
                with self.assertRaises(OSError):
                    await scheduler.set_enabled_domains({"scheduler", "events"})
            self.assertEqual(scheduler.enabled_domains, {"events"})
            await scheduler.set_enabled_domains({"scheduler", "events"})
            due = time.time() - 3
            await self.db.update_task(self.task_id, next_run=due)
            with patch.object(self.db, "list_schedules", side_effect=OSError):
                with self.assertRaises(OSError):
                    await scheduler.set_enabled_domains({"scheduler", "workflows"})
            self.assertEqual(scheduler.enabled_domains, {"scheduler", "events"})
            await scheduler.set_enabled_domains({"scheduler", "workflows"})
            self.assertEqual((await self.db.get_task(self.task_id))["next_run"], due)
        finally:
            scheduler._task = None

    async def test_a_slot_that_fell_due_during_a_restart_still_runs_once(self):
        async def allow(_kind, _task):
            return True

        self.scheduler.execution_service = SimpleNamespace(definition_authorized=allow)
        workflow_id = await self.db.add_workflow(name="Weekly", graph={"nodes": [], "edges": []})
        await self.db.upsert_schedule(
            workflow_id=workflow_id, node_id="start", cron_expression="0 9 * * 1", next_run_at=time.time())
        schedule_id = (await self.db.list_schedules(enabled_only=True))[0]["id"]

        async def cursors(due):
            await self.db.update_task(self.task_id, next_run=due)
            await self.db.update_schedule(schedule_id, next_run_at=due)
            await self.scheduler._recalculate_next_runs()
            schedule = next(s for s in await self.db.list_schedules(enabled_only=True) if s["id"] == schedule_id)
            return (await self.db.get_task(self.task_id))["next_run"], schedule["next_run_at"]

        now = time.time()
        self.assertEqual((now - 40, now - 40), await cursors(now - 40))
        self.assertEqual([self.task_id], [task["id"] for task in await self.db.get_due_tasks(now)])
        self.assertTrue(all(value > now for value in await cursors(now - 7200)))
        with patch.dict(os.environ, {"OPENAGENT_SCHEDULER_MISSED_SLOT_GRACE_S": "0"}):
            self.assertTrue(all(value > now for value in await cursors(now - 40)))
        # A pause that somebody chose is not made up when it ends.
        await self.scheduler.set_enabled_domains(())
        await self.scheduler.set_enabled_domains({"scheduler", "workflows"})
        self.assertTrue(all(value > now for value in await cursors(now - 40)))

    async def test_an_empty_queue_asks_the_host_nothing(self):
        asked = []

        async def authorized(kind):
            asked.append(kind)
            return (self.task_id,)

        self.scheduler.execution_service = SimpleNamespace(authorized_definition_ids=authorized)
        await self.scheduler._drain_task_run_requests()
        await self.scheduler._drain_event_deliveries()
        self.assertEqual([], asked)
        await self.db.enqueue_task_run_request(task_id=self.task_id, trigger="manual", not_before=time.time() + 60)
        await self.scheduler._drain_task_run_requests()
        self.assertEqual([], asked)
        await self.db.enqueue_task_run_request(task_id=self.task_id, trigger="manual")
        with patch.object(self.scheduler, "_run_requested_task", AsyncMock()) as run:
            await self.scheduler._drain_task_run_requests()
            await asyncio.sleep(0)
        self.assertEqual(["task"], asked)
        run.assert_awaited_once()

    async def test_a_host_with_one_worker_closes_the_runs_a_previous_process_left_open(self):
        from openagent_core.automation_runtime import AutomationRuntime

        async def nothing(*_args):
            return ()

        orphan = await self.db.add_task_run(task_id=self.task_id, trigger="schedule")
        await self.db.update_task_run(orphan, status="running")
        automation = AutomationRuntime(self.db, SimpleNamespace(name="test", model=None),
                                       SimpleNamespace(authorized_definition_ids=nothing, definition_authorized=nothing))
        self.assertEqual(1, await automation.settle_interrupted_runs())
        await automation.enable("scheduler", SimpleNamespace())
        self.addAsyncCleanup(automation.close)
        run = await self.db.get_task_run(orphan)
        self.assertEqual("failed", run["status"])
        self.assertIn("prior process", run["error"])
        self.assertEqual(0, await self._request_count())
        own = await self.db.add_task_run(task_id=self.task_id, trigger="schedule")
        await self.db.update_task_run(own, status="running")
        # Another worker may own it: starting never closes a run by itself.
        with self.assertRaises(RuntimeError):
            await automation.settle_interrupted_runs()
        await automation.enable("events", SimpleNamespace())
        self.assertEqual("running", (await self.db.get_task_run(own))["status"])

    async def test_a_child_that_failed_is_not_recorded_as_success(self):
        from openagent_core import ExecutionContext, PrincipalRef, RuntimeSettings
        from openagent_core.core.child_session import ChildSessionResult
        from openagent_core.runtime import execution_scope

        user = PrincipalRef("issuer", "tenant", "user")
        context = ExecutionContext(user, user, user, "run-session", "agent", (user,), deferred=True, delegation_id="grant")
        runtime = SimpleNamespace(settings=RuntimeSettings("agent", Path(self.temp.name).resolve() / "runtime.db"))
        for status, expected in (("failed", "failed"), ("cancelled", "cancelled")):
            child = AsyncMock(return_value=ChildSessionResult(
                "child", "", failed=True, error=status + ": the provider refused", status=status))
            with (patch("openagent_core.core.child_session.run_child_session", child),
                    execution_scope(runtime, context, "run")):
                await self.scheduler._execute_task(self.task, trigger="manual")
            run = (await self.db.list_task_runs(self.task_id, limit=1))[0]
            self.assertEqual((expected, status + ": the provider refused"), (run["status"], run["error"]))

    async def test_startup_recalculates_schedule_with_an_older_read_snapshot(self):
        async def allow_task(_kind, _task):
            return True

        self.scheduler.execution_service = SimpleNamespace(
            definition_authorized=allow_task,
        )
        await self.db.update_task(self.task_id, next_run=time.time() - 86400)
        reader = await self.db._ensure_connected()
        await reader.execute("BEGIN")
        self.addAsyncCleanup(reader.rollback)
        await self.db.get_task(self.task_id)

        async with aiosqlite.connect(self.db.db_path) as writer:
            await writer.execute(
                "UPDATE scheduled_tasks SET name = ? WHERE id = ?",
                ("Renamed concurrently", self.task_id),
            )
            await writer.commit()

        await self.scheduler._recalculate_next_runs()
        self.assertTrue(reader.in_transaction)
        await reader.rollback()
        task = await self.db.get_task(self.task_id)
        self.assertEqual("Renamed concurrently", task["name"])
        self.assertGreater(task["next_run"], time.time())

    async def test_delayed_request_is_not_claimed_early_and_is_deduplicated(self):
        trigger = "automatic-retry:1:root-run"
        request_id = await self.db.enqueue_task_run_request(
            task_id=self.task_id,
            trigger=trigger,
            not_before=time.time() + 60,
            deduplicate=True,
        )
        duplicate_id = await self.db.enqueue_task_run_request(
            task_id=self.task_id,
            trigger=trigger,
            not_before=time.time() + 60,
            deduplicate=True,
        )
        self.assertEqual(request_id, duplicate_id)
        self.assertEqual([], await self.db.claim_pending_task_requests())

        conn = await self.db._ensure_connected()
        await conn.execute(
            "UPDATE task_run_requests SET created_at = ? WHERE id = ?",
            (time.time() - 1, request_id),
        )
        await conn.commit()
        claimed = await self.db.claim_pending_task_requests()
        self.assertEqual([request_id], [row["id"] for row in claimed])

    async def test_transient_failure_queues_retry_and_preserves_root_error(self):
        run = await self._failed_run(
            "ModelRateLimitError: upstream returned 429 Too Many Requests",
        )
        request_id = await self.scheduler._maybe_schedule_task_retry(
            self.task, run,
        )
        self.assertIsNotNone(request_id)
        request = await self.db.get_task_run_request(request_id)
        self.assertEqual(
            f"automatic-retry:1:{run['id']}", request["trigger"],
        )
        self.assertGreater(request["created_at"], time.time())
        self.assertEqual([], await self.db.claim_pending_task_requests())
        updated = await self.db.get_task_run(run["id"])
        self.assertIn("upstream returned 429", updated["error"])
        self.assertIn("automatic retry 1/2 queued", updated["error"])

    async def test_retry_stops_after_tool_activity_permanent_error_or_budget(self):
        tool_run = await self._failed_run("rate limit 429")
        original_check = self.db.task_run_has_tool_activity

        async def has_activity(_run_id):
            return True

        self.db.task_run_has_tool_activity = has_activity
        self.assertIsNone(
            await self.scheduler._maybe_schedule_task_retry(self.task, tool_run),
        )
        self.db.task_run_has_tool_activity = original_check

        permanent = await self._failed_run("invalid request: bad template")
        self.assertIsNone(
            await self.scheduler._maybe_schedule_task_retry(self.task, permanent),
        )
        exhausted = await self._failed_run(
            "rate limit 429",
            trigger="automatic-retry:2:root-run",
        )
        self.assertIsNone(
            await self.scheduler._maybe_schedule_task_retry(self.task, exhausted),
        )
        self.assertEqual(0, await self._request_count())

    async def test_preclaimed_wrapper_does_not_erase_provider_detail(self):
        run = await self._failed_run(
            "ModelRateLimitError: account pool exhausted",
        )

        async def generic_wrapper_failure(_task):
            raise RuntimeError("Scheduled task did not complete successfully")

        self.scheduler.run_task = generic_wrapper_failure
        await self.scheduler._run_preclaimed_task(
            {**self.task, "_preclaimed_run_id": run["id"]},
        )
        updated = await self.db.get_task_run(run["id"])
        self.assertIn("account pool exhausted", updated["error"])
        self.assertNotIn("did not complete successfully", updated["error"])
        self.assertIn("automatic retry 1/2 queued", updated["error"])


if __name__ == "__main__":
    unittest.main()
