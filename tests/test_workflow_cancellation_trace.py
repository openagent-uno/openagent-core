import asyncio
import tempfile
import unittest
from pathlib import Path

from openagent_core.memory.db import MemoryDB
from openagent_core.workflow.cancel import flag_workflow_runs_cancelling
from openagent_core.workflow.cancellation import INTERRUPTED, STOPPED_BY_USER, cancellation_error
from openagent_core.workflow.executor import WorkflowExecutor


class _Agent:
    _mcp = None
    model = None

    async def refresh_registries(self):
        return None


class WorkflowCancellationTraceTest(unittest.IsolatedAsyncioTestCase):
    async def test_active_node_is_terminal_when_workflow_is_cancelled(self):
        with tempfile.TemporaryDirectory() as root:
            db = MemoryDB(str(Path(root) / "state.sqlite3"))
            await db.connect()
            workflow_id = await db.add_workflow(
                name="cancel trace",
                graph={
                    "version": 1,
                    "nodes": [
                        {"id": "manual", "type": "trigger-manual", "config": {}},
                        {"id": "pause", "type": "wait", "config": {"mode": "duration", "seconds": 30}},
                    ],
                    "edges": [{"id": "edge", "source": "manual", "target": "pause"}],
                    "variables": {},
                },
            )
            workflow = await db.get_workflow(workflow_id)
            executor = WorkflowExecutor(_Agent(), db)
            task = asyncio.create_task(executor.run(workflow, run_id="cancelled-run"))
            for _ in range(200):
                row = await db.get_workflow_run("cancelled-run")
                if row and any(entry["node_id"] == "pause" and entry["status"] == "running" for entry in row["trace"]):
                    break
                await asyncio.sleep(0.01)
            else:
                self.fail("wait node never entered the running state")
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await task
            row = await db.get_workflow_run("cancelled-run")
            self.assertEqual("cancelled", row["status"])
            pause = next(entry for entry in row["trace"] if entry["node_id"] == "pause")
            self.assertEqual("cancelled", pause["status"])
            self.assertIsNotNone(pause["finished_at"])
            # Nobody asked for this stop: the host cancelled the run.
            self.assertEqual(INTERRUPTED, pause["error"])
            self.assertEqual(INTERRUPTED, row["error"])
            await db.close()

    async def test_only_a_requested_stop_is_attributed_to_the_user(self):
        with tempfile.TemporaryDirectory() as root:
            db = MemoryDB(str(Path(root) / "state.sqlite3"))
            await db.connect()
            workflow_id = await db.add_workflow(name="w", graph={"version": 1, "nodes": [], "edges": []})
            run_id = await db.add_workflow_run(workflow_id=workflow_id, trigger="manual", inputs={})
            silent = asyncio.CancelledError()
            self.assertEqual(await cancellation_error(db, "workflow", run_id, silent), INTERRUPTED)
            await flag_workflow_runs_cancelling(db._conn, workflow_id=workflow_id, run_id=run_id)
            self.assertEqual(await cancellation_error(db, "workflow", run_id, silent), STOPPED_BY_USER)
            self.assertEqual(
                await cancellation_error(None, "workflow", None, asyncio.CancelledError(STOPPED_BY_USER)),
                STOPPED_BY_USER,
            )
            await db.close()


if __name__ == "__main__":
    unittest.main()
