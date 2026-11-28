"""A run accepted but not started survives its runtime; a started one is never replayed.

One session, two runs: the first is executing (holding the session), the
second is accepted and waits its turn. The runtime closes (or is lost). The
second ends `cancelled` as withdrawn before start, the first `interrupted`.
A new runtime on the same store admits the second again under the same key
and it runs exactly once; the first is not run again.
"""
import asyncio
import json
import sqlite3
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

from openagent_core import ExecutionContext, PrincipalRef, RunRequest, Runtime, RuntimeServices, RuntimeSettings
from openagent_core.contracts import RUN_WITHDRAWAL_CONTRACT, WITHDRAWN_BEFORE_START
from openagent_storage_sqlite import SqliteRuntimeStore
from test_computer_ownership import Policy


class Recording:
    """Counts executions per run; a run whose input says "hold" waits to be released."""

    def __init__(self):
        self.executed, self.started, self.release = [], asyncio.Event(), asyncio.Event()

    async def execute(self, request, context, runtime):
        self.executed.append(request.run_id)
        if json.loads(request.input).get("hold"):
            self.started.set()
            await self.release.wait()
        return "done " + request.run_id


class RunWithdrawal(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory()))
        self.tenant = uuid4().hex
        person = PrincipalRef("host", self.tenant, "alice")
        self.context = ExecutionContext(person, person, person, "room", "agent", (person,))

    async def runtime(self, executor):
        policy = Policy()
        runtime = Runtime(RuntimeSettings("agent"), RuntimeServices(SqliteRuntimeStore(self.root / "runs.db"), executor, policy))
        await runtime.start()
        return runtime

    async def test_a_waiting_run_is_withdrawn_at_close_and_runs_once_after(self):
        self.assertEqual(RUN_WITHDRAWAL_CONTRACT, 1)
        first_executor = Recording()
        runtime = await self.runtime(first_executor)
        holding = RunRequest("run-holding", "room", "key-holding", json.dumps({"hold": True}))
        waiting = RunRequest("run-waiting", "room", "key-waiting", json.dumps({"say": "hello"}))
        await runtime.submit(holding, self.context)
        await asyncio.wait_for(first_executor.started.wait(), 10)
        await runtime.submit(waiting, self.context)
        await asyncio.sleep(0.2)
        self.assertEqual((await runtime.get_run("run-waiting", self.context)).status, "queued")
        await runtime.close()
        self.assertEqual(first_executor.executed, ["run-holding"])
        stopped = SqliteRuntimeStore(self.root / "runs.db")
        await stopped.start()
        try:
            held, withdrawn = await stopped.get("run-holding"), await stopped.get("run-waiting")
        finally:
            await stopped.close()
        self.assertEqual(held.status, "interrupted")
        self.assertEqual((withdrawn.status, withdrawn.output), ("cancelled", WITHDRAWN_BEFORE_START))

        # The destination's runtime: the same request under the same key runs, once.
        second_executor = Recording()
        runtime = await self.runtime(second_executor)
        try:
            record = await runtime.submit(waiting, self.context)
            self.assertIn(record.status, ("queued", "running", "success"))
            done = await asyncio.wait_for(runtime.wait("run-waiting", self.context), 10)
            self.assertEqual((done.status, done.output), ("success", "done run-waiting"))
            again = await runtime.submit(waiting, self.context)
            self.assertEqual(again.status, "success")
            interrupted = await runtime.submit(holding, self.context)
            self.assertEqual(interrupted.status, "interrupted")
            self.assertEqual(second_executor.executed, ["run-waiting"])
        finally:
            await runtime.close()

    async def test_after_a_lost_runtime_only_the_never_started_run_is_admitted_again(self):
        executor = Recording()
        runtime = await self.runtime(executor)
        holding = RunRequest("run-holding", "room", "key-holding", json.dumps({"hold": True}))
        waiting = RunRequest("run-waiting", "room", "key-waiting", json.dumps({"say": "hello"}))
        await runtime.submit(holding, self.context)
        await asyncio.wait_for(executor.started.wait(), 10)
        await runtime.submit(waiting, self.context)
        await asyncio.sleep(0.2)
        # The process is lost: nothing finishes the runs; the store stays as written.
        for task in list(runtime._tasks.values()):
            task.cancel()
        runtime._closing = False
        await runtime.services.store.close()
        database = sqlite3.connect(self.root / "runs.db")
        statuses = dict(database.execute("SELECT id,status FROM session_runs WHERE id IN ('run-holding','run-waiting')").fetchall())
        database.close()
        # The cancelled tasks may have finished as "cancelled" (not closing): reset to the lost state.
        if statuses.get("run-waiting") != "queued" or statuses.get("run-holding") != "running":
            database = sqlite3.connect(self.root / "runs.db")
            database.execute("UPDATE session_runs SET status='queued',status_raw='queued',output_json=NULL,finished_at_ms=NULL WHERE id='run-waiting'")
            database.execute("UPDATE session_runs SET status='running',status_raw='running',output_json=NULL,finished_at_ms=NULL WHERE id='run-holding'")
            database.commit()
            database.close()
        restarted = Recording()
        runtime = await self.runtime(restarted)
        try:
            lost = await runtime.get_run("run-holding", self.context)
            self.assertEqual((lost.status, lost.output.get("effects")), ("interrupted", "unknown"))
            withdrawn = await runtime.get_run("run-waiting", self.context)
            self.assertEqual(withdrawn.output, WITHDRAWN_BEFORE_START)
            await runtime.submit(waiting, self.context)
            done = await asyncio.wait_for(runtime.wait("run-waiting", self.context), 10)
            self.assertEqual(done.status, "success")
            self.assertEqual((await runtime.submit(holding, self.context)).status, "interrupted")
            self.assertEqual(restarted.executed, ["run-waiting"])
        finally:
            await runtime.close()

    async def test_another_request_under_the_key_of_a_withdrawn_run_is_refused(self):
        from openagent_core.contracts import IdempotencyConflict

        executor = Recording()
        runtime = await self.runtime(executor)
        holding = RunRequest("run-holding", "room", "key-holding", json.dumps({"hold": True}))
        waiting = RunRequest("run-waiting", "room", "key-waiting", json.dumps({"say": "hello"}))
        await runtime.submit(holding, self.context)
        await asyncio.wait_for(executor.started.wait(), 10)
        await runtime.submit(waiting, self.context)
        await asyncio.sleep(0.2)
        await runtime.close()
        runtime = await self.runtime(Recording())
        try:
            with self.assertRaises(IdempotencyConflict):
                await runtime.submit(RunRequest("run-waiting", "room", "key-waiting", json.dumps({"say": "something else"})), self.context)
            self.assertEqual((await runtime.get_run("run-waiting", self.context)).output, WITHDRAWN_BEFORE_START)
        finally:
            await runtime.close()
