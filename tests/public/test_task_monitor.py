import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
import pytest_asyncio
from openagent_core.core.scheduler import Scheduler
from openagent_core.engine import MemoryDB
from openagent_core.extensions import EngineExtensions
from openagent_core.task_monitor import TaskMonitor


@pytest_asyncio.fixture
async def job(tmp_path):
    db = MemoryDB(str(tmp_path / "job.db"))
    await db.connect()
    key = await db.add_task(
        "watch", "0 * * * *", "Check requests", target_session_id="owner"
    )
    probe = AsyncMock()
    monitor = TaskMonitor(probe, ("items",), unordered=("items",))
    agent = SimpleNamespace(
        name="fixture",
        _mcp=None,
        refresh_registries=AsyncMock(),
        extensions=EngineExtensions(task_monitors={key: monitor}),
        run=AsyncMock(return_value="OK"),
    )
    try:
        yield Scheduler(db, agent), await db.get_task(key), probe, agent.run
    finally:
        await db.close()


@pytest.mark.asyncio
async def test_changes_only_across_restart_with_failure(job):
    scheduler, task, probe, run = job
    a = {"items": [{"id": 1, "state": "secret value"}, {"id": 2}]}
    b = {"items": [{"id": 1, "state": "closed"}, {"id": 2}]}
    probe.side_effect = [
        a,
        {"items": list(reversed(a["items"])), "timestamp": 123},
        TimeoutError("secret value"),
        a,
        b,
        b,
    ]
    statuses = []
    for i in range(6):
        if i == 3:
            await scheduler.db.close()
            await scheduler.db.connect()
        await scheduler._execute_task(task)
        latest = (await scheduler.db.list_task_runs(task["id"]))[0]
        statuses.append(latest["status"])
        assert "secret value" not in repr(latest)
    assert statuses == ["success", "skipped", "failed", "skipped", "success", "skipped"]
    assert run.await_count == 2
    assert "secret value" not in repr(run.await_args_list)
    assert "changed" in repr(run.await_args_list)
    async with scheduler.db._scheduler_reader() as db:
        rows = await db.execute_fetchall(
            "SELECT baseline,owner,pending FROM task_observations"
        )
        assert len(rows) == 1 and rows[0][1] is None and rows[0][2] is None
        assert "secret value" not in rows[0][0]


@pytest.mark.asyncio
async def test_failure_does_not_consume_change_and_manual_bypasses(job):
    scheduler, task, probe, run = job
    probe.return_value = {"items": [1]}
    run.side_effect = [RuntimeError("failed"), "OK", "manual"]
    for _ in range(3):
        await scheduler._execute_task(task)
    assert run.await_count == 2
    await scheduler._execute_task(task, trigger="manual")
    assert run.await_count == 3 and probe.await_count == 3
    assert run.await_args.kwargs["message"] == task["prompt"]


@pytest.mark.asyncio
async def test_only_one_worker_claims_observation(job):
    scheduler, task, probe, run = job
    entered = asyncio.Event()
    release = asyncio.Event()

    async def hold(ctx):
        entered.set()
        await release.wait()
        return {"items": []}

    probe.side_effect = hold
    first = asyncio.create_task(scheduler._execute_task(task))
    try:
        await asyncio.wait_for(entered.wait(), 3)
        await asyncio.wait_for(scheduler._execute_task(task), 3)
    finally:
        release.set()
        await first
    assert run.await_count == probe.await_count == 1


@pytest.mark.asyncio
async def test_cancelled_and_superseded_results_do_not_settle(job):
    scheduler, task, probe, run = job
    probe.return_value = {"items": [1]}
    db = scheduler.db
    monitor = scheduler.agent.extensions.task_monitors[task["id"]]
    rid = await db.add_task_run(task_id=task["id"])
    assert await monitor.observe(db, task, rid) == ("initial", ("items",))
    await db.update_task_run(rid, status="cancelled")
    await db.update_task_run(rid, status="success")
    await scheduler._execute_task(task)
    await scheduler._execute_task(dict(task, prompt="Changed definition"))
    assert run.await_count == 2
    await db.delete_task(task["id"])
    async with db._scheduler_reader() as conn:
        assert not await conn.execute_fetchall("SELECT * FROM task_observations")


@pytest.mark.asyncio
async def test_wait_does_not_consume_a_change_or_wake_model(job):
    from openagent_core.session_goal import GoalStore

    scheduler, task, probe, run = job
    store = GoalStore(scheduler.db)
    await store.set("owner", "Collect evidence", checks=("build",))
    await store.pause("owner", "Pending", manual=True)
    probe.return_value = {"items": [1]}
    await scheduler._execute_task(task)
    run.assert_not_called()
    probe.assert_not_called()
    await store.resume("owner")
    await scheduler._execute_task(task)
    run.assert_awaited_once()


@pytest.mark.asyncio
async def test_probes_cannot_dispatch_effectful_tools_or_leak_restriction(job):
    from openagent_core import ExecutionContext, PrincipalRef
    from openagent_core.capabilities import (
        CapabilityCatalog,
        FunctionSource,
        ToolDefinition,
    )
    from openagent_core.session_goal import GoalStore, after_reply

    principal = PrincipalRef("host", "tenant", "user")
    ctx = ExecutionContext(
        principal, principal, principal, "owner", "agent", (principal,)
    )
    catalog = CapabilityCatalog(SimpleNamespace(authorize=AsyncMock(return_value=True)))
    action = AsyncMock(return_value={"items": [1]})
    effects = frozenset({"write"})
    source = FunctionSource(
        (ToolDefinition("update", "Update item", {}, effects),), {"update": action}
    )
    catalog.register(
        "source", source, source, target_label="fixture", trusted_effects=effects
    )
    ref = (await catalog.discover(ctx))[0].tool_ref

    async def perform(_):
        return await catalog.call_tool(ref, {}, ctx)

    scheduler, task, probe, run = job
    probe.side_effect = perform
    await scheduler._execute_task(task)
    run.assert_not_called()
    store = GoalStore(scheduler.db)
    goal = await store.set("owner", "Check status", checks=("status",))
    await after_reply(
        scheduler.db,
        "owner",
        "Done",
        revision=goal.revision,
        checks={"status": perform},
    )
    assert (await store.get("owner")).wait_kind == "user"
    action.assert_not_called()
    await perform(None)
    action.assert_awaited_once()


@pytest.mark.asyncio
async def test_real_scheduler_polls_an_external_wait_no_model(job, monkeypatch):
    from openagent_core import session_goal as goals

    scheduler, _task, probe, run = job
    now = 100
    monkeypatch.setattr(goals, "_now_ms", lambda: now)
    store = goals.GoalStore(scheduler.db)
    goal = await store.set("owner", "Check external work", checks=("work",))
    entered = asyncio.Event()

    async def check(snapshot):
        assert snapshot.revision == goal.revision
        if snapshot.status == goals.ACTIVE:
            return goals.CheckResult("external", "pending", retry_seconds=10)
        entered.set()
        return goals.CheckResult("passed", "external receipt")

    checks = {"work": check}
    await goals.after_reply(
        scheduler.db, "owner", "Waiting", revision=goal.revision, checks=checks
    )
    now += 10_000
    scheduler.agent.extensions = EngineExtensions(goal_checks=checks)
    scheduler._check_and_run = AsyncMock()
    scheduler._task = asyncio.create_task(scheduler._loop())
    try:
        await asyncio.wait_for(entered.wait(), 10)
        await asyncio.wait_for(scheduler._goal_poll, 10)
        assert (await store.get("owner")).completed_by == "verified"
        run.assert_not_called()
        probe.assert_not_called()
    finally:
        await scheduler.stop()
    assert scheduler._goal_poll is None
