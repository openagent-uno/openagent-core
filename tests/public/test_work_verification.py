import asyncio
from dataclasses import replace
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import pytest
import pytest_asyncio

from openagent_core import ExecutionContext, PrincipalRef
from openagent_core.core._runner.team.task import TaskList, TaskStatus
from openagent_core.core.scheduler import Scheduler
from openagent_core.engine import MemoryDB
from openagent_core.extensions import EngineExtensions
from openagent_core.learning.procedure_signals import Procedure
from openagent_core.learning.procedure_store import ProcedureStore
from openagent_core.session_goal import GoalStore, after_reply
from openagent_core.task_delivery import DeliveryRoute, deliver, statuses
from openagent_core.verification import CheckReceipt, RevisionCheck, delegated_evidence


@pytest_asyncio.fixture
async def job(tmp_path):
    db = MemoryDB(str(tmp_path / "qualify.sqlite"))
    await db.connect()
    user = PrincipalRef("test", "tenant", "owner")
    ctx = ExecutionContext(user, user, user, "private", "agent", (user,))
    key = await db.add_task("watch", "0 * * * *", "Report")
    run = await db.add_task_run(task_id=key)
    await db.update_task_run(run, status="success", output="Approved report")
    try:
        yield db, ctx, key, run
    finally:
        await db.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("difference", ["run_id", "revision", "subject", "check", None])
async def test_live_goal_check(job, difference):
    db, ctx, key, run = job
    receipt = CheckReceipt("build", "widget", "rev", "passed", run)
    if difference:
        receipt = replace(receipt, **{difference: "old"})
    check = RevisionCheck(
        "build", AsyncMock(return_value=("widget", "rev", run, receipt))
    )
    store = GoalStore(db)
    goal = await store.set(ctx.session_id, "Build", checks=("build",))
    await after_reply(
        db, ctx.session_id, "Ready", checks={"build": check}, revision=goal.revision
    )
    final = await store.get(ctx.session_id)
    assert final.status == ("paused" if difference else "achieved")
    if difference:
        assert final.wait_kind == "user" and final.continuations == 0
    else:
        assert final.completed_by == "verified"


@pytest.mark.asyncio
async def test_delegate_only_public_receipts_for_actual_child(job):
    _, ctx, _, run = job
    reader = AsyncMock()
    agent = SimpleNamespace(extensions=EngineExtensions(delegation_receipts=reader))
    child = SimpleNamespace(session_id="child", run_id=run, failed=False)
    receipt = CheckReceipt("build", "widget", "revision", "passed", run)
    with patch("openagent_core.runtime.current_execution_context", return_value=ctx):
        reader.return_value = (receipt,)
        assert (await delegated_evidence(agent, child))["checks"] == [
            dict(check="build", subject="widget", revision="revision", status="passed")
        ]
        assert reader.call_args.args[0].parent == ctx
        for invalid in [
            (receipt, receipt),
            (replace(receipt, run_id="other"),),
            ("forged",),
        ]:
            reader.return_value = invalid
            assert (await delegated_evidence(agent, child))["checks"] == []
        reader.side_effect = PermissionError("revoked")
        assert "revoked" not in str(await delegated_evidence(agent, child))
    with pytest.raises(ValueError):
        replace(receipt, subject="private content")


def test_revision_returns_to_assignee_and_reblocks_dependents():
    tasks = TaskList()
    task = tasks.create_task("Collect", assignee="author")
    tasks.update_task(task.id, status="completed", result="old")
    dependent = tasks.create_task("Release", dependencies=[task.id])
    tasks.goal_complete = True
    with pytest.raises(ValueError):
        tasks.return_for_revision(task.id, " ")
    tasks.return_for_revision(task.id, "Add a test")
    loaded = TaskList.from_dict(tasks.to_dict())
    revised = loaded.get_task(task.id)
    assert not loaded.goal_complete and revised.assignee == "author"
    assert revised.result is None and "Add a test" in revised.instructions()
    assert loaded.get_task(dependent.id).status == TaskStatus.blocked
    loaded.update_task(task.id, status="completed")
    loaded.update_task(dependent.id, status="in_progress")
    with pytest.raises(ValueError):
        loaded.return_for_revision(task.id, "Too late")


@pytest.mark.asyncio
async def test_offer_requires_distinct_verified_sessions_and_respects_dismissal(job):
    db, ctx, _, _ = job
    store = ProcedureStore(db)
    plan = Procedure("reports", ("collect", "verify", "table"))
    await store.observe(ctx, "instruction", plan, explicit=True)
    rev = (await store.read(ctx))["reports"].revision

    async def offer(**kw):
        return await store.schedule_offer(ctx, "reports", expected=rev, **kw)

    for i in range(2):
        await store.result(
            ctx, "reports", expected=rev, event=str(i), outcome="verified"
        )
    assert not await offer()
    await store.result(
        replace(ctx, session_id="second"),
        "reports",
        expected=rev,
        event="second",
        outcome="verified",
    )
    assert await offer()
    assert sum(await asyncio.gather(offer(dismiss=True), offer(dismiss=True))) == 1
    assert not await offer()
    await store.forget(ctx)
    async with db._scheduler_reader() as conn:
        assert not await conn.execute_fetchall(
            "SELECT * FROM procedure_schedule_decisions"
        )


@pytest.mark.asyncio
async def test_independent_delivery_without_rerunning_or_duplicating(job):
    db, ctx, key, run = job
    allowed = AsyncMock(return_value=True)
    first = DeliveryRoute(
        "one", allowed, AsyncMock(return_value="confirmed"), AsyncMock()
    )
    second = DeliveryRoute(
        "two",
        allowed,
        AsyncMock(side_effect=["failed", "accepted"]),
        AsyncMock(return_value="confirmed"),
    )
    agent = SimpleNamespace(
        extensions=EngineExtensions(task_deliveries={key: (first, second)})
    )
    scheduler = Scheduler(db, agent)
    with patch("openagent_core.runtime.current_execution_context", return_value=ctx):
        await scheduler._deliver_result(key, run, "Approved report")
        await scheduler._deliver_result(key, run, "Approved report")
    assert await statuses(db, run) == {"one": "confirmed", "two": "failed"}
    await asyncio.gather(*(deliver(*job, second, retry=True) for _ in range(3)))
    await deliver(*job, second, retry=True)
    assert await statuses(db, run) == {"one": "confirmed", "two": "confirmed"}
    assert first.send.await_count == 1 and second.send.await_count == 2
    assert len({c.args[0].key for c in second.send.await_args_list}) == 1
    assert (await db.get_task_run(run))["status"] == "success"


@pytest.mark.asyncio
async def test_ambiguous_dispatch_must_reconcile_and_reauthorize(job):
    db, ctx, key, run = job
    route = DeliveryRoute(
        "only",
        AsyncMock(return_value=True),
        AsyncMock(side_effect=TimeoutError()),
        AsyncMock(return_value="unknown"),
    )
    with pytest.raises(PermissionError):
        await deliver(*job, route, retry=True)
    assert await deliver(*job, route) == "unknown"
    await db.close()
    await db.connect()
    assert await deliver(*job, route, retry=True) == "unknown"
    route.authorize.return_value = False
    with pytest.raises(PermissionError):
        await deliver(*job, route, retry=True)
    route.authorize.return_value = True
    await db.update_task_run(run, output="Changed")
    with pytest.raises(PermissionError):
        await deliver(*job, route, retry=True)
    assert route.send.await_count == route.reconcile.await_count == 1


@pytest.mark.asyncio
async def test_profile_import_cannot_grant_permissions_or_replace_live_method(job):
    from openagent_core.learning.personal_procedures import PersonalProcedures

    db, ctx, _, _ = job
    library = PersonalProcedures(
        SimpleNamespace(memory_db=db), SimpleNamespace(authorize=AsyncMock())
    )
    profile = {"version": 1, "task": "reports", "steps": ["collect", "table"]}
    for bad in [{"token": "forbidden"}, {"version": True}, {"steps": ["read", "send"]}]:
        with pytest.raises(ValueError):
            await library.propose_profile(ctx, {**profile, **bad})
    token = await library.propose_profile(ctx, profile)
    assert token and not await library.list(ctx)
    await library.change(ctx, "reports", "approve", expected=token)
    (active,) = await library.list(ctx)
    assert (
        await library.export_profile(ctx, "reports", expected=active.revision)
        == profile
    )
    await library.propose_profile(
        ctx, {**profile, "steps": ["collect", "verify", "table"]}
    )
    (pending,) = await library.list(ctx, proposals=True)
    assert pending.before == active.procedure
    assert (await library.list(ctx))[0].revision == active.revision
