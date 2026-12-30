import asyncio
import sqlite3

import pytest
import pytest_asyncio
from openagent_core import session_goal as goals
from openagent_core.engine import Agent, MemoryDB
from openagent_core.extensions import EngineExtensions
from openagent_core.models.base import ModelResponse


@pytest_asyncio.fixture
async def memory(tmp_path):
    db = MemoryDB(str(tmp_path / "goal.db"))
    await db.connect()
    try:
        yield db
    finally:
        await db.close()


@pytest.mark.parametrize(
    "text",
    [
        "> [goal: achieved] quoted",
        "    [goal: achieved] example",
        "~~~md\n[goal: achieved] code",
        "```\n[goal: achieved] example\n```",
        "Use this:\n[goal: achieved] example\nNot yet done.",
        "Text [goal: achieved] not done",
        "[goal: achieved]",
    ],
)
def test_examples_cannot_end_a_goal(text):
    assert goals.parse_marker(text) is None


@pytest.mark.asyncio
async def test_migration_and_compare_after_edit(memory):
    store = goals.GoalStore(memory)
    with sqlite3.connect(memory.db_path) as db:
        db.execute(goals._DDL.split(", control TEXT")[0] + ")")
        db.execute(
            "INSERT INTO session_goals VALUES ('s','A','active',2,0,NULL,NULL,NULL,1,1,NULL)"
        )
    first = await store.get("s")
    assert first.revision == ""
    second = await store.update("s", objective="B")
    await goals.after_reply(memory, "s", "[goal: achieved] A", revision=first.revision)
    assert await store.get("s") == second
    await store.clear("s")
    third = await store.set("s", "B")
    await goals.after_reply(memory, "s", "[goal: achieved] B", revision=second.revision)
    assert await store.get("s") == third


@pytest.mark.asyncio
async def test_no_self_certification_missing_check_manual_override(memory):
    store = goals.GoalStore(memory)
    goal = await store.set("s", "Check build", checks=("ci",))
    await goals.after_reply(
        memory, "s", "[goal: achieved] green", revision=goal.revision
    )
    assert (await store.get("s")).status == "paused"
    assert (await store.complete("s", "Accepted manually")).completed_by == "user"


@pytest.mark.asyncio
async def test_revision_changed_during_verification(memory):
    store = goals.GoalStore(memory)
    goal = await store.set("s", "A", checks=("ci",))

    async def verify(snapshot):
        assert snapshot == goal
        await store.update("s", objective="B")
        return goals.CheckResult("passed", "receipt A")

    await goals.after_reply(
        memory,
        "s",
        "[goal: achieved] done",
        revision=goal.revision,
        checks={"ci": verify},
    )
    current = await store.get("s")
    assert (
        current.objective == "B"
        and current.status == "active"
        and current.outcome is None
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", ["process", "external"])
async def test_park_across_restart_and_resume_without_inference(
    memory, monkeypatch, kind
):
    now = 100000
    monkeypatch.setattr(goals, "_now_ms", lambda: now)
    store = goals.GoalStore(memory)
    original = await store.set("s", "A", checks=("ci", "artifact"))
    calls = []

    async def check(snapshot):
        calls.append(snapshot.session_id)
        return (
            goals.CheckResult("passed", "receipt")
            if len(calls) > 1
            else goals.CheckResult(kind, "pending", 10)
        )

    checks = {"ci": check, "artifact": check}
    assert (
        await goals.after_reply(
            memory,
            "s",
            "[goal: achieved] done",
            revision=original.revision,
            checks=checks,
        )
        is None
    )
    parked = await store.get("s")
    assert parked.wait_kind == kind and not parked.continuations
    await memory.close()
    await memory.connect()
    assert await goals.poll_checks(memory, checks) == 0
    now += 10000
    assert await goals.poll_checks(memory, checks) == 1
    completed = await store.get("s")
    assert (
        completed.completed_by == "verified"
        and completed.outcome == "ci: receipt | artifact: receipt"
    )
    assert await goals.poll_checks(memory, checks) == 0 and len(calls) == 3


@pytest.mark.asyncio
async def test_failed_checks_charge_budget_and_user_pause_is_sticky(memory):
    store = goals.GoalStore(memory)
    goal = await store.set("s", "A", checks=("test",), max_continuations=1)

    async def fail(goal):
        return goals.CheckResult("failed", "2 failures")

    async def attempt():
        return await goals.after_reply(
            memory,
            "s",
            "[goal: achieved] OK",
            revision=goal.revision,
            checks={"test": fail},
        )

    assert "2 failures" in await attempt()
    assert await attempt() is None
    assert (await store.get("s")).status == "paused"
    assert await goals.poll_checks(memory, {"test": fail}) == 0


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", ["stream", "generate"])
async def test_real_agent_never_finishes_a_newer_objective(memory, mode):
    store = goals.GoalStore(memory)
    await store.set("s", "A")
    entered = asyncio.Event()
    release = asyncio.Event()

    class Model:
        history_mode = "caller"
        model = "fixture"

        def effective_model_id(self, *args):
            return self.model

        async def close_session(self, *args):
            pass

        async def generate(self, *args, **kwargs):
            entered.set()
            await release.wait()
            return ModelResponse(content="[goal: achieved] A")

        async def stream(self, *args, **kwargs):
            yield (await self.generate()).content

    agent = Agent(
        model=Model(), memory=memory, owns_memory=False, extensions=EngineExtensions()
    )

    async def run():
        if mode == "stream":
            return [e async for e in agent.run_stream("start", session_id="s")]
        return await agent.run("start", session_id="s")

    task = asyncio.create_task(run())
    try:
        await asyncio.wait_for(entered.wait(), 5)
        fresh = await store.update("s", objective="B")
        release.set()
        await task
        assert await store.get("s") == fresh
    finally:
        release.set()
        await asyncio.gather(task, return_exceptions=True)
        await agent.shutdown()


@pytest.mark.parametrize(
    "reply, visible",
    [
        ("Tests passed.\n[goal: achieved] receipt\n\n", "Tests passed.\n"),
        ("[goal: blocked] Please approve.", "Please approve."),
        ("Details\n**[goal: achieved] done**", "Details\n"),
        ("[goal: achieved] example\nstill working", None),
        ("~~~\n[goal: achieved] example", None),
        ("[goal: other] value", None),
        ("no control here", None),
    ],
)
def test_control_line_is_private_across_chunk_boundaries(reply, visible):
    for split in range(len(reply) + 1):
        stream = goals.GoalStream()
        published = (
            stream.feed(reply[:split])
            + stream.feed(reply[split:])
            + stream.finish(reply)
        )
        assert published == (visible or reply) == goals.visible_reply(reply)
    stream = goals.GoalStream()
    assert "".join(stream.feed(c) for c in reply) + stream.finish(reply) == (
        visible or reply
    )


@pytest.mark.asyncio
async def test_external_wait_without_marker_manual_override_and_timeout(
    memory, monkeypatch
):
    store = goals.GoalStore(memory)
    now = 100000
    monkeypatch.setattr(goals, "_now_ms", lambda: now)

    async def pending(goal):
        return goals.CheckResult("external", "in progress", 120)

    for name in ("pause", "expire"):
        goal = await store.set(name, "Check build", checks=("ci",))
        await goals.after_reply(
            memory, name, "In progress", revision=goal.revision, checks={"ci": pending}
        )
        waiting = await store.update(name, max_continuations=8)
        assert (
            waiting.revision == goal.revision and waiting.next_check_ms == now + 120000
        )
    await store.pause("pause", "operator pause", manual=True)
    now += 86_400_000
    assert await goals.poll_checks(memory, {"ci": pending}) == 1
    assert (await store.get("pause")).paused_reason == "operator pause"
    assert (await store.get("expire")).wait_kind == "user"
    assert await goals.poll_checks(memory, {"ci": pending}) == 0


@pytest.mark.asyncio
async def test_goal_commands_only_use_host_checks(memory):
    from types import SimpleNamespace

    from openagent_core.chat_commands import (
        ChatCommandHost,
        ChatCommandRequest,
        ChatCommandService,
        SessionRef,
    )

    async def verify(goal):
        return goals.CheckResult("passed", "receipt")

    agent = SimpleNamespace(
        memory_db=memory, extensions=EngineExtensions(goal_checks={"status": verify})
    )
    service = ChatCommandService(agent, ChatCommandHost())

    async def run(arg):
        return await service.execute(ChatCommandRequest("goal", SessionRef("s"), arg))

    await run("Verify this job")
    await run("Collect results")
    goal = await goals.GoalStore(memory).get("s")
    await run("verify arbitrary-command")
    assert await goals.GoalStore(memory).get("s") == goal
    await run("verify status")
    changed = await goals.GoalStore(memory).get("s")
    assert changed.checks == ("status",) and changed.revision != goal.revision
    await run("pause")
    assert (await goals.GoalStore(memory).get("s")).wait_kind == "user"
