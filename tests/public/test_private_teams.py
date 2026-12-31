"""Private board tests with native durable Runtime admission and real child sessions."""

import asyncio
import json
from types import SimpleNamespace

import pytest
import pytest_asyncio
from openagent_core import (
    ExecutionContext,
    PrincipalRef,
    RunRequest,
    Runtime,
    RuntimeServices,
    RuntimeSettings,
)
from openagent_core.engine import Agent, AgentExecutor, MemoryDB
from openagent_core.extensions import EngineExtensions
from openagent_core.learning.preferences import permits_preference_access
from openagent_core.models.base import BaseModel, ModelResponse
from openagent_core.runtime import current_execution_context
from openagent_core.workroom import Conflict, Workroom, briefing, teams
from openagent_storage_sqlite import SqliteRuntimeStore


class Policy:
    denied = None

    async def authorize(self, ctx, action, resource, *, audience=()):
        if action == self.denied:
            return False
        return resource.kind != "personal_defaults" or permits_preference_access(
            ctx, action, resource, audience=audience
        )


class Model(BaseModel):
    model = "fixture"

    def __init__(self):
        self.calls = []
        self.started = asyncio.Event()
        self.release = asyncio.Event()
        self.release.set()
        self.next = asyncio.Event()
        self.reject = 0
        self.proposal = [
            {"task": "Read the blue label", "needs": []},
            {"task": "Read the yellow label", "needs": []},
            {"task": "Check the blue label", "needs": [0]},
        ]

    async def generate(self, messages, system, tools, session_id):
        assert not tools
        text = messages[0]["content"]
        self.calls.append((current_execution_context(), session_id, system, text))
        if system.startswith("Decompose"):
            return ModelResponse(json.dumps(self.proposal))
        if system.startswith("Independently"):
            if self.reject:
                self.reject -= 1
                return ModelResponse("Missing evidence")
            return ModelResponse("PASS")
        if "Read the yellow" in text:
            self.started.set()
            await self.release.wait()
        if "Check the blue" in text:
            assert "Earlier results: blue answer" in text
            assert "yellow answer" not in text
            self.next.set()
        if "Read the blue" in text:
            return ModelResponse("blue answer")
        return ModelResponse(
            "yellow answer" if "Read the yellow" in text else "combined"
        )


@pytest_asyncio.fixture
async def board(tmp_path):
    author = PrincipalRef("authority", "tenant", "author")
    ctx = ExecutionContext(author, author, author, "chat", "assistant", (author,))
    db = MemoryDB(str(tmp_path / "private.db"))
    await db.connect()
    model = Model()
    policy = Policy()
    agent = Agent(
        model=model,
        memory=db,
        owns_memory=False,
        extensions=EngineExtensions(personal_workroom=True),
    )
    executor = AgentExecutor(agent)
    runtime = Runtime(
        RuntimeSettings("assistant", tmp_path),
        RuntimeServices(
            SqliteRuntimeStore(tmp_path / "runtime.sqlite"), executor, policy
        ),
        modules=(executor,),
    )
    await runtime.start()
    room = Workroom(agent, runtime, ctx)

    async def start(budget=17):
        return await teams.start(
            room, "Compare both labels", "Blue and yellow data", budget
        )

    async def finish(row):
        result = await asyncio.wait_for(runtime.wait(row["owner"], ctx), 15)
        assert result.status == "success", result
        return await room.one("team", row["id"])

    try:
        yield SimpleNamespace(
            room=room, model=model, policy=policy, start=start, finish=finish
        )
    finally:
        model.release.set()
        await runtime.close()
        await db.close()


@pytest.mark.asyncio
async def test_dependency_first_dispatch_and_native_children(board):
    b = board
    b.model.release.clear()
    row = await b.start()
    await asyncio.wait_for(b.model.started.wait(), 8)
    await asyncio.wait_for(b.model.next.wait(), 8)
    assert not b.model.release.is_set()
    b.model.release.set()
    done = await b.finish(row)
    assert done["state"] == "review" and done["spent"] == 9
    children = await b.room.runtime.services.store.children(row["owner"])
    assert len({c.session_id for c in children}) == 8
    assert {c.run_id for c in children} == {
        a[k]
        for t in done["tasks"]
        for a in t["attempts"]
        for k in ("worker", "reviewer")
    }
    assert all(
        c.parent_run_id == row["owner"] and c.status == "success" for c in children
    )
    assert all(c[0].author.kind == "agent" for c in b.model.calls[1:])
    assert not b.room.runtime.services.executor._team_workers
    assert (await briefing.snapshot(b.room))["inbox"][0]["kind"] == "review"
    await teams.decide(b.room, row["id"], done["revision"], "accept")
    with pytest.raises(Conflict):
        await teams.decide(b.room, row["id"], done["revision"], "accept")
    await b.room.db.purge_session("chat")
    assert not await b.room.rows("team")


@pytest.mark.asyncio
async def test_retry_reassigns_only_failed_worker(board):
    board.model.reject = 1
    done = await board.finish(await board.start())
    assert done["state"] == "review" and done["spent"] == 11
    (retried,) = [t for t in done["tasks"] if len(t["attempts"]) == 2]
    first, second = retried["attempts"]
    assert first["worker"] != second["worker"] and second["role"] == "specialist"
    assert len(board.model.calls) == 11


@pytest.mark.asyncio
async def test_pause_resume_and_stale_owner(board):
    b = board
    b.model.release.clear()
    row = await b.start(25)
    await asyncio.wait_for(b.model.started.wait(), 10)
    await asyncio.wait_for(b.model.next.wait(), 10)
    async with asyncio.timeout(10):
        while True:
            active = await b.room.one("team", row["id"])
            if active["tasks"][2]["state"] == "checked":
                break
            await asyncio.sleep(0.02)
    paused = await teams.decide(b.room, row["id"], active["revision"], "pause")
    assert paused["state"] == "paused"
    with pytest.raises(Conflict):
        await teams._check(b.room, row)
    b.model.release.set()
    result = await asyncio.gather(
        *(
            teams.decide(b.room, row["id"], paused["revision"], "resume")
            for _ in range(2)
        ),
        return_exceptions=True,
    )
    assert sum(isinstance(r, Conflict) for r in result) == 1
    done = await b.finish(next(r for r in result if isinstance(r, dict)))
    assert done["state"] == "review"
    assert len(done["tasks"][0]["attempts"]) == 1
    assert len(done["tasks"][1]["attempts"]) == 2


@pytest.mark.asyncio
async def test_bad_graph_fallback_budget_and_authority(board):
    b = board
    b.policy.denied = "run.delegate"
    with pytest.raises(PermissionError):
        await b.start()
    assert not b.model.calls and not await b.room.rows("team")
    b.policy.denied = None
    b.model.proposal = [
        {"task": "Cycle", "needs": [1]},
        {"task": "Cycle", "needs": [0]},
    ]
    b.model.reject = 10
    done = await b.finish(await b.start(7))
    assert done["strategy"] == "independent" and done["state"] == "exhausted"
    assert done["spent"] <= 7 and len(b.model.calls) <= 7
    assert not any(t["answer"] for t in done["tasks"])


@pytest.mark.asyncio
async def test_forged_worker_does_not_infer(board):
    ctx = board.room.ctx
    rid = teams.CHILD + "forged"
    runtime = board.room.runtime
    await runtime.submit(RunRequest(rid, ctx.session_id, rid, "arbitrary"), ctx)
    assert (await runtime.wait(rid, ctx)).status != "success"
    assert not board.model.calls


@pytest.mark.asyncio
async def test_chat_starts_once_and_limits_are_explicit(board):
    b = board
    text = "Avvia un team (13): Confronta le opzioni\nBlu e giallo"
    request = RunRequest("team-chat", "chat", "team-chat", text)
    await b.room.runtime.submit(request, b.room.ctx)
    result = await asyncio.wait_for(b.room.runtime.wait(request.run_id, b.room.ctx), 10)
    assert result.status == "success" and "Team avviato" in result.output
    await b.room.runtime.submit(request, b.room.ctx)
    (row,) = await b.room.rows("team")
    assert row["budget"] == 13
    assert (await b.finish(row))["state"] == "review"
    for other in ("Translate: " + text, "Can I start a team?", '"' + text + '"'):
        assert (
            await teams.launch_from_chat(b.room, RunRequest("t", "chat", "t", other))
            is None
        )
    assert "unconfirmed" in await teams.launch_from_chat(
        b.room, RunRequest("t", "chat", "t", "Start a team (99): Compare")
    )
    assert len(await b.room.rows("team")) == 1


@pytest.mark.asyncio
async def test_live_revocation_prevents_publication(board):
    b = board
    b.model.release.clear()
    row = await b.start()
    await asyncio.wait_for(b.model.started.wait(), 10)
    b.policy.denied = "memory.publish"
    b.model.release.set()
    record = await asyncio.wait_for(b.room.runtime.wait(row["owner"], b.room.ctx), 12)
    assert record.status != "success"
    b.policy.denied = None
    interrupted = await b.room.one("team", row["id"])
    assert interrupted["state"] == "running"
    assert not interrupted["tasks"][1]["answer"]
    assert teams.public(interrupted, interrupted["expires"])["state"] == "interrupted"
    assert not b.room.runtime.services.executor._team_workers


@pytest.mark.asyncio
async def test_private_partition_and_partial_attempt_recovery(board):
    from dataclasses import replace

    b = board
    b.model.release.clear()
    row = await b.start(29)
    await asyncio.wait_for(b.model.started.wait(), 10)
    other = PrincipalRef("authority", "tenant", "other")
    other_ctx = replace(
        b.room.ctx, author=other, initiator=other, authority=other, audience=(other,)
    )
    other_room = Workroom(b.room.agent, b.room.runtime, other_ctx)
    assert not await other_room.rows("team")
    with pytest.raises(LookupError):
        await teams.decide(other_room, row["id"], row["revision"], "pause")
    b.policy.denied = "memory.write"
    b.model.release.set()
    await asyncio.wait_for(b.room.runtime.wait(row["owner"], b.room.ctx), 15)
    b.policy.denied = None
    state = await b.room.one("team", row["id"])
    assert state["state"] == "running"
    expired = await b.room.change(
        "team", row["id"], state["revision"], lambda r: dict(r, expires=1)
    )
    resumed = await teams.decide(b.room, row["id"], expired["revision"], "resume")
    assert resumed["owner"] != row["owner"]
    done = await b.finish(resumed)
    assert done["state"] == "review" and done["spent"] > state["spent"]
    with pytest.raises(Conflict):
        await teams._save(b.room, expired, state="review")


@pytest.mark.parametrize(
    "bad",
    [
        [{"task": "Only one", "needs": []}],
        [{"task": "Collect", "needs": [0]}, {"task": "Check", "needs": []}],
        [{"task": "Collect", "needs": []}, {"task": "Check", "needs": [False]}],
        [
            {"task": "Collect", "needs": []},
            {"task": "Check", "needs": [], "tools": ["write"]},
        ],
        [
            {"task": "Collect", "needs": []},
            {"task": "Check", "needs": []},
            {"task": "Review", "needs": [0, 0]},
        ],
        [{"task": "Collect", "needs": []}, {"task": "Collect", "needs": []}],
    ],
)
def test_invalid_planner_graph_cannot_dispatch(bad):
    with pytest.raises(ValueError):
        teams._compile(json.dumps(bad), "Review", 16)


def test_numeric_questions_and_host_owned_join():
    goal = "Compute a balance. Return just the number."
    graph = teams._compile(
        json.dumps(["How many units arrived?", "How many units departed?"]), goal, 6
    )
    assert graph[-1]["instruction"] == goal and graph[-1]["needs"] == [0, 1]
    assert all(
        t["instruction"].endswith("? Return just the number.") for t in graph[:2]
    )
    with pytest.raises(ValueError):
        teams._compile(json.dumps(["Question A", "Question B"]), goal, 6)


@pytest.mark.asyncio
async def test_child_cannot_switch_authorized_model(board):
    with pytest.raises(PermissionError):
        await teams.plans.infer(
            board.room,
            "analyst",
            {"task": "Check", "data": "A"},
            authorized_model=(board.model, "different"),
        )
    assert not board.model.calls


@pytest.mark.asyncio
async def test_numeric_disagreement_never_reaches_join(board):
    calls = []

    async def miscount(messages, system, tools, session_id):
        calls.append(system)
        if system.startswith("Split"):
            return ModelResponse('["How many pens?", "How many pencils?"]')
        if system.startswith("Independently"):
            assert "Candidate answer" not in messages[0]["content"]
            return ModelResponse("3")
        return ModelResponse("5")

    board.model.generate = miscount
    row = await teams.start(
        board.room, "Add. Return just the number.", "Three pens and three pencils.", 13
    )
    done = await board.finish(row)
    assert done["state"] == "blocked" and done["spent"] == len(calls) == 9
    assert not done["tasks"][-1]["attempts"]
    assert all(t["state"] == "blocked" for t in done["tasks"][:2])


def test_same_unit_comparison_has_no_domain_defaults():
    from openagent_core.workroom import bounds

    goal = "Choose a supplier"
    source = (
        "We need at most 90 credits. Beta costs 91 credits. Alpha costs 90 credits."
    )
    decision = bounds.check(goal, source)
    assert decision.conflict("**BETA**.") and not decision.conflict("Alpha")
    assert bounds.check("Choose an option below the minimum", source) is None
    assert bounds.check(goal, source.replace("91 credits", "91 points")) is None
    assert bounds.check(goal, source.replace("Beta", "Alpha")) is None
    assert bounds.check(goal, source.replace("91 credits", "8.5 credits")) is None
    assert bounds.check(goal, source.replace("at most 90", "exactly 90")) is None
    assert (
        bounds.check(
            goal, "No criteria. Beta costs 91 credits. Alpha costs 90 credits."
        )
        is None
    )
    italian = bounds.check(
        "Scegli una proposta",
        "Servono almeno 7 unità. Alfa offre 6 unità. Beta offre 9 unità.",
    )
    assert italian.conflict("Alfa") and not italian.conflict("Beta")


@pytest.mark.asyncio
async def test_agreeing_models_cannot_approve_a_known_numeric_contradiction(board):
    async def wrong(messages, system, tools, session_id):
        content = messages[0]["content"]
        if system.startswith("Recompute") and "remaining options" in content:
            assert "Small" not in content and "Big has 12 liters" in content
        else:
            assert "Numeric check" in content and "Small has 8 liters" in content
        return ModelResponse("PASS" if system.startswith("Independently") else "Small")

    board.model.generate = wrong
    row = await teams.start(
        board.room,
        "Select the suitable box. Return its name.",
        "We need 10 liters. Small has 8 liters. Big has 12 liters.",
        13,
    )
    done = await board.finish(row)
    assert done["state"] == "blocked" and done["spent"] == 8
    assert not done["tasks"][-1]["attempts"]
    assert "8 < 10" in done["tasks"][0]["feedback"]


def test_explicit_feature_conflicts_and_name_only_output():
    from openagent_core.workroom import bounds

    source = "We require 8 ports and a fan. Alpha has 9 ports without a fan. Beta has 6 ports and a fan. Gamma has 8 ports and a fan."
    result = bounds.check("Choose a device. Return only the name.", source)
    assert not result.conflict("Gamma")
    assert result.conflict("Alpha") == "Alpha (missing fan)"
    assert result.conflict("Beta") == "Beta (6 < 8 ports)"
    assert result.conflict("Beta is my choice.")
    assert result.conflict("Delta")
    # Do not mark unrelated features or open prose as conflicts.
    other = bounds.check(
        "Choose a device.", source.replace("without a fan", "without a filter")
    )
    assert not other.conflict("Alpha")
    assert not other.conflict("Compare Alpha with Gamma.")
