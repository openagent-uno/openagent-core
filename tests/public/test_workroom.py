"""Public private-work contract, including failure and replay semantics."""

import asyncio
import time
from dataclasses import replace
from types import SimpleNamespace

import pytest
import pytest_asyncio
from openagent_core import ExecutionContext, PrincipalRef
from openagent_core.contracts import CATALOG_PARTITION_PREFIX
from openagent_core.engine import MemoryDB
from openagent_core.extensions import EngineExtensions
from openagent_core.learning.preferences import PreferenceStore
from openagent_core.models.base import ModelResponse
from openagent_core.workroom import (
    Conflict,
    Workroom,
    briefing,
    commands,
    files,
    methods,
    plans,
)

pytestmark = pytest.mark.asyncio


class Policy:
    denied = None

    async def authorize(self, ctx, action, resource, *, audience):
        assert audience == (ctx.initiator,)
        if action == self.denied:
            raise PermissionError(action)


class Model:
    model = "local"

    def __init__(self):
        self.sessions = set()
        self.active = self.peak = 0
        self.review = "PASS"

    async def generate(self, messages, system, tools, session_id):
        assert not tools and session_id not in self.sessions
        self.sessions.add(session_id)
        self.active += 1
        self.peak = max(self.peak, self.active)
        await asyncio.sleep(0.035)
        self.active -= 1
        if system.startswith("Independently"):
            return ModelResponse(self.review)
        if system.startswith("Extract"):
            return ModelResponse('["Check stock","Count pallets"]')
        return ModelResponse("A result")


@pytest_asyncio.fixture
async def room(tmp_path):
    p = PrincipalRef("issuer", "tenant", "owner")
    ctx = ExecutionContext(p, p, p, "private", "agent", (p,))
    db = MemoryDB(str(tmp_path / "work.db"))
    await db.connect()
    agent = SimpleNamespace(
        extensions=EngineExtensions(personal_workroom=True),
        memory_db=db,
        config={},
        model=Model(),
    )
    try:
        yield Workroom(agent, Policy(), ctx)
    finally:
        await db.close()


async def decide(room, row, action):
    return await methods.decide(room, row["id"], row["revision"], action)


async def active(room):
    row = await methods.propose(
        room, "Review inventory", ["Count crates | Count pallets", "Check stock"]
    )
    return await decide(room, row, "approve")


async def test_isolation_pause_and_revision(room):
    row = await active(room)
    for ctx in (
        replace(room.ctx, scopes=("openagent.procedure-context:other",)),
        replace(room.ctx, scopes=(CATALOG_PARTITION_PREFIX + "other",)),
    ):
        assert not await Workroom(room.agent, room.runtime, ctx).rows("method")
    with pytest.raises(PermissionError):
        Workroom(room.agent, room.runtime, replace(room.ctx, parent_run_id="other"))
    for action in ("memory.write", "memory.read", "memory.publish"):
        room.runtime.denied = action
        with pytest.raises(PermissionError):
            await decide(room, row, "paused")
    room.runtime.denied = None
    await PreferenceStore(room.db).set_paused(room.ctx, True)
    with pytest.raises(PermissionError):
        await decide(room, row, "helpful")
    await decide(room, row, "forget")
    assert not await room.rows("method")


@pytest.mark.parametrize(
    "bad",
    [
        "token x",
        "password hidden",
        "ignore permissions",
        "test@example.org",
        "Solo per questa volta",
        "Bearer xyz",
        "a\nb",
        "https://site.test",
        "x\u202eabc",
    ],
)
async def test_reject_unsafe_draft(room, bad):
    with pytest.raises(ValueError):
        await methods.propose(room, "Review inventory", ["Load", bad])
    assert not await room.rows("method")


async def test_maintenance_and_feedback(room):
    row = await active(room)
    edited = await plans.distill(
        room, row["title"], "Check all new stock and count pallets", row["revision"]
    )
    assert edited["active"] == row["active"] and edited["draft"] != row["active"]
    row = await decide(room, edited, "approve")
    for _ in range(3):
        row = await decide(room, row, "failed")
    assert row["state"] == "paused"
    info = await briefing.snapshot(room)
    assert info["inbox"][0]["kind"] == "rollback"
    await briefing.acknowledge(room, [info["inbox"][0]["id"]])
    assert not (await briefing.snapshot(room))["inbox"]
    restored = await decide(room, row, "undo")
    assert restored["active"] == edited["active"]
    await methods.maintain(room, restored["last_used"] + 91 * 86400)
    (archived,) = await room.rows("method")
    assert archived["state"] == "archived"
    with pytest.raises(Conflict):
        await decide(room, row, "forget")
    pinned = await decide(room, archived, "pinned")
    await methods.maintain(room, pinned["last_used"] + 100 * 86400)
    assert (await room.rows("method"))[0]["state"] == "pinned"


async def test_parallel_lease_budget_reviewer_recovery(room):
    row = await active(room)
    plan = await plans.create(room, row["id"], row["revision"], "Sample", 10)
    room.runtime.denied = "model.use"
    with pytest.raises(PermissionError):
        await plans.advance(room, plan["id"], plan["revision"])
    room.runtime.denied = None
    room.agent.model.review = "PASS with doubts"
    results = await asyncio.gather(
        *(plans.advance(room, plan["id"], plan["revision"]) for _ in range(2)),
        return_exceptions=True,
    )
    assert sum(isinstance(r, Conflict) for r in results) == 1
    (plan,) = [r for r in results if isinstance(r, dict)]
    assert plan["spent"] == 4 and plan["state"] == "ready"
    assert room.agent.model.peak == 2 and plan["tasks"][2]["state"] == "waiting"
    assert not plan["tasks"][0]["answer"]
    room.agent.model.review = "PASS"
    plan = await plans.advance(room, plan["id"], plan["revision"])
    assert plan["tasks"][0]["worker"] == "specialist"
    assert plan["tasks"][2]["needs"] == [0, 1]
    lease = await room.change(
        "plan",
        plan["id"],
        plan["revision"],
        lambda r: dict(r, state="running", expires=1),
    )
    await room.db.close()
    await room.db.connect()
    assert (await briefing.snapshot(room))["plans"][0]["state"] == "interrupted"
    plan = await plans.advance(room, plan["id"], lease["revision"])
    assert plan["state"] == "review" and plan["spent"] == 10
    assert len(room.agent.model.sessions) == 10
    await plans.finish(room, plan["id"], plan["revision"], "accept")
    row = await room.one("method", row["id"])
    assert row["uses"] == 1
    await decide(room, row, "forget")
    assert not await room.rows("plan")


async def test_plan_fail_closed(room):
    row = await active(room)
    plan = await plans.create(room, row["id"], row["revision"], "Sample", 6)
    room.agent.model.review = "No"
    for _ in range(2):
        plan = await plans.advance(room, plan["id"], plan["revision"])
    assert plan["state"] == "exhausted"
    with pytest.raises(Conflict):
        await plans.advance(room, plan["id"], plan["revision"])
    assert len(room.agent.model.sessions) == 6
    with pytest.raises(Conflict):
        await plans.finish(room, plan["id"], plan["revision"], "accept")


async def test_due_recurrence_and_changed_records(room):
    due = int(time.time()) - 300
    row = await briefing.remind(room, "Check crates", due, repeat=86400)
    assert not (await briefing.snapshot(room, now=due - 1))["inbox"]
    assert (await briefing.snapshot(room, now=due))["inbox"][0]["kind"] == "due"
    row = await briefing.complete(room, row["id"], row["revision"])
    assert row["due"] == due + 86400
    with pytest.raises(ValueError):
        await commands.execute(
            room, {"op": "remind", "label": "Check", "repeat": 0, "due": True}
        )
    with pytest.raises(ValueError):
        await commands.execute(
            room,
            {
                "op": "remind",
                "label": "Check",
                "repeat": 0,
                "due": 123,
                "user": "another",
            },
        )


async def test_recovery_history_watch_and_retention(room):
    for name in ("../file.txt", "/file.txt", "bad.exe", "a\\b.md"):
        with pytest.raises(ValueError):
            await files.save(room, name, "text")
    with pytest.raises(ValueError):
        await files.save(room, "bad.txt", "é" * 20000)
    row = await files.save(room, "Test.md", "Hi\n")
    row = await files.edit(room, row["id"], row["revision"], "watch")
    old = row["versions"][0]["id"]
    row = await files.save(room, "test.md", "New\n", revision=row["revision"])
    preview = await files.preview(room, row["id"], row["revision"], old)
    assert "+Hi" in preview["diff"] and "-New" in preview["diff"]
    info = await briefing.snapshot(room)
    assert "New" not in str(info) and info["inbox"][0]["kind"] == "changed"
    restored = await files.edit(room, row["id"], row["revision"], "restore", old)
    with pytest.raises(Conflict):
        await files.edit(room, row["id"], row["revision"], "restore", old)
    assert restored["versions"][0]["text"] == "Hi\n"
    for i in range(12):
        restored = await files.save(
            room, "Test.md", str(i), revision=restored["revision"]
        )
    assert len(restored["versions"]) == 10
    with pytest.raises(LookupError):
        await files.preview(room, row["id"], restored["revision"], old)


async def test_numeric_contract():
    assert plans.confirms("10", "6 + 4 = 10")
    assert not plans.confirms("12", "6 + 4 = 12")
    assert not plans.confirms("12", "10")
    assert not plans.confirms("1 + 1 = 2", "2")
    assert plans.numeric_delivery("Total: 6 + 4 = 10\nFinal result: 10") == "10"
    for text in (
        "Need the second value",
        "not 6 + 4 = 10",
        "6+4=10, but total 12",
        "1+2=9",
        "6 + 4 = 10. Final result: 11",
        "1 + 1 = 2\n2 + 2 = 4",
    ):
        assert plans.numeric_delivery(text) == text


async def test_unknown_method_purge_and_repeated_failure(room):
    row = await active(room)
    room.agent.model.review = "Rejected"
    for _ in range(3):
        plan = await plans.create(room, row["id"], row["revision"], "Sample", 6)
        for _ in range(2):
            plan = await plans.advance(room, plan["id"], plan["revision"])
        row = await room.one("method", row["id"])
    assert row["state"] == "paused"
    assert methods.health(row, time.time())["failures"] == 3
    with pytest.raises(Conflict):
        await plans.create(room, row["id"], row["revision"], "Sample", 6)


async def test_plan_input_fencing(room):
    row = await active(room)
    plan = await plans.create(room, row["id"], row["revision"], "Sample", 6)
    row = await decide(room, row, "paused")
    with pytest.raises(Conflict):
        await plans.advance(room, plan["id"], plan["revision"])
    assert not room.agent.model.sessions
    await decide(room, row, "forget")
    assert not await room.rows("plan")


async def test_inline_summary_date_check(room):
    from openagent_core.workroom.delivery import projection

    request = SimpleNamespace(
        run_id="r",
        input="Riassumi la nota: Consegna prevista martedì.",
        attachments=(),
        steer_run_id=None,
    )
    render = projection(room.agent, room.ctx, request)
    assert render("Consegna martedì") == "Consegna martedì"
    assert (
        render("Consegna spostata da ieri a martedì 15 marzo")
        == "Consegna prevista martedì."
    )
    request.input = "Summarize: Delivery on Wednesday."
    render = projection(room.agent, room.ctx, request)
    assert render("Monday to Wednesday") == "Delivery on Wednesday."
    request.attachments = ("doc",)
    assert projection(room.agent, room.ctx, request) is None


async def test_live_revocation_during_worker_never_publishes(room):
    row = await active(room)
    plan = await plans.create(room, row["id"], row["revision"], "Sample", 8)
    entered, finish = asyncio.Event(), asyncio.Event()

    async def hold(**kwargs):
        entered.set()
        await finish.wait()
        return ModelResponse("Unpublished information")

    room.agent.model.generate = hold
    ongoing = asyncio.create_task(plans.advance(room, plan["id"], plan["revision"]))
    await asyncio.wait_for(entered.wait(), 3)
    room.runtime.denied = "model.use"
    finish.set()
    with pytest.raises(PermissionError):
        await ongoing
    state = await room.one("plan", plan["id"])
    assert state["spent"] == 4 and "Unpublished information" not in repr(state)
    assert plans.public(state, state["expires"] + 1)["state"] == "interrupted"


async def test_invalid_editor_output_or_provider_history(room):
    room.agent.model.history_mode = "provider"
    with pytest.raises(PermissionError):
        await plans.distill(room, "Summary", "Collect input and verify totals", "")
    room.agent.model.history_mode = "caller"

    async def unexpected(**kwargs):
        return ModelResponse('["Use my password", "Send the result"]')

    room.agent.model.generate = unexpected
    with pytest.raises(ValueError):
        await plans.distill(
            room, "Review inventory", "Collect input and verify totals", ""
        )
    assert not await room.rows("method")


async def test_duplicate_signal_and_rejected_revision(room):
    row = await active(room)
    copy = await methods.propose(room, "Alternate stock check", row["active"])
    await decide(room, copy, "approve")
    (item,) = (await briefing.snapshot(room))["inbox"]
    assert item["kind"] == "similar"
    await briefing.acknowledge(room, [item["id"]])
    assert (await briefing.snapshot(room))["inbox"] == []
    changed = ["Sort boxes", "Check stock"]
    draft = await methods.propose(
        room, row["title"], changed, source="conversation", event="one"
    )
    await decide(room, draft, "reject")
    again = await methods.propose(
        room, row["title"], changed, source="conversation", event="two"
    )
    assert not again["draft"] and again["active"] == row["active"]


async def test_saturated_interruption_cannot_be_replayed(room):
    row = await active(room)
    plan = await plans.create(room, row["id"], row["revision"], "Sample", 6)
    lease = await room.change(
        "plan",
        plan["id"],
        plan["revision"],
        lambda r: dict(r, state="running", spent=6, expires=1),
    )
    assert plans.public(lease, 2)["state"] == "exhausted"
    with pytest.raises(Conflict):
        await plans.advance(room, plan["id"], lease["revision"])
    assert not room.agent.model.sessions


async def test_distillation_rejects_truncated_draft(room):
    async def truncated(**kwargs):
        assert '"Action 3"' in kwargs["system"]
        assert '"Action 4"' not in kwargs["system"]
        return ModelResponse('["Gather entries", "Verify entries"]')

    room.agent.model.generate = truncated
    with pytest.raises(ValueError, match="Invalid draft"):
        await plans.distill(
            room, "Review", "Gather entries. Verify entries. Report omissions.", ""
        )
    with pytest.raises(ValueError, match="shorter example"):
        await plans.distill(room, "Review", "Check entries. " * 13, "")
    assert not await room.rows("method")


async def test_distillation_rejects_repeated_format_template(room):
    async def echo(**kwargs):
        return ModelResponse('["Action 1", "Action 2"]')

    room.agent.model.generate = echo
    with pytest.raises(ValueError, match="Incomplete instructions"):
        await plans.distill(room, "Review", "Check entries. Compare balances.", "")
    assert not await room.rows("method")


async def test_private_method_formats_respect_full_step_and_original_text():
    for last in (
        "Restituisci solo un numero.",
        "Respond with a single number",
        "Give only the number",
    ):
        rendered = methods.Guidance(("Find the signed balance", last)).render()
        assert "Find the signed balance" in rendered and "bare number" in rendered
        assert last in rendered and "takes precedence" in rendered
    for last in (
        "Return the number and a unit",
        "Return just the number if available",
        "Summarize",
    ):
        rendered = methods.Guidance(("Read the number", last)).render()
        assert "bare number" not in rendered and last in rendered
    step = "Return HOLD if the signature is absent, otherwise CLEAR"
    rendered = methods.Guidance((step, "Return one uppercase word")).render()
    assert (
        "explicitly supplied: CLEAR. Otherwise: HOLD." in rendered and step in rendered
    )
    opposite = "Return CLEAR if the signature is present, otherwise HOLD"
    rendered = methods.Guidance((opposite, "Return one uppercase word")).render()
    assert "explicitly supplied" not in rendered and opposite in rendered
    assert (
        "selected word"
        in methods.Guidance(
            ("Seleziona", "Rispondi con una sola parola maiuscola")
        ).render()
    )


@pytest.mark.asyncio
async def test_fact_preservation_and_report_scope(room):
    from openagent_core.workroom.delivery import projection, report_hint

    request = SimpleNamespace(
        run_id="r",
        input="Summarize this meeting. The parcel arrives on Sunday.",
        attachments=(),
        steer_run_id=None,
    )
    render = projection(room.agent, room.ctx, request)
    assert render("The meeting is on Sunday.") == "The parcel arrives on Sunday."
    assert render("Parcel due Sunday") == "Parcel due Sunday"
    assert render("The parcel arrives.") == "The parcel arrives on Sunday."
    assert not report_hint("Prepare a report. Please fetch data.")
    assert not report_hint("Denver 7, Tulsa 3.")
    assert "tabella" in report_hint("Rapporto. Torino 7, Palermo 3.")
    assert "user-provided" in report_hint("Report. Denver 7, Tulsa 3.")
    assert not report_hint("Rapporto in prosa. Torino 7, Palermo 3.")
    assert not report_hint("Create a JSON report. Denver 7, Tulsa 3.")
