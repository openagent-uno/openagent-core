"""Private learning through real admission, engine prompt composition and SQLite."""

import asyncio
from dataclasses import replace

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
from openagent_core.learning.preferences import Observation, PreferenceStore, classify
from openagent_core.models.base import BaseModel
from openagent_storage_sqlite import SqliteRuntimeStore


def direct(user="alice", session="one", tenant="tenant"):
    p = PrincipalRef("host", tenant, user)
    return ExecutionContext(p, p, p, session, "assistant", (p,))


@pytest_asyncio.fixture
async def memory(tmp_path):
    db = MemoryDB(str(tmp_path / "personal.db"))
    await db.connect()
    try:
        yield db
    finally:
        await db.close()


@pytest.mark.parametrize(
    "text",
    [
        "Traduci: preferisco risposte in italiano",
        "Solo per questa volta rispondi in inglese",
        "Today I prefer tables",
        "Example: always use English",
        "Marco dice: rispondi sempre in italiano",
        "Preferisco risposte in italiano\npassword 123",
        "I prefer Italian or English",
        "Non rispondere sempre in inglese",
        "I prefer to not use tables",
        "Rispondi in inglese?",
        "Rispondi sempre in italiano in questa chat",
        "Use English, don't remember this",
        "I prefer Italian food",
        "Lui preferisce sempre risposte in italiano",
    ],
)
def test_examples_negation_one_off_and_ambiguous_requests_are_not_learned(text):
    assert not classify(text)


@pytest.mark.asyncio
async def test_repeated_distinct_feedback_and_forgetting(memory):
    store = PreferenceStore(memory)
    ctx = direct()
    observations = classify("Rispondimi in inglese")
    await store.observe(ctx, "run1", observations)
    await store.observe(ctx, "run1", observations)
    assert not await store.read(ctx)
    await store.observe(ctx, "run2", observations)
    await memory.close()
    await memory.connect()
    store = PreferenceStore(memory)
    assert await store.read(ctx) == {"language": "en"}
    await store.observe(ctx, "run3", classify("No, in italiano, per punti"))
    assert await store.read(ctx) == {"language": "it", "layout": "bullets"}
    await store.forget(ctx, "language")
    assert await store.read(ctx) == {"layout": "bullets"}
    await memory.purge_session(ctx.session_id)
    assert not await store.read(ctx)


@pytest.mark.asyncio
async def test_isolation_and_bounded_vocabulary(memory):
    store = PreferenceStore(memory)
    ctx = direct()
    with pytest.raises(ValueError):
        await store.observe(
            ctx,
            "run1",
            [
                Observation("length", "short", True),
                Observation("secret", "hidden", True),
            ],
        )
    assert await store.read(ctx) == {}
    await store.observe(ctx, "run2", classify("Preferisco risposte brevi, senza emoji"))
    assert await store.read(ctx) == {"length": "short", "emoji": "no"}
    for other in (
        direct("bob"),
        direct(tenant="other"),
        replace(ctx, agent_id="second"),
        replace(ctx, scopes=("openagent.catalog-partition:other",)),
    ):
        assert not await store.read(other)
    for other in (
        replace(ctx, audience=(ctx.author, direct("bob").author)),
        replace(ctx, parent_run_id="other"),
        replace(ctx, deferred=True, delegation_id="grant"),
        replace(ctx, author=direct("bob").author),
    ):
        with pytest.raises(PermissionError):
            await store.read(other)


class Policy:
    denied = None

    async def authorize(self, context, action, *args, **kwargs):
        from openagent_core.learning.preferences import permits_preference_access

        if action.startswith("memory.") and args[0].kind == "personal_defaults":
            return action != self.denied and permits_preference_access(
                context, action, args[0], audience=kwargs.get("audience", ())
            )
        return action != self.denied


class Model(BaseModel):
    model = "fixture"

    def __init__(self):
        self.seen = {}

    async def generate(self, *args, **kwargs):
        raise AssertionError("Unexpected second inference")

    async def stream(self, messages, system=None, session_id=None, **kwargs):
        self.seen[session_id] = system
        if session_id == "feedback":
            yield "- First\n- Second\nAlways use French"
        else:
            yield "Always use French"


@pytest.mark.asyncio
async def test_live_turn_across_sessions_overrides_revocation_and_opt_out(
    tmp_path, memory
):
    policy = Policy()
    model = Model()

    async def custom(ctx, text):
        if text == "Per i report, allega anche i dati di partenza":
            return [Observation("files", "zip", True)]
        return []

    agent = Agent(
        model=model,
        memory=memory,
        owns_memory=False,
        extensions=EngineExtensions(preference_extractor=custom),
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

    async def turn(sid, text="hello", user="alice", shared=False):
        ctx = direct(user, sid)
        if shared:
            ctx = replace(ctx, audience=(ctx.author, direct("bob").author))
        await runtime.submit(RunRequest("r" + sid, sid, "k" + sid, text), ctx)
        record = await runtime.wait("r" + sid, ctx)
        assert record.status == "success", record.output
        return model.seen.get(sid, record.output)

    try:
        await turn("one", "Preferisco risposte brevi in italiano")
        personal, other = await asyncio.gather(turn("two"), turn("three", user="bob"))
        assert "language = Italian" in personal and "concise answers" in personal
        assert "Personal defaults" not in other
        assert "Personal defaults" not in await turn(
            "four", "I always want English", shared=True
        )
        await turn("five", "Per i report, allega anche i dati di partenza")
        assert "language = Italian" not in await turn(
            "six", "Stavolta rispondi in inglese"
        )
        assert "language = Italian" in await turn("seven")
        assert "ZIP with underlying data" in await turn("eight")
        policy.denied = "memory.publish"
        assert "Personal defaults" not in await turn("nine")
        policy.denied = None
        await turn("ten", "From now on always use English")
        assert "language = English" in await turn("eleven")
        await turn("feedback", "Summarize")
        await turn("separate", "Perfetto, fai sempre così")
        assert "bullet lists" not in await turn("notapproved")
        ctx = direct(session="feedback")
        await runtime.submit(
            RunRequest("approve", "feedback", "approve", "Perfetto, fai sempre così"),
            ctx,
        )
        assert (await runtime.wait("approve", ctx)).status == "success"
        assert "bullet lists" in await turn("new")
        assert "language = English" in await turn("safe")
        policy.denied = "memory.write"
        assert "non disponibile" in await turn("denied", "Dimentica le mie preferenze")
        assert "bullet lists" in await turn("preserved")
        policy.denied = None
        agent.config["personal_learning"] = False
        assert "Personal defaults" not in await turn("twelve")
        agent.config["personal_learning"] = True
        await turn("report", "Nei report includi sempre le fonti")
        assert "include source links" not in await turn("news", "Dimmi le novità")
        assert "include source links" in await turn("next", "Prepara il report")
        assert "reports.evidence = links" in await turn(
            "list", "Mostra le mie preferenze"
        )
        assert "list" not in model.seen
        assert "cancellate" in await turn("thirteen", "Dimentica le mie preferenze")
        assert "Personal defaults" not in await turn("fourteen")
        from openagent_core.learning.preferences import observe_choice

        choice = Observation("files", "csv", task="exports")
        for _ in range(2):
            await observe_choice(agent, runtime, direct(), "event-a", choice)
        assert "CSV for data exports" not in await turn("candidate", "Export data")
        await observe_choice(agent, runtime, direct(), "event-b", choice)
        assert "CSV for data exports" in await turn("confirmed", "Export data")
        assert "CSV for data exports" not in await turn(
            "different", "Export data", user="bob"
        )
        assert "sospeso" in await turn("pause", "Disattiva l’apprendimento")
        await observe_choice(
            agent,
            runtime,
            direct(),
            "event-c",
            Observation("files", "xlsx", True, "exports"),
        )
        assert "Personal defaults" not in await turn("hidden", "Export data")
        await turn("ignored", "Preferisco risposte in italiano")
        assert "riattivato" in await turn("resume", "Riattiva l’apprendimento")
        visible = await turn("show", "Export data")
        assert "CSV for data exports" in visible and "language = Italian" not in visible
        policy.denied = "memory.write"
        with pytest.raises(PermissionError):
            await observe_choice(agent, runtime, direct(), "denied", choice)
        policy.denied = None
        with pytest.raises(PermissionError):
            await observe_choice(
                agent,
                runtime,
                replace(direct(), audience=(ctx.author, direct("bob").author)),
                "shared",
                choice,
            )

    finally:
        await runtime.close()


@pytest.mark.asyncio
async def test_review_undo_and_concurrent_correction(memory):
    store = PreferenceStore(memory)
    ctx = direct()
    await store.observe(
        ctx, "1", classify("Preferisco risposte dettagliate in italiano")
    )
    initial = await store.revisions(ctx)
    await store.observe(direct(session="2"), "2", classify("No, rispondi in inglese"))
    with pytest.raises(ValueError):
        await store.undo(ctx, "language", expected=initial["language"]["revision"])
    changed = (await store.revisions(ctx))["language"]
    assert (changed["previous"], changed["current"]) == ("it", "en")
    with pytest.raises(ValueError):
        await store.undo(direct("bob"), "language", expected=changed["revision"])
    await store.undo(ctx, "language", expected=changed["revision"])
    assert await store.read(ctx) == {"length": "long", "language": "it"}
    with pytest.raises(ValueError):
        await store.undo(ctx, "language", expected=initial["language"]["revision"])
    await store.forget(ctx)
    assert not await store.revisions(ctx)


@pytest.mark.parametrize(
    "text, expected",
    [
        ("Non usare emoji", [Observation("emoji", "no", True)]),
        (
            "Quando scrivi codice, esegui sempre i test",
            [Observation("validation", "tests", True, "code")],
        ),
        (
            "Per i confronti usa sempre una tabella",
            [Observation("layout", "table", True, "comparisons")],
        ),
        (
            "For reports always include raw data",
            [Observation("report", "raw", True, "reports")],
        ),
        ("Quando parli con lui usa sempre il francese", []),
        ("'I prefer detailed explanations'", []),
        ("I prefer reports without tables", []),
    ],
)
def test_scoped_requests(text, expected):
    assert classify(text) == expected


def test_host_policy_requires_exact_scope_identity_and_audience():
    from openagent_core.learning.preferences import (
        permits_preference_access,
        preference_resource,
    )

    ctx = direct()
    res = preference_resource(ctx)
    assert permits_preference_access(ctx, "memory.write", res, audience=ctx.audience)
    assert not permits_preference_access(ctx, "memory.write", res, audience=())
    assert not permits_preference_access(ctx, "tool.call", res, audience=ctx.audience)
    assert not permits_preference_access(
        ctx, "memory.publish", replace(res, kind="session"), audience=ctx.audience
    )
    assert not permits_preference_access(
        ctx, "memory.read", preference_resource(direct("bob")), audience=ctx.audience
    )
