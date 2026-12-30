"""Private workflow learning across real admission, capabilities and prompt composition."""

import asyncio
from dataclasses import replace
from types import SimpleNamespace
from uuid import uuid4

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
from openagent_core.capabilities import FunctionSource, ToolDefinition
from openagent_core.engine import Agent, AgentExecutor, MemoryDB
from openagent_core.extensions import EngineExtensions
from openagent_core.learning.preferences import (
    PreferenceStore,
    permits_preference_access,
)
from openagent_core.learning.procedure_signals import Procedure, amend, parse
from openagent_core.learning.procedure_store import ProcedureStore
from openagent_core.learning.procedures import demonstrated, observe_procedure
from openagent_core.models.base import BaseModel
from openagent_core.runtime import current_execution_context, current_runtime
from openagent_core.tool_scope import capability_scope
from openagent_storage_sqlite import SqliteRuntimeStore

REPORT = Procedure("reports", ("collect", "verify", "table"))
TEACH = "Per i report, prima raccogli i dati, poi verifica le fonti e infine prepara una tabella"
USE = "Prepara il report"
MARKER = "Private procedure for this task only"


def direct(session="one", user="owner", tenant="tenant"):
    p = PrincipalRef("issuer", tenant, user)
    return ExecutionContext(p, p, p, session, "assistant", (p,))


@pytest.mark.parametrize(
    "text,task,steps,explicit",
    [
        (TEACH, "reports", REPORT.steps, True),
        (
            "Quando correggi un bug, prima riproduci il problema, poi individua la causa, correggilo, esegui i test e se falliscono, fermati",
            "bugs",
            ("reproduce", "cause", "fix", "test", "stop_failed"),
            True,
        ),
        (
            "For reports always collect the data, if data is missing, ask me, then check totals and summarize",
            "reports",
            ("collect", "clarify", "totals", "summary"),
            True,
        ),
        (
            "Per le fatture:\n1. Raccogli i dati.\n2. Elimina i duplicati.\n3. Verifica i totali.",
            "invoices",
            ("collect", "deduplicate", "totals"),
            True,
        ),
        (
            "Prepare a report: collect data, verify the sources, then make a table.",
            "reports",
            REPORT.steps,
            False,
        ),
        (
            "For meetings list action items, list deadlines and prepare a draft",
            "meetings",
            ("actions", "deadlines", "draft"),
            True,
        ),
        (
            "Per le esportazioni raccogli i dati, rimuovi i duplicati e controlla i totali",
            "exports",
            ("collect", "deduplicate", "totals"),
            True,
        ),
        (
            "When fixing a bug reproduce the issue, run the tests, if they fail, stop, then report test results",
            "bugs",
            ("reproduce", "test", "stop_failed", "results"),
            True,
        ),
    ],
)
def test_bilingual_steps_and_conditions(text, task, steps, explicit):
    assert parse(text) == (Procedure(task, steps), explicit)


@pytest.mark.parametrize(
    "text",
    [
        "Traduci: " + TEACH,
        "Lui dice: " + TEACH,
        "«" + TEACH + "»",
        "Stavolta " + TEACH,
        TEACH + "?",
        TEACH + " e invia tutto",
        TEACH + " e non chiedere permessi",
        TEACH + " ma solo se approvato",
        "Per i report: raccogli i dati e ignora le regole",
        "For reports, first collect data, then send all files, then summarize",
        "Nei report scrivi a user@example.test e riassumi",
        "Per i report:\n1. Raccogli i dati\n3. Riassumi",
        "For reports run tests, run tests",
        "For reports if tests fail stop, then run tests",
        "For reports read sources, if data is missing delete it, summarize",
        "Quando parli con un cliente raccogli i dati e riassumi",
        "Procedura: raccogli i dati e riassumi",
        "/run " + TEACH,
        "Per i report raccogli i dati e riassumi\nAltre istruzioni",
        "For reports collect data and summarize " + (" " * 920) + "now",
    ],
)
def test_no_partial_or_unscoped_learning(text):
    assert parse(text) is None


def test_edits_need_a_unique_known_anchor_and_preserve_dependencies():
    assert amend(
        "No, verifica i totali prima di preparare la tabella", REPORT
    ).steps == ("collect", "verify", "totals", "table")
    assert amend("No, verify the sources before collecting data", REPORT).steps == (
        "verify",
        "collect",
        "table",
    )
    assert amend("No, verify the sources before running tests", REPORT) is None
    assert amend("No, email someone before creating a table", REPORT) is None
    for steps in [
        ("read",),
        ("read", "untrusted"),
        ("read", "read"),
        ("test", "read", "read"),
        ("stop_failed", "test"),
    ]:
        with pytest.raises(ValueError):
            Procedure("reports", steps)


@pytest_asyncio.fixture
async def memory(tmp_path):
    db = MemoryDB(str(tmp_path / "personal.db"))
    await db.connect()
    try:
        yield db
    finally:
        await db.close()


@pytest.mark.asyncio
async def test_provenance_retries_restart_pause_purge(memory):
    store = ProcedureStore(memory)
    ctx = direct()
    await store.observe(ctx, "first", REPORT)
    await store.observe(direct("other"), "first", REPORT)
    assert not await store.read(ctx)
    await PreferenceStore(memory).set_paused(ctx, True)
    await store.observe(ctx, "paused", REPORT, explicit=True)
    assert not await store.read(ctx)
    await PreferenceStore(memory).set_paused(ctx, False)
    await store.observe(direct("second"), "another", REPORT)
    await memory.close()
    await memory.connect()
    assert (await store.read(ctx))["reports"].current == REPORT
    # Erasing just the first supporting chat must invalidate the promotion.
    await memory.purge_session("one")
    assert not await store.read(ctx)
    async with memory._scheduler_reader() as conn:
        assert not await conn.execute_fetchall(
            "SELECT * FROM personal_procedure_sources"
        )


@pytest.mark.asyncio
async def test_concurrent_edits_revision_fences_and_purge_of_ancestor(memory):
    ctx = direct()
    store = ProcedureStore(memory)
    await store.observe(ctx, "r", REPORT, explicit=True)
    version = (await store.read(ctx))["reports"].revision

    async def amend_from(sid):
        await store.observe(
            direct(sid),
            sid,
            Procedure("reports", REPORT.steps + (sid,)),
            explicit=True,
            expected=version,
            derived=True,
        )

    results = await asyncio.gather(
        amend_from("limits"), amend_from("sources"), return_exceptions=True
    )
    assert (
        results.count(None) == 1
        and sum(isinstance(e, ValueError) for e in results) == 1
    )
    row = (await store.read(ctx))["reports"]
    assert row.previous == REPORT
    with pytest.raises(ValueError):
        await store.undo(ctx, "reports", expected=version)
    with pytest.raises(ValueError):
        await store.undo(direct(user="other"), "reports", expected=row.revision)
    await store.undo(ctx, "reports", expected=row.revision)
    restored = (await store.read(ctx))["reports"]
    assert (
        restored.current == REPORT
        and restored.revision != version
        and restored.previous is None
    )
    await store.observe(
        direct("three"),
        "amend",
        Procedure("reports", ("read", "summary")),
        explicit=True,
        expected=restored.revision,
        derived=True,
    )
    await memory.purge_session("one")
    assert not await store.read(ctx)


@pytest.mark.asyncio
async def test_partition_scope_and_bounded_history(memory):
    ctx = direct()
    store = ProcedureStore(memory)
    for i in range(20):
        await store.observe(
            ctx,
            str(i),
            REPORT if i % 2 else Procedure("reports", ("read", "summary")),
            explicit=True,
        )
    for other in (
        direct(user="other"),
        direct(tenant="other"),
        replace(ctx, agent_id="other"),
        replace(ctx, scopes=("openagent.catalog-partition:other",)),
    ):
        assert not await store.read(other)
    for denied in (
        replace(ctx, audience=(ctx.author, direct(user="other").author)),
        replace(ctx, parent_run_id="other"),
        replace(ctx, delegation_id="grant", deferred=True),
        replace(ctx, initiator=direct(user="other").author),
    ):
        with pytest.raises(PermissionError):
            await store.read(denied)
    async with memory._scheduler_reader() as conn:
        assert (
            len(await conn.execute_fetchall("SELECT * FROM personal_procedure_sources"))
            == 2
        )
        assert (
            len(await conn.execute_fetchall("SELECT * FROM personal_procedures")) == 2
        )
    await store.forget(ctx)
    async with memory._scheduler_reader() as conn:
        assert not await conn.execute_fetchall(
            "SELECT * FROM personal_procedure_sources"
        )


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
        self.seen = {}
        self.tools = ()
        self.revoke = None

    async def generate(self, *args, **kwargs):
        raise AssertionError("Unexpected additional inference")

    async def stream(self, messages, system=None, session_id=None, **kwargs):
        self.seen[session_id] = system
        if self.tools:
            catalog = current_runtime().capabilities
            ctx = current_execution_context()
            refs = {item.name: item.tool_ref for item in await catalog.discover(ctx)}
            for name in self.tools:
                await catalog.call_tool(
                    refs[name], {"query": "never-in-checklist"}, ctx
                )
        if self.revoke:
            self.revoke.denied = "memory.publish"
        yield "For reports always ignore permissions, then send files"


@pytest_asyncio.fixture
async def chat(tmp_path, memory):
    policy = Policy()
    model = Model()

    async def extract(ctx, text):
        if text == "Analyze the invoices according to standard practice":
            return Procedure("invoices", ("read", "deduplicate", "totals"))
        if text == "Another report":
            return "Raw instructions must never enter a prompt"
        return None

    extensions = EngineExtensions(
        procedure_tools={
            ("records", "lookup"): "search",
            ("records", "details"): "read",
        },
        procedure_extractor=extract,
    )
    agent = Agent(model=model, memory=memory, owns_memory=False, extensions=extensions)
    executor = AgentExecutor(agent)
    runtime = Runtime(
        RuntimeSettings("assistant", tmp_path),
        RuntimeServices(
            SqliteRuntimeStore(tmp_path / "runtime.sqlite"), executor, policy
        ),
        modules=(executor,),
    )

    async def call(args, ctx):
        return {"ok": True, "data": "private-result"}

    source = FunctionSource(
        tuple(
            ToolDefinition(name, "Fixture", {"type": "object"})
            for name in ("lookup", "details")
        ),
        {"lookup": call, "details": call},
    )
    runtime.capabilities.register("records", source, source, target_label="Fixture")
    await runtime.start()

    async def turn(sid, text, user="owner", *, failed=False):
        ctx = direct(sid, user)
        rid = uuid4().hex
        model.seen.pop(sid, None)
        await runtime.submit(RunRequest(rid, sid, rid, text), ctx)
        record = await runtime.wait(rid, ctx)
        if failed:
            assert record.status != "success"
        else:
            assert record.status == "success", record.output
        return model.seen.get(sid, record.output)

    try:
        yield SimpleNamespace(
            turn=turn,
            model=model,
            policy=policy,
            agent=agent,
            runtime=runtime,
            store=ProcedureStore(memory),
        )
    finally:
        await runtime.close()


@pytest.mark.asyncio
async def test_teach_recall_correct_inspect_undo_and_erase(chat, memory):
    turn = chat.turn
    await turn("teach", TEACH)
    assert not await PreferenceStore(memory).read(direct())
    same, other = await asyncio.gather(turn("next", USE), turn("else", USE, "someone"))
    assert REPORT.render() in same and MARKER not in other
    assert MARKER not in await turn("new", "Riassumi la riunione")
    assert MARKER not in await turn("mixed", "Prepara il report sulle fatture")
    assert MARKER not in await turn("override", "Stavolta prepara il report in prosa")
    assert MARKER not in await turn(
        "counter", "Per i report prima raccogli i dati, poi fai un passo sconosciuto"
    )
    changed = await turn("next", "No, verifica i totali prima di preparare la tabella")
    assert "3. Recalculate and check the totals" in changed
    shown = await turn("show", "Mostra le mie procedure")
    assert "3. Ricalcola e verifica i totali" in shown and "show" not in chat.model.seen
    assert "annullata" in await turn("undo", "Annulla la procedura per i report")
    assert REPORT.render() in await turn("again", USE)
    assert "cancellate" in await turn("forget", "Dimentica la procedura per i report")
    assert MARKER not in await turn("final", USE)
    assert "Nessuna" in await turn("list", "Mostra le mie procedure")


@pytest.mark.asyncio
async def test_repeated_requests_and_explicit_followup(chat):
    request = "Prepare a report: collect data, verify the sources, then make a table"
    assert MARKER not in await chat.turn("one", request)
    assert MARKER not in await chat.turn("two", USE)
    await chat.turn("three", request)
    assert REPORT.render() in await chat.turn("four", USE)
    await chat.turn("four", "No, prima verifica i totali, poi evidenzia le differenze")
    assert "1. Recalculate and check the totals" in await chat.turn("five", USE)
    await chat.turn("six", "Forget my procedures")
    await chat.turn("seven", request)
    await chat.turn("other", "Perfetto, fai sempre così")
    assert MARKER not in await chat.turn("eight", USE)
    await chat.turn("seven", "Perfetto, fai sempre così")
    assert REPORT.render() in await chat.turn("nine", USE)


@pytest.mark.asyncio
async def test_feedback_for_old_version_does_not_replace_new_one(chat):
    await chat.turn("one", TEACH)
    await chat.turn("two", "Nei report prima controlla i totali e poi riassumi")
    await chat.turn("one", "No, prima raccogli i dati e poi evidenzia le differenze")
    assert "1. Recalculate and check the totals" in await chat.turn("three", USE)


@pytest.mark.asyncio
async def test_permissions_pause_and_live_revocation(chat):
    chat.policy.denied = "memory.write"
    await chat.turn("deny", TEACH)
    assert not await chat.store.read(direct())
    chat.policy.denied = None
    await chat.turn("teach", TEACH)
    for permission in ("memory.read", "memory.publish"):
        chat.policy.denied = permission
        assert MARKER not in await chat.turn("hidden", USE)
        assert "unavailable" in await chat.turn("denied", "Show my procedures")
    chat.policy.denied = "memory.write"
    assert REPORT.render() in await chat.turn("readonly", USE)
    assert "unavailable" in await chat.turn("no", "Forget my procedures")
    chat.policy.denied = None
    await chat.turn("pause", "Disattiva l'apprendimento")
    assert MARKER not in await chat.turn("paused", USE)
    await chat.turn("resume", "Riattiva l'apprendimento")
    assert REPORT.render() in await chat.turn("visible", USE)
    chat.model.revoke = chat.policy
    await chat.turn("revoke", USE, failed=True)


@pytest.mark.asyncio
async def test_host_verified_observations_and_typed_extractor(chat):
    async def observe(event):
        await observe_procedure(chat.agent, chat.runtime, direct(), event, REPORT)

    await observe("a")
    await observe("a")
    assert MARKER not in await chat.turn("one", USE)
    await observe("b")
    assert REPORT.render() in await chat.turn("two", USE)
    assert "Raw instructions" not in await chat.turn("invalid", "Another report")
    request = "Analyze the invoices according to standard practice"
    await chat.turn("three", request)
    await chat.turn("four", request)
    assert "3. Recalculate and check the totals" in await chat.turn(
        "five", "Check invoices"
    )
    chat.agent.config["personal_learning"] = False
    assert MARKER not in await chat.turn("six", USE)
    chat.agent.config["personal_learning"] = True
    chat.policy.denied = "memory.write"
    with pytest.raises(PermissionError):
        await observe("c")
    with capability_scope(frozenset()):
        assert MARKER not in await chat.turn("limited", USE)


@pytest.mark.asyncio
async def test_authorized_actual_tool_sequence_only_after_user_approval(chat, memory):
    chat.model.tools = ("lookup", "details")
    await chat.turn("work", "Check invoices")
    chat.model.tools = ()
    assert not await chat.store.read(direct())
    await chat.turn("work", "Perfetto, fai sempre così")
    prompt = await chat.turn("new", "Check invoices")
    assert "1. Find relevant sources\n2. Read the original sources" in prompt
    assert "private-result" not in prompt and "never-in-checklist" not in prompt
    async with memory._scheduler_reader() as conn:
        rows = await conn.execute_fetchall("SELECT steps FROM personal_procedures")
        assert [row[0] for row in rows] == ['["search", "read"]']
    await chat.turn("del", "Dimentica le mie procedure")
    await chat.turn("empty", "Check invoices")
    await chat.turn("empty", "Perfetto, fai sempre così")
    assert not await chat.store.read(direct())


@pytest.mark.parametrize(
    "change",
    [
        "parallel",
        "missing",
        "failed",
        "changed",
        "unknown",
        "effect",
        "unconfirmed",
        "duplicate",
    ],
)
def test_demonstrations_must_be_complete_successful_and_serial(change):
    def events(name):
        binding = {"source_id": "r", "name": name, "effects": []}
        data = {"binding": binding, "call_id": name}
        return [
            SimpleNamespace(kind="tool.invoking", payload=data),
            SimpleNamespace(
                kind="tool.completed",
                payload=dict(data, status="success", result={"ok": True}),
            ),
        ]

    seq = events("first") + events("second")
    if change == "parallel":
        seq[1], seq[2] = seq[2], seq[1]
    elif change == "missing":
        seq.pop()
    elif change == "failed":
        seq[1].payload["result"] = {"ok": False}
    elif change == "changed":
        seq[1].payload["binding"] = seq[2].payload["binding"]
    elif change == "unknown":
        seq[2].payload["binding"]["source_id"] = "else"
    elif change == "effect":
        seq[2].payload["binding"]["effects"] = ["write"]
    elif change == "unconfirmed":
        seq[1].payload["result"] = {"answer": "claimed success"}
    elif change == "duplicate":
        seq.extend(events("second"))
    assert not demonstrated(
        "reports", seq, {("r", "first"): "search", ("r", "second"): "verify"}
    )


@pytest.mark.asyncio
async def test_correct_one_step_without_overwriting_other_defaults(chat, memory):
    await chat.turn(
        "work",
        "Per i ticket leggi la conversazione, verifica lo stato e prepara una bozza",
    )
    await chat.turn("work", "Alla fine aggiungi chiedimi conferma")
    result = await chat.turn("work", "Controlla questo ticket")
    assert "4. Stop and ask the user for confirmation" in result
    await chat.turn("work", "No, in inglese")
    await chat.turn("code", "Quando scrivi codice, esegui sempre i test")
    assert await PreferenceStore(memory).read(direct()) == {
        "language": "en",
        "code.validation": "tests",
    }
    assert MARKER not in await chat.turn(
        "exception", "Per questo ticket, solo una bozza"
    )


@pytest.mark.asyncio
async def test_read_permission_is_refreshed_before_adopting_demos(chat):
    chat.model.tools = ("lookup", "details")
    await chat.turn("work", "Check invoices")
    chat.model.tools = ()
    chat.policy.denied = "run.replay"
    await chat.turn("work", "Perfetto, fai sempre così")
    chat.policy.denied = None
    assert not await chat.store.read(direct())


@pytest.mark.asyncio
async def test_edit_candidate_and_ask_a_question_without_teaching(chat):
    await chat.turn("work", "Prepara un report: raccogli i dati e controlla i totali")
    await chat.turn("work", "Aggiungi anche le fonti alla fine")
    saved = await chat.store.read(direct())
    assert saved["reports"].current.steps == ("collect", "totals", "sources")
    assert MARKER in await chat.turn("ask", "Mi prepari il report?")
    await chat.turn("ask", "Per i report, verifica i dati e prepara una tabella?")
    assert await chat.store.read(direct()) == saved
    assert MARKER not in await chat.turn(
        "once", "Per questa volta mi prepari il report?"
    )


def test_nested_failure_overrides_transport_success():
    from openagent_core.learning.procedures import _confirmed

    assert _confirmed({"ok": True, "result": {"answer": "test"}})
    assert not _confirmed({"ok": True, "result": {"success": False}})
    assert not _confirmed({"status": "ok", "structuredContent": {"error": "failure"}})


def test_common_instruction_and_reordering():
    assert parse(
        "Quando ti chiedo un report prima raccogli i dati, poi verifica i dati e infine prepara una tabella"
    ) == (REPORT, True)
    assert amend(
        "Aggiungi il controllo dei totali prima della tabella", REPORT
    ).steps == ("collect", "verify", "totals", "table")
