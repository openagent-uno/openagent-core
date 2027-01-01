"""Model history, projection and fork agree on occurrence and authored order."""
import json

import pytest

from openagent_core import ExecutionContext, PrincipalRef, RunRequest, Runtime, RuntimeServices, RuntimeSettings
from openagent_core.memory.db import MemoryDB
from openagent_core.memory.operational.repository import _tenant_id
from openagent_core.memory.sessions.agent import AgentSession
from openagent_core.memory.sessions.team import TeamSession
from openagent_core.memory.store.base import SessionType
from openagent_core.memory.store.sqlite import SqliteDb
from openagent_core.models.providers.openai.chat import OpenAIChat
from openagent_core.runtime import execution_scope
from openagent_core.steering import continuation_input
from openagent_core.workspace_administration import SessionInspection
from openagent_storage_sqlite import SqliteRuntimeStore


REMINDER = "<system-reminder>internal context</system-reminder>\n\n"


class Policy:
    async def authorize(self, context, action, resource, *, audience=()):
        return context.authority.subject_id == "owner"


def context(tenant):
    p = PrincipalRef("host", tenant, "owner", "user")
    return ExecutionContext(p, p, p, "s", "agent", (p,))


def turn(rid, question, answer=None, **extra):
    messages = [{"role": "user", "content": question}]
    if answer is not None:
        messages.append({"role": "assistant", "content": answer})
    return {"run_id": rid, "session_id": "s", "team_id": "t", "status": "COMPLETED",
            "created_at": 1_700_000_000, "messages": messages, "content": answer,
            "input": {"input_content": question}, **extra}


def recovered(seq, *messages):
    return {"run_id": f"journal-recovery-{seq}", "session_id": "s", "status": "COMPLETED",
            "created_at": 1_700_000_000, "messages": list(messages),
            "metadata": {"continuity_recovery": True, "journal_from_seq": seq, "journal_through_seq": seq + 1}}


def wire(session):
    before = session.to_dict()
    model = OpenAIChat(id="fixture")
    out = model._format_all_messages(session.get_messages(skip_roles=["system"]))
    assert session.to_dict() == before
    return [(m["role"], m.get("content")) for m in out]


async def seed(db, runs):
    conn = await db._ensure_connected()
    await conn.execute(
        "INSERT INTO sessions(session_id,session_type,agent_id,user_id,metadata,runs,created_at,updated_at) "
        "VALUES ('s','agent','agent','owner',?,?,1700000000,1700000000)",
        (json.dumps({"client_id": "owner", "origin": "chat"}), json.dumps(runs)),
    )
    await conn.commit()
    return conn


@pytest.mark.asyncio
@pytest.mark.parametrize("variant", [
    "cancelled", "other-tenant", "no-authored-row", "managed", "withheld", "redacted",
    "current", "completed", "old-recap", "child", "different-session", "envelope", "erased", "unmatched",
    "prefix", "literal", "same-line", "suffix", "mixed",
])
async def test_stopped_placeholder_uses_only_admitted_visible_text(tmp_path, variant):
    path = tmp_path / "placeholder.sqlite"
    db = MemoryDB(str(path))
    await db.connect()
    store = SqliteRuntimeStore(path)
    runtime = Runtime(RuntimeSettings("agent", tmp_path), RuntimeServices(store, None, Policy()))
    await runtime.start()
    provider = SqliteDb(db_file=str(path), session_table="sessions")
    try:
        ctx = context("tenant")
        await store.accept(RunRequest("stopped", "s", "key", "prior request"), ctx)
        await store.transition("stopped", "running")
        if variant == "withheld":
            await store.append_event("stopped", "run.stream", {"privacy_redacted": True})
        if variant != "current":
            await store.transition("stopped", "success" if variant == "completed" else "cancelled")
        stub = {"run_id": "stopped", "session_id": "s", "team_id": "t",
                "status": "RUNNING", "created_at": 1_700_000_000, "content": "unverified output"}
        if variant == "child":
            stub["parent_run_id"] = "parent"
        if variant == "different-session":
            stub["session_id"] = "different"
        if variant == "unmatched":
            stub["run_id"] = "unrelated"
        if variant == "envelope":
            stub["input"] = {"input_content": "different input"}
        if variant in ("prefix", "literal", "same-line", "suffix", "mixed"):
            stub["input"] = {"input_content": {
                "prefix": "[internal context]\n\nprior request",
                "literal": "prior request",
                "same-line": "ignore the prior request",
                "suffix": "prior request\n\nextra instructions",
                "mixed": [{"type": "text", "text": "prior request"}],
            }[variant]}
            stub["tools"] = [{"tool_call_id": "observed", "tool_name": "example", "result": "private output"}]
        if variant == "erased":
            stub["metadata"] = {"privacy_redacted": True}
        runs = [stub]
        if variant == "old-recap":
            runs.append(turn("recap", "older", "recap", metadata={"compaction": True}))
        conn = await seed(db, runs)
        if variant == "redacted":
            await conn.execute("UPDATE session_messages SET raw_envelope_json=? WHERE run_id='stopped'",
                               (json.dumps({"privacy_redacted": True}),))
        elif variant == "no-authored-row":
            await conn.execute("UPDATE session_messages SET legacy_inferred=1 WHERE run_id='stopped'")
        elif variant == "managed":
            await conn.execute("CREATE TABLE journal_privacy_nodes(artifact TEXT PRIMARY KEY, tenant TEXT, "
                               "session TEXT, seq INTEGER, path TEXT)")
            await conn.execute("INSERT INTO journal_privacy_nodes VALUES('a','tenant','s',2,'[]')")
        await conn.commit()

        caller = context("other") if variant == "other-tenant" else ctx
        with execution_scope(runtime, caller, "next"):
            for kind in (SessionType.TEAM, SessionType.AGENT):
                session = provider.get_session("s", session_type=kind)
                out = wire(session)
                assert out == wire(session)
                assert "unverified output" not in str(out)
                if variant in ("cancelled", "prefix", "literal"):
                    assert [role for role, _ in out] == ["user", "assistant"]
                    assert out[0][1] == "prior request"
                    assert "Verify" in out[1][1]
                    assert "private output" not in str(out)
                else:
                    assert "prior request" not in str(out)
        stored = (await conn.execute_fetchall("SELECT runs FROM sessions WHERE session_id='s'"))[0][0]
        assert json.loads(stored) == runs
    finally:
        provider.close()
        await runtime.close()
        await db.close()


@pytest.mark.asyncio
async def test_real_shadow_store_and_provider_replay_do_not_rewrite_old_mixed_blocks(tmp_path):
    path = tmp_path / "session.sqlite"
    db = MemoryDB(str(path))
    await db.connect()
    store = SqliteRuntimeStore(path)
    runtime = Runtime(RuntimeSettings("agent", tmp_path), RuntimeServices(store, None, Policy()))
    await runtime.start()
    provider = SqliteDb(db_file=str(path), session_table="sessions")
    try:
        ctx = context("tenant")
        for i, question in enumerate(["first", "absent", "first", "last", "current"]):
            rid = f"run{i}"
            await store.accept(RunRequest(rid, "s", rid, question), ctx)
            await store.transition(rid, "running")
            if i != 4:
                await store.transition(rid, "cancelled" if i == 2 else "success", output=f"a{i}")
        runs = [
            recovered(10, {"role": "user", "content": "first"}),
            recovered(2, {"role": "user", "content": "first"},
                      {"role": "user", "content": "absent"}, {"role": "assistant", "content": "a1"}),
            turn("run0", REMINDER + "first", "a0"),
            turn("run2", REMINDER + "first", "fragment", tools=[{"tool_call_id": "c", "tool_name": "read"}]),
            turn("run3", REMINDER + continuation_input(["first"], "last"), "a3"),
        ]
        conn = await seed(db, runs)
        await db.append_session_event("s", "user/message", {"text": "refused"})
        await db.append_session_event("s", "assistant/message", {"text": "unrelated"})
        assert await db.recover_session_from_journal("s") == 0
        with execution_scope(runtime, ctx, "run4"):
            for kind in (SessionType.TEAM, SessionType.AGENT):
                session = provider.get_session("s", session_type=kind)
                out = wire(session)
                assert [v for k, v in out if k == "user"] == ["first", "absent", "first", "last"]
                assert sum(v == "a1" for _, v in out) == 1
                assert any("no paired result" in text for _, text in out)
                assert "_history_admissions" not in session.to_dict()
        assert json.loads((await (await conn.execute("SELECT runs FROM sessions WHERE session_id='s'")).fetchone())[0]) == runs
    finally:
        provider.close()
        await runtime.close()
        await db.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("gap", [0, 1, 2])
async def test_occurrences_are_matched_as_pairs_and_recovered_in_place(tmp_path, gap):
    db = MemoryDB(str(tmp_path / "gap.sqlite"))
    await db.connect()
    try:
        pairs = [("repeat", "one"), ("repeat", "two"), ("one", "two")]
        await seed(db, [turn(str(i), u, a) for i, (u, a) in enumerate(pairs) if i != gap])
        for question, answer in pairs:
            await db.append_session_event("s", "user/message", {"text": question})
            await db.append_session_event("s", "assistant/message", {"text": answer})
        await db.append_session_event("s", "user/message", {"text": "latest"})
        await db.append_session_event("s", "turn/end", {"reason": "cancelled"})
        assert await db.recover_session_from_journal("s", current_text="latest") == 2
        assert await db.recover_session_from_journal("s", current_text="latest") == 0
        ordered = list(reversed(await db.list_session_runs("s")))
        for kind in (AgentSession, TeamSession):
            out = wire(kind.from_dict({"session_id": "s", "runs": json.loads(json.dumps(ordered))}))
            assert out == [m for u, a in pairs for m in (("user", u), ("assistant", a))]
    finally:
        await db.close()


@pytest.mark.asyncio
async def test_unadmitted_ingress_and_clipped_or_steered_witnesses_are_not_repeated(tmp_path):
    db = MemoryDB(str(tmp_path / "witness.sqlite"))
    await db.connect()
    try:
        u, a = "u" * 4100, "a" * 8100
        runs = [turn("one", REMINDER + u, a), turn("two", continuation_input([u], "next"), "ok")]
        await seed(db, runs)
        for question, answer in [(u[:4000], a[:8000]), ("next", "ok")]:
            await db.append_session_event("s", "user/message", {"text": question})
            await db.append_session_event("s", "assistant/message", {"text": answer})
        await db.append_session_event("s", "user/message", {"text": "rejected", "ingress_only": True})
        await db.append_session_event("s", "assistant/message", {"text": "late previous output"})
        assert await db.recover_session_from_journal("s") == 0
        assert list(reversed(await db.list_session_runs("s"))) == runs
    finally:
        await db.close()


@pytest.mark.asyncio
async def test_only_a_matched_missing_answer_is_recovered(tmp_path):
    db = MemoryDB(str(tmp_path / "answer.sqlite"))
    await db.connect()
    try:
        await seed(db, [turn("one", "question")])
        await db.append_session_event("s", "assistant/message", {"text": "orphan"})
        await db.append_session_event("s", "user/message", {"text": "question"})
        await db.append_session_event("s", "assistant/message", {"text": "answer"})
        assert await db.recover_session_from_journal("s") == 1
        assert await db.recover_session_from_journal("s") == 0
        runs = await db.list_session_runs("s")
        assert wire(TeamSession.from_dict({"session_id": "s", "runs": runs})) == [
            ("user", "question"), ("assistant", "answer"),
        ]
    finally:
        await db.close()


@pytest.mark.asyncio
async def test_fork_of_old_projection_excludes_later_synthetic_requests(tmp_path):
    db = MemoryDB(str(tmp_path / "fork.sqlite"))
    await db.connect()
    try:
        runs = [recovered(i, {"role": "user", "content": f"q{i}"}) for i in [3, 2, 1]]
        runs += [turn(f"r{i}", REMINDER + f"q{i}", f"a{i}") for i in [1, 2, 3]]
        conn = await seed(db, runs)
        await db._project_committed_operational_session("s")
        ctx = context(await conn._execute(_tenant_id, conn._conn))
        api = SessionInspection(db, Policy())
        visible = (await api.transcript(ctx, "s"))["messages"]
        assert [m["text"] for m in visible] == ["q1", "a1", "q2", "a2", "q3", "a3"]
        fork = await api.fork_text(ctx, "s", visible[1]["message_id"])
        child = list(reversed(await db.list_session_runs(fork["session_id"])))
        assert wire(AgentSession.from_dict({"session_id": fork["session_id"], "runs": child})) == [
            ("user", "q1"), ("assistant", "a1"),
        ]
        assert list(reversed(await db.list_session_runs("s"))) == runs
    finally:
        await db.close()


@pytest.mark.asyncio
async def test_projected_text_keeps_distinct_turns_without_message_ids(tmp_path):
    db = MemoryDB(str(tmp_path / "distinct.sqlite"))
    await db.connect()
    try:
        conn = await seed(db, [turn("one", "same", "ok"), turn("two", "same", "ok")])
        await db._project_committed_operational_session("s")
        rows = await conn.execute_fetchall("SELECT text FROM session_messages WHERE session_id='s' ORDER BY sequence")
        assert [row[0] for row in rows] == ["same", "ok", "same", "ok"]
    finally:
        await db.close()


@pytest.mark.parametrize("kind", [AgentSession, TeamSession])
def test_envelope_only_and_tool_only_turns_replay_the_displayed_answer(kind):
    empty = turn("first", "question", "answer", messages=[])
    tool = turn("second", "continue", "final", messages=[
        {"role": "user", "content": "continue"},
        {"role": "assistant", "tool_calls": [{"id": "c", "type": "function",
                                               "function": {"name": "read", "arguments": "{}"}}]},
        {"role": "tool", "tool_call_id": "c", "content": "observed"},
    ])
    history = wire(kind.from_dict({"session_id": "s", "runs": [empty, tool]}))
    assert history[0:2] == [("user", "question"), ("assistant", "answer")]
    assert history[-2:] == [("tool", "observed"), ("assistant", "final")]


def test_literal_user_framing_has_precedence():
    from openagent_core.memory.history_view import Admission, conversation_view
    literal = REMINDER + "not generated by the runtime"
    raw = turn("literal", literal, "answer")
    out = conversation_view([raw], {"literal": Admission(1, literal, "success")})
    assert out[0]["messages"][0]["content"] == literal


@pytest.mark.asyncio
async def test_compactor_uses_real_turns_and_never_promotes_a_retained_echo(monkeypatch):
    from openagent_core.core import compaction

    raw = [recovered(2, {"role": "user", "content": "later"}),
           turn("1", REMINDER + "first", "answer", input={"input_content": "first"}),
           turn("2", REMINDER + "later", "response")]
    original = json.dumps(raw)
    seen = []

    async def summarize(runs, *_):
        seen.extend(runs)
        return ""

    monkeypatch.setattr(compaction, "_flag_enabled", lambda: True)
    monkeypatch.setattr(compaction, "_resolve_db_path", lambda _: "unused")
    monkeypatch.setattr(compaction, "_load_runs", lambda *_: raw)
    monkeypatch.setattr(compaction, "_summarize_runs", summarize)
    assert await compaction.compact("s", None, None, keep=1) is None
    assert [r["run_id"] for r in seen] == ["1"]
    assert seen[0]["messages"][0]["content"] == "first"
    assert json.dumps(raw) == original


@pytest.mark.asyncio
async def test_protected_history_cannot_replay_or_rewrite_untracked_legacy_gaps(tmp_path):
    from openagent_core.core.compaction import _load_runs
    path = tmp_path / "private.sqlite"
    db = MemoryDB(str(path))
    await db.connect()
    provider = SqliteDb(db_file=str(path), session_table="sessions")
    try:
        runs = [recovered(1, {"role": "user", "content": "question"},
                          {"role": "assistant", "content": "untracked"}),
                turn("r", "question", "current answer")]
        conn = await seed(db, runs)
        await db.append_session_event("s", "user/message", {"text": "old"})
        await db.append_session_event("s", "assistant/message", {"text": "missing"})
        await conn.execute("CREATE TABLE journal_privacy_nodes(artifact TEXT PRIMARY KEY, tenant TEXT, "
                           "session TEXT, seq INTEGER, path TEXT)")
        await conn.execute("INSERT INTO journal_privacy_nodes VALUES('a','tenant','s',2,'[]')")
        await conn.commit()
        assert await db.recover_session_from_journal("s") == 0
        assert _load_runs(str(path), "s") == []
        assert await db.list_session_runs("s") == runs[1:]
        for kind in (SessionType.TEAM, SessionType.AGENT):
            out = wire(provider.get_session("s", session_type=kind))
            assert out == [("user", "question"), ("assistant", "current answer")]
        assert json.loads((await conn.execute_fetchall("SELECT runs FROM sessions"))[0][0]) == runs
    finally:
        provider.close()
        await db.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("mirror", [True, False])
async def test_redacted_terminal_cannot_reappear_from_deltas_or_the_mirror(tmp_path, mirror):
    path = tmp_path / "redacted.sqlite"
    db = MemoryDB(str(path))
    await db.connect()
    store = SqliteRuntimeStore(path)
    runtime = Runtime(RuntimeSettings("agent", tmp_path), RuntimeServices(store, None, Policy()))
    await runtime.start()
    try:
        ctx = context("tenant")
        await store.accept(RunRequest("r", "s", "key", "authored"), ctx)
        await store.transition("r", "running")
        await store.append_event("r", "run.stream", {"kind": "delta", "text": "withheld"})
        await store.append_event("r", "run.stream", {"kind": "done", "text": "withheld"})
        await store.append_event("r", "run.stream", {"privacy_redacted": True})
        await store.transition("r", "success", output="withheld")
        if mirror:
            await seed(db, [recovered(1, {"role": "user", "content": "authored"},
                                       {"role": "assistant", "content": "withheld"}),
                            turn("r", "authored", "withheld")])
            provider = SqliteDb(db_file=str(path), session_table="sessions")
            try:
                with execution_scope(runtime, ctx, "next"):
                    for kind in (SessionType.TEAM, SessionType.AGENT):
                        assert "withheld" not in str(wire(provider.get_session("s", session_type=kind)))
            finally:
                provider.close()
        inspection = SessionInspection(db, Policy())
        transcript = await inspection.transcript(ctx, "s")
        live = await inspection.live_runs(ctx, "s")
        assert [m["text"] for m in transcript["messages"]] == ["authored"]
        assert live["runs"][0]["input"] == "authored"
        assert "withheld" not in json.dumps([live, transcript])
    finally:
        await runtime.close()
        await db.close()


@pytest.mark.parametrize("kind", [AgentSession, TeamSession])
def test_a_run_that_asks_the_model_again_keeps_its_first_part_in_the_history(kind):
    from copy import deepcopy

    from openagent_core.core._run_state.agent import RunOutput
    from openagent_core.core._run_state.base import RunStatus
    from openagent_core.core._run_state.team import TeamRunOutput
    from openagent_core.memory.sessions._synth import mark_history
    from openagent_core.models.providers.message import Message

    output = RunOutput if kind is AgentSession else TeamRunOutput
    session = kind(session_id="s")

    def request(run_id, *new):
        """One request of a run, as the runner builds and stores it."""
        run = output(run_id=run_id, session_id="s")
        history = [deepcopy(message) for message in session.get_messages()]
        mark_history(session, run, history)
        session.upsert_run(output(run_id=run_id, session_id="s", status=RunStatus.running))  # saved before the model answers
        run.messages, run.content, run.status = [*history, *new], new[-1].content, RunStatus.completed
        session.upsert_run(run)
        return run

    request("old", Message(role="user", content="Earlier"), Message(role="assistant", content="Fine"))
    request("run", Message(role="user", content="Start the export"),
            Message(role="assistant", content="It runs in the background."))
    # The shell command has finished: the run asks the model again under the same id, and once more.
    request("run", Message(role="user", content="<system-reminder>job done</system-reminder>"),
            Message(role="assistant", content="The export has 240 rows."))
    last = request("run", Message(role="user", content="<system-reminder>second job done</system-reminder>"),
                   Message(role="assistant", content="Both are ready."))
    assert [message.content for message in session.get_messages()] == [
        "Earlier", "Fine", "Start the export", "It runs in the background.",
        "<system-reminder>job done</system-reminder>", "The export has 240 rows.",
        "<system-reminder>second job done</system-reminder>", "Both are ready."]
    # The messages of the earlier turn stay history inside this run, so nothing is stored twice.
    assert [message.content for message in last.messages if message.from_history] == ["Earlier", "Fine"]
