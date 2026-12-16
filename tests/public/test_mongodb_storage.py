"""Conformance and installed-gateway checks on a disposable MongoDB replica set."""

import asyncio
from contextlib import asynccontextmanager
from dataclasses import replace
import json
import os
from pathlib import Path
import shutil
from uuid import uuid4

import pytest
import pytest_asyncio
from aiohttp import web
from aiohttp.test_utils import TestServer

from openagent_core import (
    CredentialResolver,
    DocumentVault,
    ExecutionContext,
    IdempotencyConflict,
    ModelCatalog,
    ModelCatalogManagement,
    ModuleCatalog,
    ModuleConfig,
    PrincipalRef,
    RunRequest,
    Runtime,
    RuntimeProfile,
    RuntimeServices,
    RuntimeSettings,
    ServiceRegistry,
    SessionRef,
    WorkerLeaseExpired,
)
from openagent_core.engine import AgentExecutor
from openagent_core.memory.vault.document_store import RevisionConflict
from openagent_core.runtime import current_execution_context, current_runtime
from openagent_gateway import create_app
from openagent_module_mcp import descriptor as mcp_module
from openagent_module_models import descriptor as models_module
from openagent_module_sessions import descriptor as sessions_module
from openagent_module_vault import descriptor as vault_module
from openagent_sdk import PersonalClient, RunClient, RunHTTPError
from openagent_storage_sqlite import SqliteRuntimeStore

if not os.environ.get("OPENAGENT_TEST_MONGODB_URI"):
    pytest.skip("MongoDB qualification replica set required", allow_module_level=True)
else:
    from openagent_storage_mongodb import MongoDocumentVault, MongoRuntimeStore

pytestmark = pytest.mark.asyncio


class Policy:
    def __init__(self):
        self.denied = set()
        self.denied_sessions = set()

    async def authorize(self, context, action, resource, *, audience=()):
        return (
            action not in self.denied
            and context.tenant_id == resource.tenant_id
            and not (
                resource.kind == "session"
                and resource.resource_id in self.denied_sessions
            )
        )


def context(user="owner", *, session="personal", tenant="tenant"):
    principal = PrincipalRef("host", tenant, user)
    return ExecutionContext(
        principal, principal, principal, session, "agent", (principal,)
    )


async def select_space(ctx):
    return ctx.initiator.subject_id


@pytest_asyncio.fixture
async def databases():
    from pymongo import AsyncMongoClient

    uri = os.environ.get("OPENAGENT_TEST_MONGODB_URI")
    if not uri:
        pytest.skip("OPENAGENT_TEST_MONGODB_URI is not configured")
    async with AsyncMongoClient(uri, serverSelectionTimeoutMS=5000) as client:
        stem = "oa_test_" + uuid4().hex
        runtime, memory = client[stem + "_runs"], client[stem + "_vault"]
        try:
            yield runtime, memory
        finally:
            await client.drop_database(runtime.name)
            await client.drop_database(memory.name)


async def test_admission_is_atomic_and_worker_recovery_only_replays_unstarted_runs(
    databases,
):
    db, _ = databases
    first, second = (
        MongoRuntimeStore(db, agent_id="agent", lease_seconds=6) for _ in range(2)
    )
    await asyncio.gather(first.start(), second.start())
    try:
        ctx = context()
        req = RunRequest("first", ctx.session_id, "first", "original")
        receipts = await asyncio.gather(first.accept(req, ctx), second.accept(req, ctx))
        assert sorted(created for _, created in receipts) == [False, True]
        owning, recovering = (first, second) if receipts[0][1] else (second, first)
        with pytest.raises(IdempotencyConflict):
            await recovering.accept(
                replace(req, run_id="conflicting", input="different"), ctx
            )
        ref = SessionRef("host", ctx.tenant_id, ctx.agent_id, ctx.session_id)
        assert [
            message["text"]
            for message in (await first.read_session(ref, ctx, limit=10))["messages"]
        ] == ["original"]
        assert [event.kind for event in await second.events(req.run_id)] == [
            "run.accepted"
        ]

        await owning.transition(req.run_id, "running")
        await owning.begin_tool(
            req.run_id, "call", {"name": "record"}, {"kind": "sample"}
        )
        never_started = replace(
            req, run_id="queued", idempotency_key="queued", input="queued"
        )
        await owning.accept(never_started, ctx)
        await recovering.recover()
        assert (await recovering.get(req.run_id)).status == "running"

        # Force just this disposable worker's lease to expire on the server.
        await db["oa_runtime_workers"].update_one(
            {"_id": owning.worker},
            {"$currentDate": {"expires": True}},
        )
        with pytest.raises(WorkerLeaseExpired):
            await owning.finish_tool(req.run_id, "call", result="late")
        await recovering.recover()
        interrupted = await recovering.get(req.run_id)
        assert (
            interrupted.status == "interrupted"
            and interrupted.output["effects"] == "unknown"
        )
        assert (await recovering.read_tool_invocation(ref, "call", ctx))["error"][
            "effects"
        ] == "unknown"
        assert not (await recovering.accept(req, ctx))[1]
        assert (await recovering.get(never_started.run_id)).output["retry_allowed"]
        assert await recovering.readmit_withdrawn(
            never_started.run_id, never_started.fingerprint(ctx)
        )
        assert (
            await recovering.readmit_withdrawn(
                never_started.run_id, never_started.fingerprint(ctx)
            )
            is None
        )
        await recovering.transition(never_started.run_id, "running")
        assert (
            await recovering.transition(
                never_started.run_id, "success", output="completed"
            )
        ).status == "success"
        first_page = await recovering.read_session(ref, ctx, limit=2)
        after = await recovering.read_session(
            ref, ctx, limit=10, cursor=first_page["next_cursor"]
        )
        assert [message["text"] for message in after["messages"]] == [
            "queued",
            "completed",
        ]
        with pytest.raises(PermissionError):
            await recovering.read_session(ref, context("outsider"), limit=10)

        await recovering.archive_session(ref, ctx)
        await recovering.purge_session(ref, ctx)
        assert await recovering.get(req.run_id) is None
        with pytest.raises(IdempotencyConflict):
            await recovering.accept(req, ctx)
    finally:
        await asyncio.gather(first.close(), second.close())


async def test_shared_cross_worker_gateway_and_pre_admission_cancellation(
    databases, tmp_path
):
    from test_postgres_runtime import (
        test_pre_admission_cancellation_is_principal_scoped,
        test_two_gateways_admission_cancellation_and_revocation,
    )

    def store():
        return MongoRuntimeStore(databases[0], agent_id="agent", lease_seconds=6)

    def reservation_store():
        return MongoRuntimeStore(databases[1], agent_id="agent", lease_seconds=6)

    await test_pre_admission_cancellation_is_principal_scoped(
        reservation_store, tmp_path
    )
    await test_two_gateways_admission_cancellation_and_revocation(store, tmp_path)


async def test_mongodb_vault_keeps_revision_links_and_receipts_atomic(databases):
    _, db = databases
    policy = Policy()
    vault = MongoDocumentVault(db, policy, select_space)
    await vault.initialize()
    ctx = context()
    await vault.write(ctx, "source.md", "Coastal inventory", expected_revision=0)
    await vault.write(ctx, "related.md", "Inventory [[source]]", expected_revision=0)
    assert (await vault.backlinks(ctx, "source.md"))["paths"] == ["related.md"]
    assert [
        row["path"]
        for row in (await vault.search_page(ctx, query="coastal inventory"))["hits"]
    ] == ["source.md"]
    assert not (await vault.list_notes(context(tenant="other")))["notes"]
    assert not (await vault.list_notes(context("outsider")))["notes"]

    attempts = await asyncio.gather(
        *[
            vault.write(ctx, "source.md", text, expected_revision=1)
            for text in ("Mountain inventory", "Forest inventory")
        ],
        return_exceptions=True,
    )
    assert sum(isinstance(item, RevisionConflict) for item in attempts) == 1
    assert (await vault.history(ctx, "source.md"))["revisions"] == [2, 1]
    scope = dict(tenant=ctx.tenant_id, agent=ctx.agent_id, space="owner")
    tokens = await vault.note_receipts(scope, (("source.md", 1),))
    assert await vault.resolve_note_receipts(scope, tokens) == (("source.md", 1),)

    async def revoke():
        raise PermissionError("Revoked while committing")

    with pytest.raises(PermissionError):
        await vault.write(
            ctx,
            "source.md",
            "Uncommitted text",
            expected_revision=2,
            before_commit=revoke,
        )
    assert (await vault.read(ctx, "source.md"))["revision"] == 2
    await vault.forget(ctx, "source.md", expected_revision=2)
    assert await vault.resolve_note_receipts(scope, tokens) == ()
    assert (await vault.history(ctx, "source.md"))["revisions"] == []
    with pytest.raises(RevisionConflict):
        await vault.write(ctx, "source.md", "Stale creation", expected_revision=0)


async def test_mongodb_vault_search_normalizes_words_like_recall(databases):
    # Case folding turned "Straße" into "strasse", which neither the text
    # index nor the literal word in the note matches. Search terms are
    # lowercased like recall terms, with a final sigma spelled "σ".
    _, db = databases
    vault = MongoDocumentVault(db, Policy(), select_space)
    await vault.initialize()
    ctx = context()
    await vault.write(ctx, "strasse.md", "Die Straße ist gesperrt.", expected_revision=0)
    await vault.write(ctx, "odos.md", "Η οδός είναι κλειστή.", expected_revision=0)
    await vault.write(ctx, "caps.md", "Η ΟΔΟΣ ΕΙΝΑΙ ΚΛΕΙΣΤΗ.", expected_revision=0)
    for query, paths in (
        ("Straße", ["strasse.md"]),
        ("STRAßE gesperrt", ["strasse.md"]),
        ("οδός", ["odos.md"]),
        ("ΟΔΟΣ ΚΛΕΙΣΤΗ", ["caps.md"]),
    ):
        assert [hit["path"] for hit in (await vault.search(ctx, query=query))["hits"]] == paths
        page = await vault.search_page(ctx, query=query)
        assert [hit["path"] for hit in page["hits"]] == paths
    assert [hit["path"] for hit in await vault.recall(ctx, query="Welche Straße?")] == [
        "strasse.md"
    ]


class HostCatalog:
    """A host settings file with independent persistence for test catalog changes."""

    def __init__(self, path):
        self.path = path
        self.path.write_text(
            json.dumps(
                {
                    "label": "host setting",
                    "providers": [],
                    "models": [],
                    "mcps": [{"name": "fixture", "enabled": True}],
                }
            )
        )

    async def providers(self, ctx):
        return json.loads(self.path.read_text())["providers"]

    async def create_provider(self, ctx, fields):
        config = json.loads(self.path.read_text())
        record = dict(
            fields, id="provider", api_key="host-secret-must-not-be-published"
        )
        config["providers"].append(record)
        self.path.write_text(json.dumps(config))
        return record

    async def create_model(self, ctx, fields):
        config = json.loads(self.path.read_text())
        record = dict(fields, id="model", runtime_id="host:fixture")
        config["models"].append(record)
        self.path.write_text(json.dumps(config))
        return record

    async def list_models(self, ctx):
        return tuple(json.loads(self.path.read_text())["models"])

    async def list(self, ctx):
        return json.loads(self.path.read_text())["mcps"]


class AgentFixture:
    def __init__(self, settings):
        self.settings = settings
        self.calls = []

    async def run_stream(self, prompt, **kwargs):
        runtime, ctx = current_runtime(), current_execution_context()
        self.calls.append(prompt)
        tools = {
            item.name: item.tool_ref
            for item in await runtime.capabilities.discover(ctx)
        }
        if prompt == "configure":
            result = await runtime.capabilities.call_tool(
                tools["model_manager_add_provider"],
                {
                    "name": "fixture",
                    "credential_ref": "host-key",
                },
                ctx,
            )
            assert "api_key" not in result and "credential_ref" not in result
            model = await runtime.capabilities.call_tool(
                tools["model_manager_add_model"],
                {
                    "provider_id": result["id"],
                    "model": "fixture",
                },
                ctx,
            )
            assert model["runtime_id"] == "host:fixture"
            tool = next(
                item
                for item in await runtime.capabilities.discover(
                    ctx, source_id="mcp-manager"
                )
                if item.name.endswith("list_mcps")
            )
            sources = await runtime.capabilities.call_tool(tool.tool_ref, {}, ctx)
            assert "fixture" in str(sources)
            answer = self.settings["label"]
        elif prompt == "derive":
            result = await runtime.capabilities.call_tool(
                tools["vault_read_note"], {"path": "source.md"}, ctx
            )
            answer = result["content"]
            await runtime.capabilities.call_tool(
                tools["vault_write_note"],
                {
                    "path": "derived.md",
                    "expected_revision": 1,
                    "content": answer,
                },
                ctx,
            )
        else:
            answer = prompt
        yield {"kind": "done", "text": answer, "final_answer": {"text": answer}}


@pytest.mark.parametrize(
    "run_backend,vault_backend",
    [("mongo", "mongo"), ("mongo", "sql"), ("sqlite", "mongo")],
)
async def test_gateway_sdk_independent_stores_and_erased_source(
    databases, tmp_path, monkeypatch, run_backend, vault_backend
):
    runtime_db, memory_db = databases
    policy, ctx = Policy(), context()
    catalog = HostCatalog(tmp_path / "settings.json")
    agent = AgentFixture(json.loads(catalog.path.read_text()))
    store = (
        MongoRuntimeStore(runtime_db, agent_id="agent")
        if run_backend == "mongo"
        else SqliteRuntimeStore(tmp_path / "runs.db")
    )
    if vault_backend == "mongo":
        vault = MongoDocumentVault(memory_db, policy, select_space)
        engine = None
    else:
        from sqlalchemy.ext.asyncio import create_async_engine
        from openagent_core.memory.vault.documents import SqlDocumentVault

        engine = create_async_engine(
            "sqlite+aiosqlite:///" + str(tmp_path / "notes.db")
        )
        vault = SqlDocumentVault(engine, policy, select_space)
    if run_backend == vault_backend == "mongo":
        import aiosqlite
        import psycopg
        import sqlite3

        def forbid(*args, **kwargs):
            pytest.fail("The complete MongoDB deployment opened a SQL connection")

        monkeypatch.setattr(sqlite3, "connect", forbid)
        monkeypatch.setattr(aiosqlite, "connect", forbid)
        monkeypatch.setattr(psycopg.AsyncConnection, "connect", forbid)
    await vault.initialize()
    await vault.write(ctx, "source.md", "synthetic coastal source", expected_revision=0)
    await vault.write(
        ctx, "derived.md", "earlier independent note", expected_revision=0
    )
    runtime = Runtime(
        RuntimeSettings("agent"),
        RuntimeServices(
            store,
            AgentExecutor(agent),
            policy,
            registry=ServiceRegistry(
                {
                    DocumentVault: vault,
                    ModelCatalog: catalog,
                    ModelCatalogManagement: catalog,
                    "catalog_management": catalog,
                }
            ),
        ),
        profile=RuntimeProfile(
            1,
            {
                "sessions": ModuleConfig(frozenset({"service", "host_api"})),
                "vault": ModuleConfig(
                    frozenset({"service", "agent_tools", "host_api"}),
                    {"backend": "documents"},
                ),
                "models": ModuleConfig(
                    frozenset({"service", "agent_tools"}), {"backend": "host"}
                ),
                "mcp": ModuleConfig(
                    frozenset({"service", "agent_tools"}), {"catalog_mode": "dynamic"}
                ),
            },
        ),
        module_catalog=ModuleCatalog(
            (sessions_module, vault_module, models_module, mcp_module)
        ),
    )

    @asynccontextmanager
    async def identity(request, *_route):
        token = request.headers.get("Authorization")
        if token == "Bearer owner-fixture":
            yield ctx
        elif token == "Bearer outsider-fixture":
            yield context("outsider")
        else:
            raise PermissionError("Unverified fixture")

    try:
        async with TestServer(
            create_app(runtime, identity, resolve_personal_context=identity)
        ) as server:

            def auth():
                return {"Authorization": "Bearer owner-fixture"}

            url = str(server.make_url("/"))
            runs, personal = RunClient(url, auth), PersonalClient(url, auth)
            outsider = PersonalClient(
                url, lambda: {"Authorization": "Bearer outsider-fixture"}
            )
            assert not (await outsider.memories())["notes"]
            settings = RunRequest("configure", ctx.session_id, "configure", "configure")
            await runs.submit(settings)
            assert (
                await runs.wait(settings.run_id, interval=0.01)
            ).output == "host setting"
            assert (await catalog.providers(ctx))[0]["credential_ref"] == "host-key"
            assert (await catalog.list_models(ctx))[0]["model"] == "fixture"
            request = RunRequest(
                "note-derived", ctx.session_id, "note-derived", "derive"
            )
            await runs.submit(request)
            completed = await asyncio.wait_for(
                runs.wait(request.run_id, interval=0.01), 4
            )
            assert (
                completed.status == "success"
                and completed.output == "synthetic coastal source"
            )
            await runs.submit(request)
            assert agent.calls.count("derive") == 1
            assert (await personal.memory("derived.md"))["content"] == completed.output
            sessions = await personal.sessions(query="coastal")
            assert sessions["sessions"][0]["session_id"] == ctx.session_id
            ref = sessions["sessions"][0]["session_ref"]
            assert (await personal.session(ref, limit=1))["next_cursor"]
            assert (await personal.memories(query="coastal", limit=1))["next_cursor"]
            if run_backend == vault_backend == "mongo":
                from pymongo import AsyncMongoClient

                vault_connection = AsyncMongoClient(
                    os.environ["OPENAGENT_TEST_MONGODB_URI"]
                )
                disconnected = vault_connection[memory_db.name]["oa_vault_revisions"]
                await vault_connection.close()
                with monkeypatch.context() as unavailable:
                    unavailable.setattr(vault, "_revisions", disconnected)
                    assert (await runs.get(settings.run_id)).status == "success"
                    with pytest.raises(RunHTTPError) as failure:
                        await runs.events(request.run_id)
                    assert failure.value.status == 503
            await vault.forget(ctx, "source.md", expected_revision=1)
            assert (await personal.memory("derived.md"))[
                "content"
            ] == "earlier independent note"
            for read in (runs.get, runs.events):
                with pytest.raises(RunHTTPError) as denied:
                    await read(request.run_id)
                assert denied.value.status == 403
    finally:
        if engine is not None:
            await engine.dispose()


async def test_typescript_sdk_against_mongodb_gateway(databases):
    node = shutil.which("node")
    if node is None:
        pytest.skip("Node is required for the TypeScript SDK live fixture")
    root = Path(__file__).resolve().parents[2] / "sdk/typescript"
    fixture = Path(
        os.environ.get(
            "OPENAGENT_TEST_INSTALLED_JS_FIXTURE", root / "test/live-gateway.mjs"
        )
    )
    if (
        not (fixture.parent.parent / "dist/index.js").is_file()
        and "OPENAGENT_TEST_INSTALLED_JS_FIXTURE" not in os.environ
    ):
        pytest.skip("Build the locked TypeScript SDK before running its live fixture")

    calls = []

    class Executor:
        async def execute(self, request, ctx, runtime):
            calls.append(request.run_id)
            return ctx.author.subject_id + ": " + request.input

    store = MongoRuntimeStore(databases[0], agent_id="agent")
    runtime = Runtime(
        RuntimeSettings("agent"), RuntimeServices(store, Executor(), Policy())
    )

    @asynccontextmanager
    async def identity(request, action, run_id, session_id):
        if request.headers.get(
            "Authorization"
        ) != "Bearer test-alice" or session_id not in (None, "session"):
            raise PermissionError("Unverified fixture")
        yield context("alice", session="session")

    async with TestServer(create_app(runtime, identity)) as server:
        process = await asyncio.create_subprocess_exec(
            node,
            str(fixture),
            str(server.make_url("/")),
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.STDOUT,
        )
        try:
            output, _ = await asyncio.wait_for(process.communicate(), 20)
        finally:
            if process.returncode is None:
                process.kill()
                await process.wait()
        assert process.returncode == 0, output.decode()
        assert calls == ["typescript"]


async def test_native_model_uses_host_catalog_and_credentials_on_mongodb(
    databases, tmp_path
):
    from openagent_core.engine import Agent, NativeProvider

    ctx = context()
    config_path = tmp_path / "provider.json"
    config_path.write_text(
        json.dumps(
            {
                "model": "openai:fixture",
                "credential_ref": "auth-ref",
                "skills": {"enabled": False},
            }
        )
    )
    captured = []

    class Credentials:
        async def resolve(self, reference, execution):
            assert execution == ctx and reference == "auth-ref"
            return "fixture-provider-key"

    credentials = Credentials()

    async def inference(request):
        body = await request.json()
        captured.append((request.headers.get("Authorization"), body["model"]))
        frame = dict(
            id="fixture",
            model="fixture",
            created=1,
            object="chat.completion.chunk",
            choices=[
                dict(
                    index=0,
                    delta={"content": "Host-owned catalog works"},
                    finish_reason=None,
                )
            ],
        )
        done = dict(frame, choices=[dict(index=0, delta={}, finish_reason="stop")])
        return web.Response(
            text="data: "
            + json.dumps(frame)
            + "\n\ndata: "
            + json.dumps(done)
            + "\n\ndata: [DONE]\n\n",
            content_type="text/event-stream",
        )

    app = web.Application()
    app.router.add_post("/v1/chat/completions", inference)
    async with TestServer(app) as provider:

        class Catalog:
            async def resolve(self, model_ref, execution):
                settings = json.loads(config_path.read_text())
                assert settings["model"] == model_ref
                secret = await credentials.resolve(
                    settings["credential_ref"], execution
                )
                return NativeProvider(
                    model_ref, api_key=secret, base_url=str(provider.make_url("/v1"))
                )

        default = NativeProvider(
            "openai:fixture",
            api_key="unused-default",
            base_url=str(provider.make_url("/v1")),
        )
        agent = Agent(
            name="agent", model=default, config=json.loads(config_path.read_text())
        )
        executor = AgentExecutor(agent)
        runtime = Runtime(
            RuntimeSettings("agent"),
            RuntimeServices(
                MongoRuntimeStore(databases[0], agent_id="agent"),
                executor,
                Policy(),
                registry=ServiceRegistry(
                    {ModelCatalog: Catalog(), CredentialResolver: credentials}
                ),
            ),
            modules=(executor,),
        )
        await runtime.start()
        try:
            request = RunRequest(
                "native", ctx.session_id, "native", "Test", model_ref="openai:fixture"
            )
            await runtime.submit(request, ctx)
            finished = await asyncio.wait_for(runtime.wait(request.run_id, ctx), 10)
            assert (
                finished.status == "success"
                and finished.output == "Host-owned catalog works"
            ), (finished.output, captured)
            assert captured == [("Bearer fixture-provider-key", "fixture")]
            admitted = await runtime.accepted_request(request.run_id, ctx)
            assert "fixture-provider-key" not in repr(admitted)
        finally:
            await runtime.close()


async def test_unbounded_json_in_tool_intents_results_and_replay(databases):
    value = {"counter": (1 << 64) - 1, "map": {"$schema": "value", "one.two": 1}}
    ctx = context()
    store = MongoRuntimeStore(databases[0], agent_id="agent")
    ref = SessionRef("host", ctx.tenant_id, ctx.agent_id, ctx.session_id)
    await store.start()
    try:
        request = RunRequest(
            "wide-json", ctx.session_id, "wide-key", "JSON", attachments=(value,)
        )
        await store.accept(request, ctx)
        assert (await store.accepted_request(request.run_id)).request.attachments == (
            value,
        )
        await store.transition(request.run_id, "running")
        await store.begin_tool(
            request.run_id, "saved", {"provider_call_id": "original"}, value
        )
        await store.finish_tool(request.run_id, "saved", result=value)
        from pymongo.errors import DocumentTooLarge, WriteError

        await store.begin_tool(request.run_id, "oversized", {"name": "fixture"}, {})
        with pytest.raises((DocumentTooLarge, WriteError)):
            await store.finish_tool(
                request.run_id, "oversized", result="x" * (16 << 20)
            )
        missed = await store.read_tool_invocation(ref, "oversized", ctx)
        assert missed["status"] == "error" and missed["error"]["effects"] == "unknown"
        await store.append_event(
            request.run_id, "run.stream", {"kind": "done", "final_answer": value}
        )
        await store.transition(request.run_id, "success", output=value)
        invocation = await store.read_tool_invocation(ref, "original", ctx)
        assert invocation["result"] == value and invocation["arguments"] == value
        assert (await store.get(request.run_id)).output == value
        assert await store.final_answer_for_run(request.run_id) == value
        events = await store.events(request.run_id)
        assert (
            next(item for item in events if item.kind == "tool.completed").payload[
                "result"
            ]
            == value
        )
    finally:
        await store.close()


async def test_search_cursor_exposes_only_published_sessions(databases):
    class Executor:
        async def execute(self, request, ctx, runtime):
            return request.input

    policy = Policy()
    store = MongoRuntimeStore(databases[0], agent_id="agent")
    runtime = Runtime(
        RuntimeSettings("agent"),
        RuntimeServices(store, Executor(), policy),
        profile=RuntimeProfile(1, {"sessions": ModuleConfig()}),
        module_catalog=ModuleCatalog((sessions_module,)),
    )
    await runtime.start()
    try:
        for session in ("old", "visible", "hidden"):
            ctx = context(session=session)
            request = RunRequest(session, session, session, "Searchable")
            await runtime.submit(request, ctx)
            await runtime.wait(request.run_id, ctx)
        policy.denied_sessions = {"hidden"}
        service = runtime.service("sessions.service")
        page = await service.search(context(), query="Searchable", limit=1)
        assert [row["session_id"] for row in page["sessions"]] == ["visible"]
        from openagent_storage_mongodb.db import decode_cursor

        assert decode_cursor(page["next_cursor"], int, str)[1] == "visible"
        tail = await service.search(
            context(), query="Searchable", limit=1, cursor=page["next_cursor"]
        )
        assert [row["session_id"] for row in tail["sessions"]] == ["old"]
        assert tail["next_cursor"] is None
        policy.denied_sessions.add("old")
        assert (await service.search(context(), query="Searchable", limit=1))[
            "next_cursor"
        ] is None
    finally:
        await runtime.close()


async def test_admission_ack_loss_reconciles_exact_attempt_or_retires(
    databases, monkeypatch
):
    from pymongo.errors import ConnectionFailure

    db, _ = databases
    ctx = context()
    first, replacement = (MongoRuntimeStore(db, agent_id="agent") for _ in range(2))
    await asyncio.gather(first.start(), replacement.start())
    transaction = first.transact

    async def committed_then_disconnected(operation):
        await transaction(operation)
        raise ConnectionFailure("Lost reply after committing")

    try:
        request = RunRequest("lost-ack", ctx.session_id, "lost-ack", "Hello")
        with monkeypatch.context() as fault:
            fault.setattr(first, "transact", committed_then_disconnected)
            record, created = await first.accept(request, ctx)
        assert created and record.status == "queued"
        assert not (await first.accept(request, ctx))[1]
        await first.transition(request.run_id, "running")
        await first.transition(request.run_id, "success", output="Hello")

        async def inconclusive(*args):
            return None

        uncertain = replace(request, run_id="uncertain", idempotency_key="uncertain")
        with monkeypatch.context() as fault:
            fault.setattr(first, "transact", committed_then_disconnected)
            fault.setattr(first, "_reconcile_admission", inconclusive)
            with pytest.raises(ConnectionFailure):
                await first.accept(uncertain, ctx)
        assert not await first.worker_lease_ready()
        await replacement.recover()
        withdrawn = await replacement.get(uncertain.run_id)
        assert withdrawn.status == "cancelled" and withdrawn.output["retry_allowed"]
        assert await replacement.readmit_withdrawn(
            uncertain.run_id, uncertain.fingerprint(ctx)
        )
        assert not await replacement.readmit_withdrawn(
            uncertain.run_id, uncertain.fingerprint(ctx)
        )
    finally:
        await asyncio.gather(first.close(), replacement.close())
