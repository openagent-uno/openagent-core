"""Real PostgreSQL checks. The DSN must point to a disposable test database."""

import asyncio
from contextlib import asynccontextmanager
import os
from uuid import uuid4

import pytest
from aiohttp.test_utils import TestClient, TestServer

pytestmark = pytest.mark.asyncio


@pytest.fixture
def pg():
    dsn = os.environ.get("OPENAGENT_TEST_POSTGRES_DSN")
    if not dsn:
        pytest.skip("OPENAGENT_TEST_POSTGRES_DSN is not configured")
    from openagent_storage_postgres import PostgresRuntimeStore

    schema = "oa_test_" + uuid4().hex
    return lambda: PostgresRuntimeStore(dsn, agent_id="agent", schema=schema, lease_seconds=6)


class Policy:
    def __init__(self):
        self.denied = set()

    async def authorize(self, context, action, resource, *, audience=()):
        return action not in self.denied and context.tenant_id == resource.tenant_id


class Executor:
    def __init__(self):
        self.started = asyncio.Queue()
        self.release = asyncio.Event()

    async def execute(self, request, context, runtime):
        await self.started.put(request.run_id)
        if request.input == "hold":
            await self.release.wait()
        return request.input


def make_context(user="alice", session="session", tenant="tenant"):
    from openagent_core import PrincipalRef, ExecutionContext

    p = PrincipalRef("local", tenant, user)
    return ExecutionContext(p, p, p, session, "agent", (p,))


def worker(store, executor, policy, tmp_path):
    from openagent_core import Runtime, RuntimeServices, RuntimeSettings

    return Runtime(RuntimeSettings("agent", tmp_path), RuntimeServices(store, executor, policy))


async def test_two_gateways_admission_cancellation_and_revocation(pg, tmp_path):
    from openagent_core.contracts import SessionRef
    from openagent_gateway import create_app

    a, b = pg(), pg()
    first, second = Executor(), Executor()
    policy = Policy()
    ctx = make_context()

    @asynccontextmanager
    async def resolve(request, action, run_id, session_id):
        yield make_context(
            user=request.headers.get("X-Test-Principal", "alice"),
            session=session_id or ctx.session_id,
        )

    async with TestClient(
        TestServer(create_app(worker(a, first, policy, tmp_path), resolve))
    ) as left:
        async with TestClient(
            TestServer(create_app(worker(b, second, policy, tmp_path), resolve))
        ) as right:
            body = dict(run_id="one", session_id="session", idempotency_key="one", input="hold")
            assert (await left.post("/api/v1/runs", json=body)).status == 202
            assert await asyncio.wait_for(first.started.get(), 2) == "one"
            assert (await right.post("/api/v1/runs", json=body)).status == 202
            assert (
                await right.post("/api/v1/runs", json={**body, "input": "changed"})
            ).status == 409
            assert (
                await right.post(
                    "/api/v1/runs",
                    json={**body, "idempotency_key": "two", "run_id": "two", "input": "after"},
                )
            ).status == 202
            assert (await b.get("one")).status == "running"
            await b.recover()
            assert (await b.get("one")).status == "running"
            assert (await b.get("two")).status == "queued"
            for path in ("/api/v1/runs/one", "/api/v1/runs/one/events"):
                assert (await right.get(path, headers={"X-Test-Principal": "bob"})).status == 403
            denied = await a.list_sessions(make_context("bob"), include_archived=True, limit=10)
            assert denied["sessions"] == []
            with pytest.raises(PermissionError):
                await a.read_session(
                    SessionRef("local", "tenant", "agent", "session"),
                    make_context("bob"),
                    limit=100,
                )
            assert (await right.post("/api/v1/runs/one/cancel", json={})).status == 200
            async with asyncio.timeout(5):
                while (await a.get("one")).status != "cancelled":
                    await asyncio.sleep(0.025)
                while (await a.get("two")).status != "success":
                    await asyncio.sleep(0.025)
            assert await second.started.get() == "two"
            assert second.started.empty()
            page = await a.read_session(
                SessionRef("local", "tenant", "agent", "session"), ctx, limit=10
            )
            assert [m["text"] for m in page["messages"]] == ["hold", "after", "after"]
            assert len({m["id"] for m in page["messages"]}) == 3
            events = await b.event_window("two", 0, 2)
            assert len(events) == 2
            assert (await b.event_window("two", events[-1].cursor, 2))[0].cursor > events[-1].cursor
            # Revoke between provider start and publication, with both gateways live.
            assert (
                await left.post(
                    "/api/v1/runs", json={**body, "idempotency_key": "three", "run_id": "three"}
                )
            ).status == 202
            assert await asyncio.wait_for(first.started.get(), 2) == "three"
            policy.denied.add("run.publish")
            first.release.set()
            async with asyncio.timeout(4):
                while (await a.get("three")).status != "failed":
                    await asyncio.sleep(0.025)
            assert not any(
                m["role"] == "assistant" and m["run_id"] == "three"
                for m in (
                    await a.read_session(
                        SessionRef("local", "tenant", "agent", "session"), ctx, limit=10
                    )
                )["messages"]
            )
            policy.denied.add("run.replay")
            assert (await right.get("/api/v1/runs/two/events")).status == 403


async def test_expired_owner_preserves_uncertain_effect_and_rejects_stale_writes(pg):
    from openagent_core import RunRequest

    a, b = pg(), pg()
    await a.start()
    await b.start()
    try:
        context = make_context()
        req = RunRequest("r", "session", "key", "hello")
        assert (await a.accept(req, context))[1]
        await a.transition("r", "running")
        await a.begin_tool("r", "tool", {"name": "operation", "source_id": "host"}, {"value": 1})
        # Simulate a paused worker at the authority boundary using the database clock.
        async with b._db() as db:
            await db.execute(
                "UPDATE workers SET expires_at=clock_timestamp() WHERE id=%s", (a._worker,)
            )
        await b.recover()
        observed = await b.get("r")
        assert observed.status == "interrupted" and observed.output["retry_allowed"] is False
        assert (await b.events("r"))[-2].payload["error"]["effects"] == "unknown"
        with pytest.raises(RuntimeError):
            await a.finish_tool("r", "tool", result="late success")
        assert not (await b.accept(req, context))[1]
    finally:
        await a.close()
        await b.close()


async def test_terminated_worker_recovery_unblocks_session(pg, tmp_path):
    import sys
    from openagent_core import RunRequest

    survivor = pg()
    child_code = """
import asyncio, os, sys
from openagent_core import ExecutionContext, PrincipalRef, RunRequest
from openagent_storage_postgres import PostgresRuntimeStore
async def hold():
    store = PostgresRuntimeStore(os.environ['OPENAGENT_TEST_POSTGRES_DSN'], agent_id='agent',
                                schema=sys.argv[1], lease_seconds=3)
    await store.start()
    principal = PrincipalRef('local', 'tenant', 'alice')
    context = ExecutionContext(principal, principal, principal, 'session', 'agent', (principal,))
    await store.accept(RunRequest('gone', 'session', 'gone', 'first'), context)
    await store.transition('gone','running')
    await store.begin_tool('gone', 'effect', {'name':'effect','source_id':'host'}, {})
    print("intent committed", flush=True)
    await asyncio.Event().wait()
asyncio.run(hold())
"""
    child = await asyncio.create_subprocess_exec(
        sys.executable,
        "-c",
        child_code,
        survivor.schema,
        env={**os.environ, "PYTHONPATH": os.pathsep.join(sys.path)},
        stdout=asyncio.subprocess.PIPE,
    )
    try:
        assert await asyncio.wait_for(child.stdout.readline(), 10) == b"intent committed\n"
        next_executor = Executor()
        runtime = worker(survivor, next_executor, Policy(), tmp_path)
        await runtime.start()
        try:
            await runtime.submit(RunRequest("next", "session", "next", "second"), make_context())
            assert (await survivor.get("gone")).status == "running"
            assert (await survivor.get("next")).status == "queued"
            child.kill()
            await child.wait()
            observed = await asyncio.wait_for(runtime.wait("next", make_context()), 10)
            assert observed.output == "second"
            assert (await runtime.get_run("gone", make_context())).status == "interrupted"
            assert (await survivor.events("gone"))[-2].payload["error"]["effects"] == "unknown"
            assert await next_executor.started.get() == "next"
            assert next_executor.started.empty()
        finally:
            await runtime.close()
    finally:
        if child.returncode is None:
            child.kill()
            await child.wait()


async def test_pre_admission_cancellation_is_principal_scoped(pg, tmp_path):
    from openagent_core import RunRequest
    from openagent_core.contracts import IdempotencyConflict

    store = pg()
    runtime = worker(store, Executor(), Policy(), tmp_path)
    await runtime.start()
    try:
        assert (await runtime.cancel("reserved", make_context(), reserve=True)).cancel_requested
        with pytest.raises(PermissionError):
            await runtime.get_run("reserved", make_context("bob"))
        request = RunRequest("reserved", "session", "key", "hello")
        with pytest.raises(IdempotencyConflict):
            await runtime.submit(request, make_context("bob"))
        assert (await runtime.submit(request, make_context())).status == "cancelled"
    finally:
        await runtime.close()


async def test_middle_cancellation_relinks_the_queue_and_preserves_order(pg, tmp_path):
    from openagent_core import RunRequest

    first, second = Executor(), Executor()
    a = worker(pg(), first, Policy(), tmp_path)
    b = worker(pg(), second, Policy(), tmp_path)
    ctx = make_context()
    await asyncio.gather(a.start(), b.start())
    try:
        for owner, ident, payload in ((a, "head", "hold"), (b, "middle", "skip"), (a, "tail", "end")):
            await owner.submit(RunRequest(ident, ctx.session_id, ident, payload), ctx)
        assert await asyncio.wait_for(first.started.get(), 2) == "head"
        await a.cancel("middle", ctx)
        assert (await asyncio.wait_for(a.wait("middle", ctx), 2)).status == "cancelled"
        assert (await b.get_run("tail", ctx)).status == "queued"
        first.release.set()
        assert await asyncio.wait_for(first.started.get(), 2) == "tail"
        assert (await b.wait("tail", ctx)).status == "success"
        assert second.started.empty()
        events = await b.events("tail", 0, ctx)
        assert [e.kind for e in events].count("run.profile") == 1
    finally:
        first.release.set()
        await asyncio.gather(a.close(), b.close())

async def test_nonadmission_fence_and_visible_receipt_across_probe_races(pg, tmp_path):
    from openagent_core import RunAdmissionReadiness
    from openagent_gateway import create_app

    @asynccontextmanager
    async def resolve(request, action, run_id, session_id):
        yield make_context(user=request.headers.get("X-Test-Principal", "alice"), session=session_id or "session")

    class Probe:
        async def retry_after(self, request, context):
            await entered.put(request.run_id)
            return await answers.get()

    entered, answers = asyncio.Queue(), asyncio.Queue()
    first, second = Executor(), Executor()
    slow = worker(pg(), first, Policy(), tmp_path)
    fast = worker(pg(), second, Policy(), tmp_path)
    slow.services.registry.bind(RunAdmissionReadiness, Probe())
    base = "/api/v1/runs"
    async with TestClient(TestServer(create_app(slow, resolve))) as left, TestClient(TestServer(create_app(fast, resolve))) as right:
        for ident, fence_first in (("expired", True), ("admitted", False)):
            body = dict(run_id=ident, session_id="session", idempotency_key=ident, input="hold")
            checking = asyncio.create_task(left.post(base, json={**body, "admission_policy":"defer-unready"}))
            assert await asyncio.wait_for(entered.get(), 3) == ident
            if fence_first:
                receipt = await right.post(f"{base}/{ident}/cancel-unadmitted", json={"session_id":"session"})
                assert receipt.status == 200 and (await receipt.json())["request_digest"] == ""
            else:
                assert (await right.post(base, json=body)).status == 202
                assert await asyncio.wait_for(second.started.get(), 3) == ident
                receipt = await left.post(f"{base}/{ident}/cancel-unadmitted", json={"session_id":"session"})
                assert receipt.status == 200 and (await receipt.json())["status"] == "running"
            await answers.put(15)
            resulting = await checking
            assert resulting.status == 202
            assert (await resulting.json())["status"] == ("cancelled" if fence_first else "running")
            assert first.started.empty()
        second.release.set()
        for _ in range(200):
            if (await fast.get_run("admitted", make_context())).terminal:
                break
            await asyncio.sleep(.01)
        result = await left.get(base + "/admitted")
        assert (await result.json())["output"] == "hold"
        assert second.started.empty()
        denied = await left.get(base + "/admitted", headers={"X-Test-Principal": "foreign"})
        assert denied.status == 403


async def test_idle_worker_renews_while_run_reconciliation_is_blocked(pg):
    from openagent_core import RunRequest

    store = pg()
    store.lease_seconds = 3
    await store.start()
    try:
        async with store._db() as blocker:
            await blocker.execute("LOCK TABLE runs IN ACCESS EXCLUSIVE MODE")
            async with store._db() as db:
                original = (await (await db.execute(
                    "SELECT expires_at FROM workers WHERE id=%s", (store._worker,)
                )).fetchone())["expires_at"]
            # Cross the original database deadline with no admitted work.
            await asyncio.sleep(4)
            async with store._db() as db:
                renewed = await (await db.execute(
                    "SELECT expires_at > %s AND expires_at > clock_timestamp() AS live "
                    "FROM workers WHERE id=%s", (original, store._worker)
                )).fetchone()
            assert renewed and renewed["live"]
        assert (await store.accept(RunRequest("new", "session", "key", "hello"), make_context()))[1]
    finally:
        await store.close()


async def test_lost_worker_health_pre_admission_and_replacement_over_http(pg, tmp_path):
    from openagent_core import RunAdmissionReadiness, RunRequest, WorkerLeaseExpired
    from openagent_gateway import create_app
    from openagent_storage_postgres.serving import PostgresServingGeneration

    @asynccontextmanager
    async def resolve(request, action, run_id, session_id):
        yield make_context(session=session_id or "session")

    class Ready:
        async def retry_after(self, request, context):
            return None

    class UncertainEffect:
        def __init__(self):
            self.started, self.cancelled = asyncio.Event(), asyncio.Event()

        async def execute(self, request, context, runtime):
            await runtime.services.store.begin_tool(request.run_id, "effect", {"name":"delivery", "source_id":"host"}, {})
            self.started.set()
            try:
                await asyncio.Event().wait()
            finally:
                self.cancelled.set()

    a, b = pg(), pg()
    old_executor = UncertainEffect()
    stale = worker(a, old_executor, Policy(), tmp_path)
    fresh_executor = Executor()
    fresh = worker(b, fresh_executor, Policy(), tmp_path)
    for runtime in (stale, fresh):
        runtime.services.registry.bind(RunAdmissionReadiness, Ready())
    gate = PostgresServingGeneration(a, deployment="fixture", generation=1, binding_sha256="a" * 64)
    await gate.open()
    base = "/api/v1/runs"
    body = dict(run_id="new", session_id="session", idempotency_key="new-key", input="hello")
    try:
        async with TestClient(TestServer(create_app(stale, resolve, serving_generation=gate, worker_health=True))) as left:
            await gate.install()
            ctx = make_context()
            assert await a.worker_lease_ready()
            assert (await left.get("/health/live")).status == 200
            # A blocked observation is not positive proof of worker loss.
            async with a._db() as db:
                await db.execute("LOCK TABLE workers IN ACCESS EXCLUSIVE MODE")
                ready, live = await asyncio.gather(left.get("/health/ready"), left.get("/health/live"))
                assert (ready.status, live.status) == (503, 200)
                assert await ready.json() == await live.json() == {"worker_lease": "unknown"}
            assert (await left.get("/health/ready")).status == 200
            # A retired deployment may stay alive but cannot receive new traffic.
            async with a._db() as db:
                await db.execute("UPDATE oa_serving_route SET generation=2")
            ready, live = await asyncio.gather(left.get("/health/ready"), left.get("/health/live"))
            assert (ready.status, live.status) == (503, 200)
            assert (await ready.json())["serving_generation"] == "unavailable"
            async with a._db() as db:
                await db.execute("UPDATE oa_serving_route SET generation=1")
            await stale.submit(RunRequest("old", "session", "old-key", "work"), ctx)
            await asyncio.wait_for(old_executor.started.wait(), 3)
            old_task = stale._tasks["old"]
            # Same physical database, a replacement supervisor and an absent
            # worker row. No data plane write may recreate that identity.
            async with a._db() as db:
                await db.execute("DELETE FROM workers WHERE id=%s", (a._worker,))
            async with TestClient(TestServer(create_app(fresh, resolve, worker_health=True))) as right:
                await b.recover()
                await asyncio.wait_for(old_executor.cancelled.wait(), 4)
                await old_task
                assert await b.worker_lease_ready() and not await a.worker_lease_ready()
                for url in ("/health/ready", "/health/live"):
                    response = await left.get(url)
                    assert response.status == 503 and await response.json() == {"worker_lease":"expired"}
                    assert (await right.get(url)).status == 200
                expired = await left.post(base, json=body)
                assert expired.status == 503 and await expired.json() == {"error":"worker_lease_expired"}
                pending = await left.post(base, json={**body, "admission_policy":"defer-unready"})
                assert pending.status == 503 and (await pending.json())["error"] == "run_admission_pending"
                assert await a.get("new") is None
                with pytest.raises(WorkerLeaseExpired):
                    await a.finish_tool("old", "effect", result="late")
                assert (await b.get("old")).status == "interrupted"
                assert (await b.events("old"))[-2].payload["error"]["effects"] == "unknown"
                assert (await right.post(base, json=body)).status == 202
                assert (await fresh.wait("new", ctx)).output == "hello"
                assert (await left.post(base, json={**body, "admission_policy":"defer-unready"})).status == 202
                assert fresh_executor.started.get_nowait() == "new" and fresh_executor.started.empty()
    finally:
        await gate.close()


async def test_heartbeat_waiting_on_a_worker_lock_cannot_revive_an_expired_epoch(pg):
    store = pg()
    await store.start()
    try:
        async with store._db() as db:
            await db.execute("UPDATE workers SET expires_at=clock_timestamp()+interval '2 seconds' WHERE id=%s",
                             (store._worker,))
        async with store._db() as blocker:
            await blocker.execute("SELECT 1 FROM workers WHERE id=%s FOR SHARE", (store._worker,))
            # The heartbeat starts before expiry, but can acquire its write lock
            # only after it. A predicate evaluated before the wait is unsafe.
            await asyncio.sleep(2.4)
        await asyncio.wait_for(asyncio.shield(store._heartbeat), 4)
        assert not await store.worker_lease_ready()
    finally:
        await store.close()


async def test_a_lost_workers_never_started_run_is_withdrawn_and_admitted_again_by_another(pg):
    from openagent_core import RunRequest
    from openagent_core.contracts import WITHDRAWN_BEFORE_START

    a, b = pg(), pg()
    await a.start()
    await b.start()
    try:
        context = make_context()
        started = RunRequest("started", "session", "key-started", "hold")
        waiting = RunRequest("waiting", "session", "key-waiting", "hello")
        assert (await a.accept(started, context))[1]
        await a.transition("started", "running")
        assert (await a.accept(waiting, context))[1]
        assert (await a.get("waiting")).status == "queued"
        async with b._db() as db:
            await db.execute("UPDATE workers SET expires_at=clock_timestamp() WHERE id=%s", (a._worker,))
        await b.recover()
        assert (await b.get("started")).status == "interrupted"
        withdrawn = await b.get("waiting")
        assert (withdrawn.status, withdrawn.output) == ("cancelled", WITHDRAWN_BEFORE_START)
        # Another request under the key: refused; the same request: admitted again, for B.
        assert await b.readmit_withdrawn("waiting", "another digest") is None
        again = await b.readmit_withdrawn("waiting", withdrawn.request_digest)
        assert again is not None and again.status == "queued"
        await b.transition("waiting", "running")
        await b.transition("waiting", "success", output="hello")
        assert (await b.get("waiting")).status == "success"
        # The lost worker is fenced: it never advances it, and it is never admitted twice.
        from openagent_core.contracts import WorkerLeaseExpired
        with pytest.raises(WorkerLeaseExpired):
            await a.transition("waiting", "failed")
        assert (await b.get("waiting")).status == "success"
        assert await b.readmit_withdrawn("waiting", withdrawn.request_digest) is None
        assert (await b.get("started")).status == "interrupted"
    finally:
        await a.close()
        await b.close()
