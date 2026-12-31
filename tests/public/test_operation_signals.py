"""Persistent events and parallel stages: interrupt, restart, deliver twice, never write twice."""
import asyncio
import json
import os
import unittest
from contextlib import asynccontextmanager
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

from aiohttp.test_utils import TestServer

from openagent_core import (
    CapabilityCatalog, ExecutionContext, FunctionSource, PrincipalRef, RunRequest, Runtime, RuntimeServices,
    RuntimeSettings, ToolDefinition,
)
from openagent_core.durable_operations import DurableOperationPolicy, DurableOperationRunner, OperationGrant
from openagent_core.engine import AgentExecutor
from openagent_core.operations import (
    CompleteOperation, OperationInvocation, OperationPending, ParallelSteps, SignalStep, StagedOperation, ToolStep,
)
from openagent_gateway import create_app
from openagent_sdk import RunClient, RunHTTPError
from openagent_storage_sqlite import SqliteRuntimeStore

APPROVAL = {"type": "object", "required": ["approved"], "properties": {"approved": {"type": "boolean"}},
            "additionalProperties": False}
OWNER = PrincipalRef("host-a", "tenant-a", "owner-a")
READER = PrincipalRef("host-a", "tenant-a", "reader-a")


class Policy:
    async def authorize(self, context, action, resource, *, audience=()):
        if action == "operation.signal" and context.initiator == READER:
            return False
        return context.authority.subject_id == "owner-a"


class Grants:
    def __init__(self):
        self.revoked = False

    async def capture(self, request, context, **binding):
        return OperationGrant("grant-" + request.run_id, binding["expires_at"])

    async def validate(self, context):
        return not self.revoked and bool(context.deferred and context.delegation_id)


class OperationSignals(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        temporary = TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.path = Path(temporary.name)
        self.context = ExecutionContext(OWNER, OWNER, OWNER, "session-a", "agent-a", (OWNER,))
        self.grants, self.clock = Grants(), None
        self.writes, self.effects, self.behavior = [], {}, {}

    def make_store(self):
        return SqliteRuntimeStore(self.path / "state.sqlite")

    async def runtime(self, next_step, *, signals=None, policy=None, revision=None):
        async def write(args, context):
            """An idempotent destination: the key, not the caller, decides whether a write is new."""
            behavior = self.behavior.get(args["name"])
            self.writes.append(args["name"])
            self.effects.setdefault(args["key"], args["name"])
            if behavior is not None:
                await behavior()
            return {"id": args["name"]}

        source = FunctionSource((ToolDefinition("write", "write", {}),), {"write": write})
        authorizer = Policy()
        catalog = CapabilityCatalog(authorizer)
        catalog.register("records", source, source, target_label="Records")
        definitions = (StagedOperation("process", 1, next_step, signals=signals or {"approval": APPROVAL}),)

        def select(request, context):
            data = json.loads(request.input)
            return OperationInvocation("process", inputs=data) if data.get("produce") else None

        agent = SimpleNamespace(config={}, capability_pool=None, initialize=AsyncMock(), shutdown=AsyncMock())
        executor = AgentExecutor(agent, operations=definitions, resolve_operation=select)
        runner = DurableOperationRunner(operations=definitions, resolve_operation=select, delegation=self.grants,
                                        policy=policy, poll_seconds=.01, **({"now": self.clock} if self.clock else {}))
        store = self.make_store()
        runtime = Runtime(RuntimeSettings("agent-a", self.path),
                          RuntimeServices(store, executor, authorizer, catalog, delegations=self.grants),
                          modules=(executor, runner))
        await runtime.start()
        self.addAsyncCleanup(runtime.close)
        return runtime, runner

    def request(self):
        return RunRequest("run-a", "session-a", "operation-a", json.dumps({"produce": True}))

    @staticmethod
    def write(state, name, *, idempotent=True):
        return ToolStep(name, "records", "write", {"name": name, "key": state.idempotency_key(name)}, idempotent=idempotent)

    async def until(self, check, *, timeout=8):
        async with asyncio.timeout(timeout):
            while True:
                found = await check()
                if found:
                    return found
                await asyncio.sleep(.01)

    async def finished(self, runner):
        async def terminal():
            record = await runner.get_run("run-a", self.context)
            return record if record.terminal else None
        return await self.until(terminal)

    async def parked(self, runtime, runner):
        async def check():
            row = await runtime.services.store.durable_operation("run-a")
            record = await runtime.services.store.get(row["current_run_id"])
            return record if record.terminal and runner._parked(record) else None
        return await self.until(check)

    def approval_flow(self, state):
        if "draft" not in state.results:
            return self.write(state, "draft")
        if "approval" not in state.results:
            return SignalStep("approval", timeout_seconds=600)
        answer = state.results["approval"]
        if answer["status"] == "expired":
            return CompleteOperation("No decision arrived")
        if not answer["value"]["approved"]:
            return CompleteOperation("Rejected")
        if "publish" not in state.results:
            return self.write(state, "publish")
        return CompleteOperation("Published")

    async def test_restart_after_the_first_write_and_the_same_event_twice(self):
        runtime, runner = await self.runtime(self.approval_flow)
        await runner.submit(self.request(), self.context)
        record = await self.parked(runtime, runner)
        self.assertEqual((record.status, record.output["reason"]), ("timed_out", "operation_parked"))
        self.assertEqual((await runner.get_run("run-a", self.context)).status, "running")
        self.assertFalse(runtime._tasks)  # nothing is held while waiting
        await runtime.close()

        runtime, runner = await self.runtime(self.approval_flow)
        first, second = await asyncio.gather(*(
            runner.signal("run-a", "approval", {"approved": True}, self.context) for _ in range(2)))
        self.assertEqual(sorted([first.status, second.status]), ["delivered", "duplicate"])
        result = await self.finished(runner)
        self.assertEqual((result.status, result.output, result.segment), ("success", "Published", 1))
        self.assertEqual(self.writes, ["draft", "publish"])
        late = await runner.signal("run-a", "approval", {"approved": True}, self.context)
        self.assertEqual(late.status, "duplicate")
        other = await runner.signal("run-a", "approval", {"approved": False}, self.context)
        self.assertEqual(other.status, "conflict")
        self.assertEqual(self.writes, ["draft", "publish"])

    async def test_event_arriving_before_the_wait_is_kept(self):
        writing, release = asyncio.Event(), asyncio.Event()

        async def hold():
            writing.set()
            await release.wait()

        self.behavior["draft"] = hold
        _, runner = await self.runtime(self.approval_flow)
        await runner.submit(self.request(), self.context)
        await asyncio.wait_for(writing.wait(), 5)
        outcome = await runner.signal("run-a", "approval", {"approved": True}, self.context)
        self.assertEqual(outcome.status, "delivered")
        release.set()
        result = await self.finished(runner)
        self.assertEqual((result.output, result.segment), ("Published", 0))

    async def test_event_between_the_last_check_and_the_park_still_wakes(self):
        runtime, runner = await self.runtime(self.approval_flow)
        store, read = runtime.services.store, runtime.services.store.operation_signals
        outcomes = []

        async def raced(origin):
            seen = await read(origin)
            if not outcomes:
                outcomes.append(None)
                outcomes[0] = (await runner.signal("run-a", "approval", {"approved": True}, self.context)).status
            return seen  # the wait still believes that nothing has arrived

        store.operation_signals = raced
        await runner.submit(self.request(), self.context)
        result = await self.finished(runner)
        self.assertEqual((outcomes, result.output, result.segment), (["delivered"], "Published", 1))
        self.assertEqual(self.writes, ["draft", "publish"])

    async def test_undeclared_invalid_and_unauthorized_events_change_nothing(self):
        runtime, runner = await self.runtime(self.approval_flow)
        await runner.submit(self.request(), self.context)
        await self.parked(runtime, runner)
        for key, value, status in (("other", {}, "not_found"), ("approval", {"approved": "yes"}, "invalid"),
                                   ("approval", None, "invalid"), ("approval", {"approved": float("nan")}, "invalid")):
            self.assertEqual((await runner.signal("run-a", key, value, self.context)).status, status)
        reader = ExecutionContext(READER, READER, OWNER, "session-a", "agent-a", (OWNER,))
        with self.assertRaises(PermissionError):
            await runner.signal("run-a", "approval", {"approved": True}, reader)
        self.assertEqual(await runtime.services.store.operation_signals("run-a"), {})
        with self.assertRaises(LookupError):
            await runner.signal("run-missing", "approval", {"approved": True}, self.context)

    async def test_revocation_during_the_wait_wins_over_a_delivered_event(self):
        runtime, runner = await self.runtime(self.approval_flow)
        await runner.submit(self.request(), self.context)
        await self.parked(runtime, runner)
        self.grants.revoked = True
        self.assertEqual((await runner.signal("run-a", "approval", {"approved": True}, self.context)).status, "delivered")
        result = await self.finished(runner)
        self.assertEqual((result.status, result.output["reason"]), ("failed", "operation_revoked"))
        self.assertEqual(self.writes, ["draft"])

    async def test_cancelled_operation_refuses_its_event(self):
        runtime, runner = await self.runtime(self.approval_flow)
        await runner.submit(self.request(), self.context)
        await self.parked(runtime, runner)
        await runner.cancel("run-a", self.context)
        self.assertEqual((await runner.signal("run-a", "approval", {"approved": True}, self.context)).status, "closed")
        self.assertEqual(self.writes, ["draft"])

    async def queued(self, runtime, segment):
        async def check():
            row = await runtime.services.store.durable_operation("run-a")
            return row and row["segment"] == segment and (
                await runtime.services.store.get(row["current_run_id"])).status == "queued"
        return await self.until(check)

    async def test_close_before_an_admitted_segment_starts_loses_nothing(self):
        # The session is busy, so each segment is admitted and waits for its turn.
        runtime, runner = await self.runtime(self.approval_flow)
        async with runtime._hold_session(self.context):
            await runner.submit(self.request(), self.context)
            await self.queued(runtime, 0)
            await runtime.close()
        self.assertEqual(self.writes, [])
        runtime, runner = await self.runtime(self.approval_flow)
        await self.parked(runtime, runner)
        async with runtime._hold_session(self.context):
            await runner.signal("run-a", "approval", {"approved": True}, self.context)
            await self.queued(runtime, 1)
            await runtime.close()
        self.assertEqual(self.writes, ["draft"])
        runtime, runner = await self.runtime(self.approval_flow)
        result = await self.finished(runner)
        # The segment kept its identity, so the interruption used no segment of the policy.
        self.assertEqual((result.status, result.output, result.segment), ("success", "Published", 1))
        self.assertEqual(self.writes, ["draft", "publish"])
        kinds = [event.kind for event in (await runner.events_page("run-a", 0, self.context)).events]
        self.assertNotIn("run.cancelled", kinds)
        self.assertEqual(kinds.count("run.operation.segment.cancelled"), 2)

    async def test_a_cancelled_segment_that_never_started_stays_cancelled(self):
        runtime, runner = await self.runtime(self.approval_flow)
        async with runtime._hold_session(self.context):
            await runner.submit(self.request(), self.context)
            await self.queued(runtime, 0)
            await runner.cancel("run-a", self.context)
            await runtime.close()
        runtime, runner = await self.runtime(self.approval_flow)
        await asyncio.sleep(.1)
        self.assertEqual((await runner.get_run("run-a", self.context)).status, "cancelled")
        self.assertEqual(self.writes, [])

    async def test_deadline_is_fixed_and_a_late_event_is_refused(self):
        moment = [1_900_000_000.0]
        self.clock = lambda: moment[0]
        runtime, runner = await self.runtime(self.approval_flow)
        await runner.submit(self.request(), self.context)
        record = await self.parked(runtime, runner)
        self.assertEqual(record.output["signals"], {"approval": moment[0] + 600})
        await runtime.close()
        moment[0] += 300
        runtime, runner = await self.runtime(self.approval_flow)
        moment[0] += 300
        self.assertEqual((await runner.signal("run-a", "approval", {"approved": True}, self.context)).status, "closed")
        # The runner may sleep on real time. A restart makes it read the moved clock.
        await runtime.close()
        runtime, runner = await self.runtime(self.approval_flow)
        result = await self.finished(runner)
        self.assertEqual((result.status, result.output), ("success", "No decision arrived"))
        self.assertEqual((await runner.signal("run-a", "approval", {"approved": True}, self.context)).status, "closed")
        self.assertEqual(self.writes, ["draft"])

    async def test_operation_lifetime_ends_the_wait(self):
        moment = [1_900_000_000.0]
        self.clock = lambda: moment[0]
        policy = DurableOperationPolicy(lifetime_seconds=60)
        runtime, runner = await self.runtime(self.approval_flow, policy=policy)
        await runner.submit(self.request(), self.context)
        await self.parked(runtime, runner)
        moment[0] += 61
        self.assertEqual((await runner.signal("run-a", "approval", {"approved": True}, self.context)).status, "closed")
        await runtime.close()
        runtime, runner = await self.runtime(self.approval_flow, policy=policy)
        result = await self.finished(runner)
        self.assertEqual((result.status, result.output["reason"]), ("failed", "operation_expired"))

    async def test_several_approvals_use_one_wait(self):
        def flow(state):
            names = ("legal", "finance", "security")
            if any(name not in state.results for name in names):
                return ParallelSteps(tuple(SignalStep(name, timeout_seconds=600) for name in names))
            return CompleteOperation("All approved")

        runtime, runner = await self.runtime(flow, signals=dict.fromkeys(("legal", "finance", "security"), APPROVAL))
        await runner.submit(self.request(), self.context)
        await self.parked(runtime, runner)
        for name in ("security", "legal"):
            await runner.signal("run-a", name, {"approved": True}, self.context)
            await runner.tick()
            self.assertEqual((await runner.get_run("run-a", self.context)).segment, 0)
        await runner.signal("run-a", "finance", {"approved": True}, self.context)
        result = await self.finished(runner)
        self.assertEqual((result.output, result.segment), ("All approved", 1))

    def group_flow(self, names, *, idempotent=True, limit=4):
        def flow(state):
            if any(name not in state.results for name in names):
                return ParallelSteps(tuple(self.write(state, name, idempotent=idempotent) for name in names), limit)
            return CompleteOperation(",".join(state.results[name]["id"] for name in names))
        return flow

    async def test_interrupted_group_repeats_only_the_unfinished_child(self):
        waiting = asyncio.Event()

        async def hang():
            waiting.set()
            await asyncio.Future()

        self.behavior["b"] = hang
        flow = self.group_flow(("a", "b", "c"))
        runtime, runner = await self.runtime(flow)
        await runner.submit(self.request(), self.context)
        await asyncio.wait_for(waiting.wait(), 5)

        async def others_done():
            events = await runtime.services.store.operation_events("run-a")
            return {e.payload["key"] for e in events if e.kind.endswith("completed")} == {"a", "c"}
        await self.until(others_done)
        await runtime.close()

        self.behavior.clear()
        _, runner = await self.runtime(flow)
        result = await self.finished(runner)
        self.assertEqual((result.status, result.output), ("success", "a,b,c"))
        self.assertEqual({name: self.writes.count(name) for name in "abc"}, {"a": 1, "b": 2, "c": 1})
        # The repeated call used the same domain key, so the destination saw one effect.
        self.assertEqual(sorted(self.effects.values()), ["a", "b", "c"])

    async def test_uncertain_child_stops_the_group_before_any_new_effect(self):
        waiting = asyncio.Event()

        async def hang():
            waiting.set()
            await asyncio.Future()

        self.behavior["a"] = hang
        flow = self.group_flow(("a", "b"), idempotent=False, limit=1)
        runtime, runner = await self.runtime(flow)
        await runner.submit(self.request(), self.context)
        await asyncio.wait_for(waiting.wait(), 5)
        await runtime.close()
        self.behavior.clear()
        _, runner = await self.runtime(flow)
        self.assertEqual((await self.finished(runner)).status, "failed")
        self.assertEqual(self.writes, ["a"])

    async def test_failed_child_keeps_finished_siblings_and_recovers_once(self):
        fail = [True]

        async def broken():
            if fail[0]:
                raise ValueError("unavailable")

        async def slow():
            await asyncio.sleep(.2)

        self.behavior.update(b=broken, a=slow)
        _, runner = await self.runtime(self.group_flow(("a", "b")))
        await runner.submit(self.request(), self.context)
        self.assertEqual((await self.finished(runner)).status, "failed")
        fail[0] = False
        await runner.resume("run-a", self.context, idempotency_key="recover-a")
        result = await self.finished(runner)
        self.assertEqual((result.status, result.output), ("success", "a,b"))
        self.assertEqual({name: self.writes.count(name) for name in "ab"}, {"a": 1, "b": 2})

    async def test_group_obeys_its_parallel_limit_and_pending_children_continue(self):
        active, peak, pending = 0, 0, [True]

        async def track():
            nonlocal active, peak
            active += 1
            peak = max(peak, active)
            await asyncio.sleep(.03)
            active -= 1

        async def not_ready():
            if pending.pop() if pending else False:
                raise OperationPending(retry_after_seconds=.1)

        names = tuple("abcdef")
        self.behavior.update(dict.fromkeys(names[:-1], track), f=not_ready)
        _, runner = await self.runtime(self.group_flow(names, limit=2))
        await runner.submit(self.request(), self.context)
        result = await self.finished(runner)
        self.assertEqual((result.output, result.segment), (",".join(names), 1))
        self.assertEqual(peak, 2)
        self.assertEqual([self.writes.count(name) for name in names], [1, 1, 1, 1, 1, 2])

    async def test_http_and_sdk_delivery(self):
        runtime, runner = await self.runtime(self.approval_flow)

        @asynccontextmanager
        async def resolve(request, action, run_id, session_id):
            seen.append(action)
            if request.headers.get("Authorization") != "Bearer owner":
                raise PermissionError
            yield self.context

        seen = []
        server = TestServer(create_app(runtime, resolve, durable_operations=runner, manage_lifecycle=False))
        await server.start_server()
        self.addAsyncCleanup(server.close)
        url = str(server.make_url("")).rstrip("/")
        client = RunClient(url, lambda: {"Authorization": "Bearer owner"})
        await client.submit(self.request())
        await self.parked(runtime, runner)
        for key, value, status in (("other", 1, "not_found"), ("approval", {}, "invalid"),
                                   ("approval", {"approved": True}, "delivered"),
                                   ("approval", {"approved": True}, "duplicate")):
            seen.clear()
            outcome = await client.signal("run-a", "session-a", key, value)
            self.assertEqual((outcome.run_id, outcome.key, outcome.status), ("run-a", key, status))
            self.assertEqual(seen, ["operation.signal"])
        self.assertEqual((await self.finished(runner)).output, "Published")
        kinds = [event.kind for event in await client.events("run-a")]
        self.assertEqual(kinds.count("run.operation.signal"), 1)
        for bad, session, status in ((RunClient(url, lambda: {}), "session-a", 403), (client, "session-b", 403)):
            with self.assertRaises(RunHTTPError) as denied:
                await bad.signal("run-a", session, "approval", {"approved": True})
            self.assertEqual(denied.exception.status, status)

    def test_invalid_definitions_are_refused(self):
        step = SignalStep("a")
        for steps, limit in (((), 1), ((step, step), 1), ((step,), 0), ((step,), 9), ((CompleteOperation("x"),), 1),
                             (tuple(SignalStep(str(i)) for i in range(17)), 1)):
            with self.assertRaises((ValueError, TypeError)):
                ParallelSteps(steps, limit)
        with self.assertRaises(ValueError):
            StagedOperation("process", 1, lambda state: None, signals={"bad key": {}})


@unittest.skipUnless(os.environ.get("OPENAGENT_TEST_POSTGRES_DSN"), "requires disposable PostgreSQL")
class PostgresOperationSignals(OperationSignals):
    async def asyncSetUp(self):
        await super().asyncSetUp()
        self.schema = "oa_signals_" + uuid4().hex

    def make_store(self):
        from openagent_storage_postgres import PostgresRuntimeStore

        return PostgresRuntimeStore(os.environ["OPENAGENT_TEST_POSTGRES_DSN"], agent_id="agent-a", schema=self.schema)


if __name__ == "__main__":
    unittest.main()
