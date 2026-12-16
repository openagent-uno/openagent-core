"""Exercise the real scheduler, authenticated webhook queue and delegated child runs."""
import asyncio
from contextlib import AsyncExitStack, asynccontextmanager
from pathlib import Path
from tempfile import TemporaryDirectory
import time
import unittest

from openagent_instances import InstancePool


class AutomationIsolationTest(unittest.IsolatedAsyncioTestCase):
    async def test_same_jobs_and_children_survive_worker_replacement(self):
        from openagent_core import ExecutionContext, PrincipalRef, RunRequest
        from openagent_core import Runtime, RuntimeServices, RuntimeSettings
        from openagent_core.administration import ManagementContext
        from openagent_core.automation_runtime import AutomationRuntime
        from openagent_core.engine import MemoryDB
        from openagent_core.event_administration import EventAdministration
        from openagent_core.runtime import current_runtime, runtime_scope
        from openagent_core.webhook_ingress import WebhookIngress, WebhookIngressError
        from openagent_storage_sqlite import SqliteRuntimeStore

        base = Path(self.enterContext(TemporaryDirectory()))
        roots = {"alpha": base / "first", "bravo": base / "second"}
        issued = {}
        children = asyncio.Barrier(2)

        class Host:
            """Host supplies only its identity, policy, firing adapter and deterministic agent."""

            def __init__(self, key):
                self.owner = PrincipalRef("host", key, "owner")
                self.grants = {}

            def context(self, trigger):
                user = self.owner
                return ExecutionContext(user, user, user, trigger, "agent", (user,),
                                        deferred=True, delegation_id=trigger)

            async def authorize(self, context, action, resource, *, audience=()):
                return context.authority == self.owner and resource.tenant_id == self.owner.tenant_id

            async def validate(self, context):
                return context.authority == self.owner and context.delegation_id in {"schedule", "event"}

            async def capture(self, kind, row, context, connection):
                self.grants[kind] = row["id"]

            async def authorized_definition_ids(self, kind):
                return (self.grants[kind],) if kind in self.grants else ()

            async def definition_authorized(self, kind, row):
                return row["id"] == self.grants.get(kind)

            async def run_event(self, *, execute, **kwargs):
                return await execute(**kwargs)

            async def run_task(self, scheduler, row, *, trigger, payload, **kwargs):
                run_id = row.get("_preclaimed_run_id") or await scheduler.db.add_task_run(
                    task_id=row["id"], trigger=trigger, run_id="event-task")
                context = self.context(trigger)
                text = row["prompt"] + "-" + (payload or {}).get("value", "timer")
                request = RunRequest("parent-" + trigger, trigger, trigger, text)
                await self.runtime.execute_operation(request, context, self)
                result = await self.runtime.wait(request.run_id, context)
                await scheduler.db.update_task_run(run_id, status=result.status, output=result.output)

            async def execute(self, request, context, runtime):
                if context.parent_run_id:
                    await asyncio.wait_for(children.wait(), 10)
                    if current_runtime() is not self.runtime or context.author.kind != "agent":
                        raise PermissionError("Lost child binding")
                    return request.input
                name = "child-" + context.session_id
                child = await runtime.spawn(RunRequest(name, name, name, request.input), context, deferred=True)
                return child.output

        @asynccontextmanager
        async def compose(key):
            root = roots[key]
            root.mkdir(exist_ok=True)
            host = Host(key)
            db = MemoryDB(str(root / "definitions.sqlite"))
            services = RuntimeServices(SqliteRuntimeStore(root / "runs.sqlite"), host, host, delegations=host)
            host.runtime = Runtime(RuntimeSettings("agent", root), services)
            async with AsyncExitStack() as stack:
                await db.connect()
                stack.push_async_callback(db.close)
                await host.runtime.start()
                stack.push_async_callback(host.runtime.close)
                stack.enter_context(runtime_scope(host.runtime))
                worker = AutomationRuntime(db, host, host, enabled_domains=("scheduler", "events"))
                await worker.start(host.runtime)
                stack.push_async_callback(worker.close)
                ingress = WebhookIngress(db, definition_authorized=host.definition_authorized,
                                         queue_ready=worker.ready)
                yield host, db, worker, ingress

        async def fire(instance, key):
            host, db, worker, ingress = instance
            with runtime_scope(host.runtime):
                task = await db.add_task("daily", "0 0 * * *", key, next_run=time.time() - 1)
                host.grants["task"] = task
                await worker.drain()
                await worker.settle()
                events = EventAdministration(db, host, capture=host.capture)
                row = await events.write(ManagementContext(host.owner, "agent"), {
                    "name": "notify", "slug": "notify", "action_kind": "scheduled_task", "action_ref": task,
                })
                issued[key] = row["secret"]
                headers = {"Authorization": "Bearer " + issued[key], "Idempotency-Key": "delivery"}
                body = b'{"value":"hook"}'
                receipt = await ingress.receive(row["id"], body, headers)
                self.assertEqual(receipt.status, 202)
                await worker.drain()
                await worker.settle()
                delivery = await db.get_event_delivery(receipt.body["delivery_id"])
                self.assertEqual(delivery["status"], "success", delivery)
                self.assertEqual(delivery["output"], key + "-hook")

        async def resolve(key):
            return key if key in roots else None

        async with InstancePool(compose, capacity=2) as pool:
            async with asyncio.TaskGroup() as group:
                for key in roots:
                    group.create_task(pool.dispatch(key, resolve=resolve, run=fire))

        async with InstancePool(compose, capacity=1) as pool:
            for key, other in (("alpha", "bravo"), ("bravo", "alpha"), ("alpha", "bravo")):
                async with pool.acquire(key) as (host, db, worker, ingress):
                    event = await db.get_event_by_slug("notify")
                    host.grants["event"] = event["id"]
                    headers = {"Authorization": "Bearer " + issued[other], "Idempotency-Key": "delivery"}
                    with self.assertRaises(WebhookIngressError) as denied:
                        await ingress.receive(event["id"], b"{}", headers)
                    self.assertEqual(denied.exception.status, 401)
                    headers["Authorization"] = "Bearer " + issued[key]
                    replay = await ingress.receive(event["id"], b'{"value":"hook"}', headers)
                    self.assertTrue(replay.body["duplicate"])
                    with runtime_scope(host.runtime):
                        await worker.drain()
                        await worker.settle()
                    self.assertEqual(len(await db.list_event_deliveries(event["id"])), 1)
                    runs = await db.list_task_runs(event["action_ref"])
                    self.assertCountEqual([r["output"] for r in runs], [key + "-timer", key + "-hook"])
                    self.assertTrue(all(r["status"] == "success" for r in runs))
                    for trigger, value in (("schedule", "timer"), ("event", "hook")):
                        context = host.context(trigger)
                        child, = await host.runtime.children("parent-" + trigger, context)
                        self.assertEqual(child.run_id, "child-" + trigger)
                        self.assertEqual(child.output, key + "-" + value)
                        with self.assertRaises((PermissionError, LookupError)):
                            await host.runtime.children("parent-" + trigger, Host(other).context(trigger))
