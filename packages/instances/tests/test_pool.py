import asyncio
import contextvars
import unittest
from collections import Counter
from contextlib import asynccontextmanager
from pathlib import Path
from tempfile import TemporaryDirectory

from openagent_instances import InstancePool


class PoolTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.live, self.opens = set(), Counter()
        self.request = contextvars.ContextVar("auth", default=None)
        self.high_water = 0

    @asynccontextmanager
    async def create(self, key):
        self.assertIsNone(self.request.get())
        task = asyncio.current_task()
        self.assertNotIn(key, self.live)
        self.live.add(key)
        self.opens[key] += 1
        self.high_water = max(self.high_water, len(self.live))
        try:
            await asyncio.sleep(0)
            yield (key, self.opens[key])
        finally:
            self.assertIs(asyncio.current_task(), task)
            await asyncio.sleep(0)
            self.live.remove(key)

    async def test_job_uses_the_same_lease_and_rechecks_after_waiting(self):
        calls, pending = [], asyncio.Event()
        owner = "first"

        async def resolve(job):
            pending.set()
            return owner

        async def run(instance, job):
            calls.append((instance, job))
            return instance

        async with InstancePool(self.create, capacity=1) as pool:
            async with pool.acquire("other"):
                task = asyncio.create_task(pool.dispatch("queued", resolve=resolve, run=run))
                await asyncio.wait_for(pending.wait(), 1)
                owner = "second"
            with self.assertRaises(PermissionError):
                await asyncio.wait_for(task, 1)
            async with pool.acquire(owner) as resource:
                self.assertIs(resource, await pool.dispatch("fresh", resolve=resolve, run=run))
            self.assertEqual([(resource, "fresh")], calls)

    async def test_isolated_concurrent_open_evict_reopen_and_drain(self):
        self.request.set("private")
        async with InstancePool(self.create, capacity=3) as pool:
            async def turn(key):
                async with pool.acquire(key) as value:
                    self.assertEqual(value[0], key)
                    await asyncio.sleep(0)
                    return value
            self.assertEqual(set(await asyncio.gather(*(turn("a") for _ in range(100)))), {("a", 1)})
            await asyncio.wait_for(asyncio.gather(*(turn(str(n % 10)) for n in range(100))), 5)
            self.assertEqual(self.high_water, 3)
            self.assertEqual(await turn("a"), ("a", 2))
            await pool.invalidate("a")
            self.assertNotIn("a", self.live)
            self.assertEqual(await turn("a"), ("a", 3))
        self.assertFalse(self.live)
        with self.assertRaises(RuntimeError):
            await turn("a")

    async def test_cancelled_open_does_not_abort_second_waiter(self):
        pending = asyncio.Event()
        finish = asyncio.Event()

        @asynccontextmanager
        async def opener(key):
            async with self.create(key) as resource:
                pending.set()
                await finish.wait()
                yield resource

        async with InstancePool(opener, capacity=1) as pool:
            async def read():
                async with pool.acquire("x") as result:
                    return result
            first = asyncio.create_task(read())
            await pending.wait()
            other = asyncio.create_task(read())
            await asyncio.sleep(0)
            first.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await first
            finish.set()
            self.assertEqual(await other, ("x", 1))

    async def test_abandoned_start_releases_capacity(self):
        @asynccontextmanager
        async def opener(key):
            async with self.create(key) as resource:
                if key == "bad":
                    await asyncio.Event().wait()
                yield resource
        async with InstancePool(opener, capacity=1) as pool:
            with self.assertRaises(TimeoutError):
                async with asyncio.timeout(0.03), pool.acquire("bad"):
                    self.fail()
            async with asyncio.timeout(1), pool.acquire("good") as result:
                self.assertEqual(result, ("good", 1))

    async def test_close_does_not_cancel_startup_cleanup_twice(self):
        entering, unwinding, finish, done = [asyncio.Event() for _ in range(4)]

        @asynccontextmanager
        async def opener(key):
            try:
                entering.set()
                await asyncio.Event().wait()
                yield key
            finally:
                unwinding.set()
                await finish.wait()
                done.set()

        pool = InstancePool(opener)
        async def reader():
            async with pool.acquire("a"):
                self.fail()
        user = asyncio.create_task(reader())
        await entering.wait()
        user.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await user
        await unwinding.wait()
        closing = asyncio.create_task(pool.close())
        await asyncio.sleep(0)
        self.assertFalse(closing.done())
        finish.set()
        await asyncio.wait_for(closing, 1)
        self.assertTrue(done.is_set())

    async def test_idle_reaping_and_shutdown_never_interrupt_live_leases(self):
        async with InstancePool(self.create, capacity=2, idle_seconds=0.02) as pool:
            async with pool.acquire("idle"):
                pass
            async with pool.acquire("held"):
                async with asyncio.timeout(1):
                    while "idle" in self.live:
                        await asyncio.sleep(0.01)
                closing = asyncio.create_task(pool.close())
                await asyncio.sleep(0)
                self.assertFalse(closing.done())
                self.assertEqual(self.live, {"held"})
            await closing
            self.assertFalse(self.live)

    async def test_open_error_then_recovery_and_validation(self):
        failed = True
        @asynccontextmanager
        async def opener(key):
            async with self.create(key) as resource:
                if failed:
                    raise LookupError("unavailable")
                yield resource
        async with InstancePool(opener, capacity=1) as pool:
            for key in ["", ("tenant", " "), (), None, 1]:
                with self.assertRaises(ValueError):
                    async with pool.acquire(key):
                        self.fail()
            with self.assertRaises(LookupError):
                async with pool.acquire("a"):
                    self.fail()
            failed = False
            async with pool.acquire("a") as item:
                self.assertEqual(item, ("a", 2))

    async def test_failed_shutdown_only_quarantines_affected_key(self):
        @asynccontextmanager
        async def opener(key):
            yield key
            if key == "bad":
                raise OSError("close failed")

        loop = asyncio.get_running_loop()
        old = loop.get_exception_handler()
        self.addCleanup(loop.set_exception_handler, old)
        errors = []
        loop.set_exception_handler(lambda loop, ctx: errors.append(ctx["message"]))
        pool = InstancePool(opener, capacity=1)
        async with pool.acquire("bad"):
            pass
        with self.assertRaises(RuntimeError):
            await pool.invalidate("bad")
        async with pool.acquire("good"):
            pass
        with self.assertRaises(RuntimeError):
            async with pool.acquire("bad"):
                self.fail()
        with self.assertRaises(RuntimeError):
            await pool.close()
        self.assertEqual(len(errors), 1)


class RuntimeIsolationTest(unittest.IsolatedAsyncioTestCase):
    async def test_same_ids_across_independent_instances_and_restarted_worker(self):
        from openagent_core import (
            ExecutionContext, PrincipalRef, RunRequest, Runtime, RuntimeServices, RuntimeSettings,
        )
        from openagent_core.engine import MemoryDB
        from openagent_storage_sqlite import SqliteRuntimeStore

        class Executor:
            async def execute(self, request, context, runtime):
                return request.input

        class Policy:
            def __init__(self, namespace):
                self.namespace = namespace

            async def authorize(self, context, action, resource, *, audience=()):
                return (self.namespace == (context.tenant_id, context.agent_id)
                        and resource.tenant_id == context.tenant_id and context.authority == context.initiator)

        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        base = Path(temp.name)
        first = ("a", "agent")
        second = ("b", "agent")

        @asynccontextmanager
        async def compose(key):
            # Real storage provisioning is host-owned. Only trusted keys map to paths.
            directory = {first: base / "first", second: base / "second"}[key]
            directory.mkdir(exist_ok=True)
            path = directory / "runs.sqlite"
            runtime = Runtime(RuntimeSettings(key[1], directory),
                              RuntimeServices(SqliteRuntimeStore(path), Executor(), Policy(key)))
            memory = MemoryDB(str(directory / "settings.sqlite"))
            await runtime.start()
            try:
                await memory.connect()
                yield runtime, memory
            finally:
                await memory.close()
                await runtime.close()

        def verified(key, user):
            actor = PrincipalRef("host", key[0], user)
            return ExecutionContext(actor, actor, actor, "session", key[1], (actor,))

        async def run(pool, key):
            context = verified(key, "owner")
            async with pool.acquire(key) as (runtime, memory):
                await memory.upsert_mcp("docs", kind="custom", url=f"https://{key[0]}.example.org/mcp")
                await runtime.submit(RunRequest("run", "session", "req", key[0]), context)
                self.assertEqual((await runtime.wait("run", context)).output, key[0])

        async with InstancePool(compose, capacity=2) as pool:
            await asyncio.gather(run(pool, first), run(pool, second))
        async with InstancePool(compose, capacity=1) as worker:
            for key in (first, second, first):
                async with worker.acquire(key) as (runtime, memory):
                    context = verified(key, "owner")
                    self.assertEqual((await runtime.wait("run", context)).output, key[0])
                    self.assertEqual((await memory.get_mcp("docs"))["url"], f"https://{key[0]}.example.org/mcp")
                    with self.assertRaises((LookupError, PermissionError)):
                        await runtime.wait("run", verified(second if key == first else first, "owner"))
