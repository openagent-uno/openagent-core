"""A host composes the same module set for two concurrently active accounts."""

import asyncio
import unittest
from contextlib import AsyncExitStack, asynccontextmanager
from pathlib import Path
from tempfile import TemporaryDirectory

from openagent_instances import InstancePool


class ModuleIsolationTest(unittest.IsolatedAsyncioTestCase):
    async def test_workflow_vault_skills_budget_and_settings_survive_reopen(self):
        from openagent_core import PrincipalRef, Runtime, RuntimeServices, RuntimeSettings
        from openagent_core.administration import ManagementContext
        from openagent_core.engine import MemoryDB
        from openagent_core.vault_administration import VaultAdministration
        from openagent_core.workflow.executor import WorkflowExecutor
        from openagent_core.workspace_administration import SkillsLibrary
        from openagent_storage_sqlite import SqliteRuntimeStore

        base = Path(self.enterContext(TemporaryDirectory()))
        roots = {"a": base / "first", "b": base / "second"}
        contexts = {
            key: ManagementContext(PrincipalRef("host", key, "owner", "user"), "agent")
            for key in roots
        }
        values = {"a": ("orchid", 10), "b": ("lilac", 20)}
        path = "topics/preference.md"

        @asynccontextmanager
        async def compose(key):
            class Policy:
                async def authorize(self, context, action, resource, *, audience=()):
                    return context == contexts[key] and resource.tenant_id == key

            root = roots[key]
            root.mkdir(exist_ok=True)
            policy = Policy()
            db = MemoryDB(str(root / "state.sqlite"))
            settings = RuntimeSettings("agent", root, environment=(
                ("OPENAGENT_SKILLS_PATH", str(root / "skills")),
                ("OPENAGENT_DB_PATH", str(root / "state.sqlite")),
            ))
            services = RuntimeServices(SqliteRuntimeStore(root / "runs.sqlite"), object(), policy)
            runtime = Runtime(settings, services)
            vault = VaultAdministration(root / "vault", policy, index_path=root / "index.sqlite")
            async with AsyncExitStack() as stack:
                await db.connect()
                stack.push_async_callback(db.close)
                await runtime.start()
                stack.push_async_callback(runtime.close)
                stack.push_async_callback(vault.close)
                yield db, SkillsLibrary(runtime, policy), vault

        both_active = asyncio.Barrier(2)

        async def write(pool, key):
            marker, amount = values[key]
            owner = contexts[key]
            async with pool.acquire(key) as (db, skills, vault):
                await asyncio.wait_for(both_active.wait(), 5)
                await db.set_state("preference", marker)
                provider = await db.upsert_provider(
                    name="local", framework="api-based", base_url=f"https://{marker}.example.org/v1")
                await db.upsert_model(provider_id=provider, model="example", display_name=marker)
                await db.add_budget(scope_kind="model", scope_value="local:example", amount=amount)
                await db.add_workflow(name="daily", graph={
                    "version": 1, "edges": [], "variables": {"choice": marker},
                    "nodes": [{"id": "save", "type": "set-variable",
                               "config": {"key": "result", "value_expr": "vars.choice"}}],
                })
                workflow = await db.get_workflow("daily")
                run = await WorkflowExecutor(None, db).run(workflow, run_id="same-run")
                self.assertEqual(run["status"], "success", run)
                await skills.write(owner, "create", "guide", {"body": marker})
                body = {"content": f"# Preference\n{marker}\n"}
                result = await vault.execute(owner, "write", path=path, body=body)
                self.assertTrue(result["ok"], result)

        async with InstancePool(compose, capacity=2) as pool:
            async with asyncio.TaskGroup() as group:
                for key in roots:
                    group.create_task(write(pool, key))

        # Restart the worker and force eviction between each read.
        async with InstancePool(compose, capacity=1) as pool:
            for index, (key, other) in enumerate((("a", "b"), ("b", "a"), ("a", "b"))):
                marker, amount = values[key]
                owner = contexts[key]
                async with pool.acquire(key) as (db, skills, vault):
                    self.assertEqual(await db.get_state("preference"), marker)
                    provider = await db.get_provider_by_name("local", "api-based")
                    self.assertEqual(provider["base_url"], f"https://{marker}.example.org/v1")
                    model = await db.get_model_by_ref(provider["id"], "example")
                    self.assertEqual(model["display_name"], marker)
                    self.assertEqual([row["amount"] for row in await db.list_budgets()], [amount])
                    run = await db.get_workflow_run("same-run")
                    self.assertEqual(run["workflow_id"], (await db.get_workflow("daily"))["id"])
                    self.assertEqual(run["outputs"]["value"]["value"], marker)
                    self.assertEqual((await skills.read(owner, "guide"))["body"], marker)
                    note = await vault.execute(owner, "read", path=path)
                    self.assertIn(marker, note["content"])
                    for term, count in ((marker, 1), (values[other][0], 0)):
                        hits = await vault.execute(owner, "search", query={"q": term})
                        self.assertEqual(len(hits["results"]), count)
                    with self.assertRaises(PermissionError):
                        await vault.execute(contexts[other], "read", path=path)
                    with self.assertRaises(PermissionError):
                        await skills.read(contexts[other], "guide")

                async def resolve_job(job):
                    return job[0]

                async def execute_job(instance, job):
                    db, _, _ = instance
                    workflow = await db.get_workflow("daily")
                    return await WorkflowExecutor(None, db).run(workflow, run_id=job[1])

                scheduled = await pool.dispatch(
                    (key, f"queued-{index}"), resolve=resolve_job, run=execute_job)
                self.assertEqual(scheduled["outputs"]["value"]["value"], marker)
