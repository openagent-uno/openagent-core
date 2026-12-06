"""Explicit additive upgrades and the pre-use previous-reader boundary."""
import asyncio
import hashlib
from importlib.resources import files
import json
import os
from pathlib import Path
import subprocess
import unittest
from uuid import uuid4

import psycopg
from psycopg import sql
from psycopg.conninfo import make_conninfo
from psycopg.rows import dict_row

from openagent_storage_postgres import PostgresRuntimeStore
from openagent_storage_postgres.operation_resume_migration import (
    migrate_operation_resumes, verify_operation_resume_schema,
)


PREVIOUS_READER = r'''
import asyncio,json,sys,time,importlib.metadata
from openagent_core import ExecutionContext,PrincipalRef
from openagent_core.durable_operations import OperationContinuation,OperationRunRequest
from openagent_storage_postgres import PostgresRuntimeStore
async def main():
    config=json.load(sys.stdin)
    store=PostgresRuntimeStore(config['dsn'],agent_id='agent-a',schema=config['schema'])
    await store.start()
    try:
        if config['seed']:
            principal=PrincipalRef('host-a','tenant-a','owner-a')
            context=ExecutionContext(principal,principal,principal,'session-a','agent-a',(principal,),
                                     deferred=True,delegation_id='grant-a')
            descriptor=OperationContinuation('origin-a','process-record',1,time.time()+3600,60,8)
            request=OperationRunRequest('origin-a','session-a','initial','work',continuation=descriptor)
            await store.accept(request,context)
            await store.transition('origin-a','running')
            await store.transition('origin-a','failed',output={'reason':'synthetic'})
            await store.stop_durable_operation('origin-a','failed')
        record=await store.get('origin-a')
        print(json.dumps({'version':importlib.metadata.version('openagent-storage-postgres'),
                          'run_id':record.run_id,'status':record.status,'digest':record.request_digest}))
    finally:await store.close()
asyncio.run(main())
'''


@unittest.skipUnless(os.environ.get("OPENAGENT_TEST_POSTGRES_DSN"), "disposable PostgreSQL required")
class OperationResumeMigration(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.dsn = os.environ["OPENAGENT_TEST_POSTGRES_DSN"]
        self.schema = "oa_resume_migration_" + uuid4().hex
        self.role = "oa_resume_app_" + uuid4().hex
        self.runtime_password = uuid4().hex
        self.admin = await psycopg.AsyncConnection.connect(self.dsn, autocommit=True, row_factory=dict_row)
        self.addAsyncCleanup(self.admin.close)
        await self.admin.execute(sql.SQL("CREATE ROLE {} LOGIN PASSWORD {}").format(
            sql.Identifier(self.role), sql.Literal(self.runtime_password)))
        database = (await (await self.admin.execute("SELECT current_database() AS name")).fetchone())["name"]
        await self.admin.execute(sql.SQL("GRANT CREATE ON DATABASE {} TO {}").format(
            sql.Identifier(database), sql.Identifier(self.role)))
        await self.admin.execute(sql.SQL("CREATE SCHEMA {} AUTHORIZATION {}").format(
            sql.Identifier(self.schema), sql.Identifier(self.role)))
        self.addAsyncCleanup(self.cleanup_owned_fixture)
        previous = Path(__file__).with_name("fixtures") / "runtime-schema-1.1.1.sql"
        self.assertEqual(hashlib.sha256(previous.read_bytes()).hexdigest(),
                         "e7a2a551fe9b78c49598710d9f37de38b39250d7a3464a2f200fe8337db8b5c5")
        async with self.admin.transaction():
            await self.admin.execute(sql.SQL("SET LOCAL ROLE {}").format(sql.Identifier(self.role)))
            await self.admin.execute(sql.SQL("SET LOCAL search_path TO {},pg_catalog").format(sql.Identifier(self.schema)))
            await self.admin.execute(previous.read_text())
            # Host-owned extra metadata is outside the canonical ledger and
            # must survive an additive adapter upgrade without interpretation.
            await self.admin.execute("CREATE TABLE host_metadata_a (value text)")
            await self.admin.execute("CREATE TABLE host_metadata_b (value text)")
            await self.admin.execute("INSERT INTO host_metadata_a VALUES ('preserve-a')")
            await self.admin.execute("INSERT INTO host_metadata_b VALUES ('preserve-b')")
        self.runtime_dsn = make_conninfo(self.dsn, user=self.role, password=self.runtime_password)

    async def cleanup_owned_fixture(self):
        await self.admin.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(self.schema)))
        database = (await (await self.admin.execute("SELECT current_database() AS name")).fetchone())["name"]
        await self.admin.execute(sql.SQL("REVOKE CREATE ON DATABASE {} FROM {}").format(
            sql.Identifier(database), sql.Identifier(self.role)))
        await self.admin.execute(sql.SQL("DROP ROLE {}").format(sql.Identifier(self.role)))

    async def catalog(self):
        return {r["table_name"] for r in await (await self.admin.execute(
            "SELECT table_name FROM information_schema.tables WHERE table_schema=%s", (self.schema,))).fetchall()}

    async def snapshot(self):
        result = {}
        for name in sorted(await self.catalog()):
            rows = await (await self.admin.execute(sql.SQL("SELECT to_jsonb(t) AS body FROM {}.{} t").format(
                sql.Identifier(self.schema), sql.Identifier(name)))).fetchall()
            result[name] = sorted(json.dumps(r["body"], sort_keys=True) for r in rows)
        return result

    def previous_reader(self, *, seed=False):
        interpreter = os.environ.get("OPENAGENT_PREVIOUS_STORE_PYTHON")
        if not interpreter:
            self.skipTest("previous installed 1.1.1 interpreter required")
        result = subprocess.run([interpreter, "-I", "-B", "-c", PREVIOUS_READER],
            input=json.dumps({"dsn": self.runtime_dsn, "schema": self.schema, "seed": seed}),
            text=True, capture_output=True, timeout=30)
        self.assertEqual(result.returncode, 0, result.stderr[-2000:])
        receipt = json.loads(result.stdout)
        self.assertEqual(receipt["version"], "1.1.1")
        self.assertEqual(receipt["status"], "failed")
        return receipt

    async def assert_historical_bootstrap_privileges(self):
        row = await (await self.admin.execute("""SELECT
            has_database_privilege(%s,current_database(),'CREATE') AS database_create,
            has_schema_privilege(%s,%s,'CREATE') AS schema_create,
            (SELECT bool_or(t.tableowner=%s) FROM pg_tables t WHERE t.schemaname=%s) AS owns_tables,
            (SELECT rolsuper FROM pg_roles WHERE rolname=%s) AS superuser""",
            (self.role, self.role, self.schema, self.role, self.schema, self.role))).fetchone()
        self.assertEqual(row, {"database_create": True, "schema_create": True, "owns_tables": True,
                               "superuser": False})

    async def test_non_superuser_upgrade_preserves_old_rows_and_previous_empty_table_reader(self):
        original = await asyncio.to_thread(self.previous_reader, seed=True)
        await self.assert_historical_bootstrap_privileges()
        before = await self.snapshot()
        self.assertEqual(len(before), 16)  # Fourteen canonical tables plus two host-owned extras.
        self.assertNotIn("operation_resumes", before)
        denied = PostgresRuntimeStore(self.runtime_dsn, agent_id="agent-a", schema=self.schema)
        with self.assertRaisesRegex(RuntimeError, "operator migration required"):
            await denied.start()
        self.assertEqual(await self.snapshot(), before)
        # Use dict_row deliberately: operator callers need not use tuple rows.
        receipt = await migrate_operation_resumes(self.admin, self.schema, runtime_role=self.role)
        self.assertEqual(receipt["contract_version"], 1)
        self.assertFalse(receipt["existing_rows_changed"])
        after = await self.snapshot()
        self.assertEqual(len(after), 17)
        self.assertEqual({k: v for k, v in after.items() if k != "operation_resumes"}, before)
        self.assertEqual(after["operation_resumes"], [])
        self.assertEqual(await asyncio.to_thread(self.previous_reader), original)
        current = PostgresRuntimeStore(self.runtime_dsn, agent_id="agent-a", schema=self.schema)
        await current.start()
        try:
            await self.assert_historical_bootstrap_privileges()
            self.assertEqual((await current.get("origin-a")).request_digest, original["digest"])
            ticket = await current.request_operation_resume("origin-a", "origin-a", "recover-a", "identity-a", now=__import__('time').time())
            self.assertEqual(ticket["state"], "pending")
            self.assertEqual((await current.get("origin-a")).status, "failed")
        finally:
            await current.close()
        # Once a recovery ticket exists, old-runtime rollback is intentionally
        # not qualified: it does not understand this new pending authority.

    async def test_missing_dml_grants_fail_before_runtime_writes_and_operator_replay_restores(self):
        await migrate_operation_resumes(self.admin, self.schema, runtime_role=self.role)
        await self.admin.execute(sql.SQL("REVOKE UPDATE ON {}.operation_resumes FROM {}").format(
            sql.Identifier(self.schema), sql.Identifier(self.role)))
        before = await self.snapshot()
        denied = PostgresRuntimeStore(self.runtime_dsn, agent_id="agent-a", schema=self.schema)
        with self.assertRaisesRegex(RuntimeError, "DML grants"):
            await denied.start()
        self.assertEqual(await self.snapshot(), before)
        await migrate_operation_resumes(self.admin, self.schema, runtime_role=self.role)
        current = PostgresRuntimeStore(self.runtime_dsn, agent_id="agent-a", schema=self.schema)
        await current.start()
        await current.close()

    async def test_same_columns_and_keys_without_foreign_or_state_guards_are_rejected(self):
        source = files("openagent_storage_postgres").joinpath("schema.sql").read_text()
        start = source.index("CREATE TABLE IF NOT EXISTS operation_resumes (")
        ddl = source[start:source.index(";", start) + 1]
        ddl = ddl.replace(" CHECK(state IN ('pending','admitted'))", "")
        ddl = ddl[:ddl.index(",\n    FOREIGN KEY")] + ");"
        async with self.admin.transaction():
            await self.admin.execute(sql.SQL("SET LOCAL search_path TO {},pg_catalog").format(sql.Identifier(self.schema)))
            await self.admin.execute(ddl)
        with self.assertRaisesRegex(RuntimeError, "constraints"):
            await verify_operation_resume_schema(self.admin, self.schema, require_access=False)
