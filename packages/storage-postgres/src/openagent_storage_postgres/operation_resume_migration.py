"""Explicit additive recovery-ticket migration for an existing runtime schema.

Run with a trusted operator connection, never an application-supplied DSN.
Only the new table and its grants are created; existing runtime rows are untouched.
"""
import argparse
from importlib.resources import files
import json
import os
import re

from psycopg import AsyncConnection, sql


VERSION = 1
COLUMNS = (
    ("agent", "text"), ("tenant", "text"), ("origin_run_id", "text"),
    ("source_run_id", "text"), ("idempotency_key", "text"), ("fingerprint", "text"),
    ("next_run_id", "text"), ("segment", "integer"), ("state", "text"),
    ("created_at", "double precision"),
)


def _relation(schema, name):
    if not re.fullmatch(r"[a-z_][a-z0-9_]{0,62}", schema):
        raise ValueError("A dedicated runtime schema is required")
    return f'"{schema}"."{name}"'


async def verify_operation_resume_schema(db, schema, *, require_access=True):
    relation = _relation(schema, "operation_resumes")
    columns = await (await db.execute("""SELECT attname,format_type(atttypid,atttypmod) AS type,attnotnull
        FROM pg_attribute WHERE attrelid=to_regclass(%s) AND attnum>0 AND NOT attisdropped ORDER BY attnum""",
        (relation,))).fetchall()
    actual = [(r["attname"], r["type"]) if isinstance(r, dict) else tuple(r[:2]) for r in columns]
    not_null = [r["attnotnull"] if isinstance(r, dict) else r[2] for r in columns]
    if actual != list(COLUMNS) or not all(not_null):
        raise RuntimeError("Operation recovery storage contract is missing or incompatible; operator migration required")
    constraints = await (await db.execute("""SELECT contype,
        ARRAY(SELECT a.attname FROM unnest(c.conkey) WITH ORDINALITY AS k(n,i)
              JOIN pg_attribute a ON a.attrelid=c.conrelid AND a.attnum=k.n ORDER BY k.i) AS names,
        ARRAY(SELECT a.attname FROM unnest(c.confkey) WITH ORDINALITY AS k(n,i)
              JOIN pg_attribute a ON a.attrelid=c.confrelid AND a.attnum=k.n ORDER BY k.i) AS targets,
        n.nspname AS target_schema,t.relname AS target_table,c.confdeltype,
        CASE WHEN c.contype='c' THEN pg_get_expr(c.conbin,c.conrelid) END AS expression
        FROM pg_constraint c LEFT JOIN pg_class t ON t.oid=c.confrelid
        LEFT JOIN pg_namespace n ON n.oid=t.relnamespace
        WHERE c.conrelid=to_regclass(%s) AND c.contype IN ('p','u','f','c')""",
        (relation,))).fetchall()
    fields = ("contype", "names", "targets", "target_schema", "target_table", "confdeltype", "expression")
    constraints = [r if isinstance(r, dict) else dict(zip(fields, r)) for r in constraints]
    keys = {(r["contype"], tuple(r["names"])) for r in constraints}
    required = {("p", ("agent", "origin_run_id", "idempotency_key")),
                ("u", ("agent", "origin_run_id", "source_run_id")), ("u", ("agent", "next_run_id"))}
    if not required <= keys:
        raise RuntimeError("Operation recovery storage keys are incompatible; operator migration required")
    references = {(tuple(r["names"]), r["target_schema"], r["target_table"], tuple(r["targets"]), r["confdeltype"])
                  for r in constraints if r["contype"] == "f"}
    expected_references = {(("agent", "origin_run_id"), schema, "operations", ("agent", "origin_run_id"), "c"),
                           (("agent", "source_run_id"), schema, "runs", ("agent", "id"), "c")}
    checks = {re.sub(r"\s+", "", r["expression"]) for r in constraints if r["contype"] == "c"}
    if not expected_references <= references or "(state=ANY(ARRAY['pending'::text,'admitted'::text]))" not in checks:
        raise RuntimeError("Operation recovery storage constraints are incompatible; operator migration required")
    if require_access:
        access = await (await db.execute("""SELECT bool_and(has_table_privilege(current_user,to_regclass(%s),p))
            FROM unnest(ARRAY['SELECT','INSERT','UPDATE','DELETE']) p""", (relation,))).fetchone()
        if not (next(iter(access.values())) if isinstance(access, dict) else access[0]):
            raise RuntimeError("Runtime lacks recovery-ticket DML grants; operator migration required")
    return {"contract_version": VERSION, "schema": schema, "table": "operation_resumes"}


async def require_operation_resume_migration(db, schema):
    runs = _relation(schema, "runs")
    row = await (await db.execute("SELECT to_regclass(%s) AS existing", (runs,))).fetchone()
    existing = row["existing"] if isinstance(row, dict) else row[0]
    if existing is not None:
        # Refuse an implicit application-role upgrade of an existing ledger.
        # Fresh dedicated stores retain their established bootstrap behavior.
        await verify_operation_resume_schema(db, schema)


async def migrate_operation_resumes(db, schema, *, runtime_role):
    """Create this feature's table explicitly under an operator-owned transaction."""
    _relation(schema, "runs")
    if not isinstance(runtime_role, str) or not runtime_role or "\x00" in runtime_role:
        raise ValueError("An explicit runtime role is required")
    async with db.transaction():
        await db.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s,0))", ("openagent:" + schema,))
        await db.execute(sql.SQL("SET LOCAL search_path TO {},pg_catalog").format(sql.Identifier(schema)))
        for name in ("runs", "operations"):
            row = await (await db.execute("SELECT to_regclass(%s)", (_relation(schema, name),))).fetchone()
            existing = next(iter(row.values())) if isinstance(row, dict) else row[0]
            if existing is None:
                raise ValueError("Existing runtime ledger required for recovery migration")
        source = files(__package__).joinpath("schema.sql").read_text()
        start = source.index("CREATE TABLE IF NOT EXISTS operation_resumes (")
        end = source.index(";", start) + 1
        await db.execute(source[start:end])
        receipt = await verify_operation_resume_schema(db, schema, require_access=False)
        await db.execute(sql.SQL("GRANT SELECT,INSERT,UPDATE,DELETE ON {}.operation_resumes TO {}").format(
            sql.Identifier(schema), sql.Identifier(runtime_role)))
        return {**receipt, "runtime_role": runtime_role, "existing_rows_changed": False}


async def _main(args):
    dsn = os.environ.get(args.dsn_env)
    if not dsn:
        raise ValueError("Operator DSN environment is required")
    async with await AsyncConnection.connect(dsn) as db:
        receipt = await migrate_operation_resumes(db, args.schema, runtime_role=args.runtime_role)
    print(json.dumps(receipt))


if __name__ == "__main__":
    import asyncio
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dsn-env", required=True)
    parser.add_argument("--schema", required=True)
    parser.add_argument("--runtime-role", required=True)
    arguments = parser.parse_args()
    try:
        asyncio.run(_main(arguments))
    except Exception as error:
        # A connection error can contain credentials; never echo its raw text.
        raise SystemExit("Operation recovery migration failed: " + type(error).__name__) from None
