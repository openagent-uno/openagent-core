import asyncio
from datetime import datetime, timezone
from pathlib import Path
import sqlite3
import tempfile
import unittest
from zoneinfo import ZoneInfo
from openagent_core.engine import MemoryDB
from openagent_core.automation_definitions import sync_workflow_schedules, next_run_for_expression


class ScheduleTimezoneTests(unittest.IsolatedAsyncioTestCase):
    async def test_additive_legacy_column_preserves_ids_and_deadlines(self):
        with tempfile.TemporaryDirectory() as directory:
            path=Path(directory)/"state.sqlite"
            db=MemoryDB(str(path));await db.connect()
            workflow=await db.add_workflow(name="Historical workflow")
            schedule=await db.upsert_schedule(workflow_id=workflow,node_id="timer",cron_expression="0 9 * * *",next_run_at=123456789)
            await db.close()
            with sqlite3.connect(path) as connection:
                connection.execute("ALTER TABLE workflow_schedules DROP COLUMN timezone")
            db=MemoryDB(str(path));await db.connect()
            row=(await db.list_schedules(workflow_id=workflow))[0]
            self.assertEqual((schedule,123456789,None),(row["id"],row["next_run_at"],row["timezone"]))
            await db.close()

    async def test_zone_change_recomputes_but_metadata_save_preserves_schedule(self):
        with tempfile.TemporaryDirectory() as directory:
            db=MemoryDB(str(Path(directory)/"state.sqlite"));await db.connect()
            workflow=await db.add_workflow(name="Workflow")
            graph={"nodes":[{"id":"timer","type":"trigger-schedule","config":{"cron_expression":"0 9 * * *","timezone":"Europe/Rome","enabled":False}}]}
            await sync_workflow_schedules(db,workflow,graph)
            first=(await db.list_schedules(workflow_id=workflow))[0]
            self.assertFalse(first["enabled"]);self.assertEqual("Europe/Rome",first["timezone"])
            await sync_workflow_schedules(db,workflow,graph)
            self.assertEqual(first["next_run_at"],(await db.list_schedules(workflow_id=workflow))[0]["next_run_at"])
            graph["nodes"][0]["config"]["timezone"]="America/New_York"
            await sync_workflow_schedules(db,workflow,graph)
            second=(await db.list_schedules(workflow_id=workflow))[0]
            self.assertEqual(first["id"],second["id"]);self.assertNotEqual(first["next_run_at"],second["next_run_at"])
            await db.close()

    async def test_zone_rules_follow_dst_at_next_occurrence(self):
        base=datetime(2026,3,28,12,tzinfo=timezone.utc).timestamp()
        result=next_run_for_expression("0 9 * * *",base,"Europe/Rome")
        self.assertEqual(datetime(2026,3,29,7,tzinfo=timezone.utc).timestamp(),result)


def test_the_workflow_tools_read_a_schedule_in_its_zone(tmp_path, monkeypatch):
    from openagent_core.automation import AutomationRepository
    from openagent_core.automation_definitions import block_specs
    from openagent_core.mcp.servers.workflow_manager.server import add_block, create_workflow, update_block, update_workflow
    from openagent_core.memory.db import SCHEMA_SQL

    monkeypatch.setenv("OPENAGENT_ACTIVE_MODULES", "workflows,scheduler")
    monkeypatch.setenv("OPENAGENT_SCHEDULER_TZ", "Europe/Rome")
    assert "timezone" in next(b for b in block_specs() if b["type"] == "trigger-schedule")["config_schema"]
    nine = {"cron_expression": "0 9 * * *"}

    def trigger(identifier, **config):
        return {"id": identifier, "type": "trigger-schedule", "config": {**nine, **config}}

    async def exercise():
        async with AutomationRepository(tmp_path / "agent.db").session() as connection:
            await connection.executescript(SCHEMA_SQL)

            async def rows():
                cursor = await connection.execute("SELECT node_id, timezone, next_run_at FROM workflow_schedules ORDER BY node_id")
                return {row["node_id"]: (row["timezone"], row["next_run_at"]) for row in await cursor.fetchall()}

            await create_workflow("Report", nodes=[trigger("default"), trigger("tokyo", timezone="Asia/Tokyo"), trigger("utc", timezone="")])
            created = await rows()
            assert {name: zone for name, (zone, _) in created.items()} == {"default": "Europe/Rome", "tokyo": "Asia/Tokyo", "utc": None}
            for zone, due in created.values():
                assert datetime.fromtimestamp(due, ZoneInfo(zone or "UTC")).hour == 9

            # Another default moves nothing that exists, and a graph sent back
            # without the zone does not lose it.
            monkeypatch.setenv("OPENAGENT_SCHEDULER_TZ", "America/New_York")
            await update_workflow("Report", nodes=[trigger("default"), trigger("tokyo"), trigger("utc")])
            assert await rows() == created

            await update_block("Report", "utc", config={"timezone": "Asia/Tokyo"})
            assert (await rows())["utc"] == created["tokyo"]

            added = (await add_block("Report", "trigger-schedule", config=dict(nine)))["node_id"]
            assert (await rows())[added][0] == "America/New_York"

    asyncio.run(exercise())
