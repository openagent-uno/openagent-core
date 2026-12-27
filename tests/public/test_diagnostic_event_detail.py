"""Public logging policy, including file, parent and consumer-owned handlers."""
import asyncio
import json
import logging
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest

from openagent_core import ExecutionContext, PrincipalRef, RunRequest, Runtime, RuntimeServices, RuntimeSettings
from openagent_core.core.logging import EVENT_LOGGER, close_runtime_logging, elog, events_path
from openagent_core.runtime import runtime_scope
from openagent_storage_sqlite import SqliteRuntimeStore


class AuditedExecutor:
    async def execute(self, request, context, runtime):
        elog("execution.detail", message_body=request.input)
        return request.input


class TenantPolicy:
    async def authorize(self, context, action, resource, *, audience=()):
        return resource.tenant_id == context.tenant_id


class Capture(logging.Handler):
    def __init__(self):
        super().__init__()
        self.records = []

    def emit(self, record):
        self.records.append(record)


class DiagnosticDetail(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)

    def runtime(self, name, **options):
        root = self.root / name
        store = SqliteRuntimeStore(root / "state.sqlite3")
        runtime = Runtime(RuntimeSettings(name, root, **options), RuntimeServices(store, AuditedExecutor(), TenantPolicy()))
        self.addAsyncCleanup(runtime.close)
        return runtime

    def capture(self, name):
        logger = logging.getLogger(name)
        handler = Capture()
        logger.addHandler(handler)
        self.addCleanup(logger.removeHandler, handler)
        return handler.records

    async def test_invalid_mode_is_not_a_fallback_to_full(self):
        for value in ("", "off", "SEVERITY", False, 0, None, []):
            with self.subTest(value=value), self.assertRaises(ValueError):
                RuntimeSettings("x", diagnostic_event_detail=value)

    async def test_no_payload_on_disk_parent_or_structured_handler(self):
        runtime = self.runtime("minimal", diagnostic_event_detail="severity")
        structured = self.capture(EVENT_LOGGER)
        # Attach to the event logger's direct parent. A host may configure
        # its own logging hierarchy without using the process root.
        parent = self.capture("openagent")
        self.assertIs(logging.getLogger(EVENT_LOGGER).parent, logging.getLogger("openagent"))
        with runtime_scope(runtime):
            try:
                raise RuntimeError("private-trace")
            except RuntimeError:
                elog("private-event", level="error", exc_info=True, ts=123,
                     info={"nested": ["private-field"]})
            path = events_path()
            close_runtime_logging()
        row, = [json.loads(line) for line in path.read_text().splitlines()]
        self.assertEqual(set(row), {"ts", "event", "level"})
        self.assertEqual((row["event"], row["level"]), ("diagnostic.redacted", "error"))
        self.assertGreater(row["ts"], 123)
        for records in (parent, structured):
            record, = [r for r in records if r.name == EVENT_LOGGER]
            self.assertEqual(record.getMessage(), row["event"])
            self.assertFalse(record.exc_info)
            self.assertFalse(record.event_data)
            self.assertNotIn("private-", repr(record.__dict__))

    async def test_parallel_instances_retain_their_own_policy_and_default(self):
        normal = self.runtime("normal")
        limited = self.runtime("minimal", diagnostic_event_detail="severity")

        async def record(runtime):
            with runtime_scope(runtime):
                for severity in ("info", "warning", "debug"):
                    await asyncio.sleep(0)
                    elog("example", level=severity, message_body="original")
                path = events_path()
                close_runtime_logging()
                return [json.loads(line) for line in path.read_text().splitlines()]

        detailed, reduced = await asyncio.gather(record(normal), record(limited))
        for rows in (detailed, reduced):
            self.assertEqual([r["level"] for r in rows], ["info", "warning", "debug"])
        self.assertTrue(all(r["event"] == "example" and r["message_body"] == "original" for r in detailed))
        self.assertTrue(all(r["event"] == "diagnostic.redacted" and len(r) == 3 for r in reduced))

    async def test_lightweight_context_preserves_existing_diagnostics(self):
        records = self.capture(EVENT_LOGGER)
        host = SimpleNamespace(settings=SimpleNamespace(workspace=self.root, environment=()))
        with runtime_scope(host):
            elog("host.detail", field="public")
            close_runtime_logging()
        self.assertEqual([(r.msg, r.event_data) for r in records], [("host.detail", {"field": "public"})])

    async def test_unbound_host_never_inherits_a_previous_runtime(self):
        limited = self.runtime("minimal", diagnostic_event_detail="severity")
        records = self.capture(EVENT_LOGGER)
        with runtime_scope(limited):
            elog("inside", payload="hidden")
            close_runtime_logging()
        elog("outside", payload="visible")
        self.assertEqual([(r.msg, r.event_data) for r in records],
                         [("diagnostic.redacted", {}), ("outside", {"payload": "visible"})])

    async def test_real_execution_scopes_diagnostics_without_altering_output(self):
        runtime = self.runtime("minimal", diagnostic_event_detail="severity")
        records = self.capture(EVENT_LOGGER)
        principal = PrincipalRef("test", "tenant", "user")
        context = ExecutionContext(principal, principal, principal, "s", "minimal", (principal,))
        await runtime.start()
        await runtime.submit(RunRequest("r", "s", "r", "private-input"), context)
        result = await runtime.wait("r", context)
        self.assertEqual((result.status, result.output), ("success", "private-input"))
        self.assertTrue(any(r.msg == "diagnostic.redacted" for r in records))
        self.assertFalse(any("private-input" in repr(r.__dict__) for r in records))
        with runtime_scope(runtime):
            close_runtime_logging()
            self.assertNotIn("private-input", events_path().read_text())
