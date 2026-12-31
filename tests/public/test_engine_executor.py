"""The public engine adapter preserves terminal stream failure semantics."""
from types import SimpleNamespace
import unittest

from openagent_core.engine import AgentExecutor


class _Agent:
    def __init__(self, events):
        self.events = events

    async def run_stream(self, *_args, **_kwargs):
        for event in self.events:
            yield event


class _Policy:
    async def authorize(self, *_args, **_kwargs):
        return True


class _Store:
    def __init__(self):
        self.events = []

    async def append_event(self, run_id, kind, payload):
        self.events.append((run_id, kind, payload))


class EngineExecutor(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.store = _Store()
        self.runtime = SimpleNamespace(
            settings=SimpleNamespace(environment={}),
            services=SimpleNamespace(authorizer=_Policy(), store=self.store)
        )
        self.context = SimpleNamespace(
            tenant_id="tenant", session_id="session", agent_id="agent",
            audience=(), author=SimpleNamespace(kind="user", key="alice"),
        )
        self.request = SimpleNamespace(
            input="hello", session_id="session", run_id="run",
            model_ref=None, attachments=(),
        )

    async def test_diskless_asset_publisher_requires_a_host_namespace_and_the_producing_run(self):
        from openagent_core.artifacts import OpaqueOutputPublisher

        ident = "art_" + "1" * 32
        calls = []
        class Publisher:
            reference_schemes = frozenset({"library"})

            async def publish_reference(inner, context, reference):
                calls.append(reference)
                return {"artifact_id": ident}

            async def resolve_session_output(inner, context, run, asset):
                if (context, run, asset) != (self.context, "run", ident):
                    raise PermissionError()
                return {"artifact_id": ident, "mime_type": "image/png", "filename": "asset.png"}

        publisher = Publisher()
        self.runtime.service = lambda key: publisher if key is OpaqueOutputPublisher else None
        self.runtime.authorize = self.runtime.services.authorizer.authorize
        for ref in ("library:asset-17", "/private/source.png", "file:private", "https://example.invalid/icon",
                    "other:asset-17", "library:../source"):
            agent = _Agent([{"kind": "done", "text": "Picture. [IMAGE:" + ref + "]"}])
            await AgentExecutor(agent).execute(self.request, self.context, self.runtime)
            result = self.store.events[-1][2]
            self.assertEqual([item["artifact_id"] for item in result["attachments"]],
                             [ident] if ref == "library:asset-17" else [])
        self.assertEqual(calls, ["library:asset-17"])
        self.request.run_id = "other"
        await AgentExecutor(_Agent([{"kind":"done","text":"[IMAGE:library:asset-17]"}])).execute(
            self.request, self.context, self.runtime)
        self.assertEqual(self.store.events[-1][2]["attachments"], [])

    async def test_errored_done_is_a_failed_run_and_is_not_published(self):
        executor = AgentExecutor(_Agent([
            {"kind": "delta", "text": "partial"},
            {"kind": "done", "text": "internal detail", "errored": True,
             "error_public": "PRIVATE arbitrary detail", "error_code":"model_unavailable"},
        ]))
        with self.assertRaisesRegex(RuntimeError, "selected AI model is unavailable"):
            await executor.execute(self.request, self.context, self.runtime)
        self.assertEqual(
            ["delta"],
            [payload["kind"] for _, kind, payload in self.store.events if kind == "run.stream"],
        )

    async def test_explicit_empty_final_is_not_satisfied_by_progress(self):
        agent = _Agent([
            {"kind": "delta", "text": "Checking."},
            {"kind": "done", "text": "Checking.", "final_answer": {"text": ""}},
        ])
        executor = AgentExecutor(agent, require_final_answer=True)
        with self.assertRaisesRegex(RuntimeError, "did not produce a final answer"):
            await executor.execute(self.request, self.context, self.runtime)
        self.assertEqual(["delta"], [p["kind"] for _, kind, p in self.store.events if kind == "run.stream"])

    async def test_successful_done_remains_a_success(self):
        executor = AgentExecutor(_Agent([
            {"kind": "delta", "text": "hello"},
            {"kind": "done", "text": "hello"},
        ]))
        self.assertEqual("hello", await executor.execute(self.request, self.context, self.runtime))

    async def test_required_final_answer_accepts_only_attested_file_delivery_without_text(self):
        from hashlib import sha256

        from openagent_core.artifacts import OpaqueOutputPublisher

        ident = "art_" + "3" * 32
        marker = "[FILE:library:fixture]"
        file = {"artifact_id": ident, "filename": "fixture.txt", "mime_type": "text/plain",
                "kind": "file", "size_bytes": 4, "sha256": sha256(b"test").hexdigest()}

        class Publisher:
            reference_schemes = frozenset({"library"})

            async def publish_reference(inner, context, reference):
                self.assertEqual((context, reference), (self.context, "library:fixture"))
                return {"artifact_id": ident}

            async def resolve_session_output(inner, context, run, asset):
                self.assertEqual((context, run, asset), (self.context, "run", ident))
                return file

        publisher = Publisher()
        self.runtime.service = lambda key: publisher if key is OpaqueOutputPublisher else None
        self.runtime.authorize = self.runtime.services.authorizer.authorize
        done = {"kind": "done", "text": marker, "final_answer": {"text": marker}}
        executor = AgentExecutor(_Agent([done]), require_final_answer=True)
        self.assertEqual("", await executor.execute(self.request, self.context, self.runtime))
        self.assertEqual({"text": "", "parts": [{"kind": "attachment", "attachment": file}],
                          "attachments": [file]}, self.store.events[-1][2]["final_answer"])

        for frame in ({**done, "final_answer": {"text": ""}}, {**done, "final_answer": None},
                      {"kind": "done", "text": ""}, {"kind": "delta", "text": marker}):
            with self.subTest(frame=frame):
                executor = AgentExecutor(_Agent([frame]), require_final_answer=True)
                with self.assertRaisesRegex(RuntimeError, "did not produce a final answer"):
                    await executor.execute(self.request, self.context, self.runtime)

    async def test_output_marker_without_publisher_never_opens_arbitrary_file(self):
        self.assertIn("unavailable",await AgentExecutor(_Agent([
            {"kind":"done","text":"Result [FILE:/private/not-authorized.csv]"}
        ])).execute(self.request,self.context,self.runtime))
        frame=self.store.events[-1][2]
        self.assertEqual([],frame["attachments"])
        self.assertNotIn("/private",str(frame))

    async def test_runtime_tool_without_publisher_fails_without_filesystem_inspection(self):
        from unittest.mock import patch
        from openagent_core.runtime import execution_scope
        from openagent_core.mcp.servers.attachments.adapters import build_runtime_toolkit
        self.runtime.service=lambda _key:None
        with execution_scope(self.runtime,self.context,"run"), patch("pathlib.Path.resolve",side_effect=AssertionError("implicit filesystem lookup")):
            reply=await build_runtime_toolkit().tools[0]("/private/sentinel.csv")
        self.assertFalse(reply["ok"])
        self.assertIn("capability is unavailable",reply["error"])

    async def test_host_file_delivery_errors_preserve_answer_but_revocation_never_publishes(self):
        for error in (FileNotFoundError, PermissionError, ValueError, LookupError):
            with self.subTest(error=error.__name__):
                async def publish(*_args):raise error("PRIVATE PATH")
                self.runtime.service=lambda _key:SimpleNamespace(publish=publish)
                agent=_Agent([{"kind":"done","text":"Valid answer. [FILE:/not-an-authorized-file.csv]"}])
                agent.memory_db=SimpleNamespace(db_path="/tmp/attachment-test/state.sqlite")
                result=await AgentExecutor(agent).execute(self.request,self.context,self.runtime)
                self.assertIn("Valid answer.",result)
                self.assertIn("attachment is unavailable",result)
                self.assertNotIn("PRIVATE",result)
        allowed=True
        async def authorize(*_args,**_kwargs):return allowed
        async def revoke(*_args):
            nonlocal allowed
            allowed=False
            raise PermissionError("PRIVATE PATH")
        self.runtime.services.authorizer=SimpleNamespace(authorize=authorize)
        self.runtime.service=lambda _key:SimpleNamespace(publish=revoke)
        self.store.events.clear()
        with self.assertRaises(PermissionError):
            await AgentExecutor(agent).execute(self.request,self.context,self.runtime)
        self.assertEqual([],self.store.events)

    async def test_unavailable_unselected_preview_does_not_abort_or_taint_final_answer(self):
        async def publish(*_args): raise LookupError("private preview path")
        self.runtime.service = lambda _key: SimpleNamespace(publish=publish)
        agent = _Agent([{"kind": "done", "text": "[IMAGE:/private/preview.png]Done.",
            "final_answer": {"text": "Done."}}])
        agent.memory_db = SimpleNamespace(db_path="/tmp/attachment-test/state.sqlite")
        result = await AgentExecutor(agent).execute(self.request, self.context, self.runtime)
        self.assertEqual("Done.", result)
        self.assertEqual("Done.", self.store.events[-1][2]["final_answer"]["text"])


if __name__ == "__main__":
    unittest.main()
