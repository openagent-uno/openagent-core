"""Exercise the native runner; script only the external model response boundary."""
from contextlib import asynccontextmanager
import tempfile
from pathlib import Path
import unittest
from unittest.mock import patch

from openagent_core import ExecutionContext, PrincipalRef, RunRequest, Runtime, RuntimeServices, RuntimeSettings
from openagent_core.core.execution_policy import set_execution_policy, reset_execution_policy
from openagent_core.engine import Agent, AgentExecutor
from openagent_core.memory.store.sqlite import SqliteDb
from openagent_core.models.native_provider import NativeProvider, _max_tool_calls_per_run
from openagent_core.models.providers.base import Model
from openagent_core.models.providers.response import ModelResponse
from openagent_storage_sqlite import SqliteRuntimeStore


class LongToolRuns(unittest.IsolatedAsyncioTestCase):
    async def run_document_work(self, environment, policy=None):
        completed = []
        def prepare_page() -> str:
            """Perform the next deterministic document preparation step."""
            completed.append("prepare")
            return "prepared"
        def deliver_document() -> str:
            """Deliver the prepared document to its authorized recipient."""
            completed.append("deliver")
            return "delivered"
        class ProviderIO(Model):
            def __init__(self):
                super().__init__(id="fixture", provider="fixture")
                self.previous_completed = -1
            def invoke(self, *a, **k): raise AssertionError("no network")
            def invoke_stream(self, *a, **k): raise AssertionError("no network")
            async def ainvoke(self, *a, **k):
                return ModelResponse(role="assistant", content='{"summary":"Document prepared.","topics":["document"]}')
            async def ainvoke_stream(self, *a, **k):
                if "deliver" in completed:
                    yield ModelResponse(role="assistant", content="Document delivered.")
                elif not k.get("tools") or len(completed) == self.previous_completed:
                    yield ModelResponse(role="assistant", content="Stopped by explicit budget.")
                else:
                    self.previous_completed = len(completed)
                    name = "prepare_page" if len(completed) < 61 else "deliver_document"
                    yield ModelResponse(role="assistant", tool_calls=[{"id": f"call-{len(completed)}",
                        "type": "function", "function": {"name": name, "arguments": "{}"}}])
            def _parse_provider_response(self, response, **k): return response
            def _parse_provider_response_delta(self, response): return response
        token = set_execution_policy(policy or {})
        try:
            with tempfile.TemporaryDirectory() as directory, patch(
                "openagent_core.models.native_provider.runtime_environment", return_value=environment):
                native = NativeProvider("openai:fixture", api_key="fixture-only",
                    db_path=str(Path(directory) / "runtime.sqlite"))
                try:
                    with patch.object(native, "_build_runtime_model", return_value=ProviderIO()), patch.object(
                        native, "_compatible_mcp_toolkits", return_value=([prepare_page, deliver_document], [])):
                        text = "".join([chunk async for chunk in native.stream(
                            [{"role": "user", "content": "Prepare and deliver the document."}],
                            session_id="document-work")])
                finally:
                    await native.shutdown()
        finally:
            reset_execution_policy(token)
        return completed, text

    async def test_normal_document_work_can_deliver_after_sixty_tools(self):
        completed, text = await self.run_document_work({})
        self.assertEqual(completed, ["prepare"] * 61 + ["deliver"])
        self.assertEqual(text, "Document delivered.")

    @asynccontextmanager
    async def _empty_tool_tail(self, synthesis_text):
        question = "Read the current sample count."
        calls, streamed, synthesis = [], [], []

        def read_count() -> str:
            """Read the recorded sample count."""
            calls.append("read_count")
            return "41"

        class ProviderIO(Model):
            def __init__(self):
                super().__init__(id="fixture", provider="fixture")

            def invoke(self, **kwargs):
                raise AssertionError("Unexpected synchronous provider request")

            def invoke_stream(self, **kwargs):
                raise AssertionError("Unexpected synchronous provider stream")

            async def ainvoke_stream(self, *, messages, **kwargs):
                streamed.append((messages[-1].role, messages[-1].content))
                if len(streamed) == 1:
                    yield ModelResponse(role="assistant", content="I will check.")
                    yield ModelResponse(role="assistant", tool_calls=[{
                        "id": "count-1", "type": "function",
                        "function": {"name": "read_count", "arguments": "{}"},
                    }])
                else:
                    # The next provider request finishes normally with no prose.
                    yield ModelResponse(role="assistant", content="")

            async def ainvoke(self, *, messages, tools=None, **kwargs):
                synthesis.append(([(m.role, m.content) for m in messages], tuple(tools or ())))
                return ModelResponse(role="assistant", content=synthesis_text)

            def _parse_provider_response(self, response, **kwargs):
                return response

            def _parse_provider_response_delta(self, response):
                return response

        directory = Path(self.enterContext(tempfile.TemporaryDirectory()))
        native = NativeProvider("openai:fixture", api_key="fixture-only",
                                db_path=str(directory / "runtime.sqlite"))
        agent = Agent(name="fixture", model=native)
        self.addAsyncCleanup(agent.shutdown)
        await agent.initialize()
        native.set_mcp_toolkits([read_count])
        with patch.object(native, "_build_runtime_model", side_effect=ProviderIO):
            yield agent, question, directory

        self.assertEqual(calls, ["read_count"])
        self.assertEqual(streamed, [("user", question), ("tool", "41")])
        self.assertEqual(len(synthesis), 1)
        messages, tools = synthesis[0]
        self.assertFalse(tools)
        self.assertEqual(messages.count(("user", question)), 1)
        self.assertIn(("tool", "41"), messages)
        self.assertNotIn(question, messages[-1][1])
        self.assertIn("Do not repeat actions", messages[-1][1])

    async def _run_empty_tool_tail(self, synthesis_text):
        async with self._empty_tool_tail(synthesis_text) as (agent, question, _):
            events = [event async for event in agent.run_stream(question, session_id="sample-count")]
        self.assertEqual(events[-1]["kind"], "done")
        self.assertEqual(sum(event["kind"] == "done" for event in events), 1)
        return events[-1]

    async def test_empty_stream_after_progress_and_tool_synthesizes_once_without_tools(self):
        answer = "There are 41 samples."
        done = await self._run_empty_tool_tail(answer)
        self.assertFalse(done.get("errored"))
        self.assertEqual(done["final_answer"], {"text": answer})
        self.assertEqual(done["text"], "I will check.\n\n" + answer)

    async def test_empty_synthesis_after_tool_fails_without_replaying_the_tool(self):
        done = await self._run_empty_tool_tail("")
        self.assertTrue(done.get("errored"))
        self.assertEqual(done["error_code"], "incomplete_after_tools")
        self.assertIsNone(done.get("final_answer"))

    async def test_runtime_keeps_the_tool_run_and_only_publishes_completed_answers(self):
        class Policy:
            async def authorize(self, *args, **kwargs):
                return True

        principal = PrincipalRef("host", "tenant", "user")
        context = ExecutionContext(principal, principal, principal, "sample-count", "fixture", (principal,))
        for external in (False, True):
            for answer in ("There are 41 samples.", ""):
                with self.subTest(external=external, answer=answer):
                    async with self._empty_tool_tail(answer) as (agent, question, directory):
                        executor = AgentExecutor(agent, owns_agent=False, require_final_answer=True)
                        runtime = Runtime(
                            RuntimeSettings("fixture", None if external else directory),
                            RuntimeServices(SqliteRuntimeStore(directory / "state.sqlite"), executor, Policy()),
                            modules=(executor,),
                        )
                        await runtime.start()
                        try:
                            await runtime.submit(RunRequest("run", context.session_id, "request", question), context)
                            record = await runtime.wait("run", context)
                            final = await runtime.final_answer("run", context)
                            events = await runtime.events("run", 0, context)
                        finally:
                            await runtime.close()

                    done = [e.payload for e in events if e.kind == "run.stream" and e.payload["kind"] == "done"]
                    if answer:
                        self.assertEqual(record.status, "success")
                        self.assertEqual(record.output, "I will check.\n\n" + answer)
                        self.assertEqual(final.final_answer["text"], answer)
                        self.assertEqual([frame["final_answer"] for frame in done], [final.final_answer])
                    else:
                        self.assertEqual(record.status, "failed")
                        self.assertEqual(record.output["error_code"], "incomplete_after_tools")
                        self.assertIsNone(final.final_answer)
                        self.assertEqual(done, [])

                    history = directory / "runtime.sqlite"
                    if external:
                        # The compaction probe may create an empty SQLite file when
                        # a provider path is configured. No native session is stored.
                        if history.exists():
                            self.assertEqual(history.stat().st_size, 0)
                        continue
                    # A second native run with the same ID could overwrite the
                    # original tool call and result while the stream looks correct.
                    store = SqliteDb(db_file=str(history))
                    try:
                        session = store.get_session(context.session_id)
                        self.assertEqual([run.run_id for run in session.runs], ["run"])
                        messages = session.runs[0].messages
                        self.assertEqual([m.content for m in messages if m.role == "user"], [question])
                        self.assertEqual([call["id"] for m in messages for call in m.tool_calls or ()], ["count-1"])
                        results = [(m.tool_call_id, m.content) for m in messages if m.role == "tool"]
                        self.assertEqual(results, [("count-1", "41")])
                        if answer:
                            self.assertEqual(messages[-1].content, answer)
                    finally:
                        store.close()

    async def test_explicit_operator_limit_still_stops_execution(self):
        for environment, policy in [({"OPENAGENT_MAX_TOOL_CALLS_PER_RUN": "3"}, None),
                                    ({}, {"max_tool_calls": 3})]:
            with self.subTest(environment=environment, policy=policy):
                completed, text = await self.run_document_work(environment, policy)
                self.assertEqual(completed, ["prepare"] * 3)
                self.assertEqual(text, "Stopped by explicit budget.")

    async def test_bad_operator_setting_keeps_the_fail_safe(self):
        with patch("openagent_core.models.native_provider.runtime_environment",
                   return_value={"OPENAGENT_MAX_TOOL_CALLS_PER_RUN": "misspelled"}):
            self.assertEqual(_max_tool_calls_per_run(), 60)

    async def test_lean_background_profiles_keep_their_limits(self):
        with patch("openagent_core.models.native_provider.runtime_environment", return_value={}), patch(
            "openagent_core.core.execution_profile.lean_local_event_active", return_value=True):
            for task, expected in [(False, 10), (True, 40)]:
                with self.subTest(task=task), patch(
                    "openagent_core.core.execution_profile.lean_local_task_active", return_value=task):
                    self.assertEqual(_max_tool_calls_per_run(), expected)
