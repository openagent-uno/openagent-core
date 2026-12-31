"""A native stream can finish without ever sending a text delta."""

import unittest
from unittest.mock import AsyncMock, patch

from openagent_core.core._run_state.agent import RunCompletedEvent, RunOutput
from openagent_core.models.native_provider import NativeProvider


class _Runner:
    id = "fixture-root"

    def __init__(self, answer):
        self.answer = answer
        self.calls = []

    def arun(self, prompt, *, stream=False, **kwargs):
        self.calls.append("stream" if stream else "generate")
        if stream:
            return self._events(kwargs["session_id"])
        return self._empty_completion()

    async def _events(self, session_id):
        yield RunCompletedEvent(
            session_id=session_id, run_id="run", agent_id=self.id, final_answer=self.answer,
        )

    async def _empty_completion(self):
        return RunOutput(content="")


class NativeEmptyAnswer(unittest.IsolatedAsyncioTestCase):
    def _stream(self, runner, capture):
        native = NativeProvider("openai:fixture", api_key="fixture-only")
        self.enterContext(patch.object(native, "_ensure_team", return_value=None))
        self.enterContext(patch.object(native, "_ensure_agent", return_value=runner))
        return native.stream(
            [{"role": "user", "content": "Read the sample count."}],
            session_id="sample-count", on_final_answer=capture,
        )

    async def test_completion_without_deltas_uses_attested_answer_without_replay(self):
        runner = _Runner({"text": "There are 41 samples."})
        capture = AsyncMock()
        chunks = [chunk async for chunk in self._stream(runner, capture)]

        self.assertEqual(runner.calls, ["stream"])
        self.assertEqual(chunks, ["There are 41 samples."])
        capture.assert_awaited_once_with({"text": "There are 41 samples."})

    async def test_empty_generate_after_empty_stream_fails_without_another_attempt(self):
        runner = _Runner(None)
        capture = AsyncMock()
        chunks = []
        with self.assertRaises(RuntimeError):
            async for chunk in self._stream(runner, capture):
                chunks.append(chunk)

        self.assertEqual(runner.calls, ["stream", "generate"])
        self.assertEqual(chunks, [])
        capture.assert_not_awaited()


class NativeToolReply(unittest.IsolatedAsyncioTestCase):
    async def _run(self, *, stream, reject_synthesis):
        from openagent_core.core._runner.agent.agent import Agent as Runner
        from openagent_core.core.public_errors import classify_run_error
        from openagent_core.models.providers.base import Model
        from openagent_core.models.providers.response import ModelResponse
        from openagent_core.tool_scope import current_capability_sources

        writes, requests = [], []

        def write_value() -> str:
            """Record a value once."""
            writes.append(1)
            return "recorded"

        class Script(Model):
            def invoke(self, **kwargs):
                raise AssertionError("Unexpected synchronous call")

            def invoke_stream(self, **kwargs):
                raise AssertionError("Unexpected synchronous call")

            async def ainvoke(self, *, messages, tools=None, **kwargs):
                requests.append((messages[-1].role, bool(tools), current_capability_sources()))
                call = {"id": "write-1", "type": "function",
                        "function": {"name": "write_value", "arguments": "{}"}}
                if tools and messages[-1].role == "tool":
                    return ModelResponse(role="assistant", content="")
                if tools or reject_synthesis:
                    return ModelResponse(role="assistant", content="Checking.", tool_calls=[call])
                return ModelResponse(role="assistant", content="Recorded.")

            async def ainvoke_stream(self, **kwargs):
                yield await self.ainvoke(**kwargs)

            def _parse_provider_response(self, response, **kwargs):
                return response

            def _parse_provider_response_delta(self, response):
                return response

        runner = Runner(name="fixture", model=Script(id="fixture", provider="fixture"),
                        tools=[write_value], retries=2, delay_between_retries=0, markdown=False)
        native = NativeProvider("openai:fixture", api_key="fixture-only")
        self.addAsyncCleanup(native.shutdown)
        messages = [{"role": "user", "content": "Record a value."}]

        async def collect():
            if stream:
                return "".join([text async for text in native.stream(messages, session_id="test")])
            response = await native.generate(messages, session_id="test")
            self.assertEqual(response.final_answer, {"text": "Recorded."})
            return response.content

        with patch.object(native, "_ensure_team", return_value=None), patch.object(native, "_ensure_agent", return_value=runner):
            if reject_synthesis:
                with self.assertRaises(RuntimeError) as raised:
                    await collect()
                self.assertEqual(classify_run_error(raised.exception).code, "incomplete_after_tools")
            else:
                self.assertEqual(await collect(), "Checking.\n\nRecorded.")
        self.assertEqual(writes, [1])
        self.assertEqual([(role, tools) for role, tools, _ in requests],
                         [("user", True), ("tool", True), ("user", False)])
        self.assertEqual(requests[-1][-1], frozenset())

    async def test_native_generate_finishes_inside_the_tool_run(self):
        await self._run(stream=False, reject_synthesis=False)

    async def test_synthesis_cannot_dispatch_an_action_or_retry_the_run(self):
        for stream in (False, True):
            with self.subTest(stream=stream):
                await self._run(stream=stream, reject_synthesis=True)
