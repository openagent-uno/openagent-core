"""A model response cut at its output limit must never execute part of a tool batch."""
import json
import unittest
from types import SimpleNamespace as NS

from openagent_core.core.public_errors import RunTurnError
from openagent_core.models.providers import truncation
from openagent_core.models.providers.base import Model
from openagent_core.models.providers.message import Message
from openagent_core.models.providers.response import ModelResponse
from openagent_core.mcp._runtime.function import Function


def call(index, name, arguments):
    return {"id": f"call-{index}", "type": "function", "function": {"name": name, "arguments": arguments}}


class Scripted(Model):
    """Replays complete provider responses through all four public tool loops."""

    def __init__(self, *responses):
        super().__init__(id="fixture", provider="fixture")
        self.script = list(responses)
        self.seen = []

    def _next(self, messages):
        self.seen.append([(m.role, m.tool_call_id, m.content, json.dumps(m.tool_calls)) for m in messages])
        return self.script.pop(0)

    def invoke(self, messages, **kwargs):
        return self._next(messages)

    async def ainvoke(self, messages, **kwargs):
        return self._next(messages)

    def invoke_stream(self, messages, **kwargs):
        yield from self._pieces(self._next(messages))

    async def ainvoke_stream(self, messages, **kwargs):
        for piece in self._pieces(self._next(messages)):
            yield piece

    @staticmethod
    def _pieces(response):
        # The stop reason comes in a separate closing event, as providers send it.
        yield ModelResponse(role="assistant", content=response.content, tool_calls=response.tool_calls)
        yield ModelResponse(output_cut=response.output_cut)

    def _parse_provider_response(self, response, **kwargs):
        return response

    def _parse_provider_response_delta(self, response):
        return response


MODES = ("sync", "async", "sync-stream", "async-stream")


class TruncatedToolCalls(unittest.IsolatedAsyncioTestCase):
    async def drive(self, mode, *responses):
        written = []

        def save_note(text: str, title: str = "untitled") -> str:
            """Save one note."""
            written.append((title, text))
            return "saved"

        model = Scripted(*responses)
        messages = [Message(role="user", content="Save both notes.")]
        tools = [Function.from_callable(save_note)]
        try:
            if mode == "sync":
                model.response(messages=messages, tools=tools)
            elif mode == "async":
                await model.aresponse(messages=messages, tools=tools)
            elif mode == "sync-stream":
                list(model.response_stream(messages=messages, tools=tools))
            else:
                async for _ in model.aresponse_stream(messages=messages, tools=tools):
                    pass
        except Exception as error:  # noqa: BLE001 - the test inspects the public error
            return written, messages, model, error
        return written, messages, model, None

    async def test_valid_first_call_is_not_executed_when_the_second_is_cut(self):
        def script():
            return (
                ModelResponse(role="assistant", output_cut=True, tool_calls=[
                    call(1, "save_note", '{"text": "first", "title": "one"}'),
                    call(2, "save_note", '{"text": "second, only ha'),
                ]),
                ModelResponse(role="assistant", content="Nothing was saved."),
            )

        for mode in MODES:
            with self.subTest(mode=mode):
                written, messages, model, error = await self.drive(mode, *script())
                self.assertIsNone(error)
                self.assertEqual(written, [])
                results = [m for m in messages if m.role == "tool"]
                self.assertEqual([m.tool_call_id for m in results], ["call-1", "call-2"])
                self.assertTrue(all(m.tool_call_error and m.content == truncation.NOT_EXECUTED for m in results))
                # What the provider receives next must remain valid JSON.
                assistant = next(m for m in messages if m.role == "assistant")
                for item in assistant.tool_calls:
                    json.loads(item["function"]["arguments"])
                self.assertEqual(len(model.seen), 2)

    async def test_arguments_closed_by_the_sdk_are_still_refused(self):
        def script():
            return (
                ModelResponse(role="assistant", output_cut=True,
                              tool_calls=[call(1, "save_note", '{"text": "missing its title"}')]),
                ModelResponse(role="assistant", content="Nothing was saved."),
            )

        for mode in MODES:
            with self.subTest(mode=mode):
                written, *_rest, error = await self.drive(mode, *script())
                self.assertIsNone(error)
                self.assertEqual(written, [])

    async def test_cut_without_a_stop_reason_is_recognised_by_its_open_arguments(self):
        def script():
            return (
                ModelResponse(role="assistant", tool_calls=[
                    call(1, "save_note", '{"text": "first"}'), call(2, "save_note", '{"text": "sec')]),
                ModelResponse(role="assistant", content="Nothing was saved."),
            )

        for mode in MODES:
            with self.subTest(mode=mode):
                written, *_rest, error = await self.drive(mode, *script())
                self.assertIsNone(error)
                self.assertEqual(written, [])

    async def test_a_complete_retry_runs_once(self):
        def script():
            return (
                ModelResponse(role="assistant", output_cut=True, tool_calls=[call(1, "save_note", '{"text": "fi')]),
                ModelResponse(role="assistant", tool_calls=[call(2, "save_note", '{"text": "first"}')]),
                ModelResponse(role="assistant", content="Saved."),
            )

        for mode in MODES:
            with self.subTest(mode=mode):
                written, *_rest, error = await self.drive(mode, *script())
                self.assertIsNone(error)
                self.assertEqual(written, [("untitled", "first")])

    async def test_repeated_cuts_stop_with_a_public_reason(self):
        def script():
            return [ModelResponse(role="assistant", output_cut=True, tool_calls=[call(i, "save_note", '{"text": "x')])
                    for i in range(truncation.MAX_CUT_ROUNDS + 2)]

        for mode in MODES:
            with self.subTest(mode=mode):
                written, _messages, model, error = await self.drive(mode, *script())
                self.assertIsInstance(error, RunTurnError)
                self.assertEqual(error.code, "output_limit")
                self.assertEqual(written, [])
                self.assertEqual(len(model.seen), truncation.MAX_CUT_ROUNDS)

    async def test_a_cut_that_leaves_nothing_is_an_error_and_not_an_empty_answer(self):
        # Seen with a local server: it drops the unfinished call and reports only "length".
        for content in (None, "", "  \n"):
            for mode in MODES:
                with self.subTest(mode=mode, content=content):
                    written, _messages, model, error = await self.drive(
                        mode, ModelResponse(role="assistant", content=content, output_cut=True))
                    self.assertIsInstance(error, RunTurnError)
                    self.assertEqual((error.code, written, len(model.seen)), ("output_limit", [], 1))

    async def test_a_successful_step_resets_the_bound(self):
        def script():
            cut = lambda i: ModelResponse(role="assistant", output_cut=True,  # noqa: E731
                                          tool_calls=[call(i, "save_note", '{"text": "x')])
            good = lambda i: ModelResponse(role="assistant",  # noqa: E731
                                           tool_calls=[call(i, "save_note", '{"text": "ok"}')])
            return cut(1), cut(2), good(3), cut(4), cut(5), good(6), ModelResponse(role="assistant", content="Done.")

        for mode in MODES:
            with self.subTest(mode=mode):
                written, *_rest, error = await self.drive(mode, *script())
                self.assertIsNone(error)
                self.assertEqual(len(written), 2)

    async def test_ordinary_calls_and_plain_long_answers_are_unchanged(self):
        def script():
            return (
                ModelResponse(role="assistant", tool_calls=[
                    call(1, "save_note", '{"text": "a } b", "title": "{["}'), call(2, "save_note", '{"text": "b"}')]),
                ModelResponse(role="assistant", content="A long answer that stops", output_cut=True),
            )

        for mode in MODES:
            with self.subTest(mode=mode):
                written, _messages, _model, error = await self.drive(mode, *script())
                self.assertIsNone(error)
                self.assertCountEqual(written, [("{[", "a } b"), ("untitled", "b")])

    def test_open_json_only_matches_an_unfinished_object(self):
        for text in ('{', '{"a": "b', '{"a": [1, 2', '{"a": "\\"}', '{"a": {"b": 1}'):
            self.assertTrue(truncation._open_json(text), text)
        for text in ('', '{}', None, 'plain', '{"a": 1}{"b": 2}', "{'a': 1}", '{"a": 1} trailing', '[1, 2'):
            self.assertFalse(truncation._open_json(text), text)

    def test_the_marker_is_not_persisted(self):
        self.assertNotIn("output_cut", Message(role="assistant", content="x", output_cut=True).to_dict())


class ProviderStopReasons(unittest.TestCase):
    """Each adapter reports the limit in both of its response paths."""

    def test_openai_chat(self):
        from openai.types.chat import ChatCompletion, ChatCompletionChunk

        from openagent_core.models.providers.openai.chat import OpenAIChat

        model = OpenAIChat(id="fixture", api_key="fixture-only")
        for reason, expected in (("length", True), ("content_filter", True), ("tool_calls", False), ("stop", False)):
            whole = ChatCompletion.model_validate({
                "id": "r", "object": "chat.completion", "created": 1, "model": "fixture", "choices": [
                    {"index": 0, "finish_reason": reason, "message": {"role": "assistant", "content": None}}]})
            chunk = ChatCompletionChunk.model_validate({
                "id": "r", "object": "chat.completion.chunk", "created": 1, "model": "fixture",
                "choices": [{"index": 0, "finish_reason": reason, "delta": {}}]})
            self.assertIs(model._parse_provider_response(whole).output_cut, expected)
            self.assertIs(model._parse_provider_response_delta(chunk).output_cut, expected)

    def test_openai_responses(self):
        from openagent_core.models.providers.openai.responses import OpenAIResponses

        model = OpenAIResponses(id="fixture", api_key="fixture-only")
        usage = NS(input_tokens=5, output_tokens=7, total_tokens=12, input_tokens_details=None,
                   output_tokens_details=None)
        pending = {"id": "f1", "call_id": "call-1", "type": "function",
                   "function": {"name": "save_note", "arguments": '{"text": "x'}}
        response = NS(id="r", status="incomplete", usage=usage, output=[], error=None)
        event = NS(type="response.incomplete", response=response)
        result, left = model._parse_provider_response_delta(event, Message(role="assistant"), pending)
        self.assertTrue(result.output_cut)
        self.assertEqual(result.tool_calls, [pending])
        self.assertEqual(left, {})
        self.assertEqual(result.response_usage.output_tokens, 7)

    def test_anthropic(self):
        from anthropic.types import Message as Reply
        from anthropic.types import MessageStopEvent

        from openagent_core.models.providers.anthropic.claude import Claude

        try:
            from anthropic.lib.streaming import ParsedMessageStopEvent as Stop
        except ImportError:
            from anthropic.lib.streaming import MessageStopEvent as Stop
        self.assertTrue(MessageStopEvent)
        model = Claude(id="fixture", api_key="fixture-only")
        for reason, expected in (("max_tokens", True), ("tool_use", False)):
            reply = Reply.model_validate({
                "id": "m", "type": "message", "role": "assistant", "model": "fixture", "stop_reason": reason,
                "stop_sequence": None, "usage": {"input_tokens": 1, "output_tokens": 1},
                "content": [{"type": "tool_use", "id": "call-1", "name": "save_note", "input": {"text": "x"}}]})
            parsed = model._parse_provider_response(reply)
            self.assertIs(parsed.output_cut, expected)
            self.assertEqual(len(parsed.tool_calls), 1)
            delta = model._parse_provider_response_delta(Stop.model_construct(type="message_stop", message=reply))
            self.assertIs(delta.output_cut, expected)

    def test_gemini_enum_reason(self):
        from google.genai.types import FinishReason

        self.assertTrue(truncation.cut_reason(FinishReason.MAX_TOKENS))
        self.assertFalse(truncation.cut_reason(FinishReason.STOP))
        self.assertFalse(truncation.cut_reason(None))


if __name__ == "__main__":
    unittest.main()
