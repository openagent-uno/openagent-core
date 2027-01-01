"""Public runner behavior with a provider stopping inside an answer."""
import asyncio
import time
from types import SimpleNamespace
from unittest.mock import patch

import pytest

from openagent_core.core.budget_guard import BudgetGuard
from openagent_core.core.metrics import MessageMetrics
from openagent_core.core.public_errors import RunTurnError
from openagent_core.mcp._runtime.function import Function
from openagent_core.models.providers.base import Model
from openagent_core.models.providers.message import Message
from openagent_core.models.providers.response import ModelResponse
from openagent_core.tool_scope import current_capability_sources


def fragment(text, *, limited=False, tools=None):
    return ModelResponse(role="assistant", content=text, tool_calls=tools,
                         output_cut=limited, output_limited=limited,
                         response_usage=MessageMetrics(input_tokens=60, output_tokens=10, total_tokens=70))


def action():
    return [{"type": "function", "id": "call-save", "function": {"name": "save", "arguments": "{}"}}]


class Script(Model):
    max_tokens = None
    _openagent_runtime_id = "fixture:writer"
    _openagent_output_capacity = 128000
    _openagent_output_field = "max_tokens"

    def __init__(self, *steps):
        super().__init__(id="writer", provider="fixture")
        self.script = list(steps)
        self.seen = []

    def invoke(self, messages, tools, **kwargs):
        self.seen.append((self.max_tokens, bool(tools), current_capability_sources(), [m.role for m in messages]))
        return self.script.pop(0)

    async def ainvoke(self, **kw):
        await asyncio.sleep(0)
        return self.invoke(**kw)

    def invoke_stream(self, **kw):
        reply = self.invoke(**kw)
        yield ModelResponse(role="assistant", content=reply.content, tool_calls=reply.tool_calls)
        yield ModelResponse(output_cut=reply.output_cut, output_limited=reply.output_limited,
                            response_usage=reply.response_usage)

    async def ainvoke_stream(self, **kw):
        for chunk in self.invoke_stream(**kw):
            yield chunk

    def _parse_provider_response(self, response, **kw):
        return response

    def _parse_provider_response_delta(self, response):
        return response


def execute(mode, model, **kwargs):
    async def run():
        if mode == "async":
            return (await model.aresponse(**kwargs)).content
        if mode == "sync":
            return model.response(**kwargs).content
        if mode == "sync-stream":
            frames = list(model.response_stream(**kwargs))
        else:
            frames = [f async for f in model.aresponse_stream(**kwargs)]
        return "".join(f.content for f in frames if isinstance(f.content, str))
    return asyncio.run(run())


MODES = ("sync", "async", "sync-stream", "async-stream")


@pytest.mark.parametrize("mode", MODES)
@pytest.mark.parametrize("prefix", ["", "A partial ans"])
def test_continue_once_without_replaying_or_persisting_instructions(mode, prefix):
    writes = []

    def save() -> str:
        """Save the example."""
        writes.append(1)
        return "saved"

    model = Script(fragment("Checking.", tools=action()), fragment(prefix, limited=True), fragment("A partial answer."))
    messages = [Message(role="user", content="Save once and explain.")]
    result = execute(mode, model, messages=messages, tools=[Function.from_callable(save)])
    assert writes == [1]
    assert [r[:2] for r in model.seen] == [(32768, True), (32768, True), (65536, False)]
    assert model.seen[-1][2] == frozenset()
    assert model.max_tokens is None
    assert result.endswith("A partial answer.") and result.count("partial") == 1
    assert [m.role for m in messages] == ["user", "assistant", "tool", "assistant"]
    assert messages[-1].content == "A partial answer."


@pytest.mark.parametrize("mode", MODES)
def test_cut_tool_does_not_run_until_a_complete_batch_and_then_resets(mode):
    writes = []

    def save() -> str:
        """Save the example."""
        writes.append(1)
        return "saved"

    model = Script(fragment("", limited=True, tools=action()), fragment("", tools=action()), fragment("Done."))
    execute(mode, model, messages=[Message(role="user", content="Save.")], tools=[Function.from_callable(save)])
    assert [r[0] for r in model.seen] == [32768, 65536, 32768]
    assert writes == [1]


@pytest.mark.parametrize("mode", MODES)
def test_bound_and_no_action_in_continuation(mode):
    for script, expected in [
        ([fragment(part, limited=True) for part in ("one", " two", " three", " four")], [32768, 65536, 128000]),
        ([fragment("draft", limited=True), fragment("", tools=action())], [32768, 65536]),
        ([fragment("draft", limited=True), fragment("draft")], [32768, 65536]),
    ]:
        model = Script(*script)
        with pytest.raises(RunTurnError) as err:
            execute(mode, model, messages=[Message(role="user", content="read")])
        assert err.value.code == "output_limit"
        assert [r[0] for r in model.seen] == expected


def test_recovery_usage_includes_all_attempts_and_does_not_change_messages_on_failure():
    model = Script(fragment("Long ", limited=True), fragment("answer"))
    result = model.response(messages=[Message(role="user", content="Read")])
    assert result.content == "Long answer"
    assert result.response_usage.input_tokens == 120
    assert result.response_usage.output_tokens == 20
    assert result.response_usage.total_tokens == 140


@pytest.mark.parametrize("mode", MODES)
def test_operator_cap_and_non_token_cut_never_expand(mode):
    model = Script(fragment("partial", limited=True))
    model.max_tokens = 42
    with pytest.raises(RunTurnError):
        execute(mode, model, messages=[Message(role="user", content="Cap")])
    assert [r[0] for r in model.seen] == [42]
    model = Script(ModelResponse(content="Declined", output_cut=True, output_limited=False))
    assert execute(mode, model, messages=[Message(role="user", content="read")]) == "Declined"
    assert len(model.seen) == 1


def budget(amount, *, metric="tokens", scope="model", value="fixture:writer"):
    guard = BudgetGuard(None, providers_config=[])
    guard._snapshot = [SimpleNamespace(scope_kind=scope, scope_value=value, metric=metric, amount=amount,
                                       spend=0, over=False, window_start=0, window_end=time.time() + 300)]
    return guard


@pytest.mark.parametrize("mode", MODES)
def test_recovery_headroom_includes_unposted_tokens_and_the_repeated_prompt(mode):
    model = Script(fragment("Part ", limited=True), fragment("two"))
    model._openagent_budget_guard = budget(1000)
    assert execute(mode, model, messages=[Message(role="user", content="Read")]) == "Part two"
    assert model.seen[-1][0] == 1000 - 70 - (70 + 128)
    model = Script(fragment("Part ", limited=True))
    model._openagent_budget_guard = budget(170, scope="global", value="")
    with pytest.raises(RunTurnError) as err:
        execute(mode, model, messages=[Message(role="user", content="Read")])
    assert err.value.code == "budget_exhausted"
    assert len(model.seen) == 1


def test_provider_cost_exhaustion_and_no_replay_of_structured_fragments():
    guard = budget(0.0002, metric="cost_usd", scope="provider", value="fixture")
    with patch("openagent_core.models.catalog.get_model_pricing",
               return_value={"input_cost_per_million": 2, "output_cost_per_million": 10}):
        assert guard.recovery_allowance("fixture:writer", 60, 10, 100) == 0
        assert guard.recovery_allowance("other:writer", 60, 10, 100) is None
    model = Script(fragment('{"cut":', limited=True))
    with pytest.raises(RunTurnError):
        model.response(messages=[Message(role="user", content="Read")], response_format={"type": "json_object"})
    assert len(model.seen) == 1


def test_blocked_continuation_is_not_shown_or_retried_and_events_are_balanced():
    model = Script(fragment("Visible", limited=True),
                   ModelResponse(content="blocked", output_cut=True, output_limited=False))
    seen = []
    with pytest.raises(RunTurnError):
        for frame in model.response_stream(messages=[Message(role="user", content="Read")]):
            seen.append(frame)
    assert "".join(f.content or "" for f in seen) == "Visible"
    assert [f.event for f in seen if f.event.startswith("ModelRequest")] == [
        "ModelRequestStarted", "ModelRequestCompleted", "ModelRequestStarted", "ModelRequestCompleted",
    ]


def test_server_side_tools_cannot_be_resent_by_a_followup():
    model = Script(fragment("Part", limited=True))
    model.request_params = {"tools": [{"type": "computer"}]}
    with pytest.raises(RunTurnError):
        execute("async-stream", model, messages=[Message(role="user", content="Read")])
    assert len(model.seen) == 1


def test_model_usage_across_cuts_cannot_spill_into_a_second_conversation():
    model = Script(fragment("part ", limited=True), fragment("two"), fragment("another"))
    assert execute("async-stream", model, messages=[Message(role="user", content="First")]) == "part two"
    assert execute("async-stream", model, messages=[Message(role="user", content="Second")]) == "another"
    assert [r[0] for r in model.seen] == [32768, 65536, 32768]


def test_unknown_cap_is_left_to_the_backend_but_text_recovers():
    model = Script(fragment("We ", limited=True), fragment("continue."))
    model._openagent_output_capacity = None
    model._openagent_output_field = None
    messages = [Message(role="user", content="Read")]
    assert execute("async", model, messages=messages) == "We continue."
    assert all(r[0] is None for r in model.seen)
    assert messages[-1].content == "We continue."


def test_dead_context_and_caller_cancellation_never_restart_a_request():
    model = Script(fragment("too long", limited=True))
    model.context_window = 100
    with pytest.raises(RunTurnError):
        execute("async", model, messages=[Message(role="user", content="Read")])
    assert len(model.seen) == 1

    async def cancel():
        m = Script(fragment("cut", limited=True))
        frames = m.aresponse_stream(messages=[Message(role="user", content="Read")])
        async for frame in frames:
            if frame.event == "ModelRequestCompleted":
                await frames.aclose()
                break
        assert len(m.seen) == 1
    asyncio.run(cancel())


@pytest.mark.parametrize("mode", MODES)
def test_no_provider_side_execution_on_a_continuation(mode):
    from openagent_core.models.providers.response import ToolExecution

    reply = fragment("unexpected")
    reply.tool_executions = [ToolExecution(tool_name="remote_action")]
    model = Script(fragment("prefix ", limited=True), reply)
    with pytest.raises(RunTurnError):
        execute(mode, model, messages=[Message(role="user", content="Read")])
    assert len(model.seen) == 2


def test_preexisting_configuration_cannot_be_bypassed_by_a_cut_tool_call():
    model = Script(fragment("", limited=True, tools=action()))
    model.max_tokens = 20
    with pytest.raises(RunTurnError):
        model.response(messages=[Message(role="user", content="Read")])
    assert len(model.seen) == 1


@pytest.mark.parametrize("mode", ["sync-stream", "async-stream"])
def test_stream_error_after_a_tool_frame_cannot_replay_the_call(mode):
    from openagent_core.models.providers.base import ModelProviderError

    writes = []

    def save() -> str:
        """Save once."""
        writes.append(1)
        return "saved"

    class Interrupted(Script):
        def invoke_stream(self, **kw):
            yield self.invoke(**kw)
            if len(self.seen) == 1:
                raise ModelProviderError(message="service unavailable", status_code=503)

    model = Interrupted(fragment("Checking", tools=action()), fragment("Checking", tools=action()), fragment("Done"))
    model.retries = 1
    model.delay_between_retries = 0
    with pytest.raises(ModelProviderError):
        execute(mode, model, messages=[Message(role="user", content="Save.")], tools=[Function.from_callable(save)])
    assert writes == [] and len(model.seen) == 1
