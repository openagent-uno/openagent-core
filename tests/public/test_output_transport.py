"""Adapter stop signals at the same boundaries the tool loops consume."""

import json
from types import SimpleNamespace as NS

import pytest

from openagent_core.models.providers.message import Message


def _check(response, cut, limited):
    assert response.output_cut is cut
    if cut:
        assert response.output_limited is limited
    else:
        assert not response.output_limited


@pytest.mark.parametrize("reason,cut,limited", [
    ("length", True, True), ("content_filter", True, False), ("stop", False, False),
])
def test_compatible_chat(reason, cut, limited):
    from openai.types.chat import ChatCompletion, ChatCompletionChunk
    from openagent_core.models.providers.openai.chat import OpenAIChat
    from openagent_core.models.providers.groq.groq import Groq
    from openagent_core.models.providers.deepseek.deepseek import DeepSeek

    common = dict(id="r", created=1, model="fixture")
    choice = dict(index=0, finish_reason=reason)
    whole = ChatCompletion.model_validate(dict(
        **common, object="chat.completion", choices=[dict(**choice, message=dict(role="assistant", content="part"))]))
    chunk = ChatCompletionChunk.model_validate(dict(
        **common, object="chat.completion.chunk", choices=[dict(**choice, delta={})]))
    for model in (OpenAIChat(), DeepSeek(), Groq()):
        _check(model._parse_provider_response(whole), cut, limited)
        if isinstance(model, Groq):
            chunk = NS(choices=chunk.choices, x_groq=None)
        _check(model._parse_provider_response_delta(chunk), cut, limited)


@pytest.mark.parametrize("reason", ["max_output_tokens", "content_filter", None])
def test_responses_preserves_incomplete_status_and_stops_pending_actions(reason):
    from openagent_core.models.providers.openai.responses import OpenAIResponses

    model = OpenAIResponses()
    call = NS(type="function_call", id="f", call_id="c", name="save", arguments="{}")
    reply = NS(id="r", status="incomplete", output=[call], error=None, usage=None,
               incomplete_details=NS(reason=reason) if reason else None)
    whole = model._parse_provider_response(reply)
    event = NS(type="response.incomplete", response=reply)
    chunk, pending = model._parse_provider_response_delta(event, Message(role="assistant"), whole.tool_calls[0])
    assert not pending and chunk.tool_calls == whole.tool_calls
    for result in (whole, chunk):
        _check(result, True, reason == "max_output_tokens")


@pytest.mark.parametrize("reason", ["MAX_TOKENS", "SAFETY", "STOP"])
def test_gemini_preserves_explicit_ceilings_and_finish_enum(reason):
    from google.genai.types import Candidate, GenerateContentResponse, FinishReason
    from openagent_core.models.providers.google.gemini import Gemini

    original = {"max_output_tokens": 777}
    model = Gemini(generation_config=original)
    assert model.get_request_params()["config"].max_output_tokens == 777
    assert original == {"max_output_tokens": 777}
    reply = GenerateContentResponse(candidates=[Candidate(finish_reason=FinishReason(reason))])
    for result in (model._parse_provider_response(reply), model._parse_provider_response_delta(reply)):
        _check(result, reason != "STOP", reason == "MAX_TOKENS")


def test_gemini_interactions_stream_blocks_provider_budget_stop():
    from openagent_core.models.providers.google.gemini_interactions import GeminiInteractions, interaction_types

    if interaction_types is None:
        pytest.skip("Optional Interactions SDK unavailable")
    event = interaction_types.InteractionCompletedEvent.model_construct(
        event_type="interaction.completed", interaction=NS(status="budget_exceeded"))
    result, state = GeminiInteractions()._parse_provider_response_delta(event, Message(role="assistant"), {})
    _check(result, True, False)
    assert state["completed"]


def test_gemini_interactions_never_replay_background_or_spending_stops():
    from openagent_core.models.providers.google.gemini_interactions import GeminiInteractions
    from openagent_core.core.runtime_errors import ModelProviderError

    model = GeminiInteractions()
    limited = NS(status="incomplete", errors=[NS(code="MAX_TOKENS")])
    _check(model._parse_provider_response(limited), True, True)
    for reason in ("incomplete", "budget_exceeded", "requires_continuation"):
        with pytest.raises(ModelProviderError):
            model._parse_provider_response(NS(status=reason))
    with pytest.raises(ModelProviderError):
        GeminiInteractions(agent="fixture")._parse_provider_response(limited)


def _events(stream):
    return [json.loads(chunk[6:])["choices"][0]["finish_reason"] for chunk in stream if "[DONE]" not in chunk][-1]


def test_claude_subscription_limit_precedence_and_stops():
    from openagent_core.subscriptions.claude import translate

    request = dict(model="fixture", messages=[{"role": "user", "content": "Sample"}])
    mapping = {"fixture": "claude-opus-5-6"}
    for default, expected in ((16384, 32768), (4096, 4096)):
        body = translate.openai_to_anthropic(request, default_max_tokens=default, max_tools=1, model_map=mapping)
        assert body["max_tokens"] == expected
    for field in ("max_tokens", "max_completion_tokens"):
        body = translate.openai_to_anthropic(dict(request, **{field: 777}), default_max_tokens=16384,
                                            max_tools=1, model_map=mapping)
        assert body["max_tokens"] == 777
    for reason, expected in (("max_tokens", "length"), ("refusal", "content_filter"),
                             ("model_context_window_exceeded", "content_filter"), ("end_turn", "stop")):
        whole = translate.anthropic_to_openai({"stop_reason": reason}, "fixture")
        assert whole["choices"][0]["finish_reason"] == expected
        events = [{"type": "message_delta", "delta": {"stop_reason": reason}}, {"type": "message_stop"}]
        assert _events(translate.anthropic_stream_to_openai(iter(events), "fixture")) == expected


def test_codex_never_sends_unsupported_caps_or_executes_an_incomplete_tool():
    from openagent_core.subscriptions.codex.translate import openai_to_responses, TurnAssembler

    limits = dict(max_tokens=32, max_output_tokens=64, max_completion_tokens=128)
    payload, _ = openai_to_responses(dict(model="fixture", **limits))
    assert not limits.keys() & payload.keys()
    for reason, expected in (("max_output_tokens", "length"), ("content_filter", "content_filter"),
                             (None, "content_filter")):
        events = [
            (dict(type="response.output_item.done", item=dict(
                type="function_call", name="save", id="f", call_id="c", arguments="{}")), {}),
            (dict(type="response.incomplete", response=dict(incomplete_details=dict(reason=reason))), {}),
        ]
        assembler = TurnAssembler("fixture")
        assembler.consume(iter(events))
        assert assembler.completion()["choices"][0]["finish_reason"] == expected
        assert _events(TurnAssembler("fixture").chunks(iter(events))) == expected


@pytest.mark.asyncio
async def test_anthropic_collects_long_responses_through_the_sdk_without_resubmitting():
    import anthropic
    import httpx
    from openagent_core.models.providers.anthropic.claude import Claude

    if not issubclass(anthropic.DefaultHttpxClient, httpx.Client):
        import httpx2 as httpx  # Anthropic SDK 2.x

    assert Claude().max_tokens is None and Claude().get_request_params()["max_tokens"] == 8192
    requests = []

    def respond(request):
        payload = json.loads(request.content)
        requests.append((payload["stream"], payload["max_tokens"]))
        events = [
            dict(type="message_start", message=dict(id="m", type="message", role="assistant", model="fixture",
                 content=[], stop_reason=None, stop_sequence=None, usage=dict(input_tokens=1, output_tokens=0))),
            dict(type="content_block_start", index=0, content_block=dict(type="text", text="")),
            dict(type="content_block_delta", index=0, delta=dict(type="text_delta", text="part")),
            dict(type="content_block_stop", index=0),
            dict(type="message_delta", delta=dict(stop_reason="max_tokens", stop_sequence=None),
                 usage=dict(output_tokens=32768)),
            dict(type="message_stop"),
        ]
        body = "".join(f"event: {event['type']}\ndata: {json.dumps(event)}\n\n" for event in events)
        return httpx.Response(200, headers={"content-type": "text/event-stream"}, content=body)

    with httpx.Client(transport=httpx.MockTransport(respond)) as http:
        native = Claude(max_tokens=32768, client=anthropic.Anthropic(api_key="fixture", http_client=http))
        result = native.invoke([Message(role="user", content="hi")], Message(role="assistant"))
        assert result.content == "part"
        _check(result, True, True)
    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as http:
        native = Claude(max_tokens=32768, async_client=anthropic.AsyncAnthropic(api_key="fixture", http_client=http))
        result = await native.ainvoke([Message(role="user", content="hi")], Message(role="assistant"))
        assert result.content == "part"
        _check(result, True, True)
    assert requests == [(True, 32768)] * 2
