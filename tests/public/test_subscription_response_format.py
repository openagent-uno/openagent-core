"""Structured requests must survive both subscription transports."""
from copy import deepcopy
import json

import pytest

from openagent_core.memory.sessions.summary import SessionSummaryManager, SessionSummaryResponse
from openagent_core.models.providers.openai.chat import OpenAIChat
from openagent_core.subscriptions.claude.translate import openai_to_anthropic
from openagent_core.subscriptions.codex.translate import openai_to_responses
from openagent_core.subscriptions.service import SubscriptionService


def summary_request():
    model = OpenAIChat(id="fixture", api_key="fixture")
    response_format = SessionSummaryManager(model=model).get_response_format(model)
    return {
        "model": "fixture",
        "messages": [{"role": "user", "content": "Summarize the meeting."}],
        **model.get_request_params(response_format=response_format),
    }


def anthropic(request):
    return openai_to_anthropic(request, default_max_tokens=100, max_tools=10, model_map={})


def test_summary_schema_survives_translation_without_changing_effort_or_tools():
    request = summary_request()
    request["output_config"] = {"effort": "high"}
    request["tools"] = [{"type": "function", "function": {"name": "find", "parameters": {"type": "object"}}}]
    before = deepcopy(request)
    schema = request["response_format"]["json_schema"]
    assert schema["name"] == SessionSummaryResponse.__name__
    assert schema["strict"] is True
    expected = {"type": "json_schema", "schema": schema["schema"]}
    claude = anthropic(request)
    codex, _ = openai_to_responses(request)
    assert claude["output_config"] == {"effort": "high", "format": expected}
    assert codex["text"]["format"] == {"type": "json_schema", **schema}
    assert claude["tools"][0]["name"] == codex["tools"][0]["name"] == "find"
    assert request == before


def test_json_mode_does_not_invent_fields_and_text_is_unchanged():
    request = summary_request()
    del request["response_format"]
    plain = anthropic(request), openai_to_responses(request)[0]
    request["response_format"] = {"type": "text"}
    assert (anthropic(request), openai_to_responses(request)[0]) == plain
    request["response_format"] = {"type": "json_object"}
    claude = anthropic(request)
    assert "output_config" not in claude
    assert "JSON object" in claude["messages"][0]["content"][0]["text"]
    assert openai_to_responses(request)[0]["text"]["format"] == {"type": "json_object"}


def test_codex_preserves_explicit_false_and_does_not_forward_unknown_options():
    request = summary_request()
    schema = request["response_format"]["json_schema"]
    schema.update(strict=False, description="A recap", unrelated="ignored")
    result, _ = openai_to_responses(request)
    assert result["text"]["format"] == {
        "type": "json_schema", "schema": schema["schema"], "name": schema["name"],
        "strict": False, "description": "A recap",
    }


@pytest.mark.asyncio
@pytest.mark.parametrize("provider", ["claude", "codex"])
async def test_real_chat_route_forwards_schema_and_rejects_bad_formats_before_inference(
    provider, tmp_path, monkeypatch,
):
    from openagent_core.subscriptions.claude.cc_anthropic import ClaudeCodeClient
    from openagent_core.subscriptions.codex.codex_backend import CodexClient

    calls = []
    answer = json.dumps({"summary": "Next meeting on Monday.", "topics": ["meeting"]})

    def complete(self, payload, **kwargs):
        calls.append(payload)
        return {"id": "fixture", "type": "message", "role": "assistant", "model": "fixture",
                "content": [{"type": "text", "text": answer}], "stop_reason": "end_turn",
                "usage": {"input_tokens": 2, "output_tokens": 4}}

    def claude_events(self, payload, **kwargs):
        calls.append(payload)
        yield {"type": "message_start", "message": {"id": "test", "usage": {"input_tokens": 2}}}
        yield {"type": "content_block_start", "index": 0, "content_block": {"type": "text", "text": ""}}
        yield {"type": "content_block_delta", "index": 0, "delta": {"type": "text_delta", "text": answer}}
        yield {"type": "message_delta", "delta": {"stop_reason": "end_turn"}, "usage": {"output_tokens": 4}}
        yield {"type": "message_stop"}

    def events(self, payload, **kwargs):
        calls.append(payload)
        yield {"type": "response.output_text.delta", "delta": answer}, {}
        yield {"type": "response.completed", "response": {"id": "r", "usage": {}}}, {}

    monkeypatch.setattr(ClaudeCodeClient, "complete", complete)
    monkeypatch.setattr(ClaudeCodeClient, "stream", claude_events)
    monkeypatch.setattr(CodexClient, "stream", events)
    service = SubscriptionService.from_access_token(
        provider, "fixture", account_id="test", admission_path=tmp_path / "admission",
        settings={"upstream_min_interval": 0},
    )
    try:
        body = summary_request()
        result = await service.complete(body, account_id="test")
        parsed = SessionSummaryResponse.model_validate_json(result["choices"][0]["message"]["content"])
        assert parsed.topics == ["meeting"]
        frames = [frame async for frame in service.stream_chat(body, account_id="test")]
        streamed = "".join(
            choice["delta"].get("content") or ""
            for frame in frames if frame.startswith("data: {")
            for choice in json.loads(frame.removeprefix("data: "))["choices"]
        )
        assert SessionSummaryResponse.model_validate_json(streamed) == parsed
        assert len(calls) == 2
        location = "output_config" if provider == "claude" else "text"
        for payload in calls:
            assert payload[location]["format"]["schema"] == body["response_format"]["json_schema"]["schema"]
        for bad in ([], {"type": "unknown"}, {"type": "json_schema"},
                    {"type": "json_schema", "json_schema": {"name": "test", "schema": "private"}}):
            rejected = await service.inference_client("test").post(
                "/v1/chat/completions", json={**body, "response_format": bad, "stream": True},
            )
            assert rejected.status_code == 400
            assert "private" not in rejected.text
        assert len(calls) == 2
    finally:
        await service.close()
