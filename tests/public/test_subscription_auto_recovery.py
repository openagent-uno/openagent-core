"""An account-bound model refusal must reach routing before any output."""
import pytest

from openagent_core.core.runtime_errors import ModelProviderError
from openagent_core.models.providers.fallback import (
    FallbackConfig, acall_model_stream_with_fallback, acall_model_with_fallback,
)
from openagent_core.models.providers.message import Message
from openagent_core.models.providers.openai.chat import OpenAIChat
from openagent_core.subscriptions.codex.codex_backend import CodexClient, CodexHTTPError
from openagent_core.subscriptions.errors import MODEL_UNAVAILABLE
from openagent_core.subscriptions.service import SubscriptionService


@pytest.mark.asyncio
@pytest.mark.parametrize("stream,mode", [
    (stream, mode) for stream in (False, True)
    for mode in ("auto", "manual", "bad_request", "failed_event")
] + [(True, "partial")])
async def test_local_account_model_rejection(tmp_path, monkeypatch, stream, mode):
    calls = []
    diagnostic = {
        "type": "invalid_request_error",
        "message": ("Parameter 'schema' is not supported when using Codex." if mode == "bad_request" else
                    "The 'PRIVATE' model is not supported on this account."),
    }

    def events(self, payload, **kwargs):
        calls.append(payload["model"])
        if payload["model"] == "primary":
            if mode == "partial":
                yield {"type": "response.output_text.delta", "delta": "started"}, {}
            if mode in {"failed_event", "partial"}:
                yield {"type": "response.failed", "response": {"error": diagnostic}}, {}
                return
            raise CodexHTTPError(400, {"error": diagnostic})
        yield {"type": "response.output_text.delta", "delta": "recovered"}, {}
        yield {"type": "response.completed", "response": {"id": "r", "usage": {}}}, {}

    monkeypatch.setattr(CodexClient, "stream", events)
    service = SubscriptionService("codex", tmp_path / "account.json",
                                  settings={"upstream_min_interval": 0, "rate_limit_retries": 0})
    try:
        account = service.manager.save_account({"access_token": "fixture"}, name="Example")
        transport = service.inference_client(account["id"], single_attempt=True)

        def driver(name):
            model = OpenAIChat(id=name, api_key=service.settings.api_key, max_retries=0,
                               http_client=transport, base_url="http://subscription.internal/v1")
            # Identical model names can be bound to independent accounts. Keep
            # each case's cooldown local even when a test host shares a runtime.
            model._openagent_health_scope = str(tmp_path)
            return model

        async def run():
            model = driver("primary")
            config = FallbackConfig(on_error=[driver("backup")], recover_unavailable=mode != "manual")
            messages = [Message(role="user", content="hello")]
            if stream:
                return "".join([frame.content or "" async for frame in
                               acall_model_stream_with_fallback(model, config, messages=messages)])
            return (await acall_model_with_fallback(model, config, messages=messages)).content

        if mode in {"auto", "failed_event"}:
            assert await run() == "recovered"
            assert calls == ["primary", "backup"]
            assert await run() == "recovered"
            assert calls == ["primary", "backup", "backup"]
        else:
            with pytest.raises(ModelProviderError) as caught:
                await run()
            if mode in {"manual", "partial"}:
                assert getattr(caught.value, "code", None) == MODEL_UNAVAILABLE
                assert "PRIVATE" not in str(caught.value)
            assert calls == ["primary"]
    finally:
        await service.close()
