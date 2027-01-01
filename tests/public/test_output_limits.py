"""Model capacity, explicit controls, retry isolation and account failover."""

import asyncio
from types import SimpleNamespace

import pytest

from openagent_core.models import account_routes
from openagent_core.models.discovery import _parse_google, _parse_openai_style
from openagent_core.models.media_capabilities import refreshed_model_metadata
from openagent_core.models.native_provider import NativeProvider
from openagent_core.models.output_limits import (
    configure_output_limit, has_explicit_limit, model_for_attempt, remaining_output, request_limit,
)
from openagent_core.models.providers.openai.chat import OpenAIChat
from openagent_core.models.providers.openai.like import OpenAILike
from openagent_core.models.providers.openai.responses import OpenAIResponses


@pytest.mark.parametrize("spec,field,limits", [
    ("anthropic:claude-opus-5-6", "max_tokens", [32768, 65536, 128000]),
    ("anthropic:claude-haiku-4-5-20251001", "max_tokens", [16384, 32768, 64000]),
    ("openai:gpt-5.2", "max_completion_tokens", [32768, 65536, 128000]),
    ("openai:gpt-5.2-chat-latest", "max_completion_tokens", [8192, 16384, 16384]),
    ("openrouter:anthropic/claude-opus-5.6", "max_tokens", [32768, 65536, 128000]),
    ("groq:llama-3.3-70b-versatile", "max_tokens", [8192, 16384, 32768]),
    ("deepseek:deepseek-flash", "max_tokens", [32768, 65536, 131072]),
    ("google:gemini-2.5-flash", "max_output_tokens", [16384, 32768, 65536]),
])
def test_native_attempts_respect_transport_and_capacity(spec, field, limits):
    guard = object()
    model = NativeProvider(spec, api_key="fixture", budget_guard=guard).build_runtime_model()
    assert model._openagent_budget_guard is guard
    assert model_for_attempt(model) is model
    assert [getattr(model_for_attempt(model, turn), field) for turn in range(3)] == limits
    assert getattr(model, field) == limits[0]
    assert not has_explicit_limit(model)
    if field == "max_completion_tokens":
        assert model.max_tokens is None


def subscription(default=16384, *, metadata=None, vendor="anthropic"):
    model = OpenAILike(id="claude-opus-5-6" if vendor == "anthropic" else "gpt-5.2")
    configure_output_limit(model, {"name": "primary", "metadata": {
        "vendor": vendor, "access": "subscription", "subscription_settings": {"default_max_tokens": default},
    }}, metadata or {})
    return model


def test_subscription_user_settings_take_precedence_over_legacy_default():
    assert request_limit(subscription(), 1) == 65536
    for model, explicit in [(subscription(731), 731), (subscription(metadata={"max_tokens": 16384}), 16384)]:
        assert has_explicit_limit(model)
        assert [request_limit(model, n) for n in range(3)] == [explicit] * 3
        assert model_for_attempt(model, 1, max_tokens=123).max_tokens == 123
        assert model.max_tokens == explicit
    codex = subscription(vendor="openai")
    assert request_limit(codex, 1) is None
    wire = model_for_attempt(codex, 1, max_tokens=123).get_request_params()
    assert "max_tokens" not in wire and "max_completion_tokens" not in wire


def test_transport_specific_overrides_are_bounded_on_private_copies():
    model = OpenAIChat(id="gpt-5.2", request_params={"max_completion_tokens": 911, "store": False})
    assert has_explicit_limit(model)
    assert model_for_attempt(model, 2).get_request_params()["max_completion_tokens"] == 911
    small = model_for_attempt(model, 2, max_tokens=35)
    assert small.get_request_params()["max_completion_tokens"] == 35
    assert small.get_request_params()["store"] is False
    assert model.request_params["max_completion_tokens"] == 911
    with pytest.raises(ValueError):
        model_for_attempt(model, max_tokens=0)
    responses = OpenAIResponses(id="gpt-4.1")
    assert model_for_attempt(responses, 2).max_output_tokens == 32768
    assert responses.max_output_tokens is None


def test_direct_settings_and_unknown_compatible_endpoints_stay_in_scope():
    config = [{"name": "private", "base_url": "https://fixture.invalid/v1", "models": [
        {"model": "gpt-5.2"}, {"model": "tiny", "metadata": {"output_token_limit": 512}},
    ]}]
    unknown = NativeProvider("private:gpt-5.2", providers_config=config).build_runtime_model()
    assert request_limit(unknown, 1) is None
    assert model_for_attempt(unknown, 1, max_tokens=100_000).max_tokens is None
    tiny = NativeProvider("private:tiny", providers_config=config).build_runtime_model()
    assert model_for_attempt(tiny, 2).max_tokens == 512
    config[0]["metadata"] = {"vendor": "google"}
    config[0]["models"] = [{"model": "gemini-2.5-pro", "metadata": {"max_tokens": 809}}]
    gemini = NativeProvider("private:gemini-2.5-pro", providers_config=config).build_runtime_model()
    assert gemini.max_output_tokens == 809 and has_explicit_limit(gemini)
    assert gemini.get_request_params()["config"].max_output_tokens == 809


@pytest.mark.parametrize("discovered", [
    _parse_google({"models": [{"name": "models/new", "outputTokenLimit": 6000}]})[0],
    _parse_openai_style({"data": [{"id": "new", "top_provider": {"max_completion_tokens": 6000}}]})[0],
    _parse_openai_style([{"id": "new", "max_output_tokens": 6000}])[0],
])
def test_discovery_uses_output_not_context_and_preserves_manual_settings(discovered):
    assert discovered["output_token_limit"] == 6000
    metadata = refreshed_model_metadata({"max_tokens": 125}, provider="other", model="new", discovered=discovered)
    assert metadata["output_token_limit"] == 6000 and metadata["max_tokens"] == 125
    for invalid in [True, -3, 0, "20", 0.1]:
        assert "output_token_limit" not in _parse_openai_style([{
            "id": "new", "context_length": 90000, "max_output_tokens": invalid,
        }])[0]


@pytest.mark.asyncio
async def test_two_concurrent_retries_keep_caps_and_cached_routes_isolated():
    primary, secondary = subscription(), subscription()
    requested = "primary:" + primary.id
    second = "alternate:" + secondary.id
    primary.context_window = 100000
    assert remaining_output(primary, 20000, 20000) == 60000
    assert remaining_output(primary, 90000, 20000) == 0
    guard = SimpleNamespace(blocked_runtime_ids=lambda _: set(), recovery_allowance=lambda rid, a, b, c: 950)
    routes = account_routes.AccountRoutes(
        requested, tuple(SimpleNamespace(runtime_id=r) for r in (requested, second)), lambda _: secondary, guard,
    )
    primary._openagent_account_routes = routes

    async def retry(room):
        model = model_for_attempt(primary, 1, max_tokens=room, usage=(100, 100, 328))
        await asyncio.sleep(0)
        return [candidate.max_tokens async for _, candidate in routes.acandidates(model)]

    assert await asyncio.gather(retry(900), retry(1100)) == [[900, 900], [1100, 950]]
    assert primary.max_tokens == secondary.max_tokens == 32768
    assert list(routes.candidates(primary)) == [(requested, primary), (second, secondary)]
    guard.recovery_allowance = lambda *args: 0
    assert await retry(1100) == [1100]


@pytest.mark.asyncio
async def test_ephemeral_provider_caps_preserve_single_request_contract(monkeypatch):
    from openagent_core import ephemeral

    bodies = []

    async def exchange(endpoint, headers, body, observer):
        bodies.append(body)
        if "max_tokens" in body:
            return {"stop_reason": "end_turn", "content": [{"type": "text", "text": "OK"}]}
        return {"choices": [{"finish_reason": "stop", "message": {"role": "assistant", "content": "OK"}}]}

    monkeypatch.setattr(ephemeral, "_request_json", exchange)
    providers = [
        ephemeral.AnthropicMessagesTurnProvider("https://api.anthropic.com/v1/messages", "claude-opus-5-6", api_key="fixture"),
        ephemeral.OpenAIChatTurnProvider("https://api.openai.com/v1/chat/completions", "gpt-5.2"),
        ephemeral.OpenAIChatTurnProvider("https://example.invalid/v1/chat/completions", "gpt-5.2"),
    ]
    for provider in providers:
        await provider.reply(None, [{"role": "user", "content": "OK"}], ())
    assert len(bodies) == 3
    assert bodies[0]["max_tokens"] == bodies[1]["max_completion_tokens"] == 32768
    assert "max_completion_tokens" not in bodies[2]


def test_dispatcher_members_and_retries_retain_budget_guard():
    from openagent_core.models.catalog import iter_configured_models
    from openagent_core.models.dispatcher import TeamRouterProvider

    config = [{"name": "openai", "framework": "api-based", "api_key": "fixture", "models": [{"model": "gpt-5.2"}]}]
    entry, = iter_configured_models(config)
    guard = object()
    router = TeamRouterProvider(entry_runtime_id=entry.runtime_id, providers_config=config, budget_guard=guard)
    model = router._build_api_agent_for(entry, name="reader", role=None).model
    assert model._openagent_budget_guard is guard
    assert model_for_attempt(model, 1)._openagent_budget_guard is guard


@pytest.mark.parametrize("key", ["max_tokens", "max_completion_tokens", "max_output_tokens"])
def test_explicit_aliases_are_mapped_or_disable_extensions(key):
    responses = OpenAIResponses(id="gpt-4.1")
    configure_output_limit(responses, {"name": "openai"}, {key: 327})
    assert responses.get_request_params()["max_output_tokens"] == 327
    override = OpenAIResponses(id="gpt-4.1", request_params={key: 100})
    assert model_for_attempt(override).get_request_params()["max_output_tokens"] == 100
    assert override.request_params == {key: 100}
    claude = subscription(metadata={key: 327})
    assert claude.get_request_params()["max_tokens"] == 327
    codex = subscription(vendor="openai", metadata={key: 327})
    assert has_explicit_limit(codex)
    assert request_limit(codex) is None
    assert key not in model_for_attempt(codex).get_request_params()


def test_fallback_keeps_the_live_budget_owner_including_account_routes():
    from openagent_core.models.providers.fallback import FallbackConfig

    class Guard:
        copies = 0

        def __deepcopy__(self, memo):
            self.copies += 1
            raise TypeError("The live accounting connection cannot be copied")

    guard = Guard()
    model = OpenAIChat(id="gpt-4.1")
    model._openagent_account_routes = account_routes.AccountRoutes("a", (), lambda _: None, guard=guard)
    model._openagent_budget_guard = guard
    fallback = FallbackConfig(on_error=[model])
    fallback.resolve_models()
    resolved, = fallback.on_error
    assert resolved is not model
    assert guard.copies == 0
    assert resolved._openagent_budget_guard is guard
    assert resolved._openagent_account_routes.guard is guard
    assert resolved._openagent_account_routes.models is not model._openagent_account_routes.models
