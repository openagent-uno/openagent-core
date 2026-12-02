from types import SimpleNamespace

import httpx
import pytest

from openagent_core.engine import MemoryDB
from openagent_core.models.chat_options import ChatOptions, claude_capability, codex_catalog
from openagent_core.models.dispatcher import ModelDispatcher
from openagent_core.session_control import SessionControl
from openagent_core.subscriptions.codex.translate import openai_to_responses
from openagent_core.subscriptions.service import SubscriptionService


MODEL = {
    "slug": "fixture-next",
    "visibility": "list",
    "display_name": "Fixture Next",
    "description": "Catalog description",
    "supported_reasoning_levels": [{"effort": effort} for effort in (
        "low", "medium", "high", "xhigh", "max", "ultra",
    )],
    "service_tiers": [{"id": "priority", "name": "Fast"}, {"id": "ultrafast", "name": "Ultrafast"}],
    "default_service_tier": None,
}


def test_catalog_and_payload_keep_provider_values():
    capabilities = codex_catalog({"models": [MODEL]}, default_effort="medium")["fixture-next"]
    assert capabilities.efforts == ("low", "medium", "high", "xhigh", "max", "ultra")
    assert capabilities.effort == "medium"
    assert capabilities.speed is None
    choices = capabilities.choices("example:fixture-next")
    assert not any(row["speed"] == "default" for row in choices["variants"])
    assert any(row["speed_label"] == "Ultrafast" and row["effort"] == "ultra" for row in choices["variants"])
    payload, _ = openai_to_responses({
        "model": MODEL["slug"], "messages": [{"role": "user", "content": "Hello"}],
        "reasoning_effort": "ultra", "service_tier": "ultrafast",
    })
    assert payload["reasoning"]["effort"] == "ultra"
    assert payload["service_tier"] == "ultrafast"


def test_claude_effort_is_forwarded_without_adding_a_speed():
    from openagent_core.subscriptions.claude.translate import openai_to_anthropic

    capabilities = claude_capability({"capabilities": {"effort": {
        "supported": True, "low": {"supported": True}, "medium": {"supported": False},
        "max": {"supported": True},
    }}})
    assert capabilities.efforts == ("low", "max")
    assert capabilities.speeds == ()
    payload = openai_to_anthropic({
        "model": "claude-fixture", "messages": [{"role": "user", "content": "Hello"}],
        "output_config": {"effort": "max"},
    }, default_max_tokens=4096, max_tools=10, model_map={})
    assert payload["output_config"] == {"effort": "max"}
    assert "speed" not in payload


@pytest.mark.asyncio
async def test_catalog_uses_the_selected_credential_and_current_release(tmp_path, monkeypatch):
    from openagent_core.subscriptions.codex import codex_backend

    monkeypatch.setattr(codex_backend, "_registry_version", (0, codex_backend.CODEX_CLI_VERSION))
    service = SubscriptionService("codex", tmp_path / "credentials.json")
    service.manager.list_accounts = lambda: [
        {"id": "one", "account_id": "workspace-1"}, {"id": "two", "account_id": "workspace-2"},
    ]
    service.manager.get_account_token = lambda identifier: "fixture-" + identifier
    seen = []

    def request(req):
        if req.url.host == "registry.npmjs.org":
            assert "authorization" not in req.headers
            return httpx.Response(200, json={"version": "0.999.0"})
        seen.append((req.headers["authorization"], req.headers["chatgpt-account-id"]))
        assert req.url.params["client_version"] == "0.999.0"
        assert "/0.999.0 " in req.headers["user-agent"]
        rows = [MODEL] if req.headers["chatgpt-account-id"] == "workspace-1" else [
            {**MODEL, "supported_reasoning_levels": [{"effort": "low"}], "service_tiers": []},
        ]
        return httpx.Response(200, json={"models": rows})

    await service._catalog_client.aclose()
    service._catalog_client = httpx.AsyncClient(transport=httpx.MockTransport(request))
    try:
        primary = await service.chat_capabilities(account_id="one")
        secondary = await service.chat_capabilities(account_id="two")
        assert primary["fixture-next"].permits(ChatOptions("ultra", "ultrafast"))
        assert not secondary["fixture-next"].permits(ChatOptions("ultra", "ultrafast"))
        assert await service.chat_capabilities() == {}
        assert seen == [("Bearer fixture-one", "workspace-1"), ("Bearer fixture-two", "workspace-2")]
    finally:
        await service.close()


@pytest.mark.asyncio
async def test_new_models_are_session_only_and_recheck_their_exact_connection(tmp_path, monkeypatch):
    declarations = codex_catalog({"models": [MODEL, {**MODEL, "slug": "fixture-disabled"}]})

    async def capabilities(provider, db_path):
        return declarations if provider["name"] == "primary" else {}

    monkeypatch.setattr("openagent_core.models.chat_options.capabilities_for", capabilities)
    db = MemoryDB(str(tmp_path / "models.db"))
    await db.connect()
    try:
        primary = await db.upsert_provider(name="primary", framework="api-based")
        second = await db.upsert_provider(name="secondary", framework="api-based")
        await db.upsert_model(provider_id=primary, model="fixture-old")
        await db.upsert_model(provider_id=primary, model="fixture-disabled", enabled=False)
        await db.upsert_model(provider_id=second, model="fixture-old")
        control = SessionControl(SimpleNamespace(memory_db=db))
        registered = await control.available_models()
        catalogue = await control.chat_catalog(registered)
        discovered = next(row for row in catalogue if row["model"] == "fixture-next")
        assert discovered["description"] == "Catalog description"
        assert len(catalogue) == len(registered) + 1
        assert not any(row["model"] == "fixture-disabled" for row in catalogue)
        assert all(row["model"] != "fixture-next" for row in await control.available_models())

        chosen = ChatOptions("ultra", "ultrafast").reference("primary:fixture-next")
        await control.pin_model("conversation", chosen)
        assert await control.model_pin("conversation") == chosen
        dispatcher = ModelDispatcher(await db.materialise_providers_config(enabled_only=True))
        dispatcher.set_db(db)
        selected = await dispatcher._resolve_entry_model("conversation")
        assert selected.primary_model == "primary:fixture-next"
        assert selected.chat_options == ChatOptions("ultra", "ultrafast")
        assert selected.discovered_model["provider_id"] == primary
        provider = dispatcher._get_team_provider(
            selected.primary_model, chat_options=selected.chat_options,
            discovered_model=selected.discovered_model,
        )
        assert provider._fallback_config is None
        assert all(row.runtime_id != selected.primary_model for row in dispatcher._configured_enabled_catalog())
        with pytest.raises(LookupError):
            await control.pin_model("other", ChatOptions("ultra", "ultrafast").reference("secondary:fixture-next"))
        with pytest.raises(LookupError):
            await control.pin_model("other", ChatOptions("ultra", None).reference("primary:fixture-disabled"))
        await db.update_provider_fields(primary, {"name": "renamed"})
        assert await control.model_pin("conversation") == ChatOptions("ultra", "ultrafast").reference(
            "renamed:fixture-next"
        )
    finally:
        await db.close()
