"""A configured backup is a reference, never a way to re-enable a catalog row."""
from types import SimpleNamespace

import pytest

from openagent_core.engine import MemoryDB, ModelDispatcher
from openagent_core.models.automatic_fallback import automatic_fallback_config
from openagent_core.models.providers.fallback import FallbackConfig
from openagent_core.models.providers.openai.like import OpenAILike


CHAINS = ("on_rate_limit", "on_error", "on_context_overflow")


def configured(*refs):
    return FallbackConfig(**{field: list(refs) for field in CHAINS})


def check_chains(config, expected):
    for field in CHAINS:
        assert [model._openagent_runtime_id for model in getattr(config, field)] == expected


@pytest.mark.asyncio
async def test_live_catalog_keeps_inactive_refs_dormant_until_they_return(tmp_path, monkeypatch):
    db = MemoryDB(str(tmp_path / "catalog.sqlite"))
    await db.connect()
    dispatcher = ModelDispatcher()
    dispatcher.set_db(db)
    original = configured("openai:standby", "operator:reserve")
    dispatcher.set_fallback_config(original)
    generic_lookups = []
    monkeypatch.setattr("openagent_core.models.providers.utils._get_model_class",
                        lambda model, provider: generic_lookups.append((provider, model)))

    async def refresh(expected):
        dispatcher.rebuild_routing(await db.materialise_providers_config(enabled_only=True))
        manual = dispatcher.fallback_config
        automatic = dispatcher._fallback_for_provider(SimpleNamespace(_automatic_fallback=True))
        for chain in (manual, automatic):
            chain.resolve_models()
            check_chains(chain, expected)
            assert not generic_lookups
        return manual

    try:
        first = await db.upsert_provider(name="openai", framework="api-based", api_key="fixture")
        second = await db.upsert_provider(name="operator", framework="api-based", api_key="fixture",
                                          base_url="https://models.example.test/v1")
        standby = await db.upsert_model(provider_id=first, model="standby", enabled=False)
        await db.upsert_model(provider_id=second, model="reserve")
        previous = await refresh(["operator:reserve"])
        await db.update_model_fields(standby, {"enabled": True})
        await refresh(["openai:standby", "operator:reserve"])
        check_chains(previous, ["operator:reserve"])
        await db.update_provider_fields(first, {"enabled": False})
        await refresh(["operator:reserve"])
        await db.update_provider_fields(second, {"enabled": False})
        await refresh([])
        await db.update_provider_fields(first, {"enabled": True})
        await refresh(["openai:standby"])
        assert original.on_error == ["openai:standby", "operator:reserve"]
    finally:
        await dispatcher.shutdown()
        await db.close()


def test_auto_only_constructs_enabled_language_models_and_preserves_explicit_order():
    rows = [{"name": "openai", "api_key": "fixture", "models": [
        {"model": "off", "enabled": False}, {"model": "voice", "kind": "tts"},
        {"model": "allowed", "metadata": {"auto_fallback": False}},
    ]}]
    policy = configured("openai:off", "openai:voice", "openai:allowed")
    automatic = automatic_fallback_config(rows, policy)
    check_chains(automatic, ["openai:allowed"])
    assert policy.on_error == ["openai:off", "openai:voice", "openai:allowed"]


def test_local_standby_cannot_restore_an_inactive_provider_or_model():
    rows = [{"name": "local", "base_url": "http://127.0.0.1:8080/v1", "models": [
        {"model": "off", "enabled": False}, {"model": "active"},
    ]}]
    dispatcher = ModelDispatcher(rows)
    dispatcher.set_local_fallback_policy({"models": ["local:off", "local:active"]})
    dispatcher.set_fallback_config(FallbackConfig())
    assert [model.id for model in dispatcher.fallback_config.on_rate_limit] == ["active"]
    dispatcher.rebuild_routing([{**rows[0], "enabled": False}])
    assert not dispatcher.fallback_config.has_fallbacks


def test_backups_never_guess_a_provider_from_an_unqualified_name():
    rows = [{"name": "openai", "api_key": "fixture",
             "models": [{"model": "shared", "metadata": {"auto_fallback": False}}]}]
    dispatcher = ModelDispatcher(rows)
    dispatcher.set_fallback_config(configured("shared"))
    check_chains(dispatcher.fallback_config, [])


def test_local_priority_does_not_replace_a_different_connection_to_the_same_model():
    rows = [{"name": name, "base_url": "http://127.0.0.1:8080/v1", "api_key": "fixture",
             "models": [{"model": "shared"}]} for name in ("local", "remote")]
    dispatcher = ModelDispatcher(rows)
    dispatcher.set_local_fallback_policy({"models": ["local:shared"]})
    dispatcher.set_fallback_config(configured("remote:shared", "local:shared"))
    policy = dispatcher.fallback_config
    assert [m._openagent_runtime_id for m in policy.on_rate_limit] == ["local:shared", "remote:shared"]
    assert [m._openagent_runtime_id for m in policy.on_error] == ["remote:shared", "local:shared"]


def test_host_owned_models_and_standalone_factory_keep_their_own_policy():
    direct = OpenAILike(id="external")
    disabled = OpenAILike(id="old")
    disabled._openagent_runtime_id = "openai:old"
    dispatcher = ModelDispatcher([{"name": "openai", "models": [], "disabled_models": ["old"]}])
    dispatcher.set_fallback_config(configured(direct, disabled))
    for field in CHAINS:
        assert getattr(dispatcher.fallback_config, field) == [direct]
    standalone = configured("openai:fixture")
    standalone.resolve_models()
    assert standalone.on_error[0].id == "fixture"
