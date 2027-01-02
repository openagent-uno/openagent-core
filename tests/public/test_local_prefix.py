import asyncio
from copy import deepcopy
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from openagent_core.models.providers.openai import prefix_warmup as warm
from openagent_core.core.review_run import current


@pytest.mark.asyncio
async def test_local_prefix_is_explicit_stable_and_separate(monkeypatch):
    runtime = SimpleNamespace()
    monkeypatch.setattr("openagent_core.runtime.current_runtime", lambda: runtime)
    create = AsyncMock()
    client = SimpleNamespace(base_url="http://localhost:9000/v1/",
                             chat=SimpleNamespace(completions=SimpleNamespace(create=create)))
    client.with_options = lambda **kwargs: client
    stable = "rules " * 900
    params = dict(model="local", messages=[
        dict(role="system", content=stable + "\n\n<openagent-turn-context>private"),
        dict(role="user", content="secret")], tools=[{"type": "function"}])
    original = deepcopy(params)
    for endpoint in [None, "http://localhost:9001/v1"]:
        monkeypatch.setattr(warm, "getenv", lambda _: endpoint)
        await warm.prime_local_prefix(client, params)
    endpoint = client.base_url.rstrip("/")
    monkeypatch.setattr(warm, "getenv", lambda _: endpoint)
    token = current.set(object())
    try:
        await warm.prime_local_prefix(client, params)
    finally:
        current.reset(token)
    await warm.prime_local_prefix(client, dict(params, extra_headers={"routing": "x"}))
    await warm.prime_local_prefix(client, dict(params, messages=params["messages"] * 2))
    create.assert_not_called()
    await asyncio.gather(*(warm.prime_local_prefix(client, params) for _ in range(3)))
    create.assert_awaited_once_with(model="local", messages=[
        dict(role="system", content=stable.rstrip()), dict(role="user", content="OK")],
        tools=params["tools"], stream=False, max_tokens=1)
    assert params == original
    params["messages"][0]["content"] += "other session"
    await warm.prime_local_prefix(client, params)
    other = SimpleNamespace(base_url=client.base_url, with_options=client.with_options)
    await warm.prime_local_prefix(other, params)
    assert create.await_count == 1
    create.side_effect = TimeoutError()
    await warm.prime_local_prefix(client, dict(params, tools=[]))
    assert create.await_count == 2
    create.side_effect = asyncio.CancelledError()
    with pytest.raises(asyncio.CancelledError):
        await warm.prime_local_prefix(client, dict(params, model="second"))


def test_local_review_override_is_scoped_and_preserves_provider_settings(monkeypatch):
    from openagent_core.core.review_run import ReviewRun

    client = SimpleNamespace(base_url="http://localhost:9000/v1/")
    endpoint = client.base_url.rstrip("/")
    monkeypatch.setattr(warm, "getenv", lambda key: endpoint if key == "OPENAGENT_LOCAL_REVIEW_NO_THINK_URL" else None)
    params = {"model": "local"}
    assert warm.local_review_params(client, params) is params
    with ReviewRun("local", {}).scope():
        assert warm.local_review_params(client, params) is params
    with ReviewRun("local", {}, memory_review=True).scope():
        assert warm.local_review_params(client, params)["extra_body"] == {"chat_template_kwargs": {"enable_thinking": False}}
        assert params == {"model": "local"}
        for k, v in (("reasoning_effort", "high"), ("extra_body", {"a": 1}), ("extra_headers", {"route": "a"})):
            configured = {**params, k: v}
            assert warm.local_review_params(client, configured) is configured
        other = SimpleNamespace(base_url=endpoint + "/other")
        assert warm.local_review_params(other, params) is params
        monkeypatch.setattr(warm, "getenv", lambda _: None)
        assert warm.local_review_params(client, params) is params
