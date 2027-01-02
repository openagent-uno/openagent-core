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
