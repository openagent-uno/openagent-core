"""Live model resources have a shorter lifetime than durable session history."""
import asyncio
from types import SimpleNamespace

import pytest

from openagent_core.core.execution_profile import lean_local_event_scope
from openagent_core.engine import MemoryDB
from openagent_core.models import catalog, dispatcher
from openagent_core.models.base import ModelResponse
from openagent_core.models.native_provider import NativeProvider
from openagent_core.models.providers.base import Model
from openagent_core.models.providers.response import ModelResponse as ProviderResponse


CATALOG = [{"name": "openai", "framework": "api-based", "enabled": True,
            "models": [{"model": "fixture", "enabled": True}]}]
QUESTION = [{"role": "user", "content": "Hello"}]


@pytest.fixture(autouse=True)
def offline(monkeypatch):
    monkeypatch.setattr(catalog, "_maybe_prime_openrouter_cache", lambda: None)


@pytest.mark.asyncio
async def test_eviction_closes_the_runner_but_reopens_its_exact_history(tmp_path, monkeypatch):
    prompts = []

    class FixtureModel(Model):
        def invoke(self, *args, **kwargs):
            raise AssertionError("Unexpected synchronous inference")

        def invoke_stream(self, *args, **kwargs):
            raise AssertionError("Unexpected synchronous stream")

        async def ainvoke(self, *args, **kwargs):
            prompts.append([str(m.content) for m in kwargs["messages"]])
            return ProviderResponse(role="assistant", content="Ready")

        async def ainvoke_stream(self, *args, **kwargs):
            yield await self.ainvoke(*args, **kwargs)

        def _parse_provider_response(self, response, **kwargs):
            return response

        def _parse_provider_response_delta(self, response):
            return response

    monkeypatch.setattr(dispatcher, "_MAX_IDLE_SESSIONS", 2)
    monkeypatch.setattr(NativeProvider, "_build_runtime_model",
                        lambda self: FixtureModel(id="fixture", provider="openai"))
    db = MemoryDB(str(tmp_path / "history.sqlite"))
    await db.connect()
    model = dispatcher.ModelDispatcher(CATALOG)
    model.set_db(db)
    try:
        with lean_local_event_scope():
            response = await model.generate([{"role": "user", "content": "remember violet"}], session_id="a")
            assert response.content == "Ready"
            router, = model._team_providers.values()
            original = router._session_runtime["a"]
            for sid in ("b", "c"):
                assert [part async for part in model.stream(QUESTION, session_id=sid)] == ["Ready"]
                assert "remember violet" not in str(prompts[-1])
            assert router.known_session_ids() == ["b", "c"]
            assert not original._agno_agents
            assert original._closing
            assert set(model._last_provider_by_session) == set(model._last_pick_by_session) == {"b", "c"}
            assert "a" not in router._account_models_by_session
            assert "a" not in router._session_runtime_entry
            assert "a" not in router._session_system_key
            assert "a" not in router._session_media_key
            assert not router._retired_runtimes
            await model.generate(QUESTION, session_id="a")
            assert "remember violet" in str(prompts[-1])
            assert router._session_runtime["a"] is not original
    finally:
        await model.shutdown()
        await db.close()


@pytest.mark.asyncio
async def test_eviction_skips_overlapping_streams_and_preserves_cancellation(monkeypatch):
    monkeypatch.setattr(dispatcher, "_MAX_IDLE_SESSIONS", 1)
    closed = []

    async def answer(self, **kwargs):
        return ModelResponse(content="Ready")

    async def stream(self, *args, **kwargs):
        try:
            yield "first"
            yield "last"
        finally:
            closed.append(kwargs["session_id"])

    async def cancel(self, session_id):
        return session_id == "active" and not self._closing

    monkeypatch.setattr(NativeProvider, "generate", answer)
    monkeypatch.setattr(NativeProvider, "stream", stream)
    monkeypatch.setattr(NativeProvider, "request_cancel", cancel)
    model = dispatcher.ModelDispatcher(CATALOG)
    first = model.stream(QUESTION, None, None, "active")
    second = model.stream(QUESTION, session_id="active")
    try:
        assert await anext(first) == await anext(second) == "first"
        router, = model._team_providers.values()
        original = router._session_runtime["active"]
        await second.aclose()
        assert closed == ["active"]
        for i in range(5):
            await model.generate(QUESTION, session_id=f"other-{i}")
        assert await model.request_cancel("active")
        assert router.known_session_ids() == ["active", "other-4"]
        assert not router._retired_runtimes
        assert not original._closing
        assert model.effective_model_id("active") == "openai:fixture"
        await first.aclose()
        assert closed == ["active", "active"]
        assert not router._sessions.active
        assert not model._sessions.active
        await model.generate(QUESTION, session_id="next")
        assert original._closing
    finally:
        await second.aclose()
        await first.aclose()
        await model.shutdown()


@pytest.mark.asyncio
async def test_idle_cleanup_rechecks_expiry_after_an_await(monkeypatch):
    now = 1000
    monkeypatch.setattr(dispatcher, "monotonic", lambda: now)
    entered, release = asyncio.Event(), asyncio.Event()
    closed = []

    class Client:
        def __init__(self, sid):
            self.sid = sid

        async def close(self):
            if self.sid == "first":
                entered.set()
                await release.wait()
            closed.append(self.sid)

    router = dispatcher.TeamRouterProvider("openai:fixture", CATALOG)
    for sid in ("first", "recent", "old"):
        async with router._call_scope(sid):
            router._session_runtime[sid] = SimpleNamespace(model=SimpleNamespace(async_client=Client(sid)))
            router.set_session_handle(sid, "fixture")
    now += dispatcher._IDLE_SESSION_SECONDS + 1
    cleanup = asyncio.create_task(router.cleanup_idle())
    try:
        await asyncio.wait_for(entered.wait(), 2)
        async with router._call_scope("recent"):
            pass
        release.set()
        await cleanup
        assert closed == ["first", "old"]
        assert router.known_session_ids() == ["recent"]
        assert router._session_handles == {"recent": "fixture"}
    finally:
        release.set()
        await cleanup
        await router.shutdown()
    assert closed == ["first", "old", "recent"]


@pytest.mark.asyncio
async def test_cancelled_and_failed_calls_release_their_slots(monkeypatch):
    entered = asyncio.Event()

    async def answer(self, **kwargs):
        if kwargs["session_id"] == "cancel":
            entered.set()
            await asyncio.Future()
        raise RuntimeError("scripted failure")

    monkeypatch.setattr(NativeProvider, "generate", answer)
    monkeypatch.setattr(dispatcher, "_MAX_IDLE_SESSIONS", 1)
    model = dispatcher.ModelDispatcher(CATALOG)
    task = asyncio.create_task(model.generate(QUESTION, session_id="cancel"))
    try:
        await asyncio.wait_for(entered.wait(), 2)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        for index in range(3):
            with pytest.raises(RuntimeError, match="scripted failure"):
                await model.generate(QUESTION, session_id=f"failed-{index}")
        router, = model._team_providers.values()
        assert not router._sessions.active
        assert not model._sessions.active
        assert router.known_session_ids() == ["failed-2"]
        assert set(model._last_pick_by_session) == {"failed-2"}
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        await model.shutdown()


@pytest.mark.asyncio
async def test_default_cache_bound_survives_a_hot_session_and_many_cold_ones(monkeypatch):
    async def answer(self, **kwargs):
        return ModelResponse(content="Ready")

    monkeypatch.setattr(NativeProvider, "generate", answer)
    model = dispatcher.ModelDispatcher(CATALOG)
    try:
        # Pinned calls can bypass the outer dispatcher entirely.
        router = model.build_override_model("openai:fixture")
        await router.generate(QUESTION, session_id="hot")
        original = router._session_runtime["hot"]
        for index in range(64):
            await router.generate(QUESTION, session_id=f"cold-{index}")
            await router.generate(QUESTION, session_id="hot")
        await model.cleanup_idle()
        assert len(router.known_session_ids()) == 32
        assert router._session_runtime["hot"] is original
        assert "cold-0" not in router.known_session_ids()
        assert "cold-63" in router.known_session_ids()
    finally:
        await model.shutdown()


@pytest.mark.asyncio
async def test_many_active_streams_keep_their_handles_and_the_next_caller(monkeypatch):
    now = 1000
    monkeypatch.setattr(dispatcher, "monotonic", lambda: now)
    model = dispatcher.ModelDispatcher(CATALOG)
    router = model.build_override_model("openai:fixture")
    release = asyncio.Event()

    async def stream(self, *args, **kwargs):
        yield "started"
        await release.wait()
        yield "finished"

    async def consume(sid, entered):
        async for chunk in router.stream(QUESTION, session_id=sid):
            assert router._session_handles[sid] == f"handle-{sid}"
            if chunk == "started":
                entered.set()

    monkeypatch.setattr(NativeProvider, "stream", stream)
    tasks = []
    try:
        for i in range(40):
            sid = f"active-{i}"
            model.set_session_handle(sid, f"handle-{sid}")
            # The incoming session has no active call until the stream starts.
            assert router._session_handles[sid] == f"handle-{sid}"
            entered = asyncio.Event()
            tasks.append(asyncio.create_task(consume(sid, entered)))
            await asyncio.wait_for(entered.wait(), 2)
        now += dispatcher._IDLE_SESSION_SECONDS + 1
        await model.cleanup_idle()
        assert len(router._sessions.active) == len(router._session_handles) == 40
        assert len(router.known_session_ids()) == 40
        release.set()
        await asyncio.gather(*tasks)
        assert len(router._session_handles) == len(router.known_session_ids()) == 32
        now += dispatcher._IDLE_SESSION_SECONDS + 1
        await model.cleanup_idle()
        assert not router._session_handles and not router.known_session_ids()
    finally:
        release.set()
        await asyncio.gather(*tasks, return_exceptions=True)
        await model.shutdown()


def test_response_metadata_keeps_latest_completed_sessions():
    from openagent_core.engine import Agent

    agent = Agent()
    for index in range(128):
        agent._store_response_meta(str(index), ModelResponse(content="", model="first"))
    agent._store_response_meta("0", ModelResponse(content="", model="latest"))
    agent._store_response_meta("128", ModelResponse(content="", model="next"))

    assert len(agent._last_response_meta) == 128
    assert agent.last_response_meta("0") == {"model": "latest"}
    assert agent.last_response_meta("1") == {}
    assert agent.last_response_meta("128") == {"model": "next"}
    agent._store_response_meta("128", None)
    assert agent.last_response_meta("128") == {}
