"""Measure live resources after distinct sessions in the SQLite engine.

Run this script in a fresh Python process per revision with the engine and
SQLite adapter on PYTHONPATH. The provider transport and catalog fetch are
disabled. The same local model is used for every run. Enable --trace to
measure Python allocations independently of the process RSS comparison.
"""
import argparse
import asyncio
import gc
import json
import os
from pathlib import Path
import subprocess
import tempfile
import tracemalloc
from unittest.mock import patch

from openagent_core import (
    ExecutionContext, PrincipalRef, RunRequest, Runtime, RuntimeServices, RuntimeSettings,
)
from openagent_core.core.execution_profile import lean_local_event_scope
from openagent_core.engine import Agent, AgentExecutor, AgentModelCatalog, MemoryDB
from openagent_core.mcp.pool import MCPPool
from openagent_core.models import catalog
from openagent_core.models.dispatcher import ModelDispatcher
from openagent_core.models.native_provider import NativeProvider
from openagent_core.models.providers.base import Model
from openagent_core.models.providers.response import ModelResponse
from openagent_storage_sqlite import SqliteRuntimeStore


class Policy:
    async def authorize(self, context, action, resource, *, audience=()):
        return resource.tenant_id == context.tenant_id and all(a == context.initiator for a in audience)


class LocalModel(Model):
    resumed = False

    def invoke(self, *args, **kwargs):
        raise AssertionError("Unexpected synchronous inference")

    def invoke_stream(self, *args, **kwargs):
        raise AssertionError("Unexpected synchronous stream")

    async def ainvoke(self, *args, **kwargs):
        previous = kwargs.get("messages", [])[:-1]
        LocalModel.resumed = any("fixture-marker" in str(m.content) for m in previous)
        return ModelResponse(role="assistant", content="Ready")

    async def ainvoke_stream(self, *args, **kwargs):
        yield await self.ainvoke(*args, **kwargs)

    def _parse_provider_response(self, response, **kwargs):
        return response

    def _parse_provider_response_delta(self, response):
        return response


def build_model(provider):
    return LocalModel(id="fixture", provider="openai")


def sample(count, dispatcher):
    gc.collect()
    routers = dispatcher._team_providers.values()
    resident = None
    if os.name == "posix":
        resident = int(subprocess.check_output(["ps", "-o", "rss=", "-p", str(os.getpid())]))
    print(json.dumps({
        "sessions": count,
        "rss_kib": resident,
        "live_kib": tracemalloc.get_traced_memory()[0] // 1024 if tracemalloc.is_tracing() else None,
        "native_providers": sum(type(value) is NativeProvider for value in gc.get_objects()),
        "cached": sum(len(router._session_runtime) for router in routers),
        "retired": sum(len(router._retired_runtimes) for router in routers),
        "routes": len(dispatcher._last_pick_by_session),
    }), flush=True)


async def exercise(root, db, count, trace):
    provider = await db.upsert_provider(name="openai", framework="api-based", enabled=True,
                                        base_url="https://example.invalid/v1", api_key=None)
    await db.upsert_model(provider_id=provider, model="fixture", enabled=True, is_classifier=True)
    dispatcher = ModelDispatcher(await db.materialise_providers_config(enabled_only=True))
    agent = Agent(name="Fixture", model=dispatcher, memory=db,
                  mcp_pool=MCPPool.from_config([], include_defaults=False),
                  system_prompt="Answer the fixture.", config={"_enabled_prompt_modules": []})
    executor = AgentExecutor(agent)
    policy = Policy()
    services = RuntimeServices(SqliteRuntimeStore(root / "state.sqlite"), executor, policy,
                               models=AgentModelCatalog(agent, policy))
    runtime = Runtime(RuntimeSettings("agent", root), services, modules=(executor,))
    actor = PrincipalRef("test-host", "tenant", "actor")

    async def turn(index, sid):
        context = ExecutionContext(actor, actor, actor, sid, "agent", (actor,))
        rid = f"run-{index}"
        request = RunRequest(rid, sid, rid, "fixture-marker" if index == 1 else "Hello")
        with lean_local_event_scope():
            await runtime.submit(request, context)
            result = await asyncio.wait_for(runtime.wait(rid, context), 10)
        if result.status != "success" or result.output != "Ready":
            raise AssertionError(f"Unexpected fixture outcome for {rid}")
        if LocalModel.resumed != (index == count + 1):
            raise AssertionError(f"Unexpected session history for {rid}")

    await runtime.start()
    try:
        for index in range(-10, 0):
            await turn(index, "warm")
        if trace:
            tracemalloc.start(1)
        sample(0, dispatcher)
        for index in range(1, count + 1):
            await turn(index, f"session-{index}")
            if index % 32 == 0 or index == count:
                await dispatcher.cleanup_idle()
                sample(index, dispatcher)
        await turn(count + 1, "session-1")
        print(json.dumps({"resumed": LocalModel.resumed}))
    finally:
        await runtime.close()


async def main(count, trace):
    if count < 1:
        raise ValueError("At least one session is required")
    with (tempfile.TemporaryDirectory(prefix="routed-sessions-") as tmp,
          patch.object(catalog, "_maybe_prime_openrouter_cache", lambda: None),
          patch.object(NativeProvider, "_build_runtime_model", build_model),
          patch.object(NativeProvider, "build_runtime_model", build_model)):
        root = Path(tmp)
        db = MemoryDB(str(root / "state.sqlite"))
        await db.connect()
        try:
            await exercise(root, db, count, trace)
        finally:
            await db.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--sessions", type=int, default=192)
    parser.add_argument("--trace", action="store_true")
    args = parser.parse_args()
    asyncio.run(main(args.sessions, args.trace))
