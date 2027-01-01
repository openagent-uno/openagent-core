"""The first-turn warm-up: best-effort steps on worker threads, nothing loaded that the host does not use."""
import asyncio
import sys
import threading
import types
from unittest.mock import patch

import pytest

from openagent_core import warmup


@pytest.mark.asyncio
async def test_it_imports_the_first_turn_modules_off_the_event_loop_and_reports_each_step():
    loop_thread, threads = threading.get_ident(), []
    real = warmup._import

    def importing(name):
        threads.append(threading.get_ident())
        return real(name)

    with patch.object(warmup, "FIRST_TURN_MODULES", ("json", "string")), \
            patch.object(warmup, "LAZY_CLIENT_TREES", {}), \
            patch.object(warmup, "_import", importing), \
            patch.object(warmup, "_load_tokenizers", lambda agent, models: None):
        seconds = await warmup.warm_first_turn(modules=("textwrap",))
    assert list(seconds) == ["json", "string", "textwrap", "tokenizer"]
    assert all(value >= 0 for value in seconds.values())
    assert threads and loop_thread not in threads


def test_every_first_turn_module_is_a_module_of_this_package():
    from importlib.util import find_spec

    for name in warmup.FIRST_TURN_MODULES:
        assert name.startswith("openagent_core.") and find_spec(name) is not None, name


@pytest.mark.asyncio
async def test_a_step_that_fails_is_left_out_and_the_rest_still_runs():
    def tokenizer(agent, models):
        raise OSError("no network")

    with patch.object(warmup, "FIRST_TURN_MODULES", ("json",)), \
            patch.object(warmup, "_load_tokenizers", tokenizer):
        seconds = await warmup.warm_first_turn(modules=("a_module_that_does_not_exist", "string"))
    assert set(seconds) >= {"json", "string"}
    assert "a_module_that_does_not_exist" not in seconds and "tokenizer" not in seconds


@pytest.mark.asyncio
async def test_a_client_library_is_completed_only_when_the_host_already_imported_it():
    imported = []

    def importing(name):
        imported.append(name)
        return types.ModuleType(name)

    trees = {"used_client": "used_client.resources", "unused_client": "unused_client.resources"}
    with patch.object(warmup, "FIRST_TURN_MODULES", ()), patch.object(warmup, "LAZY_CLIENT_TREES", trees), \
            patch.dict(sys.modules, {"used_client": types.ModuleType("used_client")}), \
            patch.object(warmup, "_import", importing), \
            patch.object(warmup, "_load_tokenizers", lambda agent, models: None):
        await warmup.warm_first_turn()
    assert imported == ["used_client.resources"]


def test_tokenizers_are_loaded_for_the_default_and_for_the_models_a_host_names():
    loaded = []
    agent = types.SimpleNamespace(model=types.SimpleNamespace(effective_model_id=lambda sid: "local:first-model"))
    with patch("openagent_core.core._runner.utils.tokens._select_tokenizer", lambda model: loaded.append(model)):
        warmup._load_tokenizers(agent, ("hosted:second-model", "third-model"))
        assert loaded == ["first-model", "second-model", "third-model"]
        loaded.clear()
        warmup._load_tokenizers(None, ())
        assert loaded == ["gpt-4o"]


@pytest.mark.asyncio
async def test_cancelling_the_warm_up_stops_it():
    started = threading.Event()
    release = threading.Event()
    imported = []

    def slow(name):
        imported.append(name)
        started.set()
        release.wait(5)
        return types.ModuleType(name)

    with patch.object(warmup, "FIRST_TURN_MODULES", ("first", "second")), \
            patch.object(warmup, "_import", slow):
        task = asyncio.create_task(warmup.warm_first_turn())
        await asyncio.to_thread(started.wait, 5)
        task.cancel()
        release.set()
        with pytest.raises(asyncio.CancelledError):
            await task
    # The step that had begun ends on its thread; no further step starts.
    assert imported == ["first"]
