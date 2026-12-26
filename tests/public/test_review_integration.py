import asyncio
import sqlite3
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import pytest

from openagent_core.core import review_run, skill_review
from openagent_core.core.child_session import ChildSessionResult
from openagent_core.mcp.servers.skills import handlers
from openagent_core.review_library import ReviewLibrary


def test_versioned_grants_and_evidence(tmp_path):
    path = tmp_path / "reviews.sqlite"
    def allowed(scope, actor, action):
        return scope == "one" and (actor == "lead" or actor == "worker" and action in ("propose", "read"))
    db = sqlite3.connect(path)
    library = ReviewLibrary(db, allowed)
    first = library.submit("one", "worker", "steps", "check", "a", expected=0)
    assert first == library.submit("one", "worker", "steps", "check", "a", expected=0)
    stale = library.submit("one", "worker", "steps", "draft", "b", expected=0)
    assert library.read("one", "worker", "steps") is None
    with pytest.raises(PermissionError):
        library.decide("one", "worker", first, accept=True)
    with pytest.raises(PermissionError):
        library.pending("other", "lead")
    assert library.decide("one", "lead", first, accept=True) == 1
    with pytest.raises(ValueError):
        library.decide("one", "lead", stale, accept=True)
    library.decide("one", "lead", stale, accept=False)
    assert not library.pending("one", "lead")
    second = library.submit("one", "worker", "steps", "new", "c", expected=1)
    assert library.decide("one", "lead", second, accept=True) == 2
    assert library.feedback("one", "lead", "steps", 2, "proof", "reopened")
    assert not library.feedback("one", "lead", "steps", 2, "proof", "reopened")
    with pytest.raises(ValueError):
        library.feedback("one", "lead", "steps", 2, "proof", "verified")
    with pytest.raises(ValueError):
        library.restore("one", "lead", "steps", 1, expected=1)
    assert library.restore("one", "lead", "steps", 1, expected=2) == 3
    db.close()
    db = sqlite3.connect(path)
    library = ReviewLibrary(db, allowed)
    assert library.read("one", "worker", "steps") == (3, "check")
    assert library.read("one", "worker", "steps", 2) == (2, "new")
    assert library.outcomes("one", "lead", "steps", 2) == {"reopened": 1}
    with pytest.raises(PermissionError):
        library.read("other", "worker", "steps")
    db.close()


def test_skill_review_needs_its_own_read_and_records_only_real_writes(tmp_path, monkeypatch):
    monkeypatch.setattr(handlers, "_skills_root", lambda: tmp_path)
    async def child(**kwargs):
        assert kwargs["allowed_tools"] == ("skills",)
        denied = await handlers.skill_manage("update", "sample", "early")
        assert denied["_read_before_write_required"]
        await asyncio.create_task(handlers.skill_view("sample"))
        assert (await handlers.skill_manage("update", "sample", "new"))["ok"]
        assert not (await handlers.skill_manage("remove", "sample"))["ok"]
        review_run.before_request()
        review_run.observe_response(SimpleNamespace(input_tokens=42, output_tokens=17, cache_read_tokens=20))
        review_run.observe_cost(0.15)
        return ChildSessionResult("child", "updated")
    async def check():
        assert (await handlers.skill_manage("create", "sample", "old", "example"))["ok"]
        await handlers.skill_view("sample")
        with patch("openagent_core.core.child_session.run_child_session", child):
            for _ in range(2):
                result = await skill_review.run_review(agent=None, db=None, parent_session_id="p", transcript="test",
                                                        settings=SimpleNamespace(review_mode="write"))
                assert result["result"] == "skill" and result["applied"] == 1
                assert (result["api_calls"], result["input_tokens"], result["output_tokens"]) == (1, 42, 17)
                assert result["estimated_cost_usd"] == 0.15 and result["cache_read_tokens"] == 20
        assert (await handlers.skill_view("sample"))["body"] == "new"
        assert review_run.current.get() is None
    asyncio.run(check())


def test_approval_bridge_never_applies_a_proposal(tmp_path, monkeypatch):
    monkeypatch.setattr(handlers, "_skills_root", lambda: tmp_path)
    async def child(**kwargs):
        assert not (await handlers.skill_manage("create", "example", "do something"))["ok"]
        return ChildSessionResult("child", "PROPOSE\nproposal")
    async def check():
        agent = SimpleNamespace(receive_skill_proposal=AsyncMock())
        with patch("openagent_core.core.child_session.run_child_session", child):
            verdict = await skill_review.run_review(agent=agent, db=None, parent_session_id="s", transcript="test",
                                                    settings=SimpleNamespace())
        assert not list(tmp_path.iterdir())
        assert verdict["result"] == "none"
        agent.receive_skill_proposal.assert_awaited_once()
        assert agent.receive_skill_proposal.await_args.kwargs["proposal"] == "proposal"
    asyncio.run(check())


def test_foreground_preempts_review_and_accounts_partial_work():
    async def check():
        started = asyncio.Event()
        async def child(**kwargs):
            review_run.before_request()
            review_run.observe_response(SimpleNamespace(input_tokens=88))
            started.set()
            await asyncio.Event().wait()
        with patch("openagent_core.core.child_session.run_child_session", child), patch.object(skill_review, "elog") as log:
            task = skill_review.schedule_review(agent=None, db=None, parent_session_id="s", transcript="test",
                                                settings=SimpleNamespace())
            await asyncio.wait_for(started.wait(), 1)
            await review_run.preempt(task)
            assert task.cancelled()
            assert log.call_args.kwargs["input_tokens"] == 88
            assert review_run.current.get() is None
    asyncio.run(check())


def test_actual_async_model_loop_stops_before_second_request():
    from openagent_core.models.providers.base import Model
    from openagent_core.core.metrics import MessageMetrics

    async def check():
        with patch.object(Model, "__abstractmethods__", frozenset()):
            model = Model(id="local-test")
        async def respond(**kwargs):
            kwargs["model_response"].response_usage = MessageMetrics(input_tokens=40)
            kwargs["assistant_message"].tool_calls = [{"name": "lookup"}]
        async def tools(**kwargs):
            if False:
                yield None
        run = review_run.ReviewRun("test", {"max_input_tokens": 40})
        with run.scope(), patch.object(model, "_aprocess_model_response", side_effect=respond) as invoke, \
                patch.object(model, "_prepare_function_calls", return_value=[]), patch.object(model, "arun_function_calls", tools):
            with pytest.raises(review_run.ReviewStopped):
                await model.aresponse([])
            assert invoke.await_count == 1
        assert run.report()["input_tokens"] == 40
    asyncio.run(check())

@pytest.mark.parametrize("text", ["Nothing to save.", "Nothing to save. No new lesson.",
                                  "SKIP. Nothing to save", "I propose a change", "PROPOSE:", ""])
def test_no_free_text_enters_the_approval_queue(text):
    async def check():
        agent = SimpleNamespace(receive_skill_proposal=AsyncMock())
        with patch("openagent_core.core.child_session.run_child_session", return_value=ChildSessionResult("c", text)):
            await skill_review.run_review(agent=agent, db=None, parent_session_id="p", transcript="example",
                                          settings=SimpleNamespace())
        agent.receive_skill_proposal.assert_not_awaited()
    asyncio.run(check())


def test_pending_excludes_superseded_drafts_after_publish_and_restore():
    db = sqlite3.connect(":memory:")
    lib = ReviewLibrary(db, lambda *_: True)
    def submit(name, source, version):
        return lib.submit("team", "agent", name, "text", source, expected=version)
    other = submit("unrelated", "other", 0)
    drafts = [submit("steps", str(i), 0) for i in range(12)]
    lib.decide("team", "lead", drafts[0], accept=True)
    assert [r[0] for r in lib.pending("team", "lead")] == [other]
    lib.decide("team", "lead", submit("steps", "new", 1), accept=True)
    submit("steps", "newer", 2)
    lib.restore("team", "lead", "steps", 1, expected=2)
    assert [r[0] for r in lib.pending("team", "lead")] == [other]
    db.close()
