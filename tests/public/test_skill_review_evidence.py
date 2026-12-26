"""Background learning must be tied to the completed journal entry."""
import asyncio
from types import SimpleNamespace
from unittest.mock import patch

from openagent_core.core import skill_review
from openagent_core.core.child_session import ChildSessionResult
from openagent_core.memory.db import MemoryDB
from openagent_core.stream.session import StreamSession


def test_long_session_uses_the_completed_turn(tmp_path):
    async def check():
        db = MemoryDB(str(tmp_path / "events.db"))
        session = StreamSession.__new__(StreamSession)
        session.session_id = "long"
        session._agent = SimpleNamespace(memory_db=db, config={"skills": {"enabled": True, "review_enabled": True}})
        try:
            for n in range(135):
                await db.append_session_event("long", "user/message", {"text": f"old-{n}"})
                await db.append_session_event("long", "assistant/message", {"text": "old reply"})
                await db.append_session_event("long", "turn/end", {"reason": "completed"})
            await db.append_session_event("long", "user/message", {"text": "latest"})
            await db.append_session_event("long", "assistant/message", {"text": "verified"})
            end = await db.append_session_event("long", "turn/end", {"reason": "completed"})
            await db.append_session_event("long", "user/message", {"text": "next"})
            with patch.object(skill_review, "schedule_review") as schedule:
                await session._maybe_review_turn("completed", None)
                await session._maybe_review_turn("completed", 0)
                await session._maybe_review_turn("completed", end + 1)
                schedule.assert_not_called()
                await session._maybe_review_turn("completed", end)
                schedule.assert_called_once()
                assert schedule.call_args.kwargs["transcript"] == "UTENTE: latest\n\nAGENT: verified"
        finally:
            await db.close()
    asyncio.run(check())


def test_failed_child_is_not_a_proposal():
    async def check():
        result = ChildSessionResult("child", "private failure details", failed=True, error="provider failed")
        with patch("openagent_core.core.child_session.run_child_session", return_value=result), patch.object(skill_review, "elog") as log:
            verdict = await skill_review.run_review(agent=None, db=None, parent_session_id="p", transcript="example", settings=SimpleNamespace())
            assert verdict is None
            assert log.call_args.args[0] == "skill_review.failed"
            assert "private" not in repr(log.call_args)
    asyncio.run(check())


def test_skip_partial_turns_and_accept_complete_boundary():
    async def check():
        session = StreamSession.__new__(StreamSession)
        session.session_id = "partial"
        events = [{"seq": n, "type": "tool/status", "data": {"text": "step"}} for n in range(1, 402)]
        events[-1] = {"seq": 401, "type": "turn/end", "data": {"reason": "completed"}}

        async def listing(session_id, *, after_seq, limit):
            return [e for e in events if e["seq"] > after_seq][:limit]

        db = SimpleNamespace(list_session_events=listing)
        assert not await session._turn_transcript(db, 401)
        events[0]["type"] = "turn/end"
        assert (await session._turn_transcript(db, 401)).count("step") == 399
        del events[10]
        assert not await session._turn_transcript(db, 401)
        events[20]["type"] = "turn/end"
        assert await session._turn_transcript(db, 401)
    asyncio.run(check())


def test_success_does_not_log_the_proposal():
    async def check():
        result = ChildSessionResult("child", "private proposal")
        with patch("openagent_core.core.child_session.run_child_session", return_value=result), patch.object(skill_review, "elog") as log:
            verdict = await skill_review.run_review(agent=None, db=None, parent_session_id="p", transcript="example", settings=SimpleNamespace())
            assert verdict["text"] == result.text
            assert log.call_args.kwargs["response_chars"] == len(result.text)
            assert "private" not in repr(log.call_args)
    asyncio.run(check())
