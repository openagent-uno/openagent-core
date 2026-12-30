"""A turn whose output cannot be saved still ends for the clients reading it."""
import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import pytest

from openagent_core.stream.events import OutError, OutTextFinal, TextFinal, TurnComplete
from openagent_core.stream.session import StreamSession


async def _turn(failure, tmp_path):
    report = tmp_path / "report.txt"
    report.write_text("done")

    async def stream(message, **kwargs):
        yield {"kind": "done", "text": f"The report is ready. [FILE:{report}]"}

    agent = SimpleNamespace(config={}, name="fixture", run_stream=stream, memory_db=None,
                            request_cancel=AsyncMock(return_value=False))
    session = StreamSession(agent, client_id="client", session_id="chat", coalesce_window_ms=0, speak_enabled=False)
    frames = []
    with patch("openagent_core.memory.artifacts.persist_output_attachments", new=AsyncMock(side_effect=failure)):
        await session.start()
        try:
            await session.push_in(TextFinal(session_id="chat", text="write it", source="stt"))
            async with asyncio.timeout(5):
                while not frames or not isinstance(frames[-1], TurnComplete):
                    frames.append(await session.outbound.get())
        finally:
            await session.close()
    return frames


@pytest.mark.asyncio
async def test_a_full_disk_keeps_the_answer_and_drops_only_the_file(tmp_path):
    frames = await _turn(OSError(28, "No space left on device"), tmp_path)
    final = next(frame for frame in frames if isinstance(frame, OutTextFinal))
    assert final.text.startswith("The report is ready.") and "could not be saved" in final.text
    assert final.attachments == () and str(tmp_path) not in final.text
    assert frames[-1].reason == "completed"


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", [PermissionError("no longer admitted"), RuntimeError("database is locked")])
async def test_an_unexpected_failure_after_the_answer_still_closes_the_turn(failure, tmp_path, caplog):
    frames = await _turn(failure, tmp_path)
    final = next(frame for frame in frames if isinstance(frame, OutTextFinal))
    assert final.text == "" and final.attachments == ()
    assert [type(frame) for frame in frames].count(OutError) == 1
    assert frames[-1].reason == "error" and str(failure) not in frames[-1].error
    [record] = [r for r in caplog.records if r.msg == "stream.turn.output_failed"]
    assert record.event_data == {"session_id": "chat", "error_type": type(failure).__name__}
    assert not record.exc_info
