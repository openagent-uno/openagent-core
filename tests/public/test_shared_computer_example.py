"""The documented walkthrough runs against the public broker and prints its stated transcript."""

import asyncio
import runpy
from pathlib import Path


def test_the_walkthrough_prints_the_documented_transcript(capsys):
    example = Path(__file__).resolve().parents[2] / "examples" / "shared-computer.py"
    asyncio.run(runpy.run_path(str(example))["main"]())
    assert capsys.readouterr().out.splitlines() == [
        "bob reads: drafted in room-1",
        "bob is offered: ['read']",
        "bob writes: denied",
        "same computer: True",
        "carol: no access",
        "bob after revocation: denied",
        "alice continues: drafted in room-1",
        "moved: completed stopped",
        "after the move: drafted in room-1",
        "epoch advanced: True",
    ]
