"""Long private documents: complete pages, one revision, no silent omissions."""

import json
import re

import pytest
from openagent_core.models.base import ModelResponse
from openagent_core.workroom import documents, files, pages, teams
from test_private_teams import _chat, board  # noqa: F401 - shared fixture

FILL = "Section {} describes routine maintenance work with no decision about people or places."


def long_text(count=110, **facts):
    lines = [FILL.format(i) for i in range(count)]
    for where, text in facts.items():
        lines[int(where[1:])] = text
    return "\n".join(lines)


def test_every_passage_is_on_a_page_and_neighbours_overlap():
    sources = [long_text(), "Short note.", "word " * 1500, "a. " * 200]
    lines = [pages.passages(t) for t in sources]
    layout = pages.layout(sources, lines)
    for i, passages in enumerate(lines):
        mine = [p for p in layout if p.source == i]
        covered = {n for p in mine for n in range(p.start, p.stop)}
        assert covered == set(range(len(passages)))
        assert [p.number for p in mine] == list(range(1, mine[0].total + 1))
        for page in mine:
            assert sum(map(len, passages[page.start : page.stop])) <= pages.PAGE
            assert page.stop - page.start <= pages.SHORT
        for left, right in zip(mine, mine[1:]):
            assert right.start == left.stop - 1 and right.stop > left.stop
    assert [p.total for p in layout if p.source == 1] == [1]
    assert "".join("".join(lines[2]).split()) == "word" * 1500


def test_the_hard_limits_fail_instead_of_dropping_text():
    big = "\n".join(["x" * 900] * 30)
    with pytest.raises(pages.TooLarge):
        documents.prepare("Compare a.md, b.md, c.md and d.md.", list("abcd"), [big] * 4)
    lines = [tuple(["y" * 900] * 30)]
    source = ["\n".join(lines[0])]
    # Context can be dropped, but a passage that a reader selected cannot.
    assert len(pages.evidence(source, lines, {(0, n) for n in range(0, 30, 2)})) == 15
    with pytest.raises(pages.TooLarge):
        pages.evidence(source, lines, {(0, n) for n in range(20)})


def test_a_rare_name_links_pages_that_no_single_reader_can_connect():
    text = long_text(L5="The contact is whoever owns unit P7.", L90="Unit P7 belongs to Kim.")
    lines = [pages.passages(text)]
    chosen = pages.evidence([text], lines, {(0, 5)})
    assert (0, 90) in chosen and len(chosen) <= 8
    excerpt = pages.excerpt(lines[0], [n for _, n in chosen])
    assert "Kim" in excerpt and excerpt.count("…") == 3


def _decision():
    text = long_text(L5="Rule: the desk is run by Lee.", L100="From Monday the desk is run by Max.")
    return documents.prepare("Check log.md. Explain who runs the desk.", ["log.md"], [text])


def test_a_page_reader_can_say_none_but_not_hide_a_passage():
    doc = _decision()
    page = doc.pages[0]
    size = page.stop - page.start
    assert doc.reconcile(0, "NONE", "none.") == ("none", "no-passage")
    assert doc.reconcile(0, "NONE", "6")[0] == "6"
    assert doc.reconcile(0, "6", "8")[0] == "6, 8"
    # Unusable replies keep the complete page.
    for reply in ("Nothing here", "0", str(size + 1), "NONE because it is empty"):
        assert doc.reconcile(0, reply, "NONE")[1] == "complete-source"


def test_a_clear_selection_needs_no_second_reader_but_none_does():
    doc = _decision()
    size = doc.pages[0].stop - doc.pages[0].start
    assert doc.settled(0, "6, 8") == ("6, 8", "passage-references")
    assert doc.settled(0, "6\n\nPassage 6 gives the rule.") == ("6", "passage-references")
    for reply in ("NONE", "Nothing here", "0", str(size + 1), "Passages 6 and 8 matter."):
        assert doc.settled(0, reply) is None
    assert doc.settled(len(doc.pages), "6") is None  # the answer always has a reviewer
    short = documents.prepare("Compare a.md and b.md. Explain who runs the desk.", ["a.md", "b.md"], ["One. Two.", "Three."])
    assert short.settled(0, "1") is None


def _solver(seen, answer, find):
    async def solve(messages, system, tools, **kw):
        assert not tools
        text = messages[0]["content"]
        seen.append(text)
        if text.endswith("RIGHT or WRONG."):
            return ModelResponse("RIGHT")
        if "\n\nClaims:\n" in text:
            number = re.search(r"\[(\d+)\] [\w.]+: [^\n]*" + re.escape(find), text)
            return ModelResponse(f"1: {number[1]}" if number else "1: NONE")
        data = json.loads(text.split("\n\n")[0])
        if "passages" in data:
            hits = [n for n, line in data["passages"].items() if find in line]
            return ModelResponse(", ".join(hits) or "NONE")
        return ModelResponse(answer)

    return solve


@pytest.mark.asyncio
@pytest.mark.parametrize("sources", [["log.md"], ["log.md", "note.md"]])
async def test_a_fact_on_the_last_page_reaches_the_answer(board, sources):  # noqa: F811
    text = long_text(L108="The desk is run by Max.")
    await files.save(board.room, "log.md", text)
    await files.save(board.room, "note.md", "Lunch is at noon.")
    seen = []
    board.model.generate = _solver(seen, "The desk is run by Max.", "run by Max")
    goal = "Check log.md." if len(sources) == 1 else "Compare log.md and note.md."
    assert await _chat(board, goal + " Explain who runs the desk.") == "The desk is run by Max."
    (row,) = await board.room.rows("team")
    count = len(row["tasks"]) - 1
    total = max(p.total for p in documents.prepare(goal, ["log.md"], [text]).pages)
    assert total == 3 and count == total + len(sources) - 1
    assert row["document_version"] == 2 and row["spent"] <= row["budget"] <= 49
    assert all(len(t) < 9000 for t in seen)
    # Every reserved call was used or given back.
    assert row["spent"] == len(seen)
    last_page = row["tasks"][total - 1]
    assert last_page["answer"] != "none" and last_page["attempts"][0]["reviewer"] == ""
    assert all(t["attempts"][0]["reviewer"] for t in row["tasks"] if t["attempts"] and t is not last_page)
    assert row["tasks"][-1]["support"] == [["log.md:109"]]
    # The board shows progress, never text or the pinned position data.
    view = teams.public(row, 0)
    assert "routine maintenance" not in json.dumps(row)
    assert not {"hashes", "stamps", "document_version", "flexible"} & set(view)


@pytest.mark.asyncio
async def test_a_revision_change_invalidates_every_page_and_resume(board):  # noqa: F811
    text = long_text(L5="The desk is run by Max.")
    await files.save(board.room, "log.md", text)
    seen = []
    solve = _solver(seen, "The desk is run by Max.", "run by Max")
    changed = []

    async def edit(messages, **kw):
        if len(seen) == 2 and not changed:
            changed.append(1)
            current = (await board.room.rows("file"))[0]
            await files.save(
                board.room, "log.md", text.replace("Max", "Lee"), revision=current["revision"]
            )
        return await solve(messages, **kw)

    board.model.generate = edit
    reply = await _chat(board, "Check log.md. Explain who runs the desk.")
    assert changed and "Max" not in reply and "could not verify" in reply, reply
    (team,) = await board.room.rows("team")
    assert team["state"] not in {"review", "accepted"}
    with pytest.raises(ValueError):
        await teams.decide(board.room, team["id"], team["revision"], "resume")


@pytest.mark.asyncio
async def test_a_host_limit_is_respected_and_reported(board):  # noqa: F811
    await files.save(board.room, "log.md", long_text())
    board.room.agent.config["automatic_team_budget"] = 7
    seen = []
    board.model.generate = _solver(seen, "Nothing.", "zzz")
    reply = await _chat(board, "Check log.md. Explain who runs the desk.")
    assert "too long" in reply and not seen


@pytest.mark.asyncio
async def test_a_long_number_question_still_needs_a_table(board):  # noqa: F811
    await files.save(board.room, "log.md", long_text())
    seen = []
    board.model.generate = _solver(seen, "4", "zzz")
    reply = await _chat(board, "Check log.md. Return only the number of sections.")
    assert "too long" in reply and not seen


def test_a_rare_ordinary_word_links_a_role_to_the_person_who_has_it():
    text = long_text(
        L11="The turtles are fed by the person in charge of the greenhouse.",
        L95="From 1 April Odile is in charge of the greenhouse.",
    )
    lines = [pages.passages(text)]
    assert (0, 95) in pages.evidence([text], lines, {(0, 11)})
    # The question itself can point at a passage that no reader selected.
    assert (0, 11) in pages.evidence([text], lines, set(), "Who feeds the turtles?")
    # Words that many passages repeat never pull in the rest of the document.
    assert len(pages.evidence([text], lines, {(0, 11)})) <= 3 * 14


def test_an_explanation_around_the_numbers_does_not_change_them():
    doc = _decision()
    long_reply = "6\n\n**Explanation:** Passage 6 gives the rule. " + "It is relevant. " * 200
    assert doc.reconcile(0, long_reply, "I looked at every passage.\n**NONE**")[0] == "6"
    # Numbers inside a sentence are not a selection.
    assert doc.reconcile(0, "Passages 6 and 8 matter.", "NONE")[1] == "complete-source"
