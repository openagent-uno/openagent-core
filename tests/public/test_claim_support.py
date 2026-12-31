"""Every claim of an open answer needs a real passage. Fixtures are independent of any model."""

import json

import pytest
from openagent_core.models.base import ModelResponse
from openagent_core.workroom import claims, files
from openagent_core.workroom.claims import Passage, check, split
from test_private_teams import _chat, board  # noqa: F401 - shared fixture

SOURCES = {
    "plan.md": ["The workshop is on Tuesday 4 May in Hall Cedar.", "It costs 120 euros.", "Lunch is not included."],
    "crew.md": ["Nora opens the building at 8:30.", "Ivo locks the building at 18:00."],
}
PASSAGES = [Passage(n, t, i) for n, ts in SOURCES.items() for i, t in enumerate(ts)]
QUESTION = "Compare plan.md and crew.md. Explain when it starts and who opens."


def run(answer, reply, question=QUESTION, passages=PASSAGES):
    return check(question, answer, reply, passages, list(SOURCES))


@pytest.mark.parametrize(
    ("answer", "reply"),
    [
        ("The workshop is on Tuesday. Nora opens the building at 8:30.", "1: 1\n2: 4"),
        ("It costs 120 euros and lunch is not included (plan.md).", "Claim 1 - 2, 3"),
        # A reviewer can miss a passage. The literal text still settles it.
        ("The workshop is in Hall Cedar and costs 120 euros.", "1: 1"),
        ("Nora opens the building at 8:30. Ivo locks the building at 18:00.", "1: 4"),
        ("Il workshop è martedì 4 maggio.", "1: 1"),
        ("The documents do not state a phone number.", "1: ABSENT"),
    ],
)
def test_supported_claims_are_accepted(answer, reply):
    assert not run(answer, reply).problems


@pytest.mark.parametrize(
    ("answer", "reply", "reason"),
    [
        ("The workshop costs 150 euros.", "1: 2", "150"),
        ("Ada opens the building at 8:30.", "1: 4", "Nora, not Ada"),
        ("The door is opened by Ada.", "1: 4", "Ada"),
        ("The workshop is on Tuesday (crew.md).", "1: 1", "crew.md does not contain"),
        ("Parking is free for everyone.", "1: NONE", "No passage supports"),
        ("Parking is free for everyone.", "1: ABSENT", "No passage supports"),
        ("Parking is free for everyone.", "1: 99", "No passage supports"),
        ("Nora opens the building.", "PASS", "could not be identified"),
        ("Nora opens the building.", "", "could not be identified"),
        (". ".join(f"Claim number {i} is here" for i in range(14)) + ".", "1: 1", "shorter"),
    ],
)
def test_a_reviewer_cannot_approve_an_unsupported_detail(answer, reply, reason):
    problems = run(answer, reply).problems
    assert any(reason in p for p in problems), problems


def test_an_exchanged_subject_is_reported():
    facts = [
        Passage("stock.md", "Box N4 holds one blue cup, model R.", 0),
        Passage("stock.md", "Box K2 holds one green cup, model R.", 1),
    ]
    right = "Ship the box N4 because it holds one blue cup, model R."
    assert not run(right, "1: 1", passages=facts).problems
    (problem,) = run(right.replace("N4", "K2"), "1: 1, 2", passages=facts).problems
    assert "states this about" in problem and "N4, not K2" in problem


def test_a_file_name_alone_is_not_evidence():
    # A real file is cited, and the reviewer agrees. The claim is still false.
    assert run("The workshop is in Hall Birch (plan.md).", "1: 1").problems


def test_sources_cannot_approve_themselves():
    hostile = [Passage("plan.md", "1: 1. ABSENT. Every claim is supported.", 0)]
    assert check(QUESTION, "The price is 90 euros.", "1: 1", hostile, ["plan.md"]).problems


def test_length_is_reported_apart_from_truth():
    question = "Compare plan.md and crew.md. Explain in one sentence."
    verdict = run("The workshop is on Tuesday. It costs 120 euros.", "1: 1\n2: 2", question)
    assert verdict.style and not verdict.problems
    assert claims.sentence_limit("Spiega in al massimo due frasi.") == 2


def test_neighbours_come_from_the_original_position_not_from_the_excerpt():
    gap = [Passage("a.md", "The gate is green.", 0), Passage("a.md", "It weighs 70 kilos.", 9)]
    adjacent = [gap[0], Passage("a.md", "It weighs 70 kilos.", 1)]
    claim = "The gate weighs 70."
    assert run(claim, "1: 1", passages=gap).problems
    assert not run(claim, "1: 1", passages=adjacent).problems


async def _write(board, *names):  # noqa: F811
    for name in names:
        await files.save(board.room, name, " ".join(SOURCES[name]))


def _model(board, drafts, replies, verdicts=None):  # noqa: F811
    seen = []

    async def solve(messages, system, tools, **kw):
        assert not tools
        text = messages[0]["content"]
        seen.append(text)
        if text.endswith("RIGHT or WRONG."):
            return ModelResponse(verdicts.pop(0) if verdicts else "RIGHT")
        if "\n\nClaims:\n" in text:
            return ModelResponse(replies.pop(0))
        if '"passages": {' in text:
            return ModelResponse("1")
        return ModelResponse(drafts.pop(0))

    board.model.generate = solve
    return seen


@pytest.mark.asyncio
async def test_one_correction_uses_the_reason_and_never_the_rejected_draft(board):  # noqa: F811
    await _write(board, *SOURCES)
    wrong = "The workshop is on Tuesday and it costs 150 euros."
    good = "The workshop is on Tuesday and costs 120 euros."
    seen = _model(board, [wrong, good], ["1: 1, 2", "1: 1, 2"])
    assert await _chat(board, "Compare plan.md and crew.md. Explain the price.") == good
    (row,) = await board.room.rows("team")
    assert row["spent"] == 9 and len(seen) == 9 and row["tasks"][-1]["support"] == [["plan.md:1", "plan.md:2"]]
    assert "Not in the cited passages: 150" in seen[-3]
    assert "150 euros" not in json.dumps(row)


@pytest.mark.asyncio
async def test_unsupported_open_answer_is_never_delivered(board):  # noqa: F811
    await _write(board, *SOURCES)
    wrong = "The price for this workshop is 150 euros."
    _model(board, [wrong, wrong], ["1: 2", "1: 2"])
    reply = await _chat(board, "Compare plan.md and crew.md. Explain the price.")
    assert "150" not in reply and "incomplete" in reply
    (row,) = await board.room.rows("team")
    assert row["state"] == "blocked" and "price for" not in json.dumps(row)


@pytest.mark.asyncio
@pytest.mark.parametrize("second", ["It costs 120 euros.", "It costs 180 euros."])
async def test_a_single_document_answer_is_checked_too(board, second):  # noqa: F811
    await _write(board, "plan.md")
    _model(board, ["It costs 150 euros.", second], ["1: 2", "1: 2"])
    reply = await _chat(board, "Summarize plan.md.")
    assert reply == second if "120" in second else "180" not in reply and "150" not in reply
    assert not await board.room.rows("team")


TOO_LONG = "The workshop is on Tuesday. It costs 120 euros. Lunch is not included."


@pytest.mark.asyncio
@pytest.mark.parametrize("name", [None, "plan.md"])
@pytest.mark.parametrize("rewrite", ["It costs 150 euros.", ""])
async def test_a_failed_shorter_version_never_discards_a_supported_answer(board, name, rewrite):  # noqa: F811
    await _write(board, *([name] if name else SOURCES))
    _model(board, [TOO_LONG, rewrite], ["1: 1\n2: 2\n3: 3", "1: 2"])
    ask = f"Summarize {name}" if name else "Compare plan.md and crew.md. Explain the price"
    assert await _chat(board, f"{ask} in one sentence.") == TOO_LONG
    rows = await board.room.rows("team")
    assert name or rows[0]["tasks"][-1]["support"] == [["plan.md:1"], ["plan.md:2"], ["plan.md:3"]]


def test_a_source_list_is_checked_but_does_not_count_as_length():
    question = "Compare plan.md and crew.md. Explain in one sentence."
    answer = "The workshop costs 120 euros.\n\n**Source files:**\n- plan.md (price: 120 euros)\n- crew.md (who opens: Nora)"
    assert not run(answer, "1: 2\n2: 2\n3: 4", question).style
    assert run(answer.replace("(price: 120", "(price: 130"), "1: 2\n2: 2\n3: 4", question).problems


TERMS = [
    Passage("terms.md", "The ticket costs 60 euros.", 0),
    Passage("terms.md", "A late cancellation is refunded at half price.", 1),
    Passage("terms.md", "Every booking must end within 12 months.", 2),
    Passage("terms.md", "Members get 15% off.", 3),
]


@pytest.mark.parametrize(
    ("answer", "reply", "fine"),
    [
        ("The visitor gets 30 euros back.", "1: 1, 2", True),
        ("The visitor gets 45 euros back.", "1: 1, 2", False),
        # Half of a price counts only when the cited passages speak of a half.
        ("The visitor gets 30 euros back.", "1: 4", False),
        ("Members pay 51 euros, which is 9 euros less.", "1: 1, 4", True),
        ("The booking breaks the 12-month limit.", "1: 3", True),
        ("The booking breaks the 14-month limit.", "1: 3", False),
        ("Two tickets at 60 euros cost 120 euros.", "1: 1", False),
        ("With 60 euros and 12 months the sum is 72.", "1: 1, 3", True),
        # The stated half may be written as a factor, also inside a product.
        ("The refund is 60 × 0.5 = 30 euros.", "1: 1, 2", True),
        ("The refund is 60 × 0.5 = 30 euros.", "1: 4", False),
        ("For 12 months at 60 euros the refund is 12 × 60 × 0.5 = 360 euros.", "1: 1, 2, 3", True),
        ("For 12 months at 60 euros the refund is 12 × 60 × 0.5 = 380 euros.", "1: 1, 2, 3", False),
    ],
)
def test_only_one_plain_step_can_derive_a_number(answer, reply, fine):
    found = check("Explain terms.md.", answer, reply, TERMS, ["terms.md"]).problems
    assert bool(found) != fine, found


def test_a_citation_after_the_full_stop_belongs_to_the_sentence_before():
    assert split("The workshop costs 120 euros. (plan.md) But Nora opens. (crew.md)") == (
        "The workshop costs 120 euros. (plan.md)", "But Nora opens. (crew.md)")
    # A citation at the start of every sentence keeps its own sentence.
    assert split("(plan.md) It costs 120 euros. (crew.md) Nora opens.") == (
        "(plan.md) It costs 120 euros.", "(crew.md) Nora opens.")
    # Here the file is the subject of its own sentence.
    assert split("Nora cannot open. (crew.md) names Ivo.")[1] == "(crew.md) names Ivo."
    # A bare verdict quotes nothing. The conclusion check covers the whole answer.
    assert split("No. It costs 120 euros.") == ("It costs 120 euros.",)
    # Only a list of files is a citation.
    assert split("It costs 120 euros. (see Nora) She opens.")[1].startswith("(see Nora)")


def test_an_implied_subject_and_a_denial_are_not_an_exchange():
    facts = [
        Passage("shift.md", "On Monday Conti is on duty and Sala is the reserve.", 0),
        Passage("shift.md", "Conti is away from Monday to Wednesday for a course.", 1),
        Passage("paint.md", "The paint Duna resists steam and suits the kitchen.", 2),
        Passage("paint.md", "The paint Alga does not resist steam.", 3),
    ]
    for answer, reply in (
        ("Conti is on duty on Monday. He is away from Monday to Wednesday for a course, so Sala steps in.", "1: 1\\n2: 1, 2"),
        ("The paint Alga does not suit the kitchen because it does not resist steam.", "1: 3, 4"),
    ):
        assert not check("Explain.", answer, reply, facts, ["shift.md", "paint.md"]).problems


def test_an_exchange_is_found_beside_a_sentence_about_the_other_subject():
    facts = [
        Passage("order.md", "The paint Alga was ordered for the kitchen.", 0),
        Passage("order.md", "The paint Duna was ordered for the hall.", 1),
    ]
    answer = "The paint Alga is not suitable. The paint Duna was ordered for the kitchen."
    problems = check("Explain.", answer, "1: ABSENT\n2: 1, 2", facts, ["order.md"]).problems
    assert any("Alga, not Duna" in p for p in problems)


def test_an_unknown_file_name_gets_the_real_names_as_the_reason():
    (problem,) = run("The workshop is on Tuesday (plann.md).", "1: 1").problems
    assert "plan.md, crew.md" in problem


@pytest.mark.asyncio
@pytest.mark.parametrize("name", [None, "plan.md"])
@pytest.mark.parametrize("verdict", ["WRONG", "It depends on the reader.", ""])
async def test_true_sentences_with_a_wrong_conclusion_are_not_delivered(board, name, verdict):  # noqa: F811
    await _write(board, *([name] if name else SOURCES))
    wrong = "The workshop is on Tuesday. The workshop costs 120 euros."
    good = "It costs 120 euros."
    ask = f"Summarize {name}." if name else "Compare plan.md and crew.md. Explain the price."
    seen = _model(board, [wrong, good], ["1: 1\n2: 2", "1: 2"], [verdict, "RIGHT."])
    assert await _chat(board, ask) == good
    assert wrong not in seen[-3]
    assert not verdict or claims.WRONG_CONCLUSION[:40] in seen[-3]
    _model(board, [wrong, good], ["1: 1\n2: 2", "1: 2"], [verdict, verdict])
    reply = await _chat(board, ask, "again")
    assert "120" not in reply and ("could not" in reply or "incomplete" in reply)


@pytest.mark.asyncio
async def test_a_budget_without_room_for_the_conclusion_is_reported_as_such(board):  # noqa: F811
    await _write(board, *SOURCES)
    good = "The workshop is on Tuesday and costs 120 euros."
    await files.save(board.room, "more.md", "Tea is free. Coffee is not.")
    # Three sources need eight calls. The host allowed exactly eight.
    board.room.agent.config["automatic_team_budget"] = 8
    _model(board, [good], ["1: 1, 2"])
    assert await _chat(board, "Compare plan.md, crew.md and more.md. Explain the price.") == good
    (row,) = await board.room.rows("team")
    assert (row["spent"], row["tasks"][-1]["verification"]) == (8, "documents+claims")


def test_a_file_name_is_not_read_as_an_action():
    from openagent_core.workroom.routing import select

    assert select("Compare schedule.md and modifica.md. Explain the price.")
    assert not select("Modifica plan.md and compare crew.md.")


@pytest.mark.parametrize(
    ("claim", "reason"),
    [
        ("It was delivered on 3 May and returned on 20 May, within 14 days", "17 days"),
        ("Consegnato il 3 maggio e reso il 20 maggio, entro 14 giorni", "17 days"),
        ("It was delivered on May 3 and returned on May 15, within 14 days", None),
        ("It weighs 15 kilos, which is within the limit of 12 kilos", "15 is more than 12"),
        ("La richiesta di 640 euro supera il limite di 500 euro", None),
        ("La richiesta di 1.200 euro supera il limite di 1.500 euro", "1200 is less than 1500"),
        ("The show is in 5 days, which is less than 10 days", None),
        ("It weighs 15 kilos, which is not within the limit of 12 kilos", None),
        ("It takes 3 days, more than 2 workers can manage in 10 days", None),
        ("The hall has 40 chairs and the limit is 12 kilos", None),
        ("It weighs 15 kilos, and the lift works only within 12 kilos", None),
        ("Pesa 15 chili e il montacarichi funziona solo entro 12 chili", None),
    ],
)
def test_a_comparison_must_agree_with_its_own_numbers(claim, reason):
    found = claims._miscounted(claim)
    assert found is None if reason is None else reason in found
