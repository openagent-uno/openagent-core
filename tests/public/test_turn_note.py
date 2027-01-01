"""A note of one turn must not change what the provider has already read."""
from openagent_core.models.providers.message import Message
from openagent_core.turn_note import add_note, with_turn_notes


def text(messages):
    return [(m.role, m.content) for m in messages]


def saved(messages):
    """The session as the next turn loads it."""
    loaded = [Message.from_dict(m.to_dict()) for m in messages if m.role != "system"]
    for message in loaded:
        message.from_history = True
    return loaded


def test_a_note_stays_with_its_turn_and_outside_the_words_of_the_user():
    run = [Message(role="system", content=add_note(add_note("Rules", "[Checkpoint 1]"), "\n\nUse a table.")),
           Message(role="user", content="How many?")]
    first = with_turn_notes(run)
    assert text(first) == [("system", "Rules"), ("user", "[Checkpoint 1]\n\nUse a table.\n\nHow many?")]
    assert run[1].content == "How many?"

    run += [Message(role="assistant", content="240"), Message(role="user", content="Try again.", temporary=True)]
    assert text(with_turn_notes(run))[:2] == text(first)

    # The next turn has no note, or another one. Everything before it stays the same.
    for system, asked in (("Rules", "Which?"), (add_note("Rules", "[Checkpoint 2]"), "[Checkpoint 2]\n\nWhich?")):
        turn = [Message(role="system", content=system), *saved(run[:3]), Message(role="user", content="Which?")]
        assert text(with_turn_notes(turn)) == [*text(first), ("assistant", "240"), ("user", asked)]


def test_a_note_without_a_plain_text_message_stays_in_the_prompt():
    for message in (Message(role="user", content=[{"type": "text", "text": "Look"}]),
                    Message(role="user", content="Old", from_history=True)):
        sent = with_turn_notes([Message(role="system", content=add_note("Rules", "[Checkpoint]")), message])
        assert text(sent) == [("system", "Rules\n\n[Checkpoint]"), ("user", message.content)]
    assert with_turn_notes([]) == []
    plain = [Message(role="user", content="Hi")]
    assert with_turn_notes(plain)[0] is plain[0]


def test_a_later_request_of_the_same_turn_does_not_get_the_note_again():
    from openagent_core.turn_note import without_note

    system = add_note("Rules", "[Checkpoint]")
    first = [Message(role="system", content=system), Message(role="user", content="How many?")]
    with_turn_notes(first)

    # The run enters the model again in the same turn, for example after a shell command has finished.
    again = [Message(role="system", content=without_note(system)), *saved(first),
             Message(role="assistant", content="240", from_history=True),
             Message(role="user", content="[a shell command finished]")]
    sent = with_turn_notes(again)
    assert text(sent) == [("system", "Rules"), ("user", "[Checkpoint]\n\nHow many?"), ("assistant", "240"),
                          ("user", "[a shell command finished]")]
    assert not again[-1].provider_data
    assert without_note("Rules") == "Rules" and without_note(None) is None


def test_text_that_a_team_adds_behind_the_note_stays_in_the_system_prompt():
    from openagent_core.models.dispatcher import _compose_member_system

    member = _compose_member_system(add_note("Rules", "[Checkpoint]"), "coding")
    leader = ("You coordinate a team.\n" + add_note("Rules", "[Checkpoint]") +
              "\n\n<summary_of_previous_interactions>\nOld summary\n</summary_of_previous_interactions>")
    for system, kept in ((member, "coding specialist"), (leader, "Old summary")):
        run = [Message(role="system", content=system), Message(role="user", content="Fix the bug")]
        sent = with_turn_notes(run)
        assert kept in sent[0].content and "[Checkpoint]" not in sent[0].content
        assert "turn-note" not in sent[0].content
        assert sent[1].content == "[Checkpoint]\n\nFix the bug"
        assert run[1].provider_data == {"openagent_turn_note": "[Checkpoint]"}
