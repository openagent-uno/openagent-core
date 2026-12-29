"""Replayed user turns must not include stream wrappers or duplicate bursts."""
from copy import deepcopy

import pytest

from openagent_core.memory.history_view import Admission, conversation_view, direct_messages
from openagent_core.steering import continuation_input


def run(key, text, *, seq=None):
    info = {"continuity_recovery": True, "journal_from_seq": seq} if seq else {}
    return {"run_id": key, "metadata": info, "messages": [{"role": "user", "content": text}]}


def questions(raw, admitted):
    before = deepcopy((raw, admitted))
    view = conversation_view(raw, admitted)
    assert (raw, admitted) == before
    return [m["content"] for r in view for m in direct_messages(r) if m["role"] == "user"]


def test_nested_confirmed_steering_uses_only_each_new_input():
    a = "start"
    b = continuation_input([a], "next")
    c = continuation_input([b], "final")
    turns = [a, b, c]
    raw = [run("extra", "next", seq=1)] + [run(i, t) for i,t in enumerate(turns)]
    index = {i: Admission(i,t,"cancelled" if i < 2 else "success") for i,t in enumerate(turns)}
    assert questions(raw,index) == ["start","next","final"]


@pytest.mark.parametrize("reason", ["previous succeeded", "missing previous", "nonadjacent", "literal"])
def test_unproven_continuation_is_still_user_authored(reason):
    original = "now"
    b = continuation_input(["other" if reason == "literal" else original], "keep")
    previous = Admission(0, original, "success" if reason == "previous succeeded" else "cancelled")
    raw = [run("a",original),run("b",b)]
    index = {"a":previous, "b":Admission(2 if reason=="nonadjacent" else 1,b,"success")}
    if reason == "missing previous":
        raw.pop(0)
    assert questions(raw,index)[-1] == b


def test_complete_witness_group_matches_one_burst_and_keeps_other_occurrences():
    previous = "earlier"
    first, second = "one\n\ntwo", "three\n\nfour"
    current = first+"\n\n"+second
    b = continuation_input([previous], current)
    index = {"a":Admission(0,previous,"cancelled"),"b":Admission(1,b,"success")}
    raw = [run("w2",second,seq=2),run("w1",first,seq=1),run("w3",second,seq=3),
           run("a",previous),run("b",b)]
    result = questions(raw,index)
    assert result.count(current) == 1 and result.count(second) == 1
    assert first not in result and previous in result


def test_journal_coverage_never_drops_an_isolated_substring():
    raw = [run("w","middle",seq=3),run("b","one\n\nmiddle\n\nthree")]
    index = {"b":Admission(0,raw[-1]["messages"][0]["content"],"success")}
    assert "middle" in questions(raw,index)


def test_salvaged_start_needs_both_stopped_turn_and_journal_tail():
    previous, detail = "draft", "revision"
    combined = previous+"\n\n"+detail
    index = {"a":Admission(0,previous,"cancelled"),"b":Admission(1,combined,"success")}
    raw = [run("a",previous),run("b",combined)]
    assert questions(raw,index)==[previous,combined]
    assert questions([run("w",detail,seq=1),*raw],index)==[previous,detail]


def test_mixed_block_keeps_the_answer_and_incomplete_second_occurrence():
    start, last = "first", "second"
    joined = start+"\n\n"+last
    extra = run("s0", "outside", seq=1)
    extra["messages"].append({"role": "user", "content": start})
    end = run("s1", last, seq=2)
    end["messages"].append({"role": "assistant", "content": "kept"})
    raw = [extra, end, run("b", joined)]
    index = {"b": Admission(1,joined,"success")}
    assert sorted(questions(raw,index)) == sorted(["outside", joined])
    answers = [m["content"] for r in conversation_view(raw,index)
               for m in direct_messages(r) if m["role"] == "assistant"]
    assert answers == ["kept"]


def test_distinct_legacy_witness_and_explicit_repetition_survive():
    raw = [run("x","one",seq=1),run("y","two",seq=2),
           run("a","one"),run("b","one\n\ntwo")]
    index = {"a":Admission(0,"one","success"),"b":Admission(1,"one\n\ntwo","success")}
    assert sorted(questions(raw,index)) == sorted(["one","two","one\n\ntwo"])


def test_recent_witness_does_not_revive_a_matching_question_inside_an_older_recap():
    recap = {"metadata":{"compaction":True},"messages":[],"created_at":100}
    raw = [recap, run("b","next"),run("c","again"),dict(run("w","again",seq=3),created_at=120)]
    index = {"a":Admission(0,"again","success"), "b":Admission(1,"next","success"),
             "c":Admission(2,"again","success")}
    assert questions(raw,index)==["next","again"]
    # Without a compaction witness an earlier occurrence really can be absent.
    assert questions(raw[1:],index)==["again","next","again"]
