import asyncio
import sqlite3

import pytest

from openagent_core.review_library import ReviewLibrary
from openagent_core.review_workflow import Replay, ReviewWorkflow


@pytest.fixture
def library():
    with_db = sqlite3.connect(":memory:")
    try:
        yield ReviewLibrary(with_db, lambda scope, actor, action:
                            scope in ("shared", "team") and
                            (actor == "lead" or actor == "agent" and action in ("read", "propose", "use")))
    finally:
        with_db.close()


def publish(lib, name="check", text="verify", base=0, scope="team"):
    key = lib.submit(scope, "agent", name, text, "source", expected=base)
    assert ReviewWorkflow(lib, scope, "lead").evaluate(key, [bool], approve=True).failed == 0


def test_replay_blocks_regression_and_never_implicitly_approves(library):
    publish(library)
    flow = ReviewWorkflow(library, "team", "lead")
    key = library.submit("team", "agent", "check", "retry", "new", expected=1)
    assert flow.evaluate(key, [lambda t: "verify" in t, lambda t: "retry" in t],
                         approve=True) == Replay(2, 1, 1, 1)
    assert flow.evaluate(key, [bool]).failed == 0
    assert flow.resolve("check") == ("team", 1, "verify")
    for checks in ([], [lambda _: "yes"]):
        with pytest.raises(ValueError):
            flow.evaluate(key, checks, approve=True)
    with pytest.raises(PermissionError):
        ReviewWorkflow(library, "team", "agent").evaluate(key, [bool], approve=True)
    assert library.pending("team", "lead")[0][0] == key


def test_late_feedback_is_attributed_to_the_version_used(library):
    publish(library)
    agent = ReviewWorkflow(library, "team", "agent")
    lead = ReviewWorkflow(library, "team", "lead")
    assert agent.record_use("check", 1, "operation")
    assert not agent.record_use("check", 1, "operation")
    publish(library, text="verify twice", base=1)
    with pytest.raises(ValueError):
        agent.record_use("check", 2, "operation")
    with pytest.raises(PermissionError):
        agent.outcome("operation", "receipt", "verified")
    with pytest.raises(ValueError):
        ReviewWorkflow(library, "shared", "lead").outcome("operation", "receipt", "verified")
    assert lead.outcome("operation", "receipt", "reopened")
    assert not lead.outcome("operation", "receipt", "reopened")
    assert library.outcomes("team", "lead", "check", 1) == {"reopened": 1}
    assert not library.outcomes("team", "lead", "check", 2)


def test_scopes_and_proposal_boundary(library):
    publish(library, scope="shared")
    agent = ReviewWorkflow(library, "team", "agent")
    assert agent.resolve("check") is None
    assert agent.resolve("check", fallback=["shared"]) == ("shared", 1, "verify")
    with pytest.raises(PermissionError):
        agent.resolve("check", fallback=["private", "shared"])
    params = dict(parent_session_id="p", review_session_id="r", proposal="raw", usage={})
    sanitize = agent.receiver(name="check", expected=0, sanitize=lambda _: None)
    assert asyncio.run(sanitize(**params)) is None
    assert not library.pending("team", "lead")
    receive = agent.receiver(name="check", expected=0, sanitize=lambda _: "approved format")
    key = asyncio.run(receive(**params))
    assert library.pending("team", "lead") == [(key, "check", 0, "approved format", "r")]
    assert agent.resolve("check") is None
    ReviewWorkflow(library, "team", "lead").evaluate(key, [bool], approve=True)
    assert agent.resolve("check", fallback=["shared"]) == ("team", 1, "approved format")


def test_maintenance_is_scoped_and_read_only(library):
    lead = ReviewWorkflow(library, "team", "lead")
    publish(library)
    publish(library, name="copy")
    publish(library, scope="shared")
    publish(library, name="other", text="different")
    lead.record_use("other", 1, "action")
    assert [r["copies"] for r in lead.maintenance(unused_before=0)] == [2, 2]
    lead.outcome("action", "receipt", "corrected")
    rows = lead.maintenance(unused_before=0)
    assert rows[-1]["adverse"] == 1
    assert all("body" not in row for row in rows)
    assert lead.resolve("other") == ("team", 1, "different")
    with pytest.raises(PermissionError):
        ReviewWorkflow(library, "team", "agent").maintenance(unused_before=0)


def test_competing_publish_during_replay_cannot_replace_winner(library):
    key = library.submit("team", "agent", "check", "draft", "source", expected=0)
    def competing(_):
        publish(library)
        return True
    lead = ReviewWorkflow(library, "team", "lead")
    with pytest.raises(ValueError):
        lead.evaluate(key, [competing], approve=True)
    assert lead.resolve("check") == ("team", 1, "verify")


def test_automatic_catalog_activation_feedback_and_isolation(library):
    from openagent_core.review_workflow import AutomaticSkill
    flow = ReviewWorkflow(library, "team", "lead")
    skill = AutomaticSkill(flow, name="report", catalog={"a": "check dates", "b": "check dates and totals",
                                                        "bad": "guess dates"},
                           select=lambda text: text,
                           checks=[lambda s: s.startswith("check")])
    context = object()
    provider = skill.prompt_provider(lambda ctx: ctx is context)

    def send(fn, key, revision=""):
        return asyncio.run(fn(parent_session_id="p", review_session_id="ref"+key+revision,
                              proposal=key, usage={}))

    assert not provider.prompt_blocks(context)
    receive = skill.receiver()
    assert send(receive, "free form") is None
    assert send(receive, "bad") is None
    assert send(receive, "bad") is None
    assert not library.pending("team", "lead")
    assert send(receive, "a") == 1
    assert not provider.prompt_blocks(None)
    assert not provider.prompt_blocks(object())
    assert provider.prompt_blocks(context)[0].text == "check dates"
    assert send(skill.receiver(), "b") is None  # no improvement
    skill.checks = (*skill.checks, lambda s: "totals" in s)
    assert send(skill.receiver(), "b", "next") == 2
    assert provider.prompt_blocks(context)[0].text == "check dates and totals"
    flow.record_use("report", 2, "job")
    assert flow.outcome("job", "ticket", "reopened")
    assert provider.prompt_blocks(context)[0].text == "check dates"
    assert send(skill.receiver(), "b") is None
    flow.record_use("report", 1, "other")
    flow.outcome("other", "receipt", "failed")
    assert not provider.prompt_blocks(context)


def test_automatic_activation_rechecks_grant_and_version(library):
    from openagent_core.review_workflow import AutomaticSkill
    flow = ReviewWorkflow(library, "team", "lead")
    skill = AutomaticSkill(flow, name="report", catalog={"a": "safe"}, select=str, checks=[bool])
    receive = skill.receiver()
    args = dict(parent_session_id="p", review_session_id="r", proposal="a", usage={})
    publish(library, name="report", text="competing")
    with pytest.raises(ValueError):
        asyncio.run(receive(**args))
    library.authorize = lambda scope, actor, action: action != "activate"
    with pytest.raises(PermissionError):
        asyncio.run(receive(**args))
    assert not skill.current()
