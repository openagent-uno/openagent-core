# """Ported from NousResearch/hermes-agent at 77547537b604293eceae8d81e5a6a216e1b51ee6.
# Sources: agent/background_review.py, agent/conversation_loop.py, tools/skill_manager_guards.py, locales/en.yaml.
#
# MIT License
#
# Copyright (c) 2025 Nous Research
#
# Permission is hereby granted, free of charge, to any person obtaining a copy
# of this software and associated documentation files (the "Software"), to deal
# in the Software without restriction, including without limitation the rights
# to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
# copies of the Software, and to permit persons to whom the Software is
# furnished to do so, subject to the following conditions:
#
# The above copyright notice and this permission notice shall be included in all
# copies or substantial portions of the Software.
#
# THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
# IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
# FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
# AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
# LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
# OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
# SOFTWARE.
#
# """
import pytest
from types import SimpleNamespace

def test_review_input_budget_exhausted_predicate_edge_cases():
    """The gate only arms for a positive int budget and a real token count."""
    from openagent_core.core.review_policy import _review_input_budget_exhausted

    class _Agent:
        pass

    agent = _Agent()
    assert _review_input_budget_exhausted(agent) is False

    agent._review_input_token_budget = None
    agent.session_input_tokens = 999_999
    assert _review_input_budget_exhausted(agent) is False

    agent._review_input_token_budget = 0
    assert _review_input_budget_exhausted(agent) is False

    agent._review_input_token_budget = -1
    assert _review_input_budget_exhausted(agent) is False

    agent._review_input_token_budget = "100"
    assert _review_input_budget_exhausted(agent) is False

    agent._review_input_token_budget = True
    assert _review_input_budget_exhausted(agent) is False

    agent._review_input_token_budget = 100_000
    agent.session_input_tokens = 99_999
    assert _review_input_budget_exhausted(agent) is False

    agent.session_input_tokens = 100_000
    assert _review_input_budget_exhausted(agent) is True


@pytest.mark.parametrize(
    ("config_value", "expected"),
    [
        ({"max_input_tokens": 1_000_000}, 1_000_000),
        ({"max_input_tokens": 0}, None),
        ({"max_input_tokens": -5}, None),
        ({"max_input_tokens": "300000"}, 300_000),
    ],
)
def test_review_input_token_budget_resolution(config_value, expected):
    """Explicit settings retain their established override and unlimited semantics."""
    from openagent_core.core.review_policy import _review_input_token_budget

    assert _review_input_token_budget(config_value) == expected


def test_review_input_token_budget_default_tracks_forks_context_window():
    """Unset or malformed ``max_input_tokens`` → 75% of the fork's RESOLVED window (a 65k local
    model gets ~49k, not the cloud-scale 600k), capped at 600k; unknown window → 120k fallback."""
    from openagent_core.core.review_policy import _review_input_token_budget

    def fork(window):
        return SimpleNamespace(context_compressor=SimpleNamespace(context_length=window))

    assert _review_input_token_budget({}, fork(65_536)) == 49_152
    assert _review_input_token_budget({"max_input_tokens": "not-a-number"}, fork(65_536)) == 49_152
    assert _review_input_token_budget({}, fork(2_000_000)) == 600_000
    assert _review_input_token_budget({}, fork(None)) == 120_000
    assert _review_input_token_budget({}, None) == 120_000
