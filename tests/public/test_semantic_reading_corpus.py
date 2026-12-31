"""Protect the semantic evaluation from accidentally becoming a calculation."""

import json
from pathlib import Path

from openagent_core.workroom import documents, routing


def test_private_semantic_fixture_still_requires_model_reasoning():
    path = Path(__file__).resolve().parents[2] / "docs" / "qualification"
    cases = json.loads((path / "semantic-reading-cases.json").read_text("utf-8"))
    assert len({key for key, *_ in cases}) == len(cases) == 14
    for key, request, sources, expected in cases:
        route = routing.select(request)
        assert route and route.sources == list(sources) and not route.query, key
        decision = documents.prepare(route.goal, route.sources, list(sources.values()))
        assert decision and decision.field and not decision.check, key
        assert decision.resolve(expected) == expected, key
