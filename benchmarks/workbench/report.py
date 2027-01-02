"""Summarize every scheduled job and pair times only for correct, complete results."""

import json
import statistics
import sys
from pathlib import Path

from tasks import check, suite


def report(root, seeds, agents):
    if not agents or len(set(agents)) != len(agents) or len(set(seeds)) != len(seeds):
        raise ValueError("Provide unique agents and seeds")
    rows = {a: {} for a in agents}
    for seed in seeds:
        for name, case in suite(seed).items():
            for a in agents:
                d = root / f"vx-{a}-{name}-{seed}"
                item = json.loads((d / "score.json").read_text())
                if (item["seed"], item["agent"], item["task"]) != (seed, a, name):
                    raise ValueError(f"Mismatched receipt {d}")
                if item["solved"] != (
                    item["exit"] == 0 and item["calls"] > 0 and check(d / "work", case)
                ):
                    raise ValueError(f"Stale score {d}")
                rows[a][seed, name] = item
    for a, items in rows.items():
        scores = list(items.values())
        print(
            a,
            sum(x["solved"] for x in scores),
            "/",
            len(scores),
            {
                field: round(statistics.median(x[field] for x in scores), 3)
                for field in (
                    "wall",
                    "model_seconds",
                    "calls",
                    "tools",
                    "input",
                    "output",
                )
            },
            "misses",
            [k for k, x in items.items() if not x["solved"]],
        )
    for a in agents[1:]:
        first = rows[agents[0]]
        pairs = [
            (first[k]["wall"], v["wall"])
            for k, v in rows[a].items()
            if v["solved"] and first[k]["solved"]
        ]
        print(
            agents[0],
            "faster than",
            a,
            sum(x < y for x, y in pairs),
            "/",
            len(pairs),
            "joint successes",
        )
    return rows


if __name__ == "__main__":
    report(Path(sys.argv[1]), [int(i) for i in sys.argv[2].split(",")], sys.argv[3:])
