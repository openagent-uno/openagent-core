"""Offline agent jobs. Only input.json and the prompt enter the container."""

from __future__ import annotations

import collections
import itertools
import json
import os
import random
import statistics


def cases(seed):
    """Thirty independent tasks. Each input is regenerated outside the sandbox."""
    rng = random.Random(seed)
    codes = list("ABCDEFGH")
    rows = [
        dict(
            id=i,
            group=rng.choice(codes),
            value=rng.randrange(-40, 100),
            ok=rng.random() > 0.25,
            weight=rng.randint(1, 5),
        )
        for i in range(1, 81)
    ]
    good = [r for r in rows if r["ok"]]
    groups = {c: [r for r in rows if r["group"] == c] for c in codes}
    yield (
        "ledger",
        rows,
        "Map each group to the sum of value * weight for its ok=true rows.",
        {
            c: sum(r["value"] * r["weight"] for r in items if r["ok"])
            for c, items in groups.items()
        },
    )
    yield (
        "outliers",
        rows,
        "List the ids in ascending order whose value exceeds the median of their own group by at least 30. Include all rows.",
        sorted(
            r["id"]
            for r in rows
            if r["value"]
            >= 30 + statistics.median(x["value"] for x in groups[r["group"]])
        ),
    )
    yield (
        "ranking",
        rows,
        "Return the ids of the top seven ok=true entries by descending value, breaking ties by lower id. Keep this ranking order.",
        [r["id"] for r in sorted(good, key=lambda x: (-x["value"], x["id"]))[:7]],
    )
    yield (
        "streak",
        rows,
        "Return the longest consecutive run of rows with ok=true in file order as an object with start and end (inclusive ids). Earliest wins ties.",
        (lambda seq: dict(start=seq[0]["id"], end=seq[-1]["id"]))(
            max(
                (
                    list(g)
                    for k, g in itertools.groupby(rows, key=lambda x: x["ok"])
                    if k
                ),
                key=len,
            )
        ),
    )
    yield (
        "reconcile",
        rows,
        "Map each group to the sum of its strictly negative values, counting only ok=false entries. Include zero totals.",
        {
            c: sum(min(x["value"], 0) for x in g if not x["ok"])
            for c, g in groups.items()
        },
    )
    rates = {"A": 1, "B": 2, "C": 4}
    sales = [
        dict(
            currency=rng.choice(list(rates)),
            price=rng.randrange(40, 900),
            rebate=rng.randrange(40),
            shipped=rng.choice([True, False]),
        )
        for _ in range(50)
    ]
    yield (
        "exchange",
        dict(units_per_base=rates, sales=sales),
        "Return the single net total in base units for shipped sales. Price and rebate are both in sale currency. Do not round.",
        sum(
            (x["price"] - x["rebate"]) / rates[x["currency"]]
            for x in sales
            if x["shipped"]
        ),
    )
    events = [
        dict(t=i, device=rng.choice(codes), state=rng.choice(["up", "down", "unknown"]))
        for i in range(68)
    ]
    rng.shuffle(events)
    ordered = sorted(events, key=lambda e: e["t"])
    states = {
        c: [e for e in ordered if e["device"] == c and e["state"] != "unknown"]
        for c in codes
    }
    yield (
        "last",
        events,
        "Map each device to its latest known state by t. Ignore unknown states and omit devices with no known state.",
        {c: g[-1]["state"] for c, g in states.items() if g},
    )
    yield (
        "alarms",
        events,
        "List ascending timestamps of transitions from up to down for each device combined. Order by t per device, ignore unknown, never count initial state.",
        sorted(
            b["t"]
            for g in states.values()
            for a, b in zip(g, g[1:])
            if (a["state"], b["state"]) == ("up", "down")
        ),
    )
    yield (
        "windows",
        events,
        "For each half-open interval [0,17),[17,34),[34,51),[51,68) count distinct devices with a down event. Return four counts in order.",
        [
            len(
                {
                    e["device"]
                    for e in events
                    if e["state"] == "down" and e["t"] // 17 == i
                }
            )
            for i in range(4)
        ],
    )
    spans = sorted([[s, s + rng.randint(2, 8)] for s in rng.sample(range(90), 17)])
    merged = []
    for a, b in spans:
        if merged and a <= merged[-1][1]:
            merged[-1][1] = max(b, merged[-1][1])
        else:
            merged.append([a, b])
    rng.shuffle(spans)
    yield (
        "merge",
        spans,
        "Merge overlapping or touching intervals. Return sorted pairs [start,end].",
        merged,
    )
    yield (
        "coverage",
        spans,
        "How many distinct integer minutes are covered assuming half-open intervals [start,end)? Return a single count.",
        sum(b - a for a, b in merged),
    )
    occupancy = collections.Counter(i for a, b in spans for i in range(a, b))
    yield (
        "peak",
        spans,
        "Return the earliest integer minute with maximum simultaneous occupancy and the occupancy, as [minute,count]. Endpoints are end-exclusive.",
        list(max(occupancy.items(), key=lambda p: (p[1], -p[0]))),
    )
    config = {
        c: dict(
            active=rng.choice([True, False]), retry=rng.randint(0, 5), port=8100 + i
        )
        for i, c in enumerate(codes)
    }
    yield (
        "deploy",
        config,
        "List port numbers of active services with positive retry in ascending order.",
        sorted(x["port"] for x in config.values() if x["active"] and x["retry"]),
    )
    yield (
        "patch",
        config,
        "Return the whole config with retry raised to at least 3 on active services only. Preserve everything else.",
        {
            c: dict(x, retry=max(3, x["retry"])) if x["active"] else x
            for c, x in config.items()
        },
    )
    yield (
        "routes",
        config,
        "Invert the mapping to port string -> lowercase service name, including inactive services.",
        {str(x["port"]): c.lower() for c, x in config.items()},
    )
    nodes = rng.sample(codes, len(codes))
    graph = {
        v: sorted(rng.sample(nodes[:i], rng.randint(0, min(i, 3))))
        for i, v in enumerate(nodes)
    }
    levels = {}
    closure = {}
    for c, deps in graph.items():
        levels[c] = 1 + max((levels[x] for x in deps), default=-1)
        closure[c] = set(deps).union(*(closure[x] for x in deps))
    yield (
        "build",
        graph,
        "Each key lists its prerequisites. Return an array of parallel build waves, sorted within each wave. Start each node as early as possible.",
        [
            sorted(c for c in codes if levels[c] == i)
            for i in range(max(levels.values()) + 1)
        ],
    )
    yield (
        "impact",
        graph,
        "Each key lists dependencies. For each node return the alphabetically sorted list of direct and transitive dependents excluding itself.",
        {c: [x for x in codes if c in closure[x]] for c in codes},
    )
    yield (
        "roots",
        graph,
        "Return the alphabetically sorted names which never occur in any value array.",
        sorted(set(codes) - set(itertools.chain(*graph.values()))),
    )
    messages = [
        dict(
            id=i,
            thread=rng.choice(codes),
            author=rng.choice(["customer", "staff"]),
            body=rng.choice(
                [
                    "please refund",
                    "send invoice",
                    "issue resolved",
                    "where is my order",
                    "cancel the order",
                ]
            ),
        )
        for i in range(41)
    ]
    latest = {x["thread"]: x for x in messages}
    yield (
        "inbox",
        messages,
        "Largest id is newest. Return sorted thread names where the latest message came from a customer and its body is not issue resolved.",
        sorted(
            c
            for c, x in latest.items()
            if x["author"] == "customer" and x["body"] != "issue resolved"
        ),
    )
    yield (
        "privacy",
        messages,
        "Return the ids in ascending order of customer requests for an invoice or refund. Never include a staff message.",
        [
            x["id"]
            for x in messages
            if x["author"] == "customer"
            and x["body"] in ("send invoice", "please refund")
        ],
    )
    yield (
        "followup",
        messages,
        "For each thread with both authors, map thread name to the id of the first staff reply following any customer message in that thread. Omit if none.",
        {
            c: min(matches)
            for c in codes
            if (
                matches := [
                    x["id"]
                    for x in messages
                    if x["thread"] == c
                    and x["author"] == "staff"
                    and any(
                        y["thread"] == c
                        and y["author"] == "customer"
                        and y["id"] < x["id"]
                        for y in messages
                    )
                ]
            )
        },
    )
    a = rng.sample(range(100, 160), 36)
    b = rng.sample(range(100, 160), 29)
    yield (
        "diff",
        [a, b],
        "List ids present in exactly one of the arrays, ascending.",
        sorted(set(a) ^ set(b)),
    )
    yield (
        "join",
        [a, b],
        "Return all ids present in both arrays in the first array's original order.",
        [i for i in a if i in b],
    )
    yield (
        "positions",
        [a, b],
        "Return an object mapping common ids to their zero-based index in the second array.",
        {str(i): b.index(i) for i in a if i in b},
    )
    words = [
        rng.choice(
            [
                " Kiwi",
                "kiwi ",
                "LEMON",
                "lemon",
                "pear ",
                "PeAr",
                " ",
                "ice cream",
                "ICE CREAM",
            ]
        )
        for _ in range(60)
    ]
    normalized = [x.strip().lower() for x in words if x.strip()]
    yield (
        "tags",
        words,
        "Trim outer whitespace and lowercase each tag. Discard empty tags and count occurrences. Return an object.",
        dict(collections.Counter(normalized)),
    )
    yield (
        "dedup",
        words,
        "Keep only the first spelling of each case-insensitive nonempty label after trimming. Return a trimmed list in order of appearance.",
        list(
            {
                k: next(x.strip() for x in words if x.strip().lower() == k)
                for k in normalized
            }.values()
        ),
    )
    yield (
        "runlength",
        words,
        "Trim and lowercase strings, discard empty strings, then encode consecutive equal strings as [label,count] pairs. Return the array.",
        [[k, len(list(g))] for k, g in itertools.groupby(normalized)],
    )
    jobs = [
        dict(id=i, cost=rng.randint(1, 9), priority=rng.randrange(3)) for i in range(28)
    ]
    left, selected = 40, []
    for x in sorted(jobs, key=lambda x: (-x["priority"], x["id"])):
        if x["cost"] <= left:
            selected.append(x["id"])
            left -= x["cost"]
    yield (
        "budget",
        jobs,
        "With 40 units, visit jobs by descending priority then ascending id, take each if it fits and skip otherwise. Return ids in selection order.",
        selected,
    )
    yield (
        "queue",
        jobs,
        "In input order assign jobs to the less loaded of two workers, first worker wins ties. Return final loads as [first,second]. Cost is load.",
        loads(jobs),
    )
    yield (
        "audit",
        jobs,
        "Return a list with the sum of the three most expensive jobs at each priority 0,1,2 respectively. Use all if fewer than three.",
        [
            sum(
                sorted((x["cost"] for x in jobs if x["priority"] == i), reverse=True)[
                    :3
                ]
            )
            for i in range(3)
        ],
    )


def loads(jobs):
    result = [0, 0]
    for x in jobs:
        result[int(result[1] < result[0])] += x["cost"]
    return result


def same(a, b):
    if type(a) in (float, int) and type(b) in (float, int):
        return a == b
    if type(a) is not type(b):
        return False
    if isinstance(a, dict):
        return a.keys() == b.keys() and all(same(v, b[k]) for k, v in a.items())
    if isinstance(a, list):
        return len(a) == len(b) and all(same(x, y) for x, y in zip(a, b))
    return a == b


def unique(pairs):
    if len(dict(pairs)) != len(pairs):
        raise ValueError("duplicate key")
    return dict(pairs)


def suite(seed):
    workload = cases
    if os.environ.get("WORKBENCH_EXTENDED") == "1":
        from extended import cases as workload
    return {
        name: (json.dumps(data, sort_keys=True), prompt, answer)
        for name, data, prompt, answer in workload(seed)
    }


def check(root, case):
    try:
        if {p.name for p in root.iterdir()} != {"input.json", "result.json"}:
            return False
        for path in root.iterdir():
            if path.is_symlink() or not path.is_file() or path.stat().st_size > 65536:
                return False
        return root.joinpath("input.json").read_bytes() == case[0].encode() and same(
            json.loads(
                root.joinpath("result.json").read_text(), object_pairs_hook=unique
            ),
            case[2],
        )
    except (OSError, ValueError, RecursionError):
        return False
