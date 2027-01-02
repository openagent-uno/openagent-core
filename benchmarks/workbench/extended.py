"""Additional held-out workload families with independent source-derived grading."""

import random
from collections import Counter
from decimal import Decimal, ROUND_HALF_UP


def cases(seed):
    r = random.Random(seed)
    rows = [
        dict(
            id=i,
            region=r.choice("ABCD"),
            cost=r.randrange(1, 200),
            units=r.randrange(1, 12),
            returned=r.choice([False, False, True]),
        )
        for i in range(47)
    ]
    yield (
        "inventory",
        rows,
        "Map every region to total cost times units summed over non-returned rows. Include zero totals.",
        {
            k: sum(
                x["cost"] * x["units"]
                for x in rows
                if x["region"] == k and not x["returned"]
            )
            for k in "ABCD"
        },
    )
    windows = sorted([[s, s + r.randint(1, 14)] for s in r.sample(range(100), 20)])
    yield (
        "intervals",
        windows,
        "Return the number of distinct integer minutes covered by the half-open intervals [start,end).",
        len({m for a, b in windows for m in range(a, b)}),
    )
    invoices = [r.randrange(1, 2000) for _ in range(32)] + [50, 150]
    yield (
        "rounding",
        invoices,
        "In cents, return the total tax. Apply 7 percent to each item separately, rounding half up per item.",
        sum(
            int(
                (Decimal(x) * Decimal("0.07")).to_integral_value(rounding=ROUND_HALF_UP)
            )
            for x in invoices
        ),
    )
    subjects = ["invoice", "refund", "delivery", "quote"]
    letters = []
    wanted = {}
    for i in range(11):
        old, new = r.sample(subjects, 2)
        a, b = r.sample(range(1000, 9999), 2)
        body = (
            f"The {old} for #{a} was settled. I now need a {new} for #{b}."
            if i % 2
            else f"Please help with a {new} for #{b}.\n> Earlier: {old} for #{a}."
        )
        letters.append({"file": str(i), "body": body})
        wanted[str(i)] = [new, b]
    yield (
        "threads",
        letters,
        "Map each file name to [current request type in lowercase, current order number as integer]. Ignore quoted and resolved issues.",
        wanted,
    )
    vals = [r.randrange(1, 24) for _ in range(60)]
    yield (
        "frequency",
        vals,
        "List the five most frequent distinct numbers, highest frequency first, breaking ties by smaller number first.",
        sorted(set(vals), key=lambda n: (-vals.count(n), n))[:5],
    )
    bins = [r.randrange(1, 8) for _ in range(23)]
    pick = [r.randrange(1, 8) for _ in range(20)]
    yield (
        "remaining",
        dict(stock=bins, picked=pick),
        "List remaining item IDs sorted ascending with duplicates. Each pick removes one matching copy if available.",
        sorted((Counter(bins) - Counter(pick)).elements()),
    )
    shifts = [dict(begin=r.randrange(1440), end=r.randrange(1440)) for _ in range(28)]
    yield (
        "midnight",
        shifts,
        "Return total minutes over all shifts. Times are minutes since midnight, earlier ends mean next day, equal times count zero.",
        sum((x["end"] - x["begin"]) % 1440 for x in shifts),
    )
    measurements = [r.choice([None, 0, r.randint(-8, 24)]) for _ in range(37)]
    yield (
        "missing",
        measurements,
        "Return the index of the first strictly positive number immediately following a zero. Null breaks adjacency. Use zero-based indices or -1.",
        next(
            (
                i
                for i in range(1, len(measurements))
                if measurements[i - 1] == 0 and (measurements[i] or 0) > 0
            ),
            -1,
        ),
    )
