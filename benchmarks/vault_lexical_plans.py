"""Measure vault full-text recall on PostgreSQL under custom, generic and automatic plans.

Use a disposable, empty UTF-8 database and set OPENAGENT_BENCH_POSTGRES_URL to
its asynchronous SQLAlchemy URL. From the repository root, with the runtime,
SQLAlchemy and asyncpg installed:

    python benchmarks/vault_lexical_plans.py load
    python benchmarks/vault_lexical_plans.py run --executions 12

``load`` creates the vault tables and a synthetic corpus: three tenants with
1,000 notes of 22 passages each, and a small tenant with 10 notes of 20
passages, the size of a typical agent memory. Passages hold 90 to 140 words
drawn from a Zipf-like vocabulary. ``run`` grants every note of one large
tenant (22,000 passages) or of the small tenant, and ranks queries of 120 and
20 words, a tenth of them absent from the corpus. Each plan mode uses one
pooled connection, so the statement is prepared once and executed
``--executions`` times. With the automatic mode PostgreSQL may switch to a
generic plan from the sixth execution, so the report separates executions one
to five from the rest. Latency includes the round trip and excludes the
provider and the rest of a recall.
"""

import argparse
import asyncio
import inspect
import json
import os
import random
import statistics
import time
import zlib

import sqlalchemy as sa
from sqlalchemy.ext.asyncio import create_async_engine

from openagent_core.memory.vault.document_store import recall_terms
from openagent_core.memory.vault.documents import SqlDocumentVault
from openagent_core.memory.vault.passage_store import SqlPassageStore
from openagent_core.memory.vault.retrieval import VaultSource

_SYLLABLES = [c + v for c in "bdfgklmnprstvz" for v in "aeiou"]
_VOCABULARY = []
for _index in range(20000):
    _word, _value = "q", _index + 70 * 70
    while _value:
        _value, _rest = divmod(_value, 70)
        _word += _SYLLABLES[_rest]
    _VOCABULARY.append(_word)
_WEIGHTS = [1 / (rank + 1) ** 1.05 for rank in range(len(_VOCABULARY))]
_CORPORA = {"large": ("big0", 1000), "small": ("small", 10)}


async def load(url):
    engine = create_async_engine(url)

    async def space(_context):
        return "s"

    await SqlDocumentVault(engine, None, space).initialize()
    rnd = random.Random(7)
    layout = [(f"big{t}", 1000, 22) for t in range(3)] + [("small", 10, 20)]
    async with engine.begin() as con:
        for tenant, notes, size in layout:
            for index in range(notes):
                note = await con.scalar(sa.text(
                    "INSERT INTO oa_vault_notes(tenant, agent, space, path, revision, title, content) "
                    "VALUES (:tenant, 'a', 's', :path, 1, 'T', 'x') RETURNING id"),
                    {"tenant": tenant, "path": f"n{index}.md"})
                rows = []
                for ordinal in range(size):
                    body = " ".join(rnd.choices(_VOCABULARY, _WEIGHTS, k=rnd.randint(90, 140)))
                    rows.append({"note": note, "ordinal": ordinal, "body": body,
                                 "search": "T\n" + body})
                await con.execute(sa.text(
                    "INSERT INTO oa_vault_passages(note_id, revision, ordinal, block_id, title, "
                    "excerpt, search_text) VALUES (:note, 1, :ordinal, 'body', 'T', :body, :search)"),
                    rows)
    async with engine.connect() as con:
        await con.execute(sa.text("COMMIT"))
        for table in ("oa_vault_notes", "oa_vault_passages"):
            await con.execute(sa.text(f"VACUUM ANALYZE {table}"))
    await engine.dispose()


def _queries(seed, words, count):
    rnd = random.Random(seed)
    queries = []
    for _ in range(count):
        picked = rnd.choices(_VOCABULARY[:8000], k=words - words // 10)
        picked += [f"absent{rnd.randrange(10 ** 6)}x" for _ in range(words // 10)]
        rnd.shuffle(picked)
        queries.append(" ".join(picked))
    return queries


async def run(url, executions):
    # Earlier previews ranked twelve terms and took no term budget.
    budgeted = "budget" in inspect.signature(SqlPassageStore.lexical).parameters
    report = {}
    for corpus, (tenant, notes) in _CORPORA.items():
        grants = [VaultSource("a", "s", f"n{index}.md", 1) for index in range(notes)]
        for words in (120, 20):
            queries = _queries(zlib.crc32(f"{corpus}/{words}".encode()), words, executions)
            for mode in ("force_custom_plan", "force_generic_plan", "auto"):
                engine = create_async_engine(url, pool_size=1, max_overflow=0, connect_args={
                    "server_settings": {"plan_cache_mode": mode}})
                store = SqlPassageStore(engine, tenant, grants)
                samples = []
                for query in queries:
                    started = time.perf_counter()
                    if budgeted:
                        await store.lexical(recall_terms(query, 64), 32, 24)
                    else:
                        await store.lexical(recall_terms(query), 32)
                    samples.append(round((time.perf_counter() - started) * 1000, 1))
                await engine.dispose()
                key = f"{corpus}/{words} words/{mode}"
                report[key] = {"first_five_median_ms": statistics.median(samples[:5]),
                               "later_median_ms": statistics.median(samples[5:]),
                               "later_max_ms": max(samples[5:]), "samples_ms": samples}
                print(f"{key:40} executions 1-5 median {statistics.median(samples[:5]):9.1f} ms, "
                      f"6-{executions} median {statistics.median(samples[5:]):9.1f} ms, "
                      f"max {max(samples[5:]):9.1f} ms", flush=True)
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n", 1)[0])
    parser.add_argument("command", choices=("load", "run"))
    parser.add_argument("--executions", type=int, default=12)
    parser.add_argument("--json", help="write every sample to this file")
    args = parser.parse_args()
    if args.executions < 6:
        parser.error("Use at least six executions to reach a generic plan")
    url = os.environ["OPENAGENT_BENCH_POSTGRES_URL"]
    if args.command == "load":
        asyncio.run(load(url))
        return
    report = asyncio.run(run(url, args.executions))
    if args.json:
        with open(args.json, "w") as handle:
            json.dump(report, handle, indent=2)


if __name__ == "__main__":
    main()
