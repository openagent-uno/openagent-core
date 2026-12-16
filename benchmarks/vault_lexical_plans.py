"""Measure vault full-text recall on PostgreSQL plan modes and on SQLite.

PostgreSQL: use a disposable, empty UTF-8 database and set
OPENAGENT_BENCH_POSTGRES_URL to its asynchronous SQLAlchemy URL. SQLite: pass
``--sqlite PATH`` with the path of a new database file. From the repository
root, with the runtime, SQLAlchemy and asyncpg or aiosqlite installed:

    python benchmarks/vault_lexical_plans.py load
    python benchmarks/vault_lexical_plans.py run --executions 12 --json pg.json
    python benchmarks/vault_lexical_plans.py --sqlite vault.db load
    python benchmarks/vault_lexical_plans.py --sqlite vault.db run --json sqlite.json

``load`` creates the vault tables and a synthetic corpus: three tenants with
1,000 notes of 22 passages each, and a small tenant with 10 notes of 20
passages, the size of a typical agent memory. Passages hold 90 to 140 words
drawn from a Zipf-like vocabulary of 20,000 words. They are inserted directly,
as a version without stored lexemes wrote them, and ``load`` then runs
``initialize()`` again and reports its duration: on PostgreSQL that stores
the lexemes of those passages. ``initialize`` runs only that step, for
example on a database loaded with an earlier version.

``run`` grants every note of one large tenant (22,000 passages) or of the
small tenant (200 passages) and ranks five query sets:

- ``zipf-12``: twelve words drawn with the corpus weights, without the 100
  most common words, which stand in for the function words recall drops;
- ``selective-12``: eight words from the rarer half of the vocabulary and four
  absent from the corpus;
- ``absent-12``: twelve words absent from the corpus;
- ``uniform-120`` and ``uniform-20``: words drawn uniformly from the 8,000
  most common words, a tenth of them absent.

On PostgreSQL each set runs in three plan modes, each on one pooled
connection, so the statement is prepared once and executed ``--executions``
times: forced custom plans, forced generic plans and the automatic mode,
which may switch to a generic plan from the sixth execution. The report
separates executions one to five from the rest. SQLite has no plan cache, so
each set runs once on one connection. Latency includes the round trip and
excludes the provider and the rest of a recall.

``refresh``, which ``run`` also performs at the end, rewrites the passages of
1,000 notes of 22 sections each through the vault's passage writer, inside a
transaction that is rolled back, and reports the time of those writes.

The script also runs with earlier versions of the runtime on the import path,
including those that rank twelve terms without a term budget, so the same
corpus and queries compare versions. ``--json`` writes every sample and the
ranked passage ids.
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

import openagent_core
from openagent_core.memory.vault import passage_store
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
_SETS = ("zipf-12", "selective-12", "absent-12", "uniform-120", "uniform-20")
_MODES = ("force_custom_plan", "force_generic_plan", "auto")


async def _initialize(engine):
    async def space(_context):
        return "s"

    started = time.perf_counter()
    await SqlDocumentVault(engine, None, space).initialize()
    return time.perf_counter() - started


async def _vacuum(engine):
    if engine.dialect.name != "postgresql":
        return 0.0
    started = time.perf_counter()
    async with engine.connect() as con:
        con = await con.execution_options(isolation_level="AUTOCOMMIT")
        for table in ("oa_vault_notes", "oa_vault_passages"):
            await con.execute(sa.text(f"VACUUM ANALYZE {table}"))
    return time.perf_counter() - started


async def load(url):
    engine = create_async_engine(url)
    await _initialize(engine)
    rnd = random.Random(7)
    layout = [(f"big{t}", 1000, 22) for t in range(3)] + [("small", 10, 20)]
    started = time.perf_counter()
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
    print(f"loaded 66,200 passages in {time.perf_counter() - started:.1f} s", flush=True)
    await _vacuum(engine)
    await _report_initialize(engine)
    await engine.dispose()


async def _report_initialize(engine):
    seconds = await _initialize(engine)
    print(f"initialize() {seconds:.2f} s", flush=True)
    seconds = await _vacuum(engine)
    if seconds:
        print(f"VACUUM ANALYZE {seconds:.2f} s", flush=True)
    seconds = await _initialize(engine)
    print(f"initialize() again {seconds:.2f} s", flush=True)


async def initialize(url):
    engine = create_async_engine(url)
    await _report_initialize(engine)
    await engine.dispose()


def _absent(rnd):
    return f"absent{rnd.randrange(10 ** 6)}x"


def _queries(seed, name, count):
    kind, words = name.rsplit("-", 1)
    words = int(words)
    rnd = random.Random(zlib.crc32(seed.encode()))
    queries = []
    for _ in range(count):
        if kind == "uniform":
            picked = rnd.choices(_VOCABULARY[:8000], k=words - words // 10)
            picked += [_absent(rnd) for _ in range(words // 10)]
        elif kind == "zipf":
            picked = rnd.choices(_VOCABULARY[100:], _WEIGHTS[100:], k=words)
        elif kind == "selective":
            picked = rnd.sample(_VOCABULARY[10000:], words - words // 3)
            picked += [_absent(rnd) for _ in range(words // 3)]
        else:
            picked = [_absent(rnd) for _ in range(words)]
        rnd.shuffle(picked)
        queries.append(" ".join(picked))
    return queries


async def run(url, executions, sets):
    # Earlier previews ranked twelve terms and took no term budget.
    budgeted = "budget" in inspect.signature(SqlPassageStore.lexical).parameters
    postgres = url.startswith("postgresql")
    report = {"version": openagent_core.__version__, "executions": executions, "results": {}}
    for corpus, (tenant, notes) in _CORPORA.items():
        grants = [VaultSource("a", "s", f"n{index}.md", 1) for index in range(notes)]
        for name in sets:
            queries = _queries(f"{corpus}/{name}", name, executions)
            for mode in _MODES if postgres else ("sqlite",):
                options = {"pool_size": 1, "max_overflow": 0}
                if postgres:
                    options["connect_args"] = {"server_settings": {"plan_cache_mode": mode}}
                engine = create_async_engine(url, **options)
                store = SqlPassageStore(engine, tenant, grants)
                samples, ranked = [], []
                for query in queries:
                    started = time.perf_counter()
                    if budgeted:
                        rows = await store.lexical(recall_terms(query, 64), 32, 24)
                    else:
                        rows = await store.lexical(recall_terms(query), 32)
                    samples.append(round((time.perf_counter() - started) * 1000, 1))
                    ranked.append([row["id"] for row in rows])
                await engine.dispose()
                key = f"{corpus}/{name}/{mode}"
                report["results"][key] = {
                    "first_five_median_ms": statistics.median(samples[:5]),
                    "later_median_ms": statistics.median(samples[5:]),
                    "later_max_ms": max(samples[5:]), "samples_ms": samples, "ids": ranked}
                print(f"{key:40} executions 1-5 median {statistics.median(samples[:5]):8.1f} ms, "
                      f"6-{executions} median {statistics.median(samples[5:]):8.1f} ms, "
                      f"max {max(samples[5:]):8.1f} ms", flush=True)
    report["refresh"] = await refresh(url)
    return report


async def refresh(url):
    """Rewrite 1,000 notes of 22 sections through the passage writer and roll back."""
    rnd = random.Random(11)
    contents = ["\n\n".join(f"## S{section}\n" + " ".join(
        rnd.choices(_VOCABULARY, _WEIGHTS, k=rnd.randint(90, 120))) for section in range(22))
        for _ in range(1000)]
    engine = create_async_engine(url)
    async with engine.connect() as con:
        transaction = await con.begin()
        notes = []
        for index, content in enumerate(contents):
            notes.append(await con.scalar(sa.text(
                "INSERT INTO oa_vault_notes(tenant, agent, space, path, revision, title, content) "
                "VALUES ('refresh', 'a', 's', :path, 1, 'T', :content) RETURNING id"),
                {"path": f"n{index}.md", "content": content}))
        started = time.perf_counter()
        for note, content in zip(notes, contents):
            await passage_store.refresh_passages(con, note, 1, content, "T")
        seconds = time.perf_counter() - started
        written = await con.scalar(sa.text(
            "SELECT count(*) FROM oa_vault_passages p JOIN oa_vault_notes n ON n.id=p.note_id "
            "WHERE n.tenant='refresh'"))
        await transaction.rollback()
    await engine.dispose()
    print(f"refresh: {written} passages of 1,000 notes written in {seconds * 1000:.0f} ms", flush=True)
    return {"passages": written, "ms": round(seconds * 1000, 1)}


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n", 1)[0])
    parser.add_argument("command", choices=("load", "initialize", "run", "refresh"))
    parser.add_argument("--sqlite", help="use this SQLite database file instead of PostgreSQL")
    parser.add_argument("--executions", type=int, default=12)
    parser.add_argument("--sets", default=",".join(_SETS),
                        help="comma-separated query sets, by default all of " + ", ".join(_SETS))
    parser.add_argument("--json", help="write every sample and ranked id to this file")
    args = parser.parse_args()
    if args.executions < 6:
        parser.error("Use at least six executions to reach a generic plan")
    sets = args.sets.split(",")
    if not set(sets) <= set(_SETS):
        parser.error("Unknown query set")
    url = ("sqlite+aiosqlite:///" + os.path.abspath(args.sqlite) if args.sqlite
           else os.environ["OPENAGENT_BENCH_POSTGRES_URL"])
    if args.command == "load":
        asyncio.run(load(url))
        return
    if args.command == "initialize":
        asyncio.run(initialize(url))
        return
    if args.command == "refresh":
        asyncio.run(refresh(url))
        return
    report = asyncio.run(run(url, args.executions, sets))
    if args.json:
        with open(args.json, "w") as handle:
            json.dump(report, handle, indent=1)


if __name__ == "__main__":
    main()
