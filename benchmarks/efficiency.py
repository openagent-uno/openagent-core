"""Measure what complete tasks cost on a real model: tokens, model calls, seconds, correctness.

Unit tests show that a feature works. They do not show whether it makes a task
cheaper, or whether a cheaper task is still right. Run this before and after a
change to the prompts, the tool loop, the private team or compaction.

    python benchmarks/efficiency.py run after.jsonl --url http://127.0.0.1:8080/v1 --model NAME
    python benchmarks/efficiency.py compare before.jsonl after.jsonl

It needs the runtime with its engine and provider extras, the SQLite store and
any server with an OpenAI-compatible chat endpoint. Set OPENAGENT_BENCH_KEY if
the server needs a key. The usage reported by that server is the only source of
token counts. All data is synthetic. ``--sequential`` keeps only the first tool
call of each reply, as a provider without parallel calls does. ``--code`` adds
the code tool and runs its scripts as a local process WITHOUT isolation, so use
it only with a model and data that you trust.

The patterns are a first pass. Read the answers before drawing a conclusion.
"""

import argparse
import asyncio
import json
import logging
import os
import re
import sys
import tempfile
import time
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import httpx
from openagent_core import ExecutionContext, PrincipalRef, RunRequest, Runtime, RuntimeServices, RuntimeSettings
from openagent_storage_sqlite import SqliteRuntimeStore

RULES = (
    "You are a precise assistant with tools. Find a tool with tool_search_list_tools, then use its tool_ref. "
    "Never guess a name or another argument: get it from a tool first. "
    "Ask for independent results in one reply with several tool calls. Answer from tool results only, briefly."
)
OPEN = ("Brook", "Cedar", "Dale", "Elm", "Fern", "Grove", "Heath", "Iris")
SHOPS = [{"shop": s, "open": s in OPEN} for s in ("Amber", *OPEN, "Jade")]
STOCK = {"Amber": 9, "Brook": 14, "Cedar": 31, "Dale": 8, "Elm": 22, "Fern": 17, "Grove": 40, "Heath": 5, "Iris": 26, "Jade": 3}

PARCELS = {f"P{i:02}": {"weight_kg": 3 + i * 7 % 11, "fragile": i % 3 == 0} for i in range(1, 13)}


def _log(lines, facts):
    rows = [f"{8 + i // 60 % 12:02}:{i % 60:02} job-{i % 37:02} finished in {i % 9 + 1}s with {i % 13} rows" for i in range(lines)]
    for at, text in facts.items():
        rows[at] = text
    return "\n".join(rows)


TEXTS = {
    "read_service_log": _log(3600, {1810: "14:10 job-night-sync FAILED with code QX-7731", 1811: "14:11 job-night-sync retried by operator Mara"}),
    "read_long_manual": _log(3000, {1490: "Section 88: the torque of the rear wheel nuts is 47 newton metres.", 2210: "Section 131: the front wheel nuts need 39 newton metres."}),
}
TOOL_TASKS = (
    ("sum", "How many lamps do all the open shops have in total? Check every open shop.", [r"\b163\b"]),
    ("low", "Which open shops have fewer than 15 lamps? Check every open shop.", [r"Brook", r"Dale", r"Heath"]),
    ("heavy", "Which parcel is the heaviest, and how much does it weigh?", [r"P03", r"\b13\b"]),
    ("fragile", "What is the total weight of all fragile parcels?", [r"\b46\b"]),
    ("log", "The job night-sync failed. Give its error code and the operator who retried it.", [r"QX-7731", r"Mara"]),
    ("manual", "What is the torque for the rear wheel nuts in the long manual?", [r"\b47\b"]),
)


# Written after the changes and run once per version, with other tools and other shapes of work.
INVOICES = {f"INV-{200 + i}": {"euros": 40 + i * 37 % 90, "paid": i % 4 != 1} for i in range(10)}
HOURS = {"Anna": 38, "Bruno": 24, "Carla": 31, "Dario": 16, "Elisa": 35, "Fabio": 29, "Gina": 12}
STOPS = {"museum": "S14", "harbour": "S02", "stadium": "S09"}
BUSES = {"S14": [{"line": 7, "leaves": "14:35"}], "S02": [{"line": 3, "leaves": "14:10"}], "S09": [{"line": 5, "leaves": "15:05"}]}
CONTRACT = "\n".join(f"Clause {i}: the parties keep records of delivery {i * 7 % 50} for {i % 9 + 1} years." for i in range(1, 1500))
CONTRACT = CONTRACT.replace("\nClause 911:", "\nClause 910b: either party can end the contract with 75 days of notice.\nClause 911:")
RECIPES = "\n".join(f"{i}. Mix {i % 7 + 2} cups of flour with water and rest the dough for {i % 5 + 1} hours." for i in range(1, 1300))
RECIPES = RECIPES.replace("\n866. ", "\n865b. Rye loaf: bake for 52 minutes on the lowest shelf.\n866. ")
VISITS = "\n".join(f"Visit {i}: guest {i * 13 % 400} signed in at gate {i % 6 + 1} and left before noon." for i in range(1, 1400))
VISITS = VISITS.replace("\nVisit 1203:", "\nNote: the ambassador forgot a green umbrella, now kept by Oskar.\nVisit 1203:")
FRESH_TASKS = (
    ("unpaid", "Which invoices are not paid yet, and how much is still to be paid in total?",
     [k for k, v in INVOICES.items() if not v["paid"]] + [rf"\b{sum(v['euros'] for v in INVOICES.values() if not v['paid'])}\b"]),
    ("largest", "Which invoice has the largest amount, and has it been paid?",
     [max(INVOICES, key=lambda k: INVOICES[k]["euros"]), str(max(v["euros"] for v in INVOICES.values()))]),
    ("ore", "Chi lavora più di 30 ore a settimana? Controlla tutte le persone.", ["Anna", "Carla", "Elisa"]),
    ("bus", "Which bus line goes from the museum, and when does it leave?", [r"\b7\b", r"14[:.]35"]),
    ("notice", "How many days of notice does the contract require to end it?", [r"\b75\b"]),
    ("rye", "How long does the rye loaf bake, according to the recipe collection?", [r"\b52\b"]),
    ("lost", "Chi conserva l'ombrello dell'ambasciatore secondo il registro delle visite?", ["Oskar"]),
    ("one", "How many hours does Bruno work each week?", [r"\b24\b"]),
)


def _filler(kind, n, facts):
    pool = ("the shelves were clean and the lamps in order", "two visitors received the leaflet",
            "the supplier delivered paper and tape", "the team recycled old boxes", "a short meeting covered training")
    rows = [f"{kind} {i + 1}: {pool[i % 5]}." for i in range(n)]
    for at, text in facts.items():
        rows[at] = text
    return "\n".join(rows)


# question, files, patterns that have to appear, patterns that make the answer wrong
DOCUMENTS = (
    ("key", "Check journal.md. Explain who waters the lemon trees now and why.",
     {"journal.md": _filler("Day", 150, {12: "The lemon trees are watered by whoever leads the garden group.", 71: "Ada leads the garden group until the end of May.", 118: "From 1 June Boris leads the garden group.", 140: "Today is 9 June."})},
     [r"Boris"], [r"Ada waters"]),
    ("limit", "Compare minutes.md and bid.md. Explain whether the bid is accepted. Cite both files.",
     {"minutes.md": _filler("Point", 140, {33: "A bid is accepted only if it is below 900 euros and includes delivery.", 97: "Correction to the earlier point: the limit for bids is now 700 euros."}),
      "bid.md": "The bid is 820 euros. Delivery is included."}, [r"\bnot\b|n't|rejected", r"700"], [r"is accepted"]),
    ("none", "Check journal.md. Explain which locksmith changed the lock.",
     {"journal.md": _filler("Day", 130, {54: "The lock of the shed was changed on Tuesday.", 90: "The invoice for the lock has not arrived yet."})},
     [r"not|n't|no "], []),
    ("rule", "Check guide.md. Explain whether a tent can stay on the south field in August.",
     {"guide.md": _filler("Note", 145, {20: "Tents can stay on every field in summer.", 81: "Exception: the south field is closed to tents while the hay is cut.", 126: "The hay is cut from 25 July to 20 September."})},
     [r"\bnot\b|\bno\b|n't|closed", r"hay|cut"], [r"^yes"]),
    ("sala", "Confronta est.md e ovest.md. Spiega quale sala può ospitare 90 persone. Cita entrambi i file.",
     {"est.md": _filler("Voce", 120, {44: "La sala est può ospitare 120 persone.", 88: "La sala est è chiusa per lavori fino a dicembre."}),
      "ovest.md": _filler("Voce", 125, {61: "La sala ovest può ospitare 100 persone ed è aperta."})}, [r"ovest"], [r"solo la sala est"]),
    ("pump", "Compare log.md and rules.md. Explain who must check pump K4 and why. Cite both files.",
     {"log.md": _filler("Entry", 135, {29: "Pump K4 stands in the north cellar.", 102: "Lena looks after the north cellar. Tom looks after the south cellar."}),
      "rules.md": "A pump is checked by the person who looks after the room where it stands."}, [r"Lena"], [r"Tom must"]),
    ("short", "Compare list.md and policy.md. Who gets the free ticket, and why? Cite both files in at most two sentences.",
     {"list.md": "Rosa registered on 3 May. Karl registered on 1 May but cancelled. Nina registered on 2 May.",
      "policy.md": "The free ticket goes to the earliest registration that is still valid."}, [r"Nina"], [r"(?:Karl|Rosa) (?:gets|receives)"]),
    ("breve", "Confronta orario.md e avviso.md. Si può nuotare martedì alle 20 e perché? Cita entrambi i file in due frasi.",
     {"orario.md": "La piscina è aperta ogni giorno fino alle 22.", "avviso.md": "Martedì la piscina chiude alle 19 per una gara."},
     [r"\bnon\b|\bno\b", r"19|gara"], []),
)

DETAILS = (
    ("the replacement lamp order", "ORD-58213"), ("the crash of the import job", "ERR_IMPORT_417"),
    ("the budget plan file", "finance/2027/plan-v3.xlsx"), ("the staging machine", "node-kr7-04"),
    ("the ticket about slow search", "HELP-2291"), ("the script that cleans old exports", "tools/clean_exports.py"),
    ("the approved library version", "v4.11.2"), ("the parcel with the sensors", "ZX91-77QF"),
    ("the meeting room booking", "BK-3050-R"), ("the design draft", "drafts/lobby_final2.pdf"),
    ("the failed payment", "TXN-88A1C"), ("the calibration profile", "cal_profile_M6.json"),
)
TALK = ("I compared the options and the second one costs less over two years, so we keep it for now.",
        "The team prefers a short weekly call. Notes go to everybody on the same day.",
        "We agreed to wait for the supplier before changing the layout of the hall.")


def conversation():
    """Forty turns in which each exact name appears once, among ordinary talk."""
    runs = []
    for i in range(40):
        user = f"Topic {i + 1}. " + TALK[i % 3] + " What do you think?"
        reply = "That sounds reasonable. " + TALK[(i + 1) % 3]
        if i % 3 == 0 and i // 3 < len(DETAILS):
            what, name = DETAILS[i // 3]
            user += f" By the way, for {what} please remember {name}."
        runs.append({"run_id": f"r{i}", "messages": [{"role": "user", "content": user}, {"role": "assistant", "content": reply}]})
    return runs


class Usage:
    """A client that adds up what the server reports, whoever calls it."""

    def __init__(self, options):
        self.options = options
        self.reset()

    def reset(self):
        self.calls = self.input = self.output = self.cached = 0
        self.trace = []

    def client(self):
        usage = self

        class Transport(httpx.AsyncHTTPTransport):
            async def handle_async_request(self, request):
                body = json.loads(await request.aread())
                body.update(usage.options.extra)
                headers = {k: v for k, v in request.headers.items() if k != "content-length"}
                sent = httpx.Request(request.method, request.url, headers=headers, json=body, extensions=request.extensions)
                response = await super().handle_async_request(sent)
                data = json.loads(await response.aread())
                if response.status_code != 200:
                    raise RuntimeError(f"The model server returned {response.status_code}: {str(data)[:300]}")
                counted = data.get("usage") or {}
                usage.calls += 1
                usage.input += counted.get("prompt_tokens") or 0
                usage.output += counted.get("completion_tokens") or 0
                usage.cached += (counted.get("prompt_tokens_details") or {}).get("cached_tokens") or 0
                message = data["choices"][0]["message"]
                if usage.options.sequential and message.get("tool_calls"):
                    message["tool_calls"] = message["tool_calls"][:1]
                usage.trace.append([c["function"] for c in message.get("tool_calls") or ()] or message.get("content") or "")
                return httpx.Response(200, json=data)

        return httpx.AsyncClient(transport=Transport(), timeout=300)


class Policy:
    async def authorize(self, context, action, resource, *, audience=()):
        if resource.kind != "personal_defaults":
            return True
        from openagent_core.learning.preferences import permits_preference_access

        return permits_preference_access(context, action, resource, audience=audience)


def _context():
    owner = PrincipalRef("bench", "bench", "user")
    return ExecutionContext(owner, owner, owner, "chat", "assistant", (owner,))


async def ask(options, client, system, text, limit=700):
    response = await client.post(options.url + "/chat/completions", headers={"authorization": "Bearer " + options.key}, json={
        "model": options.model, "temperature": 0, "max_tokens": limit,
        "messages": [{"role": "system", "content": system}, {"role": "user", "content": text}]})
    return response.json()["choices"][0]["message"]["content"] or ""


async def tool_task(options, client, question):
    """The real tool loop, discovery, saved results and result pages."""
    from openagent_core.capabilities import FunctionSource, ToolDefinition

    empty = {"type": "object", "properties": {}}

    async def list_shops(arguments, context):
        return {"shops": SHOPS}

    async def lamp_stock(arguments, context):
        shop = arguments["shop"]
        return {"shop": shop, "lamps": STOCK[shop]} if shop in STOCK else {"error": f"Unknown shop: {shop}. Call list_shops for the names."}

    async def list_parcels(arguments, context):
        return {"parcels": list(PARCELS)}

    async def parcel_details(arguments, context):
        return PARCELS.get(arguments["parcel"]) or {"error": f"Unknown parcel: {arguments['parcel']}"}

    def reader(name):
        async def read(arguments, context):
            return {"content": [{"type": "text", "text": TEXTS[name]}]}
        return read

    tools = (
        ToolDefinition("list_shops", "List all shops and say whether each is open.", empty),
        ToolDefinition("lamp_stock", "Return the number of lamps in one shop. Use a shop name that list_shops returned.", {
            "type": "object", "properties": {"shop": {"type": "string", "description": "Shop name from list_shops"}}, "required": ["shop"]}),
        ToolDefinition("list_parcels", "List the numbers of all parcels.", empty),
        ToolDefinition("parcel_details", "Return the weight of one parcel and say whether it is fragile.", {
            "type": "object", "properties": {"parcel": {"type": "string", "description": "Number from list_parcels"}},
            "required": ["parcel"]}),
        ToolDefinition("read_service_log", "Read the complete service log with all jobs and errors.", empty),
        ToolDefinition("read_long_manual", "Read the complete manual with all sections.", empty),
    )
    if "fresh" in options.suite:
        return await _tool_loop(options, client, question, *_fresh_tools(FunctionSource, ToolDefinition))
    source = FunctionSource(tools, {"list_shops": list_shops, "lamp_stock": lamp_stock,
                                    "list_parcels": list_parcels, "parcel_details": parcel_details, **{n: reader(n) for n in TEXTS}})
    return await _tool_loop(options, client, question, source, "shop-data", "Shops, parcels, service log and manual")


def _fresh_tools(FunctionSource, ToolDefinition):
    def one(name, description, argument=None, hint=""):
        properties = {argument: {"type": "string", "description": hint}} if argument else {}
        return ToolDefinition(name, description, {"type": "object", "properties": properties, "required": list(properties)})

    def reply(value):
        async def call(arguments, context):
            return value(arguments) if callable(value) else value
        return call

    def pick(table, argument, field=None):
        def value(arguments):
            found = table.get(arguments[argument])
            return {"error": f"Unknown {argument}"} if found is None else {field: found} if field else found
        return value

    tools = [
        (one("list_invoices", "List the numbers of all invoices."), {"invoices": list(INVOICES)}),
        (one("get_invoice", "Return the amount of one invoice and say whether it is paid.", "invoice", "Number from list_invoices"), pick(INVOICES, "invoice")),
        (one("list_staff", "List the names of all people who work here."), {"people": list(HOURS)}),
        (one("weekly_hours", "Return how many hours one person works each week.", "person", "Name from list_staff"), pick(HOURS, "person", "hours")),
        (one("find_stop", "Find the number of the bus stop at a place in the city.", "place", "For example harbour"),
            lambda a: {"stop": STOPS.get(a["place"].lower().removeprefix("the "))}),
        (one("stop_departures", "Return the next buses that leave from one stop.", "stop", "Number from find_stop"), pick(BUSES, "stop", "departures")),
        (one("read_contract", "Read the complete contract with all clauses."), {"content": [{"type": "text", "text": CONTRACT}]}),
        (one("read_recipes", "Read the complete recipe collection."), {"content": [{"type": "text", "text": RECIPES}]}),
        (one("read_visits", "Read the complete register of visits."), {"content": [{"type": "text", "text": VISITS}]}),
    ]
    source = FunctionSource(tuple(tool for tool, _ in tools), {tool.name: reply(value) for tool, value in tools})
    return source, "office", "Invoices, staff, bus stops, recipes, visits and the contract"


async def _tool_loop(options, client, question, source, source_id, label):
    from openagent_core.mcp.pool import MCPPool
    from openagent_core.mcp.servers.tool_search.adapters import build_runtime_toolkit
    from openagent_core.models.providers.message import Message
    from openagent_core.models.providers.openai.like import OpenAILike
    from openai import AsyncOpenAI

    class Loop:
        async def execute(self, request, context, runtime):
            pool = MCPPool([])
            pool.bind_capability_catalog(runtime.capabilities)
            functions = list(build_runtime_toolkit(pool=pool).async_functions.values())
            from openagent_core import capability_map
            system = RULES + "\n\n" + await capability_map.render_for_turn(runtime, context)
            if options.code:
                from openagent_core.core.config import PtcSettings
                from openagent_core.core.prompts import build_ptc_note
                from openagent_core.mcp.servers.ptc import adapters

                with patch("openagent_core.core.config.ptc_settings", lambda config: PtcSettings(True, False)):
                    functions += adapters.build_runtime_toolkit(pool=pool).async_functions.values()
                system += "\n\n" + build_ptc_note(True)
            model = OpenAILike(id=options.model, temperature=0, max_tokens=1500, async_client=AsyncOpenAI(
                api_key=options.key, base_url=options.url, http_client=client, max_retries=0))
            messages = [Message(role="system", content=system), Message(role="user", content=request.input)]
            return (await model.aresponse(messages, tools=functions, tool_call_limit=40)).content or ""

    executor = None
    if options.code:
        from openagent_execution import LocalBackend, ProcessCodeExecutor

        safe = {k: os.environ[k] for k in ("PATH", "HOME", "TMPDIR") if k in os.environ}
        executor = ProcessCodeExecutor(backend=LocalBackend(environment=safe), python_executable=sys.executable,
                                       bridge_transport="unix", isolated=False, environment=safe)
    with tempfile.TemporaryDirectory() as folder:
        services = RuntimeServices(SqliteRuntimeStore(Path(folder) / "runtime.sqlite"), Loop(), Policy(),
                                   **({"code_executor": executor} if executor else {}))
        runtime = Runtime(RuntimeSettings("assistant", Path(folder)), services)
        runtime.capabilities.register(source_id, source, source, target_label=label)
        await runtime.start()
        try:
            context = _context()
            await runtime.submit(RunRequest("run", "chat", "run", question), context)
            result = await asyncio.wait_for(runtime.wait("run", context), 280)
            return result.output if isinstance(result.output, str) and result.output else f"no answer, run {result.status}: {result.output}"
        finally:
            await runtime.close()


async def document_task(options, client, question, files):
    """The private team, exactly as a chat message starts it."""
    from openagent_core.engine import Agent, AgentExecutor, MemoryDB
    from openagent_core.extensions import EngineExtensions
    from openagent_core.models.base import BaseModel, ModelResponse
    from openagent_core.workroom import Workroom
    from openagent_core.workroom import files as store

    class Model(BaseModel):
        model = options.model

        async def generate(self, messages, system=None, tools=None, session_id=None, **kwargs):
            return ModelResponse(await ask(options, client, system or "", messages[0]["content"], 400))

    with tempfile.TemporaryDirectory() as folder:
        folder, context = Path(folder), _context()
        memory = MemoryDB(str(folder / "private.db"))
        await memory.connect()
        agent = Agent(model=Model(), memory=memory, owns_memory=False, extensions=EngineExtensions(personal_workroom=True))
        executor = AgentExecutor(agent)
        runtime = Runtime(RuntimeSettings("assistant", folder), RuntimeServices(
            SqliteRuntimeStore(folder / "runtime.sqlite"), executor, Policy()), modules=(executor,))
        await runtime.start()
        try:
            for name, text in files.items():
                await store.save(Workroom(agent, runtime, context), name, text)
            await runtime.submit(RunRequest("run", "chat", "run", question), context)
            return (await asyncio.wait_for(runtime.wait("run", context), 280)).output or ""
        finally:
            await runtime.close()
            await memory.close()


async def recap_tasks(options, client):
    """What a compacted conversation still knows, without access to its history."""
    from openagent_core.core import compaction

    async def generate(model, messages, *, system_prompt):
        return SimpleNamespace(content=await ask(options, client, system_prompt, messages[0]["content"], 900))

    runs = conversation()
    with patch.object(compaction, "_generate_summary", generate), \
            patch.object(compaction, "_pick_summary_model", lambda agent, fallback=None: fallback):
        summary = await compaction._summarize_runs(runs, SimpleNamespace(model=options.model), SimpleNamespace())
    try:
        from openagent_core.core.exact_details import with_exact_details
    except ImportError:
        pass  # An older version has no such step. Measure it as it is.
    else:
        summary = with_exact_details(summary, [compaction._extract_run_text(run) for run in runs])
    listed = "\n".join(f"{i + 1}. {what}" for i, (what, _) in enumerate(DETAILS))
    answer = await ask(options, client, "Continue the conversation from this recap:\n\n" + summary,
                       "Give the exact name, code or path for each item. Write one line per item, and UNKNOWN if you do not know it.\n" + listed)
    lines = {int(m[1]): m[2] for m in re.finditer(r"(?m)^\W*(\d+)[.):]\s*(.*)$", answer)}
    right = sum(name in lines.get(i + 1, "") for i, (_, name) in enumerate(DETAILS))
    kept = sum(name in summary for _, name in DETAILS)
    return right, f"{right} of {len(DETAILS)} right, {kept} in the recap ({len(summary)} characters)\n{answer}", summary


HELD = re.compile(r"Check the team in Memory|Controlla il team|could not verify|Non posso verificare|too long for|troppo lunghi")


async def run(options):
    usage = Usage(options)
    Path(options.out).write_text("")
    async with usage.client() as client:
        jobs = []
        for repeat in range(options.repeat):
            if "tools" in options.suite:
                jobs += [("tools", key, must, [], lambda q=q: tool_task(options, client, q)) for key, q, must in TOOL_TASKS]
            if "fresh" in options.suite:
                jobs += [("fresh", key, must, [], lambda q=q: tool_task(options, client, q)) for key, q, must in FRESH_TASKS]
            if "documents" in options.suite:
                jobs += [("documents", key, must, bad, lambda q=q, f=f: document_task(options, client, q, f))
                         for key, q, f, must, bad in DOCUMENTS]
            if "recap" in options.suite:
                jobs.append(("recap", "names", None, None, lambda: recap_tasks(options, client)))
        for suite, key, must, bad, job in jobs:
            if options.only and key not in options.only:
                continue
            usage.reset()
            start = time.monotonic()
            score = None
            try:
                answer = await job()
            except Exception as error:  # noqa: BLE001 - a failed task is a result, not the end of the run
                answer = f"ERROR {type(error).__name__}: {error}"
            if isinstance(answer, tuple):
                score, answer, extra = answer
                usage.trace.append(extra)
                correct = score == len(DETAILS)
            elif must is None:
                correct = False
            else:
                correct = not HELD.search(answer) and all(re.search(p, answer, re.I) for p in must) \
                    and not any(re.search(p, answer, re.I) for p in bad)
            row = {"suite": suite, "task": key, "correct": correct, "withheld": bool(HELD.search(answer)),
                   **({"score": score} if score is not None else {}), "calls": usage.calls,
                   "input": usage.input, "cached": usage.cached, "output": usage.output,
                   "seconds": round(time.monotonic() - start, 1), "answer": answer, "trace": usage.trace}
            with open(options.out, "a") as file:
                file.write(json.dumps(row, ensure_ascii=False) + "\n")
            print(f"{suite:9} {key:8} {'ok' if correct else 'withheld' if row['withheld'] else 'WRONG':8} calls {row['calls']:3} "
                  f"in {row['input']:7} out {row['output']:5} {row['seconds']:6}s | {answer[:150]!r}", flush=True)


def compare(before, after):
    def load(path):
        total = {}
        for row in map(json.loads, Path(path).read_text().splitlines()):
            for key in ((row["suite"], row["task"]), (row["suite"], "ALL"), ("ALL", "")):
                into = total.setdefault(key, dict.fromkeys(("tasks", "correct", "calls", "input", "output", "seconds"), 0))
                into["tasks"] += 1
                for name in list(into)[1:]:
                    into[name] += row[name]
        return total

    old, new = load(before), load(after)
    print(f"{'task':20} {'correct':>13} {'calls':>13} {'input tokens':>24} {'output':>15} {'seconds':>17}")
    for key in sorted(old.keys() & new.keys()):
        a, b = old[key], new[key]
        change = f"{100 * (b['input'] / a['input'] - 1):+.0f}%" if a["input"] else ""
        print(f"{' '.join(key):20} {a['correct']:3}/{a['tasks']}->{b['correct']:3}/{b['tasks']} {a['calls']:5} -> {b['calls']:4} "
              f"{a['input']:8} -> {b['input']:7} {change:>5} {a['output']:6} -> {b['output']:5} {a['seconds']:7.0f} -> {b['seconds']:6.0f}")


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    commands = parser.add_subparsers(dest="command", required=True)
    one = commands.add_parser("run")
    one.add_argument("out")
    one.add_argument("--url", required=True)
    one.add_argument("--model", default="default_model")
    one.add_argument("--suite", nargs="+", default=["tools", "documents", "recap"], choices=["tools", "fresh", "documents", "recap"])
    one.add_argument("--only", nargs="+", help="task names")
    one.add_argument("--repeat", type=int, default=1)
    one.add_argument("--sequential", action="store_true")
    one.add_argument("--code", action="store_true")
    one.add_argument("--extra", type=json.loads, default={}, help="JSON fields added to every request")
    two = commands.add_parser("compare")
    two.add_argument("before")
    two.add_argument("after")
    options = parser.parse_args()
    if options.command == "compare":
        return compare(options.before, options.after)
    options.key = os.environ.get("OPENAGENT_BENCH_KEY", "none")
    options.url = options.url.rstrip("/")
    logging.disable(logging.CRITICAL)
    asyncio.run(run(options))


if __name__ == "__main__":
    main()
