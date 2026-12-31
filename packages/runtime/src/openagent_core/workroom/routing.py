"""Bounded private turn routing. Only consider the original direct user message."""

from __future__ import annotations

import itertools
import re
from dataclasses import dataclass, replace

from ..learning.preferences import private
from ..runtime import guard_current_publication
from . import bounds, claims, documents, evidence, pages, plans
from .methods import clean, requires_number

_NAME = r"[\w][\w-]{0,63}\.(?:csv|tsv|json|txt|md|log)"
_FILE = re.compile(r"(?<![\w./\\-])" + _NAME + r"(?![\w/\\-]|\.\w)", re.IGNORECASE)
_PREFIX = re.compile(
    r"^(?:(?:please|puoi|potresti|per favore|can you|could you)[, ]+){0,2}",
    re.IGNORECASE,
)
_ACTION = re.compile(
    r"^(?:analy[sz]e|compare|choose|select|evaluate|audit|reconcile|cross[- ]check|check|verify|summari[sz]e|"
    r"analizza|confronta|scegli|seleziona|valuta|verifica|controlla|riconcilia|incrocia|riassumi)\b",
    re.IGNORECASE,
)
_COMPLEX = re.compile(
    r"\b(?:compare|choose|select|audit|reconcile|cross[- ]check|confronta|scegli|seleziona|riconcilia|incrocia|"
    r"independently|indipendentemente|then|poi|infine|rischi|risks)\b",
    re.IGNORECASE,
)
_VETO = re.compile(
    r"\b(?:no|never|avoid|do not|don['’]t|without|non|evita|senza|nessun|niente|ignore|ignora|"
    r"example|esempio|simulate|simula|pretend|translate|traduci|quote|citazione|schedule|program(ma|mare)|"
    r"send|post|publish|buy|book|email|run|execute|write|update|delete|remove|upload|download|"
    r"invia\w*|pubblica\w*|compra\w*|paga\w*|prenota\w*|esegui\w*|scrivi\w*|modifica\w*|"
    r"aggiorna\w*|cancella\w*|elimina\w*|carica\w*|scarica\w*)\b|[<>{}\x60/\\@]",
    re.IGNORECASE,
)
_IT = re.compile(
    r"\b(?:analizza|confronta|scegli|seleziona|valuta|verifica|controlla|riconcilia|incrocia|riassumi|somma|calcola|conta|totale|minimo|massimo)\b",
    re.IGNORECASE,
)
_OP = {
    "total": "total",
    "sum": "total",
    "somma": "total",
    "totale": "total",
    "count": "count",
    "conta": "count",
    "min": "min",
    "minimum": "min",
    "minimo": "min",
    "max": "max",
    "maximum": "max",
    "massimo": "max",
    "absolute difference": "gap",
    "differenza assoluta": "gap",
}
_QUERY = re.compile(
    r"(?:(?:calculate|find|compute|what is|calcola|trova|qual è) )?(?:(?:the|il|la) )?"
    r"(?P<op>"
    + "|".join(_OP)
    + r") (?:(?:of|di|della colonna|column) )?(?P<column>\w+) "
    r"(?:in|across|from|between|da|di|su|tra|nei file|nei|nel file) "
    r"(?P<names>" + _NAME + r"(?:(?:, |,? and |,? e |,? ed )" + _NAME + r"){0,3})"
    r"(?: (?:where|con|dove) (?P<where>\w+) *= *(?P<label>[\w-]+))?"
    r"[.?!]?(?: (?:return (?:only|just) the number|restituisci solo il numero)\.?)?",
    re.IGNORECASE,
)


@dataclass(frozen=True)
class Route:
    goal: str
    context: str
    sources: list[str]
    query: dict | None
    italian: bool


def select(text):
    """High precision routes only. Unsupported requests stay with the regular agent."""
    if len(text) > 4360:
        return None
    first, sep, context = text.strip().partition("\n")
    goal = _PREFIX.sub("", first.strip())
    if re.match(r"^(?:puoi|potresti) ", first, re.IGNORECASE):
        goal = re.sub(
            r"^(analizz|confront|calcol|verific|controll|riconcili|somm|cont)are\b",
            r"\1a",
            goal,
            flags=re.IGNORECASE,
        )
    if not sep and ": " in goal:
        goal, _, context = goal.partition(": ")
    # A question can precede a format instruction in the same request.
    goal = goal.replace("? ", ". ")
    # A source can be called "schedule.md" without asking to schedule anything.
    if not goal or len(goal) > 340 or _VETO.search(_FILE.sub(" ", goal)):
        return None
    try:
        clean(goal.rstrip("?"), 340)
    except ValueError:
        return None
    names = _FILE.findall(goal.rstrip(".?!"))
    if names and len(names) != len(re.findall(r"\.\w{2,5}\b", goal)):
        return None  # Do not silently drop unsupported extensions from a comparison.
    if len(names) > 4 or len({n.casefold() for n in names}) != len(names):
        return None
    query = None
    if names:
        if context.strip():
            return None
        parsed = _QUERY.fullmatch(goal)
        if parsed:
            op = _OP[parsed["op"].lower()]
            column = parsed["column"].casefold()
            if op == "count":
                if column not in ("rows", "righe", "records"):
                    return None
                column = ""
            if op == "gap" and len(names) != 2:
                return None
            query = {
                "operation": op,
                "column": column,
                "where": (parsed["where"] or "").casefold(),
                "label": (parsed["label"] or "").casefold(),
            }
        elif not _ACTION.match(goal):
            return None
    elif (
        not context.strip()
        or len(context) > 4000
        or not _ACTION.match(goal)
        or not _COMPLEX.search(goal)
        or (
            not bounds.check(goal, context)
            and len(
                [s for s in re.split(r"[\n;]|\.\s+", context) if len(s.strip()) > 5]
            )
            < 2
        )
    ):
        return None
    return Route(goal, context.strip(), names, query, bool(_IT.search(goal)))


async def topical(room, text):
    """Match exact, unambiguous resource names, never a model-generated tool ID."""
    goal = _PREFIX.sub("", text.strip())
    if (
        len(goal) > 340
        or not _ACTION.match(goal)
        or _VETO.search(goal)
        or re.search(r"[.:\n]", goal.rstrip(".?!"))
    ):
        return None
    try:
        clean(goal.rstrip(".?!"), 340)
    except ValueError:
        return None
    direct = re.fullmatch(
        r"\w+ (?:(?:the|i|le|il) )?(?:files?|tabelle|tables?) (.+)",
        goal.rstrip(".?!"),
        re.IGNORECASE,
    )
    tools = getattr(room.agent.extensions, "team_reads", None) or {}
    if not direct and not tools:
        return None
    if not await enabled(room):
        return None
    if direct:
        candidates = [r["name"] for r in await room.rows("file")] + list(tools)
        requested = re.split(r", |,? (?:and|e|ed) ", direct[1].casefold())
        if not 1 <= len(requested) <= 4 or len(set(requested)) != len(requested):
            return None
        names = []
        for stem in requested:
            matches = [
                n
                for n in candidates
                if _FILE.fullmatch(n) and n.rsplit(".", 1)[0].casefold() == stem
            ]
            if len(matches) != 1:
                return None
            names.append(matches[0])
    else:
        hits = []
        for name, tool in tools.items():
            if not isinstance(tool, evidence.AutomaticRead) or not _FILE.fullmatch(
                name
            ):
                continue
            for phrase in tool.topics:
                if not re.fullmatch(r"\w+(?: \w+){1,6}", phrase):
                    continue
                match = re.search(
                    r"\b" + re.escape(phrase) + r"\b", goal, re.IGNORECASE
                )
                if match:
                    hits.append((*match.span(), name))
        hits.sort()
        if any(a[1] > b[0] and a[2] != b[2] for a, b in itertools.pairwise(hits)):
            return None
        names = list(dict.fromkeys(hit[2] for hit in hits))
        if not 1 <= len(names) <= 4:
            return None
    return Route(goal, "", names, None, bool(_IT.search(goal)))


async def configure(room, on, revision):
    if type(on) is not bool:
        raise ValueError("Expected boolean")
    if on and room.agent.config.get("automatic_teams", True) is not True:
        raise PermissionError("Disabled by host")
    await room.change("automation", "teams", revision, lambda _: {"enabled": on})


async def enabled(room):
    if room.agent.config.get("automatic_teams", True) is not True:
        return False
    rows = await room.rows("automation", "teams")
    return not rows or rows[0]["enabled"]


async def automatic(room, request):
    if (
        request.attachments
        or request.steer_run_id
        or request.model_ref is not None
        or not private(room.ctx)
    ):
        return None
    text = request.input.strip()
    command = text.casefold().rstrip(".!")
    commands = {
        "disattiva i team automatici": False,
        "attiva i team automatici": True,
        "disable automatic teams": False,
        "enable automatic teams": True,
    }
    if command in commands:
        on = commands[command]
        rows = await room.rows("automation", "teams")
        await configure(room, on, rows[0]["revision"] if rows else "")
        if "automatici" in command:
            return "Team automatici attivi." if on else "Team automatici disattivati."
        return "Automatic teams enabled." if on else "Automatic teams disabled."
    route = select(text) or await topical(room, text)
    if not route or not await enabled(room):
        return None
    from . import teams

    it = route.italian
    try:
        await room.require(learning=True)
        stamps, _ = await evidence.resolve(room, route.sources)

        async def live():
            await room.require(learning=True)
            await evidence.resolve(room, route.sources, stamps)

        data = []
        if len(route.sources) == 1:
            if not route.query:
                await plans.preflight(room)
            _, data = await evidence.resolve(room, route.sources, stamps, read=True)
        if data and (
            route.query or requires_number(route.goal) or not pages.is_long(data[0])
        ):
            if route.query:
                answer = evidence.aggregate(route.sources[0], data[0], route.query)
            else:
                answer = plain(await _single(room, route, excerpt(data[0])))
            await live()
            guard_current_publication(live)
            return answer
        chosen = room.agent.config.get("automatic_team_budget")
        budget = 17 if chosen is None else chosen
        if (
            type(budget) is not int
            or not max(7, 2 * (len(route.sources) + 1)) <= budget <= 49
        ):
            raise ValueError("Invalid budget")
        done = await teams.start(
            room,
            route.goal,
            route.context or ", ".join(route.sources),
            budget,
            routing={
                "automatic": True,
                "sources": route.sources,
                "stamps": stamps,
                "query": route.query,
                "flexible": chosen is None,
            },
        )
        if done["state"] != "review":
            return (
                "Analisi incompleta. Controlla il team in Memoria."
                if it
                else "Analysis incomplete. Check the team in Memory."
            )

        async def current():
            await live()
            await room.one("team", done["id"], done["revision"])

        await current()
        guard_current_publication(current)
        return plain(done["tasks"][-1]["answer"])
    except pages.TooLarge:
        return (
            "Documenti troppo lunghi per un'analisi verificata. Usa meno file o una domanda più precisa."
            if it
            else "The documents are too long for a verified analysis. Use fewer files or a narrower question."
        )
    except Exception:  # noqa: BLE001 - unavailable source must fail closed
        return (
            "Non posso verificare l'analisi. Controlla fonti, permessi e team in Memoria."
            if it
            else "I could not verify the analysis. Check sources, permissions and teams in Memory."
        )


async def _single(room, route, text):
    """One short source. An open answer needs a passage for each of its claims."""
    data = {"task": route.goal, "data": text}
    decision = documents.prepare(route.goal, route.sources, [text])
    if not decision or decision.field or requires_number(route.goal):
        return await plans.infer(room, "analyst", data)
    problems, supported = (), None
    for retry in (False, True):
        try:
            answer = await plans.infer(
                room,
                "specialist" if retry else "analyst",
                dict(data, feedback=" ".join(problems[:4])),
            )
            request = decision.request(1, [{"answer": ""}], retry)
            reply = await plans.infer(
                room, "reviewer", {"document": request, "candidate": answer}
            )
            verdict = decision.verify(request, answer, reply)
            if not verdict.problems and not claims.concluded(
                await plans.infer(
                    room,
                    "reviewer",
                    {"document": {**request, "conclusion": True}, "candidate": answer},
                )
            ):
                verdict = replace(verdict, problems=(claims.WRONG_CONCLUSION,))
        except (ValueError, TimeoutError):
            if supported:
                return supported
            if retry:
                raise
            continue
        if not verdict.problems:
            supported = answer
        # Only the length was wrong. A failed rewrite cannot discard this draft.
        if supported and (retry or not verdict.style):
            return supported
        problems = verdict.problems + verdict.style
    raise ValueError("Unsupported claims")


def excerpt(text):
    if len(text) > 4000:
        raise pages.TooLarge("Use a smaller document or a tabular query")
    return text


def plain(answer):
    # Direct control responses bypass normal attachment/content marker projection.
    if len(answer) > 1400 or re.search(r"[\[\]<>@\x00-\x08\x0b-\x1f]|://", answer):
        raise ValueError("Review the private result on the board")
    return answer
