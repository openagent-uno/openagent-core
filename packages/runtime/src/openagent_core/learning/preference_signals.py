"""Closed preference vocabulary and deterministic English and Italian recognition."""

import re
from dataclasses import dataclass

# Both the persisted values and text shown to the model come from this catalogue.
# A preference can never introduce a tool, grant, destination or free-form instruction.
OPTIONS = {
    "language": {
        "it": "Italian",
        "en": "English",
        "fr": "French",
        "de": "German",
        "es": "Spanish",
        "pt": "Portuguese",
    },
    "length": {"short": "concise answers", "long": "detailed explanations"},
    "layout": {
        "table": "tables for comparisons",
        "bullets": "bullet lists",
        "text": "plain prose",
    },
    "tone": {"formal": "formal tone", "informal": "informal tone"},
    "units": {"metric": "metric units", "imperial": "imperial units"},
    "emoji": {"no": "avoid emoji", "yes": "use emoji sparingly"},
    "evidence": {
        "links": "include source links",
        "tests": "include test results and limitations",
    },
    "validation": {
        "tests": "run relevant authorized tests and report untested areas",
        "reproduce": "reproduce the issue before proposing a fix",
    },
    "report": {
        "raw": "include underlying data when allowed",
        "changes": "highlight changes since the previous report",
    },
    "files": {
        "zip": "a ZIP with underlying data when delivering files",
        "csv": "CSV for data exports",
        "xlsx": "XLSX for data exports",
    },
}
_RULES = {
    "language": dict(
        zip(
            OPTIONS["language"],
            (
                "italiano|italian",
                "inglese|english",
                "francese|french",
                "tedesco|german",
                "spagnolo|spanish",
                "portoghese|portuguese",
            ),
        )
    ),
    "length": {
        "short": r"concis[oeai]|breve|brevi|sintetic[oahe]+|più corto|concise|brief|shorter|short answers",
        "long": r"dettagliat[oeai]|in dettaglio|detailed|in detail|more detail",
    },
    "layout": {
        "table": r"tabell[ae]|tables?",
        "bullets": r"elench?i? puntati|elenco puntato|per punti|bullet(s| points)?",
        "text": r"testo semplice|prosa|plain text|plain prose",
    },
    "tone": {"formal": "formale|formal", "informal": "informale|informal|dammi del tu"},
    "units": {
        "metric": "metric|metrico|chilometri|kilometres",
        "imperial": "imperial|miglia|miles",
    },
    "emoji": {
        "no": r"(?:senza|non (?:usare|mettere|voglio)|niente|without|no|avoid|never use) emojis?",
        "yes": r"(?:con|with) emojis?",
    },
    "evidence": {
        "links": r"fonti|sources|source links",
        "tests": r"risultati dei test|test results",
    },
    "validation": {
        "tests": r"(?:(?:esegui|lancia|fai) (?:sempre )?i test|testa bene|run (?:the )?tests)",
        "reproduce": r"riproduci (?:prima )?(?:il bug|il problema)|reproduce (?:the )?(?:bug|issue)",
    },
    "report": {
        "raw": r"dati (?:grezzi|originali)|raw data|underlying data",
        "changes": r"solo (?:le )?(?:differenze|novità)|only (?:the )?changes",
    },
    "files": {"zip": "zip", "csv": "csv", "xlsx": "excel|xlsx"},
}
# A conditional preference must not leak into unrelated work.
_TASKS = {
    "reports": r"report[s]?|resocont[oi]",
    "code": r"code|codice|bug[s]?|patch|fix|pull request|implementa|correggi",
    "comparisons": r"confront[iao]|comparisons?|compare|paragon[ia]",
    "exports": r"export[s]?|esport[ai]|esportazion[ei]",
    "summaries": r"riassunt[io]|riassumi|summar(?:y|ies|ize)",
}
_CONDITION = re.compile(
    r"\b(?:quando |per (?:i |le |gli |il |ogni )?|nei |nelle |sui |when |for (?:the |all )?|in (?:the |all )?)"
    r"(?:(?:fai|scrivi|prepari|you|write|writing|preparing|making|un|una|del|a) )*"
    r"(?P<subject>" + "|".join(_TASKS.values()) + r")\b"
)
_EXPLICIT = re.compile(
    r"\b(preferisco|preferirei|sempre|di solito|d'ora in poi|da ora in poi|"
    r"ricordati|ti ho (già )?detto|avevo chiesto|di default|i prefer|always|"
    r"from now on|remember to|by default|i told you|every time)\b|^(?:no[,!]|no emoji|niente |non (?:mettere|usare|voglio) emoji|never use )"
)
_REQUEST = re.compile(
    r"^(?:per favore |please )?(?:rispondi(?:mi)?|scrivi(?:mi)?|fammi|usa|sii|"
    r"vorrei|voglio|mandami|dammi|includi|esegui|lancia|fai|testa|riproduci|run |reproduce |più |answer|reply|write|give me|"
    r"keep it|use|make it|include|be |send me|shorter|non (?:usare|mettere|voglio)|no |senza )"
)
SKIP = re.compile(
    r"\b(oggi|stavolta|questa volta|solo per|per ora|per questo|per questa|adesso|"
    r"non memorizzare|non salvare|non ricordare|senza memorizzarlo|questa chat|questa sessione|"
    r"do not (?:store|remember|save)|don't (?:store|remember|save)|off the record|this chat|this session|"
    r"today|for now|this time|this one|this report|just once|translate|traduci|"
    r"esempio|example|dice|said|citazione|quoted|password|token|secret|api key)\b"
    r"|[<>@{}\[\]\"“”«»\u0060/]|https?:|\n|\?|(?:^|\s)'[^']+'"
)
_NEGATION = re.compile(r"\b(non|senza|no|never|avoid|without|don't|not|niente)\b")


@dataclass(frozen=True)
class Observation:
    slot: str
    choice: str
    explicit: bool = False
    task: str = ""


def preference_slot(name, task):
    if task and task not in _TASKS:
        raise ValueError("Unknown task type")
    return f"{task}.{name}" if task else name


def options_for(key):
    task, _, slot = key.rpartition(".")
    return OPTIONS.get(slot, {}) if not task or task in _TASKS else {}


def relevant_defaults(defaults, text):
    # General choices first, more specific ones take priority for this turn.
    result = {k: v for k, v in defaults.items() if "." not in k}
    for key, value in defaults.items():
        task, _, slot = key.rpartition(".")
        if task and re.search(r"\b(?:" + _TASKS[task] + r")\b", text, re.IGNORECASE):
            result[slot] = value
    # Do not place an old choice in the system prompt against a conflicting
    # current request, even when it is a one-off or not yet corroborated.
    for slot in tuple(result):
        if any(
            value != result[slot]
            and re.search(r"\b(?:" + pattern + r")\b", text, re.IGNORECASE)
            for value, pattern in _RULES[slot].items()
        ):
            del result[slot]
    return result


def classify(text: str) -> list[Observation]:
    """Clear corrections take effect immediately. Ordinary requests need corroboration."""
    text = text.strip().casefold().replace("’", "'")
    if len(text) > 400 or SKIP.search(text):
        return []
    task = ""
    conditions = list(_CONDITION.finditer(text))
    if len(conditions) > 1:
        return []
    if conditions:
        match = conditions[0]
        task = next(
            k
            for k, pattern in _TASKS.items()
            if re.fullmatch(pattern, match["subject"])
        )
        text = (text[: match.start()] + text[match.end() :]).strip(" ,")
    elif re.search(
        r"\b(?:quando|ogni volta che|when|whenever|only if|solo se)\b", text
    ):
        return []
    if not (
        _REQUEST.match(text)
        or re.match(
            r"^(?:preferisco|preferirei|di solito|d'ora in poi|da ora in poi|ricordati|"
            r"ti ho (già )?detto|avevo chiesto|di default|i prefer|i always want|always|"
            r"from now on|remember to|by default|i told you|every time|no[,!]|niente |never use )",
            text,
        )
    ):
        return []
    strong = bool(_EXPLICIT.search(text)) or bool(task and _REQUEST.match(text))
    text = re.sub(r"^no[,!] *", "", text)
    found = []
    for slot, choices in _RULES.items():
        matches = []
        for value, pattern in choices.items():
            for match in re.finditer(r"\b(?:" + pattern + r")\b", text):
                if slot == "language" and re.match(
                    r"\s+(?:food|cuisine|music|wine|movies|class|lessons|restaurant)\b",
                    text[match.end() :],
                ):
                    continue
                clause = re.split(
                    r"[,.;!]|\b(?:ma|but|instead|invece)\b", text[: match.start()]
                )[-1]
                if not _NEGATION.search(clause):
                    matches.append(value)
                    break
        if len(matches) == 1:
            found.append(Observation(slot, matches[0], strong, task))
    return found


APPROVAL = re.compile(
    r"(?:(?:perfetto|bene|ok|ottimo|perfect|great)[,!]? )?"
    r"(?:fai sempre così|usa sempre questo formato|mantieni questo formato|"
    r"continua con questo formato|always use this format|keep this format|"
    r"use this format from now on)"
)


def approved_layout(answer: str):
    # The user's explicit confirmation refers to the previous, successful, visible
    # answer in this exact conversation. Extract structure only, never its words.
    answer = answer[:16384]
    if "\u0060\u0060\u0060" in answer or "~~~" in answer:
        return []
    table = re.search(r"(?m)^\s*\|? *:?-{3,}:? *(?:\| *:?-{3,}:? *)+\|? *$", answer)
    bullets = len(re.findall(r"(?m)^ {0,3}[-*+] +\S", answer)) >= 2
    if bool(table) == bullets:
        return []
    return [Observation("layout", "table" if table else "bullets", True)]
