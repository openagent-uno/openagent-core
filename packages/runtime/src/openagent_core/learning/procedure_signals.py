"""Compile private instructions into ordered, non-executable checklist entries."""

from __future__ import annotations

import re
from dataclasses import dataclass

from .preference_signals import SKIP

# Topic matches select one checklist. No text from an example, a model or a
# tool result becomes a step, even if it looks like an instruction.
TOPICS = {
    "reports": r"reports?|resocont[oi]",
    "code": r"codice|code|patch|pull requests?|modifiche al codice|code changes",
    "bugs": r"bugs?|malfunzionament[oi]|error[ei]|errors?",
    "comparisons": r"confront[io]|comparisons?|compare|confronta",
    "exports": r"esportazion[ei]|exports?|esporta",
    "summaries": r"riassunt[io]|riassumi|summari(?:es|ze)|summary",
    "meetings": r"riunion[ei]|meetings?",
    "support": r"tickets?|assistenza|support",
    "invoices": r"fattur[ae]|invoices?",
    "research": r"ricerc(?:a|he)|research",
    "reviews": r"revision[ei]|reviews?",
}

# A qualifier is a bounded variant, never a project name taken from prose.
VARIANTS = {
    "reports": {
        "sales": r"vendite|sales",
        "marketing": r"marketing",
        "weekly": r"settimanale|settimanali|weekly|del lunedì",
        "monthly": r"mensile|mensili|monthly",
    },
    "support": {
        "premium": r"(?:per (?:i )?clienti |clienti )?premium|for premium customers"
    },
}


def base_task(key):
    return key.partition(":")[0]


def valid_task(key):
    if type(key) is not str:
        return False
    task, sep, variant = key.partition(":")
    return task in TOPICS and (not sep or variant in VARIANTS.get(task, {}))


def qualified(task, text):
    """No match means the general method. Conflicting variants have no winner."""
    matches = [
        name
        for name, pattern in VARIANTS.get(task, {}).items()
        if re.search(rf"\b(?:{pattern})\b", text)
    ]
    if len(matches) > 1:
        return None
    return task + ":" + matches[0] if matches else task


def ambiguous_variant(text):
    matches = {m.lastgroup for m in _TOPIC.finditer(text)}
    return len(matches) == 1 and qualified(next(iter(matches)), text) is None


def named_task(text):
    """Resolve a complete control argument. Never discard unknown words."""
    if valid_task(text):
        return text
    text = _canonical_topic(text)
    match = _TOPIC.match(text)
    if match:
        task, rest = _suffix(match.lastgroup, text[match.end() :])
        if not rest:
            return task
    return ""


def _canonical_topic(text):
    for task, variants in VARIANTS.items():
        for variant in variants:
            text = re.sub(rf"\b{variant} ({TOPICS[task]})\b", rf"\1 {variant}", text)
    return text


def _suffix(task, rest):
    for variant, pattern in VARIANTS.get(task, {}).items():
        match = re.match(rf" (?:di |delle |sulle |for )?(?:{pattern})\b", rest)
        if match:
            return f"{task}:{variant}", rest[match.end() :]
    return task, rest


# English for the model and English controls, Italian for Italian controls.
# A complete clause must match. Dropping an unknown qualifier or a condition
# would change what the user asked to repeat.
STEPS = {
    "search": (
        "Find relevant sources",
        "Cerca le fonti pertinenti",
        r"cerca (?:le )?(?:fonti|informazioni|i dati)|(?:find|search for) (?:the )?sources",
    ),
    "read": (
        "Read the original sources",
        "Leggi le fonti originali",
        r"(?:leggi|consulta) (?:le )?(?:fonti|fonti originali|i documenti)|read (?:the )?(?:original )?(?:sources|documents)",
    ),
    "collect": (
        "Gather the underlying data",
        "Raccogli i dati di partenza",
        r"raccogli (?:i )?dati(?: di partenza)?|(?:collect|gather) (?:the )?(?:raw )?data",
    ),
    "clarify": (
        "If data is missing, stop and ask for clarification",
        "Se mancano dati, fermati e chiedi chiarimenti",
        r"se mancano (?:(?:i )?dati|informazioni) (?:chiedimi|chiedi chiarimenti|fermati|richiedile|chiedile)|if data is missing (?:ask(?: me)?|stop|ask for clarification)",
    ),
    "deduplicate": (
        "Remove duplicates from the analysis",
        "Escludi i duplicati dall'analisi",
        r"(?:rimuovi|elimina|escludi) (?:i )?duplicati|deduplicate(?: the data)?|remove duplicates",
    ),
    "verify": (
        "Cross-check the evidence",
        "Verifica le fonti e i dati",
        r"(?:controlla|verifica|valida) (?:i dati|le fonti|i risultati|il risultato|i numeri)|(?:check|verify|validate) (?:the )?(?:sources|data|results|numbers)",
    ),
    "totals": (
        "Recalculate and check the totals",
        "Ricalcola e verifica i totali",
        r"(?:calcola|verifica|controlla|ricalcola) (?:i )?totali|(?:check|calculate|recalculate) (?:the )?totals",
    ),
    "compare": (
        "Compare like-for-like inputs",
        "Confronta dati omogenei",
        r"confronta(?:li|le| i dati| le opzioni| i risultati)?|compare(?: (?:the )?(?:data|results|options|them))?",
    ),
    "baseline": (
        "Compare with the preceding period",
        "Confronta con il periodo precedente",
        r"confronta(?:li| i dati)? con (?:il )?periodo precedente|compare (?:it |them )?(?:to|with) (?:the )?previous period",
    ),
    "changes": (
        "Highlight the differences",
        "Evidenzia le differenze",
        r"(?:mostra|evidenzia|indica) (?:le )?(?:differenze|variazioni)|highlight (?:the )?(?:changes|differences)",
    ),
    "reproduce": (
        "Reproduce the issue safely",
        "Riproduci il problema in sicurezza",
        r"riproduci (?:il )?(?:bug|problema|errore)|riproduci l'errore|reproduce (?:the )?(?:bug|issue|error)",
    ),
    "cause": (
        "Identify the root cause",
        "Individua la causa",
        r"(?:cerca|trova|identifica|individua) la causa|(?:identify|find) (?:the )?(?:root )?cause",
    ),
    "history": (
        "Review the authorized conversation history",
        "Consulta lo storico autorizzato della conversazione",
        r"(?:leggi|controlla|verifica|consulta) (?:lo storico|la conversazione(?: precedente)?|i messaggi)|(?:check|review|read) (?:the )?(?:history|conversation|messages)",
    ),
    "unanswered": (
        "Check for a reply after the latest incoming message. If already answered, stop and show the existing reply. If history is unavailable, stop and report uncertainty. Only otherwise continue",
        "Verifica se esiste una risposta dopo l'ultimo messaggio ricevuto. Se presente, fermati e mostrala. Se manca lo storico, fermati e segnala l'incertezza. Altrimenti continua",
        r"(?:verifica|controlla) se (?:(?:ho|abbiamo|hai) già risposto|il cliente ha già ricevuto (?:una )?risposta)|(?:check|verify) (?:if|whether) (?:i|we|you) (?:have )?already replied|se (?:ho|abbiamo|hai) già risposto (?:fermati|mostra la risposta e fermati)|if already answered stop",
    ),
    "payments": (
        "Review authorized payment history only if permitted. If access is missing, stop and report it",
        "Consulta solo lo storico dei pagamenti autorizzato. Se manca l'accesso, fermati e segnalalo",
        r"(?:verifica|controlla|consulta) (?:anche )?lo storico dei pagamenti|(?:also )?(?:check|review) (?:the )?payment history",
    ),
    "status": (
        "Check the current status",
        "Controlla lo stato attuale",
        r"(?:controlla|verifica) lo stato(?: attuale)?|check (?:the )?(?:current )?status",
    ),
    "plan": (
        "Outline a minimal change and its risks",
        "Proponi una modifica minima e i suoi rischi",
        r"proponi (?:un piano|una soluzione)|prepara un piano|propose a (?:plan|solution)",
    ),
    "fix": (
        "Prepare a minimal fix within the authorized scope",
        "Prepara una correzione minima nei limiti autorizzati",
        r"correggilo|correggi (?:il bug|il problema)|applica la correzione|fix (?:it|the bug|the issue)",
    ),
    "confirm": (
        "Stop and ask the user for confirmation before proceeding",
        "Fermati e chiedi conferma prima di proseguire",
        r"chiedi(?:mi)? conferma|attendi (?:la conferma|l'approvazione)(?: prima di inviarla)?|ask (?:me )?for confirmation|wait for approval(?: before sending)?",
    ),
    "review": (
        "Review the relevant changes",
        "Esamina le modifiche",
        r"(?:leggi|controlla|verifica|esamina) (?:il diff|le modifiche|il codice)|review (?:the )?(?:code|diff|changes)",
    ),
    "test": (
        "Run relevant authorized tests",
        "Esegui i test pertinenti e autorizzati",
        r"(?:(?:esegui|lancia|fai) i test|testa(?: bene)?|run (?:the )?tests)",
    ),
    "stop_failed": (
        "If tests fail, stop and report failures",
        "Se i test falliscono, fermati e segnala gli errori",
        r"se (?:i test falliscono|falliscono i test|falliscono) fermati|if (?:the )?(?:tests|they) fail stop",
    ),
    "regressions": (
        "Check for regressions",
        "Controlla le regressioni",
        r"(?:controlla|verifica) (?:le |eventuali )?regressioni|check for regressions",
    ),
    "actions": (
        "List action items",
        "Elenca le attività da svolgere",
        r"elenca (?:le attività|le azioni|i prossimi passi)|list (?:the )?action items",
    ),
    "deadlines": (
        "Identify deadlines",
        "Indica le scadenze",
        r"(?:indica|estrai|elenca) le scadenze|(?:extract|list) (?:the )?deadlines",
    ),
    "summary": (
        "Summarize the findings",
        "Riassumi i risultati",
        r"(?:riassumi|sintetizza)(?: i risultati| tutto)?|summari[sz]e(?: (?:the )?(?:results|findings))?",
    ),
    "table": (
        "Present a table",
        "Presenta una tabella",
        r"(?:usa|prepara|crea|mostra|fai) (?:una |la )?tabella|(?:use|make|show|create) a table",
    ),
    "sources": (
        "Include source references",
        "Includi le fonti",
        r"(?:(?:includi|cita|indica|aggiungi) (?:le )?fonti|(?:cite|include) (?:the )?sources)",
    ),
    "limits": (
        "State gaps and limitations",
        "Indica lacune e limiti",
        r"(?:segnala|indica|elenca) (?:i )?limiti|(?:state|list) (?:the )?limitations",
    ),
    "results": (
        "Report test results and untested areas",
        "Riporta i risultati dei test e le parti non testate",
        r"(?:riporta|mostra|includi) i risultati dei test|(?:include|report) (?:the )?test results",
    ),
    "draft": (
        "Prepare a draft for review only",
        "Prepara una bozza da revisionare",
        r"(?:scrivi|prepara) una bozza|(?:prepare|write) a draft",
    ),
}

_TOPIC = re.compile(
    r"\b(?:" + "|".join(f"(?P<{k}>{v})" for k, v in TOPICS.items()) + r")\b"
)
_HEADER = re.compile(
    r"^(?:per (?:i |le |gli |il |ogni )?|nei |nelle |sui |quando (?:scrivi|prepari|fai|correggi|analizzi|lavori su|ti chiedo(?: di preparare)?) (?:un |una |il |i |le |del )?|"
    r"for (?:the |all |each )?|when (?:you )?(?:writing|preparing|fixing|reviewing|write|prepare|fix|i ask for) (?:a |an |the )?)"
)
_REQUEST = re.compile(
    r"^(?:(?:prepara|fammi|analizza|controlla|verifica|scrivi|correggi|genera|crea|prepare|make|write|check|fix|analyze|create) (?:un |una |il |i |le |la |the |a |an )?)"
)
_ORDER = re.compile(
    r"\s*(?:[,;.]\s*|\s+(?:e |and )?(?:poi|quindi|infine|then|finally)\s+|\s+(?:e|and)\s+)"
)
_PREFIX = re.compile(
    r"^(?:(?:prima|poi|quindi|infine|first|then|finally|sempre|always|e poi|and then) )+"
)
_CORRECTION = re.compile(r"^(?:no[,!] |correzione: |correction: |invece |instead )")
_TEMPORARY = re.compile(
    r"\b(?:una volta|solo ora|solo stavolta|questa volta|just this|once|solo oggi|eccezione|non|senza|never|don't|do not|skip|salta|ignora|ignore)\b"
)


@dataclass(frozen=True)
class Procedure:
    task: str
    steps: tuple[str, ...]

    def __post_init__(self):
        if (
            type(self.task) is not str
            or not valid_task(self.task)
            or type(self.steps) is not tuple
            or not 2 <= len(self.steps) <= 10
            or any(type(s) is not str or s not in STEPS for s in self.steps)
            or len(set(self.steps)) != len(self.steps)
        ):
            raise ValueError("Invalid procedure")
        if "stop_failed" in self.steps and (
            "test" not in self.steps
            or self.steps.index("test") > self.steps.index("stop_failed")
        ):
            raise ValueError("A failed test condition requires earlier tests")

        if "unanswered" in self.steps and (
            base_task(self.task) != "support"
            or "history" not in self.steps
            or self.steps.index("history") > self.steps.index("unanswered")
            or (
                "draft" in self.steps
                and self.steps.index("draft") < self.steps.index("unanswered")
            )
        ):
            raise ValueError(
                "Check authorized history before deciding whether to draft"
            )

    @property
    def conditional(self):
        return bool(
            {"unanswered", "clarify", "stop_failed", "confirm"}.intersection(self.steps)
        )

    def decide(self, facts):
        """Resolve the next safe prefix. Unknown is never equivalent to false."""
        gates = {
            "unanswered": ("answered", False),
            "clarify": ("missing", False),
            "stop_failed": ("tests_passed", True),
            "confirm": ("approved", True),
        }
        for index, step in enumerate(self.steps):
            if step in gates:
                key, required = gates[step]
                if facts.get(key) is not required:
                    reason = key if type(facts.get(key)) is bool else "unknown:" + key
                    return self.steps[: index + 1], reason
        return self.steps, None

    def render(self, italian=False):
        return "\n".join(
            f"{i}. {STEPS[s][int(italian)]}" for i, s in enumerate(self.steps, 1)
        )


def topic(text):
    matches = {m.lastgroup for m in _TOPIC.finditer(text.casefold())}
    return (
        qualified(next(iter(matches)), text.casefold()) if len(matches) == 1 else None
    )


def normalize(text):
    text = text.strip().casefold().replace("’", "'").rstrip(".!")
    # Only a heading and a continuous numbered list are treated as one
    # instruction. Never flatten arbitrary pasted conversation history.
    if "\n" in text and len(text) <= 900:
        lines = text.splitlines()
        if 3 <= len(lines) <= 11 and lines[0].endswith(":"):
            steps = []
            for n, line in enumerate(lines[1:], 1):
                match = re.fullmatch(rf"\s*{n}[.)] +([^\n]+)", line)
                if not match:
                    return text
                steps.append(match[1].rstrip(" .;"))
            return lines[0] + " " + ", ".join(steps)
    return text


def eligible(text):
    return (
        0 < len(text) <= 900
        and not text.startswith("/")
        and not SKIP.search(text)
        and not _TEMPORARY.search(text)
    )


def _step(clause):
    clause = _PREFIX.sub("", clause.strip())
    return next(
        (k for k, (_, _, pattern) in STEPS.items() if re.fullmatch(pattern, clause)),
        None,
    )


def parse(text, previous=None):
    """Return a complete plan and explicitness, or decline the entire example."""
    text = normalize(text)
    if not eligible(text):
        return None
    corrected = bool(_CORRECTION.match(text))
    text = _CORRECTION.sub("", text)
    durable = text.startswith(
        ("d'ora in poi ", "da ora in poi ", "from now on ", "always ")
    )
    text = re.sub(r"^(?:d'ora in poi|da ora in poi|from now on|always),? ", "", text)
    text = _canonical_topic(text)
    header = _HEADER.match(text)
    request = _REQUEST.match(text)
    start = header or request
    match = _TOPIC.match(text, start.end() if start else 0)
    if match:
        task, rest = _suffix(match.lastgroup, text[match.end() :])
        text = rest.lstrip(" :,")
    elif corrected and previous:
        task = previous
    else:
        return None
    # Coalesce the explicit check and its stop branch into a single gate.
    text = re.sub(
        r"\b((?:verifica|controlla) se (?:(?:ho|abbiamo|hai) già risposto|il cliente ha già ricevuto (?:una )?risposta)), "
        r"se (?:ha già ricevuto (?:una )?risposta|(?:ho|abbiamo|hai) già risposto),? fermati\b",
        r"\1",
        text,
    )
    text = re.sub(r"\b(se mancano informazioni), ", r"\1 ", text)
    text = re.sub(
        r"\b(richiedile|chiedile|chiedi chiarimenti|già risposto|ricevuto (?:una )?risposta), altrimenti ",
        r"\1, ",
        text,
    )
    # "Otherwise" is only meaningful after a recognized stop condition.
    text = re.sub(
        r"\b(se (?:ho|abbiamo|hai) già risposto|if already answered), ", r"\1 ", text
    )
    text = re.sub(r"\b(fermati|stop),? (?:altrimenti|otherwise) ", r"\1, ", text)
    # Keep a condition with its response, even with natural punctuation.
    text = re.sub(
        r"\b(se mancano (?:i )?dati|if data is missing|if (?:the )?(?:tests|they) fail|se (?:i test falliscono|falliscono i test|falliscono)), ",
        r"\1 ",
        text,
    )
    text = re.sub(r"\b(prima|poi|quindi|infine|first|then|finally), ", r"\1 ", text)
    explicit = (
        corrected
        or bool(header)
        or durable
        or bool(re.search(r"\b(?:sempre|always)\b", text))
    )
    text = re.sub(r"\b(?:sempre|always) ", "", text)
    text = re.sub(r", (?:e|and) ", ", ", text)
    clauses = _ORDER.split(text)
    if not 2 <= len(clauses) <= 10:
        return None
    steps = tuple(_step(c) for c in clauses)
    if None in steps:
        return None
    try:
        return Procedure(task, steps), explicit
    except ValueError:
        return None


def conversation_plan(task, instructions):
    """Compile separate, literal clauses. No omission of unknown intermediate steps."""
    if not instructions:
        return None
    clauses = []
    for text in instructions:
        if not eligible(text):
            return None
        # A leading task label selects a topic, it isn't itself a step.
        if not clauses:
            heading = _REQUEST.sub("", _canonical_topic(text))
            if named_task(heading) == task:
                continue
        for clause in _ORDER.split(text):
            step = _step(clause)
            if not step:
                return None
            clauses.append(step)
    try:
        return Procedure(task, tuple(clauses))
    except ValueError:
        return None


def variant_edit(text, prior_task):
    """A narrow addition must name a supported variant of the active subject."""
    if not prior_task:
        return None
    task = base_task(prior_task)
    for variant, pattern in VARIANTS.get(task, {}).items():
        m = re.fullmatch(rf"(?:per i |for )?(?:{pattern}),? (.+)", text)
        if m and _step(m[1]):
            return f"{task}:{variant}", _step(m[1])
    return None


def before_output(base, step):
    """Keep earlier checks in order. Never append a check after a deliverable."""
    if step not in {
        "verify",
        "totals",
        "payments",
        "baseline",
        "status",
        "deduplicate",
    }:
        return None
    index = next(
        (
            i
            for i, s in enumerate(base.steps)
            if s in {"draft", "table", "summary", "results", "changes", "confirm"}
        ),
        None,
    )
    if index is None or step in base.steps or len(base.steps) >= 10:
        return None
    return Procedure(base.task, (*base.steps[:index], step, *base.steps[index:]))


def _reference(text):
    """Match common ways to refer to a step by name while editing it."""
    names = {
        "sources": "sources",
        "le fonti": "sources",
        "i risultati dei test": "results",
        "i totali": "totals",
        "il controllo dei totali": "totals",
        "totals": "totals",
        "la tabella": "table",
        "tabella": "table",
        "the table": "table",
        "i test": "test",
        "test": "test",
        "the tests": "test",
        "le scadenze": "deadlines",
        "deadlines": "deadlines",
        "il riepilogo": "summary",
        "the summary": "summary",
        "la verifica": "verify",
    }
    return names.get(text) or _step(text)


def amend(text, base: Procedure):
    """Move or insert one step relative to an exact existing anchor."""
    text = _CORRECTION.sub("", text.strip().casefold().replace("’", "'").rstrip(".!"))
    if not eligible(text):
        return None
    # An explicit addition leaves all existing steps intact.
    append = re.fullmatch(
        r"(?:alla fine |in fondo |inoltre |e poi )?(?:aggiungi|append|add) (?:anche )?(.+?)(?: alla fine| at the end)?",
        text,
    )
    if append and (extra := _reference(append[1])):
        try:
            return Procedure(base.task, (*base.steps, extra))
        except ValueError:
            return None
    match = re.fullmatch(
        r"(?:aggiungi |inserisci |add |insert )?(.+?) (prima di|prima della|prima dei|dopo|before|after) (.+)",
        text,
    )
    if not match:
        return None
    step, position, anchor = match.groups()
    # Accept the infinitive/gerund normally used after a preposition.
    verbs = {
        "preparare": "prepara",
        "verificare": "verifica",
        "raccogliere": "raccogli",
        "eseguire": "esegui",
        "correggere": "correggi",
        "citare": "cita",
        "riassumere": "riassumi",
        "creating": "create",
        "running": "run",
        "checking": "check",
        "summarizing": "summarize",
        "comparing": "compare",
        "verifying": "verify",
        "collecting": "collect",
    }
    verb, sep, rest = anchor.partition(" ")
    anchor = verbs.get(verb, verb) + sep + rest
    step, anchor = _reference(step), _reference(anchor)
    if not step or step == anchor or anchor not in base.steps:
        return None
    steps = list(base.steps)
    if step in steps:
        steps.remove(step)
    steps.insert(steps.index(anchor) + int(position in ("dopo", "after")), step)
    try:
        return Procedure(base.task, tuple(steps))
    except ValueError:
        return None
