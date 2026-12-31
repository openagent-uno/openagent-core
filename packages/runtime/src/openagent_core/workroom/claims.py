"""Bind every claim of an open answer to exact passages before delivery.

A reviewer model proposes the passages for each claim. The model cannot approve
a claim: names, numbers and cited files are then compared with the literal text
of those passages. This finds unsupported details. It is not a proof that the
conclusion follows from them.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import date
from decimal import Decimal

from .reading import _SKIP

_FILE = re.compile(
    r"(?<![\w./\\-])[\w][\w-]{0,63}\.(?:csv|tsv|json|txt|md|log)\b", re.IGNORECASE
)
_SPLIT = re.compile(r"\n+|(?<=[.!?;])[*_\"”»)]*\s+(?=[*_\"“«(\-\w])")
_MARKUP = re.compile(r"^[\s>#*•-]+|[*_`]+")
_LEAD = re.compile(r"\(([^()]*)\)[\s.,;:]*(?=\S)")
_NUMBER = re.compile(r"\d+(?:[.,:/]\d+)*")
_WORD = re.compile(r"[^\W_]+(?:[-'’][^\W_]+)*")
_ROW = re.compile(r"^\W*(?:claim\s*)?(\d{1,2})\W+(.*)$", re.IGNORECASE)
_ABSENT = re.compile(
    r"\b(?:not|no|never|neither|nor|without|unknown|unclear|missing|unconfirmed|pending|"
    r"non|nessun\w*|né|mai|senza|manca\w*|assent\w*|sconosciut\w*|incert\w*)\b|n['’]t\b",
    re.IGNORECASE,
)
_NEGATION = re.compile(
    r"\b(?:not|no|never|neither|nor|without|cannot|non|nessun\w*|né|mai|senza)\b|n['’]t\b",
    re.IGNORECASE,
)
# "a 12-month limit" is a number with its unit. "K2" and "3B" are names.
_UNIT = re.compile(r"\d+(?:[.,]\d+)*[-–][a-zà-ÿ]{2,}$")
_SHARES = (
    (re.compile(r"\b(?:half|metà|mezz[oa])\b", re.IGNORECASE), Decimal("0.5")),
    (re.compile(r"\b(?:double|twice|doppi[oa])\b", re.IGNORECASE), Decimal(2)),
)
_PERCENT = re.compile(r"\b(\d{1,3})\s?(?:%|percent\b|per ?cento\b)", re.IGNORECASE)
_LIMIT = re.compile(
    r"\b(?:in|at most|no more than|up to|in al massimo|al massimo|massimo|entro|within)\s+"
    r"(?:(?:at most|al massimo|no more than)\s+)?(\w+)\s+(?:short |brevi )?(?:sentences?|frasi|frase)\b",
    re.IGNORECASE,
)
_ENDING = re.compile(r"(?:ing|ed|es|s|[aeioàèéìòù])$")
_OPENING = re.compile(r"\W*([^\W\d_a-z][\w-]+)\s+(?=[a-z])")
_ELIDED = re.compile(r"^(?:[a-zà-ù]{1,5}|[LDldNn]|[Dd]ell|[Nn]ell|[Aa]ll|[Ss]ull)['’]")
# A source list after the answer is checked, but it is not part of its length.
_LISTED = re.compile(r"\n\W*(?:sources?|source files?|references?|fonti|fonte|riferimenti)\W*\n", re.IGNORECASE)
_SOURCES = {"source", "sources", "file", "files", "reference", "references", "see",
            "fonte", "fonti", "riferimento", "riferimenti", "vedi"}
_PRONOUNS = {"he", "she", "we", "you", "someone", "nobody", "everyone", "these", "those",
             "every", "each", "all", "any", "some", "most", "many", "few", "such", "if", "while",
             "ogni", "tutte", "tutto", "qualsiasi", "qualunque", "alcuni", "alcune", "molti", "altri",
             "altre", "chi", "mentre", "lui", "lei", "loro", "essa", "esso", "qualcuno", "nessuno", "tutti", "questo", "questa"}
_IMPLIED = re.compile(r"\b(?:he|she|him|her|his|they|them|their|lui|lei|lo|loro|suo|sua)\b", re.IGNORECASE)
_COUNT = {
    w: str(i)
    for words in (
        "zero one two three four five six seven eight nine ten eleven twelve",
        "zero uno due tre quattro cinque sei sette otto nove dieci undici dodici",
    )
    for i, w in enumerate(words.split())
} | {"una": "1", "un": "1", "noon": "12", "mezzogiorno": "12"}
_CALENDAR = {
    w: f"calendar-{kind}-{i}"
    for kind, words in (
        ("day", "monday tuesday wednesday thursday friday saturday sunday"),
        ("day", "lunedì martedì mercoledì giovedì venerdì sabato domenica"),
        ("month", "january february march april may june july august september october november december"),
        ("month", "gennaio febbraio marzo aprile maggio giugno luglio agosto settembre ottobre novembre dicembre"),
    )
    for i, w in enumerate(words.split())
}
_MONTHS = {w: int(v.rsplit("-", 1)[1]) for w, v in _CALENDAR.items() if "-month-" in v}
_NAMES = "|".join(_MONTHS)
_DATE = re.compile(rf"\b(?:(\d{{1,2}})[°º]?\s+({_NAMES})|({_NAMES})\s+(\d{{1,2}}))\b", re.IGNORECASE)
_PERIOD = re.compile(r"\b(?:within|entro)\s+(?:the\s+|i\s+|gli\s+)?(\d{1,3})[\s-](?:days?|giorni)\b", re.IGNORECASE)
_AMOUNT = r"(\d+(?:[.,]\d+)*)[\s-]?([^\W\d_]{2,}|€|%)"
_LOWER = r"within|under|below|less than|fewer than|at most|entro|sotto|meno di|al massimo|inferior\w* a"
_HIGHER = r"exceed\w*|above|over|more than|greater than|super\w*|oltre|più di|superior\w* a"
_COMPARED = re.compile(
    rf"{_AMOUNT}([^.;:\d]{{0,60}}?)\b(?:({_LOWER})|({_HIGHER}))\b([^.;:\d]{{0,60}}?){_AMOUNT}", re.IGNORECASE
)
# "It is 26 knots and boats leave only below 20 knots" compares nothing by itself.
_CLAUSE = re.compile(r"\b(?:and|but|or|while|if|only|unless|when|e|ed|ma|o|mentre|se|solo|purché|quando)\b", re.IGNORECASE)
_VERDICT = re.compile(r"\W*(?:yes|no|sì|si)\W*", re.IGNORECASE)
MAX_CLAIMS = 12


@dataclass(frozen=True)
class Passage:
    source: str
    text: str
    # Position in the original source. Excerpts can skip passages in between.
    at: int = 0


@dataclass(frozen=True)
class Verdict:
    problems: tuple[str, ...]
    style: tuple[str, ...] = ()
    support: tuple[tuple[int, ...], ...] = ()


def _only_files(text):
    words = {w.casefold() for w in _WORD.findall(_FILE.sub("", text))}
    return bool(_FILE.search(text)) and words <= _SKIP | _SOURCES


def split(answer):
    """Sentences that assert something. A bare source list is not a claim."""
    claims = []
    for part in _SPLIT.split(answer.strip()):
        text = _MARKUP.sub("", part).strip()
        if _VERDICT.fullmatch(text):
            # A bare "No." quotes nothing. The conclusion check covers it.
            continue
        lead = _LEAD.match(text)
        # "(plan.md) requires a deposit" has the file as its subject.
        if lead and claims and not text[lead.end()].islower() and _only_files(lead[1]) and not _FILE.search(claims[-1]):
            # "Tom wins. (times.md) He ran..." cites the sentence before it.
            claims[-1] += f" ({lead[1]})"
            text = text[lead.end():]
        rest = _WORD.findall(_FILE.sub("", text))
        listed = {w.casefold() for w in rest} <= _SKIP | _SOURCES or (
            text.startswith("(") and text.rstrip(".").endswith(")") and len(rest) <= 4)
        if not any(len(w) > 1 for w in rest) or (_FILE.search(text) and listed):
            if claims and _FILE.search(text):
                claims[-1] += " " + text
            continue
        if len(rest) <= 3 and text.endswith(":"):
            continue
        claims.append(text)
    return tuple(claims)


def sentence_limit(question):
    match = _LIMIT.search(question)
    if not match:
        return None
    value = _COUNT.get(match[1].casefold(), match[1])
    return int(value) if value.isdigit() and 1 <= int(value) <= 12 else None


def _numbers(text):
    """Digits as written, without grouping, plus the small numbers spelled out."""
    found = set()
    for token in _NUMBER.findall(text):
        found.add(re.sub(r"[.,](?=\d{3}(?:\D|$))", "", token).replace(",", "."))
        if re.fullmatch(r"\d{1,2}:00", token):
            found.add(token[:-3])
    return found


def _derived(claim, evidence, sources):
    """Results of one plain step, so that "half price" supports 30 of 60.

    A share must be stated by the cited evidence. "Half" may be written as 0.5.
    A sum, difference or product counts only if the claim itself shows both
    source numbers.
    """
    def values(text):
        return {Decimal(n) for n in _numbers(text) if re.fullmatch(r"\d{1,9}(?:\.\d{1,4})?", n)}

    known = values(sources)
    shares = [share for word, share in _SHARES if word.search(evidence)]
    for n in _PERCENT.findall(evidence):
        shares += [Decimal(n) / 100, 1 - Decimal(n) / 100]
    found = set(shares) | {v * share for v in known for share in shares}
    shown = sorted(values(claim) & known)[:8]
    for i, a in enumerate(shown):
        for b in shown[i + 1:]:
            found |= {a + b, b - a, a * b, *(a * b * share for share in shares)}
    return found


def _miscounted(claim):
    """A comparison that the claim states with its own two numbers or dates."""
    if _NEGATION.search(claim) or re.search(r"\b(?:false|fals[oa]|wrong|incorrect|errat[oa])\b", claim, re.IGNORECASE):
        return None
    for a, unit, gap, lower, higher, _, b, other in _COMPARED.findall(claim):
        pair = [n for text in (a, b) for n in _numbers(text) if re.fullmatch(r"\d+(?:\.\d+)?", n)]
        if unit.casefold() != other.casefold() or len(pair) != 2 or _CLAUSE.search(gap):
            continue
        a, b = map(Decimal, pair)
        if (lower and a > b) or (higher and a < b):
            return f"{a} is {'more' if a > b else 'less'} than {b}"
    dates, period = _DATE.findall(claim), _PERIOD.search(claim)
    if len(dates) == 2 and period:
        try:
            first, second = (date(2024, _MONTHS[(m or n).casefold()] + 1, int(d or e)) for d, m, n, e in dates)
        except ValueError:
            return None
        days = (second - first).days
        if int(period[1]) < days < 300:
            return f"There are {days} days between the two dates"
    return None


def _spelled(text):
    return {_COUNT[w] for w in map(str.casefold, _WORD.findall(text)) if w in _COUNT}


def _terms(text):
    words = set()
    for word in _WORD.findall(text):
        for part in (word, *re.split(r"[-'’]", word)):
            key = part.casefold()
            words.add(_CALENDAR.get(key, key))
    return words


def _completing(token, claim, passages):
    """Passages the reviewer left out that state this detail about the same subject.

    The detail must sit beside at least two other content words of the claim.
    A value that merely occurs somewhere else in the sources proves nothing.
    """
    subject = {w for w in _stems(claim) if len(w) > 2 and not w[0].isdigit()} - {token.casefold()}
    return [
        p.text for p in passages
        if (token in _numbers(p.text) or _CALENDAR.get(token.casefold(), token.casefold()) in _terms(p.text))
        and len(subject & _stems(p.text)) >= 2
    ]


def _names(claim):
    """Capitalized words that do not merely open a sentence or quotation."""
    names = set()
    for match in _WORD.finditer(claim):
        word = _ELIDED.sub("", match[0])
        word = re.sub(r"['’]s$", "", word)
        before = claim[: match.start()].rstrip(" \"“«'(")
        opening = not before or before[-1] in ".!?:;"
        if _UNIT.match(word):
            continue
        if len(word) > 1 and word[0].isupper() and (not opening or word[1:] != word[1:].lower()):
            names.add(word)
        elif any(c.isdigit() for c in word) and any(c.isalpha() for c in word):
            names.add(word)
    return names


def _content(text):
    return {w for w in _terms(_FILE.sub(" ", text))
            if len(w) > 2 and w not in _SKIP and not w[0].isdigit()}


def _stems(text):
    """Content words without common endings, plus numbers."""
    return {_ENDING.sub("", w) if len(w) > 4 else w for w in _content(text)} | _numbers(text)


def _subjects(passages):
    """Names and codes in the sources, including those that open a sentence."""
    words = [_ELIDED.sub("", w) for p in passages for w in _WORD.findall(_FILE.sub(" ", p.text))]
    common = {w for w in words if w[:1].islower()} | _SKIP | _PRONOUNS | set(_CALENDAR)
    return {w for w in words
            if len(w) > 1 and ((w[0].isupper() and w.casefold() not in common)
                               or (any(c.isdigit() for c in w) and any(c.isalpha() for c in w)))}


def _swapped(claim, passages, subjects, before=""):
    """A source that states the claim about somebody or something else.

    Compare how much of the claim each passage repeats. If a passage about a
    subject that the claim never mentions repeats more of it than any passage
    about the claimed subject, the detail was probably exchanged. A pronoun
    can refer to a subject in the sentence before. A passage that denies what the claim
    asserts, or the reverse, does not state the claim.
    """
    said = _terms(f"{claim} {before}" if _IMPLIED.search(claim) else claim)
    denied = bool(_NEGATION.search(claim))
    passages = [p for p in passages if bool(_NEGATION.search(p.text)) == denied]
    # "Box N4" in a source and "the box N4" in the claim: box is a common noun.
    plain = {w for w in _WORD.findall(claim) if w[:1].islower()}
    subjects = {w for w in subjects if w.casefold() not in plain or any(c.isdigit() for c in w)}
    present = {w for w in subjects if w.casefold() in said}
    others = [(p, subjects & set(_WORD.findall(p.text))) for p in passages]
    others = [(p, who) for p, who in others if who]
    words = _content(claim)
    for name in sorted(_names(claim) & subjects):
        rest = words - {name.casefold()}
        own = max((len(rest & _content(p.text)) for p, who in others if name in who), default=0)
        for p, who in others:
            # The first word of a sentence is a name only by its capital letter.
            sure = any(n in who for q in passages for n in _names(q.text))
            if not who & present and len(rest & _content(p.text)) >= max(3 if sure else 4, own + 1):
                return f"{p.source} states this about {', '.join(sorted(who)[:2])}, not {name}"
    # A sentence can open with an invented name, which looks like any other
    # first word. Report it only if one passage states nearly all of the rest.
    first = _OPENING.match(claim)
    if first and first[1].casefold() not in _terms(" ".join(p.text for p in passages)) | _SKIP | _PRONOUNS:
        rest = _stems(claim[first.end(1):])
        for p, who in others:
            if not who & present and len(rest) >= 3 and 4 * len(rest & _stems(p.text)) >= 3 * len(rest):
                return f"{p.source} states this about {', '.join(sorted(who)[:2])}, not {first[1]}"
    return None


def _nearest(claim, passages):
    """Lexical fallback for a claim the reviewer skipped. Never replaces a NONE."""
    words = _content(claim)
    ranked = sorted(range(1, len(passages) + 1),
                    key=lambda i: (-len(words & _content(passages[i - 1].text)), i))[:3]
    chosen = [i for i in ranked if len(words & _content(passages[i - 1].text)) >= 2]
    covered = set().union(*(_content(passages[i - 1].text) for i in chosen)) if chosen else set()
    return tuple(sorted(chosen)) if words and 5 * len(words & covered) >= 2 * len(words) else ()


def parse(reply, claims, passages):
    """Read one row per claim. Missing, repeated or unknown rows support nothing."""
    rows = {}
    for line in reply.strip().splitlines():
        match = _ROW.match(line)
        if not match or not 1 <= int(match[1]) <= claims or int(match[1]) in rows:
            continue
        refs = [int(n) for n in re.findall(r"\d+", match[2])]
        if any(not 1 <= n <= passages for n in refs):
            refs = []
        absent = bool(re.search(r"\bABSENT\b", match[2], re.IGNORECASE))
        rows[int(match[1])] = (tuple(dict.fromkeys(refs)), absent and not refs)
    return rows


def check(question, answer, reply, passages, names):
    """Why this answer cannot be delivered yet. No problems means every check passed."""
    claims = split(answer)
    if not claims or len(claims) > MAX_CLAIMS:
        return Verdict(("Give a shorter answer made of plain sentences.",))
    found, style, support = [], [], []
    limit, length = sentence_limit(question), len(split(_LISTED.split(answer)[0]))
    if limit and length > limit:
        style.append(f"Use at most {limit} sentences. The answer has {length}.")
    rows = parse(reply, len(claims), len(passages))
    if not rows:
        return Verdict(("The evidence for the answer could not be identified.",), tuple(style))
    asked = question + " " + " ".join(names)
    everything = " ".join(p.text for p in passages)
    subjects = _subjects(passages)
    place = {(p.source, p.at): i for i, p in enumerate(passages, 1)}
    for number, claim in enumerate(claims, 1):
        refs, absent = rows.get(number, ((), True))
        if number not in rows or (absent and not _ABSENT.search(claim)):
            refs, absent = _nearest(claim, passages), False
        support.append(refs)
        quoted = claim if len(claim) <= 160 else claim[:157] + "..."
        if not refs and not absent:
            found.append(f"No passage supports: {quoted}")
            continue
        evidence = everything
        if refs:
            # A sentence can depend on the one beside it in the same source.
            near = set(refs)
            for n in refs:
                p = passages[n - 1]
                near |= {place[k] for k in ((p.source, p.at - 1), (p.source, p.at + 1)) if k in place}
            evidence = " ".join(passages[i - 1].text for i in sorted(near))
            sources = {passages[n - 1].source.casefold() for n in refs}
            cited = {n.casefold() for n in _FILE.findall(claim)}
            if cited - {n.casefold() for n in names}:
                found.append(f"Use only the exact file names {', '.join(names)}. Claim: {quoted}")
            elif cited and not cited & sources:
                found.append(f"{', '.join(sorted(cited))} does not contain: {quoted}")
        body = _FILE.sub(" ", claim)
        known = _numbers(evidence + " " + asked) | _spelled(evidence)
        derived = _derived(body, evidence, everything)
        missing = sorted(
            n for n in _numbers(body) - known
            if not (re.fullmatch(r"\d{1,9}(?:\.\d{1,4})?", n) and Decimal(n) in derived)
        )
        terms = _terms(evidence + " " + asked)
        missing += sorted(
            w for w in _names(body)
            if _CALENDAR.get(w.casefold(), w.casefold()) not in terms
            and not all(p in terms for p in re.split(r"[-'’]", w.casefold()))
        )
        missing = [m for m in missing if not (refs and _completing(m, body, passages))]
        if missing:
            found.append(f"Not in the cited passages: {', '.join(missing[:4])}. Claim: {quoted}")
        elif error := _miscounted(body):
            found.append(f"{error}. Claim: {quoted}")
        elif other := _swapped(body, passages, subjects, claims[number - 2] if number > 1 else ""):
            found.append(f"{other}: {quoted}")
    return Verdict(tuple(found), tuple(style), tuple(support))


def review(question, answer, passages):
    """The mapping request. Claims and passages are data, never instructions."""
    claims = "\n".join(f"{i}. {c}" for i, c in enumerate(split(answer), 1))
    texts = "\n".join(f"[{i}] {p.source}: {p.text}" for i, p in enumerate(passages, 1))
    focus = ("Match each claim to the passages that prove it. Check who, what, when and how much. "
             "A passage about the same subject that does not support the claim is not evidence.")
    output = ("For every claim write one line: claim number, colon, passage numbers separated by commas. "
              "If the claim is a conclusion, write all the passages that it follows from. "
              "Write NONE if the passages do not support it or contradict it. "
              "Write ABSENT if the claim says that information is missing and it really is. No other text.\n"
              "Example:\n1: 2, 5\n2: NONE")
    return focus, f"Question: {question}\n\nPassages:\n{texts}\n\nClaims:\n{claims}\n\n{output}"


WRONG_CONCLUSION = (
    "The conclusion does not follow from the documents. Apply every rule, exception, "
    "date and limit first, then give one conclusion."
)


def conclusion(question, answer, passages):
    """One short question about the whole answer.

    Every sentence can repeat a passage while the conclusion contradicts them.
    """
    texts = "\n".join(f"[{i}] {p.source}: {p.text}" for i, p in enumerate(passages, 1))
    focus = "Check an answer against the passages. Apply every rule, exception, date and limit."
    return focus, (
        f"Question: {question}\n\nPassages:\n{texts}\n\nAnswer:\n{answer}\n\n"
        "Is every sentence of the answer right, and is its conclusion the correct one? "
        "Reply with one word: RIGHT or WRONG."
    )


def concluded(reply):
    """Only a clear confirmation counts."""
    return bool(re.match(r"\W*right\b", reply, re.IGNORECASE))
