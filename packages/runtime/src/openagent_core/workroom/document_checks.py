"""Small, auditable checks for closed document questions.

Only parse complete records in known formats. A missing field is unknown,
never a negative. An unrecognized grammar leaves the decision to the readers.
No model text, filename or sort order supplies a fact.
"""

from __future__ import annotations

import calendar
import re
from dataclasses import dataclass
from datetime import date
from decimal import Decimal


@dataclass(frozen=True)
class Check:
    kind: str
    # None denotes a recognized question without a unique answer.
    answer: str | None
    evidence: str


_WORD = r"[\w-]{1,48}"
_NUM = r"[0-9]{1,12}(?:\.[0-9]{1,6})?"
_SEP = re.compile(r"(?:[.;]\s+|\n+)")
_LABEL = re.compile(rf"({_WORD}):\s*({_WORD}(?:\s*,\s*{_WORD})*)")
_COMMON = re.compile(
    rf"(?:which (?:item|id|code|part|token) is (?:marked )?|quale (?:elemento|codice) è )"
    rf"({_WORD}) (?:in (both|all(?: three| four)?)(?: lists| files| reports)?|"
    r"in (entrambi|tutti)(?: gli elenchi| i file)?)",
    re.IGNORECASE,
)


def _shared(question, texts):
    match = _COMMON.fullmatch(question)
    if not match:
        return None
    label = match[1].casefold()
    count = (match[2] or match[3]).casefold()
    if {"both": 2, "entrambi": 2, "all three": 3, "all four": 4}.get(
        count, len(texts)
    ) != len(texts):
        return None
    sets = []
    for text in texts:
        fields = {}
        seen = set()
        for line in _SEP.split(text.strip().rstrip(".")):
            pair = _LABEL.fullmatch(line.strip())
            if not pair or pair[1].casefold() in fields:
                return None
            values = [v.strip() for v in pair[2].split(",")]
            if seen.intersection(values) or len(values) != len(set(values)):
                return None
            fields[pair[1].casefold()] = set(values)
            seen.update(values)
        if label not in fields:
            return None
        sets.append(fields[label])
    matches = set.intersection(*sets)
    return Check(
        "intersection",
        next(iter(matches)) if len(matches) == 1 else None,
        f"{label} in every source. Shared identifiers: {len(matches)}.",
    )


# Compare units literally except for explicit synonyms. No implicit scale conversions.
_UNITS = {
    "seats": "capacity",
    "guests": "capacity",
    "people": "capacity",
    "posti": "capacity",
    "persone": "capacity",
    "ospiti": "capacity",
    "price": "cost",
    "prezzo": "cost",
    "costo": "cost",
}


def _key(word):
    return _UNITS.get(word.casefold(), word.casefold())


@dataclass(frozen=True)
class Limit:
    key: str
    value: Decimal
    maximum: bool

    def accepts(self, actual):
        return actual <= self.value if self.maximum else actual >= self.value


def _criteria(question):
    match = re.fullmatch(
        rf"(?:choose|select|which {_WORD} has|scegli|seleziona) (?:the |la |il )?"
        rf"(?:(cheapest|most expensive) {_WORD}|(lowest|highest) ({_WORD})|"
        rf"{_WORD} più (economic[oa]|costos[oa])) (.+)",
        question.casefold(),
    )
    if not match:
        return None
    order = _key(match[3] or "cost")
    high = (match[1] or match[2] or match[4]) in (
        "most expensive",
        "highest",
        "costosa",
        "costoso",
    )
    rest = re.sub(r"^(with|con) ", "", match[5])
    limits, features = [], []
    for term in re.split(r" (?:and|e) | (?=for |per )", rest):
        value = re.fullmatch(
            rf"(at least|at most|almeno|al massimo|for|per) ({_NUM}) ({_WORD})", term
        )
        if value:
            key = _key(value[3])
            if value[1] in ("for", "per") and key != "capacity":
                return None
            limits.append(
                Limit(key, Decimal(value[2]), value[1] in ("at most", "al massimo"))
            )
        elif re.fullmatch(rf"(?:(?:a|an|un|una) )?{_WORD}", term):
            features.append(term.split()[-1])
        else:
            return None
    return order, high, limits, features


def _option(text):
    item = re.fullmatch(
        rf"({_WORD})(?::\s+| (?:has |ha )?)(.+)", text.strip().rstrip("."), re.DOTALL
    )
    if not item:
        return None
    values = {}
    for part in re.split(r"[,.;]\s+|\n+", item[2].casefold()):
        a = re.fullmatch(rf"({_NUM}) ({_WORD})", part)
        b = re.fullmatch(rf"({_WORD}):? ({_NUM})", part)
        flag = re.fullmatch(
            rf"({_WORD})[ :]+(available|absent|unavailable|yes|no|disponibile|assente|sì)",
            part,
        )
        if a:
            key, value = _key(a[2]), Decimal(a[1])
        elif b:
            key, value = _key(b[1]), Decimal(b[2])
        elif flag:
            key, value = flag[1], flag[2] in ("available", "yes", "disponibile", "sì")
        elif part.endswith(" only") and re.fullmatch(rf"{_WORD} only", part):
            # An exclusive feature list, not arbitrary negative evidence.
            key, value = "exclusive", part.split()[0]
        else:
            return None
        if key in values:
            return None
        values[key] = value
    return item[1], values


def _rank(question, texts):
    criteria = _criteria(question)
    if not criteria:
        return None
    order, high, limits, features = criteria
    names = set()
    candidates = []
    audit = []
    for text in texts:
        option = _option(text)
        if not option:
            return None
        name, values = option
        if name.casefold() in names:
            return None
        names.add(name.casefold())
        if not all(
            isinstance(values.get(k), Decimal)
            for k in (order, *(c.key for c in limits))
        ):
            return None
        if "exclusive" in values:
            if any(type(v) is bool for v in values.values()):
                return None
            for key in features:
                values[key] = values["exclusive"] == key
        if not all(type(values.get(k)) is bool for k in features):
            return None
        failed = [c.key for c in limits if not c.accepts(values[c.key])]
        failed.extend(k for k in features if not values[k])
        if not failed:
            candidates.append((values[order], name))
        audit.append(
            name
            + (
                ": excluded by " + ", ".join(failed)
                if failed
                else f": eligible, {order} {values[order]}"
            )
        )
    candidates.sort(reverse=high)
    unique = bool(candidates) and (
        len(candidates) == 1 or candidates[0][0] != candidates[1][0]
    )
    return Check("ranking", candidates[0][1] if unique else None, ". ".join(audit))


_MONTHS = {month.casefold(): i for i, month in enumerate(calendar.month_name) if month}
_DAYS = {day.casefold() for day in calendar.day_name}


def _event(text, subject):
    """Read an approval or a nonbinding proposal, never a rescission."""
    stamp = re.fullmatch(
        r"(\d{4}-\d\d-\d\d): (approved|proposed|rejected): ([\w-]+)",
        text,
        re.IGNORECASE,
    )
    if stamp:
        return (
            date.fromisoformat(stamp[1]),
            stamp[3] if stamp[2].casefold() == "approved" else "",
            None,
        )
    event = re.fullmatch(r"On (\w+) (\d{1,2}) (.+)", text, re.IGNORECASE)
    if not event or event[1].casefold() not in _MONTHS:
        return None
    when = date(2000, _MONTHS[event[1].casefold()], int(event[2]))
    body = event[3]
    approved = re.fullmatch(
        r"(?:the \w+ )?approved (?:moving (?:the )?(\w+) to )?(\w+)(?: for (?:the )?(\w+))?(?:, replacing (\w+))?",
        body,
        re.IGNORECASE,
    )
    if approved:
        if any(
            topic and topic.casefold() != subject
            for topic in (approved[1], approved[3])
        ):
            return None
        return when, approved[2], approved[4]
    if re.fullmatch(
        r"(?:a |an )?\w+(?: \w+)? was (?:proposed|suggested)(?: and rejected|\. The (?:proposal|suggestion) was rejected)?",
        body,
        re.IGNORECASE,
    ):
        return when, "", None
    return None


def _latest(question, texts):
    match = re.fullmatch(
        r"which (?:(day|weekday) was (?:finally |last )?approved(?: for (?:the )?(\w+))?|"
        r"(\w+) is the (?:latest|last) approved (?:choice|value|option))",
        question.casefold(),
    )
    if not match:
        return None
    days = (match[1] or match[3]) in ("day", "weekday")
    decisions = {}
    dated = all(re.match(r"\d{4}-", t.strip()) for t in texts)
    if not dated and (
        not days or not all(t.strip().casefold().startswith("on ") for t in texts)
    ):
        return None
    for text in texts:
        try:
            event = _event(text.strip().rstrip("."), match[2])
        except ValueError:
            return None
        if not event:
            return None
        when, value, previous = event
        if not value:
            continue
        if (days and value.casefold() not in _DAYS) or when in decisions:
            return None
        decisions[when] = (value, previous)
    if not decisions or (not dated and max(decisions).month != min(decisions).month):
        return None
    last = None
    for when in sorted(decisions):
        value, previous = decisions[when]
        if previous and (not last or last.casefold() != previous.casefold()):
            return None
        last = value
    return Check(
        "chronology",
        last,
        "Only approved decisions in chronological order: "
        + ", ".join(decisions[d][0] for d in sorted(decisions)),
    )


def _absence(question, texts):
    """Match explicit negative facts. An unmentioned field is not absent."""
    match = re.fullmatch(rf"which {_WORD} lacks (.+)", question.casefold())
    if not match:
        return None
    required = {}
    for term in match[1].split(" and "):
        field = re.fullmatch(
            rf"(?:an? )?(?:(confirmed|assigned|approved) )?({_WORD})", term
        )
        if not field or field[2] in required:
            return None
        required[field[2]] = field[1]
    matches, audit, seen = [], [], set()
    for text in texts:
        subject = re.fullmatch(
            rf"({_WORD}) has (.+)", text.strip().rstrip("."), re.DOTALL | re.IGNORECASE
        )
        if not subject or subject[1].casefold() in seen:
            return None
        name = subject[1]
        seen.add(name.casefold())
        facts = {}
        for clause in _SEP.split(subject[2].casefold()):
            pending = re.fullmatch(
                rf"(?:the |an? )?({_WORD}) (?:has |was )(?:only )?(?:been )?proposed(?: but never (confirmed|approved|assigned))?",
                clause,
            )
            if pending:
                key = pending[1]
                if (
                    key in facts
                    or required.get(key) not in ("confirmed", "approved")
                    or (pending[2] and pending[2] != required[key])
                ):
                    return None
                facts[key] = False
                continue
            for part in re.split(" (?:and|but) ", clause):
                fact = re.fullmatch(
                    rf"(?:there is |has )?(no|an?) (?:(confirmed|approved|assigned) )?({_WORD})",
                    part,
                )
                if not fact:
                    return None
                key = fact[3]
                if (
                    key in facts
                    or key not in required
                    or (fact[2] and fact[2] != required[key])
                ):
                    return None
                facts[key] = fact[1] != "no"
        if facts.keys() != required.keys():
            return None
        present = [key for key, v in facts.items() if v]
        if not present:
            matches.append(name)
        audit.append(
            name
            + (
                ": already has " + ", ".join(present)
                if present
                else ": lacks all requested features"
            )
        )
    return Check("absence", matches[0] if len(matches) == 1 else None, ". ".join(audit))


def derive(question, texts):
    for operation in (_shared, _rank, _latest, _absence):
        check = operation(question, texts)
        if check:
            return check
    return None
