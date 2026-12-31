"""Conservative numeric evidence for simple named alternatives.

Only compare quantities with the same explicit unit. A passing quantity is
never evidence that the option meets the other requirements.
"""

from __future__ import annotations

import re
from dataclasses import dataclass

_CHOOSE = re.compile(r"(?:choose|pick|select|scegli|seleziona)\b", re.IGNORECASE)
_EXCEPT = re.compile(
    r"\b(?:not|except|without|ineligible|unsuitable|fail\w*|least|fewest|below|under|"
    r"non|senza|eccetto|esclus\w*|meno|inferior\w*)\b",
    re.IGNORECASE,
)
_LIMIT = re.compile(
    r"(?:(?:we need |we require |servono |richiesti )?(?P<max>at most |no more than |al massimo |massimo )|"
    r"(?:we need |we require |servono |richiesti )?(?:at least |almeno |minimo )|we need |we require |servono )"
    r"(?P<count>\d{1,9}) (?P<unit>[^\W\d_]+)(?: (?:and|e) [^\d.?!]+)?",
    re.IGNORECASE,
)
_OPTION = re.compile(
    r"(?P<name>[\w-]+) (?:has|offers|costs|ha|offre|costa) (?P<count>\d{1,9}) (?P<unit>[^\W\d_]+)"
    r"(?: (?:and|but|with|without|e|ma|con|senza) [^\d.?!]+)?",
    re.IGNORECASE,
)


_REQUIRES = re.compile(r" (?:and|e) (?:a |an |un |una )?([\w-]+)$", re.IGNORECASE)
_DENIES = re.compile(
    r" (?:(?:but |and )?no |without (?:a |an )?|(?:ma |e )?senza (?:un |una )?)([\w-]+)$",
    re.IGNORECASE,
)
_NAME_ONLY = re.compile(
    r"(?:return|give|provide|output|restituisci|fornisci) (?:just |only |solo )?"
    r"(?:the |its |il |un )?(?:name|label|nome)\.?$",
    re.IGNORECASE,
)


@dataclass(frozen=True)
class Bound:
    requirement: str
    rejected: dict[str, str]
    names: frozenset[str]
    remaining: str

    def annotate(self, source):
        return (
            source
            + "\nNumeric check: "
            + self.requirement
            + ". Exclude: "
            + "; ".join(self.rejected.values())
            + ". Check all remaining requirements separately."
        )

    def conflict(self, answer):
        key = answer.strip(" *.\n").casefold()
        if self.names and key not in self.names:
            return "Expected a single supplied option name"
        return self.rejected.get(key)


def check(goal, source):
    """Recognize a leading requirement followed by simple one-sentence options."""
    if not _CHOOSE.match(goal) or _EXCEPT.search(goal):
        return None
    lines = re.split(r"(?:\.\s+|\n+)", source.strip().rstrip("."))
    if not 3 <= len(lines) <= 17:
        return None
    limit = _LIMIT.fullmatch(lines[0])
    if not limit:
        return None
    value, unit, upper = int(limit["count"]), limit["unit"], bool(limit["max"])
    required = _REQUIRES.search(lines[0])
    seen = set()
    rejected = {}
    for line in lines[1:]:
        item = _OPTION.fullmatch(line)
        if not item or item["unit"].casefold() != unit.casefold():
            return None
        name, amount = item["name"], int(item["count"])
        key = name.casefold()
        if key in seen:
            return None
        seen.add(key)
        denied = _DENIES.search(line)
        outside = amount > value if upper else amount < value
        if outside:
            symbol = ">" if upper else "<"
            rejected[key] = f"{name} ({amount} {symbol} {value} {unit})"
        elif required and denied and denied[1].casefold() == required[1].casefold():
            rejected[key] = f"{name} (missing {required[1]})"
    if not rejected:
        return None
    names = frozenset(seen) if _NAME_ONLY.search(goal) else frozenset()
    remaining = [
        line for line in lines[1:] if line.split()[0].casefold() not in rejected
    ]
    return Bound(
        f"{'maximum' if upper else 'minimum'} {value} {unit}",
        rejected,
        names,
        ". ".join([lines[0], *remaining]) + "." if remaining else "",
    )
