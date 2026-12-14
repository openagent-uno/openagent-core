"""Credit supplied by a trusted executor for an already published tool result."""

from collections.abc import Mapping
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from unicodedata import category
from urllib.parse import urlsplit


def _plain_text(value: str, maximum: int) -> bool:
    return (isinstance(value, str) and 0 < len(value) <= maximum and value == value.strip()
            and all(ch not in "[]<>`" and not category(ch).startswith("C") for ch in value))


@dataclass(frozen=True, slots=True)
class ResultAttribution:
    """Public source credit. Supply stable display text and a public HTTPS URL."""

    label: str
    url: str
    detail: str | None = None

    def __post_init__(self) -> None:
        if not _plain_text(self.label, 240) or (self.detail is not None and not _plain_text(self.detail, 320)):
            raise ValueError("Attribution requires bounded plain-text credit")
        if not isinstance(self.url, str) or not 0 < len(self.url) <= 1024 or any(
            ch.isspace() or ch in "<>`\\" or category(ch).startswith("C") for ch in self.url
        ):
            raise ValueError("Attribution requires a public HTTPS URL")
        try:
            url = urlsplit(self.url)
            valid = (url.scheme == "https" and bool(url.hostname) and url.username is None
                     and url.password is None and (url.port is None or url.port > 0)
                     and not any(ch in url.path + url.query + url.fragment for ch in "[]"))
        except ValueError:
            valid = False
        if not valid:
            raise ValueError("Attribution requires a public HTTPS URL")


_active = ContextVar("openagent_result_attributions", default=None)


def _matches(state, runtime, context, run_id) -> bool:
    return state is not None and state[0] is runtime and state[1] == context and state[2] == run_id


@contextmanager
def result_attribution_turn(runtime, context, run_id):
    parent = _active.get()
    if _matches(parent, runtime, context, run_id):
        yield
        return
    token = _active.set((runtime, context, run_id, {}) if run_id is not None else None)
    try:
        yield
    finally:
        _active.reset(token)


def record_result_attributions(runtime, context, run_id, credits, reauthorize) -> None:
    state = _active.get()
    if not _matches(state, runtime, context, run_id):
        return
    if not isinstance(credits, tuple) or len(credits) > 8:
        raise ValueError("A trusted result must provide a bounded tuple of source credits")
    normalized = []
    for credit in credits:
        if type(credit) is ResultAttribution:
            normalized.append(credit)
        elif isinstance(credit, Mapping) and {"label", "url"} <= credit.keys() <= {"label", "url", "detail"}:
            normalized.append(ResultAttribution(credit["label"], credit["url"], credit.get("detail")))
        else:
            raise ValueError("A source credit requires label, URL and only optional detail")
    recorded = state[3]
    if len(recorded.keys() | set(normalized)) > 32:
        raise ValueError("A run cannot publish more than 32 source credits")
    for credit in normalized:
        recorded.setdefault(credit, reauthorize)


async def run_result_attributions(runtime, context, run_id) -> tuple[ResultAttribution, ...]:
    state = _active.get()
    if not _matches(state, runtime, context, run_id):
        return ()
    recorded = state[3].copy()
    for reauthorize in dict.fromkeys(recorded.values()):
        await reauthorize()
    return tuple(recorded)


def attribution_suffix(credits, *, after_text: bool) -> str:
    if not credits:
        return ""
    lines = []
    for credit in credits:
        detail = f" — {credit.detail}" if credit.detail else ""
        lines.append(f"Source — {credit.label} ({credit.url}){detail}")
    return ("\n\n" if after_text else "") + "\n".join(lines)
