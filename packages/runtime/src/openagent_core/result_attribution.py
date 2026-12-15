"""Credit supplied by a trusted executor for an already published tool result."""

from collections.abc import Awaitable, Callable, Mapping
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
from string import punctuation
from unicodedata import category
from urllib.parse import urlsplit


RESULT_ATTRIBUTION_EVENT = "run.result_attribution"
_LITERAL_DETAIL_MARKDOWN = str.maketrans({char: f"&#{ord(char)};" for char in punctuation})


def _plain_text(value: str, maximum: int, *, forbidden: str = "[]<>`") -> bool:
    return (isinstance(value, str) and 0 < len(value) <= maximum and value == value.strip()
            and all(ch not in forbidden and not category(ch).startswith("C") for ch in value))


@dataclass(frozen=True, slots=True)
class ResultAttribution:
    """Public source credit. Supply stable display text and a public HTTPS URL."""

    label: str
    url: str
    detail: str | None = None

    def __post_init__(self) -> None:
        if not _plain_text(self.label, 240) or (
            self.detail is not None and not _plain_text(self.detail, 320, forbidden="<>`")
        ):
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


@dataclass(slots=True)
class _AttributionTurn:
    runtime: object
    context: object
    run_id: str
    credits: dict[ResultAttribution, None] = field(default_factory=dict)
    checks: list[Callable[[], Awaitable[None]]] = field(default_factory=list)


_active: ContextVar[_AttributionTurn | None] = ContextVar("openagent_result_attributions", default=None)


def _matches(state, runtime, context, run_id) -> bool:
    return state is not None and state.runtime is runtime and state.context == context and state.run_id == run_id


@contextmanager
def result_attribution_turn(runtime, context, run_id):
    parent = _active.get()
    if _matches(parent, runtime, context, run_id):
        yield
        return
    token = _active.set(_AttributionTurn(runtime, context, run_id) if run_id is not None else None)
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
    if not normalized:
        return
    if len(state.credits.keys() | set(normalized)) > 32 or len(state.checks) >= 64:
        raise ValueError("A run exceeded the limit on source credits or credited invocations")
    state.credits.update(dict.fromkeys(normalized))
    # Distinct invocations can advertise the same text and URL while having
    # different publication rights. Keep their checks independently of text.
    state.checks.append(reauthorize)


async def run_result_attributions(runtime, context, run_id) -> tuple[ResultAttribution, ...]:
    state = _active.get()
    if not _matches(state, runtime, context, run_id):
        return ()
    credits, checks = tuple(state.credits), tuple(state.checks)
    for reauthorize in checks:
        await reauthorize()
    return credits


def attribution_suffix(credits, *, after_text: bool) -> str:
    if not credits:
        return ""
    lines = []
    for credit in credits:
        detail = credit.detail or ""
        if "[" in detail or "]" in detail:
            # Keep the newly admitted detail literal in Markdown and out of
            # both reference-link syntax and transport content markers.
            detail = detail.translate(_LITERAL_DETAIL_MARKDOWN)
        suffix = f" — {detail}" if detail else ""
        lines.append(f"Source — {credit.label} ({credit.url}){suffix}")
    return ("\n\n" if after_text else "") + "\n".join(lines)
