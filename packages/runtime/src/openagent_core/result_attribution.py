"""Credit supplied by a trusted executor for an already published tool result."""

from collections.abc import Awaitable, Callable, Mapping
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
from string import punctuation
from unicodedata import category
from urllib.parse import urlsplit


RESULT_ATTRIBUTION_EVENT = "run.result_attribution"
RESULT_ATTRIBUTIONS_FIELD = "result_attributions"
_MAX_RUN_CREDITS = 32
_LITERAL_DETAIL_MARKDOWN = str.maketrans({char: f"&#{ord(char)};" for char in punctuation})


def _plain_text(value: str, maximum: int, *, forbidden: str = "[]<>`") -> bool:
    return (isinstance(value, str) and 0 < len(value) <= maximum and value == value.strip()
            and all(ch not in forbidden and not category(ch).startswith("C") for ch in value))


def _https_url(value: object) -> bool:
    if not isinstance(value, str) or not 0 < len(value) <= 1024 or any(
        ch.isspace() or ch in "<>`\\" or category(ch).startswith("C") for ch in value
    ):
        return False
    try:
        url = urlsplit(value)
        return (url.scheme == "https" and bool(url.hostname) and url.username is None
                and url.password is None and (url.port is None or url.port > 0)
                and not any(ch in url.path + url.query + url.fragment for ch in "[]"))
    except ValueError:
        return False


@dataclass(frozen=True, slots=True)
class ResultAttribution:
    """Public source credit with an optional stable HTTPS logo reference."""

    label: str
    url: str
    detail: str | None = None
    logo_url: str | None = None

    def __post_init__(self) -> None:
        if not _plain_text(self.label, 240) or (
            self.detail is not None and not _plain_text(self.detail, 320, forbidden="<>`")
        ):
            raise ValueError("Attribution requires bounded plain-text credit")
        if not _https_url(self.url):
            raise ValueError("Attribution requires a public HTTPS URL")
        if self.logo_url is not None and not _https_url(self.logo_url):
            raise ValueError("An attribution logo requires a public HTTPS URL")


def _source_credit(value: object) -> ResultAttribution:
    if type(value) is ResultAttribution:
        return value
    if isinstance(value, Mapping) and {"label", "url"} <= value.keys() <= {"label", "url", "detail", "logo_url"}:
        return ResultAttribution(value["label"], value["url"], value.get("detail"), value.get("logo_url"))
    raise ValueError("A source credit requires label, URL, and only optional detail and logo URL")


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
    normalized = tuple(_source_credit(credit) for credit in credits)
    if not normalized:
        return
    if len(state.credits.keys() | set(normalized)) > _MAX_RUN_CREDITS or len(state.checks) >= 64:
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


def attribution_metadata(
    credits: tuple[ResultAttribution, ...], *, structured: bool = False,
) -> dict[str, list[dict[str, str]]]:
    # Older hosts expect text-only envelopes when no logo is present.
    if not credits or (not structured and not any(credit.logo_url is not None for credit in credits)):
        return {}
    items = []
    for credit in credits:
        item = {"label": credit.label, "url": credit.url}
        if credit.detail is not None:
            item["detail"] = credit.detail
        if credit.logo_url is not None:
            item["logo_url"] = credit.logo_url
        items.append(item)
    return {RESULT_ATTRIBUTIONS_FIELD: items}


def stored_attribution_metadata(message: Mapping) -> dict[str, list[dict[str, str]]]:
    """Retain the bounded metadata of a previously authorized terminal message."""
    items = message.get(RESULT_ATTRIBUTIONS_FIELD)
    if not isinstance(items, (list, tuple)) or not 0 < len(items) <= _MAX_RUN_CREDITS:
        return {}
    try:
        credits = tuple(_source_credit(item) for item in items)
    except ValueError:
        return {}
    # Verify an existing typed claim against its published fallback.
    # Never infer a source from prose or from current reader settings.
    metadata = attribution_metadata(credits, structured=True)
    if metadata[RESULT_ATTRIBUTIONS_FIELD] != list(items) or len(set(credits)) != len(credits):
        return {}
    suffix = attribution_suffix(credits, after_text=False)

    def matches(text):
        return isinstance(text, str) and (text == suffix or text.endswith("\n\n" + suffix))

    if not matches(message.get("text")) or message.get("result_attribution", suffix) != suffix:
        return {}
    if "parts" in message:
        parts = message["parts"]
        if (not isinstance(parts, (tuple, list)) or not parts or not isinstance(parts[-1], Mapping)
                or parts[-1].get("kind") != "text" or not matches(parts[-1].get("text"))):
            return {}
    return metadata


def validated_attribution_frame(frame: Mapping) -> Mapping:
    """Drop invalid claims before projecting a terminal event or its selected answer."""
    key = RESULT_ATTRIBUTIONS_FIELD
    answer = frame.get("final_answer")
    if key not in frame and not (isinstance(answer, Mapping) and key in answer):
        return frame
    result = dict(frame)
    result.pop(key, None)
    metadata = stored_attribution_metadata(frame)
    if isinstance(answer, Mapping):
        selected = dict(answer)
        selected.pop(key, None)
        claims = stored_attribution_metadata(answer)
        if (key in answer or answer.get("text") or answer.get("attachments")) and claims != metadata:
            # The prose of a full transcript may differ from the selected
            # answer. Both credited outputs must name the same sources.
            metadata = claims = {}
        result["final_answer"] = {**selected, **claims}
    return {**result, **metadata}


def stored_final_answer(frame: Mapping) -> dict | None:
    """Validate the selected answer before the enclosing event is discarded."""
    if frame.get("privacy_redacted"):
        return None
    answer = validated_attribution_frame(frame).get("final_answer")
    return answer if isinstance(answer, dict) else None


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
    return ("\n\n" if after_text else "") + "\n".join(dict.fromkeys(lines))
