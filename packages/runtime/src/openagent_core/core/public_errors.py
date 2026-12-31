"""Stable classification for agent-run failures.

``Agent.run_stream`` catches every failure and reports it as a ``done``
frame instead of raising. Without a marker on that frame a failed turn is
shaped exactly like a successful one: ``StreamSession`` republishes the
text as ``OutTextDelta`` and closes the turn ``completed``, so the app, the
CLI and every bridge file the exception message as the model's answer. The
frame now carries ``errored`` plus a code from this module, and the turn
ends on ``TURN_END_ERROR`` through ``OutError`` — the vocabulary
``src/stream/events.py`` already defines for exactly this.

Codes are deliberately coarse. They exist so a client can react — "check
the provider key", "the network is down" — without parsing prose that
varies by provider, version and locale. Classification reads the exception
chain locally and only constants leave this module through
``public_message``; the real diagnostic still travels in the frame's
``text``, because a self-hosted agent is expected to diagnose itself from
what it actually saw (§14). A host that must not show provider detail to
the person in the chat renders ``public_message`` instead, keeping the
code.
"""

from __future__ import annotations

GENERIC = "generic"

PUBLIC_MESSAGES: dict[str, str] = {
    GENERIC: "The agent run failed. Please retry.",
    "dns": (
        "The model provider could not be reached because DNS resolution "
        "failed. Check the host's network and DNS, then retry."
    ),
    "connection": (
        "The model provider could not be reached. Check the network and the "
        "provider endpoint, then retry."
    ),
    "timeout": (
        "The model provider request timed out. Check the connection and the "
        "provider's status before retrying."
    ),
    "auth": (
        "AI account authentication is invalid or access was denied. Reconnect the "
        "account or check its API key and model permissions in Models and Providers."
    ),
    "auth_expired": (
        "AI account authentication has expired or was revoked. Reconnect the "
        "account in Models and Providers; retrying the message cannot renew it."
    ),
    "provider_not_configured": (
        "No AI provider account is configured. Open Models and Providers and "
        "connect an account or add an API key."
    ),
    "model_not_configured": (
        "No AI model is configured and enabled. Open Models and Providers, "
        "add a model under a connected AI account and enable it."
    ),
    "model_unavailable": (
        "The selected AI model is unavailable. Check its identifier and your "
        "account's access in Models and Providers, or select another enabled model."
    ),
    "provider_request_refused": (
        "The AI provider rejected this request. Try a different model or remove "
        "unsupported content from the request."
    ),
    "quota_exhausted": (
        "The AI account's usage allowance is exhausted. Check usage and billing; "
        "wait for the quota reset or select another account. Retrying now will not help."
    ),
    "credit_exhausted": (
        "The AI provider account has no credit left. Recharge the provider "
        "account or choose another model in Models and Providers; retrying "
        "the message will not help."
    ),
    "budget_exhausted": (
        "This agent's configured AI spending budget has been reached. Review "
        "Budgets or select a model that is within the budget."
    ),
    "context_length": (
        "This conversation exceeds the AI model's context limit. Start a new "
        "conversation or use a model with a larger context window."
    ),
    "output_limit": (
        "The AI model's output stopped before a reply or an action was complete. "
        "Nothing from the incomplete output was executed. Ask for a smaller step "
        "or select another model, for example one with a larger output limit."
    ),
    "request_too_large": (
        "The conversation is too large for this model endpoint's request size "
        "limit. Start a new conversation, remove large attachments or choose "
        "another model; retrying the same message will not help."
    ),
    "rate_limit": (
        "The AI provider temporarily limited the request rate. Wait for the "
        "retry interval or quota reset shown by the provider, then retry."
    ),
    "provider_unavailable": (
        "The model's server cannot take requests right now (for example it is "
        "out of capacity or still starting). Nothing was processed; retry in a "
        "moment or select another model."
    ),
    "locality_refused": (
        "The agent's locality policy does not allow the selected model's "
        "destination, so nothing was sent. Select a model on an allowed "
        "destination."
    ),
    "incomplete_after_tools": (
        "The model stopped without a final answer. Some actions may already "
        "have completed. Check their results before continuing."
    ),
    "outcome_unknown": (
        "The model's server accepted the request but did not finish it, so "
        "the outcome is unknown. Check whether the work was done before "
        "sending the message again."
    ),
    "computer_unavailable": (
        "The agent's computer cannot be reached right now: the machine that "
        "holds it is not answering or could not start it. Its files are not "
        "opened anywhere else in the meantime. Retry when the machine is "
        "back, or ask the operator."
    ),
}

# Codes whose cause a plain retry of the same message cannot clear: the
# account, the configuration or the conversation itself has to change first.
# Hosts use this to decide whether to offer "retry" at all; the messages of
# these codes already say so in words.
NON_RETRYABLE_CODES: frozenset[str] = frozenset({
    "auth",
    "auth_expired",
    "provider_not_configured",
    "model_not_configured",
    "model_unavailable",
    "provider_request_refused",
    "quota_exhausted",
    "credit_exhausted",
    "budget_exhausted",
    "context_length",
    "request_too_large",
    "locality_refused",
    # Repeating it could do the same work twice.
    "output_limit",
    "outcome_unknown",
    "incomplete_after_tools",
})


def is_retryable(code: str | None) -> bool:
    """Whether retrying the same message may succeed for this public code."""
    return (code if code in PUBLIC_MESSAGES else GENERIC) not in NON_RETRYABLE_CODES


# HTTP statuses that name a failure unambiguously, whatever exception class
# the runtime wrapped them in: a 402 re-raised as a rate-limit error is still
# an empty account, and a 413 is the endpoint's request size limit, not a
# transient failure. Checked before message text for that reason.
_UNAMBIGUOUS_STATUS = {402: "credit_exhausted", 413: "request_too_large"}

_PROVIDER_ERROR_CODES = {
    "locality_refused": "locality_refused",
    "request_outcome_unknown": "outcome_unknown",
    "subscription_model_unavailable": "model_unavailable",
    "subscription_refused": "provider_request_refused",
    "subscription_usage_limit": "quota_exhausted",
    "subscription_rate_limited": "rate_limit",
    "subscription_reconnect_required": "auth_expired",
    "subscription_account_not_connected": "provider_not_configured",
    "subscription_upstream_unavailable": "provider_unavailable",
}

_DNS_MARKERS = (
    "could not resolve host",
    "name or service not known",
    "temporary failure in name resolution",
    "getaddrinfo failed",
    "nodename nor servname provided",
)

# Bound the walk: ``__cause__``/``__context__`` chains can be long, and a
# self-referential one would otherwise spin.
_MAX_CHAIN = 8


class RunTurnError(RuntimeError):
    """A run failure reconstructed from a ``done`` frame.

    ``run_stream`` already handled the original exception, so the stream
    layer has no exception object to record. This stands in for one, which
    is what ``StreamSession`` needs to report ``TURN_END_ERROR`` instead of
    inferring "answered" from the absence of a raise.
    """

    def __init__(self, message: str, *, code: str = GENERIC) -> None:
        self.code = code if code in PUBLIC_MESSAGES else GENERIC
        super().__init__(message)


class RunErrorClass:
    """A classified failure: a stable code and a diagnostic-free message."""

    __slots__ = ("code",)

    def __init__(self, code: str = GENERIC) -> None:
        self.code = code if code in PUBLIC_MESSAGES else GENERIC

    @property
    def public_message(self) -> str:
        return PUBLIC_MESSAGES[self.code]

    @property
    def retryable(self) -> bool:
        return is_retryable(self.code)

    def __repr__(self) -> str:  # pragma: no cover - debugging aid
        return f"RunErrorClass({self.code!r})"


def classify_run_error(error: BaseException | None) -> RunErrorClass:
    """Map a failure onto one of ``PUBLIC_MESSAGES``' codes.

    Walks the exception chain because the useful signal is usually on the
    cause: a provider wrapper carries the status code, the socket error
    underneath carries the DNS text. Unrecognised failures classify as
    ``generic`` rather than guessing.
    """
    seen: set[int] = set()
    for _ in range(_MAX_CHAIN):
        if error is None or id(error) in seen:
            break
        seen.add(id(error))

        if isinstance(error, RunTurnError) and error.code != GENERIC:
            return RunErrorClass(error.code)
        # A failure that names its own public code (for example the run's
        # computer being unavailable) is not a model provider failure,
        # whatever its cause says.
        carried = getattr(error, "public_code", None)
        if isinstance(carried, str) and carried in PUBLIC_MESSAGES and carried != GENERIC:
            return RunErrorClass(carried)

        status = _status_code(error)
        if status in _UNAMBIGUOUS_STATUS:
            return RunErrorClass(_UNAMBIGUOUS_STATUS[status])
        # A provider's own code, kept on ModelProviderError, names these
        # exactly whatever the message says.
        provider_code = getattr(error, "code", None)
        if isinstance(provider_code, str) and provider_code in _PROVIDER_ERROR_CODES:
            return RunErrorClass(_PROVIDER_ERROR_CODES[provider_code])

        diagnostic = ""
        if isinstance(error, BaseException):
            diagnostic = f"{type(error).__name__}: {error}".lower()

        signal = _model_diagnostic_code(diagnostic)
        if signal is not None:
            return RunErrorClass(signal)

        if any(marker in diagnostic for marker in _DNS_MARKERS):
            return RunErrorClass("dns")
        if isinstance(error, TimeoutError) or "timed out" in diagnostic:
            return RunErrorClass("timeout")
        if "connection refused" in diagnostic or "failed to connect" in diagnostic:
            return RunErrorClass("connection")

        if status in (401, 403):
            return RunErrorClass("auth")
        if status == 429:
            return RunErrorClass("rate_limit")
        if status == 503:
            return RunErrorClass("provider_unavailable")

        error = getattr(error, "__cause__", None) or getattr(error, "__context__", None)

    return RunErrorClass()


def _status_code(error: BaseException) -> int | None:
    status = getattr(error, "status_code", None)
    if status is None:
        data = getattr(error, "additional_data", None)
        if isinstance(data, dict):
            status = data.get("status_code")
    if status is None:
        response = getattr(error, "response", None)
        status = getattr(response, "status_code", None)
    try:
        return int(status) if status is not None else None
    except (TypeError, ValueError):
        return None


# Diagnostics are inspected locally; only an allowlisted code and constant
# message are published. Never return provider JSON, keys or request bodies.
def _model_diagnostic_code(text: str) -> str | None:
    from .runtime_errors import ModelProviderError
    # A cooling route stores only its allowlisted category and reconstitutes
    # this constant message. Preserve it across runners that serialize errors.
    for code, message in PUBLIC_MESSAGES.items():
        if code != GENERIC and message.lower() in text:
            return code
    patterns = (
        ("auth_expired", ("invalid_grant", "refresh token expired", "refresh_token expired", "token has expired", "token is expired", "token expired", "authentication expired", "authentication has expired", "credentials have expired", "credentials expired", "token was revoked")),
        ("provider_not_configured", ("provider_not_configured", "no ai account is configured", "no claude ai account", "no provider configured", "provider is not configured", "api key is required", "no api key", "api_key must be set", "missing api key", "missing api_key")),
        ("model_not_configured", ("no_enabled_model", "no models are enabled", "no model is currently enabled", "no models configured", "no model configured")),
        ("credit_exhausted", ("insufficient balance", "insufficient_balance", "insufficient account balance", "account balance is insufficient", "credit balance is too low", "insufficient credits", "insufficient_credits", "out of credits", "credits exhausted", "no credit", "payment required", "payment_required", "http 402", "error code: 402", "status code 402", "status_code=402", "status 402")),
        ("quota_exhausted", ("insufficient_quota", "exceeded_current_quota_error", "quota_exhausted", "quota exceeded", "quota has been exceeded", "exceeded your current quota", "usage allowance", "usage limit reached", "usage limit exceeded", "spending limit reached", "billing hard limit", "billing_hard_limit")),
        ("request_too_large", ("maximum request body size", "request body size", "request body too large", "request entity too large", "request_entity_too_large", "payload too large", "content_too_large", "request too large", "request_too_large", "http 413", "error code: 413", "status code 413", "status_code=413", "status 413")),
        ("context_length", ("context_length_exceeded", "maximum context length", "context window exceeded", "prompt is too long", "input is too long")),
        ("budget_exhausted", ("budget exceeded", "budget exhausted", "budget has been reached", "excluded by its budget")),
        ("auth", ("authentication_error", "modelauthenticationerror", "invalid_api_key", "invalid api key", "incorrect api key", "invalid bearer token", "unauthorized", "authentication is invalid")),
        ("model_unavailable", ("model_not_found", "model not found", "model does not exist", "model is not available", "pinned model is unavailable", "pinned model is not configured")),
        ("rate_limit", ("rate_limit_error", "modelratelimiterror", "rate limit", "rate_limit_exceeded", "too many requests", "tokens per minute", "requests per minute", *ModelProviderError.RATE_LIMIT_MESSAGE_PATTERNS)),
        ("locality_refused", ("locality_refused", "the locality policy (")),
        ("outcome_unknown", ("request_outcome_unknown",)),
        ("provider_unavailable", ("error code: 503", "status code 503", "status_code=503", "http 503", "503 service unavailable")),
    )
    for code, markers in patterns:
        if any(marker in text for marker in markers):
            return code
    return None


def public_error_data(error: BaseException) -> dict:
    """What a runtime error event may carry across the runner: the public
    code classified from the original exception, never its diagnostic."""
    return {"public_code": classify_run_error(error).code}


def run_error_from_runtime(content: object, error_type: object = None, additional_data: object = None) -> RunTurnError:
    """Reconstruct a terminal runtime failure without losing its classification.

    Runtime events have already caught the exception. Keep the diagnostic local
    and classify its type as well as its content before crossing the adapter.
    Only allowlisted codes and constant public messages reach untrusted clients.
    """
    diagnostic = str(content or "Runtime run failed.")
    # The code the runner classified from the original exception (status and
    # provider code included) is more exact than the reconstructed text.
    carried = additional_data.get("public_code") if isinstance(additional_data, dict) else None
    if carried in PUBLIC_MESSAGES and carried != GENERIC:
        return RunTurnError(diagnostic, code=carried)
    signal = RuntimeError(f"{error_type or ''}: {diagnostic}")
    return RunTurnError(diagnostic, code=classify_run_error(signal).code)
