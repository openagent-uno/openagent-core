"""A transient stream failure before any output is retried once on the same model."""

import pytest

from openagent_core.core.runtime_errors import ModelProviderError
from openagent_core.models.providers import fallback
from openagent_core.models.providers.fallback import acall_model_stream_with_fallback


class FlakyModel:
    id = "flaky"
    api_key = None

    def __init__(self, failures, *, status=None, emit_before_failure=False):
        self.failures = list(failures)
        self.status = status
        self.emit_before_failure = emit_before_failure
        self.calls = 0

    async def aresponse_stream(self, **kwargs):
        self.calls += 1
        if self.failures and self.failures.pop(0):
            if self.emit_before_failure:
                yield "partial"
            raise ModelProviderError(message="An error occurred during streaming", status_code=self.status,
                                     model_name="m", model_id="flaky")
        yield "ok"


async def _collect(model):
    return [e async for e in acall_model_stream_with_fallback(model, None, messages=[])]


@pytest.fixture(autouse=True)
def _no_delay(monkeypatch):
    monkeypatch.setattr(fallback, "TRANSIENT_STREAM_RETRY_DELAY_S", 0)


@pytest.mark.asyncio
async def test_zero_output_network_failure_is_retried_once():
    model = FlakyModel([True])
    assert await _collect(model) == ["ok"]
    assert model.calls == 2


@pytest.mark.asyncio
async def test_server_error_is_retried_but_client_error_is_not():
    assert await _collect(FlakyModel([True], status=503)) == ["ok"]
    client = FlakyModel([True], status=400)
    with pytest.raises(ModelProviderError):
        await _collect(client)
    assert client.calls == 1


@pytest.mark.asyncio
async def test_only_one_retry_then_the_error_propagates():
    model = FlakyModel([True, True, True])
    with pytest.raises(ModelProviderError):
        await _collect(model)
    assert model.calls == 2


@pytest.mark.asyncio
async def test_failure_after_output_is_not_retried():
    model = FlakyModel([True], emit_before_failure=True)
    events = []
    with pytest.raises(ModelProviderError):
        async for event in acall_model_stream_with_fallback(model, None, messages=[]):
            events.append(event)
    assert events == ["partial"] and model.calls == 1


class _Response:
    def __init__(self, headers):
        self.headers = headers


class _HttpFailure(Exception):
    def __init__(self, headers):
        super().__init__("server answered")
        self.response = _Response(headers)


class GuidedModel(FlakyModel):
    """A model whose failure carries the server's HTTP answer, like an SDK error chain."""

    def __init__(self, failures, headers, *, status=503, **attributes):
        super().__init__(failures, status=status)
        self.headers = headers
        for name, value in attributes.items():
            setattr(self, name, value)

    async def aresponse_stream(self, **kwargs):
        self.calls += 1
        if self.failures and self.failures.pop(0):
            raise ModelProviderError(message="unavailable", status_code=self.status, model_name="m",
                                     model_id="flaky") from _HttpFailure(self.headers)
        yield "ok"


@pytest.mark.asyncio
async def test_a_request_the_server_says_not_to_repeat_is_not_retried():
    # e.g. a 504 whose outcome is unknown: the request may have run.
    model = GuidedModel([True], {"x-should-retry": "false"}, status=504)
    with pytest.raises(ModelProviderError):
        await _collect(model)
    assert model.calls == 1


@pytest.mark.asyncio
async def test_retry_after_already_applied_by_a_retrying_transport_is_not_repeated():
    # An SDK client with its default retries (max_retries None) followed Retry-After.
    model = GuidedModel([True], {"retry-after": "5"}, max_retries=None)
    with pytest.raises(ModelProviderError):
        await _collect(model)
    assert model.calls == 1


@pytest.mark.asyncio
async def test_retry_after_is_waited_for_when_the_transport_does_not_retry(monkeypatch):
    waits = []

    async def sleep(seconds):
        waits.append(seconds)

    monkeypatch.setattr(fallback.asyncio, "sleep", sleep)
    model = GuidedModel([True], {"retry-after": "3"}, max_retries=0)
    assert await _collect(model) == ["ok"]
    assert model.calls == 2 and waits == [3.0]
    long_wait = GuidedModel([True], {"retry-after": "120"}, max_retries=0)
    with pytest.raises(ModelProviderError):
        await _collect(long_wait)
    assert long_wait.calls == 1


@pytest.mark.asyncio
async def test_a_failure_without_server_guidance_keeps_its_one_retry():
    model = GuidedModel([True], {}, max_retries=None)
    assert await _collect(model) == ["ok"]
    assert model.calls == 2
