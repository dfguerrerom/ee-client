"""How ``rest_call`` retries, waits and logs.

A retried failure is one WARNING; ERROR appears once, when the call fails for
good, and nothing is waited for after the last attempt.
"""

import asyncio
import logging
import time

import httpx
import pytest

from eeclient.client import EESession
from eeclient.exceptions import EERestException
from eeclient.providers import CredentialSnapshot

URL = "https://ee.test/value:compute"


class _StubProvider:
    auth_mode = "stub"
    auth_source = "stub"
    user = "tester"
    verify_ssl = True

    def __init__(self):
        self.refreshes = 0

    def initial_snapshot(self):
        return CredentialSnapshot(
            access_token=f"token-{self.refreshes}",
            project_id="ee-project",
            expiry_date=int((time.time() + 3600) * 1000),
            native=object(),
        )

    def refresh_sync(self):
        raise AssertionError("rest_call must refresh through the async path")

    async def refresh(self):
        self.refreshes += 1
        return self.initial_snapshot()


def _error(code, message="boom", **extra):
    return httpx.Response(
        code, json={"error": {"code": code, "message": message, **extra}}
    )


class _Harness:
    """A session answering from a script; the last entry repeats."""

    def __init__(self, monkeypatch, caplog):
        self.provider = _StubProvider()
        self.session = EESession(_provider=self.provider)
        self.session._rate.qps = None  # its waits would mix with the backoff
        self.script = []
        self.requests = 0
        self.tokens = []
        self.sleeps = []
        self._caplog = caplog

        async def ensure_client():
            return httpx.AsyncClient(transport=httpx.MockTransport(self._answer))

        async def sleep(seconds):
            self.sleeps.append(seconds)

        monkeypatch.setattr(self.session, "_ensure_client", ensure_client)
        monkeypatch.setattr("eeclient.client.asyncio.sleep", sleep)

    def _answer(self, request):
        step = self.script[min(self.requests, len(self.script) - 1)]
        self.requests += 1
        self.tokens.append(request.headers["Authorization"])
        if isinstance(step, Exception):
            raise step
        return step

    def call(self, *script, **kwargs):
        self.script = script
        return asyncio.run(self.session.rest_call("POST", URL, data={}, **kwargs))

    def logged(self, level):
        return [
            r.getMessage()
            for r in self._caplog.records
            if r.name.startswith("eeclient") and r.levelno == level
        ]


@pytest.fixture()
def harness(monkeypatch, caplog):
    caplog.set_level(logging.DEBUG, logger="eeclient")
    return _Harness(monkeypatch, caplog)


@pytest.mark.parametrize(
    "failure",
    [
        _error(429, "Too many concurrent aggregations."),
        httpx.Response(503),
        httpx.ConnectError("no route"),
        httpx.RemoteProtocolError("server disconnected"),
        TimeoutError("too slow"),
    ],
    ids=["json", "non-json", "network", "protocol", "unexpected"],
)
def test_a_retry_that_succeeds_logs_a_warning_and_no_error(harness, failure):
    result = harness.call(failure, httpx.Response(200, json={"result": 1}))

    assert result == {"result": 1}
    assert harness.sleeps == [2]
    assert harness.logged(logging.ERROR) == []
    (warning,) = harness.logged(logging.WARNING)
    assert "attempt 1/4" in warning
    assert "retrying in 2 seconds" in warning


@pytest.mark.parametrize(
    "failure, raised, message",
    [
        (_error(429, "slow down"), EERestException, "Max retry attempts reached: slow"),
        (_error(503, "down"), EERestException, "^down$"),
        (httpx.ConnectError("no route"), httpx.ConnectError, "no route"),
        (TimeoutError("too slow"), TimeoutError, "too slow"),
    ],
    ids=["429", "503", "network", "unexpected"],
)
def test_exhausted_retries_log_one_error_and_skip_the_last_wait(
    harness, failure, raised, message
):
    with pytest.raises(raised, match=message):
        harness.call(failure)

    assert harness.requests == 4
    assert harness.sleeps == [2, 4, 8]
    assert len(harness.logged(logging.WARNING)) == 3
    assert len(harness.logged(logging.ERROR)) == 1


def test_a_code_that_is_not_retried_logs_one_error(harness):
    with pytest.raises(EERestException) as excinfo:
        harness.call(_error(400, "bad grid", status="INVALID_ARGUMENT", details=["x"]))

    assert excinfo.value.code == 400
    assert harness.requests == 1
    assert harness.sleeps == []
    assert harness.logged(logging.WARNING) == []
    (error,) = harness.logged(logging.ERROR)
    for part in ("bad grid", "400", "INVALID_ARGUMENT", "['x']"):
        assert part in error


def test_an_undecodable_body_logs_one_error(harness):
    with pytest.raises(EERestException, match="Invalid JSON response"):
        harness.call(httpx.Response(200, content=b"not json"))

    assert harness.requests == 1
    assert len(harness.logged(logging.ERROR)) == 1


def test_every_rejected_token_is_refreshed(harness):
    with pytest.raises(EERestException) as excinfo:
        harness.call(_error(401, "expired"))

    assert excinfo.value.code == 401
    assert harness.requests == 4
    assert harness.provider.refreshes == 4
    assert harness.sleeps == [2, 4, 8]


def test_a_single_attempt_call_does_not_leave_a_rejected_token(harness):
    """With one attempt there is no retry to refresh for, but the next call
    must not repeat the token that was just refused."""
    script = (_error(401, "revoked"), httpx.Response(200, json={"result": 1}))

    with pytest.raises(EERestException) as excinfo:
        harness.call(*script, max_attempts=1)
    assert excinfo.value.code == 401

    assert harness.call(*script, max_attempts=1) == {"result": 1}
    assert harness.tokens == ["Bearer token-0", "Bearer token-1"]
    assert harness.sleeps == []
