"""TLS verification policy for ee-client.

Security regression guard: TLS must be verified by default for every host,
including the maintainer's former personal dev host. Verification may only be
skipped for known local-dev hosts (self-signed) or via an explicit opt-in env
var — never for arbitrary or production hosts.
"""

import ssl
from pathlib import Path
from unittest.mock import MagicMock

import certifi
import httpx
import pytest
import requests

from eeclient.client import EESession
from eeclient.helpers import (
    get_tls_verify_for_httpx,
    get_tls_verify_for_requests,
    should_verify_tls,
)
from eeclient.providers import SepalSessionProvider

INSECURE_ENV = "EECLIENT_INSECURE_TLS"
CA_BUNDLE_ENV = "EECLIENT_CA_BUNDLE"


@pytest.fixture(autouse=True)
def _clear_tls_env(monkeypatch):
    monkeypatch.delenv(INSECURE_ENV, raising=False)
    monkeypatch.delenv(CA_BUNDLE_ENV, raising=False)


@pytest.fixture
def sample_ca_pem(tmp_path: Path) -> Path:
    """Write a single valid X.509 PEM certificate extracted from certifi."""
    pem_data = Path(certifi.where()).read_text(encoding="utf-8")
    end_marker = "-----END CERTIFICATE-----"
    start = pem_data.index("-----BEGIN CERTIFICATE-----")
    end = pem_data.index(end_marker, start) + len(end_marker)
    ca_file = tmp_path / "custom-ca.pem"
    ca_file.write_text(pem_data[start:end] + "\n", encoding="utf-8")
    return ca_file


@pytest.mark.parametrize(
    "host",
    [
        "sepal.io",
        "danielg.sepal.io",  # former hardcoded insecure host — must now verify
        "danielg.sepal.io.attacker.com",  # must not match via substring
        "anything.example.com",
        None,  # file-based auth (no host)
    ],
)
def test_verifies_by_default(host):
    assert should_verify_tls(host) is True


def test_local_docker_host_is_skipped():
    # Local Docker host serves a self-signed cert and cannot be meaningfully
    # MITM'd; skipping verification there is the one defensible exception.
    assert should_verify_tls("host.docker.internal") is False


@pytest.mark.parametrize("value", ["1", "true", "TRUE", "yes", "Yes"])
def test_explicit_opt_in_disables_verification(monkeypatch, value):
    monkeypatch.setenv(INSECURE_ENV, value)
    assert should_verify_tls("danielg.sepal.io") is False
    assert should_verify_tls("sepal.io") is False


@pytest.mark.parametrize("value", ["", "0", "false", "no", "off"])
def test_non_truthy_opt_in_keeps_verification(monkeypatch, value):
    monkeypatch.setenv(INSECURE_ENV, value)
    assert should_verify_tls("sepal.io") is True


def test_httpx_verify_returns_ssl_context_with_custom_ca(monkeypatch, sample_ca_pem):
    monkeypatch.setenv(CA_BUNDLE_ENV, str(sample_ca_pem))
    verify = get_tls_verify_for_httpx("danielg.sepal.io")
    assert isinstance(verify, ssl.SSLContext)
    assert verify.verify_mode == ssl.CERT_REQUIRED
    assert verify.check_hostname is True
    # Must retain Mozilla roots from certifi in addition to the custom CA.
    default_ctx = ssl.create_default_context(cafile=certifi.where())
    assert (
        verify.cert_store_stats()["x509_ca"]
        >= default_ctx.cert_store_stats()["x509_ca"]
    )


def test_httpx_verify_defaults_to_true_and_respects_insecure_override(
    monkeypatch, sample_ca_pem
):
    assert get_tls_verify_for_httpx("earthengine.googleapis.com") is True
    assert get_tls_verify_for_httpx("host.docker.internal") is False

    monkeypatch.setenv(CA_BUNDLE_ENV, str(sample_ca_pem))
    assert get_tls_verify_for_httpx("host.docker.internal") is False

    monkeypatch.setenv(INSECURE_ENV, "1")
    assert get_tls_verify_for_httpx("danielg.sepal.io") is False
    assert get_tls_verify_for_httpx("earthengine.googleapis.com") is False


def test_httpx_verify_raises_for_missing_ca_bundle(monkeypatch, tmp_path):
    monkeypatch.setenv(CA_BUNDLE_ENV, str(tmp_path / "does-not-exist.pem"))
    with pytest.raises(FileNotFoundError):
        get_tls_verify_for_httpx("danielg.sepal.io")


def test_requests_verify_uses_ca_bundle_and_respects_overrides(
    monkeypatch, sample_ca_pem
):
    assert get_tls_verify_for_requests("danielg.sepal.io") is True
    assert get_tls_verify_for_requests("host.docker.internal") is False

    monkeypatch.setenv(CA_BUNDLE_ENV, str(sample_ca_pem))
    assert get_tls_verify_for_requests("danielg.sepal.io") == str(sample_ca_pem)
    assert get_tls_verify_for_requests("host.docker.internal") is False

    monkeypatch.setenv(INSECURE_ENV, "1")
    assert get_tls_verify_for_requests("danielg.sepal.io") is False


def test_requests_verify_raises_for_missing_ca_bundle(monkeypatch, tmp_path):
    monkeypatch.setenv(CA_BUNDLE_ENV, str(tmp_path / "missing.pem"))
    with pytest.raises(FileNotFoundError):
        get_tls_verify_for_requests("danielg.sepal.io")


@pytest.mark.asyncio
async def test_gee_client_verifies_tls_even_with_local_sepal_host(
    monkeypatch, dummy_headers
):
    """Per-host policy: local SEPAL exemption must not disable TLS to Google."""
    monkeypatch.setenv("SEPAL_HOST", "host.docker.internal")
    session = EESession(sepal_headers=dummy_headers)
    assert session.verify_ssl is False

    captured = {}

    class _FakeAsyncClient:
        def __init__(self, **kwargs):
            captured["verify"] = kwargs.get("verify")

        async def aclose(self):
            pass

    monkeypatch.setattr(httpx, "AsyncClient", _FakeAsyncClient)
    try:
        await session._ensure_client()
        assert captured["verify"] is True
    finally:
        await session.aclose()


@pytest.mark.asyncio
async def test_gee_client_uses_ca_bundle_ssl_context(
    monkeypatch, dummy_headers, sample_ca_pem
):
    """EECLIENT_CA_BUNDLE passes an SSLContext to the GEE httpx client."""
    monkeypatch.setenv("SEPAL_HOST", "host.docker.internal")
    monkeypatch.setenv(CA_BUNDLE_ENV, str(sample_ca_pem))
    session = EESession(sepal_headers=dummy_headers)

    captured = {}

    class _FakeAsyncClient:
        def __init__(self, **kwargs):
            captured["verify"] = kwargs.get("verify")

        async def aclose(self):
            pass

    monkeypatch.setattr(httpx, "AsyncClient", _FakeAsyncClient)
    try:
        await session._ensure_client()
        assert isinstance(captured["verify"], ssl.SSLContext)
    finally:
        await session.aclose()


@pytest.mark.asyncio
async def test_sepal_provider_evaluates_tls_per_target_host_at_refresh(
    monkeypatch, dummy_headers, sample_ca_pem
):
    """SepalSessionProvider evaluates TLS per SEPAL host for async and sync refresh."""
    monkeypatch.setenv("SEPAL_HOST", "danielg.sepal.io")
    provider = SepalSessionProvider(dummy_headers)

    # Set CA bundle after provider creation to verify creation-time evaluation.
    monkeypatch.setenv(CA_BUNDLE_ENV, str(sample_ca_pem))

    async_captured = {}
    token_payload = {
        "accessToken": "tok",
        "accessTokenExpiryDate": 9_999_999_999_000,
        "projectId": "proj-1",
    }

    class _FakeAsyncClient:
        def __init__(self, **kwargs):
            async_captured["verify"] = kwargs.get("verify")

        async def __aenter__(self):
            return self

        async def __aexit__(self, *args):
            pass

        async def get(self, url):
            resp = MagicMock()
            resp.status_code = 200
            resp.json.return_value = token_payload
            return resp

    monkeypatch.setattr(httpx, "AsyncClient", _FakeAsyncClient)
    snap = await provider.refresh()
    assert snap.access_token == "tok"
    assert isinstance(async_captured["verify"], ssl.SSLContext)

    sync_captured = {}

    class _FakeSession:
        def __init__(self):
            self.cookies = MagicMock()
            self.verify = None

        def get(self, url):
            sync_captured["verify"] = self.verify
            resp = MagicMock()
            resp.status_code = 200
            resp.json.return_value = token_payload
            return resp

        def close(self):
            pass

    monkeypatch.setattr(requests, "Session", _FakeSession)
    snap_sync = provider.refresh_sync()
    assert snap_sync.access_token == "tok"
    assert sync_captured["verify"] == str(sample_ca_pem)
