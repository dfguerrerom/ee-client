from __future__ import annotations

from typing import Any, Dict, Literal, Optional, Union

import os
import asyncio
import httpx
import logging
from contextlib import asynccontextmanager
from urllib.parse import urlparse

from eeclient.exceptions import EEClientError, EERestException
from eeclient.helpers import get_tls_verify_for_httpx
from eeclient.models import GEEHeaders, SepalHeaders
from eeclient.credential_mixin import CredentialMixin
from eeclient.loopstate import (
    QPS_LIMIT,
    AsyncSingleFlight,
    LoopResourceRegistry,
    LoopResources,
    SimpleRateLimiter,
    await_remote_close,
    release_sockets,
)

import eeclient.export as _export_module
import eeclient.data as _operations_module
import eeclient.tasks as _tasks_module

from eeclient.interfaces import (
    _ModuleProxy,
    ExportProtocol,
    OperationsProtocol,
    TasksProtocol,
    expose_module_methods,
)

logger = logging.getLogger("eeclient")

# Default values that won't raise exceptions during import
EARTH_ENGINE_API_URL = "https://earthengine.googleapis.com/v1alpha"
_EARTH_ENGINE_HOST = urlparse(EARTH_ENGINE_API_URL).hostname

# Rate limits, expired auth and service unavailability
RETRYABLE_CODES = (429, 401, 502, 503, 504)


class EESession(CredentialMixin):
    def __init__(
        self,
        sepal_headers: Optional[SepalHeaders] = None,
        enforce_project_id: bool = True,
        *,
        _provider=None,
    ):
        """Session for the Earth Engine REST API with pluggable authentication.

        Provide a credential source: ``sepal_headers`` for the SEPAL session
        path, or use an ``EESession.from_*()`` factory / ``from_default()`` for
        service-account, ``EARTHENGINE_TOKEN``, OAuth or ADC sources. A bare
        ``EESession()`` with no source raises ``EEClientError``.

        Args:
            sepal_headers (Optional[SepalHeaders]): SEPAL session headers; omit
                and use a factory / ``from_default()`` for other sources.
            enforce_project_id (bool, optional): If set, the project id is not
                overwritten on refresh. Defaults to True.

        Raises:
            EEClientError: If no credential source is provided.
        """
        # Locks, semaphores, tasks and transports each bind to one event loop,
        # so they are scoped per loop; the session keeps only what survives one.
        self._loops = LoopResourceRegistry()
        self._rate = SimpleRateLimiter(QPS_LIMIT)
        self._credential_refresh = AsyncSingleFlight()

        self.enforce_project_id = enforce_project_id
        super().__init__(sepal_headers, provider=_provider)

        self.logger = logging.getLogger(f"eeclient.{self.user}")
        self.logger.debug(
            "EESession initialized"
            if self._credentials
            else (
                "EESession created without credentials. "
                "Call initialize() or use create() to fetch credentials."
            )
        )

    def _resources(self) -> LoopResources:
        """The asyncio state belonging to the running loop."""
        return self._loops.current()

    @property
    def _assets_cache(self):
        """The response cache of the running loop.

        Cached entries hold in-flight ``asyncio.Task`` objects, which only the
        loop that scheduled them can await, so the cache follows the loop.
        """
        return self._resources().cache

    async def set_credentials(self) -> None:
        """Refresh shared credentials once across every loop using the session."""
        await self._credential_refresh.run(super().set_credentials)

    async def initialize(self) -> "EESession":
        """Asynchronously initialize the session by fetching credentials if needed.

        This method can be called after creating a session to ensure it has
        valid credentials.

        Returns:
            EESession: The initialized session (self)
        """
        if not self._credentials:
            await self.set_credentials()
        return self

    @classmethod
    async def create(
        cls,
        sepal_headers: Optional[SepalHeaders] = None,
        enforce_project_id: bool = True,
    ):
        """Asynchronously create an EESession instance.

        Args:
            sepal_headers (Optional[SepalHeaders]): SEPAL headers for SEPAL
                session mode (required here). For other sources use an
                EESession.from_*() factory, or EESession.from_default().
            enforce_project_id (bool, optional): If set, it cannot be changed.
                Defaults to True.

        Returns:
            EESession: An initialized session with valid credentials
        """
        session = cls(sepal_headers, enforce_project_id)
        return await session.initialize()

    # -- Agnostic credential factories -------------------------------------
    @classmethod
    def from_google_credentials(
        cls,
        creds,
        *,
        project=None,
        enforce_project_id=True,
        _auth_mode="oauth",
        _auth_source="google_credentials",
    ) -> "EESession":
        """Build a session from a live ``google.auth`` Credentials object."""
        from eeclient.providers import GoogleAuthProvider

        provider = GoogleAuthProvider(
            creds, project, auth_mode=_auth_mode, auth_source=_auth_source
        )
        session = cls(enforce_project_id=enforce_project_id, _provider=provider)
        session.set_credentials_sync()  # eager load (factories are the sync path, D6)
        return session

    @classmethod
    def from_service_account(
        cls, info_or_path, *, project=None, scopes=None, enforce_project_id=True
    ) -> "EESession":
        """Build a session from a service-account key (dict or file path)."""
        from eeclient.providers import DEFAULT_SCOPES, _service_account_credentials

        creds, sa_project = _service_account_credentials(
            info_or_path, scopes or DEFAULT_SCOPES
        )
        return cls.from_google_credentials(
            creds,
            project=project or sa_project,
            enforce_project_id=enforce_project_id,
            _auth_mode="service_account",
            _auth_source="service_account",
        )

    @classmethod
    def from_earthengine_token(
        cls, *, project=None, enforce_project_id=True
    ) -> "EESession":
        """Build a session from ``EARTHENGINE_TOKEN``, else the EE OAuth file."""
        from eeclient.providers import (
            DEFAULT_SCOPES,
            _credentials_from_earthengine_token,
            _google_auth_mode,
            _oauth_credentials_from_ee_file,
        )

        raw = os.getenv("EARTHENGINE_TOKEN")
        if raw:
            creds, tok_project = _credentials_from_earthengine_token(
                raw, DEFAULT_SCOPES
            )
            mode, source = _google_auth_mode(creds), "earthengine_token"
        else:
            creds, tok_project = _oauth_credentials_from_ee_file(DEFAULT_SCOPES)
            mode, source = "oauth", "ee_oauth_file"
        return cls.from_google_credentials(
            creds,
            project=project or tok_project,
            enforce_project_id=enforce_project_id,
            _auth_mode=mode,
            _auth_source=source,
        )

    @classmethod
    def from_application_default(
        cls, *, project=None, scopes=None, enforce_project_id=True
    ) -> "EESession":
        """Build a session from Application Default Credentials (opt-in ADC)."""
        from eeclient.providers import DEFAULT_SCOPES, _application_default_credentials

        creds, adc_project = _application_default_credentials(scopes or DEFAULT_SCOPES)
        return cls.from_google_credentials(
            creds,
            project=project or adc_project,
            enforce_project_id=enforce_project_id,
            _auth_mode="adc",
            _auth_source="application_default",
        )

    @classmethod
    def from_sepal_headers(cls, headers, *, enforce_project_id=True) -> "EESession":
        """Build a session from SEPAL headers (names the existing path)."""
        return cls(headers, enforce_project_id=enforce_project_id)

    @classmethod
    def from_default(
        cls, *, enforce_project_id=True, allow_service_account_file=False
    ) -> "EESession":
        """Resolve credentials from the environment — explicit opt-in.

        Walks local sources only (SEPAL file, ``EARTHENGINE_TOKEN``, Earth Engine
        OAuth file) and fails closed in a SEPAL context. ADC is not included —
        use ``from_application_default()``. This is opt-in: a bare ``EESession()``
        does not auto-resolve; the caller must pick a source.

        ``allow_service_account_file`` opts in to a service-account key at the
        Earth Engine credentials path; refused by default (a shared identity).

        Construction does no network I/O — the token refresh is deferred to
        ``await initialize()`` / the first ``get_headers()`` so async callers are
        not blocked (use ``set_credentials_sync()`` for a synchronous refresh).
        """
        from eeclient.providers import resolve_default_provider

        provider = resolve_default_provider(
            allow_service_account_file=allow_service_account_file
        )
        return cls(enforce_project_id=enforce_project_id, _provider=provider)

    async def get_assets_folder(self) -> str:
        if self.needs_credentials_refresh():
            await self.set_credentials()
        return f"projects/{self.project_id}/assets/"

    def get_current_headers(self) -> GEEHeaders:
        """Get current headers without refreshing credentials"""
        if not self._credentials:
            raise EEClientError("No credentials available")

        self.logger.debug(f"Getting headers with project id: {self.project_id}")

        # Get username based on authentication mode
        username = (
            self.sepal_user_data.username
            if hasattr(self, "sepal_user_data") and self.sepal_user_data
            else self.user
        )

        data = {
            "x-goog-user-project": self.project_id,
            "Authorization": f"Bearer {self.access_token}",
            "Username": username,
        }

        return GEEHeaders.model_validate(data)

    async def get_headers(self):
        # Only one task refreshes the token; others wait briefly.
        if self.needs_credentials_refresh():
            async with self._resources().auth_refresh_lock:
                if self.needs_credentials_refresh():  # double-check after lock
                    await self.set_credentials()
        return self.get_current_headers()

    async def _ensure_client(self) -> httpx.AsyncClient:
        resources = self._resources()
        if resources.client is None:
            async with resources.client_lock:
                if resources.client is None:
                    resources.client = httpx.AsyncClient(
                        http2=True,
                        timeout=httpx.Timeout(connect=60, read=360, write=60, pool=60),
                        limits=httpx.Limits(
                            max_connections=40, max_keepalive_connections=20
                        ),
                        verify=get_tls_verify_for_httpx(_EARTH_ENGINE_HOST),
                    )
        return resources.client

    @asynccontextmanager
    async def get_client(self):
        client = await self._ensure_client()
        yield client

    async def aclose(self):
        """Full teardown: every loop's async transport plus the sync resources.

        Callable from any loop that has driven the session. Only the loop that
        opened a transport may close it, so the running loop's client is closed
        here and another live loop's client is handed back to that loop; loops
        that can no longer run have their sockets released directly.
        """
        try:
            here = asyncio.get_running_loop()
        except RuntimeError:
            here = None

        remote_closes = []
        try:
            for loop, resources in self._loops.drain():
                client = resources.client
                resources.client = None
                resources.cache.clear()
                if client is None:
                    continue
                if loop is here:
                    await client.aclose()
                    continue

                close = client.aclose()
                try:
                    future = asyncio.run_coroutine_threadsafe(close, loop)
                except RuntimeError:
                    close.close()
                    release_sockets(client)
                else:
                    remote_closes.append(await_remote_close(client, loop, future))

            if remote_closes:
                await asyncio.gather(*remote_closes)
        finally:
            self.close()

    async def rest_call(
        self,
        method: Literal["GET", "POST", "DELETE"],
        url: str,
        data: Optional[Dict] = None,
        params: Optional[Dict] = None,
        max_attempts: int = 4,
        initial_wait: float = 1,
        max_wait: float = 60,
        raw: bool = False,
    ) -> Union[Dict[str, Any], bytes]:
        """Async REST call with retry logic.

        ``raw=True`` returns the response body as bytes instead of decoding it
        as JSON, for endpoints that answer with an image rather than a
        document (``image:computePixels``). Errors are unaffected: the failure
        path already inspects ``Content-Type`` before parsing.

        A failure that will be retried logs at WARNING; ERROR is logged once,
        when the call fails for good.
        """

        attempt = 0

        while attempt < max_attempts:
            try:
                headers = (await self.get_headers()).model_dump(by_alias=True)
                url_with_project = self.set_url_project(url)

                async with self._resources().inflight:
                    await self._rate.acquire()
                    async with self.get_client() as client:

                        if "assets" not in url_with_project:
                            # Do not log assets requests
                            self.logger.debug(
                                f"Making async  {method} request to {url_with_project}"
                            )
                        response = await client.request(
                            method,
                            url_with_project,
                            json=data,
                            params=params,
                            headers=headers,
                        )

                        if response.status_code >= 400:
                            if "application/json" in response.headers.get(
                                "Content-Type", ""
                            ):
                                error_data = response.json().get("error", {})
                                raise EERestException(error_data)
                            else:
                                error_data = {
                                    "code": response.status_code,
                                    "message": response.reason_phrase
                                    or "Unknown HTTP error",
                                    "status": response.status_code,
                                }
                                raise EERestException(error_data)

                        if raw:
                            return response.content

                        try:
                            return response.json()
                        except Exception as e:
                            self.logger.debug(
                                f"Response content: {response.text[:500]}..."
                            )
                            raise EERestException(
                                {
                                    "code": 500,
                                    "message": f"Invalid JSON response: {str(e)}",
                                    "status": response.status_code,
                                }
                            )

            except EERestException as e:
                failure = f"{e.message} (code {e.code}, status {e.status})"
                if e.details:
                    failure += f", details: {e.details}"

                if e.code not in RETRYABLE_CODES:
                    self.logger.error(f"Request failed: {failure}")
                    raise

                attempt += 1
                if attempt >= max_attempts:
                    self.logger.error(
                        f"Request failed, max retry attempts reached "
                        f"({attempt}/{max_attempts}): {failure}"
                    )
                    if e.code == 401:
                        # Only expiry triggers a refresh elsewhere, so the next
                        # call would send the same rejected token
                        await self.set_credentials()
                    if e.code in (429, 401):
                        raise EERestException(
                            {
                                "code": e.code,
                                "message": f"Max retry attempts reached: {e.message}",
                            }
                        ) from e
                    raise

                wait_time = min(initial_wait * (2**attempt), max_wait)
                self.logger.warning(
                    f"Request failed on attempt {attempt}/{max_attempts}, "
                    f"retrying in {wait_time} seconds: {failure}"
                )

                if e.code == 401:
                    await self.set_credentials()

                await asyncio.sleep(wait_time)

            except httpx.HTTPError as e:
                failure = f"{type(e).__name__}: {e}"

                attempt += 1
                if attempt >= max_attempts:
                    self.logger.error(
                        f"Network error, max retry attempts reached "
                        f"({attempt}/{max_attempts}): {failure}"
                    )
                    raise

                wait_time = min(initial_wait * (2**attempt), max_wait)
                self.logger.warning(
                    f"Network error on attempt {attempt}/{max_attempts}, "
                    f"retrying in {wait_time} seconds: {failure}"
                )
                await asyncio.sleep(wait_time)

            except Exception as e:
                error_type = type(e).__name__
                failure = f"{error_type}: {e}"

                import traceback

                self.logger.debug(f"Traceback: {traceback.format_exc()}")

                # Only retry for potentially recoverable errors
                if error_type in ["JSONDecodeError", "TimeoutError", "ConnectionError"]:
                    attempt += 1
                    if attempt < max_attempts:
                        wait_time = min(initial_wait * (2**attempt), max_wait)
                        self.logger.warning(
                            f"Unexpected error on attempt {attempt}/{max_attempts}, "
                            f"retrying in {wait_time} seconds: {failure}"
                        )
                        await asyncio.sleep(wait_time)
                        continue

                self.logger.error(f"Unexpected error in rest_call: {failure}")
                raise

        # Only reachable when max_attempts allows no attempt at all
        raise EERestException(
            {
                "code": 500,
                "message": "Max retry attempts reached with unknown error",
            }
        )

    def set_url_project(self, url: str) -> str:
        """Set the API URL with the project id"""

        return url.format(
            earth_engine_api_url=EARTH_ENGINE_API_URL, project=self.project_id
        )

    @property
    def export(self) -> ExportProtocol:
        return _ModuleProxy(self, _export_module)  # type: ignore

    @property
    def operations(self) -> OperationsProtocol:
        return _ModuleProxy(self, _operations_module)  # type: ignore

    @property
    def tasks(self) -> TasksProtocol:
        return _ModuleProxy(self, _tasks_module)  # type: ignore


expose_module_methods(_ModuleProxy, _export_module)
expose_module_methods(_ModuleProxy, _operations_module)
expose_module_methods(_ModuleProxy, _tasks_module)
