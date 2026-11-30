"""Sign in to the EEA Lakehouse Keycloak from a notebook or script — the device-code flow.

Inside the stack's JupyterLab the signed-in user's token is already in
``KEYCLOAK_ACCESS_TOKEN``. Anywhere else (a laptop, the debugger notebooks),
`login` gets one::

    from eea_datalakehouse.catalog.keycloak import login
    login()   # prints a link and a code; sign in there, in any browser

It uses OAuth 2.0 device authorization (RFC 8628) with a public client of the
realm (``KEYCLOAK_CLIENT_ID``, default ``eea-notebook``, which must allow the
device-code flow and give the lakehouse's audiences and ``principal_roles`` claim,
as the ``jupyterlab`` client does). No password goes through this code.

Afterwards `settings.user_token` returns this session's access token — so
Polaris, DuckDB, the Document Service, the Flight gateway and RustFS STS all act
as you — and renews it with the refresh token shortly before it expires, for as
long as Keycloak's session lasts. `logout` ends it.

Settings: ``KEYCLOAK_URL`` — the realm's URL, e.g.
``https://172.28.1.6:31443/auth/realms/eea_datalakehouse``; ``KEYCLOAK_CLIENT_ID``;
``LAKEHOUSE_CA_FILE`` when Keycloak's certificate is signed by the stack's own CA.
"""

from __future__ import annotations

import os
import threading
import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Any

import httpx

from .errors import CatalogAuthError
from .settings import lakehouse_ca_file, tls_verify

DEFAULT_CLIENT_ID = "eea-notebook"
_DEVICE_GRANT = "urn:ietf:params:oauth:grant-type:device_code"
_RENEW_MARGIN = 60.0  # seconds before expiry when the access token is renewed
_ENV_TOKEN = "KEYCLOAK_ACCESS_TOKEN"


@dataclass
class KeycloakSession:
    """A signed-in user's tokens and where to renew them."""

    realm_url: str
    client_id: str
    access_token: str
    refresh_token: str | None
    expires_at: float  # time.monotonic() when the access token expires
    verify: str | bool = True

    def __repr__(self) -> str:  # never the tokens
        return f"KeycloakSession(realm_url={self.realm_url!r}, client_id={self.client_id!r})"

    @property
    def token_url(self) -> str:
        return f"{self.realm_url}/protocol/openid-connect/token"


_session: KeycloakSession | None = None
_lock = threading.Lock()


def _env(environ: Mapping[str, str] | None) -> Mapping[str, str]:
    return os.environ if environ is None else environ


def _error(response: httpx.Response) -> str:
    try:
        body = response.json()
    except ValueError:
        return f"HTTP {response.status_code}"
    return str(body.get("error_description") or body.get("error") or response.status_code)


def _session_from(
    body: Mapping[str, Any], realm_url: str, client_id: str, verify: str | bool
) -> KeycloakSession:
    return KeycloakSession(
        realm_url=realm_url,
        client_id=client_id,
        access_token=str(body["access_token"]),
        refresh_token=body.get("refresh_token"),
        expires_at=time.monotonic() + float(body.get("expires_in") or 300),
        verify=verify,
    )


def login(
    realm_url: str | None = None,
    client_id: str | None = None,
    *,
    environ: Mapping[str, str] | None = None,
    show: Callable[[str], None] = print,
    http: httpx.Client | None = None,
    timeout: float | None = None,
) -> KeycloakSession:
    """Sign in with the device-code flow — see the module docstring. Shows the
    link and code with `show`, waits until you have signed in (or the code
    expires), and makes the session the one `settings.user_token` returns."""
    global _session
    env = _env(environ)
    realm_url = (realm_url or env.get("KEYCLOAK_URL") or "").rstrip("/")
    if not realm_url:
        raise CatalogAuthError(
            "KEYCLOAK_URL is not set — the realm's URL, e.g. "
            "https://<gateway>/auth/realms/eea_datalakehouse"
        )
    client_id = client_id or env.get("KEYCLOAK_CLIENT_ID") or DEFAULT_CLIENT_ID
    verify = tls_verify(lakehouse_ca_file(env))
    client = http or httpx.Client(timeout=30, verify=verify)
    try:
        start = client.post(
            f"{realm_url}/protocol/openid-connect/auth/device",
            data={"client_id": client_id, "scope": "openid"},
        )
        if start.status_code >= 400:
            raise CatalogAuthError(
                f"Keycloak refused to start a device login for client {client_id!r}: "
                f"{_error(start)} — the client must exist in the realm and allow the "
                "device-code flow"
            )
        device = start.json()
        link = device.get("verification_uri_complete") or device["verification_uri"]
        show(
            f"Sign in to the EEA Lakehouse: open {link}"
            + ("" if "verification_uri_complete" in device else f" and enter {device['user_code']}")
            + f"  (code {device['user_code']})"
        )
        interval = float(device.get("interval") or 5)
        deadline = time.monotonic() + float(timeout or device.get("expires_in") or 600)
        while True:
            if time.monotonic() > deadline:
                raise CatalogAuthError("the sign-in was not completed in time — run login() again")
            time.sleep(interval)
            answer = client.post(
                f"{realm_url}/protocol/openid-connect/token",
                data={
                    "grant_type": _DEVICE_GRANT,
                    "device_code": device["device_code"],
                    "client_id": client_id,
                },
            )
            if answer.status_code < 400:
                break
            error = (answer.json() if answer.content else {}).get("error")
            if error == "authorization_pending":
                continue
            if error == "slow_down":
                interval += 5
                continue
            raise CatalogAuthError(f"the sign-in did not complete: {_error(answer)}")
        session = _session_from(answer.json(), realm_url, client_id, verify)
    finally:
        if http is None:
            client.close()
    with _lock:
        _session = session
    if environ is None:
        os.environ[_ENV_TOKEN] = session.access_token
    show(f"signed in as {_username(session.access_token) or 'unknown'}")
    return session


def _username(token: str) -> str | None:
    from .object_store import token_username

    return token_username(token)


def _renew(session: KeycloakSession, http: httpx.Client | None = None) -> KeycloakSession:
    if not session.refresh_token:
        raise CatalogAuthError("your sign-in expired and can't be renewed — run login() again")
    client = http or httpx.Client(timeout=30, verify=session.verify)
    try:
        response = client.post(
            session.token_url,
            data={
                "grant_type": "refresh_token",
                "refresh_token": session.refresh_token,
                "client_id": session.client_id,
            },
        )
    finally:
        if http is None:
            client.close()
    if response.status_code >= 400:
        raise CatalogAuthError(
            f"your sign-in could not be renewed ({_error(response)}) — run login() again"
        )
    return _session_from(response.json(), session.realm_url, session.client_id, session.verify)


def current_token(http: httpx.Client | None = None) -> str | None:
    """The signed-in session's access token, renewed when it is about to expire;
    None when `login` was not used."""
    global _session
    with _lock:
        session = _session
        if session is None:
            return None
        if time.monotonic() > session.expires_at - _RENEW_MARGIN:
            session = _session = _renew(session, http)
            os.environ[_ENV_TOKEN] = session.access_token
        return session.access_token


def logout() -> None:
    """Forget the session (the token in ``KEYCLOAK_ACCESS_TOKEN`` too)."""
    global _session
    with _lock:
        _session = None
    os.environ.pop(_ENV_TOKEN, None)


def active() -> bool:
    return _session is not None
