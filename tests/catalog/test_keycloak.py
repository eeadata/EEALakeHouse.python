from __future__ import annotations

import os
from collections.abc import Iterator
from typing import Any

import httpx
import pytest
import respx

from eea_datalakehouse.catalog import keycloak
from eea_datalakehouse.catalog.duckdb_engine import DuckDbEngine
from eea_datalakehouse.catalog.errors import CatalogAuthError
from eea_datalakehouse.catalog.settings import PolarisSettings, user_token

REALM = "https://gateway.test/auth/realms/eea_datalakehouse"
DEVICE = f"{REALM}/protocol/openid-connect/auth/device"
TOKEN = f"{REALM}/protocol/openid-connect/token"
# A JWT whose payload is {"preferred_username": "eea-admin"}
JWT = "x.eyJwcmVmZXJyZWRfdXNlcm5hbWUiOiAiZWVhLWFkbWluIn0.y"
ENV = {"KEYCLOAK_URL": REALM}


@pytest.fixture(autouse=True)
def _no_session(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    monkeypatch.setattr(keycloak.time, "sleep", lambda seconds: None)
    monkeypatch.delenv("KEYCLOAK_ACCESS_TOKEN", raising=False)
    keycloak.logout()
    yield
    keycloak.logout()


def _device(**extra: Any) -> httpx.Response:
    return httpx.Response(
        200,
        json={
            "device_code": "dev-123",
            "user_code": "WDJB-MJHT",
            "verification_uri": f"{REALM}/device",
            "verification_uri_complete": f"{REALM}/device?user_code=WDJB-MJHT",
            "expires_in": 600,
            "interval": 5,
            **extra,
        },
    )


def _tokens(access: str = JWT, expires_in: int = 43200) -> httpx.Response:
    return httpx.Response(
        200, json={"access_token": access, "refresh_token": "refresh-1", "expires_in": expires_in}
    )


@respx.mock
def test_device_login_waits_for_the_user_then_holds_the_token() -> None:
    start = respx.post(DEVICE).mock(return_value=_device())
    poll = respx.post(TOKEN).mock(
        side_effect=[
            httpx.Response(400, json={"error": "authorization_pending"}),
            httpx.Response(400, json={"error": "slow_down"}),
            _tokens(),
        ]
    )
    shown: list[str] = []

    session = keycloak.login(environ=ENV, show=shown.append)

    assert dict(x.split("=") for x in start.calls[0].request.content.decode().split("&")) == {
        "client_id": "eea-notebook",
        "scope": "openid",
    }
    form = poll.calls[0].request.content.decode()
    assert "grant_type=urn%3Aietf%3Aparams%3Aoauth%3Agrant-type%3Adevice_code" in form
    assert "device_code=dev-123" in form
    assert shown[0] == (
        f"Sign in to the EEA Lakehouse: open {REALM}/device?user_code=WDJB-MJHT  (code WDJB-MJHT)"
    )
    assert shown[-1] == "signed in as eea-admin"
    assert session.access_token == JWT
    assert keycloak.active()
    assert user_token() == JWT  # every client asks this


@respx.mock
def test_without_a_complete_link_the_code_is_shown() -> None:
    respx.post(DEVICE).mock(
        return_value=httpx.Response(
            200,
            json={"device_code": "d", "user_code": "ABCD", "verification_uri": f"{REALM}/device"},
        )
    )
    respx.post(TOKEN).mock(return_value=_tokens())
    shown: list[str] = []
    keycloak.login(environ=ENV, show=shown.append)
    assert shown[0].startswith(f"Sign in to the EEA Lakehouse: open {REALM}/device and enter ABCD")


@respx.mock
def test_a_refused_sign_in_is_an_auth_error() -> None:
    respx.post(DEVICE).mock(return_value=_device())
    respx.post(TOKEN).mock(
        return_value=httpx.Response(
            400, json={"error": "access_denied", "error_description": "denied"}
        )
    )
    with pytest.raises(CatalogAuthError, match="did not complete: denied"):
        keycloak.login(environ=ENV, show=lambda line: None)
    assert not keycloak.active()


@respx.mock
def test_a_client_without_the_device_flow_says_so() -> None:
    respx.post(DEVICE).mock(return_value=httpx.Response(401, json={"error": "unauthorized_client"}))
    with pytest.raises(CatalogAuthError, match="allow the device-code flow"):
        keycloak.login(environ=ENV, show=lambda line: None)


def test_login_needs_the_realm_url() -> None:
    with pytest.raises(CatalogAuthError, match="KEYCLOAK_URL"):
        keycloak.login(environ={}, show=lambda line: None)


@respx.mock
def test_the_token_is_renewed_before_it_expires() -> None:
    respx.post(DEVICE).mock(return_value=_device())
    refresh = respx.post(TOKEN).mock(
        side_effect=[_tokens(access="first", expires_in=30), _tokens(access="second")]
    )
    keycloak.login(environ=ENV, show=lambda line: None)

    assert keycloak.current_token() == "second"  # 30 s left < the renewal margin
    assert "grant_type=refresh_token" in refresh.calls[1].request.content.decode()
    assert os.environ["KEYCLOAK_ACCESS_TOKEN"] == "second"
    assert keycloak.current_token() == "second"  # not renewed again
    assert refresh.call_count == 2


@respx.mock
def test_a_renewal_that_fails_says_to_sign_in_again() -> None:
    respx.post(DEVICE).mock(return_value=_device())
    respx.post(TOKEN).mock(
        side_effect=[
            _tokens(expires_in=10),
            httpx.Response(
                400, json={"error": "invalid_grant", "error_description": "Session not active"}
            ),
        ]
    )
    keycloak.login(environ=ENV, show=lambda line: None)
    with pytest.raises(CatalogAuthError, match="Session not active.*login\\(\\) again"):
        keycloak.current_token()


def test_logout_forgets_the_session() -> None:
    os.environ["KEYCLOAK_ACCESS_TOKEN"] = "x"
    keycloak.logout()
    assert not keycloak.active()
    assert user_token() is None


def test_duckdb_reconnects_when_the_token_changes() -> None:
    class Connection:
        def __init__(self) -> None:
            self.statements: list[str] = []
            self.closed = False

        def execute(self, sql: str) -> Any:
            self.statements.append(sql)
            return self

        def close(self) -> None:
            self.closed = True

    made: list[Connection] = []
    current = {"token": "first"}

    def connect() -> Connection:
        made.append(Connection())
        return made[-1]

    engine = DuckDbEngine(
        PolarisSettings(uri="http://p"), connect=connect, token_provider=lambda: current["token"]
    )
    engine.execute("SELECT 1")
    engine.execute("SELECT 2")
    current["token"] = "renewed"
    engine.execute("SELECT 3")

    assert len(made) == 2 and made[0].closed
    assert any("TOKEN 'renewed'" in s for s in made[1].statements)
