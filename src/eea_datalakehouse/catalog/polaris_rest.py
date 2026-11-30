"""`PolarisRestClient` — the Apache Polaris calls the Polaris backend makes.

Two APIs under ``POLARIS_URI`` (``…/api/catalog``):

* the Iceberg REST catalog, ``/v1/{prefix}/…`` — namespaces, tables, views,
  and their properties;
* Polaris' own generic tables, ``/polaris/v1/{prefix}/…`` — a folder of Parquet
  files registered as a read-only table (format ``parquet``), as the EEA
  Lakehouse's Polaris Navigator does.

``{prefix}`` comes from ``GET /v1/config?warehouse=<catalog>`` (the catalog's
name on Polaris), asked once.

**Who is calling.** The signed-in user's own Keycloak token
(``KEYCLOAK_ACCESS_TOKEN``, read on every request — see `settings.user_token`)
when there is one, so Polaris applies that user's grants. Otherwise a Polaris
client-credentials token (``POLARIS_CLIENT_ID``/``_SECRET``, scope
``PRINCIPAL_ROLE:ALL`` — the only scope Polaris accepts), minted from
``/v1/oauth/tokens`` and kept until shortly before it expires.

**Names.** A namespace is a list of parts (``["water", "bwd", "draft"]``); in a
URL the parts are joined with ``\\x1f`` and percent-encoded (``%1F``).

**Errors.** 401/403 raise `CatalogAuthError`; a missing namespace, table or
view raises `PolarisNotFoundError`; anything else `CatalogOperationError` —
each with Polaris' own message when it sent one.
"""

from __future__ import annotations

import time
import urllib.parse
from collections.abc import Callable, Iterator, Mapping, Sequence
from typing import Any

import httpx

from .errors import CatalogAuthError, CatalogOperationError
from .settings import PolarisSettings, tls_verify, user_token

SEP = "\x1f"  # between nested namespace parts in Iceberg REST URLs
DEFAULT_TIMEOUT = 60.0
_TOKEN_MARGIN = 30.0  # seconds: mint a new token this long before the old one expires
_PAGE_SIZE = 1000

PARQUET_FORMAT = "parquet"  # a generic table: a folder of Parquet files, read-only

Namespace = Sequence[str]


class PolarisHttpError(CatalogOperationError):
    """Polaris refused or failed a request; `status` is its HTTP status."""

    def __init__(self, message: str, *, status: int) -> None:
        super().__init__(message)
        self.status = status


class PolarisNotFoundError(PolarisHttpError):
    """Polaris answered 404: the namespace, table or view does not exist."""

    def __init__(self, message: str) -> None:
        super().__init__(message, status=404)


# Statuses that mean "this catalog doesn't offer that" (views or generic tables off).
_NOT_OFFERED = (400, 404, 405, 501)


def ns_param(namespace: Namespace) -> str:
    """`namespace` as one URL path segment / query value: parts joined with ``\\x1f``, encoded."""
    return urllib.parse.quote(SEP.join(namespace), safe="")


def _quote(name: str) -> str:
    return urllib.parse.quote(name, safe="")


def _message(response: httpx.Response) -> str:
    """Polaris' own error message (``{"error": {"message": …}}``), else the status."""
    try:
        body = response.json()
    except ValueError:
        body = None
    if isinstance(body, dict):
        error = body.get("error")
        if isinstance(error, dict) and error.get("message"):
            return str(error["message"])
        if body.get("error_description"):  # the OAuth token endpoint's shape
            return str(body["error_description"])
    text = response.text.strip()
    return text[:300] if text else f"HTTP {response.status_code}"


class PolarisRestClient:
    """Iceberg REST + Polaris generic-table calls for one catalog — see the module docstring.

    `http` lets a test (or a caller with its own transport) pass an
    `httpx.Client`; `token_provider` returns the user's token or None (default:
    `settings.user_token`, reading ``KEYCLOAK_ACCESS_TOKEN``)."""

    def __init__(
        self,
        settings: PolarisSettings,
        *,
        http: httpx.Client | None = None,
        token_provider: Callable[[], str | None] = user_token,
        timeout: float = DEFAULT_TIMEOUT,
    ) -> None:
        self._settings = settings
        self._owns_http = http is None
        self._http = http or httpx.Client(timeout=timeout, verify=tls_verify(settings.ca_file))
        self._token_provider = token_provider
        self._minted: tuple[str, float] | None = None  # (token, renew after)
        self._prefix: str | None = None

    def __repr__(self) -> str:
        return f"PolarisRestClient(uri={self._settings.uri!r}, catalog={self._settings.catalog!r})"

    @property
    def catalog(self) -> str:
        return self._settings.catalog

    def close(self) -> None:
        if self._owns_http:
            self._http.close()

    # -- authentication ---------------------------------------------------

    def token(self) -> str:
        """The bearer token for the next request — see the module docstring."""
        user = self._token_provider()
        if user:
            return user
        if self._minted and time.monotonic() < self._minted[1]:
            return self._minted[0]
        return self._mint()

    def _mint(self) -> str:
        settings = self._settings
        if not settings.client_id or not settings.client_secret:
            raise CatalogAuthError(
                "no Polaris identity: KEYCLOAK_ACCESS_TOKEN (your own sign-in) is not set, and "
                "neither are POLARIS_CLIENT_ID/POLARIS_CLIENT_SECRET"
            )
        try:
            response = self._http.post(
                f"{settings.uri}/v1/oauth/tokens",
                data={
                    "grant_type": "client_credentials",
                    "client_id": settings.client_id,
                    "client_secret": settings.client_secret,
                    "scope": "PRINCIPAL_ROLE:ALL",
                },
            )
        except httpx.HTTPError as exc:
            raise CatalogOperationError(
                f"Polaris can't be reached at {settings.uri}: {exc}"
            ) from exc
        if response.status_code == 404:
            raise CatalogAuthError(
                f"{settings.uri} does not issue Polaris client-credential tokens (a gateway in "
                "front of Polaris may block them): sign in with KEYCLOAK_ACCESS_TOKEN, or reach "
                "Polaris directly"
            )
        if response.status_code >= 400:
            raise CatalogAuthError(
                f"Polaris refused the client credentials of {settings.client_id!r}: "
                f"{_message(response)}"
            )
        body = response.json()
        token = body.get("access_token")
        if not token:
            raise CatalogAuthError("Polaris' token response has no access_token")
        ttl = float(body.get("expires_in") or 3600)
        self._minted = (str(token), time.monotonic() + max(ttl - _TOKEN_MARGIN, 0.0))
        return str(token)

    # -- plumbing -----------------------------------------------------------

    @property
    def prefix(self) -> str:
        """The catalog's URL prefix, from ``/v1/config`` (asked once); its name if not given."""
        if self._prefix is None:
            config = self._send(
                "GET", f"{self._settings.uri}/v1/config", params={"warehouse": self.catalog}
            ).json()
            prefix = (config.get("overrides") or {}).get("prefix") or (
                config.get("defaults") or {}
            ).get("prefix")
            self._prefix = str(prefix) if prefix else self.catalog
        return self._prefix

    def _url(self, path: str, api: str) -> str:
        return f"{self._settings.uri}/{api}/{_quote(self.prefix)}{path}"

    def _send(
        self,
        method: str,
        url: str,
        *,
        json: Any = None,
        params: Mapping[str, str] | None = None,
    ) -> httpx.Response:
        """One request with the current token; a minted token that Polaris
        refuses (401) is minted again once — a user token is not ours to renew."""
        for attempt in (1, 2):
            token = self.token()
            try:
                response = self._http.request(
                    method,
                    url,
                    json=json,
                    params=params,
                    headers={"Authorization": f"Bearer {token}", "Accept": "application/json"},
                )
            except httpx.HTTPError as exc:
                raise CatalogOperationError(
                    f"Polaris can't be reached ({method} {url}): {exc}"
                ) from exc
            minted_refused = (
                response.status_code == 401
                and attempt == 1
                and self._minted is not None
                and self._minted[0] == token
            )
            if minted_refused:
                self._minted = None
                continue
            break
        if response.status_code < 400:
            return response
        where = f"{method} {urllib.parse.urlsplit(url).path}"
        message = _message(response)
        if response.status_code == 401:
            hint = (
                " — your sign-in has expired: sign in to JupyterHub again and restart the kernel"
                if self._token_provider()
                else ""
            )
            raise CatalogAuthError(f"Polaris refused the request ({where}): {message}{hint}")
        if response.status_code == 403:
            raise CatalogAuthError(f"no permission for this in Polaris ({where}): {message}")
        if response.status_code == 404:
            raise PolarisNotFoundError(message)
        raise PolarisHttpError(
            f"Polaris {where} failed (HTTP {response.status_code}): {message}",
            status=response.status_code,
        )

    def _call(
        self,
        method: str,
        path: str,
        *,
        json: Any = None,
        params: Mapping[str, str] | None = None,
        api: str = "v1",
    ) -> Any:
        response = self._send(method, self._url(path, api), json=json, params=params)
        if not response.content:
            return None
        return response.json()

    def _exists(self, path: str) -> bool:
        """``HEAD`` `path`: True on 2xx, False on 404."""
        try:
            self._send("HEAD", self._url(path, "v1"))
        except PolarisNotFoundError:
            return False
        return True

    def _pages(self, path: str, key: str, params: Mapping[str, str] | None = None) -> Iterator[Any]:
        """Every item of the list `key`, following ``next-page-token``."""
        query = dict(params or {})
        while True:
            body = self._call("GET", path, params=query) or {}
            yield from body.get(key) or []
            token = body.get("next-page-token")
            if not token:
                return
            query = {**query, "pageToken": str(token), "pageSize": str(_PAGE_SIZE)}

    # -- namespaces ---------------------------------------------------------

    @staticmethod
    def _ns_path(namespace: Namespace) -> str:
        return f"/namespaces/{ns_param(namespace)}"

    def list_namespaces(self, parent: Namespace = ()) -> list[list[str]]:
        """The namespaces just below `parent` (the top level when empty), as part lists."""
        params = {"parent": SEP.join(parent)} if parent else None
        return [list(ns) for ns in self._pages("/namespaces", "namespaces", params)]

    def namespace_exists(self, namespace: Namespace) -> bool:
        return bool(namespace) and self._exists(self._ns_path(namespace))

    def namespace_properties(self, namespace: Namespace) -> dict[str, str]:
        body = self._call("GET", self._ns_path(namespace)) or {}
        return dict(body.get("properties") or {})

    def create_namespace(
        self, namespace: Namespace, properties: Mapping[str, str] | None = None
    ) -> bool:
        """Create `namespace` (its parent must exist); False if it already did."""
        try:
            self._call(
                "POST",
                "/namespaces",
                json={"namespace": list(namespace), "properties": dict(properties or {})},
            )
        except PolarisHttpError as exc:
            if exc.status == 409:
                return False
            raise
        return True

    def drop_namespace(self, namespace: Namespace) -> None:
        """Delete `namespace` — Polaris refuses one that still holds anything."""
        self._call("DELETE", self._ns_path(namespace))

    def update_namespace_properties(
        self,
        namespace: Namespace,
        updates: Mapping[str, str] | None = None,
        removals: Sequence[str] = (),
    ) -> None:
        self._call(
            "POST",
            f"{self._ns_path(namespace)}/properties",
            json={"updates": dict(updates or {}), "removals": list(removals)},
        )

    # -- tables and views ---------------------------------------------------

    def list_tables(self, namespace: Namespace) -> list[str]:
        """Iceberg table names directly in `namespace`."""
        return [i["name"] for i in self._pages(f"{self._ns_path(namespace)}/tables", "identifiers")]

    def list_views(self, namespace: Namespace) -> list[str]:
        """View names directly in `namespace`; empty where views aren't enabled."""
        try:
            return [
                i["name"] for i in self._pages(f"{self._ns_path(namespace)}/views", "identifiers")
            ]
        except PolarisHttpError as exc:
            # 404 too, as the Navigator does: views off answers it on some servers.
            # Callers list tables first, which reports a missing namespace.
            if exc.status in _NOT_OFFERED:
                return []
            raise

    def _entry_path(self, namespace: Namespace, name: str, kind: str) -> str:
        return f"{self._ns_path(namespace)}/{kind}/{_quote(name)}"

    def table_exists(self, namespace: Namespace, name: str) -> bool:
        return self._exists(self._entry_path(namespace, name, "tables"))

    def view_exists(self, namespace: Namespace, name: str) -> bool:
        try:
            return self._exists(self._entry_path(namespace, name, "views"))
        except PolarisHttpError as exc:
            if exc.status in _NOT_OFFERED:
                return False  # views not enabled here
            raise

    def load_table(self, namespace: Namespace, name: str) -> dict[str, Any]:
        """The table's metadata (``schemas``, ``snapshots``, ``properties``, ``location``…)."""
        body = self._call("GET", self._entry_path(namespace, name, "tables")) or {}
        return dict(body.get("metadata") or {})

    def load_view(self, namespace: Namespace, name: str) -> dict[str, Any]:
        """The view's metadata (``versions``, ``schemas``, ``properties``…)."""
        body = self._call("GET", self._entry_path(namespace, name, "views")) or {}
        return dict(body.get("metadata") or {})

    def drop_table(self, namespace: Namespace, name: str, *, purge: bool = True) -> None:
        """Drop the table; `purge` also deletes its data files (Polaris' default keeps them)."""
        self._call(
            "DELETE",
            self._entry_path(namespace, name, "tables"),
            params={"purgeRequested": "true"} if purge else None,
        )

    def drop_view(self, namespace: Namespace, name: str) -> None:
        self._call("DELETE", self._entry_path(namespace, name, "views"))

    def create_view(
        self,
        namespace: Namespace,
        name: str,
        *,
        sql: str,
        fields: Sequence[Mapping[str, Any]],
        default_namespace: Namespace = (),
        dialect: str = "duckdb",
        other_dialects: Mapping[str, str] | None = None,
        properties: Mapping[str, str] | None = None,
    ) -> None:
        """Register a view: its SQL, and the Iceberg schema `fields` of what it
        returns (``{"id", "name", "type", "required"}`` each). `other_dialects`
        adds the same view's SQL for other engines (dialect → SQL)."""
        representations = [{"type": "sql", "sql": sql, "dialect": dialect}]
        representations += [
            {"type": "sql", "sql": text, "dialect": name}
            for name, text in (other_dialects or {}).items()
        ]
        self._call(
            "POST",
            f"{self._ns_path(namespace)}/views",
            json={
                "name": name,
                "schema": {"type": "struct", "schema-id": 0, "fields": [dict(f) for f in fields]},
                "view-version": {
                    "version-id": 1,
                    "schema-id": 0,
                    "timestamp-ms": int(time.time() * 1000),
                    "summary": {"engine-name": dialect, "engine-version": "eea_datalakehouse"},
                    "default-namespace": list(default_namespace),
                    "representations": representations,
                },
                "properties": dict(properties or {}),
            },
        )

    def _commit_properties(
        self,
        namespace: Namespace,
        name: str,
        kind: str,
        updates: Mapping[str, str],
        removals: Sequence[str],
    ) -> None:
        changes: list[dict[str, Any]] = []
        if updates:
            changes.append({"action": "set-properties", "updates": dict(updates)})
        if removals:
            changes.append({"action": "remove-properties", "removals": list(removals)})
        if changes:
            self._call(
                "POST",
                self._entry_path(namespace, name, kind),
                json={"requirements": [], "updates": changes},
            )

    def update_table_properties(
        self,
        namespace: Namespace,
        name: str,
        updates: Mapping[str, str] | None = None,
        removals: Sequence[str] = (),
    ) -> None:
        self._commit_properties(namespace, name, "tables", updates or {}, removals)

    def update_view_properties(
        self,
        namespace: Namespace,
        name: str,
        updates: Mapping[str, str] | None = None,
        removals: Sequence[str] = (),
    ) -> None:
        self._commit_properties(namespace, name, "views", updates or {}, removals)

    # -- generic tables (read-only Parquet folders) -------------------------

    def _generic_path(self, namespace: Namespace, name: str | None = None) -> str:
        path = f"{self._ns_path(namespace)}/generic-tables"
        return f"{path}/{_quote(name)}" if name else path

    def list_generic(self, namespace: Namespace) -> list[str]:
        """Generic table names in `namespace`; empty where generic tables aren't enabled."""
        try:
            body = self._call("GET", self._generic_path(namespace), api="polaris/v1") or {}
        except PolarisHttpError as exc:
            if exc.status in _NOT_OFFERED:
                return []
            raise
        return [i["name"] for i in body.get("identifiers") or []]

    def load_generic(self, namespace: Namespace, name: str) -> dict[str, Any]:
        """``{"name", "format", "base-location", "doc", "properties"}``."""
        body = self._call("GET", self._generic_path(namespace, name), api="polaris/v1") or {}
        return dict(body.get("table") or {})

    def create_generic(
        self,
        namespace: Namespace,
        name: str,
        *,
        fmt: str,
        base_location: str | None = None,
        doc: str | None = None,
        properties: Mapping[str, str] | None = None,
    ) -> None:
        body: dict[str, Any] = {
            "name": name,
            "format": fmt,
            "doc": doc or None,
            "properties": dict(properties or {}),
        }
        if base_location:
            body["base-location"] = base_location
        self._call("POST", self._generic_path(namespace), json=body, api="polaris/v1")

    def drop_generic(self, namespace: Namespace, name: str) -> None:
        self._call("DELETE", self._generic_path(namespace, name), api="polaris/v1")
