"""`CatalogSearchClient` — the Document Service's catalog search, for `search` on Polaris.

DDS (``/api/v1/catalog-search``, EEA Lakehouse ``Components/DremioDocumentService``) keeps
one index of the Polaris catalog's metadata: names, tags, display names, descriptions,
columns and wiki pages. It answers with the signed-in user's Keycloak token
(``X-Keycloak-Token``) and only with what their grants let them read::

    GET /api/v1/catalog-search?q=…&kind=…&limit=…   — ranked hits

A hit's ``path`` is the list of its parts below the catalog (``["water", "bathing",
"sites"]``); ``match`` says where it matched when not by its name (``tag``, ``column``, or
a ``wiki`` sentence); ``restricted`` marks a namespace the user may see exists but not open.
"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

import httpx

from .dds_public import _message
from .errors import CatalogAuthError, CatalogOperationError
from .settings import user_token

DEFAULT_TIMEOUT = 60.0


class CatalogSearchClient:
    """`search` against DDS at `base_url`, as the signed-in user."""

    def __init__(
        self,
        base_url: str,
        *,
        token_provider: Callable[[], str | None] = user_token,
        http: httpx.Client | None = None,
        timeout: float = DEFAULT_TIMEOUT,
        verify: str | bool = True,
    ) -> None:
        if not base_url:
            raise CatalogOperationError(
                "search needs the Document Service: set DDS_BASE_URL in the kernel environment"
            )
        self._base_url = base_url.rstrip("/")
        self._token_provider = token_provider
        self._owns_http = http is None
        self._http = http or httpx.Client(timeout=timeout, verify=verify)

    def __repr__(self) -> str:
        return f"CatalogSearchClient(base_url={self._base_url!r})"

    def close(self) -> None:
        if self._owns_http:
            self._http.close()

    def search(
        self, query: str, *, kind: str | None = None, limit: int = 50
    ) -> list[dict[str, Any]]:
        """The hits for `query`, best first (see the module docstring for their shape)."""
        token = self._token_provider()
        if not token:
            raise CatalogAuthError(
                "search needs your own sign-in (KEYCLOAK_ACCESS_TOKEN is not set)"
            )
        params: dict[str, str | int] = {"q": query, "limit": limit}
        if kind:
            params["kind"] = kind
        try:
            response = self._http.get(
                f"{self._base_url}/api/v1/catalog-search",
                params=params,
                headers={"X-Keycloak-Token": token},
            )
        except httpx.HTTPError as exc:
            raise CatalogOperationError(
                f"the Document Service can't be reached ({self._base_url}): {exc}"
            ) from exc
        if response.status_code == 401:
            raise CatalogAuthError(f"the Document Service refused the search: {_message(response)}")
        if response.status_code == 503:
            raise CatalogOperationError(
                f"catalog search is not available on the Document Service: {_message(response)}"
            )
        if response.status_code >= 400:
            raise CatalogOperationError(
                f"the search failed (HTTP {response.status_code}): {_message(response)}"
            )
        hits = response.json().get("hits")
        return hits if isinstance(hits, list) else []
