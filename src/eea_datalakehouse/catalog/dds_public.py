"""`PublicDataClient` — the Document Service's public data store, for `publish` on Polaris.

DDS (``/api/v1/public``, EEA Lakehouse ``Components/DremioDocumentService``) holds
the only write access to the public bucket. It takes the signed-in user's
Keycloak token (``X-Keycloak-Token``) and lets in members of its publishers'
group only (``data_publishers``)::

    GET  /api/v1/public                  — is a store configured, may I publish?
    POST /api/v1/public/files/{folder…}  — Parquet files (multipart "files") into
                                           <prefix>/<folder>/; files of the same
                                           name are replaced, others kept

A folder is lower-case names joined by "/" (``water/bathing/bwd/stations``) —
the same folder DDS gives a catalog table of that name.
"""

from __future__ import annotations

from collections.abc import Callable, Sequence
from pathlib import Path
from typing import Any

import httpx

from .errors import CatalogAuthError, CatalogOperationError
from .settings import user_token

DEFAULT_TIMEOUT = 3600.0  # a large table's upload can take a while


def _message(response: httpx.Response) -> str:
    """DDS' own error message (``{"message": …}``), else the status."""
    try:
        body = response.json()
    except ValueError:
        body = None
    if isinstance(body, dict):
        for key in ("message", "detail"):
            if body.get(key):
                return str(body[key])
    return f"HTTP {response.status_code}"


class PublicDataClient:
    """`config` and `push_files` against DDS at `base_url`, as the signed-in user."""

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
                "publishing needs the Document Service: set DDS_BASE_URL in the kernel environment"
            )
        self._base_url = base_url.rstrip("/")
        self._token_provider = token_provider
        self._owns_http = http is None
        self._http = http or httpx.Client(timeout=timeout, verify=verify)

    def __repr__(self) -> str:
        return f"PublicDataClient(base_url={self._base_url!r})"

    def close(self) -> None:
        if self._owns_http:
            self._http.close()

    def _call(self, method: str, path: str, **kwargs: Any) -> dict[str, Any]:
        token = self._token_provider()
        if not token:
            raise CatalogAuthError(
                "publishing needs your own sign-in (KEYCLOAK_ACCESS_TOKEN is not set)"
            )
        url = f"{self._base_url}/api/v1/public{path}"
        try:
            response = self._http.request(
                method, url, headers={"X-Keycloak-Token": token}, **kwargs
            )
        except httpx.HTTPError as exc:
            raise CatalogOperationError(
                f"the Document Service can't be reached ({self._base_url}): {exc}"
            ) from exc
        if response.status_code in (401, 403):
            raise CatalogAuthError(f"the Document Service refused to publish: {_message(response)}")
        if response.status_code >= 400:
            raise CatalogOperationError(
                f"the Document Service could not publish (HTTP {response.status_code}): "
                f"{_message(response)}"
            )
        return response.json() if response.content else {}

    def config(self) -> dict[str, Any]:
        """``{"configured", "bucket", "prefix", "base_url", "publishers_group", "can_publish"}``."""
        return self._call("GET", "")

    def push_files(
        self, folder: str, files: Sequence[Path], *, description: str = ""
    ) -> dict[str, Any]:
        """Publish local Parquet `files` into the public `folder`, keeping their names.
        ``{"folder", "url", "public_url", "files", "rows", "bytes", "datasets"}``."""
        handles = [path.open("rb") for path in files]
        try:
            return self._call(
                "POST",
                f"/files/{folder.strip('/')}",
                data={"description": description},
                files=[
                    ("files", (path.name, handle, "application/octet-stream"))
                    for path, handle in zip(files, handles, strict=True)
                ],
            )
        finally:
            for handle in handles:
                handle.close()
