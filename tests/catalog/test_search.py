"""`search`: the Document Service's catalog index, through PolarisCatalog and CatalogSession."""

from __future__ import annotations

from types import SimpleNamespace
from typing import Any, cast

import httpx
import pytest
import respx

from eea_datalakehouse.catalog.client import Catalog
from eea_datalakehouse.catalog.dds_search import CatalogSearchClient
from eea_datalakehouse.catalog.duckdb_engine import DuckDbEngine
from eea_datalakehouse.catalog.errors import CatalogAuthError, CatalogOperationError
from eea_datalakehouse.catalog.polaris import PolarisCatalog
from eea_datalakehouse.catalog.polaris_rest import PolarisRestClient
from eea_datalakehouse.catalog.session import CatalogSession
from eea_datalakehouse.catalog.settings import PolarisSettings

from .polaris_fakes import FakePolarisRest

DDS = "http://dds.test"
SETTINGS = PolarisSettings(uri="http://polaris.test/api/catalog", catalog="eea_lakehouse",
                           dds_base_url=DDS)
HITS: list[dict[str, Any]] = [
    {"path": ["water", "bathing", "sites"], "ns": ["water", "bathing"], "name": "sites",
     "kind": "table", "display_name": "", "comment": "Bathing sites", "tags": ["public"],
     "match": {"field": "column", "snippet": "country_code"}},
    {"path": ["secret"], "ns": ["secret"], "name": None, "kind": "namespace", "restricted": True},
]


def _catalog(token: str | None = "user-jwt") -> PolarisCatalog:
    searcher = CatalogSearchClient(DDS, token_provider=lambda: token)
    engine = cast(DuckDbEngine, SimpleNamespace(close=lambda: None))
    return PolarisCatalog(SETTINGS, rest=cast(PolarisRestClient, FakePolarisRest()),
                          engine=engine, searcher=searcher)


@respx.mock
def test_search_asks_dds_as_the_user_and_returns_full_paths() -> None:
    route = respx.get(f"{DDS}/api/v1/catalog-search").mock(
        return_value=httpx.Response(200, json={"hits": HITS, "truncated": False}))
    hits = _catalog().search("country", kind="table", limit=5)
    request = route.calls.last.request
    assert request.headers["X-Keycloak-Token"] == "user-jwt"
    assert dict(request.url.params) == {"q": "country", "limit": "5", "kind": "table"}
    assert hits[0] == {"path": "eea_lakehouse.water.bathing.sites", "kind": "table",
                       "display_name": "", "description": "Bathing sites", "tags": ["public"],
                       "matched": "column", "snippet": "country_code", "restricted": False}
    assert hits[1]["path"] == "eea_lakehouse.secret"
    assert hits[1]["restricted"] is True


@respx.mock
def test_search_errors_are_said_plainly() -> None:
    respx.get(f"{DDS}/api/v1/catalog-search").mock(
        return_value=httpx.Response(503, json={"message": "catalog search is not configured"}))
    with pytest.raises(CatalogOperationError, match="not configured"):
        _catalog().search("x")
    respx.get(f"{DDS}/api/v1/catalog-search").mock(
        return_value=httpx.Response(401, json={"message": "expired"}))
    with pytest.raises(CatalogAuthError, match="expired"):
        _catalog().search("x")
    with pytest.raises(CatalogAuthError, match="sign-in"):
        _catalog(token=None).search("x")


@respx.mock
def test_session_search_is_a_dataframe() -> None:
    respx.get(f"{DDS}/api/v1/catalog-search").mock(
        return_value=httpx.Response(200, json={"hits": HITS, "truncated": False}))
    frame = CatalogSession(_catalog()).search("country")
    assert list(frame.columns) == ["path", "kind", "display_name", "description", "tags",
                                   "matched", "snippet", "restricted"]
    assert frame["path"].tolist() == ["eea_lakehouse.water.bathing.sites", "eea_lakehouse.secret"]


def test_search_on_dremio_says_it_is_polaris_only() -> None:
    catalog = Catalog.__new__(Catalog)  # no connection needed to refuse
    with pytest.raises(CatalogOperationError, match="Polaris catalog only"):
        catalog.search("x")
