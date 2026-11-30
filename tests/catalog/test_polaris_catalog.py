from __future__ import annotations

from typing import Any, cast

import pytest

from eea_datalakehouse.catalog.duckdb_engine import DuckDbEngine
from eea_datalakehouse.catalog.errors import CatalogOperationError
from eea_datalakehouse.catalog.polaris import PolarisCatalog
from eea_datalakehouse.catalog.polaris_rest import PolarisRestClient
from eea_datalakehouse.catalog.session import (
    CatalogSession,
    CatalogSessionError,
)
from eea_datalakehouse.catalog.settings import PolarisSettings

from .polaris_fakes import FakePolarisRest

SETTINGS = PolarisSettings(uri="http://polaris.test/api/catalog")
AREA = "eea_lakehouse.water.bathing.bwd"


def _catalog(rest: FakePolarisRest | None = None) -> tuple[PolarisCatalog, FakePolarisRest]:
    rest = rest or FakePolarisRest()
    engine = DuckDbEngine(SETTINGS, connect=lambda: None, token_provider=lambda: "t")
    catalog = PolarisCatalog(SETTINGS, rest=cast(PolarisRestClient, rest), engine=engine)
    return catalog, rest


def _bwd() -> FakePolarisRest:
    return (
        FakePolarisRest()
        .add_table("water.bathing.bwd.draft.stations")
        .add_table("water.bathing.bwd.draft.raw.samples")
        .add_view("water.bathing.bwd.draft.latest_samples")
        .add_parquet("water.bathing.bwd.reference.countries")
        .add_namespace("water", "bathing", "bwd", "versions")
    )


def test_root_is_the_catalog_name() -> None:
    catalog, _ = _catalog()
    assert catalog.root == "eea_lakehouse"
    assert CatalogSession(catalog).get_context() == "eea_lakehouse"


def test_parts_and_path_of() -> None:
    catalog, _ = _catalog()
    assert catalog.parts("eea_lakehouse") == []
    assert catalog.parts("eea_lakehouse.water.bwd") == ["water", "bwd"]
    assert catalog.path_of(["water", "bwd"]) == "eea_lakehouse.water.bwd"


@pytest.mark.parametrize("path", ["catalog.water", "eea_lakehousex.water", "eea_lakehouse..a"])
def test_paths_outside_the_catalog_are_refused(path: str) -> None:
    catalog, _ = _catalog()
    with pytest.raises(CatalogOperationError):
        catalog.parts(path)


def test_exists_and_is_folder() -> None:
    catalog, _ = _catalog(_bwd())

    assert catalog.is_folder("eea_lakehouse")
    assert catalog.is_folder(f"{AREA}.draft")
    assert not catalog.is_folder(f"{AREA}.draft.stations")
    for present in (
        AREA,
        f"{AREA}.draft.stations",
        f"{AREA}.draft.latest_samples",
        f"{AREA}.reference.countries",
    ):
        assert catalog.exists(present), present
    assert not catalog.exists(f"{AREA}.draft.nope")
    assert not catalog.exists("eea_lakehouse.nowhere.x")


def test_entry_kind() -> None:
    catalog, _ = _catalog(_bwd())

    assert catalog.entry_kind(f"{AREA}.draft.stations", idempotency_key="k") == "TABLE"
    assert catalog.entry_kind(f"{AREA}.draft.latest_samples", idempotency_key="k") == "VIEW"
    assert catalog.entry_kind(f"{AREA}.reference.countries", idempotency_key="k") == "TABLE"
    assert catalog.entry_exists(f"{AREA}.draft.stations", idempotency_key="k")
    assert not catalog.entry_exists(f"{AREA}.draft", idempotency_key="k")
    with pytest.raises(CatalogOperationError, match="does not exist"):
        catalog.entry_kind(f"{AREA}.draft.nope", idempotency_key="k")


def test_require_table_or_view() -> None:
    catalog, _ = _catalog(_bwd())

    catalog.require_table_or_view(f"{AREA}.draft.stations", "schema")
    with pytest.raises(CatalogOperationError, match="is a folder"):
        catalog.require_table_or_view(f"{AREA}.draft", "schema")
    with pytest.raises(CatalogOperationError, match="does not exist"):
        catalog.require_table_or_view(f"{AREA}.draft.nope", "schema")


def test_list_dataset_kinds_walks_every_level_sorted() -> None:
    catalog, _ = _catalog(_bwd())

    assert catalog.list_dataset_kinds(AREA) == [
        (f"{AREA}.draft.latest_samples", "VIEW"),
        (f"{AREA}.draft.raw.samples", "TABLE"),
        (f"{AREA}.draft.stations", "TABLE"),
        (f"{AREA}.reference.countries", "TABLE"),
    ]
    assert catalog.list_datasets(f"{AREA}.draft.raw") == [f"{AREA}.draft.raw.samples"]
    assert catalog.list_datasets(f"{AREA}.versions") == []


def test_list_from_the_root() -> None:
    catalog, _ = _catalog(FakePolarisRest().add_table("air.aq.t").add_table("water.w.t"))
    assert catalog.list_datasets("eea_lakehouse") == [
        "eea_lakehouse.air.aq.t",
        "eea_lakehouse.water.w.t",
    ]


def test_list_of_a_table_is_that_table() -> None:
    catalog, _ = _catalog(_bwd())
    assert catalog.list_dataset_kinds(f"{AREA}.draft.stations") == [
        (f"{AREA}.draft.stations", "TABLE")
    ]
    with pytest.raises(CatalogOperationError, match="does not exist"):
        catalog.list_dataset_kinds(f"{AREA}.nope")


def test_close_closes_both_connections() -> None:
    catalog, rest = _catalog()
    catalog.close()
    assert rest.closed


# -- through the session, as %catalog uses it ---------------------------------------


def test_session_use_list_and_relative_paths() -> None:
    catalog, _ = _catalog(_bwd())
    session = CatalogSession(catalog)

    session.use(AREA)
    assert session.get_context() == AREA
    assert session.list("draft.raw") == [f"{AREA}.draft.raw.samples"]
    assert session.list("draft").kinds[f"{AREA}.draft.latest_samples"] == "VIEW"
    session.use("eea_lakehouse.water.bathing.bwd.draft")
    assert session.list("../reference") == [f"{AREA}.reference.countries"]
    session.use(None)
    assert session.get_context() == "eea_lakehouse"


def test_session_use_of_a_missing_path() -> None:
    catalog, _ = _catalog(_bwd())
    with pytest.raises(CatalogSessionError, match="does not exist"):
        CatalogSession(catalog).use(f"{AREA}.nope")


def test_verbs_not_ported_yet_say_so() -> None:
    catalog, _ = _catalog(_bwd())
    with pytest.raises(CatalogOperationError, match="not available on the Polaris backend yet"):
        catalog.publish_dataflow(
            "eea_lakehouse.water.bathing.bwd",
            overwrite=True,
            partitions=(),
            idempotency_key="k",
            notes=[],
        )


def test_magic_builds_a_polaris_session(monkeypatch: pytest.MonkeyPatch) -> None:
    from eea_datalakehouse.notebook import magics

    monkeypatch.setenv("EEA_CATALOG_BACKEND", "polaris")
    monkeypatch.setenv("POLARIS_URI", "http://polaris.test/api/catalog")
    monkeypatch.setenv("POLARIS_CATALOG", "lake")
    session: Any = magics._build_catalog_session()  # noqa: SLF001
    try:
        assert isinstance(session._catalog, PolarisCatalog)  # noqa: SLF001
        assert session.get_context() == "lake"
    finally:
        session._catalog.close()  # noqa: SLF001
