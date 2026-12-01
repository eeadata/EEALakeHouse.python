"""`%gpkg` on Polaris without a Flight gateway: rows from the kernel's DuckDB (`DuckDbSource`)."""

from __future__ import annotations

import sqlite3
from pathlib import Path
from typing import cast

import duckdb
import pytest
import shapely

from catalog.polaris_fakes import FakePolarisRest  # tests/catalog, on sys.path via pytest
from eea_datalakehouse.catalog.duckdb_engine import DuckDbEngine
from eea_datalakehouse.catalog.errors import CatalogOperationError
from eea_datalakehouse.catalog.polaris import PolarisCatalog
from eea_datalakehouse.catalog.polaris_rest import PolarisRestClient
from eea_datalakehouse.catalog.settings import PolarisSettings
from eea_datalakehouse.geopackage.controller import GpkgController, open_source
from eea_datalakehouse.geopackage.polaris_source import DuckDbSource

AREA = "eea_lakehouse.water.bwd"
_SCHEMA = {"current-schema-id": 0, "schemas": [{"schema-id": 0, "fields": []}]}


def _catalog(rows: int = 3) -> PolarisCatalog:
    """A PolarisCatalog whose DuckDB holds the tables in a local database attached as
    "eea_lakehouse" — the same names the Iceberg catalog has when attached."""
    connection = duckdb.connect()
    connection.execute("ATTACH ':memory:' AS eea_lakehouse")
    connection.execute('CREATE SCHEMA eea_lakehouse."water.bwd"')
    points = ", ".join(
        f"({i}, 'site {i}', from_hex('{shapely.to_wkb(shapely.Point(10 + i, 45)).hex()}'), 4326)"
        for i in range(rows)
    )
    connection.execute(
        'CREATE TABLE eea_lakehouse."water.bwd"."stations" '
        "(id BIGINT, name VARCHAR, geom BLOB, srid INTEGER)"
    )
    connection.execute(f'INSERT INTO eea_lakehouse."water.bwd"."stations" VALUES {points}')
    connection.execute(
        'CREATE TABLE eea_lakehouse."water.bwd"."counts" AS '
        "SELECT range AS n, range * 2 AS twice FROM range(200000)"
    )
    connection.execute('CREATE TABLE eea_lakehouse."water.bwd"."empty" (id BIGINT)')

    rest = (
        FakePolarisRest()
        .add_table("water.bwd.stations", _SCHEMA)
        .add_table("water.bwd.counts", _SCHEMA)
        .add_table(
            "water.bwd.empty",
            {
                "current-schema-id": 0,
                "schemas": [{"schema-id": 0, "fields": [{"id": 1, "name": "id", "type": "long"}]}],
                "current-snapshot-id": -1,
            },
        )
        .add_view("water.bwd.latest", 'SELECT * FROM "eea_lakehouse"."water.bwd"."stations"')
    )
    settings = PolarisSettings(uri="http://polaris.test/api/catalog")
    engine = DuckDbEngine(settings, connect=lambda: None, token_provider=lambda: "t")
    engine._connection = connection  # noqa: SLF001 — skip the Iceberg ATTACH
    engine._token = "t"  # noqa: SLF001 — opened with the current token
    return PolarisCatalog(settings, rest=cast(PolarisRestClient, rest), engine=engine)


def test_without_a_flight_gateway_the_kernel_duckdb_is_used() -> None:
    assert isinstance(open_source(_catalog()), DuckDbSource)


def test_batches_stream_on_their_own_cursor() -> None:
    source = DuckDbSource(_catalog())
    batches = list(source.batches(source.select_sql(f"{AREA}.counts", None)))
    assert len(batches) > 1  # streamed, not one table
    assert sum(b.num_rows for b in batches) == 200000


def test_a_view_is_read_through_its_sql() -> None:
    source = DuckDbSource(_catalog())
    rows = [
        r for b in source.batches(source.select_sql(f"{AREA}.latest", 2)) for r in b.to_pylist()
    ]
    assert [r["name"] for r in rows] == ["site 0", "site 1"]


def test_a_query_error_is_a_catalog_error() -> None:
    source = DuckDbSource(_catalog())
    with pytest.raises(CatalogOperationError, match="in: SELECT \\* FROM nowhere"):
        list(source.batches("SELECT * FROM nowhere"))


def test_export_reads_tables_at_once_into_a_geopackage(tmp_path: Path) -> None:
    output = tmp_path / "bwd.gpkg"
    with DuckDbSource(_catalog()) as source:
        report = GpkgController(source).export(AREA, output, limit=None, workers=4)

    layers = {layer.layer: layer for layer in report.layers}
    assert layers["stations"].kind == "features" and layers["stations"].rows == 3
    assert layers["latest"].kind == "features"
    assert layers["counts"].rows == 200000
    assert layers["empty"].rows == 0
    with sqlite3.connect(output) as db:
        assert db.execute('SELECT COUNT(*) FROM "counts"').fetchone() == (200000,)
        assert db.execute('SELECT name FROM "stations" ORDER BY id').fetchall() == [
            ("site 0",),
            ("site 1",),
            ("site 2",),
        ]
