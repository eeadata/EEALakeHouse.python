"""`%gpkg` on Polaris: rows over the Arrow Flight gateway (`FlightSource`)."""

from __future__ import annotations

import sqlite3
import threading
import time
from collections.abc import Iterator
from dataclasses import replace
from pathlib import Path
from typing import Any, cast

import pyarrow as pa
import pyarrow.flight as flight
import pytest
import shapely

from catalog.polaris_fakes import FakePolarisRest  # tests/catalog, on sys.path via pytest
from eea_datalakehouse.catalog.duckdb_engine import DuckDbEngine
from eea_datalakehouse.catalog.errors import CatalogAuthError, CatalogOperationError
from eea_datalakehouse.catalog.polaris import PolarisCatalog
from eea_datalakehouse.catalog.polaris_rest import PolarisRestClient
from eea_datalakehouse.catalog.settings import PolarisSettings
from eea_datalakehouse.geopackage.controller import DremioSource, GpkgController, open_source
from eea_datalakehouse.geopackage.flight_source import FlightSource
from eea_datalakehouse.geopackage.polaris_source import DuckDbSource

AREA = "eea_lakehouse.water.bwd"
TOKEN = "user-jwt"


# -- a real Arrow Flight server, shaped like the gateway ------------------------------------


class _Auth(flight.ServerMiddlewareFactory):
    def start_call(self, info: Any, headers: dict[str, list[str]]) -> None:
        values = headers.get("authorization") or []
        if values != [f"Bearer {TOKEN}"]:
            raise flight.FlightUnauthenticatedError("Invalid token")
        return None


class Gateway(flight.FlightServerBase):  # type: ignore[misc]
    """Answers a ticket (the SQL) with `tables[sql]`; records every ticket."""

    def __init__(self, tables: dict[str, pa.Table]) -> None:
        super().__init__("grpc://127.0.0.1:0", middleware={"auth": _Auth()})
        self.tables = tables
        self.tickets: list[str] = []

    def do_get(self, context: Any, ticket: flight.Ticket) -> flight.RecordBatchStream:
        sql = ticket.ticket.decode()
        self.tickets.append(sql)
        if sql not in self.tables:
            raise flight.FlightServerError(f"Catalog Error: unknown {sql}")
        return flight.RecordBatchStream(self.tables[sql])


def _serving(port: int, seconds: float) -> bool:
    """Whether the test server answers within `seconds` (a refused sign-in counts)."""
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        client = flight.FlightClient(f"grpc://127.0.0.1:{port}")
        try:
            list(client.list_actions())
            return True
        except flight.FlightUnauthenticatedError:
            return True
        except flight.FlightUnavailableError:
            time.sleep(0.05)
        finally:
            client.close()
    return False


@pytest.fixture
def gateway() -> Iterator[Gateway]:
    stations = pa.table(
        {
            "id": pa.array([1, 2], pa.int64()),
            "name": ["Lido", "Playa"],
            "geom": [
                shapely.to_wkb(shapely.Point(10.0, 45.0)),
                shapely.to_wkb(shapely.Point(-3.7, 40.4)),
            ],
            "srid": [4326, 4326],
        }
    )
    tables = {
        'SELECT * FROM "eea_lakehouse"."water.bwd"."stations"': stations,
        'SELECT * FROM "eea_lakehouse"."water.bwd"."stations" LIMIT 1': stations.slice(0, 1),
        'SELECT * FROM (SELECT 1 AS "n") LIMIT 1': pa.table({"n": [1]}),
        'SELECT * FROM (SELECT 1 AS "n")': pa.table({"n": [1]}),
        'SELECT * FROM "eea_lakehouse"."water.bwd"."empty"': pa.table(
            {"id": pa.array([], pa.int64())}
        ),
    }
    # Now and then an in-process Flight server starts without ever serving (seen as
    # "connection refused" for its whole life): start another one rather than fail.
    for _ in range(3):
        server = Gateway(tables)
        threading.Thread(target=server.serve, daemon=True).start()
        if _serving(server.port, seconds=3.0):
            break
        server.shutdown()
    else:
        pytest.fail("the test Flight server never answered")
    yield server
    server.shutdown()


def _catalog(port: int = 1) -> PolarisCatalog:
    rest = (
        FakePolarisRest()
        .add_table(
            "water.bwd.stations",
            {
                "current-schema-id": 0,
                "schemas": [{"schema-id": 0, "fields": [{"id": 1, "name": "id", "type": "long"}]}],
            },
        )
        .add_table(
            "water.bwd.empty",
            {
                "current-schema-id": 0,
                "schemas": [{"schema-id": 0, "fields": [{"id": 1, "name": "id", "type": "long"}]}],
                "current-snapshot-id": -1,
            },
        )
        .add_view("water.bwd.latest", 'SELECT 1 AS "n"')
    )
    settings = PolarisSettings(uri="http://polaris.test/api/catalog", flight_port=port)
    engine = DuckDbEngine(settings, connect=lambda: None, token_provider=lambda: TOKEN)
    return PolarisCatalog(settings, rest=cast(PolarisRestClient, rest), engine=engine)


def _source(gateway: Gateway, token: str | None = TOKEN) -> FlightSource:
    return FlightSource(
        _catalog(gateway.port),
        location=f"grpc://127.0.0.1:{gateway.port}",  # not "localhost": no IPv6 detour
        token_provider=lambda: token,
    )


# -- the source -----------------------------------------------------------------------------------


def test_location_comes_from_the_settings() -> None:
    assert repr(FlightSource(_catalog(9815))) == "FlightSource(location='grpc://localhost:9815')"


def test_select_sql_is_the_catalogs_own() -> None:
    source = FlightSource(_catalog())
    assert source.select_sql(f"{AREA}.stations", None) == (
        'SELECT * FROM "eea_lakehouse"."water.bwd"."stations"'
    )
    assert source.select_sql(f"{AREA}.latest", 1) == 'SELECT * FROM (SELECT 1 AS "n") LIMIT 1'


def test_datasets_and_columns_come_from_polaris() -> None:
    source = FlightSource(_catalog())
    assert source.datasets(AREA) == [
        (f"{AREA}.empty", "TABLE"),
        (f"{AREA}.latest", "VIEW"),
        (f"{AREA}.stations", "TABLE"),
    ]
    assert source.columns(f"{AREA}.stations") == [("id", "long")]


def test_batches_send_the_token_and_the_sql_as_ticket(gateway: Gateway) -> None:
    sql = 'SELECT * FROM "eea_lakehouse"."water.bwd"."stations"'
    rows = pa.Table.from_batches(list(_source(gateway).batches(sql)))
    assert rows.column("name").to_pylist() == ["Lido", "Playa"]
    assert gateway.tickets == [sql]


def test_a_refused_token_is_an_auth_error(gateway: Gateway) -> None:
    with pytest.raises(CatalogAuthError, match="refused your sign-in"):
        list(_source(gateway, token="expired").batches("SELECT 1"))


def test_no_token_at_all(gateway: Gateway) -> None:
    with pytest.raises(CatalogAuthError, match="KEYCLOAK_ACCESS_TOKEN"):
        list(_source(gateway, token=None).batches("SELECT 1"))


def test_a_query_error_names_the_sql(gateway: Gateway) -> None:
    with pytest.raises(
        CatalogOperationError, match=r"failed: Catalog Error: unknown SELECT 2\n  in: SELECT 2$"
    ):
        list(_source(gateway).batches("SELECT 2"))


def test_an_unreachable_gateway() -> None:
    source = FlightSource(_catalog(), location="grpc://127.0.0.1:1", token_provider=lambda: TOKEN)
    with pytest.raises(CatalogOperationError, match="can't be reached at grpc://127.0.0.1:1"):
        list(source.batches("SELECT 1"))


def test_open_source_picks_flight_when_a_gateway_is_configured() -> None:
    catalog = _catalog()
    assert isinstance(open_source(catalog), DuckDbSource)  # FLIGHT_HOST empty
    catalog._settings = replace(catalog.settings, flight_host="flight")  # noqa: SLF001
    assert isinstance(open_source(catalog), FlightSource)
    assert isinstance(open_source(object()), DremioSource)


# -- a whole export -------------------------------------------------------------------------------


def test_export_over_flight_writes_a_geopackage(gateway: Gateway, tmp_path: Path) -> None:
    output = tmp_path / "bwd.gpkg"
    with _source(gateway) as source:
        report = GpkgController(source).export(
            AREA, output, tables=["stations", "latest", "empty"], limit=None
        )

    layers = {layer.layer: layer for layer in report.layers}
    assert layers["stations"].kind == "features"
    assert layers["stations"].rows == 2
    assert layers["empty"].rows == 0
    with sqlite3.connect(output) as db:
        names = {row[0] for row in db.execute("SELECT table_name FROM gpkg_contents")}
        assert {"stations", "empty"} <= names
        assert db.execute('SELECT name FROM "stations" ORDER BY id').fetchall() == [
            ("Lido",),
            ("Playa",),
        ]
