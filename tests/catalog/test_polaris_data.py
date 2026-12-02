"""Step 4 of the Polaris backend: copies, moves, views, deletes, versions and
`update_latest_release`."""

from __future__ import annotations

import re
from typing import Any, cast

import duckdb
import pytest

from eea_datalakehouse.catalog.duckdb_engine import DuckDbEngine
from eea_datalakehouse.catalog.errors import CatalogOperationError
from eea_datalakehouse.catalog.polaris import (
    VIEW_SOURCE_PROPERTY,
    PolarisCatalog,
    _iceberg_column,
    _iceberg_type,
)
from eea_datalakehouse.catalog.polaris_rest import PolarisRestClient
from eea_datalakehouse.catalog.session import (
    PUBLIC_TAG,
    CatalogCommitError,
    CatalogSession,
)
from eea_datalakehouse.catalog.settings import PolarisSettings

from .polaris_fakes import FakePolarisRest

SETTINGS = PolarisSettings(uri="http://polaris.test/api/catalog")
AREA = "eea_lakehouse.water.bathing.bwd"
K = "key"
_CTAS = re.compile(r'^CREATE TABLE "eea_lakehouse"\."([^"]+)"\."([^"]+)" AS ')


class CatalogEngine(DuckDbEngine):
    """Records SQL. A ``CREATE TABLE … AS`` registers the table in the fake
    Polaris (as DuckDB writing to the catalog would); a DESCRIBE answers `columns`;
    `fail_on` makes the first statement containing it fail."""

    def __init__(
        self,
        rest: FakePolarisRest,
        columns: list[tuple[str, str]] | None = None,
        fail_on: str | None = None,
    ) -> None:
        super().__init__(SETTINGS, connect=lambda: None, token_provider=lambda: "t")
        self.rest = rest
        self.sql: list[str] = []
        self.columns = columns or [("id", "BIGINT"), ("site", "VARCHAR")]
        self.fail_on = fail_on

    def _check(self, sql: str) -> None:
        if self.fail_on and self.fail_on in sql:
            self.fail_on = None
            raise CatalogOperationError(f"DuckDB: boom\n  in: {sql}")

    def fetch_all(self, sql: str) -> list[dict[str, Any]]:
        self.sql.append(sql)
        self._check(sql)
        if sql.startswith("DESCRIBE"):
            return [{"column_name": n, "column_type": t} for n, t in self.columns]
        return [{"row_count": 1}]

    def execute(self, sql: str) -> None:
        self.sql.append(sql)
        self._check(sql)
        created = _CTAS.match(sql)
        if created:
            namespace, name = created.groups()
            self.rest.add_table(f"{namespace}.{name}")

    def created(self) -> list[str]:
        return [s for s in self.sql if s.startswith("CREATE TABLE")]


def _setup(
    rest: FakePolarisRest | None = None, **engine_args: Any
) -> tuple[PolarisCatalog, FakePolarisRest, CatalogEngine]:
    rest = rest or _bwd()
    engine = CatalogEngine(rest, **engine_args)
    catalog = PolarisCatalog(SETTINGS, rest=cast(PolarisRestClient, rest), engine=engine)
    return catalog, rest, engine


def _bwd() -> FakePolarisRest:
    return (
        FakePolarisRest()
        .add_table("water.bathing.bwd.draft.stations")
        .add_table("water.bathing.bwd.draft.assessment.results")
        .add_table("water.bathing.bwd.draft.reference.countries")
        .add_view(
            "water.bathing.bwd.draft.latest",
            sql='SELECT * FROM "eea_lakehouse"."water.bathing.bwd.draft"."stations"',
        )
        .add_namespace("water", "bathing", "bwd", "versions")
    )


# -- type helpers on a real DuckDB --------------------------------------------------------


def test_iceberg_columns_on_real_duckdb() -> None:
    con = duckdb.connect()
    con.execute(
        "CREATE TABLE t AS SELECT 1::TINYINT AS a, 2::UBIGINT AS b, "
        "TIMESTAMP_NS '2024-01-01 00:00:00.123456789' AS c, 'x'::VARCHAR AS d, "
        "3.5::DECIMAL(10, 2) AS e"
    )
    columns = [(r[0], r[1]) for r in con.execute("DESCRIBE t").fetchall()]
    select = ", ".join(_iceberg_column(n, k) for n, k in columns)
    con.execute(f"CREATE TABLE u AS SELECT {select} FROM t")

    assert {r[0]: r[1] for r in con.execute("DESCRIBE u").fetchall()} == {
        "a": "INTEGER",
        "b": "DECIMAL(38,0)",
        "c": "TIMESTAMP",
        "d": "VARCHAR",
        "e": "DECIMAL(10,2)",
    }


@pytest.mark.parametrize(
    ("duck", "iceberg"),
    [
        ("BIGINT", "long"),
        ("INTEGER", "int"),
        ("VARCHAR", "string"),
        ("DECIMAL(10,2)", "decimal(10, 2)"),
        ("TIMESTAMP WITH TIME ZONE", "timestamptz"),
        ("STRUCT(a INTEGER)", "string"),
    ],
)
def test_iceberg_type(duck: str, iceberg: str) -> None:
    assert _iceberg_type(duck) == iceberg


def test_geometry_becomes_wkb() -> None:
    assert _iceberg_column("geom", "GEOMETRY") == 'ST_AsWKB("geom") AS "geom"'


# -- data_copy --------------------------------------------------------------------------------


def test_datacopy_creates_an_iceberg_table() -> None:
    catalog, rest, engine = _setup()

    target = catalog.datacopy(f"{AREA}.draft.stations", f"{AREA}.draft.copy", idempotency_key=K)

    assert target == f"{AREA}.draft.copy"
    assert engine.created() == [
        'CREATE TABLE "eea_lakehouse"."water.bathing.bwd.draft"."copy" AS '
        'SELECT * FROM "eea_lakehouse"."water.bathing.bwd.draft"."stations"'
    ]
    assert rest.table_exists(["water", "bathing", "bwd", "draft"], "copy")


def test_datacopy_casts_what_iceberg_cannot_hold() -> None:
    catalog, _, engine = _setup(columns=[("id", "BIGINT"), ("at", "TIMESTAMP_NS")])
    catalog.datacopy(f"{AREA}.draft.stations", f"{AREA}.draft.copy", idempotency_key=K)
    assert engine.created()[0].endswith(
        'AS SELECT "id", CAST("at" AS TIMESTAMP) AS "at" '
        'FROM "eea_lakehouse"."water.bathing.bwd.draft"."stations"'
    )


def test_datacopy_of_a_view_reads_its_sql() -> None:
    catalog, _, engine = _setup()
    catalog.datacopy(f"{AREA}.draft.latest", f"{AREA}.draft.snapshot", idempotency_key=K)
    assert engine.created()[0].endswith(
        'AS SELECT * FROM (SELECT * FROM "eea_lakehouse"."water.bathing.bwd.draft"."stations")'
    )


def test_datacopy_into_an_existing_folder_keeps_the_name() -> None:
    catalog, _, _ = _setup()
    target = catalog.datacopy(f"{AREA}.draft.stations", f"{AREA}.versions", idempotency_key=K)
    assert target == f"{AREA}.versions.stations"


def test_datacopy_refuses_an_existing_target_without_overwrite() -> None:
    catalog, rest, engine = _setup()
    with pytest.raises(CatalogOperationError, match="already exists — pass overwrite=True"):
        catalog.datacopy(f"{AREA}.draft.stations", f"{AREA}.draft.latest", idempotency_key=K)
    assert engine.created() == []

    catalog.datacopy(
        f"{AREA}.draft.stations", f"{AREA}.draft.latest", overwrite=True, idempotency_key=K
    )
    assert ("drop_view", ("water", "bathing", "bwd", "draft"), "latest") in rest.calls
    assert rest.table_exists(["water", "bathing", "bwd", "draft"], "latest")


def test_datacopy_needs_the_target_folder() -> None:
    catalog, rest, _ = _setup()
    with pytest.raises(CatalogOperationError, match="create_target_folder=True"):
        catalog.datacopy(f"{AREA}.draft.stations", f"{AREA}.archive.s", idempotency_key=K)
    catalog.datacopy(
        f"{AREA}.draft.stations", f"{AREA}.archive.s", create_target_folder=True, idempotency_key=K
    )
    assert rest.table_exists(["water", "bathing", "bwd", "archive"], "s")


@pytest.mark.parametrize(
    ("source", "target", "message"),
    [
        (f"{AREA}.draft.nope", f"{AREA}.draft.x", "does not exist"),
        (f"{AREA}.draft.stations", f"{AREA}.draft.stations", "are the same"),
    ],
)
def test_datacopy_errors(source: str, target: str, message: str) -> None:
    catalog, _, _ = _setup()
    with pytest.raises(CatalogOperationError, match=message):
        catalog.datacopy(source, target, idempotency_key=K)


# -- data_move, views, deletes --------------------------------------------------------------


def test_datamove_copies_then_drops_the_source() -> None:
    catalog, rest, _ = _setup()
    target = catalog.datamove(
        f"{AREA}.draft.stations", f"{AREA}.versions.stations", idempotency_key=K
    )
    assert target == f"{AREA}.versions.stations"
    assert rest.table_exists(["water", "bathing", "bwd", "versions"], "stations")
    assert not rest.table_exists(["water", "bathing", "bwd", "draft"], "stations")


def test_datamove_keeps_the_source_when_the_copy_fails() -> None:
    catalog, rest, _ = _setup(fail_on="CREATE TABLE")
    with pytest.raises(CatalogOperationError, match="boom"):
        catalog.datamove(f"{AREA}.draft.stations", f"{AREA}.draft.moved", idempotency_key=K)
    assert rest.table_exists(["water", "bathing", "bwd", "draft"], "stations")


def test_createview_registers_duckdb_and_trino_sql() -> None:
    catalog, rest, _ = _setup()

    catalog.createview(f"{AREA}.draft.stations", f"{AREA}.stations", idempotency_key=K)

    entry = rest.views[(("water", "bathing", "bwd"), "stations")]
    sql = 'SELECT * FROM "eea_lakehouse"."water.bathing.bwd.draft"."stations"'
    assert entry.metadata["versions"][0]["representations"] == [
        {"type": "sql", "sql": sql, "dialect": "duckdb"},
        {"type": "sql", "sql": sql, "dialect": "trino"},
    ]
    assert entry.metadata["schemas"][0]["fields"] == [
        {"id": 1, "name": "id", "type": "long", "required": False},
        {"id": 2, "name": "site", "type": "string", "required": False},
    ]
    assert entry.properties == {VIEW_SOURCE_PROPERTY: f"{AREA}.draft.stations"}
    assert catalog.view_sql(f"{AREA}.stations") == sql


def test_createview_over_a_view_inlines_its_sql_for_duckdb_only() -> None:
    catalog, rest, _ = _setup()
    catalog.createview(f"{AREA}.draft.latest", f"{AREA}.latest", idempotency_key=K)
    representations = rest.views[(("water", "bathing", "bwd"), "latest")].metadata["versions"][0][
        "representations"
    ]
    assert [r["dialect"] for r in representations] == ["duckdb"]
    assert representations[0]["sql"] == (
        'SELECT * FROM (SELECT * FROM "eea_lakehouse"."water.bathing.bwd.draft"."stations")'
    )


def test_deletes_check_the_kind() -> None:
    catalog, rest, _ = _setup()

    with pytest.raises(CatalogOperationError, match="is a view, not a table"):
        catalog.deletetable(f"{AREA}.draft.latest", idempotency_key=K)
    with pytest.raises(CatalogOperationError, match="is a table, not a view"):
        catalog.deleteview(f"{AREA}.draft.stations", idempotency_key=K)
    catalog.deleteview(f"{AREA}.draft.latest", idempotency_key=K)
    catalog.deletetable(f"{AREA}.draft.stations", idempotency_key=K)
    catalog.deletetable(f"{AREA}.draft.stations", idempotency_key=K)  # gone: no-op
    catalog.drop_entry(f"{AREA}.draft.nope", idempotency_key=K)  # nothing: no-op

    assert not rest.view_exists(["water", "bathing", "bwd", "draft"], "latest")
    assert not rest.table_exists(["water", "bathing", "bwd", "draft"], "stations")


# -- versions --------------------------------------------------------------------------------


def test_createversion_copies_tables_and_skips_reference_and_views() -> None:
    catalog, rest, _ = _setup()

    result = catalog.createversion(
        f"{AREA}.draft", "v2026_1", target_path=f"{AREA}.versions", idempotency_key=K
    )

    assert result.version_path == f"{AREA}.versions.v2026_1"
    assert result.copied == [
        (f"{AREA}.draft.assessment.results", f"{AREA}.versions.v2026_1.assessment.results"),
        (f"{AREA}.draft.stations", f"{AREA}.versions.v2026_1.stations"),
    ]
    assert sorted(t for t, _ in result.skipped) == [
        f"{AREA}.draft.latest",
        f"{AREA}.draft.reference.countries",
    ]
    assert result.created_folder
    assert rest.table_exists(["water", "bathing", "bwd", "versions", "v2026_1"], "stations")


def test_createversion_with_views_and_a_table_list() -> None:
    catalog, _, _ = _setup()
    result = catalog.createversion(
        f"{AREA}.draft",
        "v2026_2",
        ["latest", "stations"],
        target_path=f"{AREA}.versions",
        include_views=True,
        idempotency_key=K,
    )
    assert result.from_views == [f"{AREA}.draft.latest"]
    assert [t for _, t in result.copied] == [
        f"{AREA}.versions.v2026_2.latest",
        f"{AREA}.versions.v2026_2.stations",
    ]


def test_createversion_refuses_an_existing_version() -> None:
    catalog, rest, _ = _setup()
    rest.add_namespace("water", "bathing", "bwd", "versions", "v1")
    with pytest.raises(CatalogOperationError, match="already exists — pass overwrite=True"):
        catalog.createversion(
            f"{AREA}.draft", "v1", target_path=f"{AREA}.versions", idempotency_key=K
        )


def test_createversion_removes_what_it_created_when_a_copy_fails() -> None:
    catalog, rest, _ = _setup(fail_on='"stations"')
    with pytest.raises(CatalogOperationError, match="boom"):
        catalog.createversion(
            f"{AREA}.draft", "v9", target_path=f"{AREA}.versions", idempotency_key=K
        )
    assert not rest.namespace_exists(["water", "bathing", "bwd", "versions", "v9"])


# -- through the session -------------------------------------------------------------------------


def test_session_draft_to_version_and_update_latest_release() -> None:
    catalog, rest, _ = _setup()
    rest.add_table("water.bathing.bwd.versions.v2025_1.stations")
    rest.namespaces[("water", "bathing", "bwd", "versions", "v2025_1")]["tags:stations"] = "public"
    session = CatalogSession(catalog)
    session.use(AREA)

    session.draft_to_version("v2026_1").commit()
    report = session.update_latest_release("v2026_1").commit()

    views = sorted(name for ns, name in rest.views if ns == ("water", "bathing", "bwd"))
    assert views == ["latest", "stations"]
    assert rest.views[(("water", "bathing", "bwd"), "stations")].properties == {
        VIEW_SOURCE_PROPERTY: f"{AREA}.versions.v2026_1.stations"
    }
    assert rest.namespaces[("water", "bathing", "bwd")]["tags:stations"] == "public"
    # the earlier release's #public tag is removed, whatever its spelling
    assert (
        "tags:stations" not in rest.namespaces[("water", "bathing", "bwd", "versions", "v2025_1")]
    )
    assert any("removed '#public'" in note for note in report.notes)
    assert session.get_tags("stations") == [PUBLIC_TAG.lstrip("#")]


def test_session_data_copy_rolls_back_on_a_later_failure() -> None:
    catalog, rest, _ = _setup()
    session = CatalogSession(catalog)
    session.use(AREA)

    session.data_copy("draft.stations", "archive/")
    session.delete_view("draft.nope")  # fails: does not exist
    with pytest.raises(CatalogCommitError) as caught:
        session.commit()

    assert caught.value.rolled_back
    assert not rest.namespace_exists(["water", "bathing", "bwd", "archive"])


def test_session_data_move_and_create_view() -> None:
    catalog, rest, _ = _setup()
    session = CatalogSession(catalog)
    session.use(AREA)

    session.data_move("draft.stations", "draft.stations_old").create_view(
        "draft.stations_old", "stations_view"
    ).commit()

    assert rest.table_exists(["water", "bathing", "bwd", "draft"], "stations_old")
    assert not rest.table_exists(["water", "bathing", "bwd", "draft"], "stations")
    assert rest.view_exists(["water", "bathing", "bwd"], "stations_view")


# -- found against the live stack ------------------------------------------------------------


def test_a_refused_purge_drops_the_table_without_it() -> None:
    """A principal with catalog_admin only may drop a table, but not purge its files."""
    catalog, rest, _ = _setup()
    rest.refuse_purge = True

    catalog.datacopy(
        f"{AREA}.draft.stations", f"{AREA}.draft.latest", overwrite=True, idempotency_key=K
    )
    catalog.datacopy(
        f"{AREA}.draft.stations", f"{AREA}.draft.latest", overwrite=True, idempotency_key=K
    )
    catalog.deletetable(f"{AREA}.draft.latest", idempotency_key=K)

    assert ("drop_table", ("water", "bathing", "bwd", "draft"), "latest", False) in rest.calls
    assert not rest.table_exists(["water", "bathing", "bwd", "draft"], "latest")


class FakeStore:
    """Records the folders removed; `fail` makes removing one raise."""

    def __init__(self, fail: str | None = None) -> None:
        self.removed: list[str] = []
        self.fail = fail

    def remove_folder(self, folder_url: str, *, up_to: str | None = None) -> None:
        if self.fail:
            raise CatalogOperationError(self.fail)
        self.removed.append(folder_url)


DRAFT_LOCATION = "s3://lakehouse/catalog/water/bathing/bwd/draft"


def _located(store: FakeStore, table_location: str) -> tuple[PolarisCatalog, FakePolarisRest]:
    rest = _bwd()
    rest.namespaces[("water", "bathing", "bwd", "draft")]["location"] = DRAFT_LOCATION
    rest.tables[(("water", "bathing", "bwd", "draft"), "stations")].metadata["location"] = (
        table_location
    )
    engine = CatalogEngine(rest)
    catalog = PolarisCatalog(
        SETTINGS, rest=cast(PolarisRestClient, rest), engine=engine, store=cast(Any, store)
    )
    return catalog, rest


@pytest.mark.parametrize("refuse_purge", [False, True])
def test_a_dropped_table_takes_its_folder_with_it(refuse_purge: bool) -> None:
    """Purged or not by Polaris, the table's own folder goes from the object store."""
    store = FakeStore()
    catalog, rest = _located(store, f"{DRAFT_LOCATION}/stations")
    rest.refuse_purge = refuse_purge

    catalog.deletetable(f"{AREA}.draft.stations", idempotency_key=K)

    assert not rest.table_exists(["water", "bathing", "bwd", "draft"], "stations")
    assert store.removed == [f"{DRAFT_LOCATION}/stations/"]


@pytest.mark.parametrize(
    "location",
    [DRAFT_LOCATION, "s3://lakehouse/catalog/water/bathing/elsewhere/stations", ""],
)
def test_files_outside_the_namespace_folder_are_left_alone(location: str) -> None:
    """A table on its namespace's folder itself, somewhere else, or with no location."""
    store = FakeStore()
    catalog, rest = _located(store, location)

    catalog.deletetable(f"{AREA}.draft.stations", idempotency_key=K)

    assert not rest.table_exists(["water", "bathing", "bwd", "draft"], "stations")
    assert store.removed == []


def test_a_dropped_parquet_table_takes_its_folder_with_it() -> None:
    store = FakeStore()
    catalog, rest = _located(store, f"{DRAFT_LOCATION}/stations")
    rest.add_parquet("water.bathing.bwd.draft.raw", location=f"{DRAFT_LOCATION}/raw/")

    catalog.deletetable(f"{AREA}.draft.raw", idempotency_key=K)

    assert (("water", "bathing", "bwd", "draft"), "raw") not in rest.generic
    assert store.removed == [f"{DRAFT_LOCATION}/raw/"]


def test_a_cascade_purges_every_folder_inside() -> None:
    """Tables, Parquet tables and each namespace's own folder (plain files included),
    deepest first; never the folder above the one deleted."""
    base = "s3://lakehouse/catalog/water/bathing/bwd"
    rest = (
        FakePolarisRest()
        .add_namespace("water", "bathing", "bwd", location=base)
        .add_namespace("water", "bathing", "bwd", "draft", location=f"{base}/draft")
        .add_namespace("water", "bathing", "bwd", "draft", "sub", location=f"{base}/draft/sub")
        .add_table("water.bathing.bwd.draft.stations", {"location": f"{base}/draft/stations"})
        .add_table("water.bathing.bwd.draft.sub.t", {"location": f"{base}/draft/sub/t"})
        .add_parquet("water.bathing.bwd.draft.raw", location=f"{base}/draft/raw/")
        .add_view("water.bathing.bwd.draft.latest")
    )
    store = FakeStore()
    catalog = PolarisCatalog(
        SETTINGS,
        rest=cast(PolarisRestClient, rest),
        engine=CatalogEngine(rest),
        store=cast(Any, store),
    )

    catalog.deletefolder(f"{AREA}.draft", cascade=True, idempotency_key=K)

    assert not rest.namespace_exists(["water", "bathing", "bwd", "draft"])
    assert rest.namespace_exists(["water", "bathing", "bwd"])
    assert store.removed == [
        f"{base}/draft/sub/t/",
        f"{base}/draft/sub/",
        f"{base}/draft/stations/",
        f"{base}/draft/raw/",
        f"{base}/draft/",
    ]


def test_a_cascade_never_removes_a_top_level_folder() -> None:
    rest = FakePolarisRest().add_namespace("water", location="s3://lakehouse/catalog/water")
    store = FakeStore()
    catalog = PolarisCatalog(
        SETTINGS,
        rest=cast(PolarisRestClient, rest),
        engine=CatalogEngine(rest),
        store=cast(Any, store),
    )

    catalog.deletefolder("eea_lakehouse.water", cascade=True, idempotency_key=K)

    assert not rest.namespace_exists(["water"])
    assert store.removed == []


def test_files_that_cannot_be_deleted_are_reported() -> None:
    store = FakeStore(fail="access denied")
    catalog, rest = _located(store, f"{DRAFT_LOCATION}/stations")

    with pytest.raises(CatalogOperationError, match="dropped from the catalog, but its files"):
        catalog.deletetable(f"{AREA}.draft.stations", idempotency_key=K)
    assert not rest.table_exists(["water", "bathing", "bwd", "draft"], "stations")


def test_other_refusals_are_not_retried_without_purge() -> None:
    catalog, rest, _ = _setup()
    rest.undroppable.add("stations")
    with pytest.raises(CatalogOperationError, match="no permission to drop stations"):
        catalog.deletetable(f"{AREA}.draft.stations", idempotency_key=K)


def test_a_move_whose_source_cannot_be_dropped_leaves_no_copy() -> None:
    catalog, rest, _ = _setup()
    rest.undroppable.add("stations")

    with pytest.raises(CatalogOperationError, match="no permission to drop stations"):
        catalog.datamove(f"{AREA}.draft.stations", f"{AREA}.draft.moved", idempotency_key=K)

    assert rest.table_exists(["water", "bathing", "bwd", "draft"], "stations")
    assert not rest.table_exists(["water", "bathing", "bwd", "draft"], "moved")
