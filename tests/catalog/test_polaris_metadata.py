"""Step 3 of the Polaris backend: schema, folders, wiki and tags."""

from __future__ import annotations

from typing import Any, cast

import pytest

from eea_datalakehouse.catalog.duckdb_engine import DuckDbEngine
from eea_datalakehouse.catalog.errors import CatalogOperationError
from eea_datalakehouse.catalog.polaris import PolarisCatalog, normalise_tags, parse_tags
from eea_datalakehouse.catalog.polaris_rest import PolarisRestClient
from eea_datalakehouse.catalog.session import (
    CatalogCommitError,
    CatalogSession,
    CatalogSessionError,
)
from eea_datalakehouse.catalog.settings import PolarisSettings

from .polaris_fakes import FakePolarisRest

SETTINGS = PolarisSettings(uri="http://polaris.test/api/catalog")
AREA = "eea_lakehouse.water.bathing.bwd"
K = "key"


class FakeEngine(DuckDbEngine):
    """Records SQL; `fetch_all` answers a COUNT with `count` and a DESCRIBE with `columns`."""

    def __init__(self, count: int = 7, columns: list[dict[str, Any]] | None = None) -> None:
        super().__init__(SETTINGS, connect=lambda: None, token_provider=lambda: "t")
        self.sql: list[str] = []
        self.count = count
        self.columns = columns or []

    def fetch_all(self, sql: str) -> list[dict[str, Any]]:
        self.sql.append(sql)
        if sql.startswith("DESCRIBE"):
            return self.columns
        return [{"row_count": self.count}]

    def execute(self, sql: str) -> None:
        self.sql.append(sql)


def _catalog(rest: FakePolarisRest, engine: FakeEngine | None = None) -> PolarisCatalog:
    return PolarisCatalog(
        SETTINGS, rest=cast(PolarisRestClient, rest), engine=engine or FakeEngine()
    )


def _table_metadata(summary: dict[str, str] | None, snapshot: bool = True) -> dict[str, Any]:
    metadata: dict[str, Any] = {
        "current-schema-id": 1,
        "schemas": [
            {"schema-id": 0, "fields": [{"id": 1, "name": "old", "type": "int"}]},
            {
                "schema-id": 1,
                "fields": [
                    {"id": 1, "name": "id", "type": "long"},
                    {"id": 2, "name": "site", "type": "string"},
                    {"id": 3, "name": "tags", "type": {"type": "list", "element": "string"}},
                ],
            },
        ],
        "current-snapshot-id": 5 if snapshot else -1,
        "snapshots": [{"snapshot-id": 5, "summary": summary or {}}] if snapshot else [],
    }
    return metadata


def _bwd() -> FakePolarisRest:
    return (
        FakePolarisRest()
        .add_table("water.bathing.bwd.draft.stations", _table_metadata({"total-records": "42"}))
        .add_view(
            "water.bathing.bwd.draft.latest",
            sql='SELECT * FROM "eea_lakehouse"."water.bathing.bwd.draft"."stations"',
            fields=[{"id": 1, "name": "id", "type": "long"}],
        )
        .add_parquet("water.bathing.bwd.reference.countries", "s3://lake/water/bwd/countries/")
        .add_namespace("water", "bathing", "bwd", "versions")
    )


# -- tags helpers ----------------------------------------------------------------------


def test_normalise_tags() -> None:
    assert normalise_tags(["#Public", "public", " reviewed ", "", "#"]) == ["public", "reviewed"]
    with pytest.raises(CatalogOperationError, match="letters, digits"):
        normalise_tags(["two words"])
    with pytest.raises(CatalogOperationError, match="not a string"):
        normalise_tags("public")  # type: ignore[arg-type]


def test_parse_tags() -> None:
    assert parse_tags(None) == []
    assert parse_tags("a,b") == ["a", "b"]


# -- schema --------------------------------------------------------------------------------


def test_schema_of_a_table_comes_from_its_metadata() -> None:
    engine = FakeEngine()
    info = _catalog(_bwd(), engine).gettableitemsfrom(f"{AREA}.draft.stations", idempotency_key=K)

    assert info.schema == {"id": "long", "site": "string", "tags": "list<string>"}
    assert info.row_count == 42
    assert engine.sql == []  # no query needed


def test_schema_of_a_table_with_delete_files_counts_rows() -> None:
    rest = FakePolarisRest().add_table(
        "water.t", _table_metadata({"total-records": "42", "total-position-deletes": "3"})
    )
    engine = FakeEngine(count=39)
    info = _catalog(rest, engine).gettableitemsfrom("eea_lakehouse.water.t", idempotency_key=K)

    assert info.row_count == 39
    assert engine.sql == [
        'SELECT COUNT(*) AS "row_count" FROM "eea_lakehouse"."water"."t" AS "source"'
    ]


def test_schema_of_an_empty_table() -> None:
    rest = FakePolarisRest().add_table("water.t", _table_metadata(None, snapshot=False))
    assert (
        _catalog(rest).gettableitemsfrom("eea_lakehouse.water.t", idempotency_key=K).row_count == 0
    )


def test_schema_of_a_view_runs_its_sql() -> None:
    engine = FakeEngine(count=3)
    info = _catalog(_bwd(), engine).gettableitemsfrom(f"{AREA}.draft.latest", idempotency_key=K)

    assert info.schema == {"id": "long"}
    assert info.row_count == 3
    assert engine.sql == [
        'SELECT COUNT(*) AS "row_count" FROM '
        '(SELECT * FROM "eea_lakehouse"."water.bathing.bwd.draft"."stations") AS "source"'
    ]


def test_schema_of_a_parquet_table_reads_its_files() -> None:
    engine = FakeEngine(count=27, columns=[{"column_name": "code", "column_type": "VARCHAR"}])
    info = _catalog(_bwd(), engine).gettableitemsfrom(
        f"{AREA}.reference.countries", idempotency_key=K
    )

    assert info.schema == {"code": "VARCHAR"}
    assert info.row_count == 27
    assert engine.sql[0] == (
        "DESCRIBE SELECT * FROM "
        "read_parquet('s3://lake/water/bwd/countries/**/*.parquet', union_by_name = true)"
    )


def test_schema_through_the_session() -> None:
    session = CatalogSession(_catalog(_bwd()))
    session.use(AREA)

    assert session.schema("draft.stations").row_count == 42
    with pytest.raises(CatalogOperationError, match="is a folder"):
        session.schema("draft")
    with pytest.raises(CatalogOperationError, match="does not exist"):
        session.schema("draft.nope")


def test_view_sql_prefers_the_duckdb_dialect() -> None:
    rest = FakePolarisRest().add_view("water.v")
    rest.views[(("water",), "v")].metadata["versions"][0]["representations"] = [
        {"type": "sql", "sql": "SELECT 'trino'", "dialect": "trino"},
        {"type": "sql", "sql": "SELECT 'duckdb'", "dialect": "duckdb"},
    ]
    assert _catalog(rest).view_sql("eea_lakehouse.water.v") == "SELECT 'duckdb'"


# -- folders -----------------------------------------------------------------------------------


def test_ensure_folder_path_creates_only_missing_levels() -> None:
    rest = FakePolarisRest().add_namespace("water")
    catalog = _catalog(rest)

    assert catalog.ensure_folder_path("eea_lakehouse.water.bwd.draft") == [
        "eea_lakehouse.water.bwd",
        "eea_lakehouse.water.bwd.draft",
    ]
    assert catalog.ensure_folder_path("eea_lakehouse.water.bwd.draft") == []
    assert ("create_namespace", ("water",)) not in rest.calls


def test_ensure_folder_path_refuses_a_table() -> None:
    with pytest.raises(CatalogOperationError, match="is a table, not a folder"):
        _catalog(_bwd()).ensure_folder_path(f"{AREA}.draft.stations")


def test_createfolder() -> None:
    rest = _bwd()
    catalog = _catalog(rest)

    catalog.createfolder(f"{AREA}.archive", idempotency_key=K)
    assert rest.namespace_exists(["water", "bathing", "bwd", "archive"])
    catalog.createfolder(f"{AREA}.archive", idempotency_key=K)  # already there: fine
    with pytest.raises(CatalogOperationError, match="create_parents=True"):
        catalog.createfolder(f"{AREA}.x.y", idempotency_key=K)
    catalog.createfolder(f"{AREA}.x.y", create_parents=True, idempotency_key=K)
    assert rest.namespace_exists(["water", "bathing", "bwd", "x", "y"])
    with pytest.raises(CatalogOperationError, match="is a table, not a folder"):
        catalog.createfolder(f"{AREA}.draft.stations", idempotency_key=K)


def test_deletefolder() -> None:
    rest = _bwd()
    catalog = _catalog(rest)

    catalog.deletefolder(f"{AREA}.versions", idempotency_key=K)
    assert not rest.namespace_exists(["water", "bathing", "bwd", "versions"])
    catalog.deletefolder(f"{AREA}.versions", idempotency_key=K)  # already gone: fine
    with pytest.raises(CatalogOperationError, match="not empty — pass cascade=True"):
        catalog.deletefolder(f"{AREA}.draft", idempotency_key=K)
    with pytest.raises(CatalogOperationError, match="can't be deleted"):
        catalog.deletefolder("eea_lakehouse", idempotency_key=K)


def test_deletefolder_cascade_removes_everything_inside() -> None:
    rest = _bwd().add_table("water.bathing.bwd.draft.raw.samples")
    _catalog(rest).deletefolder(AREA, cascade=True, idempotency_key=K)

    assert not any(key[:3] == ("water", "bathing", "bwd") for key in rest.namespaces)
    assert not rest.tables and not rest.views and not rest.generic
    assert rest.namespace_exists(["water", "bathing"])


# -- wiki ------------------------------------------------------------------------------------


@pytest.mark.parametrize(
    "path",
    [AREA, f"{AREA}.draft.stations", f"{AREA}.draft.latest", f"{AREA}.reference.countries"],
)
def test_wiki_round_trip(path: str) -> None:
    catalog = _catalog(_bwd())

    with pytest.raises(CatalogOperationError, match="has no wiki"):
        catalog.getwikifrom(path, idempotency_key=K)
    catalog.setwikito(path, "# Bathing water\n", idempotency_key=K)
    assert catalog.getwikifrom(path, idempotency_key=K) == "# Bathing water\n"
    catalog.deletewiki(path, idempotency_key=K)
    with pytest.raises(CatalogOperationError, match="has no wiki"):
        catalog.getwikifrom(path, idempotency_key=K)


def test_wiki_of_a_parquet_table_keeps_its_registration() -> None:
    rest = _bwd()
    _catalog(rest).setwikito(f"{AREA}.reference.countries", "text", idempotency_key=K)

    entry = rest.generic[(("water", "bathing", "bwd", "reference"), "countries")]
    assert entry["base-location"] == "s3://lake/water/bwd/countries/"
    assert entry["format"] == "parquet"
    assert entry["properties"] == {"wiki": "text"}


def test_folder_wiki_carries_meta_data_tags_like_dremio() -> None:
    rest = _bwd()
    meta = [{"tag_name": "owner", "tag_value": "EEA", "tag_title": "Owner"}]
    _catalog(rest).setwikito(AREA, "About", tags=meta, idempotency_key=K)

    assert rest.namespaces[("water", "bathing", "bwd")]["wiki"] == (
        'About\n\n# Meta Data\n\tOwner : EEA\n<meta>\n<tag name="owner" value="EEA" '
        'title="Owner"/>\n</meta>'
    )


def test_meta_data_tags_are_ignored_on_a_table() -> None:
    rest = _bwd()
    meta = [{"tag_name": "owner", "tag_value": "EEA", "tag_title": "Owner"}]
    _catalog(rest).setwikito(f"{AREA}.draft.stations", "About", tags=meta, idempotency_key=K)

    assert rest.tables[(("water", "bathing", "bwd", "draft"), "stations")].properties == {
        "wiki": "About"
    }


def test_wiki_of_missing_paths() -> None:
    catalog = _catalog(_bwd())
    with pytest.raises(CatalogOperationError, match="does not exist"):
        catalog.getwikifrom(f"{AREA}.nope", idempotency_key=K)
    with pytest.raises(CatalogOperationError, match="does not exist"):
        catalog.setwikito(f"{AREA}.nope", "x", idempotency_key=K)
    catalog.deletewiki(f"{AREA}.nope", idempotency_key=K)  # no-op, like Dremio


# -- tags ------------------------------------------------------------------------------------


def test_table_tags_live_on_the_parent_namespace() -> None:
    rest = _bwd()
    catalog = _catalog(rest)
    path = f"{AREA}.draft.stations"

    assert catalog.gettagsfrom(path, idempotency_key=K) == []
    catalog.settagsto(path, ["#Public", "reviewed"], idempotency_key=K)

    assert rest.namespaces[("water", "bathing", "bwd", "draft")]["tags:stations"] == (
        "public,reviewed"
    )
    assert catalog.gettagsfrom(path, idempotency_key=K) == ["public", "reviewed"]
    catalog.deletetags(path, ["#public"], idempotency_key=K)
    assert catalog.gettagsfrom(path, idempotency_key=K) == ["reviewed"]
    catalog.settagsto(path, [], idempotency_key=K)
    assert "tags:stations" not in rest.namespaces[("water", "bathing", "bwd", "draft")]


def test_folder_tags_are_the_namespace_property() -> None:
    rest = _bwd()
    _catalog(rest).settagsto(AREA, ["water"], idempotency_key=K)
    assert rest.namespaces[("water", "bathing", "bwd")]["tags"] == "water"


def test_view_and_parquet_tags() -> None:
    rest = _bwd()
    catalog = _catalog(rest)
    catalog.settagsto(f"{AREA}.draft.latest", ["public"], idempotency_key=K)
    catalog.settagsto(f"{AREA}.reference.countries", ["ref"], idempotency_key=K)

    assert rest.namespaces[("water", "bathing", "bwd", "draft")]["tags:latest"] == "public"
    assert rest.namespaces[("water", "bathing", "bwd", "reference")]["tags:countries"] == "ref"


def test_tags_of_missing_paths_and_the_root() -> None:
    catalog = _catalog(_bwd())
    with pytest.raises(CatalogOperationError, match="does not exist"):
        catalog.gettagsfrom(f"{AREA}.nope", idempotency_key=K)
    with pytest.raises(CatalogOperationError, match="catalog itself has no tags"):
        catalog.settagsto("eea_lakehouse", ["x"], idempotency_key=K)


# -- through the session: queue, commit, roll back ------------------------------------


def test_session_metadata_verbs_commit() -> None:
    rest = _bwd()
    session = CatalogSession(_catalog(rest))
    session.use(AREA)

    session.create_folder("archive").set_wiki("archive", "Old data").set_tags(
        "draft.stations", ["#reviewed"]
    ).commit()

    assert rest.namespaces[("water", "bathing", "bwd", "archive")] == {"wiki": "Old data"}
    assert session.get_tags("draft.stations") == ["reviewed"]
    assert session.get_wiki("archive") == "Old data"


def test_session_rolls_back_metadata_verbs_on_failure() -> None:
    rest = _bwd()
    rest.namespaces[("water", "bathing", "bwd", "draft")]["tags:stations"] = "old"
    session = CatalogSession(_catalog(rest))
    session.use(AREA)

    session.create_folder("archive")
    session.set_tags("draft.stations", ["new"])
    session.set_wiki("draft.stations", "text")
    session.delete_folder("draft")  # not empty, no cascade: fails
    with pytest.raises(CatalogCommitError) as caught:
        session.commit()

    assert caught.value.rolled_back
    assert not rest.namespace_exists(["water", "bathing", "bwd", "archive"])
    assert rest.namespaces[("water", "bathing", "bwd", "draft")]["tags:stations"] == "old"
    assert "wiki" not in rest.tables[(("water", "bathing", "bwd", "draft"), "stations")].properties


def test_session_delete_folder_cascade() -> None:
    rest = _bwd()
    session = CatalogSession(_catalog(rest))
    session.use(AREA)

    report = session.delete_folder("draft", cascade=True).commit()

    assert report.succeeded == [f"delete folder '{AREA}.draft'"]
    assert not rest.namespace_exists(["water", "bathing", "bwd", "draft"])


def test_session_use_of_a_table_path_is_allowed_like_dremio() -> None:
    session = CatalogSession(_catalog(_bwd()))
    session.use(f"{AREA}.draft.stations")
    assert session.get_context() == f"{AREA}.draft.stations"
    with pytest.raises(CatalogSessionError):
        session.use(f"{AREA}.draft.nope")
