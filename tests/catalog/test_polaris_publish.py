"""`publish` on Polaris: each #public view pushed to DDS' public store as one Parquet file."""

from __future__ import annotations

import re
from pathlib import Path
from typing import Any, cast

import httpx
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import respx

from eea_datalakehouse.catalog.dds_public import PublicDataClient
from eea_datalakehouse.catalog.duckdb_engine import DuckDbEngine
from eea_datalakehouse.catalog.errors import CatalogAuthError, CatalogOperationError
from eea_datalakehouse.catalog.polaris import PolarisCatalog
from eea_datalakehouse.catalog.polaris_rest import PolarisRestClient
from eea_datalakehouse.catalog.session import (
    CatalogCommitError,
    CatalogSession,
    CatalogSessionError,
)
from eea_datalakehouse.catalog.settings import PolarisSettings

from .polaris_fakes import FakePolarisRest

DDS = "http://dds.test"
SETTINGS = PolarisSettings(uri="http://polaris.test/api/catalog", dds_base_url=DDS)
AREA = "eea_lakehouse.water.bathing.bwd"
_COPY = re.compile(r"^COPY \(SELECT \* FROM (.+)\) TO '([^']+)' \(FORMAT parquet")


class CopyEngine(DuckDbEngine):
    """A COPY … TO '<file>' writes a small real Parquet file there."""

    def __init__(self, fail_on: str | None = None) -> None:
        super().__init__(SETTINGS, connect=lambda: None, token_provider=lambda: "t")
        self.copies: list[tuple[str, str]] = []
        self.fail_on = fail_on

    def execute(self, sql: str) -> None:
        match = _COPY.match(sql)
        assert match, sql
        source, target = match.groups()
        if self.fail_on and self.fail_on in source:
            raise CatalogOperationError("DuckDB: boom")
        self.copies.append((source, target))
        pq.write_table(pa.table({"id": [1, 2, 3]}), target)


def _area() -> FakePolarisRest:
    rest = (
        FakePolarisRest()
        .add_table("water.bathing.bwd.versions.v1.stations")
        .add_table("water.bathing.bwd.versions.v1.eu.sites")
        .add_namespace("water", "bathing", "bwd", "draft")
        .add_namespace("water", "bathing", "bwd", "reference")
        .add_view("water.bathing.bwd.stations", 'SELECT * FROM "s"')
        .add_view("water.bathing.bwd.eu.sites", 'SELECT * FROM "e"')
        .add_view("water.bathing.bwd.unreleased", 'SELECT * FROM "u"')
        .add_view("water.bathing.bwd.draft.wip", 'SELECT * FROM "w"')
    )
    rest.namespaces[("water", "bathing", "bwd")]["tags:stations"] = "public"
    rest.namespaces[("water", "bathing", "bwd", "eu")]["tags:sites"] = "public,reviewed"
    rest.namespaces[("water", "bathing", "bwd", "draft")]["tags:wip"] = "public"
    return rest


def _catalog(
    rest: FakePolarisRest, engine: CopyEngine, token: str | None = "user-jwt"
) -> PolarisCatalog:
    public = PublicDataClient(DDS, token_provider=lambda: token)
    return PolarisCatalog(
        SETTINGS, rest=cast(PolarisRestClient, rest), engine=engine, public=public
    )


def _push_route(status: int = 200) -> respx.Route:
    def answer(request: httpx.Request) -> httpx.Response:
        if status != 200:
            return httpx.Response(status, json={"message": "not a publisher"})
        folder = request.url.path.removeprefix("/api/v1/public/files/")
        return httpx.Response(
            200,
            json={"folder": f"{folder}/", "url": f"s3://public/{folder}/", "files": 1, "rows": 3},
        )

    return respx.post(url__regex=rf"{DDS}/api/v1/public/files/.*").mock(side_effect=answer)


@respx.mock
def test_publish_pushes_each_public_view_to_its_own_folder() -> None:
    route = _push_route()
    engine = CopyEngine()
    notes: list[str] = []

    replaced, undo = _catalog(_area(), engine).publish_dataflow(
        AREA, overwrite=True, partitions=(), idempotency_key="k", notes=notes
    )

    assert replaced == 2
    undo()  # nothing to undo: a no-op
    assert [s for s, _ in engine.copies] == ['(SELECT * FROM "e")', '(SELECT * FROM "s")']
    pushed = [str(call.request.url.path) for call in route.calls]
    assert pushed == [
        "/api/v1/public/files/water/bathing/bwd/eu/sites",
        "/api/v1/public/files/water/bathing/bwd/stations",
    ]
    request = route.calls[0].request
    assert request.headers["X-Keycloak-Token"] == "user-jwt"
    assert b'filename="data.parquet"' in request.content
    assert notes == [
        f"skipped '{AREA}.unreleased': no #public tag",
        f"published '{AREA}.eu.sites' to s3://public/water/bathing/bwd/eu/sites/ (3 rows)",
        f"published '{AREA}.stations' to s3://public/water/bathing/bwd/stations/ (3 rows)",
    ]
    assert all(not Path(target).exists() for _, target in engine.copies)  # cleaned up


@respx.mock
def test_a_failure_names_what_is_already_published() -> None:
    _push_route()
    with pytest.raises(CatalogOperationError, match=r"publishing '.*stations' failed.*eu.sites"):
        _catalog(_area(), CopyEngine(fail_on='"s"')).publish_dataflow(
            AREA, overwrite=True, partitions=(), idempotency_key="k", notes=[]
        )


@respx.mock
def test_not_a_publisher_is_an_auth_error() -> None:
    _push_route(status=403)
    with pytest.raises(CatalogOperationError, match="not a publisher") as caught:
        _catalog(_area(), CopyEngine()).publish_dataflow(
            AREA, overwrite=True, partitions=(), idempotency_key="k", notes=[]
        )
    assert isinstance(caught.value.__cause__, CatalogAuthError)


def test_publishing_needs_a_sign_in() -> None:
    client = PublicDataClient(DDS, token_provider=lambda: None)
    with pytest.raises(CatalogAuthError, match="KEYCLOAK_ACCESS_TOKEN"):
        client.config()


def test_publishing_needs_dds() -> None:
    catalog = PolarisCatalog(
        PolarisSettings(uri="http://polaris.test/api/catalog"),
        rest=cast(PolarisRestClient, _area()),
        engine=CopyEngine(),
    )
    with pytest.raises(CatalogOperationError, match="DDS_BASE_URL"):
        catalog.publish_dataflow(AREA, overwrite=True, partitions=(), idempotency_key="k", notes=[])


@pytest.mark.parametrize(
    ("kwargs", "message"),
    [
        ({"overwrite": True, "partitions": ("year",)}, "partition_by is not available"),
        ({"overwrite": False, "partitions": ()}, "overwrite=False is not available"),
    ],
)
def test_options_polaris_does_not_have(kwargs: dict[str, Any], message: str) -> None:
    with pytest.raises(CatalogOperationError, match=message):
        _catalog(_area(), CopyEngine()).publish_dataflow(
            AREA, idempotency_key="k", notes=[], **kwargs
        )


def test_no_public_views() -> None:
    rest = (
        FakePolarisRest()
        .add_view("water.bathing.bwd.stations")
        .add_namespace("water", "bathing", "bwd", "draft")
    )
    with pytest.raises(CatalogOperationError, match="no views tagged '#public'"):
        _catalog(rest, CopyEngine()).publish_dataflow(
            AREA, overwrite=True, partitions=(), idempotency_key="k", notes=[]
        )


# -- through the session ----------------------------------------------------------------------


@respx.mock
def test_session_publish_reports_and_cannot_be_undone() -> None:
    _push_route()
    session = CatalogSession(_catalog(_area(), CopyEngine()))
    session.use(AREA)

    report = session.publish().commit()

    assert report.succeeded == [
        f"publish the #public views of '{AREA}' to 'the public data store (water/bathing/bwd/…)'"
    ]
    assert sum(note.startswith("published") for note in report.notes) == 2


def test_session_refuses_partition_by_when_queued() -> None:
    session = CatalogSession(_catalog(_area(), CopyEngine()))
    session.use(AREA)
    with pytest.raises(CatalogSessionError, match="partition_by is not available"):
        session.publish(partition_by=["year"])


@respx.mock
def test_session_publish_failure_rolls_back_earlier_steps() -> None:
    _push_route(status=403)
    rest = _area()
    session = CatalogSession(_catalog(rest, CopyEngine()))
    session.use(AREA)

    session.create_folder("archive").publish()
    with pytest.raises(CatalogCommitError):
        session.commit()

    assert not rest.namespace_exists(["water", "bathing", "bwd", "archive"])
