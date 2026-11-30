"""`%ingest` on Polaris: upload to the object store, then an Iceberg or a read-only
Parquet table; `promote`."""

from __future__ import annotations

import re
from pathlib import Path
from typing import Any, cast

import duckdb
import httpx
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import respx
from pyarrow import fs as pafs

from catalog.polaris_fakes import FakePolarisRest  # tests/catalog, on sys.path via pytest
from eea_datalakehouse.catalog.duckdb_engine import DuckDbEngine
from eea_datalakehouse.catalog.errors import CatalogAuthError, CatalogOperationError
from eea_datalakehouse.catalog.object_store import ObjectStore, S3Credentials, s3_credentials
from eea_datalakehouse.catalog.polaris import PolarisCatalog
from eea_datalakehouse.catalog.polaris_rest import PolarisRestClient
from eea_datalakehouse.catalog.settings import PolarisSettings
from eea_datalakehouse.dds_ingestion.models import FileSpec
from eea_datalakehouse.dds_ingestion.polaris_ingest import (
    PolarisIngest,
    default_table_name,
    plain_key,
    promote,
    reader_sql,
    to_eea_identifier,
)
from eea_datalakehouse.dds_ingestion.session import (
    IngestCommitError,
    IngestSession,
    IngestSessionError,
)

SETTINGS = PolarisSettings(
    uri="http://polaris.test/api/catalog",
    s3_endpoint="http://rustfs.test:9000",
    s3_access_key="ak",
    s3_secret_key="sk",
)
NS_LOCATION = "s3://lake/catalog/water/bwd"
_CTAS = re.compile(r'^CREATE TABLE "eea_lakehouse"\."([^"]+)"\."([^"]+)" AS ')
# A JWT whose payload is {"preferred_username": "ana"}
TOKEN = "x.eyJwcmVmZXJyZWRfdXNlcm5hbWUiOiAiYW5hIn0.y"


class Engine(DuckDbEngine):
    """Records SQL; a CREATE TABLE … AS registers the table in the fake Polaris."""

    def __init__(self, rest: FakePolarisRest, fail_on: str | None = None, rows: int = 5) -> None:
        super().__init__(SETTINGS, connect=lambda: None, token_provider=lambda: TOKEN)
        self.rest = rest
        self.sql: list[str] = []
        self.fail_on = fail_on
        self.rows = rows

    def fetch_all(self, sql: str) -> list[dict[str, Any]]:
        self.sql.append(sql)
        if sql.startswith("DESCRIBE"):
            return [{"column_name": "id", "column_type": "BIGINT"}]
        return [{"row_count": self.rows}]

    def execute(self, sql: str) -> None:
        self.sql.append(sql)
        if self.fail_on and self.fail_on in sql:
            raise CatalogOperationError("DuckDB: boom")
        created = _CTAS.match(sql)
        if created:
            self.rest.add_table(".".join(created.groups()))


@pytest.fixture
def bucket(tmp_path: Path) -> Path:
    root = tmp_path / "s3"
    for name in ("lake", "staging"):  # the buckets the tests use
        (root / name).mkdir(parents=True)
    return root


def _store(bucket: Path) -> Any:
    def make(creds: S3Credentials) -> ObjectStore:
        return ObjectStore(
            SETTINGS, creds, filesystem=pafs.SubTreeFileSystem(str(bucket), pafs.LocalFileSystem())
        )

    return make


def _rest() -> FakePolarisRest:
    rest = FakePolarisRest().add_namespace("water", "bwd")
    rest.namespaces[("water",)]["location"] = "s3://lake/catalog/water"
    return rest


def _setup(
    rest: FakePolarisRest | None = None, **engine_args: Any
) -> tuple[PolarisCatalog, FakePolarisRest, Engine]:
    rest = rest or _rest()
    engine = Engine(rest, **engine_args)
    catalog = PolarisCatalog(SETTINGS, rest=cast(PolarisRestClient, rest), engine=engine)
    return catalog, rest, engine


def _folder(tmp_path: Path, kind: str = "parquet", names: tuple[str, ...] = ("a",)) -> Path:
    folder = tmp_path / "bw_2026"
    folder.mkdir(exist_ok=True)
    for name in names:
        if kind == "parquet":
            pq.write_table(pa.table({"id": [1, 2]}), folder / f"{name}.parquet")
        else:
            (folder / f"{name}.csv").write_text("id;name\n1;x\n2;y\n")
    return folder


def _ingest(catalog: PolarisCatalog, folder: Path, bucket: Path, **kwargs: Any) -> PolarisIngest:
    kwargs.setdefault("data_format", "parquet")
    return PolarisIngest(
        folder,
        kwargs.pop("target", "eea_lakehouse.water.bwd"),
        catalog=catalog,
        store=_store(bucket),
        token_provider=lambda: None,
        show_progress=False,
        **kwargs,
    )


def _files(root: Path) -> list[str]:
    return sorted(p.relative_to(root).as_posix() for p in root.rglob("*") if p.is_file())


# -- names and SQL ---------------------------------------------------------------------


def test_to_eea_identifier() -> None:
    assert to_eea_identifier("Water Temperature-2026.v1") == "water_temperature_2026_v1"
    assert to_eea_identifier("Île de Köln") == "ile_de_koln"


def test_default_table_name_follows_dds() -> None:
    assert default_table_name(None, [FileSpec("Stations 2026.parquet", 1)]) == "stations_2026"
    assert default_table_name(None, [FileSpec("country=at/part-1.parquet", 1)]) == "countryat"
    assert default_table_name("Water Temp", [FileSpec("a.parquet", 1)]) == "water_temp"
    with pytest.raises(CatalogOperationError, match="pass table_name"):
        default_table_name("***", [FileSpec("a.parquet", 1)])


def test_plain_key() -> None:
    assert plain_key("2026/Zürich [v1].parquet") == "2026/Zurich_v1_.parquet"


def test_reader_sql_on_real_duckdb(tmp_path: Path) -> None:
    csv = tmp_path / "a.csv"
    csv.write_text("id;name\n1;x\n2;y\n")
    sql = reader_sql("csv", [str(csv)], {"delimiter": ";", "header": True})
    assert "delim = ';'" in sql and "header = true" in sql
    assert duckdb.connect().execute(f"SELECT COUNT(*), MAX(name) FROM {sql}").fetchone() == (2, "y")

    jsn = tmp_path / "a.json"
    jsn.write_text('[{"id": 1}, {"id": 2}]')
    sql = reader_sql("json", [str(jsn)], {"format": "array"})
    assert duckdb.connect().execute(f"SELECT SUM(id) FROM {sql}").fetchone() == (3,)

    with pytest.raises(CatalogOperationError, match="is not an option name"):
        reader_sql("csv", ["x"], {"bad name; DROP": 1})


def test_argument_checks(tmp_path: Path) -> None:
    catalog, _, _ = _setup()
    with pytest.raises(ValueError, match="must be Parquet"):
        PolarisIngest(tmp_path, "w", data_format="csv", catalog=catalog, table_format="parquet")
    with pytest.raises(ValueError, match="needs table_format='parquet'"):
        PolarisIngest(tmp_path, "w", data_format="parquet", catalog=catalog, sub_path="2026")
    with pytest.raises(ValueError, match="conflict_mode"):
        PolarisIngest(tmp_path, "w", data_format="parquet", catalog=catalog, conflict_mode="x")


# -- Iceberg (the default) -------------------------------------------------------------


def test_iceberg_ingest_stages_loads_and_cleans_up(tmp_path: Path, bucket: Path) -> None:
    catalog, rest, engine = _setup()
    folder = _folder(tmp_path, names=("a", "b"))

    outcome = _ingest(catalog, folder, bucket).run()

    assert outcome.table == "eea_lakehouse.water.bwd.a"
    assert (outcome.action, outcome.rows, outcome.files) == ("created", 5, 2)
    assert rest.table_exists(["water", "bwd"], "a")
    secret = next(s for s in engine.sql if "SECRET" in s)
    assert re.search(r"SCOPE 's3://lake/_ingestion/service/\d{8}T\d{6}Z-\w+/a/'\)$", secret)
    ctas = next(s for s in engine.sql if s.startswith("CREATE TABLE"))
    assert ctas.startswith(
        'CREATE TABLE "eea_lakehouse"."water.bwd"."a" AS SELECT * FROM read_parquet(['
    )
    assert "/a/a.parquet', 's3://lake/_ingestion/" in ctas
    assert _files(bucket) == []  # staged files removed


def test_iceberg_ingest_of_csv(tmp_path: Path, bucket: Path) -> None:
    catalog, _, engine = _setup()
    folder = _folder(tmp_path, kind="csv")
    _ingest(catalog, folder, bucket, data_format="csv", csv_options={"delimiter": ";"}).run()
    ctas = next(s for s in engine.sql if s.startswith("CREATE TABLE"))
    assert "read_csv([" in ctas and "delim = ';'" in ctas


def test_iceberg_append_and_replace(tmp_path: Path, bucket: Path) -> None:
    catalog, rest, engine = _setup(_rest().add_table("water.bwd.a"))
    folder = _folder(tmp_path)

    assert _ingest(catalog, folder, bucket, conflict_mode="append").run().action == "appended"
    assert any(
        s.startswith('INSERT INTO "eea_lakehouse"."water.bwd"."a" BY NAME SELECT')
        for s in engine.sql
    )

    assert _ingest(catalog, folder, bucket, conflict_mode="replace").run().action == "replaced"
    assert ("drop_table", ("water", "bwd"), "a", True) in rest.calls


def test_existing_table_fails_before_any_upload(tmp_path: Path, bucket: Path) -> None:
    catalog, _, _ = _setup(_rest().add_table("water.bwd.a"))
    with pytest.raises(CatalogOperationError, match="already exists — pass conflict_mode"):
        _ingest(catalog, _folder(tmp_path), bucket).run()
    assert _files(bucket) == []


def test_a_failed_load_keeps_the_staged_files_unless_asked(tmp_path: Path, bucket: Path) -> None:
    catalog, _, _ = _setup(fail_on="CREATE TABLE")
    with pytest.raises(CatalogOperationError, match="boom") as caught:
        _ingest(catalog, _folder(tmp_path), bucket).run()
    assert any("files are kept at s3://lake/_ingestion/" in note for note in caught.value.__notes__)
    assert len(_files(bucket)) == 1

    catalog, _, _ = _setup(fail_on="CREATE TABLE")
    for path in bucket.rglob("*.parquet"):
        path.unlink()
    with pytest.raises(CatalogOperationError, match="boom"):
        _ingest(catalog, _folder(tmp_path), bucket, cleanup_on_failure=True).run()
    assert _files(bucket) == []


def test_ingest_bucket_setting_wins(tmp_path: Path, bucket: Path) -> None:
    catalog, _, engine = _setup()
    catalog._settings = PolarisSettings(  # noqa: SLF001
        uri=SETTINGS.uri,
        s3_access_key="ak",
        s3_secret_key="sk",
        ingest_bucket="staging",
        ingest_prefix="in",
    )
    _ingest(catalog, _folder(tmp_path), bucket).run()
    assert any("SCOPE 's3://staging/in/service/" in s for s in engine.sql)


def test_missing_namespace_says_how_to_create_it(tmp_path: Path, bucket: Path) -> None:
    catalog, _, _ = _setup()
    with pytest.raises(CatalogOperationError, match=r"create_folder\('eea_lakehouse.water.nope'"):
        _ingest(catalog, _folder(tmp_path), bucket, target="water/nope").run()


# -- read-only Parquet -----------------------------------------------------------------


def test_parquet_ingest_uploads_in_place_and_registers(tmp_path: Path, bucket: Path) -> None:
    catalog, rest, _ = _setup()
    folder = _folder(tmp_path, names=("a", "b"))

    outcome = _ingest(catalog, folder, bucket, table_format="parquet", table_name="temps").run()

    assert (outcome.action, outcome.rows, outcome.files) == ("created", 4, 2)
    assert outcome.location == f"{NS_LOCATION}/temps/"
    assert _files(bucket) == [
        "lake/catalog/water/bwd/temps/a.parquet",
        "lake/catalog/water/bwd/temps/b.parquet",
    ]
    entry = rest.generic[(("water", "bwd"), "temps")]
    assert (entry["format"], entry["base-location"]) == ("parquet", f"{NS_LOCATION}/temps/")
    assert catalog.entry_kind("eea_lakehouse.water.bwd.temps", idempotency_key="k") == "TABLE"


def test_parquet_table_grows_by_sub_path(tmp_path: Path, bucket: Path) -> None:
    catalog, _, _ = _setup()
    folder = _folder(tmp_path)
    args = {"table_format": "parquet", "table_name": "temps"}

    _ingest(catalog, folder, bucket, sub_path="2025", **args).run()
    outcome = _ingest(catalog, folder, bucket, sub_path="2026", **args).run()

    assert outcome.action == "appended"
    assert _files(bucket) == [
        "lake/catalog/water/bwd/temps/2025/a.parquet",
        "lake/catalog/water/bwd/temps/2026/a.parquet",
    ]
    with pytest.raises(CatalogOperationError, match="already holds 1 file"):
        _ingest(catalog, folder, bucket, sub_path="2026", **args).run()
    replaced = _ingest(catalog, folder, bucket, sub_path="2026", conflict_mode="replace", **args)
    assert replaced.run().action == "replaced"
    assert len(_files(bucket)) == 2  # 2025 untouched


def test_parquet_append_refuses_same_named_files(tmp_path: Path, bucket: Path) -> None:
    catalog, _, _ = _setup()
    folder = _folder(tmp_path)
    args = {"table_format": "parquet", "table_name": "temps"}
    _ingest(catalog, folder, bucket, **args).run()
    with pytest.raises(CatalogOperationError, match="same name"):
        _ingest(catalog, folder, bucket, conflict_mode="append", **args).run()


def test_parquet_registration_is_undone_when_the_upload_fails(tmp_path: Path, bucket: Path) -> None:
    catalog, rest, _ = _setup()

    def broken(creds: S3Credentials) -> ObjectStore:
        store = _store(bucket)(creds)
        store.upload = lambda local, url: (_ for _ in ()).throw(CatalogOperationError("down"))  # type: ignore[method-assign]
        return store

    job = _ingest(catalog, _folder(tmp_path), bucket, table_format="parquet")
    job._store = broken  # noqa: SLF001
    with pytest.raises(CatalogOperationError, match="down"):
        job.run()
    assert (("water", "bwd"), "a") not in rest.generic


def test_append_to_the_other_format_is_refused(tmp_path: Path, bucket: Path) -> None:
    catalog, _, _ = _setup(_rest().add_parquet("water.bwd.a"))
    with pytest.raises(CatalogOperationError, match="promote it first"):
        _ingest(catalog, _folder(tmp_path), bucket, conflict_mode="append").run()


# -- promote ---------------------------------------------------------------------------


def test_promote_turns_a_parquet_table_into_iceberg(tmp_path: Path, bucket: Path) -> None:
    catalog, rest, engine = _setup()
    _ingest(
        catalog, _folder(tmp_path, names=("a", "b")), bucket, table_format="parquet", table_name="t"
    ).run()
    rest.generic[(("water", "bwd"), "t")]["properties"]["wiki"] = "About t"

    outcome = promote(
        catalog, "eea_lakehouse.water.bwd.t", store=_store(bucket), token_provider=lambda: None
    )

    assert (outcome.action, outcome.files, outcome.rows) == ("promoted", 2, 5)
    assert (("water", "bwd"), "t") not in rest.generic
    assert rest.tables[(("water", "bwd"), "t")].properties == {"wiki": "About t"}
    assert _files(bucket) == []
    assert any(s.startswith('CREATE TABLE "eea_lakehouse"."water.bwd"."t" AS') for s in engine.sql)


def test_promote_restores_the_registration_when_the_load_fails(
    tmp_path: Path, bucket: Path
) -> None:
    catalog, rest, _ = _setup(fail_on="CREATE TABLE")
    _ingest(catalog, _folder(tmp_path), bucket, table_format="parquet", table_name="t").run()
    with pytest.raises(CatalogOperationError, match="boom"):
        promote(
            catalog, "eea_lakehouse.water.bwd.t", store=_store(bucket), token_provider=lambda: None
        )
    assert (("water", "bwd"), "t") in rest.generic
    assert len(_files(bucket)) == 1


def test_promote_only_a_parquet_table() -> None:
    catalog, _, _ = _setup(_rest().add_table("water.bwd.t"))
    with pytest.raises(CatalogOperationError, match="an Iceberg table already"):
        promote(catalog, "eea_lakehouse.water.bwd.t")


# -- credentials -----------------------------------------------------------------------

_STS_OK = """<AssumeRoleWithWebIdentityResponse xmlns="https://sts.amazonaws.com/doc/2011-06-15/">
<AssumeRoleWithWebIdentityResult><Credentials><AccessKeyId>UAK</AccessKeyId>
<SecretAccessKey>USK</SecretAccessKey><SessionToken>UST</SessionToken></Credentials>
</AssumeRoleWithWebIdentityResult></AssumeRoleWithWebIdentityResponse>"""


@respx.mock
def test_sts_gives_the_users_own_keys() -> None:
    route = respx.post("http://rustfs.test:9000").mock(
        return_value=httpx.Response(200, text=_STS_OK)
    )
    creds = s3_credentials(SETTINGS, token_provider=lambda: TOKEN)
    assert (creds.access_key, creds.session_token, creds.source) == ("UAK", "UST", "sts")
    form = route.calls[0].request.content.decode()
    assert (
        "Action=AssumeRoleWithWebIdentity" in form
        and "RoleSessionName=eea-datalakehouse-ana" in form
    )


@respx.mock
def test_without_sts_the_static_key_is_used_and_said_why() -> None:
    respx.post("http://rustfs.test:9000").mock(
        return_value=httpx.Response(400, text="no OIDC provider")
    )
    creds = s3_credentials(SETTINGS, token_provider=lambda: TOKEN)
    assert (creds.access_key, creds.source) == ("ak", "static")
    assert "no OIDC provider" in creds.note


def test_no_storage_credentials_at_all() -> None:
    with pytest.raises(CatalogAuthError, match="RUSTFS_ACCESS_KEY"):
        s3_credentials(PolarisSettings(uri="http://p"), token_provider=lambda: None)


# -- through IngestSession (%ingest) ---------------------------------------------------

POLARIS_ENV = {"EEA_CATALOG_BACKEND": "polaris", "POLARIS_URI": "http://polaris.test/api/catalog"}


def _session(
    catalog: PolarisCatalog, bucket: Path, monkeypatch: pytest.MonkeyPatch
) -> IngestSession:
    import eea_datalakehouse.dds_ingestion.polaris_ingest as module

    original = module.PolarisIngest.__init__

    def init(self: PolarisIngest, *args: Any, **kwargs: Any) -> None:
        original(self, *args, **{**kwargs, "store": _store(bucket), "token_provider": lambda: None})

    monkeypatch.setattr(module.PolarisIngest, "__init__", init)
    return IngestSession(catalog=lambda: catalog, env=POLARIS_ENV)


def test_session_commit_on_polaris(
    tmp_path: Path, bucket: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    catalog, rest, _ = _setup()
    session = _session(catalog, bucket, monkeypatch)

    session.ingest(
        _folder(tmp_path),
        "water.bwd",
        data_format="parquet",
        intent="editable",
        upload_mode="proxy",
        show_progress=False,
    )
    report = session.commit()

    (outcome,) = report.outcomes
    assert str(outcome) == "created iceberg table eea_lakehouse.water.bwd.a (5 rows, 1 files)"
    notes = outcome.notes  # type: ignore[union-attr]
    assert notes[0] == (
        "ignored on Polaris (Document Service options): intent='editable', upload_mode='proxy'"
    )
    assert notes[1].startswith("uploaded with the shared storage key — no Keycloak token")
    assert rest.table_exists(["water", "bwd"], "a")


def test_session_commit_failure_on_polaris(
    tmp_path: Path, bucket: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    catalog, _, _ = _setup(_rest().add_table("water.bwd.a"))
    session = _session(catalog, bucket, monkeypatch)
    session.ingest(_folder(tmp_path), "water.bwd", data_format="parquet", show_progress=False)
    with pytest.raises(IngestCommitError, match="already exists"):
        session.commit()


def test_session_diagnose_on_polaris(
    tmp_path: Path,
    bucket: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    catalog, _, _ = _setup()
    session = _session(catalog, bucket, monkeypatch)
    session.ingest(_folder(tmp_path), "water.bwd", data_format="parquet")
    session.diagnose()
    out = capsys.readouterr().out
    assert "✓ files: 1 parquet file(s)" in out
    assert "✓ target: eea_lakehouse.water.bwd.a (new)" in out
    assert "✓ storage: s3://lake/_ingestion/service/" in out
    assert _files(bucket) == []  # nothing uploaded


def test_session_promote_is_polaris_only() -> None:
    with pytest.raises(IngestSessionError, match="promote is for the Polaris catalog"):
        IngestSession(env={}).promote("catalog.a.b")


def test_diagnose_reports_a_missing_bucket(
    tmp_path: Path,
    bucket: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Found against the live stack: an empty listing of a missing bucket read as reachable."""
    catalog, _, _ = _setup()
    catalog._settings = PolarisSettings(  # noqa: SLF001
        uri=SETTINGS.uri, s3_access_key="ak", s3_secret_key="sk", ingest_bucket="no_such_bucket"
    )
    session = _session(catalog, bucket, monkeypatch)
    session.ingest(_folder(tmp_path), "water.bwd", data_format="parquet")
    session.diagnose()
    assert "✗ storage: the bucket of s3://no_such_bucket/" in capsys.readouterr().out


def test_a_new_parquet_table_refuses_stray_files_at_its_location(
    tmp_path: Path, bucket: Path
) -> None:
    """Found against the live stack: files of an earlier table dropped without purge
    were silently read as part of a new read-only table."""
    catalog, rest, _ = _setup()
    stray = bucket / "lake/catalog/water/bwd/temps/data/old.parquet"
    stray.parent.mkdir(parents=True)
    pq.write_table(pa.table({"id": [9]}), stray)
    args = {"table_format": "parquet", "table_name": "temps", "sub_path": "2026"}

    with pytest.raises(CatalogOperationError, match="belong to no table"):
        _ingest(catalog, _folder(tmp_path), bucket, **args).run()
    assert (("water", "bwd"), "temps") not in rest.generic  # nothing registered
    assert _files(bucket) == ["lake/catalog/water/bwd/temps/data/old.parquet"]

    _ingest(catalog, _folder(tmp_path), bucket, conflict_mode="replace", **args).run()
    assert _files(bucket) == ["lake/catalog/water/bwd/temps/2026/a.parquet"]


def test_with_the_users_own_keys_staging_is_inside_the_namespace(
    tmp_path: Path, bucket: Path
) -> None:
    """Found against the live stack: a user's RustFS keys may write only below the
    namespaces they have grants on, not the shared staging prefix."""
    catalog, _, engine = _setup()

    def own_keys(job: PolarisIngest) -> S3Credentials:
        return S3Credentials("uak", "usk", "ust", source="sts")

    job = _ingest(catalog, _folder(tmp_path), bucket)
    job._credentials = lambda: own_keys(job)  # type: ignore[method-assign]  # noqa: SLF001
    job.run()

    secret = next(s for s in engine.sql if "SECRET" in s)
    assert re.search(
        r"SCOPE 's3://lake/catalog/water/bwd/_ingestion/service-\d{8}T\d{6}Z-\w+/a/'\)$", secret
    )
    assert "SESSION_TOKEN 'ust'" in secret
    assert _files(bucket) == []  # staged files removed


def test_a_bucket_the_keys_may_not_inspect_counts_as_there() -> None:
    class Refusing:
        def get_file_info(self, path: str) -> Any:
            raise OSError("AWS Error ACCESS_DENIED during HeadBucket operation")

    store = ObjectStore(SETTINGS, S3Credentials("a", "b"), filesystem=Refusing())
    assert store.bucket_exists("s3://lakehouse/x/") is True


def _entries(root: Path) -> list[str]:
    """Every file and folder under `root` (an empty folder is what S3 keeps as a marker)."""
    return sorted(p.relative_to(root).as_posix() for p in root.rglob("*"))


def _own_keys(job: PolarisIngest) -> PolarisIngest:
    job._credentials = lambda: S3Credentials("uak", "usk", "ust", source="sts")  # type: ignore[method-assign]  # noqa: SLF001
    return job


def test_a_completed_ingest_leaves_nothing_under_ingestion(tmp_path: Path, bucket: Path) -> None:
    """Found against the live stack: the staged files went, but their folders stayed —
    pyarrow writes an empty marker for a folder whose last file is deleted."""
    catalog, _, _ = _setup()

    _own_keys(_ingest(catalog, _folder(tmp_path), bucket)).run()  # staged inside the namespace
    _ingest(catalog, _folder(tmp_path), bucket, table_name="b").run()  # the shared staging area

    assert [e for e in _entries(bucket) if "_ingestion" in e] == []
    assert (bucket / "lake/catalog/water/bwd").is_dir()  # the namespace's own folder stays


def test_another_runs_staging_is_left_alone(tmp_path: Path, bucket: Path) -> None:
    catalog, _, _ = _setup()
    other = bucket / "lake/catalog/water/bwd/_ingestion/someone-20261130T000000Z-abcdef/t/x.parquet"
    other.parent.mkdir(parents=True)
    other.write_bytes(b"in progress")

    _own_keys(_ingest(catalog, _folder(tmp_path), bucket)).run()

    assert [e for e in _entries(bucket) if "_ingestion" in e] == [
        "lake/catalog/water/bwd/_ingestion",
        "lake/catalog/water/bwd/_ingestion/someone-20261130T000000Z-abcdef",
        "lake/catalog/water/bwd/_ingestion/someone-20261130T000000Z-abcdef/t",
        "lake/catalog/water/bwd/_ingestion/someone-20261130T000000Z-abcdef/t/x.parquet",
    ]


def test_cleanup_on_failure_leaves_no_folders_either(tmp_path: Path, bucket: Path) -> None:
    catalog, _, _ = _setup(fail_on="CREATE TABLE")
    with pytest.raises(CatalogOperationError, match="boom"):
        _ingest(catalog, _folder(tmp_path), bucket, cleanup_on_failure=True).run()
    assert [e for e in _entries(bucket) if "_ingestion" in e] == []


def test_remove_folder_refuses_a_stop_that_is_not_a_parent(bucket: Path) -> None:
    store = _store(bucket)(S3Credentials("a", "b"))
    with pytest.raises(ValueError, match="is not a parent"):
        store.remove_folder("s3://lake/a/b", up_to="s3://lake/x")
