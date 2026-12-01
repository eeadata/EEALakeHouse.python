from __future__ import annotations

from typing import Any

import duckdb
import pytest

from eea_datalakehouse.catalog.duckdb_engine import DuckDbEngine, quote_identifier, quote_literal
from eea_datalakehouse.catalog.errors import CatalogAuthError, CatalogOperationError
from eea_datalakehouse.catalog.settings import PolarisSettings

URI = "http://polaris.test/api/catalog"


class FakeConnection:
    """Records statements; `fail_on` makes the first statement containing it raise."""

    def __init__(self, fail_on: dict[str, str] | None = None) -> None:
        self.statements: list[str] = []
        self.fail_on = fail_on or {}
        self.closed = False

    def execute(self, sql: str) -> FakeConnection:
        self.statements.append(sql)
        for needle, message in self.fail_on.items():
            if needle in sql:
                raise duckdb.Error(message)
        return self

    def close(self) -> None:
        self.closed = True


def _engine(
    settings: PolarisSettings | None = None,
    token: str | None = "user-jwt",
    connection: FakeConnection | None = None,
) -> tuple[DuckDbEngine, list[FakeConnection]]:
    made: list[FakeConnection] = []

    def connect() -> Any:
        made.append(connection or FakeConnection())
        return made[-1]

    engine = DuckDbEngine(
        settings or PolarisSettings(uri=URI, s3_access_key="ak", s3_secret_key="sk"),
        connect=connect,
        token_provider=lambda: token,
    )
    return engine, made


def test_quoting() -> None:
    assert quote_identifier('a"b') == '"a""b"'
    assert quote_literal("it's") == "'it''s'"


def test_table_ref_puts_the_whole_namespace_in_one_identifier() -> None:
    engine, _ = _engine()
    assert engine.table_ref(["water", "bwd", "draft"], "stations") == (
        '"eea_lakehouse"."water.bwd.draft"."stations"'
    )
    with pytest.raises(CatalogOperationError, match="not inside a namespace"):
        engine.table_ref([], "stations")


def test_connection_loads_extensions_creates_secrets_and_attaches_once() -> None:
    engine, made = _engine()

    engine.execute("SELECT 1")
    engine.execute("SELECT 2")

    assert len(made) == 1
    statements = made[0].statements
    assert statements[:4] == ["INSTALL iceberg", "LOAD iceberg", "INSTALL httpfs", "LOAD httpfs"]
    s3, polaris, attach = (s for s in statements if s.startswith(("CREATE", "ATTACH")))
    assert s3 == (
        "CREATE OR REPLACE SECRET eea_catalog_s3 (TYPE s3, KEY_ID 'ak', SECRET 'sk', "
        "ENDPOINT 'localhost:9100', URL_STYLE 'path', USE_SSL false, REGION 'us-east-1')"
    )
    assert polaris == (
        "CREATE OR REPLACE SECRET eea_catalog_polaris (TYPE iceberg, TOKEN 'user-jwt', "
        f"ENDPOINT '{URI}')"
    )
    assert attach == (
        "ATTACH 'eea_lakehouse' AS \"eea_lakehouse\" (TYPE iceberg, "
        f"ENDPOINT '{URI}', SECRET eea_catalog_polaris, ACCESS_DELEGATION_MODE 'none')"
    )
    assert statements[-2:] == ["SELECT 1", "SELECT 2"]


def test_client_credentials_without_a_user_token() -> None:
    settings = PolarisSettings(uri=URI, client_id="root", client_secret="s'cret")
    engine, _ = _engine(settings, token=None)
    polaris = engine.setup_statements()[1]
    assert "CLIENT_ID 'root', CLIENT_SECRET 's''cret'" in polaris
    assert "TOKEN" not in polaris


def test_no_identity_is_an_auth_error() -> None:
    engine, _ = _engine(PolarisSettings(uri=URI), token=None)
    with pytest.raises(CatalogAuthError, match="KEYCLOAK_ACCESS_TOKEN"):
        engine.execute("SELECT 1")


def test_vended_credentials_skip_the_static_key() -> None:
    engine, _ = _engine(PolarisSettings(uri=URI, vended_credentials=True))
    statements = engine.setup_statements()
    assert not any("TYPE s3" in s for s in statements)
    assert "ACCESS_DELEGATION_MODE 'vended_credentials'" in statements[-1]


def test_https_endpoint_turns_ssl_on() -> None:
    engine, _ = _engine(PolarisSettings(uri=URI, s3_endpoint="https://s3.example:443"))
    assert (
        "ENDPOINT 's3.example:443', URL_STYLE 'path', USE_SSL true" in engine.setup_statements()[0]
    )


def test_a_missing_optional_extension_is_skipped() -> None:
    engine, made = _engine(connection=FakeConnection(fail_on={"INSTALL spatial": "offline"}))
    engine.execute("SELECT 1")
    assert "SELECT 1" in made[0].statements


def test_a_failed_attach_closes_the_connection_and_explains() -> None:
    connection = FakeConnection(fail_on={"ATTACH": "Could not connect to server"})
    engine, _ = _engine(connection=connection)
    with pytest.raises(CatalogOperationError, match="could not attach the Polaris catalog"):
        engine.execute("SELECT 1")
    assert connection.closed


def test_a_refused_attach_is_an_auth_error() -> None:
    connection = FakeConnection(fail_on={"ATTACH": "HTTP 401 Unauthorized"})
    engine, _ = _engine(connection=connection)
    with pytest.raises(CatalogAuthError):
        engine.execute("SELECT 1")


def test_reset_opens_a_new_connection_with_the_current_token() -> None:
    tokens = iter(["first", "second"])
    current = {"token": next(tokens)}
    made: list[FakeConnection] = []

    def connect() -> FakeConnection:
        made.append(FakeConnection())
        return made[-1]

    engine = DuckDbEngine(
        PolarisSettings(uri=URI), connect=connect, token_provider=lambda: current["token"]
    )
    engine.execute("SELECT 1")
    current["token"] = next(tokens)
    engine.reset()
    engine.execute("SELECT 1")

    assert made[0].closed
    assert any("TOKEN 'first'" in s for s in made[0].statements)
    assert any("TOKEN 'second'" in s for s in made[1].statements)


def _real_engine() -> DuckDbEngine:
    """An engine on a plain in-memory DuckDB, without the catalog (no Polaris here)."""
    engine = DuckDbEngine(PolarisSettings(uri=URI), token_provider=lambda: "t")
    engine._connection = duckdb.connect()  # noqa: SLF001 — skip the ATTACH
    engine._token = "t"  # noqa: SLF001 — opened with the current token
    return engine


def test_queries_on_real_duckdb() -> None:
    engine = _real_engine()
    assert engine.fetch_all("SELECT 1 AS a, 'x' AS b") == [{"a": 1, "b": "x"}]
    assert engine.fetch_arrow("SELECT 1 AS a").to_pylist() == [{"a": 1}]
    assert engine.record_batches("SELECT range AS n FROM range(5)", 2).read_all().num_rows == 5


def test_sql_errors_name_the_statement() -> None:
    engine = _real_engine()
    with pytest.raises(CatalogOperationError, match="in: SELECT \\* FROM nope"):
        engine.execute("SELECT * FROM nope")


def test_query_refusals_are_auth_errors() -> None:
    engine, _ = _engine(connection=FakeConnection(fail_on={"SELECT": "HTTP 403 Forbidden"}))
    with pytest.raises(CatalogAuthError, match="no permission"):
        engine.execute("SELECT 1")


def test_the_stacks_own_ca_is_trusted_and_checked() -> None:
    engine, _ = _engine(PolarisSettings(uri="https://gateway/api/catalog", ca_file="/ca.crt"))
    statements = engine.setup_statements()
    assert statements[:2] == [
        "SET GLOBAL ca_cert_file = '/ca.crt'",
        "SET GLOBAL enable_server_cert_verification = true",
    ]
    assert not any("ca_cert_file" in s for s in _engine()[0].setup_statements())


def test_the_ca_reaches_the_cursors_streams_run_on() -> None:
    """Found against the live stack: %gpkg streams on cursors, and a session-only
    SET left them without the CA (certificate verification failed)."""
    connection = duckdb.connect()
    try:  # the CA settings belong to httpfs, which the engine installs first too
        connection.execute("INSTALL httpfs")
        connection.execute("LOAD httpfs")
    except duckdb.Error as exc:
        pytest.skip(f"DuckDB's httpfs extension can't be installed here: {exc}")
    engine = DuckDbEngine(
        PolarisSettings(uri="https://gateway/api/catalog", ca_file="/ca.crt"),
        token_provider=lambda: "t",
    )
    for statement in engine.setup_statements()[:2]:
        connection.execute(statement)
    cursor = connection.cursor()
    settings = dict(
        cursor.execute(
            "SELECT name, value FROM duckdb_settings() "
            "WHERE name IN ('ca_cert_file', 'enable_server_cert_verification')"
        ).fetchall()
    )
    assert settings == {"ca_cert_file": "/ca.crt", "enable_server_cert_verification": "true"}


def test_the_ca_is_left_alone_when_polaris_is_plain_http() -> None:
    """In the stack's JupyterLab: Polaris is http://polaris:8181 and TRINO_CA_FILE is set
    for Trino — DuckDB keeps its own CA bundle (it reads public HTTPS data too)."""
    engine, _ = _engine(PolarisSettings(uri="http://polaris:8181/api/catalog", ca_file="/ca.crt"))
    assert not any("ca_cert_file" in s for s in engine.setup_statements())
