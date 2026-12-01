"""`DuckDbEngine` — SQL over the Polaris catalog, in this kernel.

One DuckDB connection, opened on first use, with the ``iceberg`` and ``httpfs``
extensions loaded and the catalog ATTACHed under its own name — the same setup
as the EEA Lakehouse's ``datalakehouse.duckdb()``::

    CREATE SECRET … (TYPE s3, …)          -- unless Polaris vends credentials
    CREATE SECRET … (TYPE iceberg, TOKEN '<your Keycloak token>', ENDPOINT …)
    ATTACH 'eea_lakehouse' AS eea_lakehouse (TYPE iceberg, ENDPOINT …, SECRET …,
                                             ACCESS_DELEGATION_MODE 'none' | 'vended_credentials')

**Names.** DuckDB takes a two-part name inside an Iceberg catalog, so a nested
namespace is ONE quoted identifier with its parts joined by dots:
``eea_lakehouse."water.bwd.draft"."stations"`` (see `table_ref`). Chaining the
parts as separate identifiers fails.

**Identity.** Your own Keycloak token when ``KEYCLOAK_ACCESS_TOKEN`` is set, so
Polaris applies your grants; otherwise Polaris client credentials. The token is
fixed when the connection opens: `reset` drops the connection, and the next
query opens a new one with whatever token is current then.

**Storage.** By default a static S3 key (``RUSTFS_ACCESS_KEY``/``_SECRET_KEY``)
and ``ACCESS_DELEGATION_MODE 'none'`` — the local stack's catalog advertises a
storage endpoint a container can't reach. With ``POLARIS_VENDED_CREDENTIALS``
Polaris hands out per-table credentials instead and the static key is unused.
"""

from __future__ import annotations

import threading
from collections.abc import Callable, Iterator, Sequence
from typing import Any

import pyarrow as pa

from .errors import CatalogAuthError, CatalogOperationError
from .settings import PolarisSettings, user_token

_EXTENSIONS = ("iceberg", "httpfs")
# Loaded when available: Iceberg tables with geometry columns need it to be read.
_OPTIONAL_EXTENSIONS = ("spatial",)
_S3_SECRET = "eea_catalog_s3"
_POLARIS_SECRET = "eea_catalog_polaris"


def quote_identifier(name: str) -> str:
    """`name` as a double-quoted SQL identifier."""
    return '"' + name.replace('"', '""') + '"'


def quote_literal(value: str) -> str:
    """`value` as a single-quoted SQL string literal."""
    return "'" + value.replace("'", "''") + "'"


def _connect() -> Any:
    import duckdb

    return duckdb.connect()


class DuckDbEngine:
    """SQL against the Polaris catalog — see the module docstring.

    `connect` builds the raw DuckDB connection (a test passes a fake);
    `token_provider` returns the user's token or None (default:
    ``KEYCLOAK_ACCESS_TOKEN``)."""

    def __init__(
        self,
        settings: PolarisSettings,
        *,
        connect: Callable[[], Any] = _connect,
        token_provider: Callable[[], str | None] = user_token,
    ) -> None:
        self._settings = settings
        self._connect = connect
        self._token_provider = token_provider
        self._connection: Any = None
        self._token: str | None = None  # the token the connection was opened with
        self._lock = threading.Lock()

    def __repr__(self) -> str:
        return f"DuckDbEngine(catalog={self._settings.catalog!r})"

    @property
    def catalog(self) -> str:
        return self._settings.catalog

    def table_ref(self, namespace: Sequence[str], name: str) -> str:
        """The SQL name of table or view `name` in `namespace`:
        ``eea_lakehouse."a.b.c"."name"``."""
        if not namespace:
            raise CatalogOperationError(
                f"{name!r} is not inside a namespace — tables live in a namespace below "
                f"{self.catalog!r}"
            )
        return (
            f"{quote_identifier(self.catalog)}."
            f"{quote_identifier('.'.join(namespace))}.{quote_identifier(name)}"
        )

    # -- connection ---------------------------------------------------------

    @property
    def connection(self) -> Any:
        """The DuckDB connection, opened (and the catalog attached) on first use — and
        again when the user's token has changed (renewed, or a new sign-in), since the
        connection keeps the token it was opened with."""
        token = self._token_provider()
        stale = None
        with self._lock:
            if self._connection is not None and token != self._token:
                stale, self._connection = self._connection, None
            if self._connection is None:
                self._connection = self._open()
                self._token = token
            connection = self._connection
        if stale is not None:
            stale.close()
        return connection

    def reset(self) -> None:
        """Close the connection; the next query opens a new one (with a fresh token)."""
        with self._lock:
            connection, self._connection = self._connection, None
        if connection is not None:
            connection.close()

    close = reset

    def _open(self) -> Any:
        settings = self._settings
        connection = self._connect()
        try:
            for extension in _EXTENSIONS:
                connection.execute(f"INSTALL {extension}")
                connection.execute(f"LOAD {extension}")
            for extension in _OPTIONAL_EXTENSIONS:
                try:
                    connection.execute(f"INSTALL {extension}")
                    connection.execute(f"LOAD {extension}")
                except Exception:  # noqa: BLE001, S112 — optional: only geometry columns need it
                    continue
            for statement in self.setup_statements():
                connection.execute(statement)
        except CatalogOperationError:
            connection.close()
            raise
        except Exception as exc:
            connection.close()
            message = str(exc)
            if any(word in message for word in ("401", "403", "Unauthorized", "Forbidden")):
                raise CatalogAuthError(
                    f"Polaris refused DuckDB's connection to {settings.catalog!r}: {message}"
                ) from exc
            raise CatalogOperationError(
                f"DuckDB could not attach the Polaris catalog {settings.catalog!r} "
                f"({settings.uri}): {message}"
            ) from exc
        return connection

    def setup_statements(self) -> list[str]:
        """The secrets and the ATTACH that `connection` runs, in order."""
        settings = self._settings
        statements: list[str] = []
        if settings.ca_file and settings.uri.startswith("https://"):
            # The stack's own CA (an HTTPS gateway in front of Polaris): trust it, and check.
            # Only then: it replaces DuckDB's own CA bundle, and inside the stack's
            # JupyterLab Polaris is plain HTTP while TRINO_CA_FILE is set for Trino.
            # GLOBAL: a plain SET holds for this session only, and the cursors streams run
            # on (%gpkg) would go without it. Global to this engine's own database only.
            statements.append(f"SET GLOBAL ca_cert_file = {quote_literal(settings.ca_file)}")
            statements.append("SET GLOBAL enable_server_cert_verification = true")
        if not settings.vended_credentials:
            scheme, _, host = settings.s3_endpoint.partition("://")
            key = (
                f"KEY_ID {quote_literal(settings.s3_access_key)}, "
                f"SECRET {quote_literal(settings.s3_secret_key)}, "
                if settings.s3_access_key
                else ""
            )
            statements.append(
                f"CREATE OR REPLACE SECRET {_S3_SECRET} (TYPE s3, {key}"
                f"ENDPOINT {quote_literal(host or scheme)}, URL_STYLE 'path', "
                f"USE_SSL {'true' if scheme == 'https' else 'false'}, "
                f"REGION {quote_literal(settings.s3_region)})"
            )
        token = self._token_provider()
        if token:
            identity = f"TOKEN {quote_literal(token)}"
        elif settings.client_id and settings.client_secret:
            identity = (
                f"CLIENT_ID {quote_literal(settings.client_id)}, "
                f"CLIENT_SECRET {quote_literal(settings.client_secret)}"
            )
        else:
            raise CatalogAuthError(
                "no Polaris identity: KEYCLOAK_ACCESS_TOKEN (your own sign-in) is not set, and "
                "neither are POLARIS_CLIENT_ID/POLARIS_CLIENT_SECRET"
            )
        statements.append(
            f"CREATE OR REPLACE SECRET {_POLARIS_SECRET} (TYPE iceberg, {identity}, "
            f"ENDPOINT {quote_literal(settings.uri)})"
        )
        delegation = "vended_credentials" if settings.vended_credentials else "none"
        statements.append(
            f"ATTACH {quote_literal(settings.catalog)} AS {quote_identifier(settings.catalog)} "
            f"(TYPE iceberg, ENDPOINT {quote_literal(settings.uri)}, SECRET {_POLARIS_SECRET}, "
            f"ACCESS_DELEGATION_MODE '{delegation}')"
        )
        return statements

    def add_s3_secret(
        self,
        name: str,
        scope: str,
        *,
        key_id: str,
        secret: str,
        session_token: str | None = None,
    ) -> None:
        """An S3 secret for URLs under `scope` only (``s3://bucket/prefix/``) — e.g.
        a user's own temporary keys for files staged there. DuckDB uses the secret
        whose scope matches a URL most specifically."""
        settings = self._settings
        scheme, _, host = settings.s3_endpoint.partition("://")
        token = f"SESSION_TOKEN {quote_literal(session_token)}, " if session_token else ""
        self.execute(
            f"CREATE OR REPLACE SECRET {quote_identifier(name)} (TYPE s3, "
            f"KEY_ID {quote_literal(key_id)}, SECRET {quote_literal(secret)}, {token}"
            f"ENDPOINT {quote_literal(host or scheme)}, URL_STYLE 'path', "
            f"USE_SSL {'true' if scheme == 'https' else 'false'}, "
            f"REGION {quote_literal(settings.s3_region)}, SCOPE {quote_literal(scope)})"
        )

    # -- queries --------------------------------------------------------------

    def _run(self, sql: str, query: Callable[[Any], Any] | None = None) -> Any:
        """`query(connection)` (default: execute `sql`), with DuckDB's errors
        turned into catalog errors that say what was refused."""
        try:
            connection = self.connection
            return query(connection) if query else connection.execute(sql)
        except (CatalogOperationError, StopIteration):
            raise
        except Exception as exc:
            message = str(exc)
            if any(word in message for word in ("401", "Unauthorized")):
                raise CatalogAuthError(
                    f"Polaris refused the query (your sign-in may have expired — sign in again "
                    f"and restart the kernel): {message}"
                ) from exc
            if any(word in message for word in ("403", "Forbidden", "not authorized")):
                raise CatalogAuthError(f"no permission for this in Polaris: {message}") from exc
            raise CatalogOperationError(f"DuckDB: {message}\n  in: {sql}") from exc

    def execute(self, sql: str) -> None:
        """Run a statement and discard any result."""
        self._run(sql)

    def fetch_all(self, sql: str) -> list[dict[str, Any]]:
        """The rows of `sql`, as dicts keyed by column name."""
        cursor = self._run(sql)
        columns = [column[0] for column in cursor.description or []]
        return [dict(zip(columns, row, strict=True)) for row in cursor.fetchall()]

    def fetch_arrow(self, sql: str) -> pa.Table:
        """The result of `sql` as an Arrow table."""

        def query(connection: Any) -> pa.Table:
            relation = connection.sql(sql)
            # DuckDB 2 renamed fetch_arrow_table to to_arrow_table; both are supported.
            fetch = getattr(relation, "to_arrow_table", None) or relation.fetch_arrow_table
            return fetch()

        return self._run(sql, query)

    def stream_batches(self, sql: str, batch_size: int = 100_000) -> Iterator[pa.RecordBatch]:
        """The result of `sql`, a batch at a time, on a cursor of its own — so several
        streams can run at once, from different threads (DuckDB connections aren't
        shared across threads; a cursor sees the same attached catalog and secrets)."""
        cursor = self._run(sql, lambda connection: connection.cursor())
        try:
            relation = self._run(sql, lambda _: cursor.sql(sql))
            reader = getattr(relation, "to_arrow_reader", None) or relation.fetch_arrow_reader
            stream = self._run(sql, lambda _: reader(batch_size))
            while True:
                try:
                    batch = self._run(sql, lambda _: stream.read_next_batch())
                except StopIteration:
                    return
                yield batch
        finally:
            cursor.close()

    def record_batches(self, sql: str, batch_size: int = 100_000) -> pa.RecordBatchReader:
        """The result of `sql`, streamed as Arrow record batches."""

        def query(connection: Any) -> pa.RecordBatchReader:
            relation = connection.sql(sql)
            # DuckDB 2: to_arrow_reader; DuckDB 1: fetch_arrow_reader.
            reader = getattr(relation, "to_arrow_reader", None) or relation.fetch_arrow_reader
            return reader(batch_size)

        return self._run(sql, query)
