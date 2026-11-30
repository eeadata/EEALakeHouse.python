"""`%gpkg`'s sources on Polaris: what both share, and `DuckDbSource`.

The listing and the column types come from the Polaris catalog (`PolarisCatalog`,
as `%catalog list()`/`schema()`); the SELECT is the catalog's own
(`PolarisCatalog.source_sql`), so a view is read through its stored SQL and a
read-only Parquet table through ``read_parquet``. Where the rows come from differs:

* :class:`~.flight_source.FlightSource` — the EEA Lakehouse Arrow Flight gateway,
  as the signed-in user (``FLIGHT_HOST`` set);
* :class:`DuckDbSource` — this kernel's own DuckDB, the catalog attached as for
  `%catalog` (no Flight gateway configured: ``FLIGHT_HOST`` empty).
"""

from __future__ import annotations

import uuid
from collections.abc import Iterator
from types import TracebackType

import pyarrow as pa

from ..catalog.polaris import PolarisCatalog

BATCH_ROWS = 64 * 1024  # rows per Arrow batch, as the Flight gateway sends them


class PolarisSource:
    """The listing, the column types and the SELECT of a Polaris `DatasetSource`;
    subclasses supply `batches`."""

    def __init__(self, catalog: PolarisCatalog) -> None:
        self._catalog = catalog

    def __enter__(self) -> PolarisSource:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        self.close()

    def close(self) -> None:
        """Nothing is kept open between streams."""

    def datasets(self, path: str) -> list[tuple[str, str]]:
        return self._catalog.list_dataset_kinds(path)

    def columns(self, path: str) -> list[tuple[str, str]]:
        info = self._catalog.gettableitemsfrom(path, idempotency_key=f"gpkg-{uuid.uuid4()}")
        return list(info.schema.items())

    def select_sql(self, path: str, limit: int | None) -> str:
        """The SELECT that reads `path`, with an optional row limit."""
        sql = f"SELECT * FROM {self._catalog.source_sql(path)}"
        return f"{sql} LIMIT {int(limit)}" if limit else sql

    def batches(self, sql: str) -> Iterator[pa.RecordBatch]:
        raise NotImplementedError


class DuckDbSource(PolarisSource):
    """Rows from this kernel's DuckDB — the catalog's own engine, signed in as for
    `%catalog` (your Keycloak token, or the Polaris client credentials). Each stream
    runs on a cursor of its own, so tables read at once don't share a connection."""

    def __repr__(self) -> str:
        return "DuckDbSource()"

    def batches(self, sql: str) -> Iterator[pa.RecordBatch]:
        for batch in self._catalog.engine.stream_batches(sql, BATCH_ROWS):
            if batch.num_rows:
                yield batch
