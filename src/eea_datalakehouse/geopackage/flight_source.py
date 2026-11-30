"""`FlightSource` — `%gpkg`'s rows from Polaris, over the EEA Lakehouse Arrow Flight gateway.

The gateway (EEA Lakehouse ``Components/ArrowFlightServer``) runs SQL with
DuckDB as the caller: it checks the caller's Keycloak token on every call and
reads Iceberg tables through Polaris, and S3 files with the caller's own
temporary keys. It is plain Arrow Flight, not Flight SQL — a ticket *is* the
SQL::

    do_get(Ticket(sql), headers={"authorization": "Bearer <token>"})  -> Arrow batches

Every stream opens its own client, so tables read at once don't share one
connection. The gateway has no shared identity to fall back on: without
``KEYCLOAK_ACCESS_TOKEN`` there is nothing to read with.

The listing, the column types and the SELECT come from `PolarisSource` (see
``polaris_source.py``) — the gateway attaches the catalog under the same name, so
the catalog's own SQL runs there unchanged.
"""

from __future__ import annotations

from collections.abc import Callable, Iterator
from typing import Any

import pyarrow as pa
import pyarrow.flight as flight

from ..catalog.errors import CatalogAuthError, CatalogOperationError
from ..catalog.polaris import PolarisCatalog
from ..catalog.settings import user_token
from .polaris_source import PolarisSource


def _gateway_message(exc: Exception) -> str:
    """The gateway's own message, without the gRPC debug context pyarrow appends."""
    text = str(exc)
    for marker in (". Detail:", ". gRPC client debug context:"):
        text = text.split(marker, 1)[0]
    return text.strip()


def _client(location: str) -> Any:
    return flight.FlightClient(location)


class FlightSource(PolarisSource):
    """A :class:`~.controller.DatasetSource` over Polaris and the Flight gateway.

    `location` defaults to the catalog settings' ``FLIGHT_HOST``/``FLIGHT_HOST_PORT``;
    `client` builds a Flight client for a location (a test passes a fake)."""

    def __init__(
        self,
        catalog: PolarisCatalog,
        *,
        location: str | None = None,
        token_provider: Callable[[], str | None] = user_token,
        client: Callable[[str], Any] = _client,
    ) -> None:
        super().__init__(catalog)
        self._location = location or catalog.settings.flight_location
        self._token_provider = token_provider
        self._client = client

    def __repr__(self) -> str:
        return f"FlightSource(location={self._location!r})"

    def batches(self, sql: str) -> Iterator[pa.RecordBatch]:
        token = self._token_provider()
        if not token:
            raise CatalogAuthError(
                "%gpkg on Polaris reads through the Arrow Flight gateway, which needs your own "
                "sign-in (KEYCLOAK_ACCESS_TOKEN is not set)"
            )
        options = flight.FlightCallOptions(headers=[(b"authorization", f"Bearer {token}".encode())])
        client = self._client(self._location)
        try:
            try:
                reader = client.do_get(flight.Ticket(sql.encode()), options)
            except flight.FlightError as exc:
                raise self._error(exc, sql) from exc
            while True:
                try:
                    chunk = reader.read_chunk()
                except StopIteration:
                    return
                except flight.FlightError as exc:
                    raise self._error(exc, sql) from exc
                if chunk.data is not None and chunk.data.num_rows:
                    yield chunk.data
        finally:
            client.close()

    def _error(self, exc: Exception, sql: str) -> CatalogOperationError:
        message = _gateway_message(exc)
        if isinstance(exc, flight.FlightUnauthenticatedError | flight.FlightUnauthorizedError):
            return CatalogAuthError(f"the Arrow Flight gateway refused your sign-in: {message}")
        if isinstance(exc, flight.FlightUnavailableError):
            return CatalogOperationError(
                f"the Arrow Flight gateway can't be reached at {self._location} "
                f"(FLIGHT_HOST/FLIGHT_HOST_PORT): {message}"
            )
        return CatalogOperationError(f"the Arrow Flight gateway failed: {message}\n  in: {sql}")
