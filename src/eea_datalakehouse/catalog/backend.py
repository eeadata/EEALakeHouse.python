"""`CatalogBackend` — what `CatalogSession` needs from a catalog, whatever runs it.

`CatalogSession` (and so `%catalog`) only ever calls the methods below. Two
implementations exist:

* `Catalog` (``client.py``) — Dremio: REST catalog API, REST Jobs SQL and
  Arrow Flight.
* `PolarisCatalog` (``polaris.py``) — Apache Polaris (Iceberg REST catalog)
  with DuckDB for SQL.

Which one a notebook gets is decided by ``EEA_CATALOG_BACKEND`` (see
`settings.backend_name`).

Paths are always dotted and absolute, starting with `root` (``catalog`` on
Dremio, the Polaris catalog name — ``eea_lakehouse`` — on Polaris). The
methods with an ``idempotency_key`` keep the Dremio-era signature; a backend
that has no use for the key ignores it.
"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any, Literal, Protocol

from .operations import TableInfo, VersionResult

# `publish(partition_by=...)` once checked: one field tuple for every view, or
# each view's own, keyed by its dotted path below the dataflow folder.
Partitions = tuple[str, ...] | dict[str, tuple[str, ...]]

# What `publish_dataflow` hands back: how many published tables it replaced,
# and how to undo what it created (dropped tables only — a replaced one is gone).
PublishOutcome = tuple[int, Callable[[], None]]


class CatalogBackend(Protocol):
    """The catalog operations `CatalogSession` is built on."""

    @property
    def root(self) -> str:
        """The first segment of every absolute path: "catalog" or "eea_lakehouse"."""
        ...

    def close(self) -> None: ...

    def search(self, query: str, *, kind: str | None, limit: int) -> list[dict[str, Any]]:
        """Ranked hits for `query` across the catalog's names, tags, descriptions, columns
        and wiki pages, as far as the caller may read them: ``{"path": full path, "kind",
        "display_name", "description", "tags", "matched", "snippet", "restricted"}``."""
        ...

    # -- what is where --------------------------------------------------------

    def exists(self, path: str) -> bool:
        """Whether a folder, table or view exists at `path`."""
        ...

    def is_folder(self, path: str) -> bool:
        """Whether `path` exists and is a folder (not a table or view)."""
        ...

    def list_datasets(self, path: str) -> list[str]:
        """Full paths of every table and view under the folder `path`, at any depth."""
        ...

    def list_dataset_kinds(self, path: str) -> list[tuple[str, str]]:
        """`list_datasets`, each paired with ``"TABLE"`` or ``"VIEW"``."""
        ...

    def entry_kind(self, path: str, *, idempotency_key: str) -> Literal["TABLE", "VIEW"]:
        """Whether the table-or-view at `path` is a table or a view."""
        ...

    def entry_exists(self, path: str, *, idempotency_key: str) -> bool:
        """Whether a table or view exists at `path`."""
        ...

    def require_table_or_view(self, path: str, verb: str) -> None:
        """Raise `CatalogOperationError` unless `path` is a table or view —
        `verb` names what was asked, for the message."""
        ...

    def gettableitemsfrom(self, table_path: str, *, idempotency_key: str) -> TableInfo: ...

    # -- folders --------------------------------------------------------------

    def ensure_folder_path(self, folder: str) -> list[str]:
        """Create every missing level of `folder`; the levels created, top first."""
        ...

    def createfolder(
        self, path: str, *, create_parents: bool = False, idempotency_key: str
    ) -> None: ...

    def deletefolder(self, path: str, *, cascade: bool = False, idempotency_key: str) -> None: ...

    # -- data -----------------------------------------------------------------

    def datacopy(
        self,
        source_path: str,
        target_path: str,
        *,
        overwrite: bool = False,
        create_target_folder: bool = False,
        idempotency_key: str,
    ) -> Any: ...

    def datamove(
        self,
        source_path: str,
        target_path: str,
        *,
        entry_type: Literal["TABLE", "VIEW"] | None = None,
        overwrite: bool = False,
        create_target_folder: bool = False,
        idempotency_key: str,
    ) -> Any: ...

    def createversion(
        self,
        source_path: str,
        version_name: str,
        tables: list[str] | None = None,
        *,
        target_path: str,
        overwrite: bool = False,
        create_target_folder: bool = True,
        include_views: bool = False,
        idempotency_key: str,
    ) -> VersionResult: ...

    def createview(
        self,
        source_path: str,
        target_path: str,
        *,
        overwrite: bool = False,
        create_target_folder: bool = False,
        idempotency_key: str,
    ) -> Any: ...

    def deleteview(self, view_path: str, *, idempotency_key: str) -> Any: ...

    def deletetable(self, table_path: str, *, idempotency_key: str) -> Any: ...

    def drop_entry(self, path: str, *, idempotency_key: str) -> None:
        """Drop whatever table or view is at `path` — the undo of a copy or a new view."""
        ...

    # -- wiki and tags --------------------------------------------------------

    def getwikifrom(self, path: str, *, idempotency_key: str) -> str: ...

    def setwikito(
        self,
        path: str,
        text: str,
        *,
        tags: list[dict[str, str]] | None = None,
        idempotency_key: str,
    ) -> None: ...

    def deletewiki(self, path: str, *, idempotency_key: str) -> None: ...

    def gettagsfrom(self, path: str, *, idempotency_key: str) -> list[str]: ...

    def settagsto(self, path: str, tags: list[str], *, idempotency_key: str) -> None: ...

    def deletetags(self, path: str, tags: list[str], *, idempotency_key: str) -> None: ...

    # -- publishing -----------------------------------------------------------

    def publish_target(self, area: str) -> str:
        """Where `publish_dataflow` puts the dataflow `area`'s public tables (for messages)."""
        ...

    def check_publish(self, area: str, partitions: Partitions, *, idempotency_key: str) -> None:
        """Raise `CatalogOperationError` if `publish_dataflow` would refuse
        `partitions` for `area` — so a typo fails when `publish` is queued."""
        ...

    def publish_dataflow(
        self,
        area: str,
        *,
        overwrite: bool,
        partitions: Partitions,
        idempotency_key: str,
        notes: list[str],
    ) -> PublishOutcome:
        """Copy every public view of the dataflow folder `area` to the public
        store, all or nothing; `notes` gets one line per table."""
        ...
