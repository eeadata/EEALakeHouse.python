"""`PolarisCatalog` — the `CatalogBackend` for Apache Polaris.

`%catalog` paths keep their Dremio shape, with the Polaris catalog's own name as
the root: ``eea_lakehouse.<domain>.<subdomain>.<area>.draft.stations``. Every
segment after the root but the last is an Iceberg namespace level; a folder is
a namespace, a table an Iceberg table — or a read-only Parquet table (a Polaris
generic table, as the Polaris Navigator registers them) — and a view an Iceberg
view.

Lookups and metadata go through `PolarisRestClient` (Iceberg REST); SQL goes
through `DuckDbEngine`, in this kernel, as the signed-in user.
"""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any, Literal, NoReturn

from .backend import Partitions, PublishOutcome
from .duckdb_engine import DuckDbEngine
from .errors import CatalogOperationError
from .operations import TableInfo, VersionResult
from .polaris_rest import PARQUET_FORMAT, PolarisRestClient
from .settings import PolarisSettings

Kind = Literal["TABLE", "VIEW"]


class PolarisCatalog:
    """`CatalogBackend` on Polaris — see the module docstring.

    `rest`/`engine` let a test (or a caller sharing connections) pass its own."""

    def __init__(
        self,
        settings: PolarisSettings,
        *,
        rest: PolarisRestClient | None = None,
        engine: DuckDbEngine | None = None,
    ) -> None:
        self._settings = settings
        self.rest = rest or PolarisRestClient(settings)
        self.engine = engine or DuckDbEngine(settings)

    def __repr__(self) -> str:
        return f"PolarisCatalog(uri={self._settings.uri!r}, catalog={self.root!r})"

    @property
    def root(self) -> str:
        return self._settings.catalog

    def close(self) -> None:
        self.engine.close()
        self.rest.close()

    # -- paths ----------------------------------------------------------------

    def parts(self, path: str) -> list[str]:
        """`path` below the root, as segments: ``eea_lakehouse.a.b`` → ``["a", "b"]``;
        the root itself → ``[]``."""
        if path == self.root:
            return []
        prefix = f"{self.root}."
        if not path.startswith(prefix):
            raise CatalogOperationError(
                f"{path!r} is not in the {self.root!r} catalog — Polaris paths start with "
                f"{prefix!r}"
            )
        parts = path[len(prefix) :].split(".")
        if any(not part for part in parts):
            raise CatalogOperationError(f"{path!r} has an empty segment")
        return parts

    def path_of(self, parts: Sequence[str]) -> str:
        """The dotted `%catalog` path of `parts` (the inverse of `parts`)."""
        return ".".join([self.root, *parts])

    def _split(self, path: str) -> tuple[list[str], str]:
        """``(namespace, name)`` of the table or view `path`."""
        parts = self.parts(path)
        if len(parts) < 2:
            raise CatalogOperationError(
                f"{path!r} can't be a table or view: tables live in a namespace below "
                f"{self.root!r}, e.g. {self.root}.<domain>.<table>"
            )
        return parts[:-1], parts[-1]

    # -- what is where ------------------------------------------------------------

    def _kind_of(self, path: str) -> Kind | None:
        """``"TABLE"``/``"VIEW"`` for a table or view at `path`, None if there is none."""
        parts = self.parts(path)
        if len(parts) < 2:
            return None
        namespace, name = parts[:-1], parts[-1]
        if self.rest.table_exists(namespace, name):
            return "TABLE"
        if self.rest.view_exists(namespace, name):
            return "VIEW"
        if self.rest.namespace_exists(namespace) and name in self._parquet_tables(namespace):
            return "TABLE"
        return None

    def _parquet_tables(self, namespace: Sequence[str]) -> list[str]:
        """The read-only Parquet tables (generic tables of format parquet) in `namespace`."""
        names = []
        for name in self.rest.list_generic(namespace):
            if self.rest.load_generic(namespace, name).get("format") == PARQUET_FORMAT:
                names.append(name)
        return names

    def exists(self, path: str) -> bool:
        return self.is_folder(path) or self._kind_of(path) is not None

    def is_folder(self, path: str) -> bool:
        parts = self.parts(path)
        return not parts or self.rest.namespace_exists(parts)

    def entry_exists(self, path: str, *, idempotency_key: str) -> bool:
        return self._kind_of(path) is not None

    def entry_kind(self, path: str, *, idempotency_key: str) -> Kind:
        kind = self._kind_of(path)
        if kind is None:
            raise CatalogOperationError(f"{path!r} does not exist")
        return kind

    def require_table_or_view(self, path: str, verb: str) -> None:
        if self._kind_of(path) is not None:
            return
        if self.is_folder(path):
            raise CatalogOperationError(
                f"{verb} only works on tables/views — {path!r} is a folder (namespace)"
            )
        raise CatalogOperationError(f"{path!r} does not exist")

    def list_dataset_kinds(self, path: str) -> list[tuple[str, str]]:
        """Every table and view under the folder `path`, at any depth, sorted
        by path — or just `path` itself when it is a table or view."""
        if not self.is_folder(path):
            kind = self._kind_of(path)
            if kind is None:
                raise CatalogOperationError(f"{path!r} does not exist")
            return [(path, kind)]
        found: list[tuple[str, str]] = []
        pending = [self.parts(path)]
        while pending:
            namespace = pending.pop()
            if namespace:
                found.extend(
                    (self.path_of([*namespace, n]), "TABLE")
                    for n in self.rest.list_tables(namespace)
                )
                found.extend(
                    (self.path_of([*namespace, n]), "TABLE")
                    for n in self._parquet_tables(namespace)
                )
                found.extend(
                    (self.path_of([*namespace, n]), "VIEW") for n in self.rest.list_views(namespace)
                )
            pending.extend(self.rest.list_namespaces(namespace))
        return sorted(found)

    def list_datasets(self, path: str) -> list[str]:
        return [entry for entry, _ in self.list_dataset_kinds(path)]

    # -- not on Polaris yet (next steps of the migration) ----------------------------

    def _not_yet(self, verb: str) -> NoReturn:
        raise CatalogOperationError(
            f"{verb} is not available on the Polaris backend yet — set "
            "EEA_CATALOG_BACKEND=dremio to run it on Dremio"
        )

    def gettableitemsfrom(self, table_path: str, *, idempotency_key: str) -> TableInfo:
        self._not_yet("schema")

    def ensure_folder_path(self, folder: str) -> list[str]:
        self._not_yet("creating folders")

    def createfolder(
        self, path: str, *, create_parents: bool = False, idempotency_key: str
    ) -> None:
        self._not_yet("create_folder")

    def deletefolder(self, path: str, *, cascade: bool = False, idempotency_key: str) -> None:
        self._not_yet("delete_folder")

    def datacopy(
        self,
        source_path: str,
        target_path: str,
        *,
        overwrite: bool = False,
        create_target_folder: bool = False,
        idempotency_key: str,
    ) -> Any:
        self._not_yet("data_copy")

    def datamove(
        self,
        source_path: str,
        target_path: str,
        *,
        entry_type: Kind | None = None,
        overwrite: bool = False,
        create_target_folder: bool = False,
        idempotency_key: str,
    ) -> Any:
        self._not_yet("data_move")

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
    ) -> VersionResult:
        self._not_yet("create_version")

    def createview(
        self,
        source_path: str,
        target_path: str,
        *,
        overwrite: bool = False,
        create_target_folder: bool = False,
        idempotency_key: str,
    ) -> Any:
        self._not_yet("create_view")

    def deleteview(self, view_path: str, *, idempotency_key: str) -> Any:
        self._not_yet("delete_view")

    def deletetable(self, table_path: str, *, idempotency_key: str) -> Any:
        self._not_yet("delete_table")

    def drop_entry(self, path: str, *, idempotency_key: str) -> None:
        self._not_yet("dropping a table or view")

    def getwikifrom(self, path: str, *, idempotency_key: str) -> str:
        self._not_yet("get_wiki")

    def setwikito(
        self,
        path: str,
        text: str,
        *,
        tags: list[dict[str, str]] | None = None,
        idempotency_key: str,
    ) -> None:
        self._not_yet("set_wiki")

    def deletewiki(self, path: str, *, idempotency_key: str) -> None:
        self._not_yet("delete_wiki")

    def gettagsfrom(self, path: str, *, idempotency_key: str) -> list[str]:
        self._not_yet("get_tags")

    def settagsto(self, path: str, tags: list[str], *, idempotency_key: str) -> None:
        self._not_yet("set_tags")

    def deletetags(self, path: str, tags: list[str], *, idempotency_key: str) -> None:
        self._not_yet("delete_tags")

    def publish_target(self, area: str) -> str:
        return f"the public data store ({area})"

    def check_publish(self, area: str, partitions: Partitions, *, idempotency_key: str) -> None:
        self._not_yet("publish")

    def publish_dataflow(
        self,
        area: str,
        *,
        overwrite: bool,
        partitions: Partitions,
        idempotency_key: str,
        notes: list[str],
    ) -> PublishOutcome:
        self._not_yet("publish")
