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

import re
from collections.abc import Iterable, Sequence
from typing import Any, Literal, NoReturn

from . import operations
from .backend import Partitions, PublishOutcome
from .duckdb_engine import DuckDbEngine, quote_literal
from .errors import CatalogAuthError, CatalogOperationError
from .operations import TableInfo, VersionResult
from .polaris_rest import PARQUET_FORMAT, PolarisHttpError, PolarisRestClient
from .settings import PolarisSettings

Kind = Literal["TABLE", "VIEW"]
EntryType = Literal["table", "view", "parquet"]
_KINDS: dict[str, Kind] = {"table": "TABLE", "view": "VIEW", "parquet": "TABLE"}
_KIND_NAMES = {"table": "table", "view": "view", "parquet": "read-only Parquet table"}

# Where a wiki and tags live, as the Polaris Navigator keeps them (see PolarisCatalog).
WIKI_PROPERTY = "wiki"
TAGS_PROPERTY = "tags"
_TAG_RE = re.compile(r"^[a-z0-9][a-z0-9_-]{0,39}$")


def normalise_tags(tags: Iterable[str]) -> list[str]:
    """Tags as stored: no leading "#", lower case, no repeats, in order. Raises
    `CatalogOperationError` for one that isn't letters, digits, "-" and "_" (up to 40)."""
    if isinstance(tags, str):
        raise CatalogOperationError(f"tags must be a list of tags, e.g. ['{tags}'], not a string")
    out: list[str] = []
    for raw in tags:
        tag = str(raw).strip().lstrip("#").lower()
        if not tag:
            continue
        if not _TAG_RE.match(tag):
            raise CatalogOperationError(
                f"tag {raw!r}: use letters, digits, '-' and '_' (up to 40 characters)"
            )
        if tag not in out:
            out.append(tag)
    return out


def parse_tags(value: str | None) -> list[str]:
    """A stored ``tags`` property value as a list."""
    return [tag for tag in (value or "").split(",") if tag]


def _type_name(value: Any) -> str:
    """An Iceberg type (a name, or a struct/list/map object) as text."""
    if isinstance(value, str):
        return value
    kind = value.get("type") if isinstance(value, dict) else None
    if kind == "list":
        return f"list<{_type_name(value['element'])}>"
    if kind == "map":
        return f"map<{_type_name(value['key'])}, {_type_name(value['value'])}>"
    if kind == "struct":
        fields = ", ".join(f"{f['name']}: {_type_name(f['type'])}" for f in value.get("fields", []))
        return f"struct<{fields}>"
    return str(kind or value)


def _column_types(schema: dict[str, Any]) -> dict[str, str]:
    return {str(f["name"]): _type_name(f["type"]) for f in schema.get("fields") or []}


def _current_table_schema(metadata: dict[str, Any]) -> dict[str, Any]:
    current = metadata.get("current-schema-id", 0)
    schemas = metadata.get("schemas") or []
    return next(
        (s for s in schemas if s.get("schema-id") == current), schemas[0] if schemas else {}
    )


def _current_view_version(metadata: dict[str, Any]) -> dict[str, Any]:
    current = metadata.get("current-version-id")
    versions = metadata.get("versions") or []
    return next(
        (v for v in versions if v.get("version-id") == current), versions[-1] if versions else {}
    )


def _snapshot_rows(metadata: dict[str, Any]) -> int | None:
    """The table's row count from its current snapshot's summary — None when
    that can't be trusted (delete files) or isn't there."""
    current = metadata.get("current-snapshot-id")
    if current in (None, -1):
        return 0
    snapshot = next(
        (s for s in metadata.get("snapshots") or [] if s.get("snapshot-id") == current), None
    )
    summary = (snapshot or {}).get("summary") or {}
    deletes = int(summary.get("total-position-deletes", 0) or 0) + int(
        summary.get("total-equality-deletes", 0) or 0
    )
    if deletes or "total-records" not in summary:
        return None
    return int(summary["total-records"])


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

    def _entry_type(self, namespace: Sequence[str], name: str) -> EntryType | None:
        """What `name` in `namespace` is: an Iceberg "table", a "view", a read-only
        "parquet" table, or None when it is none of them (or the namespace is missing)."""
        if not namespace:
            return None
        if self.rest.table_exists(namespace, name):
            return "table"
        if self.rest.view_exists(namespace, name):
            return "view"
        if self.rest.namespace_exists(namespace) and name in self._parquet_tables(namespace):
            return "parquet"
        return None

    def _kind_of(self, path: str) -> Kind | None:
        """``"TABLE"``/``"VIEW"`` for a table or view at `path`, None if there is none."""
        parts = self.parts(path)
        if len(parts) < 2:
            return None
        entry = self._entry_type(parts[:-1], parts[-1])
        return None if entry is None else _KINDS[entry]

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

    # -- reading a table or view --------------------------------------------------

    def source_sql(self, path: str) -> str:
        """What to ``SELECT … FROM`` to read the table or view at `path` in DuckDB:
        the table's name, a view's own SQL in parentheses (DuckDB can't read an
        Iceberg view), or ``read_parquet(…)`` over a read-only Parquet table's files."""
        namespace, name = self._split(path)
        kind = self._entry_type(namespace, name)
        if kind == "table":
            return self.engine.table_ref(namespace, name)
        if kind == "view":
            return f"({self.view_sql(path)})"
        if kind == "parquet":
            location = str(self.rest.load_generic(namespace, name).get("base-location") or "")
            if not location:
                raise CatalogOperationError(f"{path!r} has no storage location")
            files = f"{location.rstrip('/')}/**/*.parquet"
            return f"read_parquet({quote_literal(files)}, union_by_name = true)"
        raise CatalogOperationError(f"{path!r} does not exist")

    def view_sql(self, path: str) -> str:
        """The SQL of the view at `path` — its DuckDB version when it has one."""
        namespace, name = self._split(path)
        metadata = self.rest.load_view(namespace, name)
        version = _current_view_version(metadata)
        sql = [r for r in version.get("representations") or [] if r.get("type") == "sql"]
        if not sql:
            raise CatalogOperationError(f"view {path!r} has no SQL")
        preferred = next((r for r in sql if r.get("dialect") == "duckdb"), sql[0])
        return str(preferred["sql"])

    def _count(self, path: str) -> int:
        rows = self.engine.fetch_all(
            f'SELECT COUNT(*) AS "row_count" FROM {self.source_sql(path)} AS "source"'
        )
        return int(rows[0]["row_count"]) if rows else 0

    def gettableitemsfrom(self, table_path: str, *, idempotency_key: str) -> TableInfo:
        """Column types and row count of a table or view. An Iceberg table's
        come from its metadata (the snapshot's ``total-records``, unless it has
        delete files); a view's and a Parquet table's row count is a ``COUNT(*)``."""
        namespace, name = self._split(table_path)
        kind = self._entry_type(namespace, name)
        if kind == "table":
            metadata = self.rest.load_table(namespace, name)
            schema = _column_types(_current_table_schema(metadata))
            rows = _snapshot_rows(metadata)
            return TableInfo(
                schema=schema, row_count=self._count(table_path) if rows is None else rows
            )
        if kind == "view":
            metadata = self.rest.load_view(namespace, name)
            version = _current_view_version(metadata)
            schema_id = version.get("schema-id")
            view_schema: dict[str, Any] = next(
                (s for s in metadata.get("schemas") or [] if s.get("schema-id") == schema_id), {}
            )
            return TableInfo(schema=_column_types(view_schema), row_count=self._count(table_path))
        if kind == "parquet":
            described = self.engine.fetch_all(
                f"DESCRIBE SELECT * FROM {self.source_sql(table_path)}"
            )
            schema = {str(r["column_name"]): str(r["column_type"]) for r in described}
            return TableInfo(schema=schema, row_count=self._count(table_path))
        raise CatalogOperationError(f"{table_path!r} does not exist")

    # -- folders (namespaces) ------------------------------------------------------

    def ensure_folder_path(self, folder: str) -> list[str]:
        """Create every missing namespace level of `folder`; the levels created, top
        first. Existing levels are only checked, never re-created (creating needs a
        grant on the parent that reading doesn't)."""
        parts = self.parts(folder)
        if not parts:
            return []
        kind = self._entry_type(parts[:-1], parts[-1]) if len(parts) > 1 else None
        if kind is not None:
            raise CatalogOperationError(f"{folder!r} is a {_KIND_NAMES[kind]}, not a folder")
        created: list[str] = []
        for depth in range(1, len(parts) + 1):
            namespace = parts[:depth]
            if not self.rest.namespace_exists(namespace) and self.rest.create_namespace(namespace):
                created.append(self.path_of(namespace))
        return created

    def createfolder(
        self, path: str, *, create_parents: bool = False, idempotency_key: str
    ) -> None:
        """Create the namespace `path`; one that already exists is left alone.
        Without `create_parents`, its parent must exist."""
        parts = self.parts(path)
        if not parts or self.rest.namespace_exists(parts):
            return
        if create_parents:
            self.ensure_folder_path(path)
            return
        parent = parts[:-1]
        if parent and not self.rest.namespace_exists(parent):
            raise CatalogOperationError(
                f"parent {self.path_of(parent)!r} does not exist — pass create_parents=True "
                "to create missing levels automatically"
            )
        kind = self._entry_type(parent, parts[-1]) if parent else None
        if kind is not None:
            raise CatalogOperationError(f"{path!r} is a {_KIND_NAMES[kind]}, not a folder")
        self.rest.create_namespace(parts)

    def deletefolder(self, path: str, *, cascade: bool = False, idempotency_key: str) -> None:
        """Delete the namespace `path`; one that is already gone is not an error.
        Without `cascade` it must be empty. With it, every table (its data files
        too), view, read-only Parquet table (the catalog entry — its files stay in
        the bucket) and sub-namespace inside goes first, deepest first."""
        parts = self.parts(path)
        if not parts:
            raise CatalogOperationError(f"{path!r} is the catalog itself and can't be deleted")
        if not self.rest.namespace_exists(parts):
            return
        if not cascade:
            try:
                self.rest.drop_namespace(parts)
            except PolarisHttpError as exc:
                if exc.status in (400, 409):
                    raise CatalogOperationError(
                        f"{path!r} is not empty — pass cascade=True to delete everything in it"
                    ) from exc
                raise
            return
        order: list[list[str]] = []
        pending = [parts]
        while pending:
            namespace = pending.pop()
            order.append(namespace)
            pending.extend(self.rest.list_namespaces(namespace))
        for namespace in sorted(order, key=len, reverse=True):
            for name in self.rest.list_views(namespace):
                self.rest.drop_view(namespace, name)
            for name in self.rest.list_tables(namespace):
                self.rest.drop_table(namespace, name)
            for name in self.rest.list_generic(namespace):
                self.rest.drop_generic(namespace, name)
            self.rest.drop_namespace(namespace)

    # -- wiki ------------------------------------------------------------------------

    def _properties(self, path: str) -> tuple[str, dict[str, str]]:
        """``(kind, properties)`` of whatever is at `path`; kind is "namespace",
        "table", "view" or "parquet"."""
        parts = self.parts(path)
        if not parts:
            raise CatalogOperationError(f"{path!r} is the catalog itself — it has no properties")
        if self.rest.namespace_exists(parts):
            return "namespace", self.rest.namespace_properties(parts)
        namespace, name = parts[:-1], parts[-1]
        kind = self._entry_type(namespace, name) if namespace else None
        if kind == "table":
            return kind, dict(self.rest.load_table(namespace, name).get("properties") or {})
        if kind == "view":
            return kind, dict(self.rest.load_view(namespace, name).get("properties") or {})
        if kind == "parquet":
            return kind, dict(self.rest.load_generic(namespace, name).get("properties") or {})
        raise CatalogOperationError(f"{path!r} does not exist")

    def _set_property(self, path: str, kind: str, key: str, value: str | None) -> None:
        """Set (or, with None, remove) one property of whatever is at `path`."""
        parts = self.parts(path)
        updates = {key: value} if value is not None else {}
        removals = [] if value is not None else [key]
        if kind == "namespace":
            self.rest.update_namespace_properties(parts, updates, removals)
            return
        namespace, name = parts[:-1], parts[-1]
        if kind == "table":
            self.rest.update_table_properties(namespace, name, updates, removals)
        elif kind == "view":
            self.rest.update_view_properties(namespace, name, updates, removals)
        else:  # a generic table can't be updated in place: register it again
            entry = self.rest.load_generic(namespace, name)
            properties = dict(entry.get("properties") or {})
            properties.update(updates)
            for removed in removals:
                properties.pop(removed, None)
            self.rest.drop_generic(namespace, name)
            try:
                self._register_generic(namespace, name, entry, properties)
            except Exception:
                self._register_generic(namespace, name, entry, entry.get("properties") or {})
                raise

    def _register_generic(
        self, namespace: list[str], name: str, entry: dict[str, Any], properties: dict[str, str]
    ) -> None:
        self.rest.create_generic(
            namespace,
            name,
            fmt=str(entry.get("format") or PARQUET_FORMAT),
            base_location=entry.get("base-location"),
            doc=entry.get("doc"),
            properties=properties,
        )

    def getwikifrom(self, path: str, *, idempotency_key: str) -> str:
        """The wiki text (property ``wiki``) of a folder, table or view; raises if
        `path` doesn't exist or has no wiki."""
        _, properties = self._properties(path)
        text = properties.get(WIKI_PROPERTY)
        if not text:
            raise CatalogOperationError(f"{path!r} has no wiki")
        return text

    def setwikito(
        self,
        path: str,
        text: str,
        *,
        tags: list[dict[str, str]] | None = None,
        idempotency_key: str,
    ) -> None:
        """Set the wiki text. On a folder, `tags` is rendered into a "# Meta Data"
        section exactly as on Dremio; on a table or view it is ignored (use
        `settagsto`)."""
        kind, _ = self._properties(path)
        if tags and kind == "namespace":
            operations._validate_tags(tags)  # noqa: SLF001 — same-package internal
            text = f"{text}\n\n{operations._render_wiki_metadata(tags)}"  # noqa: SLF001
        self._set_property(path, kind, WIKI_PROPERTY, text if text else None)

    def deletewiki(self, path: str, *, idempotency_key: str) -> None:
        """Remove the wiki; a missing `path`, or one without a wiki, is a no-op."""
        try:
            kind, properties = self._properties(path)
        except CatalogAuthError:
            raise
        except CatalogOperationError:
            return
        if WIKI_PROPERTY in properties:
            self._set_property(path, kind, WIKI_PROPERTY, None)

    # -- tags ------------------------------------------------------------------------
    # As the Polaris Navigator keeps them: a folder's tags are its namespace's
    # property "tags"; a table's or view's are the property "tags:<name>" of the
    # namespace holding it. Comma-separated, lower case, without the "#".

    def _tag_location(self, path: str, verb: str) -> tuple[list[str], str]:
        """``(namespace holding the tags, property name)`` for `path`."""
        parts = self.parts(path)
        if not parts:
            raise CatalogOperationError(f"{verb}: the catalog itself has no tags")
        if self.rest.namespace_exists(parts):
            return parts, TAGS_PROPERTY
        namespace, name = parts[:-1], parts[-1]
        if not namespace or self._entry_type(namespace, name) is None:
            raise CatalogOperationError(f"{path!r} does not exist")
        return namespace, f"{TAGS_PROPERTY}:{name}"

    def gettagsfrom(self, path: str, *, idempotency_key: str) -> list[str]:
        """The tags of a folder, table or view, lower case and without "#"."""
        namespace, key = self._tag_location(path, "gettagsfrom")
        return parse_tags(self.rest.namespace_properties(namespace).get(key))

    def settagsto(self, path: str, tags: list[str], *, idempotency_key: str) -> None:
        """Replace the tags (a leading "#" is dropped, letters made lower case)."""
        namespace, key = self._tag_location(path, "settagsto")
        normalised = normalise_tags(tags)
        if normalised:
            self.rest.update_namespace_properties(namespace, {key: ",".join(normalised)})
        else:
            self.rest.update_namespace_properties(namespace, removals=[key])

    def deletetags(self, path: str, tags: list[str], *, idempotency_key: str) -> None:
        """Remove `tags` (spelled with or without "#"), keeping the others."""
        drop = set(normalise_tags(tags))
        current = self.gettagsfrom(path, idempotency_key=idempotency_key)
        remaining = [tag for tag in current if tag not in drop]
        if remaining != current:
            self.settagsto(path, remaining, idempotency_key=idempotency_key)

    # -- not on Polaris yet (next steps of the migration) ----------------------------

    def _not_yet(self, verb: str) -> NoReturn:
        raise CatalogOperationError(
            f"{verb} is not available on the Polaris backend yet — set "
            "EEA_CATALOG_BACKEND=dremio to run it on Dremio"
        )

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
