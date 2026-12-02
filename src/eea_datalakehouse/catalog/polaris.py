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
import tempfile
from collections.abc import Iterable, Sequence
from pathlib import Path
from typing import Any, Literal

from . import operations
from .backend import Partitions, PublishOutcome
from .dds_public import PublicDataClient
from .dds_search import CatalogSearchClient
from .duckdb_engine import DuckDbEngine, quote_identifier, quote_literal
from .errors import CatalogAuthError, CatalogOperationError
from .layout import NOT_PUBLISHED, PUBLIC_TAG
from .object_store import ObjectStore, s3_credentials
from .operations import TableInfo, VersionResult
from .polaris_rest import PARQUET_FORMAT, PolarisHttpError, PolarisRestClient
from .settings import PolarisSettings, tls_verify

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


# The property a view registered here keeps its source path in.
VIEW_SOURCE_PROPERTY = "eea.source"

# The one file publish writes into a view's public folder.
PUBLISHED_FILE = "data.parquet"

# DuckDB types an Iceberg table can't hold, and what to cast them to.
_ICEBERG_CASTS = {
    "TINYINT": "INTEGER",
    "SMALLINT": "INTEGER",
    "UTINYINT": "INTEGER",
    "USMALLINT": "INTEGER",
    "UINTEGER": "BIGINT",
    "UBIGINT": "DECIMAL(38, 0)",
    "HUGEINT": "DECIMAL(38, 0)",
    "UHUGEINT": "DECIMAL(38, 0)",
    "TIMESTAMP_NS": "TIMESTAMP",
    "TIMESTAMP_MS": "TIMESTAMP",
    "TIMESTAMP_S": "TIMESTAMP",
    "TIME WITH TIME ZONE": "VARCHAR",
    "INTERVAL": "VARCHAR",
    "BIT": "VARCHAR",
    "JSON": "VARCHAR",
}


def _iceberg_column(name: str, duck_type: str) -> str:
    """The select expression for column `name` of DuckDB type `duck_type` in a
    table written to Iceberg: the column itself, or a cast to a type Iceberg has."""
    column = quote_identifier(name)
    kind = duck_type.upper()
    if kind == "GEOMETRY" or kind.startswith("GEOMETRY("):
        return f"ST_AsWKB({column}) AS {column}"
    if kind.startswith("ENUM("):
        return f"CAST({column} AS VARCHAR) AS {column}"
    if kind in _ICEBERG_CASTS:
        return f"CAST({column} AS {_ICEBERG_CASTS[kind]}) AS {column}"
    return column


_ICEBERG_TYPES = {
    "BOOLEAN": "boolean",
    "TINYINT": "int",
    "SMALLINT": "int",
    "INTEGER": "int",
    "UTINYINT": "int",
    "USMALLINT": "int",
    "BIGINT": "long",
    "UINTEGER": "long",
    "FLOAT": "float",
    "DOUBLE": "double",
    "VARCHAR": "string",
    "BLOB": "binary",
    "DATE": "date",
    "TIME": "time",
    "TIMESTAMP": "timestamp",
    "TIMESTAMP_NS": "timestamp",
    "TIMESTAMP_MS": "timestamp",
    "TIMESTAMP_S": "timestamp",
    "TIMESTAMP WITH TIME ZONE": "timestamptz",
    "UUID": "uuid",
}
_DECIMAL_RE = re.compile(r"^DECIMAL\((\d+),\s*(\d+)\)$")


def _iceberg_type(duck_type: str) -> str:
    """A DuckDB column type as an Iceberg primitive type name, for a view's schema;
    anything without one (nested, geometry, …) is described as a string."""
    kind = duck_type.upper()
    decimal = _DECIMAL_RE.match(kind)
    if decimal:
        return f"decimal({decimal.group(1)}, {decimal.group(2)})"
    return _ICEBERG_TYPES.get(kind, "string")


def _iceberg_fields(columns: list[tuple[str, str]]) -> list[dict[str, Any]]:
    return [
        {"id": number, "name": name, "type": _iceberg_type(kind), "required": False}
        for number, (name, kind) in enumerate(columns, start=1)
    ]


class PolarisCatalog:
    """`CatalogBackend` on Polaris — see the module docstring.

    `rest`/`engine` let a test (or a caller sharing connections) pass its own."""

    def __init__(
        self,
        settings: PolarisSettings,
        *,
        rest: PolarisRestClient | None = None,
        engine: DuckDbEngine | None = None,
        public: PublicDataClient | None = None,
        searcher: CatalogSearchClient | None = None,
        store: ObjectStore | None = None,
    ) -> None:
        self._settings = settings
        self.rest = rest or PolarisRestClient(settings)
        self.engine = engine or DuckDbEngine(settings)
        self._public = public
        self._searcher = searcher
        self._store = store  # made on first use: only dropping a table needs it

    def __repr__(self) -> str:
        return f"PolarisCatalog(uri={self._settings.uri!r}, catalog={self.root!r})"

    @property
    def root(self) -> str:
        return self._settings.catalog

    @property
    def settings(self) -> PolarisSettings:
        return self._settings

    def close(self) -> None:
        self.engine.close()
        self.rest.close()
        if self._public is not None:
            self._public.close()
        if self._searcher is not None:
            self._searcher.close()

    # -- search -----------------------------------------------------------------
    # Through the Document Service's catalog index, which holds every namespace's and
    # table's names, tags, descriptions, columns and wiki pages, and answers as the user.

    def search(
        self, query: str, *, kind: str | None = None, limit: int = 50
    ) -> list[dict[str, Any]]:
        if self._searcher is None:
            self._searcher = CatalogSearchClient(
                self._settings.dds_base_url, verify=tls_verify(self._settings.ca_file)
            )
        out = []
        for hit in self._searcher.search(query, kind=kind, limit=limit):
            match = hit.get("match") or {}
            out.append({
                "path": ".".join([self.root, *hit.get("path", [])]),
                "kind": hit.get("kind"),
                "display_name": hit.get("display_name") or "",
                "description": hit.get("comment") or "",
                "tags": list(hit.get("tags") or []),
                "matched": match.get("field") or "",
                "snippet": match.get("snippet") or "",
                "restricted": bool(hit.get("restricted")),
            })
        return out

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
        Without `cascade` it must be empty. With it, everything inside is purged,
        deepest first: every view, table and read-only Parquet table (each with its
        folder of files), registered database and sub-namespace, and then each
        namespace's own folder in the object store with whatever else is in it (plain
        files, leftovers). A folder is only deleted when it lies inside its parent
        namespace's folder — a top-level namespace's never is, nor anything outside."""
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
        # Every namespace's folder, read before anything goes (a child's guard is its
        # parent's folder, and the parent is dropped after it).
        locations: dict[tuple[str, ...], str] = {}
        if len(parts) > 1:
            locations[tuple(parts[:-1])] = self._namespace_location(parts[:-1])
        order: list[list[str]] = []
        pending = [parts]
        while pending:
            namespace = pending.pop()
            order.append(namespace)
            locations[tuple(namespace)] = self._namespace_location(namespace)
            pending.extend(self.rest.list_namespaces(namespace))
        for namespace in sorted(order, key=len, reverse=True):
            for name in self.rest.list_views(namespace):
                self.rest.drop_view(namespace, name)
            for name in self.rest.list_tables(namespace):
                self._drop_table(namespace, name)
            for name in self.rest.list_generic(namespace):
                self._drop_generic(namespace, name)
            self.rest.drop_namespace(namespace)
            self._remove_folder(
                locations[tuple(namespace)],
                locations.get(tuple(namespace[:-1]), ""),
                what=self.path_of(namespace),
            )

    def _namespace_location(self, namespace: Sequence[str]) -> str:
        return str(self.rest.namespace_properties(list(namespace)).get("location") or "")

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

    # -- data: copy, move, views, deletes ------------------------------------------------

    def _columns(self, path: str) -> list[tuple[str, str]]:
        """``(name, DuckDB type)`` of every column the table or view at `path` returns."""
        return self.columns_of(self.source_sql(path))

    def columns_of(self, source: str) -> list[tuple[str, str]]:
        """``(name, DuckDB type)`` of every column of ``SELECT * FROM <source>``."""
        rows = self.engine.fetch_all(f"DESCRIBE SELECT * FROM {source}")
        return [(str(r["column_name"]), str(r["column_type"])) for r in rows]

    def iceberg_select(self, path: str) -> str:
        """``SELECT …`` reading the table or view at `path` with every column in a
        type an Iceberg table can hold (see `iceberg_select_from`)."""
        return self.iceberg_select_from(self.source_sql(path))

    def iceberg_select_from(self, source: str) -> str:
        """``SELECT …`` reading `source` (anything that goes after ``FROM``) with
        every column in a type an Iceberg table can hold — nanosecond timestamps as
        microseconds, unsigned and small integers widened, geometry as WKB, and so
        on (see `_iceberg_column`)."""
        columns = self.columns_of(source)
        select = [_iceberg_column(name, kind) for name, kind in columns]
        if all(
            expr == quote_identifier(name) for expr, (name, _) in zip(select, columns, strict=True)
        ):
            return f"SELECT * FROM {source}"
        return f"SELECT {', '.join(select)} FROM {source}"

    def _drop(self, namespace: list[str], name: str, kind: EntryType) -> None:
        """Drop `name` in `namespace`, which is a `kind`, purged: a table or a read-only
        Parquet table with its folder of files, or a view."""
        if kind == "table":
            self._drop_table(namespace, name)
        elif kind == "view":
            self.rest.drop_view(namespace, name)
        else:
            self._drop_generic(namespace, name)

    def _drop_generic(self, namespace: list[str], name: str) -> None:
        """Drop a generic table: a read-only Parquet table goes with its folder of
        files (see `_purge`); a registered database has none."""
        entry = self.rest.load_generic(namespace, name)
        self.rest.drop_generic(namespace, name)
        if entry.get("format") == PARQUET_FORMAT:
            self._purge(namespace, name, str(entry.get("base-location") or ""))

    def _drop_table(self, namespace: list[str], name: str) -> None:
        """Drop an Iceberg table from the catalog, then delete its folder (data and
        metadata files) from the object store.

        Polaris is asked to purge the files too, but that is only a cleanup task it runs
        later, and a caller it doesn't let purge (``DROP_TABLE_WITH_PURGE`` — e.g. a
        principal with catalog_admin only) gets a plain drop that leaves them all. So
        the folder is removed here either way, with the caller's own object-store keys —
        only when it lies inside the namespace's own folder, so a table registered on
        some shared location never takes other files with it."""
        location = str(self.rest.load_table(namespace, name).get("location") or "")
        try:
            self.rest.drop_table(namespace, name)
        except CatalogAuthError as exc:
            if "PURGE" not in str(exc).upper():
                raise
            self.rest.drop_table(namespace, name, purge=False)
        self._purge(namespace, name, location)

    def _purge(self, namespace: list[str], name: str, location: str) -> None:
        """Delete the folder `location` of the dropped `name` from the object store,
        when it lies strictly inside `namespace`'s own folder."""
        base = str(self.rest.namespace_properties(namespace).get("location") or "")
        self._remove_folder(location, base, what=self.path_of([*namespace, name]))

    def _remove_folder(self, folder: str, parent: str, *, what: str) -> None:
        """Delete `folder` with everything in it, but only when it is strictly inside
        `parent` (so never a bucket, the catalog's root or someone else's location);
        `what` (just dropped from the catalog) names it in the error."""
        folder, parent = folder.rstrip("/"), parent.rstrip("/")
        if not folder or not parent or not folder.startswith(f"{parent}/"):
            return
        try:
            self._object_store().remove_folder(f"{folder}/")
        except (CatalogAuthError, CatalogOperationError) as exc:
            raise CatalogOperationError(
                f"{what!r} was dropped from the catalog, but its files in {folder}/ could "
                f"not be deleted: {exc}"
            ) from exc

    def _object_store(self) -> ObjectStore:
        if self._store is None:
            self._store = ObjectStore(self._settings, s3_credentials(self._settings))
        return self._store

    def _prepare_target(
        self,
        source_path: str,
        target_path: str,
        *,
        overwrite: bool,
        create_target_folder: bool,
    ) -> tuple[list[str], str]:
        """Checks shared by copy, move and view creation: the source exists; a
        target that is an existing folder gets the source's name inside it; the
        target's folder exists (or is created); an existing target is dropped with
        `overwrite`, an error without it. ``(namespace, name)`` of the target."""
        if self._kind_of(source_path) is None:
            raise CatalogOperationError(f"source {source_path!r} does not exist")
        if self.is_folder(target_path):
            target_path = f"{target_path}.{source_path.rsplit('.', 1)[-1]}"
        if target_path == source_path:
            raise CatalogOperationError(f"source and target are the same: {source_path!r}")
        namespace, name = self._split(target_path)
        if create_target_folder:
            self.ensure_folder_path(self.path_of(namespace))
        elif not self.rest.namespace_exists(namespace):
            raise CatalogOperationError(
                f"folder {self.path_of(namespace)!r} does not exist — pass "
                "create_target_folder=True, or end the target with / to create it"
            )
        existing = self._entry_type(namespace, name)
        if existing is not None:
            if not overwrite:
                raise CatalogOperationError(
                    f"target {target_path!r} already exists — pass overwrite=True to replace it"
                )
            self._drop(namespace, name, existing)
        return namespace, name

    def datacopy(
        self,
        source_path: str,
        target_path: str,
        *,
        overwrite: bool = False,
        create_target_folder: bool = False,
        idempotency_key: str,
    ) -> str:
        """Copy the table or view at `source_path` into a new Iceberg table
        (``CREATE TABLE … AS SELECT`` in DuckDB): a snapshot of what it returns.
        A target that is an existing folder gets the source's name inside it.
        Returns the target path."""
        namespace, name = self._prepare_target(
            source_path,
            target_path,
            overwrite=overwrite,
            create_target_folder=create_target_folder,
        )
        target = self.engine.table_ref(namespace, name)
        self.engine.execute(f"CREATE TABLE {target} AS {self.iceberg_select(source_path)}")
        return self.path_of([*namespace, name])

    def datamove(
        self,
        source_path: str,
        target_path: str,
        *,
        entry_type: Kind | None = None,
        overwrite: bool = False,
        create_target_folder: bool = False,
        idempotency_key: str,
    ) -> str:
        """`datacopy`, then drop the source (whatever it is) once the copy is
        there. The target is always an Iceberg table. Returns the target path."""
        source_kind = self._source_entry(source_path)
        target = self.datacopy(
            source_path,
            target_path,
            overwrite=overwrite,
            create_target_folder=create_target_folder,
            idempotency_key=idempotency_key,
        )
        if self._kind_of(target) is None:
            raise CatalogOperationError(
                f"target {target!r} does not exist after the copy — the move did not complete"
            )
        namespace, name = self._split(source_path)
        try:
            self._drop(namespace, name, source_kind)
        except Exception as exc:
            # The source stays, so the copy goes: a failed move leaves nothing new.
            try:
                self.drop_entry(target, idempotency_key=idempotency_key)
            except Exception as cleanup_error:  # noqa: BLE001 — the original failure is raised
                exc.add_note(f"the copy {target!r} could not be removed: {cleanup_error}")
            raise
        return target

    def _source_entry(self, path: str) -> EntryType:
        namespace, name = self._split(path)
        kind = self._entry_type(namespace, name)
        if kind is None:
            raise CatalogOperationError(f"source {path!r} does not exist")
        return kind

    def createview(
        self,
        source_path: str,
        target_path: str,
        *,
        overwrite: bool = False,
        create_target_folder: bool = False,
        idempotency_key: str,
    ) -> str:
        """Register an Iceberg view at `target_path` over `source_path`
        (``SELECT * FROM`` it). A view over an Iceberg table also gets the same
        SQL for Trino, which names it the same way. Returns the view's path."""
        source_kind = self._source_entry(source_path)
        columns = self._columns(source_path)
        sql = f"SELECT * FROM {self.source_sql(source_path)}"
        namespace, name = self._prepare_target(
            source_path,
            target_path,
            overwrite=overwrite,
            create_target_folder=create_target_folder,
        )
        self.rest.create_view(
            namespace,
            name,
            sql=sql,
            fields=_iceberg_fields(columns),
            default_namespace=namespace,
            other_dialects={"trino": sql} if source_kind == "table" else None,
            properties={VIEW_SOURCE_PROPERTY: source_path},
        )
        return self.path_of([*namespace, name])

    def deleteview(self, view_path: str, *, idempotency_key: str) -> None:
        """Drop the view; a missing one is a no-op, a table an error."""
        namespace, name = self._split(view_path)
        kind = self._entry_type(namespace, name)
        if kind is None:
            return
        if kind != "view":
            raise CatalogOperationError(f"{view_path!r} is a {_KIND_NAMES[kind]}, not a view")
        self.rest.drop_view(namespace, name)

    def deletetable(self, table_path: str, *, idempotency_key: str) -> None:
        """Drop the table (with its data files; a read-only Parquet table's
        registration only); a missing one is a no-op, a view an error."""
        namespace, name = self._split(table_path)
        kind = self._entry_type(namespace, name)
        if kind is None:
            return
        if kind == "view":
            raise CatalogOperationError(f"{table_path!r} is a view, not a table")
        self._drop(namespace, name, kind)

    def drop_entry(self, path: str, *, idempotency_key: str) -> None:
        """Drop whatever table or view is at `path`; nothing there is a no-op."""
        namespace, name = self._split(path)
        kind = self._entry_type(namespace, name)
        if kind is not None:
            self._drop(namespace, name, kind)

    # -- versions ------------------------------------------------------------------------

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
        """Copy the listed tables of the folder `source_path` into the version
        folder ``{target_path}.{version_name}`` — the same rules as Dremio's
        `operations.createversion` (what is skipped, what `overwrite` replaces,
        what is cleaned up when a copy fails); each copy is a `datacopy`."""
        source_path, version_name, entries = operations._check_version_args(  # noqa: SLF001
            source_path, version_name, tables
        )
        version_path = f"{target_path}.{version_name}"
        created_targets: list[str] = []
        created_folder = False
        new_tables: list[str] = []
        try:
            copies, from_views, skipped, target_exists, folder_exists = self._plan_version(
                source_path,
                entries,
                version_path,
                target_path,
                overwrite=overwrite,
                create_target_folder=create_target_folder,
                include_views=include_views,
            )
            if not target_exists:
                created_targets = self.ensure_folder_path(target_path)
            if not folder_exists:
                self.createfolder(version_path, idempotency_key=idempotency_key)
                created_folder = True
            copied: list[tuple[str, str]] = []
            replaced: list[str] = []
            for source_table, target_table in copies:
                existed = folder_exists and self._kind_of(target_table) is not None
                self.datacopy(
                    source_table,
                    target_table,
                    overwrite=overwrite,
                    create_target_folder=True,
                    idempotency_key=idempotency_key,
                )
                copied.append((source_table, target_table))
                (replaced if existed else new_tables).append(target_table)
        except Exception as exc:
            created_top = (
                created_targets[0]
                if created_targets
                else (version_path if created_folder else None)
            )
            try:
                if created_top is not None:
                    self.deletefolder(created_top, cascade=True, idempotency_key=idempotency_key)
                else:
                    for table in new_tables:
                        self.drop_entry(table, idempotency_key=idempotency_key)
            except Exception as cleanup_error:  # noqa: BLE001 — the original failure is raised
                leftover = created_top or ", ".join(new_tables)
                exc.add_note(f"cleanup failed, check {leftover} by hand: {cleanup_error}")
            raise
        return VersionResult(
            version_path=version_path,
            copied=copied,
            skipped=skipped,
            replaced=replaced,
            created_folder=created_folder,
            created_target_folders=created_targets,
            from_views=from_views,
        )

    def _plan_version(
        self,
        source_path: str,
        entries: list[str],
        version_path: str,
        target_path: str,
        *,
        overwrite: bool,
        create_target_folder: bool,
        include_views: bool,
    ) -> tuple[list[tuple[str, str]], list[str], list[tuple[str, str]], bool, bool]:
        """Everything `createversion` checks before it writes anything:
        ``(copies, from_views, skipped, target_exists, folder_exists)``."""
        if not self.exists(source_path):
            raise CatalogOperationError(f"source {source_path!r} does not exist")
        if not self.is_folder(source_path):
            raise CatalogOperationError(f"source {source_path!r} is not a folder")
        target_exists = self.exists(target_path)
        if not target_exists and not create_target_folder:
            raise CatalogOperationError(
                f"target {target_path!r} does not exist — pass create_target_folder=True to "
                "create it"
            )
        folder_exists = target_exists and self.exists(version_path)
        if folder_exists and not overwrite:
            raise CatalogOperationError(
                f"version {version_path!r} already exists — pass overwrite=True to replace "
                "the listed tables in it"
            )
        if folder_exists and not self.is_folder(version_path):
            raise CatalogOperationError(f"{version_path!r} exists but is not a folder")
        available = dict(self.list_dataset_kinds(source_path))
        copies: list[tuple[str, str]] = []
        skipped: list[tuple[str, str]] = []
        from_views: list[str] = []
        for source_table in operations._expand_entries(source_path, entries, available):  # noqa: SLF001
            folders = {segment.lower() for segment in source_table.split(".")[:-1]}
            shared = sorted(folders & operations._SHARED_TABLE_FOLDERS)  # noqa: SLF001
            if shared:
                skipped.append((source_table, f"{shared[0]} table — not versioned"))
            elif available[source_table] == "VIEW" and not include_views:
                skipped.append((source_table, "view — only tables are versioned"))
            else:
                relative = source_table[len(source_path) + 1 :]
                copies.append((source_table, f"{version_path}.{relative}"))
                if available[source_table] == "VIEW":
                    from_views.append(source_table)
        if not copies:
            reasons = "; ".join(f"{table}: {reason}" for table, reason in skipped)
            raise CatalogOperationError(
                f"nothing to copy — every listed table was skipped ({reasons})"
            )
        return copies, from_views, skipped, target_exists, folder_exists

    # -- publish ---------------------------------------------------------------------------
    # Through the Document Service's public data store: each #public view's rows are
    # written to one Parquet file here and pushed into the view's own public folder
    # (<namespace…>/<view>/ — the folder DDS would give a table of that name),
    # replacing the file an earlier publish put there.

    @property
    def public(self) -> PublicDataClient:
        """The Document Service's public-data client (built on first use)."""
        if self._public is None:
            self._public = PublicDataClient(
                self._settings.dds_base_url, verify=tls_verify(self._settings.ca_file)
            )
        return self._public

    def public_folder(self, path: str) -> str:
        """The public folder of `path`: its parts below the root joined by "/"."""
        return "/".join(self.parts(path))

    def publish_target(self, area: str) -> str:
        return f"the public data store ({self.public_folder(area)}/…)"

    def check_publish(self, area: str, partitions: Partitions, *, idempotency_key: str) -> None:
        if partitions:
            raise CatalogOperationError(
                "partition_by is not available on Polaris: each view is published as one "
                "Parquet file through the Document Service"
            )

    def _public_views(self, area: str, notes: list[str]) -> list[str]:
        """The views `publish_dataflow` publishes: tagged #public, under `area` but
        outside its draft, versions and reference folders."""
        internal = tuple(f"{area}.{folder}." for folder in NOT_PUBLISHED)
        views: list[str] = []
        for path, kind in self.list_dataset_kinds(area):
            if kind != "VIEW" or path.startswith(internal):
                continue
            tags = self.gettagsfrom(path, idempotency_key="publish")
            if PUBLIC_TAG.lstrip("#") not in tags:
                notes.append(f"skipped {path!r}: no {PUBLIC_TAG} tag")
                continue
            views.append(path)
        if not views:
            raise CatalogOperationError(
                f"{area!r} has no views tagged {PUBLIC_TAG!r} — run update_latest_release first"
            )
        return views

    def publish_dataflow(
        self,
        area: str,
        *,
        overwrite: bool,
        partitions: Partitions,
        idempotency_key: str,
        notes: list[str],
    ) -> PublishOutcome:
        """Publish every #public view of the dataflow `area` — see the section
        comment above. Not all-or-nothing: a failure stops the run, and the error
        names the views already published (those stay published). A publish can't
        be undone, so every published view counts as replaced."""
        self.check_publish(area, partitions, idempotency_key=idempotency_key)
        if not overwrite:
            raise CatalogOperationError(
                "overwrite=False is not available on Polaris: what is already public can't be "
                "checked from here, and publishing replaces each view's file"
            )
        views = self._public_views(area, notes)
        client = self.public
        published: list[str] = []
        with tempfile.TemporaryDirectory(prefix="eea-publish-") as tmp:
            for number, view in enumerate(views, start=1):
                folder = self.public_folder(view)
                local = Path(tmp) / str(number) / PUBLISHED_FILE
                local.parent.mkdir()
                try:
                    self.engine.execute(
                        f"COPY (SELECT * FROM {self.source_sql(view)}) TO "
                        f"{quote_literal(str(local))} (FORMAT parquet, COMPRESSION zstd)"
                    )
                    result = client.push_files(folder, [local])
                except Exception as exc:
                    done = ", ".join(repr(v) for v in published) or "none"
                    raise CatalogOperationError(
                        f"publishing {view!r} failed: {exc}; already published (not undone): {done}"
                    ) from exc
                finally:
                    local.unlink(missing_ok=True)
                published.append(view)
                rows = result.get("rows")
                where = result.get("url") or f"{folder}/"
                notes.append(
                    f"published {view!r} to {where}"
                    + (f" ({rows} rows)" if rows is not None else "")
                )
        return len(published), lambda: None
