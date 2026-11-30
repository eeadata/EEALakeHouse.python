"""An in-memory stand-in for `PolarisRestClient`, for `PolarisCatalog` tests.

Holds namespaces (with properties), Iceberg tables, views and generic tables,
and answers the client's calls the way Polaris does: a missing namespace is
`PolarisNotFoundError`, an existing one on create is False (409), a namespace
that still holds anything can't be dropped (400).
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any

from eea_datalakehouse.catalog.errors import CatalogAuthError
from eea_datalakehouse.catalog.polaris_rest import PolarisHttpError, PolarisNotFoundError

Key = tuple[str, ...]


@dataclass
class FakeEntry:
    properties: dict[str, str] = field(default_factory=dict)
    metadata: dict[str, Any] = field(default_factory=dict)


def view_metadata(
    sql: str, fields: Sequence[Mapping[str, Any]] = (), dialect: str = "duckdb"
) -> dict[str, Any]:
    """Iceberg view metadata with one version holding `sql`."""
    return {
        "current-version-id": 1,
        "versions": [
            {
                "version-id": 1,
                "schema-id": 0,
                "representations": [{"type": "sql", "sql": sql, "dialect": dialect}],
            }
        ],
        "schemas": [{"schema-id": 0, "type": "struct", "fields": [dict(f) for f in fields]}],
    }


class FakePolarisRest:
    def __init__(self, catalog: str = "eea_lakehouse") -> None:
        self.catalog = catalog
        self.namespaces: dict[Key, dict[str, str]] = {}
        self.tables: dict[tuple[Key, str], FakeEntry] = {}
        self.views: dict[tuple[Key, str], FakeEntry] = {}
        self.generic: dict[tuple[Key, str], dict[str, Any]] = {}
        self.calls: list[tuple[Any, ...]] = []
        self.closed = False
        # Like a principal with catalog_admin only: Polaris refuses DROP_TABLE_WITH_PURGE.
        self.refuse_purge = False
        # Table names whose drop fails (any mode).
        self.undroppable: set[str] = set()

    # -- building a catalog for a test -------------------------------------

    def add_namespace(self, *parts: str, **properties: str) -> FakePolarisRest:
        for depth in range(1, len(parts) + 1):
            self.namespaces.setdefault(tuple(parts[:depth]), {})
        self.namespaces[tuple(parts)].update(properties)
        return self

    def add_table(
        self, dotted: str, metadata: dict[str, Any] | None = None, **properties: str
    ) -> FakePolarisRest:
        *namespace, name = dotted.split(".")
        self.add_namespace(*namespace)
        self.tables[(tuple(namespace), name)] = FakeEntry(dict(properties), dict(metadata or {}))
        return self

    def add_view(
        self,
        dotted: str,
        sql: str = "SELECT 1",
        fields: Sequence[Mapping[str, Any]] = (),
        **properties: str,
    ) -> FakePolarisRest:
        *namespace, name = dotted.split(".")
        self.add_namespace(*namespace)
        self.views[(tuple(namespace), name)] = FakeEntry(
            dict(properties), view_metadata(sql, fields)
        )
        return self

    def add_parquet(self, dotted: str, location: str = "s3://b/x/") -> FakePolarisRest:
        *namespace, name = dotted.split(".")
        self.add_namespace(*namespace)
        self.generic[(tuple(namespace), name)] = {
            "name": name,
            "format": "parquet",
            "base-location": location,
            "properties": {},
        }
        return self

    # -- the PolarisRestClient surface ----------------------------------------

    def close(self) -> None:
        self.closed = True

    def _need(self, namespace: Sequence[str]) -> Key:
        key = tuple(namespace)
        if key not in self.namespaces:
            raise PolarisNotFoundError(f"Namespace does not exist: {'.'.join(key)}")
        return key

    def list_namespaces(self, parent: Sequence[str] = ()) -> list[list[str]]:
        parent_key = tuple(parent)
        if parent_key:
            self._need(parent_key)
        return [
            list(key)
            for key in sorted(self.namespaces)
            if len(key) == len(parent_key) + 1 and key[: len(parent_key)] == parent_key
        ]

    def namespace_exists(self, namespace: Sequence[str]) -> bool:
        return bool(namespace) and tuple(namespace) in self.namespaces

    def namespace_properties(self, namespace: Sequence[str]) -> dict[str, str]:
        return dict(self.namespaces[self._need(namespace)])

    def create_namespace(
        self, namespace: Sequence[str], properties: Mapping[str, str] | None = None
    ) -> bool:
        self.calls.append(("create_namespace", tuple(namespace)))
        key = tuple(namespace)
        if key in self.namespaces:
            return False
        if len(key) > 1:
            self._need(key[:-1])
        self.namespaces[key] = dict(properties or {})
        return True

    def drop_namespace(self, namespace: Sequence[str]) -> None:
        self.calls.append(("drop_namespace", tuple(namespace)))
        key = self._need(namespace)
        holds = (
            any(k[: len(key)] == key and k != key for k in self.namespaces)
            or any(ns == key for ns, _ in self.tables)
            or any(ns == key for ns, _ in self.views)
            or any(ns == key for ns, _ in self.generic)
        )
        if holds:
            raise PolarisHttpError(f"Namespace {'.'.join(key)} is not empty", status=400)
        del self.namespaces[key]

    def update_namespace_properties(
        self,
        namespace: Sequence[str],
        updates: Mapping[str, str] | None = None,
        removals: Sequence[str] = (),
    ) -> None:
        self.calls.append(("update_namespace_properties", tuple(namespace)))
        properties = self.namespaces[self._need(namespace)]
        properties.update(updates or {})
        for key in removals:
            properties.pop(key, None)

    def list_tables(self, namespace: Sequence[str]) -> list[str]:
        key = self._need(namespace)
        return sorted(name for ns, name in self.tables if ns == key)

    def list_views(self, namespace: Sequence[str]) -> list[str]:
        key = self._need(namespace)
        return sorted(name for ns, name in self.views if ns == key)

    def table_exists(self, namespace: Sequence[str], name: str) -> bool:
        return (tuple(namespace), name) in self.tables

    def view_exists(self, namespace: Sequence[str], name: str) -> bool:
        return (tuple(namespace), name) in self.views

    def load_table(self, namespace: Sequence[str], name: str) -> dict[str, Any]:
        entry = self.tables.get((tuple(namespace), name))
        if entry is None:
            raise PolarisNotFoundError(f"Table does not exist: {name}")
        return {"properties": dict(entry.properties), **entry.metadata}

    def load_view(self, namespace: Sequence[str], name: str) -> dict[str, Any]:
        entry = self.views.get((tuple(namespace), name))
        if entry is None:
            raise PolarisNotFoundError(f"View does not exist: {name}")
        return {"properties": dict(entry.properties), **entry.metadata}

    def drop_table(self, namespace: Sequence[str], name: str, *, purge: bool = True) -> None:
        if purge and self.refuse_purge:
            raise CatalogAuthError(
                "no permission for this in Polaris: Principal 'root' is not authorized for op "
                "DROP_TABLE_WITH_PURGE"
            )
        if name in self.undroppable:
            raise CatalogAuthError(f"no permission to drop {name}")
        self.calls.append(("drop_table", tuple(namespace), name, purge))
        if self.tables.pop((tuple(namespace), name), None) is None:
            raise PolarisNotFoundError(f"Table does not exist: {name}")

    def drop_view(self, namespace: Sequence[str], name: str) -> None:
        self.calls.append(("drop_view", tuple(namespace), name))
        if self.views.pop((tuple(namespace), name), None) is None:
            raise PolarisNotFoundError(f"View does not exist: {name}")

    def create_view(
        self,
        namespace: Sequence[str],
        name: str,
        *,
        sql: str,
        fields: Sequence[Mapping[str, Any]],
        default_namespace: Sequence[str] = (),
        dialect: str = "duckdb",
        other_dialects: Mapping[str, str] | None = None,
        properties: Mapping[str, str] | None = None,
    ) -> None:
        self.calls.append(("create_view", tuple(namespace), name))
        key = self._need(namespace)
        if (key, name) in self.views or (key, name) in self.tables:
            raise PolarisHttpError(f"{name} already exists", status=409)
        metadata = view_metadata(sql, fields, dialect)
        metadata["versions"][0]["representations"] += [
            {"type": "sql", "sql": text, "dialect": other}
            for other, text in (other_dialects or {}).items()
        ]
        self.views[(key, name)] = FakeEntry(dict(properties or {}), metadata)

    def update_table_properties(
        self,
        namespace: Sequence[str],
        name: str,
        updates: Mapping[str, str] | None = None,
        removals: Sequence[str] = (),
    ) -> None:
        entry = self.tables[(tuple(namespace), name)]
        entry.properties.update(updates or {})
        for key in removals:
            entry.properties.pop(key, None)

    def update_view_properties(
        self,
        namespace: Sequence[str],
        name: str,
        updates: Mapping[str, str] | None = None,
        removals: Sequence[str] = (),
    ) -> None:
        entry = self.views[(tuple(namespace), name)]
        entry.properties.update(updates or {})
        for key in removals:
            entry.properties.pop(key, None)

    def list_generic(self, namespace: Sequence[str]) -> list[str]:
        key = tuple(namespace)
        return sorted(name for ns, name in self.generic if ns == key)

    def load_generic(self, namespace: Sequence[str], name: str) -> dict[str, Any]:
        entry = self.generic.get((tuple(namespace), name))
        if entry is None:
            raise PolarisNotFoundError(f"Generic table does not exist: {name}")
        return dict(entry)

    def create_generic(
        self,
        namespace: Sequence[str],
        name: str,
        *,
        fmt: str,
        base_location: str | None = None,
        doc: str | None = None,
        properties: Mapping[str, str] | None = None,
    ) -> None:
        self.calls.append(("create_generic", tuple(namespace), name))
        self.generic[(self._need(namespace), name)] = {
            "name": name,
            "format": fmt,
            "base-location": base_location,
            "doc": doc,
            "properties": dict(properties or {}),
        }

    def drop_generic(self, namespace: Sequence[str], name: str) -> None:
        self.calls.append(("drop_generic", tuple(namespace), name))
        if self.generic.pop((tuple(namespace), name), None) is None:
            raise PolarisNotFoundError(f"Generic table does not exist: {name}")
