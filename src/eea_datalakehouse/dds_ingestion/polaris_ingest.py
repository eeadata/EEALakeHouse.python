"""`%ingest` on Polaris: upload a folder's files to the catalog's object store, then
make a table of them.

``table_format`` picks what the table is — the two choices the EEA Lakehouse's
Polaris Navigator offers when files are dropped on it:

* ``"iceberg"`` (the default) — *Updatable*. The files are uploaded to a staging
  area (``s3://<bucket>/<POLARIS_INGEST_S3_PREFIX>/<user>/<run>/<table>/``), then
  promoted: DuckDB reads them (Parquet, CSV or JSON) and writes one Iceberg table
  — every column in a type Iceberg holds — and the staged files are deleted.
* ``"parquet"`` — *Read only*. The Parquet files are uploaded as they are into
  the table's own folder (``<namespace location>/<table>/[<sub_path>/]``) and
  registered as a read-only Parquet table (a Polaris generic table). `promote`
  turns one into an Iceberg table later, in place, and removes the original files.

``conflict_mode`` decides what happens when the table is already there, as on
Dremio: ``"fail"`` (the default) refuses, ``"append"`` adds rows (Iceberg) or
files (Parquet), ``"replace"`` replaces the table — or, for a Parquet table with
``sub_path``, only that sub-folder's files.

Everything runs as the signed-in user: Polaris with their Keycloak token, the
object store with their own temporary keys where RustFS allows it (see
`catalog.object_store`). No Document Service is involved.
"""

from __future__ import annotations

import datetime as dt
import re
import secrets
import unicodedata
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Literal

import pyarrow.parquet as pq

from ..catalog.duckdb_engine import quote_literal
from ..catalog.errors import CatalogAuthError, CatalogOperationError
from ..catalog.object_store import (
    ObjectStore,
    S3Credentials,
    s3_credentials,
    split_url,
    token_username,
)
from ..catalog.polaris import WIKI_PROPERTY, PolarisCatalog
from ..catalog.polaris_rest import PARQUET_FORMAT
from ..catalog.settings import user_token
from .folder import scan_folder
from .models import DataFormat, FileSpec

TableFormat = Literal["iceberg", "parquet"]
TABLE_FORMATS: tuple[TableFormat, ...] = ("iceberg", "parquet")
CONFLICT_MODES = ("fail", "append", "replace")
_STAGING_SECRET = "eea_ingest_staging"

# DDS' own csv_options names, as DuckDB's read_csv calls them.
_CSV_OPTION_NAMES = {"delimiter": "delim", "separator": "delim", "sep": "delim"}

_SEPARATORS = re.compile(r"[\s.\-/\\]+")
_DISALLOWED = re.compile(r"[^a-z0-9_]")


def to_eea_identifier(name: str) -> str:
    """`name` as an EEA identifier — ASCII, lower case, separators as ``_``, nothing
    else — the same rule the Document Service applies to table names."""
    ascii_name = unicodedata.normalize("NFKD", name).encode("ascii", "ignore").decode("ascii")
    return _DISALLOWED.sub("", _SEPARATORS.sub("_", ascii_name.lower()))


def default_table_name(table_name: str | None, specs: Sequence[FileSpec]) -> str:
    """`table_name`, or — as the Document Service does — the name of the first
    file's top-level folder or file, without its extension; normalised."""
    if table_name:
        name = to_eea_identifier(table_name)
    else:
        top = specs[0].rel_path.split("/", 1)[0]
        dot = top.rfind(".")
        name = to_eea_identifier(top[:dot] if dot > 0 else top)
    if not name:
        raise CatalogOperationError(
            f"table name {table_name or specs[0].rel_path!r} has no letters or digits — "
            "pass table_name="
        )
    return name


def _plain_segment(segment: str) -> str:
    """A file or folder name with only the characters object keys keep simple."""
    text = unicodedata.normalize("NFKD", segment).encode("ascii", "ignore").decode("ascii")
    text = re.sub(r"[^A-Za-z0-9._()+-]+", "_", text).strip("_ ")
    return text or "file"


def plain_key(rel_path: str) -> str:
    """`rel_path` with every segment made plain (``Zürich [2026].parquet`` →
    ``Zurich_2026_.parquet``): readers treat ``[ ] * ?`` in a path as patterns."""
    return "/".join(_plain_segment(part) for part in rel_path.split("/") if part)


def _sql_value(value: Any) -> str:
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, int | float):
        return str(value)
    if isinstance(value, list | tuple):
        return "[" + ", ".join(_sql_value(v) for v in value) + "]"
    if isinstance(value, Mapping):
        return (
            "{"
            + ", ".join(f"{quote_literal(str(k))}: {_sql_value(v)}" for k, v in value.items())
            + "}"
        )
    return quote_literal(str(value))


def reader_sql(
    data_format: DataFormat, urls: Sequence[str], options: Mapping[str, Any] | None = None
) -> str:
    """The DuckDB table function reading the files `urls` of `data_format`."""
    files = "[" + ", ".join(quote_literal(url) for url in urls) + "]"
    if data_format == "parquet":
        return f"read_parquet({files}, union_by_name = true)"
    arguments = [files, "union_by_name = true"]
    for key, value in (options or {}).items():
        name = _CSV_OPTION_NAMES.get(key, key) if data_format == "csv" else key
        if not re.fullmatch(r"[a-z_]+", name):
            raise CatalogOperationError(f"{data_format}_options: {key!r} is not an option name")
        arguments.append(f"{name} = {_sql_value(value)}")
    function = "read_csv" if data_format == "csv" else "read_json"
    return f"{function}({', '.join(arguments)})"


@dataclass
class PolarisIngestOutcome:
    """What one ingest on Polaris did."""

    table: str  # the table's %catalog path
    table_format: str  # "iceberg" or "parquet"
    action: str  # "created", "appended" or "replaced"
    rows: int | None
    files: int
    location: str | None = None  # where a Parquet table's files are
    notes: list[str] = field(default_factory=list)

    def __str__(self) -> str:
        rows = f"{self.rows} rows, " if self.rows is not None else ""
        where = f" at {self.location}" if self.location else ""
        files = f"{rows}{self.files} files"
        return f"{self.action} {self.table_format} table {self.table} ({files}){where}"


@dataclass(frozen=True)
class _Plan:
    namespace: list[str]
    table: str
    existing: str | None  # "table", "view", "parquet" or None
    specs: list[FileSpec]


class PolarisIngest:
    """One folder → one table on Polaris — see the module docstring. `diagnose`
    checks everything without uploading; `run` does it.

    `store` builds the object store client from credentials (a test passes a fake)."""

    def __init__(
        self,
        folder: str | Path,
        target_catalog_path: str,
        *,
        data_format: DataFormat,
        catalog: PolarisCatalog,
        table_format: TableFormat = "iceberg",
        conflict_mode: str = "fail",
        table_name: str | None = None,
        sub_path: str | None = None,
        csv_options: Mapping[str, Any] | None = None,
        json_options: Mapping[str, Any] | None = None,
        cleanup_on_failure: bool = False,
        show_progress: bool = True,
        store: Callable[[S3Credentials], ObjectStore] | None = None,
        token_provider: Callable[[], str | None] = user_token,
        notes: Sequence[str] = (),
    ) -> None:
        if table_format not in TABLE_FORMATS:
            raise ValueError(
                f"table_format must be one of {', '.join(TABLE_FORMATS)}, not {table_format!r}"
            )
        if conflict_mode not in CONFLICT_MODES:
            raise ValueError(
                f"conflict_mode must be one of {', '.join(CONFLICT_MODES)}, not {conflict_mode!r}"
            )
        if data_format not in ("parquet", "csv", "json"):
            raise ValueError(f"data_format must be parquet, csv or json, not {data_format!r}")
        if table_format == "parquet" and data_format != "parquet":
            raise ValueError(
                "table_format='parquet' keeps the files as they are, so they must be Parquet — "
                "use table_format='iceberg' (the default) to load CSV or JSON"
            )
        if sub_path is not None and table_format != "parquet":
            raise ValueError(
                "sub_path files an upload under a sub-folder of a read-only Parquet "
                "table — it needs table_format='parquet'"
            )
        self.folder = Path(folder).expanduser()
        self.target_catalog_path = target_catalog_path
        self.data_format: DataFormat = data_format
        self.table_format: TableFormat = table_format
        self.conflict_mode = conflict_mode
        self.table_name = table_name
        self.sub_path = sub_path.strip("/") if sub_path else None
        self.options = (
            csv_options if data_format == "csv" else json_options if data_format == "json" else None
        )
        self.cleanup_on_failure = cleanup_on_failure
        self.show_progress = show_progress
        self._catalog = catalog
        self._store = store or (lambda creds: ObjectStore(catalog.settings, creds))
        self._token_provider = token_provider
        self._notes = list(notes)

    def describe(self) -> str:
        return f"{self.table_format} ingest {str(self.folder)!r} -> {self.target_catalog_path!r}"

    # -- planning -------------------------------------------------------------------------

    def _namespace(self) -> list[str]:
        root = self._catalog.root
        path = self.target_catalog_path.strip().strip("/.")
        parts = [p for p in re.split(r"[./]", path) if p]
        if parts and parts[0] == root:
            parts = parts[1:]
        if not parts:
            raise CatalogOperationError(
                f"target_catalog_path {self.target_catalog_path!r} names no namespace — "
                f"give the folder below {root!r}, e.g. 'water.bwd.draft'"
            )
        return parts

    def plan(self) -> _Plan:
        """What `run` would do, checked — raises before anything is uploaded."""
        if not self.folder.is_dir():
            raise CatalogOperationError(f"{self.folder} is not a folder")
        specs = scan_folder(self.folder, self.data_format)
        if not specs:
            raise CatalogOperationError(f"{self.folder} has no {self.data_format} files")
        namespace = self._namespace()
        if not self._catalog.rest.namespace_exists(namespace):
            path = self._catalog.path_of(namespace)
            raise CatalogOperationError(
                f"{path!r} does not exist — create it first: "
                f"%catalog create_folder({path!r}, create_parents=True)"
            )
        table = default_table_name(self.table_name, specs)
        existing = self._catalog._entry_type(namespace, table)  # noqa: SLF001 — same package
        target = self._catalog.path_of([*namespace, table])
        if existing == "view":
            raise CatalogOperationError(f"{target!r} is a view; a table can't replace it")
        # A Parquet table that grows by sub-folder may take a new one; run() refuses
        # a sub-folder that already holds files.
        new_sub_folder = existing == "parquet" and self.table_format == "parquet" and self.sub_path
        if existing is not None and self.conflict_mode == "fail" and not new_sub_folder:
            raise CatalogOperationError(
                f"{target!r} already exists — pass conflict_mode='append' or 'replace'"
            )
        wanted = "table" if self.table_format == "iceberg" else "parquet"
        if self.conflict_mode == "append" and existing is not None and existing != wanted:
            if existing == "parquet":
                raise CatalogOperationError(
                    f"{target!r} is a read-only Parquet table: append with "
                    "table_format='parquet', or promote it first"
                )
            raise CatalogOperationError(
                f"{target!r} is an Iceberg table: append with table_format='iceberg'"
            )
        return _Plan(namespace, table, existing, specs)

    def namespace_location(self, namespace: Sequence[str]) -> str:
        """The S3 folder of `namespace`: its ``location`` property, or its nearest
        ancestor's with the remaining levels appended (no trailing "/")."""
        for depth in range(len(namespace), 0, -1):
            location = self._catalog.rest.namespace_properties(namespace[:depth]).get("location")
            if location:
                return "/".join([location.rstrip("/"), *namespace[depth:]])
        raise CatalogOperationError(
            f"can't tell where {self._catalog.path_of(namespace)!r} is stored: neither it nor a "
            "namespace above it has a 'location' property"
        )

    def _credentials(self) -> S3Credentials:
        creds = s3_credentials(self._catalog.settings, token_provider=self._token_provider)
        if creds.note:
            self._notes.append(f"uploaded with the shared storage key — {creds.note}")
        return creds

    def _progress(self, line: str) -> None:
        if self.show_progress:
            print(line, flush=True)

    def _upload(self, store: ObjectStore, folder_url: str, specs: Sequence[FileSpec]) -> list[str]:
        urls: list[str] = []
        total = len(specs)
        for number, spec in enumerate(specs, start=1):
            url = f"{folder_url.rstrip('/')}/{plain_key(spec.rel_path)}"
            store.upload(self.folder / spec.rel_path, url)
            urls.append(url)
            self._progress(f"  uploaded {number}/{total}: {spec.rel_path}")
        return urls

    # -- running ------------------------------------------------------------------------

    def run(self) -> PolarisIngestOutcome:
        plan = self.plan()
        if self.table_format == "iceberg":
            return self._run_iceberg(plan)
        return self._run_parquet(plan)

    def _staging_url(self, namespace: Sequence[str], table: str, creds: S3Credentials) -> str:
        """Where the files wait before they are loaded. With the user's own keys
        (STS), inside the target namespace's folder — the only place those keys may
        write: ``<namespace location>/_ingestion/<user>-<run>/<table>/``. With the
        shared key, the stack's staging area: ``s3://<bucket>/<POLARIS_INGEST_S3_PREFIX>/
        <user>/<run>/<table>/``."""
        settings = self._catalog.settings
        user = to_eea_identifier(token_username(self._token_provider()) or "service") or "service"
        run = dt.datetime.now(dt.UTC).strftime("%Y%m%dT%H%M%SZ") + "-" + secrets.token_hex(3)
        if creds.source == "sts":
            location = self.namespace_location(namespace)
            return f"{location}/{settings.ingest_prefix}/{user}-{run}/{table}/"
        bucket = settings.ingest_bucket or split_url(self.namespace_location(namespace))[0]
        return f"s3://{bucket}/{settings.ingest_prefix}/{user}/{run}/{table}/"

    def _remove_staging(self, store: ObjectStore, staging: str) -> None:
        """Remove this run's staging folder — files and folder markers — and the folders
        above it that are left empty, up to the staging area's root ``_ingestion/``
        (kept while another run still stages there)."""
        prefix = f"/{self._catalog.settings.ingest_prefix}/"
        root = staging[: staging.index(prefix) + len(prefix)] if prefix in staging else staging
        run_folder = staging.rstrip("/").rsplit("/", 1)[0]  # <…>/_ingestion/<run> (or <user>/<run>)
        store.remove_folder(run_folder, up_to=root)

    def _run_iceberg(self, plan: _Plan) -> PolarisIngestOutcome:
        catalog, engine = self._catalog, self._catalog.engine
        target = catalog.path_of([*plan.namespace, plan.table])
        creds = self._credentials()
        store = self._store(creds)
        staging = self._staging_url(plan.namespace, plan.table, creds)
        self._progress(f"uploading {len(plan.specs)} file(s) to {staging}")
        urls: list[str] = []
        try:
            urls = self._upload(store, staging, plan.specs)
            engine.add_s3_secret(
                _STAGING_SECRET,
                staging,
                key_id=creds.access_key,
                secret=creds.secret_key,
                session_token=creds.session_token,
            )
            source = reader_sql(self.data_format, urls, self.options)
            select = catalog.iceberg_select_from(source)
            counted = engine.fetch_all(f'SELECT COUNT(*) AS "row_count" FROM {source}')
            rows = int(counted[0]["row_count"]) if counted else None
            table_sql = engine.table_ref(plan.namespace, plan.table)
            self._progress(f"loading into {target}")
            if plan.existing == "table" and self.conflict_mode == "append":
                engine.execute(f"INSERT INTO {table_sql} BY NAME {select}")
                action = "appended"
            else:
                if plan.existing is not None:  # replace
                    catalog._drop(plan.namespace, plan.table, plan.existing)  # type: ignore[arg-type]  # noqa: SLF001
                    if plan.existing == "parquet":
                        self._notes.append(
                            "the read-only Parquet table it replaced was unregistered; its files "
                            "stay in the bucket"
                        )
                engine.execute(f"CREATE TABLE {table_sql} AS {select}")
                action = "replaced" if plan.existing is not None else "created"
        except Exception as exc:
            if self.cleanup_on_failure:
                try:
                    self._remove_staging(store, staging)
                except CatalogOperationError as cleanup_error:
                    exc.add_note(f"the staged files could not be removed: {cleanup_error}")
            elif urls:
                exc.add_note(f"the uploaded files are kept at {staging} (cleanup_on_failure=False)")
            raise
        try:
            self._remove_staging(store, staging)
        except CatalogOperationError as exc:
            self._notes.append(f"the staged files at {staging} could not be removed: {exc}")
        return PolarisIngestOutcome(
            table=target,
            table_format="iceberg",
            action=action,
            rows=rows,
            files=len(urls),
            notes=self._notes,
        )

    def _run_parquet(self, plan: _Plan) -> PolarisIngestOutcome:
        catalog, rest = self._catalog, self._catalog.rest
        target = catalog.path_of([*plan.namespace, plan.table])
        location = f"{self.namespace_location(plan.namespace)}/{plan.table}/"
        folder_url = f"{location}{self.sub_path}/" if self.sub_path else location
        creds = self._credentials()
        store = self._store(creds)
        registered = plan.existing == "parquet"
        # A new read-only table is everything under its location: files already there
        # (e.g. an earlier table dropped without purging its files) would become rows.
        strays = [] if registered else store.list(location)
        if strays and self.conflict_mode != "replace":
            raise CatalogOperationError(
                f"{location} already holds {len(strays)} file(s) that belong to no table "
                f"(e.g. {strays[0].url}) — they would become part of it: pass "
                "conflict_mode='replace' to remove them first, or pick another table_name"
            )
        present = store.list(folder_url)
        if present and self.conflict_mode == "fail":
            raise CatalogOperationError(
                f"{folder_url} already holds {len(present)} file(s) — pass conflict_mode="
                "'append' or 'replace'"
            )
        names = {plain_key(spec.rel_path) for spec in plan.specs}
        clashes = [f.url for f in present if f.url[len(folder_url) :] in names]
        if clashes and self.conflict_mode == "append":
            raise CatalogOperationError(
                f"{len(clashes)} file(s) of the same name are already there (e.g. {clashes[0]}) — "
                "pass conflict_mode='replace' to replace them"
            )
        if self.conflict_mode == "replace" and (plan.existing is not None or present):
            action = "replaced"
        elif plan.existing == "parquet":
            action = "appended"  # more files, or a new sub-folder, in the same table
        else:
            action = "created"
        if plan.existing == "table" and self.conflict_mode == "replace":
            catalog._drop(plan.namespace, plan.table, "table")  # noqa: SLF001 — same package
        if self.conflict_mode == "replace" and (present or strays):
            store.delete(sorted({f.url for f in [*present, *strays]}))
        created_registration = False
        if not registered:
            # Registered first: Polaris checks the caller may write here before
            # anything is uploaded.
            rest.create_generic(
                plan.namespace,
                plan.table,
                fmt=PARQUET_FORMAT,
                base_location=location,
                properties={"created_with": "eea_datalakehouse", "read_only": "true"},
            )
            created_registration = True
        self._progress(f"uploading {len(plan.specs)} file(s) to {folder_url}")
        try:
            urls = self._upload(store, folder_url, plan.specs)
        except Exception:
            if created_registration:
                rest.drop_generic(plan.namespace, plan.table)
            raise
        rows = sum(
            pq.ParquetFile(self.folder / spec.rel_path).metadata.num_rows for spec in plan.specs
        )
        return PolarisIngestOutcome(
            table=target,
            table_format="parquet",
            action=action,
            rows=rows,
            files=len(urls),
            location=location,
            notes=self._notes,
        )

    # -- diagnose ------------------------------------------------------------------------

    def diagnose(self) -> bool:
        """Check this ingest without uploading anything; one printed line per check.
        True when every check that ran passed."""
        ok = True

        def report(passed: bool | None, name: str, detail: str) -> None:
            nonlocal ok
            mark = {True: "✓", False: "✗", None: "–"}[passed]
            ok = ok and passed is not False
            print(f"{mark} {name}: {detail}", flush=True)

        token = self._token_provider()
        report(
            True if token else None,
            "sign-in",
            f"Keycloak user {token_username(token)!r}"
            if token
            else "no KEYCLOAK_ACCESS_TOKEN — Polaris client credentials will be used",
        )
        try:
            plan = self.plan()
        except CatalogOperationError as exc:
            report(False, "plan", str(exc))
            return ok
        size = sum(spec.size for spec in plan.specs)
        report(True, "files", f"{len(plan.specs)} {self.data_format} file(s), {size} bytes")
        report(
            True,
            "target",
            f"{self._catalog.path_of([*plan.namespace, plan.table])} "
            + (f"(exists as {plan.existing}; {self.conflict_mode})" if plan.existing else "(new)"),
        )
        try:
            creds = self._credentials()
            store = self._store(creds)
            where = (
                self._staging_url(plan.namespace, plan.table, creds)
                if self.table_format == "iceberg"
                else f"{self.namespace_location(plan.namespace)}/{plan.table}/"
            )
            if not store.bucket_exists(where):
                report(
                    False,
                    "storage",
                    f"the bucket of {where} does not exist (POLARIS_CATALOG_S3_BUCKET?)",
                )
            else:
                store.list(where)
                report(True, "storage", f"{where} reachable ({creds.source} keys)")
        except (CatalogOperationError, CatalogAuthError) as exc:
            report(False, "storage", str(exc))
        return ok


# -- promote ------------------------------------------------------------------------------


def promote(
    catalog: PolarisCatalog,
    path: str,
    *,
    store: Callable[[S3Credentials], ObjectStore] | None = None,
    token_provider: Callable[[], str | None] = user_token,
) -> PolarisIngestOutcome:
    """Turn the read-only Parquet table at `path` into an Iceberg table of the same
    name, in place: its rows are loaded into Iceberg, then its original files are
    removed. Its wiki is kept (its tags live on the namespace and stay)."""
    namespace, name = catalog._split(path)  # noqa: SLF001 — same package
    kind = catalog._entry_type(namespace, name)  # noqa: SLF001
    if kind is None:
        raise CatalogOperationError(f"{path!r} does not exist")
    if kind != "parquet":
        what = "an Iceberg table already" if kind == "table" else "a view"
        raise CatalogOperationError(
            f"{path!r} is {what} — only a read-only Parquet table is promoted"
        )
    entry = catalog.rest.load_generic(namespace, name)
    location = str(entry.get("base-location") or "")
    if not location:
        raise CatalogOperationError(f"{path!r} has no storage location")
    location = location.rstrip("/") + "/"
    creds = s3_credentials(catalog.settings, token_provider=token_provider)
    objects = (store or (lambda c: ObjectStore(catalog.settings, c)))(creds)
    files = objects.list(location)
    parquet = [f.url for f in files if f.url.lower().endswith(".parquet")]
    others = [f.url for f in files if not f.url.lower().endswith(".parquet")]
    if not parquet:
        raise CatalogOperationError(f"{location} holds no Parquet files")
    if others:
        raise CatalogOperationError(
            f"{location} also holds {len(others)} other file(s) (e.g. {others[0]}) — "
            "move them first"
        )
    engine = catalog.engine
    engine.add_s3_secret(
        _STAGING_SECRET,
        location,
        key_id=creds.access_key,
        secret=creds.secret_key,
        session_token=creds.session_token,
    )
    source = reader_sql("parquet", parquet)
    select = catalog.iceberg_select_from(source)
    counted = engine.fetch_all(f'SELECT COUNT(*) AS "row_count" FROM {source}')
    rows = int(counted[0]["row_count"]) if counted else None
    properties = dict(entry.get("properties") or {})
    catalog.rest.drop_generic(namespace, name)
    try:
        engine.execute(f"CREATE TABLE {engine.table_ref(namespace, name)} AS {select}")
    except Exception:
        catalog.rest.create_generic(
            namespace,
            name,
            fmt=PARQUET_FORMAT,
            base_location=entry.get("base-location"),
            doc=entry.get("doc"),
            properties=properties,
        )
        raise
    notes: list[str] = []
    if properties.get(WIKI_PROPERTY):
        catalog.rest.update_table_properties(
            namespace, name, {WIKI_PROPERTY: properties[WIKI_PROPERTY]}
        )
    try:
        objects.delete(parquet)
    except CatalogOperationError as exc:
        notes.append(f"the original files at {location} could not all be removed: {exc}")
    if creds.note:
        notes.append(f"read with the shared storage key — {creds.note}")
    return PolarisIngestOutcome(
        table=path,
        table_format="iceberg",
        action="promoted",
        rows=rows,
        files=len(parquet),
        notes=notes,
    )


__all__ = [
    "CONFLICT_MODES",
    "TABLE_FORMATS",
    "PolarisIngest",
    "PolarisIngestOutcome",
    "TableFormat",
    "default_table_name",
    "plain_key",
    "promote",
    "reader_sql",
    "to_eea_identifier",
]
