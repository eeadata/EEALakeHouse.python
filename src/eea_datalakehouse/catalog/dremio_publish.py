"""Dremio's `publish`: copy a dataflow's ``#public`` views to the public S3 source.

Each view becomes a Parquet table at ``PUBLIC_ROOT.<the view's full catalog
path>`` — see `CatalogSession.publish` for the behaviour, and `Catalog.
publish_dataflow` for the entry point. Moved out of ``session.py`` unchanged
when the session stopped talking to Dremio directly (see ``backend.py``).
"""

from __future__ import annotations

from . import operations
from .backend import Partitions
from .errors import CatalogAuthError, CatalogOperationError, EngineStartingError
from .layout import NOT_PUBLISHED, PUBLIC_TAG
from .rest import CatalogRestClient
from .sql import SqlExecutor

# Where publish copies them: PUBLIC_ROOT.<the view's full catalog path>, so
# catalog.a.b.c.v lands at "public_s3"."dh-prod-data-public"."catalog"."a"."b"."c"."v".
PUBLIC_ROOT = "public_s3.dh-prod-data-public"

# Where publish keeps a copy of each table it replaces until the publish is done:
# a sibling of the Area's own folder in the bucket.
BACKUP_SUFFIX = "__publish_backup"


def _quote(path: str) -> str:
    return operations._quote_path(path)  # noqa: SLF001 — same-package internal


def _quote_name(column: str) -> str:
    """A column name as a quoted SQL identifier."""
    return '"' + column.replace('"', '""') + '"'


def _published_rows(executor: SqlExecutor, table: str, *, idempotency_key: str) -> int:
    """``COUNT(*)`` of a table `publish` just created — proof Dremio can read it."""
    try:
        rows = executor.fetch_all(
            f'SELECT COUNT(*) AS "row_count" FROM {_quote(table)}',
            idempotency_key=idempotency_key,
        )
        return int(rows[0]["row_count"])
    except (EngineStartingError, CatalogAuthError):
        raise
    except Exception as exc:
        raise CatalogOperationError(f"{table!r} was not created successfully: {exc}") from exc


def _view_columns(executor: SqlExecutor, view: str, *, idempotency_key: str) -> list[str]:
    """The column names of `view`, in order, from ``INFORMATION_SCHEMA."COLUMNS"``."""
    schema, _, leaf = view.rpartition(".")
    quote = operations._quote_literal  # noqa: SLF001 — same-package internal
    rows = executor.fetch_all(
        'SELECT "COLUMN_NAME" FROM INFORMATION_SCHEMA."COLUMNS" '
        f'WHERE "TABLE_SCHEMA" = {quote(schema)} AND "TABLE_NAME" = {quote(leaf)} '
        'ORDER BY "ORDINAL_POSITION"',
        idempotency_key=idempotency_key,
    )
    return [str(row["COLUMN_NAME"]) for row in rows]


def plan_publish(
    executor: SqlExecutor,
    rest: CatalogRestClient,
    area: str,
    target_root: str,
    overwrite: bool,
    partitions: Partitions,
    key: str,
    notes: list[str],
) -> list[tuple[str, str, bool, tuple[str, ...]]]:
    """``(view, target, target_exists, partition columns)`` for every
    `PUBLIC_TAG` view under `area` outside its draft, versions and reference
    folders — see `CatalogSession.publish`. Checks every target and every
    partition field first, so nothing is copied when one is refused."""
    internal = tuple(f"{area}.{folder}." for folder in NOT_PUBLISHED)
    plan: list[tuple[str, str, bool, tuple[str, ...]]] = []
    problems: list[str] = []
    for number, (path, kind) in enumerate(rest.list_dataset_kinds(area.split(".")), start=1):
        if kind != "VIEW" or path.startswith(internal):
            continue
        if PUBLIC_TAG not in rest.get_tags(path):
            notes.append(f"skipped {path!r}: no {PUBLIC_TAG} tag")
            continue
        relative = path[len(area) + 1 :]
        target = f"{target_root}.{relative}"
        existed = operations._entry_exists(  # noqa: SLF001
            executor, target, idempotency_key=f"{key}-check-{number}"
        )
        if existed and not overwrite:
            problems.append(f"{target!r} already exists — pass overwrite=True")
        fields = partitions.get(relative, ()) if isinstance(partitions, dict) else partitions
        columns: tuple[str, ...] = ()
        if fields:
            # Dremio matches column names ignoring case; use the view's own spelling.
            known = {
                name.lower(): name
                for name in _view_columns(executor, path, idempotency_key=f"{key}-columns-{number}")
            }
            missing = [field for field in fields if field.lower() not in known]
            if missing:
                problems.append(
                    f"{path!r} has no field(s) {', '.join(missing)} to partition by "
                    f"(its fields: {', '.join(known.values()) or 'none'})"
                )
            columns = tuple(known.get(field.lower(), field) for field in fields)
        plan.append((path, target, existed, columns))
    if isinstance(partitions, dict):
        published = {view[len(area) + 1 :] for view, *_ in plan}
        unknown = sorted(set(partitions) - published)
        if unknown:
            problems.append(
                "partition_by names view(s) that are not published: "
                + ", ".join(repr(view) for view in unknown)
            )
    if problems:
        raise CatalogOperationError("nothing published: " + "; ".join(problems))
    if not plan:
        raise CatalogOperationError(
            f"{area!r} has no views tagged {PUBLIC_TAG!r} — run update_latest_release first"
        )
    return plan


class Publication:
    """One `CatalogSession.publish` run: back up, copy, verify — or roll back.

    `run` first backs up every target that already exists, then publishes each
    view. Any failure drops every table it touched, restores the replaced ones
    from their backups and raises `CatalogOperationError`; the backups are
    dropped at the end either way, unless one could not be restored."""

    def __init__(self, executor: SqlExecutor, backup_root: str, key: str) -> None:
        self._executor = executor
        self._target_root, _, _ = backup_root.partition(BACKUP_SUFFIX)
        self._backup_root = backup_root
        self._key = key
        self._statement = 0
        self.touched: list[str] = []  # targets dropped or created, in order
        self.backups: list[tuple[str, str]] = []  # (target, its backup)
        self.created: list[str] = []  # targets that did not exist before

    def run(self, plan: list[tuple[str, str, bool, tuple[str, ...]]], notes: list[str]) -> None:
        current = "the backups"
        try:
            for _, target, existed, _ in plan:
                if existed:
                    current = f"the backup of {target!r}"
                    backup = self._backup_of(target)
                    self.backups.append((target, backup))
                    self._copy(target, backup, ())
            for view, target, existed, columns in plan:
                current = f"{view!r} to {target!r}"
                self.touched.append(target)
                rows = self._copy(view, target, columns)
                if not existed:
                    self.created.append(target)
                action = "replaced" if existed else "copied"
                by = f", partitioned by {', '.join(columns)}" if columns else ""
                notes.append(f"{action} {target!r} from {view!r} ({rows} rows{by})")
        except Exception as exc:
            kept = self._roll_back()
            restored = len(self.backups) - len(kept)
            outcome = (
                f"rolled back: every table it touched was dropped and {restored} replaced "
                "table(s) restored"
                if not kept
                else "rollback incomplete — restore these by hand from their backups: "
                + "; ".join(f"{target!r} from {backup!r}" for target, backup in kept)
            )
            raise CatalogOperationError(f"publishing {current} failed: {exc}; {outcome}") from exc
        problems = self._drop_backups([backup for _, backup in self.backups])
        notes.extend(f"could not drop backup {problem}" for problem in problems)

    def drop_published(self) -> None:
        """Undo: drop the tables this publish created (only reversible ones)."""
        for table in reversed(self.created):
            self._sql(f"DROP TABLE IF EXISTS {_quote(table)}")

    # -- internals ----------------------------------------------------------

    def _backup_of(self, target: str) -> str:
        return f"{self._backup_root}{target[len(self._target_root) :]}"

    def _sql(self, statement: str) -> None:
        self._statement += 1
        self._executor.execute(statement, idempotency_key=f"{self._key}-{self._statement}")

    def _copy(self, source: str, target: str, columns: tuple[str, ...]) -> int:
        """Drop `target`, create it from `source` as Parquet, refresh it and
        return its row count — raising if any of that fails."""
        self._sql(f"DROP TABLE IF EXISTS {_quote(target)}")
        partition = (
            f"PARTITION BY ({', '.join(_quote_name(c) for c in columns)}) " if columns else ""
        )
        self._sql(
            f"CREATE TABLE {_quote(target)} {partition}"
            f"STORE AS (type => 'parquet') AS SELECT * FROM {_quote(source)}"
        )
        self._sql(f"ALTER TABLE {_quote(target)} REFRESH METADATA AUTO PROMOTION")
        self._statement += 1
        return _published_rows(
            self._executor, target, idempotency_key=f"{self._key}-{self._statement}"
        )

    def _roll_back(self) -> list[tuple[str, str]]:
        """Drop what was touched, restore what was replaced; the
        ``(target, backup)`` pairs that could not be restored (kept)."""
        for table in reversed(self.touched):
            try:
                self._sql(f"DROP TABLE IF EXISTS {_quote(table)}")
            except Exception:  # noqa: BLE001, S112 — restoring below matters more
                continue
        replaced = set(self.touched)
        kept: list[tuple[str, str]] = []
        restored: list[str] = []
        for target, backup in self.backups:
            if target not in replaced:
                restored.append(backup)  # never dropped: only its backup needs removing
                continue
            try:
                self._copy(backup, target, ())
                restored.append(backup)
            except Exception:  # noqa: BLE001 — reported by the caller, backup kept
                kept.append((target, backup))
        self._drop_backups(restored)
        return kept

    def _drop_backups(self, backups: list[str]) -> list[str]:
        """Drop `backups`; a ``'path': error`` for each that failed."""
        problems: list[str] = []
        for backup in backups:
            try:
                self._sql(f"DROP TABLE IF EXISTS {_quote(backup)}")
            except Exception as exc:  # noqa: BLE001 — a leftover backup is reported, not fatal
                problems.append(f"{backup!r}: {exc}")
        return problems
