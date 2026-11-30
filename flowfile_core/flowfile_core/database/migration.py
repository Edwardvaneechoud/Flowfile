"""Database migration orchestration for Flowfile.

Handles three startup scenarios:
1. Fresh install — no databases exist → create schema via Alembic
2. Legacy migration — old ``flowfile.db`` exists → create schema, copy data
3. Normal startup — ``flowfile_catalog.db`` exists → run pending Alembic migrations
"""

from __future__ import annotations

import logging
import sys
import uuid
from collections.abc import Callable
from pathlib import Path
from typing import Any

from alembic import command
from alembic.config import Config
from alembic.runtime.migration import MigrationContext
from alembic.script import ScriptDirectory
from sqlalchemy import inspect, text
from sqlalchemy.engine import Engine, make_url

import shared.storage_config as _storage_config
from flowfile_core.database import backup as _backup
from shared.database import create_catalog_engine, sqlite_database_path

logger = logging.getLogger(__name__)

BATCH_SIZE = 500


def _make_flow_registration_uuid_generator(new_conn) -> Callable[[dict], str]:
    return lambda row: str(uuid.uuid4())


def _make_visualization_uuid_generator(new_conn) -> Callable[[dict], str]:
    return lambda row: str(uuid.uuid4())


def _make_dashboard_uuid_generator(new_conn) -> Callable[[dict], str]:
    return lambda row: str(uuid.uuid4())


def _make_schedule_uuid_generator(new_conn) -> Callable[[dict], str]:
    return lambda row: str(uuid.uuid4())


def _make_flow_run_uuid_generator(new_conn) -> Callable[[dict], str | None]:
    rows = new_conn.execute(text("SELECT id, flow_uuid FROM flow_registrations")).fetchall()
    lookup: dict[int, str] = {row_id: flow_uuid for row_id, flow_uuid in rows}

    def gen(row: dict) -> str | None:
        return lookup.get(row.get("registration_id"))

    return gen


# Per-table generators for new-only columns that need a value at copy time.
# Outer fn receives the new-engine connection (allows pre-fetch); returns a per-row callable.
_NEW_COLUMN_GENERATORS: dict[str, dict[str, Callable[[Any], Callable[[dict], Any]]]] = {
    "flow_registrations": {"flow_uuid": _make_flow_registration_uuid_generator},
    "flow_runs": {"flow_uuid": _make_flow_run_uuid_generator},
    "catalog_visualizations": {"viz_uuid": _make_visualization_uuid_generator},
    "catalog_dashboards": {"dashboard_uuid": _make_dashboard_uuid_generator},
    "flow_schedules": {"schedule_uuid": _make_schedule_uuid_generator},
}


def _get_base_dir() -> Path:
    """Resolve the base directory for alembic files.

    Handles PyInstaller frozen builds where files are extracted to
    ``sys._MEIPASS``.
    """
    if getattr(sys, "frozen", False):
        return Path(sys._MEIPASS) / "flowfile_core"  # type: ignore[attr-defined]
    return Path(__file__).resolve().parent.parent


def _get_alembic_config() -> Config:
    """Build an Alembic Config pointing to our alembic directory and database."""
    base = _get_base_dir()
    cfg = Config(str(base / "alembic.ini"))
    cfg.set_main_option("script_location", str(base / "alembic"))
    cfg.set_main_option("sqlalchemy.url", _storage_config.get_database_url().replace("%", "%%"))
    # The process importing core owns its logging; alembic.ini's logging section is for the alembic CLI.
    cfg.attributes["configure_logger"] = False
    return cfg


def _catalog_db_exists() -> bool:
    """Check the local file or the server catalog's Alembic revision."""
    url = _storage_config.get_database_url()
    if make_url(url).get_backend_name() == "sqlite":
        db_path = sqlite_database_path(url)
        return db_path is not None and db_path.exists()
    engine = create_catalog_engine(url)
    try:
        with engine.connect() as conn:
            return bool(MigrationContext.configure(conn).get_current_heads())
    finally:
        engine.dispose()


def _ensure_known_revision(cfg: Config) -> None:
    """Re-stamp the catalog DB to the local head if it points at an unknown revision.

    A DB stamped at a revision missing from the local migration scripts (e.g.
    after switching back to an older branch) would crash ``command.upgrade``.
    Schema artifacts from the unknown revision are not reverted — only the
    ``alembic_version`` pointer is corrected so startup can proceed.
    """
    engine = create_catalog_engine(cfg.get_main_option("sqlalchemy.url"))
    try:
        if not inspect(engine).has_table("alembic_version"):
            return
        with engine.connect() as conn:
            current = MigrationContext.configure(conn).get_current_revision()
        if current is None:
            return

        script = ScriptDirectory.from_config(cfg)
        try:
            script.get_revision(current)
            return
        except Exception:
            pass

        head = script.get_current_head()
        logger.warning(
            "Catalog DB stamped at unknown revision '%s' (not in local migration "
            "scripts). Rolling back stamp to last known head '%s'. Schema changes "
            "from the unknown revision are NOT reverted; manual cleanup may be "
            "required if columns/tables conflict.",
            current,
            head,
        )
        command.stamp(cfg, head, purge=True)
    finally:
        engine.dispose()


def known_revisions() -> set[str]:
    """Every Alembic revision this build's migration scripts know."""
    script = ScriptDirectory.from_config(_get_alembic_config())
    return {revision.revision for revision in script.walk_revisions()}


def _database_path(cfg: Config) -> Path | None:
    return sqlite_database_path(cfg.get_main_option("sqlalchemy.url"))


def _snapshot_if_migration_pending(cfg: Config) -> Path | None:
    """Snapshot the catalog DB when the upcoming upgrade (or re-stamp) will mutate it."""
    db_path = _database_path(cfg)
    if db_path is None or not db_path.exists():
        return None
    try:
        engine = create_catalog_engine(cfg.get_main_option("sqlalchemy.url"))
        try:
            with engine.connect() as conn:
                current = MigrationContext.configure(conn).get_current_revision()
        finally:
            engine.dispose()
        head = ScriptDirectory.from_config(cfg).get_current_head()
    except Exception:
        logger.warning("Could not determine catalog DB revision; skipping pre-migration snapshot", exc_info=True)
        return None
    if current == head:
        return None
    return _backup.snapshot_database(db_path, current, head)


def run_alembic_upgrade() -> None:
    """Run all pending Alembic migrations up to *head*."""
    cfg = _get_alembic_config()
    snapshot = _snapshot_if_migration_pending(cfg)
    try:
        _ensure_known_revision(cfg)
        command.upgrade(cfg, "head")
    except Exception:
        if snapshot is not None:
            logger.error("Migration failed; pre-migration snapshot available at %s", snapshot)
        raise
    logger.info("Alembic migrations applied successfully")


def _compute_table_order(inspector, tables: set[str]) -> list[str]:
    """Topological sort of *tables* based on foreign-key dependencies.

    Uses Kahn's algorithm.  Self-referential tables and any cycles are
    appended at the end.
    """
    deps: dict[str, set[str]] = {t: set() for t in tables}
    for table_name in tables:
        for fk in inspector.get_foreign_keys(table_name):
            referred = fk["referred_table"]
            if referred in tables and referred != table_name:
                deps[table_name].add(referred)

    ordered: list[str] = []
    no_deps = [t for t in sorted(tables) if not deps[t]]
    while no_deps:
        t = no_deps.pop(0)
        ordered.append(t)
        for other in sorted(deps):
            if other in ordered or other in no_deps:
                continue
            deps[other].discard(t)
            if not deps[other]:
                no_deps.append(other)

    remaining = [t for t in sorted(tables) if t not in ordered]
    ordered.extend(remaining)
    return ordered


def _migrate_table(
    table_name: str,
    old_engine: Engine,
    new_engine: Engine,
    old_inspector,
    new_inspector,
) -> None:
    """Copy rows from *old* table into *new* table with dynamic column mapping.

    * Columns in both schemas are copied.
    * Old-only columns are silently skipped.
    * New-only columns use their schema defaults.
    """
    old_columns = {c["name"] for c in old_inspector.get_columns(table_name)}
    new_columns = {c["name"] for c in new_inspector.get_columns(table_name)}

    common_columns = sorted(old_columns & new_columns)
    if not common_columns:
        logger.warning("Table '%s': no common columns, skipping", table_name)
        return

    skipped_old = old_columns - new_columns
    if skipped_old:
        logger.info("Table '%s': skipping old columns not in new schema: %s", table_name, skipped_old)

    new_only = new_columns - old_columns
    generators_for_table = _NEW_COLUMN_GENERATORS.get(table_name, {})
    injected_cols = sorted(c for c in new_only if c in generators_for_table)
    unhandled_new = new_only - set(injected_cols)
    if unhandled_new:
        logger.info("Table '%s': new columns (will use defaults): %s", table_name, unhandled_new)
    if injected_cols:
        logger.info("Table '%s': new columns (will be generated): %s", table_name, injected_cols)

    col_list = ", ".join(common_columns)

    with old_engine.connect() as old_conn:
        rows = old_conn.execute(text(f"SELECT {col_list} FROM {table_name}")).fetchall()  # noqa: S608

    if not rows:
        logger.info("Table '%s': no rows to migrate", table_name)
        return

    insert_columns = common_columns + injected_cols
    insert_col_list = ", ".join(insert_columns)
    placeholders = ", ".join(f":{c}" for c in insert_columns)
    insert_sql = text(f"INSERT INTO {table_name} ({insert_col_list}) VALUES ({placeholders})")  # noqa: S608

    with new_engine.connect() as new_conn:
        bound_generators = {col: generators_for_table[col](new_conn) for col in injected_cols}
        for i in range(0, len(rows), BATCH_SIZE):
            batch = []
            for row in rows[i : i + BATCH_SIZE]:
                row_dict = dict(zip(common_columns, row, strict=False))
                for col, gen in bound_generators.items():
                    row_dict[col] = gen(row_dict)
                batch.append(row_dict)
            new_conn.execute(insert_sql, batch)
        new_conn.commit()

    logger.info("Table '%s': migrated %d rows", table_name, len(rows))


def migrate_data_from_legacy_db() -> None:
    """Copy all data from the old ``flowfile.db`` into ``flowfile_catalog.db``.

    Uses dynamic column mapping so schema differences are handled
    gracefully.  The old database is **never modified**.
    """
    if make_url(_storage_config.get_database_url()).get_backend_name() != "sqlite":
        return
    legacy_path = _storage_config.get_legacy_database_path()
    if legacy_path is None:
        logger.info("No legacy database found, skipping data migration")
        return

    new_url = _storage_config.get_database_url()
    old_url = f"sqlite:///{legacy_path}"

    old_engine = create_catalog_engine(old_url)
    new_engine = create_catalog_engine(new_url)

    try:
        old_inspector = inspect(old_engine)
        new_inspector = inspect(new_engine)

        old_tables = set(old_inspector.get_table_names())
        new_tables = set(new_inspector.get_table_names())

        tables_to_migrate = old_tables & new_tables
        tables_to_migrate.discard("alembic_version")

        migration_order = _compute_table_order(new_inspector, tables_to_migrate)

        logger.info("Migrating data from %s to new catalog database", legacy_path)
        logger.info("Tables to migrate: %s", migration_order)

        with new_engine.connect() as conn:
            conn.execute(text("PRAGMA foreign_keys = OFF"))
            conn.commit()

        for table_name in migration_order:
            try:
                _migrate_table(table_name, old_engine, new_engine, old_inspector, new_inspector)
            except Exception:
                logger.exception(
                    "WARNING: Failed to migrate table '%s'. "
                    "Data for this table was NOT copied. "
                    "You may need to re-enter this data manually.",
                    table_name,
                )

        with new_engine.connect() as conn:
            conn.execute(text("PRAGMA foreign_keys = ON"))
            conn.commit()

        logger.info("Data migration completed")
    finally:
        old_engine.dispose()
        new_engine.dispose()


def run_startup_migration() -> None:
    """Determine the startup scenario and act accordingly.

    Called once during application startup, before the FastAPI app serves
    requests.

    Scenarios:
    1. ``flowfile_catalog.db`` exists → run pending Alembic migrations
    2. ``flowfile.db`` exists (legacy) → create schema, copy data
    3. Neither exists (fresh install) → create schema from scratch

    In the process that serves core, a restore staged from the Backups page is put
    in place first, so the scenarios below (and the pre-migration snapshot) see the
    restored database.
    """
    restore_target = sqlite_database_path(_storage_config.get_database_url())
    if restore_target is not None and _backup.applies_staged_restore_at_startup():
        _backup.apply_pending_restore(restore_target)

    catalog_exists = _catalog_db_exists()
    legacy_path = (
        _storage_config.get_legacy_database_path()
        if make_url(_storage_config.get_database_url()).get_backend_name() == "sqlite"
        else None
    )

    if catalog_exists:
        logger.info("Existing catalog database detected, checking for pending migrations")
        run_alembic_upgrade()

    elif legacy_path is not None:
        logger.info(
            "Legacy database found at %s. Creating new catalog database and migrating data.",
            legacy_path,
        )
        run_alembic_upgrade()
        migrate_data_from_legacy_db()

    else:
        logger.info("Fresh installation detected, creating database schema")
        run_alembic_upgrade()
