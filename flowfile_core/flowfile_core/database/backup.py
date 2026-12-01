"""Snapshots of the SQLite catalog database.

Taken automatically when pending Alembic migrations (or an unknown-revision
re-stamp) are about to mutate an existing database, and on demand via
:func:`create_snapshot` (the Backups tab, and before a desktop update).
Best-effort by design: failures are logged, never raised, so a backup
problem can never block startup.

A restore is staged while the app runs (:func:`stage_restore` copies the chosen
snapshot aside) and applied by the next startup of the process that serves core,
before anything connects (:func:`apply_pending_restore`), so no live connection or
in-memory id ever sees the swap and an older snapshot is migrated by the normal
startup path. The ``pre-restore`` snapshot is taken at that moment, just before the
copy, so it holds everything written up to the restore.
"""

from __future__ import annotations

import json
import logging
import os
import re
import sqlite3
import threading
import time
import uuid
from datetime import UTC, datetime
from pathlib import Path
from typing import Literal

logger = logging.getLogger(__name__)

BACKUP_DIR_NAME = "db_backups"
DEFAULT_KEEP = 10
# sqlite's backup() retries SQLITE_BUSY forever; a peer holding an exclusive
# lock would otherwise hang startup. The deadline aborts via the progress hook.
_BACKUP_TIMEOUT_SECONDS = 30.0
_STAMP_FORMAT = "%Y%m%dT%H%M%SZ"


def keep_count() -> int:
    raw = os.environ.get("FLOWFILE_DB_BACKUP_KEEP")
    if not raw:
        return DEFAULT_KEEP
    try:
        return int(raw)
    except ValueError:
        logger.warning("Invalid FLOWFILE_DB_BACKUP_KEEP=%r; using default %d", raw, DEFAULT_KEEP)
        return DEFAULT_KEEP


def _safe_revision(revision: str | None) -> str:
    return re.sub(r"[^A-Za-z0-9_.-]", "_", revision) if revision else "none"


def _snapshot_target(backup_dir: Path, db_path: Path, tag: str) -> Path:
    stamp = datetime.now(UTC).strftime(_STAMP_FORMAT)
    base = f"{db_path.stem}.{tag}.{stamp}"
    target = backup_dir / f"{base}{db_path.suffix}"
    counter = 1
    while target.exists():
        target = backup_dir / f"{base}-{counter}{db_path.suffix}"
        counter += 1
    return target


def _newest_first(paths: list[Path]) -> list[Path]:
    return sorted(paths, key=lambda p: (p.stat().st_mtime, p.name), reverse=True)


def _kept_by_restore(backup_dir: Path, candidates: list[Path]) -> set[Path]:
    """Snapshots a prune leaves alone: the one a staged restore names, and the newest ``pre-restore``
    one (the undo point of the last restore) until a later restore replaces it."""
    kept: set[Path] = set()
    staged = (_read_json(backup_dir / RESTORE_PENDING_INFO) or {}).get("file_name")
    if isinstance(staged, str):
        kept.update(p for p in candidates if p.name == staged)
    pre_restores = _newest_first([p for p in candidates if ".pre-restore." in p.name])
    if pre_restores:
        kept.add(pre_restores[0])
    return kept


def _prune(backup_dir: Path, stem: str, suffix: str, keep: int, protect: Path | None = None) -> None:
    candidates = [
        p for p in backup_dir.iterdir() if p.is_file() and p.name.startswith(f"{stem}.") and p.name.endswith(suffix)
    ]
    # the just-written snapshot always survives and fills one keep slot, even
    # when an mtime tie would sort it below an older file
    kept = _kept_by_restore(backup_dir, candidates)
    if protect is not None:
        kept.add(protect)
    protected = sum(1 for p in candidates if p in kept)
    others = _newest_first([p for p in candidates if p not in kept])
    for old in others[max(keep - protected, 0) :]:
        try:
            old.unlink()
            logger.info("Pruned old catalog DB snapshot %s", old.name)
        except OSError:
            logger.warning("Could not prune old catalog DB snapshot %s", old, exc_info=True)


def _deadline_progress(deadline: float):
    def progress(status: int, remaining: int, total: int) -> None:
        if time.monotonic() > deadline:
            raise sqlite3.OperationalError("catalog DB snapshot timed out (database busy)")

    return progress


def _write_snapshot(db_path: Path, tag: str) -> Path | None:
    keep = keep_count()
    if keep <= 0:
        logger.info("Catalog DB snapshots disabled (FLOWFILE_DB_BACKUP_KEEP=%d)", keep)
        return None

    target: Path | None = None
    try:
        backup_dir = db_path.parent / BACKUP_DIR_NAME
        backup_dir.mkdir(parents=True, exist_ok=True)
        target = _snapshot_target(backup_dir, db_path, _safe_revision(tag))
        # sqlite's backup API is safe against concurrent writers (worker/scheduler
        # share this DB), unlike a plain file copy of db+WAL.
        source = sqlite3.connect(db_path, timeout=1.0)
        try:
            dest = sqlite3.connect(target)
            try:
                source.backup(dest, pages=64, progress=_deadline_progress(time.monotonic() + _BACKUP_TIMEOUT_SECONDS))
            finally:
                dest.close()
        finally:
            source.close()
    except Exception:
        logger.exception("Could not snapshot catalog DB; continuing without one")
        if target is not None:
            try:
                target.unlink(missing_ok=True)
            except OSError:
                pass
        return None

    try:
        _prune(backup_dir, db_path.stem, db_path.suffix, keep, protect=target)
    except Exception:
        logger.warning("Catalog DB snapshot pruning failed", exc_info=True)

    logger.info("Catalog DB snapshot written to %s", target)
    return target


def snapshot_database(db_path: Path, from_revision: str | None, to_revision: str | None) -> Path | None:
    """Snapshot *db_path* into its sibling ``db_backups/`` directory before a migration.

    Returns the snapshot path, or ``None`` when disabled or on failure.
    """
    return _write_snapshot(db_path, f"{_safe_revision(from_revision)}-to-{_safe_revision(to_revision)}")


def create_snapshot(db_path: Path, reason: Literal["manual", "pre_update", "pre_apply", "pre_restore"]) -> Path | None:
    """Snapshot *db_path* on demand. Same retention and best-effort contract as a migration snapshot.

    ``pre_apply`` is taken before a project restore or reload rebuilds and prunes the catalog,
    ``pre_restore`` just before a staged snapshot restore is applied."""
    # literal tags, not a transform of the request value: the file name never derives from user input
    tag = {"pre_update": "pre-update", "pre_apply": "pre-apply", "pre_restore": "pre-restore"}.get(reason, "manual")
    return _write_snapshot(db_path, tag)


def _name_pattern(stem: str, suffix: str) -> re.Pattern[str]:
    return re.compile(
        rf"^{re.escape(stem)}\.(?P<tag>.+)\.(?P<stamp>\d{{8}}T\d{{6}}Z)(?:-(?P<counter>\d+))?{re.escape(suffix)}$"
    )


def _parse_tag(tag: str) -> tuple[str, str | None, str | None] | None:
    if tag == "pre-update":
        return "pre_update", None, None
    if tag == "pre-apply":
        return "pre_apply", None, None
    if tag == "pre-restore":
        return "pre_restore", None, None
    if tag == "manual":
        return "manual", None, None
    revisions = re.fullmatch(r"(.+)-to-(.+)", tag)
    if revisions is None:
        return None
    return "migration", revisions.group(1), revisions.group(2)


def _created_at(stamp: str, mtime: float) -> str:
    try:
        return datetime.strptime(stamp, _STAMP_FORMAT).replace(tzinfo=UTC).isoformat()
    except ValueError:
        return datetime.fromtimestamp(mtime, UTC).isoformat()


def _app_version(path: Path) -> str | None:
    try:
        # read-only URI so listing can never write into a snapshot (Windows-safe)
        connection = sqlite3.connect(f"{path.as_uri()}?mode=ro", uri=True)
        try:
            row = connection.execute("SELECT app_version FROM db_info LIMIT 1").fetchone()
        finally:
            connection.close()
    except Exception:
        return None
    return row[0] if row else None


def list_snapshots(db_path: Path) -> list[dict]:
    """Describe the snapshots of *db_path* in its ``db_backups/`` directory, newest first.

    Keys: ``file_name``, ``path``, ``size_bytes``, ``created_at``, ``kind``,
    ``from_revision``, ``to_revision``, ``app_version``. Files this module did
    not write are skipped; a missing directory yields an empty list.
    """
    backup_dir = db_path.parent / BACKUP_DIR_NAME
    if not backup_dir.is_dir():
        return []

    pattern = _name_pattern(db_path.stem, db_path.suffix)
    snapshots: list[dict] = []
    for path in backup_dir.iterdir():
        if not path.is_file():
            continue
        match = pattern.match(path.name)
        if match is None:
            continue
        parsed = _parse_tag(match.group("tag"))
        if parsed is None:
            continue
        kind, from_revision, to_revision = parsed
        try:
            stat = path.stat()
        except OSError:
            continue  # pruned between iterdir() and stat()
        snapshots.append(
            {
                "file_name": path.name,
                "path": str(path),
                "size_bytes": stat.st_size,
                "created_at": _created_at(match.group("stamp"), stat.st_mtime),
                "kind": kind,
                "from_revision": from_revision,
                "to_revision": to_revision,
                "app_version": _app_version(path),
                "_counter": int(match.group("counter") or 0),
            }
        )

    # same-second snapshots carry a collision counter that plain name order would invert
    snapshots.sort(key=lambda s: (s["created_at"], s["_counter"], s["file_name"]), reverse=True)
    for snapshot in snapshots:
        del snapshot["_counter"]
    return snapshots


RESTORE_PENDING_DB = "restore_pending.db"
RESTORE_PENDING_INFO = "restore_pending.json"
RESTORE_APPLYING_DB = "restore_applying.db"
RESTORE_RESULT = "restore_result.json"

_apply_at_startup = False
_restore_lock = threading.Lock()


def apply_staged_restore_at_startup() -> None:
    """Let this process's startup migration apply a staged restore.

    Only the process that serves core calls it (``flowfile_core/__init__.py``): a headless run child, a worker
    child or a script importing ``flowfile`` would otherwise swap the database under a core that keeps running.
    """
    global _apply_at_startup
    _apply_at_startup = True


def applies_staged_restore_at_startup() -> bool:
    return _apply_at_startup


class RestoreRefused(Exception):
    """A snapshot that cannot be staged for a restore; ``code`` is the route's ``error_code``."""

    def __init__(self, code: str, message: str) -> None:
        super().__init__(message)
        self.code = code
        self.message = message


def _read_json(path: Path) -> dict | None:
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    return data if isinstance(data, dict) else None


def _write_json(path: Path, data: dict) -> None:
    tmp = path.with_name(f"{path.name}.tmp")
    tmp.write_text(json.dumps(data), encoding="utf-8")
    os.replace(tmp, path)


def _remove(path: Path) -> None:
    try:
        path.unlink(missing_ok=True)
    except OSError:
        logger.warning("Could not remove %s", path, exc_info=True)


def _remove_database(path: Path) -> None:
    """Remove a database file and the ``-wal``/``-shm`` files opening it may have left."""
    for target in (path, path.with_name(f"{path.name}-wal"), path.with_name(f"{path.name}-shm")):
        _remove(target)


def _read_only(path: Path) -> sqlite3.Connection:
    return sqlite3.connect(f"{path.as_uri()}?mode=ro", uri=True)


def _is_lock_error(exc: sqlite3.Error) -> bool:
    code = getattr(exc, "sqlite_errorcode", None)
    return code is not None and code & 0xFF in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED)


def running_flow_runs(db_path: Path) -> int | None:
    """How many spawned flow runs in *db_path* are unfinished with a live process.

    Such a run outlives a core restart and keeps writing to the database, so a restore waits for it.
    ``None`` when the database is locked, which before core connects means something else is writing to it;
    any other read error counts as no runs, so a damaged database can still be restored over.
    """
    try:
        connection = _read_only(db_path)
        try:
            from shared.run_completion import REAPABLE_RUN_TYPES

            placeholders = ", ".join("?" for _ in REAPABLE_RUN_TYPES)
            pids = connection.execute(
                "SELECT pid FROM flow_runs WHERE ended_at IS NULL AND pid IS NOT NULL "
                f"AND run_type IN ({placeholders})",
                REAPABLE_RUN_TYPES,
            ).fetchall()
        finally:
            connection.close()
    except sqlite3.Error as exc:
        return None if _is_lock_error(exc) else 0
    if not pids:
        return 0
    from shared.run_completion import _pid_is_alive

    return sum(1 for (pid,) in pids if _pid_is_alive(pid))


def _snapshot_revision(path: Path) -> str | None:
    connection = _read_only(path)
    try:
        if connection.execute("PRAGMA quick_check").fetchone() != ("ok",):
            raise RestoreRefused("SNAPSHOT_UNREADABLE", "This snapshot is damaged and cannot be restored.")
        has_version = connection.execute(
            "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'alembic_version'"
        ).fetchone()
        if not has_version:
            return None
        row = connection.execute("SELECT version_num FROM alembic_version LIMIT 1").fetchone()
    finally:
        connection.close()
    return row[0] if row else None


def _copy_database(source: Path, target: Path) -> None:
    src = _read_only(source)
    try:
        dest = sqlite3.connect(target, timeout=5.0)
        try:
            src.backup(dest, pages=64, progress=_deadline_progress(time.monotonic() + _BACKUP_TIMEOUT_SECONDS))
        finally:
            dest.close()
    finally:
        src.close()


def _refuse_while_runs(db_path: Path) -> None:
    # a lock here is core's own connection; the check at apply time is the one that guards the swap
    running = running_flow_runs(db_path) or 0
    if running == 1:
        raise RestoreRefused(
            "RUNS_IN_PROGRESS", "A flow run is still running. Wait for it to finish or cancel it, then restore."
        )
    if running > 1:
        raise RestoreRefused(
            "RUNS_IN_PROGRESS",
            f"{running} flow runs are still running. Wait for them to finish or cancel them, then restore.",
        )


def stage_restore(db_path: Path, file_name: str, known_revisions: set[str]) -> dict:
    """Check snapshot *file_name* and stage it to replace *db_path* at the next startup.

    The snapshot is copied aside, so the restore does not depend on it surviving pruning, and it is also kept
    from pruning while staged. The ``pre-restore`` snapshot of the current database is taken when the restore is
    applied (:func:`apply_pending_restore`). Refused while a spawned flow run is still running.
    Raises :class:`RestoreRefused`.
    """
    backup_dir = db_path.parent / BACKUP_DIR_NAME
    if not any(s["file_name"] == file_name for s in list_snapshots(db_path)):
        raise RestoreRefused("SNAPSHOT_NOT_FOUND", "That snapshot no longer exists.")
    snapshot = backup_dir / file_name
    _refuse_while_runs(db_path)

    try:
        revision = _snapshot_revision(snapshot)
    except RestoreRefused:
        raise
    except Exception as exc:
        raise RestoreRefused("SNAPSHOT_UNREADABLE", "This snapshot could not be read.") from exc
    if revision is None:
        raise RestoreRefused("NOT_A_CATALOG", "This file is not a Flowfile catalog database.")
    if revision not in known_revisions:
        raise RestoreRefused(
            "NEWER_SNAPSHOT", "This snapshot was made by a newer version of Flowfile. Update Flowfile to restore it."
        )

    pending = backup_dir / RESTORE_PENDING_DB
    info_path = backup_dir / RESTORE_PENDING_INFO
    info = {"file_name": file_name, "staged_at": datetime.now(UTC).isoformat()}
    with _restore_lock:
        staging = backup_dir / f"{RESTORE_PENDING_DB}.{uuid.uuid4().hex}.tmp"
        try:
            _copy_database(snapshot, staging)
            _write_json(info_path, info)
            # the pending file appearing is what stages the restore, so it goes in place last
            os.replace(staging, pending)
        except Exception as exc:
            logger.exception("Could not stage catalog DB restore from %s", file_name)
            _remove_database(staging)
            _remove_database(pending)
            _remove(info_path)
            raise RestoreRefused("RESTORE_FAILED", "Could not prepare the restore, so nothing is staged.") from exc
        _remove(backup_dir / RESTORE_RESULT)
    logger.info("Catalog DB restore from %s staged; applied at the next startup", file_name)
    return info


def pending_restore(db_path: Path) -> dict | None:
    """The staged restore, or ``None``. Keys: ``file_name``, ``staged_at``."""
    backup_dir = db_path.parent / BACKUP_DIR_NAME
    if not (backup_dir / RESTORE_PENDING_DB).is_file():
        return None
    info = _read_json(backup_dir / RESTORE_PENDING_INFO) or {}
    return {"file_name": info.get("file_name"), "staged_at": info.get("staged_at")}


def cancel_restore(db_path: Path) -> bool:
    """Drop a staged restore. Returns whether one was staged."""
    backup_dir = db_path.parent / BACKUP_DIR_NAME
    pending = backup_dir / RESTORE_PENDING_DB
    with _restore_lock:
        was_pending = pending.is_file()
        _remove_database(pending)
        _remove(backup_dir / RESTORE_PENDING_INFO)
        _remove(backup_dir / RESTORE_RESULT)
    return was_pending


def last_restore(db_path: Path) -> dict | None:
    """The outcome of the last applied restore.

    Keys: ``file_name``, ``applied_at``, ``ok``, ``error``, ``pre_restore`` (the snapshot taken just before it).
    Cleared when another restore is staged or cancelled.
    """
    result = _read_json(db_path.parent / BACKUP_DIR_NAME / RESTORE_RESULT)
    if result is None:
        return None
    return {
        "file_name": result.get("file_name"),
        "applied_at": result.get("applied_at"),
        "ok": bool(result.get("ok")),
        "error": result.get("error"),
        "pre_restore": result.get("pre_restore"),
    }


def apply_pending_restore(db_path: Path) -> None:
    """Put a staged snapshot in place of *db_path*. Call at startup, before anything connects.

    Waits (stays staged) while a spawned flow run is still running. Otherwise the staged copy is moved aside
    first, so it is applied at most once, then a ``pre-restore`` snapshot of the current database is taken
    (none ⇒ nothing is restored) and the copy goes through SQLite's backup API into the live file, so a
    leftover WAL is replayed and then overwritten rather than applied over the restored pages. Never raises;
    the outcome is kept for the Backups page.
    """
    backup_dir = db_path.parent / BACKUP_DIR_NAME
    pending = backup_dir / RESTORE_PENDING_DB
    applying = backup_dir / RESTORE_APPLYING_DB
    info_path = backup_dir / RESTORE_PENDING_INFO
    _remove_database(applying)
    if not pending.is_file():
        return
    running = running_flow_runs(db_path)
    if running is None:
        logger.warning("Catalog DB restore waits: the database is locked by another process; it stays staged")
        return
    if running:
        logger.warning("Catalog DB restore waits: %d flow run(s) still running; it stays staged", running)
        return
    try:
        os.replace(pending, applying)
    except OSError:
        logger.exception("Could not take up the staged catalog DB restore; it stays staged")
        return

    info = _read_json(info_path) or {}
    result: dict = {"file_name": info.get("file_name"), "applied_at": datetime.now(UTC).isoformat()}
    try:
        safety = create_snapshot(db_path, "pre_restore")
        if safety is None:
            raise RuntimeError("Could not snapshot the current database first, so nothing was restored.")
        result["pre_restore"] = safety.name
        _copy_database(applying, db_path)
        result.update(ok=True, error=None)
        logger.info("Catalog DB restored from snapshot %s", info.get("file_name"))
    except Exception as exc:
        result.update(ok=False, error=str(exc) or type(exc).__name__)
        logger.exception("Could not restore the catalog DB from %s; keeping the current one", info.get("file_name"))
    finally:
        _remove_database(applying)
        _remove(info_path)
        try:
            _write_json(backup_dir / RESTORE_RESULT, result)
        except OSError:
            logger.warning("Could not record the catalog DB restore outcome", exc_info=True)
