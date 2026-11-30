"""Admin endpoints for the catalog DB snapshots in ``db_backups/``.

Mounted under ``/system`` in :mod:`flowfile_core.main`, next to the worker-pool
proxy: admin-only, no trailing slashes (the renderer matches these byte-for-byte;
a trailing slash would 307 and drop the POST body in Docker). Errors carry a
typed ``{error_code, message}`` detail and never 401, which the axios interceptor
would treat as JWT expiry.

A restore is staged here and applied by the next startup of the process that
serves core (:func:`flowfile_core.database.backup.stage_restore`); the desktop app
relaunches right after staging. Desktop only for now: on a multi-user server a restore rolls
back every user's data, and only the desktop shell can restart core. No delete or
download here.
"""

from __future__ import annotations

import os
from pathlib import Path
from typing import Literal

from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel, Field

from flowfile_core.auth.jwt import get_current_admin_user
from flowfile_core.auth.models import User
from flowfile_core.database import backup
from flowfile_core.database.connection import get_database_path
from flowfile_core.database.migration import known_revisions

router = APIRouter()


class DbBackupInput(BaseModel):
    """Request body for ``POST /system/db_backups``."""

    reason: Literal["manual", "pre_update"]


class DbBackupOut(BaseModel):
    """One snapshot file, described from its name and its ``db_info`` row."""

    file_name: str
    path: str
    size_bytes: int
    created_at: str
    kind: str
    from_revision: str | None = None
    to_revision: str | None = None
    app_version: str | None = None


class DbRestoreInput(BaseModel):
    """Request body for ``POST /system/db_backups/restore``: a snapshot's file name as listed."""

    file_name: str = Field(min_length=1, max_length=255, pattern=r"^[^/\\]+$")


class PendingRestoreOut(BaseModel):
    """A restore staged for the next startup."""

    file_name: str | None = None
    staged_at: str | None = None


class LastRestoreOut(BaseModel):
    """What the last startup did with a staged restore; ``pre_restore`` is the snapshot taken just before it."""

    file_name: str | None = None
    applied_at: str | None = None
    ok: bool
    error: str | None = None
    pre_restore: str | None = None


class DbBackupsOut(BaseModel):
    """Everything the Backups tab renders."""

    directory: str
    keep: int
    enabled: bool
    backups: list[DbBackupOut]
    restore_available: bool = False
    pending_restore: PendingRestoreOut | None = None
    last_restore: LastRestoreOut | None = None


_RESTORE_REFUSAL_STATUS = {
    "SNAPSHOT_NOT_FOUND": 404,
    "SNAPSHOT_UNREADABLE": 422,
    "NOT_A_CATALOG": 422,
    "NEWER_SNAPSHOT": 422,
    "RUNS_IN_PROGRESS": 409,
    "BACKUP_FAILED": 503,
    "RESTORE_FAILED": 503,
}


def _restore_allowed() -> bool:
    """Read per call: only the desktop app restarts core, and it has one user."""
    return os.environ.get("FLOWFILE_MODE", "electron") == "electron"


def _db_path() -> Path:
    db_path = get_database_path()
    if db_path is None:
        raise HTTPException(
            status_code=409,
            detail={
                "error_code": "BACKUPS_DISABLED",
                "message": "Built-in snapshots require a SQLite file database. Use your database server backup tools.",
            },
        )
    return db_path


@router.get("/db_backups", response_model=DbBackupsOut, tags=["system"])
def list_db_backups(_current_user: User = Depends(get_current_admin_user)) -> DbBackupsOut:
    """The snapshots of the catalog database, newest first."""
    db_path = get_database_path()
    keep = backup.keep_count()
    if db_path is None:
        return DbBackupsOut(directory="", keep=keep, enabled=False, backups=[])
    pending = backup.pending_restore(db_path)
    last = backup.last_restore(db_path)
    return DbBackupsOut(
        directory=str(db_path.parent / backup.BACKUP_DIR_NAME),
        keep=keep,
        enabled=keep > 0,
        backups=[DbBackupOut(**snapshot) for snapshot in backup.list_snapshots(db_path)],
        restore_available=keep > 0 and _restore_allowed(),
        pending_restore=PendingRestoreOut(**pending) if pending else None,
        last_restore=LastRestoreOut(**last) if last else None,
    )


@router.post("/db_backups", response_model=DbBackupOut, tags=["system"])
def create_db_backup(
    payload: DbBackupInput,
    _current_user: User = Depends(get_current_admin_user),
) -> DbBackupOut:
    """Take a snapshot now and return it. Subject to the same retention as migration snapshots."""
    db_path = _db_path()
    if backup.keep_count() <= 0:
        raise HTTPException(
            status_code=409,
            detail={
                "error_code": "BACKUPS_DISABLED",
                "message": "Database snapshots are disabled (FLOWFILE_DB_BACKUP_KEEP=0).",
            },
        )
    target = backup.create_snapshot(db_path, payload.reason)
    written = (
        next((s for s in backup.list_snapshots(db_path) if s["file_name"] == target.name), None)
        if target is not None
        else None
    )
    if written is None:
        raise HTTPException(
            status_code=503,
            detail={
                "error_code": "BACKUP_FAILED",
                "message": "Could not write a database snapshot; the database may be busy.",
            },
        )
    return DbBackupOut(**written)


@router.post("/db_backups/restore", response_model=PendingRestoreOut, tags=["system"])
def stage_db_restore(
    payload: DbRestoreInput,
    _current_user: User = Depends(get_current_admin_user),
) -> PendingRestoreOut:
    """Stage a snapshot to replace the catalog database at the next startup.

    A ``pre-restore`` snapshot of the current database is taken just before it is applied, and it is refused
    while a spawned flow run is still running. The caller restarts the app.
    """
    if not _restore_allowed():
        raise HTTPException(
            status_code=409,
            detail={
                "error_code": "RESTORE_NOT_AVAILABLE",
                "message": "Restoring from the app is available on the desktop app only.",
            },
        )
    db_path = _db_path()
    if backup.keep_count() <= 0:
        raise HTTPException(
            status_code=409,
            detail={
                "error_code": "BACKUPS_DISABLED",
                "message": "Database snapshots are disabled (FLOWFILE_DB_BACKUP_KEEP=0), so the current "
                "database cannot be kept before restoring.",
            },
        )
    try:
        info = backup.stage_restore(db_path, payload.file_name, known_revisions())
    except backup.RestoreRefused as refused:
        raise HTTPException(
            status_code=_RESTORE_REFUSAL_STATUS.get(refused.code, 422),
            detail={"error_code": refused.code, "message": refused.message},
        ) from refused
    return PendingRestoreOut(**info)


@router.delete("/db_backups/restore", tags=["system"])
def cancel_db_restore(_current_user: User = Depends(get_current_admin_user)) -> dict[str, bool]:
    """Drop a staged restore, so the next startup keeps the current database."""
    db_path = _db_path()
    return {"cancelled": backup.cancel_restore(db_path)}
