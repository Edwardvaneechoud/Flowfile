"""Tests for the /system/db_backups admin endpoints.

Auth fixtures are tests/conftest.py's admin_client and non_admin_client.
``FLOWFILE_DB_PATH`` points the route at a throwaway tmp_path database — it
beats ``TESTING=True`` in ``get_database_url``, which ``get_database_path``
resolves per call.
"""

from __future__ import annotations

import os
import sqlite3
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from tests.test_migration import create_legacy_db


@pytest.fixture
def catalog_db(tmp_path, monkeypatch) -> Path:
    db_path = tmp_path / "flowfile_catalog.db"
    create_legacy_db(
        db_path,
        {
            "db_info": {
                "columns": ["id", "app_version", "updated_at"],
                "col_types": {"id": "INTEGER PRIMARY KEY", "app_version": "TEXT NOT NULL"},
                "rows": [(1, "0.16.0", "2026-01-01T00:00:00")],
            },
        },
    )
    monkeypatch.setenv("FLOWFILE_DB_PATH", str(db_path))
    monkeypatch.delenv("FLOWFILE_DB_BACKUP_KEEP", raising=False)
    return db_path


def test_admin_lists_backups(admin_client: TestClient, catalog_db: Path) -> None:
    response = admin_client.get("/system/db_backups")

    assert response.status_code == 200, response.text
    body = response.json()
    assert body["directory"] == str(catalog_db.parent / "db_backups")
    assert body["keep"] == 10
    assert body["enabled"] is True
    assert body["backups"] == []


def test_post_creates_a_backup_that_the_next_get_lists(admin_client: TestClient, catalog_db: Path) -> None:
    created = admin_client.post("/system/db_backups", json={"reason": "pre_update"})

    assert created.status_code == 200, created.text
    body = created.json()
    assert body["kind"] == "pre_update"
    assert body["app_version"] == "0.16.0"
    assert Path(body["path"]).exists()

    listed = admin_client.get("/system/db_backups").json()["backups"]
    assert [entry["file_name"] for entry in listed] == [body["file_name"]]
    assert listed[0]["kind"] == "pre_update"


def test_non_admin_gets_403(non_admin_client: TestClient, catalog_db: Path) -> None:
    assert non_admin_client.get("/system/db_backups").status_code == 403
    assert non_admin_client.post("/system/db_backups", json={"reason": "manual"}).status_code == 403


def test_disabled_retention_returns_409(admin_client: TestClient, catalog_db: Path, monkeypatch) -> None:
    monkeypatch.setenv("FLOWFILE_DB_BACKUP_KEEP", "0")

    listed = admin_client.get("/system/db_backups")
    assert listed.status_code == 200, listed.text
    assert listed.json()["enabled"] is False

    response = admin_client.post("/system/db_backups", json={"reason": "manual"})
    assert response.status_code == 409, response.text
    assert response.json()["detail"]["error_code"] == "BACKUPS_DISABLED"


def test_busy_database_returns_503(admin_client: TestClient, catalog_db: Path, monkeypatch) -> None:
    import flowfile_core.database.backup as backup_mod

    monkeypatch.setattr(backup_mod, "_BACKUP_TIMEOUT_SECONDS", 0.5)
    locker = sqlite3.connect(catalog_db)
    locker.execute("BEGIN EXCLUSIVE")
    try:
        response = admin_client.post("/system/db_backups", json={"reason": "manual"})
    finally:
        locker.rollback()
        locker.close()

    assert response.status_code == 503, response.text
    assert response.json()["detail"]["error_code"] == "BACKUP_FAILED"


@pytest.fixture
def restorable_db(tmp_path, monkeypatch) -> Path:
    """A catalog DB stamped at a revision this build knows, with one ``notes`` row."""
    from flowfile_core.database.migration import known_revisions

    db_path = tmp_path / "flowfile_catalog.db"
    create_legacy_db(
        db_path,
        {
            "db_info": {
                "columns": ["id", "app_version", "updated_at"],
                "col_types": {"id": "INTEGER PRIMARY KEY", "app_version": "TEXT NOT NULL"},
                "rows": [(1, "0.16.0", "2026-01-01T00:00:00")],
            },
            "alembic_version": {
                "columns": ["version_num"],
                "col_types": {"version_num": "VARCHAR(32) NOT NULL"},
                "rows": [(sorted(known_revisions())[0],)],
            },
            "notes": {"columns": ["body"], "rows": [("before",)]},
        },
    )
    monkeypatch.setenv("FLOWFILE_DB_PATH", str(db_path))
    monkeypatch.delenv("FLOWFILE_DB_BACKUP_KEEP", raising=False)
    monkeypatch.delenv("FLOWFILE_MODE", raising=False)
    return db_path


def _notes(db_path: Path) -> list[str]:
    connection = sqlite3.connect(db_path)
    try:
        return [row[0] for row in connection.execute("SELECT body FROM notes ORDER BY rowid")]
    finally:
        connection.close()


def _add_note(db_path: Path, body: str) -> None:
    connection = sqlite3.connect(db_path)
    try:
        connection.execute("INSERT INTO notes (body) VALUES (?)", (body,))
        connection.commit()
    finally:
        connection.close()


def _snapshot(client: TestClient) -> str:
    created = client.post("/system/db_backups", json={"reason": "manual"})
    assert created.status_code == 200, created.text
    return created.json()["file_name"]


def _backup_dir_names(db_path: Path) -> set[str]:
    return {path.name for path in (db_path.parent / "db_backups").iterdir()}


def test_restore_is_staged_without_touching_the_database(admin_client: TestClient, restorable_db: Path) -> None:
    file_name = _snapshot(admin_client)

    staged = admin_client.post("/system/db_backups/restore", json={"file_name": file_name})

    assert staged.status_code == 200, staged.text
    assert staged.json()["file_name"] == file_name
    listed = admin_client.get("/system/db_backups").json()
    assert listed["restore_available"] is True
    assert listed["pending_restore"]["file_name"] == file_name
    assert [entry["kind"] for entry in listed["backups"]] == ["manual"]
    assert _notes(restorable_db) == ["before"]


def test_startup_applies_the_staged_restore(admin_client: TestClient, restorable_db: Path) -> None:
    from flowfile_core.database import backup

    file_name = _snapshot(admin_client)
    _add_note(restorable_db, "after")
    assert admin_client.post("/system/db_backups/restore", json={"file_name": file_name}).status_code == 200
    _add_note(restorable_db, "after staging")

    backup.apply_pending_restore(restorable_db)

    assert _notes(restorable_db) == ["before"]
    listed = admin_client.get("/system/db_backups").json()
    assert listed["pending_restore"] is None
    assert listed["last_restore"]["ok"] is True
    assert listed["last_restore"]["file_name"] == file_name
    names = _backup_dir_names(restorable_db)
    assert not {name for name in names if name.startswith("restore_")} - {backup.RESTORE_RESULT}
    assert not [name for name in names if name.endswith(("-wal", "-shm"))]


def test_the_undo_snapshot_holds_what_was_written_after_staging(admin_client: TestClient, restorable_db: Path) -> None:
    from flowfile_core.database import backup

    file_name = _snapshot(admin_client)
    assert admin_client.post("/system/db_backups/restore", json={"file_name": file_name}).status_code == 200
    _add_note(restorable_db, "after staging")

    backup.apply_pending_restore(restorable_db)

    undo = admin_client.get("/system/db_backups").json()["last_restore"]["pre_restore"]
    assert _notes(restorable_db.parent / "db_backups" / undo) == ["before", "after staging"]


def test_a_staged_snapshot_survives_pruning_and_a_cancel(
    admin_client: TestClient, restorable_db: Path, monkeypatch
) -> None:
    monkeypatch.setenv("FLOWFILE_DB_BACKUP_KEEP", "2")
    oldest = _snapshot(admin_client)
    assert admin_client.post("/system/db_backups/restore", json={"file_name": oldest}).status_code == 200

    _snapshot(admin_client)
    _snapshot(admin_client)
    assert oldest in _backup_dir_names(restorable_db)

    assert admin_client.delete("/system/db_backups/restore").json() == {"cancelled": True}
    assert oldest in _backup_dir_names(restorable_db)


def test_the_newest_undo_snapshot_is_never_pruned(admin_client: TestClient, restorable_db: Path, monkeypatch) -> None:
    from flowfile_core.database import backup

    monkeypatch.setenv("FLOWFILE_DB_BACKUP_KEEP", "1")
    file_name = _snapshot(admin_client)
    assert admin_client.post("/system/db_backups/restore", json={"file_name": file_name}).status_code == 200
    backup.apply_pending_restore(restorable_db)
    undo = admin_client.get("/system/db_backups").json()["last_restore"]["pre_restore"]

    backup.snapshot_database(restorable_db, "a", "b")

    assert undo in _backup_dir_names(restorable_db)


def _start_run(db_path: Path, pid: int) -> None:
    connection = sqlite3.connect(db_path)
    try:
        connection.execute(
            "CREATE TABLE IF NOT EXISTS flow_runs (id INTEGER PRIMARY KEY, pid INTEGER, run_type TEXT, ended_at TEXT)"
        )
        connection.execute("INSERT INTO flow_runs (pid, run_type, ended_at) VALUES (?, 'scheduled', NULL)", (pid,))
        connection.commit()
    finally:
        connection.close()


def test_restore_waits_for_a_running_flow(admin_client: TestClient, restorable_db: Path) -> None:
    file_name = _snapshot(admin_client)
    _start_run(restorable_db, os.getpid())

    refused = admin_client.post("/system/db_backups/restore", json={"file_name": file_name})

    assert refused.status_code == 409, refused.text
    assert refused.json()["detail"]["error_code"] == "RUNS_IN_PROGRESS"
    assert admin_client.get("/system/db_backups").json()["pending_restore"] is None


def test_a_staged_restore_stays_staged_while_a_flow_runs(admin_client: TestClient, restorable_db: Path) -> None:
    from flowfile_core.database import backup

    file_name = _snapshot(admin_client)
    assert admin_client.post("/system/db_backups/restore", json={"file_name": file_name}).status_code == 200
    _add_note(restorable_db, "kept")
    _start_run(restorable_db, os.getpid())

    backup.apply_pending_restore(restorable_db)

    assert _notes(restorable_db) == ["before", "kept"]
    assert admin_client.get("/system/db_backups").json()["pending_restore"]["file_name"] == file_name


def test_a_staged_restore_stays_staged_while_the_database_is_locked(
    admin_client: TestClient, restorable_db: Path, monkeypatch
) -> None:
    from flowfile_core.database import backup

    file_name = _snapshot(admin_client)
    assert admin_client.post("/system/db_backups/restore", json={"file_name": file_name}).status_code == 200
    _add_note(restorable_db, "kept")
    monkeypatch.setattr(
        backup, "_read_only", lambda path: sqlite3.connect(f"{path.as_uri()}?mode=ro", uri=True, timeout=0.1)
    )
    writer = sqlite3.connect(restorable_db, isolation_level=None)
    try:
        assert writer.execute("PRAGMA journal_mode").fetchone()[0] != "wal"
        writer.execute("BEGIN EXCLUSIVE")
        backup.apply_pending_restore(restorable_db)
    finally:
        writer.close()

    assert _notes(restorable_db) == ["before", "kept"]
    assert backup.pending_restore(restorable_db)["file_name"] == file_name

    backup.apply_pending_restore(restorable_db)

    assert _notes(restorable_db) == ["before"]


def test_a_restore_goes_ahead_when_the_runs_cannot_be_read(admin_client: TestClient, restorable_db: Path) -> None:
    from flowfile_core.database import backup

    file_name = _snapshot(admin_client)
    assert admin_client.post("/system/db_backups/restore", json={"file_name": file_name}).status_code == 200
    _add_note(restorable_db, "after staging")
    assert backup.running_flow_runs(restorable_db) == 0

    backup.apply_pending_restore(restorable_db)

    assert _notes(restorable_db) == ["before"]


def test_a_failed_stage_leaves_nothing_staged(admin_client: TestClient, restorable_db: Path, monkeypatch) -> None:
    from flowfile_core.database import backup

    file_name = _snapshot(admin_client)

    def _disk_full(path, data):
        raise OSError("No space left on device")

    monkeypatch.setattr(backup, "_write_json", _disk_full)
    response = admin_client.post("/system/db_backups/restore", json={"file_name": file_name})

    assert response.status_code == 503, response.text
    assert response.json()["detail"]["error_code"] == "RESTORE_FAILED"
    assert backup.pending_restore(restorable_db) is None
    assert not [name for name in _backup_dir_names(restorable_db) if name.startswith("restore_pending")]


def test_a_restore_that_cannot_clean_up_neither_raises_nor_applies_twice(
    admin_client: TestClient, restorable_db: Path, monkeypatch
) -> None:
    from flowfile_core.database import backup

    file_name = _snapshot(admin_client)
    assert admin_client.post("/system/db_backups/restore", json={"file_name": file_name}).status_code == 200
    real_unlink = Path.unlink

    def _locked(self, missing_ok=False):
        if self.name.startswith(backup.RESTORE_APPLYING_DB):
            raise PermissionError("held by another program")
        return real_unlink(self, missing_ok=missing_ok)

    monkeypatch.setattr(Path, "unlink", _locked)
    backup.apply_pending_restore(restorable_db)
    _add_note(restorable_db, "after the restore")
    backup.apply_pending_restore(restorable_db)

    assert _notes(restorable_db) == ["before", "after the restore"]


def test_restore_overwrites_an_unflushed_wal(admin_client: TestClient, restorable_db: Path) -> None:
    from flowfile_core.database import backup

    file_name = _snapshot(admin_client)
    assert admin_client.post("/system/db_backups/restore", json={"file_name": file_name}).status_code == 200
    holder = sqlite3.connect(restorable_db)
    holder.execute("PRAGMA journal_mode=WAL")
    holder.execute("INSERT INTO notes (body) VALUES ('only in the wal')")
    holder.commit()
    try:
        assert (restorable_db.parent / f"{restorable_db.name}-wal").exists()
        backup.apply_pending_restore(restorable_db)
    finally:
        holder.close()

    assert _notes(restorable_db) == ["before"]


def test_a_snapshot_from_a_newer_flowfile_is_refused(admin_client: TestClient, restorable_db: Path) -> None:
    file_name = _snapshot(admin_client)
    connection = sqlite3.connect(restorable_db.parent / "db_backups" / file_name)
    connection.execute("UPDATE alembic_version SET version_num = 'zzz_from_the_future'")
    connection.commit()
    connection.close()

    response = admin_client.post("/system/db_backups/restore", json={"file_name": file_name})

    assert response.status_code == 422, response.text
    assert response.json()["detail"]["error_code"] == "NEWER_SNAPSHOT"
    assert admin_client.get("/system/db_backups").json()["pending_restore"] is None


def test_restore_takes_only_a_listed_snapshot(admin_client: TestClient, restorable_db: Path) -> None:
    missing = admin_client.post("/system/db_backups/restore", json={"file_name": "flowfile_catalog.db"})
    assert missing.status_code == 404, missing.text
    assert missing.json()["detail"]["error_code"] == "SNAPSHOT_NOT_FOUND"

    traversal = admin_client.post("/system/db_backups/restore", json={"file_name": "../flowfile_catalog.db"})
    assert traversal.status_code == 422, traversal.text


def test_restore_is_desktop_only(admin_client: TestClient, restorable_db: Path, monkeypatch) -> None:
    file_name = _snapshot(admin_client)
    monkeypatch.setenv("FLOWFILE_MODE", "docker")

    assert admin_client.get("/system/db_backups").json()["restore_available"] is False
    response = admin_client.post("/system/db_backups/restore", json={"file_name": file_name})
    assert response.status_code == 409, response.text
    assert response.json()["detail"]["error_code"] == "RESTORE_NOT_AVAILABLE"


def test_a_staged_restore_can_be_cancelled(admin_client: TestClient, restorable_db: Path) -> None:
    from flowfile_core.database import backup

    file_name = _snapshot(admin_client)
    assert admin_client.post("/system/db_backups/restore", json={"file_name": file_name}).status_code == 200
    _add_note(restorable_db, "kept")

    cancelled = admin_client.delete("/system/db_backups/restore")

    assert cancelled.status_code == 200, cancelled.text
    assert cancelled.json() == {"cancelled": True}
    backup.apply_pending_restore(restorable_db)
    assert _notes(restorable_db) == ["before", "kept"]
    assert admin_client.get("/system/db_backups").json()["last_restore"] is None


def test_non_admin_cannot_restore(non_admin_client: TestClient, restorable_db: Path) -> None:
    response = non_admin_client.post("/system/db_backups/restore", json={"file_name": "x.db"})
    assert response.status_code == 403
    assert non_admin_client.delete("/system/db_backups/restore").status_code == 403


def test_startup_migration_applies_the_restore_first(restorable_db: Path, monkeypatch) -> None:
    from flowfile_core.database import migration

    calls: list[str] = []

    class _Stop(Exception):
        pass

    def _exists() -> bool:
        calls.append("exists")
        raise _Stop

    monkeypatch.setattr(migration._backup, "apply_pending_restore", lambda path: calls.append(f"apply:{path}"))
    monkeypatch.setattr(migration._backup, "_apply_at_startup", True)
    monkeypatch.setattr(migration, "_catalog_db_exists", _exists)

    with pytest.raises(_Stop):
        migration.run_startup_migration()

    assert calls == [f"apply:{restorable_db}", "exists"]


def test_only_the_serving_process_applies_a_staged_restore(restorable_db: Path, monkeypatch) -> None:
    from flowfile_core.database import migration

    applied: list[Path] = []

    class _Stop(Exception):
        pass

    def _exists() -> bool:
        raise _Stop

    monkeypatch.setattr(migration._backup, "apply_pending_restore", applied.append)
    monkeypatch.setattr(migration._backup, "_apply_at_startup", False)
    monkeypatch.setattr(migration, "_catalog_db_exists", _exists)

    with pytest.raises(_Stop):
        migration.run_startup_migration()

    assert applied == []
