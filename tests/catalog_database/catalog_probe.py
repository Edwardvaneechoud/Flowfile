"""Exercise startup in a fresh process so all catalog consumers use the test URL."""

# ruff: noqa: E402

import json
import os
import sys

from sqlalchemy import DateTime, inspect, text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

# Import without automatic migration/seeding, then exercise the public startup path.
os.environ["FLOWFILE_SKIP_STARTUP_MIGRATION"] = "1"
os.environ["FLOWFILE_SKIP_INIT_DB"] = "1"
from alembic import command
from alembic.runtime.migration import MigrationContext
from alembic.script import ScriptDirectory

from flowfile_core.database import migration, models
from flowfile_core.database.connection import engine
from flowfile_core.database.init_db import init_db

cfg = migration._get_alembic_config()
assert not migration._catalog_db_exists()
if engine.dialect.name != "sqlite":

    def refuse_legacy_lookup():
        raise AssertionError("Server catalogs must never inspect the legacy SQLite file")

    migration._storage_config.get_legacy_database_path = refuse_legacy_lookup
    migration.migrate_data_from_legacy_db()
if sys.argv[1] == "populated":
    command.upgrade(cfg, "019")
    with engine.begin() as conn:
        conn.execute(text("INSERT INTO users (username) VALUES ('local_user')"))
        owner = conn.scalar(text("SELECT id FROM users WHERE username = 'local_user'"))
        conn.execute(
            text("INSERT INTO catalog_namespaces (name, level, owner_id) VALUES ('General', 0, :o)"), {"o": owner}
        )
        general = conn.scalar(text("SELECT id FROM catalog_namespaces WHERE name = 'General'"))
        conn.execute(
            text("INSERT INTO catalog_namespaces (name, level, owner_id, parent_id) VALUES ('default', 1, :o, :g)"),
            {"o": owner, "g": general},
        )
    command.upgrade(cfg, "025")
    with Session(engine) as db:
        db.add_all(
            [
                models.WorkspaceProject(name=f"old-{i}", folder_path=f"/old-{i}", owner_id=owner, is_active=True)
                for i in range(2)
            ]
        )
        db.commit()
    command.upgrade(cfg, "026")
    with engine.connect() as conn:
        assert conn.scalar(text("SELECT COUNT(*) FROM workspace_projects WHERE is_active = true")) == 1
        assert conn.scalar(text("SELECT COUNT(*) FROM catalog_namespaces WHERE is_public = true")) == 2
    if engine.dialect.name == "postgresql":
        with engine.begin() as conn:
            conn.execute(
                text(
                    "ALTER TABLE workspace_projects RENAME CONSTRAINT uq_project_owner_path "
                    "TO custom_owner_path_unique"
                )
            )
            conn.execute(text("CREATE INDEX workspace_projects_folder_path_key ON users (id)"))
    command.downgrade(cfg, "025")
    constraints = inspect(engine).get_unique_constraints("workspace_projects")
    assert any(c["column_names"] == ["folder_path"] for c in constraints)
    assert not any(set(c["column_names"]) == {"owner_id", "folder_path"} for c in constraints)
    command.upgrade(cfg, "026")
    constraints = inspect(engine).get_unique_constraints("workspace_projects")
    assert any(set(c["column_names"]) == {"owner_id", "folder_path"} for c in constraints)
    assert not any(c["column_names"] == ["folder_path"] for c in constraints)
    command.upgrade(cfg, "039")
    with engine.begin() as conn:
        conn.execute(
            text(
                "INSERT INTO flow_runs (flow_name, user_id, started_at, nodes_completed, number_of_nodes, run_type) "
                "VALUES ('sent', :o, CURRENT_TIMESTAMP, 0, 0, 'hub')"
            ),
            {"o": owner},
        )
    command.upgrade(cfg, "040")
    with engine.connect() as conn:
        assert conn.scalar(text("SELECT run_type FROM flow_runs WHERE flow_name = 'sent'")) == "dispatched"
    with engine.begin() as conn:
        conn.execute(
            text(
                "INSERT INTO flow_registrations (name, flow_path, owner_id, flow_uuid) "
                "VALUES ('scheduled', '/scheduled.yaml', :o, 'a7c1c8e2-0000-4000-8000-000000000041')"
            ),
            {"o": owner},
        )
        reg = conn.scalar(text("SELECT id FROM flow_registrations WHERE name = 'scheduled'"))
        for interval in (3600, 7200):
            conn.execute(
                text(
                    "INSERT INTO flow_schedules (registration_id, owner_id, enabled, schedule_type, interval_seconds) "
                    "VALUES (:r, :o, true, 'interval', :i)"
                ),
                {"r": reg, "o": owner, "i": interval},
            )
    command.upgrade(cfg, "042")
    with engine.connect() as conn:
        uuids = conn.execute(text("SELECT schedule_uuid FROM flow_schedules")).scalars().all()
    assert len(uuids) == 2 and all(uuids) and len(set(uuids)) == 2
    [column] = [c for c in inspect(engine).get_columns("flow_schedules") if c["name"] == "schedule_uuid"]
    assert column["nullable"] is False
    command.downgrade(cfg, "041")
    assert "schedule_uuid" not in {c["name"] for c in inspect(engine).get_columns("flow_schedules")}
    command.downgrade(cfg, "039")
    with engine.connect() as conn:
        assert conn.scalar(text("SELECT run_type FROM flow_runs WHERE flow_name = 'sent'")) == "hub"
    command.upgrade(cfg, "049")
    given = {"verdict": "not_right", "note": "wrong year", "at": "2026-12-08T10:00:00"}
    with engine.begin() as conn:
        for task_uuid, state in (("judged-050", {"sentence": "Kept.", "verdict": given}), ("unjudged-050", {})):
            conn.execute(
                text(
                    "INSERT INTO assistant_tasks (task_uuid, kind, status, owner_id, source, state_json, expires_at) "
                    "VALUES (:u, 'ask', 'done', :o, 'app', :s, '2026-12-20 00:00:00')"
                ),
                {"u": task_uuid, "o": owner, "s": json.dumps(state)},
            )
    command.upgrade(cfg, "050")
    judged_row = text(
        "SELECT verdict, verdict_note, verdict_at, expires_at FROM assistant_tasks WHERE task_uuid = 'judged-050'"
    ).columns(verdict_at=DateTime, expires_at=DateTime)
    with engine.connect() as conn:
        verdict, note, verdict_at, expires_at = conn.execute(judged_row).one()
        assert conn.scalar(text("SELECT verdict FROM assistant_tasks WHERE task_uuid = 'unjudged-050'")) is None
    assert (verdict, note) == ("not_right", "wrong year")
    assert (expires_at - verdict_at).days == 365
    assert not {"assistant_changes", "assistant_task_events"} & set(inspect(engine).get_table_names())
    task_columns = {c["name"] for c in inspect(engine).get_columns("assistant_tasks")}
    assert {"verdict", "diff_id", "flow_id", "case_json"} <= task_columns
    assert not {"job", "registration_id", "idempotency_key", "heartbeat_at"} & task_columns
    command.downgrade(cfg, "049")
    assert {"assistant_changes", "assistant_task_events"} <= set(inspect(engine).get_table_names())
    task_columns = {c["name"] for c in inspect(engine).get_columns("assistant_tasks")}
    assert "verdict" not in task_columns and {"registration_id", "idempotency_key"} <= task_columns
    with engine.connect() as conn:
        state = json.loads(conn.scalar(text("SELECT state_json FROM assistant_tasks WHERE task_uuid = 'judged-050'")))
    assert state["verdict"]["verdict"] == "not_right"

migration.run_startup_migration()
init_db()
assert migration._catalog_db_exists()
with engine.connect() as conn:
    assert (
        MigrationContext.configure(conn).get_current_revision() == ScriptDirectory.from_config(cfg).get_current_head()
    )


def gloss_tables() -> list[str]:
    return sorted(n for n in inspect(engine).get_table_names() if n.startswith("gloss_"))


# Migration 046 is the semantic ledger's one writer: glosslayer's tables come and go with it.
ledger = gloss_tables()
assert {"gloss_assertions", "gloss_events", "gloss_meta", "gloss_assets"} <= set(ledger), ledger
command.downgrade(cfg, "045")
assert gloss_tables() == []
command.upgrade(cfg, "head")
assert gloss_tables() == ledger
with Session(engine) as db:
    admin = db.query(models.User).filter_by(username="catalog_admin").one()
    assert admin.is_admin
    owner = admin.id
    db.add_all(
        [
            models.WorkspaceProject(
                name=f"project-{i}", folder_path=f"/project-{i}", owner_id=owner, is_active=(i == 2)
            )
            for i in range(3)
        ]
    )
    db.commit()
    db.add(models.WorkspaceProject(name="extra-active", folder_path="/extra", owner_id=owner, is_active=True))
    try:
        db.commit()
    except IntegrityError:
        db.rollback()
    else:
        raise AssertionError("A second active project must be rejected")

# A restart must preserve the existing catalog and its seeded admin.
migration.run_startup_migration()
init_db()
with Session(engine) as db:
    assert db.query(models.User).filter_by(username="catalog_admin").count() == 1

if sys.argv[1] == "populated":
    with Session(engine) as db:
        kept = models.CatalogNamespace(name="kept_elsewhere", level=0, owner_id=owner, kept_elsewhere=True)
        db.add(kept)
        db.commit()
        db.add(models.ExternalCatalog(namespace_id=kept.id, uri="https://catalog.example/api", sign_in="none"))
        db.commit()
    with engine.connect() as conn:
        assert conn.scalar(text("SELECT COUNT(*) FROM catalog_namespaces WHERE kept_elsewhere = false")) >= 2
        assert conn.scalar(text("SELECT not_shown FROM external_catalogs")) == 0
    command.downgrade(cfg, "046")
    assert not inspect(engine).has_table("external_catalogs")
    assert "kept_elsewhere" not in {c["name"] for c in inspect(engine).get_columns("catalog_namespaces")}
    command.upgrade(cfg, "047")
    with engine.connect() as conn:
        assert conn.scalar(text("SELECT COUNT(*) FROM catalog_namespaces WHERE kept_elsewhere = true")) == 0

from fastapi import FastAPI
from fastapi.testclient import TestClient

from flowfile_core.auth.jwt import get_current_admin_user
from flowfile_core.routes.system_backups import router

app = FastAPI()
app.include_router(router)
app.dependency_overrides[get_current_admin_user] = lambda: None
with TestClient(app) as client:
    listing = client.get("/db_backups")
    assert listing.status_code == 200
    result = client.post("/db_backups", json={"reason": "manual"})
    if engine.dialect.name == "sqlite":
        assert listing.json()["enabled"] is True
        assert result.status_code == 200, result.text
    else:
        assert listing.json()["enabled"] is False
        assert listing.json()["backups"] == []
        assert result.status_code == 409, result.text
        assert result.json()["detail"]["error_code"] == "BACKUPS_DISABLED"
# Verify the ORM-created partial index too (the migration index is tested above).
models.WorkspaceProject.__table__.drop(engine)
models.WorkspaceProject.__table__.create(engine)
with Session(engine) as db:
    db.add_all(
        [
            models.WorkspaceProject(name=f"model-{i}", folder_path=f"/model-{i}", owner_id=owner, is_active=(i == 2))
            for i in range(3)
        ]
    )
    db.commit()
    db.add(models.WorkspaceProject(name="model-extra", folder_path="/model-extra", owner_id=owner, is_active=True))
    try:
        db.commit()
    except IntegrityError:
        db.rollback()
    else:
        raise AssertionError("ORM index must reject a second active project")
engine.dispose()
