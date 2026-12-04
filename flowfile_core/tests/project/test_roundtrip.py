"""DB-backed projection determinism + import round-trip.

Uses the session test DB and the real store functions. Each test sets up and
tears down its own project + resources so the project_sync singleton never
leaks projection side-effects into other tests.
"""

import json
import re
import shutil
from pathlib import Path
from uuid import uuid4

import pytest
import yaml

from flowfile_core.catalog import CatalogService, SQLAlchemyCatalogRepository
from flowfile_core.database.connection import get_db_context
from flowfile_core.database.models import (
    CatalogNamespace,
    CatalogTable,
    FlowRegistration,
    FlowSchedule,
    GlobalArtifact,
)
from flowfile_core.flowfile.catalog_helpers import auto_register_flow
from flowfile_core.flowfile.database_connection_manager.db_connections import (
    delete_database_connection,
    get_database_connection,
    store_database_connection,
)
from flowfile_core.flowfile.handler import FlowfileHandler
from flowfile_core.project import project_sync, projection
from flowfile_core.project.service import write_export
from flowfile_core.schemas import input_schema, schemas
from shared.storage_config import storage

OWNER = 1


def _make_connection(name: str, password: str) -> None:
    with get_db_context() as db:
        if get_database_connection(db, name, OWNER) is None:
            store_database_connection(
                db,
                input_schema.FullDatabaseConnection(
                    connection_name=name,
                    database_type="postgresql",
                    username="etl_reader",
                    password=password,
                    host="db.internal",
                    port=5432,
                    database="sales",
                    ssl_enabled=True,
                ),
                OWNER,
            )


def _make_flow(tmp_path: Path, name: str) -> tuple[str, str]:
    handler = FlowfileHandler()
    handler.register_flow(schemas.FlowSettings(flow_id=424242, name=name, path="."))
    graph = handler.get_flow(424242)
    graph.add_node_promise(input_schema.NodePromise(flow_id=424242, node_id=1, node_type="manual_input"))
    graph.add_manual_input(
        input_schema.NodeManualInput(
            flow_id=424242, node_id=1, raw_data_format=input_schema.RawData.from_pylist([{"a": 1}])
        )
    )
    flow_path = str(tmp_path / f"{name}.yaml")
    graph.save_flow(flow_path)
    auto_register_flow(flow_path, name, OWNER)
    with get_db_context() as db:
        reg = db.query(FlowRegistration).filter_by(flow_path=flow_path).first()
        assert reg is not None, "flow registration not created (default namespace missing?)"
        return reg.flow_uuid, name


def _make_schedule(flow_uuid: str) -> None:
    with get_db_context() as db:
        reg = db.query(FlowRegistration).filter_by(flow_uuid=flow_uuid).first()
        svc = CatalogService(SQLAlchemyCatalogRepository(db))
        svc.create_schedule(
            registration_id=reg.id,
            owner_id=OWNER,
            schedule_type="interval",
            interval_seconds=3600,
            enabled=True,
            name="hourly",
        )


def _snapshot(root: Path) -> dict[str, bytes]:
    out: dict[str, bytes] = {}
    for sub in ("flows", "connections", "schedules", "tables"):
        for p in sorted((root / sub).rglob("*")):
            if p.is_file():
                out[str(p.relative_to(root))] = p.read_bytes()
    for fname in ("secrets.yaml", "namespaces.yaml", "models.yaml"):
        f = root / fname
        if f.exists():
            out[fname] = f.read_bytes()
    return out


def _cleanup(conn_names: list[str], flow_uuids: list[str]) -> None:
    project_sync.close_project(OWNER)
    for name in conn_names:
        try:
            with get_db_context() as db:
                delete_database_connection(db, name, OWNER)
        except Exception:
            pass
    with get_db_context() as db:
        for flow_uuid in flow_uuids:
            for reg in db.query(FlowRegistration).filter_by(flow_uuid=flow_uuid).all():
                db.query(FlowSchedule).filter_by(registration_id=reg.id).delete()
                if reg.flow_path and "/project/" in reg.flow_path.replace("\\", "/"):
                    Path(reg.flow_path).unlink(missing_ok=True)
                db.delete(reg)
        db.commit()


def test_projection_is_deterministic_and_secret_free(tmp_path, monkeypatch):
    project_sync.close_project(OWNER)
    conn = "proj_db_det"
    _make_connection(conn, "s3cr3t")
    flow_uuid, flow_name = _make_flow(tmp_path, "proj_flow_det")
    _make_schedule(flow_uuid)
    root = tmp_path / "project"
    try:
        project_sync.init_project(str(root), "Det Test", OWNER)

        snap1 = _snapshot(root)
        write_export(root, OWNER)
        assert _snapshot(root) == snap1, "re-projecting unchanged DB must be byte-identical"

        conn_text = (root / "connections" / "database" / f"{conn}.yaml").read_text(encoding="utf-8")
        assert "${secret:" + conn + "}" in conn_text
        assert "s3cr3t" not in conn_text
        assert "$ffsec$" not in conn_text
        assert list(root.glob("flows/*.flow.yaml"))
        assert (root / "schedules" / f"{flow_name}.yaml").exists()

        # project -> import -> project must be byte-identical.
        monkeypatch.setenv("FLOWFILE_SECRET_PROJ_DB_DET", "s3cr3t")
        from flowfile_core.project.importer import import_project

        import_project(root, OWNER)
        write_export(root, OWNER)
        assert _snapshot(root) == snap1, "project->import->project must round-trip"
    finally:
        _cleanup([conn], [flow_uuid])


def test_sharepoint_project_rebinds_after_credential_provisioning(tmp_path, monkeypatch):
    from flowfile_core.database.models import Secret, SharePointConnection
    from flowfile_core.project.importer import import_project
    from flowfile_core.project.secrets_resolver import env_key, placeholder_name
    from flowfile_core.secret_manager.secret_manager import decrypt_secret, stage_encrypted_secret

    identity = str(uuid4())
    name = f"sharepoint_{identity[:8]}"
    root = tmp_path / "project"
    with get_db_context() as db:
        secret = stage_encrypted_secret(db, name=name, value="original-fixture-credential", user_id=OWNER)
        db.flush()
        connection = SharePointConnection(
            user_id=OWNER, connection_uuid=identity, connection_name=name,
            tenant_id=str(uuid4()), client_id=str(uuid4()), auth_method="client_secret",
            credential_secret_id=secret.id,
        )
        db.add(connection)
        db.flush()
        original_id, secret_id = connection.id, secret.id
        db.commit()

    flow_uuid = str(uuid4())
    try:
        path = tmp_path / f"{name}.yaml"
        handler = FlowfileHandler()
        graph = handler.register_flow(schemas.FlowSettings(flow_id=424242, name=name, path="."), user_id=OWNER)
        graph.add_sharepoint_reader(input_schema.NodeSharePointReader(
            flow_id=424242, node_id=1, user_id=OWNER, connection_id=original_id,
            drive_id="fixture-drive", file_path="sales.xlsx", sheet_name="Sales",
        ))
        graph.add_sharepoint_writer(input_schema.NodeSharePointWriter(
            flow_id=424242, node_id=2, depending_on_id=1, user_id=OWNER, connection_id=original_id,
            drive_id="fixture-drive", file_path="report.xlsx", format="xlsx",
            conflict_mode="update", sheet_name="Report", write_when_empty=True,
        ))
        graph.save_flow(str(path))
        with get_db_context() as db:
            db.add(FlowRegistration(flow_uuid=flow_uuid, owner_id=OWNER, name=name, flow_path=str(path)))
            db.commit()

        root.mkdir()
        (root / "project.yaml").write_text(
            "name: SharePoint portability\nkinds: [flow, sharepoint_connection]\n", encoding="utf-8"
        )
        write_export(root, OWNER)
        exported = (root / "connections" / "sharepoint" / f"{identity}.yaml").read_text(encoding="utf-8")
        assert "original-fixture-credential" not in exported and "$ffsec$" not in exported
        placeholder = placeholder_name(yaml.safe_load(exported)["credential"])
        assert placeholder is not None
        before = _snapshot(root)
        # An export without a portable UUID must use the matching local node,
        # not the numeric connection ID supplied by the portable file.
        portable_path = next(
            file
            for file in (root / "flows").glob("*.yaml")
            if yaml.safe_load(file.read_text()).get("flow_uuid") == flow_uuid
        )
        portable_text = portable_path.read_text()
        portable = yaml.safe_load(portable_text)
        for node in portable["nodes"]:
            node["setting_input"].pop("sharepoint_connection_uuid", None)
            node["setting_input"]["connection_id"] = original_id + 999
        from git import Repo

        from flowfile_core.project import git_ops

        git_ops.init(root)
        assert git_ops.commit_all(root, "Initial SharePoint settings")
        project_sync.open_project(str(root), OWNER)
        try:
            portable_path.write_text(yaml.safe_dump(portable))
            assert not project_sync.reload_from_disk(OWNER, force=True).incomplete
            assert all(
                node["setting_input"]["connection_id"] == original_id
                for node in yaml.safe_load(path.read_text())["nodes"]
            )
            portable_sha = git_ops.commit_all(root, "Portable SharePoint settings")
            assert portable_sha
            portable_path.write_text(portable_text)
            git_ops.commit_all(root, "SharePoint settings with UUIDs")
            # A malformed entry in the old runtime file must not block restore.
            runtime = yaml.safe_load(path.read_text())
            runtime["nodes"].append({**runtime["nodes"][0], "id": [1]})
            path.write_text(yaml.safe_dump(runtime))
            assert not project_sync.restore_version(OWNER, portable_sha, force=True).incomplete
            assert len(yaml.safe_load(path.read_text())["nodes"]) == len(portable["nodes"])
            assert all(
                node["setting_input"]["connection_id"] == original_id
                for node in yaml.safe_load(path.read_text())["nodes"]
            )
            remote = tmp_path / "sharepoint-remote"
            Repo.clone_from(str(root), str(remote))
            (remote / portable_path.relative_to(root)).write_text(yaml.safe_dump(portable))
            remote_sha = git_ops.commit_all(remote, "Remote portable SharePoint settings")
            assert remote_sha
            Repo(str(root)).create_remote("origin", str(remote))
            pulled = project_sync.pull(OWNER, force=True)
            assert pulled.state == "fast_forward" and pulled.sha == remote_sha
            assert pulled.result is not None and not pulled.result.incomplete
            assert all(
                node["setting_input"]["connection_id"] == original_id
                for node in yaml.safe_load(path.read_text())["nodes"]
            )
        finally:
            project_sync.close_project(OWNER)
        portable_path.write_text(portable_text)

        with get_db_context() as db:
            db.delete(db.get(SharePointConnection, original_id))
            db.flush()
            db.delete(db.get(Secret, secret_id))
            db.commit()

        def runtime_settings():
            return {
                node["type"]: node["setting_input"] for node in yaml.safe_load(path.read_text(encoding="utf-8"))["nodes"]
            }

        monkeypatch.delenv(env_key(placeholder), raising=False)
        result = import_project(root, OWNER)
        assert not result.incomplete
        assert placeholder in result.placeholder_secrets
        settings = runtime_settings()
        assert settings.keys() == {"sharepoint_reader", "sharepoint_writer"}
        for node_settings in settings.values():
            assert node_settings["connection_id"] is None
            assert node_settings["sharepoint_connection_uuid"] == identity

        monkeypatch.setenv(env_key(placeholder), "replacement-fixture-credential")
        result = import_project(root, OWNER)
        assert not result.incomplete
        assert not import_project(root, OWNER).incomplete
        with get_db_context() as db:
            restored = db.query(SharePointConnection).filter_by(user_id=OWNER, connection_uuid=identity).one()
            assert restored.id != original_id
            settings = runtime_settings()
            assert settings["sharepoint_reader"]["connection_id"] == restored.id
            assert settings["sharepoint_reader"]["sheet_name"] == "Sales"
            assert settings["sharepoint_writer"]["connection_id"] == restored.id
            assert settings["sharepoint_writer"]["file_path"] == "report.xlsx"
            assert settings["sharepoint_writer"]["conflict_mode"] == "update"
            assert settings["sharepoint_writer"]["sheet_name"] == "Report"
            assert settings["sharepoint_writer"]["write_when_empty"] is True
            encrypted = db.get(Secret, restored.credential_secret_id).encrypted_value
            assert decrypt_secret(encrypted, OWNER).get_secret_value() == "replacement-fixture-credential"
        write_export(root, OWNER)
        assert _snapshot(root) == before
    finally:
        _cleanup([], [flow_uuid])
        with get_db_context() as db:
            restored = db.query(SharePointConnection).filter_by(user_id=OWNER, connection_uuid=identity).one_or_none()
            if restored is not None:
                secret_id = restored.credential_secret_id
                db.delete(restored)
                db.flush()
                db.delete(db.get(Secret, secret_id))
            db.commit()


def test_import_rebuilds_missing_connection_from_env(tmp_path, monkeypatch):
    project_sync.close_project(OWNER)
    conn = "proj_db_rebuild"
    _make_connection(conn, "orig_pw")
    root = tmp_path / "project"
    try:
        project_sync.init_project(str(root), "Rebuild Test", OWNER)
        # Simulate a fresh machine: close the project (the file stays committed in git),
        # then drop the DB row, then rebuild from files + env.
        project_sync.close_project(OWNER)
        with get_db_context() as db:
            delete_database_connection(db, conn, OWNER)
        with get_db_context() as db:
            assert get_database_connection(db, conn, OWNER) is None
        assert (root / "connections" / "database" / f"{conn}.yaml").exists()

        monkeypatch.setenv("FLOWFILE_SECRET_PROJ_DB_REBUILD", "refilled_pw")
        from flowfile_core.project.importer import import_project

        result = import_project(root, OWNER)
        with get_db_context() as db:
            assert get_database_connection(db, conn, OWNER) is not None
        assert result.imported_connections >= 1
    finally:
        _cleanup([conn], [])


def test_import_creates_placeholder_when_secret_missing(tmp_path, monkeypatch):
    project_sync.close_project(OWNER)
    conn = "proj_db_placeholder"
    _make_connection(conn, "orig_pw")
    root = tmp_path / "project"
    try:
        project_sync.init_project(str(root), "Placeholder Test", OWNER)
        project_sync.close_project(OWNER)
        with get_db_context() as db:
            delete_database_connection(db, conn, OWNER)

        monkeypatch.delenv("FLOWFILE_SECRET_PROJ_DB_PLACEHOLDER", raising=False)
        from flowfile_core.project.importer import import_project

        result = import_project(root, OWNER)
        # Setup completes; the connection exists with a placeholder secret to fix later.
        with get_db_context() as db:
            assert get_database_connection(db, conn, OWNER) is not None
        assert conn in result.placeholder_secrets
    finally:
        _cleanup([conn], [])


def test_commit_only_stages_managed_paths(tmp_path):
    """M-D2: commit_all must not sweep unrelated files into git history.

    The init commit must contain only managed manifest paths; an unmanaged sibling
    placed in the project root (e.g. .secret_key, .env) must never appear in any
    commit, even when followed by a save_version that triggers commit_all."""
    from flowfile_core.project import git_ops

    if not git_ops.git_available():
        pytest.skip("git not available")

    project_sync.close_project(OWNER)
    conn = "proj_db_staged"
    _make_connection(conn, "pw_staged")
    root = tmp_path / "project"
    try:
        project_sync.init_project(str(root), "Staged Test", OWNER)
        sha = git_ops.head_sha(root)
        assert sha, "init_project must produce a commit"

        from git import Repo

        repo = Repo(str(root))
        commit = repo.commit(sha)
        committed_paths = {item.path for item in commit.tree.traverse() if item.type == "blob"}

        # Verify all committed paths are under managed dirs/files.
        managed_prefixes = (
            "flows/",
            "connections/",
            "schedules/",
            "tables/",
            "notebooks/",
            "visualizations/",
            "dashboards/",
        )
        managed_root_files = {
            "project.yaml",
            ".gitignore",
            ".gitattributes",
            "secrets.yaml",
            "namespaces.yaml",
            "models.yaml",
            "kernels.yaml",
        }
        for path in committed_paths:
            is_managed = path in managed_root_files or any(path.startswith(p) for p in managed_prefixes)
            assert is_managed, f"unmanaged file in commit: {path!r}"

        # Place secret-bearing files alongside the project; they must not be staged.
        secret_file = root / ".secret_key"
        secret_file.write_text("fernet_master_key_value", encoding="utf-8")
        env_file = root / ".env"
        env_file.write_text("DB_PASS=hunter2", encoding="utf-8")
        # Add a managed change so commit_all has something to commit.
        flows_dir = root / "flows"
        flows_dir.mkdir(exist_ok=True)
        (flows_dir / "marker.flow.yaml").write_text("version: 1\n", encoding="utf-8")
        sha2 = git_ops.commit_all(root, "second save with secret siblings")
        assert sha2, "expected a commit with the managed flow file"
        commit2 = repo.commit(sha2)
        paths2 = {item.path for item in commit2.tree.traverse() if item.type == "blob"}
        assert ".secret_key" not in paths2, ".secret_key must not appear in any commit"
        assert ".env" not in paths2, ".env must not appear in any commit"
        assert any(p.startswith("flows/") for p in paths2), "managed flows/ file must be committed"
    finally:
        _cleanup([conn], [])


def test_init_commit_excludes_unmanaged_files(tmp_path):
    """M-D2 regression: the very first commit_all (no HEAD) must not sweep unmanaged files.

    Reproduces the no-HEAD branch bug: after ``git add -A`` on a repo with no commits,
    ``repo.index.diff(None)`` (index-vs-worktree) is empty, so the old code left ``to_reset``
    as ``[]`` and every staged file was committed — including stray.txt.  The fix enumerates
    ``repo.index.entries`` instead.
    """
    from git import Repo

    from flowfile_core.project import git_ops

    if not git_ops.git_available():
        pytest.skip("git not available")

    root = tmp_path / "repo"
    root.mkdir()
    git_ops.init(root)

    (root / "project.yaml").write_text("name: test\n", encoding="utf-8")
    (root / "flows").mkdir()
    (root / "flows" / "a.flow.yaml").write_text("version: 1\n", encoding="utf-8")
    (root / "stray.txt").write_text("not a managed file\n", encoding="utf-8")
    (root / ".env").write_text("SECRET=hunter2\n", encoding="utf-8")

    sha = git_ops.commit_all(root, "init")
    assert sha, "commit_all must produce a commit even on first call"

    repo = Repo(str(root))
    committed = {item.path for item in repo.commit(sha).tree.traverse() if item.type == "blob"}

    assert "stray.txt" not in committed, "stray.txt must not appear in the initial commit"
    assert ".env" not in committed, ".env must not appear in the initial commit"
    assert "project.yaml" in committed, "managed project.yaml must be committed"
    assert "flows/a.flow.yaml" in committed, "managed flows/ file must be committed"


def test_init_and_save_version_create_git_history(tmp_path):
    from flowfile_core.project import git_ops

    if not git_ops.git_available():
        pytest.skip("git not available")
    project_sync.close_project(OWNER)
    conn = "proj_db_git"
    _make_connection(conn, "pw")
    root = tmp_path / "project"
    try:
        project_sync.init_project(str(root), "Git Test", OWNER)
        assert git_ops.is_repo(root)
        assert len(git_ops.log(root)) >= 1

        # "Save version" writes the new connection and commits it.
        _make_connection("proj_db_git2", "pw2")
        sha = project_sync.save_version(OWNER, "Add second connection")
        assert sha
        assert len(git_ops.log(root)) >= 2
    finally:
        _cleanup([conn, "proj_db_git2"], [])


# --- churn / naming-stability regressions (the reported bug) ------------------


def _make_flow_named(tmp_path: Path, flowfile_name: str, catalog_name: str, flow_id: int = 424242) -> str:
    """Create a flow whose internal flowfile_name differs from its catalog name (the demo's shape)."""
    handler = FlowfileHandler()
    handler.register_flow(schemas.FlowSettings(flow_id=flow_id, name=flowfile_name, path="."))
    graph = handler.get_flow(flow_id)
    graph.add_node_promise(input_schema.NodePromise(flow_id=flow_id, node_id=1, node_type="manual_input"))
    graph.add_manual_input(
        input_schema.NodeManualInput(
            flow_id=flow_id, node_id=1, raw_data_format=input_schema.RawData.from_pylist([{"a": 1}])
        )
    )
    flow_path = str(tmp_path / f"{flowfile_name}.yaml")
    graph.save_flow(flow_path)
    auto_register_flow(flow_path, catalog_name, OWNER)
    with get_db_context() as db:
        reg = db.query(FlowRegistration).filter_by(flow_path=flow_path).first()
        assert reg is not None
        return reg.flow_uuid


def _delete_flow(flow_uuid: str) -> None:
    with get_db_context() as db:
        reg = db.query(FlowRegistration).filter_by(flow_uuid=flow_uuid).first()
        if reg is None:
            return
        svc = CatalogService(SQLAlchemyCatalogRepository(db))
        svc.delete_flow(reg.id, delete_file=True)


# --- namespace placement / projection (the catalog-mirroring feature) ----------


def _make_flow_in_namespace(
    tmp_path: Path, flowfile_name: str, catalog: str, schema: str, flow_id: int = 424242
) -> tuple[str, int, int]:
    """Build a flow and register it under an explicit custom ``catalog > schema`` (not Local Flows)."""
    handler = FlowfileHandler()
    handler.register_flow(schemas.FlowSettings(flow_id=flow_id, name=flowfile_name, path="."))
    graph = handler.get_flow(flow_id)
    graph.add_node_promise(input_schema.NodePromise(flow_id=flow_id, node_id=1, node_type="manual_input"))
    graph.add_manual_input(
        input_schema.NodeManualInput(
            flow_id=flow_id, node_id=1, raw_data_format=input_schema.RawData.from_pylist([{"a": 1}])
        )
    )
    flow_path = str(tmp_path / f"{flowfile_name}.yaml")
    graph.save_flow(flow_path)
    with get_db_context() as db:
        svc = CatalogService(SQLAlchemyCatalogRepository(db))
        cat = svc.repo.get_namespace_by_name(catalog, None) or svc.create_namespace(name=catalog, owner_id=OWNER)
        sch = svc.repo.get_namespace_by_name(schema, cat.id) or svc.create_namespace(
            name=schema, owner_id=OWNER, parent_id=cat.id
        )
        reg = FlowRegistration(name=flowfile_name, flow_path=flow_path, namespace_id=sch.id, owner_id=OWNER)
        db.add(reg)
        db.commit()
        db.refresh(reg)
        return reg.flow_uuid, sch.id, cat.id


def _unlink_projected_flow(root: Path, flow_uuid: str) -> None:
    """Drop one flow's projected file, as a version without that flow (but with others) would look."""
    for p in (root / "flows").glob("*.flow.yaml"):
        if (yaml.safe_load(p.read_text(encoding="utf-8")) or {}).get("flow_uuid") == flow_uuid:
            p.unlink()


def _cleanup_custom_namespaces(catalog_names: list[str]) -> None:
    with get_db_context() as db:
        for cat_name in catalog_names:
            cat = db.query(CatalogNamespace).filter_by(name=cat_name, parent_id=None).first()
            if cat is None:
                continue
            ids = [cat.id] + [c.id for c in db.query(CatalogNamespace).filter_by(parent_id=cat.id).all()]
            db.query(FlowRegistration).filter(FlowRegistration.namespace_id.in_(ids)).delete(synchronize_session=False)
            db.query(CatalogNamespace).filter(CatalogNamespace.id.in_(ids)).delete(synchronize_session=False)
            db.commit()


def test_custom_namespace_round_trips_on_clean_db(tmp_path):
    project_sync.close_project(OWNER)
    flow_uuid, schema_id, catalog_id = _make_flow_in_namespace(tmp_path, "ns_flow", "Analytics", "Marts")
    root = tmp_path / "project"
    try:
        project_sync.init_project(str(root), "NS Test", OWNER)
        # The flow file carries its catalog placement by name.
        doc = yaml.safe_load((root / "flows" / "ns_flow.flow.yaml").read_text(encoding="utf-8"))
        assert doc["namespace"] == {"catalog": "Analytics", "schema": "Marts"}
        # namespaces.yaml mirrors the catalog tree: custom Analytics > Marts plus seeded system ones.
        cats = {c["catalog"]: c for c in yaml.safe_load((root / "namespaces.yaml").read_text(encoding="utf-8"))["namespaces"]}
        assert {s["name"] for s in cats["Analytics"]["schemas"]} == {"Marts"}
        assert not cats["Analytics"].get("is_public")
        assert cats["General"].get("is_public") is True  # seeded system namespaces are listed too

        # Simulate a fresh machine: close the project (files stay committed), drop the flow + custom
        # namespaces from the DB, then rebuild from the files.
        project_sync.close_project(OWNER)
        _delete_flow(flow_uuid)
        _cleanup_custom_namespaces(["Analytics"])
        with get_db_context() as db:
            assert db.get(CatalogNamespace, schema_id) is None

        from flowfile_core.project.importer import import_project

        import_project(root, OWNER)

        with get_db_context() as db:
            reg = db.query(FlowRegistration).filter_by(flow_uuid=flow_uuid).first()
            assert reg is not None
            ns = db.get(CatalogNamespace, reg.namespace_id)
            assert ns is not None and ns.name == "Marts"  # restored in place, NOT Local Flows
            parent = db.get(CatalogNamespace, ns.parent_id)
            assert parent is not None and parent.name == "Analytics"
    finally:
        _delete_flow(flow_uuid)
        _cleanup_custom_namespaces(["Analytics"])
        project_sync.close_project(OWNER)


def test_namespaced_flow_projection_round_trips_byte_identical(tmp_path):
    project_sync.close_project(OWNER)
    flow_uuid, _, _ = _make_flow_in_namespace(tmp_path, "det_ns_flow", "DetCat", "DetSchema")
    root = tmp_path / "project"

    def snap() -> dict[str, bytes]:
        s = _snapshot(root)
        ns = root / "namespaces.yaml"
        if ns.exists():
            s["namespaces.yaml"] = ns.read_bytes()
        return s

    try:
        project_sync.init_project(str(root), "Det NS Test", OWNER)
        snap1 = snap()
        write_export(root, OWNER)
        assert snap() == snap1, "re-projecting an unchanged namespaced flow must be byte-identical"

        from flowfile_core.project.importer import import_project

        import_project(root, OWNER)
        write_export(root, OWNER)
        assert snap() == snap1, "project->import->project must round-trip with a namespaced flow"
    finally:
        _delete_flow(flow_uuid)
        _cleanup_custom_namespaces(["DetCat"])
        project_sync.close_project(OWNER)


def test_reload_prunes_emptied_custom_namespace(tmp_path):
    project_sync.close_project(OWNER)
    flow_uuid, _, _ = _make_flow_in_namespace(tmp_path, "del_flow", "DelCat", "DelSchema")
    # A version that keeps another flow: a flows folder with no file at all is not pruned.
    keep_uuid = _make_flow_named(tmp_path, "del_keep_flow", "del_keep_flow", flow_id=424243)
    root = tmp_path / "project"
    try:
        project_sync.init_project(str(root), "Del Test", OWNER)
        assert (root / "flows" / "del_flow.flow.yaml").exists()

        # Simulate restoring a version that no longer has the flow or its custom namespace.
        _unlink_projected_flow(root, flow_uuid)
        from flowfile_core.project.normalize import write_yaml

        write_yaml(root / "namespaces.yaml", {"namespaces": []})

        project_sync.reload_from_disk(OWNER, force=True)

        with get_db_context() as db:
            assert db.query(FlowRegistration).filter_by(flow_uuid=flow_uuid).first() is None
            assert db.query(CatalogNamespace).filter_by(name="DelSchema").first() is None
            assert db.query(CatalogNamespace).filter_by(name="DelCat", parent_id=None).first() is None
            # The built-in namespaces are never pruned.
            general = db.query(CatalogNamespace).filter_by(name="General", parent_id=None).first()
            assert general is not None
            assert db.query(CatalogNamespace).filter_by(name="Local Flows", parent_id=general.id).first() is not None
            assert db.query(FlowRegistration).filter_by(flow_uuid=keep_uuid).first() is not None
    finally:
        _delete_flow(flow_uuid)
        _delete_flow(keep_uuid)
        _cleanup_custom_namespaces(["DelCat"])
        project_sync.close_project(OWNER)


def test_flow_move_reprojects_namespace(tmp_path):
    project_sync.close_project(OWNER)
    flow_uuid, _, catalog_id = _make_flow_in_namespace(tmp_path, "mv_flow", "MoveCat", "SchemaA")
    root = tmp_path / "project"
    try:
        project_sync.init_project(str(root), "Move Test", OWNER)
        doc = yaml.safe_load((root / "flows" / "mv_flow.flow.yaml").read_text(encoding="utf-8"))
        assert doc["namespace"] == {"catalog": "MoveCat", "schema": "SchemaA"}

        with get_db_context() as db:
            svc = CatalogService(SQLAlchemyCatalogRepository(db))
            schema_b_id = svc.create_namespace(name="SchemaB", owner_id=OWNER, parent_id=catalog_id).id
            reg = db.query(FlowRegistration).filter_by(flow_uuid=flow_uuid).first()
            svc.update_flow(registration_id=reg.id, requesting_user_id=OWNER, namespace_id=schema_b_id)

        project_sync.save_version(OWNER, "move")
        doc = yaml.safe_load((root / "flows" / "mv_flow.flow.yaml").read_text(encoding="utf-8"))
        assert doc["namespace"] == {"catalog": "MoveCat", "schema": "SchemaB"}
    finally:
        _delete_flow(flow_uuid)
        _cleanup_custom_namespaces(["MoveCat"])
        project_sync.close_project(OWNER)


def test_public_namespace_recreated_on_import(tmp_path):
    """A public schema that isn't seeded on this machine (e.g. a demo-seeded catalog) must be
    recreated on import — not skipped — so flows/tables land in their real schema."""
    project_sync.close_project(OWNER)
    flow_uuid, _, _ = _make_flow_in_namespace(tmp_path, "demo_flow", "DemoCat", "demo_schema")
    root = tmp_path / "project"
    try:
        project_sync.init_project(str(root), "Public NS Test", OWNER)
        # Mark the catalog + schema public, as a demo-seeded namespace would be, then re-project.
        with get_db_context() as db:
            for nm in ("DemoCat", "demo_schema"):
                db.query(CatalogNamespace).filter_by(name=nm).first().is_public = True
            db.commit()
        write_export(root, OWNER)
        cats = {c["catalog"]: c for c in yaml.safe_load((root / "namespaces.yaml").read_text(encoding="utf-8"))["namespaces"]}
        assert cats["DemoCat"]["is_public"] is True

        # Fresh machine: the public namespaces don't exist; rebuild from files.
        project_sync.close_project(OWNER)
        _delete_flow(flow_uuid)
        _cleanup_custom_namespaces(["DemoCat"])
        with get_db_context() as db:
            assert db.query(CatalogNamespace).filter_by(name="demo_schema").first() is None

        from flowfile_core.project.importer import import_project

        import_project(root, OWNER)

        with get_db_context() as db:
            cat = db.query(CatalogNamespace).filter_by(name="DemoCat", parent_id=None).first()
            assert cat is not None and cat.is_public is True  # recreated, is_public preserved
            sch = db.query(CatalogNamespace).filter_by(name="demo_schema", parent_id=cat.id).first()
            assert sch is not None and sch.is_public is True
            reg = db.query(FlowRegistration).filter_by(flow_uuid=flow_uuid).first()
            assert reg is not None and reg.namespace_id == sch.id  # flow lands in its real schema
    finally:
        _delete_flow(flow_uuid)
        _cleanup_custom_namespaces(["DemoCat"])
        project_sync.close_project(OWNER)


def test_flow_filed_by_flowfile_name_with_catalog_label(tmp_path):
    project_sync.close_project(OWNER)
    flow_uuid = _make_flow_named(tmp_path, "fa_internal", "FA Catalog")
    root = tmp_path / "project"
    try:
        project_sync.init_project(str(root), "FileName Test", OWNER)
        # Filed by the intrinsic flowfile_name, NOT the catalog name; no suffixed duplicate.
        assert (root / "flows" / "fa_internal.flow.yaml").exists()
        assert not (root / "flows" / "FA_Catalog.flow.yaml").exists()
        assert list((root / "flows").glob("fa_internal_*.flow.yaml")) == []
        doc = yaml.safe_load((root / "flows" / "fa_internal.flow.yaml").read_text(encoding="utf-8"))
        assert doc["catalog_name"] == "FA Catalog"
        assert doc["flowfile_name"] == "fa_internal"
    finally:
        _delete_flow(flow_uuid)
        project_sync.close_project(OWNER)


def test_no_rename_churn_after_restore(tmp_path):
    from flowfile_core.project import git_ops

    if not git_ops.git_available():
        pytest.skip("git not available")
    project_sync.close_project(OWNER)
    flow_uuid = _make_flow_named(tmp_path, "fb_internal", "FB Catalog", flow_id=424242)
    root = tmp_path / "project"
    try:
        project_sync.init_project(str(root), "Churn Test", OWNER)
        sha_v1 = git_ops.head_sha(root)
        before = (root / "flows" / "fb_internal.flow.yaml").read_bytes()

        second_uuid = _make_flow_named(tmp_path, "fb_second", "FB Second", flow_id=424243)
        project_sync.save_version(OWNER, "add second")
        assert (root / "flows" / "fb_second.flow.yaml").exists()

        # Restore to v1, then Save again — the original bug surfaced on this post-restore save.
        project_sync.restore_version(OWNER, sha_v1, "v1")
        project_sync.save_version(OWNER, "after restore")

        # No rename churn: same single file, byte-identical, no suffixed twin, second flow pruned.
        assert (root / "flows" / "fb_internal.flow.yaml").read_bytes() == before
        assert list((root / "flows").glob("fb_internal_*.flow.yaml")) == []
        assert list((root / "flows").glob("fb_second*.flow.yaml")) == []
        # Catalog display name preserved across the round-trip.
        with get_db_context() as db:
            reg = db.query(FlowRegistration).filter_by(flow_uuid=flow_uuid).first()
            assert reg is not None and reg.name == "FB Catalog"
    finally:
        _delete_flow(flow_uuid)
        project_sync.close_project(OWNER)


def test_import_does_not_register_editor_session(tmp_path):
    """Project import must load flows into the registry but NOT open them in the owner's editor
    session — otherwise every flow auto-opens on the canvas after open/restore/reload."""
    from flowfile_core import flow_file_handler
    from flowfile_core.project.importer import import_project

    project_sync.close_project(OWNER)
    flow_uuid = _make_flow_named(tmp_path, "gd_internal", "GD Catalog")
    root = tmp_path / "project"
    runtime_path = None
    try:
        project_sync.init_project(str(root), "Session Test", OWNER)
        import_project(root, OWNER)
        with get_db_context() as db:
            runtime_path = db.query(FlowRegistration).filter_by(flow_uuid=flow_uuid).first().flow_path
        loaded = [
            f for f in flow_file_handler.flowfile_flows if f.flow_settings and f.flow_settings.path == runtime_path
        ]
        assert loaded, "import must load the flow into the global registry"
        flow_id = loaded[0].flow_id
        # Loaded globally — editor/run routes call get_flow() without a user_id...
        assert flow_file_handler.get_flow(flow_id) is not None
        # ...but the import must NOT open an editor session (no auto-open on the canvas).
        assert not flow_file_handler.user_has_flow(OWNER, flow_id)
    finally:
        if runtime_path:
            flow_file_handler.evict_flow_by_path(runtime_path)
        _delete_flow(flow_uuid)
        project_sync.close_project(OWNER)


def test_restore_evicts_pruned_open_flow_from_handler(tmp_path):
    """A flow the user had open before a restore that prunes it must be evicted from the in-memory
    handler, not linger as a ghost session that 404/500s the editor."""
    from flowfile_core import flow_file_handler
    from flowfile_core.project import git_ops

    if not git_ops.git_available():
        pytest.skip("git not available")
    project_sync.close_project(OWNER)
    flow_uuid = _make_flow_named(tmp_path, "ge_internal", "GE Catalog", flow_id=424242)
    second_path = str(tmp_path / "ge_second.yaml")
    second_uuid = None
    root = tmp_path / "project"
    try:
        project_sync.init_project(str(root), "Evict Test", OWNER)
        sha_v1 = git_ops.head_sha(root)

        second_uuid = _make_flow_named(tmp_path, "ge_second", "GE Second", flow_id=424243)
        project_sync.save_version(OWNER, "add second")

        # Simulate the user explicitly opening the second flow (registers an editor session).
        opened_id = flow_file_handler.import_flow(second_path, user_id=OWNER)
        assert flow_file_handler.user_has_flow(OWNER, opened_id)

        # Restore to v1 (which has no second flow) → it must be pruned AND evicted from the handler.
        project_sync.restore_version(OWNER, sha_v1, "v1")
        assert flow_file_handler.get_flow(opened_id) is None
        assert not flow_file_handler.user_has_flow(OWNER, opened_id)
    finally:
        flow_file_handler.evict_flow_by_path(second_path)
        _delete_flow(flow_uuid)
        if second_uuid:
            _delete_flow(second_uuid)
        project_sync.close_project(OWNER)


def test_save_version_prunes_orphan_file(tmp_path):
    project_sync.close_project(OWNER)
    flow_uuid = _make_flow_named(tmp_path, "fc_internal", "FC Catalog")
    root = tmp_path / "project"
    try:
        project_sync.init_project(str(root), "Prune Test", OWNER)
        assert (root / "flows" / "fc_internal.flow.yaml").exists()

        _delete_flow(flow_uuid)
        project_sync.save_version(OWNER, "removed flow")
        # Exact-mirror: the orphaned project file is swept on Save version.
        assert not (root / "flows" / "fc_internal.flow.yaml").exists()
    finally:
        project_sync.close_project(OWNER)


def test_root_commit_changes_lists_files(tmp_path):
    from flowfile_core.project import git_ops

    if not git_ops.git_available():
        pytest.skip("git not available")
    project_sync.close_project(OWNER)
    flow_uuid = _make_flow_named(tmp_path, "fd_internal", "FD Catalog")
    root = tmp_path / "project"
    try:
        project_sync.init_project(str(root), "Root Diff Test", OWNER)
        sha = git_ops.head_sha(root)
        changes = git_ops.changes_in(root, sha)
        # The initial commit must list its files (not show an empty "No file changes").
        assert changes
        paths = {c["path"] for c in changes}
        assert "project.yaml" in paths
        assert any(p.startswith("flows/") for p in paths)
    finally:
        _delete_flow(flow_uuid)
        project_sync.close_project(OWNER)


# --- catalog tables + models (the catalog-data versioning feature) --------------


def _reg_id(flow_uuid: str) -> int:
    with get_db_context() as db:
        return db.query(FlowRegistration).filter_by(flow_uuid=flow_uuid).first().id


def _make_table(name: str, namespace_id: int | None = None) -> tuple[int, Path]:
    """Write a real managed Delta table and register it (under the active project if one is open)."""
    import polars as pl

    table_dir = storage.catalog_tables_directory / f"{name}_{uuid4().hex[:8]}"
    df = pl.DataFrame({"id": [1, 2], "label": ["a", "b"]})
    df.write_delta(str(table_dir), mode="overwrite")
    schema = [{"name": c, "dtype": str(dt)} for c, dt in df.schema.items()]
    size = sum(p.stat().st_size for p in table_dir.rglob("*") if p.is_file())
    with get_db_context() as db:
        svc = CatalogService(SQLAlchemyCatalogRepository(db))
        out = svc.register_table_from_data(
            name=name,
            table_path=str(table_dir),
            owner_id=OWNER,
            namespace_id=namespace_id,
            storage_format="delta",
            schema=schema,
            row_count=df.height,
            column_count=df.width,
            size_bytes=size,
        )
    return out.id, table_dir


def _make_sql_view(name: str, sql_query: str) -> int:
    schema = [{"name": "id", "dtype": "Int64"}]
    with get_db_context() as db:
        repo = SQLAlchemyCatalogRepository(db)
        table = CatalogTable(
            name=name,
            owner_id=OWNER,
            file_path=None,
            storage_format="delta",
            table_type="virtual",
            sql_query=sql_query,
            schema_json=json.dumps(schema),
            column_count=len(schema),
        )
        repo.create_table(table)
        return table.id


def _make_flow_virtual(name: str, producer_reg_id: int) -> int:
    schema = [{"name": "id", "dtype": "Int64"}]
    with get_db_context() as db:
        repo = SQLAlchemyCatalogRepository(db)
        table = CatalogTable(
            name=name,
            owner_id=OWNER,
            file_path=None,
            storage_format="delta",
            table_type="virtual",
            producer_registration_id=producer_reg_id,
            schema_json=json.dumps(schema),
            column_count=len(schema),
        )
        repo.create_table(table)
        return table.id


def _make_artifact(name: str, src_reg_id: int, version: int = 1) -> int:
    with get_db_context() as db:
        artifact = GlobalArtifact(
            name=name,
            owner_id=OWNER,
            version=version,
            status="active",
            source_registration_id=src_reg_id,
            serialization_format="joblib",
            python_type="sklearn.tree.DecisionTreeClassifier",
            tags=json.dumps(["ml"]),
        )
        db.add(artifact)
        db.commit()
        db.refresh(artifact)
        return artifact.id


def _tables_yaml(root: Path) -> dict:
    entries = (yaml.safe_load(f.read_text(encoding="utf-8")) for f in sorted((root / "tables").glob("*.table.yaml")))
    return {t["name"]: t for t in entries}


def _drop_table_files(root: Path) -> None:
    for f in (root / "tables").glob("*.table.yaml"):
        f.unlink()


def _models_yaml(root: Path) -> dict:
    data = yaml.safe_load((root / "models.yaml").read_text(encoding="utf-8"))
    return {(m["name"], m["version"]): m for m in data["models"]}


def _get_table_out(name: str, namespace_id: int | None = None):
    with get_db_context() as db:
        svc = CatalogService(SQLAlchemyCatalogRepository(db))
        t = svc.repo.get_table_by_name(name, namespace_id)
        return svc.get_table(t.id) if t else None


def _delete_table_row_only(name: str) -> None:
    with get_db_context() as db:
        svc = CatalogService(SQLAlchemyCatalogRepository(db))
        for t in db.query(CatalogTable).filter_by(name=name).all():
            svc.delete_table(t.id, delete_file=False)


def _delete_tables_by_name(name: str) -> None:
    with get_db_context() as db:
        svc = CatalogService(SQLAlchemyCatalogRepository(db))
        for t in db.query(CatalogTable).filter_by(name=name).all():
            try:
                svc.delete_table(t.id, delete_file=True)
            except Exception:
                pass


def _delete_artifacts(name: str) -> None:
    with get_db_context() as db:
        db.query(GlobalArtifact).filter_by(name=name).delete()
        db.commit()


def test_table_projection_deterministic_and_stub_free(tmp_path):
    project_sync.close_project(OWNER)
    name = f"proj_tbl_{uuid4().hex[:6]}"
    _, table_dir = _make_table(name)
    root = tmp_path / "project"
    try:
        project_sync.init_project(str(root), "Tbl Det", OWNER)
        entry = _tables_yaml(root)[name]
        assert entry["table_type"] == "physical"
        assert entry["pointer"] == {"type": "managed", "name": table_dir.name}
        assert {c["name"] for c in entry["schema"]} == {"id", "label"}
        # Volatile data stats + the absolute path are stripped (a data write must not churn the file).
        assert "row_count" not in entry and "size_bytes" not in entry and "file_path" not in entry

        snap1 = _snapshot(root)
        write_export(root, OWNER)
        assert _snapshot(root) == snap1, "re-projecting an unchanged table must be byte-identical"
    finally:
        _delete_tables_by_name(name)
        project_sync.close_project(OWNER)


def _to_format_3_layout(root: Path) -> None:
    """Rewrite the folder as format 3 held it: every table in the one root ``tables.yaml``."""
    from flowfile_core.project.normalize import write_yaml

    files = sorted((root / "tables").glob("*.table.yaml"))
    entries = [yaml.safe_load(f.read_text(encoding="utf-8")) for f in files]
    write_yaml(root / "tables.yaml", {"tables": entries})
    for f in files:
        f.unlink()
    (root / "tables").rmdir()
    project = yaml.safe_load((root / "project.yaml").read_text(encoding="utf-8"))
    write_yaml(root / "project.yaml", {**project, "project_format": 3})


def test_a_format_3_folder_opens_unchanged_and_the_next_save_converts_it(tmp_path):
    from flowfile_core.project import git_ops

    if not git_ops.git_available():
        pytest.skip("git not available")
    project_sync.close_project(OWNER)
    name = f"f3_tbl_{uuid4().hex[:6]}"
    table_id, _ = _make_table(name)
    root = tmp_path / "project"
    try:
        project_sync.init_project(str(root), "Tbl F3", OWNER)
        files = {f.name: f.read_bytes() for f in (root / "tables").glob("*.table.yaml")}
        assert any(name in n for n in files)
        _to_format_3_layout(root)
        git_ops.commit_all(root, "as format 3 held it")
        project_sync.close_project(OWNER)

        _, result = project_sync.open_project(str(root), OWNER)
        assert result.by_kind["tables"] >= 1
        with get_db_context() as db:
            assert SQLAlchemyCatalogRepository(db).get_table_by_name(name, None).id == table_id
        assert project_sync.unsaved_changes(OWNER) == []
        assert project_sync.plan(OWNER) == []
        assert (root / "tables.yaml").exists() and not (root / "tables").exists()

        project_sync.save_version(OWNER, "converted")
        assert not (root / "tables.yaml").exists()
        assert {f.name: f.read_bytes() for f in (root / "tables").glob("*.table.yaml")} == files
        assert yaml.safe_load((root / "project.yaml").read_text(encoding="utf-8"))["project_format"] == 4
        assert not git_ops.is_dirty(root)
        assert project_sync.unsaved_changes(OWNER) == []
    finally:
        _delete_tables_by_name(name)
        project_sync.close_project(OWNER)


def test_restoring_a_format_3_version_commits_the_folder_at_format_4(tmp_path):
    from flowfile_core.project import git_ops

    if not git_ops.git_available():
        pytest.skip("git not available")
    project_sync.close_project(OWNER)
    name = f"f3_rst_{uuid4().hex[:6]}"
    _make_table(name)
    root = tmp_path / "project"
    try:
        project_sync.init_project(str(root), "Tbl F3 restore", OWNER)
        _to_format_3_layout(root)
        older = git_ops.commit_all(root, "as format 3 held it")
        project_sync.save_version(OWNER, "converted")

        project_sync.restore_version(OWNER, older)
        head = git_ops.read_tree_at(root, "HEAD")
        assert yaml.safe_load(head["project.yaml"])["project_format"] == 4
        assert "tables.yaml" not in head
        assert any(name in path for path in head if path.startswith("tables/"))
        assert not git_ops.is_dirty(root)
    finally:
        _delete_tables_by_name(name)
        project_sync.close_project(OWNER)


def test_a_recovery_point_of_a_format_3_folder_is_committed_at_format_4(tmp_path):
    from flowfile_core.project import git_ops

    if not git_ops.git_available():
        pytest.skip("git not available")
    project_sync.close_project(OWNER)
    name, added = f"f3_rec_{uuid4().hex[:6]}", f"f3_new_{uuid4().hex[:6]}"
    added_dir = None
    _make_table(name)
    root = tmp_path / "project"
    try:
        project_sync.init_project(str(root), "Tbl F3 recovery", OWNER)
        _to_format_3_layout(root)
        git_ops.commit_all(root, "as format 3 held it")
        _, added_dir = _make_table(added)

        result = project_sync.reload_from_disk(OWNER, force=True)
        kept = git_ops.read_tree_at(root, result.recovery_sha)
        assert yaml.safe_load(kept["project.yaml"])["project_format"] == 4
        assert "tables.yaml" not in kept
        assert any(added in path for path in kept if path.startswith("tables/"))
        # A reload writes no export, so the folder itself stays as the older format left it.
        assert yaml.safe_load((root / "project.yaml").read_text(encoding="utf-8"))["project_format"] == 3
    finally:
        _delete_tables_by_name(name)
        _delete_tables_by_name(added)
        if added_dir is not None:
            shutil.rmtree(added_dir, ignore_errors=True)
        project_sync.close_project(OWNER)


def test_a_table_removed_by_hand_from_a_format_3_tables_yaml_is_an_edit_a_save_refuses(tmp_path):
    from fastapi import HTTPException

    from flowfile_core.project import git_ops
    from flowfile_core.project.normalize import write_yaml

    if not git_ops.git_available():
        pytest.skip("git not available")
    project_sync.close_project(OWNER)
    name = f"f3_edit_{uuid4().hex[:6]}"
    _make_table(name)
    root = tmp_path / "project"
    try:
        project_sync.init_project(str(root), "Tbl F3 edit", OWNER)
        _to_format_3_layout(root)
        git_ops.commit_all(root, "as format 3 held it")
        listed = yaml.safe_load((root / "tables.yaml").read_text(encoding="utf-8"))["tables"]
        write_yaml(root / "tables.yaml", {"tables": [t for t in listed if t["name"] != name]})

        assert project_sync.external_edits(OWNER) is True
        with pytest.raises(HTTPException) as refused:
            project_sync.save_version(OWNER, "would undo the edit")
        assert refused.value.status_code == 409
        assert refused.value.detail["code"] == "FOLDER_EDITED"
        assert [c["path"] for c in refused.value.detail["changes"]] == ["tables.yaml"]
        assert (root / "tables.yaml").exists() and not (root / "tables").exists()
    finally:
        _delete_tables_by_name(name)
        project_sync.close_project(OWNER)


def test_table_file_names_stay_short_distinct_and_readable():
    long_key = ("c" * 80, "s" * 80, "t" * 90)
    upper = (None, None, "X")
    taken_by_a_name = (None, None, f"x_{projection._key_digest(upper)[:8]}")
    keys = [long_key, ("sales", None, "Orders"), ("sales", None, "orders"), ("販売", None, "売上")]
    keys += [upper, (None, None, "x"), taken_by_a_name]
    stems = projection._table_stems(keys)

    assert len(stems[long_key]) <= projection._TABLE_STEM_MAX
    assert stems[long_key].endswith(projection._key_digest(long_key)[:8])
    # The all-lowercase twin keeps the plain name, so adding a capitalised one renames no existing file.
    assert stems[("sales", None, "orders")] == "sales.orders"
    assert stems[("sales", None, "Orders")].startswith("sales.Orders_")
    assert re.fullmatch(r"[0-9a-f]{8}\.[0-9a-f]{8}", stems[("販売", None, "売上")])
    # A hashed stem another table's name already holds grows its hash instead of sharing the file.
    assert stems[taken_by_a_name] == taken_by_a_name[2]
    assert len({stem.casefold() for stem in stems.values()}) == len(keys)


def test_tables_sharing_a_catalog_schema_and_name_export_the_oldest_once():
    name = f"dup_{uuid4().hex[:6]}"
    _make_sql_view(name, "SELECT 1 AS id")
    _make_sql_view(name, "SELECT 2 AS id")
    try:
        with get_db_context() as db:
            tree = projection.export_tables(db, OWNER)
        mine = {path: yaml.safe_load(text) for path, text in tree.items() if yaml.safe_load(text)["name"] == name}
        assert list(mine) == [f"tables/{name}.table.yaml"]
        assert mine[f"tables/{name}.table.yaml"]["sql_query"] == "SELECT 1 AS id"
    finally:
        _delete_tables_by_name(name)


def test_table_round_trips_and_rebuilds_from_schema(tmp_path):
    import polars as pl

    from flowfile_core.project.importer import import_project

    project_sync.close_project(OWNER)
    name = f"rt_tbl_{uuid4().hex[:6]}"
    _, table_dir = _make_table(name)
    root = tmp_path / "project"
    try:
        project_sync.init_project(str(root), "Tbl RT", OWNER)
        project_sync.close_project(OWNER)

        # Same machine, data present: re-import re-points to the existing Delta dir (data untouched).
        _delete_table_row_only(name)
        import_project(root, OWNER)
        out = _get_table_out(name)
        assert out is not None and out.file_exists is True
        assert {c.name for c in out.schema_columns} == {"id", "label"}
        assert pl.read_delta(str(table_dir)).height == 2

        # Fresh machine, data gone: re-import rebuilds a real 0-row Delta from the stored schema.
        _delete_table_row_only(name)
        shutil.rmtree(table_dir)
        import_project(root, OWNER)
        out = _get_table_out(name)
        assert out is not None and out.file_exists is True  # rebuilt + queryable, not a dangling stub
        assert {c.name for c in out.schema_columns} == {"id", "label"}
        rebuilt = pl.read_delta(str(table_dir))
        assert rebuilt.height == 0 and set(rebuilt.columns) == {"id", "label"}
    finally:
        _delete_tables_by_name(name)
        project_sync.close_project(OWNER)


def test_sql_view_round_trips_without_sql_and_excludes_flow_virtual(tmp_path):
    from flowfile_core.project.importer import import_project

    project_sync.close_project(OWNER)
    view = f"v_{uuid4().hex[:6]}"
    flow_virtual = f"fv_{uuid4().hex[:6]}"
    flow_uuid, _ = _make_flow(tmp_path, f"vt_flow_{uuid4().hex[:6]}")
    query = "SELECT id FROM nonexistent_source"
    _make_sql_view(view, query)
    _make_flow_virtual(flow_virtual, _reg_id(flow_uuid))
    root = tmp_path / "project"
    try:
        project_sync.init_project(str(root), "View Test", OWNER)
        names = _tables_yaml(root)
        assert view in names and names[view]["table_type"] == "virtual"
        assert names[view]["sql_query"] == query
        assert flow_virtual not in names  # flow-produced virtual table is excluded

        # Re-import on a clean DB must NOT execute the SQL (the upstream doesn't exist).
        project_sync.close_project(OWNER)
        _delete_tables_by_name(view)
        import_project(root, OWNER)
        with get_db_context() as db:
            t = SQLAlchemyCatalogRepository(db).get_table_by_name(view, None)
            assert t is not None and t.table_type == "virtual" and t.sql_query == query
            assert {c["name"] for c in json.loads(t.schema_json)} == {"id"}
    finally:
        _delete_tables_by_name(view)
        _delete_tables_by_name(flow_virtual)
        _delete_flow(flow_uuid)
        project_sync.close_project(OWNER)


def test_model_round_trips_and_upserts_by_version(tmp_path):
    from flowfile_core.project.importer import import_project

    project_sync.close_project(OWNER)
    model = f"mdl_{uuid4().hex[:6]}"
    flow_uuid, _ = _make_flow(tmp_path, f"mdl_flow_{uuid4().hex[:6]}")
    _make_artifact(model, _reg_id(flow_uuid), version=1)
    root = tmp_path / "project"
    try:
        project_sync.init_project(str(root), "Model Test", OWNER)
        m = _models_yaml(root)[(model, 1)]
        assert m["source_flow_uuid"] == flow_uuid and m["serialization_format"] == "joblib"
        assert "storage_key" not in m and "sha256" not in m and "size_bytes" not in m

        project_sync.close_project(OWNER)
        _delete_artifacts(model)
        import_project(root, OWNER)
        import_project(root, OWNER)  # twice: upsert by version must not bloat
        with get_db_context() as db:
            rows = db.query(GlobalArtifact).filter_by(name=model).all()
            assert len(rows) == 1 and rows[0].version == 1 and rows[0].status == "active"
    finally:
        _delete_artifacts(model)
        _delete_flow(flow_uuid)
        project_sync.close_project(OWNER)


def test_import_does_not_resurrect_a_deleted_model(tmp_path):
    """A version deleted in the catalog must stay deleted across a project reload."""
    from flowfile_core.project.importer import import_project

    project_sync.close_project(OWNER)
    model = f"deleted_mdl_{uuid4().hex[:6]}"
    flow_uuid, _ = _make_flow(tmp_path, f"deleted_mdl_flow_{uuid4().hex[:6]}")
    _make_artifact(model, _reg_id(flow_uuid), version=1)
    root = tmp_path / "project"
    try:
        project_sync.init_project(str(root), "Deleted Model Test", OWNER)
        assert (model, 1) in _models_yaml(root)

        project_sync.close_project(OWNER)
        with get_db_context() as db:
            db.query(GlobalArtifact).filter_by(name=model).update({"status": "deleted"})
            db.commit()

        import_project(root, OWNER)
        with get_db_context() as db:
            rows = db.query(GlobalArtifact).filter_by(name=model).all()
            assert [r.status for r in rows] == ["deleted"]
    finally:
        _delete_artifacts(model)
        _delete_flow(flow_uuid)
        project_sync.close_project(OWNER)


def test_model_skipped_when_source_flow_absent(tmp_path):
    from flowfile_core.project.importer import import_project

    project_sync.close_project(OWNER)
    model = f"orphan_{uuid4().hex[:6]}"
    flow_uuid, _ = _make_flow(tmp_path, f"orphan_flow_{uuid4().hex[:6]}")
    _make_artifact(model, _reg_id(flow_uuid))
    root = tmp_path / "project"
    try:
        project_sync.init_project(str(root), "Orphan Test", OWNER)
        assert (model, 1) in _models_yaml(root)

        # Drop the source flow (from files + DB) and the artifact, then rebuild: the model can't import.
        project_sync.close_project(OWNER)
        for p in (root / "flows").glob("*.flow.yaml"):
            p.unlink()
        _delete_artifacts(model)
        _delete_flow(flow_uuid)
        import_project(root, OWNER)
        with get_db_context() as db:
            assert db.query(GlobalArtifact).filter_by(name=model).first() is None
    finally:
        _delete_artifacts(model)
        _delete_flow(flow_uuid)
        project_sync.close_project(OWNER)


def test_prune_keeps_table_data_and_model_blob(tmp_path):
    from flowfile_core.project.normalize import write_yaml

    project_sync.close_project(OWNER)
    name = f"keep_tbl_{uuid4().hex[:6]}"
    model = f"keep_mdl_{uuid4().hex[:6]}"
    flow_uuid, _ = _make_flow(tmp_path, f"keep_flow_{uuid4().hex[:6]}")
    _, table_dir = _make_table(name)
    _make_artifact(model, _reg_id(flow_uuid))
    root = tmp_path / "project"
    try:
        project_sync.init_project(str(root), "Keep Test", OWNER)
        # Remove only the table + model from the manifests; keep the flow.
        _drop_table_files(root)
        write_yaml(root / "models.yaml", {"models": []})
        project_sync.reload_from_disk(OWNER, force=True)

        with get_db_context() as db:
            # Table row pruned, but its Delta data is kept on disk.
            assert SQLAlchemyCatalogRepository(db).get_table_by_name(name, None) is None
            # Model soft-deleted (blob never touched), flow kept so it stays soft (not hard-deleted).
            rows = db.query(GlobalArtifact).filter_by(name=model).all()
            assert rows and all(r.status == "deleted" for r in rows)
            assert db.query(FlowRegistration).filter_by(flow_uuid=flow_uuid).first() is not None
        assert table_dir.exists() and (table_dir / "_delta_log").exists()
    finally:
        _delete_tables_by_name(name)
        _delete_artifacts(model)
        _delete_flow(flow_uuid)
        project_sync.close_project(OWNER)


def test_prune_removes_flow_with_its_artifact(tmp_path):
    from flowfile_core.project.normalize import write_yaml

    project_sync.close_project(OWNER)
    name = f"ord_tbl_{uuid4().hex[:6]}"
    model = f"ord_mdl_{uuid4().hex[:6]}"
    flow_uuid, schema_id, _ = _make_flow_in_namespace(tmp_path, f"ord_flow_{uuid4().hex[:6]}", "OrdCat", "OrdSchema")
    _, table_dir = _make_table(name, namespace_id=schema_id)
    _make_artifact(model, _reg_id(flow_uuid))
    # A version that keeps another flow: a flows folder with no file at all is not pruned.
    keep_uuid = _make_flow_named(tmp_path, "ord_keep_flow", "ord_keep_flow", flow_id=424243)
    root = tmp_path / "project"
    try:
        project_sync.init_project(str(root), "Ord Test", OWNER)
        # Restore to a version without the flow: flow + its artifact + table + custom namespace removed.
        _unlink_projected_flow(root, flow_uuid)
        _drop_table_files(root)
        write_yaml(root / "models.yaml", {"models": []})
        write_yaml(root / "namespaces.yaml", {"namespaces": []})

        project_sync.reload_from_disk(OWNER, force=True)  # must not raise FlowHasArtifactsError

        with get_db_context() as db:
            assert db.query(FlowRegistration).filter_by(flow_uuid=flow_uuid).first() is None
            assert SQLAlchemyCatalogRepository(db).get_table_by_name(name, schema_id) is None
            # Emptied custom namespace is deletable (table + flow pruned before it).
            assert db.query(CatalogNamespace).filter_by(name="OrdSchema").first() is None
            assert db.query(CatalogNamespace).filter_by(name="OrdCat", parent_id=None).first() is None
        assert table_dir.exists()  # data is kept even on a full prune
    finally:
        _delete_tables_by_name(name)
        _delete_artifacts(model)
        _delete_flow(flow_uuid)
        _delete_flow(keep_uuid)
        _cleanup_custom_namespaces(["OrdCat"])
        project_sync.close_project(OWNER)


# --- portable namespace references for catalog-writer / model nodes -------------


def test_namespace_resolver_by_full_name(tmp_path):
    project_sync.close_project(OWNER)
    try:
        with get_db_context() as db:
            svc = CatalogService(SQLAlchemyCatalogRepository(db))
            cat = svc.create_namespace(name="ResCat", owner_id=OWNER)
            sch = svc.create_namespace(name="ResSchema", owner_id=OWNER, parent_id=cat.id)
            cat_id, sch_id = cat.id, sch.id
        with get_db_context() as db:
            svc = CatalogService(SQLAlchemyCatalogRepository(db))
            assert svc.resolve_namespace_id_by_full_name("ResCat.ResSchema") == sch_id
            assert svc.resolve_namespace_id_by_full_name("ResCat") == cat_id
            assert svc.resolve_namespace_id_by_full_name("ResCat.Nope") is None
            assert svc.resolve_namespace_id_by_full_name("Nope.Nope") is None
            assert svc.resolve_namespace_id_by_full_name(None) is None
    finally:
        _cleanup_custom_namespaces(["ResCat"])


def test_flow_writer_projects_portable_namespace(tmp_path):
    project_sync.close_project(OWNER)
    flow_uuid, schema_id, _ = _make_flow_in_namespace(tmp_path, "wr_flow", "WrCat", "WrSchema")
    root = tmp_path / "project"
    # One writer carrying the portable name and the id, one with only the id, as the app writes them.
    with get_db_context() as db:
        flow_path = Path(db.query(FlowRegistration).filter_by(flow_uuid=flow_uuid).first().flow_path)
    doc = yaml.safe_load(flow_path.read_text(encoding="utf-8"))
    for node_id, full_name in ((99, "WrCat.WrSchema"), (98, None)):
        doc["nodes"].append(
            {
                "id": node_id,
                "type": "catalog_writer",
                "setting_input": {
                    "catalog_write_settings": {
                        "table_name": "out_tbl",
                        "namespace_id": schema_id,
                        "namespace_full_name": full_name,
                        "write_mode": "overwrite",
                    }
                },
            }
        )
    flow_path.write_text(yaml.safe_dump(doc), encoding="utf-8")
    try:
        project_sync.init_project(str(root), "Writer NS", OWNER)
        projected = yaml.safe_load((root / "flows" / "wr_flow.flow.yaml").read_text(encoding="utf-8"))
        nodes = projected["nodes"]
        writers = [n["setting_input"]["catalog_write_settings"] for n in nodes if n["type"] == "catalog_writer"]
        assert len(writers) == 2
        for ws in writers:
            assert ws["namespace_full_name"] == "WrCat.WrSchema"
            assert ws["namespace_id"] is None

        snap1 = _snapshot(root)
        write_export(root, OWNER)
        assert _snapshot(root) == snap1, "re-projection with a writer node must be byte-identical"
    finally:
        _delete_flow(flow_uuid)
        _cleanup_custom_namespaces(["WrCat"])
        project_sync.close_project(OWNER)


def _cloud_row(name: str):
    from flowfile_core.database.models import CloudStorageConnection

    with get_db_context() as db:
        return db.query(CloudStorageConnection).filter_by(connection_name=name, user_id=OWNER).one()


def test_cloud_connection_profile_and_session_token_round_trip(tmp_path):
    """Re-importing a project never switches an aws-cli connection's identity or drops a session token."""
    from flowfile_core.flowfile.database_connection_manager.db_connections import (
        delete_cloud_connection,
        get_cloud_connection_schema,
        store_cloud_connection,
    )
    from flowfile_core.project.importer import _import_cloud_connection
    from flowfile_core.project.models import SetupResult
    from flowfile_core.schemas.cloud_storage_schemas import FullCloudStorageConnection

    project_sync.close_project(OWNER)
    cli, key = "proj_cloud_cli", "proj_cloud_key"
    try:
        with get_db_context() as db:
            store_cloud_connection(
                db,
                FullCloudStorageConnection(
                    connection_name=cli, storage_type="s3", auth_method="aws-cli", aws_profile="analytics"
                ),
                OWNER,
            )
            store_cloud_connection(
                db,
                FullCloudStorageConnection(
                    connection_name=key,
                    storage_type="s3",
                    auth_method="access_key",
                    aws_access_key_id="ASIATEMP",
                    aws_secret_access_key="temp-secret",
                    aws_session_token="temp-token",
                ),
                OWNER,
            )
            cli_file = yaml.safe_load(yaml.safe_dump(projection._cloud_connection_dict(db, _cloud_row(cli))))
            key_file = yaml.safe_load(yaml.safe_dump(projection._cloud_connection_dict(db, _cloud_row(key))))
        assert cli_file["aws_profile"] == "analytics"
        assert key_file["aws_session_token"] == f"${{secret:{key}_aws_session_token}}"
        assert "temp-token" not in json.dumps(key_file)

        for data in (cli_file, key_file):
            _import_cloud_connection(data, OWNER, {}, SetupResult())
        assert _cloud_row(cli).aws_profile == "analytics"
        with get_db_context() as db:
            assert get_cloud_connection_schema(db, key, OWNER).aws_session_token.get_secret_value() == "temp-token"

        # A file written before aws_profile existed imports with the default chain, never the name.
        with get_db_context() as db:
            delete_cloud_connection(db, cli, OWNER)
        legacy = {k: v for k, v in cli_file.items() if k != "aws_profile"}
        _import_cloud_connection(legacy, OWNER, {}, SetupResult())
        assert _cloud_row(cli).aws_profile is None
    finally:
        with get_db_context() as db:
            for name in (cli, key):
                delete_cloud_connection(db, name, OWNER)


def _schedule_backends(flow_uuid: str) -> list[str | None]:
    with get_db_context() as db:
        reg = db.query(FlowRegistration).filter_by(flow_uuid=flow_uuid).first()
        return [s.backend for s in db.query(FlowSchedule).filter_by(registration_id=reg.id).all()]


def test_a_schedule_s_backend_round_trips_and_an_unset_one_writes_no_key(tmp_path):
    from flowfile_core.project.importer import import_project

    project_sync.close_project(OWNER)
    flow_uuid, flow_name = _make_flow(tmp_path, "proj_flow_backend")
    _make_schedule(flow_uuid)
    root = tmp_path / "project"
    try:
        project_sync.init_project(str(root), "Backend Test", OWNER)
        schedule_file = root / "schedules" / f"{flow_name}.yaml"
        assert "backend" not in yaml.safe_load(schedule_file.read_text())["schedules"][0]

        with get_db_context() as db:
            reg = db.query(FlowRegistration).filter_by(flow_uuid=flow_uuid).first()
            db.query(FlowSchedule).filter_by(registration_id=reg.id).one().backend = "worker:team"
            db.commit()
            write_export(root, OWNER)
        assert yaml.safe_load(schedule_file.read_text())["schedules"][0]["backend"] == "worker:team"
        snap = _snapshot(root)

        import_project(root, OWNER)
        assert _schedule_backends(flow_uuid) == ["worker:team"]
        write_export(root, OWNER)
        assert _snapshot(root) == snap
    finally:
        _cleanup([], [flow_uuid])


def test_a_schedule_file_without_a_backend_imports_null(tmp_path):
    from flowfile_core.project.importer import import_project

    project_sync.close_project(OWNER)
    flow_uuid, flow_name = _make_flow(tmp_path, "proj_flow_no_backend")
    _make_schedule(flow_uuid)
    root = tmp_path / "project"
    try:
        project_sync.init_project(str(root), "No Backend Test", OWNER)
        with get_db_context() as db:
            reg = db.query(FlowRegistration).filter_by(flow_uuid=flow_uuid).first()
            db.query(FlowSchedule).filter_by(registration_id=reg.id).one().backend = "worker:team"
            db.commit()
        schedule_file = root / "schedules" / f"{flow_name}.yaml"
        assert "backend" not in yaml.safe_load(schedule_file.read_text())["schedules"][0]

        import_project(root, OWNER)
        assert _schedule_backends(flow_uuid) == [None]
    finally:
        _cleanup([], [flow_uuid])


def _snowflake_key_pem() -> str:
    from cryptography.hazmat.primitives import serialization
    from cryptography.hazmat.primitives.asymmetric import rsa

    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    return key.private_bytes(
        serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8, serialization.NoEncryption()
    ).decode()


def _make_snowflake_connection(name: str, auth_method: str, secret: str) -> None:
    with get_db_context() as db:
        store_database_connection(
            db,
            input_schema.FullDatabaseConnection(
                connection_name=name,
                database_type="snowflake",
                username="" if auth_method == "oauth" else "ETL_USER",
                password=secret,
                host="https://app.snowflake.com/myorg/myaccount/worksheets",
                database="SALES",
                auth_method=auth_method,
                role="ANALYST",
                warehouse="COMPUTE_WH",
            ),
            OWNER,
        )


def _stored_secret(name: str) -> str:
    from flowfile_core.database.models import Secret
    from flowfile_core.secret_manager.secret_manager import decrypt_secret

    with get_db_context() as db:
        row = get_database_connection(db, name, OWNER)
        secret = db.query(Secret).filter(Secret.id == row.password_id).first()
        return decrypt_secret(secret.encrypted_value).get_secret_value()


def _stored_fields(name: str) -> dict:
    with get_db_context() as db:
        row = get_database_connection(db, name, OWNER)
        return {
            "database_type": row.database_type,
            "host": row.host,
            "port": row.port,
            "username": row.username,
            "database": row.database,
            "auth_method": row.auth_method,
            "role": row.role,
            "warehouse": row.warehouse,
        }


def test_postgres_connection_file_is_unchanged_by_the_snowflake_fields(tmp_path):
    project_sync.close_project(OWNER)
    conn = "proj_db_pg_shape"
    _make_connection(conn, "pw")
    root = tmp_path / "project"
    try:
        project_sync.init_project(str(root), "Postgres Shape", OWNER)
        text = (root / "connections" / "database" / f"{conn}.yaml").read_text(encoding="utf-8")
        assert yaml.safe_load(text) == {
            "kind": "database_connection",
            "connection_name": conn,
            "database_type": "postgresql",
            "host": "db.internal",
            "port": 5432,
            "database": "sales",
            "username": "etl_reader",
            "ssl_enabled": True,
            "password": "${secret:" + conn + "}",
        }
        assert list(yaml.safe_load(text)) == [
            "kind",
            "connection_name",
            "database_type",
            "host",
            "port",
            "database",
            "username",
            "ssl_enabled",
            "password",
        ]
    finally:
        _cleanup([conn], [])


def test_snowflake_connections_round_trip_for_every_sign_in_method(tmp_path, monkeypatch):
    project_sync.close_project(OWNER)
    sign_ins = {
        "proj_sf_token": ("access_token", "pat-token-value"),
        "proj_sf_key": ("key_pair", _snowflake_key_pem()),
        "proj_sf_oauth": ("oauth", "refresh-token-value"),
    }
    for name, (method, secret) in sign_ins.items():
        _make_snowflake_connection(name, method, secret)
    before = {name: (_stored_fields(name), _stored_secret(name)) for name in sign_ins}
    root = tmp_path / "project"
    try:
        project_sync.init_project(str(root), "Snowflake Round Trip", OWNER)
        snap = _snapshot(root)
        for name, (method, secret) in sign_ins.items():
            text = (root / "connections" / "database" / f"{name}.yaml").read_text(encoding="utf-8")
            data = yaml.safe_load(text)
            assert data["host"] == "myorg-myaccount.snowflakecomputing.com"
            assert data["auth_method"] == method
            assert data["role"] == "ANALYST"
            assert data["warehouse"] == "COMPUTE_WH"
            assert data["password"] == "${secret:" + name + "}"
            assert before[name][1] not in text
        assert before["proj_sf_key"][1] != sign_ins["proj_sf_key"][1], "the key is stored normalised"

        project_sync.close_project(OWNER)
        for name in sign_ins:
            with get_db_context() as db:
                delete_database_connection(db, name, OWNER)
        monkeypatch.setenv("FLOWFILE_SECRET_PROJ_SF_TOKEN", sign_ins["proj_sf_token"][1])
        monkeypatch.setenv("FLOWFILE_SECRET_PROJ_SF_KEY", before["proj_sf_key"][1])
        monkeypatch.setenv("FLOWFILE_SECRET_PROJ_SF_OAUTH", sign_ins["proj_sf_oauth"][1])
        from flowfile_core.project.importer import import_project

        result = import_project(root, OWNER)
        assert result.imported_connections >= 3
        for name in sign_ins:
            assert (_stored_fields(name), _stored_secret(name)) == before[name]

        write_export(root, OWNER)
        assert _snapshot(root) == snap, "project -> import -> project must round-trip"
    finally:
        _cleanup(list(sign_ins), [])


def test_snowflake_connection_imported_without_its_secret_fails_at_use(tmp_path, monkeypatch):
    from shared.db_dialects.snowflake import SnowflakeDialect

    project_sync.close_project(OWNER)
    conn = "proj_sf_nosecret"
    _make_snowflake_connection(conn, "access_token", "pat-token-value")
    root = tmp_path / "project"
    try:
        project_sync.init_project(str(root), "Snowflake Missing Secret", OWNER)
        project_sync.close_project(OWNER)
        with get_db_context() as db:
            delete_database_connection(db, conn, OWNER)
        monkeypatch.delenv("FLOWFILE_SECRET_PROJ_SF_NOSECRET", raising=False)
        from flowfile_core.project.importer import import_project

        result = import_project(root, OWNER)
        assert conn in result.placeholder_secrets
        fields = _stored_fields(conn)
        assert fields["auth_method"] == "access_token"
        assert _stored_secret(conn) == ""

        uri = SnowflakeDialect().build_uri(
            host=fields["host"], username=fields["username"], password="", auth=fields["auth_method"]
        )
        with pytest.raises(ValueError, match="no credential saved"):
            SnowflakeDialect()._connect(uri)
    finally:
        _cleanup([conn], [])
