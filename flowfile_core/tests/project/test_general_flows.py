"""project.yaml's track_general_flows: with it false the flows in the General catalog stay out of the project.

Such a flow is never written, saved or listed as unsaved, a restore or reload never removes it, and the
uncommitted route names it so the Project pane can say it stays on this machine.
"""

import uuid
from pathlib import Path

import yaml
from fastapi.testclient import TestClient

from flowfile_core import main
from flowfile_core.catalog import CatalogService, SQLAlchemyCatalogRepository
from flowfile_core.database.connection import get_db_context
from flowfile_core.database.models import FlowRegistration
from flowfile_core.flowfile.catalog_helpers import auto_register_flow
from flowfile_core.flowfile.handler import FlowfileHandler
from flowfile_core.project import git_ops, project_sync
from flowfile_core.project.manifest import ProjectManifest, parse_manifest, read_manifest
from flowfile_core.schemas import input_schema, schemas

OWNER = 1


def _client() -> TestClient:
    client = TestClient(main.app)
    token = client.post("/auth/token").json()["access_token"]
    client.headers = {"Authorization": f"Bearer {token}"}
    return client


def _save_graph(tmp_path: Path, name: str, flow_id: int) -> str:
    handler = FlowfileHandler()
    handler.register_flow(schemas.FlowSettings(flow_id=flow_id, name=name, path="."))
    graph = handler.get_flow(flow_id)
    graph.add_node_promise(input_schema.NodePromise(flow_id=flow_id, node_id=1, node_type="manual_input"))
    graph.add_manual_input(
        input_schema.NodeManualInput(
            flow_id=flow_id, node_id=1, raw_data_format=input_schema.RawData.from_pylist([{"a": 1}])
        )
    )
    flow_path = str(tmp_path / f"{name}.yaml")
    graph.save_flow(flow_path)
    return flow_path


def _general_flow(tmp_path: Path, name: str) -> str:
    flow_path = _save_graph(tmp_path, name, 515151)
    auto_register_flow(flow_path, name, OWNER)
    with get_db_context() as db:
        return db.query(FlowRegistration).filter_by(flow_path=flow_path).first().flow_uuid


def _schema_flow(tmp_path: Path, name: str) -> str:
    tag = uuid.uuid4().hex[:6]
    flow_path = _save_graph(tmp_path, name, 515152)
    with get_db_context() as db:
        svc = CatalogService(SQLAlchemyCatalogRepository(db))
        cat = svc.create_namespace(name=f"GenCat_{tag}", owner_id=OWNER)
        sch = svc.create_namespace(name=f"GenSch_{tag}", owner_id=OWNER, parent_id=cat.id)
        reg = FlowRegistration(name=name, flow_path=flow_path, namespace_id=sch.id, owner_id=OWNER)
        db.add(reg)
        db.commit()
        return reg.flow_uuid


def _flow_names(root: Path) -> set[str]:
    return {yaml.safe_load(p.read_text())["flowfile_name"] for p in (root / "flows").glob("*.flow.yaml")}


def _exists(flow_uuid: str) -> bool:
    with get_db_context() as db:
        return db.query(FlowRegistration).filter_by(flow_uuid=flow_uuid).first() is not None


def _cleanup(*flow_uuids: str) -> None:
    project_sync.close_project(OWNER)
    with get_db_context() as db:
        for reg in db.query(FlowRegistration).filter(FlowRegistration.flow_uuid.in_(flow_uuids)).all():
            db.delete(reg)
        db.commit()


def test_the_manifest_names_the_key_only_when_it_is_false():
    on = ProjectManifest(name="p", project_id="x", created_with_version="1")
    assert on.track_general_flows is True
    assert "track_general_flows" not in on.to_dict()
    off = ProjectManifest(name="p", project_id="x", created_with_version="1", track_general_flows=False)
    assert off.to_dict()["track_general_flows"] is False
    assert parse_manifest(off.to_dict(), "p").track_general_flows is False
    assert parse_manifest(on.to_dict(), "p").track_general_flows is True


def test_off_leaves_general_flows_out_and_names_them(tmp_path):
    project_sync.close_project(OWNER)
    general_name, kept_name = f"gen_{uuid.uuid4().hex[:6]}", f"kept_{uuid.uuid4().hex[:6]}"
    general = _general_flow(tmp_path, general_name)
    kept = _schema_flow(tmp_path, kept_name)
    root = tmp_path / "project"
    try:
        project_sync.init_project(str(root), "General Off", OWNER)
        assert {general_name, kept_name} <= _flow_names(root)
        assert project_sync.untracked_general_flows(OWNER) == []

        data, tracks_general = project_sync.update_settings(OWNER, None, False)
        assert (data, tracks_general) == (True, False)
        assert read_manifest(root).track_general_flows is False
        assert general_name not in _flow_names(root)
        assert kept_name in _flow_names(root)
        assert general_name in project_sync.untracked_general_flows(OWNER)
        assert kept_name not in project_sync.untracked_general_flows(OWNER)

        project_sync.save_version(OWNER, "Leave General out")
        assert project_sync.unsaved_changes(OWNER) == []

        project_sync.reload_from_disk(OWNER, force=True)
        assert _exists(general) and _exists(kept)
    finally:
        _cleanup(general, kept)


def test_a_restore_never_removes_a_general_flow_the_version_did_not_hold(tmp_path):
    project_sync.close_project(OWNER)
    root = tmp_path / "project"
    kept = _schema_flow(tmp_path, f"kept_{uuid.uuid4().hex[:6]}")
    general = None
    try:
        project_sync.init_project(str(root), "Restore General", OWNER)
        first = git_ops.head_sha(root)

        general_name = f"later_{uuid.uuid4().hex[:6]}"
        general = _general_flow(tmp_path, general_name)
        project_sync.update_settings(OWNER, None, False)
        project_sync.save_version(OWNER, "Leave General out")
        second = git_ops.head_sha(root)

        project_sync.restore_version(OWNER, first, force=True)
        assert _exists(general)
        assert read_manifest(root).track_general_flows is True

        project_sync.restore_version(OWNER, second, force=True)
        assert _exists(general)
        assert read_manifest(root).track_general_flows is False
        assert general_name not in _flow_names(root)
    finally:
        _cleanup(*(u for u in (general, kept) if u))


def test_the_routes_turn_it_off_and_list_the_flows(tmp_path):
    project_sync.close_project(OWNER)
    client = _client()
    general_name = f"routed_{uuid.uuid4().hex[:6]}"
    general = _general_flow(tmp_path, general_name)
    root = tmp_path / "project"
    try:
        assert client.post("/project/init", json={"folder_path": str(root), "name": "Routes"}).status_code == 201
        assert client.get("/project/active").json()["project"]["track_general_flows"] is True
        assert client.get("/project/uncommitted").json()["untracked_general_flows"] == []

        answer = client.put("/project/settings", json={"track_general_flows": False})
        assert answer.status_code == 200, answer.text
        assert answer.json() == {"track_data_artifacts": True, "track_general_flows": False}
        assert client.get("/project/active").json()["project"]["track_general_flows"] is False
        assert general_name in client.get("/project/uncommitted").json()["untracked_general_flows"]

        assert client.put("/project/settings", json={"track_data_artifacts": False}).json() == {
            "track_data_artifacts": False,
            "track_general_flows": False,
        }
    finally:
        _cleanup(general)
