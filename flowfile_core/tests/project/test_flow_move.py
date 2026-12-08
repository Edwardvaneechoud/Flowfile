"""A flow moved to another schema stays the same flow: the Save dialog's move is ``PUT /catalog/flows/{id}`` with the
new ``namespace_id`` and then a save in place, so the flow keeps its file, its ``flow_uuid`` and its ``flowfile_id``,
and the project export names its file after the same stem, the namespace lines the only change a repository sees.
"""

import difflib
import uuid
from pathlib import Path

import pytest
import yaml
from fastapi.testclient import TestClient

from flowfile_core import flow_file_handler, main
from flowfile_core.catalog import CatalogService, SQLAlchemyCatalogRepository
from flowfile_core.database.connection import get_db_context
from flowfile_core.database.models import CatalogNamespace, FlowRegistration
from flowfile_core.project import projection
from flowfile_core.schemas import input_schema, schemas

OWNER = 1
FLOW_ID = 616161


def _client() -> TestClient:
    client = TestClient(main.app)
    token = client.post("/auth/token").json()["access_token"]
    client.headers = {"Authorization": f"Bearer {token}"}
    return client


@pytest.fixture
def filed_flow(tmp_path: Path):
    """A flow open in the editor, saved to a file and registered in ``MoveCat_<tag>.reports``."""
    tag = uuid.uuid4().hex[:6]
    name = f"daily_orders_{tag}"
    flow_path = str(tmp_path / f"{name}.yaml")
    graph = flow_file_handler.register_flow(
        schemas.FlowSettings(flow_id=FLOW_ID, name=name, path=flow_path), user_id=OWNER
    )
    graph.add_node_promise(input_schema.NodePromise(flow_id=FLOW_ID, node_id=1, node_type="manual_input"))
    graph.add_manual_input(
        input_schema.NodeManualInput(
            flow_id=FLOW_ID, node_id=1, raw_data_format=input_schema.RawData.from_pylist([{"a": 1}])
        )
    )
    graph.save_flow(flow_path)
    with get_db_context() as db:
        svc = CatalogService(SQLAlchemyCatalogRepository(db))
        cat = svc.create_namespace(name=f"MoveCat_{tag}", owner_id=OWNER)
        reports = svc.create_namespace(name="reports", owner_id=OWNER, parent_id=cat.id)
        archive = svc.create_namespace(name="archive", owner_id=OWNER, parent_id=cat.id)
        reg = FlowRegistration(name=name, flow_path=flow_path, namespace_id=reports.id, owner_id=OWNER)
        db.add(reg)
        db.commit()
        ids = {"registration": reg.id, "uuid": reg.flow_uuid, "reports": reports.id, "archive": archive.id}
        ids.update(catalog=cat.id, catalog_name=cat.name, path=flow_path, name=name)
    try:
        yield ids
    finally:
        flow_file_handler.delete_flow(FLOW_ID)
        with get_db_context() as db:
            db.query(FlowRegistration).filter_by(id=ids["registration"]).delete()
            db.query(CatalogNamespace).filter(
                CatalogNamespace.id.in_([ids["reports"], ids["archive"], ids["catalog"]])
            ).delete(synchronize_session=False)
            db.commit()


def _exported(flow_uuid: str) -> tuple[str, str]:
    with get_db_context() as db:
        return projection.export_flows(db, OWNER)[flow_uuid]


def _file_flowfile_id(flow_path: str) -> int:
    return yaml.safe_load(Path(flow_path).read_text())["flowfile_id"]


def _registration(registration_id: int) -> FlowRegistration:
    with get_db_context() as db:
        reg = db.get(FlowRegistration, registration_id)
        db.expunge(reg)
        return reg


def test_a_moved_flow_keeps_its_identity_and_exports_under_the_same_stem(filed_flow):
    client = _client()
    stem_before, text_before = _exported(filed_flow["uuid"])
    flowfile_id_before = _file_flowfile_id(filed_flow["path"])

    moved = client.put(f"/catalog/flows/{filed_flow['registration']}", json={"namespace_id": filed_flow["archive"]})
    assert moved.status_code == 200, moved.text
    saved = client.post("/save_flow", params={"flow_id": FLOW_ID})
    assert saved.status_code == 200, saved.text
    assert saved.json() == FLOW_ID

    reg = _registration(filed_flow["registration"])
    assert reg.namespace_id == filed_flow["archive"]
    assert reg.flow_uuid == filed_flow["uuid"]
    assert reg.flow_path == filed_flow["path"]
    assert flow_file_handler.get_flow(FLOW_ID).flow_settings.path == filed_flow["path"]
    assert _file_flowfile_id(filed_flow["path"]) == flowfile_id_before

    stem_after, text_after = _exported(filed_flow["uuid"])
    assert stem_after == stem_before == filed_flow["name"]
    changed = [
        line
        for line in difflib.unified_diff(text_before.splitlines(), text_after.splitlines(), lineterm="", n=0)
        if line[:1] in "+-" and not line.startswith(("+++", "---"))
    ]
    assert changed == ["-  schema: reports", "+  schema: archive"]


def test_a_move_onto_a_taken_name_is_refused_and_changes_nothing(filed_flow):
    with get_db_context() as db:
        db.add(
            FlowRegistration(
                name=filed_flow["name"],
                flow_path=str(Path(filed_flow["path"]).with_name("other.yaml")),
                namespace_id=filed_flow["archive"],
                owner_id=OWNER,
            )
        )
        db.commit()
    try:
        refused = _client().put(
            f"/catalog/flows/{filed_flow['registration']}", json={"namespace_id": filed_flow["archive"]}
        )
        assert refused.status_code == 409, refused.text
        assert _registration(filed_flow["registration"]).namespace_id == filed_flow["reports"]
    finally:
        with get_db_context() as db:
            db.query(FlowRegistration).filter(
                FlowRegistration.namespace_id == filed_flow["archive"], FlowRegistration.name == filed_flow["name"]
            ).delete()
            db.commit()
