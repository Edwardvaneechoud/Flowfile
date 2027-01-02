"""A flow moved to another schema stays the same flow: the Save dialog's move is ``PUT /catalog/flows/{id}`` with the
new ``namespace_id`` and then a save in place, so the flow keeps its file, its ``flow_uuid`` and its ``flowfile_id``,
and the project export names its file after the same stem, the namespace lines the only change a repository sees.
A move goes only into a schema that exists, takes over a name a flow whose file is gone still holds, and a
quick-created flow moved out of the scratch schema keeps its file when a copy of it is saved.
"""

import difflib
import os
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
        return projection.export_flows(db, OWNER)[flow_uuid][:2]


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
    other = Path(filed_flow["path"]).with_name("other.yaml")
    other.write_text(Path(filed_flow["path"]).read_text())
    with get_db_context() as db:
        db.add(
            FlowRegistration(
                name=filed_flow["name"],
                flow_path=str(other),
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


def test_a_move_onto_a_name_held_by_a_flow_whose_file_is_gone_takes_the_name(filed_flow):
    with get_db_context() as db:
        ghost = FlowRegistration(
            name=filed_flow["name"],
            flow_path=str(Path(filed_flow["path"]).with_name("gone.yaml")),
            namespace_id=filed_flow["archive"],
            owner_id=OWNER,
        )
        db.add(ghost)
        db.commit()
        ghost_id = ghost.id

    moved = _client().put(f"/catalog/flows/{filed_flow['registration']}", json={"namespace_id": filed_flow["archive"]})

    assert moved.status_code == 200, moved.text
    assert _registration(filed_flow["registration"]).namespace_id == filed_flow["archive"]
    with get_db_context() as db:
        assert db.get(FlowRegistration, ghost_id) is None


def test_a_move_goes_only_into_a_schema_that_exists(filed_flow):
    client = _client()

    into_catalog = client.put(
        f"/catalog/flows/{filed_flow['registration']}", json={"namespace_id": filed_flow["catalog"]}
    )
    assert into_catalog.status_code == 422, into_catalog.text
    assert into_catalog.json()["detail"] == (
        f"{filed_flow['catalog_name']} is a catalog. A flow goes into one of its schemas."
    )
    nowhere = client.put(f"/catalog/flows/{filed_flow['registration']}", json={"namespace_id": 987_654_321})
    assert nowhere.status_code == 404, nowhere.text
    assert _registration(filed_flow["registration"]).namespace_id == filed_flow["reports"]


def test_a_flow_left_on_a_catalog_is_renamed_where_it_is(filed_flow):
    with get_db_context() as db:
        db.get(FlowRegistration, filed_flow["registration"]).namespace_id = filed_flow["catalog"]
        db.commit()
    renamed = f"{filed_flow['name']}_renamed"

    r = _client().put(
        f"/catalog/flows/{filed_flow['registration']}",
        json={"name": renamed, "namespace_id": filed_flow["catalog"]},
    )

    assert r.status_code == 200, r.text
    after = _registration(filed_flow["registration"])
    assert (after.name, after.namespace_id) == (renamed, filed_flow["catalog"])


@pytest.fixture
def two_schemas():
    """``MoveScratch_<tag>.kept`` and ``.copies``, two schemas of a catalog of their own."""
    tag = uuid.uuid4().hex[:6]
    with get_db_context() as db:
        svc = CatalogService(SQLAlchemyCatalogRepository(db))
        cat = svc.create_namespace(name=f"MoveScratch_{tag}", owner_id=OWNER)
        kept = svc.create_namespace(name="kept", owner_id=OWNER, parent_id=cat.id)
        copies = svc.create_namespace(name="copies", owner_id=OWNER, parent_id=cat.id)
        ids = {"catalog": cat.id, "kept": kept.id, "copies": copies.id, "tag": tag}
    try:
        yield ids
    finally:
        with get_db_context() as db:
            namespaces = [ids["kept"], ids["copies"], ids["catalog"]]
            db.query(FlowRegistration).filter(FlowRegistration.namespace_id.in_(namespaces)).delete(
                synchronize_session=False
            )
            db.query(CatalogNamespace).filter(CatalogNamespace.id.in_(namespaces)).delete(synchronize_session=False)
            db.commit()


def test_a_quick_created_flow_moved_into_a_schema_keeps_its_file_when_a_copy_is_saved(two_schemas):
    client = _client()
    flow_id = client.post("/editor/create_flow/").json()
    flow = flow_file_handler.get_flow(flow_id)
    scratch_path = flow.flow_settings.path
    registration_id = flow.flow_settings.source_registration_id
    copy_id = None
    try:
        assert registration_id is not None and os.path.exists(scratch_path)
        moved = client.put(f"/catalog/flows/{registration_id}", json={"namespace_id": two_schemas["kept"]})
        assert moved.status_code == 200, moved.text

        copied = client.post(
            "/save_flow_to_catalog",
            params={
                "flow_id": flow_id,
                "flow_name": f"copy_{two_schemas['tag']}",
                "namespace_id": two_schemas["copies"],
            },
        )
        assert copied.status_code == 200, copied.text
        copy_id = copied.json()

        assert os.path.exists(scratch_path), "the moved flow's file was deleted as scratch"
        original = client.get(f"/catalog/flows/{registration_id}").json()
        assert original["namespace_id"] == two_schemas["kept"]
        assert original["file_exists"] is True
    finally:
        for open_id in {flow_id, copy_id} - {None}:
            graph = flow_file_handler.get_flow(open_id)
            if graph is not None:
                Path(graph.flow_settings.path).unlink(missing_ok=True)
                flow_file_handler.delete_flow(open_id)
        Path(scratch_path).unlink(missing_ok=True)
