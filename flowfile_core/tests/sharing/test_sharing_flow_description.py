"""Descriptions on a multi-user server: only who manages a flow edits its text, and nobody reaches another
person's file or a file outside the flow folders by registering it."""

from pathlib import Path

import pytest
import yaml

from flowfile_core.database import models as db_models
from flowfile_core.database.connection import get_db_context
from flowfile_core.flowfile.flow_description import file_description
from shared.storage_config import storage
from tests.sharing.test_sharing_catalog_write_paths import (  # noqa: F401
    flow_session_cleanup,
    registration_cleanup,
    tmp_flow_path,
)

pytestmark = pytest.mark.usefixtures("registration_cleanup", "flow_session_cleanup")


def _saved_flow(client, path: str) -> int:
    """A flow saved and registered by ``client``; its registration id."""
    flow_id = client.post("/editor/create_flow/", params={"flow_path": path}).json()
    reg_id = client.get("/flow_settings", params={"flow_id": flow_id}).json()["source_registration_id"]
    assert reg_id is not None
    return reg_id


def _file_text(path: str):
    with open(path, encoding="utf-8") as f:
        return yaml.safe_load(f)["flowfile_settings"]["description"]


def _row_text(reg_id: int):
    with get_db_context() as db:
        return db.get(db_models.FlowRegistration, reg_id).description


def test_only_who_manages_the_flow_edits_it(users, client_for, tmp_flow_path, group_factory):  # noqa: F811
    alice, bob = client_for("alice"), client_for("bob")
    path = tmp_flow_path("described_by_alice")
    reg_id = _saved_flow(alice, path)
    group_id = group_factory("readers", users["alice"].id, {users["alice"].id: "owner", users["bob"].id: "member"})
    with get_db_context() as db:
        db.add(
            db_models.ResourceGrant(
                resource_type="flow",
                resource_id=reg_id,
                group_id=group_id,
                permission="use",
                granted_by=users["alice"].id,
            )
        )
        db.commit()

    assert bob.put(f"/catalog/flows/{reg_id}", json={"description": "Bob's."}).status_code == 403
    assert (_file_text(path), _row_text(reg_id)) == (None, None)
    assert alice.put(f"/catalog/flows/{reg_id}", json={"description": "Alice's."}).status_code == 200
    assert (_file_text(path), _row_text(reg_id)) == ("Alice's.", "Alice's.")
    assert bob.get(f"/catalog/flows/{reg_id}").json()["summary"] == "Alice's."


def test_registering_another_persons_file_does_not_let_you_describe_it(users, client_for, tmp_flow_path):  # noqa: F811
    alice, bob = client_for("alice"), client_for("bob")
    path = tmp_flow_path("alices_file")
    alices = _saved_flow(alice, path)
    created = bob.post("/catalog/flows", json={"name": "bobs view", "flow_path": path, "description": "Bob's."})
    assert created.status_code == 201, created.text
    bobs = created.json()["id"]
    assert (_file_text(path), _row_text(alices), _row_text(bobs)) == (None, None, "Bob's.")
    assert bob.put(f"/catalog/flows/{bobs}", json={"description": "Again."}).status_code == 200
    assert (_file_text(path), _row_text(alices), _row_text(bobs)) == (None, None, "Again.")


def _older_row(reg_id: int, text: str) -> None:
    """A description only the catalog row holds, as one from before descriptions were kept in step."""
    with get_db_context() as db:
        db.get(db_models.FlowRegistration, reg_id).description = text
        db.commit()


def _open(client, path: str) -> int:
    opened = client.get("/import_flow/", params={"flow_path": path})
    assert opened.status_code == 200, opened.text
    return opened.json()


def _open_text(client, flow_id: int):
    return client.get("/flow_settings", params={"flow_id": flow_id}).json()["description"]


def _register(client, path: str, **body) -> int:
    created = client.post("/catalog/flows", json={"name": "a second look", "flow_path": path, **body})
    assert created.status_code == 201, created.text
    return created.json()["id"]


def test_another_persons_registration_never_describes_the_owners_flow(users, client_for, tmp_flow_path):  # noqa: F811
    alice, bob = client_for("alice"), client_for("bob")
    path = tmp_flow_path("reopened_by_alice")
    alices = _saved_flow(alice, path)
    bobs = _register(bob, path, description="Injected.")
    flow_id = _open(alice, path)
    assert _open_text(alice, flow_id) is None
    assert alice.post("/save_flow", params={"flow_id": flow_id}).status_code == 200
    assert (_file_text(path), _row_text(alices), _row_text(bobs)) == (None, None, "Injected.")


def test_opening_a_file_does_not_show_text_only_a_private_registration_holds(
    users, client_for, tmp_flow_path  # noqa: F811
):
    alice, bob = client_for("alice"), client_for("bob")
    path = tmp_flow_path("private_text")
    _older_row(_saved_flow(alice, path), "Private.")
    assert _open_text(bob, _open(bob, path)) is None
    assert _open_text(alice, _open(alice, path)) == "Private."


def test_registering_an_unregistered_file_leaves_the_owners_session_alone(
    users, client_for, tmp_flow_path  # noqa: F811
):
    alice, bob = client_for("alice"), client_for("bob")
    path = tmp_flow_path("not_in_the_catalog")
    flow_id = alice.post("/editor/create_flow/", params={"flow_path": path, "register_in_catalog": False}).json()
    typed = {"flow_id": flow_id, "description": "Typed, not saved."}
    assert alice.post("/editor/flow_description/", json=typed).status_code == 200
    with get_db_context() as db:
        assert db.query(db_models.FlowRegistration).filter_by(flow_path=path).count() == 0
    bobs = _register(bob, path, description="Bob's.")
    assert bob.put(f"/catalog/flows/{bobs}", json={"description": "Again."}).status_code == 200
    assert _open_text(alice, flow_id) == "Typed, not saved."


def test_a_second_registration_does_not_stop_the_owner_describing_the_flow(
    users, client_for, tmp_flow_path  # noqa: F811
):
    alice, bob = client_for("alice"), client_for("bob")
    path = tmp_flow_path("registered_twice")
    alices = _saved_flow(alice, path)
    flow_id = _open(alice, path)
    _register(bob, path)
    assert alice.put(f"/catalog/flows/{alices}", json={"description": "New."}).status_code == 200
    assert (_file_text(path), _open_text(alice, flow_id)) == ("New.", "New.")
    alice.post("/save_flow", params={"flow_id": flow_id})
    assert (_file_text(path), _row_text(alices)) == ("New.", "New.")


def test_a_manager_describes_the_flow_the_owner_has_open(users, client_for, tmp_flow_path, group_factory):  # noqa: F811
    alice, bob = client_for("alice"), client_for("bob")
    path = tmp_flow_path("managed_by_two")
    reg_id = _saved_flow(alice, path)
    flow_id = _open(alice, path)
    group_id = group_factory("managers", users["alice"].id, {users["alice"].id: "owner", users["bob"].id: "member"})
    with get_db_context() as db:
        db.add(
            db_models.ResourceGrant(
                resource_type="flow",
                resource_id=reg_id,
                group_id=group_id,
                permission="manage",
                granted_by=users["alice"].id,
            )
        )
        db.commit()
    assert bob.put(f"/catalog/flows/{reg_id}", json={"description": "Bob's."}).status_code == 200
    assert (_file_text(path), _open_text(alice, flow_id)) == ("Bob's.", "Bob's.")


@pytest.mark.parametrize("through_a_link", [False, True])
def test_a_file_outside_the_flow_folders_is_neither_read_nor_written(
    users, client_for, tmp_path, tmp_flow_path, through_a_link  # noqa: F811
):
    outside = tmp_path / "elsewhere.yaml"
    outside.write_text("flowfile_settings:\n  description: Not to be read.\nnodes: []\n", encoding="utf-8")
    assert not outside.is_relative_to(storage.flows_directory)
    before = outside.read_bytes()
    path = str(outside)
    if through_a_link:
        path = tmp_flow_path("leads_outside")
        Path(path).symlink_to(outside)
    assert file_description(path) is None
    with get_db_context() as db:
        row = db_models.FlowRegistration(name="old row", flow_path=path, owner_id=users["alice"].id)
        db.add(row)
        db.commit()
        reg_id = row.id
    response = client_for("alice").put(f"/catalog/flows/{reg_id}", json={"description": "Row only."})
    assert response.status_code == 200, response.text
    assert (outside.read_bytes(), _row_text(reg_id)) == (before, "Row only.")


def test_another_persons_open_flow_cannot_be_described(users, client_for, tmp_flow_path):  # noqa: F811
    alice, bob = client_for("alice"), client_for("bob")
    flow_id = alice.post("/editor/create_flow/", params={"flow_path": tmp_flow_path("alices_session")}).json()
    refused = bob.post("/editor/flow_description/", json={"flow_id": flow_id, "description": "Bob's."})
    assert refused.status_code == 404


def test_the_ai_reads_no_flow_the_person_may_not_use(users, client_for, tmp_flow_path):  # noqa: F811
    alice, bob = client_for("alice"), client_for("bob")
    reg_id = _saved_flow(alice, tmp_flow_path("private_to_alice"))
    refused = bob.post("/ai/flow_description", json={"registration_id": reg_id})
    assert (refused.status_code, refused.json()["detail"]) == (404, "Flow not found")
    own = alice.post("/ai/flow_description", json={"registration_id": reg_id})
    assert own.status_code != 404, own.text
