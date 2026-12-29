import datetime
import os
import tempfile
import threading
from pathlib import Path
from time import sleep

import pytest
from fastapi.testclient import TestClient
from pydantic import SecretStr

from flowfile_core import main
from flowfile_core.database.connection import get_db_context
from flowfile_core.flowfile.database_connection_manager.db_connections import (
    delete_database_connection,
    get_all_database_connections_interface,
    get_database_connection,
    get_local_cloud_connection,
)
from flowfile_core.flowfile.flow_graph import FlowGraph, add_connection
from flowfile_core.auth.models import User
from flowfile_core.routes import routes
from flowfile_core.routes.routes import (
    flow_file_handler,
    input_schema,
    output_model,
)
from flowfile_core.schemas import cloud_storage_schemas as cloud_ss
from flowfile_core.schemas import transform_schema
from flowfile_core.schemas.transform_schema import SelectInput
from flowfile_core.secret_manager.secret_manager import get_encrypted_secret
from shared.storage_config import storage

try:
    from tests.flowfile.test_flowfile import find_parent_directory
    from tests.flowfile_core_test_utils import (
        ensure_db_connection_is_available,
        ensure_password_is_available,
        is_docker_available,
    )
    from tests.utils import (
        ensure_cloud_storage_connection_is_available_and_get_connection,
        ensure_no_cloud_storage_connection_is_available,
        get_cloud_connection,
    )
except ModuleNotFoundError:
    import os
    import sys

    sys.path.append(os.path.dirname(os.path.abspath("flowfile_core/tests/flowfile_core_test_utils.py")))
    sys.path.append(os.path.dirname(os.path.abspath("flowfile_core/tests/utils.py")))
    sys.path.append(os.path.dirname(os.path.abspath("flowfile_core/tests/flowfile/test_flowfile.py")))
    from flowfile_core_test_utils import (
        ensure_db_connection_is_available,
        ensure_password_is_available,
        is_docker_available,
    )

    from tests.flowfile.test_flowfile import find_parent_directory
    from tests.utils import (
        ensure_cloud_storage_connection_is_available_and_get_connection,
        ensure_no_cloud_storage_connection_is_available,
        get_cloud_connection,
    )

FlowId = int

# The electron-mode user every test client authenticates as; flows are scoped to their session.
LOCAL_USER = User(id=1, username="local_user")


def add_node(*args, **kwargs):
    return routes.add_node(*args, current_user=LOCAL_USER, **kwargs)


def connect_node(*args, **kwargs):
    return routes.connect_node(*args, current_user=LOCAL_USER, **kwargs)


def get_auth_token():
    """Get authentication token for testing"""
    with TestClient(main.app) as client:
        response = client.post("/auth/token")
        return response.json()["access_token"]


def ensure_no_database_connections():
    with get_db_context() as db:
        all_connections = get_all_database_connections_interface(db, 1)
        for connection in all_connections:
            delete_database_connection(db, connection.connection_name, 1)


def get_test_client():
    """Get an authenticated test client"""
    token = get_auth_token()
    _client = TestClient(main.app)
    _client.headers = {"Authorization": f"Bearer {token}"}
    return _client


client = get_test_client()


def get_flow_settings() -> dict:
    return {
        "flow_id": 1,
        "description": None,
        "save_location": None,
        "auto_save": False,
        "name": "",
        "modified_on": None,
        "path": "flowfile_core/tests/support_files/flows/tmp/test_flow.yaml",
        "execution_mode": "Development",
        "is_running": False,
        "is_canceled": False,
    }


def get_join_data(flow_id: int, how: str = "inner"):
    return {
        "flow_id": flow_id,
        "node_id": 3,
        "cache_results": False,
        "pos_x": 788.8727272727273,
        "pos_y": 186.4,
        "is_setup": True,
        "description": "",
        "depending_on_ids": [],
        "auto_generate_selection": True,
        "verify_integrity": True,
        "join_input": {
            "join_mapping": [{"left_col": "name", "right_col": "name"}],
            "left_select": {
                "renames": [
                    {
                        "old_name": "name",
                        "new_name": "name",
                        "data_type": None,
                        "data_type_change": False,
                        "join_key": False,
                        "is_altered": False,
                        "position": None,
                        "is_available": True,
                        "keep": True,
                    }
                ]
            },
            "right_select": {
                "renames": [
                    {
                        "old_name": "name",
                        "new_name": "right_name",
                        "data_type": None,
                        "data_type_change": False,
                        "join_key": False,
                        "is_altered": False,
                        "position": None,
                        "is_available": True,
                        "keep": True,
                    }
                ]
            },
            "how": how,
        },
        "auto_keep_all": True,
        "auto_keep_right": True,
        "auto_keep_left": True,
    }


def add_manual_input(graph: FlowGraph, data, node_id: int = 1):
    node_promise = input_schema.NodePromise(flow_id=1, node_id=node_id, node_type="manual_input")
    graph.add_node_promise(node_promise)
    input_file = input_schema.NodeManualInput(
        flow_id=1, node_id=node_id, raw_data_format=input_schema.RawData.from_pylist(data)
    )
    graph.add_manual_input(input_file)
    return graph


def remove_flow(file_path: str):
    if os.path.exists(file_path):
        os.remove(file_path)


def add_node_placeholder(node_type: str, flow_id: FlowId = 1, node_id: int = 1):
    client.post(
        "/editor/add_node",
        params={"flow_id": flow_id, "node_id": node_id, "node_type": node_type, "pos_x": 0, "pos_y": 0},
    )


def ensure_no_flow_registered():
    for flow in flow_file_handler.flowfile_flows:
        flow_file_handler.delete_flow(flow.flow_id)


def ensure_clean_flow() -> FlowId:
    flow_path: str = str(
        find_parent_directory("Flowfile") / "flowfile_core/tests/support_files/flows/tmp/sample_flow_path.yaml"
    )
    remove_flow(flow_path)
    sleep(0.1)
    r = client.post("editor/create_flow", params={"flow_path": flow_path})
    if r.status_code != 200:
        raise Exception("Flow not created")
    return r.json()


def create_join_graph() -> FlowId:
    sleep(0.5)
    flow_id = ensure_clean_flow()
    graph = flow_file_handler.get_flow(flow_id)
    left_data = [{"name": "eduward"}, {"name": "edward"}, {"name": "courtney"}]

    add_manual_input(graph, data=left_data)
    right_data = left_data[:1]
    add_manual_input(graph, data=right_data, node_id=2)
    add_node(flow_id, 3, node_type="join", pos_x=0, pos_y=0)
    left_connection = input_schema.NodeConnection.create_from_simple_input(1, 3)
    right_connection = input_schema.NodeConnection.create_from_simple_input(2, 3)
    right_connection.input_connection.connection_class = "input-1"
    add_connection(graph, left_connection)
    add_connection(graph, right_connection)
    return flow_id


def create_flow_with_manual_input_and_select() -> FlowId:
    flow_id = create_flow_with_manual_input()
    add_node(flow_id, 2, node_type="select", pos_x=0, pos_y=0)
    connection = input_schema.NodeConnection.create_from_simple_input(1, 2)
    client.post("/editor/connect_node/", data=connection.model_dump_json(), headers={"Content-Type": "application/json"}, params={"flow_id": flow_id})
    flow = flow_file_handler.get_flow(flow_id)
    select_settings = input_schema.NodeSelect(
        flow_id=flow_id, node_id=2, select_input=[SelectInput(old_name="name")], keep_missing=False
    )
    flow.add_select(select_settings)
    return flow_id


def add_select_node(node_id: int, flow_id: int, node_input_id: int):
    add_node(flow_id, node_id, node_type="select", pos_x=0, pos_y=0)
    connection = input_schema.NodeConnection.create_from_simple_input(node_input_id, node_id)
    client.post("/editor/connect_node/", data=connection.json(), headers={"Content-Type": "application/json"}, params={"flow_id": flow_id})
    flow = flow_file_handler.get_flow(flow_id)
    select_settings = input_schema.NodeSelect(
        flow_id=1, node_id=node_id, select_input=[SelectInput(old_name="name")], keep_missing=False
    )
    flow.add_select(select_settings)


def create_flow_with_manual_input() -> FlowId:
    flow_id = ensure_clean_flow()
    add_node_placeholder("manual_input", node_id=1, flow_id=flow_id)
    input_file = input_schema.NodeManualInput(
        flow_id=flow_id,
        node_id=1,
        raw_data_format=input_schema.RawData.from_pylist(
            [
                {"name": "John", "city": "New York"},
                {"name": "Jane", "city": "Los Angeles"},
                {"name": "Edward", "city": "Chicago"},
                {"name": "Courtney", "city": "Chicago"},
            ]
        ),
    )
    r = client.post("/update_settings/", json=input_file.model_dump(), params={"node_type": "manual_input"})
    return flow_id


def test_register_flow():
    ensure_no_flow_registered()
    flow_path: str = "flowfile_core/tests/support_files/flows/tmp/test_flow.yaml"
    response = client.post("editor/create_flow", params={"flow_path": flow_path})
    assert response.status_code == 200, "Flow not registered"
    flow = flow_file_handler.get_flow(response.json())
    if flow is None:
        raise Exception("Flow could not be opened")
    flow_response = client.get("editor/flow", params={"flow_id": response.json()})
    if flow_response.status_code != 200:
        raise Exception("Flow not retrieved")
    assert flow_response.json()["flow_id"] == response.json(), "Flow not retrieved"


def test_get_flow():
    flow_id = ensure_clean_flow()
    response = client.get("editor/flow", params={"flow_id": flow_id})
    assert response.status_code == 200, "Flow not retrieved"
    assert response.json()["flow_id"] == flow_id, "Flow not retrieved"


def test_close_flow_idempotent_for_unknown_flow():
    """Closing a flow that isn't in the user's session (e.g. a stale tab after a restore pruned it)
    must be a no-op (200), not a 500."""
    response = client.post("/editor/close_flow/", params={"flow_id": 999999999})
    assert response.status_code == 200


def _ensure_namespace(name: str) -> dict:
    """Create-or-fetch a root namespace so tests survive re-runs against a persistent DB."""
    resp = client.post("/catalog/namespaces", json={"name": name})
    if resp.status_code == 201:
        return resp.json()
    listing = client.get("/catalog/namespaces").json()
    return next(n for n in listing if n["name"] == name)


def test_rename_flow_updates_catalog_registration_and_display_name():
    from flowfile_core.database.models import FlowRegistration

    base_dir = find_parent_directory("Flowfile") / "flowfile_core/tests/support_files/flows/tmp"
    src_path = str(base_dir / "rename_endpoint_src.yaml")
    remove_flow(src_path)
    ns = _ensure_namespace("NsRenameEndpoint")

    flow_id = client.post("editor/create_flow", params={"flow_path": src_path}).json()
    expected_file = storage.flows_directory / f"{flow_id}_rename_ep_before.yaml"
    if expected_file.exists():
        expected_file.unlink()
    try:
        resp = client.post(
            "/save_flow_to_catalog",
            params={"flow_id": flow_id, "flow_name": "rename_ep_before", "namespace_id": ns["id"]},
        )
        assert resp.status_code == 200, resp.text
        flow_id = resp.json()

        r = client.post("/editor/rename_flow/", json={"flow_id": flow_id, "name": "rename_ep_after"})
        assert r.status_code == 200, r.text
        body = r.json()
        assert body["name"] == "rename_ep_after"
        assert body["display_name"] == "rename_ep_after"

        sessions = client.get("/active_flowfile_sessions/").json()
        session = next(s for s in sessions if s["flow_id"] == flow_id)
        assert session["display_name"] == "rename_ep_after"

        with get_db_context() as db:
            reg = db.query(FlowRegistration).filter(FlowRegistration.flow_path == str(expected_file)).one()
            assert reg.name == "rename_ep_after"
    finally:
        remove_flow(src_path)
        if expected_file.exists():
            expected_file.unlink()
        with get_db_context() as db:
            db.query(FlowRegistration).filter(FlowRegistration.flow_path == str(expected_file)).delete(
                synchronize_session=False
            )
            db.commit()


def test_rename_flow_scratch_flow_in_memory_only():
    """Renaming an unregistered scratch flow updates only the in-memory session:
    no catalog registration appears and nothing is written to disk.

    An ephemeral flow now needs both switches off — ``register_in_catalog`` no longer
    doubles as "don't touch the disk".
    """
    from flowfile_core.database.models import FlowRegistration

    flow_id = client.post(
        "editor/create_flow", params={"register_in_catalog": False, "persist": False}
    ).json()
    try:
        r = client.post("/editor/rename_flow/", json={"flow_id": flow_id, "name": "My scratch name"})
        assert r.status_code == 200, r.text
        body = r.json()
        assert body["name"] == "My scratch name"
        assert body["display_name"] is None

        flow = flow_file_handler.get_flow(flow_id)
        assert flow.flow_settings.name == "My scratch name"
        assert not os.path.exists(flow.flow_settings.path), "Rename must not persist a scratch flow"
        with get_db_context() as db:
            count = db.query(FlowRegistration).filter(FlowRegistration.flow_path == flow.flow_settings.path).count()
            assert count == 0, "Rename must not register a scratch flow in the catalog"
    finally:
        client.post("/editor/close_flow/", params={"flow_id": flow_id})


def test_rename_of_unregistered_draft_survives_reopen():
    """A draft's name lives in its YAML, because it has no registration to hold it.

    ``open_flow`` stamped the filename stem over whatever the file said, so renaming a
    quick-created flow was silently lost the moment the tab was closed — and its stem is
    machine-generated ("Unnamed_flow_20260730_181546_493427479"), so there was nothing
    readable to fall back to.
    """
    created_id = client.post("editor/create_flow", params={"register_in_catalog": False}).json()
    flow_path = flow_file_handler.get_flow(created_id).flow_settings.path
    assert storage.is_scratch_flow_path(flow_path), "Precondition: quick-create lands in a scratch dir"
    try:
        r = client.post("/editor/rename_flow/", json={"flow_id": created_id, "name": "My analysis"})
        assert r.status_code == 200, r.text
        client.post("/editor/close_flow/", params={"flow_id": created_id})

        reopened_id = client.get("/import_flow/", params={"flow_path": flow_path}).json()
        reopened = flow_file_handler.get_flow(reopened_id)
        assert reopened.flow_settings.name == "My analysis", "Reopen reverted the name to the file stem"
        assert reopened.__name__ == "My analysis"
    finally:
        remove_flow(flow_path)


def test_user_chosen_filename_still_wins_over_the_stored_name():
    """Outside the scratch dirs the stem stays authoritative.

    A path the user picked is a good name, and renaming or copying a flow file must keep
    renaming the flow — the durable-name rule is scoped to app-generated filenames.
    """
    base_dir = find_parent_directory("Flowfile") / "flowfile_core/tests/support_files/flows/tmp"
    flow_path = str(base_dir / "user_named_flow.yaml")
    renamed_path = str(base_dir / "user_renamed_flow.yaml")
    remove_flow(flow_path)
    remove_flow(renamed_path)

    created_id = client.post(
        "editor/create_flow", params={"flow_path": flow_path, "register_in_catalog": False}
    ).json()
    try:
        client.post("/editor/close_flow/", params={"flow_id": created_id})
        os.rename(flow_path, renamed_path)

        reopened_id = client.get("/import_flow/", params={"flow_path": renamed_path}).json()
        assert flow_file_handler.get_flow(reopened_id).flow_settings.name == "user_renamed_flow"
    finally:
        remove_flow(flow_path)
        remove_flow(renamed_path)


def test_rename_does_not_commit_unsaved_canvas_edits():
    """The rename write-back is scoped to clean flows: it must not silently save edits."""
    flow_id = client.post("editor/create_flow", params={"register_in_catalog": False}).json()
    flow_path = flow_file_handler.get_flow(flow_id).flow_settings.path
    try:
        add_node_placeholder("manual_input", node_id=1, flow_id=flow_id)
        flow = flow_file_handler.get_flow(flow_id)
        assert flow.has_unsaved_changes(), "Precondition: adding a node leaves the flow dirty"

        r = client.post("/editor/rename_flow/", json={"flow_id": flow_id, "name": "Dirty rename"})
        assert r.status_code == 200, r.text
        assert flow.has_unsaved_changes(), "Rename must not have saved the flow"

        reopened_id = client.get("/import_flow/", params={"flow_path": flow_path}).json()
        assert len(flow_file_handler.get_flow(reopened_id).nodes) == 0, "The unsaved node must not be on disk"
    finally:
        remove_flow(flow_path)


def test_rename_flow_unknown_flow_404():
    r = client.post("/editor/rename_flow/", json={"flow_id": 999999999, "name": "x"})
    assert r.status_code == 404


def test_rename_flow_empty_name_422():
    flow_id = ensure_clean_flow()
    r = client.post("/editor/rename_flow/", json={"flow_id": flow_id, "name": "   "})
    assert r.status_code == 422


def test_rename_flow_does_not_mark_dirty():
    flow_id = ensure_clean_flow()
    settings = client.get("editor/flow", params={"flow_id": flow_id}).json()
    assert settings["has_unsaved_changes"] is False
    r = client.post("/editor/rename_flow/", json={"flow_id": flow_id, "name": "renamed_clean"})
    assert r.status_code == 200, r.text
    settings = client.get("editor/flow", params={"flow_id": flow_id}).json()
    assert settings["has_unsaved_changes"] is False


def test_rename_flow_collision_with_sibling_409():
    """Renaming to a name already used by another flow in the same namespace is rejected,
    and the failed rename leaves the session name untouched."""
    from flowfile_core.database.models import FlowRegistration

    base_dir = find_parent_directory("Flowfile") / "flowfile_core/tests/support_files/flows/tmp"
    src_a = str(base_dir / "rename_col_src_a.yaml")
    src_b = str(base_dir / "rename_col_src_b.yaml")
    remove_flow(src_a)
    remove_flow(src_b)
    ns = _ensure_namespace("NsRenameCollision")

    flow_id_a = client.post("editor/create_flow", params={"flow_path": src_a}).json()
    flow_id_b = client.post("editor/create_flow", params={"flow_path": src_b}).json()
    file_a = storage.flows_directory / f"{flow_id_a}_rn_col_a.yaml"
    file_b = storage.flows_directory / f"{flow_id_b}_rn_col_b.yaml"
    for p in (file_a, file_b):
        if p.exists():
            p.unlink()
    try:
        resp_a = client.post(
            "/save_flow_to_catalog",
            params={"flow_id": flow_id_a, "flow_name": "rn_col_a", "namespace_id": ns["id"]},
        )
        assert resp_a.status_code == 200, resp_a.text
        resp_b = client.post(
            "/save_flow_to_catalog",
            params={"flow_id": flow_id_b, "flow_name": "rn_col_b", "namespace_id": ns["id"]},
        )
        assert resp_b.status_code == 200, resp_b.text
        flow_id_b = resp_b.json()

        r = client.post("/editor/rename_flow/", json={"flow_id": flow_id_b, "name": "rn_col_a"})
        assert r.status_code == 409, r.text

        # A failed rename must not leave a half-renamed session.
        flow_b = flow_file_handler.get_flow(flow_id_b)
        assert flow_b.flow_settings.name != "rn_col_a"
        with get_db_context() as db:
            reg_b = db.query(FlowRegistration).filter(FlowRegistration.flow_path == str(file_b)).one()
            assert reg_b.name == "rn_col_b"
    finally:
        for p in (src_a, src_b):
            remove_flow(p)
        for p in (file_a, file_b):
            if p.exists():
                p.unlink()
        with get_db_context() as db:
            db.query(FlowRegistration).filter(
                FlowRegistration.flow_path.in_([str(file_a), str(file_b)])
            ).delete(synchronize_session=False)
            db.commit()


def test_flow_settings_exposes_catalog_display_name():
    """The catalog registration is the naming authority, so every settings read exposes it.

    Regression: only /active_flowfile_sessions/ resolved display_name, so the save
    dialog (which reads /editor/flow) fell back to the file stem and re-registered
    the flow under its pre-rename name.
    """
    from flowfile_core.database.models import FlowRegistration

    base_dir = find_parent_directory("Flowfile") / "flowfile_core/tests/support_files/flows/tmp"
    src_path = str(base_dir / "disp_name_src.yaml")
    remove_flow(src_path)
    ns = _ensure_namespace("NsDisplayName")

    flow_id = client.post("editor/create_flow", params={"flow_path": src_path}).json()
    expected_file = storage.flows_directory / f"{flow_id}_disp_before.yaml"
    if expected_file.exists():
        expected_file.unlink()
    try:
        resp = client.post(
            "/save_flow_to_catalog",
            params={"flow_id": flow_id, "flow_name": "disp_before", "namespace_id": ns["id"]},
        )
        assert resp.status_code == 200, resp.text
        flow_id = resp.json()

        r = client.post("/editor/rename_flow/", json={"flow_id": flow_id, "name": "disp_after"})
        assert r.status_code == 200, r.text

        editor = client.get("editor/flow", params={"flow_id": flow_id}).json()
        assert editor["display_name"] == "disp_after"
        manager = client.get("/flow_settings", params={"flow_id": flow_id}).json()
        assert manager["display_name"] == "disp_after"
    finally:
        remove_flow(src_path)
        if expected_file.exists():
            expected_file.unlink()
        with get_db_context() as db:
            db.query(FlowRegistration).filter(FlowRegistration.flow_path == str(expected_file)).delete(
                synchronize_session=False
            )
            db.commit()


def test_flow_settings_display_name_none_for_unregistered_flow():
    """An unregistered scratch flow has no catalog name to resolve."""
    flow_id = client.post("editor/create_flow", params={"register_in_catalog": False}).json()
    try:
        settings = client.get("editor/flow", params={"flow_id": flow_id}).json()
        assert settings["display_name"] is None
    finally:
        client.post("/editor/close_flow/", params={"flow_id": flow_id})


def test_silent_save_of_opened_flow_preserves_rename():
    """Saving a flow opened from disk must not revert a rename to the file stem.

    Uses /import_flow/ rather than create_flow because only an opened flow has an
    unset save_location, which is what makes save_flow reach its back-fill branch.
    Display-name exposure is covered separately, by a test that owns its own catalog
    registration — opening a flow deliberately creates none.
    """
    base_dir = find_parent_directory("Flowfile") / "flowfile_core/tests/support_files/flows/tmp"
    src_path = str(base_dir / "reopen_rename_src.yaml")
    remove_flow(src_path)

    created_id = client.post("editor/create_flow", params={"flow_path": src_path}).json()
    client.post("/editor/close_flow/", params={"flow_id": created_id})
    try:
        flow_id = client.get("/import_flow/", params={"flow_path": src_path}).json()
        flow = flow_file_handler.get_flow(flow_id)
        assert flow.flow_settings.save_location is None, "Precondition: opened flows have no save_location"

        r = client.post("/editor/rename_flow/", json={"flow_id": flow_id, "name": "renamed_after_open"})
        assert r.status_code == 200, r.text

        save = client.post("/save_flow", params={"flow_id": flow_id})
        assert save.status_code == 200, save.text

        flow = flow_file_handler.get_flow(flow_id)
        assert flow.flow_settings.name == "renamed_after_open", "Save reverted the rename to the file stem"
        assert flow.flow_settings.save_location, "Save should still back-fill save_location"
    finally:
        remove_flow(src_path)


def test_discard_relocated_scratch_file_only_unlinks_scratch_paths(tmp_path):
    """Save-As cleanup deletes only throwaway scratch files, never a real flow's file.

    This is the destructive half of the recents-prune contract behind the designer's
    ``recordRelocatedFlowAsRecent``: the old file must go so its surviving registration
    reports ``file_exists=False`` — but a wrong predicate here destroys user data.
    """
    from uuid import uuid4

    from flowfile_core.routes.routes import _discard_relocated_scratch_file

    def make(directory: Path) -> Path:
        directory.mkdir(parents=True, exist_ok=True)
        path = directory / f"scratch_prune_{uuid4().hex[:8]}.yaml"
        path.write_text("flow: {}")
        return path

    target = str(tmp_path / "relocated_to.yaml")
    quick_create = python_editor = same_path = real_flow = None
    try:
        quick_create = make(Path(storage.unnamed_flows_directory))
        _discard_relocated_scratch_file(str(quick_create), target)
        assert not quick_create.exists(), "quick-create scratch files must be unlinked"

        python_editor = make(Path(storage.python_editor_flows_directory))
        _discard_relocated_scratch_file(str(python_editor), target)
        assert not python_editor.exists(), "python-editor scratch files must be unlinked"

        same_path = make(Path(storage.unnamed_flows_directory))
        _discard_relocated_scratch_file(str(same_path), str(same_path))
        assert same_path.exists(), "a same-path save must not delete the file just saved"

        real_flow = make(tmp_path)
        _discard_relocated_scratch_file(str(real_flow), target)
        assert real_flow.exists(), "a flow outside the scratch dirs must never be deleted"

        _discard_relocated_scratch_file(None, target)
        _discard_relocated_scratch_file(str(quick_create), target)  # already gone: no error
    finally:
        for leftover in (quick_create, python_editor, same_path, real_flow):
            if leftover is not None:
                leftover.unlink(missing_ok=True)


def test_catalog_flow_listing_reports_missing_file():
    """A registration whose file is gone stays listed with ``file_exists=False``.

    The designer prunes stale recent-flow entries off exactly this signal
    (``recordRelocatedFlowAsRecent``), so the listing must report dangling
    registrations rather than hide or garbage-collect them.
    """
    from flowfile_core.database.models import FlowRegistration

    ns = _ensure_namespace("NsFileExistsSignal")
    base_dir = find_parent_directory("Flowfile") / "flowfile_core/tests/support_files/flows/tmp"
    src_path = str(base_dir / "file_exists_signal_src.yaml")
    remove_flow(src_path)

    flow_id = client.post("editor/create_flow", params={"flow_path": src_path}).json()
    registered_path = None
    try:
        resp = client.post(
            "/save_flow_to_catalog",
            params={"flow_id": flow_id, "flow_name": "file_exists_signal_flow", "namespace_id": ns["id"]},
        )
        assert resp.status_code == 200, resp.text
        flow_id = resp.json()

        with get_db_context() as db:
            reg = db.query(FlowRegistration).filter(FlowRegistration.name == "file_exists_signal_flow").first()
            assert reg is not None, "Precondition: save_flow_to_catalog registers the flow"
            registered_path = reg.flow_path

        listing = client.get("/catalog/flows").json()
        entry = next((f for f in listing if f["flow_path"] == registered_path), None)
        assert entry is not None and entry["file_exists"] is True

        os.unlink(registered_path)
        listing = client.get("/catalog/flows").json()
        entry = next((f for f in listing if f["flow_path"] == registered_path), None)
        assert entry is not None, "A registration must outlive its file"
        assert entry["file_exists"] is False
    finally:
        client.post("/editor/close_flow/", params={"flow_id": flow_id})
        remove_flow(src_path)
        if registered_path:
            remove_flow(registered_path)
        with get_db_context() as db:
            db.query(FlowRegistration).filter(
                FlowRegistration.flow_path.in_([p for p in (src_path, registered_path) if p])
            ).delete(synchronize_session=False)
            db.query(FlowRegistration).filter(FlowRegistration.name == "file_exists_signal_flow").delete(
                synchronize_session=False
            )
            db.commit()


def test_catalog_resave_under_own_name_is_idempotent():
    """Saving an already-registered flow to the catalog under its own name overwrites in place.

    Regression: the target filename was always re-derived as ``{flow_id}_{stem}.yaml``,
    which resolves to a new path after a Save-As minted a fresh flow_id — so the
    re-save wrote a YAML and then 409'd on its own registration's name, leaving an
    orphan file behind.
    """
    from flowfile_core.database.models import FlowRegistration

    base_dir = find_parent_directory("Flowfile") / "flowfile_core/tests/support_files/flows/tmp"
    src_path = str(base_dir / "resave_src.yaml")
    remove_flow(src_path)
    ns = _ensure_namespace("NsResaveIdempotent")

    flow_id = client.post("editor/create_flow", params={"flow_path": src_path}).json()
    expected_file = storage.flows_directory / f"{flow_id}_resave_flow.yaml"
    if expected_file.exists():
        expected_file.unlink()
    try:
        resp = client.post(
            "/save_flow_to_catalog",
            params={"flow_id": flow_id, "flow_name": "resave_flow", "namespace_id": ns["id"]},
        )
        assert resp.status_code == 200, resp.text
        flow_id = resp.json()

        again = client.post(
            "/save_flow_to_catalog",
            params={"flow_id": flow_id, "flow_name": "resave_flow", "namespace_id": ns["id"]},
        )
        assert again.status_code == 200, again.text
        assert again.json() == flow_id, "A re-save under the same name must not mint a new flow id"

        with get_db_context() as db:
            regs = (
                db.query(FlowRegistration)
                .filter(FlowRegistration.name == "resave_flow", FlowRegistration.namespace_id == ns["id"])
                .all()
            )
            assert len(regs) == 1, "Re-save must not create a second registration"
            assert regs[0].flow_path == str(expected_file)
        second_file = storage.flows_directory / f"{flow_id}_resave_flow.yaml"
        if second_file != expected_file:
            assert not second_file.exists(), "Re-save must not leave an orphan file"
    finally:
        remove_flow(src_path)
        for p in (expected_file, storage.flows_directory / f"{flow_id}_resave_flow.yaml"):
            if p.exists():
                p.unlink()
        with get_db_context() as db:
            db.query(FlowRegistration).filter(FlowRegistration.name == "resave_flow").delete(
                synchronize_session=False
            )
            db.commit()


def test_add_node():
    flow_id = ensure_clean_flow()
    response = client.post(
        "/editor/add_node",
        params={"flow_id": flow_id, "node_id": 1, "node_type": "manual_input", "pos_x": 0, "pos_y": 0},
    )
    assert response.status_code == 200, "Node not added"
    assert flow_file_handler.get_node(flow_id, 1).node_type == "manual_input", "Node type not set"


def test_add_generic_settings():
    flow_id = ensure_clean_flow()
    add_node_placeholder("manual_input", flow_id=flow_id)
    input_file = input_schema.NodeManualInput(
        flow_id=flow_id,
        node_id=1,
        raw_data_format=input_schema.RawData.from_pylist(
            [
                {"name": "John", "city": "New York"},
                {"name": "Jane", "city": "Los Angeles"},
                {"name": "Edward", "city": "Chicago"},
                {"name": "Courtney", "city": "Chicago"},
            ]
        ),
    )
    r = client.post("/update_settings/", json=input_file.model_dump(), params={"node_type": "manual_input"})
    assert r.status_code == 200, "Settings not added"
    assert (
        flow_file_handler.get_node(flow_id, 1).setting_input.raw_data_format == input_file.raw_data_format
    ), "Settings not set"


def test_update_settings_list_files():
    """Covers the string-convention dispatch: node_type -> add_list_files + NodeListFiles."""
    import tempfile

    directory = tempfile.mkdtemp()
    (Path(directory) / "a.csv").write_text("x\n1\n")
    (Path(directory) / "b.parquet").write_bytes(b"PAR1")

    flow_id = ensure_clean_flow()
    add_node_placeholder("list_files", node_id=1, flow_id=flow_id)
    settings = input_schema.NodeListFiles(flow_id=flow_id, node_id=1, path=directory, file_types=["csv"])
    r = client.post("/update_settings/", json=settings.model_dump(), params={"node_type": "list_files"})
    assert r.status_code == 200, r.text

    flow = flow_file_handler.get_flow(flow_id)
    node = flow.get_node(1)
    assert node.node_type == "list_files"
    assert [c.column_name for c in node.get_predicted_schema()][:2] == ["file_name", "file_path"]

    flow.run_graph()
    data = node.get_resulting_data().collect()
    assert data["file_name"].to_list() == ["a.csv"]


def test_update_settings_invalid_identifier_returns_422():
    flow_id = ensure_clean_flow()
    add_node_placeholder("database_writer", flow_id=flow_id)
    bad_settings = {
        "flow_id": flow_id,
        "node_id": 1,
        "database_write_settings": {
            "connection_mode": "inline",
            "table_name": "tesst-2",
            "if_exists": "append",
        },
    }
    r = client.post("/update_settings/", json=bad_settings, params={"node_type": "database_writer"})
    assert r.status_code == 422, f"Validation errors should be 422, got {r.status_code}"
    detail = r.json()["detail"]
    assert "Invalid SQL identifier" in detail, detail
    assert "table_name" in detail, detail


def test_update_settings_unknown_flow_returns_404():
    missing_flow_id = 987_654_321
    assert flow_file_handler.get_flow(missing_flow_id) is None
    settings = {"flow_id": missing_flow_id, "node_id": 1, "raw_data_format": {"columns": [], "data": []}}
    r = client.post("/update_settings/", json=settings, params={"node_type": "manual_input"})
    assert r.status_code == 404, r.text
    assert r.json()["detail"] == "could not find the flow"


def test_connect_node():
    flow_id = ensure_clean_flow()
    add_node(flow_id, 1, node_type="manual_input", pos_x=0, pos_y=0)
    add_node(flow_id, 2, node_type="select", pos_x=0, pos_y=0)
    connection = input_schema.NodeConnection.create_from_simple_input(1, 2)
    r = client.post("/editor/connect_node/", data=connection.json(), headers={"Content-Type": "application/json"}, params={"flow_id": flow_id})
    assert r.status_code == 200, "Node not connected"
    assert flow_file_handler.get_node(flow_id, 1).leads_to_nodes[0].node_id == 2, "Node from to not connected"
    assert flow_file_handler.get_node(flow_id, 2).all_inputs[0].node_id == 1, "Node to from not connected"


def test_create_flow_with_join():
    flow_id = create_join_graph()
    data = get_join_data(flow_id, how="inner")
    flow = flow_file_handler.get_flow(flow_id)
    r = client.post("/update_settings/", json=data, params={"node_type": "join"})
    assert r.status_code == 200, "Settings not added"
    assert flow.get_node(3).setting_input.join_input.how == "inner", "Settings not set"
    assert flow.get_node(3).node_inputs.main_inputs[0].node_id == 1, "Node not connected"
    assert flow.get_node(3).node_inputs.right_input.node_id == 2, "Node not connected"


def test_delete_main_connection():
    flow_id = create_join_graph()
    data = get_join_data(flow_id, how="inner")
    flow = flow_file_handler.get_flow(flow_id)
    client.post("/update_settings/", json=data, params={"node_type": "join"})
    node_connection: input_schema.NodeConnection = input_schema.NodeConnection.create_from_simple_input(1, 3)
    response = client.post(
        "/editor/delete_connection", data=node_connection.model_dump_json(), headers={"Content-Type": "application/json"}, params={"flow_id": flow_id}
    )
    assert response.status_code == 200, "Connection not deleted"
    assert flow.get_node(1).leads_to_nodes == [], "Connection not deleted"
    assert flow.get_node(3).node_inputs.main_inputs == [], "Connection not deleted"


def test_delete_right_connection():
    flow_id = create_join_graph()
    data = get_join_data(flow_id, how="inner")
    flow = flow_file_handler.get_flow(flow_id)
    client.post("/update_settings/", json=data, params={"node_type": "join"})
    right_connection: input_schema.NodeConnection = input_schema.NodeConnection.create_from_simple_input(2, 3)
    right_connection.input_connection.connection_class = "input-1"
    response = client.post(
        "/editor/delete_connection", data=right_connection.model_dump_json(), headers={"Content-Type": "application/json"}, params={"flow_id": flow_id}
    )
    assert response.status_code == 200, "Connection not deleted"
    assert flow.get_node(2).leads_to_nodes == [], "Connection not deleted"
    assert flow.get_node(3).node_inputs.right_input is None, "Connection not deleted"


def test_delete_connection_with_wrong_input():
    flow_id = create_join_graph()
    data = get_join_data(flow_id, how="inner")
    flow = flow_file_handler.get_flow(flow_id)
    client.post("/update_settings/", json=data, params={"node_type": "join"})
    right_connection: input_schema.NodeConnection = input_schema.NodeConnection.create_from_simple_input(2, 3)
    response = client.post(
        "/editor/delete_connection", data=right_connection.model_dump_json(), headers={"Content-Type": "application/json"}, params={"flow_id": flow_id}
    )
    assert response.status_code == 422, "Connection should not be able to delete"
    assert flow.get_node(2).leads_to_nodes != [], "Connection should not be deleted"
    assert flow.get_node(3).node_inputs.main_inputs != [], "Connection not should not be deleted"


def test_run_error_flow_with_join():
    flow_id = create_join_graph()
    data = get_join_data(flow_id, how="inner")
    flow = flow_file_handler.get_flow(flow_id)
    client.post("/update_settings/", json=data, params={"node_type": "join"})
    right_connection: input_schema.NodeConnection = input_schema.NodeConnection.create_from_simple_input(2, 3)
    right_connection.input_connection.connection_class = "input-1"
    response = client.post(
        "/editor/delete_connection", data=right_connection.model_dump_json(), headers={"Content-Type": "application/json"}, params={"flow_id": flow_id}
    )
    assert response.status_code == 200, "Connection not deleted, breaking off test"
    response = client.post("/flow/run/", params={"flow_id": flow_id})
    assert response.status_code == 200, "Flow should just start as normal"
    assert len(flow.latest_run_info.node_step_result) == 2, "Flow should have only executed 2 nodes"


def test_import_flow():
    if flow_file_handler.get_flow(1):
        flow_file_handler.delete_flow(1)
    flow_path = str(find_parent_directory("Flowfile") / "flowfile_core/tests/support_files/flows/tmp/test_flow.yaml")
    response = client.get("/import_flow", params={"flow_path": flow_path})
    assert response.status_code == 200, "Flow not imported"
    flow_id = response.json()
    assert flow_file_handler.get_flow(flow_id).flow_id == flow_id, "Flow not set"
    assert flow_file_handler.get_flow(flow_id).flow_settings.path == flow_path, "Flow path not set"


def test_import_flow_does_not_register():
    """Opening a .yaml is browsing: it must not mint a catalog row."""
    from flowfile_core.database.models import FlowRegistration

    base_dir = find_parent_directory("Flowfile") / "flowfile_core/tests/support_files/flows/tmp"
    flow_path = str(base_dir / "import_no_register.yaml")
    remove_flow(flow_path)
    with get_db_context() as db:
        db.query(FlowRegistration).filter(FlowRegistration.flow_path == flow_path).delete(synchronize_session=False)
        db.commit()

    # Build the file through create_flow with registration off, so only the open is measured.
    resp = client.post("editor/create_flow", params={"flow_path": flow_path, "register_in_catalog": False})
    assert resp.status_code == 200, f"Create failed: {resp.text}"
    flow_file_handler.get_flow(resp.json()).save_flow(flow_path)
    assert os.path.exists(flow_path), "Fixture flow file should exist before the import"

    try:
        response = client.get("/import_flow", params={"flow_path": flow_path})
        assert response.status_code == 200, f"Import failed: {response.text}"

        with get_db_context() as db:
            assert (
                db.query(FlowRegistration).filter(FlowRegistration.flow_path == flow_path).count() == 0
            ), "Opening a flow must not create a catalog registration"
    finally:
        remove_flow(flow_path)


def test_create_from_template_does_not_register():
    """Instantiating a template creates a session, not a catalog row.

    It used to register ``flows_dir/{stem}.yaml`` — a path the route's own ``finally``
    had just unlinked — so every instantiation minted a permanently dangling row.
    """
    from shared.storage_config import storage

    from flowfile_core.database.models import FlowRegistration

    templates = client.get("/templates/")
    assert templates.status_code == 200, f"Template listing failed: {templates.text}"
    metas = templates.json()
    if not metas:
        pytest.skip("No template flow YAMLs available in this checkout")
    template_id = metas[0]["template_id"]

    before = _registration_paths()
    resp = client.post(f"/templates/{template_id}/create")
    if resp.status_code == 502:
        pytest.skip(f"Template data unavailable offline: {resp.text}")
    assert resp.status_code == 200, f"Template instantiation failed: {resp.text}"
    flow_id = resp.json()

    try:
        assert _registration_paths() == before, "Instantiating a template must not create a registration"
        stem = flow_file_handler.get_flow(flow_id).flow_settings.name
        with get_db_context() as db:
            dangling = (
                db.query(FlowRegistration)
                .filter(FlowRegistration.flow_path.like(f"{storage.flows_directory}%"))
                .filter(FlowRegistration.name == stem)
                .count()
            )
            assert dangling == 0, "No dangling registration should be left behind"
    finally:
        flow_file_handler.delete_flow(flow_id)


def _registration_paths() -> set[str]:
    """Snapshot of every registered flow_path, for before/after comparisons."""
    from flowfile_core.database.models import FlowRegistration

    with get_db_context() as db:
        return {row[0] for row in db.query(FlowRegistration.flow_path).all()}


def test_import_flow_of_registered_flow_still_resolves_registration():
    """Guards the surviving half of the import path: an existing row is still adopted."""
    from flowfile_core.database.models import FlowRegistration

    ns = client.post("/catalog/namespaces", json={"name": "ImportAdoptRegistration"}).json()
    assert "id" in ns, "Namespace not created"

    create = client.post("editor/create_flow", params={"name": "adopt_me", "namespace_id": ns["id"]})
    assert create.status_code == 200, f"Create failed: {create.text}"
    original_id = create.json()
    flow_path = flow_file_handler.get_flow(original_id).flow_settings.path
    flow_file_handler.delete_flow(original_id)

    try:
        with get_db_context() as db:
            reg_id = db.query(FlowRegistration).filter(FlowRegistration.flow_path == flow_path).one().id

        response = client.get("/import_flow", params={"flow_path": flow_path})
        assert response.status_code == 200, f"Import failed: {response.text}"
        reopened = flow_file_handler.get_flow(response.json())
        assert reopened.flow_settings.source_registration_id == reg_id
    finally:
        remove_flow(flow_path)
        with get_db_context() as db:
            db.query(FlowRegistration).filter(FlowRegistration.flow_path == flow_path).delete(
                synchronize_session=False
            )
            db.commit()


def test_delete_connection():
    flow_id = create_flow_with_manual_input_and_select()
    if not flow_file_handler.get_node(flow_id, 1).leads_to_nodes:
        raise Exception("Node not connected, breaking off test")
    node_connection: input_schema.NodeConnection = input_schema.NodeConnection.create_from_simple_input(1, 2)
    response = client.post(
        "/editor/delete_connection", data=node_connection.model_dump_json(), headers={"Content-Type": "application/json"}, params={"flow_id": flow_id}
    )
    assert response.status_code == 200, "Connection not deleted"
    assert 2 not in flow_file_handler.get_node(flow_id, 1).leads_to_nodes, "Connection not deleted"
    assert 1 not in flow_file_handler.get_node(flow_id, 2).all_inputs, "Connection not deleted"


def test_run_invalid_flow():
    flow_id = create_flow_with_manual_input_and_select()
    add_select_node(node_id=3, flow_id=flow_id, node_input_id=2)
    add_select_node(node_id=4, flow_id=flow_id, node_input_id=1)
    flow = flow_file_handler.get_flow(flow_id)
    if not flow_file_handler.get_node(flow_id, 1).leads_to_nodes:
        raise Exception("Node not connected, breaking off test")
    node_connection: input_schema.NodeConnection = input_schema.NodeConnection.create_from_simple_input(1, 2)
    response = client.post(
        "/editor/delete_connection", data=node_connection.model_dump_json(), headers={"Content-Type": "application/json"}, params={"flow_id": flow_id}
    )
    assert response.status_code == 200, "Connection not deleted, breaking off test"
    response = client.post("/flow/run/", params={"flow_id": flow_id})
    assert response.status_code == 200, "Flow should just start as normal"


def test_run_flow_returns_404_for_unknown_id():
    """Stale flow_ids (e.g. after Save As re-keying) must surface as a clean 404
    so the frontend can prompt a reload — not crash with AttributeError 500."""
    response = client.post("/flow/run/", params={"flow_id": 999_999_999})
    assert response.status_code == 404
    assert "no longer in memory" in response.json()["detail"].lower()


def test_save_flow():
    flow_id = create_flow_with_manual_input_and_select()
    imported_flow = flow_file_handler.get_flow(flow_id)
    assert imported_flow.__name__ != "sample_save"
    assert imported_flow.flow_settings.name != "sample_save"
    file_path = str(find_parent_directory("Flowfile") / "flowfile_core/tests/support_files/flows/sample_save.yaml")
    remove_flow(file_path)
    start_time = datetime.datetime.now().timestamp()
    # def save_flow(flow_id: int, flow_path: str = None)
    response = client.post("/save_flow", params={"flow_id": flow_id, "flow_path": file_path})
    assert response.status_code == 200, "Flow not saved"
    assert os.path.exists(file_path), "Flow not saved, file not found"
    assert imported_flow.__name__ == "sample_save"
    assert imported_flow.flow_settings.name == "sample_save"
    assert imported_flow.flow_settings.modified_on > start_time
    remove_flow(file_path)


def test_save_imported_flow():
    path = str(storage.flows_directory / "random_value.yaml")
    response = client.post("/editor/create_flow/", params={"flow_path": path})
    assert response.status_code == 200, "Flow not created"
    created_flow = flow_file_handler.get_flow(response.json())
    assert created_flow.__name__ == "random_value"
    new_path = str(storage.flows_directory / "readable_flow.yaml")

    response = client.post("/save_flow", params={"flow_id": created_flow.flow_id, "flow_path": new_path})
    assert response.status_code == 200, "Flow not saved"
    assert created_flow.__name__ == "readable_flow"


def test_save_flow_to_catalog_prefixes_filename():
    """Two flows sharing a user-chosen name save to distinct files and catalog rows."""
    from flowfile_core.database.models import FlowRegistration

    shared_name = "collision_test_flow"
    base_dir = find_parent_directory("Flowfile") / "flowfile_core/tests/support_files/flows/tmp"
    path_a = str(base_dir / "catalog_save_a.yaml")
    path_b = str(base_dir / "catalog_save_b.yaml")
    remove_flow(path_a)
    remove_flow(path_b)

    ns_a = client.post("/catalog/namespaces", json={"name": "NsA_collision_endpoint"}).json()
    ns_b = client.post("/catalog/namespaces", json={"name": "NsB_collision_endpoint"}).json()
    assert "id" in ns_a and "id" in ns_b, "Namespaces not created"

    flow_id_a = client.post("editor/create_flow", params={"flow_path": path_a}).json()
    flow_id_b = client.post("editor/create_flow", params={"flow_path": path_b}).json()
    assert flow_id_a != flow_id_b, "Setup produced duplicate flow ids"

    expected_a = storage.flows_directory / f"{flow_id_a}_{shared_name}.yaml"
    expected_b = storage.flows_directory / f"{flow_id_b}_{shared_name}.yaml"
    # Make sure we're not passing the test from stale state
    for p in (expected_a, expected_b):
        if p.exists():
            p.unlink()

    try:
        resp_a = client.post(
            "/save_flow_to_catalog",
            params={"flow_id": flow_id_a, "flow_name": shared_name, "namespace_id": ns_a["id"]},
        )
        assert resp_a.status_code == 200, f"First catalog save failed: {resp_a.text}"

        resp_b = client.post(
            "/save_flow_to_catalog",
            params={"flow_id": flow_id_b, "flow_name": shared_name, "namespace_id": ns_b["id"]},
        )
        assert resp_b.status_code == 200, f"Second catalog save failed: {resp_b.text}"

        assert expected_a.exists(), f"First catalog file missing: {expected_a}"
        assert expected_b.exists(), f"Second catalog file missing: {expected_b}"
        assert expected_a != expected_b

        with get_db_context() as db:
            regs = (
                db.query(FlowRegistration)
                .filter(FlowRegistration.flow_path.in_([str(expected_a), str(expected_b)]))
                .all()
            )
            assert len(regs) == 2, f"Expected two registrations, got {len(regs)}"
            by_path = {r.flow_path: r.namespace_id for r in regs}
            assert by_path[str(expected_a)] == ns_a["id"]
            assert by_path[str(expected_b)] == ns_b["id"]
    finally:
        for p in (expected_a, expected_b):
            if p.exists():
                p.unlink()
        with get_db_context() as db:
            db.query(FlowRegistration).filter(
                FlowRegistration.flow_path.in_([str(expected_a), str(expected_b)])
            ).delete(synchronize_session=False)
            db.commit()


def test_undo_preserves_catalog_display_name_and_path():
    """Regression: undo must keep a catalog flow's clean display_name + path.

    Previously undo dropped ``flow_settings.path``, so the session's display-name
    lookup failed (the UI reverted to the raw ``{flow_id}_`` file stem) and a silent
    save could no longer relink to the original catalog registration.
    """
    from flowfile_core.database.models import FlowRegistration
    from flowfile_core.flowfile.history_manager import HistoryConfig
    from flowfile_core.schemas.history_schema import HistoryActionType

    base_dir = find_parent_directory("Flowfile") / "flowfile_core/tests/support_files/flows/tmp"
    src_path = str(base_dir / "undo_display_src.yaml")
    remove_flow(src_path)
    ns = client.post("/catalog/namespaces", json={"name": "NsUndoDisplay"}).json()
    assert "id" in ns, "Namespace not created"

    src_flow_id = client.post("editor/create_flow", params={"flow_path": src_path}).json()
    expected_file = storage.flows_directory / f"{src_flow_id}_undo_disp.yaml"
    if expected_file.exists():
        expected_file.unlink()
    try:
        resp = client.post(
            "/save_flow_to_catalog",
            params={"flow_id": src_flow_id, "flow_name": "undo_disp", "namespace_id": ns["id"]},
        )
        assert resp.status_code == 200, resp.text
        flow_id = resp.json()
        assert isinstance(flow_id, int)

        def _session():
            sessions = client.get("/active_flowfile_sessions/").json()
            return next((s for s in sessions if s["flow_id"] == flow_id), None)

        # Baseline: the clean display_name is resolved from the registration by path.
        before = _session()
        assert before is not None, "Saved flow has no active session"
        assert before["display_name"] == "undo_disp"
        assert before["path"], "Saved flow should have a path"

        # Make an undoable change on the live flow, then undo via the route.
        flow = flow_file_handler.get_flow(flow_id)
        flow.flow_settings.track_history = False
        flow._history_manager._config = HistoryConfig(enabled=True)
        flow.capture_history_snapshot(HistoryActionType.ADD_NODE, "before add")
        flow.add_node_promise(input_schema.NodePromise(flow_id=flow_id, node_id=1, node_type="manual_input"))

        undo = client.post("/editor/undo/", params={"flow_id": flow_id})
        assert undo.status_code == 200 and undo.json()["success"], undo.text

        # Regression assertions: identity survived the undo.
        after = _session()
        assert after is not None
        assert after["display_name"] == "undo_disp", "Undo must not drop the catalog display name"
        assert after["path"], "Undo must not wipe the flow path"

        # A silent same-path save still works (it needs the preserved path).
        save = client.post("/save_flow", params={"flow_id": flow_id})
        assert save.status_code == 200, save.text
    finally:
        remove_flow(src_path)
        if expected_file.exists():
            expected_file.unlink()
        with get_db_context() as db:
            db.query(FlowRegistration).filter(
                FlowRegistration.flow_path == str(expected_file)
            ).delete(synchronize_session=False)
            db.commit()


def test_save_flow_to_catalog_refuses_overwrite_of_foreign_file():
    """A pre-existing file with no catalog registration must not be overwritten."""
    from flowfile_core.database.models import FlowRegistration

    shared_name = "foreign_overwrite_test"
    base_dir = find_parent_directory("Flowfile") / "flowfile_core/tests/support_files/flows/tmp"
    source_path = str(base_dir / "foreign_overwrite_source.yaml")
    remove_flow(source_path)

    ns = client.post("/catalog/namespaces", json={"name": "NsForeign_overwrite"}).json()
    assert "id" in ns, "Namespace not created"

    flow_id = client.post("editor/create_flow", params={"flow_path": source_path}).json()

    # Pre-create the managed target with no DB registration.
    expected_target = storage.flows_directory / f"{flow_id}_{shared_name}.yaml"
    if expected_target.exists():
        expected_target.unlink()
    expected_target.parent.mkdir(parents=True, exist_ok=True)
    expected_target.write_text("# preexisting unrelated file\n")

    try:
        resp = client.post(
            "/save_flow_to_catalog",
            params={"flow_id": flow_id, "flow_name": shared_name, "namespace_id": ns["id"]},
        )
        assert resp.status_code == 409, f"Expected 409, got {resp.status_code}: {resp.text}"
        # Confirm the pre-existing content was left untouched
        assert expected_target.read_text() == "# preexisting unrelated file\n"
    finally:
        if expected_target.exists():
            expected_target.unlink()
        remove_flow(source_path)
        with get_db_context() as db:
            db.query(FlowRegistration).filter(
                FlowRegistration.flow_path == str(expected_target)
            ).delete(synchronize_session=False)
            db.commit()


def test_save_flow_to_catalog_keeps_old_file_on_rename():
    """Saving a catalog flow under a new name is a copy, not a move: the previous
    managed yaml survives so Save-As never destroys the original."""
    from flowfile_core.database.models import FlowRegistration

    first_name = "rename_before"
    second_name = "rename_after"
    base_dir = find_parent_directory("Flowfile") / "flowfile_core/tests/support_files/flows/tmp"
    source_path = str(base_dir / "rename_source.yaml")
    remove_flow(source_path)

    ns = client.post("/catalog/namespaces", json={"name": "NsRename_endpoint"}).json()
    assert "id" in ns, "Namespace not created"

    flow_id = client.post("editor/create_flow", params={"flow_path": source_path}).json()

    first_expected = storage.flows_directory / f"{flow_id}_{first_name}.yaml"
    if first_expected.exists():
        first_expected.unlink()

    try:
        resp_first = client.post(
            "/save_flow_to_catalog",
            params={"flow_id": flow_id, "flow_name": first_name, "namespace_id": ns["id"]},
        )
        assert resp_first.status_code == 200, f"First save failed: {resp_first.text}"
        new_flow_id = resp_first.json()
        assert first_expected.exists(), "First-name file should exist after initial save"

        second_expected = storage.flows_directory / f"{new_flow_id}_{second_name}.yaml"
        if second_expected.exists():
            second_expected.unlink()

        resp_second = client.post(
            "/save_flow_to_catalog",
            params={"flow_id": new_flow_id, "flow_name": second_name, "namespace_id": ns["id"]},
        )
        assert resp_second.status_code == 200, f"Second save failed: {resp_second.text}"
        assert second_expected.exists(), "Second-name file should exist after rename save"
        assert first_expected.exists(), (
            f"Save-As under a new name must not delete the original file {first_expected}"
        )
    finally:
        for p in (first_expected, locals().get("second_expected")):
            if p is not None and Path(p).exists():
                Path(p).unlink()
        remove_flow(source_path)
        with get_db_context() as db:
            db.query(FlowRegistration).filter(
                FlowRegistration.flow_path.in_(
                    [str(first_expected), str(locals().get("second_expected") or "")]
                )
            ).delete(synchronize_session=False)
            db.commit()


def test_save_flow_to_catalog_rejects_duplicate_name_in_namespace():
    """A new registration may not share its display name with an existing,
    distinct flow in the same namespace — users should overwrite instead."""
    from flowfile_core.database.models import FlowRegistration

    shared_name = "dup_name_collision"
    base_dir = find_parent_directory("Flowfile") / "flowfile_core/tests/support_files/flows/tmp"
    path_a = str(base_dir / "dup_name_source_a.yaml")
    path_b = str(base_dir / "dup_name_source_b.yaml")
    remove_flow(path_a)
    remove_flow(path_b)

    ns = client.post("/catalog/namespaces", json={"name": "NsDupNameCollision"}).json()
    assert "id" in ns, "Namespace not created"

    flow_id_a = client.post("editor/create_flow", params={"flow_path": path_a}).json()
    flow_id_b = client.post("editor/create_flow", params={"flow_path": path_b}).json()

    expected_a = storage.flows_directory / f"{flow_id_a}_{shared_name}.yaml"
    expected_b = storage.flows_directory / f"{flow_id_b}_{shared_name}.yaml"
    for p in (expected_a, expected_b):
        if p.exists():
            p.unlink()

    try:
        resp_a = client.post(
            "/save_flow_to_catalog",
            params={"flow_id": flow_id_a, "flow_name": shared_name, "namespace_id": ns["id"]},
        )
        assert resp_a.status_code == 200, f"First save failed: {resp_a.text}"

        resp_b = client.post(
            "/save_flow_to_catalog",
            params={"flow_id": flow_id_b, "flow_name": shared_name, "namespace_id": ns["id"]},
        )
        assert resp_b.status_code == 409, (
            f"Expected 409 for duplicate name, got {resp_b.status_code}: {resp_b.text}"
        )
        assert "already exists" in resp_b.text.lower()
        # The second flow's file should NOT have been written.
        assert not expected_b.exists(), (
            "Rejected save should not have written a file"
        )
    finally:
        for p in (expected_a, expected_b):
            if p.exists():
                p.unlink()
        with get_db_context() as db:
            db.query(FlowRegistration).filter(
                FlowRegistration.flow_path.in_([str(expected_a), str(expected_b)])
            ).delete(synchronize_session=False)
            db.commit()


def test_save_flow_to_catalog_slugifies_separators_no_traversal():
    """A flow_name containing path separators is slugified into a safe filename
    under the managed dir — never used to traverse out of it."""
    from flowfile_core.database.models import FlowRegistration

    base_dir = find_parent_directory("Flowfile") / "flowfile_core/tests/support_files/flows/tmp"
    source_path = str(base_dir / "separator_slug_source.yaml")
    remove_flow(source_path)

    ns = client.post("/catalog/namespaces", json={"name": "NsSeparatorSlug_endpoint"}).json()
    assert "id" in ns, "Namespace not created"

    flow_id = client.post("editor/create_flow", params={"flow_path": source_path}).json()
    # "../evil" slugifies to "evil"; the only legitimate target is under the managed dir.
    expected = storage.flows_directory / f"{flow_id}_evil.yaml"
    traversal_target = storage.flows_directory.parent / "evil.yaml"
    for p in (expected, traversal_target):
        if p.exists():
            p.unlink()
    try:
        resp = client.post(
            "/save_flow_to_catalog",
            params={"flow_id": flow_id, "flow_name": "../evil", "namespace_id": ns["id"]},
        )
        assert resp.status_code == 200, f"Expected 200, got {resp.status_code}: {resp.text}"
        assert expected.exists(), f"Slugified file missing under managed dir: {expected}"
        assert not traversal_target.exists(), "Save must not escape the managed flows directory"

        # The raw name is preserved as the display label; only the filename is slugified.
        with get_db_context() as db:
            reg = db.query(FlowRegistration).filter(FlowRegistration.flow_path == str(expected)).one()
            assert reg.name == "../evil"
    finally:
        remove_flow(source_path)
        for p in (expected, traversal_target):
            if p.exists():
                p.unlink()
        with get_db_context() as db:
            db.query(FlowRegistration).filter(FlowRegistration.flow_path == str(expected)).delete(
                synchronize_session=False
            )
            db.commit()


def test_save_flow_to_catalog_allows_name_with_spaces():
    """Regression: a friendly flow name with spaces saves successfully — the name
    is a free-form display label and only the on-disk filename is slugified."""
    from flowfile_core.database.models import FlowRegistration

    base_dir = find_parent_directory("Flowfile") / "flowfile_core/tests/support_files/flows/tmp"
    source_path = str(base_dir / "spaced_name_source.yaml")
    remove_flow(source_path)

    ns = client.post("/catalog/namespaces", json={"name": "NsSpacedName_endpoint"}).json()
    assert "id" in ns, "Namespace not created"

    flow_id = client.post("editor/create_flow", params={"flow_path": source_path}).json()
    expected = storage.flows_directory / f"{flow_id}_market_analytics.yaml"
    if expected.exists():
        expected.unlink()
    try:
        resp = client.post(
            "/save_flow_to_catalog",
            params={"flow_id": flow_id, "flow_name": "market analytics", "namespace_id": ns["id"]},
        )
        assert resp.status_code == 200, f"Expected 200, got {resp.status_code}: {resp.text}"
        assert expected.exists(), f"Slugified file missing: {expected}"

        with get_db_context() as db:
            reg = db.query(FlowRegistration).filter(FlowRegistration.flow_path == str(expected)).one()
            assert reg.name == "market analytics", "Display name should preserve the spaces"
    finally:
        remove_flow(source_path)
        if expected.exists():
            expected.unlink()
        with get_db_context() as db:
            db.query(FlowRegistration).filter(FlowRegistration.flow_path == str(expected)).delete(
                synchronize_session=False
            )
            db.commit()


def test_create_flow_registers_in_selected_namespace():
    """create_flow with namespace_id registers directly in that namespace, not Local Flows."""
    from flowfile_core.database.models import FlowRegistration

    base_dir = find_parent_directory("Flowfile") / "flowfile_core/tests/support_files/flows/tmp"
    flow_path = str(base_dir / "ns_create_target.yaml")
    remove_flow(flow_path)

    ns = client.post("/catalog/namespaces", json={"name": "NsCreateFlow_endpoint"}).json()
    assert "id" in ns, "Namespace not created"

    try:
        resp = client.post("editor/create_flow", params={"flow_path": flow_path, "namespace_id": ns["id"]})
        assert resp.status_code == 200, f"Create failed: {resp.text}"
        assert os.path.exists(flow_path), "Flow file should exist after create"

        with get_db_context() as db:
            reg = db.query(FlowRegistration).filter(FlowRegistration.flow_path == flow_path).one()
            assert reg.namespace_id == ns["id"]
            assert reg.name == "ns_create_target"
    finally:
        remove_flow(flow_path)
        with get_db_context() as db:
            db.query(FlowRegistration).filter(FlowRegistration.flow_path == flow_path).delete(
                synchronize_session=False
            )
            db.commit()


def test_create_flow_without_namespace_auto_registers_local_flows():
    """Regression guard: create_flow without namespace_id keeps auto-registering under Local Flows."""
    from flowfile_core.database.init_db import init_db
    from flowfile_core.database.models import CatalogNamespace, FlowRegistration

    # Earlier catalog test files wipe all CatalogNamespace rows via autouse fixtures,
    # so the seeded "General > Local Flows" may be gone by the time this runs. Re-seed
    # (idempotent) so auto-registration has a namespace to land in.
    init_db()

    base_dir = find_parent_directory("Flowfile") / "flowfile_core/tests/support_files/flows/tmp"
    flow_path = str(base_dir / "ns_create_default.yaml")
    remove_flow(flow_path)

    try:
        resp = client.post("editor/create_flow", params={"flow_path": flow_path})
        assert resp.status_code == 200, f"Create failed: {resp.text}"

        with get_db_context() as db:
            reg = db.query(FlowRegistration).filter(FlowRegistration.flow_path == flow_path).one()
            ns = db.get(CatalogNamespace, reg.namespace_id)
            assert ns.name == "Local Flows"
    finally:
        remove_flow(flow_path)
        with get_db_context() as db:
            db.query(FlowRegistration).filter(FlowRegistration.flow_path == flow_path).delete(
                synchronize_session=False
            )
            db.commit()


def test_create_flow_skip_catalog_registration():
    """``register_in_catalog=False`` opens a session and still writes the YAML.

    The two switches are deliberately independent: fusing them is what made the
    designer's "Also register in catalog" checkbox unable to express "on disk, not
    in the catalog". Registration off must not silently also mean "no file".
    """
    from flowfile_core.database.init_db import init_db
    from flowfile_core.database.models import FlowRegistration

    # Re-seed namespaces (autouse catalog fixtures may have wiped them) so that a
    # regression where the flag is ignored would actually have somewhere to register.
    init_db()

    base_dir = find_parent_directory("Flowfile") / "flowfile_core/tests/support_files/flows/tmp"
    flow_path = str(base_dir / "ns_create_unregistered.yaml")
    remove_flow(flow_path)

    try:
        resp = client.post(
            "editor/create_flow",
            params={"flow_path": flow_path, "register_in_catalog": False},
        )
        assert resp.status_code == 200, f"Create failed: {resp.text}"
        flow_id = resp.json()
        assert isinstance(flow_id, int), "create_flow should still return a session flow_id"

        assert os.path.exists(flow_path), "register_in_catalog=False must still persist the flow file"

        flow = flow_file_handler.get_flow(flow_id)
        assert flow is not None, "the unregistered flow should still be a live in-memory session"
        assert flow.flow_settings.source_registration_id is None

        with get_db_context() as db:
            reg = db.query(FlowRegistration).filter(FlowRegistration.flow_path == flow_path).one_or_none()
            assert reg is None, "register_in_catalog=False must not create a catalog registration"
    finally:
        remove_flow(flow_path)
        with get_db_context() as db:
            db.query(FlowRegistration).filter(FlowRegistration.flow_path == flow_path).delete(
                synchronize_session=False
            )
            db.commit()


def test_create_flow_persist_false_writes_no_yaml():
    """``persist=False`` defers the YAML write to the first explicit save or run.

    Registration is unaffected — it is the other switch — so this create still lands
    a catalog row, just one whose file does not exist yet.
    """
    from flowfile_core.database.init_db import init_db
    from flowfile_core.database.models import FlowRegistration

    init_db()

    base_dir = find_parent_directory("Flowfile") / "flowfile_core/tests/support_files/flows/tmp"
    flow_path = str(base_dir / "ns_create_ephemeral.yaml")
    remove_flow(flow_path)

    try:
        resp = client.post(
            "editor/create_flow",
            params={"flow_path": flow_path, "persist": False},
        )
        assert resp.status_code == 200, f"Create failed: {resp.text}"
        flow_id = resp.json()

        assert not os.path.exists(flow_path), "persist=False must not write the YAML to disk"

        flow = flow_file_handler.get_flow(flow_id)
        assert flow is not None, "the deferred flow should still be a live in-memory session"
        assert flow.has_unsaved_changes() is False, "a fresh deferred flow should have a clean dirty baseline"

        with get_db_context() as db:
            reg = db.query(FlowRegistration).filter(FlowRegistration.flow_path == flow_path).one_or_none()
            assert reg is not None, "persist only controls the file, never the registration"
    finally:
        remove_flow(flow_path)
        with get_db_context() as db:
            db.query(FlowRegistration).filter(FlowRegistration.flow_path == flow_path).delete(
                synchronize_session=False
            )
            db.commit()


def test_create_flow_default_persists_to_disk():
    """A default create still writes the flow YAML to disk.

    Guards the split between ``persist`` and ``register_in_catalog``: neither flag's
    default may drift, and neither may start implying the other.
    """
    from flowfile_core.database.init_db import init_db
    from flowfile_core.database.models import FlowRegistration

    init_db()

    base_dir = find_parent_directory("Flowfile") / "flowfile_core/tests/support_files/flows/tmp"
    flow_path = str(base_dir / "default_create_persist.yaml")
    remove_flow(flow_path)

    try:
        resp = client.post("editor/create_flow", params={"flow_path": flow_path})
        assert resp.status_code == 200, f"Create failed: {resp.text}"
        assert os.path.exists(flow_path), "a default create must persist the flow YAML to disk"
    finally:
        remove_flow(flow_path)
        with get_db_context() as db:
            db.query(FlowRegistration).filter(FlowRegistration.flow_path == flow_path).delete(
                synchronize_session=False
            )
            db.commit()


def test_save_as_register_in_catalog_false_creates_no_registration():
    """Unchecking "Also register in catalog" on Save As must actually opt out.

    A null namespace alone routes into auto-registration on the backend, which is
    exactly the checkbox lie this flag closes. The default save-as (flag omitted)
    must keep auto-registering under General > Local Flows.
    """
    from flowfile_core.database.models import CatalogNamespace, FlowRegistration

    base_dir = find_parent_directory("Flowfile") / "flowfile_core/tests/support_files/flows/tmp"
    path_a = str(base_dir / "save_as_optout_a.yaml")
    path_b = str(base_dir / "save_as_optout_b.yaml")
    path_c = str(base_dir / "save_as_optout_c.yaml")

    def _drop_registrations():
        with get_db_context() as db:
            db.query(FlowRegistration).filter(FlowRegistration.flow_path.in_([path_a, path_b, path_c])).delete(
                synchronize_session=False
            )
            db.commit()

    for p in (path_a, path_b, path_c):
        remove_flow(p)
    _drop_registrations()

    try:
        created_id = client.post(
            "editor/create_flow", params={"flow_path": path_a, "register_in_catalog": False}
        ).json()

        opted_out = client.post(
            "/save_flow", params={"flow_id": created_id, "flow_path": path_b, "register_in_catalog": False}
        )
        assert opted_out.status_code == 200, f"Save As failed: {opted_out.text}"
        saved_id = opted_out.json()
        assert os.path.exists(path_b), "Opting out of registration must still write the file"
        with get_db_context() as db:
            assert (
                db.query(FlowRegistration).filter(FlowRegistration.flow_path == path_b).count() == 0
            ), "register_in_catalog=False must not mint a registration on Save As"

        default_save = client.post("/save_flow", params={"flow_id": saved_id, "flow_path": path_c})
        assert default_save.status_code == 200, f"Default Save As failed: {default_save.text}"
        with get_db_context() as db:
            reg = db.query(FlowRegistration).filter(FlowRegistration.flow_path == path_c).one_or_none()
            assert reg is not None, "A default Save As must keep auto-registering"
            assert db.get(CatalogNamespace, reg.namespace_id).name == "Local Flows"
    finally:
        for p in (path_a, path_b, path_c):
            remove_flow(p)
        _drop_registrations()


def test_namespace_with_register_off_is_rejected():
    """namespace_id + register_in_catalog=False is contradictory: 422, before any
    namespace lookup (a bogus id must not turn it into a 404)."""
    base_dir = find_parent_directory("Flowfile") / "flowfile_core/tests/support_files/flows/tmp"
    flow_path = str(base_dir / "ns_contradiction.yaml")
    remove_flow(flow_path)

    resp = client.post(
        "editor/create_flow",
        params={"flow_path": flow_path, "namespace_id": 999_999, "register_in_catalog": False},
    )
    assert resp.status_code == 422, resp.text
    assert not os.path.exists(flow_path), "a rejected create must not leave a file behind"

    flow_id = client.post("editor/create_flow", params={"flow_path": flow_path, "register_in_catalog": False}).json()
    try:
        resp = client.post(
            "/save_flow",
            params={
                "flow_id": flow_id,
                "flow_path": flow_path,
                "namespace_id": 999_999,
                "register_in_catalog": False,
            },
        )
        assert resp.status_code == 422, resp.text
    finally:
        remove_flow(flow_path)


def test_create_flow_name_collision_in_namespace_409():
    """A second create with the same name in the same namespace is rejected before any file is written."""
    from flowfile_core.database.models import FlowRegistration

    base_dir = find_parent_directory("Flowfile") / "flowfile_core/tests/support_files/flows/tmp"
    other_dir = find_parent_directory("Flowfile") / "flowfile_core/tests/support_files/flows"
    path_a = str(base_dir / "ns_create_collision.yaml")
    path_b = str(other_dir / "ns_create_collision.yaml")
    remove_flow(path_a)
    remove_flow(path_b)

    ns = client.post("/catalog/namespaces", json={"name": "NsCreateCollision_endpoint"}).json()
    assert "id" in ns, "Namespace not created"

    try:
        resp_a = client.post("editor/create_flow", params={"flow_path": path_a, "namespace_id": ns["id"]})
        assert resp_a.status_code == 200, f"First create failed: {resp_a.text}"

        resp_b = client.post("editor/create_flow", params={"flow_path": path_b, "namespace_id": ns["id"]})
        assert resp_b.status_code == 409, f"Expected 409, got {resp_b.status_code}: {resp_b.text}"
        assert not os.path.exists(path_b), "Rejected create must not leave a file behind"
    finally:
        remove_flow(path_a)
        remove_flow(path_b)
        with get_db_context() as db:
            db.query(FlowRegistration).filter(FlowRegistration.flow_path.in_([path_a, path_b])).delete(
                synchronize_session=False
            )
            db.commit()


def test_create_flow_nonexistent_namespace_404():
    """create_flow with a namespace_id that does not exist is rejected before any file is written."""
    base_dir = find_parent_directory("Flowfile") / "flowfile_core/tests/support_files/flows/tmp"
    flow_path = str(base_dir / "ns_create_missing_ns.yaml")
    remove_flow(flow_path)

    try:
        resp = client.post("editor/create_flow", params={"flow_path": flow_path, "namespace_id": 99999999})
        assert resp.status_code == 404, f"Expected 404, got {resp.status_code}: {resp.text}"
        assert not os.path.exists(flow_path), "Rejected create must not leave a file behind"
    finally:
        remove_flow(flow_path)


def test_overwrite_flow_in_catalog_preserves_metadata():
    """Overwriting writes the source flow's YAML into the target's path while
    keeping the target's name + namespace, and stamps the preserved
    registration id onto the resulting in-memory flow."""
    from flowfile_core.database.models import FlowRegistration

    target_name = "alpha_overwrite_target"
    base_dir = find_parent_directory("Flowfile") / "flowfile_core/tests/support_files/flows/tmp"
    source_path_a = str(base_dir / "overwrite_target_source.yaml")
    source_path_b = str(base_dir / "overwrite_replacement_source.yaml")
    remove_flow(source_path_a)
    remove_flow(source_path_b)

    ns = client.post("/catalog/namespaces", json={"name": "NsOverwriteMetadata"}).json()
    assert "id" in ns, "Namespace not created"

    # Flow A: create directly at its catalog-managed path and register.
    flow_id_a = client.post("editor/create_flow", params={"flow_path": source_path_a}).json()
    target_path = storage.flows_directory / f"{flow_id_a}_{target_name}.yaml"
    if target_path.exists():
        target_path.unlink()
    resp_a = client.post(
        "/save_flow_to_catalog",
        params={"flow_id": flow_id_a, "flow_name": target_name, "namespace_id": ns["id"]},
    )
    assert resp_a.status_code == 200, f"Initial catalog save failed: {resp_a.text}"
    assert target_path.exists(), "Target catalog file should exist after initial save"

    with get_db_context() as db:
        reg = (
            db.query(FlowRegistration)
            .filter(FlowRegistration.flow_path == str(target_path))
            .one()
        )
        target_registration_id = reg.id
        original_namespace_id = reg.namespace_id
        original_name = reg.name

    # Flow B: separate flow we will push onto A's registration.
    flow_id_b = client.post("editor/create_flow", params={"flow_path": source_path_b}).json()
    add_node_placeholder("manual_input", node_id=1, flow_id=flow_id_b)
    client.post("/save_flow", params={"flow_id": flow_id_b, "flow_path": source_path_b})

    second_expected = None
    try:
        resp = client.post(
            "/overwrite_flow_in_catalog",
            params={"flow_id": flow_id_b, "target_registration_id": target_registration_id},
        )
        assert resp.status_code == 200, f"Overwrite failed: {resp.text}"
        new_flow_id = resp.json()
        assert new_flow_id != flow_id_b, "Overwrite should produce a new in-memory flow id"

        # File on disk now belongs to the target path.
        assert target_path.exists(), "Target file must still exist after overwrite"

        # Catalog row preserved.
        with get_db_context() as db:
            reg = db.get(FlowRegistration, target_registration_id)
            assert reg is not None, "Target registration must still exist"
            assert reg.name == original_name, "Overwrite must not rename the catalog entry"
            assert reg.namespace_id == original_namespace_id, (
                "Overwrite must not move the catalog entry"
            )

        # The new in-memory flow links back to the preserved registration.
        new_flow = flow_file_handler.get_flow(new_flow_id)
        assert new_flow is not None, "New flow should be registered in the handler"
        assert new_flow.flow_settings.source_registration_id == target_registration_id, (
            "Overwritten flow must carry the preserved source_registration_id"
        )
    finally:
        second_expected = target_path
        if second_expected and second_expected.exists():
            second_expected.unlink()
        remove_flow(source_path_a)
        remove_flow(source_path_b)
        with get_db_context() as db:
            db.query(FlowRegistration).filter(
                FlowRegistration.flow_path == str(target_path)
            ).delete(synchronize_session=False)
            db.commit()


def test_overwrite_flow_in_catalog_404_on_unknown_registration():
    """Unknown target_registration_id must produce a 404."""
    flow_id = create_flow_with_manual_input_and_select()
    resp = client.post(
        "/overwrite_flow_in_catalog",
        params={"flow_id": flow_id, "target_registration_id": 99999999},
    )
    assert resp.status_code == 404, f"Expected 404, got {resp.status_code}: {resp.text}"


def test_overwrite_flow_in_catalog_allows_path_outside_managed_dir():
    """Catalog flows may be registered at arbitrary user-chosen paths (e.g. the
    File System tab with 'Also register in catalog' enabled). Overwrite must
    work for those too — we only rely on ``validate_path_under_cwd`` for
    safety, not on managed-dir membership."""
    from flowfile_core.database.models import FlowRegistration, User

    base_dir = find_parent_directory("Flowfile") / "flowfile_core/tests/support_files/flows/tmp"
    target_path = str(base_dir / "outside_managed_target.yaml")
    source_path = str(base_dir / "outside_managed_source.yaml")
    remove_flow(target_path)
    remove_flow(source_path)

    # Seed the catalog-registered target file with a sentinel so we can prove
    # the overwrite actually replaced the contents.
    Path(target_path).parent.mkdir(parents=True, exist_ok=True)
    Path(target_path).write_text("# sentinel pre-overwrite\n")

    with get_db_context() as db:
        local_user = db.query(User).filter_by(username="local_user").one()
        reg = FlowRegistration(
            name="outside_target",
            flow_path=target_path,
            owner_id=local_user.id,
        )
        db.add(reg)
        db.commit()
        db.refresh(reg)
        reg_id = reg.id

    # Source flow lives at a different user-chosen path.
    flow_id = client.post("editor/create_flow", params={"flow_path": source_path}).json()
    add_node_placeholder("manual_input", node_id=1, flow_id=flow_id)
    client.post("/save_flow", params={"flow_id": flow_id, "flow_path": source_path})

    try:
        resp = client.post(
            "/overwrite_flow_in_catalog",
            params={"flow_id": flow_id, "target_registration_id": reg_id},
        )
        assert resp.status_code == 200, f"Expected 200, got {resp.status_code}: {resp.text}"
        assert Path(target_path).exists(), "Target file must exist after overwrite"
        assert Path(target_path).read_text() != "# sentinel pre-overwrite\n", (
            "Overwrite must replace the sentinel contents"
        )
    finally:
        Path(target_path).unlink(missing_ok=True)
        remove_flow(source_path)
        with get_db_context() as db:
            db.query(FlowRegistration).filter(FlowRegistration.id == reg_id).delete(
                synchronize_session=False
            )
            db.commit()


def test_overwrite_flow_in_catalog_403_on_foreign_owner():
    """A user must not be able to overwrite a catalog flow they do not own."""
    from flowfile_core.database.models import FlowRegistration

    target_name = "foreign_owner_overwrite"
    base_dir = find_parent_directory("Flowfile") / "flowfile_core/tests/support_files/flows/tmp"
    source_path = str(base_dir / "foreign_owner_source.yaml")
    remove_flow(source_path)

    ns = client.post("/catalog/namespaces", json={"name": "NsForeignOwnerOverwrite"}).json()
    assert "id" in ns, "Namespace not created"

    flow_id = client.post("editor/create_flow", params={"flow_path": source_path}).json()
    target_path = storage.flows_directory / f"{flow_id}_{target_name}.yaml"
    if target_path.exists():
        target_path.unlink()
    resp = client.post(
        "/save_flow_to_catalog",
        params={"flow_id": flow_id, "flow_name": target_name, "namespace_id": ns["id"]},
    )
    assert resp.status_code == 200, f"Initial save failed: {resp.text}"
    registered_flow_id = resp.json()

    with get_db_context() as db:
        reg = (
            db.query(FlowRegistration)
            .filter(FlowRegistration.flow_path == str(target_path))
            .one()
        )
        target_registration_id = reg.id
        original_owner_id = reg.owner_id
        # Flip ownership to a non-existent user so the route rejects us.
        reg.owner_id = original_owner_id + 99999
        db.commit()

    try:
        resp = client.post(
            "/overwrite_flow_in_catalog",
            params={
                "flow_id": registered_flow_id,
                "target_registration_id": target_registration_id,
            },
        )
        assert resp.status_code == 403, f"Expected 403, got {resp.status_code}: {resp.text}"
    finally:
        if target_path.exists():
            target_path.unlink()
        remove_flow(source_path)
        with get_db_context() as db:
            db.query(FlowRegistration).filter(
                FlowRegistration.id == target_registration_id
            ).delete(synchronize_session=False)
            db.commit()


def test_save_flow_get_deprecation_header():
    """GET /save_flow still succeeds but emits a Deprecation header."""
    flow_id = create_flow_with_manual_input_and_select()
    file_path = str(
        find_parent_directory("Flowfile") / "flowfile_core/tests/support_files/flows/sample_deprecation_save.yaml"
    )
    remove_flow(file_path)
    try:
        response = client.get("/save_flow", params={"flow_id": flow_id, "flow_path": file_path})
        assert response.status_code == 200, f"Flow not saved via deprecated GET: {response.text}"
        assert response.headers.get("Deprecation") == "true", (
            "GET /save_flow should return Deprecation: true header"
        )
    finally:
        remove_flow(file_path)


def test_delete_node():
    flow_id = create_flow_with_manual_input_and_select()
    response = client.post("/editor/delete_node", params={"flow_id": flow_id, "node_id": 2})
    assert response.status_code == 200, "Node not deleted"
    assert flow_file_handler.get_flow(flow_id).get_node(2) is None, "Node not deleted"


def test_get_flow_data_v2():
    flow_id = ensure_clean_flow()
    add_node(flow_id, 1, node_type="manual_input", pos_x=0, pos_y=0)
    add_node(flow_id, 2, node_type="select", pos_x=0, pos_y=0)
    connection = input_schema.NodeConnection.create_from_simple_input(1, 2)
    client.post("/editor/connect_node/", data=connection.json(), headers={"Content-Type": "application/json"}, params={"flow_id": flow_id})
    response = client.get("/flow_data/v2", params={"flow_id": flow_id})
    assert response.status_code == 200, "Flow data not retrieved"


def test_flow_data_v2_carries_node_descriptions():
    """The canvas seeds its description cache from this payload."""
    flow_id = create_flow_with_manual_input_and_select()
    response = client.post(
        "/node/description/", json="Load the people", params={"flow_id": flow_id, "node_id": 1}
    )
    assert response.status_code == 200, response.text

    nodes = {n["id"]: n for n in client.get("/flow_data/v2", params={"flow_id": flow_id}).json()["node_inputs"]}
    assert nodes[1]["description"] == "Load the people"
    assert nodes[1]["is_auto_generated"] is False
    assert nodes[2]["is_auto_generated"] is True

    # Bulk payload and per-node GET must agree.
    for node_id in (1, 2):
        single = client.get("/node/description", params={"flow_id": flow_id, "node_id": node_id}).json()
        assert single == {
            "description": nodes[node_id]["description"],
            "is_auto_generated": nodes[node_id]["is_auto_generated"],
        }


def create_flow_with_graphic_walker_input() -> FlowId:
    flow_id = create_flow_with_manual_input()
    add_node(flow_id=flow_id, node_id=2, node_type="explore_data")
    assert flow_file_handler.get_node(flow_id, 2) is not None, "Node not added stopping test"
    connection = input_schema.NodeConnection.create_from_simple_input(1, 2)
    connect_node(flow_id, connection)
    return flow_id


def test_get_graphic_walker_input():
    flow_id = create_flow_with_graphic_walker_input()
    flow_file_handler.get_flow(flow_id).run_graph()

    response = client.get("/analysis_data/graphic_walker_input", params={"flow_id": flow_id, "node_id": 2})
    assert response.status_code == 200, "Graphic walker input not retrieved"
    try:
        input_schema.NodeExploreData(**response.json())
    except Exception as e:
        raise Exception("Invalid response: " + str(e))


def test_error_graphic_walker_input():
    flow_id = create_flow_with_graphic_walker_input()
    response = client.get("/analysis_data/graphic_walker_input", params={"flow_id": flow_id, "node_id": 2})
    assert response.status_code == 422, "Expected 422 Unprocessable Entity when data is not available"


def test_update_flow_with_settings_polars_code():
    flow_id = create_flow_with_manual_input()
    add_node(flow_id, 2, node_type="polars_code", pos_x=0, pos_y=0)
    connection = input_schema.NodeConnection.create_from_simple_input(1, 2)
    connect_node(flow_id, connection)
    settings = {
        "flow_id": flow_id,
        "node_id": 2,
        "pos_x": 668,
        "pos_y": 450,
        "polars_code_input": {"polars_code": '# Add your polars code here\ninput_df.select(pl.col("name"))'},
        "cache_results": False,
        "is_setup": True,
    }
    response = client.post("/update_settings/", json=settings, params={"node_type": "polars_code"})
    assert response.status_code == 200, "Settings not updated"
    assert (
        flow_file_handler.get_node(flow_id, 2).setting_input.polars_code_input.polars_code
        == settings["polars_code_input"]["polars_code"]
    ), "Settings not set"


def test_instant_function_result():
    flow_id = create_flow_with_manual_input()
    add_node(flow_id=flow_id, node_id=2, node_type="formula", pos_x=0, pos_y=0)

    connection = input_schema.NodeConnection.create_from_simple_input(1, 2)
    connect_node(flow_id, connection)
    response = client.get(
        "/custom_functions/instant_result", params={"flow_id": flow_id, "node_id": 2, "func_string": "[name]"}
    )
    assert response.status_code == 200, "Instant function result failed"
    assert response.json()["success"] is not False, "Instant function result failed"


def test_instant_function_result_fail():
    flow_id = create_flow_with_manual_input()
    add_node(flow_id=flow_id, node_id=2, node_type="formula", pos_x=0, pos_y=0)
    connection = input_schema.NodeConnection.create_from_simple_input(1, 2)
    connect_node(flow_id, connection)

    response = client.get(
        "/custom_functions/instant_result", params={"flow_id": flow_id, "node_id": 2, "func_string": "name"}
    )
    assert response.status_code == 200, "Instant function result failed"
    assert not response.json().get("success"), "Instant function result did not fail"


def _chain_entry(name: str, function: str, data_type: str | None = None) -> dict:
    return {"field": {"name": name, "data_type": data_type}, "function": function}


def _formula_chain_flow() -> FlowId:
    """manual_input(name, city) -> formula node 2, wired but with no settings saved yet."""
    flow_id = create_flow_with_manual_input()
    add_node(flow_id=flow_id, node_id=2, node_type="formula", pos_x=0, pos_y=0)
    connect_node(flow_id, input_schema.NodeConnection.create_from_simple_input(1, 2))
    return flow_id


def test_formula_chain_check_accumulates_columns():
    flow_id = _formula_chain_flow()
    response = client.post(
        "/custom_functions/formula_chain_check",
        json={
            "flow_id": flow_id,
            "node_id": 2,
            "entries": [
                _chain_entry("greeting", '"hi " + [name]'),
                _chain_entry("shout", "[greeting] + \"!\""),
            ],
        },
    )
    assert response.status_code == 200, response.text
    body = response.json()
    assert body["available"] is True
    assert [c["name"] for c in body["base_columns"]] == ["name", "city"]
    assert [e["issue"] for e in body["entries"]] == [None, None]
    assert [c["name"] for c in body["entries"][0]["columns"]] == ["name", "city", "greeting"]
    assert [c["name"] for c in body["entries"][1]["columns"]] == ["name", "city", "greeting", "shout"]
    assert {c["data_type"] for c in body["entries"][1]["columns"]} == {"String"}


def test_formula_chain_check_flags_a_forward_reference():
    flow_id = _formula_chain_flow()
    response = client.post(
        "/custom_functions/formula_chain_check",
        json={
            "flow_id": flow_id,
            "node_id": 2,
            "entries": [_chain_entry("early", '"x" + [late]'), _chain_entry("late", "[name]")],
        },
    )
    assert response.status_code == 200, response.text
    entries = response.json()["entries"]
    assert entries[0]["issue"]["kind"] == "missing_column"
    assert entries[0]["issue"]["message"] == "column 'late' not found"
    assert entries[0]["issue"]["suggestion"] is None
    assert entries[1]["issue"] is None
    # cascade suppression: the broken entry still contributes its column
    assert "early" in [c["name"] for c in entries[0]["columns"]]


def test_formula_chain_check_suggests_a_near_match():
    flow_id = _formula_chain_flow()
    response = client.post(
        "/custom_functions/formula_chain_check",
        json={"flow_id": flow_id, "node_id": 2, "entries": [_chain_entry("x", "[nam] + \"!\""), _chain_entry("y", "[cty")]},
    )
    assert response.status_code == 200, response.text
    entries = response.json()["entries"]
    assert entries[0]["issue"] == {
        "message": "column 'nam' not found, did you mean 'name'?",
        "kind": "missing_column",
        "suggestion": {"kind": "replace_column", "from": "nam", "to": "name"},
    }
    assert entries[1]["issue"] == {
        "message": "column reference is not closed, add ]",
        "kind": "parse",
        "suggestion": None,
    }


def test_formula_chain_check_is_unavailable_without_an_upstream():
    flow_id = ensure_clean_flow()
    add_node(flow_id=flow_id, node_id=2, node_type="formula", pos_x=0, pos_y=0)
    response = client.post(
        "/custom_functions/formula_chain_check",
        json={"flow_id": flow_id, "node_id": 2, "entries": [_chain_entry("x", "[name]")]},
    )
    assert response.status_code == 200, response.text
    body = response.json()
    assert body["available"] is False
    assert body["base_columns"] == []
    assert body["entries"] == [{"issue": None, "columns": []}]


def test_formula_chain_instant_result_evaluates_the_chained_entry():
    """Entry 1's column must exist while entry 2 is evaluated; the plain route is the control."""
    flow_id = _formula_chain_flow()
    entries = [_chain_entry("greeting", '"hi " + [name]'), _chain_entry("shout", "[greeting] + \"!\"")]
    response = client.post(
        "/custom_functions/formula_chain_instant_result",
        json={"flow_id": flow_id, "node_id": 2, "entries": entries, "index": 1},
    )
    assert response.status_code == 200, response.text
    assert response.json()["success"] is not False, response.json()

    unchained = client.get(
        "/custom_functions/instant_result",
        params={"flow_id": flow_id, "node_id": 2, "func_string": '[greeting] + "!"'},
    )
    assert unchained.json()["success"] is False, "control: without the chain 'greeting' does not exist"


def test_formula_chain_instant_result_blank_entry_is_neutral():
    """A whitespace-only expression (an empty editor with stray newlines) is skipped, not an error."""
    flow_id = _formula_chain_flow()
    entries = [_chain_entry("greeting", '"hi " + [name]'), _chain_entry("blank", "\n\n  \n")]
    response = client.post(
        "/custom_functions/formula_chain_instant_result",
        json={"flow_id": flow_id, "node_id": 2, "entries": entries, "index": 1},
    )
    assert response.status_code == 200, response.text
    assert response.json() == {"result": "", "success": None}


def test_formula_chain_instant_result_returns_the_chained_value_after_a_run():
    flow_id = _formula_chain_flow()
    flow = flow_file_handler.get_flow(flow_id)
    flow.flow_settings.execution_mode = "Development"
    # The after-run branch reads the run's sampled artifact, which only worker-backed paths produce.
    flow.execution_location = "remote"
    flow.run_graph()
    entries = [_chain_entry("greeting", '"hi " + [name]'), _chain_entry("shout", "[greeting] + \"!\"")]
    response = client.post(
        "/custom_functions/formula_chain_instant_result",
        json={"flow_id": flow_id, "node_id": 2, "entries": entries, "index": 1},
    )
    assert response.status_code == 200, response.text
    assert response.json() == {"success": True, "result": "hi John!"}


def test_formula_chain_instant_result_uses_the_chain_checks_words_for_the_active_row():
    flow_id = _formula_chain_flow()
    for expression, detail in [
        ("[nam]", "column 'nam' not found, did you mean 'name'?"),
        ("[name", "column reference is not closed, add ]"),
    ]:
        response = client.post(
            "/custom_functions/formula_chain_instant_result",
            json={"flow_id": flow_id, "node_id": 2, "entries": [_chain_entry("x", expression)], "index": 0},
        )
        assert response.status_code == 200, response.text
        assert response.json() == {"result": detail, "success": False}


def test_formula_chain_instant_result_attributes_an_earlier_failure():
    flow_id = _formula_chain_flow()
    entries = [_chain_entry("broken", "[nope] + 1"), _chain_entry("uses", "[broken]")]
    response = client.post(
        "/custom_functions/formula_chain_instant_result",
        json={"flow_id": flow_id, "node_id": 2, "entries": entries, "index": 1},
    )
    assert response.status_code == 200, response.text
    body = response.json()
    assert body["success"] is False
    assert body["result"].startswith('Formula 1 ("broken"): ')


def test_flow_run():
    flow_id = create_flow_with_manual_input()
    response = client.post("/flow/run/", params={"flow_id": flow_id})
    assert response.status_code in (200, 202), "Flow not Started"
    assert flow_file_handler.get_flow(flow_id).get_run_info().start_time is not None, "Flow did not run"


def test_first_run_registers_ephemeral_scratch_flow():
    """A scratch flow created with register_in_catalog=False stays out of the catalog
    until its first run, which promotes it into the catalog."""
    from flowfile_core.database.init_db import init_db
    from flowfile_core.database.models import FlowRegistration

    init_db()  # ensure default namespaces exist for auto-registration

    base_dir = find_parent_directory("Flowfile") / "flowfile_core/tests/support_files/flows/tmp"
    flow_path = str(base_dir / "scratch_first_run.yaml")

    def _drop_registration():
        with get_db_context() as db:
            db.query(FlowRegistration).filter(FlowRegistration.flow_path == flow_path).delete(
                synchronize_session=False
            )
            db.commit()

    remove_flow(flow_path)
    _drop_registration()

    try:
        # Both switches off: ephemeral means neither a catalog row nor a file yet.
        resp = client.post(
            "editor/create_flow",
            params={"flow_path": flow_path, "register_in_catalog": False, "persist": False},
        )
        assert resp.status_code == 200, f"Create failed: {resp.text}"
        flow_id = resp.json()

        assert not os.path.exists(flow_path), "scratch flow YAML must not be written before its first run"

        with get_db_context() as db:
            assert (
                db.query(FlowRegistration).filter(FlowRegistration.flow_path == flow_path).one_or_none() is None
            ), "Scratch flow must not be catalogued before its first run"

        add_node_placeholder("manual_input", node_id=1, flow_id=flow_id)
        manual_input = input_schema.NodeManualInput(
            flow_id=flow_id,
            node_id=1,
            raw_data_format=input_schema.RawData.from_pylist([{"name": "John"}, {"name": "Jane"}]),
        )
        client.post("/update_settings/", json=manual_input.model_dump(), params={"node_type": "manual_input"})

        run_resp = client.post("/flow/run/", params={"flow_id": flow_id})
        assert run_resp.status_code in (200, 202), f"Run failed: {run_resp.text}"

        assert os.path.exists(flow_path), "first run must persist the scratch flow YAML to disk"

        with get_db_context() as db:
            reg = db.query(FlowRegistration).filter(FlowRegistration.flow_path == flow_path).one_or_none()
            assert reg is not None, "First run must register the scratch flow in the catalog"
    finally:
        remove_flow(flow_path)
        _drop_registration()


def test_run_does_not_rewrite_opened_flow_file():
    """First-run promotion registers an opened flow without rewriting its file.

    With import-time registration gone, every browsed .yaml takes this path on its
    first run — the promotion's save_flow is scoped to files that don't exist yet
    (ephemeral flows), so a run never silently commits unsaved canvas edits to disk.
    """
    from flowfile_core.database.init_db import init_db
    from flowfile_core.database.models import FlowRegistration

    init_db()

    base_dir = find_parent_directory("Flowfile") / "flowfile_core/tests/support_files/flows/tmp"
    flow_path = str(base_dir / "run_no_rewrite.yaml")

    def _drop_registration():
        with get_db_context() as db:
            db.query(FlowRegistration).filter(FlowRegistration.flow_path == flow_path).delete(
                synchronize_session=False
            )
            db.commit()

    remove_flow(flow_path)
    _drop_registration()

    try:
        created_id = client.post(
            "editor/create_flow", params={"flow_path": flow_path, "register_in_catalog": False}
        ).json()
        client.post("/editor/close_flow/", params={"flow_id": created_id})
        with open(flow_path, "rb") as f:
            on_disk_before = f.read()

        flow_id = client.get("/import_flow/", params={"flow_path": flow_path}).json()
        add_node_placeholder("manual_input", node_id=1, flow_id=flow_id)
        manual_input = input_schema.NodeManualInput(
            flow_id=flow_id,
            node_id=1,
            raw_data_format=input_schema.RawData.from_pylist([{"name": "John"}]),
        )
        client.post("/update_settings/", json=manual_input.model_dump(), params={"node_type": "manual_input"})

        run_resp = client.post("/flow/run/", params={"flow_id": flow_id})
        assert run_resp.status_code in (200, 202), f"Run failed: {run_resp.text}"

        with open(flow_path, "rb") as f:
            assert f.read() == on_disk_before, "Running must not rewrite the opened flow's file"
        with get_db_context() as db:
            reg = db.query(FlowRegistration).filter(FlowRegistration.flow_path == flow_path).one_or_none()
            assert reg is not None, "First run must still register the opened flow"
    finally:
        remove_flow(flow_path)
        _drop_registration()


def test_instant_function_result_after_run():
    flow_id = create_flow_with_manual_input()
    add_node(flow_id=flow_id, node_id=2, node_type="formula", pos_x=0, pos_y=0)
    connection = input_schema.NodeConnection.create_from_simple_input(1, 2)
    connect_node(flow_id, connection)
    flow = flow_file_handler.get_flow(flow_id)
    _ = flow._flow_starts
    flow.flow_settings.execution_mode = "Development"
    # The after-run branch reads the run's sampled artifact (results.example_data_path),
    # which only the worker-backed paths produce — a local run has no artifact to serve.
    flow.execution_location = "remote"
    flow.run_graph()
    response = client.get(
        "/custom_functions/instant_result", params={"flow_id": flow_id, "node_id": 2, "func_string": "[name]"}
    )
    assert response.status_code == 200, "Instant function result failed"
    assert response.json().get("success"), "Instant function result did not fail"


def test_get_node():
    flow_id = create_flow_with_manual_input()
    response = client.get("/node", params={"flow_id": flow_id, "node_id": 1})
    assert response.status_code == 200, "Node not retrieved"
    assert response.json()["node_id"] == 1, "Node not retrieved"
    try:
        output_model.NodeData(**response.json())
    except Exception as e:
        raise Exception("Invalid response: " + str(e))


def test_get_node_data_not_run():
    flow_id = create_flow_with_manual_input()
    response = client.get("/node", params={"flow_id": flow_id, "node_id": 1, "get_data": True})
    assert response.status_code == 200, "Node not retrieved"
    assert response.json()["node_id"] == 1, "Node not retrieved"
    try:
        output_model.NodeData(**response.json())
    except Exception as e:
        raise Exception("Invalid response: " + str(e))
    node_data_parsed = output_model.NodeData(**response.json())
    assert node_data_parsed.main_output.columns == ["name", "city"], "Node data not correct"
    assert node_data_parsed.main_output.data == [], "Node data should be empty"


def test_python_script_node_data_before_run():
    """Opening a python_script node before running should return instantly
    with a predicted schema from the input, not trigger execution."""
    flow_id = create_flow_with_manual_input()  # node 1: manual_input with columns ['name', 'city']

    add_node(flow_id, 2, node_type="python_script", pos_x=200, pos_y=0)
    connection = input_schema.NodeConnection.create_from_simple_input(1, 2)
    connect_node(flow_id, connection)

    settings = input_schema.NodePythonScript(
        flow_id=flow_id,
        node_id=2,
        pos_x=200,
        pos_y=0,
        depending_on_ids=[1],
        python_script_input=input_schema.PythonScriptInput(
            code="df = flowfile_ctx.read_input()\nflowfile_ctx.publish_output(df)",
            kernel_id="some-kernel",
        ),
    )
    r = client.post("/update_settings/", json=settings.model_dump(), params={"node_type": "python_script"})
    assert r.status_code == 200

    response = client.get("/node", params={"flow_id": flow_id, "node_id": 2})
    assert response.status_code == 200

    node_data = output_model.NodeData(**response.json())

    assert node_data.main_output is not None
    assert node_data.main_output.columns == ["name", "city"], "Predicted schema should pass through input columns"
    assert node_data.main_output.data == [], "Node data should be empty before run"


def test_get_node_skips_output_schema_when_not_requested():
    """Opening node settings can skip the node's own output preview (`main_output`).

    For data-dependent nodes like pivot, predicting the output columns requires
    materializing data — work the settings panel never needs, since it only uses
    the input schemas. `include_output=false` must skip it; the default and an
    explicit `include_output=true` must still compute it.
    """
    flow_id = create_flow_with_manual_input()  # node 1: manual_input with columns ['name', 'city']

    add_node(flow_id, 2, node_type="pivot", pos_x=200, pos_y=0)
    connection = input_schema.NodeConnection.create_from_simple_input(1, 2)
    connect_node(flow_id, connection)

    pivot_settings = input_schema.NodePivot(
        flow_id=flow_id,
        node_id=2,
        pos_x=200,
        pos_y=0,
        depending_on_ids=[1],
        pivot_input=transform_schema.PivotInput(
            index_columns=["city"],
            pivot_column="name",
            value_col="name",
            aggregations=["count"],
        ),
    )
    r = client.post("/update_settings/", json=pivot_settings.model_dump(), params={"node_type": "pivot"})
    assert r.status_code == 200

    # Without include_output the expensive pivot output prediction is skipped,
    # but the input schema the settings panel needs is still returned.
    response = client.get("/node", params={"flow_id": flow_id, "node_id": 2, "include_output": False})
    assert response.status_code == 200
    node_data = output_model.NodeData(**response.json())
    assert node_data.main_output is None, "main_output should be skipped when include_output=false"
    assert node_data.main_input is not None, "input schema is still needed by the settings panel"
    assert node_data.main_input.columns == ["name", "city"]
    assert node_data.setting_input is not None

    # The default and an explicit include_output=true still compute the pivoted output.
    for params in (
        {"flow_id": flow_id, "node_id": 2},
        {"flow_id": flow_id, "node_id": 2, "include_output": True},
    ):
        response = client.get("/node", params=params)
        assert response.status_code == 200
        node_data = output_model.NodeData(**response.json())
        assert node_data.main_output is not None, f"main_output should be computed for params={params}"
        # The single 'count' pivot widens unique 'name' values into columns.
        assert "city" in node_data.main_output.columns
        assert "John" in node_data.main_output.columns


def test_get_node_skips_input_schemas_when_not_requested():
    """The custom-node drawer's stage-1 fetch must not execute upstream nodes.

    Resolving input schemas for a node downstream of an un-run custom node runs
    that node's real function (a kernel container or worker round-trip in
    production). `include_inputs=false` must skip that entirely; the default
    full fetch still predicts through it (and proves the rig detects execution).
    """
    from flowfile_core.configs import node_store
    from flowfile_core.flowfile.node_designer import CustomNodeBase, NodeSettings, Section, TextInput

    calls: list[str] = []

    class RecordingPassthrough(CustomNodeBase):
        node_name: str = "Recording Passthrough"
        node_category: str = "Testing"

        settings_schema: NodeSettings = NodeSettings(
            main_section=Section(title="Configuration", note=TextInput(label="Note")),
        )

        def process(self, *inputs):
            calls.append("ran")
            return inputs[0]

    node_store.add_to_custom_node_store(RecordingPassthrough)
    try:
        flow_id = create_flow_with_manual_input()  # node 1: manual_input with columns ['name', 'city']
        flow = flow_file_handler.get_flow(flow_id)

        for node_id, source_id in ((2, 1), (3, 2)):
            flow.add_node_promise(
                input_schema.NodePromise(flow_id=flow_id, node_id=node_id, node_type="recording_passthrough")
            )
            add_connection(flow, input_schema.NodeConnection.create_from_simple_input(source_id, node_id))
            flow.add_user_defined_node(
                custom_node=RecordingPassthrough.from_settings({}),
                user_defined_node_settings=input_schema.UserDefinedNode(
                    flow_id=flow_id, node_id=node_id, settings={}, is_user_defined=True
                ),
            )

        # Fast path: no input schemas, no upstream execution — the drawer renders on this.
        response = client.get(
            "/node",
            params={"flow_id": flow_id, "node_id": 3, "include_output": False, "include_inputs": False},
        )
        assert response.status_code == 200
        node_data = output_model.NodeData(**response.json())
        assert node_data.main_input is None, "input schemas must be skipped when include_inputs=false"
        assert node_data.setting_input is not None
        assert calls == [], "the un-run upstream custom node must not execute on the settings fast path"

        # Control arm: the default fetch still predicts through the upstream node.
        response = client.get("/node", params={"flow_id": flow_id, "node_id": 3, "include_output": False})
        assert response.status_code == 200
        node_data = output_model.NodeData(**response.json())
        assert node_data.main_input is not None
        assert node_data.main_input.columns == ["name", "city"]
        assert calls, "the control fetch proves the rig detects upstream execution"
    finally:
        node_store.remove_from_custom_node_store("recording_passthrough")


def test_get_node_data_after_run():
    flow_id = create_flow_with_manual_input()
    flow = flow_file_handler.get_flow(flow_id)
    flow.flow_settings.execution_mode = "Development"
    flow.run_graph()
    response = client.get("/node", params={"flow_id": flow_id, "node_id": 1, "get_data": True})
    assert response.status_code == 200, "Node not retrieved"
    assert response.json()["node_id"] == 1, "Node not retrieved"
    try:
        output_model.NodeData(**response.json())
    except Exception as e:
        raise Exception("Invalid response: " + str(e))
    node_data_parsed = output_model.NodeData(**response.json())
    assert node_data_parsed.main_output.columns == ["name", "city"], "Node data not correct"
    assert node_data_parsed.main_output.data == [
        {"name": "John", "city": "New York"},
        {"name": "Jane", "city": "Los Angeles"},
        {"name": "Edward", "city": "Chicago"},
        {"name": "Courtney", "city": "Chicago"},
    ], "Node data should be filled"


def test_node_upstream_ids_two_independent_chains():
    """The /flow/node_upstream_ids endpoint should return only
    transitive upstream node IDs, not nodes from independent chains."""
    flow_id = ensure_clean_flow()

    # Chain A: node 1 (manual_input) → node 2 (select)
    add_node_placeholder("manual_input", node_id=1, flow_id=flow_id)
    input_file = input_schema.NodeManualInput(
        flow_id=flow_id,
        node_id=1,
        raw_data_format=input_schema.RawData.from_pylist([{"x": 1}]),
    )
    client.post("/update_settings/", json=input_file.model_dump(), params={"node_type": "manual_input"})
    add_node(flow_id, 2, node_type="select", pos_x=200, pos_y=0)
    connect_node(flow_id, input_schema.NodeConnection.create_from_simple_input(1, 2))

    # Chain B: node 3 (manual_input) → node 4 (select)
    add_node_placeholder("manual_input", node_id=3, flow_id=flow_id)
    input_file_b = input_schema.NodeManualInput(
        flow_id=flow_id,
        node_id=3,
        raw_data_format=input_schema.RawData.from_pylist([{"y": 2}]),
    )
    client.post("/update_settings/", json=input_file_b.model_dump(), params={"node_type": "manual_input"})
    add_node(flow_id, 4, node_type="select", pos_x=400, pos_y=0)
    connect_node(flow_id, input_schema.NodeConnection.create_from_simple_input(3, 4))

    r = client.get("/flow/node_upstream_ids", params={"flow_id": flow_id, "node_id": 2})
    assert r.status_code == 200
    assert set(r.json()["upstream_node_ids"]) == {1}

    r = client.get("/flow/node_upstream_ids", params={"flow_id": flow_id, "node_id": 4})
    assert r.status_code == 200
    assert set(r.json()["upstream_node_ids"]) == {3}

    r = client.get("/flow/node_upstream_ids", params={"flow_id": flow_id, "node_id": 1})
    assert r.status_code == 200
    assert r.json()["upstream_node_ids"] == []


def create_slow_flow() -> FlowId:
    flow_id = create_flow_with_manual_input()
    add_node(flow_id, 2, node_type="polars_code", pos_x=0, pos_y=0)
    connection = input_schema.NodeConnection.create_from_simple_input(1, 2)
    connect_node(flow_id, connection)
    settings = {
        "flow_id": flow_id,
        "node_id": 2,
        "pos_x": 668,
        "pos_y": 450,
        "polars_code_input": {
            "polars_code": '# Add your polars code here\ntime.sleep(5)\noutput_df = input_df.select(pl.col("name"))'
        },
        "cache_results": False,
        "is_setup": True,
    }
    response = client.post("/update_settings/", json=settings, params={"node_type": "polars_code"})
    assert response.status_code == 200, "Settings not updated"
    return flow_id


def test_flow_cancel():
    flow_id = create_slow_flow()
    flow = flow_file_handler.get_flow(flow_id)
    thread = threading.Thread(target=flow.run_graph)
    thread.start()
    sleep(0.5)
    while flow.latest_run_info is not None and 2 not in [n.node_id for n in flow.latest_run_info.node_step_result]:
        sleep(0.5)
    sleep(2)
    response = client.post("/flow/cancel/", params={"flow_id": flow_id})
    assert response.status_code == 200, "Flow not canceled"
    assert flow.flow_settings.is_canceled, "Flow not requested to cancel"
    assert flow.flow_settings.is_running, "Flow stopped running to early, without waiting for all processes to cancel"
    thread.join()
    assert flow.get_run_info().node_step_result[1].success is None, "Flow not canceled"
    assert flow.get_run_info().node_step_result[0].success, "Cancel should not reset nodes that ran before cancel"
    assert flow.flow_settings.is_running is False, "Indicator not set to false"


def test_flow_cancel_when_not_running():
    flow_id = create_slow_flow()
    response = client.post("/flow/cancel/", params={"flow_id": flow_id})
    assert response.status_code == 422, "Flow should not be able to cancel"


def test_error_run_flow_while_running():
    flow_id = create_slow_flow()
    flow = flow_file_handler.get_flow(flow_id)
    thread = threading.Thread(target=flow.run_graph)
    thread.start()
    responses = [client.post("/flow/run/", params={"flow_id": flow_id}) for i in range(10)]
    thread.join()
    for response in responses:
        assert response.status_code == 422, "Flow should not be able to run while running"


@pytest.mark.skipif(
    not is_docker_available(), reason="Docker is not available or not running so database reader cannot be tested"
)
def test_add_database_input():
    ensure_password_is_available()
    flow_id = ensure_clean_flow()
    response = client.post(
        "/editor/add_node",
        params={"flow_id": flow_id, "node_id": 1, "node_type": "database_reader", "pos_x": 0, "pos_y": 0},
    )
    assert response.status_code == 200, "Node not added"
    assert flow_file_handler.get_node(flow_id, 1).node_type == "database_reader", "Node type not set"
    database_connection = input_schema.DatabaseConnection(
        database_type="postgresql",
        username="testuser",
        password_ref="test_database_pw",
        host="localhost",
        port=5433,
        database="testdb",
    )

    database_settings = input_schema.DatabaseSettings(
        database_connection=database_connection, schema_name="public", table_name="movies"
    )
    node_database_reader = input_schema.NodeDatabaseReader(
        database_settings=database_settings,
        node_id=1,
        flow_id=flow_id,
        schema_name="public",
        table_name="movies",
        user_id=1,
    )
    r = client.post(
        "/update_settings/", json=node_database_reader.model_dump(), params={"node_type": "database_reader"}
    )
    assert r.status_code == 200, "Settings not added"
    flow_file_handler.get_flow(flow_id).flow_settings.execution_mode = "Development"
    # needs_run defaults to the remote branch, which clears only once the worker holds a
    # completed result for the node hash — so the run that fills it has to be remote too.
    flow_file_handler.get_flow(flow_id).execution_location = "remote"
    flow_file_handler.get_flow(flow_id).run_graph()
    assert not flow_file_handler.get_flow(flow_id).get_node(1).needs_run(False), "Node should not need to run"


def test_add_database_input_with_query():
    ensure_password_is_available()
    flow_id = ensure_clean_flow()
    response = client.post(
        "/editor/add_node",
        params={"flow_id": flow_id, "node_id": 1, "node_type": "database_reader", "pos_x": 0, "pos_y": 0},
    )
    assert response.status_code == 200, "Node not added"

    input_data = {
        "flow_id": flow_id,
        "node_id": 2,
        "cache_results": False,
        "pos_x": 389.87716758034446,
        "pos_y": 281.12954906116835,
        "is_setup": True,
        "description": "",
        "user_id": 1,
        "database_settings": {
            "database_connection": {
                "database_type": "postgresql",
                "username": "testuser",
                "password_ref": "test_database_pw",
                "host": "localhost",
                "port": 5433,
                "database": "testdb",
                "url": None,
            },
            "schema_name": None,
            "table_name": None,
            "query": "select * from movies",
            "query_mode": "query",
        },
        "fields": [{"name": "number", "data_type": "Int32"}],
    }
    r = client.post("/update_settings/", json=input_data, params={"node_type": "database_reader"})
    node_database_reader = input_schema.NodeDatabaseReader.model_validate(input_data)


@pytest.mark.skipif(
    not is_docker_available(), reason="Docker is not available or not running so database reader cannot be tested"
)
def test_validate_db_settings():
    ensure_password_is_available()
    database_connection = input_schema.DatabaseConnection(
        database_type="postgresql",
        username="testuser",
        password_ref="test_database_pw",
        host="localhost",
        port=5433,
        database="testdb",
    )

    database_settings = input_schema.DatabaseSettings(
        database_connection=database_connection, schema_name="public", table_name="movies"
    )

    r = client.post("/validate_db_settings", json=database_settings.model_dump())
    assert r.status_code == 200, "Settings be validated"


@pytest.mark.skipif(
    not is_docker_available(), reason="Docker is not available or not running so database reader cannot be tested"
)
def test_validate_db_settings_connection_reference():
    ensure_db_connection_is_available()
    settings = {
        "query_mode": "query",
        "connection_mode": "reference",
        "query": "select 1",
        "database_connection_name": "test_connection_endpoint",
    }
    r = client.post("/validate_db_settings", json=settings)
    assert r.status_code == 200, "Settings should be valid"


@pytest.mark.skipif(
    not is_docker_available(), reason="Docker is not available or not running so database reader cannot be tested"
)
def test_validate_db_settings_non_existing_password():
    ensure_password_is_available()
    database_connection = input_schema.DatabaseConnection(
        database_type="postgresql",
        username="testuser",
        password_ref="test_databasse_pw",
        host="localhost",
        port=5433,
        database="testdb",
    )

    database_settings = input_schema.DatabaseSettings(
        database_connection=database_connection, schema_name="public", table_name="movies"
    )

    r = client.post("/validate_db_settings", json=database_settings.model_dump())
    assert r.status_code == 422, "Settings should not be validated"


@pytest.mark.skipif(
    not is_docker_available(), reason="Docker is not available or not running so database reader cannot be tested"
)
def test_validate_db_settings_non_existing_table():
    ensure_password_is_available()
    database_connection = input_schema.DatabaseConnection(
        database_type="postgresql",
        username="testuser",
        password_ref="test_database_pw",
        host="localhost",
        port=5433,
        database="testdb",
    )

    database_settings = input_schema.DatabaseSettings(
        database_connection=database_connection, schema_name="public", table_name="MOV"
    )

    r = client.post("/validate_db_settings", json=database_settings.model_dump())
    assert r.status_code == 422, "Settings should not be validated"


@pytest.mark.skipif(
    not is_docker_available(), reason="Docker is not available or not running so database reader cannot be tested"
)
def test_validate_db_settings_wrong_query():
    ensure_password_is_available()
    database_connection = input_schema.DatabaseConnection(
        database_type="postgresql",
        username="testuser",
        password_ref="test_database_pw",
        host="localhost",
        port=5433,
        database="testdb",
    )

    database_settings = input_schema.DatabaseSettings(
        database_connection=database_connection, query="SELECT *  public.movies"
    )

    r = client.post("/validate_db_settings", json=database_settings.model_dump())
    assert r.status_code == 422, "Settings should not be validated"


def test_create_secret():
    if get_encrypted_secret(current_user_id=1, secret_name="test_secret"):
        response = client.delete(
            "/secrets/secrets/test_secret",
        )
    response = client.post(
        "/secrets/secrets",
        json={"name": "test_secret", "value": "test_value"},
    )
    assert response.status_code == 200, "Secret not created"
    created_secret = get_encrypted_secret(current_user_id=1, secret_name="test_secret")
    assert created_secret is not None, "Secret not created"


def test_remove_secret():
    if get_encrypted_secret(current_user_id=1, secret_name="test_secret"):
        response = client.post(
            "/secrets/secrets",
            json={"name": "test_secret", "value": "test_value"},
        )
        created_secret = get_encrypted_secret(current_user_id=1, secret_name="test_secret")
        assert created_secret is not None, "Secret not created"
    response = client.delete(
        "/secrets/secrets/test_secret",
    )
    assert response.status_code == 204, "Secret not deleted"
    created_secret = get_encrypted_secret(current_user_id=1, secret_name="test_secret")
    assert created_secret is None, "Secret not deleted"


def test_editor_code_to_polars():
    flow_id = create_flow_with_manual_input_and_select()
    v = client.get("/editor/code_to_polars", params={"flow_id": flow_id})
    assert v.status_code == 200, "Request should be successful"
    exec_globals = {}
    exec(v.json(), exec_globals)
    result = exec_globals["run_etl_pipeline"]()
    assert len(result.collect()) == 4, "Length of result should be 4"
    assert result.columns == ["name"], "Colum name should name"


def test_editor_code_to_project():
    flow_id = create_flow_with_manual_input_and_select()
    v = client.get("/editor/code_to_project", params={"flow_id": flow_id})
    assert v.status_code == 200, "Request should be successful"
    manifest = v.json()
    paths = {f["path"] for f in manifest["files"]}
    assert {"pipeline.py", "main.py", "pyproject.toml", "README.md"} <= paths
    assert manifest["project_name"]


def test_editor_code_to_project_unknown_flow():
    v = client.get("/editor/code_to_project", params={"flow_id": 999999})
    assert v.status_code == 404, "Unknown flow should return 404"


def test_editor_code_to_project_zip():
    import io
    import zipfile

    flow_id = create_flow_with_manual_input_and_select()
    v = client.get("/editor/code_to_project/zip", params={"flow_id": flow_id})
    assert v.status_code == 200, "Request should be successful"
    assert v.headers["content-type"] == "application/zip"
    with zipfile.ZipFile(io.BytesIO(v.content)) as archive:
        assert any(name.endswith("pipeline.py") for name in archive.namelist())


def test_editor_code_to_project_save(tmp_path):
    flow_id = create_flow_with_manual_input_and_select()
    body = {"flow_id": flow_id, "target_directory": str(tmp_path), "overwrite": False}
    v = client.post("/editor/code_to_project/save", json=body)
    assert v.status_code == 200, "Save should succeed"
    saved_to = Path(v.json()["saved_to"])
    assert (saved_to / "pipeline.py").exists()
    assert (saved_to / "main.py").exists()

    conflict = client.post("/editor/code_to_project/save", json=body)
    assert conflict.status_code == 409, "Existing project dir without overwrite should conflict"

    overwrite = client.post("/editor/code_to_project/save", json={**body, "overwrite": True})
    assert overwrite.status_code == 200, "Overwrite should succeed"


def test_editor_code_to_project_save_missing_directory():
    flow_id = create_flow_with_manual_input_and_select()
    v = client.post(
        "/editor/code_to_project/save",
        json={"flow_id": flow_id, "target_directory": "/nonexistent/dir/for/project", "overwrite": False},
    )
    assert v.status_code == 404, "Missing target directory should return 404"


def test_editor_code_to_project_save_name_taken_by_file(tmp_path):
    """A file occupying the project name must yield a 409, not a 500 — even with overwrite."""
    flow_id = create_flow_with_manual_input_and_select()
    manifest = client.get("/editor/code_to_project", params={"flow_id": flow_id}).json()
    (tmp_path / manifest["project_name"]).write_text("not a directory")

    body = {"flow_id": flow_id, "target_directory": str(tmp_path), "overwrite": True}
    v = client.post("/editor/code_to_project/save", json=body)
    assert v.status_code == 409, "Project name occupied by a file should conflict"
    assert "not a directory" in v.json()["detail"]


def test_copy_node_not_run():
    flow_id = create_flow_with_manual_input_and_select()
    flow = flow_file_handler.get_flow(flow_id)
    node_promise = input_schema.NodePromise(flow_id=flow_id, node_id=3, node_type="select")
    r = client.post(
        "/editor/copy_node",
        params={"node_id_to_copy_from": 2, "flow_id_to_copy_from": flow_id},
        json=node_promise.__dict__,
    )
    assert r.status_code == 200, "Node not copied"
    copied_node = flow.get_node(3)
    connection = input_schema.NodeConnection.create_from_simple_input(1, 3)
    client.post("/editor/connect_node/", data=connection.model_dump_json(), headers={"Content-Type": "application/json"}, params={"flow_id": flow_id})

    assert copied_node is not None, "Node not copied"
    assert copied_node.node_type == "select", "Node type not copied"
    assert copied_node.needs_run(False), "Node should need to run"


def test_from_other_flow():
    flow_id_to_copy_from = create_flow_with_manual_input_and_select()
    flow_id_to_copy_to = create_flow_with_manual_input()
    node_promise = input_schema.NodePromise(flow_id=flow_id_to_copy_to, node_id=34, node_type="select")
    r = client.post(
        "/editor/copy_node",
        params={"node_id_to_copy_from": 2, "flow_id_to_copy_from": flow_id_to_copy_from},
        json=node_promise.__dict__,
    )
    assert r.status_code == 200, "Node not copied"
    assert flow_file_handler.get_node(flow_id_to_copy_to, 34) is not None, "Node not copied"
    connection = input_schema.NodeConnection.create_from_simple_input(1, 34)
    client.post("/editor/connect_node/", data=connection.model_dump_json(), headers={"Content-Type": "application/json"}, params={"flow_id": flow_id_to_copy_to})
    r = flow_file_handler.get_flow(flow_id_to_copy_to).run_graph()
    assert r.success, "Flow not run"


def test_copy_node_run():
    flow_id = create_flow_with_manual_input_and_select()
    flow = flow_file_handler.get_flow(flow_id)
    flow.run_graph()
    node_promise = input_schema.NodePromise(flow_id=flow_id, node_id=3, node_type="select")
    r = client.post(
        "/editor/copy_node",
        params={"node_id_to_copy_from": 2, "flow_id_to_copy_from": flow_id},
        json=node_promise.__dict__,
    )
    assert r.status_code == 200, "Node not copied"
    copied_node = flow.get_node(3)
    connection = input_schema.NodeConnection.create_from_simple_input(1, 3)
    client.post(
        "/editor/connect_node/",
        data=connection.model_dump_json(), headers={"Content-Type": "application/json"},
        params={"flow_id": flow_id},
    )

    assert copied_node is not None, "Node not copied"
    assert copied_node.node_type == "select", "Node type not copied"
    assert copied_node.needs_run(False), "Node should need to run"
    resulting_data = copied_node.get_resulting_data()
    try:
        resulting_data.assert_equal(flow.get_node(2).get_resulting_data())
    except Exception as e:
        raise Exception("Node results should be equal: " + str(e))


def test_copy_placeholder_node():
    flow_id = ensure_clean_flow()
    add_node_placeholder("manual_input", node_id=1, flow_id=flow_id)
    new_node = {"flow_id": flow_id, "node_id": 2, "node_type": "manual_input", "pos_x": 0, "pos_y": 0}
    r = client.post(
        "/editor/copy_node", params={"node_id_to_copy_from": 1, "flow_id_to_copy_from": flow_id}, json=new_node
    )
    assert r.status_code == 200, "Node not copied"


def test_copy_flow_output_generates_unique_name():
    """Copying a flow_output must not fail on the duplicate output_name; it auto-renames."""
    flow_id = create_flow_with_manual_input()
    flow = flow_file_handler.get_flow(flow_id)
    flow.add_node_promise(input_schema.NodePromise(flow_id=flow_id, node_id=2, node_type="flow_output"))
    flow.add_flow_output(
        input_schema.NodeFlowOutput(flow_id=flow_id, node_id=2, output_name="output", depending_on_id=1)
    )

    new_node = {"flow_id": flow_id, "node_id": 3, "node_type": "flow_output", "pos_x": 10, "pos_y": 10}
    r = client.post(
        "/editor/copy_node", params={"node_id_to_copy_from": 2, "flow_id_to_copy_from": flow_id}, json=new_node
    )
    assert r.status_code == 200, r.text
    assert flow.get_node(2).setting_input.output_name == "output", "Source output must be untouched"
    copied = flow.get_node(3)
    assert copied is not None, "Copied flow_output not added"
    assert copied.node_type == "flow_output"
    assert copied.setting_input.output_name == "output_1", "Copy must get a unique output_name"

    # Copying again keeps incrementing the base rather than colliding.
    new_node_2 = {"flow_id": flow_id, "node_id": 4, "node_type": "flow_output", "pos_x": 20, "pos_y": 20}
    r2 = client.post(
        "/editor/copy_node", params={"node_id_to_copy_from": 2, "flow_id_to_copy_from": flow_id}, json=new_node_2
    )
    assert r2.status_code == 200, r2.text
    assert flow.get_node(4).setting_input.output_name == "output_2"


def test_add_flow_output_assigns_unique_default_name():
    """Dragging a second flow_output must not collide on the default 'output' name."""
    flow_id = create_flow_with_manual_input()
    flow = flow_file_handler.get_flow(flow_id)
    for nid in (2, 3, 4):
        r = client.post(
            "/editor/add_node",
            params={"flow_id": flow_id, "node_id": nid, "node_type": "flow_output", "pos_x": 0, "pos_y": 0},
        )
        assert r.status_code == 200, r.text
    assert flow.get_node(2).setting_input.output_name == "output"
    assert flow.get_node(3).setting_input.output_name == "output_1"
    assert flow.get_node(4).setting_input.output_name == "output_2"

    # Saving a node with its auto-assigned unique name (the drawer-close path) must succeed...
    keep = input_schema.NodeFlowOutput(flow_id=flow_id, node_id=3, output_name="output_1", depending_on_id=-1)
    r_keep = client.post("/update_settings/", json=keep.model_dump(), params={"node_type": "flow_output"})
    assert r_keep.status_code == 200, r_keep.text
    # ...but explicitly renaming it to collide with another port is still rejected.
    clash = input_schema.NodeFlowOutput(flow_id=flow_id, node_id=3, output_name="output", depending_on_id=-1)
    r_clash = client.post("/update_settings/", json=clash.model_dump(), params={"node_type": "flow_output"})
    assert r_clash.status_code == 419, r_clash.text


def test_add_flow_input_assigns_unique_default_name():
    """Dragging a second flow_input must not collide on the default 'input' name."""
    flow_id = ensure_clean_flow()
    flow = flow_file_handler.get_flow(flow_id)
    for nid in (1, 2):
        r = client.post(
            "/editor/add_node",
            params={"flow_id": flow_id, "node_id": nid, "node_type": "flow_input", "pos_x": 0, "pos_y": 0},
        )
        assert r.status_code == 200, r.text
    assert flow.get_node(1).setting_input.input_name == "input"
    assert flow.get_node(2).setting_input.input_name == "input_1"


def test_copy_flow_input_generates_unique_name():
    """Copying a flow_input must not fail on the duplicate input_name; it auto-renames."""
    flow_id = ensure_clean_flow()
    flow = flow_file_handler.get_flow(flow_id)
    flow.add_node_promise(input_schema.NodePromise(flow_id=flow_id, node_id=1, node_type="flow_input"))
    flow.add_flow_input(input_schema.NodeFlowInput(flow_id=flow_id, node_id=1, input_name="input"))

    new_node = {"flow_id": flow_id, "node_id": 2, "node_type": "flow_input", "pos_x": 10, "pos_y": 10}
    r = client.post(
        "/editor/copy_node", params={"node_id_to_copy_from": 1, "flow_id_to_copy_from": flow_id}, json=new_node
    )
    assert r.status_code == 200, r.text
    assert flow.get_node(1).setting_input.input_name == "input", "Source input must be untouched"
    copied = flow.get_node(2)
    assert copied is not None, "Copied flow_input not added"
    assert copied.setting_input.input_name == "input_1", "Copy must get a unique input_name"


def test_create_db_connection():
    ensure_password_is_available()
    with get_db_context() as db:
        for con_name in ["test_connection", "test_connection_2"]:
            db_connection = get_database_connection(db, con_name, 1)
            if db_connection is not None:
                delete_database_connection(db, con_name, 1)
    database_connection = input_schema.FullDatabaseConnection(
        database_type="postgresql",
        username="testuser",
        password="test_database_pw",
        host="localhost",
        port=5433,
        database="testdb",
        connection_name="test_connection",
    )
    db_data = database_connection.model_dump()
    db_data["password"] = "test_database_pw"
    response = client.post("/db_connection_lib", json=db_data)
    assert response.status_code == 200, "Connection not created"

    response = client.post("/db_connection_lib", json=db_data)
    assert response.status_code == 422, "Connection should not be created, since already exists"
    db_data["connection_name"] = "test_connection_2"
    response = client.post("/db_connection_lib", json=db_data)
    assert response.status_code == 200, "Connection_2 not created"

    with get_db_context() as db:
        db_connections = [get_database_connection(db, c, 1) for c in ("test_connection", "test_connection_2")]
        assert all(dbc is not None for dbc in db_connections), "Connections not created"
        for db_connection in db_connections:
            delete_database_connection(db, db_connection.connection_name, 1)


def test_delete_db_connection():
    ensure_password_is_available()
    with get_db_context() as db:
        for con_name in ["test_connection", "test_connection_2"]:
            db_connection = get_database_connection(db, con_name, 1)
            if db_connection is None:
                database_connection = input_schema.FullDatabaseConnection(
                    database_type="postgresql",
                    username="testuser",
                    password="test_database_pw",
                    host="localhost",
                    port=5433,
                    database="testdb",
                    connection_name=con_name,
                )

                db_data = database_connection.model_dump()
                db_data["password"] = "test_database_pw"
                response = client.post("/db_connection_lib", json=db_data)
                assert response.status_code == 200, "Connection not created"
    for con_name in ["test_connection", "test_connection_2"]:
        response = client.delete("/db_connection_lib", params={"connection_name": con_name})
        assert response.status_code == 200, "Connection not deleted"
    with get_db_context() as db:
        db_connections = [get_database_connection(db, c, 1) for c in ("test_connection", "test_connection_2")]
        assert all(dbc is None for dbc in db_connections), "Connections not deleted"


def test_get_db_connection_libs():
    ensure_password_is_available()
    ensure_no_database_connections()
    with get_db_context() as db:
        for con_name in ["test_connection", "test_connection_2"]:
            db_connection = get_database_connection(db, con_name, 1)
            if db_connection is None:
                database_connection = input_schema.FullDatabaseConnection(
                    database_type="postgresql",
                    username="testuser",
                    password="test_database_pw",
                    host="localhost",
                    port=5433,
                    database="testdb",
                    connection_name=con_name,
                )

                db_data = database_connection.model_dump()
                db_data["password"] = "test_database_pw"
                response = client.post("/db_connection_lib", json=db_data)
                assert response.status_code == 200, "Connection not created"
    all_connections = client.get("/db_connection_lib")
    assert all_connections.status_code == 200, "Connections not retrieved"
    connections = all_connections.json()
    assert (
        len(connections) == 2
    ), f"Not all connections not retrieved, number of connections found: {len(connections)}:\n {connections}"
    parsed_connections = [input_schema.FullDatabaseConnectionInterface.model_validate(c) for c in connections]
    with get_db_context() as db:
        for con_name in ["test_connection", "test_connection_2"]:
            delete_database_connection(db, con_name, 1)


def test_create_cloud_storage_connection():
    ensure_password_is_available()
    user_id = 1
    ensure_no_cloud_storage_connection_is_available(user_id=user_id)
    new_cloud_connection = get_cloud_connection()
    cloud_connection_dict = new_cloud_connection.model_dump()
    for field_name, field_value in cloud_connection_dict.items():
        if isinstance(field_value, SecretStr):
            cloud_connection_dict[field_name] = field_value.get_secret_value()
    response = client.post("/cloud_connections/cloud_connection", json=cloud_connection_dict)
    assert response.status_code == 200, "Connection not created"
    created_cloud_connection = get_local_cloud_connection(new_cloud_connection.connection_name, user_id=user_id)
    assert created_cloud_connection is not None, "Connection should be available in database"
    assert created_cloud_connection == new_cloud_connection


def test_create_cloud_storage_connection_allow_unsafe_html():
    ensure_password_is_available()
    user_id = 1
    ensure_no_cloud_storage_connection_is_available(user_id=user_id)
    new_cloud_connection = get_cloud_connection()
    new_cloud_connection.aws_allow_unsafe_html = True
    cloud_connection_dict = new_cloud_connection.model_dump()
    for field_name, field_value in cloud_connection_dict.items():
        if isinstance(field_value, SecretStr):
            cloud_connection_dict[field_name] = field_value.get_secret_value()
    response = client.post("/cloud_connections/cloud_connection", json=cloud_connection_dict)
    assert response.status_code == 200, "Connection not created"
    created_cloud_connection = get_local_cloud_connection(new_cloud_connection.connection_name, user_id=user_id)
    assert created_cloud_connection is not None, "Connection should be available in database"
    assert created_cloud_connection == new_cloud_connection
    cloud_connections_response = client.get("cloud_connections/cloud_connections")
    assert cloud_connections_response.status_code == 200, "Connections not retrieved"
    cloud_connections = cloud_connections_response.json()
    assert len(cloud_connections) == 1, "Should be one connection available"
    assert cloud_connections[0]["aws_allow_unsafe_html"], "Connection should have allow_unsafe_html set to True"


def test_create_cloud_storage_connection_already_exists():
    ensure_password_is_available()
    user_id = 1
    ensure_no_cloud_storage_connection_is_available(user_id=user_id)
    new_cloud_connection = get_cloud_connection()
    cloud_connection_dict = new_cloud_connection.model_dump()
    for field_name, field_value in cloud_connection_dict.items():
        if isinstance(field_value, SecretStr):
            cloud_connection_dict[field_name] = field_value.get_secret_value()
    response = client.post("/cloud_connections/cloud_connection", json=cloud_connection_dict)
    assert response.status_code == 200, "Connection not created"

    response = client.post("/cloud_connections/cloud_connection", json=cloud_connection_dict)
    assert response.status_code == 422, "Connection should not be created again"


def test_delete_cloud_storage_connection():
    ensure_password_is_available()
    user_id = 1
    connection = ensure_cloud_storage_connection_is_available_and_get_connection(user_id)
    response = client.delete(
        "/cloud_connections/cloud_connection", params={"connection_name": connection.connection_name}
    )
    assert response.status_code == 200
    available_cloud_account = get_local_cloud_connection(connection.connection_name, user_id=user_id)
    assert available_cloud_account is None


def test_storage_connections_not_available_when_not_logged_in():
    with TestClient(main.app) as non_logged_in_client:
        assert non_logged_in_client.delete("/cloud_connections/cloud_connection").status_code == 401
        assert non_logged_in_client.post("/cloud_connections/cloud_connection").status_code == 401
        assert non_logged_in_client.get("/cloud_connections/cloud_connections").status_code == 401


@pytest.mark.skipif(
    not is_docker_available(),
    reason="Docker is not available or not running so cloud storage connection cannot be tested",
)
def test_create_cloud_storage_reader():
    flow_id = ensure_clean_flow()
    add_node_placeholder("cloud_storage_reader", flow_id=flow_id)
    conn = ensure_cloud_storage_connection_is_available_and_get_connection(user_id=1)
    read_settings = cloud_ss.CloudStorageReadSettings(
        resource_path="s3://test-bucket/single-file-parquet/data.parquet",
        file_format="parquet",
        scan_mode="single_file",
        connection_name=conn.connection_name,
        auth_mode="access_key",
    )
    node_settings = input_schema.NodeCloudStorageReader(
        flow_id=flow_id, node_id=1, user_id=1, cloud_storage_settings=read_settings
    )
    r = client.post("/update_settings/", json=node_settings.model_dump(), params={"node_type": "cloud_storage_reader"})
    assert r.status_code == 200, "Settings not updated"
    node = flow_file_handler.get_node(flow_id, 1)
    assert node._hash is not None, "Node hash should be set after settings update"
    _ = node.schema

    assert node.node_schema.predicted_schema is not None, "Node schema should be set"
    r = client.post("/update_settings/", json=node_settings.model_dump(), params={"node_type": "cloud_storage_reader"})
    assert r.status_code == 200, "Settings not updated"
    assert node.node_schema.result_schema is not None, "Node schema should be set after run"


def test_editor_create_flow_only_name():
    response = client.post("/editor/create_flow/", params={"name": "test_flow_1"})
    assert response.status_code == 200, "Flow not created"
    flow_info = flow_file_handler.get_flow_info(response.json())
    assert "flows/unnamed_flows/test_flow_1.yaml" in Path(flow_info.path).as_posix()
    assert Path(flow_info.path).exists()


def test_editor_create_flow_no_params():
    response = client.post("/editor/create_flow/")
    assert response.status_code == 200, "Flow not created"
    flow_info = flow_file_handler.get_flow_info(response.json())
    assert "flows/unnamed_flows/" in Path(flow_info.path).as_posix()
    assert Path(flow_info.path).exists()


def test_editor_create_flow_with_only_path():
    path = str(storage.flows_directory / "test_flow_1.yaml")
    response = client.post("/editor/create_flow/", params={"flow_path": path})
    assert response.status_code == 200, "Flow not created"
    flow_info = flow_file_handler.get_flow_info(response.json())
    assert path == flow_info.path
    assert Path(flow_info.path).exists()


def test_editor_create_flow_with_both_name_and_path():
    path = str(storage.flows_directory)
    response = client.post("/editor/create_flow/", params={"flow_path": path, "name": "test_flow_1.yaml"})
    assert response.status_code == 200, "Flow not created"
    flow_info = flow_file_handler.get_flow_info(response.json())
    assert storage.flows_directory / "test_flow_1.yaml" == Path(flow_info.path)
    assert Path(flow_info.path).exists()


def test_editor_create_flow_with_both_name_and_non_existing_path():
    path = str(storage.flows_directory / "WRONG_SUBDIR")
    response = client.post("/editor/create_flow/", params={"flow_path": path, "name": "test_flow_1.yaml"})
    assert response.status_code == 422, "Flow should not be created"
    assert response.json()["detail"] == "The directory does not exist"


def test_editor_create_flow_with_both_name_no_overlap():
    path = str(storage.flows_directory / "test_flow_2.yaml")
    response = client.post("/editor/create_flow/", params={"flow_path": path, "name": "test_flow_1.yaml"})
    assert response.status_code == 422, "Flow should not be created"
    assert response.json()["detail"] == "The name must be part of the flow path when a full path is provided"


def test_get_table_example():
    flow_id = create_flow_with_manual_input_and_select()
    response = client.get("/node/data", params={"flow_id": flow_id, "node_id": 2})
    assert response.status_code == 200, "Node data not retrieved"
    assert response.json()["data"] == [], "Node data should be empty"


def test_fetch_node_data():
    flow_id = create_flow_with_manual_input_and_select()
    response = client.post("/node/trigger_fetch_data", params={"flow_id": flow_id, "node_id": 2})
    assert response.status_code == 200, "Node data not retrieved"
    response = client.get("/node/data", params={"flow_id": flow_id, "node_id": 2})
    assert response.status_code == 200, "Node data not retrieved"
    assert len(response.json()["data"]) > 0, "Data should not be empty"
    assert response.json()["has_run_with_current_setup"], "Node should have run"


def test_get_table_example_row_count():
    flow_id = create_flow_with_manual_input_and_select()
    response = client.get("/node/data", params={"flow_id": flow_id, "node_id": 2})
    assert response.json()["number_of_records"] is None, "Count is unknown before the run"

    client.post("/node/trigger_fetch_data", params={"flow_id": flow_id, "node_id": 2})
    response = client.get("/node/data", params={"flow_id": flow_id, "node_id": 2})
    assert response.status_code == 200
    assert response.json()["number_of_records"] == 4, "Real count, not the old 999 sentinel"


def test_get_node_column_stats():
    flow_id = create_flow_with_manual_input_and_select()
    flow_file_handler.get_flow(flow_id).flow_settings.execution_mode = "Development"
    params = {"flow_id": flow_id, "node_id": 2, "column_name": "name"}
    response = client.get("/node/column_stats", params=params)
    assert response.status_code == 409, "Stats are unavailable before the node has run"

    client.post("/node/trigger_fetch_data", params={"flow_id": flow_id, "node_id": 2})
    response = client.get("/node/column_stats", params=params)
    assert response.status_code == 200, response.text
    body = response.json()
    assert body["name"] == "name"
    assert body["number_of_empty_values"] == 0
    assert body["number_of_filled_values"] == 4
    assert body["number_of_unique_values"] == 4
    assert body["is_unique"] is True


def test_get_node_map_rows_answers_why_there_is_no_map():
    flow_id = create_flow_with_manual_input_and_select()
    flow = flow_file_handler.get_flow(flow_id)
    flow.flow_settings.execution_mode = "Development"
    params = {"flow_id": flow_id, "node_id": 2}
    response = client.get("/node/map_rows", params=params)
    assert response.status_code == 409, "No rows to draw before the node has run"

    client.post("/node/trigger_fetch_data", params=params)
    response = client.get("/node/map_rows", params=params)
    assert response.status_code == 422, response.text
    assert response.json()["detail"] == "This result has no geometry column to draw."

    flow.flow_settings.execution_mode = "Performance"
    response = client.get("/node/map_rows", params=params)
    assert (response.status_code, response.json()["detail"]) == (409, "The map is not drawn in Performance mode.")
    assert client.get("/node/map_rows", params={"flow_id": flow_id, "node_id": 99}).status_code == 404


def test_get_node_column_stats_offload_decision(monkeypatch):
    """With the protocol flag off the stats aggregate runs on the default compute
    backend whatever the flow's execution location: on the worker whenever
    offloading is on, in core only when no worker exists (offloading disabled).
    With it on the aggregate runs on the flow's own backend, so a local flow's
    in core and a remote flow's on the default backend."""
    from unittest.mock import patch

    import polars as pl

    from flowfile_core.configs import settings
    from flowfile_core.flowfile.execution import registry
    from flowfile_core.flowfile.flow_data_engine.flow_data_engine import FlowDataEngine
    from flowfile_core.flowfile.flow_node import flow_node as flow_node_module
    from flowfile_core.flowfile.flow_node.flow_node import FlowNode
    from flowfile_core.schemas.output_model import FileColumn

    monkeypatch.delenv(registry.BACKEND_ENV_VAR, raising=False)
    flow_id = create_flow_with_manual_input_and_select()
    flow = flow_file_handler.get_flow(flow_id)
    flow.flow_settings.execution_mode = "Development"
    dummy = FileColumn(name="name", data_type="String")
    params = {"flow_id": flow_id, "node_id": 2, "column_name": "name"}
    offload_was_on = bool(settings.OFFLOAD_TO_WORKER)
    try:
        settings.OFFLOAD_TO_WORKER.set(True)
        with (
            patch.object(FlowNode, "get_cached_result", return_value=FlowDataEngine(pl.LazyFrame({"name": ["a"]}))),
            patch.object(flow_node_module, "compute_column_stats", return_value=dummy) as mock_stats,
        ):
            for location in ("local", "remote"):
                flow.flow_settings.execution_location = location
                assert client.get("/node/column_stats", params=params).status_code == 200
                aggregates_in_core = settings.FLOWFILE_COMPUTE_PROTOCOL and location == "local"
                expected = registry.LOCAL_BACKEND_ID if aggregates_in_core else registry.WORKER_BACKEND_ID
                assert mock_stats.call_args.kwargs["backend"].id == expected

            settings.OFFLOAD_TO_WORKER.set(False)
            assert client.get("/node/column_stats", params=params).status_code == 200
            assert mock_stats.call_args.kwargs["backend"].id == registry.LOCAL_BACKEND_ID, (
                "no worker exists when offloading is disabled"
            )
    finally:
        settings.OFFLOAD_TO_WORKER.set(offload_was_on)


def test_get_node_column_stats_blocked_in_performance_mode():
    """Performance mode computes nothing extra — stats included."""
    flow_id = create_flow_with_manual_input_and_select()
    flow = flow_file_handler.get_flow(flow_id)
    client.post("/node/trigger_fetch_data", params={"flow_id": flow_id, "node_id": 2})

    flow.flow_settings.execution_mode = "Performance"
    response = client.get(
        "/node/column_stats", params={"flow_id": flow_id, "node_id": 2, "column_name": "name"}
    )
    assert response.status_code == 409
    assert "Performance mode" in response.json()["detail"]


def test_get_node_column_stats_unknown_column():
    flow_id = create_flow_with_manual_input_and_select()
    flow_file_handler.get_flow(flow_id).flow_settings.execution_mode = "Development"
    client.post("/node/trigger_fetch_data", params={"flow_id": flow_id, "node_id": 2})
    response = client.get(
        "/node/column_stats", params={"flow_id": flow_id, "node_id": 2, "column_name": "nope"}
    )
    assert response.status_code == 404


def test_get_node_column_stats_special_character_column():
    """Query-param transport keeps '/', '.', '%' and spaces in column names intact."""
    flow_id = ensure_clean_flow()
    graph = flow_file_handler.get_flow(flow_id)
    graph.flow_settings.execution_mode = "Development"
    graph.add_node_promise(input_schema.NodePromise(flow_id=flow_id, node_id=1, node_type="manual_input"))
    graph.add_manual_input(
        input_schema.NodeManualInput(
            flow_id=flow_id,
            node_id=1,
            raw_data_format=input_schema.RawData.from_pylist([{"a.b/c %": 1}, {"a.b/c %": None}]),
        )
    )
    client.post("/node/trigger_fetch_data", params={"flow_id": flow_id, "node_id": 1})
    response = client.get(
        "/node/column_stats", params={"flow_id": flow_id, "node_id": 1, "column_name": "a.b/c %"}
    )
    assert response.status_code == 200, response.text
    body = response.json()
    assert body["name"] == "a.b/c %"
    assert body["number_of_empty_values"] + body["number_of_filled_values"] == 2


def _export_node_data(flow_id: int, node_id: int = 2, **params):
    return client.get("/node/data/export", params={"flow_id": flow_id, "node_id": node_id, **params})


def _run_export_flow(node_id: int = 2) -> FlowId:
    flow_id = create_flow_with_manual_input_and_select()
    flow_file_handler.get_flow(flow_id).flow_settings.execution_mode = "Development"
    client.post("/node/trigger_fetch_data", params={"flow_id": flow_id, "node_id": node_id})
    return flow_id


def test_export_node_data_csv(execution_location):
    flow_id = create_flow_with_manual_input_and_select()
    flow_settings = flow_file_handler.get_flow(flow_id).flow_settings
    flow_settings.execution_mode = "Development"
    flow_settings.execution_location = execution_location
    assert _export_node_data(flow_id).status_code == 409, "Nothing to export before the node has run"

    client.post("/node/trigger_fetch_data", params={"flow_id": flow_id, "node_id": 2})
    before = set(storage.temp_directory.glob("export_*"))
    response = _export_node_data(flow_id)
    assert response.status_code == 200, response.text
    assert response.headers["content-type"].startswith("text/csv")
    lines = response.text.strip().splitlines()
    assert [line.strip('"') for line in lines] == ["name", "John", "Jane", "Edward", "Courtney"]
    assert set(storage.temp_directory.glob("export_*")) == before, "The temp file is removed after the response"


def test_export_node_data_tsv_with_limit():
    flow_id = _run_export_flow(node_id=1)
    response = _export_node_data(flow_id, node_id=1, format="tsv", limit="2")
    assert response.status_code == 200, response.text
    assert response.headers["content-type"].startswith("text/tab-separated-values")
    lines = response.text.strip().splitlines()
    assert len(lines) == 3, "header + 2 rows"
    assert lines[0].replace('"', "").split("\t") == ["name", "city"]


def test_export_node_data_stale_after_settings_change():
    flow_id = _run_export_flow()
    assert _export_node_data(flow_id).status_code == 200
    settings = input_schema.NodeSelect(
        flow_id=flow_id, node_id=2, select_input=[SelectInput(old_name="name", new_name="full_name")]
    )
    client.post("/update_settings/", json=settings.model_dump(), params={"node_type": "select"})
    response = _export_node_data(flow_id)
    assert response.status_code == 409, "A stale result must not be exported"
    assert "Run the flow first" in response.json()["detail"]


def test_export_node_data_blocked_when_run_flags_cleared():
    flow_id = _run_export_flow()
    assert _export_node_data(flow_id).status_code == 200
    node = flow_file_handler.get_flow(flow_id).get_node(2)
    node.invalidate_cache()
    assert node.results.resulting_data is not None
    response = _export_node_data(flow_id)
    assert response.status_code == 409
    assert "current settings" in response.json()["detail"]


def test_export_node_data_uses_cached_result_in_performance_mode():
    flow_id = _run_export_flow()
    flow_file_handler.get_flow(flow_id).flow_settings.execution_mode = "Performance"
    assert _export_node_data(flow_id).status_code == 200


def test_export_node_data_invalid_limit():
    flow_id = _run_export_flow()
    assert _export_node_data(flow_id, limit="abc").status_code == 422
    assert _export_node_data(flow_id, limit="all").status_code == 422
    assert _export_node_data(flow_id, limit="10001").status_code == 422


def test_flow_run_status():
    flow_id = create_flow_with_manual_input_and_select()
    response = client.get("/flow/run_status", params={"flow_id": flow_id})
    assert response.status_code == 200, "Flow run status not retrieved"
    assert response.json()["start_time"] is None, "Flow should not be running"
    flow = flow_file_handler.get_flow(flow_id)
    flow.flow_settings.execution_mode = "Development"
    flow.run_graph()
    response = client.get("/flow/run_status", params={"flow_id": flow_id})
    assert response.status_code == 200, "Flow run status not retrieved"
    assert response.json()["end_time"] is not None, "Flow should have ended"


# Path Traversal Security Tests
#
# Note: These tests verify sandboxing behavior which is enforced in Docker/package mode.
# In Electron mode, users have access to their local filesystem (which is expected for
# a desktop application). Tests that check absolute path blocking use monkeypatch to
# simulate Docker mode.


def test_directory_contents_in_electron_mode():
    """Test that directory_contents allows browsing any directory in Electron mode."""
    root = Path(tempfile.gettempdir()).anchor
    response = client.get("/files/directory_contents/", params={"directory": root, "include_hidden": False})
    assert response.status_code == 200, f"Should be able to browse {root} in Electron mode"
    assert isinstance(response.json(), list), "Should return a list of file info"


def test_catalog_flows_directory_endpoint():
    """Endpoint returns the managed flows directory used for Catalog-tab saves."""
    response = client.get("/files/catalog_flows_directory/")
    assert response.status_code == 200
    body = response.json()
    assert isinstance(body, str)
    assert body == str(storage.flows_directory)


def test_directory_contents_blocked_outside_sandbox(monkeypatch):
    """Test that directory_contents blocks access outside sandbox in non-Electron mode."""
    from flowfile_core.routes import routes

    monkeypatch.setattr(routes, "is_electron_mode", lambda: False)
    # /etc is outside the user_data_directory sandbox
    response = client.get("/files/directory_contents/", params={"directory": "/etc", "include_hidden": False})
    assert response.status_code == 403, "Path outside sandbox should be blocked in non-Electron mode"
    assert "Access denied" in response.json()["detail"], "Should return access denied message"


def test_directory_contents_allowed_inside_sandbox(monkeypatch, tmp_path):
    """Test that directory_contents allows access inside sandbox in non-Electron mode."""
    from flowfile_core.routes import routes

    monkeypatch.setattr(routes, "is_electron_mode", lambda: False)
    # Pinned: the cached root is whatever mode the first reader ran in (``/data/user`` after a docker-mode test).
    monkeypatch.setattr(storage, "_user_data_dir", tmp_path)
    response = client.get(
        "/files/directory_contents/", params={"directory": str(storage.user_data_directory), "include_hidden": False}
    )
    assert response.status_code == 200, "Sandbox root should be accessible"
    assert isinstance(response.json(), list), "Should return a list of file info"


def test_directory_contents_invalid_directory():
    """Test that directory_contents returns 404 for non-existent directory."""
    response = client.get(
        "/files/directory_contents/", params={"directory": "/nonexistent_dir_12345", "include_hidden": False}
    )
    assert response.status_code == 404, "Non-existent directory should return 404"


def test_create_directory_creates_the_folder(tmp_path):
    response = client.post("/files/create_directory", json={"source_path": str(tmp_path), "dir_name": "exports"})
    assert response.status_code == 200
    assert response.json() is True
    assert (tmp_path / "exports").is_dir()


def test_create_directory_refuses_a_taken_name(tmp_path):
    (tmp_path / "exports").mkdir()
    response = client.post("/files/create_directory", json={"source_path": str(tmp_path), "dir_name": "exports"})
    assert response.status_code == 409
    assert "already exists" in response.json()["detail"]


def test_create_directory_refuses_a_missing_parent(tmp_path):
    response = client.post(
        "/files/create_directory", json={"source_path": str(tmp_path / "missing"), "dir_name": "exports"}
    )
    assert response.status_code == 404


@pytest.mark.parametrize("name", ["a/b", "a\\b", ".", "..", " "])
def test_create_directory_refuses_a_name_that_is_not_one_folder(tmp_path, name):
    (tmp_path / "a").mkdir()
    response = client.post("/files/create_directory", json={"source_path": str(tmp_path), "dir_name": name})
    assert response.status_code == 400
    assert not (tmp_path / "a" / "b").exists()


def test_create_directory_off_desktop_stays_in_the_user_data_directory(monkeypatch, tmp_path):
    from flowfile_core.configs import settings

    monkeypatch.setattr(settings, "is_electron_mode", lambda: False)
    monkeypatch.setattr(storage, "_user_data_dir", tmp_path / "user")
    (tmp_path / "user").mkdir()
    monkeypatch.chdir(tmp_path)
    response = client.post("/files/create_directory", json={"source_path": str(tmp_path), "dir_name": "outside"})
    assert response.status_code == 403
    assert not (tmp_path / "outside").exists()


def test_create_directory_reads_a_bad_name_before_the_path(monkeypatch, tmp_path):
    """``..`` at the top of the user data directory would point outside it; it is a 400, not that 403."""
    from flowfile_core.configs import settings

    monkeypatch.setattr(settings, "is_electron_mode", lambda: False)
    monkeypatch.setattr(storage, "_user_data_dir", tmp_path / "user")
    (tmp_path / "user").mkdir()
    monkeypatch.chdir(tmp_path)
    response = client.post("/files/create_directory", json={"source_path": str(tmp_path / "user"), "dir_name": ".."})
    assert response.status_code == 400


def test_explorer_without_a_sandbox_is_bounded_by_the_filesystem_roots(monkeypatch, tmp_path):
    """No sandbox means the desktop's whole machine, the filesystem roots, never an unchecked path."""
    from flowfile_core.fileExplorer import funcs

    root = tmp_path / "root"
    (root / "inside").mkdir(parents=True)
    (tmp_path / "outside").mkdir()
    monkeypatch.setattr(funcs, "_local_filesystem_roots", lambda: [str(root)])

    explorer = funcs.SecureFileExplorer(root / "inside")
    assert explorer.current_path == Path(os.path.realpath(root / "inside"))
    assert explorer.get_absolute_path(str(tmp_path / "outside")) is None
    with pytest.raises(PermissionError):
        funcs.SecureFileExplorer(tmp_path / "outside")


def test_get_local_files_path_traversal_blocked():
    """Test that get_local_files blocks access to directories outside sandbox."""
    # Note: This endpoint uses SecureFileExplorer which sandboxes to user_data_directory
    response = client.get("/files/files_in_local_directory/", params={"directory": "/etc"})
    assert response.status_code == 403, "Path traversal to /etc should be blocked"
    assert "Access denied" in response.json()["detail"], "Should return access denied message"


def test_get_local_files_path_traversal_with_dots():
    """Test that get_local_files blocks path traversal using .. patterns."""
    response = client.get("/files/files_in_local_directory/", params={"directory": "../../../etc"})
    assert response.status_code == 403, "Path traversal with .. should be blocked"


def test_import_flow_path_traversal_blocked(monkeypatch):
    """Test that import_flow blocks access to files outside sandbox in Docker mode."""
    # This is needed because FLOWFILE_MODE is cached at module load time
    from flowfile_core.configs import settings

    monkeypatch.setattr(settings, "is_electron_mode", lambda: False)
    response = client.get("/import_flow/", params={"flow_path": "/etc/passwd"})
    assert response.status_code == 403, "Path traversal to /etc/passwd should be blocked in Docker mode"
    assert "Access denied" in response.json()["detail"], "Should return access denied message"


def test_import_flow_path_traversal_with_dots():
    """Test that import_flow blocks path traversal using .. patterns."""
    # .. patterns are blocked in all modes
    response = client.get("/import_flow/", params={"flow_path": "../../../etc/passwd"})
    assert response.status_code == 403, "Path traversal with .. should be blocked"


def test_save_flow_path_traversal_blocked(monkeypatch):
    """Test that save_flow blocks saving to paths outside sandbox in Docker mode."""
    from flowfile_core.configs import settings

    monkeypatch.setattr(settings, "is_electron_mode", lambda: False)
    flow_id = create_flow_with_manual_input()
    response = client.post("/save_flow", params={"flow_id": flow_id, "flow_path": "/etc/malicious.yaml"})
    assert response.status_code == 403, "Path traversal to /etc should be blocked in Docker mode"
    assert "Access denied" in response.json()["detail"], "Should return access denied message"


def test_save_flow_path_traversal_with_dots():
    """Test that save_flow blocks path traversal using .. patterns."""
    # .. patterns are blocked in all modes
    flow_id = create_flow_with_manual_input()

    response = client.post("/save_flow", params={"flow_id": flow_id, "flow_path": "../../../etc/malicious.yaml"})
    assert response.status_code == 403, "Path traversal with .. should be blocked"


def test_save_flow_to_catalog_allows_name_with_spaces():
    """A flow name with spaces is a free-form display label, not a filename. The
    save must succeed (200), the catalog must register the exact name typed, and
    the file on disk must use a slugified, filesystem-safe ``{flow_id}_{slug}.yaml``
    name (no spaces). Regression guard for the old filename-regex rejection."""
    from flowfile_core.database.models import User

    cat = client.post("/catalog/namespaces", json={"name": "SpaceCat"}).json()
    schema = client.post("/catalog/namespaces", json={"name": "SpaceSchema", "parent_id": cat["id"]}).json()
    ns_id = schema["id"]

    with get_db_context() as db:
        user_id = db.query(User).first().id
    flow_id = flow_file_handler.add_flow(name="space_scratch", user_id=user_id)

    new_flow_id = None
    try:
        resp = client.post(
            "/save_flow_to_catalog",
            params={"flow_id": flow_id, "flow_name": "market analytics", "namespace_id": ns_id},
        )
        assert resp.status_code == 200, resp.text
        new_flow_id = resp.json()

        # The filename is a slug of the display name, prefixed with the originating
        # flow id; the space must never reach disk.
        saved_path = Path(flow_file_handler.get_flow(new_flow_id).flow_settings.path)
        assert saved_path.name == f"{flow_id}_market_analytics.yaml", saved_path.name
        assert " " not in saved_path.name
        assert saved_path.exists()

        # The catalog registration keeps exactly what the user typed.
        names = {f["name"] for f in client.get("/catalog/flows", params={"namespace_id": ns_id}).json()}
        assert "market analytics" in names, names
    finally:
        for fid in (flow_id, new_flow_id):
            if fid is None:
                continue
            saved = flow_file_handler.get_flow(fid)
            if saved is not None:
                Path(saved.flow_settings.path).unlink(missing_ok=True)
            try:
                flow_file_handler.delete_flow(fid)
            except Exception:
                pass


def test_get_excel_sheet_names_path_traversal_blocked(monkeypatch):
    """Test that get_excel_sheet_names blocks access to files outside sandbox in Docker mode."""
    from flowfile_core.configs import settings

    monkeypatch.setattr(settings, "is_electron_mode", lambda: False)
    response = client.get("/api/get_xlsx_sheet_names", params={"path": "/etc/passwd"})
    assert response.status_code == 403, "Path traversal to /etc/passwd should be blocked in Docker mode"
    assert "Access denied" in response.json()["detail"], "Should return access denied message"


def test_get_excel_sheet_names_path_traversal_with_dots():
    """Test that get_excel_sheet_names blocks path traversal using .. patterns."""
    # .. patterns are blocked in all modes
    response = client.get("/api/get_xlsx_sheet_names", params={"path": "../../../etc/passwd"})
    assert response.status_code == 403, "Path traversal with .. should be blocked"


def test_validate_path_under_cwd_electron_allows_any_local_path(monkeypatch, tmp_path):
    """In electron (desktop) mode, validate_path_under_cwd permits any local
    absolute path and returns it normalized.

    Regression guard for the py/path-injection fix: the electron branch now routes
    the value through a normpath+startswith barrier (CodeQL-recognized sanitizer),
    and that must NOT change desktop behavior of allowing any local file.
    """
    from flowfile_core.configs import settings
    from flowfile_core.fileExplorer.funcs import validate_path_under_cwd

    monkeypatch.setattr(settings, "is_electron_mode", lambda: True)
    monkeypatch.setattr(storage, "_user_data_dir", tmp_path)

    abs_path = str(storage.user_data_directory / "some_local_flow.yaml")
    result = validate_path_under_cwd(abs_path)
    assert os.path.isabs(result), "An absolute local path must stay absolute in desktop mode"
    assert result == os.path.normpath(abs_path), "An already-normalized absolute path is returned unchanged"


def test_validate_path_under_cwd_electron_blocks_dot_dot(monkeypatch):
    """In electron mode, .. traversal must still be rejected with a 403 (the
    blocklist is kept on top of the normpath+startswith barrier)."""
    from fastapi import HTTPException

    from flowfile_core.configs import settings
    from flowfile_core.fileExplorer.funcs import validate_path_under_cwd

    monkeypatch.setattr(settings, "is_electron_mode", lambda: True)

    with pytest.raises(HTTPException) as exc_info:
        validate_path_under_cwd(os.path.join("a", "..", "..", "etc", "passwd"))
    assert exc_info.value.status_code == 403


def test_validate_path_under_cwd_electron_relative_path_resolves_to_cwd(monkeypatch):
    """In electron mode a relative path anchors to the cwd, not the filesystem
    root — joining it onto '/' would point create_flow at a nonexistent dir."""
    from flowfile_core.configs import settings
    from flowfile_core.fileExplorer.funcs import validate_path_under_cwd

    monkeypatch.setattr(settings, "is_electron_mode", lambda: True)

    result = validate_path_under_cwd(os.path.join("some_dir", "flow.yaml"))
    assert result == os.path.normpath(os.path.join(os.getcwd(), "some_dir", "flow.yaml"))


def test_get_available_flow_files_path_traversal_blocked():
    """Test that available_flow_files blocks access to directories outside sandbox."""
    response = client.get("/files/available_flow_files", params={"path": "/etc"})
    # Should return empty list for paths outside sandbox (graceful handling)
    assert response.status_code == 200, "Should return 200 with empty list"
    assert response.json() == [], "Should return empty list for paths outside sandbox"


def test_get_available_flow_files_path_traversal_with_dots():
    """Test that available_flow_files blocks path traversal using .. patterns."""
    response = client.get("/files/available_flow_files", params={"path": "../../../etc"})
    assert response.status_code == 200, "Should return 200 with empty list"
    assert response.json() == [], "Should return empty list for path traversal attempts"


# ==================== Node Reference Tests ====================


def test_get_node_reference():
    """Test retrieving node reference from a node."""
    flow_id = create_flow_with_manual_input()
    response = client.get("/node/reference", params={"flow_id": flow_id, "node_id": 1})
    assert response.status_code == 200, "Node reference not retrieved"
    assert response.json() == "", "Default node reference should be empty string"


def test_set_node_reference():
    """Test setting a node reference."""
    flow_id = create_flow_with_manual_input()

    response = client.post("/node/reference/", params={"flow_id": flow_id, "node_id": 1}, json="my_custom_ref")
    assert response.status_code == 200, "Node reference not set"
    assert response.json()["success"] is True, "Should report success"
    assert response.json()["history"]["flow_id"] == flow_id

    response = client.get("/node/reference", params={"flow_id": flow_id, "node_id": 1})
    assert response.status_code == 200
    assert response.json() == "my_custom_ref", "Node reference should be updated"


def test_set_node_reference_rejects_uppercase():
    """Test that uppercase characters are rejected in node reference."""
    flow_id = create_flow_with_manual_input()

    response = client.post("/node/reference/", params={"flow_id": flow_id, "node_id": 1}, json="MyRef")
    assert response.status_code == 422, "Uppercase should be rejected"
    assert "lowercase" in response.json()["detail"].lower(), "Error should mention lowercase"


def test_set_node_reference_rejects_spaces():
    """Test that spaces are rejected in node reference."""
    flow_id = create_flow_with_manual_input()

    response = client.post("/node/reference/", params={"flow_id": flow_id, "node_id": 1}, json="my ref")
    assert response.status_code == 422, "Spaces should be rejected"
    assert "spaces" in response.json()["detail"].lower(), "Error should mention spaces"


def test_set_node_reference_allows_underscores():
    """Test that underscores are allowed in node reference."""
    flow_id = create_flow_with_manual_input()

    response = client.post("/node/reference/", params={"flow_id": flow_id, "node_id": 1}, json="my_custom_ref_123")
    assert response.status_code == 200, "Underscores should be allowed"
    assert response.json()["success"] is True


def test_set_node_reference_empty_clears():
    """Test that empty string clears the node reference."""
    flow_id = create_flow_with_manual_input()

    client.post("/node/reference/", params={"flow_id": flow_id, "node_id": 1}, json="my_ref")

    response = client.post("/node/reference/", params={"flow_id": flow_id, "node_id": 1}, json="")
    assert response.status_code == 200, "Empty reference should be allowed"

    response = client.get("/node/reference", params={"flow_id": flow_id, "node_id": 1})
    assert response.json() == "", "Node reference should be empty after clearing"


def test_validate_node_reference_valid():
    """Test validation of a valid node reference."""
    flow_id = create_flow_with_manual_input()

    response = client.get(
        "/node/validate_reference", params={"flow_id": flow_id, "node_id": 1, "reference": "valid_ref"}
    )
    assert response.status_code == 200
    result = response.json()
    assert result["valid"] is True, "Valid reference should be valid"
    assert result["error"] is None, "Valid reference should have no error"


def test_validate_node_reference_empty_is_valid():
    """Test that empty reference is always valid (uses default)."""
    flow_id = create_flow_with_manual_input()

    response = client.get("/node/validate_reference", params={"flow_id": flow_id, "node_id": 1, "reference": ""})
    assert response.status_code == 200
    result = response.json()
    assert result["valid"] is True, "Empty reference should be valid"


def test_validate_node_reference_rejects_uppercase():
    """Test that validation rejects uppercase characters."""
    flow_id = create_flow_with_manual_input()

    response = client.get("/node/validate_reference", params={"flow_id": flow_id, "node_id": 1, "reference": "MyRef"})
    assert response.status_code == 200
    result = response.json()
    assert result["valid"] is False, "Uppercase reference should be invalid"
    assert "lowercase" in result["error"].lower(), "Error should mention lowercase"


def test_validate_node_reference_rejects_spaces():
    """Test that validation rejects spaces."""
    flow_id = create_flow_with_manual_input()

    response = client.get("/node/validate_reference", params={"flow_id": flow_id, "node_id": 1, "reference": "my ref"})
    assert response.status_code == 200
    result = response.json()
    assert result["valid"] is False, "Reference with spaces should be invalid"
    assert "spaces" in result["error"].lower(), "Error should mention spaces"


def test_validate_node_reference_unique():
    """Test that validation checks uniqueness across nodes."""
    flow_id = ensure_clean_flow()

    add_node_placeholder("manual_input", flow_id=flow_id, node_id=1)
    add_node_placeholder("manual_input", flow_id=flow_id, node_id=2)

    client.post("/node/reference/", params={"flow_id": flow_id, "node_id": 1}, json="my_unique_ref")

    response = client.get(
        "/node/validate_reference", params={"flow_id": flow_id, "node_id": 2, "reference": "my_unique_ref"}
    )
    assert response.status_code == 200
    result = response.json()
    assert result["valid"] is False, "Duplicate reference should be invalid"
    assert "already used" in result["error"].lower(), "Error should mention duplicate"


def test_set_node_reference_rejects_duplicate():
    """Test that setting a duplicate reference is rejected."""
    flow_id = ensure_clean_flow()

    add_node_placeholder("manual_input", flow_id=flow_id, node_id=1)
    add_node_placeholder("manual_input", flow_id=flow_id, node_id=2)

    client.post("/node/reference/", params={"flow_id": flow_id, "node_id": 1}, json="my_ref")

    response = client.post("/node/reference/", params={"flow_id": flow_id, "node_id": 2}, json="my_ref")
    assert response.status_code == 422, "Duplicate reference should be rejected"
    assert "already used" in response.json()["detail"].lower(), "Error should mention duplicate"


def test_node_reference_not_found():
    """Test getting reference for non-existent node returns 404."""
    flow_id = ensure_clean_flow()

    response = client.get("/node/reference", params={"flow_id": flow_id, "node_id": 9999})
    assert response.status_code == 404, "Non-existent node should return 404"


# /node/input_names endpoint


def test_get_input_names_with_reference():
    """input_names returns source node_reference when set."""
    flow_id = create_flow_with_manual_input()  # node 1

    client.post("/node/reference/", params={"flow_id": flow_id, "node_id": 1}, json="orders")

    add_node(flow_id, 2, node_type="python_script", pos_x=200, pos_y=0)
    connection = input_schema.NodeConnection.create_from_simple_input(1, 2)
    connect_node(flow_id, connection)

    response = client.get("/node/input_names", params={"flow_id": flow_id, "node_id": 2})
    assert response.status_code == 200
    names = response.json()
    assert len(names) == 1
    assert names[0]["name"] == "orders"
    assert names[0]["source_node_id"] == 1


def test_get_input_names_fallback():
    """input_names falls back to df_{node_id} when no reference is set."""
    flow_id = create_flow_with_manual_input()  # node 1

    # Add python_script node 2 connected to node 1 (no reference set)
    add_node(flow_id, 2, node_type="python_script", pos_x=200, pos_y=0)
    connection = input_schema.NodeConnection.create_from_simple_input(1, 2)
    connect_node(flow_id, connection)

    response = client.get("/node/input_names", params={"flow_id": flow_id, "node_id": 2})
    assert response.status_code == 200
    names = response.json()
    assert len(names) == 1
    assert names[0]["name"] == "df_1"


def test_get_input_names_no_inputs():
    """input_names returns empty list for a node with no inputs."""
    flow_id = create_flow_with_manual_input()  # node 1

    response = client.get("/node/input_names", params={"flow_id": flow_id, "node_id": 1})
    assert response.status_code == 200
    assert response.json() == []


def test_get_input_names_node_not_found():
    """input_names returns 404 for a non-existent node."""
    flow_id = create_flow_with_manual_input()

    response = client.get("/node/input_names", params={"flow_id": flow_id, "node_id": 9999})
    assert response.status_code == 404


def test_analysis_routes_are_scoped_to_the_callers_own_flows():
    """A flow the caller hasn't opened must not be chartable through the explorer.

    The explorer's compute route can run arbitrary Graphic Walker aggregations —
    group-bys, filters, distinct-value enumeration — over a node's full dataset,
    so an unscoped flow_id would be a far better exfiltration primitive than the
    100-row previews elsewhere in this router.
    """
    flow_id = create_flow_with_graphic_walker_input()
    flow_file_handler.get_flow(flow_id).run_graph()

    # Sanity: the caller's own flow still resolves.
    assert client.post(
        "/analysis_data/fields", json={"flow_id": flow_id, "node_id": 2}
    ).status_code != 404

    # Same flow, but no longer in this user's session -> invisible, not merely unauthorised.
    handler = flow_file_handler
    sessions = {uid: set(ids) for uid, ids in handler._user_sessions.items()}
    for ids in handler._user_sessions.values():
        ids.discard(flow_id)
    try:
        for route, body in (
            ("/analysis_data/fields", {"flow_id": flow_id, "node_id": 2}),
            ("/analysis_data/compute", {"flow_id": flow_id, "node_id": 2, "payload": {"workflow": []}}),
        ):
            assert client.post(route, json=body).status_code == 404, route
        assert client.get(
            "/analysis_data/graphic_walker_input", params={"flow_id": flow_id, "node_id": 2}
        ).status_code == 404
    finally:
        handler._user_sessions.clear()
        handler._user_sessions.update(sessions)
