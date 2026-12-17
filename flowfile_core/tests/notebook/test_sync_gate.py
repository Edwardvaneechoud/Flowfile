"""Syncing notebook cells to the canvas (``POST /notebook/plan``, ``POST /editor/notebook/push/``) is open to every
signed-in person in every mode, for a flow in their own session; so are rendering and running a cell's lineage. What a
cell may reach of another person's is ``tests/sharing/test_sharing_notebook_walk.py``'s.

The mode is flipped per test with ``monkeypatch.setenv``, as the sharing tests do: every gate reads
``FLOWFILE_MODE`` per call.
"""

import pytest
from cryptography.fernet import Fernet

from flowfile_core.notebook.render import code_fingerprint
from shared.storage_config import storage
from tests.notebook.conftest import NOTEBOOK_OWNER_ID
from tests.notebook.test_push import _body, _cell_of, _node_of_type, _raise_threshold

MEMBER_ID = 2
SYNC_ROUTES = ("/notebook/plan", "/editor/notebook/push/")


@pytest.fixture
def flowfile_mode(monkeypatch, tmp_path):
    def _set(mode: str) -> None:
        monkeypatch.setenv("FLOWFILE_MODE", mode)
        monkeypatch.setenv("JWT_SECRET_KEY", "notebook-sync-gate-secret")
        monkeypatch.setenv("FLOWFILE_MASTER_KEY", Fernet.generate_key().decode())
        # storage caches the user-data root on first read; a docker-mode root must not outlive the test
        monkeypatch.setattr(storage, "_user_data_dir", tmp_path)

    return _set


def _orders(open_as, user_id):
    import flowfile as ff

    orders = ff.from_dict({"id": [1, 2, 3], "amount": [10, 20, 30]})
    return open_as(orders.filter(ff.col("amount") > 10).flow_graph, user_id=user_id)


def _edit_body(graph):
    return _body(graph, _raise_threshold, [_cell_of(graph, _node_of_type(graph, "filter").node_id)])


@pytest.mark.parametrize("mode", ["docker", "package"])
def test_a_member_syncs_their_own_flow_in_a_multi_user_mode(runner, open_as, client_as, flowfile_mode, mode):
    flowfile_mode(mode)
    graph = _orders(open_as, MEMBER_ID)
    member = client_as(MEMBER_ID)

    plan = member.post("/notebook/plan", json=_edit_body(graph))
    assert plan.status_code == 200, plan.text
    for route in SYNC_ROUTES:
        unknown = member.post(route, json={**_edit_body(graph), "flow_id": 987654})
        assert unknown.status_code == 404, unknown.text
    push = member.post("/editor/notebook/push/", json=_edit_body(graph))
    assert push.status_code == 200, push.text
    assert "20" in _node_of_type(graph, "filter").setting_input.filter_input.advanced_filter

    rendered = member.get("/notebook/render", params={"flow_id": graph.flow_id})
    assert rendered.status_code == 200, rendered.text
    lineage = {"flow_id": graph.flow_id, "node_id": _node_of_type(graph, "filter").node_id}
    ran = member.post("/editor/notebook/run_lineage/", json=lineage)
    assert ran.status_code == 200, ran.text


@pytest.mark.parametrize("mode", ["docker", "package"])
def test_a_member_cannot_sync_another_persons_flow(runner, open_as, client_as, flowfile_mode, mode):
    flowfile_mode(mode)
    graph = _orders(open_as, NOTEBOOK_OWNER_ID)
    fingerprint = code_fingerprint(graph)
    member = client_as(MEMBER_ID)

    for route in SYNC_ROUTES:
        response = member.post(route, json=_edit_body(graph))
        assert response.status_code == 404, response.text
    assert code_fingerprint(graph) == fingerprint


def test_electron_never_gates_a_sync(runner, open_as, client_as, flowfile_mode):
    flowfile_mode("electron")
    graph = _orders(open_as, MEMBER_ID)
    member = client_as(MEMBER_ID)

    plan = member.post("/notebook/plan", json=_edit_body(graph))
    assert plan.status_code == 200, plan.text
    push = member.post("/editor/notebook/push/", json=_edit_body(graph))
    assert push.status_code == 200, push.text
    assert "20" in _node_of_type(graph, "filter").setting_input.filter_input.advanced_filter
