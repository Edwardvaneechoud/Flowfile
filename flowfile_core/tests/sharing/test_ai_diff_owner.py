"""A staged AI change belongs to the person it was built for: nobody else accepts or rejects it, and staging takes
none of the audit ids a client sends."""

import pytest

from flowfile_core import flow_file_handler
from flowfile_core.ai import audit, diff
from flowfile_core.ai.diff_store import InMemoryDiffRepository
from flowfile_core.configs.settings import FEATURE_FLAG_AI
from flowfile_core.schemas import input_schema, transform_schema

_FLOW_ID = 987781


@pytest.fixture
def ai_enabled():
    original = FEATURE_FLAG_AI.value
    FEATURE_FLAG_AI.set(True)
    previous = diff.set_diff_repo(InMemoryDiffRepository())
    yield
    diff.set_diff_repo(previous)
    FEATURE_FLAG_AI.set(original)


def _stage(client, session_id: str, entry: dict, audit_id: int | None = None):
    return client.post(
        "/ai/diff/stage",
        json={
            "session_id": session_id,
            "flow_id": _FLOW_ID,
            "staged_results": [{**entry, "audit_id": audit_id}],
        },
    )


def _filter_entry() -> dict:
    settings = input_schema.NodeFilter(
        flow_id=_FLOW_ID,
        node_id=2,
        depending_on_id=1,
        filter_input=transform_schema.FilterInput(filter_type="advanced", advanced_filter="[region]=='EU'"),
    ).model_dump(mode="json")
    payload = {"node_type": "filter", "settings": settings, "insertion_context": {"upstream_node_ids": [1]}}
    return {"tool_name": "flowfile.graph.add_filter", "staged_node_payload": payload}


def test_another_persons_diff_answers_404_and_their_audit_ids_flip_nothing(users, client_for, ai_enabled):
    alice, bob = client_for("alice"), client_for("bob")
    registered = alice.post(
        "/flow/register/", json={"flow_id": _FLOW_ID, "name": "alice_flow", "execution_location": "local"}
    )
    assert registered.status_code == 200, registered.text
    flow = flow_file_handler.get_flow(_FLOW_ID)
    flow_file_handler._register_user_session(users["bob"].id, _FLOW_ID)
    flow_file_handler._register_user_session(users["alice"].id, _FLOW_ID)
    try:
        flow.add_manual_input(
            input_schema.NodeManualInput(
                flow_id=_FLOW_ID,
                node_id=1,
                raw_data_format=input_schema.RawData(
                    columns=[input_schema.MinimalFieldInfo(name="region", data_type="String")], data=[["EU", "US"]]
                ),
            )
        )
        staged = _stage(alice, "alice-owner-01", _filter_entry())
        assert staged.status_code == 200, staged.text
        diff_id = staged.json()["diff_id"]
        [alice_audit] = diff.collect_audit_ids(diff.get_diff(diff_id))

        assert bob.post(f"/ai/diff/{diff_id}/accept", json={"flow_id": _FLOW_ID}).status_code == 404
        assert bob.post(f"/ai/diff/{diff_id}/reject").status_code == 404
        assert diff.get_diff(diff_id) is not None and flow.get_node(2) is None

        theirs = _stage(bob, "bob-replay-01", _filter_entry(), audit_id=alice_audit)
        assert theirs.status_code == 200, theirs.text
        rejected = bob.post(f"/ai/diff/{theirs.json()['diff_id']}/reject")
        assert rejected.status_code == 200, rejected.text
        assert alice_audit not in rejected.json()["audit_ids_updated"]
        [row] = [r for r in audit.query_events(session_id="alice-owner-01") if r.id == alice_audit]
        assert row.diff_action is None

        writer = {
            "tool_name": "flowfile.graph.add_output",
            "staged_node_payload": {"node_type": "output", "settings": {"flow_id": _FLOW_ID, "node_id": 3}},
        }
        assert _stage(alice, "alice-owner-02", writer).status_code == 422

        accepted = alice.post(f"/ai/diff/{diff_id}/accept", json={"flow_id": _FLOW_ID})
        assert accepted.status_code == 200, accepted.text
        assert accepted.json()["audit_ids_updated"] == [alice_audit]
        assert flow.get_node(2) is not None
    finally:
        flow_file_handler.delete_flow(_FLOW_ID)
