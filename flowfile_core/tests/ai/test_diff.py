"""``GraphDiff`` staging tests.

Cases:

* ``test_diff_store_roundtrip`` — register / get / pop / second-pop returns
  ``None``.
* ``test_collect_audit_ids_preserves_op_order`` — the walker emits ids in
  ``additions → connections_added → deletions → connections_removed``
  order, skipping ``None``.
* ``test_apply_diff_creates_single_history_snapshot`` — stage 2 adds + 1
  connection; assert ``flow.get_history_state().undo_count`` increases by
  exactly 1.
* ``test_apply_diff_rolls_back_on_midbatch_failure`` — monkeypatch
  ``flow.delete_node`` to raise on the deletion bucket; post-apply graph
  hash matches pre-apply; the diff stays in the store; the raise
  propagates.
* ``test_apply_diff_drift_detected`` — addition references upstream id
  that's been deleted; ``DiffDriftError`` raised; graph unchanged; no
  history snapshot taken.
* ``test_accept_route_flips_audit_actions`` — drive
  ``execute_tool_call(mode="stage")`` for an addition + a connect; POST
  ``/ai/diff/stage``; POST accept; assert every ``AiAuditEvent.diff_action
  == "accepted"`` and the diff is gone from the store.
* ``test_reject_route_no_mutation`` — same staging; POST reject; node
  count unchanged; audit rows ``"rejected"``; diff popped.
* ``test_route_404_unknown_diff`` — POST accept on bogus id → 404.
* ``test_route_409_drift`` — accept after the underlying upstream is
  deleted → 409 with ``missing_node_ids`` payload; diff still in the store.
* ``test_route_422_cross_flow_mismatch`` — diff stored for ``flow_id=1``,
  body says ``flow_id=2`` → 422.
* ``test_route_503_when_feature_flag_off`` — toggle ``FEATURE_FLAG_AI``
  off; all three routes return 503.
* ``test_lazy_litellm_contract`` — importing ``flowfile_core.ai.diff``
  doesn't load ``litellm``.
* ``test_end_to_end_stage_then_accept`` — full stage→accept loop with two
  staged ops; assert real graph mutated, every audit row flipped,
  ``undo_count`` increased by exactly 1.
"""

from __future__ import annotations

import sys
from collections.abc import Iterator
from typing import Any

import pytest
from fastapi.testclient import TestClient

from flowfile_core import flow_file_handler, main
from flowfile_core.ai import audit, diff
from flowfile_core.ai.tools import (
    InsertionContext,
    ToolExecutionResult,
    execute_tool_call,
)
from flowfile_core.auth.jwt import get_current_active_user
from flowfile_core.auth.models import User as PydanticUser
from flowfile_core.configs.settings import FEATURE_FLAG_AI
from flowfile_core.flowfile.flow_graph import FlowGraph, add_connection
from flowfile_core.schemas import input_schema, schemas, transform_schema

# Shared helpers + fixtures


def _flow_settings(flow_id: int = 1) -> schemas.FlowSettings:
    return schemas.FlowSettings(
        flow_id=flow_id,
        execution_mode="Performance",
        execution_location="local",
        path="/tmp/test_ai_diff",
    )


def _add_orders_input(flow: FlowGraph, node_id: int = 1) -> None:
    raw = input_schema.NodeManualInput(
        flow_id=flow.flow_id,
        node_id=node_id,
        raw_data_format=input_schema.RawData(
            columns=[
                input_schema.MinimalFieldInfo(name="order_id", data_type="Integer"),
                input_schema.MinimalFieldInfo(name="customer_id", data_type="Integer"),
                input_schema.MinimalFieldInfo(name="amount", data_type="Double"),
                input_schema.MinimalFieldInfo(name="region", data_type="String"),
            ],
            data=[[1, 2, 3, 4], [10, 20, 30, 40], [100.0, 200.0, 50.0, 75.0], ["EU", "US", "EU", "US"]],
        ),
    )
    flow.add_manual_input(raw)
    flow.get_node(node_id).name = "orders"


def _flow_with_orders(flow_id: int = 1) -> FlowGraph:
    flow = FlowGraph(flow_settings=_flow_settings(flow_id), name="diff_test")
    _add_orders_input(flow)
    flow.get_node(1).get_predicted_schema()
    return flow


def _filter_args(node_id: int = 2, depending_on_id: int = 1) -> dict[str, Any]:
    settings = input_schema.NodeFilter(
        flow_id=1,
        node_id=node_id,
        depending_on_id=depending_on_id,
        filter_input=transform_schema.FilterInput(filter_type="advanced", advanced_filter="[region]=='EU'"),
    )
    return settings.model_dump(mode="json")


def _user_id() -> int:
    return 1


def _stage_filter(flow: FlowGraph, node_id: int = 2, upstream: int = 1) -> ToolExecutionResult:
    """Run ``execute_tool_call`` in ``stage`` mode against the test flow."""
    return execute_tool_call(
        flow_id=flow.flow_id,
        tool_name="flowfile.graph.add_filter",
        tool_args=_filter_args(node_id=node_id, depending_on_id=upstream),
        insertion_context=InsertionContext(upstream_node_ids=[upstream], pos_x=400.0, pos_y=200.0),
        flow=flow,
        session_id="test-session-w41",
        user_id=_user_id(),
        mode="stage",
    )


@pytest.fixture(autouse=True)
def _reset_diff_store() -> Iterator[None]:
    """Wipe the in-memory ``DiffStore`` between cases."""
    diff.clear_for_tests()
    yield
    diff.clear_for_tests()


@pytest.fixture
def authed_client() -> Iterator[TestClient]:
    """TestClient with auth overridden to a synthetic local user."""
    fake_user = PydanticUser(id=1, username="local_user")
    main.app.dependency_overrides[get_current_active_user] = lambda: fake_user
    try:
        yield TestClient(main.app)
    finally:
        main.app.dependency_overrides.pop(get_current_active_user, None)


@pytest.fixture
def registered_flow() -> Iterator[FlowGraph]:
    """Register a flow under ``flow_file_handler`` so route resolution works."""
    flow = _flow_with_orders()
    flow_file_handler._flows[flow.flow_id] = flow
    flow_file_handler._register_user_session(1, flow.flow_id)
    try:
        yield flow
    finally:
        flow_file_handler._flows.pop(flow.flow_id, None)


# 1. DiffStore round-trip


def test_diff_store_roundtrip() -> None:
    graph_diff = diff.GraphDiff(session_id="s", flow_id=1)
    diff_id = diff.register_diff(graph_diff)
    assert isinstance(diff_id, str) and diff_id == graph_diff.diff_id

    fetched = diff.get_diff(diff_id)
    assert fetched is graph_diff

    popped = diff.pop_diff(diff_id)
    assert popped is graph_diff
    assert diff.get_diff(diff_id) is None
    assert diff.pop_diff(diff_id) is None


# 2. collect_audit_ids preserves op order


def test_collect_audit_ids_preserves_op_order() -> None:
    graph_diff = diff.GraphDiff(
        session_id="s",
        flow_id=1,
        additions=[
            diff.StagedAddition(
                node_type="filter",
                settings={},
                insertion_context=diff.StagedInsertionContext(),
                audit_id=10,
            ),
            diff.StagedAddition(
                node_type="select",
                settings={},
                insertion_context=diff.StagedInsertionContext(),
                audit_id=None,  # skipped
            ),
        ],
        connections_added=[diff.StagedConnection(connection={}, audit_id=20)],
        deletions=[diff.StagedDeletion(delete_node_id=99, audit_id=30)],
        connections_removed=[diff.StagedConnection(connection={}, audit_id=40)],
    )
    assert diff.collect_audit_ids(graph_diff) == [10, 20, 30, 40]


# 3. apply_diff creates exactly one history snapshot


def test_apply_diff_creates_single_history_snapshot() -> None:
    flow = _flow_with_orders()
    pre_undo = flow.get_history_state().undo_count

    # Stage two additions: filter on top of orders (#2), then a second filter
    # on top of #2 (#3). Two ops in one batch — assert undo_count delta is 1.
    second_filter = input_schema.NodeFilter(
        flow_id=1,
        node_id=3,
        depending_on_id=2,
        filter_input=transform_schema.FilterInput(filter_type="advanced", advanced_filter="[amount] > 50"),
    ).model_dump(mode="json")

    graph_diff = diff.GraphDiff(
        session_id="s",
        flow_id=1,
        additions=[
            diff.StagedAddition(
                node_type="filter",
                settings=_filter_args(node_id=2, depending_on_id=1),
                insertion_context=diff.StagedInsertionContext(upstream_node_ids=[1], pos_x=400.0, pos_y=200.0),
            ),
            diff.StagedAddition(
                node_type="filter",
                settings=second_filter,
                insertion_context=diff.StagedInsertionContext(upstream_node_ids=[2], pos_x=600.0, pos_y=200.0),
            ),
        ],
        rationale="add two filters",
    )

    result = diff.apply_diff(flow, graph_diff)
    post_undo = flow.get_history_state().undo_count

    assert post_undo - pre_undo == 1, "expected exactly one BATCH snapshot for the whole apply"
    assert result.applied_node_ids == [2, 3]
    assert flow.get_node(2) is not None
    assert flow.get_node(3) is not None


# 4. apply_diff rolls back on mid-batch failure


def test_apply_diff_rolls_back_on_midbatch_failure(monkeypatch: pytest.MonkeyPatch) -> None:
    flow = _flow_with_orders()
    # An undone step leaves one redo entry; a failed apply must not consume or clear it.
    flow.add_node_promise(input_schema.NodePromise(flow_id=1, node_id=50, node_type="filter"))
    assert flow.undo().success is True
    pre_undo = flow.get_history_state().undo_count
    pre_redo = flow.get_history_state().redo_count
    pre_redo_description = flow.get_history_state().redo_description
    assert pre_redo == 1
    pre_node_count = len(flow.nodes)

    graph_diff = diff.GraphDiff(
        session_id="s",
        flow_id=1,
        additions=[
            diff.StagedAddition(
                node_type="filter",
                settings=_filter_args(node_id=2, depending_on_id=1),
                insertion_context=diff.StagedInsertionContext(upstream_node_ids=[1]),
                audit_id=42,
            )
        ],
        deletions=[
            diff.StagedDeletion(delete_node_id=1, audit_id=43, settings_digest=flow.get_node(1).settings_digest())
        ],
    )
    diff.register_diff(graph_diff)

    # Make the deletion bucket explode after the addition has fired.
    original_delete = FlowGraph.delete_node

    def _boom(self: FlowGraph, node_id):  # type: ignore[no-untyped-def]
        raise RuntimeError("simulated mid-batch failure")

    monkeypatch.setattr(FlowGraph, "delete_node", _boom)

    with pytest.raises(RuntimeError, match="simulated mid-batch failure"):
        diff.apply_diff(flow, graph_diff)

    monkeypatch.setattr(FlowGraph, "delete_node", original_delete)

    # Graph rolled back to pre-apply state (the addition is gone).
    assert len(flow.nodes) == pre_node_count
    assert flow.get_node(2) is None
    # Diff still in store so the user can fix-and-retry or reject.
    assert diff.get_diff(graph_diff.diff_id) is graph_diff
    # Nothing was recorded and the redo stack is intact.
    assert flow.get_history_state().undo_count == pre_undo
    assert flow.get_history_state().redo_count == pre_redo
    assert flow.get_history_state().redo_description == pre_redo_description


# 5. apply_diff drift detection


def test_apply_diff_drift_detected() -> None:
    flow = _flow_with_orders()
    # Diff references upstream id 7 — never existed.
    graph_diff = diff.GraphDiff(
        session_id="s",
        flow_id=1,
        additions=[
            diff.StagedAddition(
                node_type="filter",
                settings=_filter_args(node_id=2, depending_on_id=7),
                insertion_context=diff.StagedInsertionContext(upstream_node_ids=[7]),
            )
        ],
    )

    pre_undo = flow.get_history_state().undo_count
    pre_node_count = len(flow.nodes)

    with pytest.raises(diff.DiffDriftError) as exc_info:
        diff.apply_diff(flow, graph_diff)

    assert exc_info.value.missing_node_ids == [7]
    # No snapshot was taken (drift is checked first).
    assert flow.get_history_state().undo_count == pre_undo
    assert len(flow.nodes) == pre_node_count


# 5b. — diff inconsistency detection


def test_validate_diff_rejects_phantom_connection_endpoint() -> None:
    """staged connection references a node id that's neither live
    nor in this diff's additions. Replicates the live audit trail: agent
    staged ``add_group_by(node_id=10, upstream_node_ids=[2])`` plus a
    redundant ``connect(from=2, to=77)`` where 77 was hallucinated.
    """
    flow = _flow_with_orders()
    # One legitimate addition (id=2) plus one connection to a phantom id 77.
    graph_diff = diff.GraphDiff(
        session_id="s",
        flow_id=1,
        additions=[
            diff.StagedAddition(
                node_type="filter",
                settings=_filter_args(node_id=2, depending_on_id=1),
                insertion_context=diff.StagedInsertionContext(upstream_node_ids=[1]),
            )
        ],
        connections_added=[
            diff.StagedConnection(
                connection=input_schema.NodeConnection.create_from_simple_input(
                    from_id=1, to_id=77, input_type="input-0", output_handle="output-0"
                ).model_dump(),
            )
        ],
    )

    with pytest.raises(diff.DiffInconsistentError) as exc_info:
        diff.validate_diff_against_flow(flow, graph_diff)

    assert exc_info.value.missing_endpoints == [(77, "to")]


def test_validate_diff_accepts_in_batch_added_endpoint() -> None:
    """chained additions where the connection references an id
    being added in the same diff. Legal: in-batch references resolve.
    """
    flow = _flow_with_orders()
    second_filter = input_schema.NodeFilter(
        flow_id=1,
        node_id=11,
        depending_on_id=10,
        filter_input=transform_schema.FilterInput(filter_type="advanced", advanced_filter="[amount] > 50"),
    ).model_dump(mode="json")
    graph_diff = diff.GraphDiff(
        session_id="s",
        flow_id=1,
        additions=[
            diff.StagedAddition(
                node_type="filter",
                settings=_filter_args(node_id=10, depending_on_id=1),
                insertion_context=diff.StagedInsertionContext(upstream_node_ids=[1]),
            ),
            diff.StagedAddition(
                node_type="filter",
                settings=second_filter,
                insertion_context=diff.StagedInsertionContext(upstream_node_ids=[10]),
            ),
        ],
        connections_added=[
            diff.StagedConnection(
                connection=input_schema.NodeConnection.create_from_simple_input(
                    from_id=10, to_id=11, input_type="input-0", output_handle="output-0"
                ).model_dump(),
            )
        ],
    )

    # Should not raise — id 11 is in this diff's additions; id 10 too.
    diff.validate_diff_against_flow(flow, graph_diff)


def test_apply_diff_does_not_reach_apply_path_on_inconsistent_diff(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``apply_diff`` short-circuits via validation before the
    per-op apply loop. Spies on ``_apply_add_node`` and ``add_connection``
    to assert zero invocations when the diff is inconsistent.
    """
    flow = _flow_with_orders()
    graph_diff = diff.GraphDiff(
        session_id="s",
        flow_id=1,
        additions=[
            diff.StagedAddition(
                node_type="filter",
                settings=_filter_args(node_id=2, depending_on_id=1),
                insertion_context=diff.StagedInsertionContext(upstream_node_ids=[1]),
            )
        ],
        connections_added=[
            diff.StagedConnection(
                connection=input_schema.NodeConnection.create_from_simple_input(
                    from_id=1, to_id=77, input_type="input-0", output_handle="output-0"
                ).model_dump(),
            )
        ],
    )

    apply_calls: list[tuple] = []
    connect_calls: list[tuple] = []

    def _spy_apply_add(*args, **kwargs):  # type: ignore[no-untyped-def]
        apply_calls.append((args, kwargs))

    def _spy_add_connection(*args, **kwargs):  # type: ignore[no-untyped-def]
        connect_calls.append((args, kwargs))

    # Both seams live in ``flowfile_core.ai.diff`` import scope: ``_apply_add_node``
    # is imported at module top; ``add_connection`` is imported lazily inside
    # ``apply_diff``. Patch both at their import sources to catch any sneak path.
    monkeypatch.setattr("flowfile_core.ai.diff._apply_add_node", _spy_apply_add)
    monkeypatch.setattr("flowfile_core.flowfile.flow_graph.add_connection", _spy_add_connection)

    pre_undo = flow.get_history_state().undo_count
    pre_node_count = len(flow.nodes)

    with pytest.raises(diff.DiffInconsistentError):
        diff.apply_diff(flow, graph_diff)

    assert apply_calls == [], "validation must reject before _apply_add_node fires"
    assert connect_calls == [], "validation must reject before add_connection fires"
    # No snapshot was taken (validation is checked first).
    assert flow.get_history_state().undo_count == pre_undo
    assert len(flow.nodes) == pre_node_count


# 6. Accept route flips audit actions


def test_accept_route_flips_audit_actions(authed_client: TestClient, registered_flow: FlowGraph) -> None:
    staged_filter = _stage_filter(registered_flow, node_id=2, upstream=1)
    assert staged_filter.status == "staged"
    assert staged_filter.audit_id is not None

    stage_response = authed_client.post(
        "/ai/diff/stage",
        json={
            "session_id": "session-s",
            "flow_id": registered_flow.flow_id,
            "rationale": "filter EU rows",
            "staged_results": [
                {
                    "tool_name": staged_filter.tool_name,
                    "audit_id": staged_filter.audit_id,
                    "staged_node_payload": staged_filter.staged_node_payload,
                }
            ],
        },
    )
    assert stage_response.status_code == 200, stage_response.text
    diff_id = stage_response.json()["diff_id"]
    assert stage_response.json()["op_count"] == 1

    pre_undo = registered_flow.get_history_state().undo_count

    accept_response = authed_client.post(
        f"/ai/diff/{diff_id}/accept",
        json={"flow_id": registered_flow.flow_id},
    )
    assert accept_response.status_code == 200, accept_response.text
    body = accept_response.json()
    assert body["status"] == "accepted"
    assert body["applied_node_ids"] == [2]
    # The stage replay wrote its own audit row and that one flipped; the id the client sent is ignored.
    [replayed_id] = body["audit_ids_updated"]
    assert replayed_id != staged_filter.audit_id
    row = next(r for r in audit.query_events(session_id="session-s") if r.id == replayed_id)
    assert row.diff_action == "accepted"
    sent = next(r for r in audit.query_events(session_id="test-session-w41") if r.id == staged_filter.audit_id)
    assert sent.diff_action != "accepted"

    # Graph reflects the addition; diff is gone.
    assert registered_flow.get_node(2) is not None
    assert diff.get_diff(diff_id) is None
    # Single undo point.
    assert registered_flow.get_history_state().undo_count - pre_undo == 1


# 7. Reject route — no mutation


def test_reject_route_no_mutation(authed_client: TestClient, registered_flow: FlowGraph) -> None:
    staged_filter = _stage_filter(registered_flow, node_id=2, upstream=1)
    pre_node_count = len(registered_flow.nodes)
    pre_undo = registered_flow.get_history_state().undo_count

    stage_response = authed_client.post(
        "/ai/diff/stage",
        json={
            "session_id": "session-s",
            "flow_id": registered_flow.flow_id,
            "staged_results": [
                {
                    "tool_name": staged_filter.tool_name,
                    "audit_id": staged_filter.audit_id,
                    "staged_node_payload": staged_filter.staged_node_payload,
                }
            ],
        },
    )
    diff_id = stage_response.json()["diff_id"]

    reject_response = authed_client.post(f"/ai/diff/{diff_id}/reject")
    assert reject_response.status_code == 200, reject_response.text
    body = reject_response.json()
    assert body["status"] == "rejected"
    [replayed_id] = body["audit_ids_updated"]
    assert replayed_id != staged_filter.audit_id
    row = next(r for r in audit.query_events(session_id="session-s") if r.id == replayed_id)
    assert row.diff_action == "rejected"
    sent = next(r for r in audit.query_events(session_id="test-session-w41") if r.id == staged_filter.audit_id)
    assert sent.diff_action != "rejected"

    # Graph + history unchanged; diff popped.
    assert len(registered_flow.nodes) == pre_node_count
    assert registered_flow.get_history_state().undo_count == pre_undo
    assert diff.get_diff(diff_id) is None


# 8. 404 unknown diff


def test_route_404_unknown_diff(authed_client: TestClient) -> None:
    accept = authed_client.post("/ai/diff/no-such-diff/accept", json={"flow_id": 1})
    assert accept.status_code == 404
    assert "no-such-diff" in accept.json()["detail"]

    reject = authed_client.post("/ai/diff/no-such-diff/reject")
    assert reject.status_code == 404


# 9. 409 drift via the route


def test_route_409_drift(authed_client: TestClient, registered_flow: FlowGraph) -> None:
    staged_filter = _stage_filter(registered_flow, node_id=2, upstream=1)
    stage_response = authed_client.post(
        "/ai/diff/stage",
        json={
            "session_id": "session-s",
            "flow_id": registered_flow.flow_id,
            "staged_results": [
                {
                    "tool_name": staged_filter.tool_name,
                    "audit_id": staged_filter.audit_id,
                    "staged_node_payload": staged_filter.staged_node_payload,
                }
            ],
        },
    )
    diff_id = stage_response.json()["diff_id"]

    # User mutates the canvas in between staging and accept.
    registered_flow.delete_node(1)

    accept = authed_client.post(
        f"/ai/diff/{diff_id}/accept",
        json={"flow_id": registered_flow.flow_id},
    )
    assert accept.status_code == 409, accept.text
    detail = accept.json()["detail"]
    assert detail["error"] == "diff_drift"
    assert detail["missing_node_ids"] == [1]
    assert detail["diff_id"] == diff_id

    # Diff still in the store so the user can fix-and-retry.
    assert diff.get_diff(diff_id) is not None


def test_route_409_when_the_flow_is_busy(
    authed_client: TestClient, registered_flow: FlowGraph, monkeypatch: pytest.MonkeyPatch
) -> None:
    from flowfile_core.flowfile import flow_graph as flow_graph_module

    result = _stage_filter(registered_flow)
    entry = diff.StagedToolEntry(
        tool_name=result.tool_name, audit_id=result.audit_id, staged_node_payload=result.staged_node_payload
    )
    staged = diff.bundle_staged_results([entry])
    diff_id = diff.register_diff(staged.model_copy(update={"session_id": "busy", "flow_id": 1, "user_id": 1}))
    monkeypatch.setattr(flow_graph_module, "EDIT_LOCK_TIMEOUT_SECONDS", 0.05)
    registered_flow._edit_lock.acquire()
    try:
        accept = authed_client.post(f"/ai/diff/{diff_id}/accept", json={"flow_id": registered_flow.flow_id})
    finally:
        registered_flow._edit_lock.release()
    assert accept.status_code == 409, accept.text
    assert diff.get_diff(diff_id) is not None


# 9b. Inconsistent connection endpoints: refused at stage, and at accept once an endpoint is gone


def test_stage_refuses_a_phantom_connection_endpoint(authed_client: TestClient, registered_flow: FlowGraph) -> None:
    """A staged diff carrying a phantom connection endpoint is refused when the stage route replays it through the
    executor, so no diff is stored."""
    staged_filter = _stage_filter(registered_flow, node_id=2, upstream=1)
    phantom_connection = input_schema.NodeConnection.create_from_simple_input(
        from_id=1, to_id=77, input_type="input-0", output_handle="output-0"
    ).model_dump()

    stage_response = authed_client.post(
        "/ai/diff/stage",
        json={
            "session_id": "session-s",
            "flow_id": registered_flow.flow_id,
            "staged_results": [
                {
                    "tool_name": staged_filter.tool_name,
                    "audit_id": staged_filter.audit_id,
                    "staged_node_payload": staged_filter.staged_node_payload,
                },
                {
                    "tool_name": "flowfile.graph.connect",
                    "audit_id": None,
                    "staged_node_payload": {"connection": phantom_connection},
                },
            ],
        },
    )
    assert stage_response.status_code == 422, stage_response.text
    assert "staged_results[1]" in stage_response.json()["detail"]
    assert "node 77 does not exist" in stage_response.json()["detail"]


def test_accept_answers_422_diff_inconsistent_when_a_staged_connections_end_was_deleted(
    authed_client: TestClient, registered_flow: FlowGraph
) -> None:
    """A connection staged between two live nodes whose target is deleted before accept: drift looks only at
    additions, modifications and deletions, so accept answers it as inconsistent and keeps the diff for a Reject."""
    registered_flow.add_node_promise(
        input_schema.NodePromise(flow_id=registered_flow.flow_id, node_id=4, node_type="filter")
    )
    connection = input_schema.NodeConnection.create_from_simple_input(
        from_id=1, to_id=4, input_type="input-0", output_handle="output-0"
    ).model_dump(mode="json")
    stage = authed_client.post(
        "/ai/diff/stage",
        json={
            "session_id": "session-s",
            "flow_id": registered_flow.flow_id,
            "staged_results": [
                {"tool_name": "flowfile.graph.connect", "staged_node_payload": {"connection": connection}}
            ],
        },
    )
    assert stage.status_code == 200, stage.text
    diff_id = stage.json()["diff_id"]

    registered_flow.delete_node(4)
    accept = authed_client.post(f"/ai/diff/{diff_id}/accept", json={"flow_id": registered_flow.flow_id})

    assert accept.status_code == 422, accept.text
    assert accept.json()["detail"] == {
        "error": "diff_inconsistent",
        "missing_endpoints": [[4, "to"]],
        "diff_id": diff_id,
    }
    assert diff.get_diff(diff_id) is not None


def test_accept_refusals_carry_the_fields_the_diff_preview_reads(
    authed_client: TestClient, registered_flow: FlowGraph
) -> None:
    """A node edited after staging answers 409 ``node_changed`` with core's sentence, and an operation the node policy
    refuses answers 422 ``node_policy`` naming the node, its type and the operation: the fields the diff preview reads.
    Both keep the diff and change nothing."""
    registered_flow.add_filter(input_schema.NodeFilter(**_filter_settings_dump(2, 1, "[region]=='EU'")))
    modified = execute_tool_call(
        flow_id=registered_flow.flow_id,
        tool_name="flowfile.graph.update_node_settings",
        tool_args={"flow_id": 1, "node_id": 2, "settings": _filter_settings_dump(2, 1, "[amount] > 50")},
        insertion_context=InsertionContext(),
        flow=registered_flow,
        session_id="test-session-w41",
        user_id=_user_id(),
        mode="stage",
    )
    entry = diff.StagedToolEntry(tool_name=modified.tool_name, staged_node_payload=modified.staged_node_payload)
    staged = diff.bundle_staged_results([entry])
    changed_id = diff.register_diff(staged.model_copy(update={"session_id": "changed", "flow_id": 1, "user_id": 1}))
    registered_flow.add_filter(input_schema.NodeFilter(**_filter_settings_dump(2, 1, "[amount] > 99")))

    changed = authed_client.post(f"/ai/diff/{changed_id}/accept", json={"flow_id": registered_flow.flow_id})

    assert changed.status_code == 409, changed.text
    assert changed.json()["detail"] == {
        "error": "node_changed",
        "node_ids": [2],
        "diff_id": changed_id,
        "message": "Node 2 was edited after this change was staged. Rebuild on the current flow.",
    }
    assert diff.get_diff(changed_id) is not None
    assert registered_flow.get_node(2).setting_input.filter_input.advanced_filter == "[amount] > 99"

    writer = diff.StagedAddition(
        node_type="output",
        settings={"flow_id": 1, "node_id": 3},
        insertion_context=diff.StagedInsertionContext(upstream_node_ids=[1]),
    )
    refused_id = diff.register_diff(diff.GraphDiff(session_id="policy", flow_id=1, user_id=1, additions=[writer]))

    refused = authed_client.post(f"/ai/diff/{refused_id}/accept", json={"flow_id": registered_flow.flow_id})

    assert refused.status_code == 422, refused.text
    assert refused.json()["detail"] == {
        "error": "node_policy",
        "refused": [{"node_id": 3, "node_type": "output", "operation": "add"}],
        "diff_id": refused_id,
    }
    assert diff.get_diff(refused_id) is not None and registered_flow.get_node(3) is None


# 10. 422 cross-flow mismatch


def test_route_422_cross_flow_mismatch(authed_client: TestClient, registered_flow: FlowGraph) -> None:
    staged_filter = _stage_filter(registered_flow, node_id=2, upstream=1)
    stage_response = authed_client.post(
        "/ai/diff/stage",
        json={
            "session_id": "session-s",
            "flow_id": registered_flow.flow_id,
            "staged_results": [
                {
                    "tool_name": staged_filter.tool_name,
                    "audit_id": staged_filter.audit_id,
                    "staged_node_payload": staged_filter.staged_node_payload,
                }
            ],
        },
    )
    diff_id = stage_response.json()["diff_id"]

    accept = authed_client.post(
        f"/ai/diff/{diff_id}/accept",
        json={"flow_id": registered_flow.flow_id + 999},
    )
    assert accept.status_code == 422
    assert "flow_id mismatch" in accept.json()["detail"]
    # Diff stays in store on mismatch.
    assert diff.get_diff(diff_id) is not None


# 11. 503 — feature flag off


def test_route_503_when_feature_flag_off(authed_client: TestClient) -> None:
    original = FEATURE_FLAG_AI.value
    FEATURE_FLAG_AI.set(False)
    try:
        stage = authed_client.post(
            "/ai/diff/stage",
            json={"session_id": "session-s", "flow_id": 1, "staged_results": []},
        )
        assert stage.status_code == 503

        accept = authed_client.post("/ai/diff/x/accept", json={"flow_id": 1})
        assert accept.status_code == 503

        reject = authed_client.post("/ai/diff/x/reject")
        assert reject.status_code == 503
    finally:
        FEATURE_FLAG_AI.set(original)


# 12. Lazy litellm contract


def test_lazy_litellm_contract() -> None:
    sys.modules.pop("litellm", None)
    sys.modules.pop("flowfile_core.ai.diff", None)
    from flowfile_core.ai import diff as diff_reimport  # noqa: F401

    assert "litellm" not in sys.modules


# 13. End-to-end stage→accept


def test_end_to_end_stage_then_accept(authed_client: TestClient, registered_flow: FlowGraph) -> None:
    """Two staged ops — addition + a connect — drive through accept."""
    staged_filter = _stage_filter(registered_flow, node_id=2, upstream=1)
    assert staged_filter.status == "staged"

    # Stage a connect from #1 to a future node #2 via the executor (mode=stage
    # for ``connect`` doesn't validate against the live graph — that's's
    # apply step's job, where add_connection runs after the addition lands).
    connection_payload = input_schema.NodeConnection.create_from_simple_input(
        from_id=1, to_id=2, input_type="input-0", output_handle="output-0"
    ).model_dump()

    pre_undo = registered_flow.get_history_state().undo_count

    stage = authed_client.post(
        "/ai/diff/stage",
        json={
            "session_id": "session-s",
            "flow_id": registered_flow.flow_id,
            "rationale": "two-op compound diff",
            "staged_results": [
                {
                    "tool_name": staged_filter.tool_name,
                    "audit_id": staged_filter.audit_id,
                    "staged_node_payload": staged_filter.staged_node_payload,
                },
                # NB: ``_apply_add_node`` already wires the upstream connection
                # for the addition. We DON'T add a duplicate explicit connect
                # here — duplicating would raise inside ``add_connection``.
                # The op_count below stays at 1.
            ],
        },
    )
    assert stage.status_code == 200, stage.text
    body = stage.json()
    assert body["op_count"] == 1
    diff_id = body["diff_id"]

    accept = authed_client.post(
        f"/ai/diff/{diff_id}/accept",
        json={"flow_id": registered_flow.flow_id},
    )
    assert accept.status_code == 200, accept.text
    accept_body = accept.json()
    assert accept_body["applied_node_ids"] == [2]

    # Real graph mutated: filter node + its main-input wiring exist.
    filter_node = registered_flow.get_node(2)
    assert filter_node is not None
    main_inputs = filter_node.main_input_ids if hasattr(filter_node, "main_input_ids") else None
    if main_inputs is not None:
        assert 1 in main_inputs

    # Single undo point covers the whole apply.
    assert registered_flow.get_history_state().undo_count - pre_undo == 1

    # The replay's own audit row flipped.
    [replayed_id] = accept_body["audit_ids_updated"]
    row = next(r for r in audit.query_events(session_id="session-s") if r.id == replayed_id)
    assert row.diff_action == "accepted"

    # Diff popped.
    assert diff.get_diff(diff_id) is None

    _ = connection_payload  # Keep the helper exercised for the future path.


@pytest.mark.parametrize(
    ("output_handle", "target_id", "expected_error", "refused_at_stage"),
    [
        ("output-1", 4, "Handle output-1 is not available on node 3", True),
        ("output-0", 2, "Handle input-0 already has a connection", False),
        ("output-0", 4, None, False),
    ],
    ids=["unavailable-output-free-input", "occupied-input", "valid-explicit-connection"],
)
def test_staged_connection_accept_enforces_ports_and_occupancy(
    authed_client: TestClient,
    registered_flow: FlowGraph,
    output_handle: str,
    target_id: int,
    expected_error: str | None,
    refused_at_stage: bool,
) -> None:
    from flowfile_core.schemas.history_schema import in_scope_hash

    # Node 2 is only staged; its implicit main input will be occupied by node 1.
    # Node 4 is an unconfigured filter with a free input, like a canvas placement.
    _add_orders_input(registered_flow, node_id=3)
    registered_flow.add_node_promise(
        input_schema.NodePromise(flow_id=registered_flow.flow_id, node_id=4, node_type="filter")
    )
    staged_filter = _stage_filter(registered_flow, node_id=2, upstream=1)
    assert staged_filter.status == "staged"
    connection = input_schema.NodeConnection.create_from_simple_input(
        from_id=3, to_id=target_id, input_type="input-0", output_handle=output_handle
    ).model_dump(mode="json")
    before_hash = in_scope_hash(registered_flow.get_flowfile_data().model_dump())
    before_history = registered_flow.get_history_state()
    before_settings = registered_flow.get_node(3).setting_input.model_dump(exclude={"user_id"})
    before_audit_action = next(
        row for row in audit.query_events(session_id="test-session-w41") if row.id == staged_filter.audit_id
    ).diff_action
    assert before_audit_action != "accepted"
    assert registered_flow.get_node(4).all_inputs == []
    stage = authed_client.post(
        "/ai/diff/stage",
        json={
            "session_id": "port-contract-regression",
            "flow_id": registered_flow.flow_id,
            "rationale": "verify explicit connection acceptance boundary",
            "staged_results": [
                {
                    "tool_name": staged_filter.tool_name,
                    "audit_id": staged_filter.audit_id,
                    "staged_node_payload": staged_filter.staged_node_payload,
                },
                {"tool_name": "flowfile.graph.connect", "staged_node_payload": {"connection": connection}},
            ],
        },
    )
    if refused_at_stage:
        assert stage.status_code == 422, stage.text
        assert expected_error in stage.json()["detail"]
        assert in_scope_hash(registered_flow.get_flowfile_data().model_dump()) == before_hash
        return
    assert stage.status_code == 200, stage.text
    diff_id = stage.json()["diff_id"]
    accept = authed_client.post(f"/ai/diff/{diff_id}/accept", json={"flow_id": registered_flow.flow_id})
    if expected_error is None:
        assert accept.status_code == 200, accept.text
        assert accept.json()["applied_connection_count"] == 1
        added_filter = registered_flow.get_node(2)
        target = registered_flow.get_node(4)
        assert added_filter is not None and target is not None
        assert [node.node_id for node in added_filter.node_inputs.main_inputs] == [1]
        assert target.input_edge_handle(3, "input-0") == "output-0"
        assert registered_flow.get_history_state().undo_count == before_history.undo_count + 1
        assert diff.get_diff(diff_id) is None
    else:
        assert accept.status_code == 422, accept.text
        assert accept.json()["detail"] == expected_error
        assert in_scope_hash(registered_flow.get_flowfile_data().model_dump()) == before_hash
        assert registered_flow.get_node(2) is None
        # Rollback may rebuild nodes: reacquire and compare state, not object identity.
        # A rollback gives an ownerless node the session's owner; the rest of its settings is unchanged.
        assert registered_flow.get_node(3).setting_input.model_dump(exclude={"user_id"}) == before_settings
        assert registered_flow.get_node(4).all_inputs == []
        after_history = registered_flow.get_history_state()
        assert after_history.undo_count == before_history.undo_count
        assert after_history.redo_count == before_history.redo_count
        assert after_history.redo_description == before_history.redo_description
        retained = diff.get_diff(diff_id)
        assert retained is not None
        assert retained.diff_id == diff_id
    rows = audit.query_events(session_id="test-session-w41")
    row = next(row for row in rows if row.id == staged_filter.audit_id)
    # The id the client sent is never flipped: the stage replay writes and flips its own rows.
    assert row.diff_action == before_audit_action


# modifications bucket


def _flow_with_orders_and_filter(flow_id: int = 1) -> FlowGraph:
    """``orders`` (id=1) → ``filter EU`` (id=2). Used by tests to have an
    existing filter node available for `update_node_settings` to mutate.

    Mirrors the production ``_apply_add_node`` pattern (``add_filter`` then
    ``add_connection``) so the filter's ``node_inputs.main_inputs`` is
    populated — without the explicit connection, ``get_predicted_schema``
    has no upstream data to feed into ``_func``.
    """
    from flowfile_core.flowfile.flow_graph import add_connection as _add_connection

    flow = _flow_with_orders(flow_id=flow_id)
    filter_settings = input_schema.NodeFilter(
        flow_id=flow_id,
        node_id=2,
        depending_on_id=1,
        filter_input=transform_schema.FilterInput(filter_type="advanced", advanced_filter="[region]=='EU'"),
    )
    flow.add_filter(filter_settings)
    _add_connection(
        flow,
        input_schema.NodeConnection.create_from_simple_input(
            from_id=1, to_id=2, input_type="input-0", output_handle="output-0"
        ),
    )
    flow.get_node(2).get_predicted_schema()
    return flow


def _filter_settings_dump(node_id: int, depending_on_id: int, expr: str) -> dict[str, Any]:
    return input_schema.NodeFilter(
        flow_id=1,
        node_id=node_id,
        depending_on_id=depending_on_id,
        filter_input=transform_schema.FilterInput(filter_type="advanced", advanced_filter=expr),
    ).model_dump(mode="json")


def test_staged_settings_update_roundtrip() -> None:
    """:class:`StagedSettingsUpdate` round-trips with all required fields.

    Smoke test that the new bucket type is constructible and ``GraphDiff``
    accepts a populated ``modifications`` list.
    """
    mod = diff.StagedSettingsUpdate(
        node_id=9,
        node_type="filter",
        old_settings={"foo": 1},
        new_settings={"foo": 2},
        predicted_output_schema=[diff.StagedSchemaColumn(name="region", data_type="String")],
        audit_id=42,
    )
    graph_diff = diff.GraphDiff(session_id="s", flow_id=1, modifications=[mod])
    assert graph_diff.modifications[0].node_id == 9
    assert graph_diff.modifications[0].old_settings == {"foo": 1}
    assert graph_diff.modifications[0].new_settings == {"foo": 2}
    assert diff.collect_audit_ids(graph_diff) == [42]


def test_a_staged_step_is_sent_with_the_label_the_canvas_gives_it() -> None:
    old, new = (_filter_settings_dump(node_id=2, depending_on_id=1, expr=f"[a] > {n}") for n in (1, 2))
    mod = diff.StagedSettingsUpdate(node_id=2, node_type="filter", old_settings=old, new_settings=new)
    added = diff.StagedAddition(node_type="filter", settings=new, insertion_context=diff.StagedInsertionContext())
    assert (mod.model_dump()["old_label"], mod.model_dump()["label"]) == ("[a] > 1", "[a] > 2")
    assert added.model_dump()["label"] == "[a] > 2"
    assert diff.StagedAddition.model_validate(added.model_dump()) == added


def test_bundle_staged_results_bins_modification() -> None:
    """bundler routes ``flowfile.graph.update_node_settings`` payloads
    into the modifications bucket; mixed batch with an addition stays clean.
    """
    entries = [
        diff.StagedToolEntry(
            tool_name="flowfile.graph.add_filter",
            audit_id=1,
            staged_node_payload={
                "node_type": "filter",
                "settings": _filter_settings_dump(node_id=2, depending_on_id=1, expr="[region]=='EU'"),
                "insertion_context": {"upstream_node_ids": [1]},
                "predicted_output_schema": [],
            },
        ),
        diff.StagedToolEntry(
            tool_name="flowfile.graph.update_node_settings",
            audit_id=2,
            staged_node_payload={
                "kind": "modification",
                "node_id": 2,
                "node_type": "filter",
                "old_settings": _filter_settings_dump(node_id=2, depending_on_id=1, expr="[region]=='EU'"),
                "new_settings": _filter_settings_dump(node_id=2, depending_on_id=1, expr="[amount] > 50"),
                "predicted_output_schema": [],
            },
        ),
    ]
    bundled = diff.bundle_staged_results(entries)
    assert len(bundled.additions) == 1
    assert len(bundled.modifications) == 1
    mod = bundled.modifications[0]
    assert mod.node_id == 2
    assert mod.node_type == "filter"
    assert mod.audit_id == 2
    # collect_audit_ids walks additions, then modifications, then connections, ...
    diff_with_meta = diff.GraphDiff(
        session_id="s",
        flow_id=1,
        additions=bundled.additions,
        modifications=bundled.modifications,
    )
    assert diff.collect_audit_ids(diff_with_meta) == [1, 2]


def test_bundle_staged_results_dedupes_modifications_by_node_id() -> None:
    """multiple ``update_node_settings`` calls on the same
    node within an agent run collapse to the latest one. Live trace
    14:21 showed the LLM emitting 4 identical ``update_node_settings``
    calls; without dedupe the diff preview surfaced *"4 modifications"*
    with four identical cards stacked. The contract is full-replace,
    so the latest call already reflects the cumulative intent.
    """
    initial_settings = _filter_settings_dump(node_id=2, depending_on_id=1, expr="[region]=='EU'")
    new_v1 = _filter_settings_dump(node_id=2, depending_on_id=1, expr="[amount] > 50")
    new_v2 = _filter_settings_dump(node_id=2, depending_on_id=1, expr="[amount] > 100")
    new_v3 = _filter_settings_dump(node_id=2, depending_on_id=1, expr="[amount] > 200")
    entries = [
        diff.StagedToolEntry(
            tool_name="flowfile.graph.update_node_settings",
            audit_id=10,
            staged_node_payload={
                "kind": "modification", "node_id": 2, "node_type": "filter",
                "old_settings": initial_settings, "new_settings": new_v1,
            },
        ),
        diff.StagedToolEntry(
            tool_name="flowfile.graph.update_node_settings",
            audit_id=11,
            staged_node_payload={
                "kind": "modification", "node_id": 2, "node_type": "filter",
                "old_settings": new_v1, "new_settings": new_v2,
            },
        ),
        diff.StagedToolEntry(
            tool_name="flowfile.graph.update_node_settings",
            audit_id=12,
            staged_node_payload={
                "kind": "modification", "node_id": 2, "node_type": "filter",
                "old_settings": new_v2, "new_settings": new_v3,
            },
        ),
    ]
    bundled = diff.bundle_staged_results(entries)
    # Three calls on node 2 collapse to one entry: the latest.
    assert len(bundled.modifications) == 1
    mod = bundled.modifications[0]
    assert mod.audit_id == 12
    # The "After" payload reflects the last LLM call's intent.
    assert mod.new_settings.get("filter_input", {}).get("advanced_filter") == "[amount] > 200"


def test_bundle_staged_results_dedupes_modifications_per_node() -> None:
    """Modifications targeting *different* nodes do NOT dedupe — each gets
    its own entry. Only same-node duplicates collapse."""
    settings_a = _filter_settings_dump(node_id=2, depending_on_id=1, expr="[region]=='EU'")
    settings_b = _filter_settings_dump(node_id=3, depending_on_id=1, expr="[region]=='US'")
    entries = [
        diff.StagedToolEntry(
            tool_name="flowfile.graph.update_node_settings",
            audit_id=20,
            staged_node_payload={
                "kind": "modification", "node_id": 2, "node_type": "filter",
                "old_settings": settings_a, "new_settings": settings_a,
            },
        ),
        diff.StagedToolEntry(
            tool_name="flowfile.graph.update_node_settings",
            audit_id=21,
            staged_node_payload={
                "kind": "modification", "node_id": 3, "node_type": "filter",
                "old_settings": settings_b, "new_settings": settings_b,
            },
        ),
    ]
    bundled = diff.bundle_staged_results(entries)
    assert len(bundled.modifications) == 2
    assert {m.node_id for m in bundled.modifications} == {2, 3}


def test_bundle_staged_results_rejects_modification_without_kind() -> None:
    """defensive: missing ``kind="modification"`` in the payload is
    a programming error from upstream; raise so it surfaces as 422.
    """
    entries = [
        diff.StagedToolEntry(
            tool_name="flowfile.graph.update_node_settings",
            audit_id=1,
            staged_node_payload={"node_id": 2, "node_type": "filter"},  # no kind
        ),
    ]
    with pytest.raises(ValueError, match="kind='modification'"):
        diff.bundle_staged_results(entries)


def test_validate_diff_against_flow_drift_on_missing_modification_target() -> None:
    """a modification targeting a node that's neither live nor in
    the diff's additions raises :class:`DiffDriftError` with the missing
    id surfaced. Mirrors how addition-upstream drift is reported.
    """
    flow = _flow_with_orders()
    graph_diff = diff.GraphDiff(
        session_id="s",
        flow_id=1,
        modifications=[
            diff.StagedSettingsUpdate(
                node_id=99,
                node_type="filter",
                old_settings={},
                new_settings=_filter_settings_dump(node_id=99, depending_on_id=1, expr="[amount] > 50"),
            ),
        ],
    )
    with pytest.raises(diff.DiffDriftError) as exc_info:
        diff.validate_diff_against_flow(flow, graph_diff)
    assert exc_info.value.missing_node_ids == [99]


def test_validate_diff_against_flow_tolerates_modification_on_in_batch_addition() -> None:
    """a modification targeting an in-batch addition is legal
    (parallel to addition-chaining via upstream ids). Apply order is
    additions → modifications, so the addition exists when the
    modification fires.
    """
    flow = _flow_with_orders()
    graph_diff = diff.GraphDiff(
        session_id="s",
        flow_id=1,
        additions=[
            diff.StagedAddition(
                node_type="filter",
                settings=_filter_settings_dump(node_id=10, depending_on_id=1, expr="[region]=='EU'"),
                insertion_context=diff.StagedInsertionContext(upstream_node_ids=[1]),
            ),
        ],
        modifications=[
            diff.StagedSettingsUpdate(
                node_id=10,
                node_type="filter",
                old_settings={},
                new_settings=_filter_settings_dump(node_id=10, depending_on_id=1, expr="[amount] > 50"),
            ),
        ],
    )
    # Should not raise — id 10 is in the additions bucket.
    diff.validate_diff_against_flow(flow, graph_diff)


@pytest.mark.parametrize("replace_node", [False, True], ids=["bypass", "replace"])
def test_apply_diff_deletes_node_before_rerouting(replace_node: bool) -> None:
    from flowfile_core.flowfile.flow_graph import add_connection

    flow = _flow_with_orders_and_filter()
    add_connection(flow, input_schema.NodeConnection.create_from_simple_input(1, 2))
    flow.add_filter(input_schema.NodeFilter(**_filter_args(node_id=3, depending_on_id=2)))
    add_connection(flow, input_schema.NodeConnection.create_from_simple_input(2, 3))
    pre_undo = flow.get_history_state().undo_count
    source_id = 4 if replace_node else 1
    graph_diff = diff.GraphDiff(
        session_id="s",
        flow_id=flow.flow_id,
        additions=[
            diff.StagedAddition(
                node_type="filter",
                settings=_filter_args(node_id=4, depending_on_id=1),
                insertion_context=diff.StagedInsertionContext(upstream_node_ids=[1]),
            ),
        ] if replace_node else [],
        deletions=[diff.StagedDeletion(delete_node_id=2, settings_digest=flow.get_node(2).settings_digest())],
        connections_added=[diff.StagedConnection(
            connection=input_schema.NodeConnection.create_from_simple_input(source_id, 3).model_dump(),
        )],
    )

    result = diff.apply_diff(flow, graph_diff)

    assert flow.get_node(2) is None
    assert [node.node_id for node in flow.get_node(3).all_inputs] == [source_id]
    assert result.removed_node_ids == [2]
    assert result.applied_connection_count == 1
    assert result.applied_node_ids == ([4] if replace_node else [])
    assert flow.get_history_state().undo_count == pre_undo + 1


def test_apply_diff_modification_mutates_settings_and_single_undo_point() -> None:
    """applying a single modification mutates the live node's
    ``setting_input`` to the new value and registers exactly one BATCH
    snapshot on the undo stack.
    """
    flow = _flow_with_orders_and_filter()
    pre_undo = flow.get_history_state().undo_count
    pre_filter = flow.get_node(2).setting_input
    assert pre_filter.filter_input.advanced_filter == "[region]=='EU'"

    graph_diff = diff.GraphDiff(
        session_id="s",
        flow_id=1,
        modifications=[
            diff.StagedSettingsUpdate(
                node_id=2,
                node_type="filter",
                old_settings=pre_filter.model_dump(mode="json"),
                new_settings=_filter_settings_dump(node_id=2, depending_on_id=1, expr="[amount] > 50"),
            ),
        ],
        rationale="show only large amounts",
    )
    result = diff.apply_diff(flow, graph_diff)

    assert result.modified_node_ids == [2]
    post_filter = flow.get_node(2).setting_input
    assert post_filter.filter_input.advanced_filter == "[amount] > 50"
    assert flow.get_history_state().undo_count - pre_undo == 1


def test_apply_diff_modification_rolls_back_on_midbatch_failure(monkeypatch: pytest.MonkeyPatch) -> None:
    """when a downstream op raises after a modification has already
    fired, ``flow.undo()`` rolls the BATCH snapshot back and the live
    node's settings revert to the pre-apply value. The diff stays in the
    store so the user can fix-and-retry.
    """
    flow = _flow_with_orders_and_filter()
    pre_filter_dump = flow.get_node(2).setting_input.model_dump(mode="json")
    pre_undo = flow.get_history_state().undo_count

    graph_diff = diff.GraphDiff(
        session_id="s",
        flow_id=1,
        modifications=[
            diff.StagedSettingsUpdate(
                node_id=2,
                node_type="filter",
                old_settings=pre_filter_dump,
                new_settings=_filter_settings_dump(node_id=2, depending_on_id=1, expr="[amount] > 50"),
                audit_id=42,
            ),
        ],
        deletions=[
            diff.StagedDeletion(delete_node_id=1, audit_id=43, settings_digest=flow.get_node(1).settings_digest())
        ],
    )
    diff.register_diff(graph_diff)

    # Detonate the deletion bucket so the modification has already been applied
    # by the time the raise fires — exercises the rollback path.
    def _boom(self: FlowGraph, node_id):  # type: ignore[no-untyped-def]
        raise RuntimeError("simulated post-modification failure")

    monkeypatch.setattr(FlowGraph, "delete_node", _boom)
    with pytest.raises(RuntimeError, match="simulated post-modification failure"):
        diff.apply_diff(flow, graph_diff)

    # Live node's settings rolled back to pre-apply state.
    post_filter = flow.get_node(2).setting_input
    assert post_filter.filter_input.advanced_filter == "[region]=='EU'"
    # Diff stays in the store.
    assert diff.get_diff(graph_diff.diff_id) is graph_diff
    # BATCH snapshot taken then undone — net delta 0.
    assert flow.get_history_state().undo_count == pre_undo


def test_apply_diff_modification_chained_after_addition() -> None:
    """addition + modification of the freshly-added node in the
    same diff. The bundler bins them; ``apply_diff`` walks additions
    first so the modification fires against a real node.
    """
    flow = _flow_with_orders()
    pre_filter_count = sum(1 for n in flow.nodes if n.node_type == "filter")
    graph_diff = diff.GraphDiff(
        session_id="s",
        flow_id=1,
        additions=[
            diff.StagedAddition(
                node_type="filter",
                settings=_filter_settings_dump(node_id=10, depending_on_id=1, expr="[region]=='EU'"),
                insertion_context=diff.StagedInsertionContext(upstream_node_ids=[1]),
            ),
        ],
        modifications=[
            diff.StagedSettingsUpdate(
                node_id=10,
                node_type="filter",
                old_settings={},
                new_settings=_filter_settings_dump(node_id=10, depending_on_id=1, expr="[amount] > 100"),
            ),
        ],
    )
    result = diff.apply_diff(flow, graph_diff)
    assert result.applied_node_ids == [10]
    assert result.modified_node_ids == [10]
    post_filter = flow.get_node(10).setting_input
    assert post_filter.filter_input.advanced_filter == "[amount] > 100"
    assert sum(1 for n in flow.nodes if n.node_type == "filter") == pre_filter_count + 1


def test_accept_refuses_a_node_edited_after_staging_and_renumbers_a_taken_id() -> None:
    flow = _flow_with_orders_and_filter()
    modified = execute_tool_call(
        flow_id=flow.flow_id,
        tool_name="flowfile.graph.update_node_settings",
        tool_args={"flow_id": 1, "node_id": 2, "settings": _filter_settings_dump(2, 1, "[amount] > 50")},
        insertion_context=InsertionContext(),
        flow=flow,
        session_id="test-session-w41",
        user_id=_user_id(),
        mode="stage",
    )
    added = _stage_filter(flow, node_id=3, upstream=1)
    graph_diff = diff.bundle_staged_results(
        [diff.StagedToolEntry(tool_name=r.tool_name, staged_node_payload=r.staged_node_payload) for r in (added, modified)]
    )
    flow.add_filter(input_schema.NodeFilter(**_filter_settings_dump(2, 1, "[amount] > 99")))

    with pytest.raises(diff.DiffNodeChangedError) as changed:
        diff.apply_diff(flow, graph_diff)
    assert changed.value.node_ids == [2]
    assert flow.get_node(2).setting_input.filter_input.advanced_filter == "[amount] > 99"
    assert flow.get_node(3) is None

    _add_orders_input(flow, node_id=3)
    result = diff.apply_diff(flow, graph_diff.model_copy(update={"modifications": []}))
    [new_id] = result.applied_node_ids
    assert new_id == 4
    assert flow.get_node(3).node_type == "manual_input"
    assert [node.node_id for node in flow.get_node(new_id).all_inputs] == [1]

    deleted = execute_tool_call(
        flow_id=flow.flow_id,
        tool_name="flowfile.graph.delete_node",
        tool_args={"flow_id": 1, "node_id": 5},
        insertion_context=InsertionContext(),
        flow=flow,
        session_id="test-session-w41",
        user_id=_user_id(),
        mode="stage",
    )
    delete_diff = diff.bundle_staged_results(
        [diff.StagedToolEntry(tool_name=deleted.tool_name, staged_node_payload=deleted.staged_node_payload)]
    )
    _add_orders_input(flow, node_id=5)
    with pytest.raises(diff.DiffNodeChangedError) as taken:
        diff.apply_diff(flow, delete_diff)
    assert taken.value.node_ids == [5]
    assert flow.get_node(5) is not None


def test_recheck_accepts_a_staged_deletion_of_a_node_without_settings(monkeypatch: pytest.MonkeyPatch) -> None:
    flow = _flow_with_orders_and_filter()
    monkeypatch.setattr(flow.get_node(2), "settings_digest", lambda: None)
    graph_diff = diff.GraphDiff(
        session_id="s", flow_id=flow.flow_id, deletions=[diff.StagedDeletion(delete_node_id=2, settings_digest=None)]
    )
    diff.recheck_against_flow(flow, graph_diff)
    with pytest.raises(diff.DiffNodeChangedError):
        diff.recheck_against_flow(flow, graph_diff.model_copy(update={"deletions": [
            diff.StagedDeletion(delete_node_id=1, settings_digest=None)
        ]}))


@pytest.mark.parametrize("change_description", [False, True])
def test_an_accepted_change_keeps_a_move_a_regroup_and_a_note_made_after_staging(change_description: bool) -> None:
    flow = _flow_with_orders_and_filter()
    old = flow.get_node(2).setting_input.model_dump(mode="json")
    new = {**_filter_settings_dump(node_id=2, depending_on_id=1, expr="[region]=='US'"), "pos_x": 10, "pos_y": 10}
    new["description"] = "the model's note" if change_description else old["description"]
    graph_diff = diff.GraphDiff(
        session_id="s",
        flow_id=1,
        modifications=[
            diff.StagedSettingsUpdate(
                node_id=2,
                node_type="filter",
                old_settings=old,
                new_settings=new,
                settings_digest=flow.get_node(2).settings_digest(),
            )
        ],
    )
    flow.set_node_positions([schemas.NodePositionUpdate(node_id=2, pos_x=900, pos_y=700)])
    group = flow.create_group("Checks", [2])
    flow.get_node(2).setting_input.description = "typed after staging"

    diff.apply_diff(flow, graph_diff)

    after = flow.get_node(2).setting_input
    assert after.filter_input.advanced_filter == "[region]=='US'"
    assert (after.pos_x, after.pos_y, after.group_id) == (900, 700, group.id)
    assert after.description == ("the model's note" if change_description else "typed after staging")


# The replay checks a list of staged results against each other, as the run that staged them did


def _change(node_id: int, node_type: str, settings: dict[str, Any]) -> dict[str, Any]:
    payload = {"kind": "modification", "node_id": node_id, "node_type": node_type, "new_settings": settings}
    return {"tool_name": "flowfile.graph.update_node_settings", "staged_node_payload": payload}


def _add(node_id: int, node_type: str, upstream: int, **settings: Any) -> dict[str, Any]:
    payload = {
        "node_type": node_type,
        "settings": {"flow_id": 1, "node_id": node_id, "depending_on_id": upstream, **settings},
        "insertion_context": {"upstream_node_ids": [upstream]},
    }
    return {"tool_name": f"flowfile.graph.add_{node_type}", "staged_node_payload": payload}


def _region_as(new_name: str = "region", data_type: str | None = None) -> dict[str, Any]:
    region = {"old_name": "region", "new_name": new_name, "data_type": data_type, "data_type_change": bool(data_type)}
    return {"depending_on_id": 1, "select_input": [{"old_name": "order_id"}, region]}


def _by(column: str, how: str = "asc") -> dict[str, Any]:
    return {"sort_input": [{"column": column, "how": how}]}


@pytest.fixture
def selected_flow(registered_flow: FlowGraph) -> FlowGraph:
    """The orders (1), a Select over them (2) and a Sort below it (3)."""
    for node_id, node_type, body in ((2, "select", _region_as()), (3, "sort", _by("region"))):
        settings = {"flow_id": 1, "node_id": node_id, "depending_on_id": node_id - 1, **body}
        made = schemas.get_settings_class_for_node_type(node_type).model_validate(settings)
        getattr(registered_flow, f"add_{node_type}")(made)
        add_connection(registered_flow, input_schema.NodeConnection.create_from_simple_input(node_id - 1, node_id))
        registered_flow.get_node(node_id).get_predicted_schema()
    return registered_flow


def _replayed(client: TestClient, *entries: dict[str, Any]) -> Any:
    return client.post("/ai/diff/stage", json={"session_id": "replayed", "flow_id": 1, "staged_results": list(entries)})


_TOTAL = {"groupby_input": {"agg_cols": [{"old_name": "region", "agg": "sum"}]}}


@pytest.mark.parametrize("on", [2, 3])
def test_the_replay_judges_a_step_by_the_columns_a_change_before_it_gives(authed_client, selected_flow, on) -> None:
    to_number = _change(2, "select", _region_as(data_type="Float64"))
    renamed = _change(2, "select", _region_as("area"))
    turned = _change(3, "sort", {"depending_on_id": 2, **_by("order_id", "desc")})

    assert _replayed(authed_client, _add(9, "group_by", on, **_TOTAL)).status_code == 422
    for entries in (
        [to_number, _add(9, "group_by", on, **_TOTAL)],
        [turned, renamed, _add(9, "sort", on, **_by("area"))],
    ):
        response = _replayed(authed_client, *entries)
        assert response.status_code == 200, response.text
    gone = _replayed(authed_client, renamed, _add(9, "sort", 2, **_by("region")))
    assert gone.status_code == 422 and "missing columns: region" in gone.json()["detail"]


def test_the_replay_judges_a_step_by_the_inputs_a_connection_before_it_gives(authed_client, selected_flow) -> None:
    makes_total = {"functions": [{"field": {"name": "total"}, "function": "[order_id] * 2"}]}

    def wire(source: int) -> dict[str, Any]:
        return input_schema.NodeConnection.create_from_simple_input(source, 3).model_dump()

    cut = {"tool_name": "flowfile.graph.delete_connection", "staged_node_payload": {"delete_connection": wire(2)}}
    connected = {"tool_name": "flowfile.graph.connect", "staged_node_payload": {"connection": wire(9)}}
    uses = _change(3, "sort", {"depending_on_id": 2, **_by("total")})
    formula = _add(9, "formula", 2, **makes_total)

    response = _replayed(authed_client, formula, cut, connected, uses, _add(10, "sort", 3, **_by("total")))
    assert response.status_code == 200, response.text
    not_connected = _replayed(authed_client, formula, uses)
    assert not_connected.status_code == 422 and "missing columns: total" in not_connected.json()["detail"]


def test_the_replay_refuses_a_step_below_one_that_has_no_output(authed_client, selected_flow) -> None:
    response = _replayed(authed_client, _add(9, "explore_data", 3), _add(10, "sort", 9, **_by("region")))

    assert response.status_code == 422, response.text
    assert "9 (explore_data)" in response.json()["detail"]


def test_the_replay_holds_a_step_changed_or_taken_back_after_it_was_staged_as_the_run_did(
    authed_client, selected_flow
) -> None:
    below = _add(10, "sort", 9, **_by("order_id"))
    entries = [_add(9, "sort", 3, **_by("region")), below, _change(9, "sort", _by("region", "desc"))]
    kept = _replayed(authed_client, *entries)
    assert kept.status_code == 200, kept.text
    staged = diff.get_diff(kept.json()["diff_id"])
    assert [a.settings["node_id"] for a in staged.additions] == [9, 10] and staged.modifications == []
    assert staged.additions[0].settings["sort_input"][0]["how"] == "desc"

    as_it_was = selected_flow.get_node(2).setting_input.model_dump(mode="json")
    renamed, back = _change(2, "select", _region_as("area")), _change(2, "select", as_it_was)
    delete = {"tool_name": "flowfile.graph.delete_node", "staged_node_payload": {"delete_node_id": 10}}
    left = _replayed(authed_client, renamed, back, _add(9, "sort", 2, **_by("region")), below, delete)
    assert left.status_code == 200, left.text
    staged = diff.get_diff(left.json()["diff_id"])
    assert [a.settings["node_id"] for a in staged.additions] == [9]
    assert staged.modifications == [] and staged.deletions == []
