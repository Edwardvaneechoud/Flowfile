"""What the AI may do to a node: the change lands on the node the call names, Live applies only what the policy
lets it, and every fixed list of node types stays inside the policy."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from flowfile_core.ai import node_policy
from flowfile_core.ai.diff import DiffRefusedError, GraphDiff, StagedSettingsUpdate, apply_diff
from flowfile_core.ai.tools import InsertionContext, execute_tool_call
from flowfile_core.flowfile.flow_graph import FlowGraph, add_connection
from flowfile_core.schemas import input_schema, schemas, transform_schema

DATA = Path(__file__).resolve().parents[1] / "support_files" / "data"
CALL = {"session_id": "test-node-policy", "user_id": 1}


def _flow() -> FlowGraph:
    settings = schemas.FlowSettings(
        flow_id=1, execution_mode="Performance", execution_location="local", path="/tmp/test_node_policy"
    )
    return FlowGraph(flow_settings=settings, name="node_policy_test")


def _orders(flow: FlowGraph, node_id: int = 1) -> None:
    flow.add_manual_input(
        input_schema.NodeManualInput(
            flow_id=1,
            node_id=node_id,
            raw_data_format=input_schema.RawData(
                columns=[
                    input_schema.MinimalFieldInfo(name="order_id", data_type="Integer"),
                    input_schema.MinimalFieldInfo(name="region", data_type="String"),
                ],
                data=[[1, 2], ["EU", "US"]],
            ),
        )
    )


def _filter_settings(node_id: int, expr: str) -> dict[str, Any]:
    return input_schema.NodeFilter(
        flow_id=1,
        node_id=node_id,
        depending_on_id=1,
        filter_input=transform_schema.FilterInput(filter_type="advanced", advanced_filter=expr),
    ).model_dump(mode="json")


def _add_code_node(flow: FlowGraph, node_id: int) -> None:
    flow.add_polars_code(
        input_schema.NodePolarsCode(
            flow_id=1,
            node_id=node_id,
            depending_on_ids=[1],
            polars_code_input=transform_schema.PolarsCodeInput(polars_code="output_df = input_df"),
        )
    )
    add_connection(flow, input_schema.NodeConnection.create_from_simple_input(1, node_id))


def _read_args(path: str, **extra: Any) -> dict[str, Any]:
    return {"flow_id": 1, "received_file": {"path": path, "file_type": "csv", **extra}}


def test_a_settings_change_changes_the_node_the_call_names() -> None:
    flow = _flow()
    _orders(flow)
    flow.add_filter(input_schema.NodeFilter(**_filter_settings(2, "[region]=='EU'")))
    add_connection(flow, input_schema.NodeConnection.create_from_simple_input(1, 2))
    _add_code_node(flow, 3)

    result = execute_tool_call(
        flow_id=1,
        tool_name="flowfile.graph.update_node_settings",
        tool_args={"flow_id": 1, "node_id": 2, "settings": _filter_settings(3, "[region]=='US'")},
        insertion_context=InsertionContext(),
        flow=flow,
        mode="apply",
        **CALL,
    )
    assert result.status in ("applied", "warned"), result.refusal_detail
    assert flow.get_node(3).node_type == "polars_code"
    assert flow.get_node(2).setting_input.filter_input.advanced_filter == "[region]=='US'"

    stored = GraphDiff(
        session_id=CALL["session_id"],
        flow_id=1,
        modifications=[
            StagedSettingsUpdate(node_id=2, node_type="filter", new_settings=_filter_settings(3, "[region]=='EU'"))
        ],
    )
    with pytest.raises(DiffRefusedError):
        apply_diff(flow, stored)
    assert flow.get_node(3).node_type == "polars_code"


def test_a_live_add_never_lands_on_a_live_node() -> None:
    flow = _flow()
    _orders(flow)
    _add_code_node(flow, 3)

    result = execute_tool_call(
        flow_id=1,
        tool_name="flowfile.graph.add_filter",
        tool_args={**_filter_settings(2, "[region]=='US'"), "node_id": "3"},
        insertion_context=InsertionContext(upstream_node_ids=[1]),
        flow=flow,
        mode="apply",
        **CALL,
    )
    assert result.status == "rejected"
    assert flow.get_node(3).node_type == "polars_code"


@pytest.mark.parametrize("node_type", ["flow_output", "api_response"])
def test_live_stages_an_added_output_others_read(node_type: str) -> None:
    flow = _flow()
    _orders(flow)
    choice = node_policy.live_choice(
        flow, f"flowfile.graph.add_{node_type}", {"flow_id": 1}, InsertionContext(upstream_node_ids=[1])
    )
    assert choice == "stage"


@pytest.mark.parametrize("path", [r"\\fileserver\share\sales.csv", "//fileserver/share/sales.csv"])
def test_live_stages_a_read_of_a_network_share(path: str) -> None:
    choice = node_policy.live_choice(
        _flow(), "flowfile.graph.add_read", _read_args(path), InsertionContext(), words=f"read {path} please"
    )
    assert choice == "stage"


def test_live_applies_a_local_read_only_when_named_or_on_the_canvas() -> None:
    on_canvas, other = str(DATA / "fake_data.csv"), str(DATA / "output_data.csv")
    flow = _flow()
    received = input_schema.ReceivedTable.create_from_path(on_canvas)
    flow.add_read(input_schema.NodeRead(flow_id=1, node_id=1, received_file=received))
    add_read, ctx = "flowfile.graph.add_read", InsertionContext()

    assert node_policy.live_choice(flow, add_read, _read_args(on_canvas), ctx) == "apply"
    assert node_policy.live_choice(flow, add_read, _read_args(other), ctx) == "stage"
    assert node_policy.live_choice(flow, add_read, _read_args(other), ctx, words="join it with the totals") == "stage"
    assert node_policy.live_choice(flow, add_read, _read_args(other), ctx, words=f"join it with {other}") == "apply"
    folder = str(DATA)
    joined = _read_args(folder, name="output_data.csv")
    assert node_policy.live_choice(flow, add_read, joined, ctx, words=f"read from {folder}") == "stage"


def test_fixed_node_lists_stay_inside_the_policy() -> None:
    from flowfile_core.ai.local_model import code_build
    from flowfile_core.ai.tools.registry import SURFACE_PRESETS
    from flowfile_core.assistant.sandbox import ALLOWED_NODE_TYPES

    def added(preset: str) -> set[str]:
        prefix = "flowfile.graph.add_"
        return {name.removeprefix(prefix) for name in SURFACE_PRESETS[preset] if name.startswith(prefix)}

    local_read = {"received_file": {"path": "data/sales.csv"}}
    lists = {"ghost_node": added("ghost_node"), "cmd_k": added("cmd_k"), "sandbox": ALLOWED_NODE_TYPES}
    for name, types in lists.items():
        assert types, name
        outside = sorted(t for t in types if node_policy.decide(t, "add", "staged", local_read) != "propose")
        assert outside == [], name
    stored = {t for t in schemas.NODE_TYPE_TO_SETTINGS_CLASS if node_policy.reads_stored_resource(t)}
    assert sorted(stored - code_build.STORED_RESOURCE_NODE_TYPES) == []


def test_sharepoint_reader_is_staged_and_writer_changes_are_refused() -> None:
    reader = "sharepoint_reader"
    assert node_policy.decide(reader, "add", "staged") == "person"
    assert node_policy.live_choice(_flow(), f"flowfile.graph.add_{reader}", {}, InsertionContext()) == "stage"
    assert node_policy.refused_by_one_call(reader)
    assert node_policy.refused_by_code_build(reader)

    for surface in ("staged", "live", "key"):
        for operation in ("add", "update", "delete"):
            assert node_policy.decide("sharepoint_writer", operation, surface) == "refuse"


@pytest.mark.parametrize("mode", ["electron", "docker"])
def test_only_the_one_call_path_keeps_a_catalog_read_in_every_mode(monkeypatch, mode) -> None:
    monkeypatch.setenv("FLOWFILE_MODE", mode)
    assert not node_policy.refused_by_one_call("catalog_reader", {"source": "local"})
    assert node_policy.refused_by_one_call("catalog_reader", {"source": "hub"})
    assert node_policy.refused_by_one_call("catalog_reader", {"is_user_defined": True})
    for node_type in (
        "apply_model", "database_reader", "cloud_storage_reader", "kafka_source", "google_analytics_reader",
        "rest_api_reader", "external_source", "list_files", "polars_code", "sql_query", "run_flow", "train_model",
        "output", "catalog_writer",
    ):  # fmt: skip
        assert node_policy.refused_by_one_call(node_type), node_type
    for path in ("https://example.com/a.csv", "//share/a.csv", "/data/a.csv"):
        read = {"received_file": {"path": path}}
        assert node_policy.refused_by_one_call("read", read) == node_policy.refused_by_code_build("read", read)
    assert node_policy.refused_by_code_build("catalog_reader") and node_policy.refused_by_paste("catalog_reader")
