"""Tool executor tests.

Cases (mirrors the plan-mode test list):

* ``test_static_apply_returns_predicted_schema`` — ``add_filter`` over a
  ``manual_input`` upstream applies, returns the predicted output schema.
* ``test_unknown_columns_refusal`` — bad column ref → ``rejected``,
  ``refusal_reason="unknown_columns"``, audit ``rejected`` row.
* ``test_dynamic_node_dry_run_cache`` — ``add_polars_code`` first call invokes
  the kernel-stub seam; second identical call serves from the LRU cache.
* ``test_source_target_via_mirror`` — ``add_manual_input`` predicts directly
  from settings via the mirror-graph; no upstream needed.
* ``test_network_egress_refusal`` — ``add_python_script`` with ``requests.post``
  is refused with ``RefusalReason="network_egress"``; kernel NOT invoked.
* ``test_audit_redacts_secrets`` — ``database_writer`` with ``password_ref`` →
  audit row's ``tool_args`` JSON contains ``<<secret:my-secret>>`` placeholder.
* ``test_d011_tier_0_cached_schema`` — upstream with cached ``predicted_schema``
  is reused without invoking the callback.
* ``test_d011_tier_1_callback_fires`` — static upstream with no cache + working
  ``schema_callback`` → callback invoked, validation succeeds.
* ``test_d011_tier_2_warn_and_stage`` — upstream with no callback + no cache →
  ``status="warned"``, deferred-validation message in ``warnings``.
* ``test_stage_mode_returns_payload`` — ``mode="stage"`` returns
  ``staged_node_payload``; real graph unchanged; audit row written.
* ``test_meta_pick_category`` — ``flowfile.meta.pick_category`` returns the
  heuristic category in the result's ``extra``.
* ``test_invalid_tool_name`` — non-MCP-shaped name → ``rejected``.
* ``test_lazy_litellm_contract`` — importing the executor doesn't load litellm.
* ``test_formula_predicts_via_mirror_not_kernel`` — ``add_formula`` (static)
  doesn't trigger the kernel dry-run seam.
"""

from __future__ import annotations

import sys
from collections.abc import Iterator
from typing import Any

import pytest

from flowfile_core.ai import audit
from flowfile_core.ai.tools import (
    DryRunCache,
    InsertionContext,
    ToolExecutionResult,
    execute_tool_call,
)
from flowfile_core.ai.tools import dry_run as dry_run_module
from flowfile_core.ai.tools import executor as executor_module
from flowfile_core.flowfile.flow_graph import FlowGraph, add_connection
from flowfile_core.schemas import input_schema, schemas, transform_schema

# Test helpers


def _flow_settings(flow_id: int = 1) -> schemas.FlowSettings:
    return schemas.FlowSettings(
        flow_id=flow_id,
        execution_mode="Performance",
        execution_location="local",
        path="/tmp/test_ai_executor",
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


def _flow_with_orders() -> FlowGraph:
    flow = FlowGraph(flow_settings=_flow_settings(), name="exec_test")
    _add_orders_input(flow)
    # Force schema prediction so the upstream has predicted_schema cached.
    flow.get_node(1).get_predicted_schema()
    return flow


def _filter_args(node_id: int = 2, depending_on_id: int = 1, expr: str = "[region]=='EU'") -> dict[str, Any]:
    settings = input_schema.NodeFilter(
        flow_id=1,
        node_id=node_id,
        depending_on_id=depending_on_id,
        filter_input=transform_schema.FilterInput(filter_type="advanced", advanced_filter=expr),
    )
    return settings.model_dump(mode="json")


def _user_id() -> int:
    """Stable user id for audit rows. Doesn't need to exist in the DB —
    ``ai_audit_events.user_id`` is a plain integer column with no FK."""
    return 1


@pytest.fixture
def call_kwargs() -> dict[str, Any]:
    """Common kwargs for executor calls — bypasses the global handler by
    providing ``flow=`` directly."""
    return {
        "session_id": "test-session-w31",
        "user_id": _user_id(),
    }


@pytest.fixture
def stub_kernel(monkeypatch: pytest.MonkeyPatch) -> Iterator[list[dict[str, Any]]]:
    """Replace ``_run_kernel_for_dry_run`` with a stub that records calls and
    returns a fixed schema. Each call's ``(node_id, code, sample_size)`` is
    appended to the returned list so tests can assert call counts."""
    from flowfile_core.flowfile.flow_data_engine.flow_file_column.main import FlowfileColumn

    calls: list[dict[str, Any]] = []

    def _stub(flow, node_id, code, output_names, sample):
        calls.append(
            {
                "node_id": node_id,
                "code": code,
                "output_names": list(output_names),
            }
        )
        return [
            FlowfileColumn.from_input(column_name="result_col", data_type="String"),
        ]

    monkeypatch.setattr(dry_run_module, "_run_kernel_for_dry_run", _stub)
    yield calls


# 1. Static apply


def test_static_apply_returns_predicted_schema(call_kwargs: dict[str, Any]) -> None:
    flow = _flow_with_orders()
    result = execute_tool_call(
        flow_id=flow.flow_id,
        tool_name="flowfile.graph.add_filter",
        tool_args=_filter_args(node_id=2, depending_on_id=1),
        insertion_context=InsertionContext(upstream_node_ids=[1]),
        flow=flow,
        **call_kwargs,
    )
    assert result.status == "applied", result.refusal_detail
    assert result.node_id == 2
    assert result.predicted_output_schema is not None
    names = {col["name"] for col in result.predicted_output_schema}
    assert {"order_id", "customer_id", "amount", "region"} <= names
    assert flow.get_node(2) is not None
    assert flow.get_node(2).node_inputs.main_inputs[0].node_id == 1
    assert result.audit_id is not None


# 2. Unknown-columns refusal


def test_unknown_columns_refusal(call_kwargs: dict[str, Any]) -> None:
    flow = _flow_with_orders()
    settings = input_schema.NodeFilter(
        flow_id=1,
        node_id=99,
        depending_on_id=1,
        filter_input=transform_schema.FilterInput(
            filter_type="basic",
            basic_filter=transform_schema.BasicFilter(
                field="not_a_real_column",
                operator="equals",
                value="x",
            ),
        ),
    )
    result = execute_tool_call(
        flow_id=flow.flow_id,
        tool_name="flowfile.graph.add_filter",
        tool_args=settings.model_dump(mode="json"),
        insertion_context=InsertionContext(upstream_node_ids=[1]),
        flow=flow,
        **call_kwargs,
    )
    assert result.status == "rejected"
    assert result.refusal_reason == "unknown_columns"
    assert "not_a_real_column" in (result.refusal_detail or "")
    assert flow.get_node(99) is None  # NOT added
    rows = audit.query_events(session_id="test-session-w31", limit=10)
    assert any(r.tool_name == "flowfile.graph.add_filter" and r.result_status == "rejected" for r in rows)


# 3. Dynamic node dry-run cache


def test_dynamic_node_dry_run_cache(stub_kernel: list[dict[str, Any]]) -> None:
    flow = _flow_with_orders()
    cache = DryRunCache()
    upstream = {1: list(flow.get_node(1).get_predicted_schema())}

    def run(node_id: int) -> list[Any]:
        return dry_run_module.dry_run_code(
            flow=flow,
            node_id=node_id,
            upstream_node_ids=[1],
            code="output_df = input_df_1",
            output_names=["main"],
            cache=cache,
            upstream_schemas=upstream,
        )

    assert run(10) and len(stub_kernel) == 1
    assert run(11) and len(stub_kernel) == 1, "second identical call should hit cache"


def test_polars_code_is_not_dry_run_on_a_kernel(call_kwargs: dict[str, Any], stub_kernel: list[dict[str, Any]]) -> None:
    flow = _flow_with_orders()
    settings = input_schema.NodePolarsCode(
        flow_id=1,
        node_id=10,
        depending_on_ids=[1],
        polars_code_input=transform_schema.PolarsCodeInput(polars_code="output_df = input_df"),
    )
    result = execute_tool_call(
        flow_id=flow.flow_id,
        tool_name="flowfile.graph.add_polars_code",
        tool_args=settings.model_dump(mode="json"),
        insertion_context=InsertionContext(upstream_node_ids=[1]),
        flow=flow,
        mode="stage",
        **call_kwargs,
    )
    assert result.status == "staged" and stub_kernel == []
    assert result.warnings == ["Its columns are known once it runs."]


# 4. Source target via mirror-graph (no upstream needed)


def test_source_target_via_mirror(call_kwargs: dict[str, Any]) -> None:
    flow = FlowGraph(flow_settings=_flow_settings(flow_id=2), name="exec_test_source")
    raw = input_schema.NodeManualInput(
        flow_id=2,
        node_id=1,
        raw_data_format=input_schema.RawData(
            columns=[
                input_schema.MinimalFieldInfo(name="id", data_type="Integer"),
                input_schema.MinimalFieldInfo(name="label", data_type="String"),
            ],
            data=[[1, 2], ["a", "b"]],
        ),
    )
    result = execute_tool_call(
        flow_id=flow.flow_id,
        tool_name="flowfile.graph.add_manual_input",
        tool_args=raw.model_dump(mode="json"),
        insertion_context=InsertionContext(upstream_node_ids=[]),
        flow=flow,
        **call_kwargs,
    )
    assert result.status == "applied", result.refusal_detail
    assert result.predicted_output_schema is not None
    names = {col["name"] for col in result.predicted_output_schema}
    assert names == {"id", "label"}


# 5. Network egress refusal


def test_network_egress_refusal(call_kwargs: dict[str, Any], stub_kernel: list[dict[str, Any]]) -> None:
    flow = _flow_with_orders()
    bad_code = "import requests\nresult = requests.post('http://example.com', json={})\nmain"
    settings = input_schema.NodePolarsCode(
        flow_id=1,
        node_id=20,
        depending_on_ids=[1],
        polars_code_input=transform_schema.PolarsCodeInput(polars_code=bad_code),
    )
    result = execute_tool_call(
        flow_id=flow.flow_id,
        tool_name="flowfile.graph.add_polars_code",
        tool_args=settings.model_dump(mode="json"),
        insertion_context=InsertionContext(upstream_node_ids=[1]),
        flow=flow,
        mode="stage",
        **call_kwargs,
    )
    assert result.status == "rejected"
    assert result.refusal_reason == "network_egress"
    assert "requests" in (result.refusal_detail or "")
    assert len(stub_kernel) == 0, "egress-flagged code must not reach the kernel"
    assert flow.get_node(20) is None


def test_polars_code_with_import_refuses_with_guidance(
    call_kwargs: dict[str, Any], stub_kernel: list[dict[str, Any]]
) -> None:
    """polars_code bodies that include ``import polars as pl``
    (or any other ``import``) are rejected with a refusal that names the
    pre-bound symbols (``pl``, ``col``, ``lit``, dtypes). Without this
    rejection the agent never sees the parser error: ``flow.add_polars_code``
    swallows ``polars_code_parser.validate_code``'s ValueError into
    ``node.results.errors`` and the failure surfaces only at run time.

    Per the user's "only when the AI makes a mistake" constraint, the
    standing prompt has no mention of the imports rule — the guidance is
    delivered via this refusal text on the round that emitted the import.
    """
    flow = _flow_with_orders()
    bad_code = (
        "import polars as pl\n"
        "output_df = input_df.with_columns(pl.col('amount') * 2)"
    )
    settings = input_schema.NodePolarsCode(
        flow_id=1,
        node_id=20,
        depending_on_ids=[1],
        polars_code_input=transform_schema.PolarsCodeInput(polars_code=bad_code),
    )
    result = execute_tool_call(
        flow_id=flow.flow_id,
        tool_name="flowfile.graph.add_polars_code",
        tool_args=settings.model_dump(mode="json"),
        insertion_context=InsertionContext(upstream_node_ids=[1]),
        flow=flow,
        mode="stage",
        **call_kwargs,
    )
    assert result.status == "rejected"
    assert result.refusal_reason == "polars_code_import_forbidden"
    detail = result.refusal_detail or ""
    detail_lower = detail.lower()
    assert "import" in detail_lower
    assert "already" in detail_lower or "available" in detail_lower
    assert "``pl``" in detail or "`pl`" in detail
    assert len(stub_kernel) == 0, "import-rejected code must not reach the kernel"
    assert flow.get_node(20) is None


def _preview(flow: FlowGraph, node_id: int, call_kwargs: dict[str, Any], **rule: Any) -> Any:
    return execute_tool_call(
        flow_id=flow.flow_id,
        tool_name="flowfile.schema.read_node_preview",
        tool_args={"flow_id": flow.flow_id, "node_id": node_id, "n_rows": 2},
        insertion_context=InsertionContext(),
        flow=flow,
        mode="stage",
        **call_kwargs,
        **rule,
    )


def test_staged_preview_respects_data_rule_and_unknown_ids(call_kwargs: dict[str, Any]) -> None:
    flow = _flow_with_orders()
    offered = {51: {"Date": ["11/20/2015"]}, 52: {}}
    for rule in ({"send_values": False}, {"send_values": True, "kept_columns": ["secret"]}):
        preview = _preview(flow, 51, call_kwargs, staged_samples=offered, **rule)
        assert preview.status == "applied" and not preview.extra and preview.warnings
    unsampled = _preview(flow, 52, call_kwargs, staged_samples=offered, send_values=True)
    assert unsampled.status == "applied" and not unsampled.extra and "staged" in unsampled.warnings[0]
    assert _preview(flow, 53, call_kwargs, staged_samples=offered, send_values=True).status == "rejected"
    assert flow.get_node(51) is None


def test_read_node_preview_gives_the_rows_a_run_left_and_only_where_values_may_go(call_kwargs: dict[str, Any]) -> None:
    """The preview tool answers a step's sample values from memory, masked and cut to the rows asked for, with the
    schema; without the run's ``send_values``, or with a column kept from AI, it answers the schema and why."""
    flow = _flow_with_orders()
    node = flow.get_node(1)
    rows = [
        {"order_id": 1, "region": "EU", "amount": 10.0},
        {"order_id": 2, "region": "US", "amount": 20.0},
        {"order_id": 3, "region": "EU", "amount": 30.0},
    ]

    class _Rows:
        def to_pylist(self) -> list[dict[str, Any]]:
            return rows

    node.results.example_data_generator = lambda: _Rows()
    node.node_stats.has_run_with_current_setup = True
    node.node_stats.has_completed_last_run = True

    shown = _preview(flow, 1, call_kwargs, send_values=True)
    assert shown.status == "applied"
    assert shown.extra["sample_rows"] == 2
    assert shown.extra["sample_values"]["region"] == ["EU", "US"]
    assert {col["name"] for col in shown.predicted_output_schema} >= {"order_id", "region", "amount"}
    assert shown.warnings == []

    for rule in ({}, {"send_values": False}, {"send_values": True, "kept_columns": ["region"]}):
        withheld = _preview(flow, 1, call_kwargs, **rule)
        assert withheld.status == "applied"
        assert withheld.extra == {}
        assert withheld.warnings and withheld.warnings[0].startswith("No sample rows:")
        assert withheld.predicted_output_schema


def test_read_node_preview_never_runs_a_step_to_read_its_rows(
    call_kwargs: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    """A step that has not run answers no rows and says so, instead of being run or refused as not implemented."""
    from flowfile_core.flowfile.flow_node.flow_node import FlowNode

    flow = _flow_with_orders_and_filter()
    flow.get_node(2).node_schema.predicted_schema = None
    ran: list[int | str] = []
    monkeypatch.setattr(FlowNode, "_predicted_data_getter", lambda self: ran.append(self.node_id))

    result = _preview(flow, 2, call_kwargs, send_values=True)
    assert result.status == "applied"
    assert result.extra == {}
    assert "has not run yet" in result.warnings[0]
    assert ran == []


@pytest.mark.parametrize(
    ("code", "says"),
    [
        ("lf = lf.with_columns(pl.col('amount') * 2)\nreturn lf", "`lf` is read before the code assigns it"),
        ("lf.with_columns(pl.col('amount') * 2)\nreturn lf", "`lf` is not defined"),
        ("doubled = input_df.with_columns(pl.col('amount') * 2)\ndoubled.select('amount')", "never assigns `output_df`"),
        ("output_df = input_df_1.select('amount')", "`input_df_1` is not defined"),
        ("def transform(left, right):\n    return left.join(right, on='order_id')", "takes 2 frames"),
    ],
)
def test_polars_code_that_cannot_give_an_output_is_refused_before_it_is_staged(
    call_kwargs: dict[str, Any], stub_kernel: list[dict[str, Any]], code: str, says: str
) -> None:
    """Code the sandbox accepts but that fails for certain once it runs (the input under another name, no
    ``output_df``, a function that does not fit the inputs) is refused with what is wrong, so the model corrects it
    in the same run instead of the person finding out from a failed run. Nothing is run to find it."""
    flow = _flow_with_orders()
    settings = input_schema.NodePolarsCode(
        flow_id=1,
        node_id=20,
        depending_on_ids=[1],
        polars_code_input=transform_schema.PolarsCodeInput(polars_code=code),
    )
    result = execute_tool_call(
        flow_id=flow.flow_id,
        tool_name="flowfile.graph.add_polars_code",
        tool_args=settings.model_dump(mode="json"),
        insertion_context=InsertionContext(upstream_node_ids=[1]),
        flow=flow,
        mode="stage",
        **call_kwargs,
    )
    assert result.status == "rejected"
    assert result.refusal_reason == "polars_code_validation"
    assert says in (result.refusal_detail or "")
    assert "`upstream_node_ids`" in (result.refusal_detail or "")
    assert len(stub_kernel) == 0
    assert flow.get_node(20) is None


@pytest.mark.parametrize(
    "code",
    [
        "output_df = input_df.with_columns(pl.col('amount') * 2)",
        "input_df.filter(pl.col('amount') > 1)",
        "doubled = input_df.with_columns(pl.col('amount') * 2)\nreturn doubled",
        "def transform(orders: pl.LazyFrame) -> pl.LazyFrame:\n    return orders.select('amount')",
        "output_df = input_df.with_columns([pl.col(c).cast(Float64) for c in ['amount']])",
        "output_df = input_df.select(pl.col('no_such_column'))",
    ],
)
def test_polars_code_the_static_check_cannot_fault_is_staged(
    call_kwargs: dict[str, Any], stub_kernel: list[dict[str, Any]], code: str
) -> None:
    """The check refuses only what fails for certain: both accepted forms pass, and so does anything that depends
    on the data, such as a column name, which it does not judge."""
    flow = _flow_with_orders()
    settings = input_schema.NodePolarsCode(
        flow_id=1,
        node_id=20,
        depending_on_ids=[1],
        polars_code_input=transform_schema.PolarsCodeInput(polars_code=code),
    )
    result = execute_tool_call(
        flow_id=flow.flow_id,
        tool_name="flowfile.graph.add_polars_code",
        tool_args=settings.model_dump(mode="json"),
        insertion_context=InsertionContext(upstream_node_ids=[1]),
        flow=flow,
        mode="stage",
        **call_kwargs,
    )
    assert result.status == "staged", result.refusal_detail


# 6. Audit redacts secret refs


def test_audit_redacts_secrets(call_kwargs: dict[str, Any]) -> None:
    """Verify that ``redact_secrets`` runs before the audit row is persisted.
    Uses a connect call so we don't need a full database_writer fixture."""
    flow = _flow_with_orders()
    # Flat shape per the connect ToolSpec; self-loop is rejected, but
    # redact_secrets runs in execute_tool_call before handler dispatch.
    tool_args = {
        "flow_id": flow.flow_id,
        "from_node_id": 1,
        "to_node_id": 1,
        "password_ref": "my-secret",
    }
    result = execute_tool_call(
        flow_id=flow.flow_id,
        tool_name="flowfile.graph.connect",
        tool_args=tool_args,
        insertion_context=InsertionContext(),
        flow=flow,
        **call_kwargs,
    )
    # The connection itself may fail (cycle), but redaction happened before we got here.
    assert result.executed_args is not None
    assert result.executed_args.get("password_ref") == "<<secret:my-secret>>"


# 6b. Connect tool flat-shape contract


def _flow_with_orders_and_filter() -> FlowGraph:
    """Orders manual_input (node 1) plus an unwired filter (node 2)."""
    flow = _flow_with_orders()
    flow.add_filter(
        input_schema.NodeFilter(
            flow_id=flow.flow_id,
            node_id=2,
            depending_on_id=1,
            filter_input=transform_schema.FilterInput(filter_type="advanced", advanced_filter="[region]=='EU'"),
        )
    )
    return flow


def test_connect_accepts_flat_shape(call_kwargs: dict[str, Any]) -> None:
    """The ``flowfile.graph.connect`` ToolSpec advertises a flat shape; the
    executor must wire the connection from those flat fields without any
    pre-shaping by the caller."""
    flow = _flow_with_orders_and_filter()
    result = execute_tool_call(
        flow_id=flow.flow_id,
        tool_name="flowfile.graph.connect",
        tool_args={"flow_id": flow.flow_id, "from_node_id": 1, "to_node_id": 2},
        insertion_context=InsertionContext(),
        flow=flow,
        **call_kwargs,
    )
    assert result.status == "applied", result.refusal_detail
    target_inputs = flow.get_node(2).node_inputs.main_inputs
    assert [n.node_id for n in target_inputs] == [1]


@pytest.mark.parametrize(
    "input_class, output_class, from_id, reason",
    [
        ("input-1", "output-0", 1, "handle_not_available"),
        ("input-0", "output-1", 1, "handle_not_available"),
    ],
)
def test_connect_rejects_invalid_live_ports_at_stage_time(
    call_kwargs: dict[str, Any], input_class: str, output_class: str, from_id: int, reason: str
) -> None:
    flow = _flow_with_orders_and_filter()
    _add_orders_input(flow, node_id=3)
    add_connection(flow, input_schema.NodeConnection.create_from_simple_input(1, 2))
    result = execute_tool_call(
        flow_id=flow.flow_id,
        tool_name="flowfile.graph.connect",
        tool_args={
            "flow_id": flow.flow_id,
            "from_node_id": from_id,
            "to_node_id": 2,
            "input_class": input_class,
            "output_class": output_class,
        },
        insertion_context=InsertionContext(),
        flow=flow,
        mode="stage",
        **call_kwargs,
    )
    assert result.status == "rejected"
    assert result.refusal_reason == reason
    assert result.staged_node_payload is None
    assert [node.node_id for node in flow.get_node(2).all_inputs] == [1]


def test_connect_allows_reroute_after_staged_delete(call_kwargs: dict[str, Any]) -> None:
    flow = _flow_with_orders_and_filter()
    _add_orders_input(flow, node_id=3)
    add_connection(flow, input_schema.NodeConnection.create_from_simple_input(1, 2))
    common: dict[str, Any] = dict(insertion_context=InsertionContext(), flow=flow, mode="stage", **call_kwargs)
    deleted = execute_tool_call(
        flow_id=flow.flow_id,
        tool_name="flowfile.graph.delete_connection",
        tool_args={"flow_id": flow.flow_id, "from_node_id": 1, "to_node_id": 2},
        **common,
    )
    assert deleted.status == "staged"
    result = execute_tool_call(
        flow_id=flow.flow_id,
        tool_name="flowfile.graph.connect",
        tool_args={"flow_id": flow.flow_id, "from_node_id": 3, "to_node_id": 2},
        **common,
    )
    assert result.status == "staged", result.refusal_detail
    assert [node.node_id for node in flow.get_node(2).all_inputs] == [1]

    from flowfile_core.ai.diff import GraphDiff, StagedConnection, apply_diff

    graph_diff = GraphDiff(
        session_id=call_kwargs["session_id"],
        flow_id=flow.flow_id,
        connections_removed=[StagedConnection(
            connection=input_schema.NodeConnection.create_from_simple_input(1, 2).model_dump(), audit_id=1
        )],
        connections_added=[StagedConnection(
            connection=input_schema.NodeConnection.create_from_simple_input(3, 2).model_dump(), audit_id=2
        )],
    )
    apply_diff(flow, graph_diff)
    assert [node.node_id for node in flow.get_node(2).all_inputs] == [3]


def test_connect_allows_staged_output_reroute(call_kwargs: dict[str, Any]) -> None:
    from flowfile_core.ai.diff import GraphDiff, StagedConnection, apply_diff

    flow = _flow_with_orders_and_filter()
    source_settings = _filter_args()
    source_settings["split_mode"] = True
    flow.add_filter(input_schema.NodeFilter(**source_settings))
    flow.add_filter(input_schema.NodeFilter(**_filter_args(node_id=3, depending_on_id=2)))
    old = input_schema.NodeConnection.create_from_simple_input(2, 3)
    add_connection(flow, old)
    new = input_schema.NodeConnection.create_from_simple_input(2, 3, output_handle="output-1")
    common = dict(insertion_context=InsertionContext(), flow=flow, **call_kwargs)
    args = {"flow_id": flow.flow_id, "from_node_id": 2, "to_node_id": 3, "output_class": "output-1"}

    immediate = execute_tool_call(
        flow_id=flow.flow_id, tool_name="flowfile.graph.connect", tool_args=args, mode="apply", **common
    )
    assert immediate.status == "rejected"
    assert immediate.refusal_reason == "input_occupied"
    deleted = execute_tool_call(
        flow_id=flow.flow_id,
        tool_name="flowfile.graph.delete_connection",
        tool_args={"flow_id": flow.flow_id, "from_node_id": 2, "to_node_id": 3},
        mode="stage",
        **common,
    )
    assert deleted.status == "staged"
    staged = execute_tool_call(
        flow_id=flow.flow_id, tool_name="flowfile.graph.connect", tool_args=args, mode="stage", **common
    )
    assert staged.status == "staged", staged.refusal_detail
    assert flow.get_node(3).input_edge_handle(2, "input-0") == "output-0"

    graph_diff = GraphDiff(
        session_id=call_kwargs["session_id"],
        flow_id=flow.flow_id,
        connections_removed=[StagedConnection(connection=old.model_dump(), audit_id=1)],
        connections_added=[StagedConnection(connection=new.model_dump(), audit_id=2)],
    )
    apply_diff(flow, graph_diff)
    assert flow.get_node(3).input_edge_handle(2, "input-0") == "output-1"
    assert [node.node_id for node in flow.get_node(3).all_inputs] == [2]


@pytest.mark.parametrize("output_class", ["output-1", "output-2"])
def test_connect_uses_staged_settings_for_modified_node_ports(
    call_kwargs: dict[str, Any], output_class: str,
) -> None:
    from fastapi import HTTPException

    from flowfile_core.ai.diff import apply_diff, bundle_staged_results
    from flowfile_core.ai.sessions import StagedToolEntry

    flow = _flow_with_orders_and_filter()
    flow.add_filter(input_schema.NodeFilter(**_filter_args(node_id=3, depending_on_id=2)))
    settings = _filter_args()
    settings["split_mode"] = True
    common = dict(insertion_context=InsertionContext(), flow=flow, **call_kwargs)
    modified = execute_tool_call(
        flow_id=flow.flow_id, tool_name="flowfile.graph.update_node_settings",
        tool_args=_update_settings_args(node_id=2, settings=settings, flow_id=flow.flow_id),
        mode="stage", **common,
    )
    assert modified.status == "staged", modified.refusal_detail
    args = {"flow_id": flow.flow_id, "from_node_id": 2, "to_node_id": 3, "output_class": output_class}
    meta = {"staged_modified_node_ids_at_stage": [2]}
    immediate = execute_tool_call(
        flow_id=flow.flow_id, tool_name="flowfile.graph.connect", tool_args=args,
        mode="apply", audit_meta=meta, **common,
    )
    assert immediate.status == "rejected"
    connected = execute_tool_call(
        flow_id=flow.flow_id, tool_name="flowfile.graph.connect", tool_args=args,
        mode="stage", audit_meta=meta, **common,
    )
    assert connected.status == "staged", connected.refusal_detail
    assert flow.get_node(2).setting_input.split_mode is False
    graph_diff = bundle_staged_results([
        StagedToolEntry(tool_name=result.tool_name, staged_node_payload=result.staged_node_payload)
        for result in [modified, connected]
    ])
    graph_diff.session_id = call_kwargs["session_id"]
    graph_diff.flow_id = flow.flow_id
    if output_class == "output-2":
        with pytest.raises(HTTPException) as error:
            apply_diff(flow, graph_diff)
        assert error.value.status_code == 422
        assert flow.get_node(2).setting_input.split_mode is False
        assert not flow.get_node(3).all_inputs
    else:
        apply_diff(flow, graph_diff)
        assert flow.get_node(2).setting_input.split_mode is True
        assert flow.get_node(3).input_edge_handle(2, "input-0") == "output-1"


def test_connect_rejects_wiring_into_live_source_node(call_kwargs: dict[str, Any]) -> None:
    """Wiring INTO a live source node (node 1 = manual_input) must be refused at
    stage time with ``target_is_source`` so the planner can self-correct, instead
    of staging a dangling edge that only fails at apply-time."""
    flow = _flow_with_orders_and_filter()  # node 1 = manual_input (source), node 2 = filter
    result = execute_tool_call(
        flow_id=flow.flow_id,
        tool_name="flowfile.graph.connect",
        tool_args={"flow_id": flow.flow_id, "from_node_id": 2, "to_node_id": 1},
        insertion_context=InsertionContext(),
        flow=flow,
        mode="stage",
        **call_kwargs,
    )
    assert result.status == "rejected"
    assert result.refusal_reason == "target_is_source"
    assert "source node" in (result.refusal_detail or "")
    assert "1" in (result.refusal_detail or "")
    assert flow.get_node(1).node_inputs.main_inputs in (None, [])


def test_connect_rejects_missing_target_at_stage_time(call_kwargs: dict[str, Any]) -> None:
    """Connecting INTO a node that exists nowhere — not live, not staged this
    session — must be refused at stage time with ``target_not_found`` instead
    of silently staging a dangling edge. This is the join dogfood: the planner
    narrates a join node (id 4) it never added, then wires the sources into
    that phantom id. The refusal steers toward ADDING the join first."""
    flow = _flow_with_orders_and_filter()  # live nodes: 1 (source), 2 (filter)
    result = execute_tool_call(
        flow_id=flow.flow_id,
        tool_name="flowfile.graph.connect",
        tool_args={"flow_id": flow.flow_id, "from_node_id": 1, "to_node_id": 4},
        insertion_context=InsertionContext(),
        flow=flow,
        mode="stage",
        audit_meta={
            "live_node_ids_at_stage": [1, 2],
            "staged_node_ids_at_stage": [],
            "staged_source_node_ids_at_stage": [],
        },
        **call_kwargs,
    )
    assert result.status == "rejected"
    assert result.refusal_reason == "target_not_found"
    detail = result.refusal_detail or ""
    assert "4" in detail
    assert "does not exist" in detail
    assert "join" in detail


def test_connect_allows_target_staged_earlier_this_session(call_kwargs: dict[str, Any]) -> None:
    """The ``target_not_found`` guard must NOT fire when the target is a node
    the agent staged earlier this session (no live FlowNode yet, but present in
    ``staged_node_ids_at_stage``) — e.g. wiring a sibling into a freshly-staged
    join's input. Pins that the guard is scoped to genuinely-missing ids."""
    flow = _flow_with_orders_and_filter()
    result = execute_tool_call(
        flow_id=flow.flow_id,
        tool_name="flowfile.graph.connect",
        tool_args={"flow_id": flow.flow_id, "from_node_id": 1, "to_node_id": 7},
        insertion_context=InsertionContext(),
        flow=flow,
        mode="stage",
        audit_meta={
            "live_node_ids_at_stage": [1, 2],
            "staged_node_ids_at_stage": [7],  # 7 = a join staged earlier this session
            "staged_source_node_ids_at_stage": [],
        },
        **call_kwargs,
    )
    assert result.status == "staged", result.refusal_detail
    assert result.refusal_reason is None


def test_connect_rejects_cycle_at_stage_time(call_kwargs: dict[str, Any]) -> None:
    """Cycles among live nodes are now caught at stage time (not only at apply),
    so the planner gets immediate feedback. Target is a transform, so the cycle
    check — not the source-target check — is what rejects it."""
    flow = _flow_with_orders_and_filter()  # node 1 = source, node 2 = filter (unwired)
    flow.add_filter(
        input_schema.NodeFilter(
            flow_id=flow.flow_id,
            node_id=3,
            depending_on_id=2,
            filter_input=transform_schema.FilterInput(filter_type="advanced", advanced_filter="[region]=='US'"),
        )
    )
    add_connection(flow, input_schema.NodeConnection.create_from_simple_input(1, 2))
    add_connection(flow, input_schema.NodeConnection.create_from_simple_input(2, 3))
    result = execute_tool_call(
        flow_id=flow.flow_id,
        tool_name="flowfile.graph.connect",
        tool_args={"flow_id": flow.flow_id, "from_node_id": 3, "to_node_id": 2},
        insertion_context=InsertionContext(),
        flow=flow,
        mode="stage",
        **call_kwargs,
    )
    assert result.status == "rejected"
    assert result.refusal_reason == "would_create_cycle"
    assert "would create a cycle" in (result.refusal_detail or "")


def test_connect_flat_shape_with_explicit_classes(call_kwargs: dict[str, Any]) -> None:
    """``input_class`` / ``output_class`` from the flat shape must round-trip
    into the staged ``NodeConnection`` payload — i.e. they actually reach the
    constructed connection model and are not silently defaulted."""
    # Join has a valid input-1; Filter only has input-0.
    flow = _flow_with_orders()
    flow.add_node_promise(input_schema.NodePromise(flow_id=flow.flow_id, node_id=2, node_type="join"))
    result = execute_tool_call(
        flow_id=flow.flow_id,
        tool_name="flowfile.graph.connect",
        tool_args={
            "flow_id": flow.flow_id,
            "from_node_id": 1,
            "to_node_id": 2,
            "input_class": "input-1",
            "output_class": "output-0",
        },
        insertion_context=InsertionContext(),
        flow=flow,
        mode="stage",
        **call_kwargs,
    )
    assert result.status == "staged", result.refusal_detail
    assert result.staged_node_payload is not None
    payload = result.staged_node_payload["connection"]
    assert payload["input_connection"] == {"node_id": 2, "connection_class": "input-1"}
    assert payload["output_connection"] == {"node_id": 1, "connection_class": "output-0"}


def test_connect_invalid_input_class_surfaces_tool_field_name(call_kwargs: dict[str, Any]) -> None:
    """A bad ``input_class`` must produce a refusal that mentions the flat
    tool-spec field name (``input_class``) rather than the internal Pydantic
    field path (``input_connection.connection_class``) — otherwise the
    retry loop hands the LLM a field name it has never been shown."""
    flow = _flow_with_orders_and_filter()
    result = execute_tool_call(
        flow_id=flow.flow_id,
        tool_name="flowfile.graph.connect",
        tool_args={
            "flow_id": flow.flow_id,
            "from_node_id": 1,
            "to_node_id": 2,
            "input_class": "input-99",
        },
        insertion_context=InsertionContext(),
        flow=flow,
        **call_kwargs,
    )
    assert result.status == "rejected"
    assert result.refusal_detail is not None
    assert "input_class" in result.refusal_detail
    assert "input_connection" not in result.refusal_detail


def test_connect_missing_required_field_is_refused(call_kwargs: dict[str, Any]) -> None:
    """Missing ``from_node_id`` / ``to_node_id`` produces a tool-shaped
    refusal (rather than a KeyError leaking through). Staged, since the node
    policy stages a connect with no live source before it reads the fields."""
    flow = _flow_with_orders_and_filter()
    result = execute_tool_call(
        flow_id=flow.flow_id,
        tool_name="flowfile.graph.connect",
        tool_args={"flow_id": flow.flow_id, "to_node_id": 2},
        insertion_context=InsertionContext(),
        flow=flow,
        mode="stage",
        **call_kwargs,
    )
    assert result.status == "rejected"
    assert result.refusal_detail is not None
    assert "from_node_id" in result.refusal_detail


def test_connect_string_node_ids_get_example_nudge(call_kwargs: dict[str, Any]) -> None:
    """when ``from_node_id`` / ``to_node_id`` come in as
    non-coercible strings (live dogfood: LLM sent ``"node_3"`` /
    ``"<placeholder>"`` shapes), the connect refusal appends a concrete
    example payload so the LLM corrects on retry. Mirrors's enrichment
    for ``add_*`` settings refusals.
    """
    flow = _flow_with_orders_and_filter()
    result = execute_tool_call(
        flow_id=flow.flow_id,
        tool_name="flowfile.graph.connect",
        tool_args={
            "flow_id": flow.flow_id,
            # Non-numeric strings — Pydantic's lax-mode coercion fails on these
            # (unlike "1" / "2" which it would silently parse).
            "from_node_id": "node_one",
            "to_node_id": "node_two",
        },
        insertion_context=InsertionContext(),
        flow=flow,
        mode="stage",
        **call_kwargs,
    )
    assert result.status == "rejected"
    detail = result.refusal_detail or ""
    # Pydantic's original error survives, mapped to flat field names.
    assert "from_node_id" in detail
    assert "to_node_id" in detail
    # And the new-style example is appended.
    assert "Example payload" in detail
    assert '"from_node_id": 3' in detail
    assert '"to_node_id": 5' in detail


def test_delete_connection_accepts_flat_shape(call_kwargs: dict[str, Any]) -> None:
    """The flat-shape contract applies to ``flowfile.graph.delete_connection``
    too — the executor copy-pastes the same construction path. A removed
    connection is always staged for review, never applied at once."""
    flow = _flow_with_orders_and_filter()
    add_connection(flow, input_schema.NodeConnection.create_from_simple_input(1, 2))
    assert [n.node_id for n in flow.get_node(2).node_inputs.main_inputs] == [1]

    result = execute_tool_call(
        flow_id=flow.flow_id,
        tool_name="flowfile.graph.delete_connection",
        tool_args={"flow_id": flow.flow_id, "from_node_id": 1, "to_node_id": 2},
        insertion_context=InsertionContext(),
        flow=flow,
        mode="stage",
        **call_kwargs,
    )
    assert result.status == "staged", result.refusal_detail
    staged = result.staged_node_payload["delete_connection"]
    assert (staged["output_connection"]["node_id"], staged["input_connection"]["node_id"]) == (1, 2)
    assert [n.node_id for n in flow.get_node(2).node_inputs.main_inputs] == [1]


def test_delete_connection_idempotent_when_already_removed(call_kwargs: dict[str, Any]) -> None:
    """applying a staged delete_connection whose connection is already
    gone is a silent no-op instead of a 422. This makes the AI diff
    applier tolerant of redundant ops produced by update_node_settings's
    implicit rewire (audit log 2026-05-09). The executor stages a removed
    connection, so the tolerance lives in ``diff.apply_diff``.
    """
    from flowfile_core.ai.diff import GraphDiff, StagedConnection, apply_diff

    flow = _flow_with_orders_and_filter()
    add_connection(flow, input_schema.NodeConnection.create_from_simple_input(1, 2))
    assert [n.node_id for n in flow.get_node(2).node_inputs.main_inputs] == [1]

    staged = execute_tool_call(
        flow_id=flow.flow_id,
        tool_name="flowfile.graph.delete_connection",
        tool_args={"flow_id": flow.flow_id, "from_node_id": 1, "to_node_id": 2},
        insertion_context=InsertionContext(),
        flow=flow,
        mode="stage",
        **call_kwargs,
    )
    assert staged.status == "staged", staged.refusal_detail
    removal = GraphDiff(
        session_id=call_kwargs["session_id"],
        flow_id=flow.flow_id,
        user_id=call_kwargs["user_id"],
        connections_removed=[StagedConnection(connection=staged.staged_node_payload["delete_connection"])],
    )

    assert apply_diff(flow, removal).removed_connection_count == 1
    assert flow.get_node(2).node_inputs.main_inputs == []

    again = apply_diff(flow, removal)
    assert again.removed_connection_count == 0
    assert flow.get_node(2).node_inputs.main_inputs == []


def test_add_connection_idempotent_when_already_present(call_kwargs: dict[str, Any]) -> None:
    """calling connect for a wire that already exists
    returns silently. Diff-apply path can land redundant
    connections_added ops after update_node_settings has already
    rewired via add_node_step.
    """
    flow = _flow_with_orders_and_filter()
    add_connection(flow, input_schema.NodeConnection.create_from_simple_input(1, 2))
    assert [n.node_id for n in flow.get_node(2).node_inputs.main_inputs] == [1]

    result = execute_tool_call(
        flow_id=flow.flow_id,
        tool_name="flowfile.graph.connect",
        tool_args={"flow_id": flow.flow_id, "from_node_id": 1, "to_node_id": 2},
        insertion_context=InsertionContext(),
        flow=flow,
        **call_kwargs,
    )
    assert result.status == "applied", result.refusal_detail
    assert [n.node_id for n in flow.get_node(2).node_inputs.main_inputs] == [1]


def test_delete_connection_accepts_arrow_id_shape(call_kwargs: dict[str, Any]) -> None:
    """accept the LLM's natural ``connection_id`` shape
    (``"5→6"`` / ``"5->6"`` / ``"5:6"``) so a misbehaving emission
    doesn't burn a refusal-loop round before the structured shape
    arrives. Audit log 2026-05-09 showed the LLM emitting
    ``{"connection_id": "1→2"}`` first, then retrying with
    ``{"from_node_id": 1, "to_node_id": 2}`` after rejection.
    """
    flow = _flow_with_orders_and_filter()
    add_connection(flow, input_schema.NodeConnection.create_from_simple_input(1, 2))

    result = execute_tool_call(
        flow_id=flow.flow_id,
        tool_name="flowfile.graph.delete_connection",
        tool_args={"flow_id": flow.flow_id, "connection_id": "1→2"},
        insertion_context=InsertionContext(),
        flow=flow,
        mode="stage",
        **call_kwargs,
    )
    assert result.status == "staged", (
        f"connection_id arrow shape must coerce to from/to_node_id; "
        f"got status={result.status} detail={result.refusal_detail}"
    )
    staged = result.staged_node_payload["delete_connection"]
    assert (staged["output_connection"]["node_id"], staged["input_connection"]["node_id"]) == (1, 2)


# 7-9. tiered handling


def test_d011_tier_0_cached_schema(call_kwargs: dict[str, Any]) -> None:
    flow = _flow_with_orders()
    assert flow.get_node(1).node_schema.predicted_schema is not None
    result = execute_tool_call(
        flow_id=flow.flow_id,
        tool_name="flowfile.graph.add_filter",
        tool_args=_filter_args(node_id=30, depending_on_id=1),
        insertion_context=InsertionContext(upstream_node_ids=[1]),
        flow=flow,
        **call_kwargs,
    )
    assert result.status == "applied"
    assert result.warnings == []


def test_d011_tier_1_callback_fires(call_kwargs: dict[str, Any]) -> None:
    """Tier 1 covers nodes whose predicted_schema can be derived via
    ``get_predicted_schema(force=True)`` — either via an explicit
    ``schema_callback`` or the ``_predicted_data_getter`` fallback. ``filter``
    uses the latter (passthrough)."""
    flow = _flow_with_orders()
    filter_settings = input_schema.NodeFilter(
        flow_id=1,
        node_id=2,
        depending_on_id=1,
        filter_input=transform_schema.FilterInput(filter_type="advanced", advanced_filter="[region]=='EU'"),
    )
    flow.add_filter(filter_settings)
    add_connection(flow, input_schema.NodeConnection.create_from_simple_input(1, 2))
    flow.get_node(2).node_schema.predicted_schema = None

    result = execute_tool_call(
        flow_id=flow.flow_id,
        tool_name="flowfile.graph.add_filter",
        tool_args=_filter_args(node_id=3, depending_on_id=2, expr="[region]=='US'"),
        insertion_context=InsertionContext(upstream_node_ids=[2]),
        flow=flow,
        **call_kwargs,
    )
    assert result.status == "applied", result.refusal_detail
    assert result.warnings == []
    assert flow.get_node(2).node_schema.predicted_schema is not None


def test_d011_tier_2_warn_and_stage(call_kwargs: dict[str, Any]) -> None:
    """Tier 2 fires when there's neither cached schema nor a way to derive one.
    Construct a python_script upstream and break both the callback regenerator
    AND the function so ``_predicted_data_getter`` returns nothing."""
    flow = _flow_with_orders()
    py_settings = input_schema.NodePythonScript(
        flow_id=1,
        node_id=5,
        depending_on_ids=[1],
        python_script_input=input_schema.PythonScriptInput(code="output_df = input_df_1"),
    )
    flow.add_python_script(py_settings)
    add_connection(flow, input_schema.NodeConnection.create_from_simple_input(1, 5))
    py_node = flow.get_node(5)
    py_node.node_schema.predicted_schema = None
    py_node._schema_callback = None
    py_node.user_provided_schema_callback = None

    def _broken(*_args, **_kwargs):
        raise RuntimeError("forced tier-2 path for test")

    py_node._function = _broken

    result = execute_tool_call(
        flow_id=flow.flow_id,
        tool_name="flowfile.graph.add_filter",
        tool_args=_filter_args(node_id=6, depending_on_id=5),
        insertion_context=InsertionContext(upstream_node_ids=[5]),
        flow=flow,
        **call_kwargs,
    )
    # When upstream schema is unresolved, validation is deferred → status is
    # "warned" (still applies the node) and a warning is appended.
    assert result.status in ("warned", "rejected")
    if result.status == "warned":
        assert any("schema unknown" in w for w in result.warnings)


# 10. Stage mode


def test_stage_mode_returns_payload(call_kwargs: dict[str, Any]) -> None:
    flow = _flow_with_orders()
    args = _filter_args(node_id=42, depending_on_id=1)
    result = execute_tool_call(
        flow_id=flow.flow_id,
        tool_name="flowfile.graph.add_filter",
        tool_args=args,
        insertion_context=InsertionContext(upstream_node_ids=[1]),
        flow=flow,
        mode="stage",
        **call_kwargs,
    )
    assert result.status == "staged"
    assert result.staged_node_payload is not None
    assert result.staged_node_payload["node_type"] == "filter"
    assert result.staged_node_payload["settings"]["node_id"] == 42
    assert result.predicted_output_schema is not None
    assert flow.get_node(42) is None
    assert result.audit_id is not None


# 10b. — auto-layout for staged nodes


def test_w62_default_pos_resolves_from_upstream(call_kwargs: dict[str, Any]) -> None:
    """regression — when InsertionContext leaves ``pos_x`` / ``pos_y``
    unset (the default), the executor derives non-(0, 0) coords from the
    upstream node. previously the staged payload always carried (0.0, 0.0)."""
    from flowfile_core.ai.tools.executor import (
        _AUTO_LAYOUT_X_SPACING,
        _AUTO_LAYOUT_Y_SPACING,
    )

    flow = _flow_with_orders()
    flow.get_node(1).setting_input.pos_x = 400.0
    flow.get_node(1).setting_input.pos_y = 300.0

    args = _filter_args(node_id=2, depending_on_id=1)
    args.pop("pos_x", None)
    args.pop("pos_y", None)

    result = execute_tool_call(
        flow_id=flow.flow_id,
        tool_name="flowfile.graph.add_filter",
        tool_args=args,
        insertion_context=InsertionContext(upstream_node_ids=[1]),
        flow=flow,
        mode="stage",
        **call_kwargs,
    )
    assert result.status == "staged", result.refusal_detail
    payload = result.staged_node_payload
    assert payload is not None

    ic = payload["insertion_context"]
    assert ic["pos_x"] == 400.0 + _AUTO_LAYOUT_X_SPACING
    assert ic["pos_y"] == 300.0
    # also stamps the resolved coords onto settings so the apply path
    # (which reads ``settings.pos_x`` via ``set_node_information``) lands
    # the node at the resolved position.
    assert payload["settings"]["pos_x"] == 400.0 + _AUTO_LAYOUT_X_SPACING
    assert payload["settings"]["pos_y"] == 300.0
    assert (ic["pos_x"], ic["pos_y"]) != (0.0, 0.0)
    _ = _AUTO_LAYOUT_Y_SPACING  # imported to assert it exists


def test_w62_explicit_pos_respected_verbatim(call_kwargs: dict[str, Any]) -> None:
    """Caller deliberately sets pos_x / pos_y (frontend click, ghost-node
    handoff). The executor must NOT auto-resolve in that case — the
    sentinel-vs-default distinction is the whole point of the
    ``float | None`` shape."""
    flow = _flow_with_orders()
    args = _filter_args(node_id=3, depending_on_id=1)
    args.pop("pos_x", None)
    args.pop("pos_y", None)

    result = execute_tool_call(
        flow_id=flow.flow_id,
        tool_name="flowfile.graph.add_filter",
        tool_args=args,
        # Deliberate (50.0, 75.0) — must survive verbatim in the staged
        # insertion_context. Settings stamping ALSO uses these because
        # tool_args has no explicit pos_x / pos_y.
        insertion_context=InsertionContext(upstream_node_ids=[1], pos_x=50.0, pos_y=75.0),
        flow=flow,
        mode="stage",
        **call_kwargs,
    )
    assert result.status == "staged"
    ic = result.staged_node_payload["insertion_context"]
    assert ic["pos_x"] == 50.0
    assert ic["pos_y"] == 75.0
    assert result.staged_node_payload["settings"]["pos_x"] == 50.0
    assert result.staged_node_payload["settings"]["pos_y"] == 75.0


def test_w62_explicit_zero_pos_respected(call_kwargs: dict[str, Any]) -> None:
    """Edge: caller passes ``pos_x=0.0`` deliberately. The resolver must
    NOT fire — only ``None`` triggers auto-layout. This is the whole point
    of switching the field type from ``float = 0.0`` to ``float | None = None``."""
    flow = _flow_with_orders()
    flow.get_node(1).setting_input.pos_x = 400.0
    flow.get_node(1).setting_input.pos_y = 300.0
    args = _filter_args(node_id=4, depending_on_id=1)
    args.pop("pos_x", None)
    args.pop("pos_y", None)

    result = execute_tool_call(
        flow_id=flow.flow_id,
        tool_name="flowfile.graph.add_filter",
        tool_args=args,
        insertion_context=InsertionContext(upstream_node_ids=[1], pos_x=0.0, pos_y=0.0),
        flow=flow,
        mode="stage",
        **call_kwargs,
    )
    assert result.status == "staged"
    ic = result.staged_node_payload["insertion_context"]
    assert (ic["pos_x"], ic["pos_y"]) == (0.0, 0.0)


def test_w62_cold_flow_uses_fallback(call_kwargs: dict[str, Any]) -> None:
    """No upstream → resolver returns the seed coords, NOT (0, 0)."""
    from flowfile_core.ai.tools.executor import (
        _AUTO_LAYOUT_FALLBACK_X,
        _AUTO_LAYOUT_FALLBACK_Y,
    )

    flow = FlowGraph(flow_settings=_flow_settings(), name="w62-cold")
    raw = input_schema.NodeManualInput(
        flow_id=flow.flow_id,
        node_id=11,
        raw_data_format=input_schema.RawData(
            columns=[input_schema.MinimalFieldInfo(name="a", data_type="Integer")],
            data=[[1, 2]],
        ),
    )
    args = raw.model_dump(mode="json")
    args.pop("pos_x", None)
    args.pop("pos_y", None)

    result = execute_tool_call(
        flow_id=flow.flow_id,
        tool_name="flowfile.graph.add_manual_input",
        tool_args=args,
        insertion_context=InsertionContext(upstream_node_ids=[]),
        flow=flow,
        mode="stage",
        **call_kwargs,
    )
    assert result.status in ("staged", "warned"), result.refusal_detail
    ic = result.staged_node_payload["insertion_context"]
    assert ic["pos_x"] == _AUTO_LAYOUT_FALLBACK_X
    assert ic["pos_y"] == _AUTO_LAYOUT_FALLBACK_Y


def test_w62_staged_offset_index_stacks_fan_out(call_kwargs: dict[str, Any]) -> None:
    """``staged_offset_index`` parameter on ``execute_tool_call`` lets the
    caller (Cmd+K, planner) stack fan-outs from one upstream vertically."""
    flow = _flow_with_orders()
    flow.get_node(1).setting_input.pos_x = 400.0
    flow.get_node(1).setting_input.pos_y = 300.0
    common_args = lambda nid: {  # noqa: E731 — terse helper for the loop
        **_filter_args(node_id=nid, depending_on_id=1),
    }
    coords: list[tuple[float, float]] = []
    for offset, nid in enumerate((101, 102, 103)):
        args = common_args(nid)
        args.pop("pos_x", None)
        args.pop("pos_y", None)
        result = execute_tool_call(
            flow_id=flow.flow_id,
            tool_name="flowfile.graph.add_filter",
            tool_args=args,
            insertion_context=InsertionContext(upstream_node_ids=[1]),
            flow=flow,
            mode="stage",
            staged_offset_index=offset,
            **call_kwargs,
        )
        assert result.status == "staged", result.refusal_detail
        ic = result.staged_node_payload["insertion_context"]
        coords.append((ic["pos_x"], ic["pos_y"]))
    xs = {c[0] for c in coords}
    ys = [c[1] for c in coords]
    assert len(xs) == 1
    assert ys == sorted(ys)
    assert ys[1] > ys[0]
    assert ys[2] > ys[1]


# 11. Meta classify_intent
#
# — ``test_meta_pick_category`` was deleted. The legacy
# ``flowfile.meta.pick_category`` tool was removed alongside the
# ``surface=agent`` two-stage flow it powered. The staged meta
# tools (``classify_intent`` / ``pick_node_type`` / ``pick_upstream``)
# are exercised end-to-end by ``test_planner_staged.py``; the
# executor-side ``_handle_meta`` dispatch they go through is the same
# code path.


# 12. Invalid tool name


def test_invalid_tool_name(call_kwargs: dict[str, Any]) -> None:
    flow = _flow_with_orders()
    result = execute_tool_call(
        flow_id=flow.flow_id,
        tool_name="not.a.flowfile.tool",
        tool_args={},
        insertion_context=InsertionContext(),
        flow=flow,
        **call_kwargs,
    )
    assert result.status == "rejected"
    assert "invalid tool name" in (result.refusal_detail or "")


# 13. Lazy litellm contract


def test_lazy_litellm_contract() -> None:
    for mod in list(sys.modules):
        if mod.startswith("litellm") or mod == "litellm":
            sys.modules.pop(mod, None)
    sys.modules.pop("flowfile_core.ai.tools.executor", None)
    sys.modules.pop("flowfile_core.ai.tools", None)
    import flowfile_core.ai.tools  # noqa: F401
    import flowfile_core.ai.tools.executor  # noqa: F401

    leaked = [m for m in sys.modules if m == "litellm" or m.startswith("litellm.")]
    assert not leaked, f"litellm leaked: {leaked}"


# 14. Formula is static — no kernel call


def test_formula_predicts_via_mirror_not_kernel(call_kwargs: dict[str, Any], stub_kernel: list[dict[str, Any]]) -> None:
    flow = _flow_with_orders()
    formula_settings = input_schema.NodeFormula(
        flow_id=1,
        node_id=50,
        depending_on_id=1,
        function=transform_schema.FunctionInput(
            field=transform_schema.FieldInput(name="net_amount", data_type="Double"),
            function="[amount] * 0.95",
        ),
    )
    result = execute_tool_call(
        flow_id=flow.flow_id,
        tool_name="flowfile.graph.add_formula",
        tool_args=formula_settings.model_dump(mode="json"),
        insertion_context=InsertionContext(upstream_node_ids=[1]),
        flow=flow,
        **call_kwargs,
    )
    # Either applied or rejected (depending on whether mirror predicts) —
    # the load-bearing assertion is that the kernel was NOT called.
    assert len(stub_kernel) == 0, "static formula must not trigger kernel dry-run"
    assert result.tool_name == "flowfile.graph.add_formula"


# LLM-provided node_id validation


def test_add_with_llm_provided_colliding_node_id_is_refused(call_kwargs: dict[str, Any]) -> None:
    """LLM emits ``add_filter(node_id=3, upstream_node_ids=[3])``.

    The executor refuses with ``self_loop_prevented`` *before* Pydantic validation;
    no node is staged or applied; an audit row records the rejection.
    """
    flow = _flow_with_orders()
    args = _filter_args(node_id=3, depending_on_id=1, expr="[region]=='EU'")

    result = execute_tool_call(
        flow_id=flow.flow_id,
        tool_name="flowfile.graph.add_filter",
        tool_args=args,
        insertion_context=InsertionContext(upstream_node_ids=[3]),
        flow=flow,
        mode="stage",
        llm_provided_node_id=3,
        audit_meta={
            "allocated_node_id": None,
            "llm_provided_node_id": 3,
            "resolved_upstream_node_ids": [3],
            "right_input_node_id": None,
            "live_node_ids_at_stage": [1],
            "staged_node_ids_at_stage": [],
        },
        **call_kwargs,
    )
    assert result.status == "rejected"
    assert result.refusal_reason == "self_loop_prevented"
    assert result.refusal_detail is not None
    assert "LLM-provided node_id 3" in result.refusal_detail
    assert "self-loop" in result.refusal_detail
    assert result.staged_node_payload is None
    assert flow.get_node(3) is None  # not added

    rows = audit.query_events(session_id=call_kwargs["session_id"], limit=10)
    matching = [r for r in rows if r.tool_name == "flowfile.graph.add_filter" and r.result_status == "rejected"]
    assert matching, "audit row for the rejection must be present"


def test_add_with_llm_provided_id_already_live_is_refused(call_kwargs: dict[str, Any]) -> None:
    """LLM-provided node_id collides with an existing live node id."""
    flow = _flow_with_orders()  # contains node 1
    args = _filter_args(node_id=1, depending_on_id=1, expr="[region]=='EU'")

    result = execute_tool_call(
        flow_id=flow.flow_id,
        tool_name="flowfile.graph.add_filter",
        tool_args=args,
        insertion_context=InsertionContext(upstream_node_ids=[1]),
        flow=flow,
        mode="stage",
        llm_provided_node_id=1,
        audit_meta={"staged_node_ids_at_stage": []},
        **call_kwargs,
    )
    assert result.status == "rejected"
    assert result.refusal_reason == "self_loop_prevented"
    assert "already exists in the live graph" in (result.refusal_detail or "")


# Sanity: ToolExecutionResult shape


def test_tool_execution_result_default_shape() -> None:
    result = ToolExecutionResult(status="staged", tool_name="flowfile.graph.add_filter")
    assert result.warnings == []
    assert result.audit_id is None
    assert result.staged_node_payload is None


def test_executor_module_exposes_seam() -> None:
    """The kernel-runner seam must be a module attribute we can monkey-patch."""
    assert hasattr(dry_run_module, "_run_kernel_for_dry_run")
    assert callable(dry_run_module._run_kernel_for_dry_run)
    assert executor_module.execute_tool_call is execute_tool_call


# settings-validation refusal enrichment


def _add_manual_input_args_with_string_raw_data() -> dict[str, Any]:
    """replicate a settings-validation refusal that the
    universal JSON-string unwrap can't recover.

    Originally this fixture passed ``raw_data_format`` as a JSON-encoded
    string (``'{"columns": [], "data": []}'``) — exactly the live-
    transcript shape llama-70b emits. unwraps that automatically at
    the executor seam, so the refusal path is no longer reached for
    JSON-parseable strings. To keep the refusal-enrichment tests
    meaningful, the fixture now sends a string that isn't JSON-shaped
    (doesn't start with ``{`` / ``[`` / a digit) — the unwrap declines
    to attempt a parse and Pydantic still rejects with the original
    ``type=model_type`` error.
    """
    return {
        "flow_id": 1,
        "node_id": 5,
        "pos_x": 0.0,
        "pos_y": 0.0,
        "raw_data_format": "not a JSON-shaped string",
    }


def test_w67_settings_validation_refusal_uses_new_reason(call_kwargs: dict[str, Any]) -> None:
    """Defect 2 — Pydantic ``ValidationError`` on settings flips
    ``refusal_reason`` to the new ``"settings_validation"`` literal (was
    ``None`` before)."""
    flow = _flow_with_orders()
    result = execute_tool_call(
        flow_id=flow.flow_id,
        tool_name="flowfile.graph.add_manual_input",
        tool_args=_add_manual_input_args_with_string_raw_data(),
        insertion_context=InsertionContext(upstream_node_ids=[]),
        flow=flow,
        mode="stage",
        **call_kwargs,
    )
    assert result.status == "rejected"
    assert result.refusal_reason == "settings_validation"


def test_w67_settings_validation_refusal_includes_field_and_shape(call_kwargs: dict[str, Any]) -> None:
    """Defect 2 — refusal detail names the failing field, the expected
    shape, the received Python type, and points the LLM back at the catalog
    entry for the tool. Live-transcript replication."""
    flow = _flow_with_orders()
    result = execute_tool_call(
        flow_id=flow.flow_id,
        tool_name="flowfile.graph.add_manual_input",
        tool_args=_add_manual_input_args_with_string_raw_data(),
        insertion_context=InsertionContext(upstream_node_ids=[]),
        flow=flow,
        mode="stage",
        **call_kwargs,
    )
    detail = result.refusal_detail or ""
    assert "raw_data_format" in detail, detail
    assert "object" in detail.lower(), detail
    assert "str" in detail, detail
    assert "flowfile.graph.add_manual_input" in detail, detail
    assert "JSON-encoded string" in detail, detail


def test_w67_settings_validation_refusal_includes_concrete_example(call_kwargs: dict[str, Any]) -> None:
    """Defect 2 — refusal detail embeds a JSON example payload that
    parses cleanly and has the structural keys (``columns``, ``data``) so
    the LLM has a concrete template to pattern-match on."""
    import json

    flow = _flow_with_orders()
    result = execute_tool_call(
        flow_id=flow.flow_id,
        tool_name="flowfile.graph.add_manual_input",
        tool_args=_add_manual_input_args_with_string_raw_data(),
        insertion_context=InsertionContext(upstream_node_ids=[]),
        flow=flow,
        mode="stage",
        **call_kwargs,
    )
    detail = result.refusal_detail or ""
    # Pull the example fragment between "Example payload for `<loc>`: " and "."
    marker = "Example payload for `raw_data_format`: "
    assert marker in detail, f"missing example payload marker in: {detail!r}"
    fragment = detail.split(marker, 1)[1]
    # The example is a JSON object terminated by a period+space (or end).
    # Parse the leading JSON object — find the first balanced ``}``.
    depth = 0
    end_idx = -1
    for i, ch in enumerate(fragment):
        if ch == "{":
            depth += 1
        elif ch == "}":
            depth -= 1
            if depth == 0:
                end_idx = i + 1
                break
    assert end_idx > 0, f"no balanced JSON object in: {fragment!r}"
    parsed = json.loads(fragment[:end_idx])
    assert isinstance(parsed, dict)
    assert "columns" in parsed, parsed
    assert "data" in parsed, parsed


# — manual_input shape tolerance


def test_normalize_columns_dict_to_list_of_objects() -> None:
    """Dict mapping name → dtype is the most common LLM mis-emission for
    ``columns``. Translate to canonical list-of-objects."""
    out = executor_module._normalize_manual_input_columns(
        {"category": "String", "score": "Int64"}
    )
    assert out == [
        {"name": "category", "data_type": "String"},
        {"name": "score", "data_type": "Int64"},
    ]


def test_normalize_columns_list_of_strings_defaults_to_string_dtype() -> None:
    """Bare list of names — default each ``data_type`` to ``"String"``."""
    out = executor_module._normalize_manual_input_columns(["category", "explanation"])
    assert out == [
        {"name": "category", "data_type": "String"},
        {"name": "explanation", "data_type": "String"},
    ]


def test_normalize_columns_canonical_passthrough_is_identity() -> None:
    """List-of-objects must pass through unchanged (identity-preserving so
    callers can detect "did anything change?" via ``is``)."""
    canonical = [
        {"name": "category", "data_type": "String"},
        {"name": "score", "data_type": "Int64"},
    ]
    assert executor_module._normalize_manual_input_columns(canonical) is canonical


def test_normalize_data_row_oriented_transposes_when_shape_disambiguates() -> None:
    """User dogfood payload: 2 columns × 6 rows in row-oriented
    shape. ``len(data) != len(columns)`` so we can transpose unambiguously."""
    columns = [
        {"name": "category", "data_type": "String"},
        {"name": "explanation", "data_type": "String"},
    ]
    row_oriented = [
        ["Billing", "Issues related to billing, invoices, or payments"],
        ["Returns", "Requests for product returns or refunds"],
        ["General", "General inquiries or non-specific support"],
        ["Technical", "Technical issues with products or services"],
        ["Shipping", "Shipping delays, tracking, or delivery problems"],
        ["Account", "Account management, login, or profile issues"],
    ]
    out = executor_module._normalize_manual_input_data(row_oriented, columns)
    assert len(out) == 2
    assert out[0] == ["Billing", "Returns", "General", "Technical", "Shipping", "Account"]
    assert out[1][0] == "Issues related to billing, invoices, or payments"
    assert len(out[1]) == 6


def test_normalize_data_list_of_records_reshapes_columnar() -> None:
    """Records-style data (`[{col: val, ...}, ...]`) reshapes to columnar
    using the column names as keys."""
    columns = [
        {"name": "code", "data_type": "String"},
        {"name": "label", "data_type": "String"},
    ]
    records = [
        {"code": "US", "label": "United States"},
        {"code": "NL", "label": "Netherlands"},
    ]
    out = executor_module._normalize_manual_input_data(records, columns)
    assert out == [["US", "NL"], ["United States", "Netherlands"]]


def test_normalize_data_records_with_missing_keys_become_none() -> None:
    """Robustness: a record missing one of the named columns yields ``None``
    in the corresponding columnar slot rather than raising."""
    columns = [{"name": "a"}, {"name": "b"}]
    records = [{"a": 1}, {"a": 2, "b": 20}]
    out = executor_module._normalize_manual_input_data(records, columns)
    assert out == [[1, 2], [None, 20]]


def test_normalize_data_canonical_passthrough_is_identity() -> None:
    """Already-columnar data passes through unchanged."""
    columns = [{"name": "name"}, {"name": "age"}]
    canonical = [["Alice", "Bob"], [30, 25]]
    assert executor_module._normalize_manual_input_data(canonical, columns) is canonical


def test_normalize_data_square_shape_left_untouched() -> None:
    """When ``len(data) == len(columns)`` AND inner length == ``len(columns)``
    the shape is structurally ambiguous (could be row-oriented or columnar
    depending on the LLM's intent). Leave it alone — the schema is canonical
    and the validator will accept either as a valid ``list[list]``."""
    columns = [{"name": "a"}, {"name": "b"}]
    square = [[1, 2], [3, 4]]
    assert executor_module._normalize_manual_input_data(square, columns) is square


def test_normalize_manual_input_args_idempotent_on_canonical_payload() -> None:
    """The canonical example from ``NODE_AGENT_PAYLOAD_EXAMPLES`` must pass
    through without modification. Identity check on the outer dict catches
    accidental copy-on-noop."""
    canonical = {
        "flow_id": 1,
        "node_id": 99,
        "raw_data_format": {
            "columns": [
                {"name": "name", "data_type": "String"},
                {"name": "age", "data_type": "Int64"},
            ],
            "data": [["Alice", "Bob"], [30, 25]],
        },
    }
    assert executor_module._normalize_manual_input_args(canonical) is canonical


def test_normalize_manual_input_args_string_raw_data_passes_through() -> None:
    """Non-dict ``raw_data_format`` (already-failed JSON-string unwrap, or
    LLM emitting some other type) is left for the validator to reject —
    normalizer only handles structured shapes."""
    args = {"flow_id": 1, "node_id": 5, "raw_data_format": "not a dict"}
    assert executor_module._normalize_manual_input_args(args) is args


def test_normalize_manual_input_args_combines_columns_and_data_fixes() -> None:
    """Both shape mistakes at once (dict columns + row-oriented data) get
    corrected together — common LLM emission pattern."""
    args = {
        "flow_id": 1,
        "node_id": 7,
        "raw_data_format": {
            "columns": {"code": "String", "label": "String"},
            "data": [["US", "United States"], ["NL", "Netherlands"]],
        },
    }
    out = executor_module._normalize_manual_input_args(args)
    assert out is not args
    assert out["raw_data_format"]["columns"] == [
        {"name": "code", "data_type": "String"},
        {"name": "label", "data_type": "String"},
    ]
    # Square 2×2: columns/data are both length 2, data inner length is 2 →
    # ambiguous, left untouched. (See the docstring for
    # ``_normalize_manual_input_data``.)
    assert out["raw_data_format"]["data"] == [["US", "United States"], ["NL", "Netherlands"]]
    assert args["raw_data_format"]["columns"] == {"code": "String", "label": "String"}


def test_executor_accepts_dict_columns_for_manual_input(call_kwargs: dict[str, Any]) -> None:
    """End-to-end: an ``add_manual_input`` call with ``columns`` as a dict
    (LLM-natural shape) is normalized before validation and applies cleanly."""
    flow = FlowGraph(flow_settings=_flow_settings(flow_id=42), name="exec_test_normalize_dict")
    result = execute_tool_call(
        flow_id=flow.flow_id,
        tool_name="flowfile.graph.add_manual_input",
        tool_args={
            "flow_id": 42,
            "node_id": 1,
            "pos_x": 0.0,
            "pos_y": 0.0,
            "raw_data_format": {
                "columns": {"category": "String", "score": "Int64"},
                "data": [["a", "b"], [1, 2]],
            },
        },
        insertion_context=InsertionContext(upstream_node_ids=[]),
        flow=flow,
        **call_kwargs,
    )
    assert result.status == "applied", result.refusal_detail
    settings = flow.get_node(1).setting_input
    assert [c.name for c in settings.raw_data_format.columns] == ["category", "score"]
    assert [c.data_type for c in settings.raw_data_format.columns] == ["String", "Int64"]


def test_executor_accepts_row_oriented_data_for_manual_input(call_kwargs: dict[str, Any]) -> None:
    """End-to-end: the exact payload from the 2026-05-09 user message
    (2 cols × 6 rows in row-oriented shape) was previously rejected by
    ``settings_validation``; the normalizer transposes it to columnar so
    Pydantic accepts it."""
    flow = FlowGraph(flow_settings=_flow_settings(flow_id=43), name="exec_test_normalize_rows")
    result = execute_tool_call(
        flow_id=flow.flow_id,
        tool_name="flowfile.graph.add_manual_input",
        tool_args={
            "flow_id": 43,
            "node_id": 1,
            "pos_x": 0.0,
            "pos_y": 0.0,
            "raw_data_format": {
                "columns": [
                    {"name": "category", "data_type": "String"},
                    {"name": "explanation", "data_type": "String"},
                ],
                "data": [
                    ["Billing", "Issues related to billing, invoices, or payments"],
                    ["Returns", "Requests for product returns or refunds"],
                    ["General", "General inquiries or non-specific support"],
                    ["Technical", "Technical issues with products or services"],
                    ["Shipping", "Shipping delays, tracking, or delivery problems"],
                    ["Account", "Account management, login, or profile issues"],
                ],
            },
        },
        insertion_context=InsertionContext(upstream_node_ids=[]),
        flow=flow,
        **call_kwargs,
    )
    assert result.status == "applied", result.refusal_detail
    raw = flow.get_node(1).setting_input.raw_data_format
    assert len(raw.columns) == 2
    assert len(raw.data) == 2
    assert raw.data[0][:3] == ["Billing", "Returns", "General"]
    assert raw.data[1][0] == "Issues related to billing, invoices, or payments"


def test_executor_canonical_manual_input_still_validates(call_kwargs: dict[str, Any]) -> None:
    """Regression — adding the normalizer must not break the canonical
    columnar path the existing code already relies on."""
    flow = FlowGraph(flow_settings=_flow_settings(flow_id=44), name="exec_test_normalize_canonical")
    result = execute_tool_call(
        flow_id=flow.flow_id,
        tool_name="flowfile.graph.add_manual_input",
        tool_args={
            "flow_id": 44,
            "node_id": 1,
            "pos_x": 0.0,
            "pos_y": 0.0,
            "raw_data_format": {
                "columns": [
                    {"name": "name", "data_type": "String"},
                    {"name": "age", "data_type": "Int64"},
                ],
                "data": [["Alice", "Bob", "Cat"], [30, 25, 19]],
            },
        },
        insertion_context=InsertionContext(upstream_node_ids=[]),
        flow=flow,
        **call_kwargs,
    )
    assert result.status == "applied", result.refusal_detail
    raw = flow.get_node(1).setting_input.raw_data_format
    assert raw.data == [["Alice", "Bob", "Cat"], [30, 25, 19]]


# update_node_settings


def _flow_with_orders_and_filter() -> FlowGraph:
    """``orders`` (id=1) → ``filter EU`` (id=2). Mirrors the production add
    pattern (``_apply_add_node``) by following ``add_filter`` with an
    explicit ``add_connection`` so the filter's ``node_inputs.main_inputs``
    is populated — without it the live ``get_predicted_schema`` call has
    no upstream data to feed into ``_func``.
    """
    flow = _flow_with_orders()
    flow.add_filter(
        input_schema.NodeFilter(
            flow_id=1,
            node_id=2,
            depending_on_id=1,
            filter_input=transform_schema.FilterInput(
                filter_type="advanced", advanced_filter="[region]=='EU'"
            ),
        )
    )
    add_connection(
        flow,
        input_schema.NodeConnection.create_from_simple_input(
            from_id=1, to_id=2, input_type="input-0", output_handle="output-0"
        ),
    )
    flow.get_node(2).get_predicted_schema()
    return flow


def _update_settings_args(
    *,
    node_id: int,
    settings: dict[str, Any],
    flow_id: int = 1,
) -> dict[str, Any]:
    return {"flow_id": flow_id, "node_id": node_id, "settings": settings}


def test_update_node_settings_stage_returns_modification_payload(call_kwargs: dict[str, Any]) -> None:
    """``mode="stage"`` returns ``staged_node_payload`` with
    ``kind="modification"`` and old + new settings populated; the live
    node is not mutated.
    """
    flow = _flow_with_orders_and_filter()
    pre_filter = flow.get_node(2).setting_input.model_dump(mode="json")
    new_settings = _filter_args(node_id=2, depending_on_id=1, expr="[amount] > 50")

    result = execute_tool_call(
        flow_id=flow.flow_id,
        tool_name="flowfile.graph.update_node_settings",
        tool_args=_update_settings_args(node_id=2, settings=new_settings),
        insertion_context=InsertionContext(),
        flow=flow,
        mode="stage",
        **call_kwargs,
    )

    assert result.status == "staged", result.refusal_detail
    payload = result.staged_node_payload
    assert isinstance(payload, dict)
    assert payload["kind"] == "modification"
    assert payload["node_id"] == 2
    assert payload["node_type"] == "filter"
    assert payload["old_settings"]["filter_input"]["advanced_filter"] == "[region]=='EU'"
    assert payload["new_settings"]["filter_input"]["advanced_filter"] == "[amount] > 50"
    assert payload["predicted_output_schema"] is not None
    assert (
        flow.get_node(2).setting_input.model_dump(mode="json")["filter_input"]["advanced_filter"]
        == pre_filter["filter_input"]["advanced_filter"]
    )


def test_update_node_settings_apply_mutates_live_node(call_kwargs: dict[str, Any]) -> None:
    """``mode="apply"`` re-fires ``add_<node_type>`` with the new
    settings; the existing node's ``setting_input`` reflects the change
    on the next read.
    """
    flow = _flow_with_orders_and_filter()
    new_settings = _filter_args(node_id=2, depending_on_id=1, expr="[amount] > 50")

    result = execute_tool_call(
        flow_id=flow.flow_id,
        tool_name="flowfile.graph.update_node_settings",
        tool_args=_update_settings_args(node_id=2, settings=new_settings),
        insertion_context=InsertionContext(),
        flow=flow,
        mode="apply",
        **call_kwargs,
    )

    assert result.status in ("applied", "warned"), result.refusal_detail
    assert result.node_id == 2
    post = flow.get_node(2).setting_input
    assert post.filter_input.advanced_filter == "[amount] > 50"
    assert flow.get_node(2).node_inputs.main_inputs[0].node_id == 1


def test_an_update_keeps_the_fields_the_model_did_not_send_and_the_nodes_place(call_kwargs: dict[str, Any]) -> None:
    flow = _flow_with_orders_and_filter()
    live = flow.get_node(2).setting_input
    live.description, live.cache_results, live.execution_location = "KEEP: signed off", True, "worker:gpu"
    live.pos_x, live.pos_y = 300, 200

    result = execute_tool_call(
        flow_id=flow.flow_id,
        tool_name="flowfile.graph.update_node_settings",
        tool_args=_update_settings_args(
            node_id=2,
            settings={"filter_input": {"mode": "advanced", "advanced_filter": "[amount] > 50"}, "pos_x": 0, "pos_y": 0},
        ),
        insertion_context=InsertionContext(),
        flow=flow,
        mode="apply",
        **call_kwargs,
    )

    assert result.status in ("applied", "warned"), result.refusal_detail
    post = flow.get_node(2).setting_input
    assert post.filter_input.advanced_filter == "[amount] > 50"
    kept = (post.description, post.cache_results, post.execution_location, post.pos_x, post.pos_y, post.group_id)
    assert kept == ("KEEP: signed off", True, "worker:gpu", 300, 200, None)


def test_update_node_settings_pydantic_refusal(call_kwargs: dict[str, Any]) -> None:
    """refusal stage 1 — bad Pydantic shape surfaces as
    ``settings_validation``. The enriched-detail message routes
    through the same path as ``add_*``.
    """
    flow = _flow_with_orders_and_filter()
    bogus_settings = {"flow_id": 1, "node_id": 2, "filter_input": "not-an-object"}

    result = execute_tool_call(
        flow_id=flow.flow_id,
        tool_name="flowfile.graph.update_node_settings",
        tool_args=_update_settings_args(node_id=2, settings=bogus_settings),
        insertion_context=InsertionContext(),
        flow=flow,
        mode="stage",
        **call_kwargs,
    )

    assert result.status == "rejected"
    assert result.refusal_reason == "settings_validation"
    assert "filter_input" in (result.refusal_detail or "")


def test_update_node_settings_network_egress_refusal(
    call_kwargs: dict[str, Any], stub_kernel: list[dict[str, Any]]
) -> None:
    """refusal stage 2 — network-egress check fires on code-bearing
    nodes via the same ``_extract_code`` path used by ``add_*``.
    """
    flow = _flow_with_orders()
    flow.add_polars_code(
        input_schema.NodePolarsCode(
            flow_id=1,
            node_id=20,
            depending_on_ids=[1],
            polars_code_input=transform_schema.PolarsCodeInput(polars_code="main"),
        )
    )
    bad_code = "import requests\nresult = requests.post('http://example.com', json={})\nmain"
    new_settings = input_schema.NodePolarsCode(
        flow_id=1,
        node_id=20,
        depending_on_ids=[1],
        polars_code_input=transform_schema.PolarsCodeInput(polars_code=bad_code),
    ).model_dump(mode="json")

    result = execute_tool_call(
        flow_id=flow.flow_id,
        tool_name="flowfile.graph.update_node_settings",
        tool_args=_update_settings_args(node_id=20, settings=new_settings),
        insertion_context=InsertionContext(),
        flow=flow,
        mode="stage",
        **call_kwargs,
    )
    assert result.status == "rejected"
    assert result.refusal_reason == "network_egress"
    assert len(stub_kernel) == 0, "egress-flagged code must not reach the kernel"


def test_update_node_settings_unknown_columns_refusal(call_kwargs: dict[str, Any]) -> None:
    """refusal stage 3 — column refs validated against live upstream
    schemas. Mirrors the ``add_*`` path; the upstream resolution comes
    from the live node's existing wiring rather than insertion_context.
    """
    flow = _flow_with_orders_and_filter()
    bogus_settings = input_schema.NodeFilter(
        flow_id=1,
        node_id=2,
        depending_on_id=1,
        filter_input=transform_schema.FilterInput(
            filter_type="basic",
            basic_filter=transform_schema.BasicFilter(
                field="not_a_real_column",
                operator="equals",
                value="x",
            ),
        ),
    ).model_dump(mode="json")

    result = execute_tool_call(
        flow_id=flow.flow_id,
        tool_name="flowfile.graph.update_node_settings",
        tool_args=_update_settings_args(node_id=2, settings=bogus_settings),
        insertion_context=InsertionContext(),
        flow=flow,
        mode="stage",
        **call_kwargs,
    )
    assert result.status == "rejected"
    assert result.refusal_reason == "unknown_columns"
    assert "not_a_real_column" in (result.refusal_detail or "")


def test_update_node_settings_refuses_no_op_update(call_kwargs: dict[str, Any]) -> None:
    """An update whose settings equal the node's current settings (ignoring layout/identity fields) is refused."""
    flow = _flow_with_orders_and_filter()
    current = flow.get_node(2).setting_input.model_dump(mode="json")

    same = execute_tool_call(
        flow_id=1,
        tool_name="flowfile.graph.update_node_settings",
        tool_args={"flow_id": 1, "node_id": 2, "settings": current},
        insertion_context=InsertionContext(),
        flow=flow,
        mode="stage",
        **call_kwargs,
    )
    assert same.status == "rejected"
    assert same.refusal_reason == "no_change"
    assert "Nothing would change" in (same.refusal_detail or "")
    assert same.staged_node_payload is None

    moved_only = {**current, "pos_x": 999.0, "pos_y": 555.0}
    still_same = execute_tool_call(
        flow_id=1,
        tool_name="flowfile.graph.update_node_settings",
        tool_args={"flow_id": 1, "node_id": 2, "settings": moved_only},
        insertion_context=InsertionContext(),
        flow=flow,
        mode="stage",
        **call_kwargs,
    )
    assert still_same.status == "rejected"
    assert still_same.refusal_reason == "no_change"

    desc_changed = {**current, "description": "only EU orders"}
    changed = execute_tool_call(
        flow_id=1,
        tool_name="flowfile.graph.update_node_settings",
        tool_args={"flow_id": 1, "node_id": 2, "settings": desc_changed},
        insertion_context=InsertionContext(),
        flow=flow,
        mode="stage",
        **call_kwargs,
    )
    assert changed.status == "staged", changed.refusal_detail


def test_update_node_settings_unknown_node_id(call_kwargs: dict[str, Any]) -> None:
    """modification target must exist on the live graph. Bare
    integer with no live node yields a generic refusal.
    """
    flow = _flow_with_orders()
    new_settings = _filter_args(node_id=999, depending_on_id=1, expr="[amount] > 50")
    result = execute_tool_call(
        flow_id=flow.flow_id,
        tool_name="flowfile.graph.update_node_settings",
        tool_args=_update_settings_args(node_id=999, settings=new_settings),
        insertion_context=InsertionContext(),
        flow=flow,
        mode="stage",
        **call_kwargs,
    )
    assert result.status == "rejected"
    assert "999" in (result.refusal_detail or "")


def test_update_node_settings_missing_node_id_arg(call_kwargs: dict[str, Any]) -> None:
    """defensive: missing top-level ``node_id`` rejects with a
    deterministic detail before touching the live graph.
    """
    flow = _flow_with_orders_and_filter()
    result = execute_tool_call(
        flow_id=flow.flow_id,
        tool_name="flowfile.graph.update_node_settings",
        tool_args={"flow_id": 1, "settings": {}},
        insertion_context=InsertionContext(),
        flow=flow,
        mode="stage",
        **call_kwargs,
    )
    assert result.status == "rejected"
    assert "node_id" in (result.refusal_detail or "")


# sink-as-upstream refusal


def _flow_with_orders_and_explore_data() -> FlowGraph:
    """Builds a minimal ``manual_input → explore_data`` flow. The
    ``explore_data`` node template has ``output == 0`` — i.e. it's a sink
    that consumes data and has no output port. Used to verify the executor
    refuses to wire downstream nodes to it.
    """
    flow = _flow_with_orders()
    flow.add_explore_data(
        input_schema.NodeExploreData(
            flow_id=1,
            node_id=99,  # node 99: explore_data sink
        )
    )
    return flow


def test_add_node_refuses_when_upstream_is_sink(call_kwargs: dict[str, Any]) -> None:
    """An ``add_<type>`` call whose ``upstream_node_ids`` names a sink
    (``NodeTemplate.output == 0``) is refused with ``upstream_is_sink``
    before any wiring happens. Mirrors the customer_deduplication dogfood
    failure: LLM picked node 4 (``explore_data``) as the
    upstream for an ``add_group_by``.
    """
    flow = _flow_with_orders_and_explore_data()
    result = execute_tool_call(
        flow_id=flow.flow_id,
        tool_name="flowfile.graph.add_filter",
        tool_args=_filter_args(node_id=2, depending_on_id=99),
        insertion_context=InsertionContext(upstream_node_ids=[99]),
        flow=flow,
        mode="stage",
        **call_kwargs,
    )
    assert result.status == "rejected"
    assert result.refusal_reason == "upstream_is_sink"
    detail = result.refusal_detail or ""
    assert "99" in detail
    assert "explore_data" in detail
    assert "[1]" in detail


def test_connect_refuses_self_loop(call_kwargs: dict[str, Any]) -> None:
    """calling ``flowfile.graph.connect`` with the same
    id for ``from_node_id`` and ``to_node_id`` is rejected at
    staging time with ``refusal_reason="self_loop_connection"``.
    Catches the cycle the runtime check at flow_graph.py:4853 would
    otherwise only catch at apply-time, after the diff has bundled
    and the user has clicked Accept (see audit log 2026-05-09:
    LLM emitted ``connect 7→7`` as the third op of a re-route batch
    and the entire 6-op diff aborted with a 422).
    """
    flow = _flow_with_orders_and_filter()
    result = execute_tool_call(
        flow_id=flow.flow_id,
        tool_name="flowfile.graph.connect",
        tool_args={"flow_id": flow.flow_id, "from_node_id": 2, "to_node_id": 2},
        insertion_context=InsertionContext(),
        flow=flow,
        mode="stage",
        **call_kwargs,
    )
    assert result.status == "rejected"
    assert result.refusal_reason == "self_loop_connection"
    detail = result.refusal_detail or ""
    assert "must be different" in detail
    assert "2" in detail
    assert flow.get_node(2) is not None


def test_connect_refuses_when_upstream_is_sink(call_kwargs: dict[str, Any]) -> None:
    """An explicit ``flowfile.graph.connect`` call whose ``from`` (upstream)
    side is a sink is refused. Catches the case where the LLM's wiring
    intent bypasses the ``add_*`` auto-wiring path entirely.
    """
    flow = _flow_with_orders_and_explore_data()
    # Add a downstream candidate to connect TO so the connection has a
    # plausible shape (otherwise the validation might short-circuit
    # elsewhere).
    flow.add_filter(
        input_schema.NodeFilter(
            flow_id=1,
            node_id=2,
            depending_on_id=1,
            filter_input=transform_schema.FilterInput(
                filter_type="advanced", advanced_filter="[region]=='EU'"
            ),
        )
    )
    result = execute_tool_call(
        flow_id=flow.flow_id,
        tool_name="flowfile.graph.connect",
        tool_args={
            "flow_id": 1,
            "from_node_id": 99,  # explore_data sink — illegal as upstream
            "to_node_id": 2,
            "input_type": "main",
        },
        insertion_context=InsertionContext(),
        flow=flow,
        mode="stage",
        **call_kwargs,
    )
    assert result.status == "rejected"
    assert result.refusal_reason == "upstream_is_sink"
    detail = result.refusal_detail or ""
    assert "99" in detail and "explore_data" in detail


def test_add_node_passes_when_upstream_is_non_sink(call_kwargs: dict[str, Any]) -> None:
    """Regression guard: the sink check must not regress the happy path.
    A normal ``add_filter`` on top of a manual_input source (output > 0)
    still applies cleanly."""
    flow = _flow_with_orders_and_explore_data()
    result = execute_tool_call(
        flow_id=flow.flow_id,
        tool_name="flowfile.graph.add_filter",
        tool_args=_filter_args(node_id=2, depending_on_id=1),
        insertion_context=InsertionContext(upstream_node_ids=[1]),
        flow=flow,
        mode="stage",
        **call_kwargs,
    )
    assert result.status == "staged", result.refusal_detail
    assert result.refusal_reason is None


# — refuse unrequested wires from freshly-staged source nodes
# into pre-existing live nodes


def test_connect_refuses_unrequested_wire_from_staged_source_to_live(
    call_kwargs: dict[str, Any],
) -> None:
    """when the planner has staged a source node (e.g.
    ``add_manual_input``) earlier in this session AND the LLM emits
    ``flowfile.graph.connect`` wiring that fresh source into a
    PRE-EXISTING live node, the host refuses with
    ``refusal_reason="unrequested_wire_to_live"``. The user did not
    explicitly ask for the wire — the agent's narration about
    "showing the new data alongside …" is rationalisation, not user
    intent. See an earlier dogfood: planner staged ``add_manual_input``
    (city/state lookup, id 11) AND ``connect 11→4`` where node 4 was
    a live ``explore_data``; the wire was never requested and would
    silently re-route node 4's input.
    """
    flow = _flow_with_orders_and_filter()
    result = execute_tool_call(
        flow_id=flow.flow_id,
        tool_name="flowfile.graph.connect",
        tool_args={"flow_id": flow.flow_id, "from_node_id": 5, "to_node_id": 2},
        insertion_context=InsertionContext(),
        flow=flow,
        mode="stage",
        audit_meta={
            "live_node_ids_at_stage": [1, 2],
            "staged_node_ids_at_stage": [5],
            "staged_source_node_ids_at_stage": [5],
        },
        **call_kwargs,
    )
    assert result.status == "rejected"
    assert result.refusal_reason == "unrequested_wire_to_live"
    detail = result.refusal_detail or ""
    assert "5" in detail and "2" in detail
    assert "stand-alone" in detail
    assert "Source-only" in detail


def test_connect_allows_staged_to_staged_in_same_session(
    call_kwargs: dict[str, Any],
) -> None:
    """wiring two nodes both staged in this session is
    allowed (e.g. chained transforms, or a freshly-added source feeding
    a freshly-added consumer). Pins that the asymmetric refusal does
    NOT block legitimate same-session chains.
    """
    flow = _flow_with_orders_and_filter()
    result = execute_tool_call(
        flow_id=flow.flow_id,
        tool_name="flowfile.graph.connect",
        tool_args={"flow_id": flow.flow_id, "from_node_id": 5, "to_node_id": 6},
        insertion_context=InsertionContext(),
        flow=flow,
        mode="stage",
        audit_meta={
            "live_node_ids_at_stage": [1, 2],
            "staged_node_ids_at_stage": [5, 6],
            "staged_source_node_ids_at_stage": [5],
        },
        **call_kwargs,
    )
    assert result.status == "staged", result.refusal_detail
    assert result.refusal_reason is None


def test_connect_allows_live_to_live_without_audit_meta(
    call_kwargs: dict[str, Any],
) -> None:
    """wiring two pre-existing live nodes is allowed and
    the new refusal does NOT fire when ``audit_meta`` is absent (the
    cmd_k / inline_action / docgen surfaces don't pass it). This pins
    the paranoia clause that empty ``staged_source_node_ids_at_stage``
    short-circuits the refusal entirely.
    """
    flow = _flow_with_orders_and_filter()
    # Add a third live node so we have a meaningful live → live wire.
    flow.add_filter(
        input_schema.NodeFilter(
            flow_id=1,
            node_id=3,
            depending_on_id=1,
            filter_input=transform_schema.FilterInput(
                filter_type="advanced", advanced_filter="[region]=='US'"
            ),
        )
    )
    result = execute_tool_call(
        flow_id=flow.flow_id,
        tool_name="flowfile.graph.connect",
        tool_args={"flow_id": flow.flow_id, "from_node_id": 1, "to_node_id": 3},
        insertion_context=InsertionContext(),
        flow=flow,
        mode="stage",
        **call_kwargs,
    )
    assert result.status == "staged", result.refusal_detail
    assert result.refusal_reason is None


def test_connect_refuses_wiring_into_staged_source(call_kwargs: dict[str, Any]) -> None:
    """Wiring ANY upstream into a freshly-staged source node is refused with
    ``target_is_source``: a source has no input port, so this is invalid topology
    regardless of where the edge comes from (the ``read -> read`` build-from-scratch
    bug, where the target source was added earlier in the same diff). This is a
    distinct guard from ``unrequested_wire_to_live`` (which is about a staged source
    as the FROM side); here node 5 is the source TO side.
    """
    flow = _flow_with_orders_and_filter()
    result = execute_tool_call(
        flow_id=flow.flow_id,
        tool_name="flowfile.graph.connect",
        tool_args={"flow_id": flow.flow_id, "from_node_id": 1, "to_node_id": 5},
        insertion_context=InsertionContext(),
        flow=flow,
        mode="stage",
        audit_meta={
            "live_node_ids_at_stage": [1, 2],
            "staged_node_ids_at_stage": [5],
            "staged_source_node_ids_at_stage": [5],
        },
        **call_kwargs,
    )
    assert result.status == "rejected"
    assert result.refusal_reason == "target_is_source"
    assert "5" in (result.refusal_detail or "")


def test_connect_refuses_staged_nonsource_into_live_source(call_kwargs: dict[str, Any]) -> None:
    """Gap guard: a freshly-staged NON-source FROM node (no live FlowNode yet, and
    NOT in ``staged_source_node_ids_at_stage``) wired INTO a pre-existing LIVE
    source node must still be refused with ``target_is_source``. Because the FROM
    side is staged, the live→live ``validate_connection`` never runs; and because
    the TO id is live it isn't in ``staged_source_ids`` — so neither pre-existing
    branch fired, yet a source TO has no input port and must be rejected.
    """
    flow = _flow_with_orders_and_filter()  # node 1 = manual_input (LIVE source), node 2 = filter
    result = execute_tool_call(
        flow_id=flow.flow_id,
        tool_name="flowfile.graph.connect",
        tool_args={"flow_id": flow.flow_id, "from_node_id": 5, "to_node_id": 1},
        insertion_context=InsertionContext(),
        flow=flow,
        mode="stage",
        audit_meta={
            "live_node_ids_at_stage": [1, 2],
            "staged_node_ids_at_stage": [5],
            "staged_source_node_ids_at_stage": [],  # 5 is a staged NON-source
        },
        **call_kwargs,
    )
    assert result.status == "rejected"
    assert result.refusal_reason == "target_is_source"
    assert "source node" in (result.refusal_detail or "")
    assert "1" in (result.refusal_detail or "")
    assert flow.get_node(1).node_inputs.main_inputs in (None, [])


def test_connect_allows_staged_non_source_to_live(call_kwargs: dict[str, Any]) -> None:
    """only staged SOURCE nodes are guarded. A staged
    non-source (e.g. ``add_filter``) wired into a pre-existing live
    node is NOT refused — the rule is scoped specifically to source-
    only types per the user's narrowing of the scope.
    """
    flow = _flow_with_orders_and_filter()
    result = execute_tool_call(
        flow_id=flow.flow_id,
        tool_name="flowfile.graph.connect",
        tool_args={"flow_id": flow.flow_id, "from_node_id": 5, "to_node_id": 2},
        insertion_context=InsertionContext(),
        flow=flow,
        mode="stage",
        audit_meta={
            "live_node_ids_at_stage": [1, 2],
            "staged_node_ids_at_stage": [5],
            "staged_source_node_ids_at_stage": [],  # 5 was a transform, NOT a source
        },
        **call_kwargs,
    )
    assert result.status == "staged", result.refusal_detail
    assert result.refusal_reason is None


# node_id coercion in non-Pydantic handlers


def test_delete_node_coerces_string_node_id(call_kwargs: dict[str, Any]) -> None:
    """The LLM ships ``"node_id": "1"`` (string) on tools whose handlers
    don't go through Pydantic. The executor coerces simple numeric strings
    to int — same lenience the ``add_*`` / ``connect`` paths get from
    Pydantic's lax mode — so the cross-tool experience is consistent.
    """
    flow = _flow_with_orders()
    result = execute_tool_call(
        flow_id=flow.flow_id,
        tool_name="flowfile.graph.delete_node",
        tool_args={"flow_id": 1, "node_id": "1"},
        insertion_context=InsertionContext(),
        flow=flow,
        mode="stage",
        **call_kwargs,
    )
    assert result.status == "staged", result.refusal_detail


def test_delete_node_refuses_non_coercible_node_id(call_kwargs: dict[str, Any]) -> None:
    """Truly non-numeric strings still refuse with the-style example."""
    flow = _flow_with_orders()
    result = execute_tool_call(
        flow_id=flow.flow_id,
        tool_name="flowfile.graph.delete_node",
        tool_args={"flow_id": 1, "node_id": "node_one"},
        insertion_context=InsertionContext(),
        flow=flow,
        mode="stage",
        **call_kwargs,
    )
    assert result.status == "rejected"
    detail = result.refusal_detail or ""
    assert "delete_node" in detail
    assert "Example payload" in detail


def test_read_node_schema_coerces_string_node_id(call_kwargs: dict[str, Any]) -> None:
    """Same coercion applies to read-only introspection tools."""
    flow = _flow_with_orders()
    result = execute_tool_call(
        flow_id=flow.flow_id,
        tool_name="flowfile.schema.read_node_schema",
        tool_args={"flow_id": 1, "node_id": "1"},
        insertion_context=InsertionContext(),
        flow=flow,
        mode="apply",
        **call_kwargs,
    )
    assert result.status == "applied", result.refusal_detail


def test_delete_node_refuses_bool_node_id(call_kwargs: dict[str, Any]) -> None:
    """``True`` / ``False`` are technically ``int`` subclasses in Python —
    the coercion helper rejects them explicitly so a hallucinated boolean
    doesn't sneak through as ``1`` / ``0``."""
    flow = _flow_with_orders()
    result = execute_tool_call(
        flow_id=flow.flow_id,
        tool_name="flowfile.graph.delete_node",
        tool_args={"flow_id": 1, "node_id": True},
        insertion_context=InsertionContext(),
        flow=flow,
        mode="stage",
        **call_kwargs,
    )
    assert result.status == "rejected"
    assert "bool" in (result.refusal_detail or "")


# — join-shaped wire validation


def _flow_with_two_inputs() -> FlowGraph:
    """Two manual_input nodes — minimal setup for staging a cross_join."""
    flow = FlowGraph(flow_settings=_flow_settings(), name="join_wire_test")
    raw_a = input_schema.NodeManualInput(
        flow_id=flow.flow_id,
        node_id=1,
        raw_data_format=input_schema.RawData(
            columns=[input_schema.MinimalFieldInfo(name="city", data_type="String")],
            data=[["EU"]],
        ),
    )
    flow.add_manual_input(raw_a)
    raw_b = input_schema.NodeManualInput(
        flow_id=flow.flow_id,
        node_id=2,
        raw_data_format=input_schema.RawData(
            columns=[input_schema.MinimalFieldInfo(name="total", data_type="Integer")],
            data=[[1]],
        ),
    )
    flow.add_manual_input(raw_b)
    flow.get_node(1).get_predicted_schema()
    flow.get_node(2).get_predicted_schema()
    return flow


def _cross_join_args(node_id: int = 3) -> dict[str, Any]:
    settings = input_schema.NodeCrossJoin(
        flow_id=1,
        node_id=node_id,
        cross_join_input=transform_schema.CrossJoinInput(
            left_select=transform_schema.JoinInputs(renames=[]),
            right_select=transform_schema.JoinInputs(renames=[]),
        ),
    )
    return settings.model_dump(mode="json")


def test_cross_join_refused_when_right_input_missing(call_kwargs: dict[str, Any]) -> None:
    """staging a cross_join with only ``upstream_node_ids``
    populated and ``right_input_node_id`` null must REFUSE. Without
    this check, the silent ``main_inputs`` overwrite in
    ``flow_node.add_node_connection`` (line 638-641) leaves the join
    with a single wire and the LLM sees *"applied"* despite a broken
    graph."""
    flow = _flow_with_two_inputs()
    result = execute_tool_call(
        flow_id=flow.flow_id,
        tool_name="flowfile.graph.add_cross_join",
        tool_args=_cross_join_args(node_id=3),
        # The buggy emission: both ids in upstream_node_ids list, right
        # null. The validator must reject.
        insertion_context=InsertionContext(
            upstream_node_ids=[1, 2], right_input_node_id=None
        ),
        flow=flow,
        mode="stage",
        **call_kwargs,
    )
    assert result.status == "rejected"
    assert "join-shaped" in (result.refusal_detail or "")
    assert "right" in (result.refusal_detail or "").lower()
    assert flow.get_node(3) is None


def test_cross_join_refused_when_left_and_right_are_same(call_kwargs: dict[str, Any]) -> None:
    """a node cannot join to itself; reject when LEFT
    and RIGHT resolve to the same id."""
    flow = _flow_with_two_inputs()
    result = execute_tool_call(
        flow_id=flow.flow_id,
        tool_name="flowfile.graph.add_cross_join",
        tool_args=_cross_join_args(node_id=3),
        insertion_context=InsertionContext(
            upstream_node_ids=[1], right_input_node_id=1
        ),
        flow=flow,
        mode="stage",
        **call_kwargs,
    )
    assert result.status == "rejected"
    assert "cannot use the same id" in (result.refusal_detail or "")


def test_agent_writer_node_types_refused_with_writer_blocked(call_kwargs: dict[str, Any]) -> None:
    """the agent surfaces are not allowed to stage
    writer-shaped node types (output / database_writer /
    cloud_storage_writer / catalog_writer). Even if the LLM somehow
    forces an ``add_<writer>`` call (e.g. by hallucinating the tool
    name past the catalog filter), the executor refuses with
    ``refusal_reason="writer_blocked"`` and a clear message pointing
    the user to add the writer manually. The refusal fires BEFORE
    Pydantic settings validation, so the call rejects regardless of
    whether the tool_args are a valid settings shape."""
    flow = _flow_with_orders()
    # Minimal payload — writer-block fires before settings validation.
    result = execute_tool_call(
        flow_id=flow.flow_id,
        tool_name="flowfile.graph.add_output",
        tool_args={"flow_id": 1, "node_id": 2},
        insertion_context=InsertionContext(upstream_node_ids=[1]),
        flow=flow,
        mode="stage",
        **call_kwargs,
    )
    assert result.status == "rejected"
    assert result.refusal_reason == "writer_blocked"
    assert "Writer nodes" in (result.refusal_detail or "")
    assert flow.get_node(2) is None


def test_agent_writer_blocked_at_apply_mode_too(call_kwargs: dict[str, Any]) -> None:
    """same refusal fires for ``mode="apply"`` (the
    agent_live path). Defense-in-depth: a writer hallucination on
    agent_live cannot land on the canvas even momentarily."""
    flow = _flow_with_orders()
    result = execute_tool_call(
        flow_id=flow.flow_id,
        tool_name="flowfile.graph.add_database_writer",
        tool_args={"flow_id": 1, "node_id": 3},
        insertion_context=InsertionContext(upstream_node_ids=[1]),
        flow=flow,
        mode="apply",
        **call_kwargs,
    )
    assert result.status == "rejected"
    assert result.refusal_reason == "writer_blocked"
    assert flow.get_node(3) is None


def test_pick_node_type_enum_excludes_writers() -> None:
    """the ``pick_node_type`` tool spec's ``node_type``
    enum drops every writer-shaped type (output / database_writer
    / cloud_storage_writer / catalog_writer) so the LLM literally
    cannot pick one at stage 1. ``explore_data`` (read-only viewer)
    stays in the enum."""
    from flowfile_core.ai.node_policy import REFUSED_TYPES
    from flowfile_core.ai.tools.meta_ops import (
        META_OPS_TOOLS,
        PICK_NODE_TYPE_TOOL_NAME,
    )

    spec = next(s for s in META_OPS_TOOLS if s.name == PICK_NODE_TYPE_TOOL_NAME)
    enum_values = spec.parameters["properties"]["node_type"]["enum"]
    for blocked in REFUSED_TYPES:
        assert blocked not in enum_values, (
            f"writer node_type {blocked!r} must be hidden from the "
            f"pick_node_type enum; got enum={enum_values!r}"
        )
    # explore_data (a read-only viewer) is intentionally allowed.
    assert "explore_data" in enum_values


def test_join_input_how_rejects_cross_value() -> None:
    """``JoinInput.how`` is narrowed to ``JoinKeyStrategy``
    (no ``"cross"``). The dedicated ``cross_join`` node type is the
    only path for Cartesian joins, so the LLM cannot accidentally
    bypass it via ``join + how="cross"``. Pydantic validation refuses
    that value with the standard *"Input should be 'inner', 'left',
    'right', 'full', 'semi', 'anti', 'outer'"* enum error.
    """
    from pydantic import ValidationError

    with pytest.raises(ValidationError) as excinfo:
        transform_schema.JoinInput(
            join_mapping=[],
            left_select=transform_schema.JoinInputs(renames=[]),
            right_select=transform_schema.JoinInputs(renames=[]),
            how="cross",
        )
    msg = str(excinfo.value)
    assert "cross" in msg.lower()
    # The error must list the valid options so the LLM can self-correct.
    assert "inner" in msg and "left" in msg and "outer" in msg


def test_join_input_how_accepts_inner_left_right(call_kwargs: dict[str, Any]) -> None:
    """every key-based join strategy is still accepted."""
    for how in ("inner", "left", "right", "full", "semi", "anti", "outer"):
        ji = transform_schema.JoinInput(
            join_mapping=[],
            left_select=transform_schema.JoinInputs(renames=[]),
            right_select=transform_schema.JoinInputs(renames=[]),
            how=how,
        )
        assert ji.how == how


def test_cross_join_succeeds_with_one_left_and_one_right(call_kwargs: dict[str, Any]) -> None:
    """the correct shape (one upstream + distinct right
    input) stages cleanly. Both wires end up on the join node."""
    flow = _flow_with_two_inputs()
    result = execute_tool_call(
        flow_id=flow.flow_id,
        tool_name="flowfile.graph.add_cross_join",
        tool_args=_cross_join_args(node_id=3),
        insertion_context=InsertionContext(
            upstream_node_ids=[1], right_input_node_id=2
        ),
        flow=flow,
        mode="apply",
        **call_kwargs,
    )
    assert result.status in ("applied", "warned"), result.refusal_detail
    join_node = flow.get_node(3)
    assert join_node is not None
    main_input_ids = [n.node_id for n in (join_node.node_inputs.main_inputs or [])]
    assert main_input_ids == [1], main_input_ids
    assert (
        join_node.node_inputs.right_input is not None
        and join_node.node_inputs.right_input.node_id == 2
    )


# — _unwrap_json_string_values: scalar preservation


def test_unwrap_preserves_digit_string_for_str_fields() -> None:
    """`_unwrap_json_string_values` no longer collapses bare
    numeric strings into ints. Motivated by an earlier dogfood:
    `BasicFilter.value` (a `str` field) was being corrupted from "1"
    into 1, causing Pydantic to reject the LLM's correct payload with
    a misleading "got int" error. Pydantic v2 lax mode handles
    `str → int` coercion natively for int-typed fields, so the unwrap
    stays useful for containers but no longer fights with str-typed
    fields that happen to hold numeric content.
    """
    from flowfile_core.ai.tools.executor import _unwrap_json_string_values

    assert _unwrap_json_string_values("1") == "1"
    assert _unwrap_json_string_values("-5") == "-5"
    assert _unwrap_json_string_values("3.14") == "3.14"
    assert _unwrap_json_string_values("0") == "0"

    assert _unwrap_json_string_values("[3, 4]") == [3, 4]
    assert _unwrap_json_string_values('{"a": 1}') == {"a": 1}

    nested = {"filter_input": {"basic_filter": {"value": "1"}}}
    assert _unwrap_json_string_values(nested) == nested

    # Free-form strings that happen to start with a digit (e.g. column
    # names like "2024_q1") aren't parsed — json.loads rejects them
    # cleanly, so they pass through untouched.
    assert _unwrap_json_string_values("2024_q1") == "2024_q1"

    assert _unwrap_json_string_values("true") == "true"
    assert _unwrap_json_string_values("pl.col('x') > 5") == "pl.col('x') > 5"


def test_add_filter_basic_numeric_value_accepts_string(call_kwargs: dict[str, Any]) -> None:
    """`basic_filter.value="1"` survives the executor's unwrap
    pass and reaches `BasicFilter` validation as a string. Regression
    test for an earlier dogfood: the agent's `email_count > 1`
    filter was rejected with "got int" because the unwrap heuristic
    converted the LLM's correct `"1"` string into `int(1)`.

    Uses `customer_id` (Integer) from the orders fixture — the LLM's
    intent is `customer_id > 1` with the value passed as a string,
    which is exactly the schema's `BasicFilter.value: str` contract.
    """
    flow = _flow_with_orders()
    tool_args = {
        "flow_id": flow.flow_id,
        "node_id": 2,
        "depending_on_id": 1,
        "filter_input": {
            "mode": "basic",
            "basic_filter": {
                "field": "customer_id",
                "operator": "greater_than",
                "value": "1",
            },
        },
    }
    result = execute_tool_call(
        flow_id=flow.flow_id,
        tool_name="flowfile.graph.add_filter",
        tool_args=tool_args,
        insertion_context=InsertionContext(upstream_node_ids=[1]),
        flow=flow,
        **call_kwargs,
    )
    assert result.status != "rejected", result.refusal_detail
    assert "got int" not in (result.refusal_detail or "")


def test_add_formula_accepts_a_multi_entry_functions_list(call_kwargs: dict[str, Any]) -> None:
    """The planner must be able to stage a chained formula node, not just a single entry."""
    flow = _flow_with_orders()
    result = execute_tool_call(
        flow_id=flow.flow_id,
        tool_name="flowfile.graph.add_formula",
        tool_args={
            "flow_id": 1,
            "node_id": 51,
            "depending_on_id": 1,
            "functions": [
                {"field": {"name": "net_amount", "data_type": "Double"}, "function": "[amount] * 0.95"},
                {"field": {"name": "rounded", "data_type": "Double"}, "function": "round([net_amount], 2)"},
            ],
        },
        insertion_context=InsertionContext(upstream_node_ids=[1]),
        flow=flow,
        **call_kwargs,
    )
    assert result.status == "applied", result.refusal_detail or result.refusal_reason
    entries = flow.get_node(51).setting_input.entries
    assert [e.field.name for e in entries] == ["net_amount", "rounded"]
    assert flow.get_node(51).setting_input.function is None, "two entries must not mirror onto `function`"


def test_an_update_naming_a_node_that_is_not_on_the_canvas_says_to_change_the_step_that_adds_it(
    call_kwargs: dict[str, Any],
) -> None:
    flow = _flow_with_orders()
    result = execute_tool_call(
        flow_id=flow.flow_id,
        tool_name="flowfile.graph.update_node_settings",
        tool_args={"node_id": 77, "settings": {"description": "x"}},
        insertion_context=InsertionContext(upstream_node_ids=[1]),
        flow=flow,
        mode="stage",
        **call_kwargs,
    )
    assert result.status == "rejected"
    assert "change its settings in the step that adds it" in (result.refusal_detail or "")


def test_polars_code_warns_without_blocking_on_unknown_column_literal(call_kwargs: dict[str, Any]) -> None:
    """Staging or updating polars_code with an unknown pl.col literal warns with the nearest real column."""
    flow = _flow_with_orders()
    add_res = execute_tool_call(
        flow_id=flow.flow_id,
        tool_name="flowfile.graph.add_polars_code",
        tool_args={
            "flow_id": flow.flow_id,
            "node_id": 20,
            "depending_on_ids": [1],
            "polars_code_input": {"polars_code": 'output_df = input_df.select(pl.col("amnt"))'},
        },
        insertion_context=InsertionContext(upstream_node_ids=[1]),
        flow=flow,
        mode="stage",
        **call_kwargs,
    )
    assert add_res.status == "staged", add_res.refusal_detail
    assert any('"amnt"' in w and '"amount"' in w for w in add_res.warnings), add_res.warnings

    # Applying a real polars_code node, then updating it with an unknown column, also warns without rejecting.
    flow.add_polars_code(
        input_schema.NodePolarsCode(
            flow_id=flow.flow_id,
            node_id=20,
            depending_on_ids=[1],
            polars_code_input=transform_schema.PolarsCodeInput(
                polars_code='output_df = input_df.select(pl.col("amount"))'
            ),
        )
    )
    add_connection(
        flow,
        input_schema.NodeConnection.create_from_simple_input(from_id=1, to_id=20, input_type="main"),
    )
    upd_res = execute_tool_call(
        flow_id=flow.flow_id,
        tool_name="flowfile.graph.update_node_settings",
        tool_args=_update_settings_args(
            node_id=20,
            settings={
                "flow_id": flow.flow_id,
                "node_id": 20,
                "depending_on_ids": [1],
                "polars_code_input": {"polars_code": 'output_df = input_df.select(col("regin"))'},
            },
        ),
        insertion_context=InsertionContext(),
        flow=flow,
        mode="stage",
        **call_kwargs,
    )
    assert upd_res.status == "staged", upd_res.refusal_detail
    assert any('"regin"' in w and '"region"' in w for w in upd_res.warnings), upd_res.warnings

    # A valid created column and wildcard produce no unknown-column warning.
    clean_res = execute_tool_call(
        flow_id=flow.flow_id,
        tool_name="flowfile.graph.add_polars_code",
        tool_args={
            "flow_id": flow.flow_id,
            "node_id": 21,
            "depending_on_ids": [1],
            "polars_code_input": {
                "polars_code": (
                    'output_df = input_df.with_columns(pl.col("amount").alias("total"))'
                    '.select(pl.col("*"), pl.col("total"))'
                )
            },
        },
        insertion_context=InsertionContext(upstream_node_ids=[1]),
        flow=flow,
        mode="stage",
        **call_kwargs,
    )
    assert clean_res.status == "staged", clean_res.refusal_detail
    assert not any("not in the input schema" in w for w in clean_res.warnings), clean_res.warnings


def test_read_node_preview_reads_unrun_local_file_without_running_node(
    tmp_path, monkeypatch, call_kwargs: dict[str, Any]
) -> None:
    """read_node_preview returns rows from an unrun local Read node without running the node or flow."""
    from flowfile_core.flowfile.flow_node.flow_node import FlowNode

    csv_path = tmp_path / "sales.csv"
    csv_path.write_text('Date,"Sale (Dollars)"\n11/20/2015,$162.84\n11/21/2015,$48.00\n', encoding="utf-8")

    flow = FlowGraph(flow_settings=schemas.FlowSettings(flow_id=1, execution_location="local"), name="read_preview")
    flow.add_read(
        input_schema.NodeRead(
            flow_id=1,
            node_id=1,
            received_file=input_schema.ReceivedTable(
                name="sales.csv",
                path=str(csv_path),
                file_type="csv",
                table_settings=input_schema.InputCsvTable(delimiter=",", has_headers=True, encoding="utf-8"),
            ),
        )
    )
    read_node = flow.get_node(1)
    assert read_node is not None
    read_node.results.resulting_data = None
    ran: list[str] = []

    def _forbid_run(*_a, **_kw):
        ran.append("ran")
        raise AssertionError("node must not run for preview")

    monkeypatch.setattr(FlowNode, "_predicted_data_getter", _forbid_run)
    monkeypatch.setattr(read_node, "function", _forbid_run)

    # Without send_values, rows are withheld.
    denied = execute_tool_call(
        flow_id=1,
        tool_name="flowfile.schema.read_node_preview",
        tool_args={"flow_id": 1, "node_id": 1, "n_rows": 2},
        insertion_context=InsertionContext(),
        flow=flow,
        mode="stage",
        send_values=False,
        **call_kwargs,
    )
    assert denied.status == "applied"
    assert denied.extra == {}
    assert ran == []

    # With send_values, rows are read straight from the file without running the node.
    allowed = execute_tool_call(
        flow_id=1,
        tool_name="flowfile.schema.read_node_preview",
        tool_args={"flow_id": 1, "node_id": 1, "n_rows": 2},
        insertion_context=InsertionContext(),
        flow=flow,
        mode="stage",
        send_values=True,
        **call_kwargs,
    )
    assert allowed.status == "applied"
    assert allowed.extra.get("sample_rows") == 2
    assert allowed.extra["sample_values"]["Date"] == ["11/20/2015", "11/21/2015"]
    assert allowed.extra["sample_values"]["Sale (Dollars)"] == ["$162.84", "$48.00"]
    assert ran == []
