"""A step an agent stages is checked before the person sees it: one that cannot run is refused with the error's own
words, one that may fail is staged with a warning on the change, and a step that runs is never held back."""

from __future__ import annotations

import ast
import asyncio
import threading
from collections.abc import Iterator
from pathlib import Path
from typing import Any, get_args

import polars as pl
import pytest

from flowfile_core.ai import diff as diff_module
from flowfile_core.ai import diff_checks, diff_routes, safety, sessions
from flowfile_core.ai.agents.planner import run_planner_session
from flowfile_core.ai.command_palette import CommandPaletteInsertionContext, run_command_palette
from flowfile_core.ai.local_model import oneshot
from flowfile_core.ai.providers.base import ToolCall
from flowfile_core.ai.tools import executor, formula_check, predictor
from flowfile_core.ai.tools.executor import InsertionContext, execute_tool_call
from flowfile_core.configs import node_store
from flowfile_core.flowfile._extensions.real_time_interface import check_expression
from flowfile_core.flowfile.flow_data_engine.flow_file_column.main import FlowfileColumn
from flowfile_core.flowfile.flow_graph import FlowGraph, add_connection, connections
from flowfile_core.flowfile.node_designer import CustomNodeBase, NodeSettings, Section, TextInput
from flowfile_core.schemas import input_schema, schemas
from tests.ai.fake_providers import ScriptedProvider

_FLOW_ID = 9917
_ADD = "flowfile.graph.add_"
_UPDATE = "flowfile.graph.update_node_settings"
_NOT_SAID = ("will fail", "could not be checked", "could not be read", "cannot run")

ORDERS = [
    ("order_id", "Int64"),
    ("customer_id", "Int64"),
    ("amount", "Float64"),
    ("region", "String"),
    ("signup_date", "String"),
    ("amount_txt", "String"),
    ("order_date", "Date"),
    ("jan", "Float64"),
    ("feb", "Float64"),
    ("discount_pct", "Int64"),
]
CUSTOMERS = [("id", "Int64"), ("name", "String"), ("country", "String")]
_VALUES = {"Int64": 1, "Float64": 1.5, "String": "x", "Date": "2026-01-02"}


def _manual(flow: FlowGraph, node_id: int, columns: list[tuple[str, str]]) -> None:
    raw = input_schema.RawData(
        columns=[input_schema.MinimalFieldInfo(name=name, data_type=dtype) for name, dtype in columns],
        data=[[_VALUES[dtype]] for _name, dtype in columns],
    )
    flow.add_manual_input(input_schema.NodeManualInput(flow_id=flow.flow_id, node_id=node_id, raw_data_format=raw))
    flow.get_node(node_id).get_predicted_schema()


@pytest.fixture
def flow() -> FlowGraph:
    settings = schemas.FlowSettings(
        flow_id=_FLOW_ID, execution_mode="Performance", execution_location="local", path="/tmp/test_step_checks"
    )
    graph = FlowGraph(flow_settings=settings, name="step_checks")
    _manual(graph, 1, ORDERS)
    _manual(graph, 2, CUSTOMERS)
    return graph


@pytest.fixture(autouse=True)
def _reset_stores() -> Iterator[None]:
    diff_module.clear_for_tests()
    yield
    diff_module.clear_for_tests()


def _stage(flow: FlowGraph, node_type: str, body: dict[str, Any], *, right: int | None = None, **kwargs: Any) -> Any:
    upstream = kwargs.pop("upstream", [1])
    return execute_tool_call(
        flow_id=flow.flow_id,
        tool_name=f"{_ADD}{node_type}",
        tool_args={"flow_id": flow.flow_id, "node_id": kwargs.pop("node_id", 50), **body},
        insertion_context=InsertionContext(upstream_node_ids=upstream, right_input_node_id=right),
        session_id="step-checks",
        user_id=1,
        mode="stage",
        flow=flow,
        **kwargs,
    )


def _update(flow: FlowGraph, args: dict[str, Any], **kwargs: Any) -> Any:
    return execute_tool_call(
        flow_id=flow.flow_id,
        tool_name=_UPDATE,
        tool_args=args,
        insertion_context=InsertionContext(),
        session_id="s",
        user_id=1,
        mode="stage",
        flow=flow,
        **kwargs,
    )


def _columns(result: Any) -> list[str]:
    return [column["name"] for column in result.predicted_output_schema or []]


_JOIN = {
    "join_mapping": [{"left_col": "customer_id", "right_col": "id"}],
    "left_select": {"renames": [{"old_name": "order_id"}, {"old_name": "customer_id"}]},
    "right_select": {"renames": [{"old_name": "id"}, {"old_name": "name"}]},
}
_FUZZY = {
    "join_input": {
        "join_mapping": [
            {"left_col": "region", "right_col": "name", "threshold_score": 80.0, "fuzzy_type": "levenshtein"}
        ],
        "left_select": {"renames": [{"old_name": "region"}]},
        "right_select": {"renames": [{"old_name": "name"}]},
        "how": "left",
    }
}

# node type, settings, right input
VALID_STEPS: list[tuple[str, dict[str, Any], int | None]] = [
    ("filter", {"filter_input": {"mode": "advanced", "advanced_filter": "[region] = 'EU'"}}, None),
    ("filter", {"filter_input": {"mode": "advanced", "advanced_filter": "contains([region], 'E')"}}, None),
    (
        "filter",
        {
            "filter_input": {
                "mode": "basic",
                "basic_filter": {"field": "amount", "operator": "greater_than", "value": "100"},
            }
        },
        None,
    ),
    (
        "filter",
        {"filter_input": {"mode": "basic", "basic_filter": {"field": "region", "operator": "equals", "value": "EU"}}},
        None,
    ),
    (
        "select",
        {"select_input": [{"old_name": "order_id", "new_name": "id"}, {"old_name": "amount", "keep": False}]},
        None,
    ),
    (
        "select",
        {
            "select_input": [
                {"old_name": "amount_txt", "new_name": "amount_txt", "data_type": "Float64", "data_type_change": True}
            ]
        },
        None,
    ),
    ("sort", {"sort_input": [{"column": "amount", "how": "desc"}, {"column": "region", "how": "asc"}]}, None),
    (
        "group_by",
        {
            "groupby_input": {
                "agg_cols": [
                    {"old_name": "region", "agg": "groupby"},
                    {"old_name": "amount", "agg": "sum", "new_name": "total"},
                    {"old_name": "amount", "agg": "mean", "new_name": "average"},
                    {"old_name": "amount", "agg": "median", "new_name": "middle"},
                    {"old_name": "order_id", "agg": "count", "new_name": "orders"},
                    {"old_name": "customer_id", "agg": "n_unique", "new_name": "customers"},
                    {"old_name": "signup_date", "agg": "first", "new_name": "first_signup"},
                    {"old_name": "signup_date", "agg": "max", "new_name": "last_signup"},
                    {"old_name": "order_date", "agg": "min", "new_name": "first_order"},
                    {"old_name": "region", "agg": "concat", "new_name": "regions"},
                ]
            }
        },
        None,
    ),
    (
        "formula",
        {
            "functions": [
                {"field": {"name": "net", "data_type": "Float64"}, "function": "[amount] * (1 - [discount_pct] / 100)"},
                {"field": {"name": "year"}, "function": "year([order_date])"},
                {"field": {"name": "signed_up"}, "function": "to_date([signup_date], '%d/%m/%Y')"},
                {
                    "field": {"name": "code"},
                    "function": "if [region] = 'EU' then 'E' elseif [region] = 'US' then 'U' else [region] endif",
                },
                {"field": {"name": "double_net"}, "function": "[net] * 2"},
            ]
        },
        None,
    ),
    (
        "multi_field_formula",
        {
            "multi_field_formula_input": {
                "formula": "trim([_CurrentField_])",
                "selection_mode": "list",
                "selected_columns": ["region", "signup_date"],
            }
        },
        None,
    ),
    (
        "multi_field_formula",
        {
            "multi_field_formula_input": {
                "formula": "[_CurrentField_] * 2",
                "selection_mode": "data_type",
                "selected_data_type": "Numeric",
                "output_mode": "new",
                "output_suffix": "_x2",
            }
        },
        None,
    ),
    ("unique", {"unique_input": {"columns": ["customer_id"], "strategy": "first"}}, None),
    ("unique", {"unique_input": {}}, None),
    ("record_id", {"record_id_input": {"output_column_name": "row"}}, None),
    (
        "record_id",
        {"record_id_input": {"output_column_name": "row", "group_by": True, "group_by_columns": ["region"]}},
        None,
    ),
    ("sample", {"sample_size": 10}, None),
    ("record_count", {}, None),
    (
        "data_cleansing",
        {"cleansing_input": {"selection_mode": "list", "selected_columns": ["region"], "trim_whitespace": True}},
        None,
    ),
    (
        "data_cleansing",
        {
            "cleansing_input": {
                "selection_mode": "all",
                "trim_whitespace": True,
                "replace_nulls_with_blank": True,
                "replace_nulls_with_zero": True,
            }
        },
        None,
    ),
    ("data_cleansing", {"cleansing_input": {"trim_whitespace": True}}, None),
    ("data_cleansing", {"cleansing_input": {"selected_columns": ["region"]}}, None),
    ("data_cleansing", {"cleansing_input": {"trim_whitespace": False}}, None),
    (
        "text_to_rows",
        {"text_to_rows_input": {"column_to_split": "region", "split_by_fixed_value": True, "split_fixed_value": ","}},
        None,
    ),
    ("unpivot", {"unpivot_input": {"index_columns": ["region"], "value_columns": ["jan", "feb"]}}, None),
    (
        "unpivot",
        {
            "unpivot_input": {
                "index_columns": ["region"],
                "data_type_selector_mode": "data_type",
                "data_type_selector": "float",
            }
        },
        None,
    ),
    ("unpivot", {"unpivot_input": {"value_columns": ["jan", "feb"]}}, None),
    (
        "pivot",
        {
            "pivot_input": {
                "index_columns": ["region"],
                "pivot_column": "signup_date",
                "value_col": "amount",
                "aggregations": ["sum"],
            }
        },
        None,
    ),
    (
        "window_functions",
        {
            "window_input": {
                "partition_by": ["region"],
                "order_by": [{"column": "order_date", "how": "asc"}],
                "window_functions": [{"column": "amount", "function": "cum_sum", "new_column_name": "running"}],
            }
        },
        None,
    ),
    ("dynamic_rename", {"dynamic_rename_input": {"rename_mode": "prefix", "prefix": "o_"}}, None),
    (
        "dynamic_rename",
        {"dynamic_rename_input": {"rename_mode": "formula", "formula": "uppercase([column_name])"}},
        None,
    ),
    ("join", {"join_input": {**_JOIN, "how": "left"}}, 2),
    ("join", {"join_input": {**_JOIN, "how": "inner"}}, 2),
    ("join", {"join_input": {**_JOIN, "how": "anti"}}, 2),
    (
        "join",
        {
            "join_input": {
                "join_mapping": [{"left_col": "region", "right_col": "country"}],
                "left_select": {"renames": []},
                "right_select": {"renames": []},
                "how": "full",
            }
        },
        2,
    ),
    ("cross_join", {"cross_join_input": {"left_select": {"renames": []}, "right_select": {"renames": []}}}, 2),
    ("fuzzy_match", _FUZZY, 2),
    (
        "sql_query",
        {"sql_query_input": {"sql_code": "SELECT region, SUM(amount) AS total FROM input_1 GROUP BY region"}},
        None,
    ),
    (
        "sql_query",
        {"sql_query_input": {"sql_code": "SELECT order_id, EXTRACT(YEAR FROM order_date) AS y FROM input_1"}},
        None,
    ),
    (
        "polars_code",
        {"polars_code_input": {"polars_code": "output_df = input_df.with_columns(pl.col('amount').cast(pl.Int64))"}},
        None,
    ),
    (
        "polars_code",
        {
            "polars_code_input": {
                "polars_code": (
                    "output_df = input_df.with_columns("
                    "pl.col('region').str.strip_chars().str.replace_all('.', '', literal=True))"
                )
            }
        },
        None,
    ),
    ("explore_data", {}, None),
]


@pytest.mark.parametrize(("node_type", "body", "right"), VALID_STEPS, ids=[f"{i}-{s[0]}" for i, s in enumerate(VALID_STEPS)])
def test_a_step_that_runs_is_staged_without_a_word(
    flow: FlowGraph, node_type: str, body: dict[str, Any], right: int | None
) -> None:
    result = _stage(flow, node_type, body, right=right)

    assert result.status in ("staged", "warned"), result.refusal_detail
    said = " ".join(result.warnings).lower()
    assert not any(words in said for words in _NOT_SAID), result.warnings
    assert "diff_warnings" not in result.staged_node_payload


@pytest.mark.parametrize(("node_type", "body", "right"), VALID_STEPS, ids=[f"{i}-{s[0]}" for i, s in enumerate(VALID_STEPS)])
def test_a_step_that_runs_is_staged_on_a_step_staged_before_it(
    flow: FlowGraph, node_type: str, body: dict[str, Any], right: int | None
) -> None:
    """The same steps over inputs the session only staged: their columns are predictions, and nothing is held back."""
    staged = {
        1: [FlowfileColumn.from_input(name, dtype) for name, dtype in ORDERS],
        2: [FlowfileColumn.from_input(name, dtype) for name, dtype in CUSTOMERS],
    }
    empty = FlowGraph(
        flow_settings=schemas.FlowSettings(
            flow_id=_FLOW_ID + 1, execution_mode="Performance", execution_location="local", path="/tmp/step_checks2"
        ),
        name="empty",
    )

    result = _stage(empty, node_type, body, right=right, extra_upstream_schemas=staged)

    assert result.status in ("staged", "warned"), result.refusal_detail
    said = " ".join(result.warnings).lower()
    assert not any(words in said for words in _NOT_SAID), result.warnings
    assert "diff_warnings" not in result.staged_node_payload


@pytest.mark.parametrize(("node_type", "body", "right"), VALID_STEPS, ids=[f"{i}-{s[0]}" for i, s in enumerate(VALID_STEPS)])
def test_a_step_on_an_input_with_unknown_columns_is_staged_without_a_word_on_the_card(
    flow: FlowGraph, node_type: str, body: dict[str, Any], right: int | None
) -> None:
    """A Polars code step's columns are known once it runs: a step that reads from one cannot be judged, so it is
    never refused for what the missing columns cause and the card says nothing about it."""
    code = input_schema.NodePolarsCode.model_validate(
        {
            "flow_id": flow.flow_id,
            "node_id": 3,
            "depending_on_ids": [1],
            "polars_code_input": {"polars_code": "output_df = input_df.rename({'x': 'y'})"},
        }
    )
    flow.add_polars_code(code)
    flow.get_node(3).node_schema.predicted_schema = None
    flow.get_node(3)._schema_callback = None
    flow.get_node(3).user_provided_schema_callback = None
    flow.get_node(3)._function = lambda *_: (_ for _ in ()).throw(RuntimeError("columns not known"))

    result = _stage(flow, node_type, body, right=right, upstream=[3])

    assert result.status in ("staged", "warned"), result.refusal_detail
    assert "diff_warnings" not in result.staged_node_payload
    assert not any("will fail" in warning.lower() for warning in result.warnings)


class Shout(CustomNodeBase):
    node_name: str = "Check Shout"
    node_category: str = "Testing"
    title: str = "Check Shout"
    intro: str = "Adds a mark to a column."
    settings_schema: NodeSettings = NodeSettings(main=Section(title="Main", mark=TextInput(label="Mark")))

    def process(self, *inputs):
        return inputs[0]


def test_a_custom_node_is_staged_without_a_word(flow: FlowGraph) -> None:
    node_store.add_to_custom_node_store(Shout)
    try:
        result = _stage(flow, "check_shout", {"settings": {"main": {"mark": "!"}}})
    finally:
        node_store.remove_from_custom_node_store("check_shout")

    assert result.status in ("staged", "warned"), result.refusal_detail
    assert "diff_warnings" not in result.staged_node_payload
    assert not any(words in " ".join(result.warnings).lower() for words in ("will fail", "could not be checked"))


FAILING_STEPS: list[tuple[str, dict[str, Any], int | None, str, str]] = [
    (
        "group_by",
        {
            "groupby_input": {
                "agg_cols": [{"old_name": "region", "agg": "groupby"}, {"old_name": "amount_txt", "agg": "sum"}]
            }
        },
        None,
        "settings_validation",
        "`sum` operation not supported for dtype `str`",
    ),
    (
        "sql_query",
        {"sql_query_input": {"sql_code": "SELECT str_to_date(signup_date, '%Y-%m-%d') AS d FROM input_1"}},
        None,
        "sql_query_validation",
        "unsupported function 'str_to_date'",
    ),
    (
        "sql_query",
        {"sql_query_input": {"sql_code": "SELECT region FROM input_1 WHERE"}},
        None,
        "sql_query_validation",
        "sql parser error",
    ),
    (
        "sql_query",
        {"sql_query_input": {"sql_code": "SELECT revenue FROM input_1"}},
        None,
        "unknown_columns",
        'unable to find column "revenue"',
    ),
    (
        "sql_query",
        {"sql_query_input": {"sql_code": "SELECT SUM(amount_txt) AS total FROM input_1"}},
        None,
        "settings_validation",
        "`sum` operation not supported for dtype `str`",
    ),
    (
        "join",
        {
            "join_input": {
                "join_mapping": [{"left_col": "region", "right_col": "id"}],
                "left_select": {"renames": []},
                "right_select": {"renames": []},
                "how": "left",
            }
        },
        2,
        "settings_validation",
        "incompatible types",
    ),
    (
        "select",
        {"select_input": [{"old_name": "amount", "new_name": "region"}]},
        None,
        "settings_validation",
        "share the output name 'region'",
    ),
    (
        "group_by",
        {
            "groupby_input": {
                "agg_cols": [
                    {"old_name": "region", "agg": "groupby"},
                    {"old_name": "jan", "agg": "sum", "new_name": "t"},
                    {"old_name": "feb", "agg": "sum", "new_name": "t"},
                ]
            }
        },
        None,
        "settings_validation",
        "more than one occurrence",
    ),
    (
        "sql_query",
        {"sql_query_input": {"sql_code": "SELECT region AS a, amount AS a FROM input_1"}},
        None,
        "sql_query_validation",
        "duplicate output name",
    ),
    (
        "formula",
        {"functions": [{"field": {"name": "y"}, "function": "year([signup_date])"}]},
        None,
        "formula_validation",
        "year",
    ),
]


@pytest.mark.parametrize(
    ("node_type", "body", "right", "reason", "words"), FAILING_STEPS, ids=[f"{i}-{s[0]}" for i, s in enumerate(FAILING_STEPS)]
)
def test_a_step_that_cannot_run_over_known_columns_is_refused_with_the_error(
    flow: FlowGraph, node_type: str, body: dict[str, Any], right: int | None, reason: str, words: str
) -> None:
    result = _stage(flow, node_type, body, right=right)

    assert result.status == "rejected"
    assert result.refusal_reason == reason
    assert words in result.refusal_detail


def test_a_type_that_does_not_fit_a_predicted_input_is_staged_with_a_warning_on_the_change(flow: FlowGraph) -> None:
    staged = {7: [FlowfileColumn.from_input(name, dtype) for name, dtype in ORDERS]}
    body = {
        "groupby_input": {
            "agg_cols": [{"old_name": "region", "agg": "groupby"}, {"old_name": "amount_txt", "agg": "sum"}]
        }
    }

    result = _stage(flow, "group_by", body, upstream=[7], extra_upstream_schemas=staged)

    assert result.status == "staged"
    assert any("will fail when it runs" in warning and "`sum`" in warning for warning in result.warnings)
    entry = diff_module.StagedToolEntry(tool_name=f"{_ADD}group_by", staged_node_payload=result.staged_node_payload)
    [warning] = diff_module.bundle_staged_results([entry]).warnings
    assert (warning.kind, warning.node_id) == ("will_fail", 50)
    assert warning.message.startswith("This step will fail: ") and "`sum`" in warning.message


def test_a_missing_column_or_bad_sql_on_a_predicted_input_is_still_refused(flow: FlowGraph) -> None:
    staged = {7: [FlowfileColumn.from_input(name, dtype) for name, dtype in ORDERS]}
    sql = {"sql_query_input": {"sql_code": "SELECT str_to_date(signup_date, '%Y') AS d FROM input_1"}}

    result = _stage(flow, "sql_query", sql, upstream=[7], extra_upstream_schemas=staged)

    assert result.status == "rejected" and "str_to_date" in result.refusal_detail


def test_only_the_last_staging_of_a_step_keeps_its_warning() -> None:
    warned = {
        "node_type": "group_by",
        "settings": {"node_id": 5, "flow_id": 1},
        "insertion_context": {"upstream_node_ids": [1]},
        "diff_warnings": [{"kind": "will_fail", "node_id": 5, "message": "This step will fail: x"}],
    }
    repaired = {key: value for key, value in warned.items() if key != "diff_warnings"}
    entries = [
        diff_module.StagedToolEntry(tool_name=f"{_ADD}group_by", staged_node_payload=warned),
        diff_module.StagedToolEntry(tool_name=f"{_ADD}group_by", staged_node_payload=repaired),
    ]

    assert diff_module.bundle_staged_results(entries[:1]).warnings[0].kind == "will_fail"
    assert diff_module.bundle_staged_results(entries).warnings == []


_ALL_ONE_NAME = {"dynamic_rename_input": {"rename_mode": "formula", "formula": "'x'"}}


@pytest.mark.parametrize(
    ("node_type", "body", "said"),
    [
        ("record_id", {"record_id_input": {"output_column_name": "amount"}}, "duplicate column name amount"),
        ("dynamic_rename", _ALL_ONE_NAME, "duplicate column name(s): x"),
    ],
)
@pytest.mark.parametrize("staged_input", [False, True], ids=["on the canvas", "on a staged step"])
def test_a_step_that_gives_two_columns_one_name_is_refused(flow, node_type, body, said, staged_input) -> None:
    columns = [FlowfileColumn.from_input(name, dtype) for name, dtype in ORDERS]
    on_staged = {"upstream": [40], "extra_upstream_schemas": {40: columns}} if staged_input else {}

    result = _stage(flow, node_type, body, **on_staged)

    assert (result.status, result.refusal_reason) == ("rejected", "settings_validation")
    assert result.refusal_detail.startswith("This step cannot run: ") and said in result.refusal_detail


def test_a_dynamic_rename_tells_its_columns_unless_it_takes_them_from_the_first_row(flow: FlowGraph) -> None:
    prefixed = _stage(flow, "dynamic_rename", {"dynamic_rename_input": {"rename_mode": "prefix", "prefix": "o_"}})
    from_data = _stage(flow, "dynamic_rename", {"dynamic_rename_input": {"rename_mode": "first_row"}})

    assert _columns(prefixed) == [f"o_{name}" for name, _ in ORDERS] and prefixed.warnings == []
    assert from_data.status == "staged" and _columns(from_data) == []


@pytest.mark.parametrize(
    ("node_type", "body"),
    [
        ("text_to_rows", {"text_to_rows_input": {"column_to_split": "gone"}}),
        (
            "text_to_rows",
            {
                "text_to_rows_input": {
                    "column_to_split": "region", "split_by_fixed_value": False, "split_by_column": "gone"
                }
            },
        ),
        ("graph_solver", {"graph_solver_input": {"col_from": "order_id", "col_to": "gone"}}),
    ],
)
def test_a_step_that_is_not_predicted_is_refused_for_a_column_that_is_not_there(flow, node_type, body) -> None:
    result = _stage(flow, node_type, body)

    assert (result.refusal_reason, result.refusal_detail) == ("unknown_columns", "missing columns: gone")


def test_an_update_that_cannot_run_is_refused_with_the_error(flow: FlowGraph) -> None:
    ok = {"agg_cols": [{"old_name": "region", "agg": "groupby"}, {"old_name": "amount", "agg": "sum"}]}
    flow.add_group_by(
        input_schema.NodeGroupBy.model_validate(
            {"flow_id": flow.flow_id, "node_id": 5, "depending_on_id": 1, "groupby_input": ok}
        )
    )
    add_connection(flow, input_schema.NodeConnection.create_from_simple_input(1, 5))
    bad = {"agg_cols": [{"old_name": "region", "agg": "groupby"}, {"old_name": "amount_txt", "agg": "sum"}]}

    result = execute_tool_call(
        flow_id=flow.flow_id,
        tool_name=_UPDATE,
        tool_args={"node_id": 5, "settings": {"depending_on_id": 1, "groupby_input": bad}},
        insertion_context=InsertionContext(),
        session_id="step-checks",
        user_id=1,
        mode="stage",
        flow=flow,
    )

    assert result.status == "rejected"
    assert "`sum` operation not supported for dtype `str`" in result.refusal_detail


def test_fuzzy_match_predicts_the_columns_of_both_inputs_and_its_score(flow: FlowGraph) -> None:
    result = _stage(flow, "fuzzy_match", _FUZZY, right=2)

    columns = _columns(result)
    assert {name for name, _ in ORDERS} <= set(columns)
    assert {"name", "country"} <= set(columns)
    assert columns[-1] == "region_vs_name_levenshtein"


def test_unpivot_predicts_its_index_variable_and_value_columns(flow: FlowGraph) -> None:
    body = {"unpivot_input": {"index_columns": ["region"], "value_columns": ["jan", "feb"]}}

    result = _stage(flow, "unpivot", body)

    assert result.predicted_output_schema == [
        {"name": "region", "data_type": "String", "nullable": True},
        {"name": "variable", "data_type": "String", "nullable": True},
        {"name": "value", "data_type": "Float64", "nullable": True},
    ]


def test_a_prediction_keeps_the_error_it_raised() -> None:
    orders = [FlowfileColumn.from_input(name, dtype) for name, dtype in ORDERS]
    settings = input_schema.NodeSqlQuery.model_validate(
        {
            "flow_id": 1,
            "node_id": 9,
            "depending_on_ids": [1],
            "sql_query_input": {"sql_code": "SELECT nope FROM input_1"},
        }
    )
    local = FlowGraph(
        flow_settings=schemas.FlowSettings(flow_id=_FLOW_ID + 2, execution_location="local", path="/tmp/sc3"), name="l"
    )

    schema, problem = predictor.predict_schema_checked("sql_query", settings, {1: orders}, flow=local)

    assert schema is None
    assert problem.kind == "missing_column" and 'unable to find column "nope"' in problem.text
    assert predictor.predict_schema_via_mirror("sql_query", settings, {1: orders}, flow=local) is None


# Formula text in every step that holds it


def _multi(formula: str, **more: Any) -> dict[str, Any]:
    return {"multi_field_formula_input": {"formula": formula, **more}}


def test_an_empty_multi_field_formula_is_refused_with_what_to_fill_in(flow: FlowGraph) -> None:
    result = _stage(flow, "multi_field_formula", _multi("", selection_mode="list", selected_columns=["region"]))

    assert result.status == "rejected" and result.refusal_reason == "formula_validation"
    assert "[_CurrentField_]" in result.refusal_detail and "`formula`" in result.refusal_detail


def test_a_multi_field_formula_is_read_like_a_formula(flow: FlowGraph) -> None:
    broken = _stage(flow, "multi_field_formula", _multi("if([_CurrentField_] = 'x', 'a', 'b')"))
    on_numbers = _stage(flow, "multi_field_formula", _multi("year([_CurrentField_])"))
    no_name = _stage(flow, "multi_field_formula", _multi("[_CurrentField_] * 2", output_mode="new"))

    assert broken.status == "rejected" and "endif" in broken.refusal_detail
    assert on_numbers.status == "rejected"
    assert "[order_id]" in on_numbers.refusal_detail and "selected_columns" in on_numbers.refusal_detail
    assert no_name.status == "rejected" and "output_prefix" in no_name.refusal_detail


def test_a_formula_step_without_a_formula_is_refused(flow: FlowGraph) -> None:
    blank = {"functions": [{"field": {"name": "x"}, "function": "  "}]}

    result = _stage(flow, "formula", blank)

    assert result.status == "rejected" and "`function`" in result.refusal_detail


def test_a_dynamic_rename_formula_is_read(flow: FlowGraph) -> None:
    bad = {"dynamic_rename_input": {"rename_mode": "formula", "formula": "upper_case([column_name]"}}

    result = _stage(flow, "dynamic_rename", bad)

    assert result.status == "rejected" and result.refusal_reason == "formula_validation"


@pytest.mark.parametrize(
    "node_type", ["formula", "multi_field_formula", "select", "sort", "window_functions", "dynamic_rename", "gate"]
)
def test_a_step_with_nothing_configured_is_refused_with_what_to_fill_in(flow: FlowGraph, node_type: str) -> None:
    """What ``place_step`` sends for ``settings: {}``: a step that would do nothing."""
    result = _stage(flow, node_type, {})

    assert result.status == "rejected", node_type
    assert "Fill in" in result.refusal_detail or "no formula" in result.refusal_detail


@pytest.mark.parametrize(
    "given",
    [
        {},
        {"selection_mode": "all"},
        {"case_mode": "none"},
        {"trim_whitespace": False, "replace_nulls_with_blank": False, "replace_nulls_with_zero": False},
        {
            "selected_columns": ["region"],
            "trim_whitespace": False,
            "replace_nulls_with_blank": False,
            "replace_nulls_with_zero": False,
        },
    ],
)
def test_a_cleansing_step_the_call_turned_no_rule_on_for_is_refused(flow: FlowGraph, given: dict[str, Any]) -> None:
    result = _stage(flow, "data_cleansing", {"cleansing_input": given})

    assert result.status == "rejected" and "Fill in `cleansing_input`" in result.refusal_detail


@pytest.mark.parametrize("node_type", ["explore_data", "record_count", "sample"])
def test_a_step_that_needs_no_settings_is_staged_without_them(flow: FlowGraph, node_type: str) -> None:
    assert _stage(flow, node_type, {}).status in ("staged", "warned")


_SCHEMA = {"c": pl.String, "email": pl.String, "n": pl.Int64, "d": pl.Date}


@pytest.mark.parametrize(
    "expression",
    [
        "if [c] = 'x' then 'a' elseif [c] = 'y' then 'b' else [c] endif",
        "contains([email], '@')",
        "to_date([c], '%d/%m/%Y')",
        "coalesce(to_date([c]), to_date([c], '%d/%m/%Y'))",
        "year(to_date([c]))",
        "replace([col], 'old', 'new')",
    ],
)
def test_every_formula_the_advice_shows_runs(expression: str) -> None:
    assert f"``{expression}``" in formula_check.FORMULA_PITFALLS
    assert check_expression({**_SCHEMA, "col": pl.String}, expression) is None


def test_a_formula_that_does_not_fit_silently_becomes_missing_as_the_advice_says() -> None:
    from polars_expr_transformer import simple_function_to_expr

    frame = pl.DataFrame({"c": ["2026-04-25", "25/04/2026", "no date"]})
    one = frame.select(simple_function_to_expr("to_date([c], '%d/%m/%Y')").alias("d"))["d"].to_list()
    both = frame.select(
        simple_function_to_expr("coalesce(to_date([c]), to_date([c], '%d/%m/%Y'))").alias("d")
    )["d"].to_list()

    assert one[0] is None and one[1] is not None and one[2] is None
    assert both[0] == both[1] and both[2] is None


def _refusal(expression: str) -> str:
    entry = input_schema.NodeFormula.model_validate(
        {"flow_id": 1, "node_id": 2, "functions": [{"field": {"name": "x"}, "function": expression}]}
    ).entries
    columns = [FlowfileColumn.from_input(name, str(dtype)) for name, dtype in _SCHEMA.items()]
    return formula_check.formula_refusal(entry, columns) or ""


def test_a_refusal_shows_the_advice_that_fits_the_error() -> None:
    condition = _refusal("if([c] = 'x', 'a', 'b')")
    search = _refusal("[email] contains '@'")
    date = _refusal("year([c])")
    cast = _refusal("to_int([c])")

    assert "endif" in condition and "to_integer" not in condition
    assert "contains([email], '@')" in search and "endif" not in search
    assert "year(to_date([c]))" in date and "endif" not in date
    assert "to_integer" in cast and "endif" not in cast


def test_the_formula_block_of_a_prompt_holds_the_same_advice() -> None:
    from flowfile_core.ai.context.builder import _build_formula_function_reference_block

    block = _build_formula_function_reference_block()

    for shown in ("endif", "contains([email], '@')", "to_date([c], '%d/%m/%Y')", "coalesce(to_date([c])"):
        assert shown in block


@pytest.mark.parametrize("expression", ["[n] * [n] +", "round([n] 2)", "nosuchfunction([n])"])
def test_a_refusal_whose_words_fit_no_advice_gets_how_a_formula_is_written_and_no_more(expression: str) -> None:
    refusal = _refusal(expression)

    assert formula_check._GENERAL_ADVICE in refusal and formula_check.FORMULA_PITFALLS not in refusal
    assert "to_integer" in refusal and "[column name]" in refusal
    assert "endif" not in refusal and "silently becomes missing" not in refusal and "contains(" not in refusal


# A worker that takes the checks and does not answer


class _SilentWorker:
    """Stands in for the bounded read of a zero-row check: it is taken and never answered until the test ends."""

    def __init__(self) -> None:
        self.asked: list[str] = []
        self.release = threading.Event()

    def __call__(self, *_: Any) -> None:
        self.asked.append(threading.current_thread().name)
        self.release.wait(30)


@pytest.fixture
def silent_worker(monkeypatch: pytest.MonkeyPatch) -> Iterator[_SilentWorker]:
    from flowfile_core.ai.context import catalog_samples
    from flowfile_core.flowfile.flow_data_engine import bounded

    def not_this_pool() -> Any:
        raise AssertionError("a zero-row check took a thread of the catalog previews")

    worker = _SilentWorker()
    monkeypatch.setattr(bounded, "head_rows", worker)
    monkeypatch.setattr(catalog_samples, "_executor", not_this_pool)
    monkeypatch.setattr(predictor, "_ZERO_ROW_EXECUTOR", None)
    monkeypatch.setattr(predictor, "ZERO_ROW_TIMEOUT_SECONDS", 0.05)
    yield worker
    worker.release.set()
    if predictor._ZERO_ROW_EXECUTOR is not None:
        predictor._ZERO_ROW_EXECUTOR.shutdown(wait=True)


def _formula(node_id: int, source: int, text: str = "[amount] + 1") -> input_schema.NodeFormula:
    return input_schema.NodeFormula.model_validate(
        {
            "flow_id": _FLOW_ID,
            "node_id": node_id,
            "depending_on_id": source,
            "functions": [{"field": {"name": f"c{node_id}"}, "function": text}],
        }
    )


def _chain(flow: FlowGraph, steps: int) -> diff_module.GraphDiff:
    """A chain of formulas below the orders, and the change that edits its first one."""
    for node_id in range(10, 10 + steps):
        source = 1 if node_id == 10 else node_id - 1
        flow.add_formula(_formula(node_id, source))
        add_connection(flow, input_schema.NodeConnection.create_from_simple_input(source, node_id))
    edit = diff_module.StagedSettingsUpdate(
        node_id=10,
        node_type="formula",
        old_settings=flow.get_node(10).setting_input.model_dump(mode="json"),
        new_settings=_formula(10, 1, "[amount] + 2").model_dump(mode="json"),
    )
    return diff_module.GraphDiff(session_id="s", flow_id=_FLOW_ID, modifications=[edit])


def test_a_worker_that_does_not_answer_is_asked_once_for_a_whole_change(
    flow: FlowGraph, silent_worker: _SilentWorker
) -> None:
    change = _chain(flow, 6)

    assert diff_checks.first_failure(change, flow) is None

    assert len(silent_worker.asked) == 1 and silent_worker.asked[0].startswith("ai-step-check")
    assert {"c10"} <= {column.name for column in change.modifications[0].predicted_output_schema}


def test_a_missing_column_is_still_found_when_the_worker_does_not_answer(
    flow: FlowGraph, silent_worker: _SilentWorker
) -> None:
    change = _chain(flow, 3)
    flow.add_sort(
        input_schema.NodeSort.model_validate(
            {"flow_id": _FLOW_ID, "node_id": 20, "depending_on_id": 12, "sort_input": [{"column": "c10"}]}
        )
    )
    add_connection(flow, input_schema.NodeConnection.create_from_simple_input(12, 20))
    change.modifications[0].new_settings["functions"][0]["field"]["name"] = "renamed"

    assert diff_checks.first_failure(change, flow) is None

    assert len(silent_worker.asked) == 1
    [warning, not_checked] = change.warnings
    assert (warning.kind, warning.node_id) == ("will_fail", 20) and "c10" in warning.message
    assert not_checked.message == predictor.TYPES_NOT_CHECKED


def test_a_check_still_waiting_for_a_thread_is_cancelled(flow: FlowGraph, silent_worker: _SilentWorker) -> None:
    schemas_in = {1: [FlowfileColumn.from_input(name, dtype) for name, dtype in ORDERS]}
    for _ in range(predictor._ZERO_ROW_WORKERS + 3):
        predictor.predict_schema_checked("formula", _formula(9, 1), schemas_in, flow=flow, check_types=True)

    assert predictor._ZERO_ROW_EXECUTOR._work_queue.qsize() <= 3
    silent_worker.release.set()
    predictor._ZERO_ROW_EXECUTOR.shutdown(wait=True)
    assert len(silent_worker.asked) == predictor._ZERO_ROW_WORKERS


def test_the_checks_of_a_change_share_one_deadline(
    flow: FlowGraph, silent_worker: _SilentWorker, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(predictor, "CHANGE_CHECK_SECONDS", 0.0)

    assert diff_checks.first_failure(_chain(flow, 4), flow) is None
    assert silent_worker.asked == []


@pytest.mark.parametrize("surface", ["add", "update"])
def test_a_step_whose_types_the_worker_did_not_check_says_so_on_the_change(
    flow: FlowGraph, silent_worker: _SilentWorker, surface: str
) -> None:
    if surface == "add":
        result = _stage(flow, "formula", _formula(9, 1).model_dump(mode="json"))
    else:
        _chain(flow, 1)
        settings = _formula(10, 1, "[amount] + 2").model_dump(mode="json")
        result = _update(flow, {"node_id": 10, "settings": settings})
    entry = diff_module.StagedToolEntry(tool_name=result.tool_name, staged_node_payload=result.staged_node_payload)
    change = diff_module.bundle_staged_results([entry])

    diff_checks.add_warnings(change, flow, 1)

    assert result.status == "staged"
    assert [(w.kind, w.node_id, w.message) for w in change.warnings] == [("note", None, predictor.TYPES_NOT_CHECKED)]


def test_a_change_whose_types_the_worker_did_not_check_says_so_once(
    flow: FlowGraph, silent_worker: _SilentWorker
) -> None:
    quick = _chain(flow, 3)
    staged = quick.model_copy(deep=True)
    not_checked = diff_module.DiffWarning(kind="note", node_id=10, message=predictor.TYPES_NOT_CHECKED)
    staged.warnings = [not_checked]

    assert diff_checks.first_failure(quick, flow) is None
    diff_checks.warn_broken_steps(staged, flow, predictor.ZeroRowBudget())
    for change in (quick, staged):
        diff_checks.add_warnings(change, flow, 1)

        assert [(w.kind, w.node_id, w.message) for w in change.warnings] == [
            ("note", None, predictor.TYPES_NOT_CHECKED)
        ]


def test_a_check_the_worker_answers_after_all_takes_the_note_back(flow: FlowGraph) -> None:
    change = _chain(flow, 2)
    not_checked = diff_module.DiffWarning(kind="note", node_id=10, message=predictor.TYPES_NOT_CHECKED)
    change.warnings = [not_checked]

    diff_checks.warn_broken_steps(change, flow, predictor.ZeroRowBudget())
    diff_checks.add_warnings(change, flow, 1)

    assert change.warnings == []


# One budget for a whole run

_FILTER = {"filter_input": {"filter_type": "advanced", "advanced_filter": "[region] == 'EU'"}}


def _run_adds(flow: FlowGraph, session: sessions.AgentSession, adds: int) -> diff_module.GraphDiff:
    """Run the agent of ``session`` with a model that adds ``adds`` filters on the orders, and its proposed change."""
    asked = [("flowfile.graph.add_filter", {**_FILTER, "upstream_node_ids": [1]})]
    if session.surface == "agent_staged":
        session.stage = "classify"
        asked = [
            ("flowfile.meta.classify_intent", {"op_kind": "add"}),
            ("flowfile.meta.pick_node_type", {"node_type": "filter"}),
            ("flowfile.meta.pick_upstream", {"upstream_node_ids": [1]}),
            ("flowfile.graph.add_filter", _FILTER),
        ]
    calls = [ToolCall(id=f"t{i}", name=name, arguments=args) for i, (name, args) in enumerate(asked * adds)]
    provider = ScriptedProvider([(None, [call]) for call in calls])

    async def drain() -> None:
        async for _ in run_planner_session(session=session, flow=flow, provider=provider):
            pass

    asyncio.run(drain())
    assert session.status == "completed"
    return diff_module.get_diff(session.diff_id)


def _session(flow: FlowGraph, surface: str) -> sessions.AgentSession:
    return sessions.AgentSession(
        flow_id=flow.flow_id,
        user_id=1,
        user_prompt="filter to EU rows",
        surface=surface,
        provider_name="fake",
        snapshot=sessions.capture_graph_snapshot(flow),
        max_steps=40,
    )


@pytest.mark.parametrize("surface", ["agent_staged", "agent_complex"])
def test_a_run_waits_once_for_a_worker_that_hangs_and_the_next_run_waits_again(
    flow: FlowGraph, silent_worker: _SilentWorker, monkeypatch: pytest.MonkeyPatch, surface: str
) -> None:
    monkeypatch.setattr(predictor, "ZERO_ROW_TIMEOUT_SECONDS", 0.3)

    change = _run_adds(flow, _session(flow, surface), 4)

    assert len(change.additions) == 4
    assert [(w.kind, w.message) for w in change.warnings] == [("note", predictor.TYPES_NOT_CHECKED)]
    assert len(silent_worker.asked) == 1

    _run_adds(flow, _session(flow, surface), 1)

    assert len(silent_worker.asked) == 2


def _moves_a_sql_step(flow: FlowGraph) -> list[tuple[str, dict[str, Any]]]:
    """A SQL step of the canvas on the orders, and the calls that move it to the customers."""
    sql = {"flow_id": _FLOW_ID, "node_id": 20, "depending_on_ids": [1]}
    sql["sql_query_input"] = {"sql_code": "SELECT * FROM input_1"}
    flow.add_sql_query(input_schema.NodeSqlQuery.model_validate(sql))
    add_connection(flow, input_schema.NodeConnection.create_from_simple_input(1, 20))
    flow.get_node(20).node_schema.predicted_schema = [FlowfileColumn.from_input("region", "String")]
    return [
        ("flowfile.graph.delete_connection", {"from_node_id": 1, "to_node_id": 20}),
        ("flowfile.graph.connect", {"from_node_id": 2, "to_node_id": 20}),
    ]


def _run_calls(flow: FlowGraph, calls: list[tuple[str, dict[str, Any]]]) -> sessions.AgentSession:
    session = _session(flow, "agent_complex")
    asked = [(None, [ToolCall(id=f"t{i}", name=name, arguments=args)]) for i, (name, args) in enumerate(calls)]

    async def drain() -> None:
        async for _ in run_planner_session(session=session, flow=flow, provider=ScriptedProvider(asked)):
            pass

    asyncio.run(drain())
    assert session.status == "completed"
    return session


_SQL_ADD = ("flowfile.graph.add_sql_query", {"sql_query_input": {"sql_code": "SELECT * FROM input_1"}})


@pytest.mark.parametrize("moved", [True, False])
def test_a_run_waits_once_for_the_columns_of_sql_steps_from_a_worker_that_hangs(
    flow: FlowGraph, silent_worker: _SilentWorker, monkeypatch: pytest.MonkeyPatch, moved: bool
) -> None:
    from flowfile_core.flowfile.flow_graph.builders import code

    monkeypatch.setattr(predictor, "CHANGE_CHECK_SECONDS", 0.3)
    calls = _moves_a_sql_step(flow) if moved else []
    monkeypatch.setattr(code, "FLOWFILE_COMPUTE_PROTOCOL", False)
    monkeypatch.setattr(code, "execute_sql_query", lambda *_, **__: silent_worker())
    name, sql = _SQL_ADD
    calls += [(name, {**sql, "upstream_node_ids": [1]})] * 2
    calls += [("flowfile.graph.add_filter", {**_FILTER, "upstream_node_ids": [1]})] * 2

    session = _run_calls(flow, calls)

    change = diff_module.get_diff(session.diff_id)
    assert len(change.additions) == 4
    assert [(w.kind, w.message) for w in change.warnings] == [("note", predictor.TYPES_NOT_CHECKED)]
    assert len(silent_worker.asked) == 1


def test_a_run_asks_for_the_columns_of_a_moved_sql_step_once(flow: FlowGraph, monkeypatch: pytest.MonkeyPatch) -> None:
    from flowfile_core.flowfile.flow_graph.builders import code

    asked: list[Any] = []
    execute = code.execute_sql_query

    def counted(*tables: Any, sql_code: str) -> Any:
        asked.append(sql_code)
        return execute(*tables, sql_code=sql_code)

    calls = _moves_a_sql_step(flow)
    monkeypatch.setattr(code, "FLOWFILE_COMPUTE_PROTOCOL", False)
    monkeypatch.setattr(code, "execute_sql_query", counted)
    calls += [("flowfile.graph.add_filter", {**_FILTER, "upstream_node_ids": [1]})] * 3
    on_customers = {"filter_input": {"filter_type": "advanced", "advanced_filter": "[country] == 'NL'"}}
    calls += [("flowfile.graph.add_filter", {**on_customers, "upstream_node_ids": [20]})]

    session = _run_calls(flow, calls)

    assert len(diff_module.get_diff(session.diff_id).additions) == 4
    assert len(asked) == 1


def test_a_resumed_run_asks_the_worker_again(
    flow: FlowGraph, silent_worker: _SilentWorker, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(predictor, "ZERO_ROW_TIMEOUT_SECONDS", 0.3)
    session = _session(flow, "agent_complex")
    _run_adds(flow, session, 2)
    assert len(silent_worker.asked) == 1

    session.status = "paused_drift"
    _run_adds(flow, session, 2)

    assert len(silent_worker.asked) == 2


def test_an_update_does_not_wait_again_after_an_add_got_no_answer(
    flow: FlowGraph, silent_worker: _SilentWorker, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(predictor, "ZERO_ROW_TIMEOUT_SECONDS", 0.3)
    _chain(flow, 1)
    run = predictor.ZeroRowBudget()
    changed = _formula(10, 1, "[amount] + 2").model_dump(mode="json")
    missing = _formula(10, 1, "[nowhere] + 2").model_dump(mode="json")

    results = [
        _stage(flow, "formula", _formula(9, 1).model_dump(mode="json"), run_budget=run),
        _update(flow, {"node_id": 10, "settings": changed}, run_budget=run),
    ]
    refused = _update(flow, {"node_id": 10, "settings": missing}, run_budget=run)

    assert len(silent_worker.asked) == 1
    for result in results:
        assert result.status == "staged"
        assert [w["message"] for w in result.staged_node_payload["diff_warnings"]] == [predictor.TYPES_NOT_CHECKED]
    assert refused.status == "rejected" and "nowhere" in refused.refusal_detail


def test_a_change_to_a_step_the_run_staged_itself_does_not_wait_again(
    flow: FlowGraph, silent_worker: _SilentWorker, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(predictor, "ZERO_ROW_TIMEOUT_SECONDS", 0.3)
    run = predictor.ZeroRowBudget()
    staged = _stage(flow, "formula", _formula(9, 1).model_dump(mode="json"), run_budget=run).staged_node_payload

    for text in ("[amount] + 2", "[amount] + 3"):
        change = {"node_id": 9, "settings": _formula(9, 1, text).model_dump(mode="json")}
        assert _update(flow, change, staged_steps={9: staged}, run_budget=run).status == "staged"

    assert len(silent_worker.asked) == 1


def test_the_time_a_run_takes_between_its_steps_does_not_end_its_checks(
    flow: FlowGraph, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(predictor, "CHANGE_CHECK_SECONDS", 0.0)
    run = predictor.ZeroRowBudget()
    monkeypatch.undo()
    assert run.spent

    result = _stage(flow, "formula", _formula(9, 1).model_dump(mode="json"), run_budget=run)

    assert result.status == "staged"
    assert "diff_warnings" not in result.staged_node_payload


@pytest.mark.parametrize("place", ["command_palette", "simple_build", "stage_route"])
def test_every_place_that_stages_several_steps_waits_once(
    flow: FlowGraph, silent_worker: _SilentWorker, monkeypatch: pytest.MonkeyPatch, place: str
) -> None:
    monkeypatch.setattr(predictor, "ZERO_ROW_TIMEOUT_SECONDS", 0.3)
    if place == "command_palette":
        body = {**_FILTER, "flow_id": _FLOW_ID, "node_id": 0, "depending_on_id": 1}
        calls = [ToolCall(id=f"t{i}", name=f"{_ADD}filter", arguments=body) for i in range(3)]
        asked = run_command_palette(
            flow,
            prompt="filter",
            provider=ScriptedProvider([(None, calls)]),
            session_id="s",
            user_id=1,
            insertion_context=CommandPaletteInsertionContext(upstream_node_ids=[1]),
        )
        staged = len(asyncio.run(asked).diff.additions)
    elif place == "simple_build":
        source = flow.get_node(1).setting_input.raw_data_format.model_dump(mode="json")
        nodes = [{"id": "a", "type": "manual_input", "settings": {"raw_data_format": source}}]
        nodes += [{"id": name, "type": "filter", "settings": _FILTER} for name in "bcd"]
        spec = {"nodes": nodes, "edges": [{"source": "a", "target": name} for name in "bcd"]}
        staged = oneshot._stage_flow(flow=flow, flow_id=_FLOW_ID, user_id=1, spec=spec)["op_count"] - 1
    else:
        run = predictor.ZeroRowBudget()
        run.no_answer()
        steps = [_stage(flow, "filter", _FILTER, node_id=node_id, run_budget=run) for node_id in (50, 51, 52)]
        entries = [{"tool_name": s.tool_name, "staged_node_payload": s.staged_node_payload} for s in steps]
        assert silent_worker.asked == []
        body = diff_routes.StageDiffRequest(session_id="step-checks", flow_id=_FLOW_ID, staged_results=entries)
        staged = len(diff_routes._replay_staged_results(flow, body, 1))

    assert staged == 3
    assert len(silent_worker.asked) == 1


# What a refusal calls its reason


def _strings(node: ast.AST) -> set[str]:
    """The strings ``node`` can give; of a choice both sides, never what it is chosen by."""
    if isinstance(node, ast.IfExp):
        return _strings(node.body) | _strings(node.orelse)
    return {node.value} if isinstance(node, ast.Constant) and isinstance(node.value, str) else set()


def _reasons_given() -> set[str]:
    """Every reason written at a place that refuses: the executor's, and a connection check's, which it passes on."""
    found: set[str] = set()
    executor_files = Path(executor.__file__).parent.rglob("*.py")
    for path in (*executor_files, Path(connections.__file__)):
        for node in ast.walk(ast.parse(path.read_text())):
            if isinstance(node, ast.Call):
                found |= set().union(*(_strings(k.value) for k in node.keywords if k.arg == "refusal_reason"), set())
                if isinstance(node.func, ast.Name) and node.func.id == "ConnectionValidationError":
                    found |= _strings(node.args[0])
            elif isinstance(node, ast.Assign) and "refusal_reason" in ast.unparse(node.targets[0]):
                found |= _strings(node.value)
    return found


def test_every_reason_a_refusal_gives_is_a_listed_one() -> None:
    given = _reasons_given()

    assert {"unknown_columns", "reconnect_invalid", "sql_query_validation", "input_occupied"} <= given
    assert given - set(get_args(safety.RefusalReason)) == set()


def test_an_input_that_is_nowhere_is_refused_with_the_sentence_that_says_what_to_set(flow: FlowGraph) -> None:
    _chain(flow, 1)
    on_canvas = _update(flow, {"node_id": 10, "settings": {**_formula(10, 77).model_dump(mode="json")}})
    staged = _stage(flow, "formula", _formula(9, 1).model_dump(mode="json")).staged_node_payload
    own = _formula(9, 77).model_dump(mode="json")
    on_staged = _update(flow, {"node_id": 9, "settings": own}, staged_steps={9: staged})

    for result, node_id in ((on_canvas, 10), (on_staged, 9)):
        assert (result.status, result.refusal_reason) == ("rejected", "reconnect_invalid")
        assert "depending_on_id 77 names no node on the canvas" in result.refusal_detail
        assert f"to re-connect node {node_id}, set it to the id" in result.refusal_detail


_REGION = [FlowfileColumn.from_input("region", "String")]


def test_an_answer_that_comes_after_the_wait_is_kept_and_the_worker_is_asked_again(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import time

    monkeypatch.setattr(predictor, "_ZERO_ROW_EXECUTOR", None)
    monkeypatch.setattr(predictor, "CHANGE_CHECK_SECONDS", 0.05)
    run, release = predictor.ZeroRowBudget(), threading.Event()

    def slow() -> predictor.Prediction:
        release.wait(10)
        return _REGION, None

    try:
        assert predictor._asked_once(run.for_step(), "sql", 1, slow) == (None, None)
        assert run.for_step().spent
        release.set()
        ends = time.monotonic() + 5
        while "sql" not in run._answers and time.monotonic() < ends:
            time.sleep(0.01)

        step = run.for_step()
        assert not step.spent
        assert predictor._asked_once(step, "sql", 1, lambda: pytest.fail("asked again")) == (_REGION, None)
    finally:
        release.set()
        predictor._ZERO_ROW_EXECUTOR.shutdown(wait=True)


def test_a_failure_of_the_worker_is_not_kept_for_the_run_and_a_fault_of_the_step_is(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(predictor, "_ZERO_ROW_EXECUTOR", None)
    run = predictor.ZeroRowBudget()
    passing = predictor.PredictionProblem("unknown", "the worker's process ended")
    own = predictor.PredictionProblem("code", "sql parser error")
    answers = iter([(None, passing), (_REGION, None), (None, own)])

    try:
        assert predictor._asked_once(run.for_step(), "a", 1, lambda: next(answers)) == (None, passing)
        assert predictor._asked_once(run.for_step(), "a", 1, lambda: next(answers)) == (_REGION, None)
        assert predictor._asked_once(run.for_step(), "b", 2, lambda: next(answers)) == (None, own)
        assert predictor._asked_once(run.for_step(), "b", 2, lambda: pytest.fail("asked again")) == (None, own)
    finally:
        predictor._ZERO_ROW_EXECUTOR.shutdown(wait=True)
