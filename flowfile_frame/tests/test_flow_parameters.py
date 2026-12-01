"""Flow parameters in the Python API.

``${name}`` references resolve when a node is built, the way the run loop resolves them;
``ff.Parameter`` is declared once and used as a value in expressions, gates and subflow calls;
a parameter in a column-name position is refused up front.
"""

import os
import tempfile
from pathlib import Path

import polars as pl
import pytest
from polars.testing import assert_frame_equal

import flowfile_frame as ff
from flowfile_core.flowfile.manage.io_flowfile import open_flow

from .native_helpers import core_node

ORDERS = {"id": [1, 2, 3, 4], "amount": [10.0, 25.0, 70.0, 120.0], "flag": [True, False, True, False]}
SUPPORTED_USES = "ff.lit(...), in comparisons, in ff.Gate(parameter=...) or in ff.RunFlow(params=...)"


def _orders() -> tuple[ff.FlowGraph, ff.FlowFrame]:
    child = ff.create_flow_graph()
    return child, ff.FlowInput("orders", sample=ORDERS, flow_graph=child)


def _min_amount() -> ff.Parameter:
    return ff.Parameter("min_amount", default=0, type="integer")


def test_symptom_builds_with_the_declared_type_and_schema():
    child = ff.create_flow_graph()
    raw = ff.FlowInput("orders", schema={"id": ff.Int64, "amount": ff.Float64}, flow_graph=child)
    ff.add_flow_parameter(child, _min_amount())
    kept = raw.filter(ff.col("amount") >= ff.lit("${min_amount}").cast(ff.Int64))
    kept.to_flow_output("orders_clean")
    assert kept.collect().schema == pl.Schema({"id": pl.Int64, "amount": pl.Float64})


def test_build_uses_the_parameter_value_at_the_moment_the_node_is_built():
    child, raw = _orders()
    ff.add_flow_parameter(child, _min_amount())
    at_zero = raw.filter(ff.col("amount") >= ff.lit("${min_amount}").cast(ff.Int64))
    assert at_zero.collect()["id"].to_list() == [1, 2, 3, 4]

    ff.set_flow_parameter(child, "min_amount", 20)
    at_twenty = raw.filter(ff.col("amount") >= ff.lit("${min_amount}").cast(ff.Int64))
    assert at_twenty.collect()["id"].to_list() == [2, 3, 4]
    assert at_zero.collect()["id"].to_list() == [1, 2, 3, 4]


@pytest.mark.parametrize("wrap", [lambda p: p, ff.lit], ids=["bare", "lit"])
def test_parameter_predicate_lowers_onto_a_native_filter_keeping_the_reference(wrap):
    child, raw = _orders()
    min_amount = _min_amount()
    ff.add_flow_parameter(child, min_amount)
    ff.set_flow_parameter(child, min_amount, 20)
    kept = raw.filter(ff.col("amount") >= wrap(min_amount))
    node = core_node(kept)
    assert node.node_type == "filter"
    assert node.setting_input.filter_input.advanced_filter == "([amount] >= ${min_amount})"
    assert kept.collect()["id"].to_list() == [2, 3, 4]


def test_string_parameter_lowers_onto_a_native_formula():
    child, raw = _orders()
    region = ff.Parameter("region", default="EU")
    ff.add_flow_parameter(child, region)
    tagged = raw.with_columns(ff.lit(region).alias("r"))
    node = core_node(tagged)
    assert node.node_type == "formula"
    assert [entry.function for entry in node.setting_input.entries] == ["${region}"]
    assert tagged.collect()["r"].to_list() == ["EU"] * 4


def test_boolean_parameter_compares_on_both_emission_paths():
    child, raw = _orders()
    flag = ff.Parameter("flag_on", default=True, type="boolean")
    ff.add_flow_parameter(child, flag)
    native = raw.filter(ff.col("flag") == flag)
    assert core_node(native).node_type == "filter"
    assert native.collect()["id"].to_list() == [1, 3]

    ff.set_flow_parameter(child, flag, False)
    as_code = raw.with_columns((ff.col("flag") == flag).map_elements(lambda v: v, return_dtype=ff.Boolean).alias("m"))
    assert core_node(as_code).node_type == "polars_code"
    assert as_code.collect()["m"].to_list() == [False, True, False, True]


@pytest.mark.parametrize(
    "kwargs, dtype, repr_str",
    [
        ({}, pl.String, 'pl.lit("${p}")'),
        ({"type": "enum", "default": "a", "enum_values": ["a", "b"]}, pl.String, 'pl.lit("${p}")'),
        ({"type": "integer"}, pl.Int64, 'pl.lit("${p}").cast(pl.Int64, strict=True)'),
        ({"type": "float"}, pl.Float64, 'pl.lit("${p}").cast(pl.Float64, strict=True)'),
        ({"type": "boolean"}, pl.Boolean, '(pl.lit("${p}") == "true")'),
    ],
)
def test_to_expr_renders_by_type(kwargs, dtype, repr_str):
    parameter = ff.Parameter("p", **kwargs)
    expr = parameter.to_expr()
    assert parameter.dtype == dtype
    assert expr._ff_repr == "${p}" == parameter.ref
    assert expr._repr_str == repr_str
    assert pl.select(expr.expr.alias("x")).schema["x"] == dtype
    literal = ff.lit(1)
    assert (expr.column_name, expr.agg_func, expr.is_complex) == (
        literal.column_name,
        literal.agg_func,
        literal.is_complex,
    )


def test_parameter_object_contract():
    parameter = ff.Parameter("limit", default="5", type="integer", description="rows")
    assert repr(parameter) == "Parameter('limit', type='integer', default=5)"
    assert (parameter.name, parameter.type, parameter.default) == ("limit", "integer", 5)
    assert parameter.model.default_value == "5" and parameter.model.description == "rows"
    assert parameter == ff.Parameter("limit") and parameter != ff.Parameter("other")
    assert parameter != "limit"
    assert {parameter: 1}[ff.Parameter("limit", type="float")] == 1
    with pytest.raises(ff.NativeNodeError, match="not a valid integer"):
        ff.Parameter("limit", default="many", type="integer")


def test_add_flow_parameter_takes_only_a_parameter_and_stores_a_copy():
    child, raw = _orders()
    min_amount = _min_amount()
    assert ff.add_flow_parameter(child, min_amount) is min_amount
    ff.set_flow_parameter(raw, min_amount, 7)
    assert child.flow_settings.parameters[-1].default_value == "7"
    assert min_amount.default == 0
    with pytest.raises(ff.NativeNodeError, match="already declared"):
        ff.add_flow_parameter(child, ff.Parameter("min_amount"))
    with pytest.raises(ff.NativeNodeError, match=r"takes a ff\.Parameter.*ff\.Parameter\(name"):
        ff.add_flow_parameter(child, "region")
    with pytest.raises(TypeError):
        ff.add_flow_parameter(child, "region", default="EU")


def test_gate_takes_a_parameter():
    source = ff.from_dict({"a": [1, 2]})
    env = ff.Parameter("env", default="prod")
    ff.add_flow_parameter(source, env)
    gate = ff.Gate(source, parameter=env, value="prod")
    assert gate.node.setting_input.gate_input.parameter == "env"
    assert gate.is_open is True
    ff.set_flow_parameter(source, env, "dev")
    assert gate.is_open is False


def test_gate_value_takes_a_parameter_as_its_reference():
    source = ff.from_dict({"a": [1, 2]})
    env, wanted = ff.Parameter("env", default="prod"), ff.Parameter("wanted", default="prod")
    ff.add_flow_parameter(source, env)
    ff.add_flow_parameter(source, wanted)
    gate = ff.Gate(source, parameter=env, value=wanted)
    assert gate.node.setting_input.gate_input.value == "${wanted}"
    assert gate.is_open is True
    ff.set_flow_parameter(source, wanted, "dev")
    assert gate.is_open is False


def test_independent_parameter_expressions_lower_onto_one_formula_node():
    child, raw = _orders()
    min_amount, region = _min_amount(), ff.Parameter("region", default="EU")
    ff.add_flow_parameter(child, min_amount)
    ff.add_flow_parameter(child, region)
    tagged = raw.with_columns(ff.lit(region).alias("r"), (ff.col("amount") + min_amount).alias("shifted"))
    node = core_node(tagged)
    assert node.node_type == "formula"
    assert [entry.function for entry in node.setting_input.entries] == ["${region}", "([amount] + ${min_amount})"]
    assert tagged.collect()["r"].to_list() == ["EU"] * 4


@pytest.mark.parametrize(
    "combine, expected_ids",
    [
        (lambda kept, other: kept.join(other.select("id"), on="id"), [2, 3]),
        (lambda kept, other: ff.concat([kept, other]), [1, 2, 2, 3, 3]),
    ],
    ids=["join", "concat"],
)
def test_upstream_reference_resolves_when_a_merge_rebuilds_the_graph(combine, expected_ids):
    """A merge rebuilds every node without its result, so reading the new node re-executes the filter."""
    source = ff.from_dict({"id": [1, 2, 3], "amount": [5.0, 30.0, 50.0]})
    min_amount = _min_amount()
    ff.add_flow_parameter(source, min_amount)
    ff.set_flow_parameter(source, min_amount, 20)
    kept = source.filter(ff.col("amount") >= min_amount)
    other = ff.from_dict({"id": [1, 2, 3], "amount": [0.0, 0.0, 0.0]})

    combined = combine(kept, other)

    assert sorted(combined.collect()["id"].to_list()) == expected_ids
    assert kept.select("id").collect()["id"].to_list() == [2, 3]


def test_upstream_reference_resolves_after_a_graph_reset():
    child, raw = _orders()
    ff.add_flow_parameter(child, _min_amount())
    kept = raw.filter(ff.col("amount") >= _min_amount())
    ff.set_flow_parameter(child, "min_amount", 50)
    child.reset()
    assert kept.select("id").collect()["id"].to_list() == [3, 4]


@pytest.mark.parametrize("declare_other", [False, True], ids=["no-parameters", "other-parameters"])
@pytest.mark.parametrize(
    "build",
    [
        lambda raw: raw.filter(ff.col("amount") >= ff.Parameter("nope", type="integer")),
        lambda raw: raw.filter(ff.col("amount") >= ff.lit("${nope}").cast(ff.Int64)),
        lambda raw: raw.with_columns(ff.lit("${nope}").alias("x")),
        lambda raw: ff.Node("filter", raw, settings={"filter_input": {"advanced_filter": "[amount] > ${nope}"}}),
    ],
    ids=["parameter", "lit-cast", "formula", "native-node"],
)
def test_undeclared_parameter_raises_at_build(build, declare_other):
    child, raw = _orders()
    if declare_other:
        ff.add_flow_parameter(child, ff.Parameter("other", default=1, type="integer"))
    with pytest.raises(ff.NativeNodeError, match=r"undeclared flow parameter\(s\) \['nope'\].*add_flow_parameter"):
        build(raw)


def test_polars_code_references_sit_inside_a_string_literal():
    child, raw = _orders()
    ff.add_flow_parameter(child, _min_amount())
    ff.set_flow_parameter(child, "min_amount", 50)
    code = 'output_df = input_df.filter(pl.col("amount") >= pl.lit("${min_amount}").cast(pl.Float64))'
    node = ff.Node("polars_code", raw, settings={"polars_code_input": {"polars_code": code}})
    assert node.output.collect()["id"].to_list() == [3, 4]
    assert "${min_amount}" in node.node.setting_input.polars_code_input.polars_code

    bare = 'output_df = input_df.filter(pl.col("amount") >= ${min_amount})'
    with pytest.raises(ff.NativeNodeError, match="(?i)syntax"):
        ff.Node("polars_code", raw, settings={"polars_code_input": {"polars_code": bare}})


def test_string_parameter_with_quotes_stays_a_string_in_polars_code():
    child, raw = _orders()
    label = ff.add_flow_parameter(child, ff.Parameter("label", default='O\'Brien said "hi"'))
    labelled = raw.with_columns(ff.lit(label).str.slice(0).alias("label"))
    node = core_node(labelled)
    assert node.node_type == "polars_code"
    assert 'pl.lit("${label}")' in node.setting_input.polars_code_input.polars_code
    assert labelled.collect()["label"].to_list() == ['O\'Brien said "hi"'] * 4

    injected = 'x") + pl.lit("y\nC:\\new "quoted"'
    ff.set_flow_parameter(child, label, injected)
    assert child.run_graph().success
    result = node.get_resulting_data().data_frame
    result = result.collect() if isinstance(result, pl.LazyFrame) else result
    assert result["label"].to_list() == [injected] * 4
    assert 'pl.lit("${label}")' in node.setting_input.polars_code_input.polars_code


def test_save_and_open_keeps_the_reference():
    child, raw = _orders()
    ff.add_flow_parameter(child, _min_amount())
    kept = raw.filter(ff.col("amount") >= _min_amount())
    kept.collect()
    with tempfile.TemporaryDirectory() as tmp:
        path = os.path.join(tmp, "child.yaml")
        kept.save_graph(path)
        reopened = open_flow(Path(path))
    reopened.execution_location = "local"
    node = reopened.get_node(kept.node_id)
    assert node.setting_input.filter_input.advanced_filter == "([amount] >= ${min_amount})"
    assert [p.name for p in reopened.flow_settings.parameters] == ["min_amount"]
    reopened.run_graph()
    result = node.get_resulting_data().data_frame
    result = result.collect() if isinstance(result, pl.LazyFrame) else result
    assert_frame_equal(result, pl.DataFrame(ORDERS))


@pytest.mark.parametrize(
    "build, position",
    [
        (lambda raw, p: ff.col(p), "ff.col"),
        (lambda raw, p: raw.select(p), "select"),
        (lambda raw, p: raw.select("${region}"), "select"),
        (lambda raw, p: raw.group_by(p), "group_by"),
        (lambda raw, p: raw.join(raw, on=p), "join keys"),
        (lambda raw, p: raw.rename({"id": p}), "rename"),
        (lambda raw, p: ff.col("id").alias(p), "alias"),
        (lambda raw, p: raw.sort("${x}"), "sort"),
        (lambda raw, p: raw.drop(p), "drop"),
        (lambda raw, p: raw.unique(subset=[p]), "unique(subset=)"),
        (lambda raw, p: raw.with_row_index(name=p), "with_row_index(name=)"),
        (lambda raw, p: ff.FlowInput("i", schema={p: ff.Int64}), "FlowInput(schema=)"),
        (lambda raw, p: raw.to_flow_output(p), "to_flow_output"),
        (lambda raw, p: raw.filter(flowfile_formula="[${region}] == 'EU'"), "filter formula"),
        (
            lambda raw, p: raw.with_columns(flowfile_formulas=["[${region}]"], output_column_names=["r"]),
            "with_columns(flowfile_formulas=)",
        ),
        (lambda raw, p: ff.Gate(raw, "[${region}] == 'EU'"), "Gate formula"),
        (lambda raw, p: ff.col("id").name.prefix(p), "name.prefix"),
        (lambda raw, p: ff.col("id").name.suffix("_${region}"), "name.suffix"),
    ],
)
def test_parameter_in_a_column_name_position_raises(build, position):
    child, raw = _orders()
    region = ff.Parameter("region", default="EU")
    ff.add_flow_parameter(child, region)
    with pytest.raises(ff.NativeNodeError) as info:
        build(raw, region)
    message = str(info.value)
    assert f"`{position}" in message
    assert "values, not column names" in message and SUPPORTED_USES in message


def test_parameter_as_a_formula_value_is_supported():
    child, raw = _orders()
    ff.add_flow_parameter(child, ff.Parameter("region", default="EU"))
    tagged = raw.with_columns(ff.lit("EU").alias("region"))
    kept = tagged.filter(flowfile_formula="[region] == ${region}")
    assert core_node(kept).node_type == "filter"
    assert kept.collect().height == 4


def test_a_parameter_is_taken_as_a_whole_formula_and_stored_as_its_reference():
    source = ff.from_dict({"a": [1, 2]})
    name, keep = ff.Parameter("name", default="x"), ff.Parameter("keep", default=True, type="boolean")
    ff.add_flow_parameter(source, name)
    ff.add_flow_parameter(source, keep)
    typed = source.with_columns(flowfile_formulas=[name], output_column_names=["o"], output_column_datatypes=["Auto"])
    untyped = source.with_columns(flowfile_formulas=[name], output_column_names=["o"])
    kept = source.filter(flowfile_formula=keep)
    passed, failed = source.filter_split(flowfile_formula=keep)
    assert core_node(typed).setting_input.function.function == "${name}"
    assert typed.collect()["o"].to_list() == untyped.collect()["o"].to_list() == ["x", "x"]
    assert core_node(kept).setting_input.filter_input.advanced_filter == "${keep}"
    assert (kept.collect().height, passed.collect().height, failed.collect().height) == (2, 2, 0)


def test_a_parameter_core_cannot_substitute_is_refused_as_a_formula():
    source = ff.from_dict({"a": [1, 2]})
    dashed = ff.Parameter("my-flag", default=True, type="boolean")
    ff.add_flow_parameter(source, dashed)
    with pytest.raises(ff.NativeNodeError, match="letters, digits and underscores"):
        source.filter(flowfile_formula=dashed)
    with pytest.raises(ff.NativeNodeError, match="letters, digits and underscores"):
        source.filter_split(flowfile_formula=dashed)
    with pytest.raises(ff.NativeNodeError, match="letters, digits and underscores"):
        source.with_columns(flowfile_formulas=[dashed], output_column_names=["o"])


def test_a_non_boolean_parameter_is_refused_as_a_row_condition():
    source = ff.from_dict({"a": [1, 2]})
    name = ff.Parameter("name", default="x")
    ff.add_flow_parameter(source, name)
    with pytest.raises(ff.NativeNodeError, match="boolean condition"):
        source.filter(flowfile_formula=name)
    with pytest.raises(ff.NativeNodeError, match="boolean condition"):
        source.filter_split(flowfile_formula=name)


def test_a_bare_parameter_as_a_gate_formula_points_to_the_parameter_gate():
    source = ff.from_dict({"a": [1, 2]})
    keep = ff.Parameter("keep", default=True, type="boolean")
    ff.add_flow_parameter(source, keep)
    with pytest.raises(ff.NativeNodeError, match=r"parameter=keep.*\$\{keep\}"):
        ff.Gate(source, keep)
    assert ff.Gate(source, parameter=keep, value=True).is_open is True


def test_multi_field_formula_and_dynamic_rename_take_a_parameter_as_their_text():
    source = ff.from_dict({"a": [1, 2], "b": [3, 4]})
    factor, tag = ff.Parameter("factor", default=10, type="integer"), ff.Parameter("tag", default="p_")
    ff.add_flow_parameter(source, factor)
    ff.add_flow_parameter(source, tag)
    scaled = source.multi_field_formula(factor)
    prefixed = source.dynamic_rename(mode="prefix", prefix=tag)
    renamed = source.dynamic_rename(mode="formula", formula=tag, columns=["a"])
    assert core_node(scaled).setting_input.multi_field_formula_input.formula == "${factor}"
    assert scaled.collect().to_dicts() == [{"a": 10, "b": 10}, {"a": 10, "b": 10}]
    assert core_node(prefixed).setting_input.dynamic_rename_input.prefix == "${tag}"
    assert prefixed.collect().columns == ["p_a", "p_b"]
    assert core_node(renamed).setting_input.dynamic_rename_input.formula == "${tag}"
    assert renamed.collect().columns == ["p_", "b"]


def test_set_flow_parameter_refuses_another_parameter_as_the_value():
    child, _ = _orders()
    min_amount, floor = _min_amount(), ff.Parameter("floor", default=5, type="integer")
    ff.add_flow_parameter(child, min_amount)
    ff.add_flow_parameter(child, floor)
    with pytest.raises(ff.NativeNodeError, match=r"cannot be another parameter \(\$\{floor\}\)"):
        ff.set_flow_parameter(child, min_amount, floor)
    assert child.flow_settings.parameters[0].default_value == "0"


@pytest.mark.parametrize(
    "build, method, hint",
    [
        (lambda p: ff.col("amount").clip(p), "clip", "ff.lit(parameter)"),
        (lambda p: ff.col("amount").clip(upper_bound=[p]), "clip", "ff.lit(parameter)"),
        (lambda p: ff.col("amount").shift(fill_value={"v": (p,)}), "shift", "ff.lit(parameter)"),
        (lambda p: ff.col("amount").fill_null(p), "fill_null", "ff.lit(parameter)"),
        (lambda p: ff.col("amount").fill_nan(p), "fill_nan", "ff.lit(parameter)"),
        (lambda p: ff.col("amount").is_in([p]), "is_in", "compare with =="),
    ],
)
def test_parameter_as_an_expr_method_argument_raises(build, method, hint):
    child, _ = _orders()
    min_amount = _min_amount()
    ff.add_flow_parameter(child, min_amount)
    with pytest.raises(ff.NativeNodeError) as info:
        build(min_amount)
    message = str(info.value)
    assert message.startswith(f"{method}() takes no ff.Parameter") and hint in message


def test_parameter_through_lit_works_as_an_expr_method_argument():
    child, raw = _orders()
    ceiling = ff.add_flow_parameter(child, ff.Parameter("ceiling", default=50, type="integer"))
    clipped = raw.select(ff.col("amount").clip(upper_bound=ff.lit(ceiling)))
    assert clipped.collect()["amount"].to_list() == [10.0, 25.0, 50.0, 50.0]


def test_a_fill_takes_a_parameter_through_lit():
    child = ff.create_flow_graph()
    raw = ff.FlowInput("orders", sample={"amount": [10.0, None, 70.0]}, flow_graph=child)
    floor = ff.add_flow_parameter(child, ff.Parameter("floor", default=5.0, type="float"))
    filled = raw.with_columns(ff.col("amount").fill_null(ff.lit(floor)))
    assert core_node(filled).setting_input.function.function == "coalesce([amount], ${floor})"
    assert filled.collect()["amount"].to_list() == [10.0, 5.0, 70.0]
