"""An inner or left join runs on its inputs' own key columns: no key is renamed before the join."""

import polars as pl
import pytest

from flowfile_core.flowfile.flow_data_engine.flow_data_engine import FlowDataEngine
from flowfile_core.flowfile.flow_data_engine.join import native_join
from flowfile_core.schemas import transform_schema

LEFT_ROWS = [{"a_id": 1, "a_val": "x"}, {"a_id": 2, "a_val": "y"}, {"a_id": 3, "a_val": "z"}]
RIGHT_ROWS = [{"b_id": 1, "b_val": "one"}, {"b_id": 3, "b_val": "three"}]
ID_LEFT_ROWS = [{"id": 1, "val": "x"}, {"id": 2, "val": "y"}]
ID_RIGHT_ROWS = [{"id": 2, "val": "two"}, {"id": 5, "val": "five"}]


def _select(*columns) -> transform_schema.JoinInputs:
    """One side's selection; a column is a name, or ``(name, new_name, keep)``."""
    renames = [
        transform_schema.SelectInput(column)
        if isinstance(column, str)
        else transform_schema.SelectInput(column[0], column[1], keep=column[2])
        for column in columns
    ]
    return transform_schema.JoinInputs(renames=renames)


def _join_input(left, right, how="inner", on=("a_id", "b_id")) -> transform_schema.JoinInput:
    return transform_schema.JoinInput(
        join_mapping=[transform_schema.JoinMap(left_col=on[0], right_col=on[1])],
        left_select=left,
        right_select=right,
        how=how,
    )


def _joined(join_input, left_rows=LEFT_ROWS, right_rows=RIGHT_ROWS) -> FlowDataEngine:
    return FlowDataEngine(left_rows).join(
        join_input=join_input, other=FlowDataEngine(right_rows), verify_integrity=False, auto_generate_selection=True
    )


def _lazy(rows) -> pl.LazyFrame:
    return FlowDataEngine(rows).data_frame.lazy()


def _native(join_input, left_rows=LEFT_ROWS, right_rows=RIGHT_ROWS):
    manager = transform_schema.JoinInputManager(join_input)
    return native_join(manager, list(left_rows[0]), list(right_rows[0]))


def test_a_join_that_drops_its_right_key_has_the_plan_of_the_join_written_in_polars():
    join_input = _join_input(_select("a_id", "a_val"), _select("b_val", ("b_id", "b_id", False)))

    plan = _joined(join_input).data_frame.explain()

    written = _lazy(LEFT_ROWS).join(_lazy(RIGHT_ROWS), left_on=["a_id"], right_on=["b_id"], how="inner")
    assert plan == written.explain()


def test_a_join_that_keeps_its_right_key_has_the_plan_of_the_join_written_in_polars():
    right_rows = [{"b_val": "one", "b_id": 1}, {"b_val": "three", "b_id": 3}]
    join_input = _join_input(_select("a_id", "a_val"), _select("b_val", "b_id"))

    plan = _joined(join_input, right_rows=right_rows).data_frame.explain()

    written = _lazy(LEFT_ROWS).join(
        _lazy(right_rows), left_on=["a_id"], right_on=["b_id"], how="inner", coalesce=False
    )
    assert plan == written.explain()


@pytest.mark.parametrize(
    "join_input",
    [
        pytest.param(_join_input(_select("a_id", "a_val"), _select("b_id", "b_val")), id="right key kept"),
        pytest.param(
            _join_input(_select(("a_id", "left_key", True), "a_val"), _select(("b_id", "right_key", True), "b_val")),
            id="both keys renamed",
        ),
        pytest.param(
            _join_input(_select("a_val", ("a_id", "a_id", False)), _select("b_val", ("b_id", "b_id", False))),
            id="no key kept",
        ),
    ],
)
def test_no_join_key_is_renamed_before_the_join(join_input):
    plan = _joined(join_input).data_frame.explain()

    assert "_FLOWFILE_JOIN_KEY" not in plan
    assert 'LEFT PLAN ON: [col("a_id")]' in plan
    assert 'RIGHT PLAN ON: [col("b_id")]' in plan


@pytest.mark.parametrize(
    ("join_input", "expected"),
    [
        pytest.param(
            _join_input(_select("a_id", "a_val"), _select("b_val", ("b_id", "b_id", False))),
            {"a_id": [1, 3], "a_val": ["x", "z"], "b_val": ["one", "three"]},
            id="inner",
        ),
        pytest.param(
            _join_input(_select("a_id", "a_val"), _select("b_val", ("b_id", "b_id", False)), how="left"),
            {"a_id": [1, 2, 3], "a_val": ["x", "y", "z"], "b_val": ["one", None, "three"]},
            id="left",
        ),
        pytest.param(
            _join_input(_select(("a_id", "a_id", False), "a_val"), _select("b_val", ("b_id", "b_id", False))),
            {"a_val": ["x", "z"], "b_val": ["one", "three"]},
            id="left key not kept",
        ),
        pytest.param(
            _join_input(
                _select("a_id", ("a_val", "left_value", True)),
                _select(("b_val", "right_value", True), ("b_id", "b_id", False)),
            ),
            {"a_id": [1, 3], "left_value": ["x", "z"], "right_value": ["one", "three"]},
            id="renamed columns",
        ),
        pytest.param(
            _join_input(_select("a_val", "a_id"), _select("b_val", ("b_id", "b_id", False))),
            {"a_val": ["x", "z"], "a_id": [1, 3], "b_val": ["one", "three"]},
            id="left columns in another order",
        ),
        pytest.param(
            _join_input(_select("a_id", "a_val"), _select("b_id", "b_val")),
            {"a_id": [1, 3], "a_val": ["x", "z"], "b_val": ["one", "three"], "b_id": [1, 3]},
            id="right key kept, after the other right columns",
        ),
        pytest.param(
            _join_input(_select("a_id", "a_val"), _select("b_id", "b_val"), how="left"),
            {"a_id": [1, 2, 3], "a_val": ["x", "y", "z"], "b_val": ["one", None, "three"], "b_id": [1, None, 3]},
            id="left join, right key kept",
        ),
        pytest.param(
            _join_input(_select(("a_id", "left_key", True), "a_val"), _select(("b_id", "right_key", True), "b_val")),
            {"left_key": [1, 3], "a_val": ["x", "z"], "b_val": ["one", "three"], "right_key": [1, 3]},
            id="both keys renamed",
        ),
    ],
)
def test_a_join_returns_the_rows_and_columns_its_settings_ask_for(join_input, expected):
    assert _native(join_input) is not None

    result = _joined(join_input)

    assert result.columns == list(expected)
    result.assert_equal(FlowDataEngine(expected))


def test_keys_of_one_name_leave_one_column_where_the_right_key_is_dropped():
    join_input = _join_input(_select("id", ("val", "left_val", True)), _select("val", ("id", "id", False)), on=("id", "id"))

    result = _joined(join_input, ID_LEFT_ROWS, ID_RIGHT_ROWS)

    assert result.columns == ["id", "left_val", "val"]
    result.assert_equal(FlowDataEngine([{"id": 2, "left_val": "y", "val": "two"}]))


def test_columns_named_on_both_sides_take_the_suffix_the_selection_gives_them():
    join_input = _join_input(_select("id", "val"), _select("id", "val"), how="left", on=("id", "id"))

    result = _joined(join_input, ID_LEFT_ROWS, ID_RIGHT_ROWS)

    assert result.columns == ["id", "val", "val_right", "id_right"]
    expected = {"id": [1, 2], "val": ["x", "y"], "val_right": [None, "two"], "id_right": [None, 2]}
    result.assert_equal(FlowDataEngine(expected))


def test_a_shared_suffix_is_the_one_polars_joins_with():
    renamed = _select(("id", "id_right", True), ("val", "val_right", True))
    mixed = _select(("id", "other_id", True), ("val", "val_right", True))

    assert _native(_join_input(_select("id", "val"), renamed, on=("id", "id")), ID_LEFT_ROWS, ID_RIGHT_ROWS).suffix == (
        "_right"
    )
    plan = _native(_join_input(_select("id", "val"), mixed, on=("id", "id")), ID_LEFT_ROWS, ID_RIGHT_ROWS)
    assert plan.suffix == "_FLOWFILE_RIGHT"
    assert ("id_FLOWFILE_RIGHT", "other_id") in plan.output


def test_a_suffix_that_would_name_a_column_twice_is_not_used():
    left_rows = [{"id": 1, "val": "x", "val_right": "kept"}]
    join_input = _join_input(
        _select("id", "val", ("val_right", "val_right", False)),
        _select(("id", "id", False), ("val", "val_right", True)),
        on=("id", "id"),
    )

    plan = _native(join_input, left_rows, ID_RIGHT_ROWS)

    assert plan.suffix == "_FLOWFILE_RIGHT"
    result = _joined(join_input, left_rows, [{"id": 1, "val": "one"}])
    assert result.columns == ["id", "val", "val_right"]
    result.assert_equal(FlowDataEngine([{"id": 1, "val": "x", "val_right": "one"}]))


@pytest.mark.parametrize(
    "join_input",
    [
        pytest.param(
            _join_input(_select("a_id", "a_val"), _select("b_val", ("b_id", "b_id", False)), how="right"),
            id="right join",
        ),
        pytest.param(
            _join_input(_select("a_id", "a_val"), _select("b_val", ("b_id", "b_id", False)), how="outer"),
            id="outer join",
        ),
        pytest.param(
            _join_input(
                _select(("a_id", "a_id", False), ("a_val", "a_val", False)),
                _select(("b_val", "b_val", False), ("b_id", "b_id", False)),
            ),
            id="no column kept",
        ),
    ],
)
def test_a_join_polars_cannot_run_this_way_keeps_its_temporary_key_names(join_input):
    assert _native(join_input) is None
