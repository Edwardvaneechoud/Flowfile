"""``ff.set_flow_description`` and ``ff.register_flow(description=...)``: the text of the graph, its file and its row."""

from pathlib import Path
from uuid import uuid4

import pytest

import flowfile_frame as ff
from flowfile_core.database.connection import get_db_context
from flowfile_core.database.models import FlowRegistration
from flowfile_core.flowfile.manage.io_flowfile import open_flow
from flowfile_core.schemas.flow_description import DESCRIPTION_TOO_LONG, MAX_DESCRIPTION_LENGTH
from flowfile_frame.notebook import notebook_mode

TEXT = 'Orders per region, for "how much did we sell".\n\n## Notes\n\n- C:\\data and ${region}'


def _frame(**columns) -> ff.FlowFrame:
    return ff.from_dict(columns or {"id": [1, 2], "amount": [10, 20]})


def _described(flow) -> str | None:
    return flow.flow_graph.flow_settings.description


def _row_text(ref: ff.FlowRef) -> str | None:
    with get_db_context() as db:
        return db.get(FlowRegistration, ref.registration_id).description


@pytest.fixture
def schema() -> ff.SchemaReference:
    name = f"DescribedCat_{uuid4().hex[:8]}"
    return ff.CatalogReference(name, auto_create=True).schema("flows", auto_create=True)


@pytest.mark.parametrize("of", [lambda frame: frame, lambda frame: frame.flow_graph], ids=["frame", "graph"])
def test_set_and_clear(of):
    frame = _frame()
    assert _described(frame) is None
    assert ff.set_flow_description(of(frame), f"  {TEXT}\n") is None
    assert _described(frame) == _described(frame.filter(ff.col("id") > 1)) == TEXT
    ff.set_flow_description(of(frame), "")
    assert _described(frame) == ""


def test_refusals_leave_the_description():
    frame = _frame()
    ff.set_flow_description(frame, TEXT)
    with pytest.raises(ff.NativeNodeError, match="FlowGraph or a FlowFrame"):
        ff.set_flow_description("orders", TEXT)
    with pytest.raises(ff.NativeNodeError, match="is text, got NoneType"):
        ff.set_flow_description(frame, None)
    with pytest.raises(ff.NativeNodeError, match=DESCRIPTION_TOO_LONG):
        ff.set_flow_description(frame, "x" * (MAX_DESCRIPTION_LENGTH + 1))
    assert _described(frame) == TEXT


@pytest.mark.parametrize(
    "left, right, kept",
    [("left", "right", "left"), (None, "right", "right"), ("", "right", "right"), ("", None, ""), (None, None, None)],
)
def test_joining_two_flows_keeps_the_first_text(left, right, kept):
    orders, names = _frame(), _frame(id=[1, 2], name=["a", "b"])
    for frame, text in ((orders, left), (names, right)):
        if text is not None:
            ff.set_flow_description(frame, text)
    joined = orders.join(names, on="id")
    assert _described(joined) == _described(orders) == _described(names) == kept


def test_three_flows_keep_the_first_text_too():
    frames = [_frame(id=[i, i + 1]) for i in range(3)]
    ff.set_flow_description(frames[1], "second")
    ff.set_flow_description(frames[2], "third")
    assert _described(ff.concat(frames)) == "second"


@pytest.mark.parametrize("through_schema", [False, True])
def test_register_flow_writes_the_description_to_file_and_catalog(schema, through_schema):
    frame = _frame()
    if through_schema:
        ref = schema.register_flow(frame, name="orders", description=f"{TEXT}\n")
    else:
        ref = ff.register_flow(frame, name="orders", schema=schema, description=f"{TEXT}\n")
    assert _described(frame) == _row_text(ref) == open_flow(Path(ref.flow_path)).flow_settings.description == TEXT


def test_register_flow_without_a_description_leaves_the_flows_own(schema):
    frame = _frame()
    ff.set_flow_description(frame, TEXT)
    ref = schema.register_flow(frame, name="orders")
    assert _described(frame) == _row_text(ref) == TEXT

    rerun = _frame()
    assert schema.register_flow(rerun, name="orders") == ref
    assert _described(rerun) == _row_text(ref) == TEXT

    schema.register_flow(rerun, name="orders", description="")
    assert _described(rerun) == "" and _row_text(ref) is None


def test_a_too_long_description_registers_nothing(schema):
    frame = _frame()
    with pytest.raises(ff.NativeNodeError, match=DESCRIPTION_TOO_LONG):
        schema.register_flow(frame, name="orders", description="x" * (MAX_DESCRIPTION_LENGTH + 1))
    assert schema.list_flows() == [] and _described(frame) is None


def test_refused_in_a_notebook():
    with notebook_mode() as mode:
        with pytest.raises(ff.NativeNodeError, match="not available in a notebook"):
            ff.set_flow_description(_frame(), TEXT)
        assert mode.graph.flow_settings.description is None
