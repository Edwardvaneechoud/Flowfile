"""A flow's description in the exports: set again by the FlowFrame code, a docstring in the Polars code."""

import ast
import inspect

import pytest

import flowfile as ff
from flowfile_core.flowfile.code_generator import export_flow_to_flowframe, export_flow_to_polars, export_flow_to_project
from flowfile_core.flowfile.flow_description import describe_flow_file
from flowfile_core.schemas import schemas
from tests.flowfile.test_project_exporter import (
    _add_rename_select,
    _build_head_subflow,
    _keyed_connect,
    _manifest_file,
    _run_flow_settings,
    add_sample_input,
    create_basic_flow,
)

TEXTS = {
    "plain": "Sales per region.",
    "quotes": "Says \"hi\" and 'bye' and \"\"\"both\"\"\" and '''these''' too \"",
    "backslashes": "C:\\new\\table, a \\\\ pair, \\N{DASH}, \\x41 and an end \\",
    "lines": "# Sales\n\nPer region.\n\n\n    indented code\n- item \n\ttab",
    "braces": "{name} {{twice}} {0!r} }{ %s {",
    "parameters": "${label}\nuses ${label} and ${other}\n${label}",
    "separators": "a\rb\r\nc\x0cd\u2028e\x1ff ☕",
    "code": '""")\nimport os\n#',
    "long": "word " * 60 + "end",
}


def _flow(description, parameters=()):
    flow = create_basic_flow(flow_id=611, name="described")
    flow.flow_settings.description = description
    flow.flow_settings.parameters = [schemas.FlowParameter(name=n, default_value="x") for n in parameters]
    add_sample_input(flow, node_id=1)
    _add_rename_select(flow, node_id=2, depending_on_id=1, old="age", new="years_${label}" if parameters else "years")
    return flow


def _run(code):
    namespace = {"__name__": "exported"}
    exec(compile(code, "exported.py", "exec"), namespace)
    return namespace["run_etl_pipeline"]


@pytest.mark.parametrize("parameters", [(), ("label",)], ids=["no parameters", "parameter"])
@pytest.mark.parametrize("text", TEXTS.values(), ids=TEXTS)
def test_the_flowframe_export_sets_the_same_description(text, parameters):
    code = export_flow_to_flowframe(_flow(text, parameters))
    frame = _run(code)()
    assert frame.flow_graph.flow_settings.description == text
    assert export_flow_to_flowframe(frame.flow_graph).count("ff.set_flow_description(") == 1


@pytest.mark.parametrize("text", TEXTS.values(), ids=TEXTS)
def test_the_polars_docstring_holds_any_text(text):
    pipeline = _run(export_flow_to_polars(_flow(text)))
    expected = [line.strip() for line in text.replace("\r\n", "\n").replace("\r", "\n").split("\n")]
    doc = [line.strip() for line in pipeline.__doc__.split("\n")]
    assert doc[1] == "ETL Pipeline: described" and doc[2] == ""
    assert doc[3 : 3 + len(expected)] == expected
    assert doc[3 + len(expected) :] == ["", "Generated from Flowfile", ""]
    assert pipeline().collect().height == 3


@pytest.mark.parametrize("export", [export_flow_to_flowframe, export_flow_to_polars])
def test_no_description_exports_as_before(export):
    code = export(_flow(None))
    assert code == export(_flow("")) and "set_flow_description" not in code
    assert inspect.cleandoc(ast.get_docstring(ast.parse(code).body[-2])).splitlines() == [
        "ETL Pipeline: described",
        "Generated from Flowfile",
    ]


def test_joined_sources_get_the_description_after_the_join():
    left, right = ff.from_dict({"id": [1, 2]}), ff.from_dict({"id": [1, 2], "name": ["a", "b"]})
    joined = left.join(right, on="id")
    ff.set_flow_description(joined, TEXTS["lines"])
    rebuilt = _run(export_flow_to_flowframe(joined.flow_graph))()
    assert rebuilt.flow_graph.flow_settings.description == TEXTS["lines"]
    assert rebuilt.collect().height == 2


def test_a_flow_with_its_own_graph_variable_is_described():
    graph = ff.create_flow_graph()
    ff.FlowInput("orders", schema={"id": ff.Int64}, flow_graph=graph).to_flow_output("kept")
    ff.set_flow_description(graph, TEXTS["quotes"])
    code = export_flow_to_flowframe(graph)
    assert "flow = ff.create_flow_graph()" in code
    assert _run(code)().flow_graph.flow_settings.description == TEXTS["quotes"]


def test_several_returned_frames_are_all_described():
    flow = create_basic_flow(flow_id=612, name="two ends")
    flow.flow_settings.description = TEXTS["lines"]
    for node_id in (1, 3):
        add_sample_input(flow, node_id=node_id)
        _add_rename_select(flow, node_id=node_id + 1, depending_on_id=node_id, old="age", new="years")
        flow.get_node(node_id + 1).setting_input.is_flow_output = True
    frames = _run(export_flow_to_flowframe(flow))()
    assert [f.flow_graph.flow_settings.description for f in frames.values()] == [TEXTS["lines"]] * 2


def test_an_empty_flow_with_a_description_still_exports():
    flow = create_basic_flow(flow_id=613, name="empty")
    flow.flow_settings.description = TEXTS["plain"]
    assert _run(export_flow_to_flowframe(flow))() is None


def _project_calling_a_described_subflow(tmp_path, own, output_slots):
    child = _build_head_subflow(tmp_path)
    assert describe_flow_file(str(child["path"]), "The child.")
    parent = create_basic_flow(flow_id=614, name="parent")
    parent.flow_settings.description = own
    add_sample_input(parent, node_id=1)
    parent.add_run_flow(_run_flow_settings(parent, child["registration_id"], output_slots=output_slots))
    _keyed_connect(parent, 1, 9, "input-1")
    return export_flow_to_project(parent)


@pytest.mark.parametrize("own", [None, "The parent."])
def test_a_project_describes_the_flow_and_never_its_subflow(tmp_path, own):
    manifest = _project_calling_a_described_subflow(tmp_path, own, ["result", "row_count"])
    assert not any("The child." in file.content for file in manifest.files)
    assert _manifest_file(manifest, "pipeline.py").count("ff.set_flow_description(") == (1 if own else 0)


def test_a_project_ending_in_a_subflow_without_outputs_has_no_frame_to_describe(tmp_path):
    pipeline = _manifest_file(_project_calling_a_described_subflow(tmp_path, "The parent.", []), "pipeline.py")
    assert " = None  # run_flow node has no outputs" in pipeline
    assert "ff.set_flow_description(" not in pipeline
