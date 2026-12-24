"""Geometry from Polars Code through a flow: computed on a worker, kept by the nodes after it, shown and written as WKT."""

import polars as pl
import pytest

from flowfile_core.flowfile.code_generator.code_generator import (
    _render_polars_dtype,
    _sandbox_imports,
    export_flow_to_polars,
)
from flowfile_core.flowfile.execution.protocol import OperationKind
from flowfile_core.flowfile.flow_data_engine.flow_file_column.utils import cast_str_to_polars_type
from flowfile_core.flowfile.flow_node.requirements import requirements_for
from flowfile_core.schemas import input_schema, transform_schema
from shared.dtype_utils import dtype_text
from tests.flowfile.execution.graph_helpers import add_manual_input, add_promise, connect, make_graph

CITIES = [
    {"city": "Amsterdam", "lon": 4.9, "lat": 52.37},
    {"city": "Utrecht", "lon": 5.12, "lat": 52.09},
]
CODE = """
utrecht = geo.point(pl.lit(5.12), pl.lit(52.09), crs="EPSG:4326")
output_df = (
    input_df.with_columns(place=geo.point("lon", "lat", crs="EPSG:4326"))
    .with_columns(metres=geo.distance(pl.col("place"), utrecht).round(0))
)
"""


def polars_code(flow_id: int, node_id: int, depends_on: int, code: str) -> input_schema.NodePolarsCode:
    return input_schema.NodePolarsCode(
        flow_id=flow_id,
        node_id=node_id,
        depending_on_ids=[depends_on],
        polars_code_input=transform_schema.PolarsCodeInput(polars_code=code),
    )


@pytest.fixture(params=["local", "remote"])
def geometry_graph(request, running_worker, tmp_path):
    """Manual input 1 → Polars Code 2 → sort 3 → Polars Code 4 (reprojects) → CSV output 5."""
    graph = make_graph(9381)
    graph.execution_location = request.param
    add_manual_input(graph, 1, CITIES)
    add_promise(graph, 2, "polars_code")
    graph.add_polars_code(polars_code(graph.flow_id, 2, 1, CODE))
    connect(graph, 1, 2)
    add_promise(graph, 3, "sort")
    graph.add_sort(
        input_schema.NodeSort(
            flow_id=graph.flow_id,
            node_id=3,
            depending_on_id=2,
            sort_input=[transform_schema.SortByInput(column="metres", how="desc")],
        )
    )
    connect(graph, 2, 3)
    add_promise(graph, 4, "polars_code")
    graph.add_polars_code(
        polars_code(graph.flow_id, 4, 3, 'input_df.with_columns(rd=pl.col("place").geo.to_crs("EPSG:28992"))')
    )
    connect(graph, 3, 4)
    add_promise(graph, 5, "output")
    graph.add_output(
        input_schema.NodeOutput(
            flow_id=graph.flow_id,
            node_id=5,
            depending_on_id=4,
            output_settings=input_schema.OutputSettings(
                name="cities.csv",
                directory=str(tmp_path),
                file_type="csv",
                write_mode="overwrite",
                table_settings=input_schema.OutputCsvTable(),
            ),
        )
    )
    connect(graph, 4, 5)
    yield graph, tmp_path / "cities.csv"
    graph.close_flow()


def test_a_geometry_flow_predicts_runs_previews_and_writes(geometry_graph):
    graph, csv_path = geometry_graph
    place = next(c for c in graph.get_node(4).get_predicted_schema() if c.column_name == "place")
    assert place.semantic_type == "geometry"

    run = graph.run_graph()

    assert run.success, [(r.node_id, r.error) for r in run.node_step_result if not r.success]
    schema = {c.column_name: c for c in graph.get_node(4).schema}
    assert schema["place"].data_type.startswith("Extension('geoarrow.point'")
    assert schema["place"].semantic_type == schema["rd"].semantic_type == "geometry"
    assert "EPSG:28992" in schema["rd"].data_type

    rows = graph.get_node(3).get_table_example(True).data
    assert [(row["city"], row["place"]) for row in rows] == [
        ("Amsterdam", "POINT(4.9 52.37)"),
        ("Utrecht", "POINT(5.12 52.09)"),
    ]
    assert 34_000 < rows[0]["metres"] < 35_000 and rows[1]["metres"] == 0

    written = pl.read_csv(csv_path)
    assert written["place"].to_list() == ["POINT(4.9 52.37)", "POINT(5.12 52.09)"]


def test_the_polars_export_writes_the_same_csv(geometry_graph):
    graph, csv_path = geometry_graph
    add_promise(graph, 6, "select")
    graph.add_select(
        input_schema.NodeSelect(
            flow_id=graph.flow_id,
            node_id=6,
            depending_on_id=4,
            select_input=[
                transform_schema.SelectInput(
                    old_name="place", new_name="location", data_type="Extension('geoarrow.point', Struct({}))", is_altered=True
                )
            ],
        )
    )
    connect(graph, 4, 6)
    code = export_flow_to_polars(graph)

    assert '.alias("location").cast' not in code
    namespace = {}
    exec(code, namespace)
    namespace["run_etl_pipeline"]()

    written = pl.read_csv(csv_path)
    assert written["place"].to_list() == ["POINT(4.9 52.37)", "POINT(5.12 52.09)"]
    assert written["rd"][0].startswith("POINT(121")


def test_a_stored_geometry_dtype_reads_back():
    import geopolars as geo

    dtype = geo.PointXY(crs="EPSG:4326")
    assert cast_str_to_polars_type(dtype_text(dtype)) == dtype


def test_only_code_that_uses_geo_needs_geopolars():
    from flowfile_core.configs.node_store import node_dict

    def plugins(code):
        needs = requirements_for(node_dict["polars_code"], polars_code(1, 2, 1, code))
        assert needs.operation == OperationKind.polars_code
        return needs.plugins

    assert plugins(CODE) == {"geopolars"}
    assert plugins("output_df = input_df") == frozenset()


def test_exported_code_imports_geopolars_and_leaves_a_crs_name_alone():
    assert "import geopolars as geo" in _sandbox_imports(CODE)
    assert "import geopolars as geo" in _sandbox_imports('input_df.select(pl.col("g").geo.area())')
    assert _sandbox_imports("output_df = input_df") == set()
    crs = pl.Extension("geoarrow.wkt", pl.List(pl.String), '{"crs":"Date Time"}')
    assert _render_polars_dtype(crs) == """pl.Extension('geoarrow.wkt', pl.List(pl.String), '{"crs":"Date Time"}')"""
