"""Exported code for the spatial nodes: the Polars script computes what the flow does, and the FlowFrame script
places the same nodes."""

import polars as pl
import pytest

from flowfile_core.flowfile.code_generator.code_generator import export_flow_to_flowframe, export_flow_to_polars
from flowfile_core.notebook.render import render
from flowfile_core.schemas import transform_schema
from tests.flowfile.execution.graph_helpers import add_manual_input, make_graph
from tests.flowfile.test_geospatial_nodes import CITIES, DEPOTS, RD, _add

geo = pytest.importorskip("geopolars")


def build_spatial_flow():
    """Cities 1 → points 2 → zones 3 → info 4; depots 5 → points 6; match 7 (6 within 3) → distance 10 on its
    matched output; nearest 8 (2 to 6); plain buffer 9 of 2."""
    graph = make_graph(9394, execution_location="local")
    create = transform_schema.GeoCreatePointsInput(x_column="lon", y_column="lat")
    add_manual_input(graph, 1, CITIES)
    _add(graph, 2, "geo_create_points", [1], create)
    zone = transform_schema.GeoBufferInput(
        geometry_column="point", distance=20_000, calculation_crs=RD, output_column_name="zone"
    )
    _add(graph, 3, "geo_buffer", [2], zone)
    info = transform_schema.GeoSpatialInfoInput(geometry_column="zone", measures=["area", "length", "point_count"])
    _add(graph, 4, "geo_spatial_info", [3], info)
    add_manual_input(graph, 5, DEPOTS)
    _add(graph, 6, "geo_create_points", [5], create)
    match = transform_schema.GeoSpatialMatchInput(target_column="point", universe_column="zone", relation="within")
    _add(graph, 7, "geo_spatial_match", [6, 3], match)
    nearest = transform_schema.GeoFindNearestInput(
        target_column="point", universe_column="point", number_of_matches=2, max_distance=40_000
    )
    _add(graph, 8, "geo_find_nearest", [2, 6], nearest)
    _add(graph, 9, "geo_buffer", [2], transform_schema.GeoBufferInput(geometry_column="point", distance=0.5))
    distance = transform_schema.GeoDistanceInput(from_column="point", to_column="zone", output_column_name="to_edge")
    _add(graph, 10, "geo_distance", [7], distance)
    return graph


@pytest.fixture
def graph():
    graph = build_spatial_flow()
    yield graph
    graph.close_flow()


def _as_text(frame: pl.LazyFrame) -> pl.DataFrame:
    """*frame* collected with every geometry as WKT and its rows in one order."""
    result = frame.collect()
    shapes = [name for name, dtype in result.schema.items() if isinstance(dtype, pl.BaseExtension)]
    result = result.with_columns(geo.to_wkt(name).ext.storage() for name in shapes)
    return result.sort(result.columns)


def test_the_polars_export_computes_what_the_flow_does(graph):
    code = export_flow_to_polars(graph)

    body, _, result = code.rpartition("    return ")
    namespace: dict = {}
    exec(f"{body}    return locals() or {result}", namespace)
    frames = [value for value in namespace["run_etl_pipeline"]().values() if isinstance(value, pl.LazyFrame)]

    by_columns = {tuple(frame.collect_schema().names()): frame for frame in frames}
    for node_id in (4, 8, 9, 10):
        expected = graph.get_node(node_id).get_resulting_data().data_frame.lazy()
        names = tuple(expected.collect_schema().names())
        assert names in by_columns, (node_id, names, list(by_columns))
        assert _as_text(by_columns[names]).equals(_as_text(expected)), node_id
    assert "import geopolars as geo" in code and "from flowfile" not in code


def test_the_exported_find_nearest_refuses_a_name_an_input_has_as_the_node_does():
    from flowfile_core.flowfile.code_generator import spatial_handlers as handlers
    from flowfile_core.flowfile.flow_data_engine import geospatial

    namespace: dict = {"pl": pl, "geo": geo}
    for helper in (handlers._DISTANCE_EXPR_HELPER, handlers._UNIVERSE_RENAMES_HELPER, handlers._FIND_NEAREST_HELPER):
        exec(helper, namespace)
    cities = pl.LazyFrame(CITIES).with_columns(point=geo.point("lon", "lat", crs="EPSG:4326"))
    depots = pl.LazyFrame(DEPOTS).with_columns(point=geo.point("lon", "lat", crs="EPSG:4326"))
    settings = transform_schema.GeoFindNearestInput(
        target_column="point", universe_column="point", distance_column_name="city"
    )

    with pytest.raises(ValueError) as from_node:
        geospatial.geo_find_nearest_frame(cities, depots, settings)
    with pytest.raises(ValueError) as from_export:
        namespace["_flowfile_find_nearest"](cities, depots, "point", "point", 1, None, "city", "nearest_rank")

    assert str(from_export.value) == str(from_node.value)


def test_the_polars_export_binds_both_outputs_of_a_spatial_match(graph):
    code = export_flow_to_polars(graph)

    assert "_matched, " in code and "_unmatched = _flowfile_spatial_match(" in code
    assert '"point", "zone", "within")' in code
    assert code.count("def _flowfile_universe_renames(") == 1 and code.count("def _flowfile_geo_distance(") == 1


def test_the_flowframe_export_calls_the_native_methods_with_only_what_was_changed(graph):
    code = export_flow_to_flowframe(graph)

    for call in (
        '.geo_create_points("lon", "lat")',
        '.geo_buffer("point", 20000.0, calculation_crs="EPSG:28992", output_column="zone")',
        '.geo_buffer("point", 0.5)',
        '.geo_spatial_info("zone", ["area", "length", "point_count"])',
        '"point", "zone", relation="within")',
        '"point", "point", number_of_matches=2, max_distance=40000.0)',
        '.geo_distance("point", "zone", output_column="to_edge")',
    ):
        assert call in code, call
    assert "_flowfile_" not in code and "import geopolars" not in code


def test_the_canvas_notebook_writes_every_spatial_node_as_code_it_can_read_back(graph):
    rendering = render(graph)

    cells = {node_id: cell for cell in rendering.cells for node_id in cell.node_ids}
    assert {cells[node_id].status for node_id in range(1, 11)} == {"code"}
    assert "spatial_match_7_matched, spatial_match_7_unmatched = " in cells[7].code
    assert ".geo_spatial_match(" in cells[7].code and "spatial_match_7_matched.geo_distance(" in cells[10].code
