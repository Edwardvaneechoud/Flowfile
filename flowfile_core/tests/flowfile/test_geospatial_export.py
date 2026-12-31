"""Exported code for the spatial nodes: the Polars script computes what the flow does, and the FlowFrame script
places the same nodes."""

import json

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
    matched output; nearest 8 (2 to 6) → info 12 on its unmatched output; nearest 11 (6 to the zones 3); buffer 9 of 2
    in degrees; grid points 13 of 1 → buffer 14 in their own system and 15 in another → info 16 and distance 17, flat."""
    graph = make_graph(9394, execution_location="local")
    create = transform_schema.GeoCreatePointsInput(x_column="lon", y_column="lat")
    add_manual_input(graph, 1, CITIES)
    _add(graph, 2, "geo_create_points", [1], create)
    zone = transform_schema.GeoBufferInput(
        geometry_column="point", distance=20, unit="kilometers", output_column_name="zone"
    )
    _add(graph, 3, "geo_buffer", [2], zone)
    info = transform_schema.GeoSpatialInfoInput(
        geometry_column="zone", measures=["area", "length", "point_count"], unit="miles"
    )
    _add(graph, 4, "geo_spatial_info", [3], info)
    add_manual_input(graph, 5, DEPOTS)
    _add(graph, 6, "geo_create_points", [5], create)
    match = transform_schema.GeoSpatialMatchInput(target_column="point", universe_column="zone", relation="within")
    _add(graph, 7, "geo_spatial_match", [6, 3], match)
    nearest = transform_schema.GeoFindNearestInput(
        target_column="point", universe_column="point", number_of_matches=2, unit="kilometers", max_distance=20
    )
    _add(graph, 8, "geo_find_nearest", [2, 6], nearest)
    _add(
        graph, 9, "geo_buffer", [2], transform_schema.GeoBufferInput(geometry_column="point", distance=0.5, unit="crs")
    )
    distance = transform_schema.GeoDistanceInput(
        from_column="point", to_column="zone", unit="feet", output_column_name="to_edge"
    )
    _add(graph, 10, "geo_distance", [7], distance)
    near_zone = transform_schema.GeoFindNearestInput(
        target_column="point", universe_column="zone", max_distance=3_000, distance_column_name="to_zone"
    )
    _add(graph, 11, "geo_find_nearest", [6, 3], near_zone)
    left_over = transform_schema.GeoSpatialInfoInput(geometry_column="point", measures=["point_count"])
    _add(graph, 12, "geo_spatial_info", [8], left_over, output_handle="output-1")
    grid = transform_schema.GeoCreatePointsInput(x_column="lon", y_column="lat", crs=RD, output_column_name="grid")
    _add(graph, 13, "geo_create_points", [1], grid)
    own = transform_schema.GeoBufferInput(geometry_column="grid", distance=-1, unit="crs", output_column_name="gone")
    _add(graph, 14, "geo_buffer", [13], own)
    other = transform_schema.GeoBufferInput(
        geometry_column="grid", distance=100, unit="crs", calculation_crs="EPSG:32631", output_column_name="around"
    )
    _add(graph, 15, "geo_buffer", [13], other)
    flat = transform_schema.GeoSpatialInfoInput(geometry_column="around", measures=["area", "length"], unit="crs")
    _add(graph, 16, "geo_spatial_info", [15], flat)
    apart = transform_schema.GeoDistanceInput(from_column="grid", to_column="around", unit="crs")
    _add(graph, 17, "geo_distance", [15], apart)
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
    for node_id in (4, 8, 9, 10, 11, 12, 14, 16, 17):
        expected = graph.get_node(node_id).get_resulting_data().data_frame.lazy()
        names = tuple(expected.collect_schema().names())
        assert names in by_columns, (node_id, names, list(by_columns))
        assert _as_text(by_columns[names]).equals(_as_text(expected)), node_id
    assert by_columns[("city", "lon", "lat", "point", "point_point_count")].collect()["city"].to_list() == ["Amsterdam"]
    assert "import geopolars as geo" in code and "from flowfile" not in code


@pytest.mark.parametrize("distance", [50, -5])
@pytest.mark.parametrize(
    ("dtype", "texts"),
    [
        (geo.MultiPolygonXY, ["MULTIPOLYGON(((0 54, 8 54, 8 56, 0 54)), ((-56 2, -52 2, -52 4, -56 2)))", None]),
        (geo.MultiPointXY, ["MULTIPOINT((4 20), (4.1 20), (4 60))", None]),
    ],
)
def test_the_exported_buffer_treats_parts_and_missing_places_as_the_node_does(dtype, texts, distance):
    from flowfile_core.flowfile.code_generator import spatial_handlers as handlers
    from flowfile_core.flowfile.flow_data_engine import geospatial

    namespace: dict = {"pl": pl, "geo": geo, "json": json}
    for helper in (handlers._CRS_HELPER, handlers._MOVED_HELPER, handlers._ZONE_HELPER, handlers._BUFFER_HELPER):
        exec(helper, namespace)
    parts = pl.LazyFrame({"shape": texts}).select(shape=geo.from_wkt("shape", dtype, crs="EPSG:4326"))
    places = pl.LazyFrame({"x": [4.0, float("nan")]}).select(shape=geo.point("x", pl.lit(52.0), crs="EPSG:28992"))
    settings = transform_schema.GeoBufferInput(geometry_column="shape", distance=distance, unit="kilometers")

    for frame in (parts, places):
        expected = geospatial.geo_buffer_frame(frame, settings).select("buffer")
        exported = namespace["_flowfile_buffer"](frame, "shape", distance * 1000.0, "buffer").select("buffer")
        assert _as_text(exported).equals(_as_text(expected))


def test_the_exported_find_nearest_refuses_a_name_an_input_has_as_the_node_does():
    from flowfile_core.flowfile.code_generator import spatial_handlers as handlers
    from flowfile_core.flowfile.flow_data_engine import geospatial

    namespace: dict = {"pl": pl, "geo": geo}
    for helper in (*handlers._DISTANCE_EXPR_HELPERS, handlers._UNIVERSE_RENAMES_HELPER, handlers._FIND_NEAREST_HELPER):
        exec(helper, namespace)
    cities = pl.LazyFrame(CITIES).with_columns(point=geo.point("lon", "lat", crs="EPSG:4326"))
    depots = pl.LazyFrame(DEPOTS).with_columns(point=geo.point("lon", "lat", crs="EPSG:4326"))
    settings = transform_schema.GeoFindNearestInput(
        target_column="point", universe_column="point", distance_column_name="city"
    )

    with pytest.raises(ValueError) as from_node:
        geospatial.geo_find_nearest_frames(cities, depots, settings)
    with pytest.raises(ValueError) as from_export:
        namespace["_flowfile_find_nearest"](cities, depots, "point", "point", 1, None, "city", "nearest_rank", 1.0)

    assert str(from_export.value) == str(from_node.value)


def test_the_polars_export_binds_both_outputs(graph):
    code = export_flow_to_polars(graph)

    assert "_unmatched = _flowfile_find_nearest(" in code
    assert "_matched, " in code and "_unmatched = _flowfile_spatial_match(" in code
    assert '"point", "zone", "within")' in code
    assert code.count("def _flowfile_universe_renames(") == 1 and code.count("def _flowfile_geo_distance(") == 1


def test_the_flowframe_export_calls_the_native_methods_with_only_what_was_changed(graph):
    code = export_flow_to_flowframe(graph)

    for call in (
        '.geo_create_points("lon", "lat")',
        '.geo_buffer("point", 20.0, unit="kilometers", output_column="zone")',
        '.geo_buffer("point", 0.5, unit="crs")',
        '.geo_buffer("grid", 100.0, unit="crs", calculation_crs="EPSG:32631", output_column="around")',
        '.geo_spatial_info("zone", ["area", "length", "point_count"], unit="miles")',
        '"point", "zone", relation="within")',
        '"point", "point", number_of_matches=2, unit="kilometers", max_distance=20.0)',
        '"point", "zone", max_distance=3000.0, distance_column="to_zone")',
        '.geo_distance("point", "zone", unit="feet", output_column="to_edge")',
        '.geo_distance("grid", "around", unit="crs")',
    ):
        assert call in code, call
    assert "_flowfile_" not in code and "import geopolars" not in code


def test_the_flowframe_export_builds_the_nodes_with_the_same_results(graph):
    """The exported script run as it is: each frame it makes holds what the node it stands for gives."""
    code = export_flow_to_flowframe(graph)

    body, _, result = code.rpartition("    return ")
    namespace: dict = {}
    exec(f"{body}    return locals() or {result}", namespace)
    frames = [value for value in namespace["run_etl_pipeline"]().values() if type(value).__name__ == "FlowFrame"]

    by_columns = {tuple(frame.columns): frame for frame in frames}
    for node_id in (4, 8, 9, 10, 11, 12, 14, 16, 17):
        expected = graph.get_node(node_id).get_resulting_data().data_frame.lazy()
        names = tuple(expected.collect_schema().names())
        assert _as_text(by_columns[names].data).equals(_as_text(expected)), node_id


def test_the_canvas_notebook_writes_every_spatial_node_as_code_it_can_read_back(graph):
    rendering = render(graph)

    cells = {node_id: cell for cell in rendering.cells for node_id in cell.node_ids}
    assert {cells[node_id].status for node_id in range(1, 18)} == {"code"}
    assert "spatial_match_7_matched, spatial_match_7_unmatched = " in cells[7].code
    assert "nearest_8_matched, nearest_8_unmatched = " in cells[8].code
    assert "nearest_8_unmatched.geo_spatial_info(" in cells[12].code
    assert ".geo_spatial_match(" in cells[7].code and "spatial_match_7_matched.geo_distance(" in cells[10].code


@pytest.mark.parametrize("node", ["distance", "info", "nearest"])
def test_the_exported_code_refuses_to_measure_in_degrees_as_the_node_does(node):
    """An exported script would otherwise answer in degrees where the node stops."""
    graph = make_graph(9395, execution_location="local")
    try:
        points = transform_schema.GeoCreatePointsInput(x_column="lon", y_column="lat")
        add_manual_input(graph, 1, CITIES)
        _add(graph, 2, "geo_create_points", [1], points)
        add_manual_input(graph, 3, DEPOTS)
        _add(graph, 4, "geo_create_points", [3], points)
        if node == "distance":
            settings = transform_schema.GeoDistanceInput(from_column="point", to_column="point", unit="crs")
            _add(graph, 5, "geo_distance", [2], settings)
        elif node == "info":
            settings = transform_schema.GeoSpatialInfoInput(geometry_column="point", measures=["length"], unit="crs")
            _add(graph, 5, "geo_spatial_info", [2], settings)
        else:
            settings = transform_schema.GeoFindNearestInput(target_column="point", universe_column="point", unit="crs")
            _add(graph, 5, "geo_find_nearest", [2, 4], settings)
        namespace: dict = {}
        exec(export_flow_to_polars(graph), namespace)
        with pytest.raises(ValueError, match="longitude and latitude, which has no unit of length"):
            namespace["run_etl_pipeline"]()
    finally:
        graph.close_flow()
