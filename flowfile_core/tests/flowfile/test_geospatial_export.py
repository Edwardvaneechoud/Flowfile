"""Exported code for the spatial nodes: the Polars script computes what the flow does, and the FlowFrame script
places the same nodes."""

import json

import polars as pl
import pytest

from flowfile_core.flowfile.code_generator import spatial_handlers as handlers
from flowfile_core.flowfile.code_generator.code_generator import (
    UnsupportedNodeError,
    export_flow_to_flowframe,
    export_flow_to_polars,
)
from flowfile_core.flowfile.flow_data_engine import geospatial
from flowfile_core.notebook.render import render
from flowfile_core.schemas import transform_schema
from tests.flowfile.execution.graph_helpers import add_manual_input, make_graph
from tests.flowfile.test_geospatial_nodes import CITIES, DEGREES, DEPOTS, RD, _add, shapes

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


ROUTE_STOPS = [
    {"route": route, "stop": stop, "nr": 10 * index + stop, "lon": lon + east, "lat": lat + north}
    for index, (route, lon, lat) in enumerate([("west", 4.4, 52.0), ("east", 5.6, 52.2)])
    for stop, (east, north) in enumerate([(0.0, 0.0), (0.1, 0.001), (0.2, 0.0), (0.2, 0.1), (0.05, 0.12)])
]
SHAPE_NODES = (3, 5, 6, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20)
"""The nodes whose result an export holds in a variable of its own: 4 is written into the chain of 20."""


def build_shape_flow():
    """Stops 1 → points 2 → hulls 3, polygons 4 and one line 5 → fewer points 6; points 2 → zones 7 and 8 → info 9 (to
    keep them apart) → the five actions 10 to 14; ring 11 → fewer points 15 and clipped grid 16; one grid 17 over the
    hulls 3, a grid 18 along the line 5, and the hulls 3 → fewer points 19 in degrees; whole cells 20 per polygon 4."""
    graph = make_graph(9396, execution_location="local")
    generalize, process = transform_schema.GeoGeneralizeInput, transform_schema.GeoSpatialProcessInput
    build, grid = transform_schema.GeoBuildShapesInput, transform_schema.GeoMakeGridInput
    add_manual_input(graph, 1, ROUTE_STOPS)
    _add(graph, 2, "geo_create_points", [1], transform_schema.GeoCreatePointsInput(x_column="lon", y_column="lat"))
    hull = build(point_column="point", group_columns=["route"], output_column_name="hull")
    _add(graph, 3, "geo_build_shapes", [2], hull)
    area = build(
        point_column="point", shape="polygon", group_columns=["route"], order_column="stop", output_column_name="area"
    )
    _add(graph, 4, "geo_build_shapes", [2], area)
    path = build(point_column="point", shape="line", order_column="nr", output_column_name="path")
    _add(graph, 5, "geo_build_shapes", [2], path)
    rough = generalize(geometry_column="path", distance=2, unit="miles", output_column_name="rough")
    _add(graph, 6, "geo_generalize", [5], rough)
    for node_id, source, name, size in ((7, 2, "wide", 9), (8, 7, "narrow", 4)):
        zone = transform_schema.GeoBufferInput(
            geometry_column="point", distance=size, unit="kilometers", output_column_name=name
        )
        _add(graph, node_id, "geo_buffer", [source], zone)
    corners = transform_schema.GeoSpatialInfoInput(geometry_column="narrow", measures=["point_count"])
    _add(graph, 9, "geo_spatial_info", [8], corners)
    actions = ("combine", "first_minus_second", "second_minus_first", "intersection", "inverse_intersection")
    for node_id, action in enumerate(actions, 10):
        settings = process(first_column="wide", second_column="narrow", action=action, output_column_name=action)
        _add(graph, node_id, "geo_spatial_process", [9], settings)
    smooth = generalize(
        geometry_column="first_minus_second", distance=5_000, keep_small_parts=True, output_column_name="smooth"
    )
    _add(graph, 15, "geo_generalize", [11], smooth)
    cut = grid(geometry_column="first_minus_second", cell_size=4, per_shape=True, clip=True)
    _add(graph, 16, "geo_make_grid", [11], cut)
    overall = grid(
        geometry_column="hull", cell_size=5, unit="miles", name_column_name="cell", output_column_name="square"
    )
    _add(graph, 17, "geo_make_grid", [3], overall)
    _add(graph, 18, "geo_make_grid", [5], grid(geometry_column="path", cell_size=0.1, unit="crs", per_shape=True))
    flat = generalize(geometry_column="hull", distance=0.01, unit="crs")
    _add(graph, 19, "geo_generalize", [3], flat)
    _add(graph, 20, "geo_make_grid", [4], grid(geometry_column="area", per_shape=True))
    return graph


@pytest.fixture
def shape_graph():
    graph = build_shape_flow()
    yield graph
    graph.close_flow()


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


def _variables(code: str) -> list:
    """What every variable of an exported script holds once it ran."""
    body, _, result = code.rpartition("    return ")
    namespace: dict = {}
    exec(f"{body}    return locals() or {result}", namespace)
    return list(namespace["run_etl_pipeline"]().values())


def _defined(*helpers: str) -> dict:
    """The names a script has that defines *helpers*."""
    namespace: dict = {"pl": pl, "geo": geo, "json": json}
    for helper in helpers:
        exec(helper, namespace)
    return namespace


def test_the_polars_export_computes_what_the_flow_does(graph):
    code = export_flow_to_polars(graph)

    frames = [value for value in _variables(code) if isinstance(value, pl.LazyFrame)]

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
    namespace = _defined(*handlers._BUFFER_HELPERS)
    parts = pl.LazyFrame({"shape": texts}).select(shape=geo.from_wkt("shape", dtype, crs="EPSG:4326"))
    places = pl.LazyFrame({"x": [4.0, float("nan")]}).select(shape=geo.point("x", pl.lit(52.0), crs="EPSG:28992"))
    settings = transform_schema.GeoBufferInput(geometry_column="shape", distance=distance, unit="kilometers")

    for frame in (parts, places):
        expected = geospatial.geo_buffer_frame(frame, settings).select("buffer")
        exported = namespace["_flowfile_buffer"](frame, "shape", distance * 1000.0, "buffer").select("buffer")
        assert _as_text(exported).equals(_as_text(expected))


def test_the_exported_find_nearest_refuses_a_name_an_input_has_as_the_node_does():
    namespace = _defined(
        *handlers._DISTANCE_EXPR_HELPERS, handlers._UNIVERSE_RENAMES_HELPER, handlers._FIND_NEAREST_HELPER
    )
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
    frames = [value for value in _variables(export_flow_to_flowframe(graph)) if type(value).__name__ == "FlowFrame"]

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


@pytest.mark.parametrize("export", [export_flow_to_polars, export_flow_to_flowframe], ids=["polars", "flowframe"])
def test_an_export_of_the_nodes_that_make_shapes_gives_what_the_flow_does(shape_graph, export):
    code = export(shape_graph)

    frames = [getattr(value, "data", value) for value in _variables(code)]
    by_columns = {tuple(f.collect_schema().names()): f for f in frames if isinstance(f, pl.LazyFrame)}
    for node_id in SHAPE_NODES:
        expected = shape_graph.get_node(node_id).get_resulting_data().data_frame.lazy()
        names = tuple(expected.collect_schema().names())
        assert names in by_columns, (node_id, names, list(by_columns))
        assert by_columns[names].collect_schema() == expected.collect_schema(), node_id
        result = _as_text(expected)
        assert result.height and _as_text(by_columns[names]).equals(result), node_id
    if export is export_flow_to_polars:
        assert "from flowfile" not in code and code.count("def _flowfile_moved(") == 1


def test_the_flowframe_export_of_the_nodes_that_make_shapes_writes_only_what_was_changed(shape_graph):
    code = export_flow_to_flowframe(shape_graph)

    for call in (
        '.geo_build_shapes("point", "convex_hull", group_by=["route"], output_column="hull")',
        '.geo_build_shapes("point", "polygon", group_by=["route"], order_by="stop", output_column="area")',
        '.geo_build_shapes("point", "line", order_by="nr", output_column="path")',
        '.geo_generalize("path", 2.0, unit="miles", output_column="rough")',
        '.geo_generalize("first_minus_second", 5000.0, keep_small_parts=True, output_column="smooth")',
        '.geo_generalize("hull", 0.01, unit="crs")',
        '.geo_spatial_process("wide", "narrow", "combine", output_column="combine")',
        '.geo_make_grid("first_minus_second", 4.0, per_shape=True, clip=True)',
        '.geo_make_grid("hull", 5.0, unit="miles", name_column="cell", output_column="square")',
        '.geo_make_grid("path", 0.1, unit="crs", per_shape=True)',
        '.geo_make_grid("area", 1.0, per_shape=True)',
    ):
        assert call in code, call
    assert "_flowfile_" not in code and "import geopolars" not in code


def test_the_canvas_notebook_writes_the_nodes_that_make_shapes_as_code(shape_graph):
    cells = {node_id: cell for cell in render(shape_graph).cells for node_id in cell.node_ids}

    assert {cells[node_id].status for node_id in range(1, 21)} == {"code"}


_RING = "((4 52, 4.01 52.0004, 4.02 52, 4.1 52, 4.1 52.1, 4 52.1, 4 52))"
_HOLED = "((5 51, 5.3 51, 5.3 51.2, 5 51.2, 5 51), (5.1 51.1, 5.1001 51.1, 5.1 51.1001, 5.1 51.1))"
_SMALL = "((8 60, 8.0001 60, 8 60.0001, 8 60))"
_LINE_TEXT = "(4 52, 4.01 52.0004, 4.02 52, 4.1 52.1)"
KINDS = {
    "polygon": (geo.PolygonXY, [f"POLYGON{_RING}", f"POLYGON{_HOLED}", f"POLYGON{_SMALL}", None]),
    "multipolygon": (geo.MultiPolygonXY, [f"MULTIPOLYGON({_RING}, {_SMALL})", f"MULTIPOLYGON({_HOLED})", None]),
    "linestring": (geo.LineStringXY, [f"LINESTRING{_LINE_TEXT}", None]),
    "multilinestring": (geo.MultiLineStringXY, [f"MULTILINESTRING({_LINE_TEXT}, (8 60, 8.1 60.1))", None]),
    "point": (geo.PointXY, ["POINT(4 52)", None]),
    "multipoint": (geo.MultiPointXY, ["MULTIPOINT((4 52), (4.1 52.1))", None]),
}


@pytest.fixture(params=[DEGREES, RD])
def crs(request):
    return request.param


@pytest.fixture(params=KINDS)
def one_kind(request, crs):
    """A geometry column of one kind, with a missing row, in one of two coordinate systems."""
    dtype, texts = KINDS[request.param]
    return shapes(*texts, dtype=dtype).with_columns(geo.to_crs("shape", crs)).with_row_index("row")


def _same(exported: pl.LazyFrame, expected: pl.LazyFrame) -> None:
    assert exported.collect_schema() == expected.collect_schema()
    assert _as_text(exported).equals(_as_text(expected))


@pytest.mark.parametrize("keep", [True, False])
@pytest.mark.parametrize("over_ground", [True, False])
def test_the_exported_generalize_treats_every_kind_as_the_node_does(one_kind, crs, over_ground, keep):
    generalize = _defined(*handlers._GENERALIZE_HELPERS)["_flowfile_generalize"]
    distance = 50 if over_ground or crs == RD else 0.0005
    settings = transform_schema.GeoGeneralizeInput(
        geometry_column="shape", distance=distance, unit="feet" if over_ground else "crs", keep_small_parts=keep
    )

    exported = generalize(one_kind, "shape", distance, 0.3048 if over_ground else None, keep, "generalized")

    _same(exported, geospatial.geo_generalize_frame(one_kind, settings))


@pytest.mark.parametrize(("per_shape", "clip"), [(False, False), (True, False), (True, True)])
@pytest.mark.parametrize("over_ground", [True, False])
def test_the_exported_grid_covers_every_kind_as_the_node_does(one_kind, crs, over_ground, per_shape, clip):
    if clip and "polygon" not in one_kind.collect_schema()["shape"].ext_name():
        pytest.skip("only polygons are clipped to")
    make_grid = _defined(*handlers._MAKE_GRID_HELPERS)["_flowfile_make_grid"]
    size = 20 if over_ground else 0.2 if crs == DEGREES else 20_000
    settings = transform_schema.GeoMakeGridInput(
        geometry_column="shape", cell_size=size, unit="kilometers" if over_ground else "crs", per_shape=per_shape, clip=clip
    )

    metres = 1000.0 if over_ground else None
    exported = make_grid(one_kind, "shape", size, metres, per_shape, clip, "grid_name", "grid")

    _same(exported, geospatial.geo_make_grid_frame(one_kind, settings))


@pytest.mark.parametrize("second_kind", ["polygon", "multipolygon"])
@pytest.mark.parametrize("first_kind", ["polygon", "multipolygon"])
@pytest.mark.parametrize(
    "action", ["combine", "intersection", "inverse_intersection", "first_minus_second", "second_minus_first"]
)
def test_the_exported_spatial_process_treats_parts_and_missing_shapes_as_the_node_does(action, first_kind, second_kind):
    process = _defined(*handlers._SPATIAL_PROCESS_HELPERS)["_flowfile_spatial_process"]
    square, other = "((0 0, 2 0, 2 2, 0 2, 0 0))", "((1 1, 3 1, 3 3, 1 3, 1 1))"

    def column(name, kind, *rings):
        texts = [ring and (f"POLYGON{ring}" if kind == "polygon" else f"MULTIPOLYGON({ring})") for ring in rings]
        return shapes(*texts, dtype=KINDS[kind][0]).rename({"shape": name})

    frame = pl.concat(
        [
            column("a", first_kind, square, square, square, None, None),
            column("b", second_kind, other, square, None, other, None),
        ],
        how="horizontal",
    )
    settings = transform_schema.GeoSpatialProcessInput(first_column="a", second_column="b", action=action)

    _same(process(frame, "a", "b", action, "processed"), geospatial.geo_spatial_process_frame(frame, settings))


_GENERALIZE, _GRID = transform_schema.GeoGeneralizeInput, transform_schema.GeoMakeGridInput
_PROCESS, _BUILD = transform_schema.GeoSpatialProcessInput, transform_schema.GeoBuildShapesInput


@pytest.mark.parametrize(
    ("item", "settings", "message"),
    [
        ("geo_generalize", _GENERALIZE(geometry_column="gone"), 'geometry column "gone" is not in the input'),
        ("geo_generalize", _GENERALIZE(geometry_column="city"), '"city" holds String, not a geometry'),
        ("geo_generalize", _GENERALIZE(geometry_column="bare_zone"), "names no coordinate system"),
        ("geo_make_grid", _GRID(geometry_column="gone"), 'geometry column "gone" is not in the input'),
        ("geo_make_grid", _GRID(geometry_column="bare"), "names no coordinate system"),
        (
            "geo_make_grid",
            _GRID(geometry_column="point", per_shape=True, clip=True),
            'Clipping a grid works on polygons, and "point" holds point geometries',
        ),
        (
            "geo_spatial_process",
            _PROCESS(first_column="zone", second_column="grid_zone"),
            '"zone" is in EPSG:4326 and "grid_zone" in EPSG:28992',
        ),
        (
            "geo_spatial_process",
            _PROCESS(first_column="bare_zone", second_column="zone"),
            '"bare_zone" is in no coordinate system and "zone" in EPSG:4326',
        ),
        (
            "geo_spatial_process",
            _PROCESS(first_column="zone", second_column="point"),
            'Spatial process works on polygons, and "point" holds point geometries',
        ),
        ("geo_spatial_process", _PROCESS(first_column="zone", second_column="gone"), '"gone" is not in the input'),
        ("geo_build_shapes", _BUILD(point_column="zone"), 'works on points, and "zone" holds polygon geometries'),
        (
            "geo_build_shapes",
            _BUILD(point_column="point", group_columns=["gone"]),
            'The column "gone" is not in the input',
        ),
        (
            "geo_build_shapes",
            _BUILD(point_column="point", shape="line", order_column="gone"),
            'The column "gone" is not in the input',
        ),
    ],
)
def test_the_exported_code_refuses_what_the_node_refuses_in_the_same_words(item, settings, message):
    create, buffer = transform_schema.GeoCreatePointsInput, transform_schema.GeoBufferInput
    graph = make_graph(9398, execution_location="local")
    try:
        add_manual_input(graph, 1, CITIES)
        for node_id, name, crs in ((2, "point", DEGREES), (3, "grid", RD), (4, "bare", None)):
            points = create(x_column="lon", y_column="lat", crs=crs, output_column_name=name)
            _add(graph, node_id, "geo_create_points", [node_id - 1], points)
        for node_id, point, name in ((5, "point", "zone"), (6, "grid", "grid_zone"), (7, "bare", "bare_zone")):
            zone = buffer(geometry_column=point, distance=1, unit="crs", output_column_name=name)
            _add(graph, node_id, "geo_buffer", [node_id - 1], zone)
        source = graph.get_node(7).get_resulting_data().data_frame.lazy()
        _add(graph, 8, item, [7], settings)
        namespace: dict = {}
        exec(export_flow_to_polars(graph), namespace)

        with pytest.raises(ValueError, match=message) as from_node:
            getattr(geospatial, f"{item}_frame")(source, settings)
        with pytest.raises(ValueError) as from_export:
            namespace["run_etl_pipeline"]()

        assert str(from_export.value) == str(from_node.value)
    finally:
        graph.close_flow()


def test_the_exported_code_refuses_an_encoded_geometry_in_the_words_of_the_node():
    geometry = _defined(handlers._GEOMETRY_HELPER)["_flowfile_geometry"]
    written = shapes("POLYGON((0 0, 1 0, 1 1, 0 0))").with_columns(geo.to_wkt("shape"))

    with pytest.raises(ValueError, match="holds its geometry as wkt, which cannot be computed on") as from_node:
        geospatial.geometry_dtype(written.collect_schema(), "shape")
    with pytest.raises(ValueError) as from_export:
        geometry(written, "shape")

    assert str(from_export.value) == str(from_node.value)


@pytest.mark.parametrize("per_shape", [True, False])
def test_the_exported_grid_stops_at_the_same_number_of_cells(per_shape):
    make_grid = _defined(*handlers._MAKE_GRID_HELPERS)["_flowfile_make_grid"]
    frame = shapes("POLYGON((4 52, 4.1 52, 4.1 52.1, 4 52))")
    settings = _GRID(geometry_column="shape", cell_size=1, unit="meters", per_shape=per_shape)

    with pytest.raises(pl.exceptions.PolarsError, match=r"Make grid would make \d+ cells") as from_node:
        geospatial.geo_make_grid_frame(frame, settings).collect()
    with pytest.raises(pl.exceptions.PolarsError) as from_export:
        make_grid(frame, "shape", 1, 1.0, per_shape, False, "grid_name", "grid").collect()

    sentence = geospatial.GRID_LIMIT.split("{}")[-1]
    assert sentence in str(from_export.value)
    assert str(from_export.value).split(sentence)[0] == str(from_node.value).split(sentence)[0]


@pytest.mark.parametrize(
    ("item", "settings", "message"),
    [
        ("geo_make_grid", _GRID(geometry_column="point", clip=True), "every shape has a grid of its own"),
        ("geo_generalize", _GENERALIZE(geometry_column="point", distance=0), "needs a distance above 0"),
        ("geo_build_shapes", _BUILD(point_column="point", shape="line"), "needs an order column"),
        ("geo_spatial_process", _PROCESS(first_column="", second_column="point"), "needs a first geometry column"),
    ],
)
def test_settings_the_node_refuses_are_not_exported_to_polars(item, settings, message):
    graph = make_graph(9399, execution_location="local")
    try:
        add_manual_input(graph, 1, CITIES)
        _add(graph, 2, "geo_create_points", [1], transform_schema.GeoCreatePointsInput(x_column="lon", y_column="lat"))
        _add(graph, 3, item, [2], settings)
        with pytest.raises(UnsupportedNodeError, match=message):
            export_flow_to_polars(graph)
    finally:
        graph.close_flow()


ODD_SHAPES = {
    "an empty shape": lambda: shapes("POLYGON EMPTY", "POLYGON((4 52, 4.1 52, 4.1 52.1, 4 52))", None),
    "the edge of the map": lambda: shapes("POLYGON((166 -47, 178.5 -47, 178.5 -34, 166 -47))"),
    "a wide projected shape": lambda: shapes("POLYGON((100000 400000, 200000 400000, 200000 500000, 100000 400000))", crs=RD),
    "points without a place": lambda: pl.LazyFrame({"x": [float("nan"), 5.0]}).select(
        shape=geo.point("x", pl.lit(52.0), crs="EPSG:4326")
    ),
}


@pytest.mark.parametrize("per_shape", [True, False])
@pytest.mark.parametrize("odd", ODD_SHAPES)
def test_the_exported_grid_treats_odd_shapes_as_the_node_does(odd, per_shape):
    make_grid = _defined(*handlers._MAKE_GRID_HELPERS)["_flowfile_make_grid"]
    frame = ODD_SHAPES[odd]()
    settings = _GRID(geometry_column="shape", cell_size=50, per_shape=per_shape)

    exported = make_grid(frame, "shape", 50, 1000.0, per_shape, False, "grid_name", "grid")

    _same(exported, geospatial.geo_make_grid_frame(frame, settings))


def test_the_exported_combine_stops_on_a_polygon_that_crosses_itself():
    process = _defined(*handlers._SPATIAL_PROCESS_HELPERS)["_flowfile_spatial_process"]
    crossed = shapes("POLYGON((0 0, 2 2, 2 0, 0 2, 0 0))").with_columns(other=pl.col("shape"))
    with pytest.raises(pl.exceptions.PolarsError, match="cannot combine the shapes of 1 rows"):
        process(crossed, "shape", "other", "combine", "processed").collect()


@pytest.mark.parametrize("place", ["POINT(179.9 -17)", "POINT(5 89)", "POINT(5 52)"])
def test_the_exported_buffer_stops_where_the_node_does(place):
    buffer = _defined(*handlers._BUFFER_HELPERS)["_flowfile_buffer"]
    frame = shapes(place, None, dtype=geo.PointXY)
    settings = transform_schema.GeoBufferInput(geometry_column="shape", distance=50, unit="kilometers")
    exported, node = buffer(frame, "shape", 50_000.0, "buffer"), geospatial.geo_buffer_frame(frame, settings)
    if place == "POINT(5 52)":
        _same(exported, node)
        return
    for zones in (exported, node):
        with pytest.raises(pl.exceptions.PolarsError, match="Buffer cannot draw the zones of 1 rows"):
            zones.collect()
