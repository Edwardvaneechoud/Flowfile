"""The spatial nodes: what each computes, what each refuses, and a flow of all six on a worker."""

import math

import polars as pl
import pytest

from flowfile_core.configs.node_store.nodes import get_all_standard_nodes
from flowfile_core.flowfile.flow_data_engine import geospatial
from flowfile_core.flowfile.flow_graph import FlowGraph, add_connection
from flowfile_core.flowfile.flow_node.requirements import NodeRequirements, requirements_for
from flowfile_core.flowfile.settings_validation import validate_flow_settings
from flowfile_core.routes.routes import get_node_model
from flowfile_core.schemas import input_schema, schemas, transform_schema
from shared.node_designer.custom_node import node_key_for
from tests.flowfile.execution.graph_helpers import add_manual_input, add_promise, connect, make_graph

geo = pytest.importorskip("geopolars")

SPATIAL_NODES = (
    "geo_create_points",
    "geo_buffer",
    "geo_spatial_info",
    "geo_distance",
    "geo_spatial_match",
    "geo_find_nearest",
)
TEMPLATES = get_all_standard_nodes()[1]
DEGREES = "EPSG:4326"
RD = "EPSG:28992"
CITIES = [
    {"city": "Amsterdam", "lon": 4.9, "lat": 52.37},
    {"city": "Utrecht", "lon": 5.12, "lat": 52.09},
    {"city": "Rotterdam", "lon": 4.48, "lat": 51.92},
]
DEPOTS = [
    {"depot": "Hilversum", "lon": 5.17, "lat": 52.22},
    {"depot": "Delft", "lon": 4.36, "lat": 52.01},
]


def points(rows: list[dict], name: str = "point", crs: str | None = DEGREES) -> pl.LazyFrame:
    settings = transform_schema.GeoCreatePointsInput(x_column="lon", y_column="lat", crs=crs, output_column_name=name)
    return geospatial.geo_create_points_frame(pl.LazyFrame(rows), settings)


def zones(rows: list[dict], metres: float) -> pl.LazyFrame:
    """A circle of *metres* around every row, measured in the Dutch grid, as ``zone`` without the coordinates."""
    settings = transform_schema.GeoBufferInput(
        geometry_column="point", distance=metres, calculation_crs=RD, output_column_name="zone"
    )
    return geospatial.geo_buffer_frame(points(rows), settings).drop("lon", "lat", "point")


def wkt(frame: pl.DataFrame, column: str) -> list[str | None]:
    return frame.select(geo.to_wkt(column).ext.storage())[column].to_list()


def test_create_points_makes_a_point_in_the_named_coordinate_system():
    result = points([*CITIES, {"city": "Nowhere", "lon": None, "lat": 52.0}]).collect()

    assert result.schema["point"] == geo.PointXY(crs=DEGREES)
    assert wkt(result, "point") == ["POINT(4.9 52.37)", "POINT(5.12 52.09)", "POINT(4.48 51.92)", None]


def test_create_points_reads_whole_numbers_and_takes_no_coordinate_system():
    result = points([{"lon": 1, "lat": 2}], crs=None).collect()

    assert result.schema["point"] == geo.PointXY()
    assert wkt(result, "point") == ["POINT(1 2)"]


def test_buffer_is_in_the_units_of_the_coordinates():
    settings = transform_schema.GeoBufferInput(geometry_column="point", distance=0.5)

    result = geospatial.geo_buffer_frame(points(CITIES[:1]), settings).collect()

    assert result.schema["buffer"] == geo.PolygonXY(crs=DEGREES)
    box = result.select(geo.bounds("buffer").ext.storage()).item()
    assert (box["xmin"], box["xmax"], box["ymin"], box["ymax"]) == pytest.approx((4.4, 5.4, 51.87, 52.87))


def test_buffer_measures_in_the_named_coordinate_system_and_answers_in_the_columns_own():
    result = zones(CITIES, 20_000).with_columns(area=geo.area("zone")).collect()

    assert result.schema["zone"] == geo.PolygonXY(crs=DEGREES)
    assert result["area"].to_list() == pytest.approx([math.pi * 20_000**2] * 3, rel=0.01)


def test_buffer_does_not_move_a_geometry_that_names_no_coordinate_system():
    settings = transform_schema.GeoBufferInput(geometry_column="point", distance=5, calculation_crs=RD)

    with pytest.raises(ValueError, match="names no coordinate system, so it cannot be moved to EPSG:28992"):
        geospatial.geo_buffer_frame(points(CITIES, crs=None), settings)

    plain = settings.model_copy(update={"calculation_crs": None})
    area = geospatial.geo_buffer_frame(points(CITIES[:1], crs=None), plain).select(geo.area("buffer")).collect()
    assert area.item() == pytest.approx(math.pi * 25, rel=0.01)


def test_spatial_info_names_its_columns_after_the_geometry():
    settings = transform_schema.GeoSpatialInfoInput(
        geometry_column="zone", measures=["area", "length", "centroid", "bounding_box", "point_count"]
    )

    result = geospatial.geo_spatial_info_frame(zones(CITIES[:1], 20_000), settings).collect()

    assert result.columns == ["city", "zone", *geospatial.geo_spatial_info_columns(settings)]
    assert geospatial.geo_spatial_info_columns(settings)[0] == "zone_area"
    row = result.row(0, named=True)
    assert row["zone_area"] == pytest.approx(math.pi * 20_000**2, rel=0.01)
    assert row["zone_length"] == pytest.approx(2 * math.pi * 20_000, rel=0.01)
    assert row["zone_point_count"] > 4
    assert result.schema["zone_centroid"] == geo.PointXY(crs=DEGREES)
    assert result.schema["zone_bounding_box"] == geo.PolygonXY(crs=DEGREES)
    assert result.schema["zone_point_count"] == pl.Int64
    centre = result.select(x=geo.x("zone_centroid"), y=geo.y("zone_centroid")).row(0)
    assert centre == pytest.approx((4.9, 52.37), abs=1e-3)


def test_spatial_info_gives_a_point_no_area_and_no_length():
    settings = transform_schema.GeoSpatialInfoInput(geometry_column="point", measures=["area", "length", "point_count"])

    result = geospatial.geo_spatial_info_frame(points(CITIES[:1]), settings).collect()

    assert result.select("point_area", "point_length", "point_point_count").row(0) == (0.0, 0.0, 1)


def test_spatial_info_measures_every_part_of_a_multipolygon():
    shape = "MULTIPOLYGON (((0 0, 2 0, 2 2, 0 2, 0 0)), ((5 5, 6 5, 6 6, 5 6, 5 5)))"
    frame = pl.LazyFrame({"shape": [shape]}).with_columns(geo.from_wkt("shape", geo.MultiPolygonXY))
    settings = transform_schema.GeoSpatialInfoInput(
        geometry_column="shape", measures=["area", "length", "centroid", "bounding_box", "point_count"]
    )

    result = geospatial.geo_spatial_info_frame(frame, settings).collect()

    assert result.select("shape_area", "shape_length", "shape_point_count").row(0) == (5.0, 12.0, 8)


def test_distance_between_points_is_in_metres_on_longitude_and_latitude():
    frame = points(CITIES).with_columns(utrecht=geo.point(pl.lit(5.12), pl.lit(52.09), crs=DEGREES))
    settings = transform_schema.GeoDistanceInput(from_column="point", to_column="utrecht")

    result = geospatial.geo_distance_frame(frame, settings).collect()

    assert 34_000 < result["distance"][0] < 35_000 and result["distance"][1] == 0


def test_distance_to_a_shape_is_measured_to_its_edge():
    frame = points(CITIES[:2]).join(zones(CITIES[1:2], 10_000).select("zone"), how="cross")
    settings = transform_schema.GeoDistanceInput(from_column="point", to_column="zone", output_column_name="to_edge")

    result = geospatial.geo_distance_frame(frame, settings).collect()

    assert 23_000 < result["to_edge"][0] < 26_000 and result["to_edge"][1] == 0


def test_two_columns_in_different_coordinate_systems_are_not_compared():
    frame = points(CITIES).with_columns(grid=geo.to_crs("point", RD), bare=geo.point("lon", "lat"))

    with pytest.raises(ValueError, match='"point" is in EPSG:4326 and "grid" in EPSG:28992'):
        geospatial.geo_distance_frame(frame, transform_schema.GeoDistanceInput(from_column="point", to_column="grid"))
    with pytest.raises(ValueError, match='"point" is in EPSG:4326 and "bare" in no coordinate system'):
        geospatial.geo_distance_frame(frame, transform_schema.GeoDistanceInput(from_column="point", to_column="bare"))
    with pytest.raises(ValueError, match='"point" is in EPSG:28992 and "zone" in EPSG:4326'):
        geospatial.geo_spatial_match_frames(
            points(CITIES).with_columns(geo.to_crs("point", RD)),
            zones(CITIES, 5_000),
            transform_schema.GeoSpatialMatchInput(target_column="point", universe_column="zone"),
        )


def test_spatial_match_pairs_points_with_the_zones_they_lie_within_and_keeps_the_rest_apart():
    target = points([*CITIES, {"city": "Nowhere", "lon": None, "lat": None}])
    settings = transform_schema.GeoSpatialMatchInput(target_column="point", universe_column="zone", relation="within")

    matched, unmatched = geospatial.geo_spatial_match_frames(target, zones(CITIES[:2], 5_000), settings)

    matched, unmatched = matched.collect().sort("city"), unmatched.collect().sort("city")
    assert matched.select("city", "city_right").rows() == [("Amsterdam", "Amsterdam"), ("Utrecht", "Utrecht")]
    assert matched.columns == ["city", "lon", "lat", "point", "city_right", "zone"]
    assert unmatched["city"].to_list() == ["Nowhere", "Rotterdam"]
    assert unmatched.columns == ["city", "lon", "lat", "point"]


@pytest.mark.parametrize(
    ("relation", "matched"),
    [
        ("intersects", ["Amsterdam", "Utrecht"]),
        ("contains", ["Amsterdam"]),
        ("within", []),
        ("touches", []),
    ],
)
def test_spatial_match_reads_the_relation_as_target_then_universe(relation, matched):
    """A 30 km zone around Amsterdam overlaps Utrecht's 10 km zone and contains Amsterdam's own."""
    target = zones(CITIES[:1], 30_000).rename({"city": "around"})
    settings = transform_schema.GeoSpatialMatchInput(target_column="zone", universe_column="zone", relation=relation)

    result = geospatial.geo_spatial_match_frames(target, zones(CITIES, 10_000), settings)[0].collect()

    assert sorted(result["city"]) == matched
    assert result.columns == ["around", "zone", "city", "zone_right"]


def test_spatial_match_finds_shapes_that_only_touch():
    squares = pl.LazyFrame({"name": ["left", "right", "apart"], "x": [0.0, 1.0, 5.0]}).select(
        "name", square=geo.to_polygon(geo.box("x", pl.lit(0.0), pl.col("x") + 1, pl.lit(1.0)))
    )
    target = squares.head(1).rename({"name": "first"})
    settings = transform_schema.GeoSpatialMatchInput(
        target_column="square", universe_column="square", relation="touches"
    )

    result = geospatial.geo_spatial_match_frames(target, squares, settings)[0].collect()

    assert result["name"].to_list() == ["right"]


def test_a_universe_column_that_stays_taken_after_the_suffix_is_refused():
    target = points(CITIES).with_columns(city_right=pl.lit("x"))
    settings = transform_schema.GeoSpatialMatchInput(target_column="point", universe_column="zone")

    with pytest.raises(ValueError, match='"city_right" is taken too'):
        geospatial.geo_spatial_match_frames(target, zones(CITIES, 5_000), settings)


def test_find_nearest_ranks_the_universe_per_target_row():
    settings = transform_schema.GeoFindNearestInput(target_column="point", universe_column="point", number_of_matches=2)

    result = geospatial.geo_find_nearest_frame(points(CITIES), points(DEPOTS), settings).collect()

    result = result.sort("city", "nearest_rank")
    assert result.select("city", "depot", "nearest_rank").rows() == [
        ("Amsterdam", "Hilversum", 1),
        ("Amsterdam", "Delft", 2),
        ("Rotterdam", "Delft", 1),
        ("Rotterdam", "Hilversum", 2),
        ("Utrecht", "Hilversum", 1),
        ("Utrecht", "Delft", 2),
    ]
    assert result["distance"][0] == pytest.approx(24_800, abs=1_000)
    assert result.columns == [
        "city",
        "lon",
        "lat",
        "point",
        "depot",
        "lon_right",
        "lat_right",
        "point_right",
        "distance",
        "nearest_rank",
    ]
    assert result.schema["nearest_rank"] == pl.Int64


def test_find_nearest_leaves_out_a_target_with_nothing_in_reach():
    settings = transform_schema.GeoFindNearestInput(target_column="point", universe_column="point", max_distance=20_000)

    result = geospatial.geo_find_nearest_frame(points(CITIES), points(DEPOTS), settings).collect().sort("city")

    assert result.select("city", "depot").rows() == [("Rotterdam", "Delft"), ("Utrecht", "Hilversum")]


@pytest.mark.parametrize(
    ("setting", "name"),
    [("distance_column_name", "city"), ("rank_column_name", "depot"), ("distance_column_name", "lon_right")],
)
def test_find_nearest_does_not_replace_a_column_an_input_has(setting, name):
    settings = transform_schema.GeoFindNearestInput(target_column="point", universe_column="point", **{setting: name})

    with pytest.raises(ValueError, match=f'cannot add the column "{name}", an input already has one'):
        geospatial.geo_find_nearest_frame(points(CITIES), points(DEPOTS), settings)


def test_find_nearest_needs_two_different_names_for_its_new_columns():
    settings = transform_schema.GeoFindNearestInput(
        target_column="point", universe_column="point", distance_column_name="near", rank_column_name="near"
    )

    with pytest.raises(ValueError, match='two different names for the distance and the rank column, got "near" twice'):
        geospatial.geo_find_nearest_frame(points(CITIES), points(DEPOTS), settings)


def test_a_column_that_is_no_geometry_is_named_in_one_sentence():
    frame = points(CITIES).with_columns(text=geo.to_wkt("point"))
    measure = transform_schema.GeoSpatialInfoInput

    with pytest.raises(ValueError, match='"city" holds String, not a geometry'):
        geospatial.geo_spatial_info_frame(frame, measure(geometry_column="city"))
    with pytest.raises(ValueError, match='The geometry column "gone" is not in the input'):
        geospatial.geo_spatial_info_frame(frame, measure(geometry_column="gone"))
    with pytest.raises(ValueError, match='"text" holds its geometry as wkt'):
        geospatial.geo_spatial_info_frame(frame, measure(geometry_column="text"))
    with pytest.raises(ValueError, match="Spatial info needs a geometry column"):
        geospatial.geo_spatial_info_frame(frame, measure(geometry_column=""))
    with pytest.raises(ValueError, match="Spatial info needs at least one thing to measure"):
        geospatial.geo_spatial_info_frame(frame, measure(geometry_column="point", measures=[]))


@pytest.mark.parametrize("item", SPATIAL_NODES)
def test_every_spatial_node_is_found_by_the_names_the_settings_route_builds(item):
    """``/update_settings`` finds the graph method and the settings model by name alone."""
    settings_class = schemas.NODE_TYPE_TO_SETTINGS_CLASS[item]

    assert callable(getattr(FlowGraph, f"add_{item}"))
    assert get_node_model("node" + item.replace("_", "")) is settings_class
    assert TEMPLATES[item].node_group == "spatial"
    assert TEMPLATES[item].image == f"{item}.svg"
    assert f"{item}_input" in settings_class.model_fields


def test_no_spatial_node_takes_the_key_a_custom_node_of_its_name_would_get():
    """A custom node's key is its name in snake case, so one named Buffer is ``buffer``; the built-in ones stay clear."""
    assert not {node_key_for(TEMPLATES[item].name) for item in SPATIAL_NODES} & set(TEMPLATES)


def test_a_spatial_node_needs_geopolars_from_its_backend_and_no_python_function():
    def needs(item: str) -> NodeRequirements:
        node = schemas.NODE_TYPE_TO_SETTINGS_CLASS[item].model_construct(flow_id=1, node_id=2)
        return requirements_for(TEMPLATES[item], node)

    assert {needs(item) for item in SPATIAL_NODES} == {NodeRequirements(plugins=frozenset({"geopolars"}))}


def _add(graph: FlowGraph, node_id: int, item: str, sources: list[int], settings) -> None:
    add_promise(graph, node_id, item)
    depends = {"depending_on_id": sources[0]} if len(sources) == 1 else {"depending_on_ids": sources}
    node_settings = schemas.NODE_TYPE_TO_SETTINGS_CLASS[item](
        flow_id=graph.flow_id, node_id=node_id, **depends, **{f"{item}_input": settings}
    )
    getattr(graph, f"add_{item}")(node_settings)
    for source, input_type in zip(sources, ("main", "right"), strict=False):
        connect(graph, source, node_id, input_type)


@pytest.fixture(params=["local", "remote"])
def spatial_graph(request, running_worker):
    """Cities 1 → points 2 → zones 3 → info 4; depots 5 → points 6; match 7 (6 within 3);
    nearest 8 (2 to 6) → distance 9."""
    graph = make_graph(9391)
    graph.execution_location = request.param
    create = transform_schema.GeoCreatePointsInput(x_column="lon", y_column="lat")
    add_manual_input(graph, 1, CITIES)
    _add(graph, 2, "geo_create_points", [1], create)
    _add(
        graph,
        3,
        "geo_buffer",
        [2],
        transform_schema.GeoBufferInput(
            geometry_column="point", distance=20_000, calculation_crs=RD, output_column_name="zone"
        ),
    )
    _add(
        graph,
        4,
        "geo_spatial_info",
        [3],
        transform_schema.GeoSpatialInfoInput(geometry_column="zone", measures=["area", "centroid"]),
    )
    add_manual_input(graph, 5, DEPOTS)
    _add(graph, 6, "geo_create_points", [5], create)
    _add(
        graph,
        7,
        "geo_spatial_match",
        [6, 3],
        transform_schema.GeoSpatialMatchInput(target_column="point", universe_column="zone", relation="within"),
    )
    _add(
        graph,
        8,
        "geo_find_nearest",
        [2, 6],
        transform_schema.GeoFindNearestInput(target_column="point", universe_column="point"),
    )
    _add(
        graph,
        9,
        "geo_distance",
        [8],
        transform_schema.GeoDistanceInput(from_column="point", to_column="point_right", output_column_name="again"),
    )
    yield graph
    graph.close_flow()


def test_a_flow_of_spatial_nodes_predicts_and_runs(spatial_graph):
    graph = spatial_graph
    predicted = {c.column_name: c for c in graph.get_node(4).get_predicted_schema()}
    assert predicted["zone"].semantic_type == predicted["zone_centroid"].semantic_type == "geometry"
    assert predicted["zone_area"].data_type == "Float64"
    assert [c.column_name for c in graph.get_node(7).get_predicted_schema()] == [
        "depot",
        "lon",
        "lat",
        "point",
        "city",
        "lon_right",
        "lat_right",
        "point_right",
        "zone",
    ]

    run = graph.run_graph()

    assert run.success, [(r.node_id, r.error) for r in run.node_step_result if not r.success]
    areas = [row["zone_area"] for row in graph.get_node(4).get_table_example(True).data]
    assert areas == pytest.approx([math.pi * 20_000**2] * 3, rel=0.01)
    match = graph.get_node(7)
    matched = match.get_table_example(True).data
    assert sorted((row["depot"], row["city"]) for row in matched) == [("Delft", "Rotterdam"), ("Hilversum", "Utrecht")]
    nearest = {row["city"]: row for row in graph.get_node(9).get_table_example(True).data}
    assert {city: row["depot"] for city, row in nearest.items()} == {
        "Amsterdam": "Hilversum",
        "Rotterdam": "Delft",
        "Utrecht": "Hilversum",
    }
    assert all(row["again"] == pytest.approx(row["distance"]) for row in nearest.values())
    assert nearest["Amsterdam"]["point"] == "POINT(4.9 52.37)"


def test_the_preview_map_reads_a_spatial_result_as_longitude_and_latitude(spatial_graph):
    graph = spatial_graph
    assert graph.run_graph().success

    answer = graph.get_node(4).get_map_rows()

    assert [(c.name, c.crs) for c in answer.geometry_columns] == [
        ("point", DEGREES),
        ("zone", DEGREES),
        ("zone_centroid", DEGREES),
    ]
    assert answer.columns == ["city", "lon", "lat", "zone_area"]
    assert [row["city"] for row in answer.rows] == ["Amsterdam", "Utrecht", "Rotterdam"]
    assert answer.rows[0]["point"] == "POINT(4.9 52.37)"
    assert answer.rows[0]["zone"].startswith("POLYGON((")
    unmatched = graph.get_node(7).get_map_rows(output_handle="output-1")
    assert [c.name for c in unmatched.geometry_columns] == ["point"]
    assert unmatched.rows == []


def test_spatial_match_sends_the_rows_without_a_match_out_of_its_second_output(running_worker):
    graph = make_graph(9393)
    add_manual_input(graph, 1, CITIES)
    _add(graph, 2, "geo_create_points", [1], transform_schema.GeoCreatePointsInput(x_column="lon", y_column="lat"))
    _add(
        graph,
        3,
        "geo_buffer",
        [2],
        transform_schema.GeoBufferInput(geometry_column="point", distance=0.05, output_column_name="zone"),
    )
    add_promise(graph, 4, "filter")
    graph.add_filter(
        schemas.NODE_TYPE_TO_SETTINGS_CLASS["filter"](
            flow_id=graph.flow_id,
            node_id=4,
            depending_on_id=3,
            filter_input=transform_schema.FilterInput(mode="advanced", advanced_filter="[city] = 'Utrecht'"),
        )
    )
    connect(graph, 3, 4)
    _add(
        graph,
        5,
        "geo_spatial_match",
        [2, 4],
        transform_schema.GeoSpatialMatchInput(target_column="point", universe_column="zone", relation="within"),
    )

    run = graph.run_graph()

    assert run.success, [(r.node_id, r.error) for r in run.node_step_result if not r.success]
    match = graph.get_node(5)
    cities = {
        handle: sorted(row["city"] for row in match.get_table_example(True, output_handle=handle).data)
        for handle in ("output-0", "output-1")
    }
    assert cities == {"output-0": ["Utrecht"], "output-1": ["Amsterdam", "Rotterdam"]}
    assert [c.column_name for c in match.get_output("output-1").schema] == ["city", "lon", "lat", "point"]
    graph.close_flow()


def test_a_node_on_the_unmatched_output_is_predicted_from_the_target_alone():
    """Before a run, the second output has the target's columns, not the pairs' columns of the first."""
    graph = make_graph(9395)
    create = transform_schema.GeoCreatePointsInput(x_column="lon", y_column="lat")
    add_manual_input(graph, 1, CITIES)
    _add(graph, 2, "geo_create_points", [1], create)
    add_manual_input(graph, 3, DEPOTS)
    _add(graph, 4, "geo_create_points", [3], create)
    match = transform_schema.GeoSpatialMatchInput(target_column="point", universe_column="point")
    _add(graph, 5, "geo_spatial_match", [2, 4], match)
    for node_id, handle in ((6, "output-0"), (7, "output-1")):
        add_promise(graph, node_id, "sort")
        edge = input_schema.NodeConnection.create_from_simple_input(5, node_id, output_handle=handle)
        add_connection(graph, edge)
        graph.add_sort(
            input_schema.NodeSort(
                flow_id=graph.flow_id,
                node_id=node_id,
                depending_on_id=5,
                sort_input=[transform_schema.SortByInput(column="depot", how="asc")],
            )
        )

    matched, unmatched = (
        [c.name for c in graph.get_node_data(node_id, False).main_input.table_schema] for node_id in (6, 7)
    )

    assert matched == ["city", "lon", "lat", "point", "depot", "lon_right", "lat_right", "point_right"]
    assert unmatched == ["city", "lon", "lat", "point"]
    issues = {node.node_id: node.issues for node in validate_flow_settings(graph).nodes}
    assert list(issues) == [7] and issues[7][0].missing_columns == ["depot"]
    graph.close_flow()


def test_a_spatial_node_that_cannot_be_built_fails_with_its_sentence(running_worker):
    graph = make_graph(9392)
    add_manual_input(graph, 1, CITIES)
    _add(graph, 2, "geo_buffer", [1], transform_schema.GeoBufferInput(geometry_column="city", distance=5))

    run = graph.run_graph()

    failed = next(r for r in run.node_step_result if r.node_id == 2)
    assert not failed.success and '"city" holds String, not a geometry' in failed.error
    graph.close_flow()


def test_the_default_description_says_what_the_node_does():
    describe = {
        "geo_create_points": transform_schema.GeoCreatePointsInput(x_column="lon", y_column="lat"),
        "geo_buffer": transform_schema.GeoBufferInput(geometry_column="point", distance=2.5, calculation_crs=RD),
        "geo_spatial_info": transform_schema.GeoSpatialInfoInput(geometry_column="zone"),
        "geo_distance": transform_schema.GeoDistanceInput(from_column="home", to_column="work"),
        "geo_spatial_match": transform_schema.GeoSpatialMatchInput(
            target_column="point", universe_column="zone", relation="within"
        ),
        "geo_find_nearest": transform_schema.GeoFindNearestInput(
            target_column="point", universe_column="depot", number_of_matches=3, max_distance=10
        ),
    }
    described = {
        item: schemas.NODE_TYPE_TO_SETTINGS_CLASS[item](
            flow_id=1, node_id=1, **{f"{item}_input": value}
        ).get_default_description()
        for item, value in describe.items()
    }

    assert described == {
        "geo_create_points": "lon, lat -> point",
        "geo_buffer": "2.5 around point in EPSG:28992",
        "geo_spatial_info": "area, length, centroid of zone",
        "geo_distance": "home to work",
        "geo_spatial_match": "point within zone",
        "geo_find_nearest": "Nearest 3 of depot to point within 10",
    }
