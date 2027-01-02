"""The spatial FlowFrame methods: each places its native node and computes what GeoPolars gives."""

import os

os.environ["TESTING"] = "True"

import math

import polars as pl
import pytest

import flowfile_frame as ff

geo = pytest.importorskip("geopolars")

RD = "EPSG:28992"
UNITS = {"meters": 1, "kilometers": 1000, "miles": 1609.344, "feet": 0.3048}
CITIES = {"city": ["Amsterdam", "Utrecht", "Rotterdam"], "lon": [4.9, 5.12, 4.48], "lat": [52.37, 52.09, 51.92]}
DEPOTS = {"depot": ["Hilversum", "Delft"], "lon": [5.17, 4.36], "lat": [52.22, 52.01]}


def _cities() -> ff.FlowFrame:
    return ff.from_dict(CITIES).geo_create_points("lon", "lat")


def _depots() -> ff.FlowFrame:
    return ff.from_dict(DEPOTS).geo_create_points("lon", "lat")


def _node_type(frame: ff.FlowFrame) -> str:
    return frame.flow_graph.get_node(frame.node_id).node_type


def test_each_single_input_method_places_its_native_node():
    points = _cities()
    zones = points.geo_buffer("point", 20, unit="kilometers", output_column="zone")
    info = zones.geo_spatial_info(
        "zone", ["area", "point_count"], unit="kilometers", description="How big is each zone"
    )
    hub = points.with_columns(hub_lon=ff.lit(5.12), hub_lat=ff.lit(52.09))
    apart = hub.geo_create_points("hub_lon", "hub_lat", output_column="utrecht").geo_distance("point", "utrecht")

    assert [_node_type(frame) for frame in (points, zones, info, apart)] == [
        "geo_create_points",
        "geo_buffer",
        "geo_spatial_info",
        "geo_distance",
    ]
    assert info.flow_graph.get_node(info.node_id).setting_input.description == "How big is each zone"
    assert points.schema["point"] == geo.PointXY(crs="EPSG:4326")
    result = info.collect()
    assert result["zone_area"].to_list() == pytest.approx([math.pi * 20**2] * 3, rel=0.001)
    assert result.schema["zone_point_count"] == pl.Int64
    distances = apart.collect()["distance"]
    assert 34_000 < distances[0] < 35_000 and distances[1] == 0


def test_spatial_match_gives_the_matched_pairs_and_the_rest_as_two_frames():
    zones = _cities().head(2).geo_buffer("point", 5_000, output_column="zone").drop("point")

    matched, unmatched = _cities().geo_spatial_match(zones, "point", "zone", relation="within")

    assert _node_type(matched) == _node_type(unmatched) == "geo_spatial_match"
    assert (matched.node_id, matched.output_handle, unmatched.output_handle) == (
        unmatched.node_id,
        "output-0",
        "output-1",
    )
    assert matched.columns == ["city", "lon", "lat", "point", "city_right", "lon_right", "lat_right", "zone"]
    assert sorted(matched.collect()["city"]) == ["Amsterdam", "Utrecht"]
    assert unmatched.columns == ["city", "lon", "lat", "point"]
    assert unmatched.collect()["city"].to_list() == ["Rotterdam"]
    assert unmatched.sort("city").collect()["city"].to_list() == ["Rotterdam"]


def test_find_nearest_gives_the_nearest_rows_and_the_rest_as_two_frames():
    nearest, too_far = _cities().geo_find_nearest(
        _depots(), "point", "point", number_of_matches=2, unit="kilometers", max_distance=20, rank_column="place"
    )

    assert _node_type(nearest) == _node_type(too_far) == "geo_find_nearest"
    assert (nearest.node_id, nearest.output_handle, too_far.output_handle) == (too_far.node_id, "output-0", "output-1")
    result = nearest.sort("city", "place").collect()
    assert result.select("city", "depot", "place").rows() == [("Rotterdam", "Delft", 1), ("Utrecht", "Hilversum", 1)]
    assert result["distance"].max() <= 20
    assert too_far.columns == ["city", "lon", "lat", "point"]
    assert too_far.collect()["city"].to_list() == ["Amsterdam"]


STOPS = {
    "route": ["a", "a", "a", "b", "b"],
    "stop": [2, 1, 3, 1, 2],
    "lon": [4.1, 4.0, 4.1, 5.0, 5.1],
    "lat": [52.0, 52.0, 52.1, 52.0, 52.1],
}


def _setting(frame: ff.FlowFrame, name: str):
    return getattr(frame.flow_graph.get_node(frame.node_id).setting_input, name)


def _square_kilometres(frame: ff.FlowFrame, column: str) -> list[float]:
    return frame.geo_spatial_info(column, ["area"], unit="kilometers").collect()[f"{column}_area"].to_list()


def test_generalize_gives_an_outline_of_fewer_points():
    zones = _cities().geo_buffer("point", 10, unit="kilometers", output_column="zone")

    rough = zones.geo_generalize("zone", 1, unit="kilometers", output_column="rough", description="Lighter borders")

    assert _node_type(rough) == "geo_generalize" and _setting(rough, "description") == "Lighter borders"
    assert rough.columns == [*zones.columns, "rough"]
    counts = rough.geo_spatial_info("rough", ["point_count"]).collect()["rough_point_count"]
    assert all(4 <= count < 20 for count in counts)
    small = zones.geo_generalize("zone", 100, unit="kilometers").collect()["generalized"]
    kept = zones.geo_generalize("zone", 100, unit="kilometers", keep_small_parts=True).collect()["generalized"]
    assert (small.null_count(), kept.null_count()) == (3, 0)


def test_spatial_process_cuts_one_zone_out_of_the_other():
    zones = _cities().geo_buffer("point", 10, unit="kilometers", output_column="wide")
    zones = zones.geo_buffer("point", 5, unit="kilometers", output_column="narrow")

    ring = zones.geo_spatial_process("wide", "narrow", "first_minus_second", output_column="ring")
    both = zones.geo_spatial_process("wide", "narrow", "intersection")

    assert _node_type(ring) == _node_type(both) == "geo_spatial_process"
    assert ring.columns == [*zones.columns, "ring"] and both.columns == [*zones.columns, "processed"]
    assert _square_kilometres(ring, "ring") == pytest.approx([math.pi * 75] * 3, rel=0.001)
    assert _square_kilometres(both, "processed") == pytest.approx([math.pi * 25] * 3, rel=0.001)


def test_build_shapes_draws_a_shape_per_group_or_one_of_all_points():
    points = ff.from_dict(STOPS).geo_create_points("lon", "lat")

    path = points.geo_build_shapes("point", "line", group_by="route", order_by="stop", output_column="path")
    outline = points.geo_build_shapes("point", "convex_hull")

    assert _node_type(path) == _node_type(outline) == "geo_build_shapes"
    assert _setting(path, "geo_build_shapes_input").group_columns == ["route"]
    assert outline.columns == ["shape"] and outline.collect().height == 1
    drawn = path.collect().sort("route").select("route", geo.to_wkt("path").ext.storage())
    assert drawn.rows() == [("a", "LINESTRING(4 52,4.1 52,4.1 52.1)"), ("b", "LINESTRING(5 52,5.1 52.1)")]
    pair = points.geo_build_shapes("point", "convex_hull", group_by=("route", "stop"))
    assert pair.columns == ["route", "stop", "shape"] and pair.collect()["shape"].null_count() == 5


def test_make_grid_covers_all_shapes_or_each_of_them():
    zones = _cities().geo_buffer("point", 5, unit="kilometers", output_column="zone")

    overall = zones.geo_make_grid("zone", 10)
    cut = zones.geo_make_grid("zone", 2, unit="miles", per_shape=True, clip=True, name_column="cell", output_column="part")

    assert _node_type(overall) == _node_type(cut) == "geo_make_grid"
    assert overall.columns == ["grid_name", "grid"] and cut.columns == [*zones.columns, "cell", "part"]
    assert _square_kilometres(overall, "grid") == pytest.approx([100] * overall.collect().height, rel=0.02)
    assert sum(_square_kilometres(cut, "part")) == pytest.approx(3 * math.pi * 25, rel=0.001)


@pytest.mark.parametrize(("unit", "metres"), UNITS.items())
def test_every_unit_is_the_same_length_over_the_ground(unit, metres):
    hub = _cities().with_columns(hub_lon=ff.lit(5.12), hub_lat=ff.lit(52.09))
    pairs = hub.geo_create_points("hub_lon", "hub_lat", output_column="utrecht")

    apart = pairs.geo_distance("point", "utrecht", unit=unit).collect()["distance"]
    area = _cities().geo_buffer("point", 5_000 / metres, unit=unit).geo_spatial_info("buffer", ["area"], unit=unit)

    assert apart[0] * metres == pytest.approx(34_597, abs=100)
    assert area.collect()["buffer_area"].to_list() == pytest.approx([math.pi * (5_000 / metres) ** 2] * 3, rel=1e-3)


def test_coordinate_system_units_are_degrees_or_those_of_a_system_to_measure_in():
    degrees = _cities().geo_buffer("point", 0.5, unit="crs").geo_spatial_info("buffer", ["bounding_box"])
    grid = _cities().geo_buffer("point", 5_000, unit="crs", calculation_crs=RD).geo_spatial_info("buffer", ["area"])

    box = degrees.collect().select(geo.bounds("buffer_bounding_box").ext.storage()).to_series()[0]
    assert box["ymax"] - box["ymin"] == pytest.approx(1)
    assert grid.collect()["buffer_area"].to_list() == pytest.approx([math.pi * 5_000**2] * 3, rel=1e-3)
    with pytest.raises(ValueError, match="which has no unit of length"):
        _cities().geo_find_nearest(_depots(), "point", "point", unit="crs")[0].collect()


@pytest.mark.parametrize(
    ("call", "message"),
    [
        (lambda frame: frame.geo_create_points("", "lat"), "Create points needs an x column"),
        (lambda frame: frame.geo_buffer("", 1.0), "Buffer needs a geometry column"),
        (lambda frame: frame.geo_buffer("point", 1.0, calculation_crs=RD), "choose coordinate system units"),
        (lambda frame: frame.geo_spatial_info("point", []), "Spatial info needs at least one thing to measure"),
        (lambda frame: frame.geo_distance("point", ""), "Distance needs a to column"),
        (lambda frame: frame.geo_spatial_match(frame, "point", ""), "Spatial match needs a universe geometry column"),
        (
            lambda frame: frame.geo_find_nearest(frame, "point", "point", distance_column="d", rank_column="d"),
            "two different names for the distance and the rank column",
        ),
        (lambda frame: frame.geo_generalize("point", 0), "Generalize needs a distance above 0"),
        (
            lambda frame: frame.geo_spatial_process("point", "", "combine"),
            "Spatial process needs a second geometry column",
        ),
        (lambda frame: frame.geo_build_shapes("point", "line"), "Build shapes needs an order column to draw a line"),
        (lambda frame: frame.geo_make_grid("point", 1, clip=True), "every shape has a grid of its own"),
    ],
)
def test_settings_that_cannot_work_are_refused_before_a_node_is_placed(call, message):
    frame = _cities()
    nodes_before = len(frame.flow_graph.nodes)

    with pytest.raises(ValueError, match=message):
        call(frame)

    assert len(frame.flow_graph.nodes) == nodes_before


def test_an_unknown_measure_relation_or_unit_is_refused():
    with pytest.raises(ValueError):
        _cities().geo_buffer("point", 1, unit="yards")
    with pytest.raises(ValueError):
        _cities().geo_spatial_info("point", ["volume"])
    with pytest.raises(ValueError):
        _cities().geo_spatial_match(_cities(), "point", "point", relation="near")
    with pytest.raises(ValueError):
        _cities().geo_spatial_process("point", "point", "union")
    with pytest.raises(ValueError):
        _cities().geo_build_shapes("point", "circle")
