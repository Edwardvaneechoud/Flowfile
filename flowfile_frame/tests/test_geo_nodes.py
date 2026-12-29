"""The spatial FlowFrame methods: each places its native node and computes what GeoPolars gives."""

import os

os.environ["TESTING"] = "True"

import math

import polars as pl
import pytest

import flowfile_frame as ff

geo = pytest.importorskip("geopolars")

RD = "EPSG:28992"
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
    zones = points.geo_buffer("point", 20_000, calculation_crs=RD, output_column="zone")
    info = zones.geo_spatial_info("zone", ["area", "point_count"], description="How big is each zone")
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
    assert result["zone_area"].to_list() == pytest.approx([math.pi * 20_000**2] * 3, rel=0.01)
    assert result.schema["zone_point_count"] == pl.Int64
    distances = apart.collect()["distance"]
    assert 34_000 < distances[0] < 35_000 and distances[1] == 0


def test_spatial_match_gives_the_matched_pairs_and_the_rest_as_two_frames():
    zones = _cities().head(2).geo_buffer("point", 5_000, calculation_crs=RD, output_column="zone").drop("point")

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


def test_find_nearest_gives_the_nearest_rows_with_distance_and_rank():
    nearest = _cities().geo_find_nearest(
        _depots(), "point", "point", number_of_matches=2, max_distance=56_000, rank_column="place"
    )

    assert _node_type(nearest) == "geo_find_nearest"
    result = nearest.collect().sort("city", "place")
    assert result.select("city", "depot", "place").rows() == [
        ("Amsterdam", "Hilversum", 1),
        ("Amsterdam", "Delft", 2),
        ("Rotterdam", "Delft", 1),
        ("Utrecht", "Hilversum", 1),
        ("Utrecht", "Delft", 2),
    ]
    assert result["distance"].max() <= 56_000


@pytest.mark.parametrize(
    ("call", "message"),
    [
        (lambda frame: frame.geo_create_points("", "lat"), "Create points needs an x column"),
        (lambda frame: frame.geo_buffer("", 1.0), "Buffer needs a geometry column"),
        (lambda frame: frame.geo_spatial_info("point", []), "Spatial info needs at least one thing to measure"),
        (lambda frame: frame.geo_distance("point", ""), "Distance needs a to column"),
        (lambda frame: frame.geo_spatial_match(frame, "point", ""), "Spatial match needs a universe geometry column"),
        (
            lambda frame: frame.geo_find_nearest(frame, "point", "point", distance_column="d", rank_column="d"),
            "two different names for the distance and the rank column",
        ),
    ],
)
def test_settings_that_cannot_work_are_refused_before_a_node_is_placed(call, message):
    frame = _cities()
    nodes_before = len(frame.flow_graph.nodes)

    with pytest.raises(ValueError, match=message):
        call(frame)

    assert len(frame.flow_graph.nodes) == nodes_before


def test_an_unknown_measure_or_relation_is_refused():
    with pytest.raises(ValueError):
        _cities().geo_spatial_info("point", ["volume"])
    with pytest.raises(ValueError):
        _cities().geo_spatial_match(_cities(), "point", "point", relation="near")
