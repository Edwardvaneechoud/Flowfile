"""The spatial nodes: what each computes, what each refuses, and flows of them on a worker."""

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
    "geo_generalize",
    "geo_spatial_process",
    "geo_build_shapes",
    "geo_make_grid",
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
    """A circle of *metres* around every row, as ``zone`` without the coordinates."""
    settings = transform_schema.GeoBufferInput(geometry_column="point", distance=metres, output_column_name="zone")
    return geospatial.geo_buffer_frame(points(rows), settings).drop("lon", "lat", "point")


def nearest(
    target: pl.LazyFrame, universe: pl.LazyFrame, settings: transform_schema.GeoFindNearestInput
) -> tuple[pl.DataFrame, pl.DataFrame]:
    """The matched and the unmatched rows of a Find nearest, collected."""
    matched, unmatched = geospatial.geo_find_nearest_frames(target, universe, settings)
    return matched.collect(), unmatched.collect()


def shapes(*texts: str | None, dtype=None, crs: str | None = DEGREES) -> pl.LazyFrame:
    """A row per WKT text, as the geometry column ``shape``."""
    column = geo.from_wkt("shape", dtype or geo.PolygonXY, crs=crs)
    return pl.LazyFrame({"shape": texts}, schema={"shape": pl.String}).with_columns(column)


def vincenty(lon1: float, lat1: float, lon2: float, lat2: float) -> float:
    """Metres between two points on WGS 84 by Vincenty's inverse formula: a check that shares no code with the nodes."""
    a, f = 6378137.0, 1 / 298.257223563
    b = a * (1 - f)
    u1, u2 = (math.atan((1 - f) * math.tan(math.radians(lat))) for lat in (lat1, lat2))
    east = lam = math.radians(lon2 - lon1)
    for _ in range(100):
        sin_sigma = math.hypot(
            math.cos(u2) * math.sin(lam),
            math.cos(u1) * math.sin(u2) - math.sin(u1) * math.cos(u2) * math.cos(lam),
        )
        cos_sigma = math.sin(u1) * math.sin(u2) + math.cos(u1) * math.cos(u2) * math.cos(lam)
        sigma = math.atan2(sin_sigma, cos_sigma)
        sin_alpha = math.cos(u1) * math.cos(u2) * math.sin(lam) / sin_sigma
        cos2_alpha = 1 - sin_alpha**2
        mid = cos_sigma - 2 * math.sin(u1) * math.sin(u2) / cos2_alpha if cos2_alpha > 1e-12 else 0.0
        c = f / 16 * cos2_alpha * (4 + f * (4 - 3 * cos2_alpha))
        before, spread = lam, mid + c * cos_sigma * (2 * mid**2 - 1)
        lam = east + (1 - c) * f * sin_alpha * (sigma + c * sin_sigma * spread)
        if abs(lam - before) < 1e-13:
            break
    k = cos2_alpha * (a**2 - b**2) / b**2
    big_a = 1 + k / 16384 * (4096 + k * (-768 + k * (320 - 175 * k)))
    big_b = k / 1024 * (256 + k * (-128 + k * (74 - 47 * k)))
    last = big_b / 6 * mid * (4 * sin_sigma**2 - 3) * (4 * mid**2 - 3)
    return b * big_a * (sigma - big_b * sin_sigma * (mid + big_b / 4 * (cos_sigma * (2 * mid**2 - 1) - last)))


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


def test_the_independent_formula_gives_the_length_vincenty_is_checked_on():
    """Flinders Peak to Buninyong, the worked example of the Australian geodetic manual: 54,972.271 m."""
    assert vincenty(144.4248679, -37.9510334, 143.9264955, -37.6528211) == pytest.approx(54_972.271, abs=0.01)


UTM = "EPSG:32631"
LATITUDES = (0, 25, 40, 52, 65)


@pytest.mark.parametrize("crs", [DEGREES, UTM])
@pytest.mark.parametrize("kilometres", [1, 20, 100])
@pytest.mark.parametrize("latitude", LATITUDES)
def test_a_buffer_around_a_point_lies_at_the_distance_over_the_ground(latitude, kilometres, crs):
    """Every corner is within 0.05% of the distance, in a longitude-latitude column and in a projected one."""
    here = points([{"lon": 3.5, "lat": latitude}]).with_columns(geo.to_crs("point", crs))
    settings = transform_schema.GeoBufferInput(geometry_column="point", distance=kilometres, unit="kilometers")

    result = geospatial.geo_buffer_frame(here, settings)

    assert result.collect_schema()["buffer"] == geo.PolygonXY(crs=crs)
    ring = result.select(geo.to_crs("buffer", DEGREES)).select(x=geo.x("buffer"), y=geo.y("buffer")).collect()
    corners = list(zip(ring["x"][0][0], ring["y"][0][0], strict=True))
    assert len(corners) == 101
    distances = [vincenty(3.5, latitude, lon, lat) for lon, lat in corners]
    assert distances == pytest.approx([kilometres * 1000] * 101, rel=5e-4)
    area = result.select(geo.area(geo.to_crs("buffer", DEGREES))).collect().item()
    assert area == pytest.approx(math.pi * (kilometres * 1000) ** 2, rel=1e-3)


def test_a_buffer_around_a_tall_shape_is_measured_at_its_middle():
    """100 km tall at latitude 52: one stretch of the map serves the whole shape, which costs 1% at both ends."""
    tall = shapes("POLYGON((4 51.55, 4.1 51.55, 4.1 52.45, 4 52.45, 4 51.55))")
    settings = transform_schema.GeoBufferInput(geometry_column="shape", distance=10, unit="kilometers")

    box = geospatial.geo_buffer_frame(tall, settings).select(geo.bounds("buffer").ext.storage()).collect().item()

    assert vincenty(4.05, 51.55, 4.05, box["ymin"]) == pytest.approx(10_000, rel=0.011)
    assert vincenty(4.05, 52.45, 4.05, box["ymax"]) == pytest.approx(10_000, rel=0.011)


SIZES = {"meters": 8046.72, "kilometers": 8.04672, "miles": 5.0, "feet": 26400.0}
"""Five miles in every unit of length."""


@pytest.mark.parametrize("crs", [DEGREES, RD])
def test_every_unit_of_length_draws_the_same_buffer(crs):
    here = points(CITIES[:1]).with_columns(geo.to_crs("point", crs))
    areas = {}
    for unit, distance in SIZES.items():
        settings = transform_schema.GeoBufferInput(geometry_column="point", distance=distance, unit=unit)
        buffered = geospatial.geo_buffer_frame(here, settings)
        areas[unit] = buffered.select(geo.area(geo.to_crs("buffer", DEGREES))).collect().item()

    assert list(areas.values()) == pytest.approx([math.pi * 8046.72**2] * 4, rel=1e-4)


FIJI, STOPS_ZONES = "EPSG:3460", "Buffer cannot draw the zones of 1 rows"


@pytest.mark.parametrize(
    ("lon", "lat", "kilometres"),
    [(179.9, -17, 50), (-179.9, -17, 50), (180, 0, 1), (5, 88, 100), (5, -89.9, 5), (5, 90, 1), (5, 90, -1)],
)
def test_a_buffer_that_the_map_would_draw_wrong_stops_the_run(lon, lat, kilometres):
    """Such a zone would span the globe, or shrink to nothing on the pole."""
    places = points([*CITIES[:1], {"city": "Edge", "lon": float(lon), "lat": float(lat)}])
    settings = transform_schema.GeoBufferInput(geometry_column="point", distance=kilometres, unit="kilometers")
    with pytest.raises(pl.exceptions.PolarsError, match=STOPS_ZONES):
        geospatial.geo_buffer_frame(places, settings).collect()


@pytest.mark.parametrize(("latitude", "kilometres"), [(80, 215), (88, 40), (-89, 20), (89.9, 2)])
def test_a_buffer_up_to_a_fifth_of_the_way_to_the_pole_is_within_two_percent(latitude, kilometres):
    here = points([{"lon": 3.5, "lat": latitude}])
    settings = transform_schema.GeoBufferInput(geometry_column="point", distance=kilometres, unit="kilometers")
    result = geospatial.geo_buffer_frame(here, settings).select(x=geo.x("buffer"), y=geo.y("buffer")).collect()
    corners = zip(result["x"][0][0], result["y"][0][0], strict=True)
    distances = [vincenty(3.5, latitude, lon, lat) for lon, lat in corners]
    assert distances == pytest.approx([kilometres * 1000] * 101, rel=0.02)


def test_a_buffer_across_the_meridian_is_right_in_a_coordinate_system_made_for_that_place():
    """In Fiji's own grid the zone closes again, unless the shape itself already crosses the meridian."""
    here = points([{"lon": 179.9, "lat": -17.0}]).with_columns(geo.to_crs("point", FIJI))
    settings = transform_schema.GeoBufferInput(geometry_column="point", distance=50, unit="kilometers")
    zone = geospatial.geo_buffer_frame(here, settings)
    other_side = geo.to_crs(geo.point(pl.lit(-179.82), pl.lit(-17.0), crs=DEGREES), FIJI)
    assert flat_areas(zone, "buffer") == pytest.approx([math.pi * 50_000**2], rel=1e-3)
    assert zone.select(geo.relate(other_side, "buffer").str.contains("^FF.FF")).collect().item() is False

    x, y = here.select(x=geo.x("point"), y=geo.y("point")).collect().row(0)
    across = f"POLYGON(({x} {y}, {x + 40_000} {y}, {x + 40_000} {y + 9_000}, {x} {y}))"
    torn = settings.model_copy(update={"geometry_column": "shape"})
    with pytest.raises(pl.exceptions.PolarsError, match=STOPS_ZONES):
        geospatial.geo_buffer_frame(shapes(across, crs=FIJI), torn).collect()


def test_a_negative_buffer_shrinks_a_shape_and_gives_null_when_nothing_is_left():
    frame = shapes("POLYGON((4 52, 4.2 52, 4.2 52.1, 4 52.1, 4 52))", "POLYGON((4 52, 4.01 52, 4 52.01, 4 52))", None)
    for unit, distance in (("kilometers", -2), ("crs", -0.03)):
        settings = transform_schema.GeoBufferInput(geometry_column="shape", distance=distance, unit=unit)

        result = geospatial.geo_buffer_frame(frame, settings).collect()

        assert result.schema["buffer"] == geo.MultiPolygonXY(crs=DEGREES)
        assert result["buffer"].is_null().to_list() == [False, True, True], unit
        assert result.head(1).select(geo.area("buffer") < geo.area("shape")).item()
    point = transform_schema.GeoBufferInput(geometry_column="point", distance=-5)
    assert geospatial.geo_buffer_frame(points(CITIES), point).collect()["buffer"].null_count() == 3


def test_a_line_and_several_points_get_a_buffer():
    line = shapes("LINESTRING(4 52, 4.5 52)", dtype=geo.LineStringXY)
    several = shapes("MULTIPOINT((4 52), (5 52))", dtype=geo.MultiPointXY)
    settings = transform_schema.GeoBufferInput(geometry_column="shape", distance=1, unit="kilometers")

    around_line = geospatial.geo_buffer_frame(line, settings).select("buffer", area=geo.area("buffer")).collect()
    around_points = geospatial.geo_buffer_frame(several, settings).select("buffer", area=geo.area("buffer")).collect()

    length = vincenty(4, 52, 4.5, 52) / 1000
    assert around_line.schema["buffer"] == geo.PolygonXY(crs=DEGREES)
    assert around_line["area"][0] / 1e6 == pytest.approx(2 * length + math.pi, rel=1e-3)
    assert around_points.schema["buffer"] == geo.MultiPolygonXY(crs=DEGREES)
    assert around_points["area"][0] / 1e6 == pytest.approx(2 * math.pi, rel=1e-3)


@pytest.mark.parametrize("distance", [50, -50])
def test_every_part_of_a_shape_gets_the_distance_at_its_own_latitude(distance):
    """A block at latitude 55 and one at 3: one stretch for both would be 30% off."""
    far_apart = "MULTIPOLYGON(((0 54, 8 54, 8 56, 0 56, 0 54)), ((-56 2, -52 2, -52 4, -56 4, -56 2)))"
    frame = shapes(far_apart, None, "MULTIPOLYGON EMPTY", dtype=geo.MultiPolygonXY)
    settings = transform_schema.GeoBufferInput(geometry_column="shape", distance=distance, unit="kilometers")

    result = geospatial.geo_buffer_frame(frame, settings)

    assert result.collect_schema()["buffer"] == geo.MultiPolygonXY(crs=DEGREES)
    parts, *without = result.collect()["buffer"].ext.storage().to_list()
    assert without == [None, None]
    edges = sorted((min(corner["y"] for corner in part[0]), max(corner["y"] for corner in part[0])) for part in parts)
    sign = distance // 50
    for (south, north), (low, high) in zip(edges, ((2, 4), (54, 56)), strict=True):
        assert (south < low, north > high) == (sign > 0,) * 2
        assert vincenty(0, low, 0, south) == pytest.approx(50_000, rel=0.03)
        assert vincenty(0, high, 0, north) == pytest.approx(50_000, rel=0.03)


def test_zones_of_parts_that_overlap_become_one():
    settings = transform_schema.GeoBufferInput(geometry_column="shape", distance=10, unit="kilometers")
    several = shapes("MULTIPOINT((4 52), (4.1 52), (9 52))", dtype=geo.MultiPointXY)
    [zone] = geospatial.geo_buffer_frame(several, settings).collect()["buffer"].ext.storage().to_list()
    assert len(zone) == 2


@pytest.mark.parametrize("crs", [RD, "EPSG:27700", DEGREES])
@pytest.mark.parametrize("bad", [(math.nan, math.nan), (math.nan, 1.0), (math.inf, 1.0), (None, None)])
def test_a_point_without_a_place_does_not_stop_the_others(crs, bad):
    """The projection stops on NaN, so such a point counts as a row without a shape."""
    x, y = bad
    frame = pl.LazyFrame({"x": [1.0, x], "y": [2.0, y]}, schema={"x": pl.Float64, "y": pl.Float64}).select(
        point=geo.point("x", "y", crs=crs)
    )
    measured = [
        geospatial.geo_buffer_frame(frame, transform_schema.GeoBufferInput(geometry_column="point"))
        .collect()["buffer"].is_null().to_list(),
        geospatial.geo_distance_frame(
            frame, transform_schema.GeoDistanceInput(from_column="point", to_column="point")
        ).collect()["distance"].is_null().to_list(),
        geospatial.geo_spatial_info_frame(
            frame, transform_schema.GeoSpatialInfoInput(geometry_column="point", measures=["area"])
        ).collect()["point_area"].is_null().to_list(),
    ]
    assert measured == [[False, True]] * 3
    settings = transform_schema.GeoFindNearestInput(target_column="point", universe_column="point")
    matched, unmatched = nearest(frame, frame, settings)
    assert (matched.height, unmatched.height) == (1, 1)


def test_measuring_in_another_coordinate_system_goes_with_coordinate_system_units_only():
    settings = transform_schema.GeoBufferInput(geometry_column="point", distance=5, calculation_crs=RD)

    with pytest.raises(ValueError, match="Buffer measures metres over the ground, not in EPSG:28992"):
        geospatial.geo_buffer_frame(points(CITIES), settings)


NAMES_NO_SYSTEM = "names no coordinate system: set one in Create points, or choose coordinate system units"
NO_LENGTH = "is in longitude and latitude, which has no unit of length: choose metres, kilometres, miles or feet"


def _measure(node: str, frame: pl.LazyFrame, unit: str) -> pl.LazyFrame:
    """A spatial node that measures, with every geometry it takes the column ``point`` of *frame*."""
    if node == "buffer":
        return geospatial.geo_buffer_frame(
            frame, transform_schema.GeoBufferInput(geometry_column="point", distance=1, unit=unit)
        )
    if node == "distance":
        return geospatial.geo_distance_frame(
            frame, transform_schema.GeoDistanceInput(from_column="point", to_column="point", unit=unit)
        )
    if node == "nearest":
        settings = transform_schema.GeoFindNearestInput(target_column="point", universe_column="point", unit=unit)
        return geospatial.geo_find_nearest_frames(frame, frame.select("point"), settings)[0]
    return geospatial.geo_spatial_info_frame(
        frame, transform_schema.GeoSpatialInfoInput(geometry_column="point", measures=[node], unit=unit)
    )


@pytest.mark.parametrize("node", ["buffer", "distance", "nearest", "area", "length"])
@pytest.mark.parametrize("unit", ["meters", "kilometers", "miles", "feet"])
def test_a_unit_of_length_needs_a_coordinate_system(node, unit):
    bare = points(CITIES, crs=None)

    with pytest.raises(ValueError) as refused:
        _measure(node, bare, unit)

    assert str(refused.value) == f'"point" {NAMES_NO_SYSTEM}'
    _measure(node, bare, "crs").collect()


@pytest.mark.parametrize("node", ["distance", "nearest", "area", "length"])
def test_coordinate_system_units_are_no_length_on_longitude_and_latitude(node):
    with pytest.raises(ValueError) as refused:
        _measure(node, points(CITIES), "crs")

    assert str(refused.value) == f'"point" {NO_LENGTH}'


def test_what_has_no_unit_is_given_without_a_coordinate_system():
    settings = transform_schema.GeoSpatialInfoInput(
        geometry_column="point", measures=["centroid", "bounding_box", "point_count"]
    )

    result = geospatial.geo_spatial_info_frame(points(CITIES, crs=None), settings).collect()

    assert result["point_point_count"].to_list() == [1, 1, 1]


def test_an_empty_input_gives_the_same_columns():
    none, depots = points(CITIES).head(0), points(DEPOTS).head(0)
    settings = transform_schema.GeoFindNearestInput(target_column="point", universe_column="point")

    for node in ("buffer", "distance", "area"):
        result = _measure(node, none, "kilometers")
        assert result.collect().schema == result.collect_schema() and result.collect().is_empty()
    matched, unmatched = nearest(none, points(DEPOTS), settings)
    assert matched.is_empty() and unmatched.is_empty() and unmatched.columns == ["city", "lon", "lat", "point"]
    matched, unmatched = nearest(points(CITIES), depots, settings)
    assert matched.is_empty() and unmatched["city"].to_list() == ["Amsterdam", "Utrecht", "Rotterdam"]


def test_buffer_is_in_the_units_of_the_coordinates():
    settings = transform_schema.GeoBufferInput(geometry_column="point", distance=0.5, unit="crs")

    result = geospatial.geo_buffer_frame(points(CITIES[:1]), settings).collect()

    assert result.schema["buffer"] == geo.PolygonXY(crs=DEGREES)
    box = result.select(geo.bounds("buffer").ext.storage()).item()
    assert (box["xmin"], box["xmax"], box["ymin"], box["ymax"]) == pytest.approx((4.4, 5.4, 51.87, 52.87))


def test_buffer_measures_in_the_named_coordinate_system_and_answers_in_the_columns_own():
    settings = transform_schema.GeoBufferInput(
        geometry_column="point", distance=20_000, unit="crs", calculation_crs=RD, output_column_name="zone"
    )
    result = geospatial.geo_buffer_frame(points(CITIES), settings).with_columns(area=geo.area("zone")).collect()

    assert result.schema["zone"] == geo.PolygonXY(crs=DEGREES)
    assert result["area"].to_list() == pytest.approx([math.pi * 20_000**2] * 3, rel=0.01)


def test_buffer_does_not_move_a_geometry_that_names_no_coordinate_system():
    settings = transform_schema.GeoBufferInput(geometry_column="point", distance=5, unit="crs", calculation_crs=RD)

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
        geometry_column="shape",
        measures=["area", "length", "centroid", "bounding_box", "point_count"],
        unit="crs",
    )

    result = geospatial.geo_spatial_info_frame(frame, settings).collect()

    assert result.select("shape_area", "shape_length", "shape_point_count").row(0) == (5.0, 12.0, 8)


@pytest.mark.parametrize("crs", [DEGREES, RD])
def test_spatial_info_measures_over_the_ground_in_every_unit(crs):
    """A block of 0.02 by 0.01 degrees, small enough that its area is the product of its sides."""
    block = shapes("POLYGON((5 52, 5.02 52, 5.02 52.01, 5 52.01, 5 52))").with_columns(geo.to_crs("shape", crs))
    south, north = vincenty(5, 52, 5.02, 52), vincenty(5, 52.01, 5.02, 52.01)
    side = vincenty(5, 52, 5, 52.01)
    area, length = (south + north) / 2 * side, south + north + 2 * side

    for unit, metres in {"meters": 1, "kilometers": 1000, "miles": 1609.344, "feet": 0.3048}.items():
        settings = transform_schema.GeoSpatialInfoInput(geometry_column="shape", measures=["length", "area"], unit=unit)
        row = geospatial.geo_spatial_info_frame(block, settings).collect().row(0, named=True)
        assert row["shape_area"] == pytest.approx(area / metres**2, rel=1e-5), unit
        assert row["shape_length"] == pytest.approx(length / metres, rel=1e-5), unit


def test_coordinate_system_units_measure_a_projected_column_flat():
    """In the Dutch grid, away from its centre, a flat kilometre is not one over the ground."""
    square = "POLYGON((10000 380000, 11000 380000, 11000 381000, 10000 381000, 10000 380000))"
    frame = shapes(square, crs=RD).with_columns(other=geo.from_wkt(pl.lit("POINT(14000 385000)"), geo.PointXY, crs=RD))
    info = transform_schema.GeoSpatialInfoInput(geometry_column="shape", measures=["area", "length"], unit="crs")
    apart = transform_schema.GeoDistanceInput(from_column="shape", to_column="other", unit="crs")

    assert geospatial.geo_spatial_info_frame(frame, info).select("shape_area", "shape_length").collect().row(0) == (
        1_000_000.0,
        4_000.0,
    )
    assert geospatial.geo_distance_frame(frame, apart).collect()["distance"].item() == 5_000.0
    ground = apart.model_copy(update={"unit": "meters"})
    measured = geospatial.geo_distance_frame(frame, ground).collect()["distance"].item()
    assert measured != 5_000.0 and measured == pytest.approx(5_000, rel=1e-3)


def test_distance_between_points_is_in_metres_on_longitude_and_latitude():
    frame = points(CITIES).with_columns(utrecht=geo.point(pl.lit(5.12), pl.lit(52.09), crs=DEGREES))
    settings = transform_schema.GeoDistanceInput(from_column="point", to_column="utrecht")

    result = geospatial.geo_distance_frame(frame, settings).collect()

    assert 34_000 < result["distance"][0] < 35_000 and result["distance"][1] == 0


@pytest.mark.parametrize("crs", [DEGREES, UTM])
@pytest.mark.parametrize("latitude", LATITUDES)
def test_distance_between_points_is_the_independent_formula_in_every_unit(latitude, crs):
    rows = [{"lon": 2.5, "lat": latitude, "lon2": 2.5 + step, "lat2": latitude + step / 2} for step in (0.01, 0.2, 1)]
    frame = points(rows).with_columns(other=geo.point("lon2", "lat2", crs=DEGREES))
    frame = frame.with_columns(geo.to_crs("point", crs), geo.to_crs("other", crs))
    truth = [vincenty(r["lon"], r["lat"], r["lon2"], r["lat2"]) for r in rows]

    for unit, metres in {"meters": 1, "kilometers": 1000, "miles": 1609.344, "feet": 0.3048}.items():
        settings = transform_schema.GeoDistanceInput(from_column="point", to_column="other", unit=unit)
        result = geospatial.geo_distance_frame(frame, settings).collect()["distance"].to_list()
        assert result == pytest.approx([metre / metres for metre in truth], rel=1e-8), unit


@pytest.mark.parametrize("crs", [DEGREES, UTM])
@pytest.mark.parametrize("kilometres", [1, 20, 100])
@pytest.mark.parametrize("latitude", LATITUDES)
def test_distance_to_a_slanted_border_finds_the_nearest_point_over_the_ground(latitude, kilometres, crs):
    """The nearest point in raw degrees is 3% too far at latitude 40, 10% at 52 and 22% at 65. The truth here is the
    nearest of 4,001 points along the border, each measured with the independent formula."""
    north = kilometres / 111.2
    east = north / math.cos(math.radians(latitude))
    start, end = (3 + 0.2 * east, latitude + 1.6 * north), (3 + 1.6 * east, latitude + 0.2 * north)
    steps = [n / 4000 for n in range(4001)]
    along = [(start[0] + (end[0] - start[0]) * t, start[1] + (end[1] - start[1]) * t) for t in steps]
    truth = min(vincenty(3, latitude, lon, lat) for lon, lat in along)
    corners = ", ".join(f"{lon!r} {lat!r}" for lon, lat in along[::400])
    line = shapes(f"LINESTRING({corners})", dtype=geo.LineStringXY)
    frame = line.with_columns(point=geo.point(pl.lit(3.0), pl.lit(float(latitude)), crs=DEGREES))
    frame = frame.with_columns(geo.to_crs("point", crs), geo.to_crs("shape", crs))

    settings = transform_schema.GeoDistanceInput(from_column="point", to_column="shape")
    result = geospatial.geo_distance_frame(frame, settings).collect()["distance"].item()

    assert result == pytest.approx(truth, rel=2e-4)


def test_distance_with_a_missing_or_an_empty_geometry_is_null():
    frame = shapes("POLYGON((4 52, 5 52, 5 53, 4 52))", "POLYGON EMPTY", None).with_columns(
        point=geo.point(pl.lit(4.9), pl.lit(52.37), crs=DEGREES)
    )
    settings = transform_schema.GeoDistanceInput(from_column="point", to_column="shape")

    result = geospatial.geo_distance_frame(frame, settings).collect()

    assert result["distance"].is_null().to_list() == [False, True, True]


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

    result, unmatched = nearest(points(CITIES), points(DEPOTS), settings)

    assert unmatched.is_empty()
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


@pytest.mark.parametrize(
    ("unit", "reach"), [("meters", 20_000), ("kilometers", 20), ("miles", 12.43), ("feet", 65_617), ("crs", 20_000)]
)
def test_find_nearest_sends_a_target_with_nothing_in_reach_out_of_its_second_output(unit, reach):
    """The distance and the maximum are in the unit; the row without coordinates has no match either."""
    target = points([*CITIES, {"city": "Nowhere", "lon": None, "lat": None}])
    universe = points(DEPOTS)
    if unit == "crs":
        target, universe = (frame.with_columns(geo.to_crs("point", RD)) for frame in (target, universe))
    settings = transform_schema.GeoFindNearestInput(
        target_column="point", universe_column="point", unit=unit, max_distance=reach
    )

    matched, unmatched = nearest(target, universe, settings)

    matched = matched.sort("city")
    assert matched.select("city", "depot").rows() == [("Rotterdam", "Delft"), ("Utrecht", "Hilversum")]
    metres = [vincenty(4.48, 51.92, 4.36, 52.01), vincenty(5.12, 52.09, 5.17, 52.22)]
    per_unit = transform_schema.METRES_PER_UNIT.get(unit, 1.0)
    assert matched["distance"].to_list() == pytest.approx([m / per_unit for m in metres], rel=2e-4)
    assert sorted(unmatched["city"]) == ["Amsterdam", "Nowhere"]
    assert unmatched.schema == target.collect_schema()


def test_find_nearest_measures_to_the_edge_of_a_shape_over_the_ground():
    target = points(CITIES[:1])
    universe = zones(CITIES[1:], 10_000).rename({"city": "zone_of"})
    settings = transform_schema.GeoFindNearestInput(target_column="point", universe_column="zone", unit="kilometers")

    matched, _ = nearest(target, universe, settings)

    assert matched["zone_of"].to_list() == ["Utrecht"]
    assert matched["distance"][0] == pytest.approx(vincenty(4.9, 52.37, 5.12, 52.09) / 1000 - 10, rel=1e-3)
    assert matched.columns == ["city", "lon", "lat", "point", "zone_of", "zone", "distance", "nearest_rank"]


def test_find_nearest_never_matches_an_empty_shape():
    universe = shapes("POLYGON EMPTY", "POLYGON((9 52, 9.1 52, 9 52.1, 9 52))").with_columns(
        name=pl.Series(["no", "yes"])
    )
    settings = transform_schema.GeoFindNearestInput(target_column="point", universe_column="shape", number_of_matches=2)

    matched, _ = nearest(points(CITIES[:1]), universe, settings)

    assert matched["name"].to_list() == ["yes"]


@pytest.mark.parametrize(
    ("setting", "name"),
    [("distance_column_name", "city"), ("rank_column_name", "depot"), ("distance_column_name", "lon_right")],
)
def test_find_nearest_does_not_replace_a_column_an_input_has(setting, name):
    settings = transform_schema.GeoFindNearestInput(target_column="point", universe_column="point", **{setting: name})

    with pytest.raises(ValueError, match=f'cannot add the column "{name}", an input already has one'):
        geospatial.geo_find_nearest_frames(points(CITIES), points(DEPOTS), settings)


def test_find_nearest_needs_two_different_names_for_its_new_columns():
    settings = transform_schema.GeoFindNearestInput(
        target_column="point", universe_column="point", distance_column_name="near", rank_column_name="near"
    )

    with pytest.raises(ValueError, match='two different names for the distance and the rank column, got "near" twice'):
        geospatial.geo_find_nearest_frames(points(CITIES), points(DEPOTS), settings)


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


def _add(
    graph: FlowGraph, node_id: int, item: str, sources: list[int], settings, output_handle: str = "output-0"
) -> None:
    add_promise(graph, node_id, item)
    depends = {"depending_on_id": sources[0]} if len(sources) == 1 else {"depending_on_ids": sources}
    node_settings = schemas.NODE_TYPE_TO_SETTINGS_CLASS[item](
        flow_id=graph.flow_id, node_id=node_id, **depends, **{f"{item}_input": settings}
    )
    getattr(graph, f"add_{item}")(node_settings)
    for source, input_type in zip(sources, ("main", "right"), strict=False):
        edge = input_schema.NodeConnection.create_from_simple_input(source, node_id, input_type, output_handle)
        add_connection(graph, edge)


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
            geometry_column="point", distance=20, unit="kilometers", output_column_name="zone"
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


@pytest.mark.parametrize("mode", ["Development", "Performance"])
@pytest.mark.parametrize("location", ["local", "remote"])
def test_a_node_that_only_adds_columns_knows_how_many_rows_it_has(running_worker, mode, location):
    """The preview shows 100 rows and says of how many: these nodes keep every row they get."""
    graph = make_graph(9396)
    graph.execution_location, graph.flow_settings.execution_mode = location, mode
    add_manual_input(graph, 1, [{"city": str(row), "lon": 5 + row / 1000, "lat": 52.0} for row in range(120)])
    _add(graph, 2, "geo_create_points", [1], transform_schema.GeoCreatePointsInput(x_column="lon", y_column="lat"))
    zone = transform_schema.GeoBufferInput(geometry_column="point", distance=20, output_column_name="zone")
    _add(graph, 3, "geo_buffer", [2], zone)
    info = transform_schema.GeoSpatialInfoInput(geometry_column="zone", measures=["centroid"])
    _add(graph, 4, "geo_spatial_info", [3], info)
    between = transform_schema.GeoDistanceInput(from_column="point", to_column="zone_centroid")
    _add(graph, 5, "geo_distance", [4], between)
    try:
        run = graph.run_graph()
        assert run.success, [(r.node_id, r.error) for r in run.node_step_result if not r.success]
        counts = {node_id: graph.get_node(node_id).results.resulting_data.known_record_count() for node_id in range(1, 6)}
        assert counts == dict.fromkeys(range(1, 6), 120)
    finally:
        graph.close_flow()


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
        transform_schema.GeoBufferInput(
            geometry_column="point", distance=5, unit="kilometers", output_column_name="zone"
        ),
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


def test_both_outputs_of_find_nearest_feed_later_nodes(running_worker):
    graph = make_graph(9396)
    create = transform_schema.GeoCreatePointsInput(x_column="lon", y_column="lat")
    add_manual_input(graph, 1, [*CITIES, {"city": "Nowhere", "lon": None, "lat": None}])
    _add(graph, 2, "geo_create_points", [1], create)
    add_manual_input(graph, 3, DEPOTS)
    _add(graph, 4, "geo_create_points", [3], create)
    search = transform_schema.GeoFindNearestInput(
        target_column="point", universe_column="point", unit="miles", max_distance=12.43
    )
    _add(graph, 5, "geo_find_nearest", [2, 4], search)
    for node_id, handle in ((6, "output-0"), (7, "output-1")):
        add_promise(graph, node_id, "sort")
        add_connection(graph, input_schema.NodeConnection.create_from_simple_input(5, node_id, output_handle=handle))
        order = [transform_schema.SortByInput(column="city", how="asc")]
        graph.add_sort(
            input_schema.NodeSort(flow_id=graph.flow_id, node_id=node_id, depending_on_id=5, sort_input=order)
        )

    run = graph.run_graph()

    assert run.success, [(r.node_id, r.error) for r in run.node_step_result if not r.success]
    matched, unmatched = (graph.get_node(node_id).get_table_example(True).data for node_id in (6, 7))
    assert [(row["city"], row["depot"]) for row in matched] == [("Rotterdam", "Delft"), ("Utrecht", "Hilversum")]
    assert matched[0]["distance"] == pytest.approx(vincenty(4.48, 51.92, 4.36, 52.01) / 1609.344, rel=1e-6)
    assert [row["city"] for row in unmatched] == ["Amsterdam", "Nowhere"]
    assert list(unmatched[0]) == ["city", "lon", "lat", "point"]
    graph.close_flow()


@pytest.mark.parametrize(
    ("item", "added"),
    [("geo_spatial_match", []), ("geo_find_nearest", ["distance", "nearest_rank"])],
)
def test_a_node_on_the_unmatched_output_is_predicted_from_the_target_alone(item, added):
    """Before a run, the second output has the target's columns, not the pairs' columns of the first."""
    graph = make_graph(9395)
    create = transform_schema.GeoCreatePointsInput(x_column="lon", y_column="lat")
    add_manual_input(graph, 1, CITIES)
    _add(graph, 2, "geo_create_points", [1], create)
    add_manual_input(graph, 3, DEPOTS)
    _add(graph, 4, "geo_create_points", [3], create)
    settings_class = type(schemas.NODE_TYPE_TO_SETTINGS_CLASS[item].model_construct()).model_fields[f"{item}_input"]
    _add(graph, 5, item, [2, 4], settings_class.annotation(target_column="point", universe_column="point"))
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

    assert matched == ["city", "lon", "lat", "point", "depot", "lon_right", "lat_right", "point_right", *added]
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
        "geo_buffer": transform_schema.GeoBufferInput(geometry_column="point", distance=15, unit="kilometers"),
        "geo_spatial_info": transform_schema.GeoSpatialInfoInput(geometry_column="zone"),
        "geo_distance": transform_schema.GeoDistanceInput(from_column="home", to_column="work"),
        "geo_spatial_match": transform_schema.GeoSpatialMatchInput(
            target_column="point", universe_column="zone", relation="within"
        ),
        "geo_find_nearest": transform_schema.GeoFindNearestInput(
            target_column="point", universe_column="depot", number_of_matches=3, unit="miles", max_distance=10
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
        "geo_buffer": "15 kilometres around point",
        "geo_spatial_info": "area, length, centroid of zone in (square) metres",
        "geo_distance": "home to work in metres",
        "geo_spatial_match": "point within zone",
        "geo_find_nearest": "Nearest 3 of depot to point within 10 miles",
    }


def flat_areas(frame: pl.LazyFrame, column: str) -> list[float | None]:
    return frame.select(geo.area(column, distance_method="planar")).collect().to_series().to_list()


def corner_counts(frame: pl.LazyFrame, column: str = "generalized") -> list[int | None]:
    return frame.select(geo.count_coordinates(column)).collect().to_series().to_list()


def bump(latitude: float) -> str:
    """A ring whose second corner stands 0.0005 degrees, some 55.6 m, above its straight south side."""
    corners = [(5, 0), (5.01, 0.0005), (5.02, 0), (5.1, 0), (5.1, 0.1), (5, 0.1), (5, 0)]
    return "(" + ", ".join(f"{lon} {latitude + up}" for lon, up in corners) + ")"


SMALL = "((8 52, 8.0001 52, 8.0001 52.0001, 8 52))"


@pytest.mark.parametrize("crs", [DEGREES, UTM])
@pytest.mark.parametrize("latitude", [3, 40, 52, 65])
def test_generalize_measures_its_distance_over_the_ground(latitude, crs):
    """The bump is as high in metres at every latitude, where raw degrees or the map would not say so."""
    height = vincenty(5.01, latitude, 5.01, latitude + 0.0005)
    ring = shapes(f"POLYGON({bump(latitude)})").with_columns(geo.to_crs("shape", crs))
    counts = []
    for share in (0.9, 1.1):
        settings = transform_schema.GeoGeneralizeInput(geometry_column="shape", distance=height * share)
        result = geospatial.geo_generalize_frame(ring, settings)
        assert result.collect_schema()["generalized"] == geo.MultiPolygonXY(crs=crs)
        assert result.collect().schema == result.collect_schema()
        counts += corner_counts(result)
    assert counts[0] > counts[1]


def test_generalize_keeps_the_kind_of_a_line_and_leaves_points_alone():
    line = shapes("LINESTRING(5 52, 5.01 52.0005, 5.02 52, 5.1 52)", None, dtype=geo.LineStringXY)
    several = shapes("MULTILINESTRING((5 52, 5.01 52.0005, 5.02 52), (5 3, 5.01 3.0005, 5.02 3))", dtype=geo.MultiLineStringXY)
    settings = transform_schema.GeoGeneralizeInput(geometry_column="shape", distance=0.06, unit="kilometers")

    assert corner_counts(geospatial.geo_generalize_frame(line, settings)) == [2, None]
    assert corner_counts(geospatial.geo_generalize_frame(several, settings)) == [4]
    assert geospatial.geo_generalize_frame(line, settings).collect_schema()["generalized"] == geo.LineStringXY(crs=DEGREES)
    dots = transform_schema.GeoGeneralizeInput(geometry_column="point", distance=5, unit="miles")
    same = geospatial.geo_generalize_frame(points(CITIES), dots).collect()
    assert wkt(same, "generalized") == wkt(same, "point")


@pytest.mark.parametrize("unit", ["meters", "crs"])
def test_generalize_drops_or_keeps_what_is_smaller_than_the_distance(unit):
    frame = shapes(f"MULTIPOLYGON(({bump(52)}), {SMALL})", f"MULTIPOLYGON({SMALL})", None, dtype=geo.MultiPolygonXY)
    distance = 100 if unit == "meters" else 0.001
    settings = transform_schema.GeoGeneralizeInput(geometry_column="shape", distance=distance, unit=unit)

    assert corner_counts(geospatial.geo_generalize_frame(frame, settings)) == [4, None, None]
    kept = geospatial.geo_generalize_frame(frame, settings.model_copy(update={"keep_small_parts": True}))
    assert [count is None for count in corner_counts(kept)] == [False, False, True]
    single = shapes(f"POLYGON{SMALL}").pipe(
        geospatial.geo_generalize_frame, settings.model_copy(update={"keep_small_parts": True})
    )
    assert single.collect_schema()["generalized"] == geo.PolygonXY(crs=DEGREES)


def test_generalize_needs_a_distance_and_a_coordinate_system():
    for distance in (0, math.inf, math.nan):
        with pytest.raises(ValueError, match="Generalize needs a distance above 0"):
            transform_schema.GeoGeneralizeInput(geometry_column="shape", distance=distance).check()
    bare = shapes(f"POLYGON({bump(52)})", crs=None)
    with pytest.raises(ValueError, match="names no coordinate system"):
        geospatial.geo_generalize_frame(bare, transform_schema.GeoGeneralizeInput(geometry_column="shape"))


SQUARE, SHIFTED = "POLYGON((0 0, 2 0, 2 2, 0 2, 0 0))", "POLYGON((1 1, 3 1, 3 3, 1 3, 1 1))"
AWAY = "POLYGON((9 9, 10 9, 10 10, 9 10, 9 9))"


def pairs(*rows: tuple[str | None, str | None], second=None) -> pl.LazyFrame:
    first, other = zip(*rows, strict=True)
    frames = [shapes(*first).rename({"shape": "a"}), shapes(*other, dtype=second).rename({"shape": "b"})]
    return pl.concat(frames, how="horizontal")


@pytest.mark.parametrize(
    ("action", "areas"),
    [
        ("combine", [7, 5, 4, 4, 4, None]),
        ("intersection", [1, None, 4, None, None, None]),
        ("inverse_intersection", [6, 5, None, 4, 4, None]),
        ("first_minus_second", [3, 4, None, 4, None, None]),
        ("second_minus_first", [3, 1, None, None, 4, None]),
    ],
)
def test_spatial_process_makes_the_area_its_action_names(action, areas):
    """Overlapping, apart, the same, and with one or both missing: a missing shape is no area."""
    frame = pairs((SQUARE, SHIFTED), (SQUARE, AWAY), (SQUARE, SQUARE), (SQUARE, None), (None, SHIFTED), (None, None))
    settings = transform_schema.GeoSpatialProcessInput(first_column="a", second_column="b", action=action)

    result = geospatial.geo_spatial_process_frame(frame, settings)

    assert result.collect_schema()["processed"] == geo.MultiPolygonXY(crs=DEGREES)
    assert result.collect().schema == result.collect_schema()
    assert flat_areas(result, "processed") == areas


def test_spatial_process_takes_shapes_of_several_parts():
    parts = "MULTIPOLYGON(((1 1, 3 1, 3 3, 1 3, 1 1)), ((9 9, 10 9, 10 10, 9 10, 9 9)))"
    frame = pairs((SQUARE, parts), second=geo.MultiPolygonXY)
    for action, area in (("combine", 8), ("intersection", 1), ("second_minus_first", 4)):
        settings = transform_schema.GeoSpatialProcessInput(first_column="a", second_column="b", action=action)
        assert flat_areas(geospatial.geo_spatial_process_frame(frame, settings), "processed") == [area]


def test_spatial_process_refuses_what_it_cannot_cut():
    settings = transform_schema.GeoSpatialProcessInput(first_column="a", second_column="b")
    mixed = pairs((SQUARE, SHIFTED)).with_columns(geo.to_crs("b", RD))
    with pytest.raises(ValueError, match='"a" is in EPSG:4326 and "b" in EPSG:28992'):
        geospatial.geo_spatial_process_frame(mixed, settings)
    line = pairs((SQUARE, "LINESTRING(0 0, 1 1)"), second=geo.LineStringXY)
    with pytest.raises(ValueError, match='Spatial process works on polygons, and "b" holds linestring geometries'):
        geospatial.geo_spatial_process_frame(line, settings)
    crossed = pairs((SQUARE, "POLYGON((0 0, 2 2, 2 0, 0 2, 0 0))"))
    with pytest.raises(pl.exceptions.ComputeError, match="TopologyException"):
        geospatial.geo_spatial_process_frame(crossed, settings).collect()


STOPS = [
    {"route": "a", "stop": 2, "lon": 0.0, "lat": 1.0},
    {"route": "a", "stop": 1, "lon": 0.0, "lat": 0.0},
    {"route": "a", "stop": 3, "lon": 1.0, "lat": 0.0},
    {"route": "a", "stop": 4, "lon": None, "lat": 0.0},
    {"route": None, "stop": 1, "lon": 5.0, "lat": 5.0},
    {"route": None, "stop": 2, "lon": 6.0, "lat": 5.0},
    {"route": "one", "stop": 1, "lon": 9.0, "lat": 9.0},
    {"route": "none", "stop": 1, "lon": None, "lat": None},
]


@pytest.mark.parametrize(
    ("shape", "built"),
    [
        ("convex_hull", {"a": "POLYGON((0 0,0 1,1 0,0 0))", None: None}),
        ("polygon", {"a": "POLYGON((0 0,0 1,1 0,0 0))", None: None}),
        ("line", {"a": "LINESTRING(0 0,0 1,1 0)", None: "LINESTRING(5 5,6 5)"}),
    ],
)
def test_build_shapes_makes_one_shape_per_group_in_the_order_of_its_column(shape, built):
    settings = transform_schema.GeoBuildShapesInput(
        point_column="point", shape=shape, group_columns=["route"], order_column="stop", output_column_name="path"
    )

    result = geospatial.geo_build_shapes_frame(points(STOPS), settings).collect()

    assert result.columns == ["route", "path"]
    assert dict(zip(result["route"], wkt(result, "path"), strict=True)) == {**built, "one": None, "none": None}


def test_build_shapes_without_a_group_makes_one_row_and_none_of_no_rows():
    settings = transform_schema.GeoBuildShapesInput(point_column="point")

    assert geospatial.geo_build_shapes_frame(points(STOPS), settings).collect().shape == (1, 1)
    assert geospatial.geo_build_shapes_frame(points(STOPS).head(0), settings).collect().shape == (0, 1)


def test_build_shapes_closes_a_polygon_once():
    ring = [{"lon": x, "lat": y, "nr": n} for n, (x, y) in enumerate([(0.0, 0.0), (1.0, 0.0), (1.0, 1.0), (0.0, 0.0)])]
    settings = transform_schema.GeoBuildShapesInput(point_column="point", shape="polygon", order_column="nr")

    result = geospatial.geo_build_shapes_frame(points(ring), settings).collect()

    assert wkt(result, "shape") == ["POLYGON((0 0,1 0,1 1,0 0))"]


def test_build_shapes_says_what_it_misses():
    build = transform_schema.GeoBuildShapesInput
    with pytest.raises(ValueError, match="Build shapes needs an order column to draw a line"):
        build(point_column="point", shape="line").check()
    with pytest.raises(ValueError, match='cannot call its result "route"'):
        build(point_column="point", group_columns=["route"], output_column_name="route").check()
    with pytest.raises(ValueError, match='The column "gone" is not in the input'):
        geospatial.geo_build_shapes_frame(points(STOPS), build(point_column="point", group_columns=["gone"]))
    with pytest.raises(ValueError, match='Build shapes works on points, and "zone" holds polygon geometries'):
        geospatial.geo_build_shapes_frame(zones(CITIES, 5_000), build(point_column="zone"))


BLOCKS = (
    "POLYGON((5 52, 5.1 52, 5.1 52.1, 5 52.1, 5 52))",
    "POLYGON((5.3 52.2, 5.4 52.2, 5.4 52.3, 5.3 52.2))",
    None,
)


@pytest.mark.parametrize("crs", [DEGREES, RD])
@pytest.mark.parametrize(("unit", "size"), [("kilometers", 2), ("miles", 1), ("feet", 5280)])
def test_the_cells_of_a_grid_have_the_size_over_the_ground(unit, size, crs):
    blocks = shapes(*BLOCKS).with_columns(geo.to_crs("shape", crs))
    settings = transform_schema.GeoMakeGridInput(geometry_column="shape", cell_size=size, unit=unit)

    result = geospatial.geo_make_grid_frame(blocks, settings)

    assert result.collect_schema() == {"grid_name": pl.String, "grid": geo.PolygonXY(crs=crs)}
    area = (size * transform_schema.METRES_PER_UNIT[unit]) ** 2
    areas = result.select(geo.area(geo.to_crs("grid", DEGREES))).collect().to_series().to_list()
    assert areas == pytest.approx([area] * len(areas), rel=0.01)


def test_a_grid_is_named_from_its_north_west_corner():
    settings = transform_schema.GeoMakeGridInput(geometry_column="shape", unit="crs")

    result = geospatial.geo_make_grid_frame(shapes("POLYGON((0 0, 2 0, 2 1.5, 0 0))"), settings).collect()

    corners = result.select("grid_name", geo.bounds("grid").ext.storage().alias("box")).sort("grid_name").rows()
    assert [(name, box["xmin"], box["ymax"]) for name, box in corners] == [
        ("Grid1_1", 0.0, 1.5),
        ("Grid1_2", 0.0, 0.5),
        ("Grid2_1", 1.0, 1.5),
        ("Grid2_2", 1.0, 0.5),
    ]


def test_a_grid_per_shape_keeps_its_row_and_the_cells_that_cover_it():
    blocks = shapes(*BLOCKS).with_row_index("block")
    settings = transform_schema.GeoMakeGridInput(geometry_column="shape", per_shape=True)

    whole = geospatial.geo_make_grid_frame(blocks, settings).collect()
    cut = geospatial.geo_make_grid_frame(blocks, settings.model_copy(update={"clip": True})).collect()

    assert whole.columns == cut.columns == ["block", "shape", "grid_name", "grid"]
    assert whole.height == cut.height and set(whole["block"]) == {0, 1}
    assert cut.schema["grid"] == geo.MultiPolygonXY(crs=DEGREES)
    ground = lambda frame, name: frame.group_by("block").agg(geo.area(name).sum()).sort("block")[name].to_list()  # noqa: E731
    own = blocks.collect().head(2).select(geo.area("shape")).to_series().to_list()
    assert ground(cut, "grid") == pytest.approx(own, rel=1e-3)
    assert all(size > area for size, area in zip(ground(whole, "grid"), own, strict=True))


@pytest.mark.parametrize("crs", [DEGREES, RD])
def test_a_point_or_a_line_gets_a_grid_too(crs):
    """A point lies on the corner of its one cell, which rounding may not lose."""
    places = points(CITIES).with_columns(geo.to_crs("point", crs))
    line = shapes("LINESTRING(5 52, 5.1 52.1)", dtype=geo.LineStringXY).with_columns(geo.to_crs("shape", crs))
    settings = transform_schema.GeoMakeGridInput(geometry_column="point", per_shape=True)

    assert sorted(geospatial.geo_make_grid_frame(places, settings).collect()["city"]) == ["Amsterdam", "Rotterdam", "Utrecht"]
    along = geospatial.geo_make_grid_frame(line, settings.model_copy(update={"geometry_column": "shape"})).collect()
    assert 11 <= along.height <= 24


def test_a_grid_of_no_shapes_has_no_cells():
    for per_shape in (True, False):
        settings = transform_schema.GeoMakeGridInput(geometry_column="shape", per_shape=per_shape)
        for frame in (shapes(*BLOCKS).head(0), shapes(None)):
            assert geospatial.geo_make_grid_frame(frame, settings).collect().is_empty()


@pytest.mark.parametrize("per_shape", [True, False])
@pytest.mark.parametrize("size", [1, 1e-200])
def test_a_grid_of_too_many_cells_stops_the_run_and_says_so(per_shape, size):
    settings = transform_schema.GeoMakeGridInput(
        geometry_column="shape", cell_size=size, unit="meters", per_shape=per_shape
    )
    with pytest.raises(pl.exceptions.PolarsError, match=r"Make grid would make \d+ cells, more than 1000000: choose a larger"):
        geospatial.geo_make_grid_frame(shapes(*BLOCKS), settings).collect()


def test_make_grid_says_what_does_not_go_together():
    grid = transform_schema.GeoMakeGridInput
    with pytest.raises(ValueError, match="Make grid needs a cell size above 0"):
        grid(geometry_column="shape", cell_size=0).check()
    with pytest.raises(ValueError, match="can only clip cells to a shape when every shape has a grid of its own"):
        grid(geometry_column="shape", clip=True).check()
    with pytest.raises(ValueError, match='two different names for its new columns, got "x" twice'):
        grid(geometry_column="shape", name_column_name="x", output_column_name="x").check()
    with pytest.raises(ValueError, match='Clipping a grid works on polygons, and "point" holds point geometries'):
        geospatial.geo_make_grid_frame(points(CITIES), grid(geometry_column="point", per_shape=True, clip=True))


@pytest.mark.parametrize("action", ["combine", "inverse_intersection"])
def test_combining_a_polygon_that_crosses_itself_stops_instead_of_losing_a_part(action):
    crossed = pairs(("POLYGON((0 0, 2 2, 2 0, 0 2, 0 0))", AWAY), (SQUARE, None))
    settings = transform_schema.GeoSpatialProcessInput(first_column="a", second_column="b", action=action)
    with pytest.raises(pl.exceptions.PolarsError, match="cannot combine the shapes of 1 rows: a polygon that crosses"):
        geospatial.geo_spatial_process_frame(crossed, settings).collect()


@pytest.mark.parametrize("clip", [True, False])
@pytest.mark.parametrize("crs", [DEGREES, RD])
@pytest.mark.parametrize(("unit", "size"), [("kilometers", 5), ("crs", None)])
def test_an_empty_shape_gets_no_cells_and_does_not_stop_the_others(unit, size, crs, clip):
    size = size or (0.05 if crs == DEGREES else 5_000)
    blocks = shapes("POLYGON EMPTY", BLOCKS[0], None).with_columns(geo.to_crs("shape", crs)).with_row_index("block")
    grid = transform_schema.GeoMakeGridInput(geometry_column="shape", cell_size=size, unit=unit)

    each = geospatial.geo_make_grid_frame(blocks, grid.model_copy(update={"per_shape": True, "clip": clip})).collect()
    assert set(each["block"]) == {1}
    assert geospatial.geo_make_grid_frame(blocks, grid).collect().height >= 4
    assert geospatial.geo_make_grid_frame(blocks.head(1), grid).collect().is_empty()


@pytest.mark.parametrize("unit", ["kilometers", "crs"])
def test_a_point_without_a_place_gets_no_cell(unit):
    places = points([{"lon": math.nan, "lat": 52.0}, {"lon": 5.0, "lat": 52.0}, {"lon": math.inf, "lat": 1.0}])
    for per_shape in (True, False):
        grid = transform_schema.GeoMakeGridInput(geometry_column="point", unit=unit, per_shape=per_shape)
        assert geospatial.geo_make_grid_frame(places, grid).collect().height == 1


def test_a_grid_that_fits_its_shape_gets_no_extra_cells():
    for lon, lat in ((4, 52), (4.3, 51.7), (-3.1, 10.2)):
        block = shapes(f"POLYGON(({lon} {lat}, {lon + 0.1} {lat}, {lon + 0.1} {lat + 0.1}, {lon} {lat + 0.1}, {lon} {lat}))")
        grid = transform_schema.GeoMakeGridInput(geometry_column="shape", cell_size=0.05, unit="crs")
        assert geospatial.geo_make_grid_frame(block, grid).collect().height == 4


@pytest.mark.parametrize("size", [200, 1000])
def test_a_grid_ends_at_the_edge_of_the_map(size):
    """New Zealand: the last cells would reach past 180 degrees and come back around the whole globe."""
    land = shapes("POLYGON((166.4 -47.3, 178.5 -47.3, 178.5 -34.4, 166.4 -34.4, 166.4 -47.3))")
    grid = transform_schema.GeoMakeGridInput(geometry_column="shape", cell_size=size, per_shape=True, clip=True)

    cells = geospatial.geo_make_grid_frame(land, grid)

    [whole] = flat_areas(land, "shape")
    assert sum(flat_areas(cells, "grid")) == pytest.approx(whole, rel=1e-6)
    boxes = cells.select(geo.bounds("grid").ext.storage().alias("box")).unnest("box").collect()
    assert (boxes["xmax"] - boxes["xmin"]).max() < 13


@pytest.mark.parametrize("size", [5, 20])
def test_a_grid_covers_the_long_straight_sides_of_a_projected_shape(size):
    """A straight side of 100 km in the Dutch grid is bent on the map the cells are laid on."""
    block = shapes("POLYGON((100000 400000, 200000 400000, 200000 500000, 100000 500000, 100000 400000))", crs=RD)
    grid = transform_schema.GeoMakeGridInput(geometry_column="shape", cell_size=size, per_shape=True, clip=True)

    cells = geospatial.geo_make_grid_frame(block, grid)

    assert sum(flat_areas(cells, "grid")) == pytest.approx(1e10, rel=1e-6)


def test_a_grid_per_shape_stops_before_it_copies_a_detailed_shape_too_often(monkeypatch):
    circle = zones(CITIES[:1], 20_000)
    grid = transform_schema.GeoMakeGridInput(geometry_column="zone", per_shape=True)
    monkeypatch.setattr(geospatial, "MAX_GRID_CORNERS", 10_000)
    with pytest.raises(pl.exceptions.PolarsError, match="corner points into its cells, more than 10000.*Generalize"):
        geospatial.geo_make_grid_frame(circle, grid).collect()
    assert geospatial.geo_make_grid_frame(circle, grid.model_copy(update={"per_shape": False})).collect().height > 1_000


@pytest.mark.parametrize("mode", ["Development", "Performance"])
@pytest.mark.parametrize("location", ["local", "remote"])
def test_the_nodes_that_edit_shapes_run_in_a_flow(running_worker, location, mode):
    """Cities 1 → points 2 → zones 3 and 4 → process 5 → generalize 6 → grid 7; points 2 → hull 8."""
    graph = make_graph(9397)
    graph.execution_location, graph.flow_settings.execution_mode = location, mode
    add_manual_input(graph, 1, CITIES)
    _add(graph, 2, "geo_create_points", [1], transform_schema.GeoCreatePointsInput(x_column="lon", y_column="lat"))
    for node_id, source, size in ((3, 2, 10), (4, 3, 5)):
        zone = transform_schema.GeoBufferInput(
            geometry_column="point", distance=size, unit="kilometers", output_column_name=f"zone{size}"
        )
        _add(graph, node_id, "geo_buffer", [source], zone)
    ring = transform_schema.GeoSpatialProcessInput(
        first_column="zone10", second_column="zone5", action="first_minus_second", output_column_name="ring"
    )
    _add(graph, 5, "geo_spatial_process", [4], ring)
    fewer = transform_schema.GeoGeneralizeInput(geometry_column="ring", distance=200, output_column_name="rough")
    _add(graph, 6, "geo_generalize", [5], fewer)
    grid = transform_schema.GeoMakeGridInput(geometry_column="rough", cell_size=5, per_shape=True, clip=True)
    _add(graph, 7, "geo_make_grid", [6], grid)
    _add(graph, 8, "geo_build_shapes", [2], transform_schema.GeoBuildShapesInput(point_column="point"))
    try:
        predicted = {node_id: graph.get_node(node_id).get_predicted_schema() for node_id in (6, 7, 8)}
        run = graph.run_graph()
        assert run.success, [(r.node_id, r.error) for r in run.node_step_result if not r.success]
        frames = {n: graph.get_node(n).get_resulting_data() for n in (6, 7, 8)}
        for node_id, columns in predicted.items():
            assert [c.column_name for c in columns] == frames[node_id].columns
        assert frames[6].known_record_count() == 3
        cells, hull = (frames[node_id].data_frame.lazy().collect() for node_id in (7, 8))
        assert set(cells["city"]) == {"Amsterdam", "Utrecht", "Rotterdam"}
        assert cells["grid_name"].str.contains(r"^Grid\d+_\d+$").all()
        assert wkt(hull, "shape")[0].startswith("POLYGON((")
    finally:
        graph.close_flow()
