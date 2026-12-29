"""The rows the preview's map draws: every geometry as longitude and latitude text, read through a backend."""

import polars as pl
import pytest

geo = pytest.importorskip("geopolars")

from flowfile_core.flowfile.flow_data_engine import map_rows  # noqa: E402
from flowfile_core.flowfile.flow_data_engine.map_rows import MapRowsUnavailable, map_plan, read_map_rows  # noqa: E402

RD = "EPSG:28992"
DOM_TOWER_RD = {"x": 136_800.0, "y": 455_900.0}


def read(frame: pl.LazyFrame, backend, limit: int = 100):
    return read_map_rows(frame, frame.collect_schema(), backend, limit)


def lon_lat(text: str) -> tuple[float, float]:
    lon, lat = text.removeprefix("POINT(").removesuffix(")").split()
    return float(lon), float(lat)


def test_a_point_in_another_coordinate_system_comes_back_in_longitude_and_latitude(context_backend):
    frame = pl.LazyFrame([{"name": "Dom tower", **DOM_TOWER_RD}]).select("name", point=geo.point("x", "y", crs=RD))

    answer = read(frame, context_backend)

    assert [(c.name, c.crs, c.boxed) for c in answer.geometry_columns] == [("point", RD, 0)]
    assert answer.columns == ["name"]
    assert answer.rows[0]["name"] == "Dom tower"
    assert lon_lat(answer.rows[0]["point"]) == pytest.approx((5.1214, 52.0907), abs=0.002)
    assert not answer.has_more and not answer.skipped


def test_a_geometry_that_names_no_coordinate_system_is_passed_on_as_it_is(context_backend):
    frame = pl.LazyFrame({"x": [5.0], "y": [52.0]}).select(point=geo.point("x", "y"))

    answer = read(frame, context_backend)

    assert answer.rows == [{"point": "POINT(5 52)"}]
    assert answer.geometry_columns[0].crs is None


def test_a_row_without_a_geometry_keeps_its_place_with_none(context_backend):
    frame = pl.LazyFrame({"x": [5.0, None], "y": [52.0, None]}).select(point=geo.point("x", "y", crs="EPSG:4326"))

    assert [row["point"] for row in read(frame, context_backend).rows] == ["POINT(5 52)", None]


def test_a_bounding_box_is_drawn_as_its_polygon(context_backend):
    frame = pl.LazyFrame({"x": [5.0], "y": [52.0]}).select(
        box=geo.bounds(geo.buffer(geo.point("x", "y", crs="EPSG:4326"), 1.0))
    )

    assert read(frame, context_backend).rows[0]["box"] == "POLYGON((4 51,6 51,6 53,4 53,4 51))"


def test_a_shape_with_too_many_points_is_drawn_as_its_bounding_box(context_backend, monkeypatch):
    monkeypatch.setattr(map_rows, "MAX_SHAPE_POINTS", 10)
    frame = pl.LazyFrame({"x": [5.0, 6.0], "y": [52.0, 52.0]}).select(point=geo.point("x", "y", crs="EPSG:4326"))
    frame = frame.with_columns(circle=geo.buffer("point", 1.0))

    answer = read(frame, context_backend)

    assert {c.name: c.boxed for c in answer.geometry_columns} == {"point": 0, "circle": 2}
    assert answer.rows[0]["circle"] == "POLYGON((4 51,6 51,6 53,4 53,4 51))"
    assert all(not key.startswith("__ff_") for key in answer.rows[0])


def test_text_geometry_is_drawn_only_when_it_is_already_longitude_and_latitude():
    points = pl.LazyFrame([DOM_TOWER_RD]).select(
        plain=geo.to_wkt(geo.point("x", "y")),
        dutch=geo.to_wkt(geo.point("x", "y", crs=RD)),
        binary=geo.to_wkb(geo.point("x", "y")),
    )

    plan, layout = map_plan(points, points.collect_schema(), 10)

    assert [c.name for c in layout.geometry] == ["plain"]
    assert plan.collect_schema() == {"plain": pl.String}
    assert layout.skipped == {
        "dutch": '"dutch" holds its geometry as wkt text in EPSG:28992: read it with geo.from_wkt in Polars code to '
        "draw it.",
        "binary": '"binary" holds its geometry as wkb text: read it with geo.from_wkb in Polars code to draw it.',
    }


def test_a_result_with_nothing_to_draw_says_so_in_one_sentence():
    plain = pl.LazyFrame({"a": [1]})
    with pytest.raises(MapRowsUnavailable, match="no geometry column to draw"):
        map_plan(plain, plain.collect_schema(), 10)

    binary = pl.LazyFrame({"x": [5.0], "y": [52.0]}).select(shape=geo.to_wkb(geo.point("x", "y")))
    with pytest.raises(MapRowsUnavailable, match='"shape" holds its geometry as wkb text'):
        map_plan(binary, binary.collect_schema(), 10)


def test_only_plain_values_ride_along_for_the_hover_and_no_more_than_twenty_columns():
    frame = pl.LazyFrame({"x": [5.0], "y": [52.0], "tags": [["a"]], "kind": ["shop"], "blob": [b"x"]})
    frame = frame.with_columns(pl.col("kind").cast(pl.Categorical), point=geo.point("x", "y"))
    frame = frame.with_columns(pl.lit(i).alias(f"n{i}") for i in range(30))

    plan, layout = map_plan(frame, frame.collect_schema(), 10)

    assert layout.hover[:3] == ["x", "y", "kind"]
    assert len(layout.hover) == 20 and "tags" not in layout.hover and "blob" not in layout.hover
    assert plan.collect_schema()["kind"] == pl.String


def test_the_read_stops_at_its_limit_and_says_there_was_more(context_backend):
    frame = pl.LazyFrame({"x": [float(i) for i in range(5)], "y": [50.0] * 5}).select(point=geo.point("x", "y"))

    answer = read(frame, context_backend, limit=3)

    assert (len(answer.rows), answer.limit, answer.has_more) == (3, 3, True)
    assert read(frame, context_backend, limit=5).has_more is False
