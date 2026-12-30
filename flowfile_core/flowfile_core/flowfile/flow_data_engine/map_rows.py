"""A result's first rows as a map can draw them: every geometry as longitude and latitude text.

The plan built here is a lazy one of GeoPolars expressions over the result; a compute backend runs it and
core reads back only the capped rows (``bounded.head_rows``).
"""

import json
from collections.abc import Mapping
from dataclasses import dataclass, field

import polars as pl

from flowfile_core.flowfile.execution.errors import PlanRejected, TaskFailed
from flowfile_core.flowfile.execution.protocol import ComputeBackend
from flowfile_core.flowfile.flow_data_engine import bounded
from flowfile_core.flowfile.flow_data_engine.geospatial import crs_of
from flowfile_core.schemas.output_model import MapGeometryColumn, NodeMapRows
from shared.geometry import is_geometry, register_geopolars

MAP_ROW_LIMIT = 1_000
MAX_MAP_ROWS = 5_000
MAX_SHAPE_POINTS = 20_000
"""A shape with more points than this is drawn as its bounding box, so one row cannot fill the browser."""
MAX_MAP_POINTS = 250_000
"""One answer ends at the row where its shapes hold more points than this together, so many rows cannot either."""
WKT_BYTES_PER_POINT = 16
"""A geometry kept as WKT text counts as a point for every so many bytes: its points are not read."""
MAX_HOVER_COLUMNS = 20
LON_LAT = "EPSG:4326"
_LON_LAT_NAMES = (None, "EPSG:4326", "OGC:CRS84")
_BOX_POINTS = 5
_BOXED = "__ff_map_boxed_{}"
_COUNT = "__ff_map_count_{}"
_HELD = "__ff_map_points"
_OVER = "__ff_map_over"


class MapRowsUnavailable(Exception):
    """The result holds nothing a map can draw; the message is one sentence for the person."""


@dataclass
class MapLayout:
    """Which columns of a map plan are geometries, which are shown on hover and which were left out."""

    geometry: list[MapGeometryColumn] = field(default_factory=list)
    hover: list[str] = field(default_factory=list)
    skipped: dict[str, str] = field(default_factory=dict)


def _hover_dtype(dtype: pl.DataType) -> bool:
    return dtype.is_numeric() or dtype.is_temporal() or dtype in (pl.String, pl.Boolean, pl.Categorical, pl.Enum)


def _crs_name(dtype: pl.DataType) -> str | None:
    """The coordinate system a geometry dtype names, as short as it can be said: ``EPSG:4326`` for a PROJJSON
    with an id, else its name; any other text as it is, and ``None`` when the dtype names none."""
    crs = crs_of(dtype)
    if crs is None or not crs.startswith("{"):
        return crs
    try:
        described = json.loads(crs)
    except ValueError:
        return crs
    identity = described.get("id") or {}
    if identity.get("authority") and identity.get("code") is not None:
        return f"{identity['authority']}:{identity['code']}"
    return described.get("name") or crs


def _shape(name: str, dtype: pl.BaseExtension) -> pl.Expr:
    """Column ``name`` as points, lines or polygons: a box as its polygon."""
    import geopolars as geo

    return geo.to_polygon(pl.col(name)) if dtype.ext_name() == "geoarrow.box" else pl.col(name)


def _lon_lat(name: str, dtype: pl.BaseExtension) -> pl.Expr:
    """Column ``name`` as shapes in longitude and latitude; one that names no coordinate system as it is."""
    import geopolars as geo

    shape = _shape(name, dtype)
    return shape if crs_of(dtype) is None else geo.to_crs(shape, LON_LAT)


def _lon_lat_text(name: str, dtype: pl.BaseExtension, boxed: pl.Expr) -> pl.Expr:
    """Column ``name`` as WKT text in longitude and latitude, a shape that is ``boxed`` as its bounding box."""
    import geopolars as geo

    shape = _lon_lat(name, dtype)
    box = geo.to_wkt(geo.to_polygon(geo.bounds(shape))).ext.storage()
    return pl.when(boxed).then(box).otherwise(geo.to_wkt(shape).ext.storage())


def map_plan(
    frame: pl.LazyFrame, schema: pl.Schema, limit: int, leave_out: Mapping[str, str] | None = None
) -> tuple[pl.LazyFrame, MapLayout]:
    """The first ``limit`` rows of ``frame`` with each geometry as longitude and latitude WKT text.

    A geometry kept as WKT text is passed on when it is in longitude and latitude (or names no coordinate
    system); one kept as WKB, or as WKT in another system, is left out with the reason, and so is every
    column of ``leave_out`` (its name to its reason).

    The rows end at the first one with which the shapes hold more than ``MAX_MAP_POINTS`` points together. That
    row comes last, without its shapes and with ``_OVER`` set, so the reader knows the rows were cut there.

    Raises:
        MapRowsUnavailable: No column of ``frame`` can be drawn.
    """
    layout = MapLayout(skipped=dict(leave_out or {}))
    over = pl.col(_HELD) > MAX_MAP_POINTS
    columns: list[pl.Expr] = []
    counts: list[pl.Expr] = []
    costs: list[pl.Expr] = []
    for name, dtype in schema.items():
        if not is_geometry(dtype):
            if _hover_dtype(dtype) and len(layout.hover) < MAX_HOVER_COLUMNS:
                layout.hover.append(name)
                columns.append(pl.col(name).cast(pl.String) if dtype in (pl.Categorical, pl.Enum) else pl.col(name))
            continue
        if name in layout.skipped:
            continue
        kind, crs = dtype.ext_name().removeprefix("geoarrow."), _crs_name(dtype)
        if kind == "wkb" or (kind == "wkt" and crs not in _LON_LAT_NAMES):
            where = f" in {crs}" if kind == "wkt" else ""
            layout.skipped[name] = (
                f'"{name}" holds its geometry as {kind} text{where}: read it with geo.from_{kind} in Polars code '
                "to draw it."
            )
            continue
        index = len(layout.geometry)
        count = pl.col(_COUNT.format(index))
        if kind == "wkt":
            text = pl.col(name).ext.storage()
            counts.append((text.str.len_bytes() // WKT_BYTES_PER_POINT).alias(_COUNT.format(index)))
            costs.append(count)
            columns.append(pl.when(over).then(None).otherwise(text).alias(name))
        elif not register_geopolars():
            layout.skipped[name] = f'Drawing "{name}" needs GeoPolars, which is not installed here.'
            continue
        else:
            import geopolars as geo

            boxed = count > MAX_SHAPE_POINTS
            counts.append(geo.count_coordinates(_shape(name, dtype)).alias(_COUNT.format(index)))
            costs.append(pl.when(boxed).then(_BOX_POINTS).otherwise(count))
            text = _lon_lat_text(name, dtype, boxed)
            columns += [
                pl.when(over).then(None).otherwise(text).alias(name),
                pl.when(over).then(None).otherwise(boxed).alias(_BOXED.format(index)),
            ]
        layout.geometry.append(MapGeometryColumn(name=name, crs=crs))
    if not layout.geometry:
        reasons = " ".join(layout.skipped.values())
        raise MapRowsUnavailable(reasons or "This result has no geometry column to draw.")
    held = pl.sum_horizontal([cost.fill_null(0).cast(pl.Int64) for cost in costs]).cum_sum()
    plan = (
        frame.head(limit)
        .with_columns(counts)
        .with_columns(held.alias(_HELD))
        .filter(pl.col(_HELD).shift(1, fill_value=0) <= MAX_MAP_POINTS)
        .select(*columns, over.alias(_OVER))
    )
    return plan, layout


def _unmovable(
    frame: pl.LazyFrame, schema: pl.Schema, backend: ComputeBackend, layout: MapLayout, limit: int
) -> dict[str, str]:
    """The geometry columns of ``layout`` that ``backend`` cannot move to longitude and latitude over the first
    ``limit`` rows, each with the sentence that says so. One bounded read per column that names a coordinate system."""
    import geopolars as geo

    reasons: dict[str, str] = {}
    for column in layout.geometry:
        dtype = schema[column.name]
        if dtype.ext_name() == "geoarrow.wkt" or crs_of(dtype) is None:
            continue
        moved = geo.count_coordinates(_lon_lat(column.name, dtype)).sum()
        try:
            bounded.head_rows(backend, frame.head(limit).select(moved), 1)
        except (PlanRejected, TaskFailed):
            reasons[column.name] = (
                f'"{column.name}" could not be moved from {column.crs} to longitude and latitude, so it is not drawn.'
            )
    return reasons


def read_map_rows(frame: pl.LazyFrame, schema: pl.Schema, backend: ComputeBackend, limit: int) -> NodeMapRows:
    """At most ``limit`` rows of ``frame`` for a map, computed by ``backend``.

    A read that fails is made again without the geometry columns that cannot be moved to longitude and
    latitude (an unknown coordinate system, a coordinate outside the system's reach), which are then listed
    as skipped. When the rows end early at ``MAX_MAP_POINTS``, ``limit`` in the answer is the rows it holds.

    Raises:
        MapRowsUnavailable: No column of ``frame`` can be drawn.
        ComputeError: ``backend`` could not compute the rows, and not because of a column it cannot move.
    """
    limit = min(max(limit, 1), MAX_MAP_ROWS)
    plan, layout = map_plan(frame, schema, limit + 1)
    try:
        table = bounded.head_rows(backend, plan, limit + 1)
    except (PlanRejected, TaskFailed):
        unmovable = _unmovable(frame, schema, backend, layout, limit + 1)
        if not unmovable:
            raise
        plan, layout = map_plan(frame, schema, limit + 1, leave_out=unmovable)
        table = bounded.head_rows(backend, plan, limit + 1)
    rows = table.to_pylist()
    cut = bool(rows) and bool(rows[-1][_OVER])
    if cut:
        rows.pop()
    has_more = cut or len(rows) > limit
    rows = rows[:limit]
    for row in rows:
        del row[_OVER]
    for index, column in enumerate(layout.geometry):
        flag = _BOXED.format(index)
        column.boxed = sum(1 for row in rows if row.pop(flag, None))
    return NodeMapRows(
        geometry_columns=layout.geometry,
        skipped=layout.skipped,
        columns=layout.hover,
        rows=rows,
        limit=len(rows) if cut else limit,
        has_more=has_more,
    )
