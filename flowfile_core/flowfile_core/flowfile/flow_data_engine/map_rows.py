"""A result's first rows as a map can draw them: every geometry as longitude and latitude text.

The plan built here is a lazy one of GeoPolars expressions over the result; a compute backend runs it and
core reads back only the capped rows (``bounded.head_rows``).
"""

from dataclasses import dataclass, field

import polars as pl

from flowfile_core.flowfile.execution.protocol import ComputeBackend
from flowfile_core.flowfile.flow_data_engine import bounded
from flowfile_core.flowfile.flow_data_engine.geospatial import crs_of
from flowfile_core.schemas.output_model import MapGeometryColumn, NodeMapRows
from shared.geometry import is_geometry, register_geopolars

MAP_ROW_LIMIT = 1_000
MAX_MAP_ROWS = 5_000
MAX_SHAPE_POINTS = 20_000
"""A shape with more points than this is drawn as its bounding box, so one row cannot fill the browser."""
MAX_HOVER_COLUMNS = 20
LON_LAT = "EPSG:4326"
_LON_LAT_NAMES = (None, "EPSG:4326", "OGC:CRS84")
_BOXED = "__ff_map_boxed_{}"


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


def _lon_lat_text(name: str, dtype: pl.BaseExtension) -> tuple[pl.Expr, pl.Expr]:
    """Column ``name`` as WKT text in longitude and latitude, and whether each shape was replaced by its box."""
    import geopolars as geo

    shape = pl.col(name)
    if dtype.ext_name() == "geoarrow.box":
        shape = geo.to_polygon(shape)
    if crs_of(dtype) is not None:
        shape = geo.to_crs(shape, LON_LAT)
    too_detailed = geo.count_coordinates(shape) > MAX_SHAPE_POINTS
    box = geo.to_wkt(geo.to_polygon(geo.bounds(shape))).ext.storage()
    return pl.when(too_detailed).then(box).otherwise(geo.to_wkt(shape).ext.storage()), too_detailed


def map_plan(frame: pl.LazyFrame, schema: pl.Schema, limit: int) -> tuple[pl.LazyFrame, MapLayout]:
    """The first ``limit`` rows of ``frame`` with each geometry as longitude and latitude WKT text.

    A geometry kept as WKT text is passed on when it is in longitude and latitude (or names no coordinate
    system); one kept as WKB, or as WKT in another system, is left out with the reason.

    Raises:
        MapRowsUnavailable: No column of ``frame`` can be drawn.
    """
    layout = MapLayout()
    columns: list[pl.Expr] = []
    for name, dtype in schema.items():
        if not is_geometry(dtype):
            if _hover_dtype(dtype) and len(layout.hover) < MAX_HOVER_COLUMNS:
                layout.hover.append(name)
                columns.append(pl.col(name).cast(pl.String) if dtype in (pl.Categorical, pl.Enum) else pl.col(name))
            continue
        kind, crs = dtype.ext_name().removeprefix("geoarrow."), crs_of(dtype)
        if kind == "wkb" or (kind == "wkt" and crs not in _LON_LAT_NAMES):
            where = f" in {crs}" if kind == "wkt" else ""
            layout.skipped[name] = (
                f'"{name}" holds its geometry as {kind} text{where}: read it with geo.from_{kind} in Polars code '
                "to draw it."
            )
            continue
        if kind == "wkt":
            columns.append(pl.col(name).ext.storage().alias(name))
        elif not register_geopolars():
            layout.skipped[name] = f'Drawing "{name}" needs GeoPolars, which is not installed here.'
            continue
        else:
            text, boxed = _lon_lat_text(name, dtype)
            columns += [text.alias(name), boxed.alias(_BOXED.format(len(layout.geometry)))]
        layout.geometry.append(MapGeometryColumn(name=name, crs=crs))
    if not layout.geometry:
        reasons = " ".join(layout.skipped.values())
        raise MapRowsUnavailable(reasons or "This result has no geometry column to draw.")
    return frame.select(columns).head(limit), layout


def read_map_rows(frame: pl.LazyFrame, schema: pl.Schema, backend: ComputeBackend, limit: int) -> NodeMapRows:
    """At most ``limit`` rows of ``frame`` for a map, computed by ``backend``.

    Raises:
        MapRowsUnavailable: No column of ``frame`` can be drawn.
        ComputeError: ``backend`` could not compute the rows.
    """
    limit = min(max(limit, 1), MAX_MAP_ROWS)
    plan, layout = map_plan(frame, schema, limit + 1)
    rows = bounded.head_rows(backend, plan, limit + 1).to_pylist()
    has_more = len(rows) > limit
    rows = rows[:limit]
    for index, column in enumerate(layout.geometry):
        flag = _BOXED.format(index)
        column.boxed = sum(1 for row in rows if row.pop(flag, None))
    return NodeMapRows(
        geometry_columns=layout.geometry,
        skipped=layout.skipped,
        columns=layout.hover,
        rows=rows,
        limit=limit,
        has_more=has_more,
    )
