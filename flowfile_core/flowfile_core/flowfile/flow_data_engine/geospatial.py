"""The one definition of what the spatial nodes compute, as lazy GeoPolars plans.

Every function takes lazy frames and their schemas and returns lazy frames: nothing is collected, so the plan runs
where the node's backend runs it. GeoPolars is imported on first use, since it is the optional extra ``flowfile[geo]``.

Measurements are GeoPolars' own: a distance, a length and an area on longitude and latitude are in metres, measured
along the ellipsoid, and on a projected coordinate system in that system's unit. A buffer is always drawn in the
units of the coordinates.
"""

import json
from types import ModuleType

import polars as pl

from flowfile_core.schemas.transform_schema import (
    GeoBufferInput,
    GeoCreatePointsInput,
    GeoDistanceInput,
    GeoFindNearestInput,
    GeoSpatialInfoInput,
    GeoSpatialMatchInput,
    SpatialMeasure,
    SpatialRelation,
)
from shared.dtype_utils import dtype_text
from shared.geometry import is_geometry, register_geopolars

RIGHT_SUFFIX = "_right"
TAKEN_NAME = 'Find nearest cannot add the column "{}", an input already has one: give it another name'
DISJOINT = "^FF.FF"
RELATION_PATTERNS: dict[SpatialRelation, str] = {
    "within": "^[^F].F..F",
    "contains": "^[^F].{5}FF",
    "touches": "^F(?:[^F]|..[^F]|...[^F])",
}
"""A regular expression over the nine cells of a DE-9IM matrix (``geo.relate``) per relation; ``intersects`` is the
negation of ``DISJOINT``."""

_POINT = "geoarrow.point"
_POLYGON = "geoarrow.polygon"
_MULTIPOLYGON = "geoarrow.multipolygon"
_COMPUTED = (_POINT, "geoarrow.linestring", "geoarrow.multipoint", "geoarrow.multilinestring", _POLYGON, _MULTIPOLYGON)
_BOUNDS = ("xmin", "ymin", "xmax", "ymax")
TARGET_ROW = "__ff_target_row"
_TARGET_BOUNDS = tuple(f"__ff_target_{bound}" for bound in _BOUNDS)
_UNIVERSE_BOUNDS = tuple(f"__ff_universe_{bound}" for bound in _BOUNDS)


def _geopolars() -> ModuleType:
    if not register_geopolars():
        raise ValueError('The spatial nodes need GeoPolars, which is not installed here: pip install "flowfile[geo]"')
    import geopolars

    return geopolars


def geometry_dtype(schema: pl.Schema, column: str) -> pl.DataType:
    """The dtype of geometry column *column*: points, lines or polygons GeoPolars computes on.

    Raises:
        ValueError: The column is missing, is no geometry, or holds its geometry encoded (WKT, WKB) or as a box.
    """
    if column not in schema:
        raise ValueError(f'The geometry column "{column}" is not in the input')
    dtype = schema[column]
    if not is_geometry(dtype):
        raise ValueError(
            f'"{column}" holds {dtype_text(dtype)}, not a geometry: '
            "make one with Create points, or with geo.from_wkt in Polars code"
        )
    if dtype.ext_name() not in _COMPUTED:
        kind = dtype.ext_name().removeprefix("geoarrow.")
        raise ValueError(
            f'"{column}" holds its geometry as {kind}, which cannot be computed on: '
            "turn it into points, lines or polygons first in Polars code (geo.from_wkt, geo.from_wkb, geo.to_polygon)"
        )
    return dtype


def crs_of(dtype: pl.DataType) -> str | None:
    """The coordinate system a geometry dtype names, as text ``geo.to_crs`` takes; ``None`` when it names none."""
    try:
        crs = json.loads(dtype.ext_metadata() or "{}").get("crs")
    except (ValueError, AttributeError):
        return None
    if crs is None or isinstance(crs, str):
        return crs or None
    return json.dumps(crs)


def _same_crs(first: str, first_dtype: pl.DataType, second: str, second_dtype: pl.DataType) -> None:
    """Raise ``ValueError`` unless the two geometry columns are in one coordinate system, as GeoPolars requires."""
    first_crs, second_crs = crs_of(first_dtype), crs_of(second_dtype)
    if first_crs != second_crs:
        raise ValueError(
            f'"{first}" is in {first_crs or "no coordinate system"} and "{second}" in '
            f'{second_crs or "no coordinate system"}: bring one onto the other first (geo.to_crs in Polars code)'
        )


def _distance(geo: ModuleType, start: pl.Expr, start_dtype: pl.DataType, end: pl.Expr, end_dtype: pl.DataType):
    """The distance between two geometries: between two points, else along the shortest line between the two."""
    if start_dtype.ext_name() == _POINT and end_dtype.ext_name() == _POINT:
        return geo.distance(start, end)
    return geo.length(geo.shortest_line_between(start, end))


def geo_create_points_frame(
    lf: pl.LazyFrame, settings: GeoCreatePointsInput, schema: pl.Schema | None = None
) -> pl.LazyFrame:
    """*lf* with a point per row, made from the x and y columns of *settings*. It reads no schema."""
    settings.check()
    geo = _geopolars()
    point = geo.point(
        pl.col(settings.x_column).cast(pl.Float64), pl.col(settings.y_column).cast(pl.Float64), crs=settings.crs or None
    )
    return lf.with_columns(point.alias(settings.output_column_name))


def geo_buffer_frame(lf: pl.LazyFrame, settings: GeoBufferInput, schema: pl.Schema | None = None) -> pl.LazyFrame:
    """*lf* with a polygon around every geometry of the column *settings* names, in that column's coordinate system.

    Raises:
        ValueError: A coordinate system to measure in is given for a geometry that names none.
    """
    settings.check()
    geo = _geopolars()
    schema = lf.collect_schema() if schema is None else schema
    name = settings.geometry_column
    crs, measure_in = crs_of(geometry_dtype(schema, name)), settings.calculation_crs or None
    if measure_in is None or measure_in == crs:
        buffered = geo.buffer(pl.col(name), settings.distance)
    elif crs is None:
        raise ValueError(
            f'"{name}" names no coordinate system, so it cannot be moved to {measure_in}: '
            "leave the coordinate system to measure in empty, or declare the column's own first"
        )
    else:
        buffered = geo.to_crs(geo.buffer(geo.to_crs(pl.col(name), measure_in), settings.distance), crs)
    return lf.with_columns(buffered.alias(settings.output_column_name))


def geo_spatial_info_columns(settings: GeoSpatialInfoInput) -> list[str]:
    """The names of the columns *settings* adds, in order: ``<geometry column>_<measure>``."""
    return [f"{settings.geometry_column}_{measure}" for measure in dict.fromkeys(settings.measures)]


def _outline(geo: ModuleType, geometry: pl.Expr, dtype: pl.DataType) -> pl.Expr:
    """What a geometry's length is measured along: the outer ring of a polygon, one per part of a multipolygon."""
    if dtype.ext_name() == _POLYGON:
        return geo.exterior(geometry)
    if dtype.ext_name() == _MULTIPOLYGON:
        return geo.multi_line_string_from_line_strings(geo.exterior(geometry))
    return geometry


def geo_spatial_info_frame(
    lf: pl.LazyFrame, settings: GeoSpatialInfoInput, schema: pl.Schema | None = None
) -> pl.LazyFrame:
    """*lf* with the columns ``geo_spatial_info_columns`` names, measured on the geometry column of *settings*.

    A point has no area and no length; the length of a polygon is that of its outer ring, summed over its parts.
    """
    settings.check()
    geo = _geopolars()
    schema = lf.collect_schema() if schema is None else schema
    name = settings.geometry_column
    dtype = geometry_dtype(schema, name)
    geometry = pl.col(name)
    outline = _outline(geo, geometry, dtype)
    measured: dict[SpatialMeasure, pl.Expr] = {
        "area": geo.area(geometry, allow_non_polygons=True),
        "length": geo.length(outline, allow_non_lines=True),
        "centroid": geo.centroid(geometry),
        "bounding_box": geo.to_polygon(geo.bounds(geometry)),
        "point_count": geo.count_coordinates(geometry).cast(pl.Int64),
    }
    measures = list(dict.fromkeys(settings.measures))
    columns = geo_spatial_info_columns(settings)
    return lf.with_columns(measured[measure].alias(column) for measure, column in zip(measures, columns, strict=True))


def geo_distance_frame(lf: pl.LazyFrame, settings: GeoDistanceInput, schema: pl.Schema | None = None) -> pl.LazyFrame:
    """*lf* with the distance between the two geometry columns of *settings*, row by row."""
    settings.check()
    geo = _geopolars()
    schema = lf.collect_schema() if schema is None else schema
    start, end = settings.from_column, settings.to_column
    start_dtype, end_dtype = geometry_dtype(schema, start), geometry_dtype(schema, end)
    _same_crs(start, start_dtype, end, end_dtype)
    distance = _distance(geo, pl.col(start), start_dtype, pl.col(end), end_dtype)
    return lf.with_columns(distance.alias(settings.output_column_name))


def universe_renames(target: pl.Schema, universe: pl.Schema) -> dict[str, str]:
    """The universe columns whose name the target already has, each with ``RIGHT_SUFFIX`` added.

    Raises:
        ValueError: A renamed column still collides, with a column of either input.
    """
    renames = {name: f"{name}{RIGHT_SUFFIX}" for name in universe.names() if name in target}
    taken = set(target.names()) | {name for name in universe.names() if name not in renames}
    for name, renamed in renames.items():
        if renamed in taken:
            raise ValueError(
                f'Both inputs have a column "{name}", and "{renamed}" is taken too: rename one of them before this node'
            )
    return renames


def _bounds_columns(geo: ModuleType, geometry: pl.Expr, names: tuple[str, ...]) -> list[pl.Expr]:
    storage = geo.bounds(geometry).ext.storage()
    return [storage.struct.field(bound).alias(name) for bound, name in zip(_BOUNDS, names, strict=True)]


def _related(geo: ModuleType, target: pl.Expr, universe: pl.Expr, relation: SpatialRelation) -> pl.Expr:
    """Whether *target* relates to *universe* as *relation* says, read from their DE-9IM matrix."""
    matrix = geo.relate(target, universe)
    if relation == "intersects":
        return ~matrix.str.contains(DISJOINT)
    return matrix.str.contains(RELATION_PATTERNS[relation])


def geo_spatial_match_frames(
    target: pl.LazyFrame,
    universe: pl.LazyFrame,
    settings: GeoSpatialMatchInput,
    target_schema: pl.Schema | None = None,
    universe_schema: pl.Schema | None = None,
) -> tuple[pl.LazyFrame, pl.LazyFrame]:
    """The rows of *target* paired with the rows of *universe* their geometry relates to, and the rows paired with none.

    Pairs are first found on overlapping bounding boxes, an inequality join, and only those are compared exactly, so
    the two inputs are never fully crossed. A row without a geometry matches nothing.
    """
    settings.check()
    geo = _geopolars()
    target_schema = target.collect_schema() if target_schema is None else target_schema
    universe_schema = universe.collect_schema() if universe_schema is None else universe_schema
    target_name, universe_name = settings.target_column, settings.universe_column
    _same_crs(
        target_name,
        geometry_dtype(target_schema, target_name),
        universe_name,
        geometry_dtype(universe_schema, universe_name),
    )
    renames = universe_renames(target_schema, universe_schema)
    universe_geometry = pl.col(renames.get(universe_name, universe_name))

    rows = target.with_row_index(TARGET_ROW).with_columns(_bounds_columns(geo, pl.col(target_name), _TARGET_BOUNDS))
    areas = universe.with_columns(_bounds_columns(geo, pl.col(universe_name), _UNIVERSE_BOUNDS)).rename(renames)
    t_xmin, t_ymin, t_xmax, t_ymax = (pl.col(name) for name in _TARGET_BOUNDS)
    u_xmin, u_ymin, u_xmax, u_ymax = (pl.col(name) for name in _UNIVERSE_BOUNDS)
    pairs = rows.join_where(areas, t_xmin <= u_xmax, t_xmax >= u_xmin, t_ymin <= u_ymax, t_ymax >= u_ymin).filter(
        _related(geo, pl.col(target_name), universe_geometry, settings.relation)
    )
    matched = pairs.drop(TARGET_ROW, *_TARGET_BOUNDS, *_UNIVERSE_BOUNDS)
    unmatched = rows.join(pairs.select(TARGET_ROW).unique(), on=TARGET_ROW, how="anti").drop(
        TARGET_ROW, *_TARGET_BOUNDS
    )
    return matched, unmatched


def geo_find_nearest_frame(
    target: pl.LazyFrame,
    universe: pl.LazyFrame,
    settings: GeoFindNearestInput,
    target_schema: pl.Schema | None = None,
    universe_schema: pl.Schema | None = None,
) -> pl.LazyFrame:
    """Every row of *target* with its nearest rows of *universe*, their distance and their rank.

    Every target row is measured against every universe row, so the work grows with the product of the two inputs.

    Raises:
        ValueError: An input already has a column with the name of the distance or the rank column.
    """
    settings.check()
    geo = _geopolars()
    target_schema = target.collect_schema() if target_schema is None else target_schema
    universe_schema = universe.collect_schema() if universe_schema is None else universe_schema
    target_name, universe_name = settings.target_column, settings.universe_column
    target_dtype = geometry_dtype(target_schema, target_name)
    universe_dtype = geometry_dtype(universe_schema, universe_name)
    _same_crs(target_name, target_dtype, universe_name, universe_dtype)
    renames = universe_renames(target_schema, universe_schema)
    distance_name, rank_name = settings.distance_column_name, settings.rank_column_name
    taken = set(target_schema.names()) | {renames.get(name, name) for name in universe_schema.names()}
    for name in (distance_name, rank_name):
        if name in taken:
            raise ValueError(TAKEN_NAME.format(name))

    distance = _distance(
        geo, pl.col(target_name), target_dtype, pl.col(renames.get(universe_name, universe_name)), universe_dtype
    )
    pairs = (
        target.with_row_index(TARGET_ROW)
        .join(universe.rename(renames), how="cross")
        .with_columns(distance.alias(distance_name))
    )
    in_reach = pl.col(distance_name).is_not_null() & pl.col(distance_name).is_not_nan()
    if settings.max_distance is not None:
        in_reach = in_reach & (pl.col(distance_name) <= settings.max_distance)
    rank = pl.col(distance_name).rank("ordinal").over(TARGET_ROW).cast(pl.Int64)
    return (
        pairs.filter(in_reach)
        .with_columns(rank.alias(rank_name))
        .filter(pl.col(rank_name) <= settings.number_of_matches)
        .drop(TARGET_ROW)
    )
