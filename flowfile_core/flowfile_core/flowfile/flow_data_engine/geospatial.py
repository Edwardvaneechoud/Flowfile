"""The one definition of what the spatial nodes compute, as lazy GeoPolars plans.

Every function takes lazy frames and their schemas and returns lazy frames: nothing is collected, so the plan runs
where the node's backend runs it. GeoPolars is imported on first use, since it is the optional extra ``flowfile[geo]``.

Every measuring node has a unit. Metres, kilometres, miles and feet are measured over the ground, on the WGS 84
ellipsoid and without heights, whatever coordinate system the column is in. ``"crs"``, coordinate system units, is
measured flat in the column's own coordinates.

What has to be measured flat first, a buffer and the nearest points of two shapes, goes through ``MERCATOR``: it
stretches the ground by one factor in every direction, which only depends on the latitude. Shapes that cross the
180 degree meridian or reach a pole are not handled.
"""

import json
import math
from types import ModuleType

import polars as pl

from flowfile_core.schemas.transform_schema import (
    METRES_PER_UNIT,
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

MATCH_OUTPUTS = ("matched", "unmatched")
"""The two outputs of Spatial match and Find nearest, in handle order."""
RIGHT_SUFFIX = "_right"
TAKEN_NAME = 'Find nearest cannot add the column "{}", an input already has one: give it another name'
DISJOINT = "^FF.FF"
DEGREES = "EPSG:4326"
MERCATOR = "EPSG:3395"
"""World Mercator, on the ellipsoid. EPSG:3857 is on a sphere, so it is up to 0.7% off between north and east."""
EARTH_RADIUS = 6378137.0
ECCENTRICITY_SQUARED = 0.00669437999014
QUADRANT_SEGMENTS = 25
CIRCLE_CORRECTION = math.sqrt(math.pi / (2 * QUADRANT_SEGMENTS) / math.sin(math.pi / (2 * QUADRANT_SEGMENTS)))
"""What the radius of a buffer's many-sided circle is multiplied by, so it has the area of the circle it stands for."""
RELATION_PATTERNS: dict[SpatialRelation, str] = {
    "within": "^[^F].F..F",
    "contains": "^[^F].{5}FF",
    "touches": "^F(?:[^F]|..[^F]|...[^F])",
}
"""A regular expression over the nine cells of a DE-9IM matrix (``geo.relate``) per relation; ``intersects`` is the
negation of ``DISJOINT``."""

_POINT = "geoarrow.point"
_MULTIPOINT = "geoarrow.multipoint"
_POLYGON = "geoarrow.polygon"
_MULTIPOLYGON = "geoarrow.multipolygon"
_MULTI = (_MULTIPOINT, "geoarrow.multilinestring", _MULTIPOLYGON)
_COMPUTED = (_POINT, "geoarrow.linestring", _POLYGON, *_MULTI)
_BOUNDS = ("xmin", "ymin", "xmax", "ymax")
TARGET_ROW = "__ff_target_row"
TARGET_SHAPE = "__ff_target_shape"
UNIVERSE_SHAPE = "__ff_universe_shape"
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


def _on_the_ground(geo: ModuleType, name: str, dtype: pl.DataType, crs: str = DEGREES) -> pl.Expr:
    """Geometry column *name* without heights in *crs*, longitude and latitude unless another is asked for.

    A point whose coordinates are not both finite numbers lies nowhere: it becomes null, since ``geo.to_crs`` stops
    on it.

    Raises:
        ValueError: The column names no coordinate system, so nothing says where on the ground it lies.
    """
    own = crs_of(dtype)
    if own is None:
        raise ValueError(
            f'"{name}" names no coordinate system: set one in Create points, or choose coordinate system units'
        )
    flat = geo.force_2d(pl.col(name))
    if dtype.ext_name() == _POINT:
        flat = pl.when(geo.x(flat).is_finite() & geo.y(flat).is_finite()).then(flat)
    return flat if own == crs else geo.to_crs(flat, crs)


def _refuse_degrees(geo: ModuleType, name: str, dtype: pl.DataType) -> None:
    """Raise ``ValueError`` when *name* is in longitude and latitude, whose own unit measures no length."""
    if pl.select(geo.is_geographic(pl.lit(None, dtype=dtype))).item():
        raise ValueError(
            f'"{name}" is in longitude and latitude, which has no unit of length: '
            "choose metres, kilometres, miles or feet"
        )


def _to_measure(geo: ModuleType, name: str, dtype: pl.DataType, points: bool, metres: float | None) -> pl.Expr:
    """Geometry column *name* in the coordinate system ``_distance`` measures it in, moved there once per row."""
    if metres is None:
        _refuse_degrees(geo, name, dtype)
        return pl.col(name)
    return _on_the_ground(geo, name, dtype, DEGREES if points else MERCATOR)


def _distance(geo: ModuleType, start: pl.Expr, end: pl.Expr, points: bool, metres: float | None) -> pl.Expr:
    """The distance between two geometries that ``_to_measure`` made ready, in a unit of so many *metres*.

    Two points are measured directly, any other pair along the shortest line between the two. That line is found in
    ``MERCATOR`` and measured on the ellipsoid: against an independent Vincenty formula it is within 0.02% up to
    125 km and latitude 65. Further away the map picks another point than the nearest one, and the distance comes out
    too long: at latitude 52 by 0.5% at 1,000 km, 2% at 2,000 km and 13% at 3,750 km. An edge between two far corners
    is taken as straight on that map, not in degrees, which is up to 0.5% for one of 150 km. Without *metres*
    everything is flat. An empty shape gives null.
    """
    if points:
        if metres is None:
            return geo.distance(start, end, distance_method="planar", include_z=False)
        return geo.distance(start, end) / metres
    line = geo.shortest_line_between(start, end)
    if metres is None:
        length = geo.length(line, distance_method="planar")
    else:
        length = geo.length(geo.to_crs(line, DEGREES)) / metres
    return pl.when(~geo.is_empty(line)).then(length)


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


def _zone(geo: ModuleType, ground: pl.Expr, metres: float) -> pl.Expr:
    """A polygon in ``MERCATOR``, *metres* around a geometry of one part in longitude and latitude."""
    box = geo.bounds(ground).ext.storage()
    latitude = ((box.struct.field("ymin") + box.struct.field("ymax")) / 2).radians()
    radius = metres * (1 - ECCENTRICITY_SQUARED * latitude.sin() ** 2).sqrt() / latitude.cos()
    northward = radius**2 * latitude.sin() / (2 * EARTH_RADIUS)
    drawn = geo.buffer(
        geo.to_crs(ground, MERCATOR),
        radius,
        quadrant_segments=QUADRANT_SEGMENTS,
        promote_to_multi="never" if metres > 0 else "auto",
    )
    return geo.translate(drawn, (pl.lit(0.0), northward))


def _buffer_on_the_ground(geo: ModuleType, name: str, dtype: pl.DataType, metres: float) -> pl.Expr:
    """A polygon *metres* around geometry column *name*, in that column's coordinate system.

    It is drawn in ``MERCATOR`` with the distance stretched as the map is at the middle latitude of each shape, and
    moved north or south by what a circle's centre shifts there. Against an independent Vincenty formula, every
    corner around a point is within 0.05% of the distance up to 100 km and latitude 65. A shape that itself spans
    much latitude is less exact, since one stretch serves all of it: at latitude 52 the zone around one 100 km tall
    is 1% too narrow at the one end and too wide at the other, and 3% around one 300 km tall. Around a country 8
    degrees tall at latitude 47 that is 8%.

    A geometry of several parts gets a zone per part, each at its own latitude, and those that overlap are merged:
    buffering by 0 does that. Zones that shrink cannot overlap.
    """
    ground = _on_the_ground(geo, name, dtype)
    if dtype.ext_name() in (_POINT, _MULTIPOINT):
        metres = metres * CIRCLE_CORRECTION
    if dtype.ext_name() not in _MULTI:
        zones = _zone(geo, ground, metres)
    elif metres > 0:
        per_part = geo.parts(ground).list.eval(_zone(geo, pl.element(), metres))
        zones = geo.buffer(geo.multi_polygons_from_polygons(per_part), 0, promote_to_multi="always")
    else:
        per_part = geo.parts(ground).list.eval(geo.parts(_zone(geo, pl.element(), metres)).explode())
        zones = geo.multi_polygons_from_polygons(per_part)
    return geo.to_crs(zones, crs_of(dtype))


def geo_buffer_frame(lf: pl.LazyFrame, settings: GeoBufferInput, schema: pl.Schema | None = None) -> pl.LazyFrame:
    """*lf* with a polygon around every geometry of the column *settings* names, in that column's coordinate system.

    A distance in metres, kilometres, miles or feet is measured over the ground. One in coordinate system units is
    in the column's own, degrees for longitude and latitude, or in those of ``calculation_crs``. A shape that a
    negative distance shrinks away gives null.

    Raises:
        ValueError: The distance is in metres, kilometres, miles or feet, or in the units of another coordinate
            system, and the geometry names none.
    """
    settings.check()
    geo = _geopolars()
    schema = lf.collect_schema() if schema is None else schema
    name, dtype = settings.geometry_column, geometry_dtype(schema, settings.geometry_column)
    crs, measure_in = crs_of(dtype), settings.calculation_crs or None
    metres = METRES_PER_UNIT.get(settings.unit)
    if metres is not None:
        buffered = _buffer_on_the_ground(geo, name, dtype, settings.distance * metres)
    elif measure_in is None or measure_in == crs:
        buffered = geo.buffer(pl.col(name), settings.distance, quadrant_segments=QUADRANT_SEGMENTS)
    elif crs is None:
        raise ValueError(
            f'"{name}" names no coordinate system, so it cannot be moved to {measure_in}: '
            "leave the coordinate system to measure in empty, or declare the column's own first"
        )
    else:
        moved = geo.to_crs(pl.col(name), measure_in)
        buffered = geo.to_crs(geo.buffer(moved, settings.distance, quadrant_segments=QUADRANT_SEGMENTS), crs)
    return lf.with_columns(pl.when(~geo.is_empty(buffered)).then(buffered).alias(settings.output_column_name))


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


def _area_and_length(
    geo: ModuleType, name: str, dtype: pl.DataType, metres: float | None
) -> dict[SpatialMeasure, pl.Expr]:
    """Both measures of geometry column *name*: over the ground in a unit of so many *metres*, else flat."""
    if metres is None:
        _refuse_degrees(geo, name, dtype)
        outline = _outline(geo, pl.col(name), dtype)
        return {
            "area": geo.area(pl.col(name), distance_method="planar", allow_non_polygons=True),
            "length": geo.length(outline, distance_method="planar", include_z=False, allow_non_lines=True),
        }
    ground = _on_the_ground(geo, name, dtype)
    return {
        "area": geo.area(ground, allow_non_polygons=True) / metres**2,
        "length": geo.length(_outline(geo, ground, dtype), allow_non_lines=True) / metres,
    }


def geo_spatial_info_frame(
    lf: pl.LazyFrame, settings: GeoSpatialInfoInput, schema: pl.Schema | None = None
) -> pl.LazyFrame:
    """*lf* with the columns ``geo_spatial_info_columns`` names, measured on the geometry column of *settings*.

    A point has no area and no length; the length of a polygon is that of its outer ring, summed over its parts.
    A length is in the unit of *settings* and an area in that unit squared; the other measures have none.

    Raises:
        ValueError: An area or a length is asked for in a unit the geometry column cannot be measured in.
    """
    settings.check()
    geo = _geopolars()
    schema = lf.collect_schema() if schema is None else schema
    name = settings.geometry_column
    dtype = geometry_dtype(schema, name)
    geometry = pl.col(name)
    measured: dict[SpatialMeasure, pl.Expr] = {
        "centroid": geo.centroid(geometry),
        "bounding_box": geo.to_polygon(geo.bounds(geometry)),
        "point_count": geo.count_coordinates(geometry).cast(pl.Int64),
    }
    measures = list(dict.fromkeys(settings.measures))
    if "area" in measures or "length" in measures:
        measured |= _area_and_length(geo, name, dtype, METRES_PER_UNIT.get(settings.unit))
    columns = geo_spatial_info_columns(settings)
    return lf.with_columns(measured[measure].alias(column) for measure, column in zip(measures, columns, strict=True))


def geo_distance_frame(lf: pl.LazyFrame, settings: GeoDistanceInput, schema: pl.Schema | None = None) -> pl.LazyFrame:
    """*lf* with the distance between the two geometry columns of *settings*, row by row, in their unit.

    Raises:
        ValueError: The two columns are in different coordinate systems, or in one the unit cannot be measured in.
    """
    settings.check()
    geo = _geopolars()
    schema = lf.collect_schema() if schema is None else schema
    start, end = settings.from_column, settings.to_column
    start_dtype, end_dtype = geometry_dtype(schema, start), geometry_dtype(schema, end)
    _same_crs(start, start_dtype, end, end_dtype)
    points = start_dtype.ext_name() == end_dtype.ext_name() == _POINT
    metres = METRES_PER_UNIT.get(settings.unit)
    first = _to_measure(geo, start, start_dtype, points, metres)
    second = _to_measure(geo, end, end_dtype, points, metres)
    distance = _distance(geo, first, second, points, metres)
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


def geo_find_nearest_frames(
    target: pl.LazyFrame,
    universe: pl.LazyFrame,
    settings: GeoFindNearestInput,
    target_schema: pl.Schema | None = None,
    universe_schema: pl.Schema | None = None,
) -> tuple[pl.LazyFrame, pl.LazyFrame]:
    """Every row of *target* with its nearest rows of *universe*, their distance and their rank, and the rows of
    *target* with none: nothing in reach, or no geometry.

    Every target row is measured against every universe row, so the work grows with the product of the two inputs.

    Raises:
        ValueError: An input already has a column with the name of the distance or the rank column, or a geometry
            column cannot be measured in the unit.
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

    points = target_dtype.ext_name() == universe_dtype.ext_name() == _POINT
    metres = METRES_PER_UNIT.get(settings.unit)
    target_shape = _to_measure(geo, target_name, target_dtype, points, metres).alias(TARGET_SHAPE)
    universe_shape = _to_measure(geo, universe_name, universe_dtype, points, metres).alias(UNIVERSE_SHAPE)
    distance = _distance(geo, pl.col(TARGET_SHAPE), pl.col(UNIVERSE_SHAPE), points, metres)

    rows = target.with_row_index(TARGET_ROW)
    pairs = (
        rows.with_columns(target_shape)
        .join(universe.with_columns(universe_shape).rename(renames), how="cross")
        .with_columns(distance.alias(distance_name))
        .drop(TARGET_SHAPE, UNIVERSE_SHAPE)
    )
    in_reach = pl.col(distance_name).is_not_null() & pl.col(distance_name).is_not_nan()
    if settings.max_distance is not None:
        in_reach = in_reach & (pl.col(distance_name) <= settings.max_distance)
    near = pairs.filter(in_reach)
    rank = pl.col(distance_name).rank("ordinal").over(TARGET_ROW).cast(pl.Int64)
    matched = (
        near.with_columns(rank.alias(rank_name))
        .filter(pl.col(rank_name) <= settings.number_of_matches)
        .drop(TARGET_ROW)
    )
    unmatched = rows.join(near.select(TARGET_ROW).unique(), on=TARGET_ROW, how="anti").drop(TARGET_ROW)
    return matched, unmatched
