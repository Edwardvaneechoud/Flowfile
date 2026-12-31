"""The one definition of what the spatial nodes compute, as lazy GeoPolars plans.

Every function takes lazy frames and their schemas and returns lazy frames: nothing is collected, so the plan runs
where the node's backend runs it. GeoPolars is imported on first use, since it is the optional extra ``flowfile[geo]``.

Every measuring node has a unit. Metres, kilometres, miles and feet are measured over the ground, on the WGS 84
ellipsoid and without heights, whatever coordinate system the column is in. ``"crs"``, coordinate system units, is
measured flat in the column's own coordinates.

What has to be measured flat first, a buffer and the nearest points of two shapes, goes through ``MERCATOR``: it
stretches the ground by one factor in every direction, which only depends on the latitude. Shapes that cross the
180 degree meridian or reach a pole are not handled; a buffer there stops the run.
"""

import json
import math
from types import ModuleType

import polars as pl

from flowfile_core.schemas.transform_schema import (
    METRES_PER_UNIT,
    GeoBufferInput,
    GeoBuildShapesInput,
    GeoCreatePointsInput,
    GeoDistanceInput,
    GeoFindNearestInput,
    GeoGeneralizeInput,
    GeoMakeGridInput,
    GeoSpatialInfoInput,
    GeoSpatialMatchInput,
    GeoSpatialProcessInput,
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
_LINE = "geoarrow.linestring"
_MULTILINE = "geoarrow.multilinestring"
_POLYGON = "geoarrow.polygon"
_MULTIPOLYGON = "geoarrow.multipolygon"
_MULTI = (_MULTIPOINT, _MULTILINE, _MULTIPOLYGON)
_COMPUTED = (_POINT, _LINE, _POLYGON, *_MULTI)
_BOUNDS = ("xmin", "ymin", "xmax", "ymax")
MAX_GRID_CELLS = 1_000_000
"""How many cells Make grid makes at most in one run, so a size typed wrong does not fill the memory."""
GRID_LIMIT = "Make grid would make {} cells, more than {}: choose a larger cell size"
MAX_GRID_CORNERS = 50_000_000
"""How many corner points a grid per shape copies at most: every cell carries the row of its shape, some 56 bytes a
corner."""
GRID_CORNER_LIMIT = (
    "Make grid would copy {} corner points into its cells, more than {}: choose a larger cell size, "
    "or use Generalize on the shapes first"
)
MAP_EDGE = 20037508.34
"""Where ``MERCATOR`` ends to the east and, below 0, to the west. A corner past it would come back on the other side."""
POLE_SHARE = 0.2
"""How far towards a pole a buffer may reach. Up to there it is within 2% of the distance; at half the way the map
draws it 10% too small, and on the pole as nothing."""
METRES_PER_DEGREE = 111_000
OFF_THE_MAP = (
    "Buffer cannot draw the zones of {} rows: they cross the 180 degree meridian or come too close to a pole. Leave "
    "those rows out, or move the column to a local coordinate system and use coordinate system units"
)
BOX_STEPS = 32
"""In how many pieces each side of a box is moved to another coordinate system, where a straight line can be bent."""
CROSSED = "Spatial process cannot combine the shapes of {} rows: a polygon that crosses itself has no clear area"
GRID_COLUMN, GRID_ROW = "__ff_grid_column", "__ff_grid_row"
_GRID_EDGES = ("__ff_grid_left", "__ff_grid_bottom", "__ff_grid_right", "__ff_grid_top")
_GRID_SIDE = "__ff_grid_side"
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


def _middle_latitude(geo: ModuleType, ground: pl.Expr) -> pl.Expr:
    """The latitude halfway up a geometry in longitude and latitude, in radians."""
    box = geo.bounds(ground).ext.storage()
    return ((box.struct.field("ymin") + box.struct.field("ymax")) / 2).radians()


def _stretch(latitude: pl.Expr) -> pl.Expr:
    """How many times larger ``MERCATOR`` draws the ground at a *latitude* in radians."""
    return (1 - ECCENTRICITY_SQUARED * latitude.sin() ** 2).sqrt() / latitude.cos()


def _zone(geo: ModuleType, ground: pl.Expr, metres: float) -> pl.Expr:
    """A polygon in ``MERCATOR``, *metres* around a geometry of one part in longitude and latitude."""
    latitude = _middle_latitude(geo, ground)
    radius = metres * _stretch(latitude)
    northward = radius**2 * latitude.sin() / (2 * EARTH_RADIUS)
    drawn = geo.buffer(
        geo.to_crs(ground, MERCATOR),
        radius,
        quadrant_segments=QUADRANT_SEGMENTS,
        promote_to_multi="never" if metres > 0 else "auto",
    )
    return geo.translate(drawn, (pl.lit(0.0), northward))


def _off_the_map(geo: ModuleType, ground: pl.Expr, zones: pl.Expr, dtype: pl.DataType, metres: float) -> pl.Expr:
    """Whether the *zones* in ``MERCATOR`` around shapes in longitude and latitude cannot be right.

    Past the 180 degree meridian the corners of a zone come back on the other side. In longitude and latitude it then
    spans the globe; in a projected coordinate system it closes again, unless the shape itself was torn apart there.
    """
    shape = geo.bounds(ground).ext.storage().struct
    to_pole = 90 - pl.max_horizontal(shape.field("ymin").abs(), shape.field("ymax").abs())
    near_pole = abs(metres) > POLE_SHARE * METRES_PER_DEGREE * to_pole
    if pl.select(geo.is_geographic(pl.lit(None, dtype=dtype))).item():
        zone = geo.bounds(zones).ext.storage().struct
        across = (zone.field("xmin") < -MAP_EDGE) | (zone.field("xmax") > MAP_EDGE)
    else:
        across = shape.field("xmax") - shape.field("xmin") > 180
    return (~geo.is_empty(ground) & (near_pole | across)).fill_null(False)


def _buffer_on_the_ground(
    geo: ModuleType, lf: pl.LazyFrame, name: str, dtype: pl.DataType, metres: float, output: str
) -> pl.LazyFrame:
    """*lf* with a polygon *metres* around geometry column *name* as *output*, in that column's coordinate system.

    It is drawn in ``MERCATOR`` with the distance stretched as the map is at the middle latitude of each shape, and
    moved north or south by what a circle's centre shifts there. Against an independent Vincenty formula, every
    corner around a point is within 0.05% of the distance up to 100 km and latitude 65. A shape that itself spans
    much latitude is less exact, since one stretch serves all of it: at latitude 52 the zone around one 100 km tall
    is 1% too narrow at the one end and too wide at the other, and 3% around one 300 km tall. Around a country 8
    degrees tall at latitude 47 that is 8%.

    A geometry of several parts gets a zone per part, each at its own latitude, and those that overlap are merged:
    buffering by 0 does that. Zones that shrink cannot overlap.

    Where ``_off_the_map`` says a zone would be wrong, the run stops.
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
    zone = pl.col(TARGET_SHAPE)
    refused = _off_the_map(geo, ground, zone, dtype, metres).sum()
    stop = pl.when(refused > 0).then(pl.format(OFF_THE_MAP, refused)).cast(pl.Int64)
    buffered = pl.when(stop.is_null() & ~geo.is_empty(zone)).then(geo.to_crs(zone, crs_of(dtype)))
    return lf.with_columns(zones.alias(TARGET_SHAPE)).with_columns(buffered.alias(output)).drop(TARGET_SHAPE)


def geo_buffer_frame(lf: pl.LazyFrame, settings: GeoBufferInput, schema: pl.Schema | None = None) -> pl.LazyFrame:
    """*lf* with a polygon around every geometry of the column *settings* names, in that column's coordinate system.

    A distance in metres, kilometres, miles or feet is measured over the ground. One in coordinate system units is
    in the column's own, degrees for longitude and latitude, or in those of ``calculation_crs``. A shape that a
    negative distance shrinks away gives null. Over the ground, a zone that crosses the 180 degree meridian or comes
    too close to a pole stops the run.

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
        return _buffer_on_the_ground(geo, lf, name, dtype, settings.distance * metres, settings.output_column_name)
    if measure_in is None or measure_in == crs:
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


def _scaled(geo: ModuleType, shape: pl.Expr, kind: str, factor: pl.Expr) -> pl.Expr:
    """A line, polygon or multipolygon in ``MERCATOR`` with every coordinate times a *factor* per row."""

    def coordinates(axis: str) -> pl.Expr:
        numbers = pl.element().struct.field(axis)
        for _ in range({_LINE: 0, _POLYGON: 1, _MULTIPOLYGON: 2}[kind]):
            numbers = pl.element().list.eval(numbers)
        return shape.ext.storage().list.eval(numbers) * factor

    build = {
        _LINE: geo.line_string,
        _POLYGON: geo.polygons_from_nested_coordinates,
        _MULTIPOLYGON: geo.multi_polygons_from_nested_coordinates,
    }[kind]
    return build(coordinates("x"), coordinates("y"), crs=MERCATOR)


def _generalized_part(geo: ModuleType, ground: pl.Expr, kind: str, metres: float, keep_small_parts: bool) -> pl.Expr:
    """A line, polygon or multipolygon in longitude and latitude with fewer points, in ``MERCATOR``.

    GeoPolars takes one distance for a whole column. So each shape is first shrunk by what the map stretches it at its
    middle latitude, which makes a metre on the map one over the ground, and enlarged again afterwards.
    """
    stretch = _stretch(_middle_latitude(geo, ground))
    small = _scaled(geo, geo.to_crs(ground, MERCATOR), kind, 1 / stretch)
    return _scaled(geo, geo.simplify(small, metres, preserve_topology=keep_small_parts), kind, stretch)


def _as_multipolygon(geo: ModuleType, polygon: pl.Expr) -> pl.Expr:
    return geo.multi_polygons_from_polygons(pl.concat_list([polygon]))


def geo_generalize_frame(
    lf: pl.LazyFrame, settings: GeoGeneralizeInput, schema: pl.Schema | None = None
) -> pl.LazyFrame:
    """*lf* with the lines or polygons of one column drawn with fewer points, in that column's coordinate system.

    The distance is measured over the ground at the middle latitude of each part, or flat in the coordinate system's
    own units. Points come back as they are. A polygon can fall apart when it loses points, so polygons give
    multipolygons, unless small parts are kept, which also keeps every polygon whole. A shape that disappears gives
    null.

    Raises:
        ValueError: The distance is in a unit of length and the geometry names no coordinate system.
    """
    settings.check()
    geo = _geopolars()
    schema = lf.collect_schema() if schema is None else schema
    name, dtype = settings.geometry_column, geometry_dtype(schema, settings.geometry_column)
    kind, metres, keep = dtype.ext_name(), METRES_PER_UNIT.get(settings.unit), settings.keep_small_parts
    if kind in (_POINT, _MULTIPOINT):
        return lf.with_columns(pl.col(name).alias(settings.output_column_name))
    can_split = kind == _POLYGON and not keep
    if metres is None:
        flat = geo.force_2d(pl.col(name))
        shape = _as_multipolygon(geo, flat) if can_split else flat
        drawn = geo.simplify(shape, settings.distance, preserve_topology=keep)
    else:
        size, ground = settings.distance * metres, _on_the_ground(geo, name, dtype)
        if can_split:
            drawn = _generalized_part(geo, _as_multipolygon(geo, ground), _MULTIPOLYGON, size, keep)
        elif kind == _MULTILINE:
            parts = geo.parts(ground).list.eval(_generalized_part(geo, pl.element(), _LINE, size, keep))
            drawn = geo.multi_line_string_from_line_strings(parts)
        elif kind == _MULTIPOLYGON:
            part = _generalized_part(geo, _as_multipolygon(geo, pl.element()), _MULTIPOLYGON, size, keep)
            drawn = geo.multi_polygons_from_polygons(geo.parts(ground).list.eval(geo.parts(part).explode()))
        else:
            drawn = _generalized_part(geo, ground, kind, size, keep)
        drawn = geo.to_crs(drawn, crs_of(dtype))
    return lf.with_columns(pl.when(~geo.is_empty(drawn)).then(drawn).alias(settings.output_column_name))


def _polygons_only(node: str, name: str, dtype: pl.DataType) -> None:
    """Raise ``ValueError`` unless geometry column *name* holds polygons."""
    if dtype.ext_name() not in (_POLYGON, _MULTIPOLYGON):
        kind = dtype.ext_name().removeprefix("geoarrow.")
        raise ValueError(f'{node} works on polygons, and "{name}" holds {kind} geometries')


def _combined(geo: ModuleType, shapes: list[tuple[pl.Expr, pl.DataType]]) -> pl.Expr:
    """The area any of the polygons covers: their parts in one multipolygon, which buffering by 0 merges.

    One null shape gives null."""
    parts = [
        geo.parts(shape) if dtype.ext_name() == _MULTIPOLYGON else pl.concat_list([shape]) for shape, dtype in shapes
    ]
    return geo.buffer(geo.multi_polygons_from_polygons(pl.concat_list(parts)), 0, promote_to_multi="always")


def _stop_on_crossed(geo: ModuleType, shape: pl.Expr, sources: list[pl.Expr]) -> pl.Expr:
    """*shape*, unless one of its *sources* crosses itself: merging would drop a part of it without a word."""
    crossed = pl.any_horizontal((~geo.is_valid_ogc(source)).fill_null(False) for source in sources).sum()
    stop = pl.format(CROSSED, crossed)
    return pl.when(pl.when(crossed > 0).then(stop).cast(pl.Int64).is_null()).then(shape)


def geo_spatial_process_frame(
    lf: pl.LazyFrame, settings: GeoSpatialProcessInput, schema: pl.Schema | None = None
) -> pl.LazyFrame:
    """*lf* with a multipolygon per row, made of the polygons in the two columns *settings* names.

    Heights are left out. A missing shape counts as no area, so combining it with a polygon gives that polygon. Nothing
    left gives null. A polygon that crosses itself stops the run: which area it means is not for this node to guess.

    Raises:
        ValueError: A column holds no polygons, or the two are in different coordinate systems.
    """
    settings.check()
    geo = _geopolars()
    schema = lf.collect_schema() if schema is None else schema
    names = settings.first_column, settings.second_column
    first_dtype, second_dtype = (geometry_dtype(schema, name) for name in names)
    for name, dtype in zip(names, (first_dtype, second_dtype), strict=True):
        _polygons_only("Spatial process", name, dtype)
    _same_crs(names[0], first_dtype, names[1], second_dtype)
    first, second = (geo.force_2d(pl.col(name)) for name in names)

    whole = {
        name: shape if dtype.ext_name() == _MULTIPOLYGON else _as_multipolygon(geo, shape)
        for name, shape, dtype in (("first", first, first_dtype), ("second", second, second_dtype))
    }
    if settings.action == "combine":
        shape = _combined(geo, [(first, first_dtype), (second, second_dtype)])
    elif settings.action == "intersection":
        shape = geo.intersection(first, second, promote_to_multi="always")
    elif settings.action == "inverse_intersection":
        both = geo.intersection(first, second, promote_to_multi="always")
        either = _combined(geo, [(first, first_dtype), (second, second_dtype)])
        shape = geo.difference(either, both, promote_to_multi="always")
    else:
        kept, cut = (first, second) if settings.action == "first_minus_second" else (second, first)
        shape = geo.difference(kept, cut, promote_to_multi="always")
    if settings.action not in ("intersection", "second_minus_first"):
        shape = pl.when(second.is_null()).then(whole["first"]).otherwise(shape)
    if settings.action not in ("intersection", "first_minus_second"):
        shape = pl.when(first.is_null()).then(whole["second"]).otherwise(shape)
    if settings.action in ("combine", "inverse_intersection"):
        shape = _stop_on_crossed(geo, shape, [first, second])
    return lf.with_columns(pl.when(~geo.is_empty(shape)).then(shape).alias(settings.output_column_name))


def geo_build_shapes_frame(
    lf: pl.LazyFrame, settings: GeoBuildShapesInput, schema: pl.Schema | None = None
) -> pl.LazyFrame:
    """One row per group of *lf*: the group columns and the polygon or line its points make.

    A row without a point adds nothing. A group with too few points for the shape gives null: two for a line, three
    that do not all lie on one line for a convex hull, and three for a polygon.

    Raises:
        ValueError: The point column holds other shapes, or a group or order column is not in the input.
    """
    settings.check()
    geo = _geopolars()
    schema = lf.collect_schema() if schema is None else schema
    name, dtype = settings.point_column, geometry_dtype(schema, settings.point_column)
    if dtype.ext_name() != _POINT:
        kind = dtype.ext_name().removeprefix("geoarrow.")
        raise ValueError(f'Build shapes works on points, and "{name}" holds {kind} geometries')
    ordered = settings.shape != "convex_hull"
    for column in [*settings.group_columns, *([settings.order_column] if ordered else [])]:
        if column not in schema:
            raise ValueError(f'The column "{column}" is not in the input')

    point = geo.force_2d(pl.col(name))
    placed = geo.x(point).is_finite() & geo.y(point).is_finite()
    corners = point.filter(placed)
    if ordered:
        order = pl.col(settings.order_column).filter(placed)
        corners = corners.sort_by(order, nulls_last=True, maintain_order=True)
    output = settings.output_column_name
    keys = list(dict.fromkeys(settings.group_columns)) or [TARGET_ROW]
    rows = lf if settings.group_columns else lf.with_columns(pl.lit(0).alias(TARGET_ROW))
    built = rows.group_by(keys).agg(corners.alias(output))
    if not ordered:
        shape = geo.convex_hull(geo.multi_point_from_points(output))
        shape = pl.when(~geo.is_empty(shape)).then(shape)
    else:
        line = geo.line_string_from_vertices(output)
        if settings.shape == "line":
            shape = pl.when(pl.col(output).list.len() >= 2).then(line)
        else:
            ring = geo.close_rings(line)
            polygon = geo.polygons_from_rings_in_single_column(pl.concat_list([ring]))
            shape = pl.when(geo.count_coordinates(ring) >= 4).then(polygon)
    built = built.with_columns(shape.alias(output))
    return built if settings.group_columns else built.drop(TARGET_ROW)


def _with_grid_edges(
    geo: ModuleType, lf: pl.LazyFrame, name: str, dtype: pl.DataType, metres: float | None
) -> pl.LazyFrame:
    """*lf* with the edges of the box around geometry column *name*, in the coordinates its grid is laid in.

    An empty shape has none. A straight side in a projected coordinate system is bent in ``MERCATOR``, so its box is
    moved there in pieces: the grid then covers the whole shape and not only its corners. Rows without a box are left
    out before that, because the projection can read the infinite edges behind a null and stops on them.
    """

    def edges(box: pl.Expr) -> list[pl.Expr]:
        return [box.struct.field(bound).alias(edge) for bound, edge in zip(_BOUNDS, _GRID_EDGES, strict=True)]

    own = pl.col(name) if metres is None else _on_the_ground(geo, name, dtype, crs_of(dtype))
    own = pl.when(~geo.is_empty(own)).then(own)
    if metres is None:
        return lf.with_columns(edges(geo.bounds(own).ext.storage()))
    if pl.select(geo.is_geographic(pl.lit(None, dtype=dtype))).item():
        return lf.with_columns(edges(geo.bounds(geo.to_crs(own, MERCATOR)).ext.storage()))
    left, bottom, right, top = (pl.col(edge) for edge in _GRID_EDGES)
    steps = [step / BOX_STEPS for step in range(BOX_STEPS + 1)]
    xs, ys = [left + (right - left) * step for step in steps], [bottom + (top - bottom) * step for step in steps]
    around = geo.line_string(
        pl.concat_list([*xs, *xs, *([left] * len(ys)), *([right] * len(ys))]),
        pl.concat_list([*([bottom] * len(xs)), *([top] * len(xs)), *ys, *ys]),
        crs=crs_of(dtype),
    )
    moved = geo.bounds(geo.to_crs(around, MERCATOR)).ext.storage()
    has_place = pl.all_horizontal(pl.col(edge).is_finite() for edge in _GRID_EDGES)
    boxed = lf.with_columns(edges(geo.bounds(own).ext.storage())).filter(has_place)
    return boxed.with_columns(moved.alias(_GRID_SIDE)).with_columns(edges(pl.col(_GRID_SIDE)))


def geo_make_grid_frame(lf: pl.LazyFrame, settings: GeoMakeGridInput, schema: pl.Schema | None = None) -> pl.LazyFrame:
    """A row per cell of a grid over the shapes of *lf*: one grid over all of them, or one per shape.

    Cells are squares as large over the ground as asked for at the middle latitude of what the grid covers, and are
    named by their column and row, counted from the north-west corner: ``Grid1_1``. One grid for all covers the whole
    rectangle around the shapes. A grid per shape only keeps the cells that cover a part of it. An empty shape and a
    point without a place get no cells. A grid ends at the 180 degree meridian, where its last cells are narrower.

    Raises:
        ValueError: The size is in a unit of length and the geometry names no coordinate system, or cells are to be
            clipped to a geometry that is no polygon.
    """
    settings.check()
    geo = _geopolars()
    schema = lf.collect_schema() if schema is None else schema
    name, dtype = settings.geometry_column, geometry_dtype(schema, settings.geometry_column)
    is_area = dtype.ext_name() in (_POLYGON, _MULTIPOLYGON)
    if settings.clip:
        _polygons_only("Clipping a grid", name, dtype)
    crs, metres = crs_of(dtype), METRES_PER_UNIT.get(settings.unit)
    system = crs if metres is None else MERCATOR
    drawn = pl.col(name) if metres is None else _on_the_ground(geo, name, dtype, MERCATOR)

    left, bottom, right, top = (pl.col(edge) for edge in _GRID_EDGES)
    grids = _with_grid_edges(geo, lf, name, dtype, metres)
    has_place = pl.all_horizontal(pl.col(edge).is_finite() for edge in _GRID_EDGES)
    grids = grids.filter(has_place)
    if not settings.per_shape:
        grids = grids.select(pl.min(*_GRID_EDGES[:2]), pl.max(*_GRID_EDGES[2:])).filter(has_place)
    if metres is None:
        side = pl.lit(settings.cell_size)
    else:
        corner = (geo.y(geo.to_crs(geo.point(left, edge, crs=MERCATOR), DEGREES)) for edge in (bottom, top))
        side = settings.cell_size * metres * _stretch((sum(corner) / 2).radians())
    grids = grids.with_columns(side.alias(_GRID_SIDE))

    across, up = (
        ((high - low) / pl.col(_GRID_SIDE) - 1e-9).ceil().clip(lower_bound=1)
        for low, high in ((left, right), (bottom, top))
    )
    cells = (across * up).sum()
    refused = pl.format(GRID_LIMIT, cells.clip(upper_bound=9e18).cast(pl.Int64), pl.lit(MAX_GRID_CELLS))
    refusal = pl.when(cells > MAX_GRID_CELLS).then(refused)
    if settings.per_shape:
        corners = (across * up * geo.count_coordinates(name)).sum()
        copied = pl.format(GRID_CORNER_LIMIT, corners.clip(upper_bound=9e18).cast(pl.Int64), pl.lit(MAX_GRID_CORNERS))
        refusal = refusal.when(corners > MAX_GRID_CORNERS).then(copied)
    is_fine = refusal.cast(pl.Int64).is_null()
    grids = (
        grids.with_columns(
            pl.int_ranges(0, pl.when(is_fine).then(across).cast(pl.Int64)).alias(GRID_COLUMN),
            pl.when(is_fine).then(up).cast(pl.Int64).alias(GRID_ROW),
        )
        .explode(GRID_COLUMN)
        .with_columns(pl.int_ranges(0, pl.col(GRID_ROW)).alias(GRID_ROW))
        .explode(GRID_ROW)
    )

    def edges(start: pl.Expr, index: str, sign: int, steps: tuple[int, ...]) -> pl.Expr:
        return pl.concat_list([start + sign * (pl.col(index) + step) * pl.col(_GRID_SIDE) for step in steps])

    x, y = edges(left, GRID_COLUMN, 1, (0, 1, 1, 0, 0)), edges(top, GRID_ROW, -1, (1, 1, 0, 0, 1))
    if metres is not None:
        x = x.list.eval(pl.element().clip(-MAP_EDGE, MAP_EDGE))
    cell = geo.polygons_from_coordinates(x, y, crs=system)
    output, cell_name = settings.output_column_name, settings.name_column_name
    if settings.per_shape and not is_area:
        # in the grid's own coordinates, where a point on the first corner is exactly on it
        grids = grids.with_columns(cell.alias(UNIVERSE_SHAPE)).filter(
            _related(geo, pl.col(UNIVERSE_SHAPE), drawn, "intersects")
        )
    grids = grids.with_columns((cell if system == crs else geo.to_crs(cell, crs)).alias(UNIVERSE_SHAPE))
    result = pl.col(UNIVERSE_SHAPE)
    if settings.per_shape and is_area:
        shared = geo.intersection(result, geo.force_2d(pl.col(name)), promote_to_multi="always")
        grids = grids.with_columns(shared.alias(TARGET_SHAPE)).filter(~geo.is_empty(TARGET_SHAPE))
        result = pl.col(TARGET_SHAPE) if settings.clip else result
    label = pl.format("Grid{}_{}", pl.col(GRID_COLUMN) + 1, pl.col(GRID_ROW) + 1)
    grids = grids.with_columns(label.alias(cell_name), result.alias(output))
    if not settings.per_shape:
        return grids.select(cell_name, output)
    helpers = {*_GRID_EDGES, _GRID_SIDE, GRID_COLUMN, GRID_ROW, UNIVERSE_SHAPE}
    return grids.drop(*helpers, *([TARGET_SHAPE] if is_area else []))
