"""Code export for the spatial nodes: Polars code that computes what ``flow_data_engine.geospatial`` does, and the
FlowFrame calls that place the same nodes.

An exported Polars script runs without Flowfile, so what a node decides from its input's schema is decided again
when the script runs, by a small function the script defines. Each is the twin of a function in ``geospatial``;
``tests/flowfile/test_geospatial_export.py`` runs both and compares what they give.
"""

import json

from flowfile_core.flowfile.code_generator.base import ConverterMixinBase
from flowfile_core.flowfile.flow_data_engine.geospatial import (
    BOX_STEPS,
    CIRCLE_CORRECTION,
    CROSSED,
    DEGREES,
    DISJOINT,
    EARTH_RADIUS,
    ECCENTRICITY_SQUARED,
    GRID_COLUMN,
    GRID_CORNER_LIMIT,
    GRID_LIMIT,
    GRID_ROW,
    MAP_EDGE,
    MATCH_OUTPUTS,
    MAX_GRID_CELLS,
    MAX_GRID_CORNERS,
    MERCATOR,
    METRES_PER_DEGREE,
    OFF_THE_MAP,
    POLE_SHARE,
    QUADRANT_SEGMENTS,
    RELATION_PATTERNS,
    RIGHT_SUFFIX,
    TAKEN_NAME,
    TARGET_ROW,
    TARGET_SHAPE,
    UNIVERSE_SHAPE,
)
from flowfile_core.schemas import input_schema, transform_schema


def _literal(value) -> str:
    """A settings value as code: a string double-quoted, a list item by item, anything else by its repr."""
    if isinstance(value, str):
        return json.dumps(value, ensure_ascii=False)
    if isinstance(value, list):
        return "[" + ", ".join(_literal(item) for item in value) + "]"
    if isinstance(value, dict):
        return "{" + ", ".join(f"{_literal(key)}: {_literal(item)}" for key, item in value.items()) + "}"
    return repr(value)


GEO_IMPORT = "import geopolars as geo"

_CRS_HELPER = '''\
def _flowfile_crs(dtype):
    """The coordinate system a geometry dtype names, as text GeoPolars takes."""
    crs = json.loads(dtype.ext_metadata() or "{}").get("crs") or None
    return crs if crs is None or isinstance(crs, str) else json.dumps(crs)'''

_MOVED_HELPER = '''\
def _flowfile_moved(column, dtype, crs):
    """A geometry column without heights, in the coordinate system crs; a point that is not finite becomes null."""
    if _flowfile_crs(dtype) is None:
        raise ValueError(
            f'"{column}" names no coordinate system: set one in Create points, or choose coordinate system units'
        )
    flat = geo.force_2d(pl.col(column))
    if dtype.ext_name() == "geoarrow.point":
        flat = pl.when(geo.x(flat).is_finite() & geo.y(flat).is_finite()).then(flat)
    return flat if _flowfile_crs(dtype) == crs else geo.to_crs(flat, crs)'''

_REFUSE_DEGREES_HELPER = '''\
def _flowfile_refuse_degrees(column, dtype):
    """Stop when a column is in longitude and latitude, whose own unit measures no length."""
    if pl.select(geo.is_geographic(pl.lit(None, dtype=dtype))).item():
        raise ValueError(
            f'"{column}" is in longitude and latitude, which has no unit of length: '
            "choose metres, kilometres, miles or feet"
        )'''

_DISTANCE_EXPR_HELPERS = (
    _CRS_HELPER,
    _MOVED_HELPER,
    _REFUSE_DEGREES_HELPER,
    f'''\
def _flowfile_to_measure(column, dtype, points, metres):
    """A geometry column in the coordinate system _flowfile_geo_distance measures it in."""
    if metres is None:
        _flowfile_refuse_degrees(column, dtype)
        return pl.col(column)
    return _flowfile_moved(column, dtype, {_literal(DEGREES)} if points else {_literal(MERCATOR)})''',
    f'''\
def _flowfile_geo_distance(start, end, points, metres):
    """The distance between two points, or along the shortest line between two shapes.

    It is measured over the ground in a unit of so many metres, or flat in the coordinates' own when metres is None.
    """
    if points:
        if metres is None:
            return geo.distance(start, end, distance_method="planar", include_z=False)
        return geo.distance(start, end) / metres
    line = geo.shortest_line_between(start, end)
    if metres is None:
        length = geo.length(line, distance_method="planar")
    else:
        length = geo.length(geo.to_crs(line, {_literal(DEGREES)})) / metres
    return pl.when(~geo.is_empty(line)).then(length)''',
)

_DISTANCE_HELPER = '''\
def _flowfile_distance(frame, start, end, output, metres):
    """The distance between two geometry columns of the same row, as Flowfile's Distance node measures it."""
    schema = frame.collect_schema()
    points = schema[start].ext_name() == schema[end].ext_name() == "geoarrow.point"
    first = _flowfile_to_measure(start, schema[start], points, metres)
    second = _flowfile_to_measure(end, schema[end], points, metres)
    return frame.with_columns(_flowfile_geo_distance(first, second, points, metres).alias(output))'''

_MIDDLE_LATITUDE_HELPER = '''\
def _flowfile_middle_latitude(ground):
    """The latitude halfway up a geometry in longitude and latitude, in radians."""
    box = geo.bounds(ground).ext.storage()
    return ((box.struct.field("ymin") + box.struct.field("ymax")) / 2).radians()'''

_STRETCH_HELPER = f'''\
def _flowfile_stretch(latitude):
    """How many times larger Mercator draws the ground at a latitude in radians."""
    return (1 - {ECCENTRICITY_SQUARED!r} * latitude.sin() ** 2).sqrt() / latitude.cos()'''

_ZONE_HELPER = f'''\
def _flowfile_zone(ground, metres):
    """A polygon in Mercator, this many metres around a geometry of one part in longitude and latitude."""
    latitude = _flowfile_middle_latitude(ground)
    radius = metres * _flowfile_stretch(latitude)
    northward = radius**2 * latitude.sin() / (2 * {EARTH_RADIUS!r})
    drawn = geo.buffer(
        geo.to_crs(ground, {_literal(MERCATOR)}),
        radius,
        quadrant_segments={QUADRANT_SEGMENTS},
        promote_to_multi="never" if metres > 0 else "auto",
    )
    return geo.translate(drawn, (pl.lit(0.0), northward))'''

_OFF_THE_MAP_HELPER = f'''\
def _flowfile_off_the_map(ground, zones, dtype, metres):
    """Whether zones on the Mercator map cross the 180 degree meridian or come too close to a pole to be right."""
    shape = geo.bounds(ground).ext.storage().struct
    to_pole = 90 - pl.max_horizontal(shape.field("ymin").abs(), shape.field("ymax").abs())
    near_pole = abs(metres) > {POLE_SHARE} * {METRES_PER_DEGREE} * to_pole
    if pl.select(geo.is_geographic(pl.lit(None, dtype=dtype))).item():
        zone = geo.bounds(zones).ext.storage().struct
        across = (zone.field("xmin") < {-MAP_EDGE}) | (zone.field("xmax") > {MAP_EDGE})
    else:
        across = shape.field("xmax") - shape.field("xmin") > 180
    return (~geo.is_empty(ground) & (near_pole | across)).fill_null(False)'''

_BUFFER_HELPER = f'''\
def _flowfile_buffer(frame, column, metres, output):
    """A polygon this many metres over the ground around every geometry, as Flowfile's Buffer node draws it."""
    dtype = frame.collect_schema()[column]
    ground = _flowfile_moved(column, dtype, {_literal(DEGREES)})
    if dtype.ext_name() in ("geoarrow.point", "geoarrow.multipoint"):
        metres = metres * {CIRCLE_CORRECTION!r}
    if not dtype.ext_name().startswith("geoarrow.multi"):
        zones = _flowfile_zone(ground, metres)
    elif metres > 0:
        per_part = geo.parts(ground).list.eval(_flowfile_zone(pl.element(), metres))
        zones = geo.buffer(geo.multi_polygons_from_polygons(per_part), 0, promote_to_multi="always")
    else:
        per_part = geo.parts(ground).list.eval(geo.parts(_flowfile_zone(pl.element(), metres)).explode())
        zones = geo.multi_polygons_from_polygons(per_part)
    zone = pl.col("{TARGET_SHAPE}")
    refused = _flowfile_off_the_map(ground, zone, dtype, metres).sum()
    stop = pl.when(refused > 0).then(pl.format({_literal(OFF_THE_MAP)}, refused)).cast(pl.Int64)
    buffered = pl.when(stop.is_null() & ~geo.is_empty(zone)).then(geo.to_crs(zone, _flowfile_crs(dtype)))
    frame = frame.with_columns(zones.alias("{TARGET_SHAPE}"))
    return frame.with_columns(buffered.alias(output)).drop("{TARGET_SHAPE}")'''

_BUFFER_HELPERS = (
    _CRS_HELPER,
    _MOVED_HELPER,
    _MIDDLE_LATITUDE_HELPER,
    _STRETCH_HELPER,
    _ZONE_HELPER,
    _OFF_THE_MAP_HELPER,
    _BUFFER_HELPER,
)

_FLAT_BUFFER_HELPER = f'''\
def _flowfile_flat_buffer(frame, column, distance, measure_in, output):
    """A buffer in the units of the coordinates, or of measure_in, as Flowfile's Buffer node draws it."""
    crs = _flowfile_crs(frame.collect_schema()[column])
    if measure_in in (None, crs):
        buffered = geo.buffer(pl.col(column), distance, quadrant_segments={QUADRANT_SEGMENTS})
    else:
        moved = geo.to_crs(pl.col(column), measure_in)
        buffered = geo.to_crs(geo.buffer(moved, distance, quadrant_segments={QUADRANT_SEGMENTS}), crs)
    return frame.with_columns(pl.when(~geo.is_empty(buffered)).then(buffered).alias(output))'''

_SPATIAL_INFO_HELPER = f'''\
def _flowfile_spatial_info(frame, column, measures, metres):
    """The measures of Flowfile's Spatial info node, each as the column ``<column>_<measure>``."""
    dtype = frame.collect_schema()[column]
    geometry = pl.col(column)
    measured = {{
        "centroid": geo.centroid(geometry),
        "bounding_box": geo.to_polygon(geo.bounds(geometry)),
        "point_count": geo.count_coordinates(geometry).cast(pl.Int64),
    }}
    if "area" in measures or "length" in measures:
        if metres is None:
            _flowfile_refuse_degrees(column, dtype)
        shape = geometry if metres is None else _flowfile_moved(column, dtype, {_literal(DEGREES)})
        method, unit = ("planar", 1.0) if metres is None else ("auto", metres)
        outline = shape
        if dtype.ext_name() == "geoarrow.polygon":
            outline = geo.exterior(shape)
        elif dtype.ext_name() == "geoarrow.multipolygon":
            outline = geo.multi_line_string_from_line_strings(geo.exterior(shape))
        area = geo.area(shape, distance_method=method, allow_non_polygons=True)
        length = geo.length(outline, distance_method=method, include_z=False, allow_non_lines=True)
        measured["area"], measured["length"] = area / unit**2, length / unit
    return frame.with_columns(measured[measure].alias(f"{{column}}_{{measure}}") for measure in measures)'''

_UNIVERSE_RENAMES_HELPER = f'''\
def _flowfile_universe_renames(target, universe):
    """The universe columns whose name the target already has, each with ``{RIGHT_SUFFIX}`` added."""
    taken = set(target.collect_schema().names())
    return {{name: f"{{name}}{RIGHT_SUFFIX}" for name in universe.collect_schema().names() if name in taken}}'''

_SPATIAL_MATCH_HELPER = f'''\
def _flowfile_spatial_match(target, universe, target_column, universe_column, relation):
    """The matched pairs and the unmatched target rows of Flowfile's Spatial match node."""
    renames = _flowfile_universe_renames(target, universe)
    bounds = ("xmin", "ymin", "xmax", "ymax")

    def boxed(frame, column, side):
        box = geo.bounds(pl.col(column)).ext.storage()
        return frame.with_columns(box.struct.field(bound).alias(f"__ff_{{side}}_{{bound}}") for bound in bounds)

    rows = boxed(target.with_row_index("{TARGET_ROW}"), target_column, "target")
    areas = boxed(universe, universe_column, "universe").rename(renames)
    matrix = geo.relate(pl.col(target_column), pl.col(renames.get(universe_column, universe_column)))
    patterns = {_literal(dict(RELATION_PATTERNS))}
    if relation == "intersects":
        related = ~matrix.str.contains({_literal(DISJOINT)})
    else:
        related = matrix.str.contains(patterns[relation])
    pairs = rows.join_where(
        areas,
        pl.col("__ff_target_xmin") <= pl.col("__ff_universe_xmax"),
        pl.col("__ff_target_xmax") >= pl.col("__ff_universe_xmin"),
        pl.col("__ff_target_ymin") <= pl.col("__ff_universe_ymax"),
        pl.col("__ff_target_ymax") >= pl.col("__ff_universe_ymin"),
    ).filter(related)
    target_helpers = ["{TARGET_ROW}", *(f"__ff_target_{{bound}}" for bound in bounds)]
    matched = pairs.drop(*target_helpers, *(f"__ff_universe_{{bound}}" for bound in bounds))
    unmatched = rows.join(pairs.select("{TARGET_ROW}").unique(), on="{TARGET_ROW}", how="anti")
    return matched, unmatched.drop(target_helpers)'''

_FIND_NEAREST_HELPER = f'''\
def _flowfile_find_nearest(
    target, universe, target_column, universe_column, matches, max_distance, distance, rank, metres
):
    """Every target row with its nearest universe rows, and the target rows with none, as Flowfile's Find nearest."""
    renames = _flowfile_universe_renames(target, universe)
    taken = set(target.collect_schema().names())
    taken.update(renames.get(name, name) for name in universe.collect_schema().names())
    for name in (distance, rank):
        if name in taken:
            raise ValueError({_literal(TAKEN_NAME)}.format(name))
    target_dtype = target.collect_schema()[target_column]
    universe_dtype = universe.collect_schema()[universe_column]
    points = target_dtype.ext_name() == universe_dtype.ext_name() == "geoarrow.point"
    target_shape = _flowfile_to_measure(target_column, target_dtype, points, metres)
    universe_shape = _flowfile_to_measure(universe_column, universe_dtype, points, metres)
    apart = _flowfile_geo_distance(pl.col("{TARGET_SHAPE}"), pl.col("{UNIVERSE_SHAPE}"), points, metres)
    rows = target.with_row_index("{TARGET_ROW}")
    pairs = rows.with_columns(target_shape.alias("{TARGET_SHAPE}")).join(
        universe.with_columns(universe_shape.alias("{UNIVERSE_SHAPE}")).rename(renames), how="cross"
    )
    pairs = pairs.with_columns(apart.alias(distance)).drop("{TARGET_SHAPE}", "{UNIVERSE_SHAPE}")
    in_reach = pl.col(distance).is_not_null() & pl.col(distance).is_not_nan()
    if max_distance is not None:
        in_reach = in_reach & (pl.col(distance) <= max_distance)
    near = pairs.filter(in_reach)
    ranked = near.with_columns(pl.col(distance).rank("ordinal").over("{TARGET_ROW}").cast(pl.Int64).alias(rank))
    unmatched = rows.join(near.select("{TARGET_ROW}").unique(), on="{TARGET_ROW}", how="anti")
    return ranked.filter(pl.col(rank) <= matches).drop("{TARGET_ROW}"), unmatched.drop("{TARGET_ROW}")'''


_GEOMETRY_HELPER = '''\
def _flowfile_geometry(frame, column):
    """The dtype of a geometry column of points, lines or polygons; any other column stops the script."""
    schema = frame.collect_schema()
    if column not in schema:
        raise ValueError(f'The geometry column "{column}" is not in the input')
    dtype = schema[column]
    kind = dtype.ext_name() if isinstance(dtype, pl.BaseExtension) else ""
    if not kind.startswith("geoarrow."):
        raise ValueError(
            f'"{column}" holds {dtype}, not a geometry: '
            "make one with Create points, or with geo.from_wkt in Polars code"
        )
    kind = kind.removeprefix("geoarrow.")
    if kind.removeprefix("multi") not in ("point", "linestring", "polygon"):
        raise ValueError(
            f'"{column}" holds its geometry as {kind}, which cannot be computed on: '
            "turn it into points, lines or polygons first in Polars code (geo.from_wkt, geo.from_wkb, geo.to_polygon)"
        )
    return dtype'''

_POLYGONS_ONLY_HELPER = '''\
def _flowfile_polygons_only(node, column, dtype):
    """Stop when a geometry column holds no polygons."""
    if dtype.ext_name() not in ("geoarrow.polygon", "geoarrow.multipolygon"):
        kind = dtype.ext_name().removeprefix("geoarrow.")
        raise ValueError(f'{node} works on polygons, and "{column}" holds {kind} geometries')'''

_AS_MULTIPOLYGON_HELPER = """\
def _flowfile_as_multipolygon(polygon):
    return geo.multi_polygons_from_polygons(pl.concat_list([polygon]))"""

_GENERALIZE_HELPERS = (
    _CRS_HELPER,
    _MOVED_HELPER,
    _GEOMETRY_HELPER,
    _MIDDLE_LATITUDE_HELPER,
    _STRETCH_HELPER,
    _AS_MULTIPOLYGON_HELPER,
    f'''\
def _flowfile_scaled(shape, kind, factor):
    """A line, polygon or multipolygon in Mercator with every coordinate times a factor per row."""

    def coordinates(axis):
        numbers = pl.element().struct.field(axis)
        for _ in range({{"linestring": 0, "polygon": 1, "multipolygon": 2}}[kind]):
            numbers = pl.element().list.eval(numbers)
        return shape.ext.storage().list.eval(numbers) * factor

    build = {{
        "linestring": geo.line_string,
        "polygon": geo.polygons_from_nested_coordinates,
        "multipolygon": geo.multi_polygons_from_nested_coordinates,
    }}[kind]
    return build(coordinates("x"), coordinates("y"), crs={_literal(MERCATOR)})''',
    f'''\
def _flowfile_fewer_points(ground, kind, metres, keep_small_parts):
    """A line, polygon or multipolygon in longitude and latitude with fewer points, in Mercator.

    It is shrunk by what the map stretches it, so a metre on the map is one over the ground, and enlarged afterwards.
    """
    stretch = _flowfile_stretch(_flowfile_middle_latitude(ground))
    small = _flowfile_scaled(geo.to_crs(ground, {_literal(MERCATOR)}), kind, 1 / stretch)
    return _flowfile_scaled(geo.simplify(small, metres, preserve_topology=keep_small_parts), kind, stretch)''',
    f'''\
def _flowfile_generalize(frame, column, distance, metres, keep_small_parts, output):
    """The lines or polygons of a column drawn with fewer points, as Flowfile's Generalize node draws them.

    The distance is over the ground in a unit of so many metres, or flat in the coordinates' own when metres is None.
    """
    dtype = _flowfile_geometry(frame, column)
    kind = dtype.ext_name().removeprefix("geoarrow.")
    if kind in ("point", "multipoint"):
        return frame.with_columns(pl.col(column).alias(output))
    can_split = kind == "polygon" and not keep_small_parts
    if metres is None:
        flat = geo.force_2d(pl.col(column))
        shape = _flowfile_as_multipolygon(flat) if can_split else flat
        drawn = geo.simplify(shape, distance, preserve_topology=keep_small_parts)
    else:
        size, ground = distance * metres, _flowfile_moved(column, dtype, {_literal(DEGREES)})
        if can_split:
            whole = _flowfile_as_multipolygon(ground)
            drawn = _flowfile_fewer_points(whole, "multipolygon", size, keep_small_parts)
        elif kind == "multilinestring":
            part = _flowfile_fewer_points(pl.element(), "linestring", size, keep_small_parts)
            drawn = geo.multi_line_string_from_line_strings(geo.parts(ground).list.eval(part))
        elif kind == "multipolygon":
            whole = _flowfile_as_multipolygon(pl.element())
            part = _flowfile_fewer_points(whole, "multipolygon", size, keep_small_parts)
            drawn = geo.multi_polygons_from_polygons(geo.parts(ground).list.eval(geo.parts(part).explode()))
        else:
            drawn = _flowfile_fewer_points(ground, kind, size, keep_small_parts)
        drawn = geo.to_crs(drawn, _flowfile_crs(dtype))
    return frame.with_columns(pl.when(~geo.is_empty(drawn)).then(drawn).alias(output))''',
)

_SPATIAL_PROCESS_HELPERS = (
    _CRS_HELPER,
    _GEOMETRY_HELPER,
    _POLYGONS_ONLY_HELPER,
    _AS_MULTIPOLYGON_HELPER,
    '''\
def _flowfile_same_crs(first, first_dtype, second, second_dtype):
    """Stop when two geometry columns are in different coordinate systems."""
    first_crs, second_crs = _flowfile_crs(first_dtype), _flowfile_crs(second_dtype)
    if first_crs != second_crs:
        raise ValueError(
            f'"{first}" is in {first_crs or "no coordinate system"} and "{second}" in '
            f'{second_crs or "no coordinate system"}: bring one onto the other first (geo.to_crs in Polars code)'
        )''',
    f'''\
def _flowfile_stop_on_crossed(shape, sources):
    """The shape, unless one of its sources crosses itself: merging would drop a part of it without a word."""
    crossed = pl.any_horizontal((~geo.is_valid_ogc(source)).fill_null(False) for source in sources).sum()
    stop = pl.format({_literal(CROSSED)}, crossed)
    return pl.when(pl.when(crossed > 0).then(stop).cast(pl.Int64).is_null()).then(shape)''',
    '''\
def _flowfile_spatial_process(frame, first_column, second_column, action, output):
    """One multipolygon out of the polygons in two columns, as Flowfile's Spatial process node makes it."""
    first_dtype, second_dtype = (_flowfile_geometry(frame, column) for column in (first_column, second_column))
    _flowfile_polygons_only("Spatial process", first_column, first_dtype)
    _flowfile_polygons_only("Spatial process", second_column, second_dtype)
    _flowfile_same_crs(first_column, first_dtype, second_column, second_dtype)
    first, second = (geo.force_2d(pl.col(column)) for column in (first_column, second_column))
    first_has_parts, second_has_parts = (
        dtype.ext_name() == "geoarrow.multipolygon" for dtype in (first_dtype, second_dtype)
    )

    def combined():
        first_parts = geo.parts(first) if first_has_parts else pl.concat_list([first])
        second_parts = geo.parts(second) if second_has_parts else pl.concat_list([second])
        parts = geo.multi_polygons_from_polygons(pl.concat_list([first_parts, second_parts]))
        return geo.buffer(parts, 0, promote_to_multi="always")

    if action == "combine":
        shape = combined()
    elif action == "intersection":
        shape = geo.intersection(first, second, promote_to_multi="always")
    elif action == "inverse_intersection":
        both = geo.intersection(first, second, promote_to_multi="always")
        shape = geo.difference(combined(), both, promote_to_multi="always")
    else:
        kept, cut = (first, second) if action == "first_minus_second" else (second, first)
        shape = geo.difference(kept, cut, promote_to_multi="always")
    if action not in ("intersection", "second_minus_first"):
        whole = first if first_has_parts else _flowfile_as_multipolygon(first)
        shape = pl.when(second.is_null()).then(whole).otherwise(shape)
    if action not in ("intersection", "first_minus_second"):
        whole = second if second_has_parts else _flowfile_as_multipolygon(second)
        shape = pl.when(first.is_null()).then(whole).otherwise(shape)
    if action in ("combine", "inverse_intersection"):
        shape = _flowfile_stop_on_crossed(shape, [first, second])
    return frame.with_columns(pl.when(~geo.is_empty(shape)).then(shape).alias(output))''',
)

_BUILD_SHAPES_HELPER = f'''\
def _flowfile_build_shapes(frame, column, shape, group_by, order_by, output):
    """One row per group with the shape its points make, as Flowfile's Build shapes node draws it."""
    dtype = _flowfile_geometry(frame, column)
    if dtype.ext_name() != "geoarrow.point":
        kind = dtype.ext_name().removeprefix("geoarrow.")
        raise ValueError(f'Build shapes works on points, and "{{column}}" holds {{kind}} geometries')
    ordered = shape != "convex_hull"
    for name in [*group_by, *([order_by] if ordered else [])]:
        if name not in frame.collect_schema():
            raise ValueError(f'The column "{{name}}" is not in the input')
    point = geo.force_2d(pl.col(column))
    placed = geo.x(point).is_finite() & geo.y(point).is_finite()
    corners = point.filter(placed)
    if ordered:
        corners = corners.sort_by(pl.col(order_by).filter(placed), nulls_last=True, maintain_order=True)
    rows = frame if group_by else frame.with_columns(pl.lit(0).alias("{TARGET_ROW}"))
    built = rows.group_by(group_by or ["{TARGET_ROW}"]).agg(corners.alias(output))
    if not ordered:
        drawn = geo.convex_hull(geo.multi_point_from_points(output))
        drawn = pl.when(~geo.is_empty(drawn)).then(drawn)
    elif shape == "line":
        drawn = pl.when(pl.col(output).list.len() >= 2).then(geo.line_string_from_vertices(output))
    else:
        ring = geo.close_rings(geo.line_string_from_vertices(output))
        polygon = geo.polygons_from_rings_in_single_column(pl.concat_list([ring]))
        drawn = pl.when(geo.count_coordinates(ring) >= 4).then(polygon)
    built = built.with_columns(drawn.alias(output))
    return built if group_by else built.drop("{TARGET_ROW}")'''

_GRID_EDGES_HELPER = f'''\
def _flowfile_with_grid_edges(frame, column, dtype, metres, names):
    """The frame with the edges of the box around each shape, in the coordinates its grid is laid in."""

    def edges(box):
        return [box.struct.field(bound).alias(name) for bound, name in zip(("xmin", "ymin", "xmax", "ymax"), names)]

    own = pl.col(column) if metres is None else _flowfile_moved(column, dtype, _flowfile_crs(dtype))
    own = pl.when(~geo.is_empty(own)).then(own)
    if metres is None:
        return frame.with_columns(edges(geo.bounds(own).ext.storage()))
    if pl.select(geo.is_geographic(pl.lit(None, dtype=dtype))).item():
        return frame.with_columns(edges(geo.bounds(geo.to_crs(own, {_literal(MERCATOR)})).ext.storage()))
    left, bottom, right, top = (pl.col(name) for name in names)
    # a straight side can be bent on the map, so it is moved there in pieces
    steps = [step / {BOX_STEPS} for step in range({BOX_STEPS + 1})]
    xs, ys = [left + (right - left) * step for step in steps], [bottom + (top - bottom) * step for step in steps]
    around = geo.line_string(
        pl.concat_list([*xs, *xs, *([left] * len(ys)), *([right] * len(ys))]),
        pl.concat_list([*([bottom] * len(xs)), *([top] * len(xs)), *ys, *ys]),
        crs=_flowfile_crs(dtype),
    )
    moved = geo.bounds(geo.to_crs(around, {_literal(MERCATOR)})).ext.storage()
    # the projection stops on the infinite edges of an empty shape
    has_place = pl.all_horizontal(pl.col(name).is_finite() for name in names)
    frame = frame.with_columns(edges(geo.bounds(own).ext.storage())).filter(has_place)
    return frame.with_columns(moved.alias("__ff_grid_side")).with_columns(edges(pl.col("__ff_grid_side")))'''

_MAKE_GRID_HELPER = f'''\
def _flowfile_make_grid(frame, column, cell_size, metres, per_shape, clip, name_column, output):
    """A row per square cell of a grid over the shapes of a column, as Flowfile's Make grid node lays it.

    The size is over the ground in a unit of so many metres, or flat in the coordinates' own when metres is None.
    """
    dtype = _flowfile_geometry(frame, column)
    is_area = dtype.ext_name() in ("geoarrow.polygon", "geoarrow.multipolygon")
    if clip:
        _flowfile_polygons_only("Clipping a grid", column, dtype)
    crs = _flowfile_crs(dtype)
    system = crs if metres is None else {_literal(MERCATOR)}
    drawn = pl.col(column) if metres is None else _flowfile_moved(column, dtype, system)

    edges = ["__ff_grid_left", "__ff_grid_bottom", "__ff_grid_right", "__ff_grid_top"]
    left, bottom, right, top = (pl.col(edge) for edge in edges)
    has_place = pl.all_horizontal(pl.col(edge).is_finite() for edge in edges)
    grids = _flowfile_with_grid_edges(frame, column, dtype, metres, edges).filter(has_place)
    if not per_shape:
        grids = grids.select(pl.min(*edges[:2]), pl.max(*edges[2:])).filter(has_place)
    side = pl.lit(cell_size)
    if metres is not None:
        corners = [geo.to_crs(geo.point(left, edge, crs=system), {_literal(DEGREES)}) for edge in (bottom, top)]
        side = cell_size * metres * _flowfile_stretch(((geo.y(corners[0]) + geo.y(corners[1])) / 2).radians())
    side_column = pl.col("__ff_grid_side")
    grids = grids.with_columns(side.alias("__ff_grid_side"))

    across = ((right - left) / side_column - 1e-9).ceil().clip(lower_bound=1)
    up = ((top - bottom) / side_column - 1e-9).ceil().clip(lower_bound=1)
    cells = (across * up).sum()
    refused = pl.format(
        {_literal(GRID_LIMIT)}, cells.clip(upper_bound=9e18).cast(pl.Int64), pl.lit({MAX_GRID_CELLS})
    )
    refusal = pl.when(cells > {MAX_GRID_CELLS}).then(refused)
    if per_shape:
        corner_points = (across * up * geo.count_coordinates(column)).sum()
        copied = pl.format(
            {_literal(GRID_CORNER_LIMIT)},
            corner_points.clip(upper_bound=9e18).cast(pl.Int64),
            pl.lit({MAX_GRID_CORNERS}),
        )
        refusal = refusal.when(corner_points > {MAX_GRID_CORNERS}).then(copied)
    is_fine = refusal.cast(pl.Int64).is_null()
    grids = (
        grids.with_columns(
            pl.int_ranges(0, pl.when(is_fine).then(across).cast(pl.Int64)).alias("{GRID_COLUMN}"),
            pl.when(is_fine).then(up).cast(pl.Int64).alias("{GRID_ROW}"),
        )
        .explode("{GRID_COLUMN}")
        .with_columns(pl.int_ranges(0, pl.col("{GRID_ROW}")).alias("{GRID_ROW}"))
        .explode("{GRID_ROW}")
    )

    x, y = pl.col("{GRID_COLUMN}"), pl.col("{GRID_ROW}")
    across_map = pl.concat_list([left + (x + step) * side_column for step in (0, 1, 1, 0, 0)])
    down_map = pl.concat_list([top - (y + step) * side_column for step in (1, 1, 0, 0, 1)])
    if metres is not None:
        across_map = across_map.list.eval(pl.element().clip({-MAP_EDGE}, {MAP_EDGE}))
    cell = geo.polygons_from_coordinates(across_map, down_map, crs=system)
    if per_shape and not is_area:
        touching = ~geo.relate(pl.col("{UNIVERSE_SHAPE}"), drawn).str.contains({_literal(DISJOINT)})
        grids = grids.with_columns(cell.alias("{UNIVERSE_SHAPE}")).filter(touching)
    grids = grids.with_columns((cell if system == crs else geo.to_crs(cell, crs)).alias("{UNIVERSE_SHAPE}"))
    result = pl.col("{UNIVERSE_SHAPE}")
    if per_shape and is_area:
        shared = geo.intersection(result, geo.force_2d(pl.col(column)), promote_to_multi="always")
        grids = grids.with_columns(shared.alias("{TARGET_SHAPE}")).filter(~geo.is_empty("{TARGET_SHAPE}"))
        result = pl.col("{TARGET_SHAPE}") if clip else result
    grids = grids.with_columns(pl.format("Grid{{}}_{{}}", x + 1, y + 1).alias(name_column), result.alias(output))
    if not per_shape:
        return grids.select(name_column, output)
    grids = grids.drop(*edges, "__ff_grid_side", "{GRID_COLUMN}", "{GRID_ROW}", "{UNIVERSE_SHAPE}")
    return grids.drop("{TARGET_SHAPE}", strict=False)'''

_MAKE_GRID_HELPERS = (
    _CRS_HELPER,
    _MOVED_HELPER,
    _GEOMETRY_HELPER,
    _POLYGONS_ONLY_HELPER,
    _STRETCH_HELPER,
    _GRID_EDGES_HELPER,
    _MAKE_GRID_HELPER,
)


def _non_default(settings, **keywords: str) -> list[str]:
    """``keyword=value`` for each field of *settings* (keyword to field name) that is not at its default."""
    fields = type(settings).model_fields
    return [
        f"{keyword}={_literal(getattr(settings, field))}"
        for keyword, field in keywords.items()
        if getattr(settings, field) != fields[field].get_default(call_default_factory=True)
    ]


class SpatialHandlersMixin(ConverterMixinBase):
    """Spatial node handlers that emit Polars code on GeoPolars."""

    def _spatial_helpers(self, *helpers: str) -> None:
        self.imports.add(GEO_IMPORT)
        if _CRS_HELPER in helpers:
            self.imports.add("import json")
        for helper in helpers:
            if helper not in self._module_helpers:
                self._module_helpers.append(helper)

    def _two_inputs(self, input_vars: dict[str, str]) -> tuple[str, str]:
        target = input_vars.get("main", input_vars.get("main_0", "df_target"))
        universe = input_vars.get("right", input_vars.get("main_1", "df_universe"))
        return target, universe

    def _two_outputs(self, node_id: int, var_name: str) -> tuple[str, str]:
        """Bind the matched and unmatched outputs of a spatial match or a nearest search to a variable each."""
        matched, unmatched = (f"{var_name}_{name}" for name in MATCH_OUTPUTS)
        self.node_handle_var_mapping[(node_id, "output-0")] = matched
        self.node_handle_var_mapping[(node_id, "output-1")] = unmatched
        self.node_var_mapping[node_id] = matched
        return matched, unmatched

    def _handle_geo_create_points(
        self, settings: input_schema.NodeGeoCreatePoints, var_name: str, input_vars: dict[str, str]
    ) -> None:
        input_df = input_vars.get("main", "df")
        c = settings.geo_create_points_input
        self._spatial_helpers()
        x, y = (f"pl.col({self._py_str(column)}).cast(pl.Float64)" for column in (c.x_column, c.y_column))
        point = f"geo.point({x}, {y}, crs={_literal(c.crs or None)})"
        self._add_code(f"{var_name} = {input_df}.with_columns({point}.alias({self._py_str(c.output_column_name)}))")
        self._add_code("")

    def _handle_geo_buffer(
        self, settings: input_schema.NodeGeoBuffer, var_name: str, input_vars: dict[str, str]
    ) -> None:
        input_df = input_vars.get("main", "df")
        b = settings.geo_buffer_input
        column, output = self._py_str(b.geometry_column), self._py_str(b.output_column_name)
        metres = transform_schema.METRES_PER_UNIT.get(b.unit)
        if metres is not None:
            self._spatial_helpers(*_BUFFER_HELPERS)
            helper, args = "_flowfile_buffer", [repr(b.distance * metres)]
        else:
            self._spatial_helpers(_CRS_HELPER, _FLAT_BUFFER_HELPER)
            helper, args = "_flowfile_flat_buffer", [repr(b.distance), _literal(b.calculation_crs or None)]
        self._add_code(f"{var_name} = {input_df}.pipe({', '.join([helper, column, *args, output])})")
        self._add_code("")

    def _handle_geo_spatial_info(
        self, settings: input_schema.NodeGeoSpatialInfo, var_name: str, input_vars: dict[str, str]
    ) -> None:
        input_df = input_vars.get("main", "df")
        s = settings.geo_spatial_info_input
        self._spatial_helpers(_CRS_HELPER, _MOVED_HELPER, _REFUSE_DEGREES_HELPER, _SPATIAL_INFO_HELPER)
        values = (s.geometry_column, list(dict.fromkeys(s.measures)), transform_schema.METRES_PER_UNIT.get(s.unit))
        args = ", ".join(_literal(value) for value in values)
        self._add_code(f"{var_name} = {input_df}.pipe(_flowfile_spatial_info, {args})")
        self._add_code("")

    def _handle_geo_distance(
        self, settings: input_schema.NodeGeoDistance, var_name: str, input_vars: dict[str, str]
    ) -> None:
        input_df = input_vars.get("main", "df")
        d = settings.geo_distance_input
        self._spatial_helpers(*_DISTANCE_EXPR_HELPERS, _DISTANCE_HELPER)
        metres = transform_schema.METRES_PER_UNIT.get(d.unit)
        args = ", ".join(_literal(value) for value in (d.from_column, d.to_column, d.output_column_name, metres))
        self._add_code(f"{var_name} = {input_df}.pipe(_flowfile_distance, {args})")
        self._add_code("")

    def _handle_geo_spatial_match(
        self, settings: input_schema.NodeGeoSpatialMatch, var_name: str, input_vars: dict[str, str]
    ) -> None:
        target, universe = self._two_inputs(input_vars)
        m = settings.geo_spatial_match_input
        self._spatial_helpers(_UNIVERSE_RENAMES_HELPER, _SPATIAL_MATCH_HELPER)
        matched, unmatched = self._two_outputs(settings.node_id, var_name)
        args = ", ".join(self._py_str(value) for value in (m.target_column, m.universe_column, m.relation))
        self._add_code(f"{matched}, {unmatched} = _flowfile_spatial_match({target}, {universe}, {args})")
        self._add_code("")

    def _handle_geo_find_nearest(
        self, settings: input_schema.NodeGeoFindNearest, var_name: str, input_vars: dict[str, str]
    ) -> None:
        target, universe = self._two_inputs(input_vars)
        f = settings.geo_find_nearest_input
        self._spatial_helpers(*_DISTANCE_EXPR_HELPERS, _UNIVERSE_RENAMES_HELPER, _FIND_NEAREST_HELPER)
        values = (
            f.target_column,
            f.universe_column,
            f.number_of_matches,
            f.max_distance,
            f.distance_column_name,
            f.rank_column_name,
            transform_schema.METRES_PER_UNIT.get(f.unit),
        )
        matched, unmatched = self._two_outputs(settings.node_id, var_name)
        args = ", ".join(_literal(value) for value in values)
        self._add_code(f"{matched}, {unmatched} = _flowfile_find_nearest({target}, {universe}, {args})")
        self._add_code("")

    def _pipe_checked(self, node, node_type: str, var_name: str, input_vars: dict[str, str], *values) -> None:
        """Pipe the input through the helper of *node_type*, or call *node* unsupported when its settings cannot work.

        The engine refuses such settings when it builds the node, and a script would answer something else.
        """
        try:
            getattr(node, f"{node_type}_input").check()
        except ValueError as error:
            self.unsupported_nodes.append((node.node_id, node_type, str(error)))
            return
        args = ", ".join(_literal(value) for value in values)
        helper = f"_flowfile_{node_type.removeprefix('geo_')}"
        self._add_code(f"{var_name} = {input_vars.get('main', 'df')}.pipe({helper}, {args})")
        self._add_code("")

    def _handle_geo_generalize(
        self, settings: input_schema.NodeGeoGeneralize, var_name: str, input_vars: dict[str, str]
    ) -> None:
        g = settings.geo_generalize_input
        self._spatial_helpers(*_GENERALIZE_HELPERS)
        metres = transform_schema.METRES_PER_UNIT.get(g.unit)
        values = (g.geometry_column, g.distance, metres, g.keep_small_parts, g.output_column_name)
        self._pipe_checked(settings, "geo_generalize", var_name, input_vars, *values)

    def _handle_geo_spatial_process(
        self, settings: input_schema.NodeGeoSpatialProcess, var_name: str, input_vars: dict[str, str]
    ) -> None:
        p = settings.geo_spatial_process_input
        self._spatial_helpers(*_SPATIAL_PROCESS_HELPERS)
        values = (p.first_column, p.second_column, p.action, p.output_column_name)
        self._pipe_checked(settings, "geo_spatial_process", var_name, input_vars, *values)

    def _handle_geo_build_shapes(
        self, settings: input_schema.NodeGeoBuildShapes, var_name: str, input_vars: dict[str, str]
    ) -> None:
        b = settings.geo_build_shapes_input
        self._spatial_helpers(_GEOMETRY_HELPER, _BUILD_SHAPES_HELPER)
        order = None if b.shape == "convex_hull" else b.order_column
        values = (b.point_column, b.shape, list(dict.fromkeys(b.group_columns)), order, b.output_column_name)
        self._pipe_checked(settings, "geo_build_shapes", var_name, input_vars, *values)

    def _handle_geo_make_grid(
        self, settings: input_schema.NodeGeoMakeGrid, var_name: str, input_vars: dict[str, str]
    ) -> None:
        g = settings.geo_make_grid_input
        self._spatial_helpers(*_MAKE_GRID_HELPERS)
        metres = transform_schema.METRES_PER_UNIT.get(g.unit)
        values = (g.geometry_column, g.cell_size, metres, g.per_shape, g.clip, g.name_column_name, g.output_column_name)
        self._pipe_checked(settings, "geo_make_grid", var_name, input_vars, *values)


class SpatialFlowFrameHandlersMixin(SpatialHandlersMixin):
    """Spatial node handlers that emit the FlowFrame call placing the same node, with only its non-default settings."""

    def _frame_call(self, var_name: str, frame: str, method: str, args: list[str]) -> None:
        self._add_code(f"{var_name} = {frame}.{method}({', '.join(args)})")
        self._add_code("")

    def _handle_geo_create_points(
        self, settings: input_schema.NodeGeoCreatePoints, var_name: str, input_vars: dict[str, str]
    ) -> None:
        c: transform_schema.GeoCreatePointsInput = settings.geo_create_points_input
        args = [self._py_str(c.x_column), self._py_str(c.y_column)]
        args += _non_default(c, crs="crs", output_column="output_column_name")
        self._frame_call(var_name, input_vars.get("main", "df"), "geo_create_points", args)

    def _handle_geo_buffer(
        self, settings: input_schema.NodeGeoBuffer, var_name: str, input_vars: dict[str, str]
    ) -> None:
        b: transform_schema.GeoBufferInput = settings.geo_buffer_input
        args = [self._py_str(b.geometry_column), repr(b.distance)]
        args += _non_default(b, unit="unit", calculation_crs="calculation_crs", output_column="output_column_name")
        self._frame_call(var_name, input_vars.get("main", "df"), "geo_buffer", args)

    def _handle_geo_spatial_info(
        self, settings: input_schema.NodeGeoSpatialInfo, var_name: str, input_vars: dict[str, str]
    ) -> None:
        s: transform_schema.GeoSpatialInfoInput = settings.geo_spatial_info_input
        args = [self._py_str(s.geometry_column), _literal(list(dict.fromkeys(s.measures)))]
        args += _non_default(s, unit="unit")
        self._frame_call(var_name, input_vars.get("main", "df"), "geo_spatial_info", args)

    def _handle_geo_distance(
        self, settings: input_schema.NodeGeoDistance, var_name: str, input_vars: dict[str, str]
    ) -> None:
        d: transform_schema.GeoDistanceInput = settings.geo_distance_input
        args = [self._py_str(d.from_column), self._py_str(d.to_column)]
        args += _non_default(d, unit="unit", output_column="output_column_name")
        self._frame_call(var_name, input_vars.get("main", "df"), "geo_distance", args)

    def _handle_geo_spatial_match(
        self, settings: input_schema.NodeGeoSpatialMatch, var_name: str, input_vars: dict[str, str]
    ) -> None:
        target, universe = self._two_inputs(input_vars)
        m: transform_schema.GeoSpatialMatchInput = settings.geo_spatial_match_input
        matched, unmatched = self._two_outputs(settings.node_id, var_name)
        args = [universe, self._py_str(m.target_column), self._py_str(m.universe_column)]
        args += _non_default(m, relation="relation")
        self._frame_call(f"{matched}, {unmatched}", target, "geo_spatial_match", args)

    def _handle_geo_find_nearest(
        self, settings: input_schema.NodeGeoFindNearest, var_name: str, input_vars: dict[str, str]
    ) -> None:
        target, universe = self._two_inputs(input_vars)
        f: transform_schema.GeoFindNearestInput = settings.geo_find_nearest_input
        args = [universe, self._py_str(f.target_column), self._py_str(f.universe_column)]
        args += _non_default(
            f,
            number_of_matches="number_of_matches",
            unit="unit",
            max_distance="max_distance",
            distance_column="distance_column_name",
            rank_column="rank_column_name",
        )
        matched, unmatched = self._two_outputs(settings.node_id, var_name)
        self._frame_call(f"{matched}, {unmatched}", target, "geo_find_nearest", args)

    def _handle_geo_generalize(
        self, settings: input_schema.NodeGeoGeneralize, var_name: str, input_vars: dict[str, str]
    ) -> None:
        g: transform_schema.GeoGeneralizeInput = settings.geo_generalize_input
        args = [self._py_str(g.geometry_column), repr(g.distance)]
        args += _non_default(g, unit="unit", keep_small_parts="keep_small_parts", output_column="output_column_name")
        self._frame_call(var_name, input_vars.get("main", "df"), "geo_generalize", args)

    def _handle_geo_spatial_process(
        self, settings: input_schema.NodeGeoSpatialProcess, var_name: str, input_vars: dict[str, str]
    ) -> None:
        p: transform_schema.GeoSpatialProcessInput = settings.geo_spatial_process_input
        args = [self._py_str(p.first_column), self._py_str(p.second_column), self._py_str(p.action)]
        args += _non_default(p, output_column="output_column_name")
        self._frame_call(var_name, input_vars.get("main", "df"), "geo_spatial_process", args)

    def _handle_geo_build_shapes(
        self, settings: input_schema.NodeGeoBuildShapes, var_name: str, input_vars: dict[str, str]
    ) -> None:
        b: transform_schema.GeoBuildShapesInput = settings.geo_build_shapes_input
        args = [self._py_str(b.point_column), self._py_str(b.shape)]
        args += _non_default(b, group_by="group_columns", order_by="order_column", output_column="output_column_name")
        self._frame_call(var_name, input_vars.get("main", "df"), "geo_build_shapes", args)

    def _handle_geo_make_grid(
        self, settings: input_schema.NodeGeoMakeGrid, var_name: str, input_vars: dict[str, str]
    ) -> None:
        g: transform_schema.GeoMakeGridInput = settings.geo_make_grid_input
        args = [self._py_str(g.geometry_column), repr(g.cell_size)]
        args += _non_default(
            g,
            unit="unit",
            per_shape="per_shape",
            clip="clip",
            name_column="name_column_name",
            output_column="output_column_name",
        )
        self._frame_call(var_name, input_vars.get("main", "df"), "geo_make_grid", args)
