"""Code export for the spatial nodes: Polars code that computes what ``flow_data_engine.geospatial`` does, and the
FlowFrame calls that place the same nodes.

An exported Polars script runs without Flowfile, so what a node decides from its input's schema is decided again
when the script runs, by a small function the script defines. Each is the twin of a function in ``geospatial``;
``tests/flowfile/test_geospatial_export.py`` runs both and compares what they give.
"""

import json

from flowfile_core.flowfile.code_generator.base import ConverterMixinBase
from flowfile_core.flowfile.flow_data_engine.geospatial import (
    CIRCLE_CORRECTION,
    DEGREES,
    DISJOINT,
    EARTH_RADIUS,
    ECCENTRICITY_SQUARED,
    MATCH_OUTPUTS,
    MERCATOR,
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
    crs = json.loads(dtype.ext_metadata() or "{}").get("crs")
    return crs if crs is None or isinstance(crs, str) else json.dumps(crs)'''

_MOVED_HELPER = '''\
def _flowfile_moved(column, dtype, crs):
    """A geometry column without heights, in the coordinate system crs; a point that is not finite becomes null."""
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

_ZONE_HELPER = f'''\
def _flowfile_zone(ground, metres):
    """A polygon in Mercator, this many metres around a geometry of one part in longitude and latitude."""
    box = geo.bounds(ground).ext.storage()
    latitude = ((box.struct.field("ymin") + box.struct.field("ymax")) / 2).radians()
    radius = metres * (1 - {ECCENTRICITY_SQUARED!r} * latitude.sin() ** 2).sqrt() / latitude.cos()
    northward = radius**2 * latitude.sin() / (2 * {EARTH_RADIUS!r})
    drawn = geo.buffer(
        geo.to_crs(ground, {_literal(MERCATOR)}),
        radius,
        quadrant_segments={QUADRANT_SEGMENTS},
        promote_to_multi="never" if metres > 0 else "auto",
    )
    return geo.translate(drawn, (pl.lit(0.0), northward))'''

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
    buffered = geo.to_crs(zones, _flowfile_crs(dtype))
    return frame.with_columns(pl.when(~geo.is_empty(buffered)).then(buffered).alias(output))'''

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


def _non_default(settings, **keywords: str) -> list[str]:
    """``keyword=value`` for each field of *settings* (keyword to field name) that is not at its default."""
    fields = type(settings).model_fields
    return [
        f"{keyword}={_literal(getattr(settings, field))}"
        for keyword, field in keywords.items()
        if getattr(settings, field) != fields[field].default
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
            self._spatial_helpers(_CRS_HELPER, _MOVED_HELPER, _ZONE_HELPER, _BUFFER_HELPER)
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
