"""Code export for the spatial nodes: Polars code that computes what ``flow_data_engine.geospatial`` does, and the
FlowFrame calls that place the same nodes.

An exported Polars script runs without Flowfile, so what a node decides from its input's schema is decided again
when the script runs, by a small function the script defines. Each is the twin of a function in ``geospatial``;
``tests/flowfile/test_geospatial_export.py`` runs both and compares what they give.
"""

import json

from flowfile_core.flowfile.code_generator.base import ConverterMixinBase
from flowfile_core.flowfile.flow_data_engine.geospatial import (
    DISJOINT,
    RELATION_PATTERNS,
    RIGHT_SUFFIX,
    TAKEN_NAME,
    TARGET_ROW,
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
SPATIAL_MATCH_OUTPUTS = ("matched", "unmatched")
"""The two outputs of a spatial match, in handle order; each is bound to ``<node variable>_<name>``."""

_DISTANCE_EXPR_HELPER = '''\
def _flowfile_geo_distance(start, start_dtype, end, end_dtype):
    """The distance between two geometries: between two points, else along the shortest line between the two."""
    if start_dtype.ext_name() == "geoarrow.point" and end_dtype.ext_name() == "geoarrow.point":
        return geo.distance(start, end)
    return geo.length(geo.shortest_line_between(start, end))'''

_DISTANCE_HELPER = '''\
def _flowfile_distance(frame, start, end, output):
    """The distance between two geometry columns of the same row, as Flowfile's Distance node measures it."""
    schema = frame.collect_schema()
    distance = _flowfile_geo_distance(pl.col(start), schema[start], pl.col(end), schema[end])
    return frame.with_columns(distance.alias(output))'''

_BUFFER_IN_HELPER = '''\
def _flowfile_buffer_in(frame, column, distance, measure_in, output):
    """A buffer measured in another coordinate system and moved back, as Flowfile's Buffer node draws it."""
    crs = json.loads(frame.collect_schema()[column].ext_metadata() or "{}").get("crs")
    crs = crs if isinstance(crs, str) else json.dumps(crs)
    buffered = geo.buffer(geo.to_crs(pl.col(column), measure_in), distance)
    return frame.with_columns(geo.to_crs(buffered, crs).alias(output))'''

_SPATIAL_INFO_HELPER = '''\
def _flowfile_spatial_info(frame, column, measures):
    """The measures of Flowfile's Spatial info node, each as the column ``<column>_<measure>``."""
    kind = frame.collect_schema()[column].ext_name()
    geometry = pl.col(column)
    outline = geometry
    if kind == "geoarrow.polygon":
        outline = geo.exterior(geometry)
    elif kind == "geoarrow.multipolygon":
        outline = geo.multi_line_string_from_line_strings(geo.exterior(geometry))
    measured = {
        "area": geo.area(geometry, allow_non_polygons=True),
        "length": geo.length(outline, allow_non_lines=True),
        "centroid": geo.centroid(geometry),
        "bounding_box": geo.to_polygon(geo.bounds(geometry)),
        "point_count": geo.count_coordinates(geometry).cast(pl.Int64),
    }
    return frame.with_columns(measured[measure].alias(f"{column}_{measure}") for measure in measures)'''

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
def _flowfile_find_nearest(target, universe, target_column, universe_column, matches, max_distance, distance, rank):
    """Every target row with its nearest universe rows, as Flowfile's Find nearest node ranks them."""
    renames = _flowfile_universe_renames(target, universe)
    taken = set(target.collect_schema().names())
    taken.update(renames.get(name, name) for name in universe.collect_schema().names())
    for name in (distance, rank):
        if name in taken:
            raise ValueError({_literal(TAKEN_NAME)}.format(name))
    target_dtype = target.collect_schema()[target_column]
    universe_dtype = universe.collect_schema()[universe_column]
    apart = _flowfile_geo_distance(
        pl.col(target_column), target_dtype, pl.col(renames.get(universe_column, universe_column)), universe_dtype
    )
    pairs = target.with_row_index("{TARGET_ROW}").join(universe.rename(renames), how="cross")
    pairs = pairs.with_columns(apart.alias(distance))
    in_reach = pl.col(distance).is_not_null() & pl.col(distance).is_not_nan()
    if max_distance is not None:
        in_reach = in_reach & (pl.col(distance) <= max_distance)
    ranked = pairs.filter(in_reach).with_columns(
        pl.col(distance).rank("ordinal").over("{TARGET_ROW}").cast(pl.Int64).alias(rank)
    )
    return ranked.filter(pl.col(rank) <= matches).drop("{TARGET_ROW}")'''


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
        for helper in helpers:
            if helper not in self._module_helpers:
                self._module_helpers.append(helper)

    def _two_inputs(self, input_vars: dict[str, str]) -> tuple[str, str]:
        target = input_vars.get("main", input_vars.get("main_0", "df_target"))
        universe = input_vars.get("right", input_vars.get("main_1", "df_universe"))
        return target, universe

    def _two_outputs(self, node_id: int, var_name: str) -> tuple[str, str]:
        """Bind the matched and unmatched outputs of a spatial match to a variable each."""
        matched, unmatched = (f"{var_name}_{name}" for name in SPATIAL_MATCH_OUTPUTS)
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
        if b.calculation_crs:
            self._spatial_helpers(_BUFFER_IN_HELPER)
            self.imports.add("import json")
            measure_in = self._py_str(b.calculation_crs)
            self._add_code(
                f"{var_name} = {input_df}.pipe(_flowfile_buffer_in, {column}, {b.distance!r}, {measure_in}, {output})"
            )
        else:
            self._spatial_helpers()
            self._add_code(
                f"{var_name} = {input_df}.with_columns(geo.buffer(pl.col({column}), {b.distance!r}).alias({output}))"
            )
        self._add_code("")

    def _handle_geo_spatial_info(
        self, settings: input_schema.NodeGeoSpatialInfo, var_name: str, input_vars: dict[str, str]
    ) -> None:
        input_df = input_vars.get("main", "df")
        s = settings.geo_spatial_info_input
        self._spatial_helpers(_SPATIAL_INFO_HELPER)
        measures = _literal(list(dict.fromkeys(s.measures)))
        self._add_code(
            f"{var_name} = {input_df}.pipe(_flowfile_spatial_info, {self._py_str(s.geometry_column)}, {measures})"
        )
        self._add_code("")

    def _handle_geo_distance(
        self, settings: input_schema.NodeGeoDistance, var_name: str, input_vars: dict[str, str]
    ) -> None:
        input_df = input_vars.get("main", "df")
        d = settings.geo_distance_input
        self._spatial_helpers(_DISTANCE_EXPR_HELPER, _DISTANCE_HELPER)
        args = ", ".join(self._py_str(value) for value in (d.from_column, d.to_column, d.output_column_name))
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
        self._spatial_helpers(_DISTANCE_EXPR_HELPER, _UNIVERSE_RENAMES_HELPER, _FIND_NEAREST_HELPER)
        values = (
            f.target_column,
            f.universe_column,
            f.number_of_matches,
            f.max_distance,
            f.distance_column_name,
            f.rank_column_name,
        )
        args = ", ".join(_literal(value) for value in values)
        self._add_code(f"{var_name} = _flowfile_find_nearest({target}, {universe}, {args})")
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
        args += _non_default(b, calculation_crs="calculation_crs", output_column="output_column_name")
        self._frame_call(var_name, input_vars.get("main", "df"), "geo_buffer", args)

    def _handle_geo_spatial_info(
        self, settings: input_schema.NodeGeoSpatialInfo, var_name: str, input_vars: dict[str, str]
    ) -> None:
        s: transform_schema.GeoSpatialInfoInput = settings.geo_spatial_info_input
        args = [self._py_str(s.geometry_column), _literal(list(dict.fromkeys(s.measures)))]
        self._frame_call(var_name, input_vars.get("main", "df"), "geo_spatial_info", args)

    def _handle_geo_distance(
        self, settings: input_schema.NodeGeoDistance, var_name: str, input_vars: dict[str, str]
    ) -> None:
        d: transform_schema.GeoDistanceInput = settings.geo_distance_input
        args = [self._py_str(d.from_column), self._py_str(d.to_column)]
        args += _non_default(d, output_column="output_column_name")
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
            max_distance="max_distance",
            distance_column="distance_column_name",
            rank_column="rank_column_name",
        )
        self._frame_call(var_name, target, "geo_find_nearest", args)
