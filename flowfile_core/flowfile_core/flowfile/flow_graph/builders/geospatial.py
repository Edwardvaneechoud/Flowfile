"""Nodes that compute on geometry: create points, buffer, spatial info, distance, spatial match and find nearest."""

from collections.abc import Callable
from typing import TYPE_CHECKING

import polars as pl

from flowfile_core.flowfile.flow_data_engine import geospatial
from flowfile_core.flowfile.flow_data_engine.flow_data_engine import (
    FlowDataEngine,
    _derived_schema,
)
from flowfile_core.flowfile.flow_graph._base import GraphMixinBase
from flowfile_core.flowfile.flow_graph.history import with_history_capture
from flowfile_core.flowfile.flow_node.multi_output import NamedOutputs
from flowfile_core.schemas import input_schema
from flowfile_core.schemas.history_schema import (
    HistoryActionType,
)

if TYPE_CHECKING:
    from flowfile_core.flowfile.flow_graph.graph import FlowGraph


def _engine(frame_function: Callable[..., pl.LazyFrame], settings, main: FlowDataEngine) -> FlowDataEngine:
    """The lazy result of *frame_function* over *main*, built from its cached schema so its plan is not resolved.

    *frame_function* takes the frame, its settings and the frame's schema, and only adds columns, so the result has
    as many rows as *main*.
    """
    return FlowDataEngine(
        frame_function(main.data_frame.lazy(), settings, main._cached_polars_schema()),
        number_of_records=main.number_of_records,
        schema=_derived_schema(lambda empty: frame_function(empty, settings), main),
    )


def _new_rows_engine(frame_function: Callable[..., pl.LazyFrame], settings, main: FlowDataEngine) -> FlowDataEngine:
    """As ``_engine``, for a *frame_function* that makes other rows than *main* has: how many shows when it runs."""
    result = _engine(frame_function, settings, main)
    result.number_of_records = -1
    return result


def _matched_and_unmatched(
    frames_function: Callable[..., tuple[pl.LazyFrame, pl.LazyFrame]],
    settings,
    main: FlowDataEngine,
    right: FlowDataEngine,
) -> NamedOutputs:
    """The two lazy results of *frames_function* over *main* and *right*, each with a schema of its own."""
    schemas = [main._cached_polars_schema(), right._cached_polars_schema()]
    frames = frames_function(main.data_frame.lazy(), right.data_frame.lazy(), settings, *schemas)
    outputs = {}
    for index, name in enumerate(geospatial.MATCH_OUTPUTS):

        def derive(first: pl.LazyFrame, second: pl.LazyFrame, index: int = index) -> pl.LazyFrame:
            return frames_function(first, second, settings)[index]

        outputs[name] = FlowDataEngine(frames[index], number_of_records=-1, schema=_derived_schema(derive, main, right))
    return NamedOutputs(outputs)


class GeospatialBuildersMixin(GraphMixinBase):
    @with_history_capture(HistoryActionType.UPDATE_SETTINGS)
    def add_geo_create_points(self, settings: input_schema.NodeGeoCreatePoints) -> "FlowGraph":
        """Adds a node that makes a point geometry per row from an x and a y column.

        Args:
            settings: The create-points node configuration.

        Returns:
            The `FlowGraph` instance for method chaining.
        """

        def _func(fl: FlowDataEngine) -> FlowDataEngine:
            return _engine(geospatial.geo_create_points_frame, settings.geo_create_points_input, fl)

        self.add_node_step(
            node_id=settings.node_id,
            function=_func,
            node_type="geo_create_points",
            setting_input=settings,
            input_node_ids=[settings.depending_on_id],
        )
        return self

    @with_history_capture(HistoryActionType.UPDATE_SETTINGS)
    def add_geo_buffer(self, settings: input_schema.NodeGeoBuffer) -> "FlowGraph":
        """Adds a node that draws a polygon around every geometry at a distance.

        Args:
            settings: The buffer node configuration.

        Returns:
            The `FlowGraph` instance for method chaining.
        """

        def _func(fl: FlowDataEngine) -> FlowDataEngine:
            return _engine(geospatial.geo_buffer_frame, settings.geo_buffer_input, fl)

        self.add_node_step(
            node_id=settings.node_id,
            function=_func,
            node_type="geo_buffer",
            setting_input=settings,
            input_node_ids=[settings.depending_on_id],
        )
        return self

    @with_history_capture(HistoryActionType.UPDATE_SETTINGS)
    def add_geo_distance(self, settings: input_schema.NodeGeoDistance) -> "FlowGraph":
        """Adds a node that measures the distance between two geometry columns of the same row.

        Args:
            settings: The distance node configuration.

        Returns:
            The `FlowGraph` instance for method chaining.
        """

        def _func(fl: FlowDataEngine) -> FlowDataEngine:
            return _engine(geospatial.geo_distance_frame, settings.geo_distance_input, fl)

        self.add_node_step(
            node_id=settings.node_id,
            function=_func,
            node_type="geo_distance",
            setting_input=settings,
            input_node_ids=[settings.depending_on_id],
        )
        return self

    @with_history_capture(HistoryActionType.UPDATE_SETTINGS)
    def add_geo_spatial_info(self, settings: input_schema.NodeGeoSpatialInfo) -> "FlowGraph":
        """Adds a node that measures a geometry column: area, length, centroid, bounding box and point count.

        Args:
            settings: The spatial-info node configuration.

        Returns:
            The `FlowGraph` instance for method chaining.
        """

        def _func(fl: FlowDataEngine) -> FlowDataEngine:
            return _engine(geospatial.geo_spatial_info_frame, settings.geo_spatial_info_input, fl)

        self.add_node_step(
            node_id=settings.node_id,
            function=_func,
            node_type="geo_spatial_info",
            setting_input=settings,
            input_node_ids=[settings.depending_on_id],
        )
        return self

    @with_history_capture(HistoryActionType.UPDATE_SETTINGS)
    def add_geo_spatial_match(self, settings: input_schema.NodeGeoSpatialMatch) -> "FlowGraph":
        """Adds a node that matches its first input (target) to its second (universe) on how their geometries relate.

        It has two outputs: each matching pair, the target's columns followed by the universe's, and the target
        rows that matched nothing, unchanged.

        Args:
            settings: The spatial-match node configuration.

        Returns:
            The `FlowGraph` instance for method chaining.
        """

        def _func(main: FlowDataEngine, right: FlowDataEngine) -> NamedOutputs:
            return _matched_and_unmatched(
                geospatial.geo_spatial_match_frames, settings.geo_spatial_match_input, main, right
            )

        self.add_node_step(
            node_id=settings.node_id,
            function=_func,
            input_columns=[],
            node_type="geo_spatial_match",
            setting_input=settings,
            input_node_ids=settings.depending_on_ids,
        )
        return self

    @with_history_capture(HistoryActionType.UPDATE_SETTINGS)
    def add_geo_find_nearest(self, settings: input_schema.NodeGeoFindNearest) -> "FlowGraph":
        """Adds a node that finds, for every row of its first input (target), the nearest rows of its second (universe).

        It has two outputs: each target row with its nearest universe rows, and the target rows with none, unchanged.

        Args:
            settings: The find-nearest node configuration.

        Returns:
            The `FlowGraph` instance for method chaining.
        """

        def _func(main: FlowDataEngine, right: FlowDataEngine) -> NamedOutputs:
            return _matched_and_unmatched(
                geospatial.geo_find_nearest_frames, settings.geo_find_nearest_input, main, right
            )

        self.add_node_step(
            node_id=settings.node_id,
            function=_func,
            input_columns=[],
            node_type="geo_find_nearest",
            setting_input=settings,
            input_node_ids=settings.depending_on_ids,
        )
        return self

    @with_history_capture(HistoryActionType.UPDATE_SETTINGS)
    def add_geo_generalize(self, settings: input_schema.NodeGeoGeneralize) -> "FlowGraph":
        """Adds a node that draws lines and polygons with fewer points.

        Args:
            settings: The generalize node configuration.

        Returns:
            The `FlowGraph` instance for method chaining.
        """

        def _func(fl: FlowDataEngine) -> FlowDataEngine:
            return _engine(geospatial.geo_generalize_frame, settings.geo_generalize_input, fl)

        self.add_node_step(
            node_id=settings.node_id,
            function=_func,
            node_type="geo_generalize",
            setting_input=settings,
            input_node_ids=[settings.depending_on_id],
        )
        return self

    @with_history_capture(HistoryActionType.UPDATE_SETTINGS)
    def add_geo_spatial_process(self, settings: input_schema.NodeGeoSpatialProcess) -> "FlowGraph":
        """Adds a node that makes one shape out of the polygons in two columns.

        Args:
            settings: The spatial-process node configuration.

        Returns:
            The `FlowGraph` instance for method chaining.
        """

        def _func(fl: FlowDataEngine) -> FlowDataEngine:
            return _engine(geospatial.geo_spatial_process_frame, settings.geo_spatial_process_input, fl)

        self.add_node_step(
            node_id=settings.node_id,
            function=_func,
            node_type="geo_spatial_process",
            setting_input=settings,
            input_node_ids=[settings.depending_on_id],
        )
        return self

    @with_history_capture(HistoryActionType.UPDATE_SETTINGS)
    def add_geo_build_shapes(self, settings: input_schema.NodeGeoBuildShapes) -> "FlowGraph":
        """Adds a node that makes a polygon or a line out of the points of several rows.

        Args:
            settings: The build-shapes node configuration.

        Returns:
            The `FlowGraph` instance for method chaining.
        """

        def _func(fl: FlowDataEngine) -> FlowDataEngine:
            return _new_rows_engine(geospatial.geo_build_shapes_frame, settings.geo_build_shapes_input, fl)

        self.add_node_step(
            node_id=settings.node_id,
            function=_func,
            node_type="geo_build_shapes",
            setting_input=settings,
            input_node_ids=[settings.depending_on_id],
        )
        return self

    @with_history_capture(HistoryActionType.UPDATE_SETTINGS)
    def add_geo_make_grid(self, settings: input_schema.NodeGeoMakeGrid) -> "FlowGraph":
        """Adds a node that lays a grid of square cells over shapes, one row per cell.

        Args:
            settings: The make-grid node configuration.

        Returns:
            The `FlowGraph` instance for method chaining.
        """

        def _func(fl: FlowDataEngine) -> FlowDataEngine:
            return _new_rows_engine(geospatial.geo_make_grid_frame, settings.geo_make_grid_input, fl)

        self.add_node_step(
            node_id=settings.node_id,
            function=_func,
            node_type="geo_make_grid",
            setting_input=settings,
            input_node_ids=[settings.depending_on_id],
        )
        return self
