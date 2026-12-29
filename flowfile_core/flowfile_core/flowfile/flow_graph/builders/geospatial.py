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


def _engine(frame_function: Callable[..., pl.LazyFrame], settings, *inputs: FlowDataEngine) -> FlowDataEngine:
    """The lazy result of *frame_function* over *inputs*, built from their cached schemas so no input plan is resolved.

    Every frame function in ``flow_data_engine.geospatial`` takes its frames, then its settings, then a schema per
    frame.
    """
    schemas = [engine._cached_polars_schema() for engine in inputs]
    frames = [engine.data_frame.lazy() for engine in inputs]
    return FlowDataEngine(
        frame_function(*frames, settings, *schemas),
        number_of_records=-1,
        schema=_derived_schema(lambda *empty: frame_function(*empty, settings), *inputs),
    )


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
        match = settings.geo_spatial_match_input

        def _func(main: FlowDataEngine, right: FlowDataEngine) -> NamedOutputs:
            schemas = [main._cached_polars_schema(), right._cached_polars_schema()]
            frames = geospatial.geo_spatial_match_frames(
                main.data_frame.lazy(), right.data_frame.lazy(), match, *schemas
            )
            outputs = {}
            for index, name in enumerate(("matched", "unmatched")):

                def derive(first: pl.LazyFrame, second: pl.LazyFrame, index: int = index) -> pl.LazyFrame:
                    return geospatial.geo_spatial_match_frames(first, second, match)[index]

                outputs[name] = FlowDataEngine(
                    frames[index], number_of_records=-1, schema=_derived_schema(derive, main, right)
                )
            return NamedOutputs(outputs)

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
        """Adds a node that finds, for every row of its first input, the nearest rows of its second.

        Args:
            settings: The find-nearest node configuration.

        Returns:
            The `FlowGraph` instance for method chaining.
        """

        def _func(main: FlowDataEngine, right: FlowDataEngine) -> FlowDataEngine:
            return _engine(geospatial.geo_find_nearest_frame, settings.geo_find_nearest_input, main, right)

        self.add_node_step(
            node_id=settings.node_id,
            function=_func,
            input_columns=[],
            node_type="geo_find_nearest",
            setting_input=settings,
            input_node_ids=settings.depending_on_ids,
        )
        return self
