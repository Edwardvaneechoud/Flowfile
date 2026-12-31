"""Enum companions and ``Literal`` types for the string choices of the native node classes.

Every string-choice parameter is typed with a ``Literal`` (IDE completion) and also accepts
the matching ``(str, Enum)`` member; ``_literal`` normalises either form before a settings
model is built. ``NodeTypeLiteral`` and ``NodeType`` are written out by hand because the stub
generator copies source text; tests pin every set against core so they cannot drift.
"""

from enum import Enum
from typing import Any, Literal, TypeAlias

from flowfile_core.flowfile import param_types
from flowfile_core.schemas import transform_schema

GateOperatorLiteral: TypeAlias = transform_schema.GateOperator
ParamTypeLiteral: TypeAlias = param_types.ParamType


class GateOperator(str, Enum):
    """Operators of a parameter-mode gate condition."""

    EQUALS = "equals"
    NOT_EQUALS = "not_equals"
    IN = "in"
    NOT_IN = "not_in"
    IS_TRUE = "is_true"
    IS_FALSE = "is_false"
    IS_SET = "is_set"


class ParamType(str, Enum):
    """Types of a flow parameter."""

    STRING = "string"
    INTEGER = "integer"
    FLOAT = "float"
    BOOLEAN = "boolean"
    ENUM = "enum"


class NodeType(str, Enum):
    """Every built-in node type the canvas can place."""

    MANUAL_INPUT = "manual_input"
    FILTER = "filter"
    FORMULA = "formula"
    MULTI_FIELD_FORMULA = "multi_field_formula"
    DYNAMIC_RENAME = "dynamic_rename"
    DATA_CLEANSING = "data_cleansing"
    SELECT = "select"
    SORT = "sort"
    RECORD_ID = "record_id"
    SAMPLE = "sample"
    RANDOM_SPLIT = "random_split"
    UNIQUE = "unique"
    GROUP_BY = "group_by"
    WINDOW_FUNCTIONS = "window_functions"
    PIVOT = "pivot"
    UNPIVOT = "unpivot"
    TEXT_TO_ROWS = "text_to_rows"
    GRAPH_SOLVER = "graph_solver"
    EXPLODE_HIERARCHY = "explode_hierarchy"
    GEO_CREATE_POINTS = "geo_create_points"
    GEO_BUFFER = "geo_buffer"
    GEO_SPATIAL_INFO = "geo_spatial_info"
    GEO_DISTANCE = "geo_distance"
    GEO_SPATIAL_MATCH = "geo_spatial_match"
    GEO_FIND_NEAREST = "geo_find_nearest"
    GEO_GENERALIZE = "geo_generalize"
    GEO_SPATIAL_PROCESS = "geo_spatial_process"
    GEO_BUILD_SHAPES = "geo_build_shapes"
    GEO_MAKE_GRID = "geo_make_grid"
    PYTHON_SCRIPT = "python_script"
    POLARS_CODE = "polars_code"
    SQL_QUERY = "sql_query"
    JOIN = "join"
    CROSS_JOIN = "cross_join"
    FUZZY_MATCH = "fuzzy_match"
    RECORD_COUNT = "record_count"
    EXPLORE_DATA = "explore_data"
    UNION = "union"
    GATE = "gate"
    OUTPUT = "output"
    API_RESPONSE = "api_response"
    READ = "read"
    LIST_FILES = "list_files"
    DATABASE_READER = "database_reader"
    DATABASE_WRITER = "database_writer"
    CLOUD_STORAGE_READER = "cloud_storage_reader"
    CLOUD_STORAGE_WRITER = "cloud_storage_writer"
    CATALOG_READER = "catalog_reader"
    CATALOG_WRITER = "catalog_writer"
    KAFKA_SOURCE = "kafka_source"
    GOOGLE_ANALYTICS_READER = "google_analytics_reader"
    REST_API_READER = "rest_api_reader"
    EXTERNAL_SOURCE = "external_source"
    TRAIN_MODEL = "train_model"
    APPLY_MODEL = "apply_model"
    EVALUATE_MODEL = "evaluate_model"
    WAIT_FOR = "wait_for"
    FLOW_INPUT = "flow_input"
    FLOW_OUTPUT = "flow_output"
    RUN_FLOW = "run_flow"


NodeTypeLiteral: TypeAlias = Literal[
    "manual_input",
    "filter",
    "formula",
    "multi_field_formula",
    "dynamic_rename",
    "data_cleansing",
    "select",
    "sort",
    "record_id",
    "sample",
    "random_split",
    "unique",
    "group_by",
    "window_functions",
    "pivot",
    "unpivot",
    "text_to_rows",
    "graph_solver",
    "explode_hierarchy",
    "geo_create_points",
    "geo_buffer",
    "geo_spatial_info",
    "geo_distance",
    "geo_spatial_match",
    "geo_find_nearest",
    "geo_generalize",
    "geo_spatial_process",
    "geo_build_shapes",
    "geo_make_grid",
    "python_script",
    "polars_code",
    "sql_query",
    "join",
    "cross_join",
    "fuzzy_match",
    "record_count",
    "explore_data",
    "union",
    "gate",
    "output",
    "api_response",
    "read",
    "list_files",
    "database_reader",
    "database_writer",
    "cloud_storage_reader",
    "cloud_storage_writer",
    "catalog_reader",
    "catalog_writer",
    "kafka_source",
    "google_analytics_reader",
    "rest_api_reader",
    "external_source",
    "train_model",
    "apply_model",
    "evaluate_model",
    "wait_for",
    "flow_input",
    "flow_output",
    "run_flow",
]


def _literal(value: Any) -> Any:
    """The plain value of an enum member; any other value unchanged."""
    return getattr(value, "value", value)
