from enum import Enum
from typing import Annotated, Any, ClassVar, Literal, NamedTuple

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    SerializationInfo,
    SerializerFunctionWrapHandler,
    ValidationInfo,
    computed_field,
    field_serializer,
    field_validator,
    model_serializer,
)

from flowfile_core.configs import settings
from flowfile_core.flowfile.execution.registry import LOCAL_BACKEND_ID, default_backend_id
from flowfile_core.flowfile.node_designer.state import ArtifactDecl
from flowfile_core.flowfile.param_types import FlowParameter  # noqa: F401 - re-exported; historical home
from flowfile_core.flowfile.utils import create_unique_id
from flowfile_core.schemas import input_schema

ExecutionModeLiteral = Literal["Development", "Performance"]
ExecutionLocationsLiteral = str

# Type literals for classifying nodes.
NodeTypeLiteral = Literal["input", "output", "process"]
TransformTypeLiteral = Literal["narrow", "wide", "other"]
LazinessLiteral = Literal["lazy", "eager", "conditional"]
_custom_node_store_cache = None

NODE_TYPE_TO_SETTINGS_CLASS = {
    "manual_input": input_schema.NodeManualInput,
    "filter": input_schema.NodeFilter,
    "formula": input_schema.NodeFormula,
    "multi_field_formula": input_schema.NodeMultiFieldFormula,
    "dynamic_rename": input_schema.NodeDynamicRename,
    "data_cleansing": input_schema.NodeDataCleansing,
    "select": input_schema.NodeSelect,
    "sort": input_schema.NodeSort,
    "record_id": input_schema.NodeRecordId,
    "sample": input_schema.NodeSample,
    "random_split": input_schema.NodeRandomSplit,
    "unique": input_schema.NodeUnique,
    "group_by": input_schema.NodeGroupBy,
    "window_functions": input_schema.NodeWindowFunctions,
    "pivot": input_schema.NodePivot,
    "unpivot": input_schema.NodeUnpivot,
    "text_to_rows": input_schema.NodeTextToRows,
    "graph_solver": input_schema.NodeGraphSolver,
    "explode_hierarchy": input_schema.NodeExplodeHierarchy,
    "geo_create_points": input_schema.NodeGeoCreatePoints,
    "geo_buffer": input_schema.NodeGeoBuffer,
    "geo_spatial_info": input_schema.NodeGeoSpatialInfo,
    "geo_distance": input_schema.NodeGeoDistance,
    "geo_spatial_match": input_schema.NodeGeoSpatialMatch,
    "geo_find_nearest": input_schema.NodeGeoFindNearest,
    "geo_generalize": input_schema.NodeGeoGeneralize,
    "geo_spatial_process": input_schema.NodeGeoSpatialProcess,
    "geo_build_shapes": input_schema.NodeGeoBuildShapes,
    "geo_make_grid": input_schema.NodeGeoMakeGrid,
    "python_script": input_schema.NodePythonScript,
    "polars_code": input_schema.NodePolarsCode,
    "sql_query": input_schema.NodeSqlQuery,
    "join": input_schema.NodeJoin,
    "cross_join": input_schema.NodeCrossJoin,
    "fuzzy_match": input_schema.NodeFuzzyMatch,
    "record_count": input_schema.NodeRecordCount,
    "explore_data": input_schema.NodeExploreData,
    "union": input_schema.NodeUnion,
    "gate": input_schema.NodeGate,
    "output": input_schema.NodeOutput,
    "api_response": input_schema.NodeApiResponse,
    "read": input_schema.NodeRead,
    "list_files": input_schema.NodeListFiles,
    "database_reader": input_schema.NodeDatabaseReader,
    "database_writer": input_schema.NodeDatabaseWriter,
    "cloud_storage_reader": input_schema.NodeCloudStorageReader,
    "cloud_storage_writer": input_schema.NodeCloudStorageWriter,
    "catalog_reader": input_schema.NodeCatalogReader,
    "catalog_writer": input_schema.NodeCatalogWriter,
    "kafka_source": input_schema.NodeKafkaSource,
    "google_analytics_reader": input_schema.NodeGoogleAnalyticsReader,
    "rest_api_reader": input_schema.NodeRestApiReader,
    "external_source": input_schema.NodeExternalSource,
    "promise": input_schema.NodePromise,
    "user_defined": input_schema.UserDefinedNode,
    "train_model": input_schema.NodeTrainModel,
    "apply_model": input_schema.NodeApplyModel,
    "evaluate_model": input_schema.NodeEvaluateModel,
    "wait_for": input_schema.NodeWaitFor,
    "flow_input": input_schema.NodeFlowInput,
    "flow_output": input_schema.NodeFlowOutput,
    "run_flow": input_schema.NodeRunFlow,
}


def get_global_execution_location() -> ExecutionLocationsLiteral:
    """The execution location a flow gets by default with ``FLOWFILE_COMPUTE_PROTOCOL`` off.

    ``"local"`` when ``registry.default_backend_id()`` is ``local``, else ``"remote"``.
    """
    return "local" if default_backend_id() == LOCAL_BACKEND_ID else "remote"


def default_execution_location() -> ExecutionLocationsLiteral:
    """The execution location a flow gets when none is given.

    ``"auto"`` with ``FLOWFILE_COMPUTE_PROTOCOL`` on, so the flow runs on whatever the default backend is when its
    context is made; ``get_global_execution_location()`` with it off.
    """
    return "auto" if settings.FLOWFILE_COMPUTE_PROTOCOL else get_global_execution_location()


def loaded_execution_location(saved: ExecutionLocationsLiteral) -> ExecutionLocationsLiteral:
    """The execution location a flow file saved with ``saved`` opens with.

    With ``FLOWFILE_COMPUTE_PROTOCOL`` on, a saved ``"local"`` or ``"remote"`` opens as ``"auto"``. Anything else,
    and any value with the flag off, opens as saved.
    """
    if settings.FLOWFILE_COMPUTE_PROTOCOL and saved in ("local", "remote"):
        return "auto"
    return saved


def _get_custom_node_store():
    """Lazy load CUSTOM_NODE_STORE once and cache it."""
    global _custom_node_store_cache
    if _custom_node_store_cache is None:
        from flowfile_core.configs.node_store import CUSTOM_NODE_STORE

        _custom_node_store_cache = CUSTOM_NODE_STORE
    return _custom_node_store_cache


def get_settings_class_for_node_type(node_type: str, setting_data: dict | None = None):
    """Get the settings class for a node type, supporting both standard and user-defined nodes.

    ``setting_data`` (the raw stored settings dict, when available) lets flows
    referencing a custom node that is missing from the store still resolve to
    ``UserDefinedNode`` instead of failing as an unknown type.
    """
    # Built-in schemas never serialize ``is_user_defined``, so the marker wins over a colliding key.
    if isinstance(setting_data, dict) and setting_data.get("is_user_defined"):
        return input_schema.UserDefinedNode
    model_class = NODE_TYPE_TO_SETTINGS_CLASS.get(node_type)
    if model_class is not None:
        return model_class
    if node_type in _get_custom_node_store():
        return input_schema.UserDefinedNode
    if isinstance(setting_data, dict) and "settings" in setting_data:
        return input_schema.UserDefinedNode
    return None


def is_valid_execution_location_in_current_global_settings(execution_location: ExecutionLocationsLiteral) -> bool:
    return not (get_global_execution_location() == "local" and execution_location == "remote")


def get_prio_execution_location(
    local_execution_location: ExecutionLocationsLiteral, global_execution_location: ExecutionLocationsLiteral
) -> ExecutionLocationsLiteral:
    if local_execution_location == global_execution_location:
        return local_execution_location
    elif global_execution_location == "local" and local_execution_location == "remote":
        return "local"
    else:
        return local_execution_location


class HubOrigin(BaseModel):
    """Where a flow document came from on a hub, kept in the document so it travels with the file.

    ``version`` is the hub version this document was checked out from or published as last; the next
    publish sends it as its base, which is how the hub tells a publish from a stale copy apart.
    """

    hub_url: str
    flow_uuid: str
    version: int


class FlowGraphConfig(BaseModel):
    """
    Configuration model for a flow graph's basic properties.

    Attributes:
        flow_id (int): Unique identifier for the flow.
        description (Optional[str]): A description of the flow.
        save_location (Optional[str]): The location where the flow is saved.
        name (str): The name of the flow.
        path (str): The file path associated with the flow.
        execution_mode (ExecutionModeLiteral): The mode of execution ('Development' or 'Performance').
        execution_location (ExecutionLocationsLiteral): The backend the flow runs on: 'auto' (the default
            backend) or a backend id ('local', 'worker', 'worker:<name>'). 'remote' is the legacy alias of 'auto'.
        max_parallel_workers (int): Maximum number of threads used for parallel node execution within a
            stage. Set to 1 to disable parallelism. Defaults to 4.
        parameters (list[FlowParameter]): Flow-level parameters referenceable via ${name} syntax.
        hub_origin (Optional[HubOrigin]): The hub flow and version this document came from, if any.
    """

    flow_id: int = Field(default_factory=create_unique_id, description="Unique identifier for the flow.")
    description: str | None = None
    save_location: str | None = None
    name: str = ""
    path: str = ""
    source_registration_id: int | None = Field(
        default=None,
        description="Catalog registration ID when running a registered flow.",
    )
    execution_mode: ExecutionModeLiteral = "Performance"
    execution_location: ExecutionLocationsLiteral = Field(default_factory=default_execution_location)
    max_parallel_workers: int = Field(default=4, ge=1, description="Max threads for parallel node execution.")
    parameters: list[FlowParameter] = Field(default_factory=list, description="Flow-level parameters.")
    hub_origin: HubOrigin | None = None

    @field_validator("execution_mode", mode="before")
    @classmethod
    def validate_execution_mode(cls, v: str) -> ExecutionModeLiteral:
        if v not in ("Development", "Performance"):
            return "Performance"
        return v

    @field_validator("execution_location", mode="before")
    def validate_and_set_execution_location(cls, v: ExecutionLocationsLiteral | None) -> ExecutionLocationsLiteral:
        """
        Validates and sets the execution location.
        1.  **If `None`, `""` or `"auto"` is provided**: It is `default_execution_location()`.
        2.  **If another value is provided**: It checks if the value is compatible with the global
            settings. If not (e.g., requesting 'remote' when only 'local' is possible),
            it corrects the value to a compatible one. A backend id passes unchanged.
        """
        if v is None or v == "" or v == "auto":
            return default_execution_location()

        return get_prio_execution_location(v, get_global_execution_location())


class FlowSettings(FlowGraphConfig):
    """
    Extends FlowGraphConfig with additional operational settings for a flow.

    Attributes:
        auto_save (bool): Flag to enable or disable automatic saving.
        modified_on (Optional[float]): Timestamp of the last modification.
        show_detailed_progress (bool): Flag to show detailed progress during execution.
        show_edge_labels (bool): Flag to show or hide named edge labels on connections.
        is_running (bool): Indicates if the flow is currently running.
        is_canceled (bool): Indicates if the flow execution has been canceled.
        track_history (bool): Flag to enable or disable undo/redo history tracking.
        validate_settings (bool): Flag to warn on nodes whose settings reference missing input columns.
    """

    auto_save: bool = False
    modified_on: float | None = None
    show_detailed_progress: bool = True
    show_edge_labels: bool = False
    is_running: bool = False
    is_canceled: bool = False
    track_history: bool = True
    validate_settings: bool = True

    @classmethod
    def from_flow_settings_input(cls, flow_graph_config: FlowGraphConfig):
        """
        Creates a FlowSettings instance from a FlowGraphConfig instance.

        :param flow_graph_config: The base flow graph configuration.
        :return: A new instance of FlowSettings with data from flow_graph_config.
        """
        return cls.model_validate(flow_graph_config.model_dump())


class FlowSettingsResponse(FlowSettings):
    """FlowSettings plus runtime-only fields for API responses. Not persisted."""

    has_unsaved_changes: bool = False
    display_name: str | None = None
    save_note: str | None = None
    working_copy: bool = False


class RawLogInput(BaseModel):
    """
    Schema for a raw log message.

    Attributes:
        flowfile_flow_id (int): The ID of the flow that generated the log.
        log_message (str): The content of the log message.
        log_type (Literal["INFO", "WARNING", "ERROR"]): The type of log.
        node_id (int | str | None): Optional node ID to attribute the log to.
        extra (Optional[dict]): Extra context data for the log.
    """

    flowfile_flow_id: int
    log_message: str
    log_type: Literal["INFO", "WARNING", "ERROR"]
    node_id: int | str | None = None
    extra: dict | None = None


class FlowfileSettings(BaseModel):
    """Settings for flowfile serialization (YAML/JSON).

    Excludes runtime state fields like is_running, is_canceled, modified_on. ``execution_location`` is saved as the
    flow has it; ``loaded_execution_location`` decides what it opens as.
    """

    description: str | None = None
    execution_mode: ExecutionModeLiteral = "Performance"
    execution_location: ExecutionLocationsLiteral = "local"
    auto_save: bool = False
    show_detailed_progress: bool = True
    validate_settings: bool = True
    max_parallel_workers: int = Field(default=4, ge=1)
    source_registration_id: int | None = None
    parameters: list[FlowParameter] = Field(default_factory=list, description="Flow-level parameters.")
    hub_origin: HubOrigin | None = None
    merge_conflicts: dict[str, Any] | None = Field(
        default=None,
        description="The merge conflicts the flow holds (a shared.flow_merge.conflict wrapper without 'merged').",
    )

    @field_validator("execution_mode", mode="before")
    @classmethod
    def validate_execution_mode(cls, v: str) -> ExecutionModeLiteral:
        if v not in ("Development", "Performance"):
            return "Performance"
        return v

    @model_serializer(mode="wrap")
    def _omit_unset_origin(self, handler: SerializerFunctionWrapHandler):
        """A flow that came from no hub, or holds no merge conflict, is saved without ``hub_origin`` or
        ``merge_conflicts``, as before the fields existed."""
        data = handler(self)
        for key in ("hub_origin", "merge_conflicts"):
            if data.get(key) is None:
                data.pop(key, None)
        return data


def _without_local_source(value, data: dict) -> dict:
    """A catalog reader or writer of this Flowfile's own catalog is saved without ``source``, as before the field
    existed; one of a catalog elsewhere keeps it."""
    if isinstance(value, input_schema.NodeCatalogReader):
        settings = data
    elif isinstance(value, input_schema.NodeCatalogWriter):
        settings = data.get("catalog_write_settings")
    else:
        return data
    if isinstance(settings, dict) and settings.get("source") == "local":
        del settings["source"]
    return data


class FlowfileInputConnection(BaseModel):
    """One keyed input edge of a dynamic-input node (per-edge target handle).

    Only nodes whose template sets ``dynamic_inputs`` serialize these; the same
    upstream node may legitimately appear twice with different handles.
    """

    from_id: int
    input_handle: str
    source_handle: str = "output-0"


class FlowfileNode(BaseModel):
    """Node representation for flowfile serialization (YAML/JSON).

    ``description`` is the rendered canvas text: the user's, else the auto-generated one.
    ``description_is_auto_generated`` records which of the two it is, so an undo snapshot
    restores a typed description even when it equals the auto text. It is emitted only by
    python-mode dumps of a live graph (the in-memory history snapshots, which are python-mode
    anyway so secrets survive); JSON dumps (saved files, share links, run snapshots) omit it,
    which keeps the on-disk format unchanged and leaves file loads to compare the text with
    the auto text.
    """

    id: int
    type: str
    is_start_node: bool = False
    description: str | None = ""
    description_is_auto_generated: bool | None = None
    node_reference: str | None = None  # Unique reference identifier for code generation
    x_position: int | None = 0
    y_position: int | None = 0
    group_id: int | None = None  # Visual group this node belongs to (organizational only)
    left_input_id: int | None = None
    right_input_id: int | None = None
    input_ids: list[int] | None = Field(default_factory=list)
    outputs: list[int] | None = Field(default_factory=list)
    # Source handle per entry of ``outputs``; older flowfiles omit it and loaders read "output-0".
    output_handles: list[str] | None = None
    # Keyed edges for dynamic-input nodes; None for every other node type.
    input_connections: list[FlowfileInputConnection] | None = None
    setting_input: Any | None = None

    _setting_input_exclude: ClassVar[set] = {
        "flow_id",
        "node_id",
        "pos_x",
        "pos_y",
        "group_id",
        "is_setup",
        "description",
        "node_reference",
        "user_id",
        "is_flow_output",
        "is_user_defined",
        "depending_on_id",
        "depending_on_ids",
    }

    @field_serializer("setting_input")
    def serialize_setting_input(self, value, _info):
        if value is None:
            return None
        if isinstance(value, input_schema.NodePromise):
            return None
        if isinstance(value, dict):
            return value
        if hasattr(value, "to_yaml_dict"):
            return value.to_yaml_dict()
        if isinstance(value, input_schema.UserDefinedNode):
            # The marker lets the flow reopen once the node type is no longer installed.
            data = value.model_dump(exclude=self._setting_input_exclude)
            data["is_user_defined"] = True
            return data
        return _without_local_source(value, value.model_dump(exclude=self._setting_input_exclude))

    @model_serializer(mode="wrap")
    def _keep_description_provenance_in_memory(self, handler: SerializerFunctionWrapHandler, info: SerializationInfo):
        """Drop ``description_is_auto_generated`` from JSON dumps and whenever it is unset.

        Deliberately unannotated: a return annotation would replace the model's serialization JSON schema.
        """
        data = handler(self)
        if info.mode_is_json() or self.description_is_auto_generated is None:
            data.pop("description_is_auto_generated", None)
        return data


# Allowed group tints. Single source of truth — mirrored by the frontend `GroupColor` union.
GroupColor = Literal["slate", "blue", "green", "amber", "rose", "violet", "cyan"]


class GroupBounds(NamedTuple):
    """Axis-aligned bounds of a group box, in absolute canvas coordinates."""

    x: float
    y: float
    width: float
    height: float


class _GroupFields(BaseModel):
    """Shared fields for the runtime and serialization group models (one definition, zero drift).

    Groups are purely visual containers; they have no effect on execution or the DAG.
    """

    id: int
    name: str = "Group"
    color: GroupColor | None = None  # None -> frontend default tint
    x_position: float = 0.0
    y_position: float = 0.0
    width: float = 400.0
    height: float = 250.0
    collapsed: bool = False  # whether the box is collapsed to a compact bar
    parent_group_id: int | None = None  # reserved for future nesting; unused in v1


class GroupInformation(_GroupFields):
    """Runtime representation of a visual node group (stored in FlowGraph._groups)."""


class FlowfileGroup(_GroupFields):
    """Serialized representation of a visual node group (YAML/JSON)."""


class _CommentFields(BaseModel):
    """Shared fields for the runtime and serialization comment models (one definition, zero drift).

    Comments are free-floating text notes on the canvas (the Alteryx "Comment" tool). They
    are not nodes: they have no inputs, outputs, settings or effect on execution.
    """

    id: int
    text: str = ""
    x_position: float = 0.0
    y_position: float = 0.0
    width: float = 240.0
    height: float = 120.0


class CommentInformation(_CommentFields):
    """Runtime representation of a canvas comment (stored in FlowGraph._comments)."""


class FlowfileComment(_CommentFields):
    """Serialized representation of a canvas comment (YAML/JSON)."""


class FlowfileData(BaseModel):
    """Root model for flowfile serialization (YAML/JSON)."""

    flowfile_version: str
    flowfile_id: int
    flowfile_name: str
    flowfile_settings: FlowfileSettings
    nodes: list[FlowfileNode]
    groups: list[FlowfileGroup] = Field(default_factory=list)
    comments: list[FlowfileComment] = Field(default_factory=list)


class NodeTag(str, Enum):
    """Controlled vocabulary of palette search keywords.

    Matched (case-insensitive substring) against the user's query in the node palette so a
    node surfaces by concept, format, or tool rather than only its display name
    (e.g. "s3" -> cloud reader/writer, "sum" -> formula and group by). As a ``str`` enum each
    member serializes to its plain string value for the frontend.
    """

    # File formats & local IO
    CSV = "csv"
    EXCEL = "excel"
    PARQUET = "parquet"
    JSON = "json"
    FILE = "file"
    READ = "read"
    WRITE = "write"
    IMPORT = "import"
    EXPORT = "export"
    SAVE = "save"
    DELTA = "delta"
    FOLDER = "folder"
    DIRECTORY = "directory"
    LIST_FILES = "list files"
    METADATA = "metadata"

    # Connectivity & APIs
    API = "api"
    REST = "rest"
    HTTP = "http"
    EXTERNAL = "external"
    RESPONSE = "response"
    PAGINATION = "pagination"

    # Databases
    DATABASE = "database"
    SQL = "sql"
    QUERY = "query"
    TABLE = "table"
    POSTGRES = "postgres"
    MYSQL = "mysql"
    SQL_SERVER = "sql server"
    SNOWFLAKE = "snowflake"
    ORACLE = "oracle"
    SQLITE = "sqlite"
    REDSHIFT = "redshift"
    BIGQUERY = "bigquery"

    # Cloud storage
    S3 = "s3"
    AWS = "aws"
    AZURE = "azure"
    ADLS = "adls"
    GCS = "gcs"
    BLOB = "blob"
    BUCKET = "bucket"
    CLOUD = "cloud"

    # Catalog / lakehouse
    CATALOG = "catalog"
    LAKEHOUSE = "lakehouse"
    TIME_TRAVEL = "time travel"

    # Streaming
    KAFKA = "kafka"
    REDPANDA = "redpanda"
    STREAMING = "streaming"
    TOPIC = "topic"

    # Analytics sources
    GOOGLE_ANALYTICS = "google analytics"
    GA4 = "ga4"
    ANALYTICS = "analytics"

    # Data entry
    MANUAL = "manual"
    PASTE = "paste"
    INPUT = "input"

    # Column shaping
    SELECT = "select"
    COLUMNS = "columns"
    RENAME = "rename"
    REORDER = "reorder"
    PROJECTION = "projection"

    # Row selection
    FILTER = "filter"
    WHERE = "where"
    SUBSET = "subset"
    SAMPLE = "sample"
    LIMIT = "limit"
    HEAD = "head"

    # Formula / compute
    FORMULA = "formula"
    EXPRESSION = "expression"
    CALCULATE = "calculate"
    MATH = "math"
    CONCAT = "concat"
    TRANSFORM = "transform"

    # Data quality & cleansing
    CLEAN = "clean"
    CLEANSE = "cleanse"
    TRIM = "trim"
    WHITESPACE = "whitespace"
    NULLS = "nulls"

    # Aggregation
    GROUP_BY = "group by"
    AGGREGATE = "aggregate"
    SUM = "sum"
    MEAN = "mean"
    AVERAGE = "average"
    COUNT = "count"
    MIN = "min"
    MAX = "max"
    MEDIAN = "median"
    SUMMARIZE = "summarize"
    RECORD_COUNT = "record count"
    ROWS = "rows"

    # Window functions
    WINDOW = "window"
    ROLLING = "rolling"
    CUMULATIVE = "cumulative"
    RANK = "rank"
    PARTITION = "partition"
    LAG = "lag"
    LEAD = "lead"

    # Joins & combine
    JOIN = "join"
    MERGE = "merge"
    LOOKUP = "lookup"
    VLOOKUP = "vlookup"
    INNER = "inner"
    OUTER = "outer"
    CROSS_JOIN = "cross join"
    CARTESIAN = "cartesian"
    FUZZY = "fuzzy"
    SIMILARITY = "similarity"
    LEVENSHTEIN = "levenshtein"
    UNION = "union"
    APPEND = "append"
    WAIT = "wait"
    DEPENDENCY = "dependency"
    GATE = "gate"
    CONDITION = "condition"
    CONDITIONAL = "conditional"
    IF = "if"
    ELSE = "else"
    SWITCH = "switch"
    BRANCH = "branch"
    SKIP = "skip"

    # Reshape
    PIVOT = "pivot"
    CROSSTAB = "crosstab"
    UNPIVOT = "unpivot"
    MELT = "melt"
    RESHAPE = "reshape"
    TEXT_TO_ROWS = "text to rows"
    SPLIT = "split"
    EXPLODE = "explode"

    # Deduplication
    UNIQUE = "unique"
    DEDUPE = "dedupe"
    DISTINCT = "distinct"
    DROP_DUPLICATES = "drop duplicates"

    # Graph
    GRAPH = "graph"
    NETWORK = "network"
    CLUSTER = "cluster"
    CONNECTED_COMPONENTS = "connected components"

    # Hierarchy
    HIERARCHY = "hierarchy"
    BOM = "bom"
    BILL_OF_MATERIALS = "bill of materials"
    ROLLUP = "rollup"
    TREE = "tree"

    # Spatial
    SPATIAL = "spatial"
    GEOSPATIAL = "geospatial"
    GEO = "geo"
    GEOMETRY = "geometry"
    GIS = "gis"
    MAP = "map"
    POINT = "point"
    LATITUDE = "latitude"
    LONGITUDE = "longitude"
    COORDINATES = "coordinates"
    BUFFER = "buffer"
    ZONE = "zone"
    TRADE_AREA = "trade area"
    AREA = "area"
    LENGTH = "length"
    CENTROID = "centroid"
    BOUNDING_BOX = "bounding box"
    DISTANCE = "distance"
    SPATIAL_JOIN = "spatial join"
    POINT_IN_POLYGON = "point in polygon"
    INTERSECTS = "intersects"
    NEAREST = "nearest"
    CLOSEST = "closest"
    SIMPLIFY = "simplify"
    OUTLINE = "outline"
    INTERSECTION = "intersection"
    OVERLAP = "overlap"
    CUT = "cut"
    LINE = "line"
    COMBINE = "combine"
    POLYGON = "polygon"
    CONVEX_HULL = "convex hull"
    GRID = "grid"
    CELL = "cell"
    TILE = "tile"

    # Identifiers & ordering
    RECORD_ID = "record id"
    ROW_NUMBER = "row number"
    INDEX = "index"
    SORT = "sort"
    ORDER = "order"
    ASCENDING = "ascending"
    DESCENDING = "descending"

    # Code
    POLARS = "polars"
    CODE = "code"
    PYTHON = "python"
    SCRIPT = "script"
    KERNEL = "kernel"
    CUSTOM = "custom"
    DATAFRAME = "dataframe"

    # Explore
    EXPLORE = "explore"
    PROFILE = "profile"
    PREVIEW = "preview"
    EDA = "eda"
    STATISTICS = "statistics"
    VISUALIZE = "visualize"
    BAR_CHART = "bar chart"
    INSIGHT = "insight"
    GRAPHS = "graphs"

    # Machine learning
    ML = "ml"
    MACHINE_LEARNING = "machine learning"
    TRAIN = "train"
    TEST = "test"
    MODEL = "model"
    REGRESSION = "regression"
    CLASSIFICATION = "classification"
    PREDICT = "predict"
    SCORE = "score"
    EVALUATE = "evaluate"
    METRICS = "metrics"


class NodeOutputPort(BaseModel):
    """An effective output handle."""

    id: str
    name: str | None = None


class NodePort(NodeOutputPort):
    """An effective input handle; readiness is not connect-time validation."""

    kind: Literal["data", "parameter"] = "data"
    required: bool = False
    multiple: bool = False
    hidden: bool = False


class NodeTemplate(BaseModel):
    """
    Defines the template for a node type, specifying its UI and functional characteristics.

    Attributes:
        name (str): The display name of the node.
        item (str): The unique identifier for the node type.
        input (int): The number of required input connections.
        output (int): The number of output connections.
        image (str): The filename of the icon for the node.
        multi (bool): Whether the node accepts multiple main input connections.
        node_group (str): The category group the node belongs to (e.g., 'input', 'transform').
        prod_ready (bool): Whether the node is considered production-ready.
        can_be_start (bool): Whether the node can be a starting point in a flow.
    """

    name: str
    item: str
    input: int
    output: int
    image: str
    multi: bool = False
    node_type: NodeTypeLiteral
    transform_type: TransformTypeLiteral
    node_group: str
    # Display name for dynamic (custom-category) palette groups; None for built-ins.
    node_group_label: str | None = None
    prod_ready: bool = True
    can_be_start: bool = False
    drawer_title: str = "Node title"
    drawer_intro: str = "Drawer into"
    custom_node: bool | None = False
    execution_environment: str | None = None
    dependencies: list[str] | None = None
    publishes: list[ArtifactDecl] | None = None
    laziness: LazinessLiteral = "eager"
    output_names: list[str] | None = None
    # Display-only names for the input handles ("input-{i}"); nothing reads them at execution time.
    input_labels: list[str] | None = None
    # Accepts min_inputs..input connections instead of exactly ``input`` (gate's optional control).
    min_inputs: int | None = None
    # Display-only: input indices the canvas draws as bottom "parameter" pips (gate's control input).
    control_input_indices: list[int] | None = None
    # Connections keyed by target handle instead of all onto input-0 (run_flow); see input_handles.py.
    dynamic_inputs: bool = False
    tags: list[NodeTag] = Field(default_factory=list)

    @computed_field
    @property
    def inputs(self) -> list[NodePort]:
        """Derive handles; input_names reserves index 0 for parameters (currently Run Flow)."""
        names = getattr(self, "input_names", None)
        if self.dynamic_inputs or names is not None:
            return [
                NodePort(id=f"input-{i}", name=name, kind="parameter" if i == 0 else "data", hidden=i == 0 and not name)
                for i, name in enumerate(names or [""])
            ]
        return [
            NodePort(
                id=f"input-{i}",
                name=self.input_labels[i] if self.input_labels and i < len(self.input_labels) else None,
                kind="parameter" if i in (self.control_input_indices or []) else "data",
                required=i < (self.min_inputs if self.min_inputs is not None else self.input),
                multiple=self.multi,
            )
            for i in range(1 if self.multi else self.input)
        ]

    @computed_field
    @property
    def outputs(self) -> list[NodeOutputPort]:
        dynamic = self.dynamic_inputs or getattr(self, "input_names", None) is not None
        count = len(self.output_names or []) if dynamic else max(self.output, len(self.output_names or []))
        return [
            NodeOutputPort(
                id=f"output-{i}",
                name=self.output_names[i] if self.output_names and i < len(self.output_names) else None,
            )
            for i in range(count)
        ]

    @property
    def writes(self) -> bool:
        """Whether a node of this template writes when the flow runs: the ``output`` group, or a custom node whose
        class declares ``node_type="output"`` whatever palette group its category gives it."""
        return self.node_group == "output" or bool(self.custom_node and self.node_type == "output")


class NodeInformation(BaseModel):
    """
    Stores the state and configuration of a specific node instance within a flow.
    """

    id: int | None = None
    type: str | None = None
    is_setup: bool | None = None
    is_start_node: bool = False
    description: str | None = ""
    node_reference: str | None = None  # Unique reference identifier for code generation
    x_position: int | None = 0
    y_position: int | None = 0
    group_id: int | None = None
    left_input_id: int | None = None
    right_input_id: int | None = None
    input_ids: list[int] | None = Field(default_factory=list)
    outputs: list[int] | None = Field(default_factory=list)
    output_handles: list[str] | None = None
    input_connections: list[FlowfileInputConnection] | None = None
    setting_input: Any | None = None

    @property
    def data(self) -> Any:
        return self.setting_input

    @property
    def main_input_ids(self) -> list[int] | None:
        return self.input_ids

    @field_validator("setting_input", mode="before")
    @classmethod
    def validate_setting_input(cls, v, info: ValidationInfo):
        if v is None:
            return None
        if isinstance(v, BaseModel):
            return v

        node_type = info.data.get("type")
        model_class = get_settings_class_for_node_type(node_type, v if isinstance(v, dict) else None)

        if model_class is None:
            raise ValueError(f"Unknown node type: {node_type}")

        if isinstance(v, model_class):
            return v

        return model_class.model_validate(v)


class FlowInformation(BaseModel):
    """
    Represents the complete state of a flow, including settings, nodes, and connections.

    Attributes:
        flow_id (int): The unique ID of the flow.
        flow_name (Optional[str]): The name of the flow.
        flow_settings (FlowSettings): The settings for the flow.
        data (Dict[int, NodeInformation]): A dictionary mapping node IDs to their information.
        node_starts (List[int]): A list of starting node IDs.
        node_connections (List[Tuple[int, int]]): A list of tuples representing connections between nodes.
    """

    flow_id: int
    flow_name: str | None = ""
    flow_settings: FlowSettings
    data: dict[int, NodeInformation] = {}
    node_starts: list[int]
    node_connections: list[tuple[int, int]] = []
    groups: list[GroupInformation] = Field(default_factory=list)
    comments: list[CommentInformation] = Field(default_factory=list)
    merge_conflicts: dict[str, Any] | None = None

    @field_validator("flow_name", mode="before")
    def ensure_string(cls, v):
        """
        Validator to ensure the flow_name is always a string.
        :param v: The value to validate.
        :return: The value as a string, or an empty string if it's None.
        """
        return str(v) if v is not None else ""


class NodeConnection(BaseModel):
    """
    Represents a connection between two nodes in the flow.

    Attributes:
        from_node_id (int): The ID of the source node.
        to_node_id (int): The ID of the target node.
    """

    model_config = ConfigDict(frozen=True)
    from_node_id: int
    to_node_id: int


class NodeInput(NodeTemplate):
    """
    Represents a node as it is received from the frontend, including position.

    Attributes:
        id (int): The unique ID of the node instance.
        pos_x (float): The x-coordinate on the canvas.
        pos_y (float): The y-coordinate on the canvas.
        output_names (list[str] | None): Named outputs for multi-output nodes.
        node_reference (str | None): Reference name used for code generation and input naming.
        description (str): Canvas text — the user's, else auto-generated.
        is_auto_generated (bool): Whether ``description`` is the auto text.
    """

    id: int
    pos_x: float
    pos_y: float
    group_id: int | None = None
    output_names: list[str] | None = None
    # Dynamic-input nodes: a label per input handle, index 0 the reserved parameter handle.
    input_names: list[str] | None = None
    node_reference: str | None = None
    # Set by core on the way out (canvas cache seed); ignored on the way in.
    description: str = ""
    is_auto_generated: bool = True


class NodeEdge(BaseModel):
    """
    Represents a connection (edge) between two nodes in the frontend.

    Attributes:
        id (str): A unique identifier for the edge.
        source (str): The ID of the source node.
        target (str): The ID of the target node.
        targetHandle (str): The specific input handle on the target node.
        sourceHandle (str): The specific output handle on the source node.
    """

    model_config = ConfigDict(coerce_numbers_to_str=True)
    id: str
    source: str
    target: str
    targetHandle: str
    sourceHandle: str


class VueFlowInput(BaseModel):
    """

    Represents the complete graph structure from the Vue-based frontend.

    Attributes:
        node_edges (List[NodeEdge]): A list of all edges in the graph.
        node_inputs (List[NodeInput]): A list of all nodes in the graph.
    """

    node_edges: list[NodeEdge]
    node_inputs: list[NodeInput]
    groups: list[FlowfileGroup] = Field(default_factory=list)
    comments: list[FlowfileComment] = Field(default_factory=list)


class CreateGroupRequest(BaseModel):
    """Body for POST /editor/create_group/. Bounds are optional; computed from members if omitted."""

    node_ids: list[int]
    name: str = "Group"
    color: GroupColor | None = None
    x_position: float | None = None
    y_position: float | None = None
    width: float | None = None
    height: float | None = None
    parent_group_id: int | None = None  # nest the new group under this group
    child_group_ids: list[int] = Field(default_factory=list)  # existing groups to nest inside the new one
    group_id: int | None = None  # a batch names the group it creates; must be above every id the flow has held


class UpdateGroupRequest(BaseModel):
    """Body for POST /editor/update_group/. All fields optional -> partial update."""

    name: str | None = None
    color: GroupColor | None = None
    x_position: float | None = None
    y_position: float | None = None
    width: float | None = None
    height: float | None = None
    collapsed: bool | None = None
    clear_color: bool | None = None  # back to the default tint; a None color leaves it alone


class GroupMembershipRequest(BaseModel):
    """Body for adding/removing nodes from a group."""

    node_ids: list[int]


class NodePositionUpdate(BaseModel):
    """A single node's new absolute canvas position."""

    node_id: int
    pos_x: float
    pos_y: float


class GroupBoundsUpdate(BaseModel):
    """A single group's new absolute bounds."""

    group_id: int
    x_position: float
    y_position: float
    width: float
    height: float


class CommentBounds(NamedTuple):
    """Axis-aligned bounds of a canvas comment, in absolute canvas coordinates."""

    x: float
    y: float
    width: float
    height: float


class CreateCommentRequest(BaseModel):
    """Body for POST /editor/create_comment/. Size falls back to the model defaults."""

    text: str = ""
    x_position: float = 0.0
    y_position: float = 0.0
    width: float | None = None
    height: float | None = None


class UpdateCommentRequest(BaseModel):
    """Body for POST /editor/update_comment/. All fields optional -> partial update."""

    text: str | None = None
    x_position: float | None = None
    y_position: float | None = None
    width: float | None = None
    height: float | None = None


class CommentBoundsUpdate(BaseModel):
    """A single comment's new absolute bounds."""

    comment_id: int
    x_position: float
    y_position: float
    width: float
    height: float


class UpdateLayoutRequest(BaseModel):
    """Batch persistence of dragged node positions, group bounds and/or comment bounds (one drag-end -> one call)."""

    node_positions: list[NodePositionUpdate] = Field(default_factory=list)
    group_bounds: list[GroupBoundsUpdate] = Field(default_factory=list)
    comment_bounds: list[CommentBoundsUpdate] = Field(default_factory=list)
    # False -> apply without a new undo entry (folds into a preceding op's snapshot).
    record_history: bool = True


class AddNodeOperation(BaseModel):
    """Same as ``POST /editor/add_node/``."""

    op: Literal["add_node"]
    node_id: int
    node_type: str
    pos_x: float = 0
    pos_y: float = 0


class UpdateSettingsOperation(BaseModel):
    """Same as ``POST /update_settings/``; ``settings`` is that route's body (incl. flow_id/node_id)."""

    op: Literal["update_settings"]
    node_type: str
    settings: dict[str, Any]


class DeleteNodeOperation(BaseModel):
    """Same as ``POST /editor/delete_node/``."""

    op: Literal["delete_node"]
    node_id: int


class ConnectOperation(BaseModel):
    """Same as ``POST /editor/connect_node/``."""

    op: Literal["connect"]
    connection: input_schema.NodeConnection


class DeleteConnectionOperation(BaseModel):
    """Same as ``POST /editor/delete_connection/``."""

    op: Literal["delete_connection"]
    connection: input_schema.NodeConnection


class UpdateLayoutOperation(BaseModel):
    """Same as ``POST /editor/update_layout/``; ``record_history`` is ignored inside a batch."""

    op: Literal["update_layout"]
    layout: UpdateLayoutRequest


class CopyNodeOperation(BaseModel):
    """Same as ``POST /editor/copy_node``."""

    op: Literal["copy_node"]
    node_id_to_copy_from: int
    flow_id_to_copy_from: int
    node_promise: input_schema.NodePromise


class DeleteCommentOperation(BaseModel):
    """Same as ``POST /editor/delete_comment/``."""

    op: Literal["delete_comment"]
    comment_id: int


class InsertOnEdgeOperation(BaseModel):
    """Splice the existing node ``node_id`` into the edge ``connection`` (A -> B), keeping B's input slot and position.

    Batch-only: A(handle) -> node(input-0) and node(output-0) -> B replace the edge; 422 when it does not exist.
    """

    op: Literal["insert_on_edge"]
    node_id: int
    connection: input_schema.NodeConnection


class UpdateUserDefinedSettingsOperation(BaseModel):
    """Same as ``POST /user_defined_components/update_user_defined_node``: a custom node's settings."""

    op: Literal["update_user_defined_settings"]
    node_type: str
    settings: dict[str, Any]


class SetFlowParametersOperation(BaseModel):
    """Replace the flow parameters, like ``POST /flow_settings``: applied in the batch, outside its undo step."""

    op: Literal["set_flow_parameters"]
    parameters: list[FlowParameter]


class CreateGroupOperation(BaseModel):
    """Same as ``POST /editor/create_group/``; ``group.group_id`` names the new group so later ops can refer to it."""

    op: Literal["create_group"]
    group: CreateGroupRequest


class UpdateGroupOperation(BaseModel):
    """Same as ``POST /editor/update_group/``."""

    op: Literal["update_group"]
    group_id: int
    group: UpdateGroupRequest


class NestGroupOperation(BaseModel):
    """Nest group ``group_id`` under ``parent_group_id`` (``None`` for the top level). Batch-only."""

    op: Literal["nest_group"]
    group_id: int
    parent_group_id: int | None = None


class DeleteGroupOperation(BaseModel):
    """Same as ``POST /editor/delete_group/``."""

    op: Literal["delete_group"]
    group_id: int


class AddNodesToGroupOperation(BaseModel):
    """Same as ``POST /editor/group/add_nodes/``."""

    op: Literal["add_nodes_to_group"]
    group_id: int
    node_ids: list[int]


class RemoveNodesFromGroupOperation(BaseModel):
    """Same as ``POST /editor/group/remove_nodes/``."""

    op: Literal["remove_nodes_from_group"]
    node_ids: list[int]


EditorOperation = Annotated[
    AddNodeOperation
    | UpdateSettingsOperation
    | DeleteNodeOperation
    | ConnectOperation
    | DeleteConnectionOperation
    | UpdateLayoutOperation
    | CopyNodeOperation
    | DeleteCommentOperation
    | InsertOnEdgeOperation
    | UpdateUserDefinedSettingsOperation
    | SetFlowParametersOperation
    | CreateGroupOperation
    | UpdateGroupOperation
    | NestGroupOperation
    | DeleteGroupOperation
    | AddNodesToGroupOperation
    | RemoveNodesFromGroupOperation,
    Field(discriminator="op"),
]


class ApplyOperationsRequest(BaseModel):
    """Body for ``POST /editor/apply_operations/``: ordered primitive ops applied atomically as one undo step."""

    flow_id: int
    label: str
    operations: list[EditorOperation]


class NodeDefault(BaseModel):
    """
    Defines default properties for a node type.

    Attributes:
        node_name (str): The name of the node.
        node_type (NodeTypeLiteral): The functional type of the node ('input', 'output', 'process').
        transform_type (TransformTypeLiteral): The data transformation behavior ('narrow', 'wide', 'other').
        has_default_settings (Optional[Any]): Indicates if the node has predefined default settings.
    """

    node_name: str
    node_type: NodeTypeLiteral
    transform_type: TransformTypeLiteral
    has_default_settings: Any | None = None
