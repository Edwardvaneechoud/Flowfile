import time
from datetime import date, datetime, timedelta
from datetime import time as time_of_day
from decimal import Decimal
from enum import Enum
from typing import Any, Literal
from uuid import UUID

from pydantic import AliasChoices, BaseModel, ConfigDict, Field, field_validator

from flowfile_core.flowfile.flow_data_engine.flow_file_column.interface import ReadableDataTypeGroup, SemanticType
from flowfile_core.schemas import transform_schema
from shared.delta_utils import format_binary_preview


class NodeResult(BaseModel):
    """Represents the execution result of a single node in a FlowGraph run."""

    node_id: int
    node_name: str | None = None
    description: str = ""
    start_timestamp: float = Field(default_factory=time.time)
    end_timestamp: float = 0
    success: bool | None = None
    # A deliberate skip (a closed gate upstream) carries success=True, so a gated run stays green.
    skipped: bool = False
    cancelled: bool = Field(
        default=False,
        description="A cancel stopped the node before it reported an outcome of its own; success is None.",
    )
    error: str = ""
    compute_error: str | None = Field(
        default=None,
        description=(
            "The class name of the typed compute error that failed the node (ComputeUnavailable, VersionMismatch, "
            "... as execution/errors.py names them), or 'Refusal' when placement refused the node before the run "
            "started; None for any other outcome."
        ),
    )
    backend_id: str | None = Field(
        default=None,
        description="The backend placement assigned the node; None when nothing was placed (the protocol flag off).",
    )
    fallback_from: str | None = Field(
        default=None,
        description=(
            "The backend the node's settings name, when placement ran it on the default backend instead because that "
            "backend cannot run it; None otherwise."
        ),
    )
    fallback_reason: str | None = Field(
        default=None, description="What the backend in fallback_from does not offer the node, in words."
    )
    run_time_ms: int = Field(
        default=-1,
        description="Run time in milliseconds",
        validation_alias=AliasChoices("run_time_ms", "run_time"),
    )
    is_running: bool = True

    def finish(self, *, success: bool, error: str = "") -> None:
        """Close this result out: record the outcome and stamp the elapsed time."""
        self.success = success
        self.error = error
        self.end_timestamp = time.time()
        self.run_time_ms = int((self.end_timestamp - self.start_timestamp) * 1000)
        self.is_running = False

    def stop(self) -> None:
        """Close this result out as stopped by a cancel: no outcome, and marked so a reader can tell why."""
        self.success = None
        self.cancelled = True
        self.is_running = False


class RunInformation(BaseModel):
    """Contains summary information about a complete FlowGraph execution."""

    flow_id: int
    start_time: datetime | None = Field(default_factory=datetime.now)
    end_time: datetime | None = None
    success: bool | None = None
    cancelled: bool = Field(
        default=False,
        description=(
            "A cancel stopped the run before every node ran and no node failed on its own; success is False. A node "
            "the cancel stopped is marked cancelled, and one that failed before the cancel keeps the run failed."
        ),
    )
    is_running: bool = False
    execution_mode: str | None = None
    nodes_completed: int = 0
    number_of_nodes: int = 0
    node_step_result: list[NodeResult]
    run_type: Literal["fetch_one", "full_run", "init"]
    boundaries: list[tuple[int, int]] = Field(
        default_factory=list,
        description=(
            "The run's Placement.boundaries: (source node id, target node id) of each edge whose two nodes were "
            "placed on different backends; empty when nothing was placed."
        ),
    )


class PlacementFallback(BaseModel):
    """A node a run places on the default backend because the backend its settings name cannot run it."""

    node_id: int
    backend_id: str = Field(description="The backend the node's settings name.")
    fallback_id: str = Field(description="The default backend it runs on instead.")
    reason: str = Field(description="What backend_id does not offer the node, in words.")


class PlacementRefusal(BaseModel):
    """A node no backend a run may use can run, so the run would start no node."""

    node_id: int
    backend_id: str
    reason: str
    remedy: str | None = None


class PlacementPreview(BaseModel):
    """Where a run of the flow would place each node now (``FlowGraph.preview_placement``), for the designer.

    ``available`` is false with the compute protocol off, when nothing is placed.
    """

    available: bool
    cached_node_ids: list[int] = Field(default_factory=list)
    unchecked_backend_ids: list[str] = Field(default_factory=list)
    assignment: dict[int, str] = Field(default_factory=dict, description="Node id -> the backend that would run it.")
    fallbacks: list[PlacementFallback] = Field(default_factory=list)
    refusals: list[PlacementRefusal] = Field(default_factory=list)
    boundaries: list[tuple[int, int]] = Field(
        default_factory=list, description="(source node id, target node id) of each edge that would cross backends."
    )


class BaseItem(BaseModel):
    """A base model for any item in a file system, like a file or directory."""

    name: str
    path: str
    size: int | None = None
    creation_date: datetime | None = None
    access_date: datetime | None = None
    modification_date: datetime | None = None
    source_path: str | None = None
    number_of_items: int = -1


class FileColumn(BaseModel):
    """Represents detailed schema and statistics for a single column (field).

    The statistics fields are None until they are actually computed — either
    never (plain schema previews) or exactly, on demand, via the column-stats
    endpoint writing into the node's ``FlowfileColumn``.

    ``semantic_type`` says what the values mean beyond their storage dtype
    (``data_type`` stays the castable truth). It is derived from a declared
    dtype only — today a GeoArrow extension — never from sampled values, so
    the frontend can label every surface from this one field.
    """

    name: str
    data_type: str
    data_type_group: ReadableDataTypeGroup = "Other"
    semantic_type: SemanticType | None = None
    is_unique: bool = False
    max_value: str | None = None
    min_value: str | None = None
    average_value: str | None = None
    number_of_empty_values: int | None = None
    number_of_filled_values: int | None = None
    number_of_unique_values: int | None = None
    size: int | None = None


# Coerce by value, not dtype: pl.Object reports group "Other", so a dtype guard misses it.
_JSON_NATIVE = bool | int | float | str
_MAX_NESTING = 32
_MAX_OBJECT_CHARS = 1000


def _object_repr(value: Any) -> str:
    """str() of an arbitrary pl.Object payload: never raises, never unbounded."""
    try:
        text = str(value)
    except Exception:
        return f"<unrepresentable {type(value).__name__}>"
    if len(text) <= _MAX_OBJECT_CHARS:
        return text
    return f"{text[:_MAX_OBJECT_CHARS]}\u2026 ({len(text)} chars)"


def _key_repr(key: Any) -> str:
    if isinstance(key, str):
        return key
    if isinstance(key, bytes | bytearray | memoryview):
        return format_binary_preview(key)
    return _object_repr(key)


def make_preview_cell_json_safe(value: Any, _depth: int = 0) -> Any:
    """Coerce one preview cell to a JSON-serializable value, recursing into containers.

    Lists and structs are preserved as lists/dicts so the frontend keeps rendering
    them as JSON; only genuinely unserializable leaves are replaced. A pl.Object
    cell can hold anything Python can build, so the fallback must not raise
    (one bad cell used to hide every column) and nesting is bounded so a
    self-referential or absurdly deep object cannot recurse forever.
    """
    if value is None or isinstance(value, _JSON_NATIVE):
        return value
    if isinstance(value, bytes | bytearray | memoryview):
        return format_binary_preview(value)
    if _depth >= _MAX_NESTING:
        return "<nested too deep>"
    if isinstance(value, dict):
        return {_key_repr(k): make_preview_cell_json_safe(v, _depth + 1) for k, v in value.items()}
    if isinstance(value, list | tuple | set):
        return [make_preview_cell_json_safe(v, _depth + 1) for v in value]
    if isinstance(value, Enum):
        return make_preview_cell_json_safe(value.value, _depth + 1)
    if isinstance(value, datetime | date | time_of_day | timedelta | Decimal | UUID):
        return value
    return _object_repr(value)


class MapGeometryColumn(BaseModel):
    """A geometry column of a map read: its rows are WKT text in longitude and latitude."""

    name: str
    crs: str | None = None
    """The coordinate system the column itself is in; ``None`` when it names none."""
    boxed: int = 0
    """How many of the rows hold a shape too detailed to send, drawn as its bounding box."""


class NodeMapRows(BaseModel):
    """The first rows of a node's result for the preview's map."""

    geometry_columns: list[MapGeometryColumn]
    skipped: dict[str, str] = {}
    """Geometry columns that are not drawn, each with the sentence that says why."""
    columns: list[str]
    """The other columns in ``rows``, shown when a shape is pointed at."""
    rows: list[dict]
    limit: int
    has_more: bool = False


class TableExample(BaseModel):
    """Represents a preview of a table, including schema and sample data.

    ``number_of_records`` is None when the total is unknown (e.g. a lazy result
    whose count was never computed); 0 always means a genuinely empty result.
    """

    node_id: int
    number_of_records: int | None = None
    number_of_columns: int
    name: str
    table_schema: list[FileColumn]
    columns: list[str]
    data: list[dict] | None = None
    has_example_data: bool = False
    has_run_with_current_setup: bool = False

    @field_validator("data")
    @classmethod
    def _sanitize_preview_rows(cls, rows: list[dict] | None) -> list[dict] | None:
        if not rows:
            return rows
        return [{k: make_preview_cell_json_safe(v) for k, v in row.items()} for row in rows]


class NodeInputNameInfo(BaseModel):
    """Describes a named input available for a kernel node."""

    name: str
    source_node_id: int
    source_node_type: str


class NodeData(BaseModel):
    """A comprehensive model holding the complete state and data for a single node.

    This includes its input/output data previews, settings, and run status.
    """

    flow_id: int
    node_id: int
    flow_type: str
    left_input: TableExample | None = None
    right_input: TableExample | None = None
    main_input: TableExample | None = None
    main_output: TableExample | None = None
    left_output: TableExample | None = None
    right_output: TableExample | None = None
    has_run: bool = False
    is_cached: bool = False
    # The live node's state; setting_input may be a display-only proposal or derived copy.
    is_setup: bool = False
    setting_input: Any = None
    # The settings' digest at read time; a save echoes it as `expected_settings_fingerprint` (409 when moved).
    settings_fingerprint: str | None = None
    # The warning shown when predicting columns here would mean running an un-run kernel node.
    prediction_warning: str | None = None


class OutputFile(BaseItem):
    """Represents a single file in an output directory, extending BaseItem."""

    ext: str | None = None
    mimetype: str | None = None


class OutputFiles(BaseItem):
    """Represents a collection of files, typically within a directory."""

    files: list[OutputFile] = Field(default_factory=list)


class OutputTree(OutputFiles):
    """Represents a directory tree, including subdirectories."""

    directories: list[OutputFiles] = Field(default_factory=list)


class ItemInfo(OutputFile):
    """Provides detailed information about a single item in an output directory."""

    id: int = -1
    type: str
    analysis_file_available: bool = False
    analysis_file_location: str = None
    analysis_file_error: str = None


class OutputDir(BaseItem):
    """Represents the contents of a single output directory."""

    all_items: list[str]
    items: list[ItemInfo]


class ExpressionRef(BaseModel):
    """A reference to a single Polars expression, including its name and docstring."""

    name: str
    doc: str | None


class ExpressionsOverview(BaseModel):
    """Represents a categorized list of available Polars expressions."""

    expression_type: str
    expressions: list[ExpressionRef]


class InstantFuncResult(BaseModel):
    """Represents the result of a function that is expected to execute instantly."""

    success: bool | None = None
    result: str


class FormulaChainRequest(BaseModel):
    """The formula entries currently in a node's editor, which may differ from the saved node."""

    flow_id: int
    node_id: int
    entries: list[transform_schema.FunctionInput] = []


class FormulaChainInstantRequest(FormulaChainRequest):
    index: int
    """0-based entry to evaluate; the entries above it run first."""


class FormulaChainColumn(BaseModel):
    name: str
    data_type: str


class FormulaChainSuggestion(BaseModel):
    """A one-click fix the editor can offer beside an issue.

    Serialised as ``{"kind", "from", "to"}``; ``from`` is a Python keyword, hence the alias.
    """

    model_config = ConfigDict(populate_by_name=True)

    kind: Literal["replace_column"] = "replace_column"
    from_column: str = Field(serialization_alias="from", validation_alias=AliasChoices("from", "from_column"))
    to: str


class FormulaChainIssue(BaseModel):
    message: str
    kind: str
    suggestion: FormulaChainSuggestion | None = None


class FormulaChainEntryResult(BaseModel):
    """One entry's verdict and the schema it leaves behind."""

    issue: FormulaChainIssue | None = None
    columns: list[FormulaChainColumn] = []


class FormulaChainCheckResponse(BaseModel):
    """Per-entry validation of a formula chain against its input schema.

    ``available`` is False when the input schema cannot be resolved (no upstream, blocked
    prediction); every issue is then null and every column list empty — silence over guessing.
    """

    available: bool
    base_columns: list[FormulaChainColumn] = []
    entries: list[FormulaChainEntryResult] = []


class NodeDescriptionResponse(BaseModel):
    """Response model for the node description endpoint."""

    description: str = ""
    is_auto_generated: bool = False


class ProjectExportFile(BaseModel):
    """A single file in a project export (path relative to the project root)."""

    path: str
    content: str


class ProjectExportManifest(BaseModel):
    """The full file manifest of a flow exported as a Python project."""

    project_name: str
    files: list[ProjectExportFile]
    warnings: list[str] = Field(default_factory=list)


class ProjectSaveRequest(BaseModel):
    """Request to write a project export to a directory on the server."""

    flow_id: int
    target_directory: str
    overwrite: bool = False


class ProjectSaveResponse(BaseModel):
    """Result of writing a project export to disk."""

    saved_to: str
    file_count: int


class ShareLinkNodeReport(BaseModel):
    """How one node fares in a browser share link."""

    node_id: int
    node_type: str
    status: Literal["supported", "placeholder"]
    reason: str | None = None


class ShareLinkResponse(BaseModel):
    """A flow encoded as a browser (WASM) share link, plus what it cost.

    ``url`` is null only on a hard refusal (the payload is too large to share as
    a link). A degraded share — one with placeholder nodes — still returns a
    usable url with ``compatible=False``.
    """

    url: str | None = None
    hash_chars: int = 0
    compatible: bool
    nodes_report: list[ShareLinkNodeReport] = Field(default_factory=list)
    warnings: list[str] = Field(default_factory=list)
    placeholder_count: int = 0
    local_file_nodes: list[int] = Field(default_factory=list)
