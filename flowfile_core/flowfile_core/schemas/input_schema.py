import ast
import os
import re
from contextvars import ContextVar
from datetime import datetime
from pathlib import Path
from typing import Annotated, Any, ClassVar, Literal, get_args

import polars as pl
from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    SecretStr,
    StringConstraints,
    ValidationInfo,
    field_validator,
    model_serializer,
    model_validator,
)

from flowfile_core.flowfile.param_types import FlowParameter
from flowfile_core.schemas import transform_schema
from flowfile_core.schemas.analysis_schemas import graphic_walker_schemas as gs_schemas
from flowfile_core.schemas.change_feed import _PARAM_REF_RE as _PARAM_REF_RE
from flowfile_core.schemas.change_feed import ChangeFeedReadSettings
from flowfile_core.schemas.cloud_storage_schemas import CloudStorageReadSettings, CloudStorageWriteSettings
from flowfile_core.schemas.delta_write import MERGE_MODES, validate_delta_write_rules
from flowfile_core.schemas.sharing_schema import AccessInfo
from flowfile_core.schemas.yaml_types import (
    NodeCrossJoinYaml,
    NodeFuzzyMatchYaml,
    NodeJoinYaml,
    NodeOutputYaml,
    NodeSelectYaml,
    OutputSettingsYaml,
)
from flowfile_core.types import DataTypeStr
from flowfile_core.utils.utils import ensure_similarity_dicts, standardize_col_dtype
from shared.db_dialects.identifiers import IDENTIFIER, QUOTED_NAME_HINT, is_identifier_path
from shared.path_utils import default_scan_extension, ensure_glob_pattern, file_name, is_cloud_path, is_url

keep_paths_as_written: ContextVar[bool] = ContextVar("keep_paths_as_written", default=False)
"""While set in a context, ``set_absolute_filepath`` keeps a path as written: no ``~``, working directory or links.

A canvas notebook session in a kernel sets it: the kernel mounts no host folder and opens none of these paths
(core reads the file for it), and core recomputes the absolute path on the host when it checks a push.
"""


def _already_named(path: str, name: str | None) -> bool:
    """Whether ``path`` already names the file ``name``, so the name is not appended to it: the name is the tail of
    the path's parts, or text inside its last part. A join appends ``file_name(name)``, since a name written by a
    Linux kernel for a Windows path may be that whole path."""
    if not name:
        return True
    tail = Path(name).parts
    return name in Path(path).name or Path(path).parts[-len(tail) :] == tail


SecretRef = Annotated[
    str, StringConstraints(min_length=1, max_length=100), Field(description="An ID referencing an encrypted secret.")
]


OutputConnectionClass = Literal[
    "output-0",
    "output-1",
    "output-2",
    "output-3",
    "output-4",
    "output-5",
    "output-6",
    "output-7",
    "output-8",
    "output-9",
]

InputConnectionClass = Literal[
    "input-0", "input-1", "input-2", "input-3", "input-4", "input-5", "input-6", "input-7", "input-8", "input-9"
]

InputType = Literal["main", "left", "right"]


class NewDirectory(BaseModel):
    """Defines the information required to create a new directory."""

    source_path: str
    dir_name: str


class RemoveItem(BaseModel):
    """Represents a single item to be removed from a directory or list."""

    path: str
    id: int = -1


class RemoveItemsInput(BaseModel):
    """Defines a list of items to be removed."""

    paths: list[RemoveItem]
    source_path: str


class MinimalFieldInfo(BaseModel):
    """Represents the most basic information about a data field (column)."""

    name: str
    data_type: str = "String"


class OutputFieldInfo(BaseModel):
    """Field information with optional default value for output field configuration."""

    name: str
    data_type: DataTypeStr = "String"
    default_value: str | None = None  # Can be a literal value or expression


class OutputFieldConfig(BaseModel):
    """Configuration for output field validation and transformation behavior."""

    enabled: bool = False
    validation_mode_behavior: Literal[
        "add_missing",  # Add missing fields with defaults, remove extra columns
        "add_missing_keep_extra",  # Add missing fields with defaults, keep all incoming columns
        "raise_on_missing",  # Raise error if any fields are missing
        "select_only",  # Select only specified fields, skip missing silently
    ] = "select_only"
    fields: list[OutputFieldInfo] = Field(default_factory=list)
    validate_data_types: bool = False  # Enable data type validation without casting


class InputTableBase(BaseModel):
    """Base settings for input file operations."""

    file_type: str  # Will be overridden with Literal in subclasses


class InputCsvTable(InputTableBase):
    """Defines settings for reading a CSV file."""

    file_type: Literal["csv"] = "csv"
    reference: str = ""
    starting_from_line: int = 0
    delimiter: str = ","
    has_headers: bool = True
    encoding: str = "utf-8"
    parquet_ref: str | None = None
    row_delimiter: str = "\n"
    quote_char: str = '"'
    infer_schema_length: int = 10_000
    infer_schema: bool = True
    truncate_ragged_lines: bool = False
    ignore_errors: bool = False


class InputJsonTable(InputCsvTable):
    """Defines settings for reading a JSON file."""

    file_type: Literal["json"] = "json"


class InputParquetTable(InputTableBase):
    """Defines settings for reading a Parquet file."""

    file_type: Literal["parquet"] = "parquet"


class InputExcelTable(InputTableBase):
    """Defines settings for reading an Excel file."""

    file_type: Literal["excel"] = "excel"
    sheet_name: str | None = None
    start_row: int = 0
    start_column: int = 0
    end_row: int = 0
    end_column: int = 0
    has_headers: bool = True
    type_inference: bool = False

    @field_validator("sheet_name", mode="before")
    @classmethod
    def normalize_sheet_name(cls, v):
        """A blank sheet name means 'read the first sheet'."""
        if isinstance(v, str):
            return v.strip() or None
        return v

    @model_validator(mode="after")
    def validate_range_values(self):
        """Validates that the Excel cell range is logical."""
        for attribute in [self.start_row, self.start_column, self.end_row, self.end_column]:
            if not isinstance(attribute, int) or attribute < 0:
                raise ValueError("Row and column indices must be non-negative integers")
        if (self.end_row > 0 and self.start_row > self.end_row) or (
            self.end_column > 0 and self.start_column > self.end_column
        ):
            raise ValueError("Start row/column must not be greater than end row/column")
        return self


class InputIpcTable(InputTableBase):
    """Defines settings for reading an Arrow IPC/Feather file."""

    file_type: Literal["ipc"] = "ipc"


class InputNdjsonTable(InputTableBase):
    """Defines settings for reading a newline-delimited JSON file."""

    file_type: Literal["ndjson"] = "ndjson"


class InputAvroTable(InputTableBase):
    """Defines settings for reading an Avro file."""

    file_type: Literal["avro"] = "avro"


class InputIpcStreamTable(InputTableBase):
    """Defines settings for reading an Arrow IPC *stream* file (``.arrows``).

    Distinct from ``InputIpcTable`` because the stream format has no footer, so polars
    can only read it eagerly (``read_ipc_stream``); ``scan_ipc`` rejects it.
    """

    file_type: Literal["ipc_stream"] = "ipc_stream"


class InputYxdbTable(InputTableBase):
    """Defines settings for reading an Alteryx ``.yxdb`` file, from the classic or the AMP engine.

    Read eagerly on the compute backend by ``flowfile_yxdb``; the columns come from the file's
    header, so the node knows its schema without reading a record.
    """

    file_type: Literal["yxdb"] = "yxdb"


# Create the discriminated union (similar to OutputTableSettings)
InputTableSettings = Annotated[
    InputCsvTable
    | InputJsonTable
    | InputParquetTable
    | InputExcelTable
    | InputIpcTable
    | InputNdjsonTable
    | InputAvroTable
    | InputIpcStreamTable
    | InputYxdbTable,
    Field(discriminator="file_type"),
]


class ReceivedTable(BaseModel):
    """Model for defining a table received from an external source."""

    # Metadata fields
    id: int | None = None
    name: str | None = None
    path: str  # This can be an absolute or relative path
    directory: str | None = None
    analysis_file_available: bool = False
    status: str | None = None
    fields: list[MinimalFieldInfo] = Field(default_factory=list)
    abs_file_path: str | None = None
    scan_mode: Literal["single_file", "directory"] = "single_file"
    include_file_paths: str | None = None

    file_type: Literal["csv", "json", "parquet", "excel", "ipc", "ndjson", "avro", "ipc_stream", "yxdb"]

    table_settings: InputTableSettings

    @field_validator("include_file_paths", mode="before")
    @classmethod
    def normalize_include_file_paths(cls, v):
        """A blank column name means 'do not add the source-path column'."""
        if isinstance(v, str):
            stripped = v.strip()
            return stripped or None
        return v

    @classmethod
    def create_from_path(
        cls,
        path: str,
        file_type: Literal["csv", "json", "parquet", "excel", "ipc", "ndjson", "avro", "ipc_stream", "yxdb"] = "csv",
    ):
        """Creates an instance from a file path string."""
        filename = Path(path).name

        settings_map = {
            "csv": InputCsvTable(),
            "json": InputJsonTable(),
            "parquet": InputParquetTable(),
            "excel": InputExcelTable(),
            "ipc": InputIpcTable(),
            "ndjson": InputNdjsonTable(),
            "avro": InputAvroTable(),
            "ipc_stream": InputIpcStreamTable(),
            "yxdb": InputYxdbTable(),
        }

        return cls(
            name=filename, path=path, file_type=file_type, table_settings=settings_map.get(file_type, InputCsvTable())
        )

    @property
    def file_path(self) -> str:
        """Constructs the full file path from the directory and name."""
        if self.name and self.name not in self.path:
            return os.path.join(self.path, self.name)
        else:
            return self.path

    def set_absolute_filepath(self):
        """Resolves the path to an absolute file path (or, in directory mode, to a glob pattern).

        URLs and object-storage URIs are kept verbatim; the reader refuses a cloud URI with an
        actionable error instead of resolving it into a bogus local path.
        """
        if is_url(self.path) or is_cloud_path(self.path):
            self.abs_file_path = self.path
            return
        if keep_paths_as_written.get():
            resolved = self.path
            if self.scan_mode == "single_file" and not _already_named(resolved, self.name):
                resolved = os.path.join(resolved, file_name(self.name))
            if self.scan_mode == "directory":
                resolved = ensure_glob_pattern(resolved, default_scan_extension(self.file_type))
            self.abs_file_path = resolved
            return
        base_path = Path(self.path).expanduser()
        if not base_path.is_absolute():
            base_path = Path.cwd() / base_path
        # In directory mode the name is a node label, not a filename to append.
        if self.scan_mode == "single_file" and not _already_named(str(base_path), self.name):
            base_path = base_path / file_name(self.name)
        resolved = str(base_path.resolve())
        if self.scan_mode == "directory":
            resolved = ensure_glob_pattern(resolved, default_scan_extension(self.file_type))
        self.abs_file_path = resolved

    @model_validator(mode="before")
    @classmethod
    def set_default_table_settings(cls, data):
        """Create default table_settings based on file_type if not provided."""
        if isinstance(data, dict):
            if "table_settings" not in data or data["table_settings"] is None:
                data["table_settings"] = {}

            if isinstance(data["table_settings"], dict) and "file_type" not in data["table_settings"]:
                data["table_settings"]["file_type"] = data.get("file_type", "csv")
        return data

    @model_validator(mode="after")
    def populate_abs_file_path(self):
        """Ensures the absolute file path is populated after validation."""
        if not self.abs_file_path:
            self.set_absolute_filepath()
        return self


class OutputCsvTable(BaseModel):
    """Defines settings for writing a CSV file."""

    file_type: Literal["csv"] = "csv"
    delimiter: str = ","
    encoding: str = "utf-8"


class OutputParquetTable(BaseModel):
    """Defines settings for writing a Parquet file."""

    file_type: Literal["parquet"] = "parquet"
    # Polars default for write_parquet/sink_parquet
    compression: Literal["lz4", "uncompressed", "snappy", "gzip", "brotli", "zstd"] = "zstd"


class OutputExcelTable(BaseModel):
    """Defines settings for writing an Excel file."""

    file_type: Literal["excel"] = "excel"
    sheet_name: str = "Sheet1"


class OutputIpcTable(BaseModel):
    """Defines settings for writing an Arrow IPC/Feather file."""

    file_type: Literal["ipc"] = "ipc"
    compression: Literal["uncompressed", "lz4", "zstd"] = "uncompressed"


class OutputNdjsonTable(BaseModel):
    """Defines settings for writing a newline-delimited JSON file."""

    file_type: Literal["ndjson"] = "ndjson"
    compression: Literal["uncompressed", "gzip", "zstd"] = "uncompressed"


class OutputAvroTable(BaseModel):
    """Defines settings for writing an Avro file."""

    file_type: Literal["avro"] = "avro"
    compression: Literal["uncompressed", "snappy", "deflate"] = "uncompressed"


# Create a discriminated union
OutputTableSettings = Annotated[
    OutputCsvTable | OutputParquetTable | OutputExcelTable | OutputIpcTable | OutputNdjsonTable | OutputAvroTable,
    Field(discriminator="file_type"),
]


class OutputSettings(BaseModel):
    """Defines the complete settings for an output node."""

    name: str
    directory: str
    file_type: str  # This drives which table_settings to use
    fields: list[str] | None = Field(default_factory=list)
    write_mode: str = "overwrite"
    table_settings: OutputTableSettings
    abs_file_path: str | None = None

    def to_yaml_dict(self) -> OutputSettingsYaml:
        """Converts the output settings to a dictionary suitable for YAML serialization."""
        result: OutputSettingsYaml = {
            "name": self.name,
            "directory": self.directory,
            "file_type": self.file_type,
            "write_mode": self.write_mode,
        }
        if self.abs_file_path:
            result["abs_file_path"] = self.abs_file_path
        if self.fields:
            result["fields"] = self.fields
        # Only include table_settings if it has non-default values beyond file_type
        ts_dict = self.table_settings.model_dump(exclude={"file_type"})
        # Drop a default compression so an all-default table_settings is still omitted.
        compression_field = type(self.table_settings).model_fields.get("compression")
        if (
            "compression" in ts_dict
            and compression_field is not None
            and ts_dict["compression"] == compression_field.default
        ):
            ts_dict.pop("compression")
        if any(v for v in ts_dict.values()):
            result["table_settings"] = ts_dict
        return result

    @property
    def sheet_name(self) -> str | None:
        if self.file_type == "excel":
            return self.table_settings.sheet_name

    @property
    def delimiter(self) -> str | None:
        if self.file_type == "csv":
            return self.table_settings.delimiter

    @property
    def compression(self) -> str | None:
        return getattr(self.table_settings, "compression", None)

    @field_validator("table_settings", mode="before")
    @classmethod
    def validate_table_settings(cls, v, info: ValidationInfo):
        """Ensures table_settings matches the file_type."""
        if v is None:
            file_type = info.data.get("file_type", "csv")
            match file_type:
                case "csv":
                    return OutputCsvTable()
                case "parquet":
                    return OutputParquetTable()
                case "excel":
                    return OutputExcelTable()
                case "ipc":
                    return OutputIpcTable()
                case "ndjson":
                    return OutputNdjsonTable()
                case "avro":
                    return OutputAvroTable()
                case _:
                    return OutputCsvTable()

        if isinstance(v, dict) and "file_type" not in v:
            v["file_type"] = info.data.get("file_type", "csv")

        return v

    def set_absolute_filepath(self):
        """Resolves the output directory and name into an absolute path."""
        if keep_paths_as_written.get():
            named = _already_named(self.directory, self.name)
            self.abs_file_path = self.directory if named else os.path.join(self.directory, file_name(self.name))
            return
        base_path = Path(self.directory)
        if not base_path.is_absolute():
            base_path = Path.cwd() / base_path
        if not _already_named(str(base_path), self.name):
            base_path = base_path / file_name(self.name)
        self.abs_file_path = str(base_path.resolve())

    @model_validator(mode="after")
    def populate_abs_file_path(self):
        """Ensures the absolute file path is populated after validation."""
        self.set_absolute_filepath()
        return self


_SAFE_IDENTIFIER_RE = re.compile(r"^[a-z][a-z0-9_]*$")


class NodeBase(BaseModel):
    """Base model for all nodes in a FlowGraph. Contains common metadata."""

    model_config = ConfigDict(arbitrary_types_allowed=True)
    flow_id: int
    node_id: int
    cache_results: bool | None = False
    execution_location: str = "auto"  # "auto" (the flow's backend) or a backend id; saved with the node
    pos_x: float | None = 0
    pos_y: float | None = 0
    group_id: int | None = None  # Visual group membership (organizational only; no execution impact)
    is_setup: bool | None = True
    description: str | None = ""
    node_reference: str | None = None  # Unique reference identifier for code generation (lowercase, no spaces)
    user_id: int | None = None
    is_flow_output: bool | None = False
    is_user_defined: bool | None = False  # Indicator if the node is a user defined node
    output_field_config: OutputFieldConfig | None = None

    @field_validator("node_reference", mode="before")
    @classmethod
    def validate_node_reference(cls, v):
        """Validates that node_reference is a safe identifier (lowercase letters, digits, underscores)."""
        if v is None or v == "":
            return None
        if not isinstance(v, str):
            raise ValueError("node_reference must be a string")
        if " " in v:
            raise ValueError("node_reference cannot contain spaces")
        if v != v.lower():
            raise ValueError("node_reference must be lowercase")
        if not _SAFE_IDENTIFIER_RE.match(v):
            raise ValueError(
                "node_reference must start with a letter and contain only lowercase letters, digits, and underscores"
            )
        return v

    def get_default_description(self) -> str:
        """Generates a human-readable description based on the node's configured content.

        Subclasses override this to provide meaningful descriptions.
        Returns an empty string by default.
        """
        return ""


class NodeSingleInput(NodeBase):
    """A base model for any node that takes a single data input."""

    depending_on_id: int | None = -1


class NodeMultiInput(NodeBase):
    """A base model for any node that takes multiple data inputs."""

    depending_on_ids: list[int] | None = Field(default_factory=list)


class NodeSelect(NodeSingleInput):
    """Settings for a node that selects, renames, and reorders columns."""

    keep_missing: bool = True
    select_input: list[transform_schema.SelectInput] = Field(default_factory=list)
    sorted_by: Literal["none", "asc", "desc"] | None = "none"

    def get_default_description(self) -> str:
        """Describes column selections, renames, and drops."""
        if not self.select_input:
            return ""
        parts = []
        renames = [s for s in self.select_input if s.old_name != s.new_name and s.keep]
        drops = [s for s in self.select_input if not s.keep]
        type_changes = [s for s in self.select_input if s.data_type_change and s.keep]
        if renames:
            rename_strs = [f"{r.old_name} -> {r.new_name}" for r in renames[:3]]
            parts.append("Rename: " + ", ".join(rename_strs))
            if len(renames) > 3:
                parts[-1] += f" (+{len(renames) - 3} more)"
        if drops:
            drop_names = [d.old_name for d in drops[:3]]
            parts.append("Drop: " + ", ".join(drop_names))
            if len(drops) > 3:
                parts[-1] += f" (+{len(drops) - 3} more)"
        if type_changes and not renames and not drops:
            cast_strs = [f"{t.old_name} to {t.data_type}" for t in type_changes[:3]]
            parts.append("Cast: " + ", ".join(cast_strs))
            if len(type_changes) > 3:
                parts[-1] += f" (+{len(type_changes) - 3} more)"
        return "; ".join(parts) if parts else ""

    def to_yaml_dict(self) -> NodeSelectYaml:
        """Converts the select node settings to a dictionary for YAML serialization."""
        result: NodeSelectYaml = {
            "cache_results": bool(self.cache_results),
            "execution_location": self.execution_location,
            "keep_missing": self.keep_missing,
            "select_input": [s.to_yaml_dict() for s in self.select_input],
            "sorted_by": self.sorted_by,
        }
        if self.output_field_config:
            result["output_field_config"] = {
                "enabled": self.output_field_config.enabled,
                "validation_mode_behavior": self.output_field_config.validation_mode_behavior,
                "validate_data_types": self.output_field_config.validate_data_types,
                "fields": [
                    {
                        "name": f.name,
                        "data_type": f.data_type,
                        "default_value": f.default_value,
                    }
                    for f in self.output_field_config.fields
                ],
            }
        return result


class NodeFilter(NodeSingleInput):
    """Settings for a node that filters rows based on a condition."""

    filter_input: transform_schema.FilterInput
    # True emits "pass" (output-0, matching rows) and "fail" (output-1, the rest).
    split_mode: bool = False

    @property
    def output_names(self) -> list[str] | None:
        """Declared output handles, so the canvas can build both without the drawer.

        The template's ``output`` stays 1 for backwards compatibility; the canvas
        sizes the handle list off ``max(output, len(output_names))``. Matches the
        keys ``FlowDataEngine.filter_split`` produces at run time.
        """
        return ["pass", "fail"] if self.split_mode else None

    def get_default_description(self) -> str:
        """Describes the filter condition."""
        fi = self.filter_input
        if fi.mode == "advanced" and fi.advanced_filter:
            expr = fi.advanced_filter
            if len(expr) > 80:
                expr = expr[:77] + "..."
            return expr
        if fi.mode == "basic" and fi.basic_filter:
            bf = fi.basic_filter
            if not bf.field:
                return ""
            op = bf.operator
            op_str = op.to_symbol() if hasattr(op, "to_symbol") else str(op)
            if op_str in ("is_null", "is_not_null"):
                return f"{bf.field} {op_str}"
            if op_str == "between" and bf.value2:
                return f"{bf.field} between {bf.value} and {bf.value2}"
            return f"{bf.field} {op_str} {bf.value}"
        return ""


class NodeSort(NodeSingleInput):
    """Settings for a node that sorts the data by one or more columns."""

    sort_input: list[transform_schema.SortByInput] = Field(default_factory=list)

    def get_default_description(self) -> str:
        """Describes the sort columns and directions."""
        if not self.sort_input:
            return ""
        parts = [f"{s.column} {s.how or 'asc'}" for s in self.sort_input[:3]]
        desc = "Sort by " + ", ".join(parts)
        if len(self.sort_input) > 3:
            desc += f" (+{len(self.sort_input) - 3} more)"
        return desc


class NodeTextToRows(NodeSingleInput):
    """Settings for a node that splits a text column into multiple rows."""

    text_to_rows_input: transform_schema.TextToRowsInput

    def get_default_description(self) -> str:
        """Describes the text-to-rows split operation."""
        t = self.text_to_rows_input
        delim = t.split_fixed_value if t.split_by_fixed_value else t.split_by_column
        return f"Split {t.column_to_split} by '{delim}'"


SampleMethod = Literal["first", "random", "random_fraction"]


class NodeSample(NodeSingleInput):
    """Settings for a node that samples a subset of the data.

    ``sample_method`` selects between a cheap top-N slice and a uniform random
    sample. It defaults to ``"first"`` so flows saved before random sampling
    existed (which only carry ``sample_size``) keep their exact behaviour.
    ``fraction`` is a percentage and only read by ``"random_fraction"``;
    ``seed`` only by the two random methods, where ``None`` means a fresh
    permutation on every run.
    """

    sample_method: SampleMethod = "first"
    sample_size: int = 1000
    fraction: float = 10.0
    seed: int | None = None

    @model_validator(mode="after")
    def _validate_sample(self) -> "NodeSample":
        # sample_size stays unvalidated: the old UI allowed 0 and flows saved with it must load.
        if self.sample_method == "random_fraction" and not 0 < self.fraction <= 100:
            raise ValueError("fraction must be greater than 0 and at most 100")
        return self

    def get_default_description(self) -> str:
        """Describes the sampling method and size."""
        if self.sample_method == "random":
            return f"Random {self.sample_size} rows"
        if self.sample_method == "random_fraction":
            return f"Random {self.fraction:g}% of rows"
        return f"First {self.sample_size} rows"


class RandomSplitGroup(BaseModel):
    """A single output partition in a random split."""

    name: str
    percentage: float


class NodeRandomSplit(NodeSingleInput):
    """Settings for a node that randomly partitions rows into N labeled outputs."""

    splits: list[RandomSplitGroup] = Field(
        default_factory=lambda: [
            RandomSplitGroup(name="train", percentage=80.0),
            RandomSplitGroup(name="test", percentage=20.0),
        ]
    )
    seed: int | None = None

    @model_validator(mode="after")
    def _validate_splits(self) -> "NodeRandomSplit":
        if not self.splits:
            raise ValueError("At least one split is required")
        if len(self.splits) > 10:
            raise ValueError("At most 10 splits are supported")
        names = [s.name for s in self.splits]
        if len(set(names)) != len(names):
            raise ValueError("Split names must be unique")
        for s in self.splits:
            if not s.name or not s.name[0].isalpha() or not all(c.isalnum() or c == "_" for c in s.name):
                raise ValueError(
                    f"Invalid split name: {s.name!r} (must start with a letter; alphanumeric/underscore only)"
                )
            if s.percentage <= 0:
                raise ValueError(f"Split {s.name!r} percentage must be > 0")
        if abs(sum(s.percentage for s in self.splits) - 100.0) > 0.01:
            raise ValueError("Split percentages must sum to 100")
        return self

    @property
    def output_names(self) -> list[str]:
        return [s.name for s in self.splits]

    def get_default_description(self) -> str:
        return " / ".join(f"{s.name} {s.percentage:g}%" for s in self.splits)


class NodeRecordId(NodeSingleInput):
    """Settings for a node that adds a unique record ID column."""

    record_id_input: transform_schema.RecordIdInput

    def get_default_description(self) -> str:
        """Describes the record ID column being added."""
        r = self.record_id_input
        desc = f"Add column '{r.output_column_name}'"
        if r.group_by and r.group_by_columns:
            cols = ", ".join(r.group_by_columns[:3])
            desc += f" per group ({cols})"
        return desc


class NodeJoin(NodeMultiInput):
    """Settings for a node that performs a standard SQL-style join."""

    auto_generate_selection: bool = True
    verify_integrity: bool = True
    join_input: transform_schema.JoinInput
    auto_keep_all: bool = True
    auto_keep_right: bool = True
    auto_keep_left: bool = True

    def get_default_description(self) -> str:
        """Describes the join type and key columns."""
        ji = self.join_input
        how = ji.how
        if ji.join_mapping:
            keys = [
                f"{jm.left_col} = {jm.right_col}" if jm.left_col != jm.right_col else jm.left_col
                for jm in ji.join_mapping[:3]
            ]
            key_str = ", ".join(keys)
            if len(ji.join_mapping) > 3:
                key_str += f" (+{len(ji.join_mapping) - 3} more)"
            return f"{how} join on {key_str}"
        return f"{how} join"

    def to_yaml_dict(self) -> NodeJoinYaml:
        """Converts the join node settings to a dictionary for YAML serialization."""
        result: NodeJoinYaml = {
            "cache_results": self.cache_results,
            "execution_location": self.execution_location,
            "auto_generate_selection": self.auto_generate_selection,
            "verify_integrity": self.verify_integrity,
            "join_input": self.join_input.to_yaml_dict(),
            "auto_keep_all": self.auto_keep_all,
            "auto_keep_right": self.auto_keep_right,
            "auto_keep_left": self.auto_keep_left,
        }
        if self.output_field_config:
            result["output_field_config"] = {
                "enabled": self.output_field_config.enabled,
                "validation_mode_behavior": self.output_field_config.validation_mode_behavior,
                "validate_data_types": self.output_field_config.validate_data_types,
                "fields": [
                    {
                        "name": f.name,
                        "data_type": f.data_type,
                        "default_value": f.default_value,
                    }
                    for f in self.output_field_config.fields
                ],
            }
        return result


class NodeCrossJoin(NodeMultiInput):
    """Settings for a node that performs a cross join."""

    auto_generate_selection: bool = True
    verify_integrity: bool = True
    cross_join_input: transform_schema.CrossJoinInput
    auto_keep_all: bool = True
    auto_keep_right: bool = True
    auto_keep_left: bool = True

    def get_default_description(self) -> str:
        """Describes the cross join."""
        return "Cross join"

    def to_yaml_dict(self) -> NodeCrossJoinYaml:
        """Converts the cross join node settings to a dictionary for YAML serialization."""
        result: NodeCrossJoinYaml = {
            "cache_results": self.cache_results,
            "execution_location": self.execution_location,
            "auto_generate_selection": self.auto_generate_selection,
            "verify_integrity": self.verify_integrity,
            "cross_join_input": self.cross_join_input.to_yaml_dict(),
            "auto_keep_all": self.auto_keep_all,
            "auto_keep_right": self.auto_keep_right,
            "auto_keep_left": self.auto_keep_left,
        }
        if self.output_field_config:
            result["output_field_config"] = {
                "enabled": self.output_field_config.enabled,
                "validation_mode_behavior": self.output_field_config.validation_mode_behavior,
                "validate_data_types": self.output_field_config.validate_data_types,
                "fields": [
                    {
                        "name": f.name,
                        "data_type": f.data_type,
                        "default_value": f.default_value,
                    }
                    for f in self.output_field_config.fields
                ],
            }
        return result


class NodeFuzzyMatch(NodeJoin):
    """Settings for a node that performs a fuzzy join based on string similarity."""

    join_input: transform_schema.FuzzyMatchInput

    def get_default_description(self) -> str:
        """Describes the fuzzy match join."""
        ji = self.join_input
        how = ji.how
        if ji.join_mapping:
            keys = [
                f"{fm.left_col} ~ {fm.right_col}" if fm.left_col != fm.right_col else fm.left_col
                for fm in ji.join_mapping[:3]
            ]
            key_str = ", ".join(keys)
            if len(ji.join_mapping) > 3:
                key_str += f" (+{len(ji.join_mapping) - 3} more)"
            return f"Fuzzy {how} join on {key_str}"
        return f"Fuzzy {how} join"

    def to_yaml_dict(self) -> NodeFuzzyMatchYaml:
        """Converts the fuzzy match node settings to a dictionary for YAML serialization."""
        result: NodeFuzzyMatchYaml = {
            "cache_results": self.cache_results,
            "execution_location": self.execution_location,
            "auto_generate_selection": self.auto_generate_selection,
            "verify_integrity": self.verify_integrity,
            "join_input": self.join_input.to_yaml_dict(),
            "auto_keep_all": self.auto_keep_all,
            "auto_keep_right": self.auto_keep_right,
            "auto_keep_left": self.auto_keep_left,
        }
        if self.output_field_config:
            result["output_field_config"] = {
                "enabled": self.output_field_config.enabled,
                "validation_mode_behavior": self.output_field_config.validation_mode_behavior,
                "validate_data_types": self.output_field_config.validate_data_types,
                "fields": [
                    {
                        "name": f.name,
                        "data_type": f.data_type,
                        "default_value": f.default_value,
                    }
                    for f in self.output_field_config.fields
                ],
            }
        return result


class NodeDatasource(NodeBase):
    """Base settings for a node that acts as a data source."""

    file_ref: str = None


class RawData(BaseModel):
    """Represents data in a raw, columnar format for manual input."""

    columns: list[MinimalFieldInfo] = Field(
        ...,
        description=("Schema in column order. The i-th MinimalFieldInfo describes the values " "in data[i]."),
    )
    data: list[list] = Field(
        ...,
        description=(
            "Columnar layout: data[i] is the list of values for columns[i], in column "
            "order. len(data) must equal len(columns); each inner list has the same "
            "length (one entry per row). For two rows of {name, age}, emit "
            '[["Alice", "Bob"], [30, 25]] — NOT [["Alice", 30], ["Bob", 25]]. '
            "Reading rows back is `data[col_idx][row_idx]`."
        ),
    )

    @staticmethod
    def _infer_data_type(column_values: list) -> str:
        # Mixed int/float columns become Float64: typing by the first value would truncate floats.
        types = {type(v) for v in column_values if v is not None}
        if not types:
            return str(pl.String())
        if types == {int, float}:
            return str(pl.Float64())
        value_type = next(iter(types))
        # Nested values have no flat dtype name; the inner type is inferred at construction.
        if issubclass(value_type, list | tuple):
            return "List"
        if issubclass(value_type, dict):
            return "Struct"
        return str(pl.DataType.from_python(value_type))

    @classmethod
    def from_pylist(cls, pylist: list[dict]):
        """Creates a RawData object from a list of Python dictionaries."""
        if len(pylist) == 0:
            return cls(columns=[], data=[])
        pylist = ensure_similarity_dicts(pylist)
        values = [standardize_col_dtype([vv for vv in c]) for c in zip(*(r.values() for r in pylist), strict=False)]
        columns = [
            MinimalFieldInfo(name=name, data_type=cls._infer_data_type(column_values))
            for name, column_values in zip(pylist[0].keys(), values, strict=True)
        ]
        return cls(columns=columns, data=values)

    @classmethod
    def from_pydict(cls, pydict: dict[str, list]):
        """Creates a RawData object from a dictionary of lists."""
        if len(pydict) == 0:
            return cls(columns=[], data=[])
        values = [standardize_col_dtype(column_values) for column_values in pydict.values()]
        columns = [
            MinimalFieldInfo(name=name, data_type=cls._infer_data_type(column_values))
            for name, column_values in zip(pydict.keys(), values, strict=True)
        ]
        return cls(columns=columns, data=values)

    def to_pylist(self) -> list[dict]:
        """Converts the RawData object back into a list of Python dictionaries."""
        return [{c.name: self.data[ci][ri] for ci, c in enumerate(self.columns)} for ri in range(len(self.data[0]))]


class NodeManualInput(NodeBase):
    """Settings for a node that allows direct data entry in the UI."""

    raw_data_format: RawData

    @model_validator(mode="before")
    @classmethod
    def _coerce_none_raw_data_format(cls, values):
        if isinstance(values, dict) and values.get("raw_data_format") is None:
            return {**values, "raw_data_format": {"columns": [], "data": []}}
        return values

    def get_default_description(self) -> str:
        """Describes the manual input columns."""
        if self.raw_data_format and self.raw_data_format.columns:
            cols = [c.name for c in self.raw_data_format.columns[:5]]
            desc = ", ".join(cols)
            if len(self.raw_data_format.columns) > 5:
                desc += f" (+{len(self.raw_data_format.columns) - 5} more)"
            num_rows = (
                len(self.raw_data_format.data[0]) if self.raw_data_format.data and self.raw_data_format.data[0] else 0
            )
            return f"{len(self.raw_data_format.columns)} cols, {num_rows} rows: {desc}"
        return ""


class NodeRead(NodeBase):
    """Settings for a node that reads data from a file."""

    received_file: ReceivedTable

    def get_default_description(self) -> str:
        """Describes the file being read."""
        rf = self.received_file
        name = rf.name or Path(rf.path).name
        return f"{name} ({rf.file_type})"


class NodeListFiles(NodeBase):
    """Settings for a node that lists the files inside a directory.

    The output schema is fixed (see ``LIST_FILES_SCHEMA`` in the flow graph), so the
    directory is only ever walked at run time — never during schema prediction.
    """

    path: str = ""
    file_types: list[str] = Field(default_factory=list)
    recursive: bool = False
    max_depth: int = Field(default=5, ge=1, le=50)
    include_hidden: bool = False
    include_files: bool = True
    include_directories: bool = False
    max_files: int | None = Field(default=None, ge=1)

    @field_validator("file_types", mode="before")
    @classmethod
    def _normalize_file_types(cls, v):
        """Accepts ``.csv``/``CSV``/``csv`` alike and drops blanks."""
        if v is None:
            return []
        if isinstance(v, str):
            v = [part for part in re.split(r"[,\s]+", v) if part]
        return [str(t).strip().lstrip(".").lower() for t in v if str(t).strip().lstrip(".")]

    @model_validator(mode="after")
    def _at_least_one_entry_kind(self):
        if not self.include_files and not self.include_directories:
            raise ValueError("list_files must include files, directories, or both")
        return self

    def get_default_description(self) -> str:
        """Describes the directory being listed."""
        if not self.path:
            return ""
        name = Path(self.path).name or self.path
        bits = [name]
        if self.file_types:
            bits.append(", ".join(f".{t}" for t in self.file_types[:3]))
        if self.recursive:
            bits.append("recursive")
        return " · ".join(bits)


class DatabaseConnection(BaseModel):
    """Defines the connection parameters for a database."""

    database_type: str = "postgresql"
    username: str | None = None
    password_ref: SecretRef | None = None
    host: str | None = None
    port: int | None = None
    database: str | None = None
    url: str | None = None

    @field_validator("database_type")
    @classmethod
    def known_database_type(cls, v: str) -> str:
        from shared.db_dialects import KNOWN_DIALECT_NAMES

        low = v.lower()
        if low not in KNOWN_DIALECT_NAMES:
            raise ValueError(f"Unsupported database type '{v}'. Supported types: {', '.join(KNOWN_DIALECT_NAMES)}")
        return low

    @field_validator("password_ref", mode="before")
    @classmethod
    def empty_string_to_none(cls, v):
        if v == "":
            return None
        return v


class FullDatabaseConnection(BaseModel):
    """A complete database connection model including the secret password."""

    connection_name: str
    database_type: str = "postgresql"
    username: str
    password: SecretStr
    host: str | None = None
    port: int | None = None
    database: str | None = None
    ssl_enabled: bool | None = False
    url: str | None = None
    # Snowflake only: what ``password`` holds (oauth, access_token, key_pair) and the session's role and warehouse
    auth_method: str | None = None
    role: str | None = None
    warehouse: str | None = None
    # A connection a provider elsewhere keeps: its password here is empty, the run is granted it where the step runs
    granted: bool = Field(default=False, exclude=True)

    @field_validator("database_type")
    @classmethod
    def normalize_database_type(cls, v: str) -> str:
        # lowercase only, no vocabulary check: legacy stored types (e.g. redshift) must keep loading
        return v.lower()


class FullDatabaseConnectionInterface(BaseModel):
    """A database connection model intended for UI display, omitting the password."""

    connection_name: str
    database_type: str = "postgresql"
    username: str
    host: str | None = None
    port: int | None = None
    database: str | None = None
    ssl_enabled: bool | None = False
    url: str | None = None
    auth_method: str | None = None
    role: str | None = None
    warehouse: str | None = None
    id: int | None = None
    access: AccessInfo | None = None
    source: Literal["local", "hub"] = "local"


def _check_sql_identifier(v, *, single_part: bool = False):
    """A dotted identifier path whose parts are plain (letters, digits, ``_``, ``$``) or double-quoted.

    That is the widest shape any dialect takes: a node names a connection, not a type, so the dialect's own,
    stricter rule is applied where the name is used (``DbDialect.checked_identifier_path``). Empty passes (the
    field is optional).
    """
    if v is not None and v != "":
        fits = isinstance(v, str) and (IDENTIFIER.match(v) if single_part else is_identifier_path(v))
        if not fits:
            raise ValueError(f"Invalid SQL identifier: '{v}'. {QUOTED_NAME_HINT}")
    return v


def _blank_database_name(v):
    """A blank database name means the connection's default database; a set one is a single identifier."""
    if isinstance(v, str) and not v.strip():
        return None
    return _check_sql_identifier(v.strip() if isinstance(v, str) else v, single_part=True)


def _drop_unset_database_name(data: Any, database_name: str | None) -> Any:
    """Leave an unset ``database_name`` out of a dump, so a node without one writes no such key.

    Saved files, settings fingerprints and the share payload of such a node then match those of a file
    written without the field.
    """
    if isinstance(data, dict) and database_name is None:
        data.pop("database_name", None)
    return data


class DatabaseSettings(BaseModel):
    """Defines settings for reading from a database, either via table or query.

    ``database_name`` is optional: unset, the node reads from the connection's default database. Set, table mode
    reads ``database_name.schema_name.table_name`` (a schema is then required); query mode keeps it as the node's
    setting and leaves the SQL as written.
    """

    connection_mode: Literal["inline", "reference"] | None = "inline"
    database_connection: DatabaseConnection | None = None
    database_connection_name: str | None = None
    database_name: str | None = None
    schema_name: str | None = None
    table_name: str | None = None
    query: str | None = None
    query_mode: Literal["query", "table", "reference"] = "table"

    @field_validator("table_name", "schema_name", mode="before")
    @classmethod
    def validate_sql_identifier(cls, v):
        return _check_sql_identifier(v)

    @field_validator("database_name", mode="before")
    @classmethod
    def validate_database_name(cls, v):
        return _blank_database_name(v)

    @model_serializer(mode="wrap")
    def _serialize_without_unset_database(self, handler: Any, _info: Any) -> Any:
        return _drop_unset_database_name(handler(self), self.database_name)

    @model_validator(mode="after")
    def validate_table_or_query(self):
        if (not self.table_name and not self.query) and self.query_mode == "inline":
            raise ValueError("Either 'table_name' or 'query' must be provided")

        if self.connection_mode == "inline" and self.database_connection is None:
            raise ValueError("When 'connection_mode' is 'inline', 'database_connection' must be provided")

        if self.connection_mode == "reference" and not self.database_connection_name:
            raise ValueError("When 'connection_mode' is 'reference', 'database_connection_name' must be provided")

        return self


class DatabaseWriteSettings(BaseModel):
    """Defines settings for writing data to a database table.

    ``database_name`` is optional: unset, the table goes to the connection's default database. Set, the target is
    ``database_name.schema_name.table_name`` and a schema is required.
    """

    connection_mode: Literal["inline", "reference"] | None = "inline"
    database_connection: DatabaseConnection | None = None
    database_connection_name: str | None = None
    table_name: str
    database_name: str | None = None
    schema_name: str | None = None
    if_exists: Literal["append", "replace", "fail"] | None = "append"

    @field_validator("table_name", "schema_name", mode="before")
    @classmethod
    def validate_sql_identifier(cls, v):
        return _check_sql_identifier(v)

    @field_validator("database_name", mode="before")
    @classmethod
    def validate_database_name(cls, v):
        return _blank_database_name(v)

    @model_serializer(mode="wrap")
    def _serialize_without_unset_database(self, handler: Any, _info: Any) -> Any:
        return _drop_unset_database_name(handler(self), self.database_name)


class NodeDatabaseReader(NodeBase):
    """Settings for a node that reads from a database."""

    database_settings: DatabaseSettings
    fields: list[MinimalFieldInfo] | None = None

    def get_default_description(self) -> str:
        """Describes the database source."""
        ds = self.database_settings
        if ds.query_mode == "table" and ds.table_name:
            table = ".".join(p for p in (ds.database_name, ds.schema_name, ds.table_name) if p)
            return f"Read from {table}"
        if ds.query_mode == "query" and ds.query:
            q = ds.query
            if len(q) > 60:
                q = q[:57] + "..."
            return f"Query: {q}"
        return ""


class NodeDatabaseWriter(NodeSingleInput):
    """Settings for a node that writes data to a database."""

    database_write_settings: DatabaseWriteSettings

    def get_default_description(self) -> str:
        """Describes the database write target."""
        dw = self.database_write_settings
        table = ".".join(p for p in (dw.database_name, dw.schema_name, dw.table_name) if p)
        return f"Write to {table} ({dw.if_exists})"


class NodeCloudStorageReader(NodeBase):
    """Settings for a node that reads from a cloud storage service (S3, GCS, etc.)."""

    cloud_storage_settings: CloudStorageReadSettings
    fields: list[MinimalFieldInfo] | None = None

    def get_default_description(self) -> str:
        """Describes the cloud storage source."""
        cs = self.cloud_storage_settings
        suffix = ""
        if cs.cdc_mode == "since_version":
            v = cs.cdc_from_version
            suffix = f" [changes since {v if isinstance(v, str) else f'v{v}'}]"
        elif cs.cdc_mode == "since_timestamp":
            suffix = f" [changes since {cs.cdc_from_timestamp}]"
        source = cs.resource_path if cs.resource_path.strip() else "(no path set)"
        return f"Read {source} ({cs.file_format}){suffix}"


class NodeCloudStorageWriter(NodeSingleInput):
    """Settings for a node that writes to a cloud storage service."""

    cloud_storage_settings: CloudStorageWriteSettings

    def get_default_description(self) -> str:
        """Describes the cloud storage write target."""
        cs = self.cloud_storage_settings
        mode = "" if cs.write_mode == "overwrite" else f", {cs.write_mode}"
        target = f"to {cs.resource_path}" if cs.resource_path.strip() else "(no path set)"
        return f"Write {target} ({cs.file_format}{mode})"


class ExternalSource(BaseModel):
    """Base model for data coming from a predefined external source."""

    orientation: str = "row"
    fields: list[MinimalFieldInfo] | None = None


class SampleUsers(ExternalSource):
    """Settings for generating a sample dataset of users."""

    SAMPLE_USERS: bool
    class_name: str = "sample_users"
    size: int = 100


class NodeExternalSource(NodeBase):
    """Settings for a node that connects to a registered external data source."""

    identifier: str
    source_settings: SampleUsers

    def get_default_description(self) -> str:
        """Describes the external source."""
        return self.identifier


class GoogleAnalyticsFilter(BaseModel):
    """A single filter applied to a GA4 dimension or metric.

    ``field`` must match one of the selected dimensions or metrics; the worker
    auto-routes the filter into either the request's ``dimension_filter`` (for
    string-typed dimensions) or ``metric_filter`` (for numeric-typed metrics).

    Supported operators — strings (dimensions):
      - ``equals``, ``not_equals``
      - ``contains``, ``begins_with``, ``ends_with``
      - ``regex``  (full regex match)
      - ``in_list``, ``not_in_list``  (comma-separated ``value``)

    Supported operators — numeric (metrics):
      - ``equals``, ``not_equals``
      - ``less_than``, ``less_equal``, ``greater_than``, ``greater_equal``
      - ``between``  (comma-separated ``"low,high"``)

    Multiple filters on the same kind are AND-combined. String matching is
    case-insensitive by default (``case_sensitive=False`` below).
    """

    field: str
    operator: str
    value: str = ""
    case_sensitive: bool = False


class GoogleAnalyticsOrderBy(BaseModel):
    """A single sort entry applied to the GA4 report.

    ``field`` must match one of the selected dimensions or metrics; the worker
    routes it into a ``DimensionOrderBy`` or ``MetricOrderBy`` accordingly.
    ``descending=True`` produces a descending sort. Sort entries are applied in
    list order.
    """

    field: str
    descending: bool = False


class GoogleAnalyticsSettings(BaseModel):
    """UI settings for a Google Analytics 4 reader node.

    Credentials are NOT stored inline: ``ga_connection_name`` is a reference to
    a Google Analytics connection managed under ``/ga_connections`` (whose
    service-account JSON is encrypted at rest).
    """

    ga_connection_name: str
    property_id: str
    start_date: str = "7daysAgo"
    end_date: str = "yesterday"
    metrics: list[str] = Field(default_factory=list)
    dimensions: list[str] = Field(default_factory=list)
    # ``None`` means "fetch everything the report returns".
    limit: int | None = None
    # Filters in the same category (dimension or metric) are AND-combined.
    filters: list[GoogleAnalyticsFilter] = Field(default_factory=list)
    order_bys: list[GoogleAnalyticsOrderBy] = Field(default_factory=list)


class NodeGoogleAnalyticsReader(NodeBase):
    """Settings for a node that reads from a Google Analytics 4 property."""

    google_analytics_settings: GoogleAnalyticsSettings
    fields: list[MinimalFieldInfo] | None = None

    def get_default_description(self) -> str:
        """Describes the GA4 query."""
        s = self.google_analytics_settings
        pieces = []
        if s.property_id:
            pieces.append(f"property {s.property_id}")
        if s.metrics:
            metrics_preview = ", ".join(s.metrics[:3])
            if len(s.metrics) > 3:
                metrics_preview += f" (+{len(s.metrics) - 3} more)"
            pieces.append(f"metrics: {metrics_preview}")
        if s.start_date and s.end_date:
            pieces.append(f"{s.start_date} .. {s.end_date}")
        return " | ".join(pieces)


class RestApiAuthSettings(BaseModel):
    """Authentication settings for a REST API reader node.

    The credential (API key / bearer token / basic password, per ``auth_type``)
    is NOT stored inline. ``secret_name`` references a secret in the user's
    secret store — created once via the Secrets manager and reusable across
    nodes — mirroring how the database reader references a stored password. The
    ``.flowfile`` persists only the reference name, never the credential itself.

    ``secret`` is an optional inline plaintext for programmatic use
    (``flowfile_frame.read_api``); it is encrypted with the master key and
    cleared, never persisted.
    """

    auth_type: Literal["none", "api_key", "bearer", "basic"] = "none"
    # API key placement
    api_key_name: str = "X-API-Key"
    api_key_location: Literal["header", "query"] = "header"
    # Basic auth username (not secret)
    basic_username: str = ""
    # Reference to a stored secret holding the credential value (empty = none).
    secret_name: str = ""
    # Optional inline plaintext for programmatic use; encrypted, never persisted.
    secret: str | None = None


class RestApiPaginationSettings(BaseModel):
    """Pagination strategy and parameters for a REST API reader node."""

    pagination_type: Literal["none", "offset", "page", "cursor"] = "none"
    # offset / limit
    offset_param: str = "offset"
    limit_param: str = "limit"
    page_size: int = 100
    # page number
    page_param: str = "page"
    start_page: int = 1
    # cursor / next-page token
    cursor_param: str = "cursor"
    cursor_request_location: Literal["query", "body"] = "query"
    cursor_location: Literal["body", "header"] = "body"
    cursor_response_path: str = ""
    initial_cursor: str = ""
    # safety caps
    max_pages: int = 1000
    max_records: int | None = None
    page_delay_seconds: float = 0.0


class RestApiSettings(BaseModel):
    """UI settings for a REST API reader node.

    Secrets are stored inline but encrypted (see ``RestApiAuthSettings``). JSON
    is the only supported response format; ``record_path`` is a dot-path that
    locates the record array within the response body (empty = top-level).
    """

    url: str = ""
    method: Literal["GET", "POST"] = "GET"
    headers: dict[str, str] = Field(default_factory=dict)
    query_params: dict[str, str] = Field(default_factory=dict)
    json_body: Any | None = None
    auth: RestApiAuthSettings = Field(default_factory=RestApiAuthSettings)
    pagination: RestApiPaginationSettings = Field(default_factory=RestApiPaginationSettings)
    record_path: str = ""
    timeout_seconds: float = 30.0
    max_retries: int = 3

    @model_validator(mode="after")
    def _cursor_in_body_needs_post(self) -> "RestApiSettings":
        p = self.pagination
        if p.pagination_type == "cursor" and p.cursor_request_location == "body" and self.method != "POST":
            raise ValueError(
                "A cursor sent in the JSON body needs the POST method; "
                "switch the method to POST or send the cursor as a query parameter."
            )
        return self

    @model_validator(mode="after")
    def _cursor_in_body_needs_an_object(self) -> "RestApiSettings":
        p, body = self.pagination, self.json_body
        in_body = p.pagination_type == "cursor" and p.cursor_request_location == "body"
        is_reference = isinstance(body, str) and "${" in body
        if in_body and body is not None and not isinstance(body, dict) and not is_reference:
            raise ValueError("A cursor sent in the JSON body needs the body to be a JSON object.")
        return self


class NodeRestApiReader(NodeBase):
    """Settings for a node that reads from a REST API."""

    rest_api_settings: RestApiSettings
    fields: list[MinimalFieldInfo] | None = None

    def get_default_description(self) -> str:
        """Describes the REST API request."""
        s = self.rest_api_settings
        pieces: list[str] = []
        if s.url:
            pieces.append(f"{s.method} {s.url}")
        if s.pagination and s.pagination.pagination_type != "none":
            pieces.append(f"paginated: {s.pagination.pagination_type}")
        return " | ".join(pieces)


class NodeFormula(NodeSingleInput):
    """Settings for a node that applies an ordered list of formulas to create/modify columns.

    Entries are evaluated SEQUENTIALLY: entry N sees the base columns plus the outputs of
    entries 1..N-1, exactly equivalent to N chained single-formula nodes. This is the
    deliberate opposite of ``FlowDataEngine.build_multi_field_formula_expressions``, which
    puts every expression in a SINGLE ``with_columns`` call so each one reads the ORIGINAL
    input values.

    ``function`` is the legacy single-entry field; ``functions`` is the ordered list and is
    authoritative. Normalisation fills ``functions`` from ``function`` when only the legacy
    field was given (so flows saved before multi-entry load unchanged), then mirrors it back
    onto ``function`` — the SAME object, not a copy — only when there is exactly one entry.
    On dump the ``function`` key is omitted entirely for zero or 2+ entries, so an older
    Flowfile fails visibly on a multi-entry node instead of silently running only entry 1.
    """

    function: transform_schema.FunctionInput | None = None
    functions: list[transform_schema.FunctionInput] | None = None

    @model_validator(mode="after")
    def _normalize_entries(self) -> "NodeFormula":
        if self.functions is None:
            self.functions = [self.function] if self.function is not None else []
        self.function = self.functions[0] if len(self.functions) == 1 else None
        return self

    @model_serializer(mode="wrap")
    def _serialize_entries(self, handler: Any, _info: Any) -> Any:
        data = handler(self)
        if isinstance(data, dict) and len(self.entries) != 1:
            data.pop("function", None)
        return data

    @property
    def entries(self) -> list[transform_schema.FunctionInput]:
        """The ordered formula entries; empty when the node produces nothing."""
        return self.functions or []

    def active_entries(self) -> list[tuple[int, transform_schema.FunctionInput]]:
        """The entries with a non-blank expression, each with its 1-based row position.

        Positions count blank rows too, so an error message names the row the user sees.
        Blank expressions are skipped entirely: no column, no error.
        """
        return [
            (position, entry)
            for position, entry in enumerate(self.entries, start=1)
            if entry is not None and (entry.function or "").strip()
        ]

    @staticmethod
    def _describe_entry(entry: transform_schema.FunctionInput, max_expression_length: int) -> str:
        name = entry.field.name if entry.field else ""
        expr = entry.function or ""
        if len(expr) > max_expression_length:
            expr = expr[: max_expression_length - 3] + "..."
        return f"{name} = {expr}" if name else expr

    def get_default_description(self) -> str:
        """Describes the formula(s) being applied."""
        entries = self.entries
        if not entries:
            return ""
        if len(entries) == 1:
            return self._describe_entry(entries[0], 60)
        description = "; ".join(self._describe_entry(entry, 24) for entry in entries[:2])
        remaining = len(entries) - 2
        return f"{description}; +{remaining} more" if remaining > 0 else description


class NodeMultiFieldFormula(NodeSingleInput):
    """Settings for a node that applies one formula to many columns at once."""

    multi_field_formula_input: transform_schema.MultiFieldFormulaInput = Field(
        default_factory=transform_schema.MultiFieldFormulaInput
    )

    def get_default_description(self) -> str:
        """Describes the formula, the columns it targets and where the results land."""
        s = self.multi_field_formula_input
        expr = (s.formula or "").strip()
        if not expr:
            return ""
        if len(expr) > 60:
            expr = expr[:57] + "..."
        if s.selection_mode == "all":
            scope = "all columns"
        elif s.selection_mode == "list":
            scope = f"{len(s.selected_columns)} column(s)"
        else:
            scope = f"{s.selected_data_type or '(none)'} columns"
        description = f"{expr} on {scope}"
        if s.output_mode == "new":
            description += f" → {s.output_prefix}*{s.output_suffix}"
        return description


class NodeWindowFunctions(NodeSingleInput):
    """Settings for a node that adds rolling, cumulative, rank or tile columns."""

    window_input: transform_schema.WindowFunctionsInput = Field(default_factory=transform_schema.WindowFunctionsInput)

    def get_default_description(self) -> str:
        """Describes the configured window functions."""
        if self.window_input is None or not self.window_input.window_functions:
            return ""
        parts: list[str] = []
        if self.window_input.partition_by:
            cols = ", ".join(self.window_input.partition_by[:3])
            if len(self.window_input.partition_by) > 3:
                cols += f" (+{len(self.window_input.partition_by) - 3} more)"
            parts.append(f"By {cols}")
        ops = self.window_input.window_functions
        op_strs = [f"{w.function}({w.column or ''})".replace("()", "()") for w in ops[:3]]
        if len(ops) > 3:
            op_strs.append(f"+{len(ops) - 3} more")
        parts.append(", ".join(op_strs))
        return ": ".join(parts)


class NodeGroupBy(NodeSingleInput):
    """Settings for a node that performs a group-by and aggregation operation."""

    groupby_input: transform_schema.GroupByInput = None

    def get_default_description(self) -> str:
        """Describes the group-by columns and aggregations."""
        if self.groupby_input is None or not self.groupby_input.agg_cols:
            return ""
        group_cols = [a.old_name for a in self.groupby_input.agg_cols if a.agg == "groupby"]
        agg_cols = [a for a in self.groupby_input.agg_cols if a.agg != "groupby"]
        parts = []
        if group_cols:
            cols_str = ", ".join(group_cols[:3])
            if len(group_cols) > 3:
                cols_str += f" (+{len(group_cols) - 3} more)"
            parts.append(f"By {cols_str}")
        if agg_cols:
            agg_strs = [f"{a.agg}({a.old_name})" for a in agg_cols[:3]]
            if len(agg_cols) > 3:
                agg_strs.append(f"+{len(agg_cols) - 3} more")
            parts.append(", ".join(agg_strs))
        return ": ".join(parts) if parts else ""


class NodePromise(NodeBase):
    """A placeholder node for an operation that has not yet been configured."""

    is_setup: bool = False
    node_type: str


class NodeInputConnection(BaseModel):
    """Represents the input side of a connection between two nodes."""

    node_id: int
    connection_class: InputConnectionClass

    def get_node_input_connection_type(self) -> Literal["main", "right", "left"]:
        """Determines the semantic type of the input (e.g., for a join)."""
        match self.connection_class:
            case "input-0":
                return "main"
            case "input-1":
                return "right"
            case "input-2":
                return "left"
            case _:
                raise ValueError(f"Unexpected connection_class: {self.connection_class}")


class NodePivot(NodeSingleInput):
    """Settings for a node that pivots data from a long to a wide format."""

    pivot_input: transform_schema.PivotInput = None
    output_fields: list[MinimalFieldInfo] | None = None

    def get_default_description(self) -> str:
        """Describes the pivot operation."""
        if self.pivot_input is None:
            return ""
        p = self.pivot_input
        aggs = ", ".join(p.aggregations[:2]) if p.aggregations else ""
        if len(p.aggregations) > 2:
            aggs += f" (+{len(p.aggregations) - 2} more)"
        return f"Pivot {p.value_col} by {p.pivot_column} ({aggs})"


class NodeUnpivot(NodeSingleInput):
    """Settings for a node that unpivots data from a wide to a long format."""

    unpivot_input: transform_schema.UnpivotInput = None

    def get_default_description(self) -> str:
        """Describes the unpivot operation."""
        if self.unpivot_input is None:
            return ""
        u = self.unpivot_input
        if u.value_columns:
            cols = ", ".join(u.value_columns[:3])
            if len(u.value_columns) > 3:
                cols += f" (+{len(u.value_columns) - 3} more)"
            return f"Unpivot {cols}"
        if u.data_type_selector:
            return f"Unpivot {u.data_type_selector} columns"
        return "Unpivot"


class NodeUnion(NodeMultiInput):
    """Settings for a node that concatenates multiple data inputs."""

    union_input: transform_schema.UnionInput = Field(default_factory=transform_schema.UnionInput)

    def get_default_description(self) -> str:
        """Describes the union mode."""
        return f"Union ({self.union_input.mode})"


class NodeOutput(NodeSingleInput):
    """Settings for a node that writes its input to a file."""

    output_settings: OutputSettings

    def get_default_description(self) -> str:
        """Describes the output file target."""
        o = self.output_settings
        return f"{o.name} ({o.file_type})"

    def to_yaml_dict(self) -> NodeOutputYaml:
        """Converts the output node settings to a dictionary for YAML serialization."""
        result: NodeOutputYaml = {
            "cache_results": self.cache_results,
            "execution_location": self.execution_location,
            "output_settings": self.output_settings.to_yaml_dict(),
        }
        if self.output_field_config:
            result["output_field_config"] = {
                "enabled": self.output_field_config.enabled,
                "validation_mode_behavior": self.output_field_config.validation_mode_behavior,
                "validate_data_types": self.output_field_config.validate_data_types,
                "fields": [
                    {
                        "name": f.name,
                        "data_type": f.data_type,
                        "default_value": f.default_value,
                    }
                    for f in self.output_field_config.fields
                ],
            }
        return result


class NodeApiResponse(NodeSingleInput):
    """Settings for a node that marks its input as the body of an HTTP API response.

    This node is a sink (one input, no output). When the flow is published as an
    API endpoint, the data flowing into this node is serialized and returned to the
    caller. During interactive runs it is a pass-through (its result equals its
    input), so previews keep working.
    """

    orientation: Literal["records", "columns"] = "records"
    max_rows: int | None = None

    def get_default_description(self) -> str:
        """Describes the API response shape."""
        limit = f", max {self.max_rows} rows" if self.max_rows else ""
        return f"API response ({self.orientation}{limit})"


def _validate_port_name(name: str, kind: str) -> str:
    """Shared validator for flow_input/flow_output port names."""
    if not name or not name[0].isalpha() or not all(c.isalnum() or c == "_" for c in name):
        raise ValueError(f"Invalid {kind} name: {name!r} (must start with a letter; alphanumeric/underscore only)")
    return name


class NodeFlowInput(NodeManualInput):
    """Named source placeholder inside a subflow.

    Extends NodeManualInput so the sample data reuses the manual-input settings
    shape and editor. Standalone runs serve ``raw_data_format`` (empty frame when
    blank); a parent run_flow node injects real data at execution time.
    """

    input_name: str = "input"

    @field_validator("input_name")
    @classmethod
    def _validate_input_name(cls, v: str) -> str:
        return _validate_port_name(v, "flow input")

    def get_default_description(self) -> str:
        return f"Subflow input '{self.input_name}'"


class NodeFlowOutput(NodeSingleInput):
    """Named passthrough sink marking a subflow output; multiple allowed per flow."""

    output_name: str = "output"

    @field_validator("output_name")
    @classmethod
    def _validate_output_name(cls, v: str) -> str:
        return _validate_port_name(v, "flow output")

    def get_default_description(self) -> str:
        return f"Subflow output '{self.output_name}'"


class SubflowReference(BaseModel):
    """Reference to a catalog-registered flow.

    ``flow_uuid`` is the flow's identity and resolves first. ``registration_id`` is
    install-local, so it resolves only a reference without a uuid. ``namespace`` (the
    full ``"catalog.schema"`` name) and ``name`` find the flow on an install where
    neither resolves. Placing the node re-stamps every field from the registration
    found; ``flow_path`` is display-only.
    """

    registration_id: int
    flow_uuid: str | None = None
    flow_path: str | None = None
    namespace: str | None = None
    name: str | None = None


class RunFlowParameterBinding(BaseModel):
    """How one subflow parameter gets its value for a run_flow execution."""

    parameter_name: str
    source: Literal["default", "constant", "column"] = "default"
    constant_value: str | None = None
    column_name: str | None = None

    @model_validator(mode="after")
    def _validate_source_value(self) -> "RunFlowParameterBinding":
        if self.source == "constant" and self.constant_value is None:
            raise ValueError(f"parameter '{self.parameter_name}': constant binding requires constant_value")
        if self.source == "column" and not self.column_name:
            raise ValueError(f"parameter '{self.parameter_name}': column binding requires column_name")
        return self


class NodeRunFlow(NodeBase):
    """Settings for a node that executes a catalog-registered flow as a subflow.

    ``input_slots``/``output_slots`` persist the last-synced subflow interface
    (flow_input/flow_output names in interface order); connections are keyed to
    handles positionally against them (handle ``input-{i+1}`` <-> input_slots[i];
    ``input-0`` is the reserved parameter-data handle).
    """

    flow_reference: SubflowReference
    input_slots: list[str] = Field(default_factory=list)
    output_slots: list[str] = Field(default_factory=list)
    parameter_specs: list[FlowParameter] = Field(default_factory=list)
    parameter_bindings: list[RunFlowParameterBinding] = Field(default_factory=list)
    iteration_mode: Literal["first_value", "iterate"] = "first_value"
    append_run_metadata: bool = True

    @property
    def input_names(self) -> list[str]:
        """Handle labels, index i <-> handle input-i (index 0 = parameter handle).

        An empty label at index 0 tells the frontend to hide the parameter
        handle (the subflow has no parameters); data handles keep input-1..N.
        """
        param_label = "Parameters" if (self.parameter_specs or self.parameter_bindings) else ""
        return [param_label, *self.input_slots]

    @property
    def output_names(self) -> list[str]:
        # A child without named outputs still emits its run-summary table.
        return list(self.output_slots) or ["Run summary"]

    @model_validator(mode="after")
    def _validate_slots_and_bindings(self) -> "NodeRunFlow":
        if len(self.input_slots) > 9:
            raise ValueError("Subflows with more than 9 data inputs are not supported")
        if len(self.output_slots) > 10:
            raise ValueError("Subflows with more than 10 outputs are not supported")
        if len(set(self.input_slots)) != len(self.input_slots):
            raise ValueError("input_slots must be unique")
        if len(set(self.output_slots)) != len(self.output_slots):
            raise ValueError("output_slots must be unique")
        binding_names = [b.parameter_name for b in self.parameter_bindings]
        if len(set(binding_names)) != len(binding_names):
            raise ValueError("Duplicate parameter bindings")
        return self

    def get_default_description(self) -> str:
        name = self.flow_reference.flow_path or f"registration {self.flow_reference.registration_id}"
        mode = "per row" if self.iteration_mode == "iterate" else "once"
        return f"Run flow {Path(name).stem if self.flow_reference.flow_path else name} ({mode})"


_SCD2_COLUMN_NAME_RE = re.compile(r"^[A-Za-z0-9_-]+$")


class Scd2Settings(BaseModel):
    """Slowly-changing-dimension type 2 configuration for a catalog write.

    The business key is ``CatalogWriteSettings.merge_keys`` — this block only carries the
    change-detection scope and the names of the four generated columns. It is persisted verbatim
    onto the catalog table record (``CatalogTable.scd2_config``) so a reader can filter history
    without ever reading a writer node's settings — minus ``partition_on_current`` and
    ``output_mode``, which describe this write rather than the table's shape.
    """

    compare_columns: list[str] = Field(default_factory=list)  # empty => every non-key, non-system column
    full_snapshot: bool = False  # True => current keys absent from the input get end-dated
    partition_on_current: bool = True  # partition new tables by the is-current column (creation-time)
    # What the writer node emits downstream. Node-local, never persisted on the table record.
    output_mode: Literal["input", "changed", "current"] = "input"
    surrogate_key_column: str = "sk"
    valid_from_column: str = "valid_from"
    valid_to_column: str = "valid_to"
    is_current_column: str = "is_current"

    @property
    def system_columns(self) -> list[str]:
        """The four generated column names, in the primitive's canonical order."""
        return [
            self.surrogate_key_column,
            self.valid_from_column,
            self.valid_to_column,
            self.is_current_column,
        ]

    @model_validator(mode="after")
    def _validate_scd2_columns(self) -> "Scd2Settings":
        cols = self.system_columns
        if any((not c) or c != c.strip() for c in cols):
            raise ValueError("SCD2 column names must be non-empty and free of surrounding whitespace")
        # Mirrors the form's CATALOG_NAME_PATTERN: these names are spliced into the merge's SQL.
        illegal = [c for c in cols if not _SCD2_COLUMN_NAME_RE.match(c)]
        if illegal:
            raise ValueError(
                f"SCD2 column name(s) {illegal} may only contain letters, digits, '_' and '-'. "
                f"Rename the generated column(s) in the catalog writer settings."
            )
        if len(set(cols)) != len(cols):
            raise ValueError(f"SCD2 column names must be unique, got {cols}")
        if len(set(self.compare_columns)) != len(self.compare_columns):
            raise ValueError("compare_columns must not contain duplicates")
        overlap = sorted(set(self.compare_columns) & set(cols))
        if overlap:
            raise ValueError(f"compare_columns may not name SCD2 system columns: {overlap}")
        return self


class CatalogWriteSettings(BaseModel):
    """Settings for writing data to the catalog.

    The target namespace is referenced name-first: ``namespace_full_name`` (``"catalog.schema"``) is
    the portable reference that survives recreation on another machine; ``namespace_id`` is a numeric
    fallback for flows saved before names were stored.

    ``source`` says which catalog the namespace is in: this Flowfile's own (``local``), or the hub this
    Flowfile is connected to (``hub``), where it is named by ``namespace_full_name`` alone and resolved
    on the hub when the flow runs; ``namespace_id`` is null then, an id of another database means nothing.
    """

    table_name: str = ""
    source: Literal["local", "hub"] = "local"
    namespace_id: int | None = None
    namespace_full_name: str | None = None
    description: str | None = None
    write_mode: Literal["overwrite", "error", "append", "upsert", "update", "delete", "scd2", "virtual"] = "overwrite"
    merge_keys: list[str] = Field(default_factory=list)
    partition_by: list[str] = Field(default_factory=list)
    # A dangling block on a non-scd2 physical mode is tolerated: the UI keeps it while toggling modes.
    scd2: Scd2Settings | None = None
    # Enable-only: True turns the Delta change data feed on; False never turns it off.
    track_changes: bool = False

    @model_validator(mode="after")
    def _validate_hub_namespace(self) -> "CatalogWriteSettings":
        if self.source != "hub":
            return self
        if self.namespace_id is not None:
            raise ValueError("A schema on the hub is named by its qualified name (catalog.schema), not by a local id")
        if self.write_mode == "virtual":
            raise ValueError("A virtual table is kept in the local catalog, not on the hub")
        if self.write_mode == "scd2":
            raise ValueError("An SCD2 table on the hub is not supported yet")
        if self.track_changes:
            raise ValueError("Change tracking is set on the hub")
        return self

    @model_validator(mode="after")
    def _validate_merge_keys(self) -> "CatalogWriteSettings":
        validate_delta_write_rules(
            self.write_mode,
            self.merge_keys,
            self.track_changes,
            keyed_modes=MERGE_MODES | {"scd2"},
            untracked_modes=frozenset({"overwrite", "virtual", "scd2"}),
        )
        if self.partition_by and self.write_mode == "virtual":
            raise ValueError("partition_by is not allowed for virtual tables")
        if self.write_mode == "virtual" and self.scd2 is not None:
            raise ValueError("scd2 settings are not allowed for virtual tables")
        if self.write_mode == "scd2":
            cfg = self.scd2 or Scd2Settings()
            if len(set(self.merge_keys)) != len(self.merge_keys):
                raise ValueError("merge_keys must not contain duplicates when write_mode is 'scd2'")
            clash = sorted(set(self.merge_keys) & set(cfg.system_columns))
            if clash:
                raise ValueError(f"merge_keys may not name SCD2 system columns: {clash}")
            hot = sorted(set(self.partition_by) & {cfg.surrogate_key_column, cfg.valid_from_column})
            if hot:
                raise ValueError(f"partition_by may not use high-cardinality SCD2 columns: {hot}")
        return self


class NodeCatalogWriter(NodeSingleInput):
    """Settings for a node that writes its input to the catalog."""

    catalog_write_settings: CatalogWriteSettings = Field(default_factory=CatalogWriteSettings)

    @property
    def output_names(self) -> list[str] | None:
        """The single output handle an SCD2 write declares, so the canvas can build it.

        SCD2 is the one write mode that hands a frame downstream (the input rows plus the four
        generated columns); every other mode is a sink, so the template's ``output`` stays 0 and
        the canvas sizes the handle list off ``max(output, len(output_names))``.
        """
        return ["main"] if self.catalog_write_settings.write_mode == "scd2" else None

    def get_default_description(self) -> str:
        s = self.catalog_write_settings
        return f"Catalog: {s.table_name}" if s.table_name else "Write to Catalog"


class NodeCatalogReader(ChangeFeedReadSettings, NodeBase):
    """Settings for a node that reads a table from the catalog.

    Resolution priority at runtime: ``catalog_table_id`` > ``catalog_full_table_name`` >
    ``(catalog_table_name, catalog_namespace_id)``. The qualified form
    (``catalog_full_table_name`` = ``"schema.table"``) is the preferred human-facing
    identifier when an id isn't available.

    ``source`` says which catalog the table is in: this Flowfile's own (``local``), or the hub this
    Flowfile is connected to (``hub``). A table on the hub is named by ``catalog_full_table_name`` alone,
    always its qualified ``catalog.schema.table``, and resolved on the hub when the flow runs; the local
    ids are null then, since an id of another database means nothing here, and it is read as it is now,
    or by its changes: no version, history view or SQL.

    The change feed ("Read" selector) comes from ``ChangeFeedReadSettings``; only valid when the
    resolved table is change-tracked. ``since_last_run`` is the only mode that keeps a cursor.
    """

    source: Literal["local", "hub"] = "local"
    catalog_table_id: int | None = None
    catalog_full_table_name: str | None = None
    catalog_table_name: str | None = None
    catalog_namespace_id: int | None = None
    delta_version: int | None = None
    # SCD2 history view, ignored for non-SCD2 tables; ``None`` means every version.
    scd2_view: Literal["active", "all", "active_at"] | None = None
    scd2_as_of: str | None = None  # ISO-8601 instant, required when scd2_view == "active_at"
    sql_query: str | None = None
    is_virtual_optimized: bool | None = None
    cdc_consumer_name: str | None = None  # names the cursor; without one it is keyed on flow + node
    cdc_start: Literal["now", "beginning"] = "now"

    @property
    def hub_namespace_name(self) -> str | None:
        """The qualified ``catalog.schema`` of the hub table this reader names; ``None`` off the hub or unnamed."""
        if self.source != "hub" or not self.catalog_full_table_name:
            return None
        namespace, _, _ = self.catalog_full_table_name.rpartition(".")
        return namespace or None

    @model_validator(mode="after")
    def _validate_hub_table(self) -> "NodeCatalogReader":
        if self.source != "hub":
            return self
        if self.catalog_table_id is not None or self.catalog_namespace_id is not None:
            raise ValueError(
                "A table on the hub is named by its qualified name (catalog.schema.table), not by a local id"
            )
        if self.delta_version is not None or self.scd2_view is not None or self.scd2_as_of or self.sql_query:
            raise ValueError("A table on the hub is read whole or by its changes: no version, history view or SQL")
        return self

    @model_validator(mode="after")
    def _validate_cdc(self) -> "NodeCatalogReader":
        if self.cdc_consumer_name is not None:
            name = self.cdc_consumer_name.strip()
            self.cdc_consumer_name = name or None
            if name and not re.fullmatch(r"[A-Za-z0-9_.:-]+", name):
                raise ValueError(f"cdc_consumer_name may only contain letters, digits and _.:- — got {name!r}")
        if self.cdc_mode == "off":
            return self
        if self.sql_query:
            raise ValueError("Change modes are not available for SQL catalog readers")
        if self.delta_version is not None:
            raise ValueError("Change modes cannot be combined with a pinned table version")
        if self.scd2_view not in (None, "all"):
            raise ValueError("Change modes are not available for an SCD2 history view")
        return self

    @model_validator(mode="after")
    def _validate_scd2_view(self) -> "NodeCatalogReader":
        if self.scd2_view == "active_at" and not self.scd2_as_of:
            raise ValueError("scd2_as_of is required when scd2_view is 'active_at'")
        if self.scd2_as_of:
            try:
                # Python 3.10's fromisoformat rejects the trailing "Z" the UI's DateTimePicker emits.
                datetime.fromisoformat(self.scd2_as_of.replace("Z", "+00:00"))
            except ValueError as exc:
                raise ValueError(f"scd2_as_of must be an ISO-8601 datetime: {self.scd2_as_of!r}") from exc
        return self

    def get_default_description(self) -> str:
        if self.sql_query:
            first_line = self.sql_query.strip().split("\n")[0]
            if len(first_line) > 80:
                first_line = first_line[:77] + "..."
            return f"SQL: {first_line}"
        display = self.catalog_full_table_name or self.catalog_table_name
        if display:
            suffix = f" (v{self.delta_version})" if self.delta_version is not None else ""
            if self.scd2_view == "active":
                suffix += " [active]"
            elif self.scd2_view == "active_at" and self.scd2_as_of:
                suffix += f" [as of {self.scd2_as_of}]"
            if self.cdc_mode == "since_last_run":
                suffix += " [changes since last run]"
            elif self.cdc_mode == "since_version":
                v = self.cdc_from_version
                suffix += f" [changes since {v if isinstance(v, str) else f'v{v}'}]"
            elif self.cdc_mode == "since_timestamp":
                suffix += f" [changes since {self.cdc_from_timestamp}]"
            return f"Catalog: {display}{suffix}"
        return "Read from Catalog"


class KafkaSourceSettings(BaseModel):
    """Configuration for reading from a Kafka/Redpanda topic."""

    kafka_connection_id: int | None = None
    kafka_connection_name: str | None = None
    topic_name: str = ""
    value_format: Literal["json"] = "json"
    sync_name: str = ""  # unique key for offset tracking between runs
    start_offset: Literal["earliest", "latest"] = "latest"
    max_messages: int = 100_000
    poll_timeout_seconds: float = 30.0


class NodeKafkaSource(NodeBase):
    """Settings for a node that reads from a Kafka or Redpanda topic."""

    kafka_settings: KafkaSourceSettings = KafkaSourceSettings()
    fields: list[MinimalFieldInfo] | None = None

    def get_default_description(self) -> str:
        ks = self.kafka_settings
        if ks.topic_name:
            return f"Kafka: {ks.topic_name}"
        return "Kafka Source"


class NodeOutputConnection(BaseModel):
    """Represents the output side of a connection between two nodes."""

    node_id: int
    connection_class: OutputConnectionClass


class NodeConnection(BaseModel):
    """Represents a connection (edge) between two nodes in the graph."""

    input_connection: NodeInputConnection
    output_connection: NodeOutputConnection

    @classmethod
    def create_from_simple_input(
        cls,
        from_id: int,
        to_id: int,
        input_type: InputType | InputConnectionClass = "input-0",
        output_handle: OutputConnectionClass = "output-0",
    ):
        """Creates a standard connection between two nodes.

        ``input_type`` is either a semantic slot (``main``/``right``/``left``) or an
        explicit target handle (``input-N``), which is used as-is.
        """
        match input_type:
            case "main":
                connection_class: InputConnectionClass = "input-0"
            case "right":
                connection_class: InputConnectionClass = "input-1"
            case "left":
                connection_class: InputConnectionClass = "input-2"
            case _ if input_type in get_args(InputConnectionClass):
                connection_class: InputConnectionClass = input_type
            case _:
                connection_class: InputConnectionClass = "input-0"
        node_input = NodeInputConnection(node_id=to_id, connection_class=connection_class)
        node_output = NodeOutputConnection(node_id=from_id, connection_class=output_handle)
        return cls(input_connection=node_input, output_connection=node_output)


class NodeDescription(BaseModel):
    """A simple model for updating a node's description text."""

    description: str = ""


class NodeExploreData(NodeBase):
    """Settings for a node that provides an interactive data exploration interface."""

    graphic_walker_input: gs_schemas.GraphicWalkerInput | None = None


class NodeGraphSolver(NodeSingleInput):
    """Settings for a node that solves graph-based problems (e.g., connected components)."""

    graph_solver_input: transform_schema.GraphSolverInput

    def get_default_description(self) -> str:
        """Describes the graph solver operation."""
        g = self.graph_solver_input
        return f"{g.col_from} -> {g.col_to} as '{g.output_column_name}'"


class NodeExplodeHierarchy(NodeSingleInput):
    """Settings for a node that explodes a parent -> child hierarchy (bill of materials, chart of accounts).

    Replaces the input with one row per ancestor and descendant anywhere below it, multiplying
    quantities along each path.
    """

    explode_hierarchy_input: transform_schema.ExplodeHierarchyInput

    def get_default_description(self) -> str:
        """Describes the edge columns, the output detail and whether a quantity is rolled up."""
        h = self.explode_hierarchy_input
        qty = ", qty" if h.quantity_column else ""
        return f"{h.parent_column} -> {h.child_column} ({h.output_detail}{qty})"


class NodeGeoCreatePoints(NodeSingleInput):
    """Settings for a node that makes a point geometry from an x and a y column."""

    geo_create_points_input: transform_schema.GeoCreatePointsInput

    def get_default_description(self) -> str:
        """Describes the two coordinate columns and the column they become."""
        c = self.geo_create_points_input
        return f"{c.x_column}, {c.y_column} -> {c.output_column_name}"


def _in_unit(unit: transform_schema.SpatialUnit) -> str:
    """The words a spatial node's description puts after a size: `` kilometres``, or nothing for ``crs``."""
    word = transform_schema.SPATIAL_UNIT_WORDS.get(unit)
    return f" {word}" if word else ""


class NodeGeoBuffer(NodeSingleInput):
    """Settings for a node that draws a polygon around every geometry at a distance."""

    geo_buffer_input: transform_schema.GeoBufferInput

    def get_default_description(self) -> str:
        """Describes the distance and its unit, the geometry column and the coordinate system it is measured in."""
        b = self.geo_buffer_input
        measured = f" in {b.calculation_crs}" if b.calculation_crs else ""
        return f"{b.distance:g}{_in_unit(b.unit)} around {b.geometry_column}{measured}"


class NodeGeoSpatialInfo(NodeSingleInput):
    """Settings for a node that measures a geometry column: area, length, centroid, bounding box, point count."""

    geo_spatial_info_input: transform_schema.GeoSpatialInfoInput

    def get_default_description(self) -> str:
        """Describes the geometry column, what is measured on it and the unit of an area or a length."""
        s = self.geo_spatial_info_input
        squared = {frozenset({"area"}): " square", frozenset({"area", "length"}): " (square)"}
        measured = frozenset({"area", "length"} & set(s.measures))
        word = _in_unit(s.unit) if measured else ""
        in_unit = word and f" in{squared.get(measured, '')}{word}"
        return f"{', '.join(s.measures)} of {s.geometry_column}{in_unit}"


class NodeGeoDistance(NodeSingleInput):
    """Settings for a node that measures the distance between two geometry columns."""

    geo_distance_input: transform_schema.GeoDistanceInput

    def get_default_description(self) -> str:
        """Describes the two geometry columns and the unit."""
        d = self.geo_distance_input
        word = _in_unit(d.unit)
        return f"{d.from_column} to {d.to_column}{word and f' in{word}'}"


class NodeGeoSpatialMatch(NodeMultiInput):
    """Settings for a node that matches two inputs on how their geometries relate."""

    geo_spatial_match_input: transform_schema.GeoSpatialMatchInput

    def get_default_description(self) -> str:
        """Describes the relation between the two geometry columns."""
        m = self.geo_spatial_match_input
        return f"{m.target_column} {m.relation} {m.universe_column}"


class NodeGeoFindNearest(NodeMultiInput):
    """Settings for a node that finds the nearest rows of a second input for every row of the first."""

    geo_find_nearest_input: transform_schema.GeoFindNearestInput

    def get_default_description(self) -> str:
        """Describes how many neighbours are kept and within what distance."""
        f = self.geo_find_nearest_input
        reach = f" within {f.max_distance:g}{_in_unit(f.unit)}" if f.max_distance is not None else ""
        return f"Nearest {f.number_of_matches} of {f.universe_column} to {f.target_column}{reach}"


class NodeGeoGeneralize(NodeSingleInput):
    """Settings for a node that draws lines and polygons with fewer points."""

    geo_generalize_input: transform_schema.GeoGeneralizeInput

    def get_default_description(self) -> str:
        """Describes the geometry column and how far its outline may move."""
        g = self.geo_generalize_input
        return f"{g.geometry_column} to within {g.distance:g}{_in_unit(g.unit)}"


class NodeGeoSpatialProcess(NodeSingleInput):
    """Settings for a node that makes one shape out of the polygons in two columns."""

    geo_spatial_process_input: transform_schema.GeoSpatialProcessInput

    def get_default_description(self) -> str:
        """Describes what is made of which two columns."""
        p = self.geo_spatial_process_input
        first, second = p.first_column, p.second_column
        return {
            "combine": f"{first} and {second} combined",
            "intersection": f"Overlap of {first} and {second}",
            "inverse_intersection": f"{first} and {second} without their overlap",
            "first_minus_second": f"{first} without {second}",
            "second_minus_first": f"{second} without {first}",
        }[p.action]


class NodeGeoBuildShapes(NodeSingleInput):
    """Settings for a node that makes a polygon or a line out of the points of several rows."""

    geo_build_shapes_input: transform_schema.GeoBuildShapesInput

    def get_default_description(self) -> str:
        """Describes the shape, the points, their order and the groups."""
        b = self.geo_build_shapes_input
        words = {"convex_hull": "Convex hull", "polygon": "Polygon", "line": "Line"}
        order = f" in order of {b.order_column}" if b.order_column and b.shape != "convex_hull" else ""
        groups = f" per {', '.join(b.group_columns)}" if b.group_columns else ""
        return f"{words[b.shape]} of {b.point_column}{order}{groups}"


class NodeGeoMakeGrid(NodeSingleInput):
    """Settings for a node that lays a grid of square cells over shapes."""

    geo_make_grid_input: transform_schema.GeoMakeGridInput

    def get_default_description(self) -> str:
        """Describes the size of a cell and what the grid covers."""
        g = self.geo_make_grid_input
        covers = f"each {g.geometry_column}" if g.per_shape else f"all of {g.geometry_column}"
        return f"{g.cell_size:g}{_in_unit(g.unit)} grid over {covers}{', clipped' if g.clip else ''}"


class NodeUnique(NodeSingleInput):
    """Settings for a node that returns the unique rows from the data."""

    unique_input: transform_schema.UniqueInput

    def get_default_description(self) -> str:
        """Describes the uniqueness operation."""
        u = self.unique_input
        if u.columns:
            cols = ", ".join(u.columns[:3])
            if len(u.columns) > 3:
                cols += f" (+{len(u.columns) - 3} more)"
            return f"Unique by {cols} (keep {u.strategy})"
        return f"Unique rows (keep {u.strategy})"


class NodeRecordCount(NodeSingleInput):
    """Settings for a node that counts the number of records."""

    pass


class NodeDynamicRename(NodeSingleInput):
    """Settings for a node that renames many columns at once via a single rule."""

    dynamic_rename_input: transform_schema.DynamicRenameInput = Field(
        default_factory=transform_schema.DynamicRenameInput
    )

    def get_default_description(self) -> str:
        """Describes the dynamic rename rule."""
        s = self.dynamic_rename_input
        if s.rename_mode == "prefix" and s.prefix:
            rule = f"prefix '{s.prefix}'"
        elif s.rename_mode == "suffix" and s.suffix:
            rule = f"suffix '{s.suffix}'"
        elif s.rename_mode == "formula" and s.formula:
            rule = f"formula {s.formula}"
        elif s.rename_mode == "first_row":
            rule = "promote first row to headers"
        else:
            return ""
        if s.selection_mode == "all":
            scope = "all columns"
        elif s.selection_mode == "list":
            scope = f"{len(s.selected_columns)} column(s)"
        else:
            scope = f"{s.selected_data_type or '(none)'} columns"
        return f"{rule} on {scope}"


class NodeDataCleansing(NodeSingleInput):
    """Settings for a node that fixes common data quality issues.

    Covers null rows/columns, null replacement, unwanted characters, whitespace and
    casing in one pass. Every field carries a default, so a freshly dropped node is
    already valid and useful without opening the drawer.
    """

    cleansing_input: transform_schema.DataCleansingInput = Field(default_factory=transform_schema.DataCleansingInput)

    def get_default_description(self) -> str:
        """Describes the enabled cleansing rules and the columns they apply to."""
        s = self.cleansing_input
        frame_rules = []
        if s.remove_null_rows:
            frame_rules.append("drop null rows")
        if s.remove_null_columns:
            frame_rules.append("drop null columns")

        column_rules = []
        if s.replace_nulls_with_blank:
            column_rules.append("nulls to blank")
        if s.replace_nulls_with_zero:
            column_rules.append("nulls to zero")
        if s.remove_letters:
            column_rules.append("remove letters")
        if s.remove_numbers:
            column_rules.append("remove numbers")
        if s.remove_punctuation:
            column_rules.append("remove punctuation")
        if s.remove_all_whitespace:
            column_rules.append("remove whitespace")
        else:
            if s.normalize_whitespace:
                column_rules.append("normalize whitespace")
            if s.trim_whitespace:
                column_rules.append("trim whitespace")
        if s.case_mode != "none":
            column_rules.append(s.case_mode)

        parts = list(frame_rules)
        if column_rules:
            if s.selection_mode == "list":
                scope = f"{len(s.selected_columns)} column(s)"
            else:
                scope = "all columns"
            parts.append(", ".join(column_rules) + f" on {scope}")
        return "; ".join(parts)


class NodePolarsCode(NodeMultiInput):
    """Settings for a node that executes arbitrary user-provided Polars code."""

    polars_code_input: transform_schema.PolarsCodeInput

    def get_default_description(self) -> str:
        """Describes the Polars code: a function's docstring line or ``name(params)``, else the snippet's first line."""
        from flowfile_core.flowfile.flow_data_engine.polars_code_parser import function_form

        code = self.polars_code_input.polars_code
        entry = function_form(code) if code else None
        if entry is not None:
            docstring = (ast.get_docstring(entry) or "").strip()
            args = entry.args
            names = [arg.arg for arg in [*args.posonlyargs, *args.args]]
            names += [f"*{args.vararg.arg}"] if args.vararg else ["*"] if args.kwonlyargs else []
            names += [arg.arg for arg in args.kwonlyargs] + ([f"**{args.kwarg.arg}"] if args.kwarg else [])
            params = ", ".join(names)
            first_line = docstring.split("\n")[0] if docstring else f"{entry.name}({params})"
        else:
            first_line = code.strip().split("\n")[0] if code else ""
        if len(first_line) > 80:
            first_line = first_line[:77] + "..."
        return first_line


class NodeSqlQuery(NodeMultiInput):
    """Settings for a node that executes a SQL query against connected data sources."""

    sql_query_input: transform_schema.SqlQueryInput

    def get_default_description(self) -> str:
        """Describes the SQL query snippet."""
        code = self.sql_query_input.sql_code
        first_line = code.strip().split("\n")[0] if code else ""
        if len(first_line) > 80:
            first_line = first_line[:77] + "..."
        return first_line


class NotebookCell(BaseModel):
    """A single cell in the notebook editor.

    Note: Cell output (stdout, display_outputs, errors) is handled entirely
    on the frontend and is not persisted. Only id and code are stored.
    """

    id: str
    code: str = ""


class PythonScriptInput(BaseModel):
    """Settings for Python code execution on a kernel."""

    code: str = ""
    kernel_id: str | None = None
    cells: list[NotebookCell] | None = None


def _validate_output_names(v: list[str]) -> list[str]:
    """Validate that output_names entries are safe identifiers and unique."""
    for name in v:
        if not _SAFE_IDENTIFIER_RE.match(name):
            raise ValueError(
                f"output name {name!r} must start with a letter and contain only lowercase letters, digits, "
                "and underscores"
            )
    if len(v) != len(set(v)):
        raise ValueError("output_names must be unique")
    return v


class NodePythonScript(NodeMultiInput):
    """Node that executes Python code on a kernel container.

    ``output_schemas`` optionally declares the columns of each named output (keyed by
    an entry of ``output_names``), so schema prediction can report them without running
    the kernel. It is excluded from the node hash: it describes the output rather than
    changing it, so declaring or editing it never invalidates a cached kernel result.
    """

    hash_excluded_fields: ClassVar[frozenset[str]] = frozenset({"output_schemas"})

    python_script_input: PythonScriptInput = PythonScriptInput()
    output_names: list[str] = Field(default_factory=lambda: ["main"])
    output_schemas: dict[str, list[MinimalFieldInfo]] | None = None

    @field_validator("output_names")
    @classmethod
    def validate_output_names(cls, v: list[str]) -> list[str]:
        return _validate_output_names(v)

    @model_validator(mode="after")
    def validate_output_schemas(self) -> "NodePythonScript":
        if not self.output_schemas:
            return self
        unknown = sorted(set(self.output_schemas) - set(self.output_names))
        if unknown:
            raise ValueError(f"output_schemas declares unknown outputs {unknown}; outputs are {self.output_names}")
        for output_name, fields in self.output_schemas.items():
            names = [f.name for f in fields]
            if len(names) != len(set(names)):
                raise ValueError(f"output_schemas[{output_name!r}] has duplicate column names")
        return self


class UserDefinedNode(NodeMultiInput):
    """Settings for a node that contains the user defined node information"""

    settings: dict[str, dict[str, Any]] = Field(default_factory=dict)
    kernel_id: str | None = None
    output_names: list[str] = Field(default_factory=lambda: ["main"])
    # sha256 of the node's .py file at add time; source edits invalidate the node hash/cache.
    node_source_hash: str | None = None
    settings_format_version: int = 1

    @field_validator("settings", mode="before")
    @classmethod
    def _coerce_legacy_settings(cls, v):
        """Coerce legacy payloads (settings=None / non-dict) into the {section: {component: value}} envelope."""
        if v is None or not isinstance(v, dict):
            return {}
        return {section: (values if isinstance(values, dict) else {"value": values}) for section, values in v.items()}

    @field_validator("output_names")
    @classmethod
    def validate_output_names(cls, v: list[str]) -> list[str]:
        return _validate_output_names(v)


class TrainModelSettings(BaseModel):
    """Settings payload for the Train Model node.

    ``params`` is a flat dict so the form-driven hyperparameter UI doesn't need
    a discriminated union — the worker validates against the algorithm-specific
    Pydantic class via ``shared.ml.trainers.get_trainer(model_type).params_class``.

    The trained model is always written to a flow-scoped path keyed off this
    node's id so downstream Apply Model nodes in the same flow can read it
    without first publishing to the catalog. Set ``publish_to_catalog=True``
    to additionally store the artifact in the catalog (with a stable
    cross-run name + version).
    """

    model_config = ConfigDict(protected_namespaces=())

    target_column: str = ""
    feature_columns: list[str] = Field(default_factory=list)
    model_type: str = "linear_regression"
    params: dict[str, Any] = Field(default_factory=dict)

    # Catalog publishing — opt-in.
    publish_to_catalog: bool = False
    model_name: str = ""  # required when publish_to_catalog=True
    namespace_id: int | None = None
    namespace_full_name: str | None = None  # portable "catalog.schema"; resolved name-first, id is fallback
    catalog_description: str | None = None
    catalog_tags: list[str] = Field(default_factory=list)


class NodeTrainModel(NodeSingleInput):
    """Train an ML model (regression or classification) and optionally publish it to the catalog."""

    model_config = ConfigDict(protected_namespaces=())

    train_input: TrainModelSettings = Field(default_factory=TrainModelSettings)

    def get_default_description(self) -> str:
        s = self.train_input
        if s.model_name and s.target_column:
            return f"Train {s.model_type} '{s.model_name}' on {s.target_column}"
        return "Train Model"


class ApplyModelSettings(BaseModel):
    """Settings payload for the Apply Model node.

    Two model sources are supported:

    - ``"upstream"`` (default): pick a Train Model node from somewhere in this
      flow's upstream chain. The model file is read from the flow's cache
      directory using the train node's id — works at design time, no catalog
      round-trip needed.
    - ``"catalog"``: fall back to the existing catalog lookup by name/version.
    """

    model_config = ConfigDict(protected_namespaces=())

    source: Literal["upstream", "catalog"] = "upstream"

    # source="upstream" — id of an upstream Train Model node in the same flow.
    upstream_node_id: int | None = None

    # source="catalog"
    model_name: str = ""
    model_version: int | None = None
    namespace_id: int | None = None
    namespace_full_name: str | None = None  # portable "catalog.schema"; resolved name-first, id is fallback

    output_column: str = "prediction"


class NodeApplyModel(NodeSingleInput):
    """Score data using a previously trained model artifact."""

    model_config = ConfigDict(protected_namespaces=())

    apply_input: ApplyModelSettings = Field(default_factory=ApplyModelSettings)

    def get_default_description(self) -> str:
        s = self.apply_input
        if s.model_name:
            ver = f" v{s.model_version}" if s.model_version is not None else ""
            return f"Apply '{s.model_name}'{ver} -> {s.output_column}"
        return "Apply Model"


class NodeGate(NodeSingleInput):
    """Pass-through node gated on a flow-parameter rule or a flowfile formula.

    When the condition holds the input flows through unchanged. When it does
    not, the gate itself still succeeds ("ran and decided") but every node
    downstream of it is deliberately skipped — reported as skipped, not
    failed, so the run stays green and source callbacks (e.g. Kafka offset
    commits) still fire.

    With ``else_output`` enabled the gate becomes a two-exit router: data
    exits "then" (output-0) when the condition holds and "else" (output-1)
    when it does not — exactly one side is live per run, so an if/else needs
    one gate instead of two hand-maintained complementary conditions. Both
    handles serve the same passthrough frame; only which downstream runs
    differs.
    """

    gate_input: transform_schema.GateInput = Field(default_factory=transform_schema.GateInput)
    else_output: bool = False

    @property
    def output_names(self) -> list[str] | None:
        """Declared output handles, so the canvas can build both without the drawer.

        The template's ``output`` stays 1 for backwards compatibility; the canvas
        sizes the handle list off ``max(output, len(output_names))``. Unlike
        filter_split, no NamedOutputs exist at run time — both handles resolve
        to the same passthrough frame via ``get_output``'s default fallback.
        """
        return ["then", "else"] if self.else_output else None

    def get_default_description(self) -> str:
        gate = self.gate_input
        if gate.condition_source == "formula":
            return f"Gate: {gate.formula}" if gate.formula.strip() else "Gate"
        if not gate.parameter:
            return "Gate"
        condition = f"${{{gate.parameter}}} {gate.operator.replace('_', ' ')}"
        if gate.operator in ("equals", "not_equals", "in", "not_in"):
            condition = f"{condition} {gate.value}"
        return f"Gate: {condition}"


class NodeWaitFor(NodeMultiInput):
    """Pass-through node that enforces ordering on extra dependency inputs.

    The first input flows through unchanged; the others have to complete before
    this node runs but their data is discarded. Useful for enforcing "Apply
    Model must wait for Train Model" without otherwise coupling their data.
    """

    def get_default_description(self) -> str:
        n = len(self.depending_on_ids or [])
        if n <= 1:
            return "Wait For"
        return f"Wait For ({n - 1} dep{'s' if n > 2 else ''})"


class EvaluateModelSettings(BaseModel):
    """Settings payload for the Evaluate Model node.

    Decoupled from any specific Train/Apply pair: takes a dataframe that
    already contains both the actual target column and a prediction column
    and emits a long-form ``(metric, value)`` frame. Reusable on training,
    test, or hold-out splits.

    ``task_type="auto"`` resolves the metric set from an upstream Train
    Model node when one is configured; otherwise defaults to ``regression``.
    """

    model_config = ConfigDict(protected_namespaces=())

    actual_column: str = ""
    predicted_column: str = "prediction"
    task_type: Literal["auto", "regression", "classification"] = "auto"
    upstream_train_node_id: int | None = None


class NodeEvaluateModel(NodeSingleInput):
    """Compute model-quality metrics by comparing actual and predicted columns."""

    model_config = ConfigDict(protected_namespaces=())

    evaluate_input: EvaluateModelSettings = Field(default_factory=EvaluateModelSettings)

    def get_default_description(self) -> str:
        s = self.evaluate_input
        if s.actual_column and s.predicted_column:
            return f"Evaluate {s.predicted_column} vs {s.actual_column}"
        return "Evaluate Model"
