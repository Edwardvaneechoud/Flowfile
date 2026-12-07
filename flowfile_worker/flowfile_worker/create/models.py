import os
from pathlib import Path
from typing import Annotated, Literal

from pydantic import Field, field_validator, model_validator

from shared.path_utils import default_scan_extension, ensure_glob_pattern, is_cloud_path, is_url
from shared.wire_model import WireModel


class MinimalFieldInfo(WireModel):
    name: str
    data_type: str


class InputTableBase(WireModel):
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
    """Defines settings for reading an Arrow IPC stream file (``.arrows``); read eagerly, no footer to scan."""

    file_type: Literal["ipc_stream"] = "ipc_stream"


class InputYxdbTable(InputTableBase):
    """Defines settings for reading an Alteryx ``.yxdb`` file (classic or AMP engine), read by ``flowfile_yxdb``."""

    file_type: Literal["yxdb"] = "yxdb"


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


class ReceivedTable(WireModel):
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
        """Resolves the path to an absolute file path (or, in directory mode, to a glob pattern)."""
        if is_url(self.path) or is_cloud_path(self.path):
            self.abs_file_path = self.path
            return
        base_path = Path(self.path).expanduser()
        if not base_path.is_absolute():
            base_path = Path.cwd() / base_path
        # In directory mode the name is a node label, not a filename to append.
        if self.scan_mode == "single_file" and self.name and self.name not in base_path.name:
            base_path = base_path / self.name
        resolved = str(base_path.resolve())
        if self.scan_mode == "directory":
            resolved = ensure_glob_pattern(resolved, default_scan_extension(self.file_type))
        self.abs_file_path = resolved

    @field_validator("table_settings", mode="before")
    @classmethod
    def validate_table_settings(cls, v, info):
        """Ensures table_settings matches the file_type."""
        if v is None:
            file_type = info.data.get("file_type", "csv")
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
            return settings_map.get(file_type, InputCsvTable())

        if isinstance(v, dict) and "file_type" not in v:
            v["file_type"] = info.data.get("file_type", "csv")

        return v

    @model_validator(mode="after")
    def populate_abs_file_path(self):
        """Ensures the absolute file path is populated after validation."""
        if not self.abs_file_path:
            self.set_absolute_filepath()
        return self
