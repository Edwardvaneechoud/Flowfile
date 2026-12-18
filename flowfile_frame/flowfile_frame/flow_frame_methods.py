import io
import os
from collections.abc import Callable
from datetime import datetime
from pathlib import Path
from typing import Any, Literal

import polars as pl
from polars._typing import IO, CsvEncoding, PolarsDataType, SchemaDict, Sequence

from flowfile_core.flowfile.flow_data_engine.flow_data_engine import FlowDataEngine
from flowfile_core.flowfile.flow_graph import FlowGraph
from flowfile_core.schemas import cloud_storage_schemas, input_schema, transform_schema
from flowfile_frame import _metadata
from flowfile_frame.cloud_storage.secret_manager import get_current_user_id
from flowfile_frame.config import logger
from flowfile_frame.expr import col
from flowfile_frame.flow_frame import FlowFrame
from flowfile_frame.native import source_frame
from flowfile_frame.utils import _expand_user, _implicit_graph, generate_node_id
from shared.path_utils import (
    default_scan_extension,
    ensure_glob_pattern,
    file_name,
    is_cloud_path,
    is_glob_pattern,
    is_url,
    refuse_cloud_path,
)


def sum(expr):
    """Sum aggregation function."""
    if isinstance(expr, str):
        expr = col(expr)
    return expr.sum()


def mean(expr):
    """Mean aggregation function."""
    if isinstance(expr, str):
        expr = col(expr)
    return expr.mean()


def min(expr):
    """Min aggregation function."""
    if isinstance(expr, str):
        expr = col(expr)
    return expr.min()


def max(expr):
    """Max aggregation function."""
    if isinstance(expr, str):
        expr = col(expr)
    return expr.max()


def count(expr):
    """Count aggregation function."""
    if isinstance(expr, str):
        expr = col(expr)
    return expr.count()


def _resolve_scan_mode(source: str, *, glob: bool = True) -> Literal["single_file", "directory"]:
    """Infer whether ``source`` names one file or a set of files read as a single table.

    Mirrors the engine's glob-anywhere rule: a metacharacter anywhere in the path counts. The
    cloud readers only inspect the last character, which misses ``data/*.csv``; that narrower
    check is deliberately not reproduced here. A trailing separator or an existing directory
    also reads as a directory scan, so a bare folder works without a hand-written pattern.
    URLs are always single-file: polars reads them natively, and their query strings
    (``?raw=true``) are not glob metacharacters.
    """
    if not glob or is_url(source):
        return "single_file"
    if is_glob_pattern(source) or source.endswith(("/", os.sep)):
        return "directory"
    if is_cloud_path(source):
        return "single_file"
    if input_schema.keep_paths_as_written.get():
        # In a notebook kernel the folder is probed on the user's machine, by core; a Windows one may end in "\".
        return "directory" if source.endswith("\\") or _metadata.is_directory(source) else "single_file"
    return "directory" if _metadata.local_is_directory(source, user_id=get_current_user_id()) else "single_file"


def _refuse_cloud_sources(source: Any, file_type: str) -> None:
    """Refuse a non-local URI while building, so the error names the cloud readers.

    A notebook push keeps paths as written instead: a flow holding such a read node must still round-trip,
    and core refuses the path when the node runs.
    """
    if input_schema.keep_paths_as_written.get():
        return
    for path in source if isinstance(source, list) else [source]:
        if isinstance(path, str | os.PathLike):
            refuse_cloud_path(path, file_type)


def read_csv(
    source: str | Path | IO[bytes] | bytes | list[str | Path | IO[bytes] | bytes],
    *,
    flow_graph: Any | None = None,  # Using Any for FlowGraph placeholder
    separator: str = ",",
    convert_to_absolute_path: bool = True,
    description: str | None = None,
    scan_mode: Literal["single_file", "directory"] | None = None,
    include_file_paths: str | None = None,
    has_header: bool = True,
    new_columns: list[str] | None = None,
    comment_prefix: str | None = None,
    quote_char: str | None = '"',
    skip_rows: int = 0,
    skip_lines: int = 0,
    schema: SchemaDict | None = None,
    schema_overrides: SchemaDict | Sequence[PolarsDataType] | None = None,
    null_values: str | list[str] | dict[str, str] | None = None,
    missing_utf8_is_empty_string: bool = False,
    ignore_errors: bool = False,
    try_parse_dates: bool = False,
    infer_schema: bool = True,
    infer_schema_length: int | None = 100,
    n_rows: int | None = None,
    encoding: CsvEncoding = "utf8",
    low_memory: bool = False,
    rechunk: bool = False,
    storage_options: dict[str, Any] | None = None,
    skip_rows_after_header: int = 0,
    row_index_name: str | None = None,
    row_index_offset: int = 0,
    eol_char: str = "\n",
    raise_if_empty: bool = True,
    truncate_ragged_lines: bool = False,
    decimal_comma: bool = False,
    glob: bool = True,
    cache: bool = True,
    with_column_names: Callable[[list[str]], list[str]] | None = None,
    **other_options: Any,
) -> FlowFrame:
    """
    Read a CSV file into a FlowFrame.

    This function uses the native FlowGraph implementation when the parameters
    fall within the supported range, and falls back to using Polars' scan_csv implementation
    for more advanced features.

    Args:
        source: Path(s) to CSV file(s), or a file-like object.
        flow_graph: if you want to add it to an existing graph
        separator: Single byte character to use as separator in the file.
        convert_to_absolute_path: If the path needs to be set to a fixed location
        description: if you want to add a readable name in the frontend (advised)
        scan_mode: 'single_file' or 'directory'. Auto-detected from path if None. In 'directory'
            mode every matching file is read as one table (requires glob=True).
        include_file_paths: Name of a column holding each row's source file path. None (or a
            blank string) adds no column.

        # Polars.scan_csv aligned parameters
        has_header: Indicate if the first row of the dataset is a header or not.
        new_columns: Rename columns after selection.
        comment_prefix: String that indicates a comment line if found at beginning of line.
        quote_char: Character used for quoting. None to disable.
        skip_rows: Start reading after this many rows.
        skip_lines: Skip this many lines by newline char only.
        schema: Schema to use when reading the CSV.
        schema_overrides: Schema overrides for specific columns.
        null_values: Values to interpret as null.
        missing_utf8_is_empty_string: Treat missing utf8 values as empty strings.
        ignore_errors: Try to keep reading lines if some parsing errors occur.
        try_parse_dates: Try to automatically parse dates.
        infer_schema: Boolean flag. If False, `infer_schema_length` for Polars is set to 0.
        infer_schema_length: Number of rows to use for schema inference. Polars default is 100.
        n_rows: Stop reading after this many rows.
        encoding: Character encoding to use.
        low_memory: Reduce memory usage at the cost of performance.
        rechunk: Ensure data is in contiguous memory layout after parsing.
        storage_options: Options for fsspec for cloud storage.
        skip_rows_after_header: Skip rows after header.
        row_index_name: Name of the row index column.
        row_index_offset: Start value for the row index.
        eol_char: End of line character.
        raise_if_empty: Raise error if file is empty.
        truncate_ragged_lines: Truncate lines with too many values.
        decimal_comma: Parse floats with decimal comma.
        glob: Allow glob expansion of a string source; False treats the path literally via the
            polars fallback and forbids scan_mode='directory'.
        cache: Cache the result after reading (Polars default True).
        with_column_names: Apply a function over the column names.
        other_options: Any other options to pass to polars.scan_csv (e.g. retries, file_cache_ttl).

    Returns:
        A FlowFrame with the CSV data.
    """
    node_id = generate_node_id()
    if flow_graph is None:
        flow_graph = _implicit_graph()
    flow_id = flow_graph.flow_id
    current_source_path_for_native = None
    if isinstance(source, str | os.PathLike):
        current_source_path_for_native = str(source)
        if "~" in current_source_path_for_native:
            current_source_path_for_native = _expand_user(current_source_path_for_native)
    elif isinstance(source, list) and all(isinstance(s, str | os.PathLike) for s in source):
        # The native read node takes one path; a longer list goes to scan_csv, which reads them all.
        current_source_path_for_native = str(source[0]) if len(source) == 1 else None
        if current_source_path_for_native and "~" in current_source_path_for_native:
            current_source_path_for_native = _expand_user(current_source_path_for_native)
    elif isinstance(source, io.BytesIO | io.StringIO):
        logger.warning("Read from bytes io from csv not supported, converting data to raw data")
        return from_dict(pl.read_csv(source), flow_graph=flow_graph, description=description)
    if storage_options is None:
        _refuse_cloud_sources(source, "csv")
    include_file_paths = (include_file_paths or "").strip() or None
    # Only a single path is inferred from; a list source keeps its existing single-file handling.
    if scan_mode is None and isinstance(source, str | os.PathLike):
        scan_mode = _resolve_scan_mode(current_source_path_for_native, glob=glob)
    if scan_mode == "directory" and glob is False:
        raise ValueError("scan_mode='directory' requires glob=True")
    actual_infer_schema_length: int | None
    if not infer_schema:
        actual_infer_schema_length = 0
    else:
        actual_infer_schema_length = infer_schema_length
    can_use_native = (
        current_source_path_for_native is not None
        and comment_prefix is None
        and skip_lines == 0
        and schema is None
        and schema_overrides is None
        and null_values is None
        and not missing_utf8_is_empty_string
        and not try_parse_dates
        and n_rows is None
        and not low_memory
        and not rechunk
        and storage_options is None
        and skip_rows_after_header == 0
        and row_index_name is None
        and row_index_offset == 0
        and eol_char == "\n"
        and not decimal_comma
        and new_columns is None
        and glob is True
    )
    if can_use_native and current_source_path_for_native:
        received_table = input_schema.ReceivedTable(
            file_type="csv",
            path=current_source_path_for_native,
            name=file_name(current_source_path_for_native),
            scan_mode=scan_mode or "single_file",
            include_file_paths=include_file_paths,
            table_settings=input_schema.InputCsvTable(
                delimiter=separator,
                has_headers=has_header,
                encoding=encoding,
                starting_from_line=skip_rows,
                quote_char=quote_char if quote_char is not None else '"',
                infer_schema_length=actual_infer_schema_length if actual_infer_schema_length is not None else 10000,
                infer_schema=infer_schema,
                truncate_ragged_lines=truncate_ragged_lines,
                ignore_errors=ignore_errors,
                row_delimiter=eol_char,
            ),
        )
        if convert_to_absolute_path and not input_schema.keep_paths_as_written.get():
            try:
                received_table.set_absolute_filepath()
                received_table.path = received_table.abs_file_path
            except Exception as e:
                logger.warning(f"Could not determine absolute path for {current_source_path_for_native}: {e}")

        read_node = input_schema.NodeRead(
            flow_id=flow_id,
            node_id=node_id,
            received_file=received_table,
            pos_x=100,
            pos_y=100,
            is_setup=True,
            description=description,
        )
        flow_graph.add_read(read_node)
        flow_graph.get_node(1)

        result_frame = source_frame(flow_graph, node_id)
        flow_graph.get_node(1)
        return result_frame
    else:
        polars_source_arg = source
        if scan_mode == "directory" and isinstance(source, str | os.PathLike):
            # A bare directory is not a pattern polars understands; hand it a real glob.
            polars_source_arg = ensure_glob_pattern(current_source_path_for_native, default_scan_extension("csv"))
        polars_code = _build_polars_code_args(
            source=polars_source_arg,
            separator=separator,
            has_header=has_header,
            new_columns=new_columns,
            comment_prefix=comment_prefix,
            quote_char=quote_char,
            skip_rows=skip_rows,
            skip_lines=skip_lines,
            schema=schema,
            schema_overrides=schema_overrides,
            null_values=null_values,
            missing_utf8_is_empty_string=missing_utf8_is_empty_string,
            ignore_errors=ignore_errors,
            try_parse_dates=try_parse_dates,
            infer_schema_length=actual_infer_schema_length,
            n_rows=n_rows,
            encoding=encoding,
            low_memory=low_memory,
            rechunk=rechunk,
            storage_options=storage_options,
            skip_rows_after_header=skip_rows_after_header,
            row_index_name=row_index_name,
            row_index_offset=row_index_offset,
            eol_char=eol_char,
            raise_if_empty=raise_if_empty,
            truncate_ragged_lines=truncate_ragged_lines,
            decimal_comma=decimal_comma,
            glob=glob,
            cache=cache,
            with_column_names=with_column_names,
            include_file_paths=include_file_paths,
            **other_options,
        )
        polars_code_node_description = description or "Read CSV with Polars scan_csv"
        if isinstance(source, str | os.PathLike):
            polars_code_node_description = description or f"Read CSV with Polars scan_csv from {Path(source).name}"
        elif isinstance(source, list) and source and isinstance(source[0], str | os.PathLike):
            polars_code_node_description = (
                description or f"Read CSV with Polars scan_csv from {Path(source[0]).name} (and possibly others)"
            )

        polars_code_settings = input_schema.NodePolarsCode(
            flow_id=flow_id,
            node_id=node_id,
            polars_code_input=transform_schema.PolarsCodeInput(polars_code=polars_code),
            is_setup=True,
            description=polars_code_node_description,
        )
        flow_graph.add_polars_code(polars_code_settings)
        return source_frame(flow_graph, node_id)


def _build_polars_code_args(
    source: str | Path | IO[bytes] | bytes | list[str | Path | IO[bytes] | bytes],
    separator: str,
    has_header: bool,
    new_columns: list[str] | None,
    comment_prefix: str | None,
    quote_char: str | None,
    skip_rows: int,
    skip_lines: int,
    schema: SchemaDict | None,
    schema_overrides: SchemaDict | Sequence[PolarsDataType] | None,
    null_values: str | list[str] | dict[str, str] | None,
    missing_utf8_is_empty_string: bool,
    ignore_errors: bool,
    try_parse_dates: bool,
    infer_schema_length: int | None,
    n_rows: int | None,
    encoding: CsvEncoding,
    low_memory: bool,
    rechunk: bool,
    storage_options: dict[str, Any] | None,
    skip_rows_after_header: int,
    row_index_name: str | None,
    row_index_offset: int,
    eol_char: str,
    raise_if_empty: bool,
    truncate_ragged_lines: bool,
    decimal_comma: bool,
    glob: bool,
    cache: bool,
    with_column_names: Callable[[list[str]], list[str]] | None,
    include_file_paths: str | None = None,
    **other_options: Any,
) -> str:
    source_repr: str
    if isinstance(source, str | Path):
        source_repr = repr(str(source))
    elif isinstance(source, list):
        source_repr = repr([str(p) for p in source])
    elif isinstance(source, bytes):
        source_repr = "source_bytes_obj"
    elif hasattr(source, "read"):
        source_repr = "source_file_like_obj"
    else:
        source_repr = repr(source)

    param_mapping = {
        "has_header": (True, lambda x: str(x)),
        "separator": (",", lambda x: repr(str(x))),
        "comment_prefix": (None, lambda x: repr(str(x)) if x is not None else "None"),
        "quote_char": ('"', lambda x: repr(str(x)) if x is not None else "None"),
        "skip_rows": (0, str),
        "skip_lines": (0, str),
        "schema": (None, lambda x: repr(x) if x is not None else "None"),
        "schema_overrides": (None, lambda x: repr(x) if x is not None else "None"),
        "null_values": (None, lambda x: repr(x) if x is not None else "None"),
        "empty_string_is_null": (True, str),
        "ignore_errors": (False, str),
        "with_column_names": (None, lambda x: repr(x) if x is not None else "None"),
        "infer_schema_length": (100, lambda x: str(x) if x is not None else "None"),
        "n_rows": (None, lambda x: str(x) if x is not None else "None"),
        "encoding": ("utf8", lambda x: repr(str(x))),
        "low_memory": (False, str),
        "skip_rows_after_header": (0, str),
        "row_index_name": (None, lambda x: repr(str(x)) if x is not None else "None"),
        "row_index_offset": (0, str),
        "try_parse_dates": (False, str),
        "eol_char": ("\n", lambda x: repr(str(x))),
        "new_columns": (None, lambda x: repr(x) if x is not None else "None"),
        "raise_if_empty": (True, str),
        "truncate_ragged_lines": (False, str),
        "decimal_comma": (False, str),
        "glob": (True, str),
        "storage_options": (None, lambda x: repr(x) if x is not None else "None"),
    }

    empty_string_is_null = not missing_utf8_is_empty_string
    all_vars = locals()
    kwargs_list = []

    for param_name_key, (_default_value, format_func) in param_mapping.items():
        value = all_vars.get(param_name_key)
        formatted_value = format_func(value)
        kwargs_list.append(f"{param_name_key}={formatted_value}")

    # Emitted only when set: adding it to param_mapping would rewrite every existing fallback string.
    if include_file_paths:
        kwargs_list.append(f"include_file_paths={include_file_paths!r}")

    if other_options:
        for k, v in other_options.items():
            kwargs_list.append(f"{k}={repr(v)}")

    kwargs_str = ",\n    ".join(kwargs_list)

    if kwargs_str:
        polars_code = f"output_df = pl.scan_csv(\n    {source_repr},\n    {kwargs_str}\n)"
    else:
        polars_code = f"output_df = pl.scan_csv({source_repr})"

    return polars_code


def read_parquet(
    source,
    *,
    flow_graph: FlowGraph = None,
    description: str = None,
    convert_to_absolute_path: bool = True,
    scan_mode: Literal["single_file", "directory"] | None = None,
    include_file_paths: str | None = None,
    **options,
) -> FlowFrame:
    """
    Read a Parquet file into a FlowFrame.

    Args:
        source: Path to Parquet file (a directory or glob pattern in 'directory' scan mode)
        flow_graph: if you want to add it to an existing graph
        description: if you want to add a readable name in the frontend (advised)
        convert_to_absolute_path: If the path needs to be set to a fixed location
        scan_mode: 'single_file' or 'directory'. Auto-detected from path if None. In 'directory'
            mode every matching file is read as one table.
        include_file_paths: Name of a column holding each row's source file path. None (or a
            blank string) adds no column.
        **options: Options for polars.read_parquet

    Returns:
        A FlowFrame with the Parquet data
    """
    return _read_simple_file(
        source,
        "parquet",
        input_schema.InputParquetTable(),
        flow_graph=flow_graph,
        description=description,
        convert_to_absolute_path=convert_to_absolute_path,
        scan_mode=scan_mode or _resolve_scan_mode(str(source)),
        include_file_paths=include_file_paths,
    )


def _read_simple_file(
    source,
    file_type: str,
    table_settings,
    *,
    flow_graph: FlowGraph = None,
    description: str = None,
    convert_to_absolute_path: bool = True,
    scan_mode: Literal["single_file", "directory"] | None = None,
    include_file_paths: str | None = None,
) -> FlowFrame:
    """Shared native reader for parquet, excel, ipc, ndjson, avro, ipc_stream and yxdb.

    Only directory-capable formats pass ``scan_mode``/``include_file_paths``; the rest leave them
    at their single-file defaults.
    """
    _refuse_cloud_sources(source, file_type)
    if isinstance(source, str) and "~" in source:
        source = _expand_user(source)
    node_id = generate_node_id()

    if flow_graph is None:
        flow_graph = _implicit_graph()

    flow_id = flow_graph.flow_id

    received_table = input_schema.ReceivedTable(
        file_type=file_type,
        path=source,
        name=file_name(source),
        scan_mode=scan_mode or "single_file",
        include_file_paths=include_file_paths,
        table_settings=table_settings,
    )
    if convert_to_absolute_path and not input_schema.keep_paths_as_written.get():
        received_table.path = received_table.abs_file_path

    read_node = input_schema.NodeRead(
        flow_id=flow_id,
        node_id=node_id,
        received_file=received_table,
        pos_x=100,
        pos_y=100,
        is_setup=True,
        description=description,
    )

    flow_graph.add_read(read_node)

    return source_frame(flow_graph, node_id)


def read_ipc(
    source,
    *,
    flow_graph: FlowGraph = None,
    description: str = None,
    convert_to_absolute_path: bool = True,
    scan_mode: Literal["single_file", "directory"] | None = None,
    include_file_paths: str | None = None,
    **options,
) -> FlowFrame:
    """
    Read an Arrow IPC/Feather file into a FlowFrame.

    Args:
        source: Path to the IPC/Arrow file (a directory or glob pattern in 'directory' scan mode)
        flow_graph: if you want to add it to an existing graph
        description: if you want to add a readable name in the frontend (advised)
        convert_to_absolute_path: If the path needs to be set to a fixed location
        scan_mode: 'single_file' or 'directory'. Auto-detected from path if None. In 'directory'
            mode every matching file is read as one table.
        include_file_paths: Name of a column holding each row's source file path. None (or a
            blank string) adds no column.

    Returns:
        A FlowFrame with the IPC data
    """
    return _read_simple_file(
        source,
        "ipc",
        input_schema.InputIpcTable(),
        flow_graph=flow_graph,
        description=description,
        convert_to_absolute_path=convert_to_absolute_path,
        scan_mode=scan_mode or _resolve_scan_mode(str(source)),
        include_file_paths=include_file_paths,
    )


def read_ndjson(
    source, *, flow_graph: FlowGraph = None, description: str = None, convert_to_absolute_path: bool = True, **options
) -> FlowFrame:
    """
    Read a newline-delimited JSON (NDJSON) file into a FlowFrame.

    Args:
        source: Path to the NDJSON file
        flow_graph: if you want to add it to an existing graph
        description: if you want to add a readable name in the frontend (advised)
        convert_to_absolute_path: If the path needs to be set to a fixed location

    Returns:
        A FlowFrame with the NDJSON data
    """
    return _read_simple_file(
        source,
        "ndjson",
        input_schema.InputNdjsonTable(),
        flow_graph=flow_graph,
        description=description,
        convert_to_absolute_path=convert_to_absolute_path,
    )


def read_avro(
    source, *, flow_graph: FlowGraph = None, description: str = None, convert_to_absolute_path: bool = True, **options
) -> FlowFrame:
    """
    Read an Avro file into a FlowFrame.

    Args:
        source: Path to the Avro file
        flow_graph: if you want to add it to an existing graph
        description: if you want to add a readable name in the frontend (advised)
        convert_to_absolute_path: If the path needs to be set to a fixed location

    Returns:
        A FlowFrame with the Avro data
    """
    return _read_simple_file(
        source,
        "avro",
        input_schema.InputAvroTable(),
        flow_graph=flow_graph,
        description=description,
        convert_to_absolute_path=convert_to_absolute_path,
    )


def read_ipc_stream(
    source, *, flow_graph: FlowGraph = None, description: str = None, convert_to_absolute_path: bool = True, **options
) -> FlowFrame:
    """
    Read an Arrow IPC stream file (``.arrows``) into a FlowFrame.

    The stream format has no footer, so unlike ``read_ipc`` it cannot be scanned lazily; the
    read is offloaded to the worker.

    Args:
        source: Path to the IPC stream file
        flow_graph: if you want to add it to an existing graph
        description: if you want to add a readable name in the frontend (advised)
        convert_to_absolute_path: If the path needs to be set to a fixed location

    Returns:
        A FlowFrame with the stream's data
    """
    return _read_simple_file(
        source,
        "ipc_stream",
        input_schema.InputIpcStreamTable(),
        flow_graph=flow_graph,
        description=description,
        convert_to_absolute_path=convert_to_absolute_path,
    )


def read_yxdb(
    source, *, flow_graph: FlowGraph = None, description: str = None, convert_to_absolute_path: bool = True, **options
) -> FlowFrame:
    """
    Read an Alteryx ``.yxdb`` file into a FlowFrame.

    Files written by the classic engine and by the AMP engine are both read; the header says
    which. The records are decoded eagerly, so the read is offloaded to the worker.

    Args:
        source: Path to the .yxdb file
        flow_graph: if you want to add it to an existing graph
        description: if you want to add a readable name in the frontend (advised)
        convert_to_absolute_path: If the path needs to be set to a fixed location

    Returns:
        A FlowFrame with the file's data
    """
    return _read_simple_file(
        source,
        "yxdb",
        input_schema.InputYxdbTable(),
        flow_graph=flow_graph,
        description=description,
        convert_to_absolute_path=convert_to_absolute_path,
    )


def read_excel(
    source,
    *,
    sheet_name: str | None = None,
    has_header: bool = True,
    flow_graph: FlowGraph = None,
    description: str = None,
    convert_to_absolute_path: bool = True,
) -> FlowFrame:
    """
    Read an Excel file into a FlowFrame.

    Args:
        source: Path to Excel file
        sheet_name: Name of the sheet to read (reads first sheet if None)
        has_header: Whether the first row contains column headers
        flow_graph: if you want to add it to an existing graph
        description: if you want to add a readable name in the frontend (advised)
        convert_to_absolute_path: If the path needs to be set to a fixed location

    Returns:
        A FlowFrame with the Excel data
    """
    return _read_simple_file(
        source,
        "excel",
        input_schema.InputExcelTable(sheet_name=sheet_name, has_headers=has_header),
        flow_graph=flow_graph,
        description=description,
        convert_to_absolute_path=convert_to_absolute_path,
    )


def from_dict(data, *, flow_graph: FlowGraph = None, description: str = None) -> FlowFrame:
    """
    Create a FlowFrame from a dictionary or list of dictionaries.

    Args:
        data: Dictionary of lists or list of dictionaries
        flow_graph: if you want to add it to an existing graph
        description: if you want to add a readable name in the frontend (advised)
    Returns:
        A FlowFrame with the data
    """
    node_id = generate_node_id()

    if not flow_graph:
        flow_graph = _implicit_graph()
    flow_id = flow_graph.flow_id

    input_node = input_schema.NodeManualInput(
        flow_id=flow_id,
        node_id=node_id,
        raw_data_format=FlowDataEngine(data).to_raw_data(),
        pos_x=100,
        pos_y=100,
        is_setup=True,
        description=description,
    )

    flow_graph.add_manual_input(input_node)

    return source_frame(flow_graph, node_id)


def from_raw_data(
    raw_data: input_schema.RawData, *, flow_graph: FlowGraph = None, description: str = None
) -> FlowFrame:
    """Create a FlowFrame from a RawData object.

    Args:
        raw_data: RawData object with columns and data
        flow_graph: if you want to add it to an existing graph
        description: if you want to add a readable name in the frontend (advised)
    Returns:
        A FlowFrame with the data
    """
    node_id = generate_node_id()

    if not flow_graph:
        flow_graph = _implicit_graph()

    input_node = input_schema.NodeManualInput(
        flow_id=flow_graph.flow_id,
        node_id=node_id,
        raw_data_format=raw_data,
        pos_x=100,
        pos_y=100,
        is_setup=True,
        description=description,
    )

    flow_graph.add_manual_input(input_node)

    return source_frame(flow_graph, node_id)


def list_files(
    directory: str | Path,
    *,
    file_types: list[str] | None = None,
    recursive: bool = False,
    max_depth: int = 5,
    include_hidden: bool = False,
    include_files: bool = True,
    include_directories: bool = False,
    max_files: int | None = None,
    flow_graph: FlowGraph = None,
    description: str = None,
) -> FlowFrame:
    """List the contents of a directory as a table.

    One row per entry, with the fixed columns ``file_name``, ``file_path``, ``directory``,
    ``relative_path``, ``file_type``, ``size_bytes``, ``last_modified``, ``created_date``
    and ``is_directory``. Feed ``file_path`` into a reader to process a whole folder.

    Args:
        directory: Folder to list.
        file_types: Extensions to keep (``["csv"]`` or ``[".csv"]``); empty lists everything.
        recursive: Descend into subfolders.
        max_depth: How deep to descend when ``recursive`` is set.
        include_hidden: Include dotfiles / hidden entries.
        include_files: Include files in the output.
        include_directories: Include subfolders in the output.
        max_files: Cap the number of rows.
        flow_graph: if you want to add it to an existing graph
        description: if you want to add a readable name in the frontend (advised)

    Returns:
        A FlowFrame with one row per directory entry.
    """
    node_id = generate_node_id()

    if not flow_graph:
        flow_graph = _implicit_graph()

    settings = input_schema.NodeListFiles(
        flow_id=flow_graph.flow_id,
        node_id=node_id,
        path=str(directory),
        file_types=file_types or [],
        recursive=recursive,
        max_depth=max_depth,
        include_hidden=include_hidden,
        include_files=include_files,
        include_directories=include_directories,
        max_files=max_files,
        pos_x=100,
        pos_y=100,
        is_setup=True,
        description=description,
    )

    flow_graph.add_list_files(settings)

    return source_frame(flow_graph, node_id)


def concat(
    frames: list["FlowFrame"],
    how: str = "vertical",
    rechunk: bool = False,
    parallel: bool = True,
    description: str = None,
) -> "FlowFrame":
    """
    Concatenate multiple FlowFrames into one.

    Parameters
    ----------
    frames : List[FlowFrame]
        List of FlowFrames to concatenate
    how : str, default 'vertical'
        How to combine the FlowFrames (see concat method documentation)
    rechunk : bool, default False
        Whether to ensure contiguous memory in result
    parallel : bool, default True
        Whether to use parallel processing for the operation
    description : str, optional
        Description of this operation

    Returns
    -------
    FlowFrame
        A new FlowFrame with the concatenated data
    """
    if not frames:
        raise ValueError("No frames provided to concat_frames")
    if len(frames) == 1:
        return frames[0]
    first_frame = frames[0]
    remaining_frames = frames[1:]

    return first_frame.concat(remaining_frames, how=how, rechunk=rechunk, parallel=parallel, description=description)


def scan_csv(
    source: str | Path | IO[bytes] | bytes | list[str | Path | IO[bytes] | bytes],
    *,
    flow_graph: Any | None = None,  # Using Any for FlowGraph placeholder
    separator: str = ",",
    convert_to_absolute_path: bool = True,
    description: str | None = None,
    scan_mode: Literal["single_file", "directory"] | None = None,
    include_file_paths: str | None = None,
    has_header: bool = True,
    new_columns: list[str] | None = None,
    comment_prefix: str | None = None,
    quote_char: str | None = '"',
    skip_rows: int = 0,
    skip_lines: int = 0,
    schema: SchemaDict | None = None,
    schema_overrides: SchemaDict | Sequence[PolarsDataType] | None = None,
    null_values: str | list[str] | dict[str, str] | None = None,
    missing_utf8_is_empty_string: bool = False,
    ignore_errors: bool = False,
    try_parse_dates: bool = False,
    infer_schema: bool = True,
    infer_schema_length: int | None = 100,
    n_rows: int | None = None,
    encoding: CsvEncoding = "utf8",
    low_memory: bool = False,
    rechunk: bool = False,
    storage_options: dict[str, Any] | None = None,
    skip_rows_after_header: int = 0,
    row_index_name: str | None = None,
    row_index_offset: int = 0,
    eol_char: str = "\n",
    raise_if_empty: bool = True,
    truncate_ragged_lines: bool = False,
    decimal_comma: bool = False,
    glob: bool = True,
    cache: bool = True,
    with_column_names: Callable[[list[str]], list[str]] | None = None,
    **other_options: Any,
) -> FlowFrame:
    """
    Scan a CSV file into a FlowFrame. This function is an alias for read_csv.

    This method is the same as read_csv but is provided for compatibility with
    the polars API where scan_csv returns a LazyFrame.

    See read_csv for full documentation.
    """
    return read_csv(
        source=source,
        flow_graph=flow_graph,
        separator=separator,
        convert_to_absolute_path=convert_to_absolute_path,
        description=description,
        scan_mode=scan_mode,
        include_file_paths=include_file_paths,
        has_header=has_header,
        new_columns=new_columns,
        comment_prefix=comment_prefix,
        quote_char=quote_char,
        skip_rows=skip_rows,
        skip_lines=skip_lines,
        schema=schema,
        schema_overrides=schema_overrides,
        null_values=null_values,
        missing_utf8_is_empty_string=missing_utf8_is_empty_string,
        ignore_errors=ignore_errors,
        try_parse_dates=try_parse_dates,
        infer_schema=infer_schema,
        infer_schema_length=infer_schema_length,
        n_rows=n_rows,
        encoding=encoding,
        low_memory=low_memory,
        rechunk=rechunk,
        storage_options=storage_options,
        skip_rows_after_header=skip_rows_after_header,
        row_index_name=row_index_name,
        row_index_offset=row_index_offset,
        eol_char=eol_char,
        raise_if_empty=raise_if_empty,
        truncate_ragged_lines=truncate_ragged_lines,
        decimal_comma=decimal_comma,
        glob=glob,
        cache=cache,
        with_column_names=with_column_names,
        **other_options,
    )


def scan_parquet(
    source,
    *,
    flow_graph: FlowGraph = None,
    description: str = None,
    convert_to_absolute_path: bool = True,
    scan_mode: Literal["single_file", "directory"] | None = None,
    include_file_paths: str | None = None,
    **options,
) -> FlowFrame:
    """
    Scan a Parquet file into a FlowFrame. This function is an alias for read_parquet.

    This method is the same as read_parquet but is provided for compatibility with
    the polars API where scan_parquet returns a LazyFrame.

    See read_parquet for full documentation.
    """
    return read_parquet(
        source=source,
        flow_graph=flow_graph,
        description=description,
        convert_to_absolute_path=convert_to_absolute_path,
        scan_mode=scan_mode,
        include_file_paths=include_file_paths,
        **options,
    )


def scan_ipc(
    source,
    *,
    flow_graph: FlowGraph = None,
    description: str = None,
    convert_to_absolute_path: bool = True,
    scan_mode: Literal["single_file", "directory"] | None = None,
    include_file_paths: str | None = None,
    **options,
) -> FlowFrame:
    """
    Scan an Arrow IPC/Feather file into a FlowFrame. Alias for read_ipc, provided
    for compatibility with the polars API where scan_ipc returns a LazyFrame.

    See read_ipc for full documentation.
    """
    return read_ipc(
        source=source,
        flow_graph=flow_graph,
        description=description,
        convert_to_absolute_path=convert_to_absolute_path,
        scan_mode=scan_mode,
        include_file_paths=include_file_paths,
        **options,
    )


def scan_ndjson(
    source, *, flow_graph: FlowGraph = None, description: str = None, convert_to_absolute_path: bool = True, **options
) -> FlowFrame:
    """
    Scan a newline-delimited JSON file into a FlowFrame. Alias for read_ndjson,
    provided for compatibility with the polars API where scan_ndjson returns a LazyFrame.

    See read_ndjson for full documentation.
    """
    return read_ndjson(
        source=source,
        flow_graph=flow_graph,
        description=description,
        convert_to_absolute_path=convert_to_absolute_path,
        **options,
    )


def scan_parquet_from_cloud_storage(
    source: str,
    *,
    flow_graph: FlowGraph | None = None,
    connection_name: str | None = None,
    scan_mode: Literal["single_file", "directory", None] = None,
    description: str | None = None,
    output_field_config: input_schema.OutputFieldConfig | None = None,
) -> FlowFrame:
    node_id = generate_node_id()

    if scan_mode is None:
        if source[-1] in ("*", "/"):
            scan_mode: Literal["single_file", "directory"] = "directory"
        else:
            scan_mode: Literal["single_file", "directory"] = "single_file"

    if flow_graph is None:
        flow_graph = _implicit_graph()

    flow_id = flow_graph.flow_id
    settings = input_schema.NodeCloudStorageReader(
        flow_id=flow_id,
        node_id=node_id,
        cloud_storage_settings=cloud_storage_schemas.CloudStorageReadSettings(
            resource_path=source, scan_mode=scan_mode, connection_name=connection_name, file_format="parquet"
        ),
        user_id=get_current_user_id(),
        description=description,
        output_field_config=output_field_config,
    )
    flow_graph.add_cloud_storage_reader(settings)
    return source_frame(flow_graph, node_id)


def scan_csv_from_cloud_storage(
    source: str,
    *,
    flow_graph: FlowGraph | None = None,
    connection_name: str | None = None,
    scan_mode: Literal["single_file", "directory", None] = None,
    delimiter: str = ";",
    has_header: bool | None = True,
    encoding: CsvEncoding | None = "utf8",
    description: str | None = None,
    output_field_config: input_schema.OutputFieldConfig | None = None,
) -> FlowFrame:
    node_id = generate_node_id()

    if scan_mode is None:
        if source[-1] in ("*", "/"):
            scan_mode: Literal["single_file", "directory"] = "directory"
        else:
            scan_mode: Literal["single_file", "directory"] = "single_file"

    if flow_graph is None:
        flow_graph = _implicit_graph()
    flow_id = flow_graph.flow_id
    settings = input_schema.NodeCloudStorageReader(
        flow_id=flow_id,
        node_id=node_id,
        cloud_storage_settings=cloud_storage_schemas.CloudStorageReadSettings(
            resource_path=source,
            scan_mode=scan_mode,
            connection_name=connection_name,
            csv_delimiter=delimiter,
            csv_encoding=encoding,
            csv_has_header=has_header,
            file_format="csv",
        ),
        user_id=get_current_user_id(),
        description=description,
        output_field_config=output_field_config,
    )
    flow_graph.add_cloud_storage_reader(settings)
    return source_frame(flow_graph, node_id)


def scan_delta(
    source: str,
    *,
    flow_graph: FlowGraph | None = None,
    connection_name: str | None = None,
    version: int = None,
    changes_since: int | str | datetime | None = None,
    include_change_preimage: bool = False,
    description: str | None = None,
    output_field_config: input_schema.OutputFieldConfig | None = None,
) -> FlowFrame:
    """Scan a Delta table in cloud storage into a FlowFrame.

    Args:
        source: Cloud storage path of the Delta table (e.g. ``'s3://bucket/table'``).
        flow_graph: Optional existing FlowGraph to add the node to.
        connection_name: Name of the stored cloud storage connection.
        version: Delta table version for time travel. Mutually exclusive with ``changes_since``.
        changes_since: Read the table's change feed instead of its current rows. An ``int`` is a
            Delta commit version and returns the changes *after* it; a string or a ``datetime``
            is an ISO-8601 instant. The table must be change-tracked (see ``track_changes`` on
            :meth:`FlowFrame.write_delta`). The result carries the feed's ``_change_type``,
            ``_commit_version`` and ``_commit_timestamp`` columns.
        include_change_preimage: Keep ``update_preimage`` rows (the before-image of an
            update). Dropped by default.
        description: Optional description for the node.
        output_field_config: Optional schema validation/transformation config.

    Returns:
        FlowFrame: A FlowFrame backed by a cloud storage reader node.

    Raises:
        ValueError: If both ``version`` and ``changes_since`` are given, or if
            ``changes_since="last_run"`` (cursors exist for catalog tables only).
    """
    from flowfile_frame.catalog import _resolve_change_mode

    if changes_since == "last_run":
        raise ValueError(
            "changes_since='last_run' is only available for catalog tables; "
            "pass a commit version or an ISO-8601 instant for a cloud Delta path"
        )
    if version is not None and changes_since is not None:
        raise ValueError("version and changes_since are mutually exclusive")
    cdc_mode, cdc_from_version, cdc_from_timestamp = _resolve_change_mode(changes_since)
    node_id = generate_node_id()
    if flow_graph is None:
        flow_graph = _implicit_graph()
    flow_id = flow_graph.flow_id
    settings = input_schema.NodeCloudStorageReader(
        flow_id=flow_id,
        node_id=node_id,
        cloud_storage_settings=cloud_storage_schemas.CloudStorageReadSettings(
            resource_path=source,
            connection_name=connection_name,
            file_format="delta",
            delta_version=version,
            cdc_mode=cdc_mode,
            cdc_from_version=cdc_from_version,
            cdc_from_timestamp=cdc_from_timestamp,
            cdc_include_preimage=include_change_preimage,
        ),
        user_id=get_current_user_id(),
        description=description,
        output_field_config=output_field_config,
    )
    flow_graph.add_cloud_storage_reader(settings)
    return source_frame(flow_graph, node_id)


def _scan_iceberg_table(
    table: str,
    catalog: cloud_storage_schemas.IcebergCatalogSettings,
    *,
    flow_graph: FlowGraph | None = None,
    description: str | None = None,
    output_field_config: input_schema.OutputFieldConfig | None = None,
) -> FlowFrame:
    """A FlowFrame over an Iceberg table its REST catalog keeps (``ff.read_from_cloud_storage``'s Iceberg read)."""
    node_id = generate_node_id()
    if flow_graph is None:
        flow_graph = _implicit_graph()
    settings = input_schema.NodeCloudStorageReader(
        flow_id=flow_graph.flow_id,
        node_id=node_id,
        cloud_storage_settings=cloud_storage_schemas.CloudStorageReadSettings(
            resource_path=table, file_format="iceberg", iceberg_catalog=catalog
        ),
        user_id=get_current_user_id(),
        description=description,
        output_field_config=output_field_config,
    )
    flow_graph.add_cloud_storage_reader(settings)
    return source_frame(flow_graph, node_id)


def scan_json_from_cloud_storage(
    source: str,
    *,
    flow_graph: FlowGraph | None = None,
    connection_name: str | None = None,
    scan_mode: Literal["single_file", "directory", None] = None,
    description: str | None = None,
    output_field_config: input_schema.OutputFieldConfig | None = None,
) -> FlowFrame:
    node_id = generate_node_id()

    if scan_mode is None:
        if source[-1] in ("*", "/"):
            scan_mode: Literal["single_file", "directory"] = "directory"
        else:
            scan_mode: Literal["single_file", "directory"] = "single_file"

    if flow_graph is None:
        flow_graph = _implicit_graph()
    flow_id = flow_graph.flow_id
    settings = input_schema.NodeCloudStorageReader(
        flow_id=flow_id,
        node_id=node_id,
        cloud_storage_settings=cloud_storage_schemas.CloudStorageReadSettings(
            resource_path=source, scan_mode=scan_mode, connection_name=connection_name, file_format="json"
        ),
        user_id=get_current_user_id(),
        description=description,
        output_field_config=output_field_config,
    )
    flow_graph.add_cloud_storage_reader(settings)
    return source_frame(flow_graph, node_id)
