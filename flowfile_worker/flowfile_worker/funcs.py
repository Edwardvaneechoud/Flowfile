"""Subprocess compute targets.

This is the spawned child's entry surface: every task pays what this module imports at
top level, so only polars, the logger, and cheap always-loaded state live here —
everything else (models, pl_fuzzy_frame_match, the external-source connectors,
shared.delta_utils) is imported inside the task that needs it.
"""

from __future__ import annotations

import hashlib
import inspect
import io
import logging
import os
import time
from collections.abc import Callable
from logging import Logger
from multiprocessing import Array, Queue, Value
from pathlib import Path
from typing import TYPE_CHECKING

import polars as pl

from flowfile_worker import mp_context
from flowfile_worker import utils as _plan_decryptor  # noqa: F401 (registers the $ffsec$ plan decryptor)
from flowfile_worker.arrow_sample import sample_stream
from flowfile_worker.flow_logger import get_worker_logger
from flowfile_worker.task_errors import (
    WorkerEnvironmentError,
    environment_failures,
    record_task_failure,
    record_task_failure_text,
)
from shared.storage_config import storage

if TYPE_CHECKING:
    from deltalake import DeltaTable
    from pl_fuzzy_frame_match import FuzzyMapping

    from flowfile_worker import models
    from flowfile_worker.external_sources.s3_source.models import CloudStorageWriteSettings
    from flowfile_worker.external_sources.sql_source.models import DatabaseWriteSettings


_PLUGIN_LOAD_ERROR = "error loading dynamic library"
LOG_PLANS_ENV_VAR = "FLOWFILE_LOG_PLANS"


def _log_plan(flowfile_logger: Logger, lf: pl.LazyFrame, doing: str) -> None:
    """With ``FLOWFILE_LOG_PLANS`` on (``1``/``true``/``yes``/``on``), log the plan Polars runs for this job.

    ``doing`` says what the job does with the plan. The text is ``LazyFrame.explain()``, the plan as the optimiser
    leaves it: a pushed-down filter sits at its scan and a scan names the columns it reads (``PROJECT 3/16
    COLUMNS``). A row limit the optimiser moved into a join is not printed there, so *doing* names it. Optimising
    resolves the plan's scans a second time (a Delta scan reads its log), which is why this is off unless asked
    for. A plan that cannot be explained logs why, and the job goes on.
    """
    if os.environ.get(LOG_PLANS_ENV_VAR, "").strip().lower() not in ("1", "true", "yes", "on"):
        return
    try:
        plan = lf.explain()
    except Exception as e:
        plan = f"<the plan could not be explained: {e}>"
    flowfile_logger.info(f"Plan Polars runs ({doing}):\n{plan}")


def _is_load_failure(exc: Exception) -> bool:
    """Whether resolving a plan's schema failed because this worker cannot import a UDF's module or load a plugin."""
    if isinstance(exc, ImportError):
        return True
    return isinstance(exc, pl.exceptions.ComputeError) and str(exc).startswith(_PLUGIN_LOAD_ERROR)


def _load_plan(source: bytes | io.BytesIO) -> pl.LazyFrame:
    """Deserialize a shipped plan and resolve its schema, which loads its UDFs and plugin libraries.

    Only a plan this worker cannot deserialize, or whose UDF module or plugin library it cannot
    load (``_is_load_failure``), is recorded as an environment failure. Every other schema error
    is the plan's own (a missing column or source file, a plugin rejecting its inputs) and stays
    a task failure, so the node fails instead of degrading. Polars caches the resolved schema,
    so the later collect does not resolve it again.
    """
    with environment_failures():
        lf = pl.LazyFrame.deserialize(io.BytesIO(source) if isinstance(source, bytes) else source)
    try:
        lf.collect_schema()
    except Exception as e:
        if _is_load_failure(e):
            raise WorkerEnvironmentError(e) from e
        raise
    return lf


def _validate_catalog_path(table_name: str) -> Path:
    """Validate and resolve *table_name* under the catalog tables directory."""
    from shared.delta_utils import validate_catalog_path

    return validate_catalog_path(table_name, storage.catalog_tables_directory)


def _resolve_catalog_target(table_name: str, base_uri: str | None) -> str:
    """Resolve a bare *table_name* to a local path or an object-storage URI."""
    if base_uri is not None:
        from shared.delta_utils import validate_catalog_uri

        return validate_catalog_uri(table_name, base_uri)
    return str(_validate_catalog_path(table_name))


def _storage(storage_payload: models.DeltaStoragePayload | dict | None) -> models.DeltaStoragePayload | None:
    """A Delta operation's *storage_payload* as its model (``None`` or empty ⇒ local); an unknown key fails the task."""
    if not storage_payload:
        return None
    from flowfile_worker import models

    return models.DeltaStoragePayload.model_validate(storage_payload)


def _delta_target(
    output_path: str | None, table_name: str | None, storage_payload: models.DeltaStoragePayload | dict | None
) -> str:
    """The table a Delta operation writes: *output_path* as given, or the catalog table *table_name*.

    *table_name* is a bare directory name, joined unresolved onto the payload's ``base_uri`` or onto this worker's
    catalog tables directory. A name with a path separator or ``..`` raises ``ValueError``.
    """
    if table_name is None:
        return output_path
    storage_payload = _storage(storage_payload)
    base_uri = storage_payload.base_uri if storage_payload is not None else None
    if base_uri is not None:
        return _resolve_catalog_target(table_name, base_uri)
    _validate_catalog_path(table_name)
    return str(storage.catalog_tables_directory / table_name)


def _resolve_storage_options(storage_payload: models.DeltaStoragePayload | dict | None) -> dict | None:
    """Decrypt object-storage options from a Delta operation's ``DeltaStoragePayload`` (``None`` for local).

    The connection's owner-encrypted secrets are decrypted here, worker-side.
    """
    storage_payload = _storage(storage_payload)
    if storage_payload is None:
        return None
    return storage_payload.connection.get_storage_options()


def _validate_virtual_results_path(name: str) -> Path:
    """Validate and resolve *name* under the catalog_virtual_results directory."""
    from shared.delta_utils import validate_catalog_path

    return validate_catalog_path(name, storage.catalog_virtual_results_directory)


def _row_count_ipc(p: Path) -> int:
    return int(pl.scan_ipc(str(p)).select(pl.len()).collect().item())


def _get_delta_size_bytes(delta_dir: Path | str, storage_options: dict | None = None) -> int:
    """Delegate to ``shared.delta_utils.get_delta_size_bytes``."""
    from shared.delta_utils import get_delta_size_bytes

    return get_delta_size_bytes(delta_dir, storage_options=storage_options)


# 'store', 'calculate_schema', 'calculate_number_of_records', 'write_output', 'fuzzy', 'store_sample']

logging.basicConfig(format="%(asctime)s: %(message)s")
logger = logging.getLogger("Spawner")
logger.setLevel(logging.INFO)


def train_model_task(
    polars_serializable_object: bytes,
    progress: Value,
    error_message: Array,
    queue: Queue,
    file_path: str,  # unused for train; kept for the spawner contract
    model_type: str,
    target_column: str,
    feature_columns: list[str],
    params: dict,
    staging_path: str,
    flowfile_flow_id: int = -1,
    flowfile_node_id: int | str = -1,
):
    """Fit a regression model and write the serialised artifact to *staging_path*.

    Pushes ``{sha256, size_bytes, model_type}`` onto the queue so core can call
    ``ArtifactService.finalize_upload``. Core never sees the bytes.
    """
    from shared.ml.trainers import fit_to_path

    flowfile_logger = get_worker_logger(flowfile_flow_id, flowfile_node_id)
    flowfile_logger.info(
        f"Starting train_model_task: model_type={model_type}, target={target_column}, "
        f"features={feature_columns}, staging_path={staging_path}"
    )
    try:
        lf = pl.LazyFrame.deserialize(io.BytesIO(polars_serializable_object))
        report = fit_to_path(lf, staging_path, model_type, target_column, feature_columns, params)
        flowfile_logger.info(f"train_model_task wrote {report['size_bytes']} bytes (sha256={report['sha256'][:12]}...)")
        queue.put(report)
        with progress.get_lock():
            progress.value = 100
    except BaseException as e:
        flowfile_logger.error(f"Error during train_model_task: {str(e)}")
        record_task_failure(error_message, progress, e, limit=1024)
        if not isinstance(e, Exception):
            raise


def apply_model_task(
    polars_serializable_object: bytes,
    progress: Value,
    error_message: Array,
    queue: Queue,
    file_path: str,  # IPC path written by the worker, returned to core via Status.file_ref
    model_path: str,
    output_column: str,
    flowfile_flow_id: int = -1,
    flowfile_node_id: int | str = -1,
):
    """Score *polars_serializable_object* with the artifact at *model_path*.

    Writes the resulting LazyFrame to *file_path* as IPC and pushes the
    serialised LazyFrame bytes on the queue (matches ``store``/``fuzzy_join_task``).
    """
    from shared.ml.trainers import get_trainer, load_model

    flowfile_logger = get_worker_logger(flowfile_flow_id, flowfile_node_id)
    flowfile_logger.info(f"Starting apply_model_task, output_column={output_column}")
    try:
        model = load_model(model_path)
        trainer = get_trainer(model["model_type"])
        lf = pl.LazyFrame.deserialize(io.BytesIO(polars_serializable_object))
        scored_lf = trainer.apply(lf, model, output_column)
        scored_df = scored_lf.collect()
        scored_df.write_ipc(file_path)
        flowfile_logger.info(f"apply_model_task scored {scored_df.height} rows")
    except BaseException as e:
        flowfile_logger.error(f"Error during apply_model_task: {str(e)}")
        record_task_failure(error_message, progress, e, limit=1024)
        if not isinstance(e, Exception):
            raise
        # file_path was never written, so queue no plan over it; callers read progress before the queue.
        return
    # Put before signalling done: consumers take progress 100 to mean the result is on the queue.
    lf = pl.scan_ipc(file_path)
    queue.put(lf.serialize())
    with progress.get_lock():
        progress.value = 100


def fuzzy_join_task(
    left_serializable_object: bytes,
    right_serializable_object: bytes,
    fuzzy_maps: list[FuzzyMapping],
    error_message: Array,
    file_path: str,
    progress: Value,
    queue: Queue,
    flowfile_flow_id: int,
    flowfile_node_id: int | str,
):
    from pl_fuzzy_frame_match import fuzzy_match_dfs
    from pl_fuzzy_frame_match.output_column_name_utils import set_name_in_fuzzy_mappings

    flowfile_logger = get_worker_logger(flowfile_flow_id, flowfile_node_id)
    try:
        flowfile_logger.info("Starting fuzzy join operation")
        # fuzzy_match_dfs skips naming the score columns when a side is empty
        set_name_in_fuzzy_mappings(fuzzy_maps)
        left_df = pl.LazyFrame.deserialize(io.BytesIO(left_serializable_object))
        right_df = pl.LazyFrame.deserialize(io.BytesIO(right_serializable_object))
        fuzzy_match_result = fuzzy_match_dfs(
            left_df=left_df, right_df=right_df, fuzzy_maps=fuzzy_maps, logger=flowfile_logger
        )
        flowfile_logger.info("Fuzzy join operation completed successfully")
        fuzzy_match_result.write_ipc(file_path)
        with progress.get_lock():
            progress.value = 100
    except BaseException as e:
        record_task_failure(error_message, progress, e, limit=256)
        if not isinstance(e, Exception):
            raise
        flowfile_logger.error(f"Error during fuzzy join operation: {str(e)}")
        return
    lf = pl.scan_ipc(file_path)
    number_of_records = lf.select(pl.len()).collect()[0, 0]
    flowfile_logger.info(f"Number of records after fuzzy match: {number_of_records}")
    # Put raw bytes in queue - encoding happens at the transport boundary
    queue.put(lf.serialize())


def process_and_cache(
    polars_serializable_object: io.BytesIO,
    progress: Value,
    error_message: Array,
    file_path: str,
    flowfile_logger: Logger,
) -> int | None:
    """Collect the plan once, cache it as IPC, and return its height (None on error).

    Does NOT flip progress to 100: the caller signals completion only after
    putting the result on the queue (#564 put-before-100 discipline).
    """
    try:
        lf = _load_plan(polars_serializable_object)
        df = lf.collect()
        with environment_failures():
            df.write_ipc(file_path)
        flowfile_logger.info("Process operation completed successfully")
        return df.height
    except BaseException as e:
        flowfile_logger.error(f"Error during process and cache operation: {str(e)}")
        record_task_failure(error_message, progress, e, limit=1024)
        if not isinstance(e, Exception):
            raise
        return None


def store_sample(
    polars_serializable_object: bytes,
    progress: Value,
    error_message: Array,
    queue: Queue,
    file_path: str,
    sample_size: int,
    flowfile_flow_id: int,
    flowfile_node_id: int | str,
):
    flowfile_logger = get_worker_logger(flowfile_flow_id, flowfile_node_id)
    flowfile_logger.info("Starting store sample operation")
    try:
        lf = _load_plan(polars_serializable_object)
        df = lf.limit(sample_size).collect()
        with environment_failures():
            df.write_ipc(file_path)
        flowfile_logger.info("Store sample operation completed successfully")
        with progress.get_lock():
            progress.value = 100
    except BaseException as e:
        flowfile_logger.error(f"Error during store sample operation: {str(e)}")
        error_msg = record_task_failure(error_message, progress, e, limit=1024)
        if not isinstance(e, Exception):
            raise
        return error_msg


def store(
    polars_serializable_object: bytes,
    progress: Value,
    error_message: Array,
    queue: Queue,
    file_path: str,
    flowfile_flow_id: int,
    flowfile_node_id: int | str,
):
    flowfile_logger = get_worker_logger(flowfile_flow_id, flowfile_node_id)
    flowfile_logger.info("Starting store operation")
    polars_serializable_object_io = io.BytesIO(polars_serializable_object)
    n_records = process_and_cache(polars_serializable_object_io, progress, error_message, file_path, flowfile_logger)
    if n_records is None:
        # An internal error already set progress=-1; the file may be missing.
        return
    flowfile_logger.info(f"Number of records processed: {n_records}")
    lf = pl.scan_ipc(file_path)
    # Ride-along row count on element 1; element 0 stays byte-identical to the plan bytes.
    queue.put((lf.serialize(), n_records))
    with progress.get_lock():
        progress.value = 100


def submit_result(
    polars_serializable_object: bytes,
    progress: Value,
    error_message: Array,
    queue: Queue,
    file_path: str,
    flowfile_flow_id: int,
    flowfile_node_id: int | str,
    materialise: bool,
    preview_rows: int | None,
):
    """Run a submitted plan for the ``/v1`` routes and queue what its result reference needs.

    Materialised: collected once and written as IPC to *file_path*. Deferred: nothing written, row count ``None``.
    With *preview_rows*, the first rows also come back as an Arrow IPC stream. The schema queued is the plan's,
    not the file's, because an unregistered extension dtype reads back from IPC as its storage type.
    """
    flowfile_logger = get_worker_logger(flowfile_flow_id, flowfile_node_id)
    held = "materialised" if materialise else "deferred"
    reads = "" if materialise or preview_rows is None else f", collecting its first {preview_rows} rows"
    flowfile_logger.info(f"Starting submit ({held}{reads})")
    try:
        lf = _load_plan(polars_serializable_object)
        schema = lf.collect_schema()
        if materialise:
            _log_plan(flowfile_logger, lf, "collecting every row to store the result")
            df = lf.collect()
            with environment_failures():
                df.write_ipc(file_path)
            row_count = df.height
            head = df.head(preview_rows) if preview_rows is not None else None
        else:
            row_count = None
            head = None
            if preview_rows is not None:
                _log_plan(flowfile_logger, lf.head(preview_rows), f"collecting the first {preview_rows} rows")
                head = lf.head(preview_rows).collect()
        sample = sample_stream(head) if head is not None else None
    except BaseException as e:
        flowfile_logger.error(f"Error during submit: {str(e)}")
        record_task_failure(error_message, progress, e, limit=1024)
        if not isinstance(e, Exception):
            raise
        return
    # A dict, not a tuple: spawner.unpack_result reads a 2-tuple as (payload, row_count).
    queue.put({"columns": schema, "row_count": row_count, "sample": sample})
    with progress.get_lock():
        progress.value = 100


def export_result(
    polars_serializable_object: bytes,
    progress: Value,
    error_message: Array,
    queue: Queue,
    file_path: str,
    flowfile_flow_id: int,
    flowfile_node_id: int | str,
    uri: str,
    credential: dict | None,
):
    """Write a held result's plan to *uri* as parquet by a streaming sink, for ``POST /v1/results/{id}/export``.

    The task routes run it too, as the ``export_result`` operation. Nothing is collected. *credential* (a stored
    connection's ``connection_id`` and ``user_id``) becomes a ``CredentialRefProvider`` this child resolves with its
    own catalog and master key, and a hub's ``sealed`` map is opened with this node's key (``credential_body_kwargs``).
    A ``file:`` URI is sunk to the local path it names
    (``file_uri_path``). The URI written is queued. A failure is logged with the target cut at its query, where a
    presigned URL's signature is.
    """
    from shared.cloud_credential_provider import credential_body_kwargs
    from shared.compute_protocol import file_uri_path

    flowfile_logger = get_worker_logger(flowfile_flow_id, flowfile_node_id)
    flowfile_logger.info("Starting export to parquet")
    try:
        lf = _load_plan(polars_serializable_object)
        credential_kwargs = credential_body_kwargs(credential)
        lf.sink_parquet(file_uri_path(uri), **credential_kwargs)
    except BaseException as e:
        target, _, query = uri.partition("?")
        message = str(e).replace(uri, target)
        if query:
            # Polars 2 also quotes the bucket path with its query, so drop the query wherever it appears.
            message = message.replace(f"?{query}", "")
        flowfile_logger.error(f"Error during export to {target}: {message}")
        record_task_failure(error_message, progress, e, limit=1024)
        if not isinstance(e, Exception):
            raise
        return
    queue.put(uri)
    with progress.get_lock():
        progress.value = 100


def split_result(
    polars_serializable_object: bytes,
    progress: Value,
    error_message: Array,
    queue: Queue,
    file_path: str,
    flowfile_flow_id: int,
    flowfile_node_id: int | str,
    paths: list[str],
    percentages: list[float],
):
    """Collect a plan of shuffled rows once and write consecutive slices of it, one Arrow IPC file per split.

    Split *i* goes to ``paths[i]`` with ``round(total * percentages[i] / 100)`` rows, the last split the rest. The
    queued dict carries the plan's ``pl.Schema`` (see ``submit_result``) and each split's row count.
    """
    flowfile_logger = get_worker_logger(flowfile_flow_id, flowfile_node_id)
    flowfile_logger.info(f"Starting random split into {len(paths)} parts")
    try:
        lf = _load_plan(polars_serializable_object)
        schema = lf.collect_schema()
        df = lf.collect()
        total = df.height
        row_counts = []
        offset = 0
        for i, (path, percentage) in enumerate(zip(paths, percentages, strict=True)):
            length = total - offset if i == len(paths) - 1 else int(round(total * percentage / 100.0))
            length = max(0, length)
            part = df.slice(offset, length)
            with environment_failures():
                part.write_ipc(path)
            row_counts.append(part.height)
            offset += length
    except BaseException as e:
        flowfile_logger.error(f"Error during random split: {str(e)}")
        record_task_failure(error_message, progress, e, limit=1024)
        if not isinstance(e, Exception):
            raise
        return
    # A dict, not a tuple: spawner.unpack_result reads a 2-tuple as (payload, row_count).
    queue.put({"columns": schema, "row_counts": row_counts})
    with progress.get_lock():
        progress.value = 100


def _scans_rows_in_memory(lf: pl.LazyFrame) -> bool:
    """Whether *lf* reads a frame held in memory, whose rows its serialised plan carries whole.

    Polars prints such a leaf as ``DF [<columns>]`` in the unoptimised plan, the one that is serialised. A string
    literal spelling such a line matches too, which only costs a file write the result did not need.
    """
    return any(line.lstrip().startswith("DF [") for line in lf.explain(optimized=False).splitlines())


def _user_code_result(result: pl.LazyFrame | pl.DataFrame | None, file_path: str) -> dict:
    """What a Polars Code or SQL Query child queues for the frame the user's code answered.

    A ``LazyFrame`` over sources: its ``pl.Schema`` and serialised plan, no row count, nothing written. A
    ``DataFrame``, or a ``LazyFrame`` over rows in memory (``_scans_rows_in_memory``), whose plan would carry those
    rows to core: collected and written as IPC to *file_path*, reported with its ``pl.Schema`` and height. The schema
    is the result's own (see ``submit_result``). ``None``, a sink's answer, is an empty frame.
    """
    if result is None:
        result = pl.DataFrame()
    if isinstance(result, pl.LazyFrame) and _scans_rows_in_memory(result):
        result = result.collect()
    if isinstance(result, pl.DataFrame):
        with environment_failures():
            result.write_ipc(file_path)
        return {"columns": result.schema, "row_count": result.height, "plan": None}
    return {"columns": result.collect_schema(), "row_count": None, "plan": result.serialize()}


def polars_code(
    polars_serializable_object: bytes,
    progress: Value,
    error_message: Array,
    queue: Queue,
    file_path: str,
    flowfile_flow_id: int,
    flowfile_node_id: int | str,
    code: str,
    inputs: list[bytes],
):
    """Run a Polars Code node's code once over its input plans, for ``POST /v1/ops/polars_code``.

    The code runs in the ``shared.polars_code_parser`` sandbox over the plans of *inputs*, in order, and its result
    is queued as ``_user_code_result`` reports it. *polars_serializable_object* is not read. On a multi-user server
    the job fails with ``PermissionError`` before anything is loaded: the code runs on a kernel there.
    """
    from shared.polars_code_parser import polars_code_parser, refuse_in_process_on_server

    flowfile_logger = get_worker_logger(flowfile_flow_id, flowfile_node_id)
    flowfile_logger.info(f"Starting Polars code over {len(inputs)} inputs")
    try:
        refuse_in_process_on_server()
        frames = [_load_plan(plan) for plan in inputs]
        result = polars_code_parser.get_executable(code, num_inputs=len(inputs))(*frames)
        reported = _user_code_result(result, file_path)
    except BaseException as e:
        flowfile_logger.error(f"Error during Polars code: {str(e)}")
        record_task_failure(error_message, progress, e, limit=1024)
        if not isinstance(e, Exception):
            raise
        return
    # A dict, not a tuple: spawner.unpack_result reads a 2-tuple as (payload, row_count).
    queue.put(reported)
    with progress.get_lock():
        progress.value = 100


def sql_query(
    polars_serializable_object: bytes,
    progress: Value,
    error_message: Array,
    queue: Queue,
    file_path: str,
    flowfile_flow_id: int,
    flowfile_node_id: int | str,
    sql_code: str,
    inputs: list[bytes],
):
    """Translate a SQL Query node's statement once over its input plans, for ``POST /v1/ops/sql_query``.

    Not the catalog SQL editor's ``execute_sql_query``. The statement is validated here, since the worker does not
    trust its caller. The plans of *inputs* are registered in order as ``input_1``, ``input_2``, … in a
    ``pl.SQLContext``, and the result is queued as ``_user_code_result`` reports it. *polars_serializable_object* is
    not read.
    """
    from shared.sql_validation import validate_sql_query

    flowfile_logger = get_worker_logger(flowfile_flow_id, flowfile_node_id)
    flowfile_logger.info(f"Starting SQL query over {len(inputs)} inputs")
    try:
        validate_sql_query(sql_code)
        ctx = pl.SQLContext()
        for i, plan in enumerate(inputs):
            ctx.register(f"input_{i + 1}", _load_plan(plan))
        reported = _user_code_result(ctx.execute(sql_code), file_path)
    except BaseException as e:
        flowfile_logger.error(f"Error during SQL query: {str(e)}")
        record_task_failure(error_message, progress, e, limit=1024)
        if not isinstance(e, Exception):
            raise
        return
    # A dict, not a tuple: spawner.unpack_result reads a 2-tuple as (payload, row_count).
    queue.put(reported)
    with progress.get_lock():
        progress.value = 100


def calculate_schema_logic(
    df: pl.LazyFrame, optimize_memory: bool = True, flowfile_logger: Logger = None
) -> list[dict]:
    if flowfile_logger is None:
        raise ValueError("flowfile_logger is required")
    schema = df.collect_schema()
    schema_stats = [dict(column_name=k, pl_datatype=str(v), col_index=i) for i, (k, v) in enumerate(schema.items())]
    flowfile_logger.info("Starting to calculate the number of records")
    n_records = df.select(pl.len()).collect()[0, 0]
    if n_records < 10_000:
        flowfile_logger.info("Collecting the whole dataset")
        df = df.collect().lazy()
    if optimize_memory and n_records > 1_000_000:
        df = df.head(1_000_000)
    null_cols = [col for col, data_type in schema.items() if data_type is pl.Null]
    if not (n_records == 0 and df.width == 0):
        if null_cols:
            df = df.drop(null_cols)
        # Polars 2.1's streaming engine takes minutes on describe()'s wide plan; in-memory takes milliseconds.
        with pl.Config(engine_affinity="in-memory"):
            pl_stats = df.describe()
        n_unique_per_cols = list(df.select(pl.all().approx_n_unique()).collect().to_dicts()[0].values())
        stats_headers = pl_stats.drop_in_place("statistic").to_list()
        stats = {
            v["column_name"]: v
            for v in pl_stats.transpose(
                include_header=True, header_name="column_name", column_names=stats_headers
            ).to_dicts()
        }
        for _i, (col_stat, n_unique_values) in enumerate(zip(stats.values(), n_unique_per_cols, strict=False)):
            col_stat["n_unique"] = n_unique_values
            col_stat["examples"] = ", ".join({str(col_stat["min"]), str(col_stat["max"])})
            col_stat["null_count"] = int(float(col_stat["null_count"]))
            col_stat["count"] = int(float(col_stat["count"]))

        for schema_stat in schema_stats:
            deep_stat = stats.get(schema_stat["column_name"])
            if deep_stat:
                schema_stat.update(deep_stat)
        del df
    else:
        schema_stats = []
    return schema_stats


def calculate_schema(
    polars_serializable_object: bytes,
    progress: Value,
    error_message: Array,
    queue: Queue,
    flowfile_flow_id: int,
    flowfile_node_id: int | str,
    *args,
    **kwargs,
):
    polars_serializable_object_io = io.BytesIO(polars_serializable_object)
    flowfile_logger = get_worker_logger(flowfile_flow_id, flowfile_node_id)
    flowfile_logger.info("Starting schema calculation")
    try:
        lf = _load_plan(polars_serializable_object_io)
        schema_stats = calculate_schema_logic(lf, flowfile_logger=flowfile_logger)
        flowfile_logger.info("schema_stats", schema_stats)
        queue.put(schema_stats)
        flowfile_logger.info("Schema calculation completed successfully")
        with progress.get_lock():
            progress.value = 100
    except BaseException as e:
        flowfile_logger.error(f"Error during schema calculation: {e}")
        record_task_failure(error_message, progress, e, limit=256)
        if not isinstance(e, Exception):
            raise


def calculate_number_of_records(
    polars_serializable_object: bytes,
    progress: Value,
    error_message: Array,
    queue: Queue,
    flowfile_flow_id: int,
    *args,
    **kwargs,
):
    flowfile_logger = get_worker_logger(flowfile_flow_id, -1)
    flowfile_logger.info("Starting number of records calculation")
    polars_serializable_object_io = io.BytesIO(polars_serializable_object)
    try:
        lf = _load_plan(polars_serializable_object_io)
        _log_plan(flowfile_logger, lf.select(pl.len()), "counting the rows")
        n_records = lf.select(pl.len()).collect()[0, 0]
        queue.put(n_records)
        flowfile_logger.debug("Number of records calculation completed successfully")
        flowfile_logger.debug(f"n_records {n_records}")
        with progress.get_lock():
            progress.value = 100
    except BaseException as e:
        flowfile_logger.error(f"Error during record count calculation: {e}")
        record_task_failure(error_message, progress, e, limit=256)
        if not isinstance(e, Exception):
            raise
        return b"error"


def execute_write_method(
    write_method: Callable,
    path: str,
    data_type: str = None,
    sheet_name: str = None,
    delimiter: str = None,
    write_mode: str = "create",
    compression: str = None,
    flowfile_logger: Logger = None,
):
    flowfile_logger.info("executing write method")
    if data_type == "csv":
        logger.info("Writing as csv file")
        if write_mode == "append":
            with open(path, "ab") as f:
                write_method(f, separator=delimiter, quote_style="always")
        else:
            write_method(path, separator=delimiter, quote_style="always")
    elif data_type == "parquet":
        logger.info("Writing as parquet file")
        write_method(path, compression=compression) if compression else write_method(path)
    elif data_type == "ndjson":
        logger.info("Writing as ndjson file")
        # check_extension=False: compressed ndjson otherwise requires a .gz/.zst suffix.
        write_method(path, compression=compression, check_extension=False) if compression else write_method(path)
    elif data_type in ("ipc", "avro"):
        logger.info(f"Writing as {data_type} file")
        write_method(path, compression=compression) if compression else write_method(path)


def write_to_database(
    polars_serializable_object: bytes,
    progress: Value,
    error_message: Array,
    queue: Queue,
    file_path: str,
    database_write_settings: DatabaseWriteSettings,
    flowfile_flow_id: int = -1,
    flowfile_node_id: int | str = -1,
):
    """
    Writes a Polars DataFrame to a SQL database.
    """
    from flowfile_worker.external_sources.sql_source.main import write_df_to_database

    flowfile_logger = get_worker_logger(flowfile_flow_id, flowfile_node_id)
    flowfile_logger.info(f"Starting write operation to: {database_write_settings.table_name}")
    df = pl.LazyFrame.deserialize(io.BytesIO(polars_serializable_object)).collect()
    flowfile_logger.info(f"Starting to write {len(df)} records")
    try:
        write_df_to_database(df, database_write_settings)
        flowfile_logger.info("Write operation completed successfully")
        with progress.get_lock():
            progress.value = 100
    except BaseException as e:
        flowfile_logger.error(f"Error during write operation: {str(e)}")
        record_task_failure(error_message, progress, e, limit=1024)
        if not isinstance(e, Exception):
            raise


def write_to_cloud_storage(
    polars_serializable_object: bytes,
    progress: Value,
    error_message: Array,
    queue: Queue,
    file_path: str,
    cloud_write_settings: CloudStorageWriteSettings,
    flowfile_flow_id: int = -1,
    flowfile_node_id: int | str = -1,
) -> None:
    """
    Writes a Polars DataFrame to cloud storage using the provided settings.
    Args:
        polars_serializable_object ():  # Serialized Polars DataFrame object
        progress (): Multiprocessing Value to track progress
        error_message (): Array to store error messages
        queue (): Queue to send results back
        file_path (): Path to the file where the DataFrame will be written
        cloud_write_settings (): CloudStorageWriteSettings object containing write settings and connection details
        flowfile_flow_id (): Flowfile flow ID for logging
        flowfile_node_id (): Flowfile node ID for logging

    Returns:
        None
    """
    from flowfile_worker.external_sources.s3_source.main import write_df_to_cloud

    flowfile_logger = get_worker_logger(flowfile_flow_id, flowfile_node_id)
    flowfile_logger.info(f"Starting write operation to: {cloud_write_settings.write_settings.resource_path}")
    df = pl.LazyFrame.deserialize(io.BytesIO(polars_serializable_object))
    flowfile_logger.info(f"Starting to sync the data to cloud, execution plan: \n" f"{df.explain(format='plain')}")
    try:
        write_df_to_cloud(df, cloud_write_settings, flowfile_logger)
        flowfile_logger.info("Write operation completed successfully")
        with progress.get_lock():
            progress.value = 100
    except BaseException as e:
        flowfile_logger.error(f"Error during write operation: {str(e)}")
        record_task_failure(error_message, progress, e, limit=1024)
        if not isinstance(e, Exception):
            raise


def write_to_sharepoint(polars_serializable_object, progress, error_message, queue, file_path, settings,
                        flowfile_flow_id=-1, flowfile_node_id=-1):
    from flowfile_worker.external_sources.sharepoint_writer import write_saved_file

    try:
        write_saved_file(_load_plan(polars_serializable_object), settings)
        with progress.get_lock():
            progress.value = 100
    except BaseException as e:
        get_worker_logger(flowfile_flow_id, flowfile_node_id).error(f"Error during SharePoint write operation: {e}")
        record_task_failure(error_message, progress, e, limit=1024)
        if not isinstance(e, Exception):
            raise


def write_iceberg(
    polars_serializable_object: bytes,
    progress: Value,
    error_message: Array,
    queue: Queue,
    file_path: str,
    table: dict,
    mode: str,
    flowfile_flow_id: int = -1,
    flowfile_node_id: int | str = -1,
) -> None:
    """Append the plan's rows to an Iceberg table or replace them, with the keys its catalog hands this child.

    ``table`` is an ``IcebergTableRef``'s fields: the catalog's address and warehouse, the table's name and at most
    the ``$ffsec$`` ciphertext of a token, decrypted here.
    """
    from shared.iceberg_utils import IcebergTableRef, write_iceberg_table

    flowfile_logger = get_worker_logger(flowfile_flow_id, flowfile_node_id)
    try:
        ref = IcebergTableRef(**table)
        write_iceberg_table(
            ref, _load_plan(polars_serializable_object), mode, flow_id=flowfile_flow_id, node_id=flowfile_node_id
        )
        flowfile_logger.info(f"Wrote {ref.table} ({mode})")
        with progress.get_lock():
            progress.value = 100
    except BaseException as e:
        flowfile_logger.error(f"Error during the Iceberg write: {str(e)}")
        record_task_failure(error_message, progress, e, limit=1024)
        if not isinstance(e, Exception):
            raise


def write_output(
    polars_serializable_object: bytes,
    progress: Value,
    error_message: Array,
    queue: Queue,
    file_path: str,
    data_type: str,
    path: str,
    write_mode: str,
    sheet_name: str = None,
    delimiter: str = None,
    compression: str = None,
    flowfile_flow_id: int = -1,
    flowfile_node_id: int | str = -1,
):
    flowfile_logger = get_worker_logger(flowfile_flow_id, flowfile_node_id)
    flowfile_logger.info(f"Starting write operation to: {path}")
    try:
        df = pl.LazyFrame.deserialize(io.BytesIO(polars_serializable_object))
        if isinstance(df, pl.LazyFrame):
            flowfile_logger.info(f'Execution plan explanation:\n{df.explain(format="plain")}')
        flowfile_logger.info("Successfully deserialized dataframe")
        if data_type == "excel":
            from shared.excel_writer import write_excel_output

            frame = df.collect() if isinstance(df, pl.LazyFrame) else df
            write_excel_output(frame, path=path, sheet_name=sheet_name, write_mode=write_mode)
            flowfile_logger.info(f"Number of records written: {frame.height}")
            with progress.get_lock():
                progress.value = 100
            return
        sink_method_str = "sink_" + data_type
        write_method_str = "write_" + data_type
        has_sink_method = hasattr(df, sink_method_str)
        write_method = None
        if os.path.exists(path) and write_mode == "create":
            raise Exception("File already exists")
        if has_sink_method and write_method != "append":
            flowfile_logger.info(f"Using sink method: {sink_method_str}")
            write_method = getattr(df, "sink_" + data_type)
        elif not has_sink_method:
            if isinstance(df, pl.LazyFrame):
                df = df.collect()
            write_method = getattr(df, write_method_str)
        if write_method is not None:
            execute_write_method(
                write_method,
                path=path,
                data_type=data_type,
                sheet_name=sheet_name,
                delimiter=delimiter,
                write_mode=write_mode,
                compression=compression,
                flowfile_logger=flowfile_logger,
            )
            if data_type == "parquet":
                # A kernel container reads the file next; "rb+" because os.fsync needs a writable fd on Windows
                with open(path, "rb+") as f:
                    os.fsync(f.fileno())
            number_of_records_written = (
                df.select(pl.len()).collect()[0, 0] if isinstance(df, pl.LazyFrame) else df.height
            )
            flowfile_logger.info(f"Number of records written: {number_of_records_written}")
        else:
            raise Exception("Write method not found")
        with progress.get_lock():
            progress.value = 100
    except BaseException as e:
        flowfile_logger.error(f"Error during write operation: {e}")
        record_task_failure(error_message, progress, e, limit=1024)
        if not isinstance(e, Exception):
            raise


def write_parquet(
    polars_serializable_object: bytes,
    progress: Value,
    error_message: Array,
    queue: Queue,
    file_path: str,
    output_path: str,
    flowfile_flow_id: int = -1,
    flowfile_node_id: int | str = -1,
):
    """Collect a serialized LazyFrame and write it to a parquet file.

    This offloads the collect() from core to the worker process, producing
    a Polars-version-independent parquet file at *output_path*.
    """
    flowfile_logger = get_worker_logger(flowfile_flow_id, flowfile_node_id)
    flowfile_logger.info(f"Starting write_parquet operation to: {output_path}")
    try:
        lf = pl.LazyFrame.deserialize(io.BytesIO(polars_serializable_object))
        df = lf.collect()
        os.makedirs(os.path.dirname(output_path), exist_ok=True)
        df.write_parquet(output_path)
        # fsync so another process reads the whole file; "rb+" since Windows can't fsync a read-only fd.
        with open(output_path, "rb+") as f:
            os.fsync(f.fileno())
        flowfile_logger.info(f"write_parquet completed: {len(df)} records written to {output_path}")
        with progress.get_lock():
            progress.value = 100
    except BaseException as e:
        flowfile_logger.error(f"Error during write_parquet operation: {str(e)}")
        record_task_failure(error_message, progress, e, limit=1024)
        if not isinstance(e, Exception):
            raise


def write_delta(
    polars_serializable_object: bytes,
    progress: Value,
    error_message: Array,
    queue: Queue,
    file_path: str,
    output_path: str | None = None,
    mode: str = "overwrite",
    partition_by: list[str] | None = None,
    storage_payload: models.DeltaStoragePayload | None = None,
    enable_cdf: bool = False,
    table_name: str | None = None,
    table_id: int | None = None,
    flowfile_flow_id: int = -1,
    flowfile_node_id: int | str = -1,
):
    """Collect a serialized LazyFrame and write it to a Delta table directory.

    This offloads the collect() from core to the worker process, producing
    a Delta table at *output_path*.  Metadata (schema, row_count, size_bytes)
    is returned via the queue so the core never needs to read the table.

    *storage_payload* routes the write to object storage (``None`` ⇒ local); *output_path* is
    the fully-resolved destination (local path or ``s3://`` URI). *enable_cdf* is forwarded to the
    shared writer, which turns the change data feed on for a table this write creates. A catalog
    table named by identity comes as *table_name* and *table_id* instead of *output_path*
    (``_delta_target``), and the reported ``table_path`` is where it was written.
    """
    flowfile_logger = get_worker_logger(flowfile_flow_id, flowfile_node_id)
    try:
        from flowfile_worker import models
        from shared.delta_utils import write_delta as _write_delta

        output_path = _delta_target(output_path, table_name, storage_payload)
        catalog_table = f" (catalog table {table_id})" if table_id is not None else ""
        flowfile_logger.info(f"Starting write_delta operation to: {output_path}{catalog_table}")
        storage_options = _resolve_storage_options(storage_payload)
        lf = pl.LazyFrame.deserialize(io.BytesIO(polars_serializable_object))
        _log_plan(flowfile_logger, lf, "collecting every row to write the Delta table")
        df = lf.collect()
        wrote = _write_delta(
            df,
            output_path,
            mode=mode,
            partition_by=partition_by,
            storage_options=storage_options,
            enable_cdf=enable_cdf,
        )

        if not wrote:
            queue.put(models.DeltaSkipReport(skipped=True).model_dump(exclude_unset=True))
            flowfile_logger.info(f"write_delta skipped (no-op) for {output_path}")
            with progress.get_lock():
                progress.value = 100
            return

        size_bytes = _get_delta_size_bytes(output_path, storage_options=storage_options)
        schema = [{"name": col, "dtype": str(df[col].dtype)} for col in df.columns]
        row_count = df.height
        if mode == "append":
            from deltalake import DeltaTable

            from shared.delta_utils import delta_row_count

            result_df = pl.scan_delta(output_path, storage_options=storage_options)
            result_schema = result_df.collect_schema()
            schema = [{"name": n, "dtype": str(d)} for n, d in result_schema.items()]
            row_count = delta_row_count(DeltaTable(output_path, storage_options=storage_options), storage_options)

        queue.put(
            models.DeltaWriteReport(
                table_path=output_path,
                column_schema=schema,
                row_count=row_count,
                column_count=len(schema),
                size_bytes=size_bytes,
            ).model_dump(by_alias=True)
        )
        flowfile_logger.info(f"write_delta completed: {df.height} records written to {output_path}")
        with progress.get_lock():
            progress.value = 100
    except BaseException as e:
        flowfile_logger.error(f"Error during write_delta operation: {str(e)}")
        record_task_failure(error_message, progress, e, limit=1024)
        if not isinstance(e, Exception):
            raise


def merge_delta(
    polars_serializable_object: bytes,
    progress: Value,
    error_message: Array,
    queue: Queue,
    file_path: str,
    output_path: str | None = None,
    merge_mode: str = "upsert",
    merge_keys: list[str] | None = None,
    partition_by: list[str] | None = None,
    storage_payload: models.DeltaStoragePayload | None = None,
    enable_cdf: bool = False,
    table_name: str | None = None,
    table_id: int | None = None,
    flowfile_flow_id: int = -1,
    flowfile_node_id: int | str = -1,
):
    """Collect a serialized LazyFrame and merge it into a Delta table.

    Supports three merge modes:
    - upsert: update matched rows + insert unmatched
    - update: update only matched rows (no inserts)
    - delete: remove matched rows from target

    *storage_payload* routes the merge to object storage (``None`` ⇒ local-filesystem table).
    *enable_cdf* is forwarded to the shared merger, which turns the change data feed on for a
    table this merge creates. A catalog table named by identity comes as *table_name* and
    *table_id* instead of *output_path* (``_delta_target``).
    """
    flowfile_logger = get_worker_logger(flowfile_flow_id, flowfile_node_id)
    try:
        from deltalake import DeltaTable

        from flowfile_worker import models
        from shared.delta_utils import delta_row_count, merge_into_delta

        output_path = _delta_target(output_path, table_name, storage_payload)
        catalog_table = f" (catalog table {table_id})" if table_id is not None else ""
        flowfile_logger.info(f"Starting merge_delta ({merge_mode}) to: {output_path}{catalog_table}")
        storage_options = _resolve_storage_options(storage_payload)
        lf = pl.LazyFrame.deserialize(io.BytesIO(polars_serializable_object))
        _log_plan(flowfile_logger, lf, "collecting every row to write the Delta table")
        df = lf.collect()
        wrote = merge_into_delta(
            df,
            output_path,
            merge_mode=merge_mode,
            merge_keys=merge_keys,
            partition_by=partition_by,
            storage_options=storage_options,
            enable_cdf=enable_cdf,
        )

        if not wrote:
            queue.put(models.DeltaSkipReport(skipped=True).model_dump(exclude_unset=True))
            flowfile_logger.info(f"merge_delta skipped (no-op) for {output_path}")
            with progress.get_lock():
                progress.value = 100
            return

        result_df = pl.scan_delta(output_path, storage_options=storage_options)
        result_schema = result_df.collect_schema()
        schema = [{"name": n, "dtype": str(d)} for n, d in result_schema.items()]
        row_count = delta_row_count(DeltaTable(output_path, storage_options=storage_options), storage_options)
        size_bytes = _get_delta_size_bytes(output_path, storage_options=storage_options)

        queue.put(
            models.DeltaWriteReport(
                table_path=output_path,
                column_schema=schema,
                row_count=row_count,
                column_count=len(schema),
                size_bytes=size_bytes,
            ).model_dump(by_alias=True)
        )
        flowfile_logger.info(f"merge_delta ({merge_mode}) completed: {row_count} rows in {output_path}")
        with progress.get_lock():
            progress.value = 100
    except BaseException as e:
        flowfile_logger.error(f"Error during merge_delta operation: {str(e)}")
        record_task_failure(error_message, progress, e, limit=1024)
        if not isinstance(e, Exception):
            raise


def scd2_delta(
    polars_serializable_object: bytes,
    progress: Value,
    error_message: Array,
    queue: Queue,
    file_path: str,
    output_path: str | None = None,
    run_timestamp: str = "",
    business_keys: list[str] | None = None,
    compare_columns: list[str] | None = None,
    surrogate_key_column: str = "sk",
    valid_from_column: str = "valid_from",
    valid_to_column: str = "valid_to",
    is_current_column: str = "is_current",
    full_snapshot: bool = False,
    partition_by: list[str] | None = None,
    partition_on_current: bool = True,
    storage_payload: models.DeltaStoragePayload | None = None,
    table_name: str | None = None,
    table_id: int | None = None,
    flowfile_flow_id: int = -1,
    flowfile_node_id: int | str = -1,
):
    """Collect a serialized LazyFrame and apply a slowly-changing-dimension type 2 write.

    A missing target is an initial load; an existing SCD2 target has changed rows end-dated and
    re-inserted as new versions in a single atomic merge. *run_timestamp* is the one processing
    instant generated by core and shared by every row of this write — the surrogate key is derived
    from it, so it is never re-read here. Nothing to do ⇒ the skip protocol (``{"skipped": True}``),
    which keeps an unchanged re-run from bumping the catalog record.

    *storage_payload* routes the write to object storage (``None`` ⇒ local-filesystem table). A
    catalog table named by identity comes as *table_name* and *table_id* instead of *output_path*
    (``_delta_target``).
    """
    flowfile_logger = get_worker_logger(flowfile_flow_id, flowfile_node_id)
    try:
        from flowfile_worker import models
        from shared.delta_utils import scd2_into_delta

        output_path = _delta_target(output_path, table_name, storage_payload)
        catalog_table = f" (catalog table {table_id})" if table_id is not None else ""
        flowfile_logger.info(f"Starting scd2_delta to: {output_path}{catalog_table}")
        storage_options = _resolve_storage_options(storage_payload)
        lf = pl.LazyFrame.deserialize(io.BytesIO(polars_serializable_object))
        _log_plan(flowfile_logger, lf, "collecting every row to write the Delta table")
        df = lf.collect()
        result = scd2_into_delta(
            df,
            output_path,
            business_keys=business_keys or [],
            valid_from_iso=run_timestamp,
            compare_columns=compare_columns or [],
            full_snapshot=full_snapshot,
            surrogate_key_column=surrogate_key_column,
            valid_from_column=valid_from_column,
            valid_to_column=valid_to_column,
            is_current_column=is_current_column,
            partition_by=partition_by,
            partition_on_current=partition_on_current,
            storage_options=storage_options,
        )

        if result.skipped:
            # The version rides along even on a skip: core reads the unchanged table back at it.
            queue.put(models.DeltaSkipReport(skipped=True, version=result.version).model_dump(exclude_unset=True))
            flowfile_logger.info(f"scd2_delta skipped (nothing changed) for {output_path}")
            with progress.get_lock():
                progress.value = 100
            return

        # The post-write row count is the whole history, not the input height.
        result_df = pl.scan_delta(output_path, storage_options=storage_options)
        result_schema = result_df.collect_schema()
        schema = [{"name": n, "dtype": str(d)} for n, d in result_schema.items()]
        size_bytes = _get_delta_size_bytes(output_path, storage_options=storage_options)

        queue.put(
            models.Scd2WriteReport(
                table_path=output_path,
                column_schema=schema,
                row_count=result.rows_total,
                column_count=len(schema),
                size_bytes=size_bytes,
                version=result.version,
                scd2_metrics=models.Scd2Metrics(
                    rows_inserted=result.rows_inserted,
                    rows_closed=result.rows_closed,
                    rows_total=result.rows_total,
                    rows_current=result.rows_current,
                    created=result.created,
                ),
            ).model_dump(by_alias=True)
        )
        flowfile_logger.info(
            f"scd2_delta completed: +{result.rows_inserted} inserted, {result.rows_closed} closed "
            f"({result.rows_current} current of {result.rows_total} total rows) in {output_path}"
        )
        with progress.get_lock():
            progress.value = 100
    except BaseException as e:
        flowfile_logger.error(f"Error during scd2_delta operation: {str(e)}")
        record_task_failure(error_message, progress, e, limit=1024)
        if not isinstance(e, Exception):
            raise


def materialize_catalog_table_task(
    source_file_path: str,
    dest_path: str,
    progress: Value,
    error_message: Array,
    queue: Queue,
    storage_options: dict | None = None,
):
    """Subprocess task: reads a source file and materializes it as a Delta table, returning metadata via queue.

    *dest_path* is the fully-resolved destination (local path or ``s3://`` URI); *storage_options*
    is set for the object-storage case.
    """
    try:
        from shared.delta_utils import write_delta as _write_delta

        ext = os.path.splitext(source_file_path)[1].lower()
        if ext in (".csv", ".txt", ".tsv"):
            df = pl.scan_csv(source_file_path, infer_schema_length=10000, encoding="utf8-lossy")
        elif ext == ".parquet":
            df = pl.read_parquet(source_file_path)
        elif ext in (".xlsx", ".xls"):
            df = pl.read_excel(source_file_path)
        else:
            raise ValueError(f"Unsupported file type: {ext}")

        if isinstance(df, pl.LazyFrame):
            df = df.collect()

        _write_delta(df, dest_path, mode="overwrite", storage_options=storage_options)

        size_bytes = _get_delta_size_bytes(dest_path, storage_options=storage_options)
        schema = [{"name": col, "dtype": str(df[col].dtype)} for col in df.columns]

        queue.put(
            {
                "table_path": dest_path,
                "schema": schema,
                "row_count": df.height,
                "column_count": len(df.columns),
                "size_bytes": size_bytes,
            }
        )
        with progress.get_lock():
            progress.value = 100
    except BaseException as e:
        record_task_failure(error_message, progress, e, limit=1024)
        if not isinstance(e, Exception):
            raise


def optimize_catalog_table_task(
    table_path: str,
    z_order_columns: list[str] | None,
    progress: Value,
    error_message: Array,
    queue: Queue,
    storage_options: dict | None = None,
):
    """Subprocess task: compact (and optionally Z-order) a Delta catalog table.

    *table_path* is the already-validated table directory or object-storage URI (resolved by the
    route in the parent process); *storage_options* is set for the object-storage case.
    """
    try:
        from shared.delta_utils import optimize_delta

        metrics = optimize_delta(table_path, z_order_columns=z_order_columns or None, storage_options=storage_options)
        size_bytes = _get_delta_size_bytes(table_path, storage_options=storage_options)
        queue.put({"metrics": metrics, "size_bytes": size_bytes})
        with progress.get_lock():
            progress.value = 100
    except BaseException as e:
        record_task_failure(error_message, progress, e, limit=1024)
        if not isinstance(e, Exception):
            raise


def vacuum_catalog_table_task(
    table_path: str,
    retention_hours: int,
    dry_run: bool,
    progress: Value,
    error_message: Array,
    queue: Queue,
    storage_options: dict | None = None,
):
    """Subprocess task: vacuum tombstoned files from a Delta catalog table.

    *table_path* is the absolute, already-validated table directory or object-storage
    URI; *storage_options* is set for the object-storage case.
    """
    try:
        from shared.delta_utils import vacuum_delta

        files = vacuum_delta(
            table_path, retention_hours=retention_hours, dry_run=dry_run, storage_options=storage_options
        )
        queue.put(
            {
                "files_removed": list(files),
                "file_count": len(files),
                "size_bytes": _get_delta_size_bytes(table_path, storage_options=storage_options),
            }
        )
        with progress.get_lock():
            progress.value = 100
    except BaseException as e:
        record_task_failure(error_message, progress, e, limit=1024)
        if not isinstance(e, Exception):
            raise


def apply_catalog_table_edits_task(
    table_path: str,
    key_columns: list[str],
    expected_version: int | None,
    upsert_columns: list[str] | None,
    upsert_rows: list[list] | None,
    new_columns: list[dict] | None,
    delete_keys: list[list] | None,
    commit_metadata: dict[str, str] | None,
    progress: Value,
    error_message: Array,
    queue: Queue,
    storage_options: dict | None = None,
):
    """Subprocess task: apply keyed row edits from the catalog edit surface.

    Typed failures are encoded as ``STALE_WRITE:<expected>:<current>`` /
    ``EDIT_INVALID:<message>`` in the shared error buffer so the parent route can
    map them to 409 / 422 instead of a generic 500.
    """
    try:
        from shared.delta_utils import DeltaEditError, DeltaEditStaleError, apply_delta_edits

        try:
            result = apply_delta_edits(
                table_path,
                key_columns=key_columns,
                upsert_columns=upsert_columns,
                upsert_rows=upsert_rows,
                new_columns=new_columns,
                delete_keys=delete_keys,
                expected_version=expected_version,
                storage_options=storage_options,
                commit_metadata=commit_metadata,
            )
        except DeltaEditStaleError as e:
            raise ValueError(f"STALE_WRITE:{e.expected}:{e.current}") from e
        except DeltaEditError as e:
            raise ValueError(f"EDIT_INVALID:{e}") from e
        queue.put(result)
        with progress.get_lock():
            progress.value = 100
    except BaseException as e:
        # The route parses these sentinels by prefix, so no class name is stamped here.
        record_task_failure_text(error_message, progress, str(e), limit=1024)
        if not isinstance(e, Exception):
            raise


def add_catalog_key_column_task(
    table_path: str,
    column_name: str,
    expected_version: int | None,
    progress: Value,
    error_message: Array,
    queue: Queue,
    storage_options: dict | None = None,
):
    """Subprocess task: rewrite a Delta catalog table with a sequential row-id column."""
    try:
        from shared.delta_utils import DeltaEditError, DeltaEditStaleError, add_delta_row_id_column

        try:
            result = add_delta_row_id_column(
                table_path,
                column_name=column_name,
                expected_version=expected_version,
                storage_options=storage_options,
            )
        except DeltaEditStaleError as e:
            raise ValueError(f"STALE_WRITE:{e.expected}:{e.current}") from e
        except DeltaEditError as e:
            raise ValueError(f"EDIT_INVALID:{e}") from e
        queue.put(result)
        with progress.get_lock():
            progress.value = 100
    except BaseException as e:
        # The route parses these sentinels by prefix, so no class name is stamped here.
        record_task_failure_text(error_message, progress, str(e), limit=1024)
        if not isinstance(e, Exception):
            raise


def restore_catalog_version_task(
    table_path: str,
    version: int,
    expected_version: int | None,
    commit_metadata: dict[str, str] | None,
    progress: Value,
    error_message: Array,
    queue: Queue,
    storage_options: dict | None = None,
):
    """Subprocess task: restore a Delta catalog table to an earlier version."""
    try:
        from shared.delta_utils import DeltaEditError, DeltaEditStaleError, restore_delta_version

        try:
            result = restore_delta_version(
                table_path,
                version,
                expected_version=expected_version,
                storage_options=storage_options,
                commit_metadata=commit_metadata,
            )
        except DeltaEditStaleError as e:
            raise ValueError(f"STALE_WRITE:{e.expected}:{e.current}") from e
        except DeltaEditError as e:
            raise ValueError(f"EDIT_INVALID:{e}") from e
        queue.put(result)
        with progress.get_lock():
            progress.value = 100
    except BaseException as e:
        # The route parses these sentinels by prefix, so no class name is stamped here.
        record_task_failure_text(error_message, progress, str(e), limit=1024)
        if not isinstance(e, Exception):
            raise


def execute_sql_query(
    query: str,
    tables: dict[str, str],
    max_rows: int = 10_000,
    virtual_refs: dict[str, str] | None = None,
    base_uri: str | None = None,
    storage_options: dict | None = None,
) -> dict:
    """Execute a SQL query against catalog tables using pl.SQLContext.

    *tables* is a mapping of logical table name -> directory name.  The
    directory name is resolved under the catalog tables directory using
    ``_validate_catalog_path`` (or, when *base_uri* is set, joined onto the
    object-storage root and scanned with *storage_options*).  Only tables
    actually referenced in the query plan are reported in *used_tables*.

    *virtual_refs* is an optional mapping of virtual table name -> bare IPC
    filename under the catalog_virtual_results directory; the worker scans
    each via ``pl.scan_ipc`` (always local).

    Returns a dict matching the SqlQueryResponse schema.
    """
    import re
    import time

    from flowfile_worker.catalog_reader import open_catalog_table, open_virtual_result
    from shared.delta_utils import make_json_safe
    from shared.sql_validation import validate_sql_query

    # Re-validate server-side: the worker must not trust the core caller.
    validate_sql_query(query)

    start = time.perf_counter()

    ctx = pl.SQLContext()
    registered_names: list[str] = []
    for name, dir_name in tables.items():
        ctx.register(name, open_catalog_table(dir_name, base_uri=base_uri, storage_options=storage_options))
        registered_names.append(name)

    if virtual_refs:
        for name, ipc_name in virtual_refs.items():
            ctx.register(name, open_virtual_result(ipc_name))
            registered_names.append(name)

    result_lf = ctx.execute(query)

    plan = result_lf.explain()
    used_tables = [name for name in registered_names if re.search(r"\b" + re.escape(name) + r"\b", plan)]

    schema = result_lf.collect_schema()
    columns = list(schema.keys())
    dtypes = [str(d) for d in schema.values()]

    total_df = result_lf.select(pl.len()).collect()
    total_rows = total_df.item()

    truncated = total_rows > max_rows
    df = result_lf.head(max_rows).collect()

    rows_data = df.to_dicts()
    rows = [[make_json_safe(row.get(c)) for c in columns] for row in rows_data]

    elapsed_ms = (time.perf_counter() - start) * 1000

    return {
        "columns": columns,
        "dtypes": dtypes,
        "rows": rows,
        "total_rows": total_rows,
        "truncated": truncated,
        "execution_time_ms": round(elapsed_ms, 1),
        "used_tables": used_tables,
    }


def read_table_metadata(table_name: str, base_uri: str | None = None, storage_options: dict | None = None) -> dict:
    """Read schema, row_count, column_count, size_bytes from a table.

    *table_name* is the bare directory name inside the catalog tables
    directory (no path separators allowed); when *base_uri* is set the table
    lives in object storage and is read with *storage_options*.

    Called by the worker endpoint so the core process never touches data files.
    """
    from flowfile_worker.catalog_reader import open_catalog_table

    lf = open_catalog_table(table_name, base_uri=base_uri, storage_options=storage_options)
    schema = lf.collect_schema()
    schema_list = [{"name": n, "dtype": str(d)} for n, d in schema.items()]
    row_count = lf.select(pl.len()).collect().item()
    if base_uri is not None:
        from shared.delta_utils import get_remote_delta_size_bytes, validate_catalog_uri

        size_bytes = get_remote_delta_size_bytes(validate_catalog_uri(table_name, base_uri), storage_options)
    else:
        size_bytes = _get_delta_size_bytes(_validate_catalog_path(table_name))
    return {
        "schema": schema_list,
        "row_count": row_count,
        "column_count": len(schema_list),
        "size_bytes": size_bytes,
    }


def get_delta_history(
    table_name: str,
    limit: int | None = None,
    base_uri: str | None = None,
    storage_options: dict | None = None,
) -> models.DeltaHistoryResponse:
    """Read version history from a Delta table using the deltalake library.

    *table_name* is the bare directory name inside the catalog tables directory,
    or a key under *base_uri* in object storage when set.
    """
    from deltalake import DeltaTable

    from flowfile_worker import models
    from shared.delta_utils import format_delta_timestamp

    target = _resolve_catalog_target(table_name, base_uri)
    dt = DeltaTable(target, storage_options=storage_options)
    history = dt.history(limit)
    current_version = dt.version()
    entries: list[models.DeltaVersionCommit] = []
    for h in history:
        entries.append(
            models.DeltaVersionCommit(
                version=h.get("version"),
                timestamp=format_delta_timestamp(h.get("timestamp")),
                operation=h.get("operation"),
                parameters=h.get("operationParameters"),
            )
        )
    return models.DeltaHistoryResponse(current_version=current_version, history=entries)


def _delta_preview_payload(
    dt: DeltaTable, n_rows: int, storage_options: dict | None = None
) -> tuple[list[str], list[str], list[list], int]:
    """Bounded head read of an open Delta table -> (columns, dtypes, rows, total_rows)."""
    from shared.delta_utils import make_json_safe
    from shared.delta_utils import read_delta_preview as _read_delta_preview

    pa_table, total_rows = _read_delta_preview(dt, n_rows, storage_options)
    columns = pa_table.column_names
    dtypes = [str(field.type) for field in pa_table.schema]
    row_list = [[make_json_safe(row.get(c)) for c in columns] for row in pa_table.to_pylist()]
    return columns, dtypes, row_list, total_rows


def read_delta_version_preview(
    table_name: str,
    version: int,
    n_rows: int = 100,
    base_uri: str | None = None,
    storage_options: dict | None = None,
) -> models.DeltaVersionPreviewResponse:
    """Read a preview of a Delta table at a specific version using a pinned Delta snapshot and Polars.

    *table_name* is the bare directory name inside the catalog tables directory,
    or a key under *base_uri* in object storage when set.
    """
    from deltalake import DeltaTable

    from flowfile_worker import models

    target = _resolve_catalog_target(table_name, base_uri)
    dt = DeltaTable(target, version=version, storage_options=storage_options)
    columns, dtypes, rows, total_rows = _delta_preview_payload(dt, n_rows, storage_options)
    return models.DeltaVersionPreviewResponse(
        version=version, columns=columns, dtypes=dtypes, rows=rows, total_rows=total_rows
    )


def read_delta_preview(
    table_name: str,
    n_rows: int = 100,
    base_uri: str | None = None,
    storage_options: dict | None = None,
) -> models.DeltaPreviewResponse:
    """Read a preview (latest version) of a Delta table using a pinned Delta snapshot and Polars.

    *table_name* is the bare directory name inside the catalog tables directory,
    or a key under *base_uri* in object storage when set.
    """
    from deltalake import DeltaTable

    from flowfile_worker import models

    target = _resolve_catalog_target(table_name, base_uri)
    dt = DeltaTable(target, storage_options=storage_options)
    columns, dtypes, rows, total_rows = _delta_preview_payload(dt, n_rows, storage_options)
    return models.DeltaPreviewResponse(columns=columns, dtypes=dtypes, rows=rows, total_rows=total_rows)


def generic_task(
    func: Callable,
    progress: Value,
    error_message: Array,
    queue: Queue,
    file_path: str,
    flowfile_flow_id: int,
    flowfile_node_id: int | str,
    *args,
    **kwargs,
):
    flowfile_logger = get_worker_logger(flowfile_flow_id, flowfile_node_id)
    flowfile_logger.info("Starting generic task")
    number_of_records: int | None = None
    if "logger" in inspect.signature(func).parameters:
        # Opt-in: lets a reader report what it did into the flow log the user sees.
        kwargs["logger"] = flowfile_logger
    try:
        result = func(*args, **kwargs)
        if result is None:
            # Function already wrote to file_path (e.g. Kafka spill_path)
            flowfile_logger.info("Function returned None — file already written")
        elif isinstance(result, pl.LazyFrame):
            df = result.collect()
            df.write_ipc(file_path)
            number_of_records = df.height
        elif isinstance(result, pl.DataFrame):
            result.write_ipc(file_path)
            number_of_records = result.height
        else:
            raise Exception("Returned object is not a DataFrame, LazyFrame, or None")
        flowfile_logger.info("Task completed successfully")
    except BaseException as e:
        flowfile_logger.error(f"Error during task execution: {str(e)}")
        record_task_failure(error_message, progress, e, limit=1024)
        if not isinstance(e, Exception):
            raise
        return

    lf = pl.scan_ipc(file_path)
    if number_of_records is None:
        # func wrote the file itself (no in-memory frame); count it from disk.
        number_of_records = lf.select(pl.len()).collect()[0, 0]
    flowfile_logger.info(f"Number of records processed: {number_of_records}")
    # Ride-along row count on element 1; element 0 stays byte-identical to the plan bytes.
    queue.put((lf.serialize(), number_of_records))
    with progress.get_lock():
        progress.value = 100


# ==================== Virtual flow-table resolution =========================


def _resolve_virtual_table_child(plan_bytes: bytes, target_path: str, queue: Queue) -> None:
    """Subprocess entry point: deserialise the plan, collect, atomic-write IPC.

    Streaming keeps the child from holding the whole frame at once, and lz4 keeps
    the snapshot near the source's size — write_ipc defaults to uncompressed, and
    dictionary-encoded Parquet strings expand many-fold when written out raw.
    """
    try:
        lf = pl.LazyFrame.deserialize(io.BytesIO(plan_bytes))
        df = lf.collect()
        target = Path(target_path)
        # Unique tmp per child: concurrent same-key rebuilds must not share one.
        tmp = target.with_name(f"{target.name}.{os.getpid()}.tmp")
        df.write_ipc(str(tmp), compression="lz4")
        os.replace(str(tmp), str(target))
        queue.put({"name": target.name, "mtime": target.stat().st_mtime, "row_count": int(df.height)})
    except Exception as exc:
        queue.put({"error": str(exc)[:1024]})


_SUPERSEDED_MIN_AGE_S = 3600


def _drop_superseded_results(target_dir: Path, table_id: int, keep: str) -> None:
    """Drop old snapshots of a table, sparing recent ones a concurrent request may still scan."""
    cutoff = time.time() - _SUPERSEDED_MIN_AGE_S
    for stale in target_dir.glob(f"fvt-{table_id}-*.arrow"):
        try:
            if stale.name != keep and stale.stat().st_mtime < cutoff:
                stale.unlink()
        except OSError:
            pass


def resolve_virtual_table(req: models.ResolveVirtualTableRequest) -> models.ResolveVirtualTableResponse:
    """Materialise a virtual flow table to disk.

    The default target is an idempotent cache keyed on (table_id, plan bytes,
    source_versions_hash): the plan bytes rotate the file when the producer's
    output plan changes (e.g. a manual-input edit), the versions hash when a
    fingerprinted Delta source changes. A NO_VERSIONS_HASH key and the
    kernel_shared target always rebuild: without a source-version fingerprint
    an exists() check could serve a stale snapshot. kernel_shared keeps its
    caller-provided name (same-name overwrite is its re-point contract).
    Superseded same-table snapshots are pruned for both targets (age-guarded
    so concurrent readers can finish).
    """
    from flowfile_worker import models
    from shared.delta_utils import NO_VERSIONS_HASH

    if req.target == "kernel_shared":
        target_dir = storage.shared_virtual_results_directory
        name_fp = req.source_versions_hash[:16]
    else:
        target_dir = storage.catalog_virtual_results_directory
        name_fp = hashlib.sha256(req.plan_bytes + req.source_versions_hash.encode()).hexdigest()[:16]
    target_dir.mkdir(parents=True, exist_ok=True)
    target = target_dir / f"fvt-{req.table_id}-{name_fp}.arrow"
    _drop_superseded_results(target_dir, req.table_id, keep=target.name)
    cacheable = req.target != "kernel_shared" and req.source_versions_hash != NO_VERSIONS_HASH
    if cacheable and target.exists():
        return models.ResolveVirtualTableResponse(
            ipc_path=target.name,
            mtime=target.stat().st_mtime,
            row_count=_row_count_ipc(target),
        )

    queue: Queue = mp_context.Queue(maxsize=1)
    p = mp_context.Process(
        target=_resolve_virtual_table_child,
        kwargs={"plan_bytes": req.plan_bytes, "target_path": str(target), "queue": queue},
    )
    p.start()
    p.join()
    try:
        if queue.empty():
            raise RuntimeError(f"resolve_virtual_table child exited without result (exitcode={p.exitcode})")
        result = queue.get_nowait()
        if "error" in result:
            raise RuntimeError(f"resolve_virtual_table child failed: {result['error']}")
        return models.ResolveVirtualTableResponse(
            ipc_path=result["name"],
            mtime=result["mtime"],
            row_count=result["row_count"],
        )
    finally:
        if p.is_alive():
            p.terminate()
            p.join()
