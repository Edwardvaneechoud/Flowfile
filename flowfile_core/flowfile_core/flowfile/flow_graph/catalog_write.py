"""Catalog writer execution: SCD2 shaping, Delta writes, table registration and the write handlers."""

import datetime
import json
import os
from collections.abc import Callable, Iterable
from pathlib import Path
from typing import TYPE_CHECKING, Any, NamedTuple
from uuid import uuid4

import polars as pl

from flowfile_core.catalog import CatalogService, table_sources
from flowfile_core.catalog.compute import reads_core_disk
from flowfile_core.catalog.delta_utils import (
    delete_table_storage,
    is_delta_table,
)
from flowfile_core.catalog.exceptions import TableExistsError
from flowfile_core.catalog.repository import SQLAlchemyCatalogRepository
from flowfile_core.catalog.semantic import host as semantic
from flowfile_core.catalog.services.external_catalogs import (
    ensure_table_row,
    forget_schema_tables,
    outside_write_target,
    refuse_outside_write,
    table_ref_for_run,
)
from flowfile_core.catalog.storage_backend import (
    CatalogStorageTarget,
    _catalog_table_dir_name,
    _is_cloud_uri,
    join_catalog_uri,
    resolve_for_namespace,
)
from flowfile_core.configs import logger
from flowfile_core.configs.flow_logger import NodeLogger
from flowfile_core.configs.settings import FLOWFILE_COMPUTE_PROTOCOL
from flowfile_core.database.connection import get_db_context
from flowfile_core.flowfile.execution import registry
from flowfile_core.flowfile.execution.context import current_context
from flowfile_core.flowfile.execution.payloads import (
    CatalogTableIdentity,
    DeltaMergePayload,
    DeltaScd2Payload,
    DeltaWritePayload,
    IcebergWritePayload,
    op_payload,
)
from flowfile_core.flowfile.execution.protocol import OperationKind
from flowfile_core.flowfile.flow_data_engine.flow_data_engine import (
    FlowDataEngine,
)
from flowfile_core.flowfile.flow_graph.catalog_resolution import (
    _authorize_catalog_write,
    _effective_namespace_id,
    unresolved_schema_refusal,
)
from flowfile_core.flowfile.flow_graph.history import placement_check
from flowfile_core.flowfile.flow_node.multi_output import DEFAULT_OUTPUT_HANDLE
from flowfile_core.flowfile.graph_tree.graph_tree import render_flow
from flowfile_core.notebook.lookup import metadata_lookup
from flowfile_core.schemas import input_schema
from flowfile_core.schemas.catalog_schema import CatalogTableOut, TableWriteMetadata
from flowfile_core.schemas.cloud_storage_schemas import FullCloudStorageConnectionWorkerInterface
from flowfile_core.schemas.delta_write import MERGE_MODES
from shared.delta_utils import (
    enable_change_data_feed,
    get_delta_partition_columns,
    scd2_parse_iso_utc,
)
from shared.storage_config import storage

if TYPE_CHECKING:
    from flowfile_core.flowfile.flow_graph.graph import FlowGraph
    from flowfile_core.flowfile.flow_node.flow_node import FlowNode


def _scd2_row_filter(
    cfg: dict | None,
    view: str | None,
    as_of: str | None,
    *,
    node_logger: NodeLogger,
) -> pl.Expr | None:
    """Build the lazy row filter for an SCD2 history view, or ``None`` for an unfiltered scan.

    Column names come from *cfg* — the catalog table's own persisted SCD2 record — never from the
    reader node's settings. Per the product decision, ``None``/``"all"`` mean no implicit filter
    (every version, the reader default); ``"active"`` filters to current rows; ``"active_at"``
    applies a half-open validity interval. A view requested against a table with no SCD2 record is
    ignored with a warning rather than raised: retargeting a reader to a plain table, or predicting
    its schema, must never fail the flow.
    """
    if cfg is None:
        if view is not None:
            node_logger.warning(f"Ignoring scd2_view={view!r}: the target catalog table is not an SCD2 table")
        return None
    if view in (None, "all"):
        return None
    valid_from = cfg["valid_from_column"]
    valid_to = cfg["valid_to_column"]
    if view == "active":
        return pl.col(valid_to).is_null()
    # Half-open [valid_from, valid_to); "Z" normalized for 3.10's fromisoformat, naive instants are UTC.
    ts = pl.lit(datetime.datetime.fromisoformat(as_of.replace("Z", "+00:00"))).cast(pl.Datetime("us", time_zone="UTC"))
    return (pl.col(valid_from) <= ts) & (pl.col(valid_to).is_null() | (pl.col(valid_to) > ts))


_SCD2_SYSTEM_DTYPES = (pl.String, pl.Datetime("us", "UTC"), pl.Datetime("us", "UTC"), pl.Boolean)


def _scd2_system_column_dtypes(cfg) -> dict[str, pl.DataType]:
    """The four generated columns in canonical order, mapped to the dtypes ``_scd2_stamp`` writes.

    *cfg* is either a resolved SCD2 config dict or an ``Scd2Settings``, so the run-time output and
    the design-time schema callback derive the same names and dtypes from the same place.
    """
    if isinstance(cfg, dict):
        names = [cfg[f"{k}_column"] for k in ("surrogate_key", "valid_from", "valid_to", "is_current")]
    else:
        names = cfg.system_columns
    return dict(zip(names, _SCD2_SYSTEM_DTYPES, strict=True))


def _scd2_output_projection(output_dtypes: dict[str, pl.DataType], table_schema) -> list[pl.Expr]:
    """Project a table read onto the writer's declared output schema.

    A column the table does not carry becomes a typed NULL and a wider stored dtype is narrowed
    back to the input's, so the frame leaving the node matches the schema the canvas advertised
    before the run whatever the table's own history looks like.
    """
    exprs: list[pl.Expr] = []
    for name, dtype in output_dtypes.items():
        if name not in table_schema:
            exprs.append(pl.lit(None).cast(dtype).alias(name))
        elif table_schema[name] != dtype:
            exprs.append(pl.col(name).cast(dtype, strict=False))
        else:
            exprs.append(pl.col(name))
    return exprs


def _scd2_writer_output(
    df: FlowDataEngine,
    dest_path: str,
    scd2_config: dict,
    output_mode: str,
    version: int | None,
    run_timestamp: str,
    credential_kwargs: dict[str, Any],
) -> FlowDataEngine:
    """The frame an SCD2 catalog writer emits downstream, read back at the version it settled on.

    All three modes yield the input's columns in input order followed by the four generated
    columns, so the node's advertised schema holds whichever mode is selected. Pinning the read to
    *version* is what makes a concurrent writer unable to change what this run passes on. The plan
    stays lazy — core never materialises it. *credential_kwargs* are the scan's credentials
    (``CatalogStorageTarget.scan_kwargs`` for a cloud table, empty for a local one).
    """
    scan_kwargs = dict(credential_kwargs)
    if version is not None:
        scan_kwargs["version"] = version
    system_dtypes = _scd2_system_column_dtypes(scd2_config)
    input_dtypes = dict(df.polars_schema())
    output_dtypes = {**input_dtypes, **system_dtypes}
    is_current = scd2_config["is_current_column"]
    table = pl.scan_delta(str(dest_path), **scan_kwargs)

    if output_mode == "input":
        keys = list(scd2_config["business_keys"])
        current = (
            table.filter(pl.col(is_current))
            .select(keys + list(system_dtypes))
            # Cast keys back to the input's dtype (Int32 stored as Int64) or the join matches nothing.
            .with_columns(pl.col(k).cast(input_dtypes[k], strict=False) for k in keys)
        )
        joined = df.data_frame.join(current, on=keys, how="left", maintain_order="left")
        return FlowDataEngine(joined.select(list(output_dtypes)))

    if output_mode == "changed":
        ts = pl.lit(scd2_parse_iso_utc(run_timestamp)).cast(pl.Datetime("us", "UTC"))
        valid_from = scd2_config["valid_from_column"]
        valid_to = scd2_config["valid_to_column"]
        table = table.filter((pl.col(valid_from) == ts) | (pl.col(valid_to) == ts))
    else:
        table = table.filter(pl.col(is_current))
    return FlowDataEngine(table.select(_scd2_output_projection(output_dtypes, table.collect_schema())))


class CatalogDeltaWrite(NamedTuple):
    """What one catalog Delta write produced.

    *meta* is ``None`` when the write was skipped (the catalog no-op protocol). *scd2_version* is
    the Delta version an SCD2 write settled on — committed, or classified against on a skip — and
    is ``None`` for every other write mode.
    """

    meta: TableWriteMetadata | None
    scd2_version: int | None = None


_TABLE_WRITE_METADATA_KEYS = ("schema", "row_count", "column_count", "size_bytes")

# The steps that hand on exactly the rows they read; the engine carries a known count through these too.
_KEEPS_ROWS = frozenset({"sort", "select", "formula"})


def _catalog_delta_op(
    delta_mode: str,
    settings: input_schema.CatalogWriteSettings,
    *,
    plan: pl.LazyFrame,
    path: str | None,
    connection: FullCloudStorageConnectionWorkerInterface | None,
    scd2_config: dict | None,
    run_timestamp: str,
    flow_id: int,
    node_id: int | str,
    table: CatalogTableIdentity | None = None,
) -> tuple[OperationKind, DeltaWritePayload | DeltaMergePayload | DeltaScd2Payload]:
    """The operation a catalog Delta write in *delta_mode* runs, and its payload.

    ``"scd2"`` runs ``delta_scd2`` with the resolved *scd2_config* and the write's one *run_timestamp*, a merge mode
    ``delta_merge`` and any other mode ``delta_write``. Only the last two carry ``track_changes``, which the settings
    refuse with ``"scd2"``. *connection* is the catalog's owner-encrypted object-storage connection, ``None`` for a
    local table. When *table* names the table by identity, *path* is ``None``.
    """
    common: dict[str, Any] = {
        "plan": plan,
        "path": path,
        "table": table,
        "partition_by": settings.partition_by,
        "connection": connection,
        "flow_id": flow_id,
        "node_id": node_id,
    }
    if delta_mode == "scd2":
        return OperationKind.delta_scd2, DeltaScd2Payload(
            business_keys=scd2_config["business_keys"],
            compare_columns=scd2_config["compare_columns"],
            full_snapshot=scd2_config["full_snapshot"],
            surrogate_key_column=scd2_config["surrogate_key_column"],
            valid_from_column=scd2_config["valid_from_column"],
            valid_to_column=scd2_config["valid_to_column"],
            is_current_column=scd2_config["is_current_column"],
            run_timestamp=run_timestamp,
            # .get: persisted-shape configs never carry the creation-time knob.
            partition_on_current=scd2_config.get("partition_on_current", True),
            **common,
        )
    if delta_mode in MERGE_MODES:
        return OperationKind.delta_merge, DeltaMergePayload(
            merge_mode=delta_mode, merge_keys=settings.merge_keys, enable_cdf=settings.track_changes, **common
        )
    return OperationKind.delta_write, DeltaWritePayload(mode=delta_mode, enable_cdf=settings.track_changes, **common)


def _catalog_delta_written(report: dict[str, Any]) -> CatalogDeltaWrite:
    """What a catalog Delta write produced, from its operation's ``OpResult.metadata``.

    A ``skipped`` report yields no metadata (the table is not registered again) and the version an SCD2 write
    classified against. Otherwise the metadata keeps the four keys the catalog service takes, plus an SCD2 write's
    ``scd2_metrics``.
    """
    version = report.get("version")
    if report.get("skipped"):
        return CatalogDeltaWrite(None, version)
    meta: TableWriteMetadata = {key: report.get(key) for key in _TABLE_WRITE_METADATA_KEYS}
    if report.get("scd2_metrics"):
        meta["scd2_metrics"] = report["scd2_metrics"]
    return CatalogDeltaWrite(meta, version)


def _keep_rows_written(
    graph: "FlowGraph", writer: "FlowNode", delta_mode: str, meta: TableWriteMetadata | None
) -> None:
    """Keep what a write's report says about row counts for the run's report; nothing is counted for it.

    In a Performance run the plans before a write run once, inside it, so its report is the only count the run has; a
    Development run's results hold their own, so it keeps nothing. A write reads its input whole, so the step it reads
    handed on the rows it wrote, and a step in ``_KEEPS_ROWS`` handed on what it read. Any other step may have dropped
    rows, so what lies before it stays unknown. A merge or SCD2 write reports the table's whole size, which no step
    handed on, so it keeps nothing. Only the run's report reads these counts and no engine holds them, so a flow that
    never meets a hub runs and shows what it did.
    """
    rows = None if meta is None or delta_mode in MERGE_MODES or delta_mode == "scd2" else meta.get("row_count")
    if rows is None or graph.flow_settings.execution_mode != "Performance":
        return
    graph.known_rows_out[writer.node_id] = rows
    step = writer
    while step is writer or step.node_type in _KEEPS_ROWS:
        inputs = step.main_input
        if len(inputs) != 1 or step.input_edge_handle(inputs[0].node_id, "input-0") != DEFAULT_OUTPUT_HANDLE:
            return
        step = inputs[0]
        graph.known_rows_out[step.node_id] = rows


def _same_location(left: str, right: str) -> bool:
    """Whether two spellings of a table's location name the same place.

    Object-storage URIs compare without a trailing slash; local paths compare resolved, so a symlinked or relative
    spelling of a directory is that directory.
    """
    if _is_cloud_uri(left) or _is_cloud_uri(right):
        return left.rstrip("/") == right.rstrip("/")
    return Path(left).resolve() == Path(right).resolve()


def _catalog_table_identity(table_name: str, existing, dest_path: str, base_uri: str | None) -> CatalogTableIdentity:
    """The catalog table *table_name* stored at *dest_path*, by identity: its directory under the catalog's root.

    *base_uri* is the object-storage root, ``None`` for the catalog tables directory; *existing* is the table's
    record, ``None`` for a new table. A *dest_path* that is not that root joined with a directory name raises
    ``ValueError``, since a write by identity would put the table somewhere other than its record says. An existing
    table on local disk carries *dest_path* along, for a compute whose catalog directory is another one to refuse it.
    """
    dir_name = _catalog_table_dir_name(dest_path)
    root = base_uri if base_uri is not None else str(storage.catalog_tables_directory)
    if not _same_location(join_catalog_uri(root, dir_name), dest_path):
        raise ValueError(
            f"Catalog table '{table_name}' is stored at {dest_path}, which is not a table directory under its "
            f"catalog's storage root {root}; with FLOWFILE_COMPUTE_PROTOCOL on a catalog table is written by its "
            "identity, which cannot name that location."
        )
    return CatalogTableIdentity(
        table_id=existing.id if existing is not None else None,
        table_name=dir_name,
        base_uri=base_uri,
        stored_at=os.path.abspath(dest_path) if existing is not None and base_uri is None else None,
    )


_SCD2_DRIFT_FIELDS = (
    "business_keys",
    "surrogate_key_column",
    "valid_from_column",
    "valid_to_column",
    "is_current_column",
)


def _resolve_scd2_config(
    settings: input_schema.CatalogWriteSettings,
    df: FlowDataEngine,
    existing,
) -> dict:
    """Resolve the SCD2 config for this write and refuse a target it cannot maintain.

    ``compare_columns`` is resolved here — in core, from the node's *schema*, never its data — so
    core, the worker and the persisted catalog record can never disagree about what was compared.
    An existing target must already be SCD2-tracked with the same business key and generated column
    names: converting a plain table in place would fabricate history that was never recorded, and
    renaming a key or a generated column mid-stream would silently orphan every prior version.
    """
    cfg = settings.scd2 or input_schema.Scd2Settings()
    system = set(cfg.system_columns)
    keys = list(settings.merge_keys)
    frame_cols = [c.column_name for c in df.schema]
    compare = list(cfg.compare_columns) or [c for c in frame_cols if c not in set(keys) and c not in system]
    if not compare:
        raise ValueError(
            "SCD2 write has no columns to compare: every input column is a business key. "
            "Add at least one non-key column, or narrow the business key."
        )
    missing = [c for c in (*keys, *compare) if c not in frame_cols]
    if missing:
        raise ValueError(f"SCD2 write references columns absent from the input: {missing}")

    resolved = {
        "business_keys": keys,
        "surrogate_key_column": cfg.surrogate_key_column,
        "valid_from_column": cfg.valid_from_column,
        "valid_to_column": cfg.valid_to_column,
        "is_current_column": cfg.is_current_column,
        "compare_columns": compare,
        "full_snapshot": cfg.full_snapshot,
        # Creation-time only — threaded to the primitive, filtered out of the persisted record.
        "partition_on_current": cfg.partition_on_current,
    }
    if existing is None:
        return resolved

    raw = getattr(existing, "scd2_config", None)
    if not raw:
        raise ValueError(
            f"Catalog table '{existing.name}' already exists and is not an SCD2 table. "
            f"Flowfile will not convert it in place — write to a new table name, or delete the "
            f"existing table first."
        )
    try:
        prior = json.loads(raw)
    except (TypeError, ValueError) as exc:
        raise ValueError(
            f"Catalog table '{existing.name}' has an unreadable SCD2 configuration; "
            f"delete the table and recreate it with an SCD2 write."
        ) from exc
    drifted = {k: (prior.get(k), resolved[k]) for k in _SCD2_DRIFT_FIELDS if prior.get(k) != resolved[k]}
    if drifted:
        raise ValueError(
            f"SCD2 settings do not match the existing table '{existing.name}': {drifted}. "
            f"Changing the business key or a generated column name would corrupt the history."
        )
    return resolved


def _reject_non_scd2_write_to_scd2_table(settings: input_schema.CatalogWriteSettings, existing) -> None:
    """Refuse an incremental write onto an SCD2-tracked table.

    ``append``/``upsert``/``update``/``delete`` would leave rows in the table that carry no
    surrogate key and no validity window, so every history read would silently be wrong. A plain
    ``overwrite`` is allowed: it replaces the data wholesale and clears the SCD2 flag.
    """
    if settings.write_mode not in ("append", "upsert", "update", "delete"):
        return
    if existing is None or not getattr(existing, "scd2_config", None):
        return
    raise ValueError(
        f"Catalog table '{existing.name}' is SCD2-tracked: a '{settings.write_mode}' write would "
        f"break its history. Use the 'scd2' write mode, or overwrite the table to rebuild it as a "
        f"normal table."
    )


def _register_catalog_table(
    existing,
    dest_path: str | Path,
    settings: input_schema.CatalogWriteSettings,
    source_registration_id: int | None,
    user_id: int,
    meta_kwargs: TableWriteMetadata,
    storage_options: dict[str, str] | None = None,
    is_cloud: bool = False,
    scd2_config: dict | None = None,
) -> int:
    """Register or update the catalog table entry, cleaning up orphaned storage on failure for new tables; answers
    the table's id.

    For cloud targets *dest_path* is an object-storage URI; local-only probes are skipped
    and cloud orphans are not auto-cleaned.
    """
    if is_cloud:
        partition_columns = get_delta_partition_columns(dest_path, storage_options=storage_options)
    else:
        partition_columns = get_delta_partition_columns(dest_path) if is_delta_table(dest_path) else []
    if scd2_config is not None:
        # Creation-time knobs stay out of the persisted record; readers only need the shape.
        scd2_config = {k: v for k, v in scd2_config.items() if k != "partition_on_current"}
    try:
        with get_db_context() as db:
            repo = SQLAlchemyCatalogRepository(db)
            svc = CatalogService(repo)
            if existing is not None:
                written = svc.overwrite_table_data(
                    table_id=existing.id,
                    table_path=str(dest_path),
                    source_registration_id=source_registration_id,
                    description=settings.description,
                    storage_format="delta",
                    partition_columns=partition_columns,
                    scd2_config=scd2_config,
                    **meta_kwargs,
                )
            else:
                written = svc.register_table_from_data(
                    name=settings.table_name,
                    table_path=str(dest_path),
                    owner_id=user_id,
                    namespace_id=_effective_namespace_id(svc, settings),
                    description=settings.description,
                    source_registration_id=source_registration_id,
                    storage_format="delta",
                    partition_columns=partition_columns,
                    scd2_config=scd2_config,
                    **meta_kwargs,
                )
    except Exception:
        if existing is None and not is_cloud and Path(dest_path).exists():
            try:
                delete_table_storage(Path(dest_path))
            except OSError:
                logger.warning("Failed to clean up orphan table %s", dest_path, exc_info=True)
        raise
    semantic.on_table_written(written.qualified_name)

    old_path = getattr(existing, "file_path", None) if existing is not None else None
    if old_path and str(old_path) != str(dest_path) and not _is_cloud_uri(str(old_path)) and is_delta_table(old_path):
        # SCD2 rebuilt into a fresh directory; the superseded local dir is unreferenced (cloud objects stay).
        try:
            delete_table_storage(Path(old_path))
        except OSError:
            logger.warning("Failed to remove replaced table directory %s", old_path, exc_info=True)
    return written.id


def _ensure_catalog_cdc_enabled(
    table_name: str,
    namespace_id: int | None,
    dest_path: str,
    storage_options: dict[str, str] | None,
) -> None:
    """Mirror the Delta change-data-feed property onto the catalog row after a tracked write.

    A table this write created already carries the property (the writer passed ``enable_cdf``);
    an existing one gets it here, as its own commit. The recorded version is the cursor floor.
    Failures are logged, not raised: the data is already committed, and a failed enable surfaces
    as the reader's actionable "enable change tracking first" error.
    """
    try:
        with get_db_context() as db:
            repo = SQLAlchemyCatalogRepository(db)
            table = repo.get_table_by_name(table_name, namespace_id)
            if table is None or table.cdc_enabled:
                return
            enabled_version = enable_change_data_feed(dest_path, storage_options=storage_options)
            repo.set_cdc_enabled(table.id, enabled_version)
    except Exception:
        logger.warning("Could not enable change tracking on catalog table %s", table_name, exc_info=True)


_SELF_CONTAINED_SOURCE_TYPES = frozenset({"manual_input", "catalog_reader"})


def _branch_nodes(graph: "FlowGraph", writer_node: "FlowNode") -> list["FlowNode"]:
    """The writer and every node upstream of it, in graph order."""
    branch = {writer_node.node_id}
    stack = list(writer_node.all_inputs)
    while stack:
        node = stack.pop()
        if node.node_id not in branch:
            branch.add(node.node_id)
            stack.extend(node.all_inputs)
    return [node for node in graph.nodes if node.node_id in branch]


def _collect_source_table_versions(graph: "FlowGraph", writer_node: "FlowNode | None" = None) -> str | None:
    """Collect delta versions of upstream catalog tables used by this flow.

    For each catalog_reader node that reads a physical delta table, records
    the current delta version. For optimized virtual table sources, includes
    their transitive source_table_versions. With ``writer_node`` only its
    branch is considered, else the whole graph.

    Complete-or-nothing: returns None as soon as any source can't be
    fingerprinted (a file, cloud, database or other external source, SQL
    reader, missing record, virtual source without its own versions,
    cloud/non-delta path, probe failure). A partial fingerprint would let
    version checks pass while the unfingerprinted source changed, so the
    downstream cache and the worker's IPC cache would serve stale data. None
    degrades to always-rebuild, which is correct.

    A flow whose only sources are manual inputs returns "[]": their rows live
    in the flow file, which the producer fingerprint already covers.

    Returns a JSON string of SourceTableVersion entries ("[]" when none), or
    None when unfingerprintable.
    """
    from deltalake import DeltaTable as _DeltaTable

    from shared.delta_models import SourceTableVersion

    versions: list[SourceTableVersion] = []
    seen_table_ids: set[int] = set()

    nodes = _branch_nodes(graph, writer_node) if writer_node is not None else list(graph.nodes)
    table_ids: list[int] = []
    for node in nodes:
        if not node.all_inputs and node.node_type not in _SELF_CONTAINED_SOURCE_TYPES:
            return None
        if node.node_type != "catalog_reader":
            continue
        setting = node.setting_input
        if table_sources.is_remote(getattr(setting, "source", None)):
            return None
        if getattr(setting, "sql_query", None):
            return None
        table_id = getattr(setting, "catalog_table_id", None)
        if not table_id:
            # A table another catalog keeps has no id here (a Delta reader's is back-filled at wiring).
            return None
        if table_id in seen_table_ids:
            continue
        seen_table_ids.add(table_id)
        table_ids.append(table_id)

    # Single DB session for all lookups
    try:
        with get_db_context() as db:
            repo = SQLAlchemyCatalogRepository(db)
            for table_id in table_ids:
                table_record = repo.get_table(table_id)
                if table_record is None:
                    return None
                if table_record.table_type == "virtual":
                    # Include transitive versions from optimized virtual sources
                    if not table_record.source_table_versions:
                        return None
                    existing = json.loads(table_record.source_table_versions)
                    for entry in existing:
                        sv = SourceTableVersion(**entry)
                        if sv.table_id not in seen_table_ids:
                            seen_table_ids.add(sv.table_id)
                            versions.append(sv)
                elif table_record.file_path and is_delta_table(table_record.file_path):
                    try:
                        current_version = _DeltaTable(table_record.file_path, without_files=True).version()
                        versions.append(
                            SourceTableVersion(
                                table_id=table_id,
                                file_path=table_record.file_path,
                                version=current_version,
                            )
                        )
                    except Exception:
                        logger.warning("Could not read delta version for source table %d", table_id, exc_info=True)
                        return None
                else:
                    return None
    except Exception:
        logger.warning("Could not collect source table versions", exc_info=True)
        return None

    return json.dumps([v.model_dump() for v in versions])


def _readable_plan(graph: "FlowGraph", writer_node: "FlowNode") -> str | None:
    """The print_tree drawing of the writer's branch, or None when it cannot be drawn.

    The drawing is display-only, so a failure to draw it never fails the write.
    """
    try:
        return render_flow(_branch_nodes(graph, writer_node))
    except Exception:
        logger.warning(
            "Could not draw the producer branch of virtual table writer %s", writer_node.node_id, exc_info=True
        )
        return None


CATALOG_CELL_WRITE_REFUSAL = (
    "A catalog table is not written from this notebook with ff.write_catalog_table: a table of Flowfile's own is "
    "written with flowfile_ctx.write_catalog_table(frame.collect(), ...), and a table kept by another catalog is "
    "written by a flow, with a Write to Catalog node."
)


def refuse_catalog_cell_write() -> None:
    """Refuse a catalog writer run in a catalog page's notebook cell, before any catalog is opened.

    Such a cell runs in a notebook kernel under the ``metadata_lookup`` hook and outside a notebook session (which
    sets ``placement_check``, and places a writer without running it). The kernel holds no catalog database, so it
    cannot tell a table of Flowfile's own from one kept elsewhere: both get the same sentence.
    """
    if metadata_lookup.get() is not None and placement_check.get() is None:
        raise ValueError(CATALOG_CELL_WRITE_REFUSAL)


PICK_REMOTE_SCHEMA = "No schema on the hub is picked for this table; pick one you may write to."


def _outside_target(settings: input_schema.CatalogWriteSettings):
    """The table a writer names in a schema kept elsewhere (``external_catalogs.OutsideTable``), or ``None``."""
    with get_db_context() as db:
        return outside_write_target(db, settings)


def _refuse_unresolved_schema(settings: input_schema.CatalogWriteSettings) -> None:
    """Raise ``unresolved_schema_refusal``'s sentence for a writer whose schema resolves nowhere here."""
    with get_db_context() as db:
        refusal = unresolved_schema_refusal(CatalogService(SQLAlchemyCatalogRepository(db)), settings)
    if refusal is not None:
        raise ValueError(refusal)


def _handle_outside_table_write(
    graph: "FlowGraph",
    node_catalog_writer: input_schema.NodeCatalogWriter,
    df: FlowDataEngine,
    outside,
) -> FlowDataEngine:
    """Append to or overwrite a table a catalog kept elsewhere keeps, as step 2's ``iceberg_write``.

    Refused before anything is written for any other choice. The table travels as an ``IcebergTableRef`` holding the
    sign-in's ciphertext only (``table_ref_for_run`` checks a writable schema), and the compute that writes asks the
    catalog for its keys. After the commit the schema's kept table names are dropped and the table gets its lineage
    row naming the flow as its writer; a failure there is logged, since the data is already in.
    """
    settings = node_catalog_writer.catalog_write_settings
    refuse_outside_write(outside, settings)
    with get_db_context() as db:
        table = table_ref_for_run(
            db, outside.catalog, f"{outside.schema}.{outside.table}", node_catalog_writer.user_id, writes=True
        )
    writer_node = graph.get_node(node_catalog_writer.node_id)
    write = IcebergWritePayload(
        plan=df.data_frame, table=table, mode=settings.write_mode, flow_id=graph.flow_id, node_id=writer_node.node_id
    )
    backend = current_context(graph).backend
    writer_node.run_op(backend, OperationKind.iceberg_write, op_payload(write), job_id=write.job_id)
    forget_schema_tables(outside.schema)
    try:
        with get_db_context() as db:
            ensure_table_row(db, outside, written_by=graph._flow_settings.source_registration_id)
    except Exception:
        logger.warning("Could not record the catalog row of %s", outside.reference, exc_info=True)
    return df


def _handle_virtual_table_write(
    graph: "FlowGraph",
    node_catalog_writer: input_schema.NodeCatalogWriter,
    df: FlowDataEngine,
) -> FlowDataEngine:
    """Handle virtual-mode catalog write: register a virtual table without materializing data."""
    settings = node_catalog_writer.catalog_write_settings
    refuse_outside_write(_outside_target(settings), settings)
    _refuse_unresolved_schema(settings)
    reg_id = graph._flow_settings.source_registration_id
    if not reg_id:
        # Python-built flows have no registration: auto-register under "General > Python Editor".
        try:
            from flowfile_core.flowfile.catalog_helpers import register_python_editor_flow

            reg_id = register_python_editor_flow(
                graph,
                user_id=node_catalog_writer.user_id,
            )
        except Exception:
            import traceback

            graph.flow_logger.warning(
                f"The flow could not be registered in the catalog:\n{traceback.format_exc()}",
                node_id=node_catalog_writer.node_id,
            )
            reg_id = None
    if not reg_id:
        raise ValueError(
            "Cannot create a virtual table: this flow is not linked to a catalog registration. "
            "Open the flow from the catalog, or register it first via "
            "flowfile_frame.register_flow_with_catalog(...)."
        )

    source_table_versions: str | None = None
    changed_execution_mode = False

    writer_node = graph.get_node(node_catalog_writer.node_id)
    is_lazy, _reasons = writer_node.check_upstream_laziness()
    optimize = is_lazy
    polars_plan = _readable_plan(graph, writer_node)
    if optimize:
        if graph.execution_mode != "performance":
            graph.execution_mode = "performance"
            graph.reset()
            changed_execution_mode = True
            incoming_node = graph.get_node(node_catalog_writer.node_id).node_inputs.main_inputs[0]
            df = incoming_node.get_resulting_data()
        graph.flow_logger.info("Creating a virtual table that reads its sources lazily", node_id=writer_node.node_id)
        source_table_versions = _collect_source_table_versions(graph, writer_node)
    else:
        graph.flow_logger.info("Creating a virtual table that runs this flow", node_id=writer_node.node_id)

    schema_json = json.dumps([{"name": c.column_name, "dtype": c.data_type} for c in df.schema])

    with get_db_context() as db:
        repo = SQLAlchemyCatalogRepository(db)
        svc = CatalogService(repo)
        ns_id = _effective_namespace_id(svc, settings)
        existing = repo.get_table_by_name(settings.table_name, ns_id)
        _authorize_catalog_write(db, node_catalog_writer.user_id, existing=existing, namespace_id=ns_id)
        if existing is not None and getattr(existing, "table_type", "physical") != "virtual":
            raise ValueError(
                f"Cannot write virtual table '{settings.table_name}': a non-virtual "
                f"catalog table with that name already exists in this namespace."
            )
        if existing is not None:
            svc.update_virtual_flow_table(
                table_id=existing.id,
                name=settings.table_name or None,
                producer_registration_id=reg_id,
                description=settings.description,
                is_optimized=optimize,
                schema_json=schema_json,
                polars_plan=polars_plan,
                source_table_versions=source_table_versions,
            )
        else:
            svc.create_virtual_flow_table(
                name=settings.table_name,
                owner_id=node_catalog_writer.user_id or 1,
                producer_registration_id=reg_id,
                namespace_id=ns_id,
                description=settings.description,
                is_optimized=optimize,
                schema_json=schema_json,
                polars_plan=polars_plan,
                source_table_versions=source_table_versions,
            )

    if changed_execution_mode:
        graph.execution_mode = "Development"
    return df


def _handle_remote_table_write(
    graph: "FlowGraph",
    node_catalog_writer: input_schema.NodeCatalogWriter,
    df: FlowDataEngine,
    user_id: int,
) -> FlowDataEngine:
    """Write a Delta table into a schema a remote catalog keeps, on the storage target that catalog answers for the run.

    The schema is named by its qualified ``catalog.schema``. Its catalog is the record: its table of that name in the
    schema is the destination, a new one gets a directory under the target's root, and the compute writes it by
    identity with the target's connection for the worker. A new table is registered in its catalog from the write's
    own report, and an existing one's record there gets that report's facts (``_renew_remote_table``); when its catalog
    does not take them the run goes on with a warning in its log. A write the compute skipped changes no record, as for
    a local table. Nothing is recorded in the local catalog, and whether the person may write is that catalog's answer
    when it gives the run its target.
    """
    settings = node_catalog_writer.catalog_write_settings
    if not settings.namespace_full_name:
        raise ValueError(PICK_REMOTE_SCHEMA)
    run_id = graph.catalog_run_id
    catalog = table_sources.remote(settings.source)
    writer_node = graph.get_node(node_catalog_writer.node_id)
    operation, write, existing, dest_path = _remote_table_op(
        catalog, run_id, user_id, settings, df.data_frame, flow_id=graph.flow_id, node_id=writer_node.node_id
    )
    report = writer_node.run_op(current_context(graph).backend, operation, op_payload(write), job_id=write.job_id)
    meta = _catalog_delta_written(report.metadata).meta
    _keep_rows_written(graph, writer_node, settings.write_mode, meta)
    if meta is None:
        return df
    if existing is None:
        _register_remote_table(catalog, run_id, user_id, settings, report.metadata.get("table_path") or dest_path, meta)
        return df
    refusal = _renew_remote_table(catalog, user_id, existing, meta)
    if refusal is not None:
        graph.flow_logger.get_node_logger(writer_node.node_id).warning(refusal)
    return df


def _remote_table_op(
    catalog, run_id: str | None, user_id: int, settings: input_schema.CatalogWriteSettings, plan, *, flow_id, node_id
):
    """The operation writing *plan* into ``settings``' table of the remote schema ``settings.namespace_full_name``, on
    the target *catalog* answers for *run_id*: ``(operation, write, existing, dest_path)``, *existing* that catalog's
    record of the table (``None`` for a new one) and *dest_path* where it is written.

    Raises:
        TableExistsError: The table exists and ``settings.write_mode`` is ``error``.
    """
    schema = settings.namespace_full_name
    target = catalog.schema_target(run_id, user_id, schema)
    existing = catalog.schema_table(run_id, user_id, schema, settings.table_name)
    if existing is not None and settings.write_mode == "error":
        raise TableExistsError(name=settings.table_name, namespace_id=existing.get("namespace_id"))
    dest_path = (existing or {}).get("file_path") or join_catalog_uri(
        target.base, f"{settings.table_name}_{uuid4().hex[:8]}"
    )
    operation, write = _catalog_delta_op(
        settings.write_mode,
        settings,
        plan=plan,
        path=None,
        table=_catalog_table_identity(settings.table_name, None, dest_path, target.base),
        connection=target.worker_interface,
        scd2_config=None,
        run_timestamp=datetime.datetime.now(datetime.UTC).isoformat(),
        flow_id=flow_id,
        node_id=node_id,
    )
    return operation, write, existing, dest_path


def _register_remote_table(
    catalog, run_id: str | None, user_id: int, settings: input_schema.CatalogWriteSettings, table_path: str, meta
) -> None:
    """Register in *catalog* the new table a write to its schema ``settings.namespace_full_name`` made at
    *table_path*, from the write's own report *meta*."""
    catalog.register_table(
        run_id,
        user_id,
        settings.namespace_full_name,
        {
            "name": settings.table_name,
            "table_path": table_path,
            "description": settings.description,
            "storage_format": "delta",
            "schema_columns": meta.get("schema"),
            "row_count": meta.get("row_count"),
            "column_count": meta.get("column_count"),
            "size_bytes": meta.get("size_bytes"),
        },
    )


def _renew_remote_table(catalog, user_id: int, existing: dict, meta: TableWriteMetadata) -> str | None:
    """Give *catalog* the facts of a write to its table *existing*, from the write's own report *meta*.

    The sentence for the log when it did not take them, never an error: the data is already committed, so the write
    stands and the record there stays as it was until the next write.
    """
    try:
        table_sources.record_write(catalog, -existing["id"], user_id, meta)
    except Exception as e:
        logger.warning("Could not renew the remote record of table %s", existing["name"], exc_info=True)
        return f"Table '{existing['name']}' still shows in its catalog as it was before this write. {e}"
    return None


class PhysicalDestination(NamedTuple):
    """Where one physical catalog write goes, resolved and authorized before anything is dispatched.

    *existing* is the table's record, ``None`` for a new table; *path* the location its record resolves to, or a new
    directory under *target*'s root. *connection* and *storage_options* are the catalog's for an object-storage
    table, ``None`` for a local one. With *by_identity* (``FLOWFILE_COMPUTE_PROTOCOL``, read once per write) the
    compute names the table by *table*, not by *path*.
    """

    namespace_id: int | None
    target: CatalogStorageTarget
    existing: Any
    path: str
    delta_mode: str
    scd2_config: dict | None
    is_cloud: bool
    connection: FullCloudStorageConnectionWorkerInterface | None
    storage_options: dict[str, str] | None
    by_identity: bool
    table: CatalogTableIdentity | None


def _physical_destination(
    settings: input_schema.CatalogWriteSettings, user_id: int | None, df: FlowDataEngine | None
) -> PhysicalDestination:
    """Resolve where a physical catalog write of *settings* goes and refuse it when *user_id* may not write there.

    ``user_id`` ``None`` is unrestricted (``_authorize_catalog_write``); *df* gives an SCD2 write the columns it
    compares and is read for nothing else.
    """
    with get_db_context() as db:
        repo = SQLAlchemyCatalogRepository(db)
        svc = CatalogService(repo)
        namespace_id = _effective_namespace_id(svc, settings)
        target = resolve_for_namespace(namespace_id, db=db)
        if not target.is_cloud:
            Path(target.base).mkdir(parents=True, exist_ok=True)
        existing, dest_path, delta_mode = svc.resolve_write_destination(
            table_name=settings.table_name,
            namespace_id=namespace_id,
            write_mode=settings.write_mode,
            target=target,
        )
        # Authorize before any dispatch: no backend may get a destination the principal cannot write.
        _authorize_catalog_write(db, user_id, existing=existing, namespace_id=namespace_id)
        # Both SCD2 gates read the catalog record, so they run inside the session and before dispatch.
        scd2_config = _resolve_scd2_config(settings, df, existing) if settings.write_mode == "scd2" else None
        _reject_non_scd2_write_to_scd2_table(settings, existing)

    # Forward-only: an existing table keeps its own location; the catalog config only steers new tables.
    dest_is_cloud = _is_cloud_uri(dest_path)
    if dest_is_cloud:
        if not target.is_cloud:
            raise ValueError(
                f"Catalog table '{settings.table_name}' lives in object storage ({dest_path}) but its "
                "catalog is not configured for object storage; set the catalog's storage_uri / "
                "storage_connection_name to write to it."
            )
        connection = target.worker_interface
        storage_options = target.storage_options
    else:
        connection = None
        storage_options = None

    # Read once per write and refused before anything touches the table.
    by_identity = bool(FLOWFILE_COMPUTE_PROTOCOL)
    table = (
        _catalog_table_identity(settings.table_name, existing, dest_path, target.base if dest_is_cloud else None)
        if by_identity
        else None
    )
    return PhysicalDestination(
        namespace_id=namespace_id,
        target=target,
        existing=existing,
        path=dest_path,
        delta_mode=delta_mode,
        scd2_config=scd2_config,
        is_cloud=dest_is_cloud,
        connection=connection,
        storage_options=storage_options,
        by_identity=by_identity,
        table=table,
    )


def _answered_location(table_name: str, dest: PhysicalDestination, report: dict[str, Any]) -> str:
    """Where the table written to *dest* now is, from its operation's report.

    By identity a new table is where compute answered; an existing one stays where its record resolved, and an answer
    naming another location raises ``ValueError``, so nothing is registered. The compute refuses such a write itself
    before it writes (``CatalogTableIdentity.stored_at``); this holds for one that does not.
    """
    answered = report.get("table_path") if dest.by_identity else None
    if answered and dest.existing is None:
        return answered
    if answered and not _same_location(answered, dest.path):
        raise ValueError(
            f"Catalog table '{table_name}' is stored at {dest.path}, but the compute answered {answered}, "
            "which is another location; the write is not registered."
        )
    return dest.path


def _handle_physical_table_write(
    graph: "FlowGraph",
    node_catalog_writer: input_schema.NodeCatalogWriter,
    df: FlowDataEngine,
) -> FlowDataEngine:
    """Handle physical-mode catalog write: materialize data as a Delta table and register it."""
    settings = node_catalog_writer.catalog_write_settings
    user_id = node_catalog_writer.user_id or 1
    if table_sources.is_remote(settings.source):
        return _handle_remote_table_write(graph, node_catalog_writer, df, user_id)
    outside = _outside_target(settings)
    if outside is not None:
        return _handle_outside_table_write(graph, node_catalog_writer, df, outside)
    _refuse_unresolved_schema(settings)

    dest = _physical_destination(settings, node_catalog_writer.user_id, df)
    existing, delta_mode, scd2_config = dest.existing, dest.delta_mode, dest.scd2_config

    if settings.track_changes and existing is not None:
        # Enable before the write so this write's own commit lands above the cursor floor.
        _ensure_catalog_cdc_enabled(settings.table_name, dest.namespace_id, dest.path, dest.storage_options)

    # One instant per write: the surrogate key depends on valid_from, and the output read selects by it.
    run_timestamp = datetime.datetime.now(datetime.UTC).isoformat()

    writer_node = graph.get_node(node_catalog_writer.node_id)
    operation, write = _catalog_delta_op(
        delta_mode,
        settings,
        plan=df.data_frame,
        path=None if dest.by_identity else dest.path,
        table=dest.table,
        connection=dest.connection,
        scd2_config=scd2_config,
        run_timestamp=run_timestamp,
        flow_id=graph.flow_id,
        node_id=writer_node.node_id,
    )
    report = writer_node.run_op(current_context(graph).backend, operation, op_payload(write), job_id=write.job_id)
    written = _catalog_delta_written(report.metadata)
    meta_kwargs = written.meta
    _keep_rows_written(graph, writer_node, delta_mode, meta_kwargs)
    dest_path = _answered_location(settings.table_name, dest, report.metadata)

    def _node_output() -> FlowDataEngine:
        """Only an SCD2 write changes what leaves the node; every other mode passes its input on."""
        if delta_mode != "scd2":
            return df
        return _scd2_writer_output(
            df,
            dest_path,
            scd2_config,
            (settings.scd2 or input_schema.Scd2Settings()).output_mode,
            written.scd2_version,
            run_timestamp,
            dest.target.scan_kwargs(None) if dest.is_cloud else {},
        )

    if meta_kwargs is None:
        return _node_output()

    # Transport-only: the catalog service methods take explicit keyword arguments.
    scd2_metrics = meta_kwargs.pop("scd2_metrics", None)
    if scd2_metrics:
        graph.flow_logger.get_node_logger(node_catalog_writer.node_id).info(
            f"SCD2 write to '{settings.table_name}': +{scd2_metrics.get('rows_inserted')} inserted, "
            f"{scd2_metrics.get('rows_closed')} closed "
            f"({scd2_metrics.get('rows_current')} current of {scd2_metrics.get('rows_total')} total rows)"
        )

    _register_catalog_table(
        existing=existing,
        dest_path=dest_path,
        settings=settings,
        source_registration_id=graph._flow_settings.source_registration_id,
        user_id=user_id,
        meta_kwargs=meta_kwargs,
        storage_options=dest.storage_options,
        is_cloud=dest.is_cloud,
        scd2_config=scd2_config,
    )
    if settings.track_changes:
        _ensure_catalog_cdc_enabled(settings.table_name, dest.namespace_id, dest_path, dest.storage_options)
    return _node_output()


def write_staged_table(
    *,
    staged: str,
    table_name: str,
    namespace_id: int,
    write_mode: str,
    merge_keys: list[str] | None,
    description: str | None,
    user_id: int,
) -> int:
    """Write the Parquet file *staged* into catalog table *table_name* of *namespace_id* as a Catalog Writer node in
    *write_mode* writes its input, and answer the table's id.

    What a kernel of a multi-user server hands core instead of writing the tables folder itself. The destination, the
    writer's own authorization of *user_id* and SCD2 gate, the operation and the registration are the node's
    (``_physical_destination``, ``_register_catalog_table``), without a flow: the operation runs on the current
    context's backend, which must read this server's files since the plan scans *staged*. No SCD2 write and no change
    tracking; a write the compute skipped registers nothing.

    Raises:
        PermissionError: *user_id* may not write the table.
        ValueError: The write is refused, or the backend does not read this server's files.
    """
    from flowfile_core.flowfile.flow_node.flow_node import run_operation

    settings = input_schema.CatalogWriteSettings(
        table_name=table_name,
        namespace_id=namespace_id,
        description=description,
        write_mode=write_mode,
        merge_keys=list(merge_keys or []),
    )
    backend = _staged_write_backend()
    dest = _physical_destination(settings, user_id, None)
    operation, write = _catalog_delta_op(
        dest.delta_mode,
        settings,
        plan=pl.scan_parquet(staged),
        path=None if dest.by_identity else dest.path,
        table=dest.table,
        connection=dest.connection,
        scd2_config=None,
        run_timestamp=datetime.datetime.now(datetime.UTC).isoformat(),
        flow_id=-1,
        node_id=-1,
    )
    report = run_operation(backend, operation, op_payload(write))
    meta = _catalog_delta_written(report.metadata).meta
    dest_path = _answered_location(table_name, dest, report.metadata)
    if meta is None:
        if dest.existing is None:
            raise ValueError(f"The write to catalog table '{table_name}' changed nothing, so no table was made.")
        return dest.existing.id
    return _register_catalog_table(
        existing=dest.existing,
        dest_path=dest_path,
        settings=settings,
        source_registration_id=None,
        user_id=user_id,
        meta_kwargs=meta,
        storage_options=dest.storage_options,
        is_cloud=dest.is_cloud,
        scd2_config=None,
    )


def write_staged_remote_table(
    *,
    staged: str,
    table_name: str,
    schema: str,
    namespace_id: int,
    write_mode: str,
    merge_keys: list[str] | None,
    description: str | None,
    user_id: int,
) -> CatalogTableOut:
    """Write the Parquet file *staged* into table *table_name* of *schema* (``catalog.schema``, the remote schema
    *namespace_id*) as a Catalog Writer node on that schema writes its input; answer the table as its catalog has it.

    What a kernel hands core for a schema of the remote catalog. Like a flow's run, the write asks that catalog once for
    its target, under a run of its own sealed to this server when it is one of that catalog's servers, writes on the
    current context's backend, registers a new table there or gives an existing one's record the write's facts
    (``_renew_remote_table``), and ends the run. Whether *user_id* may write is that catalog's answer; nothing is
    recorded in the local catalog.

    Raises:
        table_sources.Refused: The remote catalog refuses *user_id*.
        LookupError: The remote catalog did not give the write its target.
        TableExistsError: The table exists and *write_mode* is ``error``.
        ValueError: The write is refused, or the backend does not read this server's files.
    """
    from flowfile_core.flowfile.flow_node.flow_node import run_operation

    settings = input_schema.CatalogWriteSettings(
        table_name=table_name,
        source="hub",
        namespace_full_name=schema,
        description=description,
        write_mode=write_mode,
        merge_keys=list(merge_keys or []),
    )
    backend = _staged_write_backend()
    catalog = table_sources.remote_of(namespace_id)
    run_id = f"kernel-write-{uuid4().hex}"
    server = registry.server_name(backend.id)
    servers = (server,) if server else ()
    table_sources.run_starts(table_sources.RunStart(run_id, user_id, ((schema, True, backend.id),), servers=servers))
    try:
        operation, write, existing, dest_path = _remote_table_op(
            catalog, run_id, user_id, settings, pl.scan_parquet(staged), flow_id=-1, node_id=-1
        )
        report = run_operation(backend, operation, op_payload(write))
        meta = _catalog_delta_written(report.metadata).meta
        if existing is None:
            if meta is None:
                raise ValueError(f"The write to catalog table '{table_name}' changed nothing, so no table was made.")
            table_path = report.metadata.get("table_path") or dest_path
            _register_remote_table(catalog, run_id, user_id, settings, table_path, meta)
            existing = catalog.table_named(user_id, f"{schema}.{table_name}")
        elif meta is not None:
            _renew_remote_table(catalog, user_id, existing, meta)
    finally:
        table_sources.run_ends(run_id)
    return catalog.table(user_id, -existing["id"]).model_copy(update={"table_type": "virtual"})


def _staged_write_backend():
    """The current context's backend, for a write of a frame a kernel staged on this server's disk.

    Raises:
        ValueError: The backend does not read this server's files.
    """
    backend = current_context().backend
    if not reads_core_disk(backend):
        raise ValueError(
            f'Compute backend "{backend.id}" does not read this server\'s files, so it cannot write a frame a kernel '
            "handed over."
        )
    return backend


def write_generated_table(
    *,
    plans: Iterable[pl.LazyFrame],
    table_name: str,
    namespace_id: int,
    description: str | None,
    user_id: int,
    on_chunk: Callable[[int], None] | None = None,
) -> int:
    """Write the rows of *plans*, one Delta commit each, as catalog table *table_name* of *namespace_id*; answer its id.

    For data that is built rather than read (the sample datasets): each plan holds no rows and is generated by the
    current context's backend, the first overwriting the table and the rest appending, so no single plan holds more
    than its own rows. The destination and its authorization are a Catalog Writer node's (``_physical_destination``),
    resolved once, so every chunk lands in the one directory; the table is registered after the last chunk.
    *on_chunk* gets the table's row count after each commit and may raise to stop; a table this call created is then
    removed again, so nothing half-written is left behind. Only on local disk: a table in object storage keeps the
    chunks already written, unregistered, until they are deleted there.

    Raises:
        PermissionError: *user_id* may not write the table.
        ValueError: The write is refused, or a local table's backend does not read this server's files.
    """
    from flowfile_core.flowfile.flow_node.flow_node import run_operation

    settings = input_schema.CatalogWriteSettings(
        table_name=table_name,
        namespace_id=namespace_id,
        description=description,
        write_mode="overwrite",
        merge_keys=[],
    )
    backend = current_context().backend
    dest = _physical_destination(settings, user_id, None)
    if not dest.is_cloud and not reads_core_disk(backend):
        raise ValueError(
            f'Compute backend "{backend.id}" does not write this server\'s files, so it cannot build a table in a '
            "catalog stored on this server's disk."
        )
    meta: TableWriteMetadata | None = None
    report: dict[str, Any] = {}
    try:
        for index, plan in enumerate(plans):
            operation, write = _catalog_delta_op(
                "overwrite" if index == 0 else "append",
                settings,
                plan=plan,
                path=None if dest.by_identity else dest.path,
                table=dest.table,
                connection=dest.connection,
                scd2_config=None,
                run_timestamp=datetime.datetime.now(datetime.UTC).isoformat(),
                flow_id=-1,
                node_id=-1,
            )
            report = run_operation(backend, operation, op_payload(write)).metadata
            written = _catalog_delta_written(report).meta
            meta = written or meta
            if on_chunk is not None and meta is not None:
                on_chunk(int(meta.get("row_count") or 0))
        if meta is None:
            raise ValueError(f"No rows were generated for catalog table '{table_name}'.")
        dest_path = _answered_location(table_name, dest, report)
    except BaseException:
        if dest.existing is None and not dest.is_cloud and Path(dest.path).exists():
            try:
                delete_table_storage(Path(dest.path))
            except OSError:
                logger.warning("Failed to clean up partly written table %s", dest.path, exc_info=True)
        raise
    return _register_catalog_table(
        existing=dest.existing,
        dest_path=dest_path,
        settings=settings,
        source_registration_id=None,
        user_id=user_id,
        meta_kwargs=meta,
        storage_options=dest.storage_options,
        is_cloud=dest.is_cloud,
        scd2_config=None,
    )
