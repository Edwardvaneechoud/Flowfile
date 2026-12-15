"""Read-only schema introspection ops — ``read_node_schema`` etc."""

from __future__ import annotations

import logging
from collections.abc import Collection
from typing import Any

from flowfile_core.ai.tools.predictor import schema_to_dict_list

from .._internal import ToolExecutionResult, _record_event, _reject_and_audit
from ..coercions import _coerce_to_int_or_none

logger = logging.getLogger(__name__)

PREVIEW_ROWS = 5
MAX_PREVIEW_ROWS = 10
VALUES_MAY_NOT_GO = "No sample rows: data values may not be sent to this model here. Work from the column types."
COLUMN_KEPT_BACK = "No sample rows: a column of this flow is kept from AI. Work from the column types."


def _handle_schema(
    *,
    op: str,
    tool_name: str,
    tool_args: dict[str, Any],
    redacted_args: dict[str, Any],
    flow,
    session_id: str,
    user_id: int,
    staged_schemas: dict[int, Any] | None = None,
    staged_samples: dict[int, dict[str, list[str]]] | None = None,
    send_values: bool = False,
    kept_columns: Collection[str] = (),
) -> ToolExecutionResult:
    """Read-only introspection ops — never mutate the graph."""
    node_id_raw = tool_args.get("node_id")
    node_id = _coerce_to_int_or_none(node_id_raw)
    if node_id is None:
        got_type = type(node_id_raw).__name__
        return _reject_and_audit(
            tool_name=tool_name,
            tool_args=redacted_args,
            session_id=session_id,
            user_id=user_id,
            flow_id=flow.flow_id,
            refusal_reason=None,
            refusal_detail=(
                f"{op} requires an integer node_id (got {got_type}). "
                'Example payload: {"flow_id": 1, "node_id": 5}. '
                "Pass node ids as integers, not JSON-encoded strings."
            ),
        )

    node = flow.get_node(node_id)
    # Presence in the planner's session map distinguishes an unsampled add from an unknown id.
    if node is None and node_id not in (staged_samples or {}):
        return _reject_and_audit(
            tool_name=tool_name,
            tool_args=redacted_args,
            session_id=session_id,
            user_id=user_id,
            flow_id=flow.flow_id,
            refusal_reason=None,
            refusal_detail=f"node {node_id} not found in flow {flow.flow_id}",
        )

    if op == "read_node_schema":
        try:
            schema = node.get_predicted_schema(force=False) if node is not None else (staged_schemas or {}).get(node_id)
        except Exception as exc:
            return _reject_and_audit(
                tool_name=tool_name,
                tool_args=redacted_args,
                session_id=session_id,
                user_id=user_id,
                flow_id=flow.flow_id,
                refusal_reason=None,
                refusal_detail=f"schema read failed: {exc}",
            )
        audit_row = _record_event(
            session_id=session_id,
            user_id=user_id,
            tool_name=tool_name,
            flow_id=flow.flow_id,
            tool_args=redacted_args,
            result_status="success",
        )
        return ToolExecutionResult(
            status="applied",
            tool_name=tool_name,
            node_id=node_id,
            predicted_output_schema=schema_to_dict_list(schema),
            audit_id=audit_row.id if audit_row is not None else None,
            executed_args=redacted_args,
        )

    if op == "read_node_preview":
        wanted = _coerce_to_int_or_none(tool_args.get("n_rows")) or PREVIEW_ROWS
        limit = max(1, min(wanted, MAX_PREVIEW_ROWS))
        if node is None:
            schema = (staged_schemas or {}).get(node_id)
            samples = {}
            if not send_values:
                note = VALUES_MAY_NOT_GO
            elif kept_columns:
                note = COLUMN_KEPT_BACK
            else:
                offered = (staged_samples or {}).get(node_id, {})
                samples = {name: values[:limit] for name, values in offered.items()}
                note = (
                    None
                    if samples
                    else (
                        "This step is staged. No rows are available until it runs. "
                        "Use the predicted columns and any upstream samples already provided."
                    )
                )
        else:
            schema = _preview_schema(node)
            samples, note = _preview_samples(
                node, user_id, limit, send_values=send_values, kept_columns=kept_columns, flow=flow
            )
        rows = max((len(values) for values in samples.values()), default=0)
        audit_row = _record_event(
            session_id=session_id,
            user_id=user_id,
            tool_name=tool_name,
            flow_id=flow.flow_id,
            tool_args=redacted_args,
            result_status="success",
        )
        return ToolExecutionResult(
            status="applied",
            tool_name=tool_name,
            node_id=node_id,
            predicted_output_schema=schema_to_dict_list(schema) if schema else None,
            warnings=[note] if note else [],
            audit_id=audit_row.id if audit_row is not None else None,
            executed_args=redacted_args,
            extra={"sample_rows": rows, "sample_values": samples} if rows else {},
        )

    return _reject_and_audit(
        tool_name=tool_name,
        tool_args=redacted_args,
        session_id=session_id,
        user_id=user_id,
        flow_id=flow.flow_id,
        refusal_reason=None,
        refusal_detail=f"unknown schema op: {op!r}",
    )


def _preview_schema(node: Any) -> Any:
    """The node's cached or callback-only schema, never falling through to ``_predicted_data_getter``."""
    from flowfile_core.ai.context.builder import _safe_get_predicted_schema

    schema = _safe_get_predicted_schema(node)
    if schema is not None:
        return schema
    callback = getattr(node, "schema_callback", None)
    if callable(callback):
        try:
            return callback()
        except Exception:  # noqa: BLE001
            return None
    return None


def _preview_samples(
    node: Any,
    user_id: int,
    n: int,
    *,
    send_values: bool,
    kept_columns: Collection[str],
    flow: Any = None,
) -> tuple[dict[str, list[str]], str | None]:
    """Up to ``n`` values per column of ``node``'s output, and one sentence for the model when there are none.

    The data rule decides first: nothing when the run may not read values or a column of the flow is kept from AI.
    The rows are those a run left in memory, masked like every sample a prompt carries. A step that has not run is
    never run for them: only a Read from Catalog step that reads one table of this catalog plainly
    (:func:`flowfile_core.ai.node_policy.catalog_read_check`, the current version, no change feed) or a plain local
    file Read step (parquet, ipc, ndjson, UTF-8 csv) gets its first rows without running any step.
    """
    from flowfile_core.ai.context.builder import _safe_get_sample_data, _stringify
    from flowfile_core.ai.safety import FlowSafetyConfig, prepare_samples

    if not send_values:
        return {}, VALUES_MAY_NOT_GO
    if kept_columns:
        return {}, COLUMN_KEPT_BACK
    rows = (
        _safe_get_sample_data(node, n)
        or _catalog_table_rows(node, user_id, n)
        or _file_reader_rows(node, flow, user_id, n)
    )
    if not rows:
        return {}, (
            f"No sample rows: step {node.node_id} has not run yet, and a step is not run to read its rows. "
            "Read a Read from Catalog or Read file step above it, or ask the person to run the flow first."
        )
    samples: dict[str, list[str]] = {}
    for row in prepare_samples(rows, FlowSafetyConfig(sample_mode="regex", sample_row_count=n)):
        for name, value in row.items():
            samples.setdefault(str(name), []).append(_stringify(value))
    return samples, None if samples else VALUES_MAY_NOT_GO


def _catalog_table_rows(node: Any, user_id: int, n: int) -> list[dict[str, Any]]:
    """The first ``n`` rows of the table a plain Read from Catalog step reads; none for any other step."""
    from flowfile_core.ai.context.catalog_samples import catalog_reader_rows

    return catalog_reader_rows(node, user_id, n)


def _file_reader_rows(node: Any, flow: Any, user_id: int, n: int) -> list[dict[str, Any]]:
    """The first ``n`` rows of a plain local file ``read`` node (parquet, ipc, ndjson, UTF-8 csv).

    Checks URL/network-share exclusion and workspace path permissions first, then reads only ``n`` rows via the
    sanctioned bounded backend helper with a timeout. Never runs any flow step or mutates node settings.
    """
    import os

    import polars as pl

    from flowfile_core.ai import node_policy
    from flowfile_core.ai.context.catalog_samples import CATALOG_PREVIEW_TIMEOUT_SECONDS, _executor
    from flowfile_core.fileExplorer import workspace
    from flowfile_core.flowfile.execution.context import current_context
    from flowfile_core.flowfile.flow_data_engine import bounded
    from flowfile_core.flowfile.flow_data_engine.create import funcs as create_funcs
    from shared.path_utils import is_utf8_encoding, refuse_cloud_path

    if getattr(node, "node_type", None) != "read" or n <= 0:
        return []
    settings = getattr(node, "setting_input", None)
    received = getattr(settings, "received_file", None)
    if settings is None or received is None or node_policy._reads_a_url(settings):
        return []
    if getattr(received, "scan_mode", "file") == "directory":
        return []
    file_type = getattr(received, "file_type", None)
    scanners = {
        "parquet": create_funcs.create_from_path_parquet,
        "ipc": create_funcs.create_from_path_ipc,
        "ndjson": create_funcs.create_from_path_ndjson,
        "csv": create_funcs.create_from_path_csv,
    }
    scanner = scanners.get(file_type)
    if scanner is None:
        return []
    if file_type == "csv":
        encoding = getattr(getattr(received, "table_settings", None), "encoding", None)
        if not is_utf8_encoding(encoding):
            return []
    rf = received.model_copy(deep=True)
    try:
        refuse_cloud_path(rf.path, rf.file_type)
        rf.set_absolute_filepath()
        if not rf.abs_file_path or not os.path.isfile(rf.abs_file_path):
            return []
        workspace.require_data_paths(
            workspace.running_person(user_id), rf.abs_file_path, expand_glob=False, shown=rf.path
        )
    except Exception:  # noqa: BLE001
        return []

    def _read() -> list[dict[str, Any]]:
        lf = scanner(rf)
        table = bounded.head_rows(current_context(flow).backend, lf, n)
        return pl.from_arrow(table).to_dicts()

    try:
        future = _executor().submit(_read)
        return future.result(timeout=CATALOG_PREVIEW_TIMEOUT_SECONDS)
    except Exception:  # noqa: BLE001
        logger.debug("file reader preview unavailable for node %s", getattr(node, "node_id", None))
        return []
