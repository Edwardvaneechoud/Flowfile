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
    if node is None:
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
            schema = node.get_predicted_schema(force=False)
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
        try:
            schema = node.get_predicted_schema(force=False)
        except Exception:  # noqa: BLE001
            schema = None
        wanted = _coerce_to_int_or_none(tool_args.get("n_rows")) or PREVIEW_ROWS
        samples, note = _preview_samples(
            node,
            user_id,
            max(1, min(wanted, MAX_PREVIEW_ROWS)),
            send_values=send_values,
            kept_columns=kept_columns,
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


def _preview_samples(
    node: Any, user_id: int, n: int, *, send_values: bool, kept_columns: Collection[str]
) -> tuple[dict[str, list[str]], str | None]:
    """Up to ``n`` values per column of ``node``'s output, and one sentence for the model when there are none.

    The data rule decides first: nothing when the run may not read values or a column of the flow is kept from AI.
    The rows are those a run left in memory, masked like every sample a prompt carries. A step that has not run is
    never run for them: only a Read from Catalog step that reads one table of this catalog plainly
    (:func:`flowfile_core.ai.node_policy.catalog_read_check`, the current version, no change feed) gets its table's
    first rows, read the way the catalog's own table page reads them.
    """
    from flowfile_core.ai.context.builder import _safe_get_sample_data, _stringify
    from flowfile_core.ai.safety import FlowSafetyConfig, prepare_samples

    if not send_values:
        return {}, VALUES_MAY_NOT_GO
    if kept_columns:
        return {}, COLUMN_KEPT_BACK
    rows = _safe_get_sample_data(node, n) or _catalog_table_rows(node, user_id, n)
    if not rows:
        return {}, (
            f"No sample rows: step {node.node_id} has not run yet, and a step is not run to read its rows. "
            "Read a Read from Catalog step above it, or ask the person to run the flow first."
        )
    samples: dict[str, list[str]] = {}
    for row in prepare_samples(rows, FlowSafetyConfig(sample_mode="regex", sample_row_count=n)):
        for name, value in row.items():
            samples.setdefault(str(name), []).append(_stringify(value))
    return samples, None if samples else VALUES_MAY_NOT_GO


def _catalog_table_rows(node: Any, user_id: int, n: int) -> list[dict[str, Any]]:
    """The first ``n`` rows of the table a plain Read from Catalog step reads; none for any other step."""
    from flowfile_core.ai import node_policy
    from flowfile_core.catalog import CatalogService, SQLAlchemyCatalogRepository
    from flowfile_core.database.connection import get_db_context

    settings = getattr(node, "setting_input", None)
    if getattr(node, "node_type", None) != "catalog_reader" or settings is None:
        return []
    if getattr(settings, "delta_version", None) is not None or getattr(settings, "cdc_mode", "off") != "off":
        return []
    pinned = node_policy.catalog_read_check(settings, user_id)
    if pinned is None or pinned.catalog_table_id is None:
        return []
    try:
        with get_db_context() as db:
            catalog = CatalogService(SQLAlchemyCatalogRepository(db))
            preview = catalog.get_table_preview(pinned.catalog_table_id, limit=n, user_id=user_id)
    except Exception:  # noqa: BLE001
        logger.warning("read_node_preview: the table of step %s could not be read", node.node_id, exc_info=True)
        return []
    return [dict(zip(preview.columns, row, strict=False)) for row in preview.rows[:n]]
