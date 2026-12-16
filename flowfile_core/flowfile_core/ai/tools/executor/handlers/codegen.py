"""``flowfile.codegen.*`` ops.

Codegen tools are LLM-facing proposals — the LLM should call
``flowfile.graph.add_polars_code`` etc. directly with its generated
code. This stub answers with a hint and stages nothing: its result
carries no ``staged_node_payload``, so it never becomes a step of the
diff, which takes ``flowfile.graph.*`` steps only.
"""

from __future__ import annotations

from typing import Any

from .._internal import ToolExecutionResult, _record_event


def _handle_codegen(
    *,
    op: str,
    tool_name: str,
    redacted_args: dict[str, Any],
    session_id: str,
    user_id: int,
    flow_id: int,
) -> ToolExecutionResult:
    audit_row = _record_event(
        session_id=session_id,
        user_id=user_id,
        tool_name=tool_name,
        flow_id=flow_id,
        tool_args=redacted_args,
        result_status="success",
    )
    return ToolExecutionResult(
        status="applied",
        tool_name=tool_name,
        audit_id=audit_row.id if audit_row is not None else None,
        executed_args=redacted_args,
        extra={
            "hint": (
                "Nothing was added to the flow. This tool writes no code and stages no step: write the code "
                f"yourself and call flowfile.graph.add_{op.removeprefix('generate_')} with it."
            ),
        },
    )
