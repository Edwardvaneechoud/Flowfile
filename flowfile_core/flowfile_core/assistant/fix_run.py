"""Explain a flow's failed run, then seed the staged agent with the fix.

The failed node and its error come from the flow's last run. The explanation is what ``/ai/explain_run_failure``
asks for, the same messages in one model call (:func:`model.call`) under the assistant's wall clock
(:func:`model.wall_seconds`); a call that outlasts it abstains with ``timeout``. The answer carries the body that starts
the staged agent on that node, so the fix ends in the diff preview for the person to accept or reject. Each request is
a ``fix_run`` task: the node in its state, the model's words as ``model_said``, the error as its result detail (kept 24
hours), and the person's verdict on it like on an answer.

What is sent follows the data rule the ask follows. The flow's structure always goes; the error's text, which can
quote values, goes only when the person's switch and ``send_data_allowed()`` both allow it, else only its Polars
exception class does, to the model and to the staged agent alike; without it the nodes' settings go without the data
typed into them too (``render_prompt_context(send_values=...)``). A column ``read_withheld`` keeps from AI in a table
a Catalog Reader of the flow reads is taken out of the prompt by name, every column of a table kept whole. The readers
are found in the flow, not in the prompt's subgraph, which the budget trims. The record's ``Sent`` says so:
``values`` with the error's text, ``structure`` without it, the flow as its one source.
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from typing import Any

from flowfile_core.ai import record
from flowfile_core.ai.context import render_prompt_context
from flowfile_core.ai.feature_flag import send_data_allowed
from flowfile_core.ai.providers import LOCAL_PROVIDER_ID, Message
from flowfile_core.ai.run_failure_routes import _compose_failure_user_message, _resolve_error_message
from flowfile_core.assistant import ask, model, tasks

KIND = "fix_run"
SURFACE = "explain"
MAX_TOKENS = 1000
ERROR_CHARS = 1500
EXPLANATION_CHARS = 2500
NEXT_STEP = "Review the fix the assistant stages, then accept or reject it."
LEFT_OUT = "the error's text is left out, as it can quote values"

REASONS: dict[str, tuple[str, str]] = {
    "model_unavailable": ask.REASONS["model_unavailable"],
    "timeout": ("The explanation took too long and was stopped.", "Run Explain and fix again."),
}
"""Each reason's message and next step, as the person reads them."""


@dataclass(frozen=True)
class Failure:
    """A node that failed in a flow's last run, with the messages that ask the model to explain it: ``error`` as the
    run gave it, for the person, and ``error_sent`` as the model and the staged agent get it."""

    flow_id: int
    node_id: int
    label: str
    error: str
    error_sent: str
    messages: list[Message]
    sent: record.Sent


def failed_node(flow: Any, node_id: int | None) -> int | None:
    """The first node that failed in the flow's last run, or ``node_id`` when it failed there; ``None`` otherwise."""
    run = flow.latest_run_info
    if run is None:
        return None
    for result in run.node_step_result:
        if result.success is False and result.error and (node_id is None or result.node_id == node_id):
            return result.node_id
    return None


def kept_back(flow: Any) -> list[str]:
    """The columns ``read_withheld`` keeps from AI in the tables the flow's Catalog Readers read: those kept by name,
    and every column of a table kept whole, as stored and as the reader last gave them."""
    readers: dict[int, set[str]] = {}
    for node in flow.nodes:
        table_id = getattr(node.setting_input, "catalog_table_id", None) if node.node_type == "catalog_reader" else None
        if table_id:
            schema = node.node_schema.result_schema or node.node_schema.predicted_schema or []
            readers.setdefault(int(table_id), set()).update(c.column_name for c in schema)
    if not readers:
        return []
    withheld = ask.withheld_columns(sorted(readers))
    kept = {name for table_id in readers for name in withheld.columns.get(table_id, ())}
    whole = [table_id for table_id in readers if withheld.whole_table(table_id)]
    stored = _stored_columns(whole)
    for table_id in whole:
        kept |= readers[table_id] | stored.get(table_id, set())
    return sorted(kept)


def _stored_columns(table_ids: list[int]) -> dict[int, set[str]]:
    """Each table's column names as its catalog row stores them."""
    from flowfile_core.catalog.services.tables import TableService
    from flowfile_core.database.connection import get_db_context
    from flowfile_core.database.models import CatalogTable

    if not table_ids:
        return {}
    with get_db_context() as db:
        rows = db.query(CatalogTable).filter(CatalogTable.id.in_(table_ids)).all()
        return {row.id: {c.name for c in TableService._parse_schema_columns(row)} for row in rows}


def error_for_model(error: str, share: bool) -> str:
    """The error as the model may read it: whole when values may be sent, else only its Polars exception class."""
    if share:
        return error
    kind = ask.exception_kind(error)
    return f"The run failed with {kind}; {LEFT_OUT}." if kind else f"The run failed; {LEFT_OUT}."


def prepare(flow: Any, node_id: int, provider_name: str, *, send_values: bool) -> Failure:
    """The failure, and the messages the run-failure route sends for it, under the data rule."""
    node = flow.get_node(node_id)
    error = _resolve_error_message(flow, node_id, None)
    share = send_values and send_data_allowed()
    local = provider_name == LOCAL_PROVIDER_ID
    kept = kept_back(flow)
    ctx = render_prompt_context(
        flow,
        [node_id],
        surface="explain",
        samples_mode="off",
        compact_settings=local,
        max_columns_per_node=12 if local else None,
        local=local,
        send_values=share,
        kept_columns=set(kept),
    )
    label = getattr(node, "name", None) or getattr(node, "node_type", None) or f"node-{node_id}"
    error_sent = ask.without_kept(error_for_model(error, share), kept)
    user = _compose_failure_user_message(
        rendered_user=ask.without_kept(ctx.user, kept), node_label=label, node_id=node_id, error_text=error_sent
    )
    messages = [Message(role="system", content=ctx.system), Message(role="user", content=user)]
    columns = {c.name for n in ctx.snapshot.nodes for c in n.schema_columns or []} - set(kept)
    source = {
        "name": flow.flow_settings.name or f"flow {flow.flow_id}",
        "kind": "flow",
        "columns": len(columns),
        "rows_sampled": 0,
        "columns_kept_back": len(kept),
    }
    sent = record.Sent(level="values" if share else "structure", sources=[source], calls=["explain"])
    return Failure(flow.flow_id, node_id, label, error, error_sent, messages, sent)


def agent_prompt(failure: Failure, explanation: str) -> str:
    """What the staged agent starts from: the failing node, its error as the model got it and the explanation, each
    cut to fit."""
    parts = [
        f"Fix node `{failure.label}` (id {failure.node_id}). It failed in the last run with this error:",
        f"```\n{failure.error_sent[:ERROR_CHARS]}\n```",
    ]
    if explanation:
        parts.append(f"What went wrong, as explained to the user:\n\n{explanation[:EXPLANATION_CHARS]}")
    parts.append("Change only what the error needs, so the flow runs.")
    return "\n\n".join(parts)


async def explain(task_id: int, failure: Failure, provider: Any, user_id: int) -> dict[str, Any] | None:
    """Explain the failure on the task; answer the staged agent's start body, or ``None`` when the model failed or
    outlasted the clock."""
    await asyncio.to_thread(tasks.start, task_id)
    usage = model.new_usage()
    state: dict[str, Any] = {
        "flow_id": failure.flow_id,
        "node_id": failure.node_id,
        "node": failure.label,
        "message": f"{failure.label} failed in the last run.",
    }
    asked = model.call(provider, failure.messages, surface=SURFACE, max_tokens=MAX_TOKENS, user_id=user_id, usage=usage)
    try:
        explanation = (await asyncio.wait_for(asked, model.wall_seconds(provider))).strip()
    except (model.ModelUnavailable, TimeoutError) as exc:
        reason = "timeout" if isinstance(exc, TimeoutError) else "model_unavailable"
        state.update(tasks.reason_fields(REASONS, reason))
        detail = {"detail": str(exc)} if isinstance(exc, model.ModelUnavailable) else None
        await asyncio.to_thread(_finish, task_id, "abstain", state, detail, failure.sent, usage)
        return None
    state.update(model_said={"text": explanation, "model_written": True} if explanation else None, next_step=NEXT_STEP)
    await asyncio.to_thread(_finish, task_id, "explanation", state, {"detail": failure.error}, failure.sent, usage)
    return {
        "surface": "agent_staged",
        "prompt": agent_prompt(failure, explanation),
        "selected_node_ids": [failure.node_id],
        "skip_plan": True,
    }


def _finish(
    task_id: int,
    outcome: str,
    state: dict[str, Any],
    result: dict[str, Any] | None,
    sent: record.Sent,
    usage: dict[str, int],
) -> None:
    tasks.finish(task_id, outcome=outcome, state=state, result=result, sent=sent, usage=usage)
