"""Explain a flow's failed run, then seed the staged agent with the fix.

The failed node and its error come from the flow's last run. The explanation is what ``/ai/explain_run_failure``
asks for, the same messages in one model call (:func:`model.call`) under the assistant's wall clock
(:func:`model.wall_seconds`); a call that outlasts it abstains with ``timeout``. The answer carries the body that starts
the staged agent on that node, so the fix ends in the diff preview for the person to accept or reject. Each request is
a ``fix_run`` task: the node in its state, the model's words as ``model_said``, the error as its result detail (kept 24
hours), and the person's verdict on it like on an answer.

What is sent follows the data rule the ask follows. The flow's structure always goes; where
:func:`flowfile_core.ai.data_rule.may_send_values` says no (the person's switch off for a cloud model, or the server's
switch off for any) the nodes' settings go without the data typed into them (``render_prompt_context(
send_values=...)``). A column ``read_withheld`` keeps from AI in a table a Catalog Reader of the flow reads, by id or
in its SQL, is taken out of the prompt by name, every column of a table kept whole, with every name the flow derives
from one (:func:`flowfile_core.ai.data_rule.kept_columns`). The readers are found in the flow, not in the prompt's
subgraph, which the budget trims. Where values may go and no column is kept back, a few sample rows that a run left in
memory go with each node's columns (never to the on-device model, whose window is small), so the fix can be written
for the values as they are. The error's text, which can quote values, goes only when values may go and no
column is kept back, else only its Polars exception class does, to the model and to the staged agent alike
(:func:`flowfile_core.ai.data_rule.error_for_model`). The record's ``Sent`` says ``values`` when values may go,
``structure`` otherwise, with the flow and the failed node as its sources, the node marked ``error`` when the error's
text went whole.
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from typing import Any

from flowfile_core.ai import data_rule, record
from flowfile_core.ai.assist_stream import node_source
from flowfile_core.ai.context import render_prompt_context
from flowfile_core.ai.context.builder import CONTEXT_SAMPLE_ROWS
from flowfile_core.ai.providers import LOCAL_PROVIDER_ID, Message
from flowfile_core.ai.run_failure_routes import _compose_failure_user_message, _resolve_error_message
from flowfile_core.assistant import ask, model, tasks

KIND = "fix_run"
SURFACE = "explain"
MAX_TOKENS = 1000
ERROR_CHARS = 1500
EXPLANATION_CHARS = 2500
NEXT_STEP = "Accept or reject the fix the assistant stages."

REASONS: dict[str, tuple[str, str]] = {
    "model_unavailable": ask.REASONS["model_unavailable"],
    "timeout": ("The explanation took too long.", "Run Explain and fix again."),
}
"""Each reason's message and next step, as the person reads them."""


@dataclass(frozen=True)
class Failure:
    """A node that failed in a flow's last run, with the messages that ask the model to explain it: ``error`` as the
    run gave it, for the person, ``error_sent`` as the model that explains it gets it, and ``error_agent`` as the staged
    agent gets it: that agent runs on a cloud model, so it gets values only where a cloud model may have them, and the
    explanation, written with values for the on-device model, goes along only then (``explain_to_agent``)."""

    flow_id: int
    node_id: int
    label: str
    error: str
    error_sent: str
    messages: list[Message]
    sent: record.Sent
    error_agent: str = ""
    explain_to_agent: bool = True


def failed_node(flow: Any, node_id: int | None) -> int | None:
    """The first node that failed in the flow's last run, or ``node_id`` when it failed there; ``None`` otherwise."""
    run = flow.latest_run_info
    if run is None:
        return None
    for result in run.node_step_result:
        if result.success is False and result.error and (node_id is None or result.node_id == node_id):
            return result.node_id
    return None


def prepare(
    flow: Any, node_id: int, provider_name: str, *, send_values: bool | None, user_id: int | None = None
) -> Failure:
    """The failure, and the messages the run-failure route sends for it, under the data rule."""
    node = flow.get_node(node_id)
    error = _resolve_error_message(flow, node_id, None)
    share = data_rule.may_send_values(send_values, provider_name)
    local = provider_name == LOCAL_PROVIDER_ID
    kept = sorted(data_rule.flow_kept_columns(flow, user_id))
    ctx = render_prompt_context(
        flow,
        [node_id],
        surface="explain",
        samples_mode="regex" if share and not local else "off",
        sample_rows=CONTEXT_SAMPLE_ROWS,
        compact_settings=local,
        max_columns_per_node=12 if local else None,
        local=local,
        send_values=share,
        kept_columns=set(kept),
        user_id=user_id,
    )
    label = getattr(node, "name", None) or getattr(node, "node_type", None) or f"node-{node_id}"
    error_sent = data_rule.without_names(data_rule.error_for_model(error, share, kept), kept)
    user = _compose_failure_user_message(
        rendered_user=data_rule.without_names(ctx.user, kept), node_label=label, node_id=node_id, error_text=error_sent
    )
    messages = [Message(role="system", content=ctx.system), Message(role="user", content=user)]
    shown = [c for n in ctx.snapshot.nodes for c in n.schema_columns or []]
    columns = {c.name for c in shown} - set(kept)
    source = {
        "name": flow.flow_settings.name or f"flow {flow.flow_id}",
        "kind": "flow",
        "columns": len(columns),
        "rows_sampled": max((len(c.sample or []) for c in shown), default=0),
        "columns_kept_back": len(kept),
        "open": True,
    }
    failed = [node_source(n, flow) for n in ctx.snapshot.nodes if n.node_id == node_id]
    if failed and error_sent == error:
        failed[0]["error"] = True
    sent = record.Sent(level="values" if share else "structure", sources=[source, *failed], calls=["explain"])
    cloud_share = data_rule.may_send_values(send_values)
    error_agent = data_rule.without_names(data_rule.error_for_model(error, cloud_share, kept), kept)
    return Failure(
        flow.flow_id, node_id, label, error, error_sent, messages, sent, error_agent, cloud_share or not share
    )


def agent_prompt(failure: Failure, explanation: str) -> str:
    """What the staged agent starts from: the failing node, its error as that agent may get it and the explanation,
    each cut to fit."""
    parts = [
        f"Fix node `{failure.label}` (id {failure.node_id}). It failed in the last run with this error:",
        f"```\n{failure.error_agent[:ERROR_CHARS]}\n```",
    ]
    if explanation and failure.explain_to_agent:
        parts.append(f"What went wrong, as explained to the user:\n\n{explanation[:EXPLANATION_CHARS]}")
    parts.append("Change only what the error needs, so the flow runs.")
    return "\n\n".join(parts)


async def explain(task_id: tasks.Opened, failure: Failure, provider: Any, user_id: int) -> dict[str, Any] | None:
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
    task_id: tasks.Opened,
    outcome: str,
    state: dict[str, Any],
    result: dict[str, Any] | None,
    sent: record.Sent,
    usage: dict[str, int],
) -> None:
    tasks.finish(task_id, outcome=outcome, state=state, result=result, sent=sent, usage=usage)
