"""Explain a flow's failed run, then seed the staged agent with the fix.

The failed node and its error come from the flow's last run. The explanation is what ``/ai/explain_run_failure``
asks for, the same messages in one model call (:func:`model.call`) under the assistant's wall clock
(:func:`model.wall_seconds`); a call that outlasts it abstains with ``timeout``. The answer carries the body that starts
the staged agent on that node, so the fix ends in the diff preview for the person to accept or reject. Each request is
a ``fix_run`` task: the node in its state, the model's words as ``model_said``, the error as its result detail (kept 24
hours), and the person's verdict on it like on an answer.
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from typing import Any

from flowfile_core.ai.context import render_prompt_context
from flowfile_core.ai.providers import LOCAL_PROVIDER_ID, Message
from flowfile_core.ai.run_failure_routes import _compose_failure_user_message, _resolve_error_message
from flowfile_core.assistant import ask, model, tasks

KIND = "fix_run"
SURFACE = "explain"
MAX_TOKENS = 1000
ERROR_CHARS = 1500
EXPLANATION_CHARS = 2500
NEXT_STEP = "Review the fix the assistant stages, then accept or reject it."

REASONS: dict[str, tuple[str, str]] = {
    "model_unavailable": ask.REASONS["model_unavailable"],
    "timeout": ("The explanation took too long and was stopped.", "Run Explain and fix again."),
}
"""Each reason's message and next step, as the person reads them."""


@dataclass(frozen=True)
class Failure:
    """A node that failed in a flow's last run, with the messages that ask the model to explain it."""

    flow_id: int
    node_id: int
    label: str
    error: str
    messages: list[Message]


def failed_node(flow: Any, node_id: int | None) -> int | None:
    """The first node that failed in the flow's last run, or ``node_id`` when it failed there; ``None`` otherwise."""
    run = flow.latest_run_info
    if run is None:
        return None
    for result in run.node_step_result:
        if result.success is False and result.error and (node_id is None or result.node_id == node_id):
            return result.node_id
    return None


def prepare(flow: Any, node_id: int, provider_name: str) -> Failure:
    """The failure, and the messages the run-failure route sends for it."""
    node = flow.get_node(node_id)
    error = _resolve_error_message(flow, node_id, None)
    local = provider_name == LOCAL_PROVIDER_ID
    ctx = render_prompt_context(
        flow,
        [node_id],
        surface="explain",
        samples_mode="off",
        compact_settings=local,
        max_columns_per_node=12 if local else None,
        local=local,
    )
    label = getattr(node, "name", None) or getattr(node, "node_type", None) or f"node-{node_id}"
    user = _compose_failure_user_message(rendered_user=ctx.user, node_label=label, node_id=node_id, error_text=error)
    messages = [Message(role="system", content=ctx.system), Message(role="user", content=user)]
    return Failure(flow.flow_id, node_id, label, error, messages)


def agent_prompt(failure: Failure, explanation: str) -> str:
    """What the staged agent starts from: the failing node, its error and the explanation, each cut to fit."""
    parts = [
        f"Fix node `{failure.label}` (id {failure.node_id}). It failed in the last run with this error:",
        f"```\n{failure.error[:ERROR_CHARS]}\n```",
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
        "usage": usage,
    }
    asked = model.call(provider, failure.messages, surface=SURFACE, max_tokens=MAX_TOKENS, user_id=user_id, usage=usage)
    try:
        explanation = (await asyncio.wait_for(asked, model.wall_seconds(provider))).strip()
    except (model.ModelUnavailable, TimeoutError) as exc:
        reason = "timeout" if isinstance(exc, TimeoutError) else "model_unavailable"
        state.update(tasks.reason_fields(REASONS, reason))
        detail = {"detail": exc.detail} if isinstance(exc, model.ModelUnavailable) else None
        await asyncio.to_thread(_finish, task_id, "abstain", state, detail)
        return None
    state.update(model_said={"text": explanation, "model_written": True} if explanation else None, next_step=NEXT_STEP)
    await asyncio.to_thread(_finish, task_id, "explanation", state, {"detail": failure.error})
    return {
        "surface": "agent_staged",
        "prompt": agent_prompt(failure, explanation),
        "selected_node_ids": [failure.node_id],
        "skip_plan": True,
    }


def _finish(task_id: int, outcome: str, state: dict[str, Any], result: dict[str, Any] | None) -> None:
    tasks.finish(task_id, outcome=outcome, state=state, result=result)
