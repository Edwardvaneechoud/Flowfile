"""Planner main loop + followup-message injection.

The async generator :func:`run_planner_session` is the public entry
point. It snapshots the graph (drift detection), narrows the tool
catalog per stage, calls the LLM, dispatches each tool call through
the executor in ``mode="stage"`` (or ``mode="apply"`` for ``agent_live``),
and yields :class:`PlannerEvent`s that the SSE wrapper streams.

Every failure mode becomes a typed ``PlannerEvent`` — the generator
never raises so the route handler can close the SSE cleanly without a
structured exception escaping the boundary.
"""

from __future__ import annotations

import asyncio
import dataclasses
import logging
from collections.abc import AsyncIterator, Iterable
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal

from flowfile_core.ai import audit as audit_module
from flowfile_core.ai import data_rule, diff_checks, node_policy, safety, sessions
from flowfile_core.ai import diff as diff_module
from flowfile_core.ai.call import ask_model
from flowfile_core.ai.context.builder import holds_formula
from flowfile_core.ai.place_record import source, type_name
from flowfile_core.ai.providers.base import Message, Provider, ToolCall
from flowfile_core.ai.tools import availability, step_menu
from flowfile_core.ai.tools.classification import classify_node_type
from flowfile_core.ai.tools.dry_run import DryRunCache
from flowfile_core.ai.tools.executor import (
    ToolExecutionResult,  # noqa: F401  (re-exported via __init__ for tests)
    execute_tool_call,
)
from flowfile_core.ai.tools.meta_ops import (
    CLASSIFY_INTENT_TOOL_NAME,
    EMIT_PLAN_TOOL_NAME,
    PICK_NODE_TYPE_TOOL_NAME,
    PICK_UPSTREAM_TOOL_NAME,
    VERIFY_COMPLETION_TOOL_NAME,
)
from flowfile_core.ai.tools.predictor import ZeroRowBudget
from flowfile_core.ai.tools.registry import get_staged_fill_inner_field_name
from flowfile_core.schemas.input_schema import NodeCatalogReader

from . import plan_ledger
from ._internal import (
    _ADD_PREFIX,
    _MANDATORY_TOOL_CALL_STAGES,
    _MAX_PLAN_NUDGES,
    _PLAN_BUDGET_SLACK,
    _PLAN_ROUNDS_PER_STEP,
    _STAGED_SINGLE_OP_TOOL_NAMES,
    _STAGED_STATE_MACHINE_SURFACES,
    DEFAULT_MAX_RETRIES_PER_STEP,
    DEFAULT_MAX_TOKENS,
    MAX_STEPS_HARD_CAP,
    RATIONALE_MAX_LEN,
    PlannerEvent,
    PlannerEventName,
    _check_self_loop,
    _classify_op_kind,
    _collect_live_node_ids,
    _op_count,
)
from .catalog import (
    _log_stage_transition,
    _resolve_current_surface,
    flow_state,
    turn_tools,
)
from .coercions import _coerce_formula_bare_string_args, _looks_like_outer_envelope_value
from .insertion import (
    _allocate_node_id,
    _collect_staged_upstream_positions,
    _count_prior_staged_with_same_upstream,
    _resolve_insertion_context,
)
from .llm_replies import _payload_node_id, _summarise_result_for_llm
from .messages import (
    _build_initial_messages,
    _history_for_call,
    _refresh_system_prompt_for_stage,
    _staged_upstream_samples,
    _with_chat_once,
    told_with_step,
)
from .rationale import _arg_summary, _capture_rationale, _looks_like_question
from .recovery import _recover_textual_tool_call
from .staged_schemas import _collect_staged_upstream_schemas, kept_with_staged, predict_again_below, staged_inputs

if TYPE_CHECKING:
    from flowfile_core.flowfile.flow_graph import FlowGraph

logger = logging.getLogger(__name__)


# Staged-flow tool name lookups. Mirrored from ``meta_ops`` so the loop
# can branch on tool name without re-importing the constants in the loop
# hot path.
_EMIT_PLAN_NAME = EMIT_PLAN_TOOL_NAME
_CLASSIFY_INTENT_NAME = CLASSIFY_INTENT_TOOL_NAME
_PICK_NODE_TYPE_NAME = PICK_NODE_TYPE_TOOL_NAME
_VERIFY_COMPLETION_NAME = VERIFY_COMPLETION_TOOL_NAME

# Substring scan against the person's own words (:func:`_typed_words`). A match releases the
# source-only-add backstop (user explicitly named integration).
_WIRING_INTENT_KEYWORDS: tuple[str, ...] = (
    "connect",
    "wire",
    "join",
    "integrate",
    "link",
    "attach",
    "hook",
    "feed into",
    "into node",
    "merge with",
)


def _update_last_added_source(
    session: sessions.AgentSession,
    tool_name: str,
    node_id: int | None,
) -> None:
    if tool_name.startswith(_ADD_PREFIX) and node_id is not None:
        node_type = tool_name.removeprefix(_ADD_PREFIX)
        if classify_node_type(node_type) == "source":
            session.last_added_source = (node_type, node_id)
            return
    session.last_added_source = None


def _typed_words(session: sessions.AgentSession) -> str:
    """What the person typed for this run, the reason of their last rejection too. Never ``session.user_prompt``: it
    frames the chat in the app's words, and a guess at what the person asked for would read those."""
    return "\n".join(part for part in (session.person_words(), session.last_rejection) if part)


def _should_force_other_after_source_add(
    session: sessions.AgentSession,
    op_kind: str,
) -> bool:
    """Override classify pick to ``other`` when LLM tries to wire a
    just-added source the user didn't ask to wire."""
    if op_kind not in ("connect", "disconnect", "delete"):
        return False
    if session.last_added_source is None:
        return False
    user_text = _typed_words(session).lower()
    if any(kw in user_text for kw in _WIRING_INTENT_KEYWORDS):
        return False
    return True


# A rejected ``connect`` at ``single_stage_op`` whose reason is one of these
# means the target can NEVER receive a connection — it is a source node (no
# input port) or it does not exist (a join node the planner narrated but
# never added). The state machine exposes only the ``connect`` tool at
# ``single_stage_op``, so without intervention the LLM is trapped retrying
# the same doomed wire until the per-step retry budget is exhausted (see the
# join dogfood: *"Routing to connect operation"* → reject → reject → "I
# can't create nodes"). On these reasons we reset to ``classify`` so the
# agent can pivot to ADDING a join/union node — the real "combine sources"
# op. Other connect rejections (id-shape validation, cycles) are correctable
# by retrying ``connect`` with fixed args, so they stay on the retry path.
_CONNECT_PIVOT_REASONS: frozenset[str] = frozenset({"target_is_source", "target_not_found"})

# Cap on how many times a single run may auto-pivot connect→classify. A
# healthy run makes progress (stages a join) between pivots, so this is only
# a backstop against a model that never stops re-picking ``connect``; past
# the cap the rejection falls through to the normal retry budget, and
# ``max_steps`` is the ultimate ceiling.
_MAX_CONNECT_JOIN_PIVOTS: int = 6


def _should_pivot_connect_to_add_join(
    session: sessions.AgentSession,
    tool_name: str,
    refusal_reason: str | None,
) -> bool:
    """True when a rejected ``connect`` should reset the staged/live state
    machine back to ``classify`` so the agent can pivot to ADDING a join.

    Fires only inside the staged/live state machine, only at
    ``single_stage_op`` (where ``connect`` is the lone exposed tool), and
    only for the reasons in :data:`_CONNECT_PIVOT_REASONS`.
    """
    if session.surface not in _STAGED_STATE_MACHINE_SURFACES:
        return False
    if session.stage != "single_stage_op":
        return False
    if tool_name != "flowfile.graph.connect":
        return False
    return refusal_reason in _CONNECT_PIVOT_REASONS


def _build_join_pivot_steer(
    tool_args: dict[str, Any],
    refusal_reason: str | None,
) -> str:
    """Short host note injected after a connect→add-join pivot. Kept terse
    on purpose — it is re-injected on every pivot, so verbose prose would
    eat the context budget of small models."""
    to_id = tool_args.get("to_node_id")
    target = f"node {to_id}" if to_id is not None else "the target"
    why = (
        f"{target} is a source (no input port)" if refusal_reason == "target_is_source" else f"{target} does not exist"
    )
    return (
        f"NOTE FROM HOST: connect rejected — {why}. To combine/join sources you "
        f'ADD a node, not connect them. Next: classify_intent op_kind="add", '
        f"then pick join (match on keys) or union (stack rows) — its inputs wire "
        f"automatically. If every join already exists, classify_intent op_kind="
        f'"other" and write your wrap-up.'
    )


_UPDATE_SETTINGS_NAME = "flowfile.graph.update_node_settings"
# One pivot per run is the escape; a model that sends the same settings again after it is out of ideas.
_MAX_NO_CHANGE_PIVOTS: int = 2


def _should_pivot_no_change(session: sessions.AgentSession, tool_name: str, refusal_reason: str | None) -> bool:
    """True when a settings change that changes nothing should send the run back to ``classify``.

    At ``single_stage_op`` the modify step offers ``update_node_settings`` alone, so a model whose fix
    is a different step (a Polars code step after a formula it cannot repair), or that finds the step
    already holds what was asked, can only send the same settings again or stop without a word.
    """
    return (
        session.surface in _STAGED_STATE_MACHINE_SURFACES
        and session.stage == "single_stage_op"
        and tool_name == _UPDATE_SETTINGS_NAME
        and refusal_reason == "no_change"
    )


def _build_no_change_steer(tool_args: dict[str, Any]) -> str:
    """The host note after a no-change pivot: the three ways on, each one classify call."""
    node_id = tool_args.get("node_id")
    node = f"node {node_id}" if node_id is not None else "the node"
    return (
        f"NOTE FROM HOST: update_node_settings rejected: the settings you sent are the settings {node} "
        "already has, so nothing would change. Do not send them again. Next, one of: "
        f'(1) a DIFFERENT setting of {node} must change: classify_intent op_kind="modify", then send settings '
        "that differ from the current ones, and check every entry of the node, not only one; "
        '(2) the fix is another step (for example a step after it): classify_intent op_kind="add"; '
        f'(3) {node} already holds what the request asks: classify_intent op_kind="other" and say so in one '
        "sentence, quoting the setting it holds."
    )


_PICK_UPSTREAM_NAME = PICK_UPSTREAM_TOOL_NAME


def _follow_plan_step(session: sessions.AgentSession, flow: FlowGraph) -> PlannerEvent | None:
    """Go straight to the plan's next add when its step names the node type, skipping classify and pick-type.

    Only for a pending ``<node_type> — …`` step whose type is one the flow's state lets the run add now (on a flow
    with no step yet: a source), exactly as written, and that no node on the canvas had when the run started: a step
    naming a type already there may be a change to that node, so it goes through classify like every other step.
    Returns the ``stage_advanced`` event, or ``None`` when the run stays at classify.
    """
    if session.surface not in _STAGED_STATE_MACHINE_SURFACES or session.stage != "classify":
        return None
    found = plan_ledger.next_add_step(session)
    if found is None:
        return None
    step, node_type = found
    addable = availability.node_types(flow_state(flow, session))
    if node_type not in addable or node_type in session.snapshot.node_types.values():
        return None
    # The request message as the classify round would have sent it.
    _refresh_system_prompt_for_stage(session, flow)
    session.picked_op_kind = "add"
    session.picked_node_type = node_type
    upstream_ids: list[int] | None = None
    if classify_node_type(node_type) == "source":
        session.picked_upstream_ids = []
        session.picked_right_input_id = None
        session.stage = "fill_settings"
        upstream_ids = []
        next_move = "fill in its settings"
    else:
        session.stage = "pick_upstream"
        next_move = "pick the node(s) it reads from"
    session.messages.append(
        Message(
            role="user",
            content=(
                f'NOTE FROM HOST: the next step of your plan is "{step}". It adds a `{node_type}` node, so the '
                f"host chose that node type for you; now {next_move}."
            ),
        )
    )
    _log_stage_transition(
        session,
        from_stage="classify",
        to_stage=session.stage,
        tool_name="plan_step",
        op_kind="add",
        node_type=node_type,
        upstream_node_ids=upstream_ids,
    )
    payload: dict[str, Any] = {
        "from": "classify",
        "to": session.stage,
        "op_kind": "add",
        "picked_node_type": node_type,
        "rationale": step,
        "session_id": session.session_id,
        "op_kind_meta": "plan_step",
    }
    if upstream_ids is not None:
        payload["picked_upstream_ids"] = []
        payload["right_input_node_id"] = None
    return PlannerEvent(event="stage_advanced", payload=payload)


def _with_progress(event: PlannerEvent, session: sessions.AgentSession) -> PlannerEvent:
    """A stage event with the plan step being worked on; the closing event with the path the run took."""
    if session.surface not in _STAGED_STATE_MACHINE_SURFACES:
        return event
    if event.event == "stage_advanced":
        position = plan_ledger.plan_position(session)
        if position:
            return event.model_copy(update={"payload": {**position, **event.payload}})
    elif event.event == "complete":
        return event.model_copy(update={"payload": {**event.payload, "path": "staged"}})
    return event


# Followup-message injection


FollowupAction = Literal["rejected_diff", "user_message"]


_REJECTED_DIFF_DEFAULT_NOTE: str = "no specific reason provided"


def inject_followup_message(
    session: sessions.AgentSession,
    *,
    action: FollowupAction,
    message: str | None = None,
    rejected_diff_id: str | None = None,
    typed: str | None = None,
) -> Message:
    """Append the synthetic followup turn to ``session.messages``.

    Two action shapes:

    * ``"rejected_diff"`` — the user clicked Reject on a staged diff. The
      synthesised content carries the optional user-supplied note (or a
      generic *"no specific reason provided"* fallback) plus the rejected
      ``diff_id`` for diagnostics so the model sees an explicit "course
      correct" signal rather than re-emitting the same plan.
    * ``"user_message"`` — the user typed a new instruction after a
      ``complete`` / ``awaiting_user_input``. The text is appended verbatim
      as the next user turn. ``typed`` is the person's own part of it, when
      the app added to it.

    **Why ``role="user"`` instead of ``role="tool"``** — a ``role="tool"``
    message must be paired with a preceding assistant turn whose
    ``tool_calls`` carries the matching ``tool_call_id``. By the time the
    planner has completed, the last assistant turn has no tool calls (that
    is what triggered the completion); injecting an unpaired ``tool``
    message would be rejected by litellm / Anthropic / OpenAI on the next
    chat call. ``role="user"`` is semantically equivalent to "the human
    sent feedback" and works across every provider.

    The function mutates ``session.messages`` in place and returns the
    appended :class:`Message` for the caller's bookkeeping. Callers
    (``agent_routes.followup``) typically follow this with
    :func:`run_planner_session` so the planner's followup-resume entry path
    re-snapshots the graph + drops staged bookkeeping before the next chat
    call.
    """
    if action == "rejected_diff":
        note = (message or "").strip() or _REJECTED_DIFF_DEFAULT_NOTE
        diff_ref = rejected_diff_id or session.diff_id or "unknown"
        content = (
            "[The user rejected the previously staged diff "
            f"(diff_id={diff_ref}).]\n"
            f"User's reason: {note}\n\n"
            "Treat this as authoritative feedback: do not re-emit the same plan. "
            "Re-plan based on the user's reason; if the reason names a different "
            "upstream node or a different transformation, follow that lead."
        )
    elif action == "user_message":
        content = (message or "").strip()
        if not content:
            raise ValueError("user_message followup requires a non-empty message")
    else:
        raise ValueError(f"unknown followup action: {action!r}")

    if action == "user_message":
        session.take_typed((typed or "").strip() or content)
    msg = Message(role="user", content=content)
    session.messages.append(msg)
    return msg


# Public entry + loop


class _RejectedLiveApply(Exception):
    """Carries a rejected ``agent_live`` result out of its transaction so partial edits roll back."""

    def __init__(self, result: Any):
        super().__init__("rejected live apply")
        self.result = result


def _kept_by_reader(flow: FlowGraph, result: Any, user_id: int | None) -> frozenset[str]:
    """The column names kept from AI that a Read from Catalog step this call added or changed brings into the run."""
    if result.status == "rejected":
        return frozenset()
    payload = result.staged_node_payload or {}
    if payload.get("node_type") == "catalog_reader":
        settings = payload.get("new_settings") or payload.get("settings") or {}
        return data_rule.kept_columns_of_reader(settings, user_id)
    node = flow.get_node(result.node_id) if not payload and result.node_id is not None else None
    if node is None or node.node_type != "catalog_reader":
        return frozenset()
    return data_rule.flow_kept_columns(flow, user_id)


def _take_kept(session: sessions.AgentSession, flow: FlowGraph, result: Any = None) -> None:
    """Add to ``session.kept_columns`` what the run's own steps bring into it, before a reply is told to the model:
    the columns kept from AI that a Read from Catalog step reads, all of them where the table is kept whole, and
    every name a staged step derives from a kept one. Without a ``result`` the steps staged so far are read, since a
    follow-up and a resume set the session's kept columns from the canvas alone."""
    results = [result]
    if result is None:
        results = [
            ToolExecutionResult(
                status="staged",
                tool_name=entry.tool_name,
                staged_node_payload=entry.staged_node_payload,
                predicted_output_schema=entry.staged_node_payload.get("predicted_output_schema"),
            )
            for entry in session.staged_results
        ]
    kept = set(session.kept_columns)
    for each in results:
        of_reader = _kept_by_reader(flow, each, session.user_id)
        if data_rule.columns_not_known(of_reader):
            of_reader |= {c["name"] for c in each.predicted_output_schema or [] if c.get("name")}
        kept |= of_reader
    session.kept_columns = sorted(kept_with_staged(session, flow, kept, result))


def _staged_source_name(staged: dict[str, Any], user_id: int | None) -> dict[str, Any]:
    """How the run's record names the source a staged step reads: the file, the catalog table with its id, or for
    any other source the step's display name, as a step of the canvas is named; its settings may hold data values."""
    settings = staged.get("settings") or {}
    if staged.get("node_type") == "read":
        received = settings.get("received_file") or {}
        if name := Path(str(received.get("path") or received.get("name") or "")).name:
            return source(name, "file")
    if staged.get("node_type") == "catalog_reader":
        reader = NodeCatalogReader.model_validate(settings)
        name = reader.catalog_full_table_name or node_policy.catalog_table_name(reader, user_id)
        if name:
            table_id = reader.catalog_table_id
            return {**source(name, "table"), **({"id": table_id} if table_id is not None else {})}
    return source(type_name(staged.get("node_type")), "node")


def _note_staged_source(session: sessions.AgentSession, staged: dict[str, Any] | None, result: Any) -> None:
    """Keep on the session, for the run's record, what a reply on a staged source step told, whatever the step's kind:
    how many of its columns, how many of them kept back, and how many rows a preview showed. That source is on no
    canvas, so no source of the flow stands for it."""
    names = {c["name"] for c in result.predicted_output_schema or [] if c.get("name")}
    rows = int(result.extra.get("sample_rows") or 0)
    if result.status == "rejected" or not (names or rows) or not staged:
        return
    if staged.get("kind") == "modification" or not step_menu.is_source(staged.get("node_type") or ""):
        return
    entry = _staged_source_name(staged, session.user_id)
    key = f"{entry['kind']}:{_payload_node_id(staged) if entry['kind'] == 'node' else entry['name']}"
    back = len(names & set(session.kept_columns))
    before = session.staged_sources.get(key, {}).get("rows_sampled", 0)
    told = {"columns": len(names) - back, "columns_kept_back": back, "rows_sampled": before + rows}
    session.staged_sources[key] = {**entry, **told}


def _dispatch_tool_call(**kwargs: Any) -> tuple[Any, Any]:
    """Run ``execute_tool_call``; a live apply (``mode="apply"``) runs as one atomic undo step.

    Returns ``(result, transaction)``; the transaction is None unless a live apply succeeded.
    """
    flow: FlowGraph | None = kwargs.get("flow")
    if kwargs.get("mode") != "apply" or flow is None:
        return execute_tool_call(**kwargs), None
    try:
        with flow.transaction(f"AI: {kwargs['tool_name']}") as txn:
            result = execute_tool_call(**kwargs)
            if result.status == "rejected":
                raise _RejectedLiveApply(result)
    except _RejectedLiveApply as rejected:
        return rejected.result, None
    return result, txn


def _retract_live_step(flow: FlowGraph, live_step: Any, node_id: int) -> None:
    """Undo exactly the step ``live_step`` recorded; fall back to deleting the node it added."""
    if live_step is not None and flow.revert_if_top(live_step.entry):
        return
    with flow.transaction(f"AI: remove node {node_id}"):
        if flow.get_node(node_id) is not None:
            flow.delete_node(node_id)


_LAST_STEP_REFUSED = "the last step failed validation"
_ERROR_LEFT_OUT = "the error text is left out while sending data values is off"
_ERROR_KEPT_OUT = "the error text is left out while the flow keeps columns back from AI"


def _observation_for_model(obs: Any, send_values: bool, kept: Iterable[str] = ()) -> Any:
    """What the model reads of a Live observation: with values off, or with any column of the flow kept back, no rows
    and the error as its class only, since a row or the error text can hold a kept column's value; else the rows
    masked by the PII scrubber. The event stream keeps the observation as it is."""
    if not send_values:
        return dataclasses.replace(obs, sample_rows=[], error_message=_ERROR_LEFT_OUT)
    if set(kept):
        return dataclasses.replace(obs, sample_rows=[], error_message=_ERROR_KEPT_OUT)
    return dataclasses.replace(obs, sample_rows=safety.scrub_value_regex(obs.sample_rows))


def _applied_summary(session: sessions.AgentSession) -> list[dict[str, Any]]:
    """What a Live run already put on the canvas, for the closing event."""
    return [
        {"node_id": rec.node_id, "node_type": rec.node_type, "tool_name": rec.tool_name}
        for rec in session.applied_results
    ]


async def _finish(
    session: sessions.AgentSession,
    flow: FlowGraph,
    run_budget: ZeroRowBudget,
    *,
    stopped_early: str | None = None,
) -> PlannerEvent:
    """The closing event: the staged steps bundled into one diff for review.

    ``stopped_early`` is why the run ended before its work was done; the
    diff is still offered and the event and its rationale say so. The checks, the warnings and the words are put on
    it by :func:`flowfile_core.ai.diff_checks.finish`, as on a change of the one-call path.
    """
    try:
        graph_diff = diff_module.bundle_staged_results(session.staged_results)
    except ValueError as exc:
        session.status = "failed"
        session.touch()
        return PlannerEvent(event="error", payload={"message": f"bundle failed: {exc}"})

    graph_diff = graph_diff.model_copy(
        update={
            "session_id": session.session_id,
            "flow_id": session.flow_id,
            "user_id": session.user_id,
            "surface": session.surface,
        }
    )
    await asyncio.to_thread(
        diff_checks.finish,
        graph_diff,
        flow,
        session,
        model_note=session.last_assistant_text,
        stopped_early=stopped_early,
        run_budget=run_budget,
    )
    diff_id = diff_module.register_diff(graph_diff)
    session.diff_id = diff_id
    session.rationale = graph_diff.rationale
    session.status = "completed"
    session.touch()
    return PlannerEvent(
        event="complete",
        payload={
            "session_id": session.session_id,
            "diff_id": diff_id,
            "op_count": _op_count(graph_diff),
            "rationale": graph_diff.rationale,
            "diff_payload": graph_diff.model_dump(mode="json"),
            "stopped_early": stopped_early is not None,
            **({"stopped_reason": stopped_early} if stopped_early else {}),
            "applied": _applied_summary(session),
        },
    )


async def _stop(
    session: sessions.AgentSession,
    message: str,
    flow: FlowGraph,
    run_budget: ZeroRowBudget,
    *,
    explained: bool = False,
    **extra: Any,
) -> PlannerEvent:
    """End a run that cannot go on: staged work stays reviewable, else the run fails with ``message``.

    ``explained`` marks a stop the model may have explained itself (its tries were used up): ``message`` is then
    words for the person, and with nothing staged the model's last plain explanation follows it.
    """
    if session.staged_results:
        return await _finish(session, flow, run_budget, stopped_early=message)
    session.status = "failed"
    session.touch()
    if explained:
        explanation = (session.last_assistant_text or "").strip()
        message = f"The assistant stopped: {message}."
        if explanation:
            message = f"{message} {explanation}"[:RATIONALE_MAX_LEN]
    return PlannerEvent(event="error", payload={"message": message, **extra})


def _first_line(text: str | None, limit: int = 240) -> str:
    """The first line of ``text``, cut to ``limit`` characters."""
    line = next((part.strip() for part in (text or "").splitlines() if part.strip()), "")
    return line if len(line) <= limit else f"{line[: limit - 3]}..."


def _refused_tries(tries: int, last_refusal: str | None) -> str:
    """Why a run ended after ``tries`` refused attempts at one step, with the last refusal's own first line."""
    said = f"its last {tries} attempts at this step were refused"
    why = _first_line(last_refusal)
    return f"{said} ({why.rstrip('.')})" if why else said


def _staged_steps(session: sessions.AgentSession) -> dict[int, dict[str, Any]]:
    """The payload of every step the session staged and has not applied, by node id (the latest staging of each)."""
    out: dict[int, dict[str, Any]] = {}
    for entry in session.staged_results:
        if not entry.tool_name.startswith(_ADD_PREFIX):
            continue
        node_id = _payload_node_id(entry.staged_node_payload)
        if node_id is not None:
            out[node_id] = entry.staged_node_payload
    return out


def _staged_changes(session: sessions.AgentSession) -> dict[int, dict[str, Any]]:
    """The session's staged settings changes to steps of the canvas, the latest per node id."""
    out: dict[int, dict[str, Any]] = {}
    for entry in session.staged_results:
        payload = entry.staged_node_payload
        if entry.tool_name == "flowfile.graph.update_node_settings" and isinstance(payload.get("node_id"), int):
            out[payload["node_id"]] = payload
    return out


def _names_node(payload: dict[str, Any], node_id: int) -> bool:
    """Whether a staged connection payload starts or ends at ``node_id``."""
    connection = payload.get("connection") or payload.get("delete_connection") or {}
    ends = (connection.get("input_connection") or {}, connection.get("output_connection") or {})
    return any(end.get("node_id") == node_id for end in ends)


def _withdraw_staged_step(session: sessions.AgentSession, node_id: int) -> None:
    """Take a step the session staged out of what it has staged: the step itself and every staged connection that
    starts or ends at it. A step cut from it since no longer names it as the input it was added on, and is judged
    again when the change closes."""
    session.staged_results = [
        entry
        for entry in session.staged_results
        if not (
            (entry.tool_name.startswith(_ADD_PREFIX) and _payload_node_id(entry.staged_node_payload) == node_id)
            or _names_node(entry.staged_node_payload, node_id)
        )
    ]
    for payload in _staged_steps(session).values():
        context = payload.get("insertion_context") or {}
        if node_id in (*(context.get("upstream_node_ids") or []), context.get("right_input_node_id")):
            payload["restaged"] = True
            payload.pop("diff_warnings", None)
        context["upstream_node_ids"] = [uid for uid in context.get("upstream_node_ids") or [] if uid != node_id]
        if context.get("right_input_node_id") == node_id:
            context["right_input_node_id"] = None
    session.staged_node_ids = [nid for nid in session.staged_node_ids if nid != node_id]
    if node_id not in session.withdrawn_node_ids:
        session.withdrawn_node_ids.append(node_id)


def _restage_step(session: sessions.AgentSession, node_id: int, entry: Any) -> None:
    """Put ``entry``, a step staged again with new settings, where the step's earlier staging was: the steps that
    read from it stay after it."""
    for index, earlier in enumerate(session.staged_results):
        if earlier.tool_name.startswith(_ADD_PREFIX) and _payload_node_id(earlier.staged_node_payload) == node_id:
            session.staged_results[index] = entry
            return
    session.staged_results.append(entry)


def _keep_staged(session: sessions.AgentSession, tool_name: str, result: ToolExecutionResult) -> None:
    """Take a call's result into what the session has staged: a new entry, a step staged again in the place it had, a
    step or a change taken back; nothing for a result that stages nothing."""
    withdrawn = result.extra.get("withdrawn_node_id")
    restaged = result.extra.get("restaged_node_id")
    reverted = result.extra.get("reverted_node_id")
    if isinstance(reverted, int):
        session.staged_results = [
            entry
            for entry in session.staged_results
            if entry.tool_name != _UPDATE_NAME or entry.staged_node_payload.get("node_id") != reverted
        ]
    elif isinstance(withdrawn, int):
        # A step of this session that was never on the canvas: it leaves the staged work, no deletion.
        _withdraw_staged_step(session, withdrawn)
    elif result.staged_node_payload is not None:
        again = isinstance(restaged, int)
        entry = diff_module.StagedToolEntry(
            tool_name=result.tool_name if again else tool_name,
            audit_id=result.audit_id,
            staged_node_payload=result.staged_node_payload,
        )
        if again:
            _restage_step(session, restaged, entry)
        else:
            session.staged_results.append(entry)


def _changed_step(result: ToolExecutionResult) -> int | None:
    """The step whose settings an ``update_node_settings`` call changed, staged or applied, or changed back."""
    restaged = result.extra.get("restaged_node_id")
    return restaged if isinstance(restaged, int) else result.node_id


def _step_of(call: ToolCall, result: ToolExecutionResult) -> str | None:
    """The kind of step a tool reply is about, for what is told with that step alone: the step a refused add
    names, or the one ``describe_step`` answered; ``None`` for any other reply."""
    if call.name == step_menu.DESCRIBE_STEP:
        asked = (call.arguments or {}).get("node_type")
        described = result.status != "rejected" and isinstance(asked, str)
        return asked.strip().removeprefix(_ADD_PREFIX).removeprefix("add_") if described else None
    if call.name.startswith(_ADD_PREFIX) and result.status == "rejected":
        return call.name.removeprefix(_ADD_PREFIX)
    return None


_UPDATE_NAME = "flowfile.graph.update_node_settings"
_FORMULA_SETTINGS = frozenset({"function", "functions", "multi_field_formula_input", "filter_input", "gate_input"})
"""The settings of a step that hold text in the formula language, or may."""


def _wrote_formula(call: ToolCall, result: ToolExecutionResult) -> bool:
    """Whether ``call`` placed or changed a step with text in the formula language, read from what was staged; a
    refused change stages nothing, so there the settings it named are read, and a filter or a gate among them counts
    whatever its mode."""
    if call.name != _UPDATE_NAME and not call.name.startswith(_ADD_PREFIX):
        return False
    payload = result.staged_node_payload if isinstance(result.staged_node_payload, dict) else {}
    if payload:
        node_type = payload.get("node_type") or result.tool_name.removeprefix(_ADD_PREFIX)
        return holds_formula(node_type, payload.get("new_settings") or payload.get("settings") or {})
    settings = (call.arguments or {}).get("settings")
    return call.name == _UPDATE_NAME and isinstance(settings, dict) and not _FORMULA_SETTINGS.isdisjoint(settings)


def _with_step_help(
    session: sessions.AgentSession, call: ToolCall, result: ToolExecutionResult, tools: list[Any], said: str
) -> str:
    """Single-shot's reply ``said`` to ``call`` with what the model needs about the step and does not hold yet.

    A step is described once per call: ``describe_step`` answers one line for a step that has a tool of its own
    among ``tools`` or that a message of this run describes, and a refused step gets its description only when
    neither holds. What is told with a kind of step alone follows a reply about that step, once per run: where a
    new catalog table may go, and the formula functions for a run whose system prompt leaves them out. Those
    follow the first step that writes a formula, placed or changed, also when it is accepted
    (:func:`_wrote_formula`): a formula written from memory can pass every check and still give a wrong result, such
    as a date in another form that becomes missing.
    """
    told = [m.content for m in session.messages if m.role != "system"]
    if call.name == step_menu.DESCRIBE_STEP and result.status != "rejected":
        again = step_menu.held(str((call.arguments or {}).get("node_type") or ""), tools, told)
        if again:
            said = f"status: {result.status} | {again}"
    elif result.status == "rejected":
        whole = frozenset(t.name.removeprefix(_ADD_PREFIX) for t in tools if t.name.startswith(_ADD_PREFIX))
        how = step_menu.help_after(call.name, told, whole)
        if how:
            said = f"{said}\n{how}"
    wrote = _wrote_formula(call, result) or result.refusal_reason == "formula_validation"
    step = _step_of(call, result) or ("formula" if wrote else None)
    for more in told_with_step(session, step):
        if not any(more in (text or "") for text in (said, *(m.content for m in session.messages))):
            said = f"{said}\n{more}"
    return said


def _newly_stranded(session: sessions.AgentSession, flow: FlowGraph, told: set[int]) -> str | None:
    """One line for the model naming the steps its staged work now leaves without an input and that
    it was not told of yet (``told`` is updated), else ``None``."""
    try:
        stranded = diff_module.stranded_steps(flow, diff_module.bundle_staged_results(session.staged_results))
    except Exception:  # noqa: BLE001
        return None
    new = [node_id for node_id in stranded if node_id not in told]
    told.clear()
    told.update(stranded)
    if not new:
        return None
    named = ", ".join(f"node {node_id}" for node_id in new)
    return (
        f"note: {named} now has no input, or fewer than it needs, so a run leaves it out or fails on it. "
        "If a later step of yours connects it again, go on; otherwise delete it with "
        "flowfile.graph.delete_node when it is no longer needed, or connect it to the step it should read from."
    )


async def run_planner_session(
    *,
    session: sessions.AgentSession,
    flow: FlowGraph,
    provider: Provider,
    max_tokens: int = DEFAULT_MAX_TOKENS,
    max_retries_per_step: int = DEFAULT_MAX_RETRIES_PER_STEP,
    usage: dict[str, int] | None = None,
) -> AsyncIterator[PlannerEvent]:
    """Drive a planner session to completion / pause / failure.

    Pure async generator. **Never raises** — every failure becomes an
    ``error`` / ``tool_call_rejected`` / ``drift_detected`` / ``abort``
    event with a stable shape. The caller (``agent_routes.py``) wraps
    the generator in SSE; tests consume the raw events.

    Mutations to the in-memory ``session`` (status, step_count,
    staged_results, messages, drift_detail, diff_id, rationale) are
    in-place — callers can inspect the session after the generator
    exhausts. The disk-persistence layer mirrors these fields verbatim.

    Every model call goes through :func:`~flowfile_core.ai.call.ask_model`;
    ``usage`` sums the run's calls and tokens.
    """
    try:
        async for event in _run_planner_loop(
            session=session,
            flow=flow,
            provider=provider,
            max_tokens=max_tokens,
            max_retries_per_step=max_retries_per_step,
            usage=usage,
        ):
            yield _with_progress(event, session)
    except Exception as exc:  # noqa: BLE001 — last-resort safety net
        logger.exception("run_planner_session crashed unexpectedly")
        try:
            session.status = "failed"
            session.touch()
        except Exception:
            pass
        yield PlannerEvent(event="error", payload={"message": f"planner crashed: {exc}"})


async def _run_planner_loop(
    *,
    session: sessions.AgentSession,
    flow: FlowGraph,
    provider: Provider,
    max_tokens: int,
    max_retries_per_step: int,
    usage: dict[str, int] | None,
) -> AsyncIterator[PlannerEvent]:
    # ``aborted`` is honored as an early-exit (the abort route flips
    # status to ``aborted`` between iterations). Same for ``running``
    # (normal start), ``paused_drift`` (resume after drift detection),
    # ``paused_user_action`` (cold-start re-attach), and ``completed`` /
    # ``awaiting_user_input`` (post-completion followup re-entry).
    if session.status == "aborted":
        yield PlannerEvent(event="abort", payload={"session_id": session.session_id})
        return
    if session.status not in (
        "running",
        "paused_drift",
        "paused_user_action",
        "completed",
        "awaiting_user_input",
    ):
        yield PlannerEvent(
            event="error",
            payload={"message": f"cannot run session in status {session.status!r}"},
        )
        return

    if session.status in ("completed", "awaiting_user_input"):
        # Post-completion followup re-entry. The route already appended
        # the synthetic ``user`` / ``tool`` message that drives the next
        # planner turn; everything we do here is housekeeping so the
        # resumed run starts from a clean slate:
        #
        # * **Re-snapshot the graph.** The user may have mutated the
        #   canvas between completion and the followup, so we capture a
        #   fresh baseline. The very next ``detect_drift`` round compares
        #   against this; if drift fires, the loop pauses exactly like a
        #   mid-run mutation would.
        # * **Drop the prior diff bookkeeping.** ``staged_results`` /
        #   ``staged_node_ids`` / ``diff_id`` reflect the *previous* round
        #   (rejected, abandoned, or never-bundled). Keeping them would
        #   double-count node ids in ``_allocate_node_id`` and re-bundle
        #   already-rejected ops on the next ``complete``.
        # * **Reset retry / drift bookkeeping.** ``rationale`` is rebuilt
        #   from the next assistant turn; ``last_assistant_text`` was
        #   used by question-detection on the prior completion and is no
        #   longer authoritative.
        was_completion = session.status
        session.snapshot = sessions.capture_graph_snapshot(flow)
        session.staged_results = []
        session.staged_node_ids = []
        session.withdrawn_node_ids = []
        session.diff_id = None
        session.rationale = None
        session.drift_detail = None
        session.pause_reason = None
        session.last_assistant_text = None
        # A followup is a new goal — clear the plan ledger so stale pending
        # steps can't mis-nudge. (``/resume`` paths keep it: same goal, new
        # snapshot.)
        plan_ledger.reset_plan_ledger(session)
        session.status = "running"
        session.touch()
        yield PlannerEvent(
            event="info",
            payload={
                "message": "followup; re-snapshotted graph",
                "previous_status": was_completion,
            },
        )

    if session.status == "paused_user_action":
        # Cold-start resume. The previous SSE stream is dead and an
        # arbitrary amount of time has passed. Re-snapshot, clear the
        # pause reason, flip to running. We don't revalidate
        # staged_results eagerly here — the subsequent drift_detect run
        # will surface any missing upstream as a paused_drift event (and
        # that path already owns
        # ``revalidate_staged_results_against_live``).
        session.snapshot = sessions.capture_graph_snapshot(flow)
        session.pause_reason = None
        session.status = "running"

    if session.status == "paused_drift":
        # Resume after drift — re-snapshot so subsequent drift_detect compares against fresh state.
        session.snapshot = sessions.capture_graph_snapshot(flow)
        session.drift_detail = None
        session.pause_reason = None
        session.status = "running"

        # Staged_results hygiene. Drop entries whose node_id now
        # collides with a live node (user manually added one mid-pause)
        # or whose upstream references an id that no longer exists (user
        # deleted the upstream). One audit row per drop so the cause is
        # diagnosable post-hoc. ``awaiting_user`` is reserved-but-unused
        # today, so we only thread hygiene through the paused_drift path.
        _, dropped = sessions.revalidate_staged_results_against_live(session, flow)
        for entry, reason in dropped:
            try:
                audit_module.record_event(
                    audit_module.AuditEvent(
                        session_id=session.session_id,
                        user_id=session.user_id,
                        tool_name="internal.staged_drop_on_resume",
                        flow_id=session.flow_id,
                        result_status="error",
                        error=f"staged_drop_on_resume:{reason}",
                        tool_args={
                            "__planner_meta__": {
                                "dropped_tool_name": entry.tool_name,
                                "dropped_payload": entry.staged_node_payload,
                                "dropped_audit_id": entry.audit_id,
                                "reason": reason,
                                "live_node_ids_at_resume": sorted(_collect_live_node_ids(flow)),
                            }
                        },
                    )
                )
            except Exception:  # noqa: BLE001 — audit-side errors must not crash the loop
                logger.warning("audit.record_event failed for staged_drop_on_resume", exc_info=False)
        if dropped:
            yield PlannerEvent(
                event="info",
                payload={
                    "message": "resumed; dropped stale staged entries",
                    "dropped_count": len(dropped),
                    "drop_reasons": [reason for _, reason in dropped],
                },
            )

        session.touch()
        yield PlannerEvent(
            event="info",
            payload={"message": "resumed; re-snapshotted graph"},
        )

    if session.staged_results:
        await asyncio.to_thread(_take_kept, session, flow)
    dry_run_cache = DryRunCache()
    run_budget = ZeroRowBudget()
    retries_for_step = 0
    # Set when a tool call is rejected this step; routes prose-only
    # follow-ups through the retry budget instead of breaking silently.
    step_had_rejection = False
    # Counts connect→add-join pivots so a pathological re-pick-connect loop
    # can't spin past the cap (see ``_MAX_CONNECT_JOIN_PIVOTS``).
    connect_join_pivots = 0
    no_change_pivots = 0
    # The last refusal's words, for the closing sentence when the tries at a step are used up.
    last_refusal: str | None = None
    # Steps of the canvas the model was already told its staged work leaves without an input.
    stranded_told: set[int] = set()
    # Plan-ledger stall nudges. Loop-local and re-armed to 0 at every
    # ``record_completed_op`` site, so the cap (``_MAX_PLAN_NUDGES``) is
    # per-stall, not per-session.
    plan_nudges = 0
    # Set when the round just ended went to the plan's next add without classify; read by the next reply.
    followed_plan_step = False

    if not session.messages:
        session.messages = await asyncio.to_thread(_build_initial_messages, flow, session)

    if session.surface in _STAGED_STATE_MACHINE_SURFACES:
        yield PlannerEvent(event="started", payload={"path": "staged", "session_id": session.session_id})

    while True:
        if session.step_count >= session.max_steps:
            yield await _stop(session, "max_steps reached", flow, run_budget, max_steps=session.max_steps)
            return

        if session.status == "aborted":
            yield PlannerEvent(
                event="abort",
                payload={"session_id": session.session_id},
            )
            return

        # Drift check before every dispatch. ``staged_node_ids``
        # excludes the agent's own staged additions from the
        # external-added bucket so the planner doesn't self-pause on its
        # own work.
        drift = sessions.detect_drift(
            flow,
            session.snapshot,
            agent_staged_node_ids=set(session.staged_node_ids),
        )
        if drift is not None:
            session.status = "paused_drift"
            session.drift_detail = drift
            session.pause_reason = "graph_changed"
            session.touch()
            yield PlannerEvent(
                event="drift_detected",
                payload={"drift": drift.model_dump(), "session_id": session.session_id},
            )
            yield PlannerEvent(
                event="paused",
                payload={"reason": "graph_changed", "session_id": session.session_id},
            )
            return

        current_surface = _resolve_current_surface(session)

        # The one tool selection of this turn: the provider gets it and the system prompt describes it.
        try:
            tool_catalog, dyn_err = turn_tools(session, flow)
        except KeyError as exc:
            session.status = "failed"
            session.touch()
            yield PlannerEvent(event="error", payload={"message": f"unknown surface: {exc}"})
            return
        if dyn_err is not None:
            session.status = "failed"
            session.touch()
            yield PlannerEvent(event="error", payload={"message": dyn_err})
            return

        # Refresh the system prompt for the current stage. The first
        # iteration's system prompt was set in ``_build_initial_messages``;
        # subsequent stage advances need a re-render so the LLM sees the
        # right per-stage suffix and (at fill_settings) the picked type's
        # single-node block. The helper also slims the user message at
        # fill_settings to drop the full subgraph noise — passing
        # ``flow`` lets it resolve the picked upstream's predicted
        # schema for the focused mini-prompt.
        await asyncio.to_thread(_refresh_system_prompt_for_stage, session, flow, tool_catalog)

        # --- Provider call ---
        # Pass surface/session_id/user_id through so the prompt log
        # (FLOWFILE_AI_LOG_PROMPTS=true) tags each entry with the stage
        # the call came from. Without this, every planner entry lands as
        # ``surface=null`` and you can't grep by stage post-hoc.
        staged = session.surface in _STAGED_STATE_MACHINE_SURFACES
        try:
            response = await ask_model(
                provider,
                _history_for_call(_with_chat_once(session)) if staged else _with_chat_once(session),
                surface=current_surface,
                user_id=session.user_id,
                usage=usage,
                max_tokens=max_tokens,
                tools=tool_catalog,
                session_id=session.session_id,
            )
        except Exception as exc:  # noqa: BLE001 — collapse to a stable reason
            logger.warning("planner provider call failed: %s", exc)
            yield await _stop(session, f"provider error: {exc}", flow, run_budget)
            return

        taken_from_plan, followed_plan_step = followed_plan_step, False
        assistant_text = response.content or ""
        if assistant_text:
            session.last_assistant_text = assistant_text
        assistant_msg = Message(
            role="assistant",
            content=assistant_text or None,
            tool_calls=list(response.tool_calls) if response.tool_calls else None,
        )
        session.messages.append(assistant_msg)

        tool_calls = list(response.tool_calls or [])
        # The staged surfaces take one step per reply; the rest of a parallel reply leaves the history too.
        if len(tool_calls) > 1 and session.surface in _STAGED_STATE_MACHINE_SURFACES:
            tool_calls = tool_calls[:1]
            session.messages[-1] = Message(role="assistant", content=assistant_text or None, tool_calls=tool_calls)

        # Last-resort text-JSON recovery for small models that emit the
        # function call as content prose instead of via the
        # function-calling API. Applied at ALL agent_staged stages —
        # llama-3.3-8b can fail this way at stage 0 too, not just stage
        # 3. The "exactly one match" + "name must be in
        # expected_tool_names" rules in ``_recover_textual_tool_call``
        # are sufficient to defend against the after-add summary pattern
        # (multiple distinct tool names → declines).
        if not tool_calls and assistant_text and session.surface in _STAGED_STATE_MACHINE_SURFACES:
            expected_names = {t.name for t in tool_catalog}
            recovered = _recover_textual_tool_call(assistant_text, expected_names)
            if recovered is not None:
                tool_calls = [recovered]
                # Patch the assistant message we just appended so the
                # provider sees a coherent history on subsequent rounds
                # — the recovered tool_call gets paired with a
                # ``role="tool"`` reply downstream, which requires the
                # corresponding tool_calls to have appeared on the
                # prior assistant turn.
                session.messages[-1] = Message(
                    role="assistant",
                    content=assistant_text or None,
                    tool_calls=[recovered],
                )
                logger.info(
                    "planner.staged session=%s recovered_text_json_tool_call tool=%s stage=%s",
                    session.session_id[:8],
                    recovered.name,
                    session.stage,
                )

        # A plan written as text instead of through ``emit_plan`` is read as the plan.
        if (
            not tool_calls
            and session.surface in _STAGED_STATE_MACHINE_SURFACES
            and session.stage == "plan"
            and plan_ledger.parse_plan_steps(assistant_text)
        ):
            text_plan = ToolCall(
                id=f"text-plan-{session.step_count}",
                name=_EMIT_PLAN_NAME,
                arguments={"plan": assistant_text, "rationale": ""},
            )
            tool_calls = [text_plan]
            session.messages[-1] = Message(role="assistant", content=assistant_text, tool_calls=[text_plan])

        # Surface prose-only turns as a ``thinking`` event. Suppressed
        # mid-recovery (after a rejection) to hide the model's apologetic
        # self-correction from the user-facing chat trail.
        if assistant_text and not tool_calls and not step_had_rejection:
            yield PlannerEvent(event="thinking", payload={"text": assistant_text})

        if not tool_calls:
            # Words in place of the planned step's call are read as at classify: nudge, question or end.
            if taken_from_plan and not step_had_rejection:
                sessions.reset_stage_state(session)
            # A question to the user after a refusal is not a failed attempt: the run waits for the answer.
            if (
                session.surface in _STAGED_STATE_MACHINE_SURFACES
                and step_had_rejection
                and assistant_text.strip().endswith("?")
            ):
                sessions.reset_stage_state(session)
                break
            # Mandatory stages can't legitimately emit zero tool calls;
            # neither can a classify round mid-rejection-recovery. Both
            # route through the retry budget. Other classify rounds keep
            # the legacy break (op_kind="other" termination).
            if session.surface in _STAGED_STATE_MACHINE_SURFACES and (
                session.stage in _MANDATORY_TOOL_CALL_STAGES or step_had_rejection
            ):
                retries_for_step += 1
                if retries_for_step >= max_retries_per_step:
                    if step_had_rejection:
                        err_message = "its last step was refused and it sent no corrected one"
                        why = _first_line(last_refusal)
                        if why:
                            err_message = f"{err_message} ({why.rstrip('.')})"
                    else:
                        err_message = (
                            f"the model answered in words where a step was expected, {max_retries_per_step} times "
                            "in a row"
                        )
                    yield await _stop(session, err_message, flow, run_budget, explained=True)
                    return
                if step_had_rejection:
                    reminder = (
                        "A tool call earlier in this step was rejected and "
                        "your follow-up was prose-only. Either emit a "
                        "corrected tool call now, or call "
                        '``classify_intent`` with ``op_kind="other"`` to '
                        "end the turn. Do not narrate apologies; just "
                        "decide and emit."
                    )
                else:
                    expected_tool = next(iter(t.name for t in tool_catalog), "the available tool")
                    reminder = (
                        f"Your previous response was prose only — no function "
                        f"call. You MUST call ``{expected_tool}`` via the "
                        f"function-calling API to advance. Do not write the "
                        f"call as text in your response; emit a real tool "
                        f"call with the correct arguments."
                    )
                session.messages.append(Message(role="user", content=reminder))
                yield PlannerEvent(
                    event="retry",
                    payload={
                        "attempt": retries_for_step,
                        "max": max_retries_per_step,
                    },
                )
                continue
            # Point A — host plan-ledger nudge. When the model stalls (no
            # tool call) at classify but the ledger still has pending steps,
            # nudge it to continue instead of terminating. The exemption is
            # deliberately narrow: a genuine pre-work clarifying question
            # (looks like a question AND nothing staged/applied yet) still
            # reaches ``awaiting_user_input``; once work has started,
            # "would you like me to continue?"-style stalls get nudged.
            # Bounded by ``_MAX_PLAN_NUDGES`` per stall (re-armed on each
            # completed op); a second consecutive stall falls through to the
            # legacy break. No ``step_count`` bump (matches the retry path) —
            # the nudge cap plus op rounds consuming budget bound termination.
            if (
                session.surface in _STAGED_STATE_MACHINE_SURFACES
                and session.stage == "classify"
                and plan_ledger.has_pending_steps(session)
                and plan_nudges < _MAX_PLAN_NUDGES
                and not (
                    _looks_like_question(assistant_text) and not session.staged_results and not session.applied_results
                )
            ):
                plan_nudges += 1
                session.messages.append(Message(role="user", content=plan_ledger.build_plan_nudge(session)))
                yield PlannerEvent(
                    event="info",
                    payload={
                        "message": "plan has pending steps; prompting the model to continue",
                        "session_id": session.session_id,
                    },
                )
                continue
            break  # legacy "LLM is done" termination

        any_succeeded_this_round = False
        # Set when classify answered ``other`` with nothing left to nudge or verify: its words close the run.
        end_after_round = False

        # Capture the assistant preamble that landed alongside this
        # turn's tool calls; it's the natural-language "what this step
        # does" that the planner.md prompt asks the model to emit.
        # Shared across every tool call in this round (the model writes
        # one preamble per turn, even when it ends up emitting multiple
        # calls). Falls back to ``None`` when the model skipped the
        # preamble — the per-call ``arg_summary`` covers the rendering
        # gap.
        rationale_for_round = _capture_rationale(assistant_text)

        for asked in tool_calls:
            tc = step_menu.as_add(asked)
            op_kind = _classify_op_kind(tc.name)
            # Rationale only attaches to user-facing ops. Meta ops are LLM-internal
            # routing and the UI hides them; if the model wrote a preamble for a
            # round whose only call is meta, that preamble belongs to whatever
            # *next* round of work the meta call is selecting for, not to the
            # meta call itself.
            rationale = rationale_for_round if op_kind != "meta" else None
            arg_summary = _arg_summary(tc.name, tc.arguments or {})

            yield PlannerEvent(
                event="tool_call_proposed",
                payload={
                    "id": tc.id,
                    "name": tc.name,
                    "arguments": tc.arguments,
                    "op_kind": op_kind,
                    "rationale": rationale,
                    "arg_summary": arg_summary,
                },
            )

            # Inject planner-managed args for add_* dispatches
            tool_args: dict[str, Any] = dict(tc.arguments) if tc.arguments else {}
            # A call the flow has nothing for yet (read per call: a source staged earlier in this reply counts).
            unavailable = availability.refusal(tc.name, tool_args, flow_state(flow, session))
            if unavailable is not None:
                step_had_rejection = True
                last_refusal = unavailable
                session.messages.append(
                    Message(
                        role="tool",
                        tool_call_id=tc.id,
                        name=asked.name,
                        content=f"status: rejected | refusal: not_available | detail: {unavailable}",
                    )
                )
                yield PlannerEvent(
                    event="tool_call_rejected",
                    payload={
                        "id": tc.id,
                        "name": tc.name,
                        "reason": "not_available",
                        "detail": unavailable,
                        "op_kind": op_kind,
                        "rationale": rationale,
                        "arg_summary": arg_summary,
                    },
                )
                continue
            # At fill_settings on agent_staged, the LLM-facing tool
            # spec exposes only the inner-input shape (e.g.
            # ``GroupByInput``: top-level ``agg_cols``) for single-input
            # node types. The executor's settings validation expects the
            # full Pydantic envelope
            # (``NodeGroupBy.groupby_input.agg_cols``), so wrap the
            # LLM's args under the resolved field name before the
            # existing flow_id / node_id injection runs. Multi-field
            # types fall back to the flat-stripped spec (no wrap needed).
            if (
                session.surface in _STAGED_STATE_MACHINE_SURFACES
                and session.stage == "fill_settings"
                and tc.name.startswith(_ADD_PREFIX)
            ):
                picked_type = tc.name.removeprefix(_ADD_PREFIX)
                # Auto-coerce the formula bare-string shape before the
                # inner-input wrap runs. The LLM emits
                # ``{"function": "<expression>"}`` (one key, value is
                # the formula text) when it confuses the inner
                # ``function`` STRING field with the outer ``function``
                # OBJECT wrapper. Coerce to the proper FunctionInput
                # envelope so the wrap can proceed normally.
                if picked_type == "formula":
                    tool_args = _coerce_formula_bare_string_args(tool_args, user_prompt=session.words_newest_first())
                inner_field = get_staged_fill_inner_field_name(picked_type)
                # Wrap inner-shape args under the canonical envelope
                # field name. Stronger outer-envelope detection than the
                # naive ``inner_field in tool_args``: the value at
                # ``inner_field`` must be a dict OR a JSON-encoded string
                # that parses to a dict (the universal unwrap will
                # handle the latter at the executor seam). A bare scalar
                # (e.g. FunctionInput's inner ``function`` STRING that
                # the LLM mistakenly placed at the wrapper level for
                # formula) is collision noise and SHOULD be wrapped.
                already_wrapped = (
                    inner_field is not None
                    and inner_field in tool_args
                    and _looks_like_outer_envelope_value(tool_args.get(inner_field))
                )
                if inner_field is not None and not already_wrapped:
                    inner_args = {
                        k: v
                        for k, v in tool_args.items()
                        if k not in {"flow_id", "node_id", "upstream_node_ids", "right_input_node_id"}
                    }
                    tool_args = {
                        k: v
                        for k, v in tool_args.items()
                        if k in {"flow_id", "node_id", "upstream_node_ids", "right_input_node_id"}
                    }
                    tool_args[inner_field] = inner_args
            # Capture provenance: did the LLM emit ``node_id`` itself,
            # or did the planner allocate? Both values flow into
            # audit_meta so the audit row alone shows whether a
            # self-loop traced back to an LLM hallucination or a planner
            # allocation collision.
            llm_provided_node_id: int | None = None
            allocated_node_id: int | None = None
            if tc.name.startswith(_ADD_PREFIX):
                raw_llm_id = tool_args.get("node_id")
                if isinstance(raw_llm_id, int):
                    llm_provided_node_id = raw_llm_id
                tool_args.setdefault("flow_id", session.flow_id)
                if "node_id" not in tool_args:
                    tool_args["node_id"] = _allocate_node_id(flow, session)
                    raw_allocated = tool_args.get("node_id")
                    if isinstance(raw_allocated, int):
                        allocated_node_id = raw_allocated

            insertion_context, ambiguous_detail = _resolve_insertion_context(session, tc, flow)

            # Build audit_meta for instrumentation. Rides on
            # tool_args["__planner_meta__"] in the persisted audit row.
            # Always populated for add_* calls (success or rejected) so
            # any future self-loop is diagnosable from the audit row alone.
            audit_meta: dict[str, Any] | None = None
            if tc.name.startswith(_ADD_PREFIX):
                audit_meta = {
                    "allocated_node_id": allocated_node_id,
                    "llm_provided_node_id": llm_provided_node_id,
                    "resolved_upstream_node_ids": list(insertion_context.upstream_node_ids or []),
                    "right_input_node_id": insertion_context.right_input_node_id,
                    "live_node_ids_at_stage": sorted(_collect_live_node_ids(flow)),
                    "staged_node_ids_at_stage": list(session.staged_node_ids),
                }
            elif tc.name == "flowfile.graph.connect":
                # Pre-filter source-only staged ids so the executor's
                # ``unrequested_wire_to_live`` backstop can refuse
                # wires from freshly-staged source nodes into
                # pre-existing live nodes. The list is snapshot-at-
                # stage so any later acceptance of the diff (which
                # transitions ids from staged → live) naturally
                # disables the guard on subsequent rounds.
                staged_source_node_ids: list[int] = []
                for entry in session.staged_results:
                    if not entry.tool_name.startswith(_ADD_PREFIX):
                        continue
                    entry_node_type = entry.tool_name.removeprefix(_ADD_PREFIX)
                    if classify_node_type(entry_node_type) != "source":
                        continue
                    entry_nid = sessions._entry_node_id(entry)
                    if isinstance(entry_nid, int):
                        staged_source_node_ids.append(entry_nid)
                audit_meta = {
                    "live_node_ids_at_stage": sorted(_collect_live_node_ids(flow)),
                    "staged_node_ids_at_stage": list(session.staged_node_ids),
                    "staged_source_node_ids_at_stage": staged_source_node_ids,
                    "staged_modified_node_ids_at_stage": [
                        entry.staged_node_payload.get("node_id")
                        for entry in session.staged_results
                        if entry.tool_name == "flowfile.graph.update_node_settings"
                    ],
                }

            # Universal self-loop invariant guard. Catches all three
            # plausible upstream causes (LLM-provided collision, stale
            # staged_results post-resume, live-graph drift). When it
            # fires, treat as ``tool_call_rejected`` with refusal_reason
            # ``self_loop_prevented``; counts toward the retry budget;
            # writes its own audit row (we never reach
            # execute_tool_call, which is what would otherwise persist
            # the audit).
            if tc.name.startswith(_ADD_PREFIX):
                proposed = tool_args.get("node_id")
                if isinstance(proposed, int):
                    self_loop_detail = _check_self_loop(proposed, insertion_context)
                    if self_loop_detail is not None:
                        audit_id_for_event: int | None = None
                        try:
                            audit_row = audit_module.record_event(
                                audit_module.AuditEvent(
                                    session_id=session.session_id,
                                    user_id=session.user_id,
                                    tool_name=tc.name,
                                    flow_id=session.flow_id,
                                    result_status="rejected",
                                    error=self_loop_detail,
                                    tool_args={
                                        **(safety.redact_secrets(tool_args) if tool_args else {}),
                                        "__planner_meta__": audit_meta,
                                    },
                                )
                            )
                            audit_id_for_event = audit_row.id if audit_row is not None else None
                        except Exception:  # noqa: BLE001 — audit must not crash the loop
                            logger.warning("audit.record_event failed for self_loop_prevented", exc_info=False)

                        last_refusal = self_loop_detail
                        # Feed the rejection back to the LLM so it can correct on retry.
                        session.messages.append(
                            Message(
                                role="tool",
                                tool_call_id=tc.id,
                                name=asked.name,
                                content=f"status: rejected | refusal: self_loop_prevented | detail: {self_loop_detail}",
                            )
                        )
                        yield PlannerEvent(
                            event="tool_call_rejected",
                            payload={
                                "id": tc.id,
                                "name": tc.name,
                                "reason": "self_loop_prevented",
                                "detail": self_loop_detail,
                                "op_kind": op_kind,
                                "rationale": rationale,
                                "arg_summary": arg_summary,
                                "audit_id": audit_id_for_event,
                            },
                        )
                        continue

            # Count prior staged adds anchored at the same upstream so
            # fan-outs stack vertically rather than overlap. ``add_*``
            # calls only; non-add ops aren't laid out. Also build a
            # position map for in-batch staged-but-unapplied upstreams so
            # the executor's resolver can anchor chained adds (filter →
            # sort) onto the prior staged add — which by definition
            # isn't in ``flow.nodes`` yet.
            if tc.name.startswith(_ADD_PREFIX):
                staged_offset_index = _count_prior_staged_with_same_upstream(
                    session, insertion_context.upstream_node_ids
                )
                extra_upstream_positions: dict[int, tuple[float, float]] | None = (
                    _collect_staged_upstream_positions(session) or None
                )
            else:
                staged_offset_index = 0
                extra_upstream_positions = None
            # Staged-but-not-yet-applied upstream schemas. Threaded
            # through every dispatch (add_* AND update_node_settings) so
            # the predictor's Tier 0a sees them and stops emitting
            # *"upstream not found"* warnings for nodes the agent staged
            # earlier in the same session.
            extra_upstream_schemas: dict[int, Any] | None = (
                await asyncio.to_thread(_collect_staged_upstream_schemas, session, flow, run_budget=run_budget) or None
            )
            # The session's own staged steps: one of them may be read, changed or withdrawn like a step of the canvas.
            staged_steps = _staged_steps(session)

            # A staged add has an id but no live node yet. Share only the masked values already
            # offered for this session, never fetch a new table on the strength of a proposed id.
            staged_samples = None
            if op_kind == "schema":
                staged_samples = {
                    nid: _staged_upstream_samples(session, entry.staged_node_payload)
                    for entry in session.staged_results
                    if entry.tool_name.startswith(_ADD_PREFIX)
                    and (nid := _payload_node_id(entry.staged_node_payload)) is not None
                }

            # ``agent_live`` applies LIVE to the canvas
            # (mode="apply"), then runs a post-apply observation (real
            # subgraph run in Performance / schema-eval in Development)
            # and feeds the runtime outcome back to the LLM.
            # ``agent_staged`` + ``agent_complex`` stay on mode="stage" —
            # they bundle the staged ops into a diff for batch user
            # review at the end.
            # In Live the node policy decides per call; what it does not apply goes into the closing diff.
            dispatch_mode: str = (
                "apply"
                if session.surface == "agent_live"
                and node_policy.live_choice(flow, tc.name, tool_args, insertion_context, words=session.person_words())
                == "apply"
                else "stage"
            )
            # Dispatch — execute_tool_call is meant to never raise (returns rejected
            # result instead) but we wrap defensively. Offload to a worker
            # thread: the apply path runs ``flow.add_<node_type>(settings)``
            # which can fall through ``_predicted_data_getter`` into a
            # synchronous worker request (e.g. explore_data's
            # ``analysis_preparation`` calls ``get_number_of_records`` on a
            # predicted-empty frame, which dispatches to ``ExternalDfFetcher``
            # with ``wait_on_completion=True``). That sync HTTP/websocket
            # call must not run on the FastAPI event loop or the worker's
            # completion frames pile up against an unread socket and the
            # whole core process freezes.
            live_step = None
            try:
                result, live_step = await asyncio.to_thread(
                    _dispatch_tool_call,
                    flow_id=session.flow_id,
                    tool_name=tc.name,
                    tool_args=tool_args,
                    insertion_context=insertion_context,
                    session_id=session.session_id,
                    user_id=session.user_id,
                    mode=dispatch_mode,  # type: ignore[arg-type]
                    flow=flow,
                    dry_run_cache=dry_run_cache,
                    run_budget=run_budget,
                    llm_provided_node_id=llm_provided_node_id,
                    audit_meta=audit_meta,
                    staged_offset_index=staged_offset_index,
                    extra_upstream_positions=extra_upstream_positions,
                    extra_upstream_schemas=extra_upstream_schemas,
                    staged_samples=staged_samples,
                    send_values=session.send_values,
                    kept_columns=session.kept_columns,
                    staged_steps=staged_steps,
                    staged_changes=_staged_changes(session),
                    staged_inputs=staged_inputs(session, flow),
                )
            except Exception as exc:  # noqa: BLE001 — defence in depth
                logger.exception("tool dispatch raised; treating as rejected")
                tool_msg = Message(
                    role="tool",
                    tool_call_id=tc.id,
                    name=asked.name,
                    content=data_rule.without_names(f"dispatch raised: {exc}", session.kept_columns),
                )
                session.messages.append(tool_msg)
                last_refusal = data_rule.without_names(str(exc), session.kept_columns)
                yield PlannerEvent(
                    event="tool_call_rejected",
                    payload={
                        "id": tc.id,
                        "name": tc.name,
                        "reason": "exception",
                        "detail": str(exc),
                        "op_kind": op_kind,
                        "rationale": rationale,
                        "arg_summary": arg_summary,
                    },
                )
                continue

            await asyncio.to_thread(_take_kept, session, flow, result)

            # Feed the result back into the conversation so the LLM can correct on retry
            said = _summarise_result_for_llm(result)
            # how a kind of step is set up holds nothing of the flow, and a masked field name could not be filled in
            if tc.name != step_menu.DESCRIBE_STEP:
                said = data_rule.without_names(said, session.kept_columns)
            tool_msg = Message(
                role="tool",
                tool_call_id=tc.id,
                name=asked.name,
                content=said,
            )
            if session.surface == "agent_complex":
                tool_msg.content = _with_step_help(session, tc, result, tool_catalog, tool_msg.content)
            session.messages.append(tool_msg)
            # rows a preview read went to the model, so the run's record counts them
            session.rows_observed += int(result.extra.get("sample_rows") or 0)
            staged_source = result.staged_node_payload or staged_steps.get(result.node_id)
            await asyncio.to_thread(_note_staged_source, session, staged_source, result)

            if result.status == "rejected":
                step_had_rejection = True
                # As the model read it: a column kept from AI is not named in the closing sentence either.
                last_refusal = data_rule.without_names(
                    result.refusal_detail_short or result.refusal_detail or "", session.kept_columns
                )
                yield PlannerEvent(
                    event="tool_call_rejected",
                    payload={
                        "id": tc.id,
                        "name": tc.name,
                        "reason": result.refusal_reason or "rejected",
                        "detail": result.refusal_detail or "",
                        "op_kind": op_kind,
                        "rationale": rationale,
                        "arg_summary": arg_summary,
                    },
                )
                # Escape the single_stage_op connect trap: a connect whose
                # target is a source / does not exist can only be "fixed" by
                # ADDING a join — but single_stage_op exposes no add tool.
                # Reset to classify with a steer so the agent can pivot.
                if connect_join_pivots < _MAX_CONNECT_JOIN_PIVOTS and _should_pivot_connect_to_add_join(
                    session, tc.name, result.refusal_reason
                ):
                    connect_join_pivots += 1
                    prev_stage = session.stage
                    sessions.reset_stage_state(session)
                    session.messages.append(
                        Message(
                            role="user",
                            content=_build_join_pivot_steer(tc.arguments or {}, result.refusal_reason),
                        )
                    )
                    # The pivot IS forward progress (the state machine
                    # advanced and the agent is unblocked) — mark it so the
                    # round doesn't burn the retry budget or emit a spurious
                    # ``retry`` event.
                    any_succeeded_this_round = True
                    _log_stage_transition(
                        session,
                        from_stage=prev_stage,
                        to_stage=session.stage,
                        tool_name=tc.name,
                    )
                    yield PlannerEvent(
                        event="stage_advanced",
                        payload={
                            "from": prev_stage,
                            "to": session.stage,
                            "session_id": session.session_id,
                            "op_kind_meta": "connect_join_pivot",
                        },
                    )
                    yield PlannerEvent(
                        event="info",
                        payload={
                            "message": ("connect targeted a source/missing node; " "pivoting to add a join node"),
                            "session_id": session.session_id,
                        },
                    )
                elif no_change_pivots < _MAX_NO_CHANGE_PIVOTS and _should_pivot_no_change(
                    session, tc.name, result.refusal_reason
                ):
                    # The modify step offers one tool; back at classify the model can change another
                    # setting, add a step, or end with a sentence saying the step already holds it.
                    no_change_pivots += 1
                    prev_stage = session.stage
                    sessions.reset_stage_state(session)
                    session.messages.append(Message(role="user", content=_build_no_change_steer(tc.arguments or {})))
                    any_succeeded_this_round = True
                    _log_stage_transition(session, from_stage=prev_stage, to_stage=session.stage, tool_name=tc.name)
                    yield PlannerEvent(
                        event="stage_advanced",
                        payload={
                            "from": prev_stage,
                            "to": session.stage,
                            "session_id": session.session_id,
                            "op_kind_meta": "no_change_pivot",
                        },
                    )
                continue

            # ``agent_live`` post-apply observation. The node is
            # already in ``flow.nodes`` (mode="apply"); now observe the
            # runtime outcome and decide whether to commit or auto-undo.
            # On observation failure we delete the just-added node and
            # feed the runtime error back to the LLM as the next round's
            # tool reply, counting toward the per-step retry budget.
            if (
                session.surface == "agent_live"
                and tc.name.startswith(_ADD_PREFIX)
                and result.status in ("applied", "warned")
                and isinstance(result.node_id, int)
            ):
                from flowfile_core.ai.agents.live_observation import (
                    format_observation_block,
                    observe_after_apply,
                )

                live_node_id = result.node_id
                # observe_after_apply is async: Performance mode runs
                # ``flow.trigger_fetch_node`` under the per-flow
                # ``flow_run_lock`` (matching ``routes.trigger_fetch_node_data``)
                # so AI observations are serialised with concurrent UI runs.
                # Both modes offload the synchronous polars / worker IO via
                # ``asyncio.to_thread`` so the SSE generator's event loop
                # stays free.
                obs = await observe_after_apply(flow, live_node_id)
                if obs.output_schema:
                    # the run can tell columns the reply could not predict, a kept one under its new name among them
                    seen = result.model_copy(update={"predicted_output_schema": obs.output_schema})
                    await asyncio.to_thread(_take_kept, session, flow, seen)
                shown_obs = _observation_for_model(obs, session.send_values, session.kept_columns)
                session.rows_observed += len(shown_obs.sample_rows or [])
                obs_block = data_rule.without_names(format_observation_block(shown_obs), session.kept_columns)

                # Append the observation block to the existing tool
                # reply so the LLM sees it on its next round.
                tool_msg.content = (tool_msg.content or "").rstrip() + "\n\n" + obs_block

                if not obs.success:
                    # Auto-undo: retract the just-applied step so the
                    # canvas returns to the last successful state.
                    try:
                        await asyncio.to_thread(_retract_live_step, flow, live_step, live_node_id)
                    except Exception:
                        logger.exception(
                            "agent_live: undo (node=%s) failed",
                            live_node_id,
                        )

                    retries_for_step += 1
                    if retries_for_step >= max_retries_per_step:
                        # The reason may come back to a model as chat history: the error as a model may read it.
                        failed_with = data_rule.error_for_model(
                            obs.error_message or "", session.send_values, session.kept_columns
                        )
                        yield await _stop(
                            session,
                            (
                                f"the step failed {max_retries_per_step} times in a row when it ran "
                                f"({_first_line(failed_with).rstrip('.') or 'no error text'}), so the canvas "
                                "was left at the last state that worked"
                            ),
                            flow,
                            run_budget,
                            explained=True,
                            session_id=session.session_id,
                        )
                        return
                    yield PlannerEvent(
                        event="tool_call_rejected",
                        payload={
                            "id": tc.id,
                            "name": tc.name,
                            "reason": "runtime_error",
                            "detail": obs.error_message,
                            "op_kind": op_kind,
                            "rationale": rationale,
                            "arg_summary": arg_summary,
                        },
                    )
                    continue

                # Observation succeeded — record the applied node
                # and reset the per-step retry budget.
                session.applied_results.append(
                    diff_module.AppliedNodeRecord(
                        tool_name=tc.name,
                        audit_id=result.audit_id,
                        node_id=live_node_id,
                        node_type=tc.name.removeprefix(_ADD_PREFIX),
                        rationale=rationale or "",
                        output_schema=obs.output_schema,
                    )
                )
                retries_for_step = 0
                if live_node_id not in session.staged_node_ids:
                    session.staged_node_ids.append(live_node_id)
                _update_last_added_source(session, tc.name, live_node_id)
                # Record the applied op for the host plan ledger and re-arm
                # the stall-nudge budget — the nudge / progress block count
                # agent_live applied results the same as staged ones.
                plan_ledger.record_completed_op(
                    session,
                    tool_name=tc.name,
                    tool_args=tc.arguments,
                    node_id=live_node_id,
                    applied=True,
                )
                plan_nudges = 0

                # Reset stage so the next round starts a fresh
                # classify→pick→fill cycle (multi-node turns
                # serialize as N×4 rounds, same as agent_staged).
                prev_stage = session.stage
                sessions.reset_stage_state(session)
                _log_stage_transition(
                    session,
                    from_stage=prev_stage,
                    to_stage=session.stage,
                    tool_name=tc.name,
                    completed_op=tc.name,
                )
                yield PlannerEvent(
                    event="tool_call_applied",
                    payload={
                        "id": tc.id,
                        "name": tc.name,
                        "node_id": live_node_id,
                        "output_schema": obs.output_schema,
                        "sample_rows": obs.sample_rows,
                        "op_kind": op_kind,
                        "rationale": rationale,
                        "arg_summary": arg_summary,
                    },
                )
                yield PlannerEvent(
                    event="stage_advanced",
                    payload={
                        "from": prev_stage,
                        "to": session.stage,
                        "completed_op": tc.name,
                        "session_id": session.session_id,
                        "op_kind_meta": "live_apply",
                    },
                )
                planned = _follow_plan_step(session, flow)
                if planned is not None:
                    followed_plan_step = True
                    yield planned
                any_succeeded_this_round = True
                continue

            # Stage transitions on meta tool success. Each meta tool
            # sets a piece of session state and advances the stage; the
            # next loop iteration re-renders the system prompt and
            # exposes the next stage's tool. ``stage_advanced`` is
            # surfaced to the frontend so the agent panel can render the
            # current step ("Step 2/4: picking upstream").

            # Plan stage runs once at session start. The LLM emits a
            # brief markdown plan via ``flowfile.meta.emit_plan``; the
            # planner records the plan, surfaces it in the chat trail,
            # and advances to ``classify`` so the normal state machine
            # takes over.
            if (
                session.surface in _STAGED_STATE_MACHINE_SURFACES
                and tc.name == _EMIT_PLAN_NAME
                and isinstance(result.extra, dict)
            ):
                plan_text = str(result.extra.get("plan") or "").strip()
                rationale = str(result.extra.get("rationale") or "")
                prev_stage = session.stage
                session.stage = "classify"
                # Populate the host plan ledger: parse the numbered plan into
                # a per-round checklist and clear any prior op record. A
                # question-only plan parses to ``[]`` and every ledger gate
                # stays inert.
                session.plan_markdown = plan_text or None
                session.plan_steps = plan_ledger.parse_plan_steps(plan_text)
                session.plan_completed_ops = []
                if session.plan_steps and not session.max_steps_explicit:
                    # Auto-scale only the default budget to plan length, clamped
                    # to the hard cap. A caller-supplied ``max_steps`` is a hard
                    # ceiling (cost cap) and is never raised.
                    session.max_steps = min(
                        MAX_STEPS_HARD_CAP,
                        max(
                            session.max_steps,
                            _PLAN_ROUNDS_PER_STEP * len(session.plan_steps) + _PLAN_BUDGET_SLACK,
                        ),
                    )
                _log_stage_transition(
                    session,
                    from_stage=prev_stage,
                    to_stage=session.stage,
                    tool_name=tc.name,
                )
                yield PlannerEvent(
                    event="stage_advanced",
                    payload={
                        "from": prev_stage,
                        "to": session.stage,
                        "plan": plan_text,
                        "plan_step_count": len(session.plan_steps),
                        "rationale": rationale,
                        "session_id": session.session_id,
                        "op_kind_meta": "plan",
                    },
                )
                planned = _follow_plan_step(session, flow)
                if planned is not None:
                    followed_plan_step = True
                    yield planned
                any_succeeded_this_round = True
                continue

            if (
                session.surface in _STAGED_STATE_MACHINE_SURFACES
                and tc.name == _CLASSIFY_INTENT_NAME
                and isinstance(result.extra, dict)
            ):
                op_kind = result.extra.get("op_kind")
                rationale = str(result.extra.get("rationale") or "")
                prev_stage = session.stage
                # Set when the source-add backstop forces ``other`` this round
                # — the plan ledger must NOT nudge against that decision.
                forced_other_this_round = False
                # Set when the plan-ledger ladder nudges instead of routing
                # ``other`` to verify/terminate (message + info event emitted
                # after the stage_advanced below).
                plan_nudged_at_other = False
                # The backstop's note to the model, sent only when another call follows.
                forced_note: Message | None = None
                if isinstance(op_kind, str) and _should_force_other_after_source_add(session, op_kind):
                    forced_other_this_round = True
                    # The backstop must win over the plan ledger: disarm Point
                    # A for this stall too, or the next round's prose wrap-up
                    # (which the host note below explicitly asks for) would be
                    # nudged as a mid-plan stall — ping-ponging the model
                    # between "wrap up" and "continue". The next completed op
                    # re-arms the nudges via the existing reset-to-0.
                    plan_nudges = _MAX_PLAN_NUDGES
                    src_node_type, src_node_id = session.last_added_source or ("source", 0)
                    op_kind = "other"
                    rationale = (
                        f"Added the {src_node_type} as node {src_node_id}. "
                        f"It stands alone — not wired into your existing flow, "
                        f"because you didn't ask for that. If you want to "
                        f"integrate it, just say so on the next turn (e.g. "
                        f'"now connect node {src_node_id} to ...").'
                    )
                    forced_note = Message(
                        role="user",
                        content=(
                            f"NOTE FROM HOST: Your classify pick "
                            f"(op_kind='{result.extra.get('op_kind')}') was overridden "
                            f"to op_kind='other' because the user's literal "
                            f"request did not name wiring for the new "
                            f"{src_node_type}. The new node is staged "
                            f"standalone. Do NOT emit any further tool "
                            f"calls. Write a brief wrap-up message that "
                            f"acknowledges the {src_node_type} was added "
                            f"as node {src_node_id} standalone — do NOT "
                            f"claim any connection was made."
                        ),
                    )
                if isinstance(op_kind, str):
                    session.picked_op_kind = op_kind  # type: ignore[assignment]
                    if op_kind == "add":
                        session.stage = "pick_type"
                    elif op_kind in ("modify", "delete", "connect", "disconnect"):
                        session.stage = "single_stage_op"
                    elif op_kind == "other":
                        # Point B — ``op_kind="other"`` ladder (additive
                        # reorder). The host plan ledger gets first say:
                        # (1) pending steps + nudges left + not a
                        # source-add-forced ``other`` → nudge, stage stays
                        # ``classify`` (after one nudge, a second ``other``
                        # with a non-empty reason is accepted because the
                        # nudge itself invites ``other`` when steps are
                        # impossible; blank rationale keeps ``_MAX_PLAN_NUDGES``);
                        # (2) else the opt-in verify gate;
                        # (3) else the legacy stay-at-classify termination.
                        other_nudge_limit = 1 if rationale.strip() else _MAX_PLAN_NUDGES
                        if (
                            session.surface in _STAGED_STATE_MACHINE_SURFACES
                            and plan_ledger.has_pending_steps(session)
                            and plan_nudges < other_nudge_limit
                            and not forced_other_this_round
                        ):
                            plan_nudges += 1
                            plan_nudged_at_other = True
                        elif session.verify_plan_completion and not session.verify_round_consumed:
                            # Opt-in verify-completion gate. One extra LLM
                            # round at ``verify_completion`` confirms the
                            # plan is done before the loop terminates. The
                            # one-shot ``verify_round_consumed`` guard (set
                            # in the verify-result handler below) prevents
                            # ping-pong if a follow-up classify also picks
                            # ``op_kind="other"``.
                            session.stage = "verify_completion"
                        elif rationale.strip():
                            # Nothing left to nudge or verify: the rationale is the closing reply.
                            end_after_round = True
                        else:
                            # An empty rationale stays at classify so one more call can write the reply.
                            session.stage = "classify"
                if forced_note is not None and not end_after_round:
                    session.messages.append(forced_note)
                _log_stage_transition(
                    session,
                    from_stage=prev_stage,
                    to_stage=session.stage,
                    tool_name=tc.name,
                    op_kind=op_kind if isinstance(op_kind, str) else None,
                )
                yield PlannerEvent(
                    event="stage_advanced",
                    payload={
                        "from": prev_stage,
                        "to": session.stage,
                        "op_kind": op_kind,
                        "rationale": rationale,
                        "session_id": session.session_id,
                        "op_kind_meta": "meta",
                    },
                )
                if plan_nudged_at_other:
                    session.messages.append(Message(role="user", content=plan_ledger.build_plan_nudge(session)))
                    yield PlannerEvent(
                        event="info",
                        payload={
                            "message": "plan has pending steps; prompting the model to continue",
                            "session_id": session.session_id,
                        },
                    )
                if end_after_round:
                    # The closing turn the extra call would have written, so a followup sees the same history.
                    session.messages.append(Message(role="assistant", content=rationale))
                    session.last_assistant_text = rationale
                any_succeeded_this_round = True
                continue

            if (
                session.surface in _STAGED_STATE_MACHINE_SURFACES
                and tc.name == _VERIFY_COMPLETION_NAME
                and isinstance(result.extra, dict)
            ):
                # Opt-in verify-completion gate result.
                is_complete_raw = result.extra.get("is_complete")
                is_complete = is_complete_raw is True
                rationale = str(result.extra.get("rationale") or "")
                prev_stage = session.stage
                # One-shot guard: mark consumed regardless of the LLM's
                # answer so a stubborn ``is_complete=false`` followed by
                # another classify→other can't ping-pong back into
                # verify. The cap is per-session, not per-stage.
                session.verify_round_consumed = True
                if is_complete:
                    # Plan is done. Route stage back to ``classify``;
                    # the LLM sees the verify rationale + the prior
                    # classify rationale in history and emits no tool
                    # call on the next round, breaking the loop via
                    # the standard non-mandatory-stage termination
                    # path. Same posture as the no-verify
                    # ``op_kind="other"`` path above.
                    session.stage = "classify"
                    # Disarm the plan-ledger nudges so Point A can't
                    # second-guess a model-certified completion.
                    plan_nudges = _MAX_PLAN_NUDGES
                else:
                    # is_complete=False (or non-true). Reset to a
                    # fresh classify cycle so the LLM picks the next
                    # op_kind for the remaining work; the rationale
                    # in history names the missing step(s).
                    sessions.reset_stage_state(session)
                _log_stage_transition(
                    session,
                    from_stage=prev_stage,
                    to_stage=session.stage,
                    tool_name=tc.name,
                )
                yield PlannerEvent(
                    event="stage_advanced",
                    payload={
                        "from": prev_stage,
                        "to": session.stage,
                        "is_complete": is_complete,
                        "rationale": rationale,
                        "session_id": session.session_id,
                        "op_kind_meta": "meta",
                    },
                )
                any_succeeded_this_round = True
                continue

            if (
                session.surface in _STAGED_STATE_MACHINE_SURFACES
                and tc.name == _PICK_NODE_TYPE_NAME
                and isinstance(result.extra, dict)
            ):
                node_type = result.extra.get("node_type")
                rationale = str(result.extra.get("rationale") or "")
                prev_stage = session.stage
                skipped_pick_upstream = False
                if isinstance(node_type, str):
                    session.picked_node_type = node_type
                    # Source-only nodes have no input port; skip the
                    # pick_upstream LLM call entirely.
                    if classify_node_type(node_type) == "source":
                        session.picked_upstream_ids = []
                        session.picked_right_input_id = None
                        session.stage = "fill_settings"
                        skipped_pick_upstream = True
                    else:
                        session.stage = "pick_upstream"
                _log_stage_transition(
                    session,
                    from_stage=prev_stage,
                    to_stage=session.stage,
                    tool_name=tc.name,
                    node_type=node_type if isinstance(node_type, str) else None,
                    upstream_node_ids=(list(session.picked_upstream_ids) if skipped_pick_upstream else None),
                )
                stage_payload: dict[str, Any] = {
                    "from": prev_stage,
                    "to": session.stage,
                    "picked_node_type": node_type,
                    "rationale": rationale,
                    "session_id": session.session_id,
                    "op_kind_meta": "meta",
                }
                if skipped_pick_upstream:
                    stage_payload["picked_upstream_ids"] = []
                    stage_payload["right_input_node_id"] = None
                yield PlannerEvent(
                    event="stage_advanced",
                    payload=stage_payload,
                )
                any_succeeded_this_round = True
                continue

            if (
                session.surface in _STAGED_STATE_MACHINE_SURFACES
                and tc.name == _PICK_UPSTREAM_NAME
                and isinstance(result.extra, dict)
            ):
                upstream_ids_raw = result.extra.get("upstream_node_ids")
                right_input_raw = result.extra.get("right_input_node_id")
                rationale = str(result.extra.get("rationale") or "")
                prev_stage = session.stage
                if isinstance(upstream_ids_raw, list):
                    session.picked_upstream_ids = [u for u in upstream_ids_raw if isinstance(u, int)]
                    session.picked_right_input_id = right_input_raw if isinstance(right_input_raw, int) else None
                    session.stage = "fill_settings"
                _log_stage_transition(
                    session,
                    from_stage=prev_stage,
                    to_stage=session.stage,
                    tool_name=tc.name,
                    upstream_node_ids=list(session.picked_upstream_ids),
                )
                yield PlannerEvent(
                    event="stage_advanced",
                    payload={
                        "from": prev_stage,
                        "to": session.stage,
                        "picked_upstream_ids": session.picked_upstream_ids,
                        "right_input_node_id": session.picked_right_input_id,
                        "rationale": rationale,
                        "session_id": session.session_id,
                        "op_kind_meta": "meta",
                    },
                )
                any_succeeded_this_round = True
                continue

            # Real staging path
            if result.status in ("staged", "warned", "applied"):
                withdrawn = result.extra.get("withdrawn_node_id")
                restaged = result.extra.get("restaged_node_id")
                _keep_staged(session, tc.name, result)
                if tc.name == _UPDATE_NAME and isinstance(changed_id := _changed_step(result), int):
                    await asyncio.to_thread(predict_again_below, session, flow, changed_id, run_budget=run_budget)
                    named = await asyncio.to_thread(kept_with_staged, session, flow, session.kept_columns)
                    session.kept_columns = sorted(named)
                if result.staged_node_payload is not None or isinstance(withdrawn, int):
                    left_alone = await asyncio.to_thread(_newly_stranded, session, flow, stranded_told)
                    if left_alone:
                        tool_msg.content = f"{tool_msg.content} | {left_alone}"
                if result.staged_node_payload is not None and not isinstance(restaged, int):
                    # Track ids the agent has staged so subsequent drift
                    # checks can exclude them from external-added
                    # detection. Only ``add_<node_type>`` calls produce
                    # a node_id — connection / delete payloads don't.
                    staged_id_for_marker: int | None = None
                    if tc.name.startswith(_ADD_PREFIX):
                        staged_id = _payload_node_id(result.staged_node_payload)
                        if staged_id is not None and staged_id not in session.staged_node_ids:
                            session.staged_node_ids.append(staged_id)
                        staged_id_for_marker = staged_id
                    _update_last_added_source(session, tc.name, staged_id_for_marker)
                event_name: PlannerEventName = "tool_call_warned" if result.status == "warned" else "tool_call_staged"
                event_node_id = _payload_node_id(result.staged_node_payload)
                # Live applied this step to the canvas: say so, with the node it changed.
                applied_live = (
                    session.surface == "agent_live"
                    and result.staged_node_payload is None
                    and op_kind == "graph"
                    and not isinstance(withdrawn, int)
                )
                if applied_live:
                    event_name = "tool_call_applied"
                    call_args = tc.arguments or {}
                    raw_nid = result.node_id if result.node_id is not None else call_args.get("node_id")
                    if raw_nid is None:
                        raw_nid = call_args.get("to_node_id")
                    event_node_id = raw_nid if isinstance(raw_nid, int) else None
                    changed = flow.get_node(event_node_id) if event_node_id is not None else None
                    if changed is not None:
                        session.applied_results.append(
                            diff_module.AppliedNodeRecord(
                                tool_name=tc.name,
                                audit_id=result.audit_id,
                                node_id=event_node_id,
                                node_type=changed.node_type,
                                rationale=rationale or "",
                                output_schema=list(result.predicted_output_schema or []),
                            )
                        )
                # Re-persist the session after each staging so a process
                # crash mid-loop can resume against the up-to-date
                # ``staged_results`` / ``staged_node_ids``. Best-effort:
                # a checkpoint failure must not stall the planner.
                try:
                    session.touch()
                    # FileLock + JSON write inside register_session is sync;
                    # offload so the planner SSE generator doesn't stall
                    # while the lock is contended.
                    await asyncio.to_thread(sessions.register_session, session)
                except Exception:
                    logger.exception(
                        "planner: session checkpoint after tool_call_staged failed (session=%s)",
                        session.session_id,
                    )
                event_payload: dict[str, Any] = {
                    "id": tc.id,
                    "name": tc.name,
                    "node_id": event_node_id,
                    "predicted_output_schema": result.predicted_output_schema,
                    "warnings": list(result.warnings),
                    "op_kind": op_kind,
                    "rationale": rationale,
                    "arg_summary": arg_summary,
                }
                if applied_live:
                    event_payload["output_schema"] = list(result.predicted_output_schema or [])
                    event_payload["sample_rows"] = []
                yield PlannerEvent(event=event_name, payload=event_payload)
                # On agent_staged, reset the state machine after each
                # successful add_* (stage 3) or single-stage non-add op
                # so the next round starts a fresh classify→pick→fill
                # cycle. Multi-node turns serialize naturally as N×4
                # rounds without any history pruning.
                if session.surface in _STAGED_STATE_MACHINE_SURFACES and (
                    tc.name.startswith(_ADD_PREFIX) or tc.name in _STAGED_SINGLE_OP_TOOL_NAMES
                ):
                    prev_stage = session.stage
                    sessions.reset_stage_state(session)
                    # Record the completed op for the host plan ledger and
                    # re-arm the stall-nudge budget (a completed op means the
                    # model is making forward progress).
                    recorded_nid = (
                        _payload_node_id(result.staged_node_payload)
                        if tc.name.startswith(_ADD_PREFIX)
                        else (tc.arguments or {}).get("node_id")
                    )
                    recorded_nid = recorded_nid if isinstance(recorded_nid, int) else None
                    recorded_node = flow.get_node(recorded_nid) if recorded_nid is not None else None
                    plan_ledger.record_completed_op(
                        session,
                        tool_name=tc.name,
                        tool_args=tc.arguments,
                        node_id=recorded_nid,
                        node_type=getattr(recorded_node, "node_type", None),
                        applied=applied_live,
                    )
                    plan_nudges = 0
                    _log_stage_transition(
                        session,
                        from_stage=prev_stage,
                        to_stage=session.stage,
                        tool_name=tc.name,
                        completed_op=tc.name,
                    )
                    yield PlannerEvent(
                        event="stage_advanced",
                        payload={
                            "from": prev_stage,
                            "to": session.stage,
                            "session_id": session.session_id,
                            "completed_op": tc.name,
                            "op_kind_meta": "meta",
                        },
                    )
                    planned = _follow_plan_step(session, flow)
                    if planned is not None:
                        followed_plan_step = True
                        yield planned
                any_succeeded_this_round = True

        # End of per-tool-call loop.
        session.step_count += 1
        session.touch()

        if any_succeeded_this_round:
            retries_for_step = 0
            step_had_rejection = False
            last_refusal = None
        else:
            retries_for_step += 1
            if retries_for_step >= max_retries_per_step:
                refused = _refused_tries(max_retries_per_step, last_refusal)
                yield await _stop(session, refused, flow, run_budget, explained=True)
                return
            yield PlannerEvent(
                event="retry",
                payload={"attempt": retries_for_step, "max": max_retries_per_step},
            )
        if end_after_round:
            break
        # Loop continues — accumulated tool messages are in session.messages.

    # --- Loop ended (no more tool calls) ---
    if not session.staged_results:
        # If the agent's last assistant message reads like a clarifying
        # question, this is *not* "agent finished — nothing to stage";
        # the agent is waiting on the user. Flip to
        # ``awaiting_user_input`` and emit a distinct SSE event so the
        # frontend renders the right state. Both ``awaiting_user_input``
        # and ``completed`` are resumable via the ``/followup``
        # endpoint, so the only difference is UX framing and the SSE
        # event name.
        if _looks_like_question(session.last_assistant_text):
            session.status = "awaiting_user_input"
            session.touch()
            yield PlannerEvent(
                event="awaiting_user_input",
                payload={
                    "session_id": session.session_id,
                    "question": session.last_assistant_text,
                },
            )
            return

        session.status = "completed"
        session.touch()
        yield PlannerEvent(
            event="complete",
            payload={
                "session_id": session.session_id,
                "diff_id": None,
                "op_count": 0,
                "rationale": session.last_assistant_text,
                "diff_payload": None,
                "stopped_early": step_had_rejection,
                # why, in the app's words: the run's own text is the model's and may say nothing
                **({"stopped_reason": _LAST_STEP_REFUSED} if step_had_rejection else {}),
                "applied": _applied_summary(session),
            },
        )
        return

    # A run whose last step was refused and never put right stopped early, whatever the model wrote.
    yield await _finish(session, flow, run_budget, stopped_early=_LAST_STEP_REFUSED if step_had_rejection else None)
