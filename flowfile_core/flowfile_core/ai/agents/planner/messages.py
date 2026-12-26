"""Per-stage user / system message assembly for the agent_staged surface.

The initial system + user pair is built in :func:`_build_initial_messages`.
On stage transitions, :func:`_refresh_system_prompt_for_stage` swaps
``messages[0]`` and may slim ``messages[1]`` to keep the per-stage
prompt focused (full subgraph noise hurts smaller models at stage 3).
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from flowfile_core.ai import sessions
from flowfile_core.ai.context import catalog_targets
from flowfile_core.ai.context.builder import CONTEXT_SAMPLE_ROWS, render_prompt_context
from flowfile_core.ai.providers.base import Message
from flowfile_core.ai.tools.meta_ops import EMIT_PLAN_TOOL_NAME

from . import plan_ledger
from ._internal import _ADD_PREFIX, _STAGED_STATE_MACHINE_SURFACES
from .catalog import flow_state, turn_tools

if TYPE_CHECKING:
    from flowfile_core.flowfile.flow_graph import FlowGraph


# Not "## Current flow": the one-call path opens its script of the canvas with that heading.
CURRENT_FLOW_HEADING = "## The flow you are editing"
_EMPTY_FLOW = (
    "This flow is empty. There are no existing nodes, so there is nothing to read, change or connect yet.\n"
    "Start by adding a source step. The tools that transform, join, change or inspect a step are offered as soon "
    "as a source is staged, in this same run."
)
_FLOW_IS_THE_TARGET = (
    "What is listed here is all this flow holds. A flow, table or step the conversation mentions is background "
    "unless it is in this flow."
)
# What ``render_user_message`` writes for the ``@flow`` mention that pins every node: not a request of the person's.
_FLOW_MENTION = "## User request\n@flow\n\n"
_NO_NODES = "## Subgraph\n(empty)"


def _current_flow(name: str, rendered: str, steps: int) -> str:
    """The flow a run edits, as its message opens: the flow's name and what it holds, said as a fact. ``rendered``
    is the flow as :func:`render_prompt_context` wrote it; an empty flow's ``(empty)`` gives way to what to do."""
    body = rendered.removeprefix(_FLOW_MENTION)
    if steps == 0 and body.strip() == _NO_NODES:
        return f"{CURRENT_FLOW_HEADING}\n{name}\n{_EMPTY_FLOW}"
    count = "1 step" if steps == 1 else f"{steps} steps"
    return f"{CURRENT_FLOW_HEADING}\n{name} ({count}). {_FLOW_IS_THE_TARGET}\n\n{body}"


def _build_initial_messages(flow: FlowGraph, session: sessions.AgentSession) -> list[Message]:
    """Build ``[system, user]`` from the prompt context + the user's goal.

    The system block comes from ``assemble_system_prompt(surface)`` (via
    ``render_prompt_context``) — ``base.md`` + ``planner.md``, with the
    catalog of the tools this turn may use (:func:`turn_tools`). The user
    block opens with the flow being edited (:func:`_current_flow`: its
    name, then the deterministic subgraph snapshot, or for a flow with no
    step that it is empty and starts with a source), then the catalog
    tables the run may add (``session.catalog_menu``) when there are any,
    then a ``## Goal`` block.

    Pass ``mentions="@flow"`` so the resolver expands to all current
    nodes — without that the user block would render as
    ``## Subgraph (empty)`` regardless of canvas state and the agent
    would refuse every cold-flow request even when nodes existed.
    """
    offered, _ = turn_tools(session, flow)
    ctx = render_prompt_context(
        flow,
        [],
        surface=session.surface,
        samples_mode=session.samples_mode,
        sample_rows=CONTEXT_SAMPLE_ROWS,
        send_values=session.send_values,
        kept_columns=frozenset(session.kept_columns),
        run_errors=True,
        mentions="@flow",
        stage=session.stage if session.surface in _STAGED_STATE_MACHINE_SURFACES else None,
        picked_node_type=session.picked_node_type if session.surface in _STAGED_STATE_MACHINE_SURFACES else None,
        user_id=session.user_id,
        offered_tools=offered,
    )
    from flowfile_core.ai.assist_stream import flow_sent
    from flowfile_core.ai.place_record import flow_name

    name = getattr(flow.flow_settings, "name", None) or f"Flow {session.flow_id}"
    session.context_sources = flow_sent(
        ctx,
        name=name,
        kind="flow",
        values=session.send_values,
        kept=session.kept_columns,
        nodes=session.selected_node_ids,
        flow=flow,
    ).sources
    menu = f"\n\n{session.catalog_menu}" if session.catalog_menu else ""
    how = catalog_targets.FOR_THE_STAGES
    if targets := catalog_targets.listed(session.catalog_schemas, how) or session.no_catalog_schema:
        menu = f"{menu}\n\n{targets}"
    notes = "".join(f"\n\n{note}" for note in (_selected_note(flow, session), _adds_only_note(session)) if note)
    opening = _current_flow(flow_name(flow) or name, ctx.user, flow_state(flow, session).live)
    user_text = f"{opening}{menu}{notes}\n\n## Goal\n\n{session.user_prompt}".strip()
    return [
        Message(role="system", content=ctx.system),
        Message(role="user", content=user_text),
    ]


ADDS_ONLY_NOTE = (
    "## Keep every step\n\n"
    "This request only adds steps. A request to add, show or work out something new keeps every step of the current "
    "flow exactly as it is: do not change a step's settings, delete a step, or remove or add a connection into a step "
    "that is there. Add each new step as a new node that reads from the steps there are."
)


def _adds_only_note(session: sessions.AgentSession) -> str:
    """The section telling the model every step there is stays, for a run that only adds steps."""
    return ADDS_ONLY_NOTE if session.adds_only else ""


def _selected_note(flow: FlowGraph, session: sessions.AgentSession) -> str:
    """The section naming the steps the person selected on the canvas by id and node type, or ``""``."""
    picked = []
    for node_id in session.selected_node_ids:
        node = flow.get_node(node_id)
        if node is not None:
            picked.append(f"node {node_id} ({node.node_type})")
    if not picked:
        return ""
    return f"## Selected on the canvas\n\nThe person has selected on the canvas: {'; '.join(picked)}."


def _upstream_samples(session: sessions.AgentSession, node: Any) -> dict[str, list[str]]:
    """A few values per column of an upstream node, by column name, for the step that writes a new node's settings.

    The same rows and the same rule as the flow's context
    (:func:`flowfile_core.ai.context.builder.render_prompt_context`): rows a run left in memory, or cached preview rows
    for an unrun plain Read from Catalog step, masked by the session's scrubber, and none when the run may not read
    values or any column of the flow is kept back. A setting written for the values as they are (a date format, a
    currency sign to strip) needs them at this stage, where the rest of the flow's context is cut away.
    """
    from flowfile_core.ai.context.builder import _safe_get_sample_data, _stringify
    from flowfile_core.ai.context.catalog_samples import catalog_reader_rows
    from flowfile_core.ai.feature_flag import send_data_allowed
    from flowfile_core.ai.safety import FlowSafetyConfig, prepare_samples

    if session.samples_mode == "off" or not session.send_values or session.kept_columns or not send_data_allowed():
        return {}
    rows = _safe_get_sample_data(node, CONTEXT_SAMPLE_ROWS)
    if not rows and session.user_id is not None:
        rows = catalog_reader_rows(node, session.user_id, CONTEXT_SAMPLE_ROWS)
    if not rows:
        return {}
    config = FlowSafetyConfig(sample_mode=session.samples_mode, sample_row_count=CONTEXT_SAMPLE_ROWS)
    values: dict[str, list[str]] = {}
    for row in prepare_samples(rows, config):
        for name, value in row.items():
            values.setdefault(str(name), []).append(_stringify(value))
    return values


def _staged_upstream_samples(session: sessions.AgentSession, payload: dict[str, Any] | None) -> dict[str, list[str]]:
    """Sample values for a staged Read from Catalog upstream when the session already offered them for that table."""
    if (
        payload is None
        or payload.get("node_type") != "catalog_reader"
        or session.samples_mode == "off"
        or not session.send_values
        or session.kept_columns
    ):
        return {}
    from flowfile_core.ai.feature_flag import send_data_allowed

    settings = payload.get("settings") if isinstance(payload.get("settings"), dict) else {}
    if (
        not send_data_allowed()
        or settings.get("source", "local") != "local"
        or settings.get("sql_query")
        or settings.get("delta_version") is not None
        or settings.get("cdc_mode", "off") != "off"
    ):
        return {}
    table_id = settings.get("catalog_table_id")
    if not isinstance(table_id, int):
        return {}
    for table in session.catalog_offered:
        if table.get("id") == table_id and isinstance(table.get("samples"), dict):
            return table["samples"]
    return {}


def _build_fill_settings_user_message(session: sessions.AgentSession, flow: FlowGraph) -> str | None:
    """Focused user message for the ``fill_settings`` stage.

    By the time we reach stage 3, the only context the LLM needs is:

    1. **The user's actual ask** (their original prompt; for auto-promote
       sessions this includes the chat transcript that produced the
       intent).
    2. **The picked upstream's column schema** so the LLM can reference
       valid column names in the new node's settings. Reading the rest
       of the subgraph at this point is a distraction.

    Without this slim, ~4.5k chars of irrelevant subgraph + every other
    node's settings dict ride into stage 3 and small models like
    llama-3.3-70b end up writing a rationale instead of calling the
    only-tool-in-its-array.

    Returns ``None`` when there's no picked upstream (i.e. the helper
    was called outside fill_settings or stage 2 didn't produce one).
    """
    from flowfile_core.ai.context.builder import _safe_get_predicted_schema

    upstream_ids = list(session.picked_upstream_ids or [])
    if session.picked_right_input_id is not None:
        upstream_ids.append(session.picked_right_input_id)
    if not upstream_ids:
        return None

    lines: list[str] = ["## Your task", "", session.user_prompt.strip(), ""]
    kept = set(session.kept_columns)

    # Helper to render one upstream's column block from staged_results
    # when the node isn't in flow.nodes yet (chained add within one
    # user turn — the prior add hasn't been applied because this
    # session's diff is still being assembled).
    def _staged_payload_for(node_id: int) -> dict[str, Any] | None:
        for entry in session.staged_results:
            payload = entry.staged_node_payload if isinstance(entry.staged_node_payload, dict) else None
            if payload is None:
                continue
            settings = payload.get("settings") if isinstance(payload.get("settings"), dict) else {}
            staged_id = settings.get("node_id") if isinstance(settings, dict) else None
            if staged_id == node_id:
                return payload
        return None

    for uid in upstream_ids:
        node = flow.get_node(uid)
        cols_text: list[str] = []
        if node is not None:
            predicted = _safe_get_predicted_schema(node)
            if predicted:
                samples = _upstream_samples(session, node)
                for col in predicted:
                    name = getattr(col, "column_name", "?")
                    dtype = getattr(col, "data_type", "Unknown")
                    if name not in kept:
                        cols_text.append(f"- {name}: {dtype}")
                        if samples.get(name):
                            cols_text.append(f"    sample: {samples[name]}")
        else:
            staged_payload = _staged_payload_for(uid)
            staged_preds = staged_payload.get("predicted_output_schema") if staged_payload is not None else None
            if isinstance(staged_preds, list):
                staged_samples = _staged_upstream_samples(session, staged_payload)
                for col in staged_preds:
                    if isinstance(col, dict) and col.get("name") not in kept:
                        col_name = col.get("name", "?")
                        cols_text.append(f"- {col_name}: {col.get('data_type', 'Unknown')}")
                        if staged_samples.get(col_name):
                            cols_text.append(f"    sample: {staged_samples[col_name]}")

        label_kind = (
            "Right input"
            if session.picked_right_input_id is not None and uid == session.picked_right_input_id
            else "Upstream"
        )
        if cols_text:
            lines.append(f"## {label_kind} node {uid} columns")
            lines.append("")
            lines.extend(cols_text)
            lines.append("")
        else:
            # Schema-unknown path. Emit the marker so the LLM knows to
            # refuse rather than hallucinate column names. Mirrors the
            # ``schema: unknown`` posture of ``render_user_message``.
            lines.append(f"## {label_kind} node {uid} columns")
            lines.append("")
            lines.append("schema: unknown — upstream has no predicted schema")
            lines.append("")

    return "\n".join(lines).rstrip() + "\n"


def _build_pick_upstream_staged_addendum(
    session: sessions.AgentSession,
) -> str | None:
    """Render a *"## Staged this session"* block listing each prior
    in-batch staged ``add_*`` with its node id, type, and predicted
    output schema.

    The pick_upstream user message at session start carries the live
    subgraph but says NOTHING about nodes the agent has staged earlier
    in the same session. The staged ids ARE in the
    ``pick_upstream_node_ids`` enum (``meta_ops.build_pick_upstream_spec``
    walks ``session.staged_node_ids``), so the LLM can pick them — but
    blind, without column context. On long chains that hurts accuracy.

    Returns ``None`` when there are no staged-this-session add_* entries
    so the caller can leave ``messages[1]`` untouched.
    """
    blocks: list[str] = []
    for entry in session.staged_results:
        if not entry.tool_name.startswith(_ADD_PREFIX):
            continue
        node_type = entry.tool_name.removeprefix(_ADD_PREFIX)
        payload = entry.staged_node_payload if isinstance(entry.staged_node_payload, dict) else None
        if payload is None:
            continue
        settings = payload.get("settings") if isinstance(payload.get("settings"), dict) else {}
        nid = settings.get("node_id") if isinstance(settings, dict) else None
        if not isinstance(nid, int):
            continue
        preds = payload.get("predicted_output_schema")
        cols_text: list[str] = []
        if isinstance(preds, list):
            for col in preds:
                if isinstance(col, dict) and col.get("name") not in session.kept_columns:
                    cols_text.append(f"  - {col.get('name', '?')}: {col.get('data_type', 'Unknown')}")
        header = f"- node {nid} ({node_type})"
        if cols_text:
            blocks.append(header + "\n" + "\n".join(cols_text))
        else:
            blocks.append(header + "\n  - schema: unknown")

    # Cap to the 10 most-recent staged entries to bound the prompt on
    # very long sessions. Oldest entries fall out — by then they're
    # already accepted or rejected and downstream context is what
    # matters for the next pick.
    if not blocks:
        return None
    blocks = blocks[-10:]
    return "## Staged this session\n\n" + "\n".join(blocks) + "\n"


_RECENT_TURNS_KEPT_WHOLE = 4
_OLD_RESULT_MAX_CHARS = 200
_OLD_RESULT_DROPPED_PARTS = (" | settings: ", " | extra: ")


def _one_line(content: str | None) -> str:
    """An older tool result as one line: its first line, without the settings echo and extras, capped."""
    line = (content or "").split("\n", 1)[0]
    for marker in _OLD_RESULT_DROPPED_PARTS:
        line = line.split(marker, 1)[0]
    if len(line) > _OLD_RESULT_MAX_CHARS:
        line = line[: _OLD_RESULT_MAX_CHARS - 1].rstrip() + "…"
    return line


def _history_for_call(messages: list[Message]) -> list[Message]:
    """The history one staged call sends, built fresh from ``messages``, which stays whole.

    The system prompt, every user turn (the request, host notes), every assistant turn, the plan's reply and the
    tool results of the last few assistant turns go as they are; each older tool result goes as one line, so the
    history no longer grows by the full settings and observations of every node staged before.
    """
    assistant_seen = 0
    keep_from = 0
    for index in range(len(messages) - 1, -1, -1):
        if messages[index].role == "assistant":
            assistant_seen += 1
            if assistant_seen == _RECENT_TURNS_KEPT_WHOLE:
                keep_from = index
                break
    out: list[Message] = []
    for index, message in enumerate(messages):
        if message.role == "tool" and index < keep_from and message.name != EMIT_PLAN_TOOL_NAME:
            short = _one_line(message.content)
            if short != message.content:
                message = message.model_copy(update={"content": short})
        out.append(message)
    return out


def _modifies_formula(session: sessions.AgentSession, flow: FlowGraph | None) -> bool:
    """Whether the stage about to change a step's settings may write formula text: the modify step of a flow that
    holds a step with any. That stage has no node reference of its own, so without the function list a formula is
    changed from memory."""
    from flowfile_core.ai.context.builder import writes_formula

    if flow is None or session.stage != "single_stage_op" or session.picked_op_kind != "modify":
        return False
    return any(writes_formula(node) for node in getattr(flow, "nodes", None) or [])


def _refresh_system_prompt_for_stage(
    session: sessions.AgentSession, flow: FlowGraph | None = None, offered: list[Any] | None = None
) -> None:
    """Replace ``session.messages[0]`` with a freshly-rendered system
    prompt for the current stage and the tools this turn may use
    (``offered``, the loop's :func:`turn_tools`; worked out here from
    ``flow`` when not passed).

    No-op when the session doesn't have a system message yet (the
    initial system prompt is built by :func:`_build_initial_messages` on
    first entry to the loop). Single-shot full has no stages: only its
    system prompt is refreshed, so its tool catalog grows from the
    source steps of an empty flow to every tool once a source is staged.

    Stages have different suffix files and different catalog scopes, so
    the system prompt must be re-assembled when the stage changes.
    Updating ``messages[0]`` in place keeps the rest of the conversation
    history intact (assistant turns, tool replies). The prompt cache is
    invalidated by the change but per-stage prompts are smaller, so the
    re-keyed cache is cheap to fill.

    When ``flow`` is provided AND the stage is ``fill_settings``, also
    rewrite ``session.messages[1]`` (the user message) with a focused
    mini-prompt that contains only the user's goal + the picked
    upstream's column schema. The full subgraph embedded by
    :func:`_build_initial_messages` is irrelevant once the upstream is
    locked in; keeping it bloats the prompt and confuses smaller models
    like llama-3.3-70b.
    """
    if not session.messages or session.messages[0].role != "system":
        return
    from flowfile_core.ai.context.builder import assemble_system_prompt

    if offered is None and flow is not None:
        offered, _ = turn_tools(session, flow)
    if session.surface not in _STAGED_STATE_MACHINE_SURFACES:
        new_system = assemble_system_prompt(session.surface, formula_reference=True, offered=offered)
        if new_system != session.messages[0].content:
            session.messages[0] = Message(role="system", content=new_system)
        return
    new_system = assemble_system_prompt(
        session.surface,
        stage=session.stage,
        picked_node_type=session.picked_node_type,
        formula_reference=_modifies_formula(session, flow),
        offered=offered,
    )
    session.messages[0] = Message(role="system", content=new_system)

    if (
        session.stage == "fill_settings"
        and flow is not None
        and len(session.messages) >= 2
        and session.messages[1].role == "user"
    ):
        slim_user = _build_fill_settings_user_message(session, flow)
        if slim_user is not None:
            session.messages[1] = Message(role="user", content=slim_user)
        return

    # At the pick_upstream stage, append a *"## Staged this session"*
    # block to the user message so the LLM can see the predicted columns
    # of nodes it staged earlier in the same session (those ids appear
    # in the upstream-id enum but otherwise have no schema context).
    # Rebuild from the original subgraph + goal each time so re-entries
    # to pick_upstream within one session don't accumulate stale staged
    # blocks.
    if (
        session.stage == "pick_upstream"
        and flow is not None
        and len(session.messages) >= 2
        and session.messages[1].role == "user"
    ):
        addendum = _build_pick_upstream_staged_addendum(session)
        if addendum is None:
            return
        # Re-render the original user message (live subgraph + goal)
        # to drop any stale addendum from a prior pick_upstream
        # iteration in the same session.
        rebuilt = _build_initial_messages(flow, session)
        base_user = rebuilt[1].content if len(rebuilt) >= 2 else session.messages[1].content
        session.messages[1] = Message(
            role="user",
            content=base_user.rstrip() + "\n\n" + addendum,
        )
        return

    # At the classify stage, rebuild ``messages[1]`` from scratch (fresh
    # goal + live subgraph) and append the host plan-progress checklist
    # when a plan was parsed. Rebuilding each round drops any leftover
    # slim ``fill_settings`` mini-prompt from a prior cycle (the stale-slim
    # bug: cycle-2+ classify used to see the focused fill_settings prompt
    # instead of the goal + subgraph). Nothing accumulates — the block is
    # regenerated from the ledger each round.
    if (
        session.stage == "classify"
        and flow is not None
        and len(session.messages) >= 2
        and session.messages[1].role == "user"
    ):
        rebuilt = _build_initial_messages(flow, session)
        base_user = rebuilt[1].content if len(rebuilt) >= 2 else session.messages[1].content
        progress = plan_ledger.build_plan_progress_block(session)
        if progress:
            content = base_user.rstrip() + "\n\n" + progress
        else:
            content = base_user
        session.messages[1] = Message(role="user", content=content)
