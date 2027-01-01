"""The tools a turn may use + stage-transition logging.

The agent_staged surface narrows the LLM's tool catalog to one tool per
stage so smaller models comply with the function-calling API rather
than emitting text-JSON. ``pick_upstream`` and ``fill_settings`` need
per-turn dynamic specs because their schemas depend on session state
(upstream id enum, picked node type). On every surface the flow's state
then cuts the tools to those with something to work on
(:mod:`flowfile_core.ai.tools.availability`).
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from flowfile_core.ai import sessions
from flowfile_core.ai.providers.base import ToolSpec
from flowfile_core.ai.tools import availability, step_menu
from flowfile_core.ai.tools.meta_ops import build_pick_upstream_spec
from flowfile_core.ai.tools.registry import build_staged_fill_tool_spec, build_tool_catalog

from ._internal import (
    _AGENT_STAGED_OP_TO_SURFACE,
    _STAGED_STATE_MACHINE_SURFACES,
    _collect_live_node_ids,
    logger,
)

if TYPE_CHECKING:
    from flowfile_core.flowfile.flow_graph import FlowGraph


def _resolve_current_surface(session: sessions.AgentSession) -> str:
    """Map the session's surface + state to a tool-catalog surface key.

    * ``surface="agent_complex"`` — one-shot full catalog (single round
      with every tool exposed). Big-model power-user path.
    * ``surface="agent_staged"`` — multi-stage state machine. The tool
      catalog is per-stage:
      - ``classify`` → ``"staged_classify"``.
      - ``pick_type`` → ``"staged_pick_type"``.
      - ``pick_upstream`` → ``"staged_pick_upstream"`` (planner overrides
        with a per-turn dynamic spec via
        ``build_pick_upstream_spec``).
      - ``fill_settings`` → telemetry-only key (planner overrides with
        ``build_staged_fill_tool_spec(picked_node_type)``).
      - ``single_stage_op`` → ``"staged_modify"`` / ``"staged_delete"``
        / ``"staged_connect"`` / ``"staged_disconnect"`` per
        ``picked_op_kind``.
    """
    if session.surface == "agent_complex":
        return "agent_complex"
    # session.surface in _STAGED_STATE_MACHINE_SURFACES — only remaining
    # alternative. Plan stage runs once at session start.
    if session.stage == "plan":
        return "staged_plan"
    if session.stage == "single_stage_op" and session.picked_op_kind is not None:
        mapped = _AGENT_STAGED_OP_TO_SURFACE.get(session.picked_op_kind)
        if mapped is not None:
            return mapped
        # Defensive — picked_op_kind in {add, other} never reaches this
        # branch (add advances through pick_type stages; other terminates
        # the loop). Fall through to classify so the loop self-heals.
        return "staged_classify"
    if session.stage == "pick_type":
        return "staged_pick_type"
    if session.stage == "pick_upstream":
        return "staged_pick_upstream"
    if session.stage == "fill_settings":
        # Telemetry-only: the planner overrides the catalog with a
        # per-turn ``build_staged_fill_tool_spec`` call before dispatch.
        return "staged_pick_upstream"
    # Opt-in verify-completion gate. Reached only when classify picked
    # op_kind="other" AND session.verify_plan_completion AND not already
    # consumed this loop.
    if session.stage == "verify_completion":
        return "staged_verify_completion"
    return "staged_classify"


def flow_state(flow: FlowGraph, session: sessions.AgentSession) -> availability.FlowState:
    """What ``session``'s run finds to work on in ``flow``: the steps on the canvas, the steps the run staged or
    applied itself, and whether it only adds steps."""
    return availability.FlowState(
        live=len(_collect_live_node_ids(flow)),
        own=len(session.staged_node_ids) + len(session.applied_results),
        adds_only=session.adds_only,
    )


def turn_tools(session: sessions.AgentSession, flow: FlowGraph) -> tuple[list[ToolSpec], str | None]:
    """The tools the next model call may use, and an error when none can be built.

    The one selection for a turn: the provider gets these tools and the system prompt describes them
    (:func:`flowfile_core.ai.tools.availability.documented`). The surface and stage pick the candidates, and the
    flow's state (:func:`flow_state`) cuts them to what has something to work on. Single-shot full then gets the
    common steps whole and the others through one tool (:func:`flowfile_core.ai.tools.step_menu.with_menu`). A run
    the one-call path handed over with the steps it needs gets every step through that tool, listed by name
    (:func:`flowfile_core.ai.tools.step_menu.whole_for`), and reads the named steps in its opening message
    (:func:`named_steps`): its tools do not depend on what was named, so two such runs share them. Both are read from
    what the run started with, so every call of a run is offered the same. Two stages build their one tool per turn
    because its schema depends on the session:

    * ``pick_upstream`` — the upstream-id enum is the union of the live node ids and the ids the run staged, so a
      multi-node turn (filter → sort) sees the prior add's id.
    * ``fill_settings`` — the ``flowfile.graph.add_<picked_type>`` settings schema without the planner-injected
      fields.

    Raises ``KeyError`` for a surface the registry does not know.
    """
    staged = session.surface in _STAGED_STATE_MACHINE_SURFACES
    if staged and session.stage == "fill_settings":
        if not session.picked_node_type:
            return [], "agent_staged: stage=fill_settings without picked_node_type"
        spec = build_staged_fill_tool_spec(session.picked_node_type)
        if spec is None:
            return [], f"agent_staged: picked_node_type {session.picked_node_type!r} has no registered settings class"
        return [spec], None

    if staged and session.stage == "pick_upstream":
        # ``picked_node_type`` makes the right input required for join-shaped types.
        spec = build_pick_upstream_spec(
            _collect_live_node_ids(flow),
            list(session.staged_node_ids),
            picked_node_type=session.picked_node_type,
        )
        return [spec], None

    tools = build_tool_catalog(surface=_resolve_current_surface(session))
    offered = availability.available(tools, flow_state(flow, session))
    if staged:
        return offered, None
    words = _step_words() if named_steps(session) else None
    return step_menu.with_menu(offered, _whole_steps(session, tools), words), None


def _whole_steps(session: sessions.AgentSession, tools: list[ToolSpec]) -> frozenset[str]:
    """The steps a Single-shot run has a tool of its own for, read from what the run started with."""
    return step_menu.whole_for(
        tools, session.needed_steps, empty=not session.snapshot.node_ids, tables=bool(session.catalog_offered)
    )


def named_steps(session: sessions.AgentSession, described: bool = False) -> list[str]:
    """The steps a Single-shot run was handed over with and may place; none for any other run, which then gets the
    common steps whole. With ``described``, only those the run has no tool of its own for: the ones its opening
    message describes."""
    if session.surface != "agent_complex" or not session.needed_steps:
        return []
    tools = build_tool_catalog(surface="agent_complex")
    whole = _whole_steps(session, tools) if described else frozenset()
    return [step for step in step_menu.named(tools, session.needed_steps) if step not in whole]


def _step_words() -> dict[str, str]:
    """A few words per step type for the short list of steps: the one-call path's own, so a run it hands over reads
    a step as that path's model did. Only what they say of that path's calls is left out: this run has none."""
    from flowfile_core.ai.agents import one_call  # one_call imports this package

    return {**one_call._STEP_WORDS, "record_count": "how many rows"}


def _log_stage_transition(
    session: sessions.AgentSession,
    *,
    from_stage: str,
    to_stage: str,
    tool_name: str,
    op_kind: str | None = None,
    node_type: str | None = None,
    upstream_node_ids: list[int] | None = None,
    completed_op: str | None = None,
) -> None:
    """Emit a structured INFO line per stage transition.

    Pairs with the prompt log (``FLOWFILE_AI_LOG_PROMPTS=true``) to give
    a complete debugging picture without enabling DEBUG: the prompt log
    captures the raw LLM input/output per stage; this line captures the
    state-machine transition itself, with the session id so multiple
    concurrent sessions stay disambiguated.

    Format: ``planner.staged session=<sid> from=<from> to=<to>
    tool=<name> op_kind=<ok> node_type=<nt> upstream=<ids>
    completed_op=<co>``. Tail with::

        tail -F ~/.flowfile/logs/flowfile_core.log | grep planner.staged
    """
    parts: list[str] = [
        f"session={session.session_id[:8]}",
        f"from={from_stage}",
        f"to={to_stage}",
        f"tool={tool_name}",
    ]
    if op_kind:
        parts.append(f"op_kind={op_kind}")
    if node_type:
        parts.append(f"node_type={node_type}")
    if upstream_node_ids is not None:
        parts.append(f"upstream={upstream_node_ids}")
    if completed_op:
        parts.append(f"completed_op={completed_op}")
    logger.info("planner.staged %s", " ".join(parts))
