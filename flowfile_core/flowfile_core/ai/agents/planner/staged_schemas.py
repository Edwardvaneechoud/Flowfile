"""Staged-result → mirror-graph upstream schema bridge.

The predictor's mirror walk consults ``flow.get_node(uid)`` to fetch an
upstream's predicted schema. Within a single agent turn, the planner can
emit chained adds (filter → sort → group_by) where the second add's
upstream is the just-staged-but-not-yet-applied first add — by
definition not in ``flow.nodes``. These helpers serialise the staged
``predicted_output_schema`` back into ``FlowfileColumn``-shaped objects
so the predictor's Tier 0a lookup can resolve them.

:func:`predict_again_below` keeps those columns right when a step above
them changes later, :func:`staged_inputs` says what a step reads once the
staged connections are made, and :func:`kept_with_staged` names what the staged
steps derive from a column kept from AI.
"""

from __future__ import annotations

import logging
from collections.abc import Collection
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any

from flowfile_core.ai import data_rule, sessions

from ._internal import _ADD_PREFIX

if TYPE_CHECKING:
    from flowfile_core.ai.tools.predictor import ZeroRowBudget
    from flowfile_core.flowfile.flow_graph import FlowGraph

logger = logging.getLogger(__name__)

_UPDATE_SETTINGS = "flowfile.graph.update_node_settings"


def _staged_dict_to_flowfile_column(col: dict[str, Any]) -> Any:
    """Reconstruct a ``FlowfileColumn``-shaped object from a serialized
    predicted_output_schema dict.

    ``predictor.schema_to_dict_list`` projects a ``FlowfileColumn`` to
    ``{"name": ..., "data_type": ..., "nullable": True}`` for the wire
    payload (and disk persistence). To feed that back into the predictor's
    mirror-graph as an upstream ``predicted_schema``, we need objects
    that quack like ``FlowfileColumn`` — at minimum ``column_name`` and
    ``data_type`` attributes. The mirror's schema_callback closures only
    read those two; the rest of the dataclass fields are populated with
    safe defaults so reflection / repr / private attributes don't trip.

    Uses ``__new__`` to bypass ``FlowfileColumn.__init__`` (which
    requires a heavy ``PlType`` argument we don't have on the staging
    path).
    """
    from flowfile_core.flowfile.flow_data_engine.flow_file_column.main import FlowfileColumn

    obj = FlowfileColumn.__new__(FlowfileColumn)
    obj.column_name = str(col.get("name") or "")
    obj.data_type = str(col.get("data_type") or "Unknown")
    obj.size = 0
    obj.max_value = ""
    obj.min_value = ""
    obj.col_index = 0
    obj.number_of_empty_values = 0
    obj.number_of_unique_values = 0
    obj.example_values = ""
    obj.average_value = None
    # Name-mangled private dataclass fields. Setting them to ``None``
    # matches what the regular ``__init__`` does so any access path
    # (e.g. ``__str__``) doesn't AttributeError.
    obj._FlowfileColumn__has_values = None
    obj._FlowfileColumn__nullable = None
    obj._FlowfileColumn__is_unique = None
    obj._FlowfileColumn__sql_type = None
    obj._FlowfileColumn__perc_unique = None
    try:
        obj.data_type_group = obj.get_readable_datatype_group()
        obj.semantic_type = obj.get_semantic_type()
    except Exception:
        obj.data_type_group = None
        obj.semantic_type = None
    return obj


def _collect_staged_upstream_schemas(
    session: sessions.AgentSession, flow: FlowGraph | None = None, *, run_budget: ZeroRowBudget | None = None
) -> dict[int, list[Any]]:
    """Build ``{node_id: list[FlowfileColumn-like]}`` for every prior
    in-batch staged ``add_*`` whose predicted output schema is known, and
    for every step of the canvas with a staged settings change.

    A changed step of the canvas gives the columns it has once the change
    is accepted, not the ones it has now; an empty list says they are not
    known, so nothing below it is judged by its old columns. The latest
    change per step counts, and a reverted one has left
    ``session.staged_results``.

    With ``flow`` the staged connections count too: a step they give other
    inputs (:func:`staged_inputs`), and every step below it, has the columns
    it gets from those inputs. That predicts, so call it in a thread, and at
    every tool call: ``run_budget``, the run's own, keeps what the worker answered.

    Mirrors :func:`_collect_staged_upstream_positions`'s shape (same
    walk over ``session.staged_results``) so the executor receives a
    parallel ``extra_upstream_schemas`` lookup. The predictor consults
    this BEFORE the live-graph ``flow.get_node(uid)`` lookup at Tier
    0a (see ``predictor._resolve_upstream_schemas``). Without it,
    chained add_* calls in a single agent turn produce *"upstream node
    N not found in flow"* warnings on every step — which the LLM reads
    as a failure signal and tries to "fix" by re-staging with new ids,
    leading to runaway loops on smaller models.
    """
    out: dict[int, list[Any]] = {}
    for entry in session.staged_results:
        payload = entry.staged_node_payload if isinstance(entry.staged_node_payload, dict) else None
        if payload is None:
            continue
        if entry.tool_name == _UPDATE_SETTINGS and isinstance(payload.get("node_id"), int):
            changed = payload.get("predicted_output_schema") or []
            out[payload["node_id"]] = [_staged_dict_to_flowfile_column(c) for c in changed if isinstance(c, dict)]
            continue
        if not entry.tool_name.startswith(_ADD_PREFIX):
            continue
        settings = payload.get("settings") if isinstance(payload.get("settings"), dict) else {}
        nid = settings.get("node_id") if isinstance(settings, dict) else None
        if not isinstance(nid, int):
            continue
        preds = payload.get("predicted_output_schema")
        if not isinstance(preds, list):
            continue
        cols = [_staged_dict_to_flowfile_column(c) for c in preds if isinstance(c, dict)]
        if cols:
            out[int(nid)] = cols
    if flow is not None and (rewired := staged_inputs(session, flow)):
        try:
            _predict_below(flow, _once_accepted(flow, session.staged_results), out, set(rewired), run_budget)
        except Exception:  # noqa: BLE001
            logger.warning("planner: columns below staged connections were not worked out", exc_info=True)
    return out


def _once_accepted(flow: FlowGraph, staged_results: list[Any], *, changes: bool = True) -> Any:
    """The steps and their inputs once the staged work is accepted, as the canvas then has them: an input that is
    deleted is gone, and where only one input fits a new connection counts and not the one before it, whose
    disconnection may still be to come. Without ``changes`` the staged settings changes are left out."""
    from flowfile_core.ai import diff, diff_checks
    from flowfile_core.configs.node_store import node_dict

    graph_diff = diff.bundle_staged_results(staged_results)
    if not changes:
        graph_diff.modifications = []
    proposed = diff_checks._proposed(flow, graph_diff)
    newest = {(target, handle): source for source, target, handle in _ends(graph_diff.connections_added)}
    for node_id, step in proposed.steps.items():
        template = node_dict.get(step.node_type)
        for handle, sources in proposed.inputs[node_id].items():
            takes_one = handle != "input-0" or (template is not None and template.input <= 2)
            if takes_one and (node_id, handle) in newest:
                sources[:] = [newest[node_id, handle]]
            sources[:] = [source for source in sources if source in proposed.steps]
    return proposed


def _ends(connections: list[Any]) -> list[tuple[int, int, str]]:
    """The source, target and input handle of each staged connection."""
    from flowfile_core.schemas.input_schema import NodeConnection

    made = [NodeConnection.model_validate(c.connection) for c in connections]
    return [
        (c.output_connection.node_id, c.input_connection.node_id, c.input_connection.connection_class) for c in made
    ]


def staged_inputs(session: sessions.AgentSession, flow: FlowGraph) -> dict[int, dict[str, list[int]]]:
    """What every step reads, by input handle, whose inputs the session's staged connections, disconnections and
    deletions change. A step they leave alone is not in it, nor one with an input per slot (Run Flow). An input that a
    staged settings change names is not counted: the next change of that step replaces it. Never raises."""
    from flowfile_core.ai import diff

    try:
        graph_diff = diff.bundle_staged_results(session.staged_results)
        gone = {d.delete_node_id for d in graph_diff.deletions}
        touched = {target for _, target, _ in _ends([*graph_diff.connections_added, *graph_diff.connections_removed])}
        if gone:
            touched |= {node.node_id for node in flow.nodes if gone.intersection(node.node_inputs.input_ids)}
        if not touched:
            return {}
        proposed = _once_accepted(flow, session.staged_results, changes=False)
        by_slot = {node.node_id for node in flow.nodes if node.accepts_dynamic_inputs}
        return {
            node_id: {handle: list(sources) for handle, sources in proposed.inputs[node_id].items()}
            for node_id in touched - by_slot
            if node_id in proposed.steps
        }
    except Exception:  # noqa: BLE001
        logger.warning("planner: staged connections were not followed", exc_info=True)
        return {}


def _predict_below(
    flow: FlowGraph,
    proposed: Any,
    columns_of: dict[int, list[Any]],
    moved: set[int],
    run_budget: ZeroRowBudget | None = None,
    *,
    settled: int | None = None,
) -> set[int]:
    """Put in ``columns_of`` the columns of every step in ``moved`` and every step below one, in order, over the
    inputs ``proposed`` gives it; an empty list for one whose columns cannot be told. ``settled`` is a step whose
    columns are right already. Returns the steps looked at, ``settled`` included."""
    from flowfile_core.ai import diff_checks
    from flowfile_core.ai.tools.predictor import (
        ZeroRowBudget,
        _resolve_upstream_schemas,
        predict_schema_checked,
        with_steps_below,
    )
    from flowfile_core.configs.node_store import node_dict

    budget = (run_budget or ZeroRowBudget()).for_step()
    looked_at = set() if settled is None else {settled}
    for step in diff_checks._in_order(proposed):
        inputs = proposed.inputs[step.node_id]
        right = inputs["input-1"]
        ids = [*inputs["input-0"], *right]
        if step.node_id == settled or not (step.node_id in moved or looked_at.intersection(ids)):
            continue
        looked_at.add(step.node_id)
        template = node_dict.get(step.node_type)
        needed = 1 if template is None or template.multi else template.min_inputs or template.input
        above = with_steps_below(flow, columns_of, ids, budget=budget)
        known, _ = _resolve_upstream_schemas(flow, ids, staged_schemas=above)
        columns = None
        if step.setting_input is not None and len(ids) >= needed and len(known) == len(set(ids)):
            columns, _ = predict_schema_checked(
                step.node_type,
                step.setting_input,
                known,
                main_input_node_ids=inputs["input-0"],
                right_input_node_id=right[0] if right else None,
                flow=flow,
                budget=budget,
            )
        columns_of[step.node_id] = columns or []
    return looked_at


def _step_id(entry: Any) -> int | None:
    """The step a staged add or settings change is about, ``None`` for any other staged result."""
    payload = entry.staged_node_payload if isinstance(entry.staged_node_payload, dict) else {}
    if entry.tool_name == _UPDATE_SETTINGS:
        node_id = payload.get("node_id")
    elif entry.tool_name.startswith(_ADD_PREFIX):
        node_id = (payload.get("settings") or {}).get("node_id")
    else:
        return None
    return node_id if isinstance(node_id, int) else None


def predict_again_below(
    session: sessions.AgentSession, flow: FlowGraph, node_id: int, *, run_budget: ZeroRowBudget | None = None
) -> None:
    """Work out again the columns of every staged step and every staged change below ``node_id``, whose settings a
    run just changed: they were predicted over the columns it had before, and a step added on one of them would be
    judged by names that are gone.

    Goes down the flow as it is once the staged work is accepted, steps of the canvas in between included, and puts
    the columns on the staged payloads (``session.staged_results``). A step whose columns cannot be told any more has
    none there, so nothing below it is judged by the old ones. Never raises. Predicts, so call it in a thread.
    """
    from flowfile_core.ai.tools.predictor import schema_to_dict_list

    staged = [entry for entry in session.staged_results if _step_id(entry) not in (None, node_id)]
    if not staged:
        return
    try:
        columns_of = _collect_staged_upstream_schemas(session, flow, run_budget=run_budget)
        proposed = _once_accepted(flow, session.staged_results)
        moved = _predict_below(flow, proposed, columns_of, set(), run_budget, settled=node_id)
        for entry in staged:
            if _step_id(entry) in moved:
                listed = schema_to_dict_list(columns_of[_step_id(entry)] or None)
                entry.staged_node_payload["predicted_output_schema"] = listed
    except Exception:  # noqa: BLE001
        logger.warning("planner: columns below changed step %s were not worked out again", node_id, exc_info=True)


def kept_with_staged(
    session: sessions.AgentSession, flow: FlowGraph, kept: Collection[str], result: Any = None
) -> frozenset[str]:
    """``kept``, the columns kept from AI, with every name the canvas and the session's staged steps derive from one
    (:func:`~flowfile_core.ai.data_rule.with_derived`): a staged join's ``right_email`` is on no canvas node.

    ``result`` is the tool result about to be told to the model: the step it stages counts, and so do the names it
    lists itself, on the step it is about or on none.
    """
    if not kept:
        return frozenset()
    from flowfile_core.ai import diff, diff_checks

    entries = list(session.staged_results)
    payload = getattr(result, "staged_node_payload", None)
    if payload and result.status != "rejected":
        entries.append(diff.StagedToolEntry(tool_name=result.tool_name, staged_node_payload=payload))
    staged = _collect_staged_upstream_schemas(SimpleNamespace(staged_results=entries))
    names = [str(c["name"]) for c in getattr(result, "predicted_output_schema", None) or [] if c.get("name")]
    names += [str(name) for name in (getattr(result, "extra", None) or {}).get("available_columns") or []]
    steps: dict[int, SimpleNamespace] = {}
    try:
        proposed = diff_checks._proposed(flow, diff.bundle_staged_results(entries))
        for node_id, step in proposed.steps.items():
            node = flow.get_node(node_id)
            held = getattr(node, "node_schema", None)
            predicted = staged.get(node_id) or getattr(held, "predicted_schema", None)
            if node_id == getattr(result, "node_id", None) and not payload:
                predicted = [SimpleNamespace(column_name=name) for name in names] or predicted
            schema = SimpleNamespace(predicted_schema=predicted, result_schema=getattr(held, "result_schema", None))
            steps[node_id] = SimpleNamespace(setting_input=step.setting_input, node_schema=schema, all_inputs=[])
        for node_id, step in steps.items():
            ids = [uid for given in proposed.inputs[node_id].values() for uid in given]
            step.all_inputs = [steps[uid] for uid in ids if uid in steps]
    except Exception:  # noqa: BLE001
        logger.warning("planner: names staged steps derive from a kept column were read by name only", exc_info=True)
        steps = {}
    nodes = list(steps.values()) or list(getattr(flow, "nodes", None) or [])
    told = SimpleNamespace(predicted_schema=[SimpleNamespace(column_name=name) for name in names], result_schema=None)
    reply = SimpleNamespace(setting_input=None, node_schema=told, all_inputs=nodes)
    return data_rule.with_derived(SimpleNamespace(nodes=[*nodes, reply]), kept)
