"""Staged-result → mirror-graph upstream schema bridge.

The predictor's mirror walk consults ``flow.get_node(uid)`` to fetch an
upstream's predicted schema. Within a single agent turn, the planner can
emit chained adds (filter → sort → group_by) where the second add's
upstream is the just-staged-but-not-yet-applied first add — by
definition not in ``flow.nodes``. These helpers serialise the staged
``predicted_output_schema`` back into ``FlowfileColumn``-shaped objects
so the predictor's Tier 0a lookup can resolve them.

:func:`predict_again_below` keeps those columns right when a step above
them changes later, and :func:`kept_with_staged` names what the staged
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
    session: sessions.AgentSession,
) -> dict[int, list[Any]]:
    """Build ``{node_id: list[FlowfileColumn-like]}`` for every prior
    in-batch staged ``add_*`` whose predicted output schema is known, and
    for every step of the canvas with a staged settings change.

    A changed step of the canvas gives the columns it has once the change
    is accepted, not the ones it has now; an empty list says they are not
    known, so nothing below it is judged by its old columns. The latest
    change per step counts, and a reverted one has left
    ``session.staged_results``.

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
    return out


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


def predict_again_below(session: sessions.AgentSession, flow: FlowGraph, node_id: int) -> None:
    """Work out again the columns of every staged step and every staged change below ``node_id``, whose settings a
    run just changed: they were predicted over the columns it had before, and a step added on one of them would be
    judged by names that are gone.

    Goes down the flow as it is once the staged work is accepted, steps of the canvas in between included, and puts
    the columns on the staged payloads (``session.staged_results``). A step whose columns cannot be told any more has
    none there, so nothing below it is judged by the old ones. Never raises. Predicts, so call it in a thread.
    """
    from flowfile_core.ai import diff, diff_checks
    from flowfile_core.ai.tools.predictor import (
        _resolve_upstream_schemas,
        predict_schema_checked,
        schema_to_dict_list,
        with_steps_below,
    )

    staged = [entry for entry in session.staged_results if _step_id(entry) not in (None, node_id)]
    if not staged:
        return
    try:
        proposed = diff_checks._proposed(flow, diff.bundle_staged_results(session.staged_results))
        columns_of: dict[int, list[Any]] = _collect_staged_upstream_schemas(session)
        moved = {node_id}
        for step in diff_checks._in_order(proposed):
            main, right = proposed.inputs[step.node_id]["input-0"], proposed.inputs[step.node_id]["input-1"]
            ids = [*main, *right]
            if step.node_id == node_id or not moved.intersection(ids):
                continue
            moved.add(step.node_id)
            known, _ = _resolve_upstream_schemas(flow, ids, staged_schemas=with_steps_below(flow, columns_of, ids))
            columns = None
            if step.setting_input is not None and len(known) == len(set(ids)):
                columns, _ = predict_schema_checked(
                    step.node_type,
                    step.setting_input,
                    known,
                    right_input_node_id=right[0] if right else None,
                    flow=flow,
                )
            columns_of[step.node_id] = columns or []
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
