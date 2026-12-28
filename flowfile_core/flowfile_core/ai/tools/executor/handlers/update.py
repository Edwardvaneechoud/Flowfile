"""``update_node_settings`` handler.

Mirrors :func:`_handle_add_node`'s shape: puts the live value back for
each mark of the data rule the new settings hold (:func:`put_back_marks`),
refusing a mark that is not where the model was shown it,
validates new settings via the
Pydantic class for the live node's type, runs the network-egress check
for code-bearing settings, resolves upstream schemas via the existing
wiring (or the new primary input a changed ``depending_on_id`` names,
which re-connects the node), validates column references,
predicts the new output schema, then either stages the modification
for a :class:`GraphDiff` or re-fires the production ``add_<node_type>``
path so the live node inherits the new settings.
"""

from __future__ import annotations

import copy
import logging
from typing import Any

from pydantic import BaseModel, ValidationError

from flowfile_core.ai import data_rule, node_policy, safety
from flowfile_core.ai.tools import step_menu
from flowfile_core.ai.tools.classification import classify_node_type
from flowfile_core.ai.tools.dry_run import DryRunCache, dry_run_code
from flowfile_core.ai.tools.predictor import (
    ZeroRowBudget,
    _resolve_upstream_schemas,
    collect_column_refs,
    predict_schema_checked,
    schema_to_dict_list,
    with_steps_below,
)
from flowfile_core.flowfile.flow_data_engine.polars_code_parser import polars_code_parser
from flowfile_core.flowfile.flow_graph import add_connection, delete_connection, validate_connection
from flowfile_core.flowfile.flow_node.flow_node import SETTINGS_DIGEST_EXCLUDE
from flowfile_core.schemas import input_schema
from flowfile_core.schemas.schemas import get_settings_class_for_node_type

from .._internal import (
    ExecutionMode,
    ResultStatus,
    ToolExecutionResult,
    _extract_code,
    _record_event,
    _reject_and_audit,
    _resolve_output_names,
)
from ..coercions import _coerce_catalog_write, _coerce_to_int_or_none
from ..refusals import (
    COLUMNS_KNOWN_ONCE_RUN,
    HIDDEN_VALUE_FOR_PERSON,
    _detect_sink_upstreams,
    _format_settings_validation_refusal,
    _format_sink_upstream_refusal,
)
from .add import (
    _diff_warnings,
    _first_mark,
    _place_step,
    _polars_code_column_warnings,
    _validate_formula_entries_or_reject,
    _validate_polars_code_body_or_reject,
    _validate_python_script_body_or_reject,
    _weigh_problem,
)

logger = logging.getLogger(__name__)


def _handle_update_node_settings(
    *,
    tool_name: str,
    tool_args: dict[str, Any],
    redacted_args: dict[str, Any],
    flow,
    session_id: str,
    user_id: int,
    mode: ExecutionMode,
    dry_run_cache: DryRunCache,
    extra_upstream_schemas: dict[int, Any] | None = None,
    send_values: bool = False,
    staged_steps: dict[int, dict[str, Any]] | None = None,
    staged_changes: dict[int, dict[str, Any]] | None = None,
    staged_inputs: dict[int, dict[str, list[int]]] | None = None,
    run_budget: ZeroRowBudget | None = None,
) -> ToolExecutionResult:
    """Modify an existing node's settings.

    The stage payload carries ``kind="modification"`` plus old and new
    settings dicts so the diff preview can render an old-vs-new view;
    the old-settings capture happens at stage time (not apply time) so a
    rejected diff reverts to what the user was looking at when reviewing.

    A node the caller's session staged and has not applied (``staged_steps``) is no node of the canvas yet: its
    change is the step staged again with the new settings (:func:`_restage_own_step`). Settings that equal the canvas's
    take back the change the session staged for the node (``staged_changes``), told by ``extra["reverted_node_id"]``.

    A node whose inputs the session's staged connections change (``staged_inputs``) is checked against the columns of
    the inputs it then has, and against none while it has fewer than on the canvas: a connection may still follow.
    Its Polars code may fit the inputs it then has or those of the canvas (:func:`_input_count`).
    """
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
                f"update_node_settings requires an integer node_id (got {got_type}). "
                'Example payload: {"flow_id": 1, "node_id": 5, "settings": {...}}. '
                "Pass node ids as integers, not JSON-encoded strings."
            ),
        )

    settings_payload = tool_args.get("settings")
    if not isinstance(settings_payload, dict):
        return _reject_and_audit(
            tool_name=tool_name,
            tool_args=redacted_args,
            session_id=session_id,
            user_id=user_id,
            flow_id=flow.flow_id,
            refusal_reason=None,
            refusal_detail="update_node_settings requires a settings object",
        )

    target_node = flow.get_node(node_id)
    if target_node is None and node_id in (staged_steps or {}):
        return _restage_own_step(
            staged=staged_steps[node_id],
            node_id=node_id,
            settings_payload=settings_payload,
            tool_name=tool_name,
            redacted_args=redacted_args,
            flow=flow,
            session_id=session_id,
            user_id=user_id,
            dry_run_cache=dry_run_cache,
            staged_steps=staged_steps,
            extra_upstream_schemas=extra_upstream_schemas,
            inputs=(staged_inputs or {}).get(node_id),
            run_budget=run_budget,
        )
    if target_node is None:
        return _reject_and_audit(
            tool_name=tool_name,
            tool_args=redacted_args,
            session_id=session_id,
            user_id=user_id,
            flow_id=flow.flow_id,
            refusal_reason=None,
            refusal_detail=(
                f"node {node_id} not found in flow {flow.flow_id}. If node {node_id} is staged, not yet on the "
                "canvas: change its settings in the step that adds it."
            ),
        )

    # The call names the node; ids inside the settings never pick another one.
    settings_payload = {**settings_payload, "flow_id": flow.flow_id, "node_id": node_id}

    node_type = getattr(target_node, "node_type", None)
    if not isinstance(node_type, str) or not node_type:
        return _reject_and_audit(
            tool_name=tool_name,
            tool_args=redacted_args,
            session_id=session_id,
            user_id=user_id,
            flow_id=flow.flow_id,
            refusal_reason=None,
            refusal_detail=f"node {node_id} has no resolvable node_type",
        )

    if node_policy.refused(node_type, "update", getattr(target_node, "setting_input", None)) or node_policy.refused(
        node_type, "update", settings_payload
    ):
        return _reject_and_audit(
            tool_name=tool_name,
            tool_args=redacted_args,
            session_id=session_id,
            user_id=user_id,
            flow_id=flow.flow_id,
            refusal_reason="node_policy",
            refusal_detail=node_policy.refusal_detail(node_type, "update"),
        )

    settings_cls = get_settings_class_for_node_type(node_type)
    if settings_cls is None:
        return _reject_and_audit(
            tool_name=tool_name,
            tool_args=redacted_args,
            session_id=session_id,
            user_id=user_id,
            flow_id=flow.flow_id,
            refusal_reason=None,
            refusal_detail=f"unknown node type: {node_type!r}",
        )

    # Capture the live (pre-change) settings BEFORE validation. This is the
    # truth the diff-preview UI renders against and the value Reject would
    # restore — we want it stable even if the new settings later fail.
    old_settings_dict: dict[str, Any] = {}
    current_settings = getattr(target_node, "setting_input", None)
    if isinstance(current_settings, BaseModel):
        try:
            old_settings_dict = current_settings.model_dump(mode="json")
        except Exception:  # noqa: BLE001 — defensive serialisation
            logger.warning("could not serialise existing settings for node %s", node_id)

    given_form: dict[str, Any] | None = None
    kept_places: list[Place] = []
    if settings_cls is input_schema.UserDefinedNode:
        settings_payload, given_form, kept_places = step_menu.custom_update(settings_payload, old_settings_dict)

    # A mark stands for data the model was not shown: the setting stays as it is, and the mark is never written.
    shown = None
    if _first_mark(settings_payload) is not None:
        shown = data_rule.without_names(
            data_rule.settings_without_values(current_settings), data_rule.flow_kept_columns(flow, user_id)
        )
    try:
        settings_payload, marked = put_back_marks(settings_payload, old_settings_dict, shown)
    except (MarkMoved, MarkWithoutValue) as exc:
        for_model = (
            exc.for_model()
            if isinstance(exc, MarkMoved)
            else (
                f"settings.{exc.where} holds {exc.mark!r}, which stands for data you were not shown and means the "
                f"setting as it is, but node {node_id} has no setting there to keep. Write a value of your own there, "
                "or keep the field where it was shown."
            )
        )
        return _reject_and_audit(
            tool_name=tool_name,
            tool_args=redacted_args,
            session_id=session_id,
            user_id=user_id,
            flow_id=flow.flow_id,
            refusal_reason="settings_validation",
            refusal_detail=HIDDEN_VALUE_FOR_PERSON,
            refusal_detail_short=for_model,
        )

    if kept_places and (not send_values or data_rule.flow_kept_columns(flow, user_id)):
        # A form value the call did not give was never shown, so the reply marks it too.
        marked += [(place, data_rule.LEFT_OUT_MARK) for place in kept_places]
    settings_payload = keep_unsent_fields(settings_payload, old_settings_dict)

    # --- Refusal stage 1: Pydantic shape ---
    try:
        # The node acts as the caller, whatever user its arguments name.
        new_settings = settings_cls.model_validate({**settings_payload, "user_id": user_id})
    except ValidationError as exc:
        return _reject_and_audit(
            tool_name=tool_name,
            tool_args=redacted_args,
            session_id=session_id,
            user_id=user_id,
            flow_id=flow.flow_id,
            refusal_reason="settings_validation",
            refusal_detail=_format_settings_validation_refusal(exc=exc, settings_cls=settings_cls, node_type=node_type),
        )

    if given_form is not None:
        wrong = step_menu.form_refusal(node_type, new_settings.settings, given=given_form)
        if wrong is not None:
            return _reject_and_audit(
                tool_name=tool_name,
                tool_args=redacted_args,
                session_id=session_id,
                user_id=user_id,
                flow_id=flow.flow_id,
                refusal_reason="settings_validation",
                refusal_detail=wrong,
            )

    if _settings_equal(current_settings, new_settings) and mode == "stage" and node_id in (staged_changes or {}):
        audit_row = _record_event(
            session_id=session_id,
            user_id=user_id,
            tool_name=tool_name,
            flow_id=flow.flow_id,
            tool_args=redacted_args,
            result_status="success",
        )
        return ToolExecutionResult(
            status="staged",
            tool_name=tool_name,
            node_id=node_id,
            audit_id=audit_row.id if audit_row is not None else None,
            executed_args=redacted_args,
            extra={
                "reverted_node_id": node_id,
                "text": (
                    f"Node {node_id} is as the canvas has it again: the change you had proposed for it is no longer "
                    "part of what the person reviews."
                ),
            },
        )
    if _settings_equal(current_settings, new_settings):
        return _reject_and_audit(
            tool_name=tool_name,
            tool_args=redacted_args,
            session_id=session_id,
            user_id=user_id,
            flow_id=flow.flow_id,
            refusal_reason="no_change",
            refusal_detail=(
                f"Nothing would change on node {node_id}: the settings equal the node's current settings. "
                "Change the setting that needs fixing, or stop without editing the node."
            ),
        )

    rewired = (staged_inputs or {}).get(node_id)

    # --- Refusal stage 2: network egress (code-bearing nodes only) ---
    code = _extract_code(node_type, new_settings)
    if code is not None:
        egress_labels = safety.detect_network_egress(code)
        if egress_labels:
            return _reject_and_audit(
                tool_name=tool_name,
                tool_args=redacted_args,
                session_id=session_id,
                user_id=user_id,
                flow_id=flow.flow_id,
                refusal_reason="network_egress",
                refusal_detail=f"blocked: {', '.join(egress_labels)}",
            )

        # --- Refusal stage 2.5: polars_code sandbox validation ---
        on_canvas = len(getattr(target_node.node_inputs, "main_inputs", None) or [])
        polars_rejection = _validate_polars_code_body_or_reject(
            node_type=node_type,
            code=code,
            tool_name=tool_name,
            redacted_args=redacted_args,
            session_id=session_id,
            user_id=user_id,
            flow_id=flow.flow_id,
            num_inputs=on_canvas if rewired is None else _input_count(code, len(rewired.get("input-0", [])), on_canvas),
        )
        if polars_rejection is not None:
            return polars_rejection

        # --- Refusal stage 2.6: python_script sandbox validation ---
        script_rejection = _validate_python_script_body_or_reject(
            node_type=node_type,
            code=code,
            tool_name=tool_name,
            redacted_args=redacted_args,
            session_id=session_id,
            user_id=user_id,
            flow_id=flow.flow_id,
        )
        if script_rejection is not None:
            return script_rejection

    # Upstreams come off the live node or the staged wiring; a changed depending_on_id re-connects it.
    main_input_ids: list[int] = []
    main_inputs = getattr(target_node.node_inputs, "main_inputs", None) or []
    for upstream in main_inputs:
        try:
            main_input_ids.append(int(upstream.node_id))
        except (TypeError, ValueError, AttributeError):
            continue
    if rewired is not None:
        main_input_ids = list(rewired.get("input-0", []))
    reconnect_from = _new_primary_input(
        getattr(current_settings, "depending_on_id", None),
        getattr(new_settings, "depending_on_id", None),
        main_input_ids,
        node_id,
    )
    if reconnect_from is not None:
        # Live never removes a connection at once: the change goes into the diff the user reviews.
        mode = "stage"
        from_node = flow.get_node(reconnect_from)
        refusal = None
        sinks = _detect_sink_upstreams(flow, [reconnect_from], staged_steps)
        if from_node is None and not sinks and reconnect_from not in (extra_upstream_schemas or {}):
            refusal = (
                f"depending_on_id {reconnect_from} names no node on the canvas and no node staged in this session; "
                f"to re-connect node {node_id}, set it to the id of the node whose columns it should read."
            )
        elif sinks:
            refusal = _format_sink_upstream_refusal(flow, sinks, staged_steps)
        elif from_node is not None:
            problem = validate_connection(from_node, target_node, None, None, staged=True)
            refusal = problem.detail if problem is not None else None
        if refusal is not None:
            return _reject_and_audit(
                tool_name=tool_name,
                tool_args=redacted_args,
                session_id=session_id,
                user_id=user_id,
                flow_id=flow.flow_id,
                refusal_reason="upstream_is_sink" if sinks else "reconnect_invalid",
                refusal_detail=refusal,
            )
        main_input_ids = [reconnect_from]
    right_input_obj = getattr(target_node.node_inputs, "right_input", None)
    right_input_id: int | None = None
    if right_input_obj is not None:
        try:
            right_input_id = int(right_input_obj.node_id)
        except (TypeError, ValueError, AttributeError):
            right_input_id = None
    short = False
    if rewired is not None:
        held = len(main_inputs) + (right_input_id is not None)
        right_input_id = next(iter(rewired.get("input-1", [])), None)
        short = len(main_input_ids) + (right_input_id is not None) < held

    upstream_ids = list(main_input_ids)
    if right_input_id is not None and right_input_id not in upstream_ids:
        upstream_ids.append(right_input_id)
    run_budget = run_budget or ZeroRowBudget()
    extra_upstream_schemas = with_steps_below(flow, extra_upstream_schemas, upstream_ids, budget=run_budget.for_step())
    upstream_schemas, warnings = _resolve_upstream_schemas(flow, upstream_ids, staged_schemas=extra_upstream_schemas)

    formula_rejection = _validate_formula_entries_or_reject(
        node_type=node_type,
        settings=new_settings,
        main_input_id=next(iter(main_input_ids), None),
        upstream_schemas=upstream_schemas,
        staged_ids=extra_upstream_schemas,
        tool_name=tool_name,
        redacted_args=redacted_args,
        session_id=session_id,
        user_id=user_id,
        flow_id=flow.flow_id,
    )
    if formula_rejection is not None:
        return formula_rejection

    # --- Refusal stage 3: column refs ---
    # With an input whose columns are not known, a name may be a column of that input.
    refs = collect_column_refs(node_type, new_settings)
    if refs and upstream_schemas and not short and all(uid in upstream_schemas for uid in upstream_ids):
        available: list[str] = []
        seen: set[str] = set()
        for cols in upstream_schemas.values():
            for col in cols:
                if col.column_name not in seen:
                    seen.add(col.column_name)
                    available.append(col.column_name)
        missing = safety.validate_column_references(refs, available)
        if missing:
            detail = f"missing columns: {', '.join(missing)}"
            if "depending_on_id" in settings_cls.model_fields and reconnect_from is None:
                detail += (
                    f". They are not in the input of node {node_id}. If another node has them, put that node's id "
                    f"in ``depending_on_id`` in these settings: the change then re-connects node {node_id} to it."
                )
            return _reject_and_audit(
                tool_name=tool_name,
                tool_args=redacted_args,
                session_id=session_id,
                user_id=user_id,
                flow_id=flow.flow_id,
                refusal_reason="unknown_columns",
                refusal_detail=detail,
                extra={"missing_columns": missing, "available_columns": available},
            )

    # --- Predict output schema ---
    node_class = classify_node_type(node_type, new_settings)
    predicted: list[Any] | None = None
    diff_warnings: list[dict[str, Any]] = []
    if short:
        warnings.append(f"node {node_id} is disconnected from an input: its columns are known once it is reconnected")
    elif node_class == "dynamic":
        if code is None:
            warnings.append(f"dynamic node {node_type} has no code-bearing field; output schema cannot be predicted")
        elif not upstream_schemas and main_input_ids:
            warnings.append("upstream schema unresolved — kernel dry-run skipped; output schema deferred until run")
        elif node_type == "polars_code":
            warnings.extend(_polars_code_column_warnings(node_type, code, upstream_ids, upstream_schemas))
            warnings.append(COLUMNS_KNOWN_ONCE_RUN)
        elif not main_input_ids:
            warnings.append(f"dynamic node {node_type} has no upstream; output schema cannot be predicted")
        else:
            try:
                predicted = dry_run_code(
                    flow=flow,
                    node_id=node_id,
                    upstream_node_ids=main_input_ids,
                    code=code,
                    output_names=_resolve_output_names(node_type, new_settings),
                    cache=dry_run_cache,
                    upstream_schemas=upstream_schemas,
                    node_type=node_type,
                )
            except Exception as exc:
                logger.warning("dry-run failed for %s/%s on update: %s", node_type, node_id, exc)
                warnings.append(f"kernel dry-run failed: {exc}; output schema deferred")
    else:
        budget = run_budget.for_step()
        predicted, problem = predict_schema_checked(
            node_type,
            new_settings,
            upstream_schemas,
            main_input_node_ids=main_input_ids,
            right_input_node_id=right_input_id,
            flow=flow,
            check_types=True,
            budget=budget,
        )
        weighed = _weigh_problem(
            problem,
            node_type=node_type,
            node_id=node_id,
            input_ids=upstream_ids,
            upstream_schemas=upstream_schemas,
            staged_ids=extra_upstream_schemas,
            settings=new_settings,
            hidden_values=bool(marked),
        )
        if weighed.refusal_detail is not None:
            return _reject_and_audit(
                tool_name=tool_name,
                tool_args=redacted_args,
                session_id=session_id,
                user_id=user_id,
                flow_id=flow.flow_id,
                refusal_reason=weighed.refusal_reason,
                refusal_detail=weighed.refusal_detail,
            )
        if weighed.model_warning is not None:
            warnings.append(weighed.model_warning)
        diff_warnings = _diff_warnings(weighed, budget, node_id)

    # --- Audit annotation: flag database_reader query changes as high-risk ---
    db_query_changed = False
    if node_type == "database_reader":
        old_db = old_settings_dict.get("database_settings") or {}
        new_db = new_settings.model_dump(mode="json").get("database_settings") or {}
        old_query = old_db.get("query")
        new_query = new_db.get("query")
        if old_query is not None and new_query is not None and old_query != new_query:
            db_query_changed = True
            logger.warning(
                "high-risk: database_reader query changed by AI agent",
                extra={"node_id": node_id, "session_id": session_id},
            )
            warnings.append("high-risk: database_reader query was modified by the agent")

    # --- Apply or stage ---
    if mode == "stage":
        # The staged settings keep the marks, as they go back to the model; the diff fills them from old_settings.
        staged_settings = new_settings.model_dump(mode="json")
        for where, mark in marked:
            _set_at(staged_settings, where, mark)
        payload = {
            "kind": "modification",
            "node_id": node_id,
            "node_type": node_type,
            "old_settings": old_settings_dict,
            "new_settings": staged_settings,
            "predicted_output_schema": schema_to_dict_list(predicted),
            "high_risk": db_query_changed,
            "settings_digest": target_node.settings_digest(),
        }
        if diff_warnings:
            payload["diff_warnings"] = diff_warnings
        audit_row = _record_event(
            session_id=session_id,
            user_id=user_id,
            tool_name=tool_name,
            flow_id=flow.flow_id,
            tool_args=redacted_args,
            result_status="success",
        )
        return ToolExecutionResult(
            status="staged",
            tool_name=tool_name,
            node_id=node_id,
            predicted_output_schema=schema_to_dict_list(predicted),
            warnings=warnings,
            audit_id=audit_row.id if audit_row is not None else None,
            executed_args=redacted_args,
            staged_node_payload=payload,
        )

    # mode == "apply"
    try:
        _apply_update_node_settings(flow, node_type, new_settings)
    except Exception as exc:
        logger.warning("apply failed for update_node_settings %s/%s: %s", node_type, node_id, exc)
        return _reject_and_audit(
            tool_name=tool_name,
            tool_args=redacted_args,
            session_id=session_id,
            user_id=user_id,
            flow_id=flow.flow_id,
            refusal_reason=None,
            refusal_detail=f"apply failed: {exc}",
        )

    audit_row = _record_event(
        session_id=session_id,
        user_id=user_id,
        tool_name=tool_name,
        flow_id=flow.flow_id,
        tool_args=redacted_args,
        result_status="success",
    )
    status: ResultStatus = "warned" if warnings else "applied"
    return ToolExecutionResult(
        status=status,
        tool_name=tool_name,
        node_id=node_id,
        predicted_output_schema=schema_to_dict_list(predicted),
        warnings=warnings,
        audit_id=audit_row.id if audit_row is not None else None,
        executed_args=redacted_args,
    )


def _input_count(code: str, now: int, before: int) -> int | None:
    """The number of inputs to check Polars ``code`` against while staged connections change its step's inputs from
    ``before`` to ``now``; ``None``, for not known, while it has none.

    The change may come between a disconnection and the connection that replaces it, in either order, so code that
    fits only the ``before`` inputs is checked against those. The finished change is checked against the inputs it ends
    with (``diff_checks._code_problem``).
    """
    count = now or None
    if polars_code_parser.contract_error(code, count) and polars_code_parser.contract_error(code, before) is None:
        return before
    return count


def _restage_own_step(
    *,
    staged: dict[str, Any],
    node_id: int,
    settings_payload: dict[str, Any],
    tool_name: str,
    redacted_args: dict[str, Any],
    flow,
    session_id: str,
    user_id: int,
    dry_run_cache: DryRunCache,
    staged_steps: dict[int, dict[str, Any]],
    extra_upstream_schemas: dict[int, Any] | None,
    inputs: dict[str, list[int]] | None = None,
    run_budget: ZeroRowBudget | None = None,
) -> ToolExecutionResult:
    """Change a step the session staged itself: stage it again with the new settings, through the checks of a new
    step, under its own id and where it was placed.

    The result is that of the step's ``flowfile.graph.add_<type>`` tool, whose name it carries, so the change the
    person reviews holds the step once, as an added step with its latest settings, and never as a changed or removed
    one. A ``depending_on_id`` that names another step re-points a step with one input. ``inputs`` are the ones staged
    connections give the step, in place of those it was staged with. While they are fewer, a connection may still
    follow: the step keeps the inputs it was staged with, which the staged disconnection takes away at accept, and is
    not judged by their columns. Polars code is judged by the number of its inputs (:func:`_input_count`).
    """
    from .._internal import InsertionContext
    from .add import _handle_add_node

    node_type = staged.get("node_type")
    old_settings = staged.get("settings") if isinstance(staged.get("settings"), dict) else {}
    context = dict(staged.get("insertion_context") or {})
    if not isinstance(node_type, str) or not old_settings:
        return _reject_and_audit(
            tool_name=tool_name,
            tool_args=redacted_args,
            session_id=session_id,
            user_id=user_id,
            flow_id=flow.flow_id,
            refusal_reason=None,
            refusal_detail=f"node {node_id} is staged, but its settings cannot be read; add the step again instead.",
        )
    if node_type == "catalog_writer":
        settings_payload = _over_staged_write(settings_payload, old_settings)
    new_settings = keep_unsent_fields({**settings_payload, "flow_id": flow.flow_id, "node_id": node_id}, old_settings)
    if new_settings == old_settings:
        return _reject_and_audit(
            tool_name=tool_name,
            tool_args=redacted_args,
            session_id=session_id,
            user_id=user_id,
            flow_id=flow.flow_id,
            refusal_reason="no_change",
            refusal_detail=(
                f"Nothing would change on node {node_id}: the settings equal the ones it was staged with. "
                "Change the setting that needs fixing, or stop without editing the node."
            ),
        )
    if inputs is not None:
        before = [*(context.get("upstream_node_ids") or []), context.get("right_input_node_id")]
        before = [uid for uid in before if uid is not None]
        main, right = list(inputs.get("input-0", [])), next(iter(inputs.get("input-1", [])), None)
        if node_type == "polars_code":
            code = str((new_settings.get("polars_code_input") or {}).get("polars_code") or "")
            moved = not before or _input_count(code, len(main), len(before)) == (len(main) or None)
        else:
            moved = len(main) + (right is not None) >= len(before)
            if not moved:
                extra_upstream_schemas = {**(extra_upstream_schemas or {}), **{uid: [] for uid in before}}
        if moved:
            context["upstream_node_ids"], context["right_input_node_id"] = main, right
    upstream = [uid for uid in context.get("upstream_node_ids") or [] if isinstance(uid, int)]
    wanted = new_settings.get("depending_on_id")
    if (
        isinstance(wanted, int)
        and not isinstance(wanted, bool)
        and wanted != node_id
        and wanted != old_settings.get("depending_on_id")
        and len(upstream) <= 1
        and context.get("right_input_node_id") is None
        and wanted not in upstream
    ):
        if flow.get_node(wanted) is None and wanted not in staged_steps:
            return _reject_and_audit(
                tool_name=tool_name,
                tool_args=redacted_args,
                session_id=session_id,
                user_id=user_id,
                flow_id=flow.flow_id,
                refusal_reason="reconnect_invalid",
                refusal_detail=(
                    f"depending_on_id {wanted} names no node on the canvas and no node staged in this session; "
                    f"to re-connect node {node_id}, set it to the id of the node whose columns it should read."
                ),
            )
        if node_id in _reads_through(wanted, staged_steps):
            return _reject_and_audit(
                tool_name=tool_name,
                tool_args=redacted_args,
                session_id=session_id,
                user_id=user_id,
                flow_id=flow.flow_id,
                refusal_reason="would_create_cycle",
                refusal_detail=(
                    f"node {wanted} reads from node {node_id}, directly or through other staged steps, so node "
                    f"{node_id} cannot read from it. Point node {wanted} at another step first."
                ),
            )
        context["upstream_node_ids"] = [wanted]
    add_name = f"flowfile.graph.add_{node_type}"
    own_schema_left_out = {uid: cols for uid, cols in (extra_upstream_schemas or {}).items() if uid != node_id}
    result = _handle_add_node(
        node_type=node_type,
        tool_name=add_name,
        tool_args=new_settings,
        redacted_args=safety.redact_secrets(new_settings),
        insertion_context=InsertionContext(**context),
        flow=flow,
        session_id=session_id,
        user_id=user_id,
        mode="stage",
        dry_run_cache=dry_run_cache,
        extra_upstream_schemas=own_schema_left_out or None,
        staged_steps=staged_steps,
        run_budget=run_budget,
    )
    if result.status != "rejected":
        if isinstance(result.staged_node_payload, dict):
            result.staged_node_payload["restaged"] = True
        readers = sorted(
            other for other in staged_steps if other != node_id and node_id in _inputs_of(other, staged_steps)
        )
        text = (
            f"Node {node_id} is a step you proposed in this session: the change the person reviews now holds "
            "it with these settings."
        )
        if readers:
            named = ", ".join(f"node {reader}" for reader in readers)
            text += (
                f" {named} read{'s' if len(readers) == 1 else ''} from it and {'was' if len(readers) == 1 else 'were'} "
                "staged against its earlier columns: change each one that no longer fits the columns it has now."
            )
        result.extra = {**result.extra, "restaged_node_id": node_id, "text": text}
    return result


def _over_staged_write(payload: dict[str, Any], staged: dict[str, Any]) -> dict[str, Any]:
    """``payload`` for a staged Write to Catalog step with what it does not give taken from the ``staged`` settings,
    so a new name alone keeps the table in the schema the person was shown. A schema it names, by name or by id,
    replaces the staged one whole; an empty name is none."""
    payload = _coerce_catalog_write(payload)
    given = payload.get("catalog_write_settings")
    if given is not None and not isinstance(given, dict):
        return payload
    empty = {"namespace_full_name": ("", None)}
    given = {key: value for key, value in (given or {}).items() if value not in empty.get(key, (None,))}
    kept = dict(staged.get("catalog_write_settings") or {})
    if "namespace_full_name" in given or "namespace_id" in given:
        kept = {key: value for key, value in kept.items() if key not in ("namespace_full_name", "namespace_id")}
    return {**payload, "catalog_write_settings": {**kept, **given}}


def _inputs_of(node_id: int, staged_steps: dict[int, dict[str, Any]]) -> set[int]:
    """The ids a staged step reads from."""
    context = (staged_steps.get(node_id) or {}).get("insertion_context") or {}
    ids = [*(context.get("upstream_node_ids") or []), context.get("right_input_node_id")]
    return {uid for uid in ids if isinstance(uid, int)}


def _reads_through(node_id: int, staged_steps: dict[int, dict[str, Any]]) -> set[int]:
    """Every id the staged step ``node_id`` reads from, directly or through other staged steps."""
    seen: set[int] = set()
    todo = [node_id]
    while todo:
        for uid in _inputs_of(todo.pop(), staged_steps):
            if uid not in seen:
                seen.add(uid)
                todo.append(uid)
    return seen


_ABSENT = object()
Place = tuple[str | int, ...]


def _where(place: Place) -> str:
    return "".join(f"[{p}]" if isinstance(p, int) else f".{p}" for p in place).lstrip(".")


class MarkWithoutValue(ValueError):
    """A mark sits where the live settings hold nothing to keep."""

    def __init__(self, place: Place, mark: str) -> None:
        self.place = place
        self.mark = mark
        self.where = _where(place)
        super().__init__(f"{self.where} holds {mark!r} and the live settings have no value there")


class MarkMoved(ValueError):
    """A value holding a mark differs from what the model was shown at its place: a mark moved, or text around one
    changed."""

    def __init__(self, place: Place, value: str) -> None:
        self.place = place
        self.value = value
        self.where = _where(place)
        super().__init__(f"{self.where} holds a mark where the model was not shown it")

    def for_model(self) -> str:
        if data_rule.is_mark(self.value):
            what = f"settings.{self.where} holds {self.value!r} where you were not shown it"
        else:
            what = f"settings.{self.where} holds a mark inside text you changed"
        return (
            f"{what}. A mark stands for a value that is hidden from you, and a hidden value cannot be written or "
            "moved: keep each mark, and the text around it, exactly where it was shown, or tell the person this "
            "change needs their data's values."
        )


_KEPT_WHEN_UNSENT = ("description", "cache_results", "execution_location")
_LAYOUT_FIELDS = ("pos_x", "pos_y", "group_id")


def keep_unsent_fields(new: dict[str, Any], live: dict[str, Any]) -> dict[str, Any]:
    """``new`` with the live node's description, cache and backend where the model sent none (it may not have been
    shown the description), and always the live node's position and group, which the canvas owns."""
    kept = {key: live[key] for key in _KEPT_WHEN_UNSENT if key not in new and key in live}
    layout = {key: live[key] for key in _LAYOUT_FIELDS if key in live}
    return {**new, **kept, **layout}


def put_back_marks(new: Any, live: Any, shown: Any = None) -> tuple[Any, list[tuple[Place, str]]]:
    """``new`` with every value that holds a mark of the data rule (:func:`flowfile_core.ai.data_rule.holds_mark`)
    replaced by ``live``'s value at the same place, since a mark means the setting as it is; and the places and marks
    found. A list item is the same place only when both lists have the same length. Raises
    :class:`MarkWithoutValue` when ``live`` has no value at a mark's place. Given ``shown``, the settings as the model
    was shown them, raises :class:`MarkMoved` for a value holding a mark that is not the one shown at its place (a
    list item moved, text around a mark edited)."""
    found: list[tuple[Place, str]] = []

    def at(node: Any, step: str | int) -> Any:
        if isinstance(node, dict):
            return node.get(step, _ABSENT)
        return node[step] if isinstance(node, list) and isinstance(step, int) and step < len(node) else _ABSENT

    def walk(value: Any, current: Any, seen: Any, place: Place) -> Any:
        if data_rule.holds_mark(value):
            if shown is not None and value != seen:
                raise MarkMoved(place, value)
            if current is _ABSENT:
                raise MarkWithoutValue(place, value)
            found.append((place, value))
            return copy.deepcopy(current)
        if isinstance(value, dict):
            return {
                k: walk(v, current.get(k, _ABSENT) if isinstance(current, dict) else _ABSENT, at(seen, k), (*place, k))
                for k, v in value.items()
            }
        if isinstance(value, list):
            same = isinstance(current, list) and len(current) == len(value)
            return [walk(v, current[i] if same else _ABSENT, at(seen, i), (*place, i)) for i, v in enumerate(value)]
        return value

    return walk(new, live, shown, ()), found


def _set_at(tree: Any, place: Place, value: Any) -> None:
    """Put ``value`` at ``place`` in ``tree`` when every step on the way is there."""

    def has(node: Any, step: str | int) -> bool:
        if isinstance(node, dict):
            return step in node
        return isinstance(node, list) and isinstance(step, int) and step < len(node)

    for step in place[:-1]:
        if not has(tree, step):
            return
        tree = tree[step]
    if place and has(tree, place[-1]):
        tree[place[-1]] = value


def _settings_equal(current_settings: Any, new_settings: BaseModel) -> bool:
    """Whether ``new_settings`` leaves the node as it is: what it does (the fields ``FlowNode.settings_digest``
    reads) and its description."""
    if not isinstance(current_settings, BaseModel):
        return False
    if current_settings.model_dump_json(exclude=SETTINGS_DIGEST_EXCLUDE) != new_settings.model_dump_json(
        exclude=SETTINGS_DIGEST_EXCLUDE
    ):
        return False
    return getattr(current_settings, "description", None) == getattr(new_settings, "description", None)


def _new_primary_input(old_input: Any, new_input: Any, main_input_ids: list[int], node_id: int) -> int | None:
    """The node a change re-connects a single-input node to, else ``None``.

    Only a ``depending_on_id`` the model changed, away from both the old settings' value and the live input, counts:
    settings copied back unchanged never move a node.
    """
    if not isinstance(new_input, int) or isinstance(new_input, bool) or new_input < 0 or new_input == node_id:
        return None
    if len(main_input_ids) > 1 or new_input in main_input_ids:
        return None
    return None if new_input == old_input else new_input


def _primary_connection(from_id: int, to_id: int, output_handle: str = "output-0") -> input_schema.NodeConnection:
    return input_schema.NodeConnection.model_validate(
        {
            "input_connection": {"node_id": to_id, "connection_class": "input-0"},
            "output_connection": {"node_id": from_id, "connection_class": output_handle},
        }
    )


def _apply_update_node_settings(flow, node_type: str, settings: BaseModel) -> None:
    """Real-graph mutation: re-fire ``add_<node_type>`` so the existing node
    inherits the new settings.

    The same path the production UI takes from
    ``POST /editor/update_settings/`` (``routes.py:887``) — ``add_node_step``
    detects the existing node id and routes through ``existing_node.update_node``
    rather than constructing a fresh :class:`FlowNode`. Wiring is preserved
    (``existing_node.all_inputs`` is kept verbatim), except that a changed
    ``depending_on_id`` (see :func:`_new_primary_input`) re-connects the
    node's primary input to the node it names.
    """
    node = flow.get_node(settings.node_id)
    main_input_ids = [int(n.node_id) for n in (node.node_inputs.main_inputs or [])] if node is not None else []
    old_settings = getattr(node, "setting_input", None)
    new_input = _new_primary_input(
        getattr(old_settings, "depending_on_id", None),
        getattr(settings, "depending_on_id", None),
        main_input_ids,
        settings.node_id,
    )
    _place_step(flow, node_type, settings)
    if new_input is None:
        return
    if main_input_ids:
        old_handle = node.input_edge_handle(main_input_ids[0], "input-0") or "output-0"
        delete_connection(flow, _primary_connection(main_input_ids[0], settings.node_id, old_handle))
    add_connection(flow, _primary_connection(new_input, settings.node_id), validate_ports=True)
