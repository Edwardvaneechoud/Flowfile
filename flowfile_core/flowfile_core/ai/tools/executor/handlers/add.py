"""``add_<node_type>`` handler — the heaviest path in the executor.

Validates settings, runs network-egress + sandbox checks for code-bearing
nodes, resolves upstream schemas, predicts output schema, and either
applies via ``flow.add_<node_type>(settings)`` or stages the payload for
the diff layer.
"""

from __future__ import annotations

import logging
from typing import Any

from pydantic import BaseModel, ValidationError

from flowfile_core.ai import data_rule, node_policy, safety
from flowfile_core.ai.tools.classification import classify_node_type
from flowfile_core.ai.tools.dry_run import DryRunCache, dry_run_code
from flowfile_core.ai.tools.formula_check import (
    formula_refusal,
    multi_field_refusal,
    predicate_refusal,
    rename_formula_refusal,
)
from flowfile_core.ai.tools.predictor import (
    TYPES_NOT_CHECKED,
    PredictionProblem,
    ZeroRowBudget,
    _resolve_upstream_schemas,
    collect_column_refs,
    predict_schema_checked,
    schema_to_dict_list,
    with_steps_below,
)
from flowfile_core.flowfile.flow_data_engine.polars_code_parser import polars_code_parser
from flowfile_core.schemas import input_schema
from flowfile_core.schemas.schemas import get_settings_class_for_node_type

from .._internal import (
    _POLARS_CODE_IMPORT_REFUSAL,
    ExecutionMode,
    InsertionContext,
    ResultStatus,
    ToolExecutionResult,
    _extract_code,
    _record_event,
    _reject_and_audit,
    _resolve_insertion_position,
    _resolve_output_names,
)
from ..coercions import _coerce_catalog_write
from ..manual_input import _normalize_manual_input_args
from ..refusals import (
    COLUMNS_KNOWN_ONCE_RUN,
    HIDDEN_VALUE_FOR_PERSON,
    _detect_sink_upstreams,
    _format_settings_validation_refusal,
    _format_sink_upstream_refusal,
    nothing_configured,
)

logger = logging.getLogger(__name__)


def _validate_python_script_body_or_reject(
    *,
    node_type: str,
    code: str,
    tool_name: str,
    redacted_args: dict[str, Any],
    session_id: str,
    user_id: int,
    flow_id: int,
) -> ToolExecutionResult | None:
    """Pre-flight python_script AST validation.

    Blocks ``__import__``, ``importlib``, dunders, ``eval``/``exec``/``compile``
    in python_script code. Mirrors the polars_code gate using the same
    ``polars_code_parser.validate_code`` AST walker (which blocks the same
    dangerous builtins and import patterns).

    Returns ``None`` when clean or when ``node_type`` isn't ``python_script``;
    returns a rejected ``ToolExecutionResult`` otherwise.
    """
    if node_type != "python_script":
        return None
    try:
        polars_code_parser.validate_code(code)
    except ValueError as exc:
        return _reject_and_audit(
            tool_name=tool_name,
            tool_args=redacted_args,
            session_id=session_id,
            user_id=user_id,
            flow_id=flow_id,
            refusal_reason="python_script_validation",
            refusal_detail=f"python_script rejected: {exc}",
        )
    return None


def _validate_formula_entries_or_reject(
    *,
    node_type: str,
    settings: BaseModel,
    main_input_id: int | None,
    upstream_schemas: dict[int, Any],
    staged_ids: Any,
    tool_name: str,
    redacted_args: dict[str, Any],
    session_id: str,
    user_id: int,
    flow_id: int,
) -> ToolExecutionResult | None:
    """Refuse a node whose formula text cannot run: a Formula node, every failing entry named in one
    message, an advanced filter, a gate on a formula, a Multi-field formula, a Dynamic rename in
    formula mode. A Formula node or a Multi-field formula that holds no formula at all is refused
    with what to fill in.

    Read without data (:mod:`flowfile_core.ai.tools.formula_check`): an unknown function, Polars
    code and an unclosed bracket are found whatever is known of the input; a missing column needs
    the input's names, and a type error its types, which a step staged in this session
    (``staged_ids``) only predicts. A gate's formula may read its control input, so only its syntax
    is read. Returns ``None`` for any other node.
    """
    columns = upstream_schemas.get(main_input_id) if main_input_id is not None else None
    trust = "none" if not columns else "names" if main_input_id in (staged_ids or ()) else "full"
    detail: str | None = None
    if node_type == "formula":
        entries = getattr(settings, "entries", None) or []
        if not any((getattr(entry, "function", "") or "").strip() for entry in entries):
            detail = (
                "This Formula step has no formula. Give `functions` at least one entry with the new column's name "
                "in `field.name` and its formula in `function`, for example "
                '{"field": {"name": "total"}, "function": "[price] * [quantity]"}.'
            )
        else:
            detail = formula_refusal(entries, columns, trust=trust)
    elif node_type == "multi_field_formula":
        detail = multi_field_refusal(getattr(settings, "multi_field_formula_input", None), columns, trust=trust)
    elif node_type == "dynamic_rename":
        detail = rename_formula_refusal(getattr(settings, "dynamic_rename_input", None))
    elif node_type == "filter":
        filter_input = getattr(settings, "filter_input", None)
        if getattr(filter_input, "mode", None) == "advanced":
            detail = predicate_refusal(getattr(filter_input, "advanced_filter", "") or "", columns, trust=trust)
    elif node_type == "gate":
        gate = getattr(settings, "gate_input", None)
        if getattr(gate, "condition_source", None) == "formula":
            detail = predicate_refusal(getattr(gate, "formula", "") or "", None, trust="none")
    if detail is None:
        return None
    return _reject_and_audit(
        tool_name=tool_name,
        tool_args=redacted_args,
        session_id=session_id,
        user_id=user_id,
        flow_id=flow_id,
        refusal_reason="formula_validation",
        refusal_detail=detail,
    )


def _validate_polars_code_body_or_reject(
    *,
    node_type: str,
    code: str,
    tool_name: str,
    redacted_args: dict[str, Any],
    session_id: str,
    user_id: int,
    flow_id: int,
    num_inputs: int | None = None,
    inputs_hint: str = "",
) -> ToolExecutionResult | None:
    """Pre-flight polars_code sandbox validation.

    Catches forbidden imports (and any other sandbox violation
    ``polars_code_parser`` raises) BEFORE ``flow.add_polars_code``
    swallows the ValueError into ``node.results.errors``. Without
    this the LLM never sees the rejection and the failure surfaces
    only at run-time.

    Code the sandbox accepts is then read, without running it, for
    what fails for certain once it runs (``contract_error``): a name
    nothing defines (``lf`` where the input is ``input_df``), a name
    read before the code assigns it, no ``output_df``, a function
    that does not fit the node's ``num_inputs`` (``None`` when they
    are not known). ``inputs_hint`` ends that refusal with how the
    caller's tool gives a node its inputs.

    Returns ``None`` when the body is clean (or when ``node_type``
    isn't ``polars_code``); returns a ``ToolExecutionResult`` with
    ``status="rejected"`` otherwise.
    """
    if node_type != "polars_code":
        return None
    try:
        polars_code_parser.validate_code(code)
    except ValueError as exc:
        err_text = str(exc)
        if "Import" in err_text:
            return _reject_and_audit(
                tool_name=tool_name,
                tool_args=redacted_args,
                session_id=session_id,
                user_id=user_id,
                flow_id=flow_id,
                refusal_reason="polars_code_import_forbidden",
                refusal_detail=_POLARS_CODE_IMPORT_REFUSAL,
            )
        return _reject_and_audit(
            tool_name=tool_name,
            tool_args=redacted_args,
            session_id=session_id,
            user_id=user_id,
            flow_id=flow_id,
            refusal_reason="polars_code_validation",
            refusal_detail=f"polars_code rejected: {err_text}",
        )
    contract = polars_code_parser.contract_error(code, num_inputs)
    if contract is not None:
        return _reject_and_audit(
            tool_name=tool_name,
            tool_args=redacted_args,
            session_id=session_id,
            user_id=user_id,
            flow_id=flow_id,
            refusal_reason="polars_code_validation",
            refusal_detail=f"polars_code rejected: {contract}.{inputs_hint}",
        )
    return None


def _polars_code_column_warnings(
    node_type: str,
    code: str | None,
    upstream_ids: list[int],
    upstream_schemas: dict[int, list[Any]],
) -> list[str]:
    """Warn on literal ``pl.col`` / ``col`` names absent from every known input schema; never refuses."""
    if node_type != "polars_code" or not code or not upstream_ids:
        return []
    if any(uid not in upstream_schemas for uid in upstream_ids):
        return []
    available: list[str] = []
    seen: set[str] = set()
    for uid in upstream_ids:
        for col in upstream_schemas[uid]:
            if col.column_name not in seen:
                seen.add(col.column_name)
                available.append(col.column_name)
    if not available:
        return []
    return polars_code_parser.unknown_column_warnings(code, available)


class StepProblem:
    """What a failed prediction means for a step: refuse it, or stage it with a warning for the person
    (``diff_warning``, a :class:`~flowfile_core.ai.diff.DiffWarning` as a dict) and one for the model."""

    def __init__(self) -> None:
        self.refusal_reason: Any = None
        self.refusal_detail: str | None = None
        self.diff_warning: dict[str, Any] | None = None
        self.model_warning: str | None = None


_FILE_NOT_THERE = ("no such file", "does not exist", "not found")
_KIND_ONLY = {
    "missing_column": "a column it reads is not in its input",
    "type": "a column's type does not fit what the step does with it",
    "code": "its code or formula cannot be read",
    "unknown": "the error text is left out, since it may quote values that were not sent",
}


def _weigh_problem(
    problem: PredictionProblem | None,
    *,
    node_type: str,
    node_id: int,
    input_ids: list[int],
    upstream_schemas: dict[int, Any],
    staged_ids: Any,
    settings: BaseModel | None = None,
    hidden_values: bool = False,
) -> StepProblem:
    """Decide what the error a step's prediction raised means (:func:`predict_schema_checked`).

    A step is refused only for what is its own fault for certain, so the model repairs it as it repairs a refused
    formula: SQL that does not parse or calls a function that does not exist, a column that none of its inputs
    has, and, when every input is a step of the canvas whose column types are known, a type that does not fit (a
    sum over text, a join on a number and a text). A type that does not fit the columns a step staged or changed in
    this session only predicts is staged with ``will_fail`` on the card. Any other error is a ``note``, and nothing is
    said when an input's columns are not known: the error may then be about the missing input, not the step.

    Settings that still hold a ``${param}`` are not what runs, so an error in how they read is a ``note``, never a
    refusal. With ``hidden_values`` the settings hold values the model was not shown (marks put back from the
    canvas), and the error is named by its kind only, since its text may quote them.
    """
    out = StepProblem()
    if problem is None:
        return out
    text = _KIND_ONLY[problem.kind] if hidden_values else problem.text
    if problem.kind == "code" and settings is not None and "${" in settings.model_dump_json():
        problem = PredictionProblem("unknown", problem.text)
    if not input_ids:
        # A source reads something outside the flow; a file that is not there has its own warning on the card.
        out.model_warning = f"This step's columns could not be read: {text}"
        if not (node_type == "read" and any(mark in text.lower() for mark in _FILE_NOT_THERE)):
            out.diff_warning = {
                "kind": "note",
                "node_id": node_id,
                "message": f"This step's columns could not be read before it runs: {text}",
            }
        return out
    if any(not upstream_schemas.get(uid) for uid in input_ids):
        return out
    predicted_only = any(uid in (staged_ids or ()) for uid in input_ids)
    how_to_fix = " Change the step so that it runs over these columns, or add a step before it that makes them fit."
    if problem.kind == "code":
        out.refusal_reason = "sql_query_validation" if node_type == "sql_query" else "settings_validation"
        out.refusal_detail = f"This step cannot run: {text}"
    elif problem.kind == "missing_column":
        out.refusal_reason = "unknown_columns"
        out.refusal_detail = f"This step cannot run: {text}"
    elif problem.kind == "type" and not predicted_only:
        out.refusal_reason = "settings_validation"
        out.refusal_detail = f"This step cannot run over its input's column types: {text}.{how_to_fix}"
    elif problem.kind == "type":
        out.diff_warning = {"kind": "will_fail", "node_id": node_id, "message": f"This step will fail: {text}"}
        out.model_warning = (
            f"This step will fail when it runs: {text}.{how_to_fix} You can change this staged step with "
            "flowfile.graph.update_node_settings."
        )
    else:
        out.diff_warning = {
            "kind": "note",
            "node_id": node_id,
            "message": f"This step could not be checked before it runs: {text}",
        }
        out.model_warning = f"This step could not be checked: {text}"
    return out


def _diff_warnings(weighed: StepProblem, budget: ZeroRowBudget, node_id: int) -> list[dict[str, Any]]:
    """What the card says of a staged step: its problem, and that its types were not checked when the worker gave the
    check of them no answer."""
    unanswered = {"kind": "note", "node_id": node_id, "message": TYPES_NOT_CHECKED}
    said = [weighed.diff_warning] if weighed.diff_warning is not None else []
    return said if budget.all_answered else [*said, unanswered]


def _first_mark(value: Any, where: str = "settings") -> tuple[str, str] | None:
    """Where ``value`` first holds a mark of the data rule, and the text there; ``None`` when it holds none."""
    if data_rule.holds_mark(value):
        return where, value
    items = value.items() if isinstance(value, dict) else enumerate(value) if isinstance(value, list) else ()
    for key, item in items:
        found = _first_mark(item, f"{where}[{key}]" if isinstance(key, int) else f"{where}.{key}")
        if found is not None:
            return found
    return None


def _handle_add_node(
    *,
    node_type: str,
    tool_name: str,
    tool_args: dict[str, Any],
    redacted_args: dict[str, Any],
    insertion_context: InsertionContext,
    flow,
    session_id: str,
    user_id: int,
    mode: ExecutionMode,
    dry_run_cache: DryRunCache,
    llm_provided_node_id: int | None = None,
    audit_meta: dict[str, Any] | None = None,
    staged_offset_index: int = 0,
    extra_upstream_positions: dict[int, tuple[float, float]] | None = None,
    extra_upstream_schemas: dict[int, Any] | None = None,
    staged_steps: dict[int, dict[str, Any]] | None = None,
    run_budget: ZeroRowBudget | None = None,
) -> ToolExecutionResult:
    # Every audit row this function emits piggybacks on tool_args under
    # the namespaced ``__planner_meta__`` key. Rebind ``redacted_args``
    # once at the top so all downstream rejection / record_event sites
    # pick it up automatically. (Why tool_args and not AuditEvent.extra:
    # the extra field is silently dropped by record_event — the
    # AiAuditEvent ORM has no ``extra`` column.)
    if audit_meta is not None:
        redacted_args = {**redacted_args, "__planner_meta__": audit_meta}

    # Auto-layout: when the caller didn't supply pos_x/pos_y (both
    # ``None``), derive them from the upstream's canvas position so
    # AI-staged nodes don't pile up at (0, 0). When the caller passed
    # explicit floats — including ``0.0`` — they win verbatim.
    if insertion_context.pos_x is None and insertion_context.pos_y is None:
        resolved_x, resolved_y = _resolve_insertion_position(
            flow,
            insertion_context.upstream_node_ids,
            staged_offset_index=staged_offset_index,
            extra_upstream_positions=extra_upstream_positions,
        )
        insertion_context = insertion_context.model_copy(update={"pos_x": resolved_x, "pos_y": resolved_y})

    # Agent surfaces are not allowed to stage writer-shaped node types
    # (output / database_writer / cloud_storage_writer); a catalog_writer
    # that makes a new table is staged for the person (node_policy).
    # The catalog filter in registry.build_tool_catalog already hides
    # them from the LLM-facing tool list, but the LLM can hallucinate a
    # call name (or a future regression could re-expose the tool);
    # refuse here so the safety property holds regardless of how the
    # call reached us.
    if node_type == "catalog_writer":
        tool_args = _coerce_catalog_write(tool_args)
    if node_type in node_policy.WRITER_TYPES:
        return _reject_and_audit(
            tool_name=tool_name,
            tool_args=redacted_args,
            session_id=session_id,
            user_id=user_id,
            flow_id=flow.flow_id,
            refusal_reason="writer_blocked",
            refusal_detail=(
                f"node_type {node_type!r} is blocked for AI agent use. "
                "Writer nodes (output / database_writer / cloud_storage_writer) "
                "cannot be staged by the agent — the user adds "
                "these manually. Only when the person asked for a catalog table, "
                "catalog_writer can save a new one. Suggest the node to the user instead, or pick "
                "a transformation node (filter, sort, group_by, formula, "
                "polars_code, select, …) for the next step. When you tell the "
                'person, call the file writer by its palette name, "Write data".'
            ),
        )
    if node_policy.refused(node_type, "add", tool_args):
        return _reject_and_audit(
            tool_name=tool_name,
            tool_args=redacted_args,
            session_id=session_id,
            user_id=user_id,
            flow_id=flow.flow_id,
            refusal_reason="node_policy",
            refusal_detail=node_policy.refusal_detail(node_type, "add"),
        )

    if node_type == "user_defined":
        return _reject_and_audit(
            tool_name=tool_name,
            tool_args=redacted_args,
            session_id=session_id,
            user_id=user_id,
            flow_id=flow.flow_id,
            refusal_reason="settings_validation",
            refusal_detail="user_defined is no step of its own: add an installed custom node by its own node_type.",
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

    # --- Stage 0: LLM-provided node_id validation ---
    # Only fires when the planner observed the LLM emit ``node_id`` itself
    # rather than letting the planner allocate. The id must be fresh
    # (not in the live graph), not a duplicate of another agent-staged id,
    # and not equal to any of its own upstream / right_input — that last
    # rule overlaps with the planner-side guard in defence-in-depth.
    if llm_provided_node_id is not None:
        live_ids: set[int] = set()
        for node in flow.nodes:
            try:
                live_ids.add(int(node.node_id))
            except (TypeError, ValueError, AttributeError):
                continue
        staged_ids_meta = (audit_meta or {}).get("staged_node_ids_at_stage") or []
        staged_ids = {sid for sid in staged_ids_meta if isinstance(sid, int)}
        upstream_ids_set = {uid for uid in insertion_context.upstream_node_ids if isinstance(uid, int)}
        if insertion_context.right_input_node_id is not None:
            upstream_ids_set.add(insertion_context.right_input_node_id)

        violation: str | None = None
        if llm_provided_node_id in live_ids:
            violation = f"already exists in the live graph (live_node_ids={sorted(live_ids)})"
        elif llm_provided_node_id in staged_ids:
            violation = f"already staged this session (staged_node_ids={sorted(staged_ids)})"
        elif llm_provided_node_id in upstream_ids_set:
            violation = (
                f"equals one of its own upstream / right_input ids "
                f"({sorted(upstream_ids_set)}) — would create a self-loop"
            )
        if violation is not None:
            return _reject_and_audit(
                tool_name=tool_name,
                tool_args=redacted_args,
                session_id=session_id,
                user_id=user_id,
                flow_id=flow.flow_id,
                refusal_reason="self_loop_prevented",
                refusal_detail=f"LLM-provided node_id {llm_provided_node_id} is invalid: {violation}",
            )

    # A mark stands for a value the model was not shown; a new node has no value of its own to keep in its place.
    marked = _first_mark(tool_args)
    if marked is not None:
        return _reject_and_audit(
            tool_name=tool_name,
            tool_args=redacted_args,
            session_id=session_id,
            user_id=user_id,
            flow_id=flow.flow_id,
            refusal_reason="settings_validation",
            refusal_detail=HIDDEN_VALUE_FOR_PERSON,
            refusal_detail_short=(
                f"{marked[0]} holds a mark, which stands for a value that is hidden from you. A hidden value cannot "
                "be written or moved, so a new node cannot be given one: leave this step out, or tell the person it "
                "needs their data's values."
            ),
        )

    # --- Refusal stage 1: Pydantic shape ---
    # manual_input has a columnar ``raw_data_format`` schema but LLMs
    # naturally emit row-oriented data and dict-of-types columns.
    # Normalize before validation so the strict refusal path stays for
    # genuinely bad payloads.
    if node_type == "manual_input":
        tool_args = _normalize_manual_input_args(tool_args)
    try:
        # The node acts as the caller, whatever user its arguments name.
        settings = settings_cls.model_validate({**tool_args, "user_id": user_id})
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

    # A step whose one settings object is left out validates to an empty step that breaks when it is placed.
    # explore_data is complete without: its charts are made in the app.
    from flowfile_core.ai.tools.registry import get_staged_fill_inner_field_name

    inner = "pivot_input" if node_type == "pivot" else get_staged_fill_inner_field_name(node_type)
    if inner is not None and node_type != "explore_data" and getattr(settings, inner, None) is None:
        return _reject_and_audit(
            tool_name=tool_name,
            tool_args=redacted_args,
            session_id=session_id,
            user_id=user_id,
            flow_id=flow.flow_id,
            refusal_reason="settings_validation",
            refusal_detail=f"add_{node_type} needs its settings under `{inner}`, and none were given.",
        )

    unconfigured = nothing_configured(node_type, settings)
    if unconfigured is not None:
        return _reject_and_audit(
            tool_name=tool_name,
            tool_args=redacted_args,
            session_id=session_id,
            user_id=user_id,
            flow_id=flow.flow_id,
            refusal_reason="settings_validation",
            refusal_detail=unconfigured,
        )

    if isinstance(settings, input_schema.UserDefinedNode):
        from flowfile_core.ai.tools import step_menu

        wired = {*insertion_context.upstream_node_ids, insertion_context.right_input_node_id} - {None}
        wrong = (
            step_menu.kernel_refusal(node_type, settings.kernel_id)
            or step_menu.inputs_refusal(node_type, len(wired))
            or step_menu.form_refusal(node_type, settings.settings)
        )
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

    # An add applied at once never lands on a live node, whatever shape its id arrived in.
    if mode == "apply" and flow.get_node(settings.node_id) is not None:
        return _reject_and_audit(
            tool_name=tool_name,
            tool_args=redacted_args,
            session_id=session_id,
            user_id=user_id,
            flow_id=flow.flow_id,
            refusal_reason="self_loop_prevented",
            refusal_detail=f"node_id {settings.node_id} is already on the canvas; leave node_id out of a new node.",
        )

    if node_type == "catalog_writer":
        from flowfile_core.ai.context import catalog_targets

        try:
            settings = catalog_targets.new_table(settings, user_id)
        except catalog_targets.NotWritable as refusal:
            return _reject_and_audit(
                tool_name=tool_name,
                tool_args=redacted_args,
                session_id=session_id,
                user_id=user_id,
                flow_id=flow.flow_id,
                refusal_reason="settings_validation",
                refusal_detail=refusal.for_model,
            )

    # A reader added by its table's id alone gets the table's names; nothing is refused here.
    if node_type == "catalog_reader":
        settings = node_policy.named_catalog_read(settings, user_id)

    # --- Refusal stage 1.5: upstream sink validation ---
    # The Tier-6 resolver fallback already filters sinks (see agents/planner/insertion.py).
    # This guard catches the explicit case where the LLM named a sink in
    # ``upstream_node_ids`` directly (Tier 1) — the resolver respects
    # explicit intent, so the only place to refuse is here.
    upstream_check_ids = [uid for uid in (insertion_context.upstream_node_ids or []) if isinstance(uid, int)]
    if isinstance(insertion_context.right_input_node_id, int):
        upstream_check_ids.append(insertion_context.right_input_node_id)
    sink_upstreams = _detect_sink_upstreams(flow, upstream_check_ids, staged_steps)
    if sink_upstreams:
        return _reject_and_audit(
            tool_name=tool_name,
            tool_args=redacted_args,
            session_id=session_id,
            user_id=user_id,
            flow_id=flow.flow_id,
            refusal_reason="upstream_is_sink",
            refusal_detail=_format_sink_upstream_refusal(flow, sink_upstreams, staged_steps),
        )

    # --- Refusal stage 1.6: join-shaped wire validation ---
    # Defense-in-depth: the pick_upstream tool spec REQUIRES
    # left_input_node_id + right_input_node_id for join-shaped types,
    # and the planner's post-pick_upstream check enforces shape. But
    # providers (OpenRouter, Groq) don't always validate ``required``
    # strictly, and the LLM occasionally ignores the spec and emits the
    # legacy ``upstream_node_ids: [left, right]`` shape with
    # right_input_node_id null — both ids in the list. The downstream
    # ``flow_node.add_node_connection`` then silently OVERWRITES
    # ``main_inputs`` on the second main-port call (the input <= 2
    # branch sets ``main_inputs = [from_node]`` which clobbers
    # previous), leaving the join with only one wire (last write wins)
    # and the LLM gets *"applied"* without any error. Refuse here so
    # the error reaches the LLM and the retry path produces correct
    # shape.
    from flowfile_core.ai.tools.meta_ops import JOIN_SHAPED_NODE_TYPES

    if node_type in JOIN_SHAPED_NODE_TYPES:
        upstream_ids_for_check = list(insertion_context.upstream_node_ids or [])
        right_id_for_check = insertion_context.right_input_node_id
        violation: str | None = None
        if right_id_for_check is None:
            violation = (
                f"join-shaped node `{node_type}` requires a RIGHT input. Pick the "
                "right upstream via ``right_input_node_id`` (the spec for "
                f"{node_type} exposes ``left_input_node_id`` + ``right_input_node_id``, "
                "both required scalars). The LEFT input goes in "
                "``upstream_node_ids[0]``; do NOT put both ids in "
                "``upstream_node_ids`` — they go in separate fields. "
                "``left_input_node_id`` and ``right_input_node_id`` are "
                "ENVELOPE-LEVEL scalars: keys at the SAME level as the "
                f"``{node_type}_input`` settings object (a sibling, NOT a "
                "key inside it)."
            )
        elif len(upstream_ids_for_check) != 1:
            violation = (
                f"join-shaped node `{node_type}` requires exactly ONE LEFT upstream "
                f"(``upstream_node_ids`` must have one element); got "
                f"{upstream_ids_for_check!r}. The right input goes in "
                "``right_input_node_id`` (separate scalar field), not as a second "
                "entry in ``upstream_node_ids``. "
                "``left_input_node_id`` and ``right_input_node_id`` are "
                "ENVELOPE-LEVEL scalars: keys at the SAME level as the "
                f"``{node_type}_input`` settings object (a sibling, NOT a "
                "key inside it)."
            )
        elif upstream_ids_for_check[0] == right_id_for_check:
            violation = (
                f"join-shaped node `{node_type}` cannot use the same id "
                f"({right_id_for_check}) for both LEFT and RIGHT inputs — a node "
                "cannot join to itself. Pick two different upstream ids. "
                "``left_input_node_id`` and ``right_input_node_id`` are "
                "ENVELOPE-LEVEL scalars: keys at the SAME level as the "
                f"``{node_type}_input`` settings object (a sibling, NOT a "
                "key inside it)."
            )
        if violation is not None:
            return _reject_and_audit(
                tool_name=tool_name,
                tool_args=redacted_args,
                session_id=session_id,
                user_id=user_id,
                flow_id=flow.flow_id,
                refusal_reason="join_wire_invalid",
                refusal_detail=violation,
            )

    # Stamp the resolved layout coordinates onto the settings object.
    # The apply path (``_apply_add_node`` →
    # ``flow.add_<node_type>(settings)``) reads ``settings.pos_x`` /
    # ``settings.pos_y`` (via ``set_node_information``) when stamping the
    # canvas position; the ``InsertionContext`` itself is only consulted
    # for connection wiring. Only stamp when the LLM did NOT include
    # pos_x / pos_y in its tool_args — explicit caller intent (even
    # ``0.0``) wins. Detect via key presence in ``tool_args`` rather
    # than ``settings.pos_x == 0`` because ``NodeBase`` defaults pos_x /
    # pos_y to 0 and we can't distinguish "LLM said 0" from "LLM
    # omitted it" once Pydantic has run.
    settings_pos_x_explicit = "pos_x" in tool_args and tool_args["pos_x"] is not None
    settings_pos_y_explicit = "pos_y" in tool_args and tool_args["pos_y"] is not None
    if (
        insertion_context.pos_x is not None
        and insertion_context.pos_y is not None
        and hasattr(settings, "pos_x")
        and hasattr(settings, "pos_y")
        and not settings_pos_x_explicit
        and not settings_pos_y_explicit
    ):
        try:
            settings.pos_x = insertion_context.pos_x
            settings.pos_y = insertion_context.pos_y
        except (TypeError, ValueError, AttributeError):
            # Defensive — settings classes are Pydantic so assignment should
            # always succeed, but if a future class freezes the field we don't
            # want to fail the whole tool call over a layout cosmetic.
            logger.debug("could not stamp pos_x/pos_y on settings for %s", node_type)

    # --- Refusal stage 2: network egress (code-bearing nodes only) ---
    code = _extract_code(node_type, settings)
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
        polars_rejection = _validate_polars_code_body_or_reject(
            node_type=node_type,
            code=code,
            tool_name=tool_name,
            redacted_args=redacted_args,
            session_id=session_id,
            user_id=user_id,
            flow_id=flow.flow_id,
            # a node added with no upstream may still be wired by a later step, so its inputs are not known yet
            num_inputs=len(insertion_context.upstream_node_ids) or None,
            inputs_hint=" A new node gets one input per id in `upstream_node_ids`, in that order.",
        )
        if polars_rejection is not None:
            return polars_rejection

    # --- Resolve upstream schemas (tiers 0-1, warn on tier 2) ---
    upstream_ids = list(insertion_context.upstream_node_ids)
    if insertion_context.right_input_node_id is not None and insertion_context.right_input_node_id not in upstream_ids:
        upstream_ids.append(insertion_context.right_input_node_id)
    run_budget = run_budget or ZeroRowBudget()
    extra_upstream_schemas = with_steps_below(flow, extra_upstream_schemas, upstream_ids, budget=run_budget.for_step())
    upstream_schemas, warnings = _resolve_upstream_schemas(flow, upstream_ids, staged_schemas=extra_upstream_schemas)

    formula_rejection = _validate_formula_entries_or_reject(
        node_type=node_type,
        settings=settings,
        main_input_id=next(iter(insertion_context.upstream_node_ids), None),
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
    refs = collect_column_refs(node_type, settings)
    if refs and upstream_schemas and all(uid in upstream_schemas for uid in upstream_ids):
        available: list[str] = []
        seen: set[str] = set()
        for cols in upstream_schemas.values():
            for col in cols:
                if col.column_name not in seen:
                    seen.add(col.column_name)
                    available.append(col.column_name)
        missing = safety.validate_column_references(refs, available)
        if missing:
            return _reject_and_audit(
                tool_name=tool_name,
                tool_args=redacted_args,
                session_id=session_id,
                user_id=user_id,
                flow_id=flow.flow_id,
                refusal_reason="unknown_columns",
                refusal_detail=f"missing columns: {', '.join(missing)}",
                extra={"missing_columns": missing, "available_columns": available},
            )

    # --- Predict output schema ---
    node_class = classify_node_type(node_type, settings)
    predicted: list[Any] | None = None
    diff_warnings: list[dict[str, Any]] = []
    if node_class == "dynamic":
        if code is None:
            warnings.append(f"dynamic node {node_type} has no code-bearing field; output schema cannot be predicted")
        elif not upstream_schemas and insertion_context.upstream_node_ids:
            warnings.append("upstream schema unresolved — kernel dry-run skipped; output schema deferred until run")
        elif node_type == "polars_code":
            warnings.extend(_polars_code_column_warnings(node_type, code, upstream_ids, upstream_schemas))
            warnings.append(COLUMNS_KNOWN_ONCE_RUN)
        elif not insertion_context.upstream_node_ids:
            warnings.append(f"dynamic node {node_type} has no upstream; output schema cannot be predicted")
        else:
            try:
                predicted = dry_run_code(
                    flow=flow,
                    node_id=settings.node_id,
                    upstream_node_ids=insertion_context.upstream_node_ids,
                    code=code,
                    output_names=_resolve_output_names(node_type, settings),
                    cache=dry_run_cache,
                    upstream_schemas=upstream_schemas,
                    node_type=node_type,
                )
            except Exception as exc:
                logger.warning("dry-run failed for %s/%s: %s", node_type, settings.node_id, exc)
                warnings.append(f"kernel dry-run failed: {exc}; output schema deferred")
    else:
        budget = run_budget.for_step()
        predicted, problem = predict_schema_checked(
            node_type,
            settings,
            upstream_schemas,
            right_input_node_id=insertion_context.right_input_node_id,
            flow=flow,
            check_types=True,
            budget=budget,
        )
        weighed = _weigh_problem(
            problem,
            node_type=node_type,
            node_id=settings.node_id,
            input_ids=upstream_ids,
            upstream_schemas=upstream_schemas,
            staged_ids=extra_upstream_schemas,
            settings=settings,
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
        diff_warnings = _diff_warnings(weighed, budget, settings.node_id)

    # --- Apply or stage ---
    if mode == "stage":
        payload = {
            "node_type": node_type,
            "settings": settings.model_dump(mode="json"),
            "insertion_context": insertion_context.model_dump(),
            "predicted_output_schema": schema_to_dict_list(predicted),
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
            predicted_output_schema=schema_to_dict_list(predicted),
            warnings=warnings,
            audit_id=audit_row.id if audit_row is not None else None,
            executed_args=redacted_args,
            staged_node_payload=payload,
        )

    # mode == "apply"
    try:
        _apply_add_node(flow, node_type, settings, insertion_context)
    except Exception as exc:
        logger.warning("apply failed for %s/%s: %s", node_type, settings.node_id, exc)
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
        node_id=settings.node_id,
        predicted_output_schema=schema_to_dict_list(predicted),
        warnings=warnings,
        audit_id=audit_row.id if audit_row is not None else None,
        executed_args=redacted_args,
    )


def _place_step(flow, node_type: str, settings: BaseModel) -> None:
    """Put a step with ``settings`` on ``flow``, new or in place of the one with its id. A custom node has no
    ``add_<type>`` method of its own: it goes through the path the settings drawer and the flow loader use."""
    if isinstance(settings, input_schema.UserDefinedNode):
        from flowfile_core.configs.node_store import CUSTOM_NODE_STORE

        if node_type not in CUSTOM_NODE_STORE:
            raise ValueError(f"The custom node {node_type!r} is not installed.")
        settings.is_user_defined = True
        flow._place_user_defined_node(node_type, settings)
        return
    add_method = getattr(flow, f"add_{node_type}", None)
    if add_method is None:
        raise ValueError(f"flow has no add_{node_type} method")
    add_method(settings)


def _apply_add_node(flow, node_type: str, settings: BaseModel, ctx: InsertionContext) -> None:
    """Real-graph mutation: place the step (:func:`_place_step`) then wire connections."""
    from flowfile_core.flowfile.flow_graph import add_connection

    _place_step(flow, node_type, settings)

    target_id = settings.node_id
    main_ids = [uid for uid in ctx.upstream_node_ids if uid != ctx.right_input_node_id]
    # Semantic slot names ("main" / "right") map to input-0 / input-1; an explicit "input-N" also passes through.
    for uid in main_ids:
        connection = input_schema.NodeConnection.create_from_simple_input(
            from_id=uid, to_id=target_id, input_type="main", output_handle="output-0"
        )
        add_connection(flow, connection)
    if ctx.right_input_node_id is not None:
        right_connection = input_schema.NodeConnection.create_from_simple_input(
            from_id=ctx.right_input_node_id, to_id=target_id, input_type="right", output_handle="output-0"
        )
        add_connection(flow, right_connection)
