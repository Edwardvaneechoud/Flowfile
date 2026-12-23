"""What the person should know about a proposed change before accepting it, told in the app's words and worked out from
the change itself, never from what the model says about it.

:func:`summary` says what a change does, step by step, and :func:`first_failure` whether a step of it cannot run.
:func:`add_warnings` runs on every staged change an agent makes, right before it is registered: a file a new Read step
names that is not there, and a join on a key that repeats on both sides, which counts rows more than once. A join is
only warned about when the sources say so (:mod:`flowfile_core.ai.context.source_facts`); a key that cannot be followed
back to a source says nothing.
"""

from __future__ import annotations

import logging
import os
from collections import defaultdict
from collections.abc import Iterable
from dataclasses import dataclass, field
from typing import Any

from flowfile_core.ai.context import catalog_targets
from flowfile_core.ai.context.source_facts import SourceFacts, facts_of
from flowfile_core.ai.diff import DiffWarning, GraphDiff, StagedSchemaColumn

logger = logging.getLogger(__name__)

SHOWN_STEPS = 6
_DETAIL_CHARS = 60
_MAIN = "input-0"
_RIGHT = "input-1"
_KEEPS_ROWS = frozenset({"filter", "sort", "sample", "record_id", "data_cleansing", "formula", "multi_field_formula"})
_NO_NEW_ROWS = frozenset({"semi", "anti"})
_MANY_REPEAT = 0.5


@dataclass
class _Step:
    node_id: int
    node_type: str
    setting_input: Any
    changed: bool = False


@dataclass
class _Proposed:
    """The flow as it is once the change is accepted: its steps, and per step the ids each input handle reads."""

    steps: dict[int, _Step] = field(default_factory=dict)
    inputs: dict[int, dict[str, list[int]]] = field(default_factory=lambda: defaultdict(lambda: defaultdict(list)))

    def one_input(self, node_id: int, handle: str = _MAIN) -> int | None:
        found = self.inputs[node_id][handle]
        return found[0] if len(found) == 1 else None


def shown_name(node_type: str) -> str:
    """A node type's name as the app shows it, else its type in words."""
    from flowfile_core.configs.node_store import node_dict

    template = node_dict.get(node_type)
    return template.name if template is not None else str(node_type).replace("_", " ")


def _settings(node_type: str, settings: dict[str, Any]) -> Any | None:
    from flowfile_core.schemas.schemas import get_settings_class_for_node_type

    try:
        return get_settings_class_for_node_type(node_type).model_validate(settings)
    except Exception:  # noqa: BLE001
        return None


def _detail(node_type: str, settings: Any, values: bool = True) -> str:
    """What the step does in a few words, as the canvas says it under a step with no description of its own; without
    ``values`` only the file a Read step reads, since a setting can hold a value of the data."""
    received = getattr(settings, "received_file", None)
    if node_type == "read" and received is not None:
        return os.path.basename(str(received.path or received.name or ""))
    if not values:
        return ""
    try:
        text = settings.get_default_description() if settings is not None else ""
    except Exception:  # noqa: BLE001
        text = ""
    text = " ".join(str(text or "").split())
    return text if len(text) <= _DETAIL_CHARS else f"{text[: _DETAIL_CHARS - 3]}..."


def _listed(steps: Iterable[tuple[str, Any]], values: bool) -> str:
    named = [f"{shown_name(t)} ({d})" if (d := _detail(t, s, values)) else shown_name(t) for t, s in steps]
    more = len(named) - SHOWN_STEPS
    return ", ".join(named[:SHOWN_STEPS]) + (f" and {more} more" if more > 0 else "")


def _count(verb: str, steps: list[tuple[str, Any]], values: bool) -> str:
    return f"{verb} {len(steps)} step{'' if len(steps) == 1 else 's'}: {_listed(steps, values)}." if steps else ""


def summary(graph_diff: GraphDiff, flow: Any, *, values: bool = True) -> str:
    """One line per kind of change: the steps it adds, changes and removes, each with what it does; without
    ``values`` (they may not go to the model, which reads this line later as part of the chat) only their names."""
    added = [(a.node_type, _settings(a.node_type, a.settings)) for a in graph_diff.additions]
    changed = [(m.node_type, _settings(m.node_type, m.new_settings)) for m in graph_diff.modifications]
    removed = [
        (node.node_type, node.setting_input)
        for d in graph_diff.deletions
        if (node := flow.get_node(d.delete_node_id)) is not None
    ]
    said = [_count("Adds", added, values), _count("Changes", changed, values), _count("Removes", removed, values)]
    if not any(said) and (graph_diff.connections_added or graph_diff.connections_removed):
        return "Changes how the steps are connected."
    return " ".join(s for s in said if s)


def _proposed(flow: Any, graph_diff: GraphDiff) -> _Proposed:
    from flowfile_core.schemas.input_schema import NodeConnection

    out = _Proposed()
    gone = {d.delete_node_id for d in graph_diff.deletions}
    cut = set()
    for removed in graph_diff.connections_removed:
        c = NodeConnection.model_validate(removed.connection)
        cut.add((c.output_connection.node_id, c.input_connection.node_id, c.input_connection.connection_class))
    for node in getattr(flow, "nodes", None) or []:
        if node.node_id in gone:
            continue
        out.steps[node.node_id] = _Step(node.node_id, node.node_type, node.setting_input)
        inputs = node.node_inputs
        for handle, sources in ((_MAIN, inputs.main_inputs or []), (_RIGHT, [inputs.right_input])):
            for source in sources:
                if source is not None and (source.node_id, node.node_id, handle) not in cut:
                    out.inputs[node.node_id][handle].append(source.node_id)
    for change in graph_diff.modifications:
        if (new := _settings(change.node_type, change.new_settings)) is not None and change.node_id in out.steps:
            out.steps[change.node_id] = _Step(change.node_id, change.node_type, new, changed=True)
    for add in graph_diff.additions:
        node_id = add.settings.get("node_id")
        if not isinstance(node_id, int):
            continue
        out.steps[node_id] = _Step(node_id, add.node_type, _settings(add.node_type, add.settings), changed=True)
        out.inputs[node_id][_MAIN] = list(add.insertion_context.upstream_node_ids)
        if add.insertion_context.right_input_node_id is not None:
            out.inputs[node_id][_RIGHT] = [add.insertion_context.right_input_node_id]
    for _, target, _ in cut:
        if target in out.steps:
            out.steps[target].changed = True
    for connected in graph_diff.connections_added:
        c = NodeConnection.model_validate(connected.connection)
        target = c.input_connection.node_id
        known = out.inputs[target][c.input_connection.connection_class]
        if c.output_connection.node_id not in known:
            known.append(c.output_connection.node_id)
        if target in out.steps:
            out.steps[target].changed = True
    return out


def source_name(step: Any) -> str:
    """The file or table a Read data or Read from Catalog step reads, by its own name."""
    if step.node_type == "catalog_reader":
        return str(getattr(step.setting_input, "catalog_table_name", None) or "the table")
    received = getattr(step.setting_input, "received_file", None)
    return os.path.basename(str(getattr(received, "path", None) or "")) or "the file"


def _source_key(proposed: _Proposed, node_id: int | None, key: str) -> tuple[int, str] | bool | None:
    """Where a join's key column comes from: its source step and its name there, ``True`` when a step above already
    makes it unique, ``None`` when it cannot be followed."""
    for _ in range(len(proposed.steps) + 1):
        step = proposed.steps.get(node_id) if node_id is not None else None
        if step is None or step.setting_input is None:
            return None
        settings = step.setting_input
        if step.node_type in ("read", "catalog_reader"):
            return step.node_id, key
        if step.node_type == "unique":
            columns = settings.unique_input.columns or []
            if columns and set(columns) <= {key}:
                return True
        elif step.node_type == "group_by":
            groups = [a for a in settings.groupby_input.agg_cols if a.agg == "groupby"]
            named = {a.new_name or a.old_name: a.old_name for a in groups}
            if set(named) <= {key}:
                return True
            return None
        elif step.node_type == "select":
            kept = {s.new_name: s.old_name for s in settings.select_input if s.keep}
            key = kept.get(key, key)
        elif step.node_type not in _KEEPS_ROWS:
            return None
        elif step.node_type == "formula" and any(
            getattr(getattr(e, "field", None), "name", None) == key for e in settings.entries
        ):
            return None
        node_id = proposed.one_input(step.node_id)
    return None


def _join_warnings(proposed: _Proposed, flow: Any, user_id: int) -> list[DiffWarning]:
    """A warning per changed join that counts rows more than once: its key repeats in both sources, or the left side
    is not known to repeat and the right one is a list to look up in with some keys double. Where most of the right
    side repeats it holds many rows per key on purpose, such as a customer's orders."""
    sides: list[tuple[_Step, str, Any, Any]] = []
    for step in proposed.steps.values():
        if not step.changed or step.node_type != "join" or step.setting_input is None:
            continue
        given = step.setting_input.join_input
        if str(given.how) in _NO_NEW_ROWS or len(given.join_mapping) != 1:
            continue
        pair = given.join_mapping[0]
        right = _source_key(proposed, proposed.one_input(step.node_id, _RIGHT), pair.right_col)
        left = _source_key(proposed, proposed.one_input(step.node_id), pair.left_col)
        if isinstance(right, tuple):
            sides.append((step, pair.right_col, left, right))
    wanted = {s[0] for _, _, left, right in sides for s in (left, right) if isinstance(s, tuple)}
    facts = facts_of({i: proposed.steps[i] for i in wanted}, flow, user_id)
    out: list[DiffWarning] = []
    for step, _, left, right in sides:
        repeated = _repeats(facts, right)
        if not repeated:
            continue
        side, rows = right, repeated
        share = repeated / facts[right[0]].rows
        left_rows = _repeats(facts, left) if isinstance(left, tuple) else 0
        if left_rows and left_rows / facts[left[0]].rows < share:
            side, rows = left, left_rows
        elif not left_rows and share >= _MANY_REPEAT:
            continue
        name = source_name(proposed.steps[side[0]])
        many = "1 row repeats a value" if rows == 1 else f"{rows:,} rows repeat a value"
        out.append(
            DiffWarning(
                kind="join_repeats",
                node_id=step.node_id,
                message=f"{side[1]} is not unique in {name}: {many}. This join can count the same row more than once.",
            )
        )
    return out


def _repeats(facts: dict[Any, SourceFacts], side: tuple[int, str]) -> int:
    found = facts.get(side[0])
    return found.repeats([side[1]]) if found is not None else 0


def _missing_file(step: _Step, user_id: int) -> str | None:
    """The path a Read step names when nothing is there; ``None`` for a URL, a folder, a pattern or a parameter, and
    for a path outside the person's places, of which it is not told whether it exists."""
    from flowfile_core.ai import node_policy
    from flowfile_core.fileExplorer import workspace

    received = getattr(step.setting_input, "received_file", None)
    if step.node_type != "read" or received is None or node_policy._reads_a_url(step.setting_input):
        return None
    path = str(received.path or "")
    if not path or "://" in path or any(c in path for c in "*?[{$"):
        return None
    received = received.model_copy(deep=True)
    try:
        received.set_absolute_filepath()
        workspace.require_data_paths(workspace.running_person(user_id), received.abs_file_path or path, shown=path)
    except Exception:  # noqa: BLE001
        return None
    return None if os.path.exists(received.abs_file_path or path) else path


def missing_files(graph_diff: GraphDiff, user_id: int) -> dict[int, str]:
    """The added or changed Read steps whose file is not there, with the path each names."""
    steps = [
        _Step(a.settings.get("node_id"), a.node_type, _settings(a.node_type, a.settings)) for a in graph_diff.additions
    ]
    steps += [_Step(m.node_id, m.node_type, _settings(m.node_type, m.new_settings)) for m in graph_diff.modifications]
    return {
        s.node_id: path
        for s in steps
        if s.setting_input is not None and (path := _missing_file(s, user_id)) is not None
    }


def _in_order(proposed: _Proposed) -> list[_Step]:
    """Every step after the steps it reads; a loop is left as it comes."""
    order: list[_Step] = []
    seen: set[int] = set()

    def visit(node_id: int) -> None:
        if node_id in seen or node_id not in proposed.steps:
            return
        seen.add(node_id)
        for sources in proposed.inputs[node_id].values():
            for source in sources:
                visit(source)
        order.append(proposed.steps[node_id])

    for node_id in list(proposed.steps):
        visit(node_id)
    return order


def _named(step: _Step) -> str:
    detail = _detail(step.node_type, step.setting_input)
    return f"{shown_name(step.node_type)} ({detail})" if detail else shown_name(step.node_type)


def _ran_before(step: _Step, flow: Any) -> bool:
    """Whether a canvas step could run over the inputs it has without the change."""
    from flowfile_core.ai.tools.predictor import _resolve_upstream_schemas, predict_schema_checked

    inputs = flow.get_node(step.node_id).node_inputs
    right = inputs.right_input.node_id if inputs.right_input is not None else None
    ids = [node.node_id for node in inputs.main_inputs or []] + ([right] if right is not None else [])
    schemas, _ = _resolve_upstream_schemas(flow, ids)
    if len(schemas) != len(set(ids)):
        return False
    _, problem = predict_schema_checked(
        step.node_type, step.setting_input, schemas, right_input_node_id=right, flow=flow, check_types=True
    )
    return problem is None


def first_failure(graph_diff: GraphDiff, flow: Any) -> str | None:
    """Predict the columns of every added or changed step, put them on the change, and say why the first step that
    cannot run over the columns it is given cannot; ``None`` when none is found.

    Every step below a change is predicted again, also one the change leaves as it is, so no step is judged by the
    columns the canvas had before; a step below one whose columns cannot be told is not judged. A step the change
    leaves as it is and that could run before gets a ``will_fail`` warning when it no longer can. Predicts through the
    canvas's own code, so call it in a thread."""
    from flowfile_core.ai.tools.predictor import (
        _resolve_upstream_schemas,
        predict_schema_checked,
        schema_to_dict_list,
    )

    proposed = _proposed(flow, graph_diff)
    below: set[int] = set()
    predicted: dict[int, Any] = {}
    broken: list[DiffWarning] = []
    for step in _in_order(proposed):
        inputs = proposed.inputs[step.node_id]
        ids = [*inputs[_MAIN], *inputs[_RIGHT]]
        if not step.changed and not below.intersection(ids):
            continue
        below.add(step.node_id)
        if step.setting_input is None or any(i in below and i not in predicted for i in ids):
            continue
        schemas, _ = _resolve_upstream_schemas(flow, ids, staged_schemas=predicted)
        if len(schemas) != len(set(ids)) or not all(schemas.values()):
            continue
        right = inputs[_RIGHT][0] if inputs[_RIGHT] else None
        columns, problem = predict_schema_checked(
            step.node_type,
            step.setting_input,
            schemas,
            right_input_node_id=right,
            flow=flow,
            check_types=True,
        )
        if problem is not None and problem.kind != "unknown":
            if step.changed:
                return f"the step {_named(step)} cannot run: {problem.text}"
            if _ran_before(step, flow):
                message = f"The step {_named(step)} will fail after this change: {problem.text}"
                broken.append(DiffWarning(kind="will_fail", node_id=step.node_id, message=message))
        elif columns:
            predicted[step.node_id] = columns
    graph_diff.warnings.extend(broken)
    for change in (*graph_diff.additions, *graph_diff.modifications):
        node_id = getattr(change, "node_id", None) or getattr(change, "settings", {}).get("node_id")
        if node_id in predicted:
            listed = schema_to_dict_list(predicted[node_id]) or []
            change.predicted_output_schema = [StagedSchemaColumn.model_validate(column) for column in listed]
    return None


def add_warnings(graph_diff: GraphDiff, flow: Any, user_id: int) -> None:
    """Append to ``graph_diff.warnings`` what the module's docstring names; never raises. Reads the sources of a
    change that joins, so call it in a thread."""
    try:
        for node_id, path in missing_files(graph_diff, user_id).items():
            graph_diff.warnings.append(
                DiffWarning(kind="missing_file", node_id=node_id, message=f"There is no file at {path}.")
            )
        for add in graph_diff.additions:
            if add.node_type == "catalog_writer":
                note = catalog_targets.run_once_note(add.settings)
                graph_diff.warnings.append(DiffWarning(kind="note", node_id=add.settings.get("node_id"), message=note))
        if _touches_a_join(graph_diff, flow):
            graph_diff.warnings.extend(_join_warnings(_proposed(flow, graph_diff), flow, user_id))
    except Exception:  # noqa: BLE001
        logger.warning("diff checks: change %s could not be checked", graph_diff.diff_id, exc_info=True)


def _touches_a_join(graph_diff: GraphDiff, flow: Any) -> bool:
    if any(step.node_type == "join" for step in (*graph_diff.additions, *graph_diff.modifications)):
        return True
    targets = (c.connection.get("input_connection", {}).get("node_id") for c in graph_diff.connections_added)
    return any((node := flow.get_node(t)) is not None and node.node_type == "join" for t in targets if t)


__all__ = ["add_warnings", "first_failure", "missing_files", "shown_name", "source_name", "summary"]
