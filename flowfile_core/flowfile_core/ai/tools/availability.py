"""Which tools a call may use, given what the flow holds.

Flowfile knows whether a flow has steps, which of them the run added itself and whether the run may change the steps
that were there. So a model is not offered a tool with nothing to work on: a transform on a flow with no step to read
from, a schema read with no step to read, a settings change where no step may change. The rule is kept here once and
read three ways: by the planner's tool list for a turn (:func:`available`), by the system prompt, which describes
exactly the tools offered (:func:`documented`), and by the planner before it dispatches a call a model made anyway
(:func:`refusal`). The executor's own checks stay the last word on every call.

``flow state``            offered
``no step at all``        source steps, a reply
``a step to read from``   also transforms, joins, schema reads
``a step it may change``  also settings changes, deletes, connects, disconnects

A step the run staged counts like a step on the canvas, so a source followed by a transform works in one run. On a run
that only adds steps (``adds_only``) the steps it may change are the ones it added itself.
"""

from __future__ import annotations

import copy
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any, Final

from flowfile_core.ai.providers.base import ToolSpec
from flowfile_core.ai.tools.classification import classify_node_type
from flowfile_core.ai.tools.meta_ops import (
    CLASSIFY_INTENT_TOOL_NAME,
    OP_KIND_NAMES,
    PICK_NODE_TYPE_TOOL_NAME,
    PICKABLE_NODE_TYPES,
)
from flowfile_core.ai.tools.schema_ops import DESCRIBE_STEP

ADD_PREFIX: Final[str] = "flowfile.graph.add_"

_CHANGES_A_STEP: Final[frozenset[str]] = frozenset(
    {
        "flowfile.graph.update_node_settings",
        "flowfile.graph.delete_node",
        "flowfile.graph.delete_connection",
        "flowfile.graph.connect",
    }
)
_READS_A_STEP_PREFIXES: Final[tuple[str, ...]] = ("flowfile.schema.", "flowfile.codegen.")
_OP_KINDS_WITHOUT_A_STEP: Final[tuple[str, ...]] = ("add", "other")


@dataclass(frozen=True)
class FlowState:
    """What a run finds to work on: how many steps are on the canvas (``live``), how many the run staged or applied
    itself (``own``), and whether it only adds steps (``adds_only``). The default is a flow with steps that may all
    change, where every tool is offered."""

    live: int = 1
    own: int = 0
    adds_only: bool = False

    @property
    def readable(self) -> bool:
        """Whether there is a step to read from."""
        return self.live + self.own > 0

    @property
    def changeable(self) -> bool:
        """Whether there is a step the run may change, delete or rewire."""
        return self.own > 0 if self.adds_only else self.readable


EVERYTHING: Final[FlowState] = FlowState()


def op_kinds(state: FlowState) -> tuple[str, ...]:
    """The op kinds the classify step may pick."""
    return tuple(OP_KIND_NAMES) if state.changeable else _OP_KINDS_WITHOUT_A_STEP


def node_types(state: FlowState, among: Sequence[str] = PICKABLE_NODE_TYPES) -> tuple[str, ...]:
    """The node types of ``among`` a run may add: all of them once there is a step to read from, else the sources."""
    if state.readable:
        return tuple(among)
    return tuple(node_type for node_type in among if classify_node_type(node_type) == "source")


def _with_enum(tool: ToolSpec, field: str, values: Sequence[str], note: str) -> ToolSpec:
    """``tool`` with ``field``'s enum cut to ``values`` and ``note`` saying why, or ``tool`` itself when nothing is
    cut."""
    properties = tool.parameters.get("properties") or {}
    if list(properties.get(field, {}).get("enum") or []) == list(values):
        return tool
    parameters = copy.deepcopy(tool.parameters)
    parameters["properties"][field]["enum"] = list(values)
    return tool.model_copy(update={"parameters": parameters, "description": f"{tool.description} {note}"})


def _why(state: FlowState) -> str:
    """One sentence saying what the flow lacks, in the words every refusal and narrowed tool uses."""
    if not state.readable:
        return (
            "This flow has no steps yet, so there is nothing to read from, change or connect: add a source step "
            "first, then the other tools are offered."
        )
    return (
        "This request only adds steps, so no step that was already in the flow may be changed, deleted or rewired: "
        "add new steps that read from the steps there are."
    )


def available(tools: Sequence[ToolSpec], state: FlowState) -> list[ToolSpec]:
    """The tools of ``tools`` a call may use in ``state``, the classify and pick-type steps with their enums cut to
    what can be picked. A state in which everything is possible gives ``tools`` back as they are."""
    if state.readable and state.changeable:
        return list(tools)
    addable = set(node_types(state, [t.name.removeprefix(ADD_PREFIX) for t in tools if t.name.startswith(ADD_PREFIX)]))
    out: list[ToolSpec] = []
    for tool in tools:
        name = tool.name
        if name.startswith(ADD_PREFIX):
            if name.removeprefix(ADD_PREFIX) in addable:
                out.append(tool)
        elif name in _CHANGES_A_STEP:
            if state.changeable:
                out.append(tool)
        elif name.startswith(_READS_A_STEP_PREFIXES) and name != DESCRIBE_STEP:
            if state.readable:
                out.append(tool)
        elif name == CLASSIFY_INTENT_TOOL_NAME:
            out.append(_with_enum(tool, "op_kind", op_kinds(state), _why(state)))
        elif name == PICK_NODE_TYPE_TOOL_NAME:
            out.append(_with_enum(tool, "node_type", node_types(state), _why(state)))
        else:
            out.append(tool)
    return out


def documented(offered: Sequence[ToolSpec], every_node_tool: Sequence[ToolSpec]) -> list[ToolSpec]:
    """The tools a system prompt describes for a call offered ``offered``: the node tools behind the pick-type
    step's enum when that step is offered (taken from ``every_node_tool``), else the offered tools themselves."""
    pick = next((tool for tool in offered if tool.name == PICK_NODE_TYPE_TOOL_NAME), None)
    if pick is None:
        return list(offered)
    picked = (pick.parameters.get("properties") or {}).get("node_type", {}).get("enum") or []
    names = {f"{ADD_PREFIX}{node_type}" for node_type in picked}
    return [tool for tool in every_node_tool if tool.name in names]


def refusal(tool_name: str, arguments: Mapping[str, Any] | None, state: FlowState) -> str | None:
    """Why a call cannot be made in ``state``, as one sentence the model can act on, or ``None`` when it can. Reads
    the same rule as :func:`available`, for a model that calls a tool it was not offered."""
    if state.readable and state.changeable:
        return None
    arguments = arguments or {}
    possible = True
    if tool_name.startswith(ADD_PREFIX):
        possible = bool(node_types(state, [tool_name.removeprefix(ADD_PREFIX)]))
    elif tool_name in _CHANGES_A_STEP:
        possible = state.changeable
    elif tool_name.startswith(_READS_A_STEP_PREFIXES) and tool_name != DESCRIBE_STEP:
        possible = state.readable
    elif tool_name == CLASSIFY_INTENT_TOOL_NAME:
        picked = arguments.get("op_kind")
        possible = not isinstance(picked, str) or picked not in OP_KIND_NAMES or picked in op_kinds(state)
    elif tool_name == PICK_NODE_TYPE_TOOL_NAME:
        picked = arguments.get("node_type")
        possible = not isinstance(picked, str) or bool(node_types(state, [picked]))
    if possible:
        return None
    if not state.readable:
        return f"{_why(state)} Source steps: {', '.join(node_types(state))}."
    return _why(state)


__all__ = [
    "ADD_PREFIX",
    "EVERYTHING",
    "FlowState",
    "available",
    "documented",
    "node_types",
    "op_kinds",
    "refusal",
]
