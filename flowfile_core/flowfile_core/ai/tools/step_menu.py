"""Which node tools Single-shot full sends whole, and how a model reaches every other step.

Each node tool costs its settings schema and its long description on every model call, and most requests need a few
common steps. So :data:`IN_FULL` goes whole, and every other step a run may add is one line in the description of
:data:`PLACE_STEP`, which adds any of them. :data:`DESCRIBE_STEP` answers one step's settings when the line is not
enough. The lists depend on the installed custom nodes and on whether the flow has a step, never on the request, so
the start of the prompt stays the same between calls and a provider's prompt cache keeps working.

A ``place_step`` call becomes the ``flowfile.graph.add_<node_type>`` call it stands for (:func:`as_add`) before
anything else reads it, so the checks, the events and the staged change are those of a node tool. One that is refused
gets the step's description with the reason (:func:`help_after`).
"""

from __future__ import annotations

import json
import re
from collections.abc import Sequence
from typing import Any, Final

from flowfile_core.ai.providers.base import ToolCall, ToolSpec
from flowfile_core.ai.tools.schema_ops import DESCRIBE_STEP

PLACE_STEP: Final[str] = "flowfile.graph.place_step"
_ADD: Final[str] = "flowfile.graph.add_"
_WIRING: Final[tuple[str, ...]] = ("depending_on_id", "depending_on_ids", "upstream_node_ids", "right_input_node_id")

IN_FULL: Final[frozenset[str]] = frozenset(
    {
        "catalog_reader",
        "data_cleansing",
        "filter",
        "formula",
        "group_by",
        "join",
        "manual_input",
        "pivot",
        "polars_code",
        "read",
        "record_id",
        "sample",
        "select",
        "sort",
        "text_to_rows",
        "union",
        "unique",
        "unpivot",
        "window_functions",
    }
)
"""The steps most requests are made of; their tools keep their settings schema and long description."""

_LINE_CHARS: Final[int] = 170

_ABOUT: Final[dict[str, str]] = {
    "explore_data": "Look at the rows and charts of its input in the app; it ends a branch and takes no settings.",
    "gate": "Let the data through only while a condition holds, else skip the steps after it.",
}
"""Lines for the steps whose long description does not start with what they do."""

_NOT_PLACEABLE: Final[frozenset[str]] = frozenset({"user_defined"})
"""The class behind custom nodes, no step of its own: an installed custom node is added by its own node_type."""


def _first_sentence(text: str) -> str:
    flat = " ".join(text.split()).replace("**", "")
    first = re.split(r"(?<=[.!?])(?<!e\.g\.)(?<!i\.e\.)(?<!vs\.)\s+(?=[A-Z])", flat, maxsplit=1)[0]
    return first if len(first) <= _LINE_CHARS else first[: _LINE_CHARS - 3].rstrip() + "..."


def _custom_node(node_type: str) -> Any | None:
    """The installed custom node behind ``node_type`` (its file is read, never run), ``None`` for a built-in step."""
    from flowfile_core.configs.node_store import registry
    from flowfile_core.schemas.schemas import NODE_TYPE_TO_SETTINGS_CLASS

    return None if node_type in NODE_TYPE_TO_SETTINGS_CLASS else registry.get(node_type)


def _is_custom(node_type: str) -> bool:
    from flowfile_core.configs.node_store import CUSTOM_NODE_STORE
    from flowfile_core.schemas.schemas import NODE_TYPE_TO_SETTINGS_CLASS

    return node_type not in NODE_TYPE_TO_SETTINGS_CLASS and node_type in CUSTOM_NODE_STORE


def _line(tool: ToolSpec) -> str:
    node_type = tool.name.removeprefix(_ADD)
    entry = _custom_node(node_type)
    if entry is not None and entry.manifest is not None:
        about = entry.manifest.intro or entry.manifest.title or entry.manifest.node_name or ""
        return f"- `{node_type}` (custom node): {_first_sentence(about)}"
    if _is_custom(node_type):
        return f"- `{node_type}` (custom node)"
    return f"- `{node_type}`: {_ABOUT.get(node_type) or _first_sentence(tool.long_description or tool.description)}"


def _place_tool(others: Sequence[ToolSpec]) -> ToolSpec:
    return ToolSpec(
        name=PLACE_STEP,
        description=(
            "Add a step that has no tool of its own here, by its node_type, with its settings. The steps and what "
            "each does are listed under this tool in the tool catalog."
        ),
        long_description=(
            "Add one of the steps below. It works like the 'flowfile.graph.add_<type>' tools: the step is checked "
            "against the live schema and wired to its input. Prefer the step made for the job over a workaround with "
            "several other steps or with code. Unless you are certain of a step's settings, call "
            f"'{DESCRIBE_STEP}' with its node_type first: it answers the settings and an example.\n"
            + "\n".join(_line(tool) for tool in others)
        ),
        parameters={
            "type": "object",
            "additionalProperties": False,
            "properties": {
                "node_type": {"type": "string", "enum": [tool.name.removeprefix(_ADD) for tool in others]},
                "settings": {
                    "type": "object",
                    "description": "The step's settings, as describe_step answers them.",
                    "additionalProperties": True,
                },
                "upstream_node_ids": {
                    "type": "array",
                    "items": {"type": "integer"},
                    "description": "The step or steps it reads from, the left input first; empty for a source.",
                },
                "right_input_node_id": {
                    "type": ["integer", "null"],
                    "description": "The right input of a step that joins two inputs.",
                },
            },
            "required": ["node_type", "settings"],
        },
    )


def with_menu(tools: Sequence[ToolSpec]) -> list[ToolSpec]:
    """``tools`` with the node tools outside :data:`IN_FULL` folded into :data:`PLACE_STEP`; the others stay as they
    are and in their order."""
    others = [t for t in tools if t.name.startswith(_ADD) and t.name.removeprefix(_ADD) not in IN_FULL]
    if not others:
        return [t for t in tools if t.name != DESCRIBE_STEP]
    folded = {t.name for t in others}
    others = [t for t in others if t.name.removeprefix(_ADD) not in _NOT_PLACEABLE]
    kept = [t for t in tools if t.name not in folded]
    last = max((i for i, t in enumerate(kept) if t.name.startswith(_ADD)), default=-1)
    return [*kept[: last + 1], _place_tool(others), *kept[last + 1 :]]


def _custom_settings(given: dict[str, Any]) -> dict[str, Any]:
    """A custom node's form values under ``settings``, where they are saved, when a call gives the sections alone."""
    from flowfile_core.schemas.input_schema import UserDefinedNode

    inner = given.get("settings")
    if isinstance(inner, dict) and all(isinstance(section, dict) for section in inner.values()):
        return given
    beside = ({*UserDefinedNode.model_fields} | {*_WIRING}) - {"settings"}
    form = {key: value for key, value in given.items() if key not in beside}
    return {**{key: value for key, value in given.items() if key in beside}, **({"settings": form} if form else {})}


def custom_update(
    given: dict[str, Any], live: dict[str, Any]
) -> tuple[dict[str, Any], dict[str, Any], list[tuple[str, ...]]]:
    """The full settings of a custom node on the canvas whose saved ones are ``live`` when a call changes the ones
    ``given``, the form values the call gave, and the places of those it left as they are. A mark for the whole form
    means the form as it is."""
    from flowfile_core.ai.data_rule import is_mark

    live = {key: value for key, value in live.items() if key != "is_setup"}
    if is_mark(given.get("settings")):
        return {**live, **given}, {}, []
    given = _custom_settings(given)
    form = given.get("settings") or {}
    merged = dict(live.get("settings") or {})
    kept = [
        ("settings", name, field)
        for name, section in merged.items()
        for field in section
        if not (isinstance(form.get(name), dict) and field in form[name])
    ]
    for name, section in form.items():
        before = merged.get(name)
        merged[name] = {**before, **section} if isinstance(before, dict) and isinstance(section, dict) else section
    return {**live, **given, "settings": merged}, form, kept


def custom_inputs(node_type: str | None) -> int | None:
    """How many inputs an installed custom node has; ``None`` for a built-in step and for one that takes any number."""
    from flowfile_core.configs.node_store import node_dict

    template = node_dict.get(node_type) if node_type and _is_custom(node_type) else None
    return None if template is None or template.multi else template.input


def as_add(call: ToolCall) -> ToolCall:
    """``call`` as the ``flowfile.graph.add_<node_type>`` call it stands for; any other call as it is."""
    if call.name != PLACE_STEP:
        return call
    arguments = dict(call.arguments or {})
    node_type = arguments.pop("node_type", None)
    if not isinstance(node_type, str) or not node_type.strip():
        return call
    node_type = node_type.strip().removeprefix(_ADD).removeprefix("add_")
    settings = arguments.pop("settings", None)
    if isinstance(settings, str):
        try:
            settings = json.loads(settings)
        except ValueError:
            settings = None
    settings = dict(settings) if isinstance(settings, dict) else {}
    if _is_custom(node_type):
        settings = _custom_settings(settings)
    given = {key: value for key, value in arguments.items() if value not in (None, [])}
    return call.model_copy(update={"name": f"{_ADD}{node_type}", "arguments": {**settings, **given}})


_VALUE_OF: Final[dict[str, str]] = {
    "TextInput": "text",
    "FilePicker": "a file path",
    "NumericInput": "a number",
    "SliderInput": "a number",
    "ToggleSwitch": "true or false",
    "SecretSelector": "a stored secret; leave it out, the person picks it",
    "ColumnActionInput": (
        '{"rows": [{"column": ..., "action": ..., "output_name": ...}], "group_by_columns": [...], '
        '"order_by_column": ...}'
    ),
}


def _field(component: Any) -> str:
    kind = component.component_type
    if kind == "ColumnSelector":
        value = "a list of column names" if component.multiple else "a column name"
        if component.data_types != "ALL":
            value += f" of type {', '.join(component.data_types)}"
    elif kind in ("SingleSelect", "MultiSelect"):
        value = "a list of" if kind == "MultiSelect" else "one of"
        if component.options_source == "static":
            value += f" {', '.join(repr(option.value) for option in component.options)}"
        elif component.options_source == "incoming_columns":
            value += " the input's column names"
        else:
            value += " the flow's artifacts"
    else:
        value = _VALUE_OF[kind]
        actions = [option.value for option in getattr(component, "actions", [])]
        if actions:
            value += f", action one of {', '.join(actions)}"
    label = f" ({component.label})" if component.label else ""
    needed = ", required" if getattr(component, "required", False) else ""
    default = getattr(component, "default", None)
    start = "" if default is None else f", default {default!r}"
    return f"  - `{component.name}`{label}: {value}{needed}{start}"


def _form(entry: Any) -> Any | None:
    """The form of the custom node ``entry``, read from its file without running it; ``None`` when it cannot be."""
    from flowfile_core.flowfile.node_designer.parsing import parse_source

    return parse_source(entry.source_text, file_name=entry.file_name).designer_state


def _shows(section: Any, form: dict[str, dict[str, Any]], values: dict[str, Any]) -> bool:
    """Whether the settings drawer shows ``section`` with ``values``: its toggle has the value it waits for, or its
    rule names no field of the form (``customNode/visibility.ts``)."""
    if section.hidden:
        return False
    if section.visible_when is None:
        return True
    name, _, field = section.visible_when.field.partition(".")
    toggle = form.get(name, {}).get(field)
    if toggle is None:
        return True
    given = values.get(name)
    value = given.get(field) if isinstance(given, dict) else None
    return (getattr(toggle, "default", None) if value is None else value) == section.visible_when.equals


def _needs_kernel(node_type: str) -> bool:
    entry = _custom_node(node_type) if _is_custom(node_type) else None
    if entry is None or entry.manifest is None:
        return False
    environment = entry.manifest.environment
    return environment.kind == "kernel" and not environment.default_kernel_id


def kernel_refusal(node_type: str, kernel_id: str | None) -> str | None:
    """Why a custom node that runs in a kernel cannot be proposed: the person picks the kernel, and a change that adds
    it without one could not be accepted."""
    if kernel_id or not _needs_kernel(node_type):
        return None
    return f"{node_type} runs in a kernel, which only the person can pick: tell them to add it themselves."


def inputs_refusal(node_type: str, wired: int) -> str | None:
    """Why a custom node cannot read from ``wired`` steps: it has fewer inputs."""
    inputs = custom_inputs(node_type)
    if inputs is None or wired <= inputs:
        return None
    return f"{node_type} reads from {inputs} step{'' if inputs == 1 else 's'}, and {wired} were given."


def form_refusal(node_type: str, values: Any, given: dict[str, Any] | None = None) -> str | None:
    """Why ``values`` do not fill the form of the custom node ``node_type``: a section or field it does not have, or a
    required one left empty. ``None`` when they do, for a built-in step and for a form that cannot be read. With
    ``given``, the part of ``values`` a call changes, only what that part gets wrong counts, never a field that was
    empty before."""
    entry = _custom_node(node_type) if _is_custom(node_type) else None
    state = _form(entry) if entry is not None else None
    if state is None:
        return None
    values = values if isinstance(values, dict) else {}
    form = {section.name: {c.name: c for c in section.components} for section in state.sections}
    named = values if given is None else given
    wrong = [f"it has no section `{name}`" for name in named if name not in form]
    shown = {section.name for section in state.sections if _shows(section, form, values)}
    opened = {
        section.name
        for section in state.sections
        if section.visible_when is not None
        and section.visible_when.field.partition(".")[2]
        in ((given or {}).get(section.visible_when.field.partition(".")[0]) or {})
    }
    for name, fields in form.items():
        filled = values.get(name)
        if filled is not None and not isinstance(filled, dict):
            wrong.append(f"section `{name}` takes its fields by name")
            continue
        filled = filled or {}
        wrong += [f"section `{name}` has no field `{f}`" for f in (named.get(name) or {}) if f not in fields]
        wrong += [
            f"`{name}.{field}` is required"
            for field, component in fields.items()
            if name in shown
            and getattr(component, "required", False)
            and (given is None or name in opened or field in (given.get(name) or {}))
            and component.component_type != "SecretSelector"
            and filled.get(field, getattr(component, "default", None)) in (None, "", [])
        ]
    return f"The settings do not fit the form of {node_type}: {'; '.join(wrong)}." if wrong else None


def _describe_custom(node_type: str) -> str:
    """A custom node's form, read from its file without running it."""
    entry = _custom_node(node_type)
    if entry is None:
        return f"### {node_type} (custom node)\nIts form cannot be read: add it with empty settings."
    about = entry.manifest.intro or entry.manifest.title if entry.manifest is not None else ""
    lines = [f"### {node_type} (custom node)", *([about] if about else [])]
    state = _form(entry)
    if state is None:
        lines.append("Its form cannot be read from its file: add it with empty settings; the person fills it in.")
        return "\n".join(lines)
    lines.append(f"Inputs: {state.number_of_inputs}")
    if state.number_of_inputs == 2:
        lines.append("Its second input goes in right_input_node_id.")
    if _needs_kernel(node_type):
        lines.append("It runs in a kernel, which only the person can pick: tell them to add it, do not place it.")
    if not any(section.components for section in state.sections):
        lines.append("It has no settings: pass {}.")
        return "\n".join(lines)
    lines.append('Settings, as {"<section>": {"<field>": value}}:')
    for section in state.sections:
        when = section.visible_when
        only = f", only while `{when.field}` is {str(when.equals).lower()}" if when else ""
        lines.append(f"- section `{section.name}`" + (f" ({section.title})" if section.title else "") + only)
        lines.extend(_field(component) for component in section.components)
    return "\n".join(lines)


def describe(node_type: str) -> str | None:
    """The settings of a step a run may add, with what it is for and an example; ``None`` for any other name."""
    from flowfile_core.ai.tools.registry import build_tool_catalog

    node_type = node_type.strip().removeprefix(_ADD).removeprefix("add_")
    tool = next((t for t in build_tool_catalog(surface="agent_complex") if t.name == f"{_ADD}{node_type}"), None)
    if tool is None:
        return None
    if _is_custom(node_type):
        return _describe_custom(node_type)
    schema = json.dumps(tool.parameters, separators=(",", ":"), ensure_ascii=False)
    parts = [f"### {node_type}", tool.long_description.strip(), f"Settings (JSON Schema): {schema}"]
    if tool.agent_payload_example:
        parts.append(f"Example settings: {' '.join(tool.agent_payload_example.split())}")
    return "\n".join(part for part in parts if part)


def help_after(tool_name: str, told: Sequence[str | None]) -> str | None:
    """What to add to the refusal of a step the model had no schema for: its description, unless one of ``told``, the
    messages it has, holds it."""
    node_type = tool_name.removeprefix(_ADD)
    if not tool_name.startswith(_ADD) or node_type in IN_FULL:
        return None
    if any(text and f"### {node_type}" in text for text in told):
        return None
    return describe(node_type)


__all__ = [
    "DESCRIBE_STEP",
    "IN_FULL",
    "PLACE_STEP",
    "as_add",
    "custom_inputs",
    "custom_update",
    "describe",
    "form_refusal",
    "help_after",
    "inputs_refusal",
    "kernel_refusal",
    "with_menu",
]
