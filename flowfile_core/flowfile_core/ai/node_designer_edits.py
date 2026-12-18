"""Checked edits to a Node Designer draft, as Build with AI proposes them.

The model proposes operations from a closed, versioned set (:data:`OPERATIONS_VERSION`); core applies them to a deep
copy of the draft (:func:`apply_operations`), checks the result (:func:`check_design`) and describes it for review
(:func:`review`): what changed on the form and in the code. Controls are named by their section and their own name,
never by position. A change to existing code names an exact fragment that occurs once (:class:`EditProcessBody`); a
whole ``process`` is accepted only over the empty scaffold. ``add_section`` on a group that exists changes only the
fields it gives, as ``set_section`` would. ``set_test_data`` writes a small made-up table for one input of the Test
dock, never over the person's own rows (:func:`person_test_inputs`); it is dropped with a warning there.
``set_test_settings`` writes the values a test run gives the node's controls (``example_settings``), checked against
the controls and the test data the reply leaves, never over a value the person set (:func:`person_test_settings`).
``set_environment`` says where the node runs and the packages a kernel needs (plain PyPI specs, kernel only), and
:func:`new_import_problems` refuses an import new to the proposal that the node could not load where it runs.

When data values may not go to the model, it sees ``process`` with its literals masked (:class:`ProcessMask`): an edit
is matched against that text and mapped back here, a mark in the new text takes the hidden literal it stood for, and a
mark that would reach the result is refused, so a mask never becomes part of a saved node.

Nothing here runs Python, writes a file or calls a model.
"""

from __future__ import annotations

import ast
import difflib
import hashlib
import io
import json
import math
import re
import sys
import textwrap
import tokenize
from dataclasses import dataclass, field
from typing import Annotated, Any, Literal

from packaging.utils import canonicalize_name
from pydantic import BaseModel, ConfigDict, Field, TypeAdapter, ValidationError, field_validator

from flowfile_core.ai.data_rule import holds_mark
from flowfile_core.flowfile.community_nodes.security_scan import scan_source
from flowfile_core.flowfile.community_nodes.validation import _valid_dependency_spec
from flowfile_core.flowfile.node_designer.codegen import CodegenError, generate_source
from flowfile_core.flowfile.node_designer.parsing import parse_source
from flowfile_core.flowfile.node_designer.state import (
    ColumnActionInputState,
    ColumnSelectorState,
    ComponentState,
    DesignerState,
    EnvironmentState,
    ExampleInput,
    FilePickerState,
    NumericInputState,
    SecretSelectorState,
    SectionState,
    SelectState,
    SliderInputState,
    TextInputState,
    ToggleSwitchState,
    VisibleWhenState,
)

OPERATIONS_VERSION = 4
MAX_TEST_COLUMNS = 8
MAX_TEST_ROWS = 10
MAX_TEST_TEXT = 80
MAX_OPERATIONS = 40
MAX_PORTS = 10
MAX_DEPENDENCIES = 10
VALUE_MARK = "<value>"
COMMENT_MARK = "# <value>"
SINGLE_RETURN = "pl.LazyFrame"
MULTI_RETURN = "dict[str, pl.LazyFrame]"


class EditError(ValueError):
    """An operation or its result that cannot be accepted, in one sentence the model and the person can read."""


class AmbiguousEdit(EditError):
    """A code fragment that occurs more than once in what the model was shown, so core cannot tell which is meant."""


class _Op(BaseModel):
    model_config = ConfigDict(extra="forbid")


class SetMetadata(_Op):
    op: Literal["set_metadata"]
    node_name: str | None = None
    title: str | None = None
    intro: str | None = None
    node_category: str | None = None
    tags: list[str] | None = None


class AddSection(_Op):
    op: Literal["add_section"]
    section: str
    title: str | None = None
    description: str | None = None
    hidden: bool = False
    layout: Literal["vertical", "horizontal"] = "vertical"
    visible_when: VisibleWhenState | None = None
    after: str | None = None
    first: bool = False


class SetSection(_Op):
    op: Literal["set_section"]
    section: str
    name: str | None = None
    title: str | None = None
    description: str | None = None
    hidden: bool | None = None
    layout: Literal["vertical", "horizontal"] | None = None
    visible_when: VisibleWhenState | None = None
    clear_visible_when: bool = False


class RemoveSection(_Op):
    op: Literal["remove_section"]
    section: str


class AddControl(_Op):
    op: Literal["add_control"]
    section: str
    control: dict[str, Any]
    after: str | None = None
    first: bool = False


class SetControl(_Op):
    op: Literal["set_control"]
    section: str
    name: str
    changes: dict[str, Any]


class RemoveControl(_Op):
    op: Literal["remove_control"]
    section: str
    name: str


class MoveControl(_Op):
    op: Literal["move_control"]
    section: str
    name: str
    to_section: str | None = None
    after: str | None = None
    first: bool = False


class SetPorts(_Op):
    op: Literal["set_ports"]
    number_of_inputs: int | None = Field(default=None, ge=0, le=MAX_PORTS)
    number_of_outputs: int | None = Field(default=None, ge=1, le=MAX_PORTS)
    output_names: list[str] | None = None
    input_labels: list[str] | None = None


class EditProcessBody(_Op):
    op: Literal["edit_process_body"]
    old: str | None = None
    new: str | None = None
    code: str | None = None


class AddImport(_Op):
    op: Literal["add_import"]
    statement: str


class SetTestData(_Op):
    op: Literal["set_test_data"]
    input: int = Field(ge=0, lt=MAX_PORTS)
    data: dict[str, list[Any]]


class SetTestSettings(_Op):
    op: Literal["set_test_settings"]
    values: dict[str, dict[str, Any]]


class SetEnvironment(_Op):
    op: Literal["set_environment"]
    kind: str | None = None
    dependencies: list[str] | None = None

    @field_validator("dependencies", mode="before")
    @classmethod
    def _listed(cls, value: Any) -> Any:
        """A comma-separated string is the list it names."""
        if isinstance(value, str):
            return [part for part in value.split(",") if part.strip()]
        return value


Operation = Annotated[
    SetMetadata
    | AddSection
    | SetSection
    | RemoveSection
    | AddControl
    | SetControl
    | RemoveControl
    | MoveControl
    | SetPorts
    | EditProcessBody
    | AddImport
    | SetTestData
    | SetTestSettings
    | SetEnvironment,
    Field(discriminator="op"),
]

_OPERATIONS = TypeAdapter(list[Operation])
_COMPONENT = TypeAdapter(ComponentState)
OPERATION_NAMES = (
    "set_metadata",
    "add_section",
    "set_section",
    "remove_section",
    "add_control",
    "set_control",
    "remove_control",
    "move_control",
    "set_ports",
    "edit_process_body",
    "add_import",
    "set_test_data",
    "set_test_settings",
    "set_environment",
)


def read_operations(raw: Any) -> list[Operation]:
    """The operations of a reply, or :class:`EditError` naming every problem the set's schema finds."""
    if not isinstance(raw, list):
        raise EditError("operations must be a list")
    if len(raw) > MAX_OPERATIONS:
        raise EditError(f"a proposal holds at most {MAX_OPERATIONS} operations")
    unknown = [str(item.get("op")) for item in raw if isinstance(item, dict) and item.get("op") not in OPERATION_NAMES]
    if unknown:
        raise EditError(f"unknown operation {unknown[0]!r}; use one of {', '.join(OPERATION_NAMES)}")
    try:
        return _OPERATIONS.validate_python(raw)
    except ValidationError as exc:
        raise EditError(_validation_text(exc)) from None


def _validation_text(exc: ValidationError) -> str:
    parts = []
    for err in exc.errors()[:6]:
        where = ".".join(str(p) for p in err.get("loc", ()) if p not in ("function-after",))
        parts.append(f"{where}: {err.get('msg')}" if where else str(err.get("msg")))
    return "; ".join(parts)


@dataclass
class ProcessMask:
    """``process`` as a model that may not see values reads it, and the way back to the real text.

    Strings and comments are masked, and numbers but single digits; a string passed straight to ``col(...)`` is a
    column name and stays. ``segments`` holds ``(masked_start, masked_end, original_start, original_end, mark)``.
    """

    original: str
    masked: str
    segments: list[tuple[int, int, int, int, str]] = field(default_factory=list)

    @property
    def hides_anything(self) -> bool:
        return bool(self.segments)

    def to_original(self, offset: int) -> int:
        delta = 0
        for m_start, m_end, o_start, o_end, _mark in self.segments:
            if offset <= m_start:
                break
            if offset < m_end:
                raise EditError("the fragment starts or ends inside a hidden value; include the whole value")
            delta += (o_end - o_start) - (m_end - m_start)
        return offset + delta

    def hidden_between(self, start: int, end: int) -> list[tuple[str, str]]:
        return [
            (mark, self.original[o_start:o_end])
            for m_start, m_end, o_start, o_end, mark in self.segments
            if m_start >= start and m_end <= end
        ]


def mask_process(code: str) -> ProcessMask:
    """``code`` masked for a model that may not see values (see :class:`ProcessMask`)."""
    try:
        tokens = list(tokenize.generate_tokens(io.StringIO(code).readline))
    except (tokenize.TokenError, IndentationError, SyntaxError):
        return ProcessMask(code, VALUE_MARK if code.strip() else code, [(0, len(VALUE_MARK), 0, len(code), VALUE_MARK)])
    starts = [0]
    for line in code.splitlines(keepends=True):
        starts.append(starts[-1] + len(line))

    def offset(row: int, col: int) -> int:
        return starts[row - 1] + col

    spans: list[tuple[int, int, str]] = []
    depth_fstring = 0
    fstring_start = 0
    previous: list[tokenize.TokenInfo] = []
    for token in tokens:
        kind = token.type
        if kind == getattr(tokenize, "FSTRING_START", -1):
            if depth_fstring == 0:
                fstring_start = offset(*token.start)
            depth_fstring += 1
        elif kind == getattr(tokenize, "FSTRING_END", -1):
            depth_fstring -= 1
            if depth_fstring == 0:
                spans.append((fstring_start, offset(*token.end), VALUE_MARK))
        elif depth_fstring == 0:
            if kind == tokenize.COMMENT:
                spans.append((offset(*token.start), offset(*token.end), COMMENT_MARK))
            elif kind == tokenize.STRING and not _column_name(previous):
                spans.append((offset(*token.start), offset(*token.end), VALUE_MARK))
            elif kind == tokenize.NUMBER and not re.fullmatch(r"\d", token.string):
                spans.append((offset(*token.start), offset(*token.end), VALUE_MARK))
        if kind not in (tokenize.NL, tokenize.NEWLINE, tokenize.INDENT, tokenize.DEDENT, tokenize.COMMENT):
            previous = [*previous[-2:], token]
    pieces: list[str] = []
    segments: list[tuple[int, int, int, int, str]] = []
    cursor = 0
    masked_len = 0
    for start, end, mark in sorted(spans):
        pieces.append(code[cursor:start])
        masked_len += start - cursor
        segments.append((masked_len, masked_len + len(mark), start, end, mark))
        pieces.append(mark)
        masked_len += len(mark)
        cursor = end
    pieces.append(code[cursor:])
    return ProcessMask(code, "".join(pieces), segments)


def _column_name(previous: list[tokenize.TokenInfo]) -> bool:
    """Whether the string after ``previous`` is the first argument of ``col(``, so a column's name."""
    if len(previous) < 2:
        return False
    return previous[-1].string == "(" and previous[-2].string == "col"


@dataclass
class DraftInfo:
    """What applying an operation needs to know about the draft besides its state.

    ``person_test_inputs`` are the inputs whose test table holds the person's own rows; ``None`` reads them from the
    state the operations apply to (:func:`person_test_inputs`). ``person_test_settings`` are the controls
    (``section.control``) whose test value the person set; ``None`` reads them from that state
    (:func:`person_test_settings`).
    """

    saved: bool = False
    masked: bool = False
    person_test_inputs: frozenset[int] | None = None
    person_test_settings: frozenset[str] | None = None


@dataclass
class Applied:
    candidate: DesignerState
    warnings: list[str] = field(default_factory=list)


def apply_operations(state: DesignerState, operations: list[Operation], info: DraftInfo) -> Applied:
    """``operations`` applied in order to a deep copy of ``state``; :class:`EditError` names the first that fails."""
    work = state.model_copy(deep=True)
    work.process_code = _rstripped(work.process_code)
    warnings: list[str] = []
    mask = mask_process(work.process_code) if info.masked else None
    test_data: list[tuple[int, SetTestData]] = []
    test_settings: list[tuple[int, SetTestSettings]] = []
    for index, operation in enumerate(operations, 1):
        if isinstance(operation, SetTestData):
            try:
                _check_test_table(operation.data)
            except EditError as exc:
                raise EditError(f"operation {index} ({operation.op}): {exc}") from None
            test_data.append((index, operation))
            continue
        if isinstance(operation, SetTestSettings):
            test_settings.append((index, operation))
            continue
        try:
            _APPLY[type(operation)](work, operation, info, warnings, mask)
        except AmbiguousEdit as exc:
            raise AmbiguousEdit(f"operation {index} ({operation.op}): {exc}") from None
        except EditError as exc:
            raise EditError(f"operation {index} ({operation.op}): {exc}") from None
        if isinstance(operation, EditProcessBody) and mask is not None:
            mask = mask_process(work.process_code)
    work.process_code = with_derived_signature(work.process_code, work.number_of_outputs)
    own = info.person_test_inputs if info.person_test_inputs is not None else person_test_inputs(state)
    _write_test_data(work, test_data, own, warnings)
    own_settings = info.person_test_settings if info.person_test_settings is not None else person_test_settings(state)
    _write_test_settings(work, test_settings, own_settings, warnings)
    if info.saved and work.node_name != state.node_name:
        warnings.append(
            "The node's name changes its key, so flows that use the saved node will not find it. "
            "To keep the saved node as it is, duplicate it (Browse, Duplicate) and change the copy."
        )
    _note_port_changes(state, work, info, warnings)
    try:
        candidate = DesignerState.model_validate(work.model_dump())
    except ValidationError as exc:
        raise EditError(_validation_text(exc)) from None
    return Applied(candidate, warnings)


def _rstripped(code: str) -> str:
    return "\n".join(line.rstrip() for line in code.split("\n"))


def _note_port_changes(before: DesignerState, after: DesignerState, info: DraftInfo, warnings: list[str]) -> None:
    if not info.saved:
        return
    if before.number_of_inputs != after.number_of_inputs or before.output_names != after.output_names:
        warnings.append("The node's inputs or outputs change, so steps that use the saved node may lose connections.")
    removed = _setting_keys(before) - _setting_keys(after)
    if removed:
        names = ", ".join(sorted(removed)[:4])
        warnings.append(
            f"Saved flows keep settings under {names}, which this change removes. "
            "To keep the saved node as it is, duplicate it (Browse, Duplicate) and change the copy."
        )


def _setting_keys(state: DesignerState) -> set[str]:
    return {f"{section.name}.{comp.name}" for section in state.sections for comp in section.components}


def _section(state: DesignerState, name: str) -> SectionState:
    for section in state.sections:
        if section.name == name:
            return section
    names = ", ".join(s.name for s in state.sections) or "none"
    raise EditError(f"there is no section {name!r} (sections: {names})")


def _control_index(section: SectionState, name: str) -> int:
    for index, comp in enumerate(section.components):
        if comp.name == name:
            return index
    names = ", ".join(c.name for c in section.components) or "none"
    raise EditError(f"section {section.name!r} has no control {name!r} (controls: {names})")


def _position(names: list[str], after: str | None, first: bool, what: str) -> int:
    if first:
        return 0
    if after is None:
        return len(names)
    if after not in names:
        raise EditError(f"there is no {what} {after!r} to place it after")
    return names.index(after) + 1


def _set_metadata(state: DesignerState, op: SetMetadata, *_: Any) -> None:
    for key in op.model_fields_set - {"op"}:
        value = getattr(op, key)
        if value is None:
            raise EditError(f"{key} cannot be empty")
        if key == "node_name":
            if not value.strip():
                raise EditError("node_name cannot be empty")
            state.node_name = value.strip()
            state.class_name = _pascal(value) or "MyCustomNode"
            state.settings_class_name = f"{state.class_name}Settings"
        else:
            setattr(state, key, value)


def _pascal(name: str) -> str:
    """The class name the designer gives a node name (``toPascalCase`` in the frontend's mappers)."""
    text = "".join(word[:1].upper() + word[1:].lower() for word in re.split(r"[\s_-]+", name) if word)
    if text.isidentifier():
        return text
    text = re.sub(r"\W", "", text)
    return f"Node{text}" if text[:1].isdigit() else text


def _add_section(state: DesignerState, op: AddSection, *_: Any) -> None:
    existing = next((s for s in state.sections if s.name == op.section), None)
    if existing is not None:
        _update_existing_section(state, existing, op)
        return
    section = _validated_section(
        {
            "name": op.section,
            "title": op.title,
            "description": op.description,
            "hidden": op.hidden,
            "layout": op.layout,
            "visible_when": op.visible_when.model_dump() if op.visible_when else None,
            "components": [],
        }
    )
    index = _position([s.name for s in state.sections], op.after, op.first, "section")
    state.sections.insert(index, section)


def _update_existing_section(state: DesignerState, section: SectionState, op: AddSection) -> None:
    """``add_section`` naming a group that exists: the fields it gives, as ``set_section``; controls and order stay.

    A new draft already holds an empty ``settings`` group, so a model that adds it again means that group.
    """
    given = op.model_fields_set - {"op", "section", "after", "first"}
    data = section.model_dump()
    for key in given:
        value = getattr(op, key)
        if value is not None:
            data[key] = value.model_dump() if isinstance(value, VisibleWhenState) else value
    if data == section.model_dump():
        return
    state.sections[state.sections.index(section)] = _validated_section(data)


def _validated_section(data: dict[str, Any]) -> SectionState:
    try:
        return SectionState.model_validate(data)
    except ValidationError as exc:
        raise EditError(_validation_text(exc)) from None


def _set_section(state: DesignerState, op: SetSection, *_: Any) -> None:
    section = _section(state, op.section)
    given = op.model_fields_set - {"op", "section", "clear_visible_when"}
    data = section.model_dump()
    for key in given:
        value = getattr(op, key)
        data[key] = value.model_dump() if isinstance(value, VisibleWhenState) else value
    if op.clear_visible_when:
        data["visible_when"] = None
    if "name" in given and op.name != section.name:
        if op.name is None or any(s.name == op.name for s in state.sections):
            raise EditError(f"a section named {op.name!r} exists already")
        _retarget_visible_when(state, f"{section.name}.", f"{op.name}.", prefix=True)
    updated = _validated_section(data)
    state.sections[state.sections.index(section)] = updated


def _remove_section(state: DesignerState, op: RemoveSection, *_: Any) -> None:
    section = _section(state, op.section)
    state.sections.remove(section)


def _add_control(state: DesignerState, op: AddControl, *_: Any) -> None:
    section = _section(state, op.section)
    control = _validated_control(op.control)
    if any(c.name == control.name for c in section.components):
        raise EditError(f"section {section.name!r} has a control named {control.name!r} already")
    index = _position([c.name for c in section.components], op.after, op.first, "control")
    section.components.insert(index, control)


def _validated_control(data: dict[str, Any]) -> ComponentState:
    if not isinstance(data, dict) or "component_type" not in data or "name" not in data:
        raise EditError("a control needs component_type and name")
    try:
        return _COMPONENT.validate_python(data)
    except ValidationError as exc:
        raise EditError(_validation_text(exc)) from None


def _set_control(state: DesignerState, op: SetControl, *_: Any) -> None:
    section = _section(state, op.section)
    index = _control_index(section, op.name)
    current = section.components[index]
    data = current.model_dump()
    unknown = [key for key in op.changes if key not in data]
    if unknown:
        raise EditError(f"{current.component_type} has no property {unknown[0]!r}")
    if "component_type" in op.changes and op.changes["component_type"] != current.component_type:
        if {current.component_type, op.changes["component_type"]} != {"SingleSelect", "MultiSelect"}:
            raise EditError("a control's type cannot change; remove it and add one of the new type")
    data.update(op.changes)
    updated = _validated_control(data)
    if updated.name != current.name:
        if any(c.name == updated.name for c in section.components):
            raise EditError(f"section {section.name!r} has a control named {updated.name!r} already")
        _retarget_visible_when(state, f"{section.name}.{current.name}", f"{section.name}.{updated.name}")
    section.components[index] = updated


def _remove_control(state: DesignerState, op: RemoveControl, *_: Any) -> None:
    section = _section(state, op.section)
    del section.components[_control_index(section, op.name)]


def _move_control(state: DesignerState, op: MoveControl, *_: Any) -> None:
    source = _section(state, op.section)
    control = source.components.pop(_control_index(source, op.name))
    target = _section(state, op.to_section) if op.to_section else source
    if target is not source and any(c.name == control.name for c in target.components):
        raise EditError(f"section {target.name!r} has a control named {control.name!r} already")
    index = _position([c.name for c in target.components], op.after, op.first, "control")
    target.components.insert(index, control)
    if target is not source:
        _retarget_visible_when(state, f"{source.name}.{control.name}", f"{target.name}.{control.name}")


def _retarget_visible_when(state: DesignerState, old: str, new: str, *, prefix: bool = False) -> None:
    for section in state.sections:
        rule = section.visible_when
        if rule is None:
            continue
        if prefix and rule.field.startswith(old):
            section.visible_when = VisibleWhenState(field=new + rule.field[len(old) :], equals=rule.equals)
        elif not prefix and rule.field == old:
            section.visible_when = VisibleWhenState(field=new, equals=rule.equals)


def _set_ports(state: DesignerState, op: SetPorts, *_: Any) -> None:
    if op.number_of_inputs is not None:
        state.number_of_inputs = op.number_of_inputs
        state.input_labels = state.input_labels[: op.number_of_inputs]
    if op.number_of_outputs is not None:
        state.number_of_outputs = op.number_of_outputs
        names = list(state.output_names[: op.number_of_outputs])
        while len(names) < op.number_of_outputs:
            names.append(f"output_{len(names)}")
        state.output_names = names
    if op.output_names is not None:
        state.output_names = list(op.output_names)
        if op.number_of_outputs is None:
            state.number_of_outputs = len(op.output_names)
    if op.input_labels is not None:
        state.input_labels = list(op.input_labels)


def _edit_process(state: DesignerState, op: EditProcessBody, info: DraftInfo, _w: list[str], mask: ProcessMask | None):
    if op.code is not None:
        if op.old is not None or op.new is not None:
            raise EditError("give either code, or old and new")
        if not is_scaffold(state.process_code):
            raise EditError("process holds code already; change it with old and new fragments")
        state.process_code = _whole_process(op.code)
        return
    if op.old is None or op.new is None:
        raise EditError("give old and new fragments, or code for a whole new process")
    old = _rstripped(op.old)
    new = _rstripped(op.new)
    if not old.strip():
        raise EditError("old must hold the exact text to replace")
    if holds_mark(new) and mask is None:
        raise EditError("new holds a placeholder; write the real code")
    shown = mask.masked if mask is not None else state.process_code
    count = shown.count(old)
    if count == 0:
        raise EditError("old does not occur in process; copy it exactly from the draft, indentation included")
    if count > 1:
        raise AmbiguousEdit("old occurs more than once in process; include more of the lines around it")
    start = shown.index(old)
    if mask is None:
        state.process_code = shown[:start] + new + shown[start + len(old) :]
        return
    o_start, o_end = mask.to_original(start), mask.to_original(start + len(old))
    restored = _restore_marks(new, mask.hidden_between(start, start + len(old)))
    state.process_code = mask.original[:o_start] + restored + mask.original[o_end:]


def _restore_marks(new: str, hidden: list[tuple[str, str]]) -> str:
    """``new`` with each mark it holds replaced by the hidden literal of the same kind it stands for, in order."""
    remaining = list(hidden)

    def take(match: re.Match[str]) -> str:
        mark = match.group(0)
        for index, (kind, original) in enumerate(remaining):
            if kind == mark:
                del remaining[index]
                return original
        raise EditError("new uses a hidden value that old does not hold; keep hidden values where they are")

    return re.sub(re.escape(COMMENT_MARK) + "|" + re.escape(VALUE_MARK), take, new)


def _whole_process(code: str) -> str:
    text = textwrap.dedent(_rstripped(code)).strip("\n")
    try:
        tree = ast.parse(text)
    except SyntaxError as exc:
        raise EditError(f"process does not parse (line {exc.lineno}: {exc.msg})") from None
    functions = [n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == "process"]
    if len(tree.body) != 1 or len(functions) != 1:
        raise EditError("code must be one function, def process(self, *inputs: pl.LazyFrame)")
    func = functions[0]
    params = [a.arg for a in func.args.args]
    if params != ["self"] or func.args.vararg is None or func.args.vararg.arg != "inputs":
        raise EditError("process takes (self, *inputs: pl.LazyFrame); read the first input as inputs[0]")
    return text


def is_scaffold(code: str) -> bool:
    """Whether ``process`` is still the empty scaffold: nothing, the default body, or the multi-output template."""
    lines = code.split("\n")
    body = [
        line.strip()
        for line in lines
        if line.strip() and not line.strip().startswith("#") and not line.strip().startswith("def process")
    ]
    if not body:
        return True
    if body in (["lf = inputs[0]", "return lf"], ["return inputs[0]"]):
        return True
    return body[0] == "return {" and body[-1] == "}" and all(line.endswith("...,") for line in body[1:-1])


def derived_signature(number_of_outputs: int) -> str:
    """The ``def`` line the designer keeps over ``process`` (``derivedSignature`` in the node designer store)."""
    returns = MULTI_RETURN if number_of_outputs > 1 else SINGLE_RETURN
    return f"def process(self, *inputs: pl.LazyFrame) -> {returns}:"


def with_derived_signature(code: str, number_of_outputs: int) -> str:
    """``code`` under the designer's ``def`` line, as the designer store keeps it; ``code`` as it is otherwise."""
    lines = code.split("\n")
    index = next((i for i, line in enumerate(lines) if line.lstrip().startswith("def process")), None)
    if index is None:
        return code
    end = index
    while end < len(lines) and not lines[end].rstrip().endswith(":"):
        end += 1
    if end >= len(lines):
        return code
    header = " ".join(line.strip() for line in lines[index : end + 1])
    if not re.match(r"def process\(\s*self\s*,\s*\*inputs\b", header):
        return code
    return "\n".join([*lines[:index], derived_signature(number_of_outputs), *lines[end + 1 :]])


_APPLY = {
    SetMetadata: _set_metadata,
    AddSection: _add_section,
    SetSection: _set_section,
    RemoveSection: _remove_section,
    AddControl: _add_control,
    SetControl: _set_control,
    RemoveControl: _remove_control,
    MoveControl: _move_control,
    SetPorts: _set_ports,
    EditProcessBody: _edit_process,
    AddImport: lambda state, op, *_: _add_import(state, op),
    SetEnvironment: lambda state, op, *_: _set_environment(state, op),
}


def _add_import(state: DesignerState, op: AddImport) -> None:
    statement = op.statement.strip()
    try:
        tree = ast.parse(statement)
    except SyntaxError:
        raise EditError(f"{statement!r} is not an import statement") from None
    if len(tree.body) != 1 or not isinstance(tree.body[0], ast.Import | ast.ImportFrom):
        raise EditError(f"{statement!r} is not one import statement")
    if statement in ("import polars as pl", "from flowfile import node_designer as nd"):
        return
    if statement not in state.extra_imports:
        state.extra_imports.append(statement)


_PYPI_NAMES = {
    "sklearn": "scikit-learn",
    "cv2": "opencv-python",
    "pil": "pillow",
    "yaml": "pyyaml",
    "bs4": "beautifulsoup4",
}


def _set_environment(state: DesignerState, op: SetEnvironment) -> None:
    """Where the node runs and the packages its kernel needs; ``default_kernel_id`` is the person's and stays."""
    if op.kind is None and op.dependencies is None:
        raise EditError('give kind ("local" or "kernel"), dependencies, or both')
    kind = state.environment.kind
    if op.kind is not None:
        kind = op.kind.strip().lower()
        if kind not in ("local", "kernel"):
            raise EditError(f'kind is "local" or "kernel", not {op.kind!r}')
    if op.dependencies is not None:
        dependencies = _dependencies(op.dependencies)
    elif op.kind is not None and kind == "local":
        dependencies = []
    else:
        dependencies = list(state.environment.dependencies)
    if dependencies and kind != "kernel":
        if op.kind is not None:
            raise EditError('a node that runs locally takes no packages; give kind "kernel" to name dependencies')
        raise EditError('packages need the node to run in a kernel; give kind "kernel" as well')
    if kind == "kernel" and _has_secret(state):
        raise EditError(
            "a node with a SecretSelector control cannot run in a kernel, where secrets are not available; "
            "keep it local"
        )
    state.environment = EnvironmentState(
        kind=kind, dependencies=dependencies, default_kernel_id=state.environment.default_kernel_id
    )


def _dependencies(raw: list[str]) -> list[str]:
    """Plain PyPI specs, stripped, a repeat of the same spec dropped; :class:`EditError` for anything else."""
    specs: list[str] = []
    names: dict[str, str] = {}
    for item in raw:
        spec = item.strip()
        if not spec:
            continue
        spec = _PYPI_NAMES.get(spec.lower(), spec)
        if not _valid_dependency_spec(spec):
            raise EditError(
                f"{spec!r} is not a plain PyPI package name with an optional version, such as scikit-learn "
                "or numpy>=1.26 (no URL, path, git+ or pip option)"
            )
        name = canonicalize_name(re.split(r"[\[<>=!~;@\s]", spec, maxsplit=1)[0])
        if name in names:
            if names[name].lower() == spec.lower():
                continue
            raise EditError(f"{name} is named twice ({names[name]!r} and {spec!r}); name each package once")
        names[name] = spec
        specs.append(spec)
    if len(specs) > MAX_DEPENDENCIES:
        raise EditError(f"a node names at most {MAX_DEPENDENCIES} packages")
    return specs


def _has_secret(state: DesignerState) -> bool:
    return any(isinstance(c, SecretSelectorState) for s in state.sections for c in s.components)


_LOCAL_MODULES = frozenset({"polars", "flowfile"})


def _third_party(module: str) -> bool:
    top = module.split(".", 1)[0]
    return bool(top) and top not in sys.stdlib_module_names and top not in _LOCAL_MODULES


def _imports_of(tree: ast.AST) -> list[tuple[str, str]]:
    """``(module, statement)`` for each absolute import under ``tree``; a relative import is left out."""
    found: list[tuple[str, str]] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            found.extend((alias.name, ast.unparse(node)) for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and not node.level and node.module:
            found.append((node.module, ast.unparse(node)))
    return found


def _module_imports(statements: list[str]) -> list[tuple[str, str]]:
    found: list[tuple[str, str]] = []
    for statement in statements:
        try:
            found.extend(_imports_of(ast.parse(statement)))
        except (SyntaxError, ValueError, RecursionError):
            continue
    return found


def _process_imports(code: str) -> list[tuple[str, str]]:
    try:
        return _imports_of(ast.parse(code))
    except (SyntaxError, ValueError, RecursionError):
        return []


def _runs_locally_text(statement: str) -> str:
    return (
        f"The node runs locally, where only Polars and the standard library are there: `{statement}` cannot be "
        "imported. Set the node to run in a kernel with set_environment and its packages, and import the package "
        "inside process; or do it with Polars."
    )


def new_import_problems(base: DesignerState, candidate: DesignerState) -> list[str]:
    """Imports new to ``candidate`` (not in ``base``, the person's draft) that the node could not load where it runs.

    A third-party module (neither the standard library, Polars nor flowfile) imported at the top of the file is
    always refused: core loads the module where the package is not there. Inside ``process`` it is refused for a
    node that runs locally, and for a kernel node that names no package. The person's own imports are never judged.
    """
    problems: list[str] = []
    kernel = candidate.environment.kind == "kernel"
    known = set(_module_imports(base.extra_imports))
    for module, statement in _module_imports(candidate.extra_imports):
        if (module, statement) in known or not _third_party(module):
            continue
        text = (
            f"Import `{module}` inside process, not at the top of the file: a package imported at the top breaks "
            "loading the node."
            if kernel
            else _runs_locally_text(statement)
        )
        if text not in problems:
            problems.append(text)
    known_inside = set(_process_imports(base.process_code))
    for module, statement in _process_imports(candidate.process_code):
        if (module, statement) in known_inside or not _third_party(module):
            continue
        if not kernel:
            text = _runs_locally_text(statement)
        elif not candidate.environment.dependencies:
            text = f"Name the package `{module.split('.', 1)[0]}` needs in set_environment's dependencies."
        else:
            continue
        if text not in problems:
            problems.append(text)
    return problems


def person_test_inputs(state: DesignerState, replaceable: Any = ()) -> frozenset[int]:
    """The inputs whose test table holds rows and is not named in ``replaceable``: the person's own, kept as is."""
    named = set(replaceable)
    tables = state.example_inputs or []
    return frozenset(i for i, table in enumerate(tables) if _has_rows(table) and i not in named)


def _has_rows(table: ExampleInput | None) -> bool:
    return table is not None and any(len(values) > 0 for values in table.data.values())


def _check_test_table(data: dict[str, list[Any]]) -> None:
    """A made-up test table within the bounds, or :class:`EditError` saying what is out of them."""
    if not data:
        raise EditError("data needs at least one column")
    if len(data) > MAX_TEST_COLUMNS:
        raise EditError(f"test data holds at most {MAX_TEST_COLUMNS} columns")
    lengths = {len(values) for values in data.values()}
    if len(lengths) != 1:
        raise EditError("every column of the test data needs the same number of values")
    rows = lengths.pop()
    if rows < 1:
        raise EditError("test data needs at least one row")
    if rows > MAX_TEST_ROWS:
        raise EditError(f"test data holds at most {MAX_TEST_ROWS} rows")
    for name, values in data.items():
        if not name.strip():
            raise EditError("a test data column needs a name")
        if holds_mark(name):
            raise EditError("a test data column name holds a placeholder; write a real name")
        kinds = {_cell_kind(name, value) for value in values} - {"null"}
        if len(kinds) > 1:
            raise EditError(f"column {name!r} mixes {' and '.join(sorted(kinds))}; give each column one kind of value")


def _cell_kind(column: str, value: Any) -> str:
    if value is None:
        return "null"
    if isinstance(value, bool):
        return "true/false"
    if isinstance(value, int):
        return "numbers"
    if isinstance(value, float):
        if not math.isfinite(value):
            raise EditError(f"column {column!r} holds a number that is not finite")
        return "numbers"
    if isinstance(value, str):
        if len(value) > MAX_TEST_TEXT:
            raise EditError(f"a text value in column {column!r} is longer than {MAX_TEST_TEXT} characters")
        if holds_mark(value):
            raise EditError(f"column {column!r} holds a placeholder such as <value>; invent a real value")
        return "text"
    raise EditError(f"column {column!r} holds a list or object; use text, numbers, true/false or null")


def _write_test_data(
    state: DesignerState, operations: list[tuple[int, SetTestData]], own: frozenset[int], warnings: list[str]
) -> None:
    """Each table at its input, once the reply's other operations settled the input count; the person's own kept."""
    for index, op in operations:
        inputs = state.number_of_inputs
        if op.input >= inputs:
            where = "no inputs" if inputs == 0 else f"{inputs} input(s), numbered from 0"
            raise EditError(f"operation {index} ({op.op}): input {op.input} does not exist; the node has {where}")
        if op.input in own:
            warning = f"Kept the test data of input {op.input + 1} as it is."
            if warning not in warnings:
                warnings.append(warning)
            continue
        tables = list(state.example_inputs or [])
        while len(tables) < inputs:
            tables.append(ExampleInput(data={}))
        tables[op.input] = ExampleInput(data={name: list(values) for name, values in op.data.items()})
        state.example_inputs = tables


def person_test_settings(state: DesignerState, replaceable: Any = None) -> frozenset[str]:
    """The controls (``section.control``) whose test value the person set, so a proposal keeps it.

    With ``replaceable`` (what the browser says still holds its default test value) every other control of ``state``;
    without it, the controls ``example_settings`` holds a value for that differs from the control's default.
    """
    keys = {f"{s.name}.{c.name}": c for s in state.sections for c in s.components}
    if replaceable is not None:
        named = set(replaceable)
        return frozenset(key for key in keys if key not in named)
    stored = state.example_settings or {}
    return frozenset(
        key
        for key, comp in keys.items()
        if (value := stored.get(key.split(".", 1)[0], {}).get(comp.name)) is not None
        and value != _default_test_value(comp)
    )


def _default_test_value(comp: ComponentState) -> Any:
    """The test value a control starts with in the designer (``defaultPreviewValue`` in the node designer store)."""
    if isinstance(comp, TextInputState | FilePickerState):
        return comp.default or ""
    if isinstance(comp, ColumnSelectorState):
        return [] if comp.multiple else None
    if isinstance(comp, ColumnActionInputState):
        return {"rows": [], "group_by_columns": [], "order_by_column": None}
    if isinstance(comp, SelectState) and comp.component_type == "MultiSelect":
        return comp.default if comp.default is not None else []
    if isinstance(comp, SecretSelectorState):
        return None
    return comp.default


def _write_test_settings(
    state: DesignerState, operations: list[tuple[int, SetTestSettings]], own: frozenset[str], warnings: list[str]
) -> None:
    """The test values at their controls, once the reply's controls and test data settled; the person's own kept.

    Every problem of every ``set_test_settings`` is named in one :class:`EditError`, so one repair round can fix all.
    """
    problems: list[str] = []
    written: dict[str, dict[str, Any]] = {}
    for index, op in operations:
        where = f"operation {index} ({op.op})"
        for section_name, controls in op.values.items():
            section = next((s for s in state.sections if s.name == section_name), None)
            if section is None:
                names = ", ".join(s.name for s in state.sections) or "none"
                problems.append(f"{where}: there is no section {section_name!r} (sections: {names})")
                continue
            for name, value in controls.items():
                key = f"{section_name}.{name}"
                comp = next((c for c in section.components if c.name == name), None)
                if comp is None:
                    problems.append(f"{where}: section {section_name!r} has no control {name!r}")
                    continue
                if key in own:
                    warning = f"Kept the test setting {key} as you set it."
                    if warning not in warnings:
                        warnings.append(warning)
                    continue
                problem = _test_value_problem(state, comp, value)
                if problem:
                    problems.append(f"{where}: {key} {problem}")
                    continue
                written.setdefault(section_name, {})[name] = value
    if problems:
        raise EditError("; ".join(problems))
    if not written:
        return
    if state.example_inputs is None:
        if state.number_of_inputs:
            raise EditError(
                "test settings go with test data; give the node's input a table with set_test_data in the same reply"
            )
        state.example_inputs = []
    settings = {section: dict(values) for section, values in (state.example_settings or {}).items()}
    for section_name, values in written.items():
        settings.setdefault(section_name, {}).update(values)
    state.example_settings = settings


def _test_columns(state: DesignerState) -> list[str] | None:
    """The columns of input 0's test table, which the designer's column pickers offer; ``None`` when it has none."""
    tables = state.example_inputs or []
    if state.number_of_inputs < 1 or not tables or not _has_rows(tables[0]):
        return None
    return list(tables[0].data)


def _test_value_problem(state: DesignerState, comp: ComponentState, value: Any) -> str | None:
    """Why ``value`` cannot be ``comp``'s test value, as the end of a sentence naming it; ``None`` if it can."""
    if _holds_any_mark(value):
        return "holds a placeholder such as <value>; write a real value"
    if isinstance(comp, SecretSelectorState | FilePickerState | ColumnActionInputState):
        return f"is a {comp.component_type}, whose test value the person sets; leave it out"
    if isinstance(comp, ToggleSwitchState):
        return None if isinstance(value, bool) else "is a toggle; give true or false"
    if isinstance(comp, NumericInputState | SliderInputState):
        if isinstance(value, bool) or not isinstance(value, int | float) or not math.isfinite(value):
            return "takes a number"
        if comp.min_value is not None and value < comp.min_value:
            return f"takes a number of at least {comp.min_value:g}"
        if comp.max_value is not None and value > comp.max_value:
            return f"takes a number of at most {comp.max_value:g}"
        return None
    if isinstance(comp, TextInputState):
        if not isinstance(value, str):
            return "takes text"
        return f"takes text of at most {MAX_TEST_TEXT} characters" if len(value) > MAX_TEST_TEXT else None
    if isinstance(comp, SelectState):
        if comp.options_source == "available_artifacts":
            return "lists artifacts, whose test value the person sets; leave it out"
        many = comp.component_type == "MultiSelect"
        if comp.options_source == "static":
            options = [o.value for o in comp.options]
            return _picked_problem(value, options, many, f"option value ({', '.join(options) or 'none'})")
        return _column_problem(state, value, many)
    if isinstance(comp, ColumnSelectorState):
        return _column_problem(state, value, comp.multiple)
    return "cannot be set for a test"


def _column_problem(state: DesignerState, value: Any, many: bool) -> str | None:
    columns = _test_columns(state)
    if columns is None:
        return "picks a column, but input 0 has no test data to pick from; give it a table with set_test_data"
    return _picked_problem(value, columns, many, "column of input 0's test data")


def _picked_problem(value: Any, allowed: list[str], many: bool, what: str) -> str | None:
    """Why ``value`` names no ``what`` of ``allowed`` (a list of them when ``many``); the column names stay unlisted."""
    if many and (not isinstance(value, list) or not value):
        return f"takes a list of names, each one {what}"
    for item in value if many else [value]:
        if not isinstance(item, str):
            return f"takes {'a list of names, each' if many else 'the name of'} one {what}"
        if item not in allowed:
            return f"names {item!r}, which is no {what}"
    return None


_SETTINGS_REF = re.compile(r"self\.settings_schema\.([A-Za-z_]\w*)\.([A-Za-z_]\w*)")
_SETTINGS_ALIAS = re.compile(r"^\s*([A-Za-z_]\w*)\s*=\s*self\.settings_schema\s*$", re.MULTILINE)
_INPUT_INDEX = re.compile(r"\binputs\[(\d+)\]")


def check_design(state: DesignerState) -> list[str]:
    """Every problem in ``state`` that is known without running it, one sentence each; empty when none."""
    problems: list[str] = []
    seen_sections: set[str] = set()
    toggles = {f"{s.name}.{c.name}" for s in state.sections for c in s.components if isinstance(c, ToggleSwitchState)}
    for section in state.sections:
        if section.name in seen_sections:
            problems.append(f"Two sections are named {section.name!r}.")
        seen_sections.add(section.name)
        names = [c.name for c in section.components]
        for name in sorted({n for n in names if names.count(n) > 1}):
            problems.append(f"Section {section.name!r} has two controls named {name!r}.")
        if section.visible_when is not None:
            target = section.visible_when.field
            if target not in toggles:
                problems.append(f"Section {section.name!r} is shown by {target!r}, which is no toggle of this node.")
            elif target.split(".", 1)[0] == section.name:
                problems.append(f"Section {section.name!r} cannot be shown by a toggle inside itself.")
        for comp in section.components:
            problems.extend(_control_problems(section.name, comp))
    problems.extend(_port_problems(state))
    problems.extend(_process_problems(state))
    if _holds_any_mark(state.model_dump(exclude={"example_inputs", "example_settings"})):
        problems.append("A placeholder such as <value> is left in the node; write the real text or keep it unchanged.")
    return problems


def _control_problems(section: str, comp: ComponentState) -> list[str]:
    if not isinstance(comp, SelectState) or comp.options_source != "static":
        return []
    problems: list[str] = []
    values = [opt.value for opt in comp.options]
    where = f"{section}.{comp.name}"
    if len(set(values)) != len(values):
        problems.append(f"{where} lists an option twice.")
    if comp.default is None:
        return problems
    chosen = comp.default if isinstance(comp.default, list) else [comp.default]
    if comp.component_type == "SingleSelect" and isinstance(comp.default, list):
        problems.append(f"{where} is a single select, so its default is one value.")
    missing = [str(v) for v in chosen if v not in values]
    if missing:
        problems.append(f"{where} defaults to {missing[0]!r}, which is not one of its options.")
    return problems


def _port_problems(state: DesignerState) -> list[str]:
    problems: list[str] = []
    if len(state.output_names) != state.number_of_outputs:
        problems.append("The node needs one output name per output.")
    if any(not str(name).strip() for name in state.output_names):
        problems.append("An output name is empty.")
    if len(set(state.output_names)) != len(state.output_names):
        problems.append("Two outputs have the same name.")
    if len(state.input_labels) > state.number_of_inputs:
        problems.append("There are more input labels than inputs.")
    return problems


def _process_problems(state: DesignerState) -> list[str]:
    code = state.process_code
    try:
        tree = ast.parse(code)
    except SyntaxError as exc:
        return [f"process does not parse (line {exc.lineno}: {exc.msg})."]
    problems: list[str] = []
    controls = {(s.name, c.name) for s in state.sections for c in s.components}
    references = set(_SETTINGS_REF.findall(code))
    for alias in set(_SETTINGS_ALIAS.findall(code)):
        references |= set(re.findall(rf"\b{re.escape(alias)}\.([A-Za-z_]\w*)\.([A-Za-z_]\w*)", code))
    for section, control in sorted(references):
        if (section, control) not in controls:
            problems.append(
                f"process reads self.settings_schema.{section}.{control}, which is no control of this node."
            )
    for index in sorted({int(i) for i in _INPUT_INDEX.findall(code)}):
        if index >= state.number_of_inputs:
            problems.append(f"process reads inputs[{index}], but the node has {state.number_of_inputs} input(s).")
    for ret in (n for n in ast.walk(tree) if isinstance(n, ast.Return) and n.value is not None):
        if isinstance(ret.value, ast.Dict):
            keys = [k.value for k in ret.value.keys if isinstance(k, ast.Constant)]
            if state.number_of_outputs == 1:
                problems.append("process returns a dict, but the node has one output; return the frame itself.")
            elif len(keys) == len(ret.value.keys) and set(keys) != set(state.output_names):
                problems.append(f"process returns outputs {sorted(map(str, keys))}, not {state.output_names}.")
            elif any(isinstance(v, ast.Constant) and v.value is Ellipsis for v in ret.value.values):
                problems.append("process still returns ... for an output; return the frame for each output.")
    return problems


def _holds_any_mark(value: Any) -> bool:
    if isinstance(value, str):
        return holds_mark(value)
    if isinstance(value, dict):
        return any(_holds_any_mark(v) for v in value.values())
    if isinstance(value, list):
        return any(_holds_any_mark(v) for v in value)
    return False


@dataclass
class Rendered:
    """A candidate rendered and read back: its source, the scanner's capabilities new to it, and what was refused."""

    source: str
    problems: list[str]
    capabilities: list[dict[str, Any]]


def render_checked(candidate: DesignerState, base: DesignerState) -> Rendered:
    """``candidate`` rendered to canonical Python, read back and scanned.

    A problem is a source that does not render, does not read back in the designer, reads back changed, or that the
    scanner denies. A capability the scanner flags in the candidate and not in the base comes back with its line.
    """
    try:
        source = generate_source(candidate)
    except CodegenError as exc:
        return Rendered("", [f"The node cannot be rendered: {exc}."], [])
    problems: list[str] = []
    parsed = parse_source(source)
    if parsed.mode != "designer" or parsed.designer_state is None:
        issues = "; ".join(issue.message for issue in parsed.issues[:3]) or "it reads back as code only"
        problems.append(f"The node would not open in the designer again ({issues}).")
    elif generate_source(parsed.designer_state) != source:
        problems.append("The node would not reopen exactly as proposed.")
    report = scan_source(source)
    for finding in report.findings:
        if finding.severity == "deny":
            problems.append(f"Line {finding.lineno}: {finding.message} This is not allowed in a custom node.")
    base_caps = set(_base_capabilities(base))
    capabilities = [
        {"capability": f.capability, "message": f.message, "line": f.lineno}
        for f in report.findings
        if f.severity == "flag" and f.capability and f.capability not in base_caps
    ]
    return Rendered(source, problems, capabilities)


def _base_capabilities(base: DesignerState) -> list[str]:
    try:
        return scan_source(generate_source(base)).capabilities
    except CodegenError:
        return []


class FormChange(BaseModel):
    kind: Literal["added", "removed", "changed"]
    target: Literal["node", "ports", "section", "control", "imports"]
    section: str | None = None
    control: str | None = None
    label: str
    details: list[str] = []


class CodeLine(BaseModel):
    kind: Literal["@", " ", "+", "-"]
    text: str


class Review(BaseModel):
    form: list[FormChange] = []
    code: list[CodeLine] = []
    process_lines: list[int] = []
    controls: list[dict[str, str]] = []


_NODE_FIELDS = (
    ("node_name", "Name"),
    ("title", "Title"),
    ("intro", "Description"),
    ("node_category", "Category"),
    ("tags", "Tags"),
)
_PORT_FIELDS = (
    ("number_of_inputs", "Inputs"),
    ("number_of_outputs", "Outputs"),
    ("output_names", "Output names"),
    ("input_labels", "Input labels"),
)


def review(base: DesignerState, candidate: DesignerState, base_source: str, source: str) -> Review:
    """What ``candidate`` changes against ``base``: form rows, the source's diff and the changed lines of process."""
    form: list[FormChange] = []
    for fields, target, label in ((_NODE_FIELDS, "node", "Node"), (_PORT_FIELDS, "ports", "Inputs and outputs")):
        details = [
            f"{name}: {_shown(getattr(base, key))} → {_shown(getattr(candidate, key))}"
            for key, name in fields
            if getattr(base, key) != getattr(candidate, key)
        ]
        if details:
            form.append(FormChange(kind="changed", target=target, label=label, details=details))
    environment = _environment_change(base.environment, candidate.environment)
    if environment:
        form.append(FormChange(kind="changed", target="node", label="Where it runs", details=environment))
    if base.extra_imports != candidate.extra_imports:
        added = [i for i in candidate.extra_imports if i not in base.extra_imports]
        form.append(FormChange(kind="changed", target="imports", label="Imports", details=added))
    form.extend(_section_changes(base, candidate))
    form.extend(_test_data_changes(base, candidate))
    form.extend(_test_settings_changes(base, candidate))
    controls = [
        {"section": change.section or "", "control": change.control or ""}
        for change in form
        if change.target == "control" and change.kind != "removed"
    ]
    return Review(
        form=form,
        code=_code_diff(base_source, source),
        process_lines=_changed_body_lines(base.process_code, candidate.process_code),
        controls=controls,
    )


def _environment_change(before: EnvironmentState, after: EnvironmentState) -> list[str]:
    """Where the node runs and its packages, as they change; ``default_kernel_id`` is the person's and not shown."""
    details = []
    if before.kind != after.kind:
        details.append(f"Runs: {_runs_where(before.kind)} → {_runs_where(after.kind)}")
    if before.dependencies != after.dependencies:
        details.append(f"Packages: {_shown(before.dependencies)} → {_shown(after.dependencies)}")
    return details


def _runs_where(kind: str) -> str:
    return "in a kernel" if kind == "kernel" else "locally"


def _shown(value: Any) -> str:
    if value is None or value == "" or value == []:
        return "none"
    if isinstance(value, list):
        return ", ".join(str(v) for v in value)
    return str(value) if not isinstance(value, str) else f"“{value}”"


def _section_changes(base: DesignerState, candidate: DesignerState) -> list[FormChange]:
    changes: list[FormChange] = []
    before = {s.name: s for s in base.sections}
    after = {s.name: s for s in candidate.sections}
    for name, section in after.items():
        title = section.title or name
        if name not in before:
            changes.append(FormChange(kind="added", target="section", section=name, label=f"Group “{title}”"))
            for comp in section.components:
                changes.append(_control_row("added", name, comp))
            continue
        old = before[name]
        details = [
            f"{key}: {_shown(getattr(old, key))} → {_shown(getattr(section, key))}"
            for key in ("title", "description", "hidden", "layout")
            if getattr(old, key) != getattr(section, key)
        ]
        if old.visible_when != section.visible_when:
            details.append(f"shown when: {_rule(old.visible_when)} → {_rule(section.visible_when)}")
        if details:
            changes.append(
                FormChange(kind="changed", target="section", section=name, label=f"Group “{title}”", details=details)
            )
        old_controls = {c.name: c for c in old.components}
        new_controls = {c.name: c for c in section.components}
        for comp_name, comp in new_controls.items():
            if comp_name not in old_controls:
                changes.append(_control_row("added", name, comp))
            elif comp != old_controls[comp_name]:
                changes.append(_control_row("changed", name, comp, old_controls[comp_name]))
        for comp_name, comp in old_controls.items():
            if comp_name not in new_controls:
                changes.append(_control_row("removed", name, comp))
        if [c.name for c in old.components if c.name in new_controls] != [
            c.name for c in section.components if c.name in old_controls
        ]:
            changes.append(
                FormChange(kind="changed", target="section", section=name, label=f"Group “{title}”", details=["order"])
            )
    for name, section in before.items():
        if name not in after:
            changes.append(
                FormChange(kind="removed", target="section", section=name, label=f"Group “{section.title or name}”")
            )
    return changes


def _test_data_changes(base: DesignerState, candidate: DesignerState) -> list[FormChange]:
    """One row for the test tables the candidate changes: per input its row count and column names, never a value."""
    before = base.example_inputs or []
    after = candidate.example_inputs or []
    details: list[str] = []
    added = True
    for index in range(max(len(before), len(after))):
        old = before[index] if index < len(before) else None
        new = after[index] if index < len(after) else None
        if (old.data if old else {}) == (new.data if new else {}):
            continue
        added = added and not _has_rows(old)
        details.append(f"Input {index + 1}: {_table_line(new)}")
    if not details:
        return []
    return [FormChange(kind="added" if added else "changed", target="node", label="Test data", details=details)]


_MISSING = object()


def _test_settings_changes(base: DesignerState, candidate: DesignerState) -> list[FormChange]:
    """One row for the test values the candidate sets: each control by name, with the value only when it is a column
    or an option the proposal picked; a value typed as text or a number, and the person's own values, never show."""
    before = base.example_settings or {}
    details: list[str] = []
    added = True
    for section, values in (candidate.example_settings or {}).items():
        for name, value in values.items():
            old = before.get(section, {}).get(name, _MISSING)
            if old == value:
                continue
            added = added and old is _MISSING
            comp = _find_control(candidate, section, name)
            picked = isinstance(comp, ColumnSelectorState) or (
                isinstance(comp, SelectState) and comp.options_source != "available_artifacts"
            )
            details.append(f"{section}.{name}: {_shown(value)}" if picked else f"{section}.{name}")
    if not details:
        return []
    return [FormChange(kind="added" if added else "changed", target="node", label="Test settings", details=details)]


def _find_control(state: DesignerState, section: str, name: str) -> ComponentState | None:
    for sec in state.sections:
        if sec.name == section:
            return next((c for c in sec.components if c.name == name), None)
    return None


def _table_line(table: ExampleInput | None) -> str:
    if not _has_rows(table):
        return "no sample rows"
    rows = max(len(values) for values in table.data.values())
    return f"{rows} sample {'row' if rows == 1 else 'rows'} ({', '.join(table.data)})"


def _rule(rule: VisibleWhenState | None) -> str:
    if rule is None:
        return "always"
    return f"{rule.field} is {'on' if rule.equals else 'off'}"


def _control_row(kind: str, section: str, comp: ComponentState, old: ComponentState | None = None) -> FormChange:
    shown = old if old is not None else comp
    label = f"{shown.label or shown.name} ({comp.component_type})"
    details: list[str] = []
    if kind == "added":
        details = [f"{key}: {_shown(value)}" for key, value in _shown_properties(comp).items()]
    elif old is not None:
        before, after = old.model_dump(), comp.model_dump()
        details = [
            f"{key}: {_shown(before.get(key))} → {_shown(value)}"
            for key, value in after.items()
            if before.get(key) != value
        ]
    return FormChange(kind=kind, target="control", section=section, control=comp.name, label=label, details=details)


def _shown_properties(comp: ComponentState) -> dict[str, Any]:
    defaults = type(comp).model_construct().model_dump() if not isinstance(comp, SelectState) else {}
    return {
        key: value
        for key, value in comp.model_dump().items()
        if key not in ("name", "label", "component_type") and value not in (None, [], "") and defaults.get(key) != value
    }


def _code_diff(before: str, after: str) -> list[CodeLine]:
    lines: list[CodeLine] = []
    for line in difflib.unified_diff(before.splitlines(), after.splitlines(), lineterm="", n=2):
        if line.startswith(("---", "+++")):
            continue
        kind = line[:1] if line[:1] in ("@", "+", "-", " ") else " "
        lines.append(CodeLine(kind=kind, text=line[1:] if kind != "@" else line))
    return lines


def _body(code: str) -> list[str]:
    lines = code.split("\n")
    index = next((i for i, line in enumerate(lines) if line.lstrip().startswith("def process")), -1)
    return lines[index + 1 :]


def _changed_body_lines(before: str, after: str) -> list[int]:
    """1-based lines of the candidate's body (below the ``def`` line, as the Code pane shows it) that are new."""
    matcher = difflib.SequenceMatcher(a=_body(before), b=_body(after), autojunk=False)
    changed: list[int] = []
    for tag, _i1, _i2, j1, j2 in matcher.get_opcodes():
        if tag in ("replace", "insert"):
            changed.extend(range(j1 + 1, j2 + 1))
    return changed


def fingerprint(state: DesignerState) -> str:
    """A stable hash of a draft, to tell whether the draft a reply was made for is still the one open.

    The test setup (``example_inputs``, ``example_settings``) is left out: a test run writes it into the draft (Save
    test setup with node), which is no edit of the node, and the browser moves a waiting proposal's test tables and
    values onto the test setup as it is now before it carries the proposal into the next turn.
    """
    node = state.model_dump(mode="json", exclude={"example_inputs", "example_settings"})
    return hashlib.sha256(json.dumps(node, sort_keys=True).encode()).hexdigest()


__all__ = [
    "OPERATIONS_VERSION",
    "OPERATION_NAMES",
    "AmbiguousEdit",
    "Applied",
    "DraftInfo",
    "EditError",
    "Operation",
    "ProcessMask",
    "Rendered",
    "Review",
    "apply_operations",
    "check_design",
    "derived_signature",
    "fingerprint",
    "is_scaffold",
    "mask_process",
    "new_import_problems",
    "person_test_inputs",
    "person_test_settings",
    "read_operations",
    "render_checked",
    "review",
    "with_derived_signature",
]
