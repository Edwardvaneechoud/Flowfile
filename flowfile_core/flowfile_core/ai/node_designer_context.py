"""What the model reads for a Node Designer turn: the designer's rules, worked examples, the draft and the library.

The component reference is generated from :mod:`~flowfile_core.flowfile.node_designer.state`, so it names exactly
the fields the parser and the code generator know. The worked examples are :class:`DesignerState` values rendered by
the code generator, and the tests read them back through the parser, so they cannot drift from either.

:func:`project_draft` is the bounded view of the draft the model gets. It leaves out test rows, example settings,
helper code and file paths always, and, when data values may not go, the defaults a person typed and the literals of
``process`` (:func:`~flowfile_core.ai.node_designer_edits.mask_process`). The draft's text is the person's work and is
handed over as data. :func:`find_matches` searches the installed library by its exec-free manifests and the built-in
palette, never importing a node or reading another node's source.
"""

from __future__ import annotations

import json
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from flowfile_core.ai.node_designer_edits import mask_process, person_test_inputs, person_test_settings
from flowfile_core.flowfile.node_designer.codegen import generate_source
from flowfile_core.flowfile.node_designer.state import (
    ColumnActionInputState,
    ColumnSelectorState,
    DesignerState,
    FilePickerState,
    NumericInputState,
    SecretSelectorState,
    SectionState,
    SelectOption,
    SelectState,
    SliderInputState,
    TextInputState,
    ToggleSwitchState,
    VisibleWhenState,
)

_PROMPT_PATH = Path(__file__).resolve().parent / "prompts" / "node_designer.md"
VALUE_MARK = "<value>"
MAX_MATCHES = 5
_HIDDEN_DEFAULTS = (TextInputState, NumericInputState, SliderInputState)
_COMPONENTS = (
    TextInputState,
    NumericInputState,
    SliderInputState,
    ToggleSwitchState,
    SelectState,
    ColumnSelectorState,
    ColumnActionInputState,
    FilePickerState,
    SecretSelectorState,
)
_COMPONENT_USE = {
    "TextInputState": "free text; .value is a str",
    "NumericInputState": "a number; .value is a float or None",
    "SliderInputState": "a number on a slider; .value is a float",
    "ToggleSwitchState": "on or off; .value is a bool",
    "SelectState": (
        "SingleSelect (.value one option value) or MultiSelect (.value a list); options_source 'static' lists "
        "options [{value, label}], 'incoming_columns' offers the input's columns"
    ),
    "ColumnSelectorState": "one input column (.value a str), or several with multiple: true (.value a list)",
    "ColumnActionInputState": "rows of column + action; .value is {'rows': [{'column', 'action', 'output_name'}]}",
    "FilePickerState": "a file path; .value is a str",
    "SecretSelectorState": "a stored secret; .value.get_secret_value() reads it",
}


def component_reference() -> str:
    """One line per control type: its ``component_type``, what its ``.value`` holds, and its fields with defaults."""
    lines = []
    for model in _COMPONENTS:
        fields = []
        for name, info in model.model_fields.items():
            if name in ("name", "component_type", "artifact_scope", "artifact_type_filter"):
                continue
            default = info.default
            shown = json.dumps(default) if isinstance(default, str | int | float | bool | list | type(None)) else ""
            fields.append(f"{name}={shown}" if shown else name)
        kinds = model.model_fields["component_type"].annotation
        kind_names = "|".join(getattr(kinds, "__args__", ()) or [model.model_fields["component_type"].default])
        lines.append(f"- {kind_names}: {_COMPONENT_USE[model.__name__]}. Fields: {', '.join(fields)}")
    return "\n".join(lines)


def _process(body: str, outputs: int = 1) -> str:
    returns = "dict[str, pl.LazyFrame]" if outputs > 1 else "pl.LazyFrame"
    return f"def process(self, *inputs: pl.LazyFrame) -> {returns}:\n{body}"


EXAMPLES: tuple[tuple[str, DesignerState], ...] = (
    (
        "A column picker and a toggle, read in process",
        DesignerState(
            class_name="TrimText",
            settings_class_name="TrimTextSettings",
            node_name="Trim text",
            node_category="Transform",
            title="Trim text",
            intro="Removes the spaces around the text in one column.",
            sections=[
                SectionState(
                    name="options",
                    title="Options",
                    components=[
                        ColumnSelectorState(name="column", label="Column", required=True, data_types=["String"]),
                        ToggleSwitchState(name="lowercase", label="Also lowercase"),
                    ],
                )
            ],
            process_code=_process(
                "    lf = inputs[0]\n"
                "    column = self.settings_schema.options.column.value\n"
                "    expr = pl.col(column).str.strip_chars()\n"
                "    if self.settings_schema.options.lowercase.value:\n"
                "        expr = expr.str.to_lowercase()\n"
                "    return lf.with_columns(expr.alias(column))"
            ),
        ),
    ),
    (
        "A toggle that shows a group, and a static select",
        DesignerState(
            class_name="FlagRows",
            settings_class_name="FlagRowsSettings",
            node_name="Flag rows",
            node_category="Transform",
            intro="Adds a true/false column marking the rows above a limit.",
            sections=[
                SectionState(
                    name="settings",
                    title="Settings",
                    components=[
                        ColumnSelectorState(name="column", label="Number column", data_types=["Numeric"]),
                        TextInputState(name="flag_column", label="Flag column", default="is_flagged"),
                        ToggleSwitchState(name="use_limit", label="Use a limit", default=True),
                    ],
                ),
                SectionState(
                    name="limit",
                    title="Limit",
                    visible_when=VisibleWhenState(field="settings.use_limit"),
                    components=[
                        NumericInputState(name="threshold", label="Above", default=100),
                        SelectState(
                            component_type="SingleSelect",
                            name="mode",
                            label="Compare",
                            options=[
                                SelectOption(value="gt", label="Greater than"),
                                SelectOption(value="ge", label="At least"),
                            ],
                            default="gt",
                        ),
                    ],
                ),
            ],
            process_code=_process(
                "    lf = inputs[0]\n"
                "    s = self.settings_schema\n"
                "    if not s.settings.use_limit.value:\n"
                "        return lf.with_columns(pl.lit(False).alias(s.settings.flag_column.value))\n"
                "    value = pl.col(s.settings.column.value)\n"
                "    limit = s.limit.threshold.value\n"
                '    flag = value > limit if s.limit.mode.value == "gt" else value >= limit\n'
                "    return lf.with_columns(flag.alias(s.settings.flag_column.value))"
            ),
        ),
    ),
    (
        "Two inputs",
        DesignerState(
            class_name="KeepMatchingRows",
            settings_class_name="KeepMatchingRowsSettings",
            node_name="Keep matching rows",
            node_category="Combine",
            intro="Keeps the rows of the first input whose key is in the second input.",
            number_of_inputs=2,
            input_labels=["rows", "keys"],
            sections=[
                SectionState(
                    name="match",
                    title="Match",
                    components=[ColumnSelectorState(name="key", label="Key column", required=True)],
                )
            ],
            process_code=_process(
                "    rows, keys = inputs[0], inputs[1]\n"
                "    key = self.settings_schema.match.key.value\n"
                '    return rows.join(keys.select(key).unique(), on=key, how="semi")'
            ),
        ),
    ),
    (
        "Named outputs",
        DesignerState(
            class_name="SplitRows",
            settings_class_name="SplitRowsSettings",
            node_name="Split rows",
            node_category="Transform",
            intro="Sends rows with a value to one output and rows without one to the other.",
            number_of_outputs=2,
            output_names=["filled", "empty"],
            sections=[
                SectionState(
                    name="split",
                    title="Split",
                    components=[ColumnSelectorState(name="column", label="Column", required=True)],
                )
            ],
            process_code=_process(
                "    lf = inputs[0]\n"
                "    column = self.settings_schema.split.column.value\n"
                "    return {\n"
                '        "filled": lf.filter(pl.col(column).is_not_null()),\n'
                '        "empty": lf.filter(pl.col(column).is_null()),\n'
                "    }",
                outputs=2,
            ),
        ),
    ),
)

OPERATION_EXAMPLES: tuple[tuple[str, int, dict[str, Any]], ...] = (
    (
        "Write the result to a new column instead of replacing it, default name clean_text.",
        0,
        {
            "kind": "proposal",
            "summary": "Adds an Output column field and writes the trimmed text there.",
            "operations": [
                {
                    "op": "add_control",
                    "section": "options",
                    "after": "column",
                    "control": {
                        "component_type": "TextInput",
                        "name": "output_column",
                        "label": "Output column",
                        "default": "clean_text",
                    },
                },
                {
                    "op": "edit_process_body",
                    "old": "    return lf.with_columns(expr.alias(column))",
                    "new": (
                        "    output = self.settings_schema.options.output_column.value or column\n"
                        "    return lf.with_columns(expr.alias(output))"
                    ),
                },
            ],
        },
    ),
    (
        "Make lowercase on by default and call it Lowercase.",
        0,
        {
            "kind": "proposal",
            "summary": "Turns Lowercase on by default and renames its label.",
            "operations": [
                {
                    "op": "set_control",
                    "section": "options",
                    "name": "lowercase",
                    "changes": {"default": True, "label": "Lowercase"},
                }
            ],
        },
    ),
    (
        "Don't lowercase any more.",
        0,
        {
            "kind": "proposal",
            "summary": "Removes the Also lowercase toggle and the lines that read it.",
            "operations": [
                {"op": "remove_control", "section": "options", "name": "lowercase"},
                {
                    "op": "edit_process_body",
                    "old": (
                        "    if self.settings_schema.options.lowercase.value:\n"
                        "        expr = expr.str.to_lowercase()\n"
                    ),
                    "new": "",
                },
            ],
        },
    ),
    (
        "Give it some test data so I can try it.",
        2,
        {
            "kind": "proposal",
            "summary": (
                "Adds a small made-up table to each input, with a customer_id column to match on, and picks "
                "customer_id as the key column for the test run."
            ),
            "operations": [
                {
                    "op": "set_test_data",
                    "input": 0,
                    "data": {
                        "customer_id": [1, 2, 3, 4],
                        "name": ["Ada", "Ben", "Cleo", "Dev"],
                        "amount": [12.5, 40.0, 7.25, 19.0],
                    },
                },
                {"op": "set_test_data", "input": 1, "data": {"customer_id": [2, 4]}},
                {"op": "set_test_settings", "values": {"match": {"key": "customer_id"}}},
            ],
        },
    ),
    (
        "Now create another node that removes @ from a text column.",
        0,
        {"kind": "new_node", "message": "A node that removes @ characters from a text column."},
    ),
    (
        "Also turn accented letters into plain ones, with the unidecode package.",
        0,
        {
            "kind": "proposal",
            "summary": (
                "Turns accented letters into plain ones with unidecode. The node now runs in a kernel that has "
                "unidecode, so pick one to test it."
            ),
            "operations": [
                {"op": "set_environment", "kind": "kernel", "dependencies": ["unidecode"]},
                {
                    "op": "edit_process_body",
                    "old": "    lf = inputs[0]\n",
                    "new": "    from unidecode import unidecode\n\n    lf = inputs[0]\n",
                },
                {
                    "op": "edit_process_body",
                    "old": "    expr = pl.col(column).str.strip_chars()\n",
                    "new": (
                        "    expr = pl.col(column).str.strip_chars()\n"
                        "    expr = expr.map_elements(unidecode, return_dtype=pl.String)\n"
                    ),
                },
            ],
        },
    ),
    (
        "Can you create a step that uppercases all string values?",
        0,
        {"kind": "new_node", "message": "A node that uppercases every text column."},
    ),
    (
        "Also remove hyphens from the text.",
        0,
        {
            "kind": "proposal",
            "summary": "Also removes hyphens from the text after trimming it.",
            "operations": [
                {
                    "op": "edit_process_body",
                    "old": "    expr = pl.col(column).str.strip_chars()\n",
                    "new": (
                        "    expr = pl.col(column).str.strip_chars()\n"
                        '    expr = expr.str.replace_all("-", "", literal=True)\n'
                    ),
                },
            ],
        },
    ),
)

NEW_DRAFT = DesignerState(
    class_name="MyCustomNode",
    settings_class_name="MyCustomNodeSettings",
    node_name="",
    sections=[SectionState(name="settings", title="Settings")],
    process_code=_process("    # Get the first input LazyFrame\n    lf = inputs[0]\n\n    return lf"),
)
"""A new, empty draft as the designer starts one: the base of :data:`PACKAGE_EXAMPLES`."""

VECTOR_REQUEST = (
    "I would like to create another node that calculates the vector of a string with an external python package"
)
VECTOR_ANSWERS: tuple[tuple[str, str], ...] = (
    ("Which kind of vector should it make?", "TF-IDF word weights (scikit-learn)"),
    ("How should the vector come out?", "One column holding the list of numbers"),
)

PACKAGE_EXAMPLES: tuple[tuple[str, tuple[tuple[str, str], ...], dict[str, Any]], ...] = (
    (
        VECTOR_REQUEST,
        (),
        {
            "kind": "question",
            "message": "Two choices change what this node makes, so I ask before I build it.",
            "questions": [
                {
                    "id": "vector_kind",
                    "text": VECTOR_ANSWERS[0][0],
                    "type": "single",
                    "options": [
                        {"id": "tfidf", "label": VECTOR_ANSWERS[0][1], "default": True},
                        {"id": "hashed", "label": "Hashed word counts (scikit-learn)"},
                        {
                            "id": "embeddings",
                            "label": "Sentence embeddings (sentence-transformers, downloads a model)",
                        },
                    ],
                },
                {
                    "id": "output_shape",
                    "text": VECTOR_ANSWERS[1][0],
                    "type": "single",
                    "options": [
                        {"id": "list_column", "label": VECTOR_ANSWERS[1][1], "default": True},
                        {"id": "column_per_number", "label": "One column per number"},
                    ],
                },
            ],
        },
    ),
    (
        VECTOR_REQUEST,
        VECTOR_ANSWERS,
        {
            "kind": "proposal",
            "summary": (
                "Builds a node that turns a text column into TF-IDF word weights with scikit-learn and adds them "
                "as one column holding a list of numbers. It runs in a kernel, so pick a kernel that has "
                "scikit-learn to test it. Empty text counts as no words."
            ),
            "operations": [
                {
                    "op": "set_metadata",
                    "node_name": "Text to TF-IDF vector",
                    "intro": "Turns the text in one column into a TF-IDF vector: a list of word weights per row.",
                    "node_category": "Transform",
                    "tags": ["text", "vectorization"],
                },
                {"op": "set_environment", "kind": "kernel", "dependencies": ["scikit-learn"]},
                {
                    "op": "add_control",
                    "section": "settings",
                    "control": {
                        "component_type": "ColumnSelector",
                        "name": "text_column",
                        "label": "Text column",
                        "required": True,
                        "data_types": ["String"],
                    },
                },
                {
                    "op": "add_control",
                    "section": "settings",
                    "control": {
                        "component_type": "NumericInput",
                        "name": "max_features",
                        "label": "Most words to keep",
                        "default": 1000,
                        "min_value": 1,
                    },
                },
                {
                    "op": "add_control",
                    "section": "settings",
                    "control": {
                        "component_type": "TextInput",
                        "name": "output_column",
                        "label": "Output column",
                        "default": "vector",
                    },
                },
                {
                    "op": "edit_process_body",
                    "code": _process(
                        "    from sklearn.feature_extraction.text import TfidfVectorizer\n"
                        "\n"
                        "    s = self.settings_schema\n"
                        "    column = s.settings.text_column.value\n"
                        "    df = inputs[0].collect()\n"
                        '    texts = df.get_column(column).fill_null("").to_list()\n'
                        "    vectorizer = TfidfVectorizer(max_features=int(s.settings.max_features.value))\n"
                        "    weights = vectorizer.fit_transform(texts).toarray().tolist()\n"
                        "    output = s.settings.output_column.value\n"
                        "    vectors = pl.Series(output, weights, dtype=pl.List(pl.Float64))\n"
                        "    return df.with_columns(vectors).lazy()"
                    ),
                },
                {
                    "op": "set_test_data",
                    "input": 0,
                    "data": {
                        "review": [
                            "Great product, works well",
                            "Arrived late and broken",
                            "Works as described",
                            "Great value, would buy again",
                        ]
                    },
                },
                {"op": "set_test_settings", "values": {"settings": {"text_column": "review"}}},
            ],
        },
    ),
)
"""Worked replies for a node that needs a package: the question a vague request gets, then the proposal after it."""


def example_source(state: DesignerState) -> str:
    """An example as the code generator writes it, the form a saved node file has."""
    return generate_source(state)


def system_prompt() -> str:
    """``prompts/node_designer.md`` with the generated reference and the worked examples filled in."""
    template = _PROMPT_PATH.read_text(encoding="utf-8")
    examples = "\n\n".join(
        f"### Example {number}: {title}\n```python\n{example_source(state).strip()}\n```"
        for number, (title, state) in enumerate(EXAMPLES, 1)
    )
    changes = "\n\n".join(
        f"Request on example {index + 1}: {request}\nReply:\n```json\n{json.dumps(reply, indent=1)}\n```"
        for request, index, reply in OPERATION_EXAMPLES
    )
    return (
        template.replace("{{components}}", component_reference())
        .replace("{{examples}}", examples)
        .replace("{{change_examples}}", changes)
        .replace("{{package_examples}}", _package_examples())
    )


def _package_examples() -> str:
    parts = []
    for request, answers, reply in PACKAGE_EXAMPLES:
        lines = [f"Request on a new, empty draft: {request}"]
        if answers:
            lines.append("The person answered:")
            lines.extend(f"- {question}: {choice}" for question, choice in answers)
        lines.append(f"Reply:\n```json\n{json.dumps(reply, indent=1)}\n```")
        parts.append("\n".join(lines))
    return "\n\n".join(parts)


@dataclass
class Projection:
    """The draft as the model reads it, and whether a mask stands in for literals of ``process``."""

    text: str
    masked: bool


def project_draft(
    state: DesignerState,
    *,
    values: bool,
    file_name: str | None,
    unsaved: bool,
    selection: tuple[str | None, str | None] | None = None,
    own_test_inputs: frozenset[int] | None = None,
    own_test_settings: frozenset[str] | None = None,
) -> Projection:
    """The bounded view of ``state`` sent to the model (see the module docstring).

    ``own_test_inputs`` are the inputs whose test rows are the person's own (:func:`person_test_inputs` of ``state``
    when not given); the view says per input whether it has test rows, never what they hold.
    ``own_test_settings`` are the controls whose test value the person set; the view names them, never their values.
    """
    status = "a new node, not saved yet" if not file_name else f"saved as {file_name}"
    if file_name and unsaved:
        status += ", with unsaved changes"
    lines = [
        f"Status: {status}",
        f"Name: {state.node_name or '(none yet)'}",
        f"Title: {state.title or '(same as the name)'}",
        f"Description: {state.intro or '(none)'}",
        f"Category: {state.node_category}",
        f"Tags: {', '.join(state.tags) or '(none)'}",
        f"Inputs: {state.number_of_inputs}"
        + (f" (labels: {', '.join(state.input_labels)})" if state.input_labels else ""),
        f"Outputs: {state.number_of_outputs} ({', '.join(state.output_names)})",
        f"Runs: {'in a kernel' if state.environment.kind == 'kernel' else 'locally, with Polars'}",
    ]
    if state.environment.dependencies:
        lines.append(f"Packages: {', '.join(state.environment.dependencies)}")
    test_line = _test_data_line(state, own_test_inputs)
    if test_line:
        lines.append(test_line)
    settings_line = _test_settings_line(state, own_test_settings)
    if settings_line:
        lines.append(settings_line)
    lines.append("")
    lines.append("### Form")
    if not state.sections:
        lines.append("(no groups yet)")
    for section in state.sections:
        lines.append(_section_line(section))
        for comp in section.components:
            lines.append(f"  - {_control_json(comp, values)}")
        if not section.components:
            lines.append("  (no controls yet; put them in this group with add_control)")
    lines.append("")
    code = "\n".join(line.rstrip() for line in state.process_code.split("\n"))
    mask = None if values else mask_process(code)
    shown = mask.masked if mask is not None else code
    lines.append("### process")
    if mask is not None and mask.hides_anything:
        lines.append(f"(Text, numbers and comments are hidden as {VALUE_MARK}. Keep {VALUE_MARK} where it stands.)")
    lines.append(f"```python\n{shown}\n```")
    kept = _kept_parts(state)
    if kept:
        lines.append("")
        lines.append("Kept as they are, not shown: " + "; ".join(kept))
    if selection is not None and selection[0]:
        target = f"{selection[0]}.{selection[1]}" if selection[1] else selection[0]
        lines.append("")
        lines.append(f"The person has selected `{target}` on the form.")
    return Projection("\n".join(lines), mask is not None and mask.hides_anything)


def _test_data_line(state: DesignerState, own: frozenset[int] | None) -> str:
    """Per input whether the Test dock holds the person's own rows, a sample that may be replaced, or nothing."""
    if state.number_of_inputs < 1:
        return ""
    own = person_test_inputs(state) if own is None else own
    tables = state.example_inputs or []
    parts = []
    for index in range(state.number_of_inputs):
        table = tables[index] if index < len(tables) else None
        if index in own:
            shown = "the person's own rows (kept as they are, not shown)"
        elif table is not None and any(table.data.values()):
            shown = "a sample you may replace with set_test_data"
        else:
            shown = "none yet"
        parts.append(f"input {index} {shown}")
    return "Test data: " + "; ".join(parts)


def _test_settings_line(state: DesignerState, own: frozenset[str] | None) -> str:
    """Which controls hold a test value the person set (kept, not shown); empty when none does."""
    own = person_test_settings(state) if own is None else own
    named = [f"{s.name}.{c.name}" for s in state.sections for c in s.components if f"{s.name}.{c.name}" in own]
    if not named:
        return ""
    return f"Test settings the person set (kept as they are, not shown): {', '.join(named)}"


def _section_line(section: SectionState) -> str:
    parts = [f"Group `{section.name}`", f"title {json.dumps(section.title)}" if section.title else ""]
    if section.description:
        parts.append(f"description {json.dumps(section.description)}")
    if section.visible_when is not None:
        state = "on" if section.visible_when.equals else "off"
        parts.append(f"shown while `{section.visible_when.field}` is {state}")
    if section.hidden:
        parts.append("hidden")
    if section.layout != "vertical":
        parts.append(f"layout {section.layout}")
    return ", ".join(p for p in parts if p) + ":"


def _control_json(comp: Any, values: bool) -> str:
    data = comp.model_dump(exclude_defaults=True)
    data = {"component_type": comp.component_type, "name": comp.name, **data}
    if isinstance(comp, FilePickerState) and data.get("default") is not None:
        data["default"] = VALUE_MARK
    if not values and isinstance(comp, _HIDDEN_DEFAULTS) and data.get("default") is not None:
        data["default"] = VALUE_MARK
    return json.dumps(data, ensure_ascii=False)


def _kept_parts(state: DesignerState) -> list[str]:
    kept = []
    if state.extra_imports:
        kept.append("imports: " + ", ".join(state.extra_imports))
    names = [_block_name(block) for block in [*state.module_extra, *state.class_extra]]
    if names:
        kept.append("helper code: " + ", ".join(names))
    if state.predict_schema_code.strip():
        kept.append("a schema prediction hook")
    if state.example_inputs:
        kept.append("test rows")
    if state.publishes:
        kept.append("published artifacts: " + ", ".join(p.name for p in state.publishes))
    return kept


def _block_name(block: str) -> str:
    match = re.search(r"^\s*(?:async\s+)?(def|class)\s+(\w+)", block, re.MULTILINE)
    return f"{match.group(1)} {match.group(2)}" if match else "a block"


@dataclass
class Match:
    """A node that already exists and may do what the person asks."""

    id: str
    kind: str
    name: str
    intro: str
    inputs: int
    outputs: int
    file_name: str | None = None
    read_only: bool = False
    community: bool = False
    place: str | None = None
    score: int = 0
    reason: str = ""

    def menu_line(self) -> str:
        where = (
            "built in" if self.kind == "builtin" else ("installed from the community" if self.community else "custom")
        )
        if self.read_only:
            where += ", read-only"
        intro = f" {json.dumps(self.intro[:160])}" if self.intro else ""
        return f"- id `{self.id}`: {json.dumps(self.name)} ({where}; {self.inputs} in, {self.outputs} out).{intro}"

    def as_dict(self) -> dict[str, Any]:
        return {
            "id": self.id,
            "kind": self.kind,
            "name": self.name,
            "intro": self.intro,
            "inputs": self.inputs,
            "outputs": self.outputs,
            "file_name": self.file_name,
            "read_only": self.read_only,
            "community": self.community,
            "place": self.place,
            "reason": self.reason,
        }


_STOP = frozenset(
    "a an and are as at be build can column columns create data do does each every for from get give have i in into "
    "is it its make me my new node nodes of on one or please should table that the their them this to want we which "
    "with would you add rows row value values".split()
)


def _words(text: str) -> set[str]:
    words = set()
    for word in re.findall(r"[a-z0-9]+", text.lower()):
        if len(word) < 3 or word in _STOP:
            continue
        words.add(word[:-1] if word.endswith("s") and len(word) > 3 else word)
    return words


def _score(prompt: str, asked: set[str], name: str, tags: list[str], category: str, intro: str) -> int:
    name_words = _words(name)
    hits = asked & (name_words | _words(" ".join(tags)))
    if not hits and name.lower() not in prompt.lower():
        return 0
    score = 10 if name and name.lower() in prompt.lower() else 0
    score += 3 * len(asked & name_words) + 2 * len(asked & _words(" ".join(tags)))
    score += len(asked & _words(category)) + len(asked & _words(intro))
    return score


def find_matches(prompt: str, state: DesignerState) -> list[Match]:
    """Up to :data:`MAX_MATCHES` installed or built-in nodes whose name or tags share words with ``prompt``.

    Custom nodes come from the registry's manifests (a broken entry or a ``_``-prefixed file is left out; a node in
    a mounted directory is marked read-only); built-ins from the palette. Nothing is imported or executed.
    """
    asked = _words(prompt)
    if not asked:
        return []
    matches = [*_custom_matches(prompt, asked, state), *_builtin_matches(prompt, asked, state)]
    matches.sort(key=lambda m: (-m.score, m.kind != "custom", m.name.lower()))
    return matches[:MAX_MATCHES]


def _custom_matches(prompt: str, asked: set[str], state: DesignerState) -> list[Match]:
    from flowfile_core.flowfile.user_defined.registry import registry

    community = _community_files()
    found = []
    for entry in registry.all(include_broken=False):
        manifest = entry.manifest
        if manifest is None or entry.file_name.startswith("_") or not manifest.node_name:
            continue
        score = _score(prompt, asked, manifest.node_name, manifest.tags, manifest.node_category, manifest.intro)
        if score <= 0:
            continue
        if manifest.number_of_inputs == state.number_of_inputs:
            score += 1
        found.append(
            Match(
                id=f"custom:{entry.node_key}",
                kind="custom",
                name=manifest.node_name,
                intro=manifest.intro,
                inputs=manifest.number_of_inputs,
                outputs=manifest.number_of_outputs,
                file_name=entry.file_name,
                read_only=entry.mount_path is not None,
                community=entry.file_name in community,
                score=score,
            )
        )
    return found


def _community_files() -> set[str]:
    try:
        from flowfile_core.flowfile.community_nodes.receipts import load_receipts

        return {receipt.file_name for receipt in load_receipts().values()}
    except Exception:  # noqa: BLE001
        return set()


_INTERNAL_TYPES = frozenset({"promise", "user_defined", "explore_data", "polars_code", "python_script", "sql_query"})


def _builtin_matches(prompt: str, asked: set[str], state: DesignerState) -> list[Match]:
    from flowfile_core.ai.tools.node_docs import sidebar_section_for
    from flowfile_core.configs.node_store.nodes import get_all_standard_nodes

    templates, _, _ = get_all_standard_nodes()
    found = []
    for template in templates:
        if template.item in _INTERNAL_TYPES:
            continue
        intro = template.drawer_intro if template.drawer_intro != "Drawer into" else ""
        score = _score(prompt, asked, template.name, [], template.node_group, intro)
        if score <= 0:
            continue
        found.append(
            Match(
                id=f"builtin:{template.item}",
                kind="builtin",
                name=template.name,
                intro=intro,
                inputs=template.input,
                outputs=template.output,
                place=sidebar_section_for(template.item) or None,
                score=score,
            )
        )
    return found


def resolve_match(match_id: str, offered: list[Match]) -> Match | None:
    """``match_id`` when it was offered and still resolves: a custom node still registered and healthy."""
    chosen = next((m for m in offered if m.id == match_id), None)
    if chosen is None:
        return None
    if chosen.kind == "custom":
        from flowfile_core.flowfile.user_defined.registry import registry

        entry = registry.get(match_id.split(":", 1)[1])
        if entry is None or entry.is_broken or entry.file_name != chosen.file_name:
            return None
    return chosen


__all__ = [
    "EXAMPLES",
    "MAX_MATCHES",
    "NEW_DRAFT",
    "OPERATION_EXAMPLES",
    "PACKAGE_EXAMPLES",
    "Match",
    "Projection",
    "component_reference",
    "example_source",
    "find_matches",
    "project_draft",
    "resolve_match",
    "system_prompt",
]
