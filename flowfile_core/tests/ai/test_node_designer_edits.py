"""Build with AI's checked edits: operations applied to a copy, the result checked, masked code mapped back."""

from __future__ import annotations

import re

import pytest

from flowfile_core.ai import node_designer_context as context
from flowfile_core.ai import node_designer_edits as edits
from flowfile_core.ai import node_designer_routes
from flowfile_core.flowfile.node_designer.codegen import generate_source
from flowfile_core.flowfile.node_designer.parsing import parse_source
from flowfile_core.flowfile.node_designer.state import (
    DesignerState,
    EnvironmentState,
    ExampleInput,
    SecretSelectorState,
    SectionState,
)

TRIM = context.EXAMPLES[0][1]
FLAG = context.EXAMPLES[1][1]


def _apply(state: DesignerState, operations: list[dict], **info) -> edits.Applied:
    return edits.apply_operations(state, edits.read_operations(operations), edits.DraftInfo(**info))


@pytest.mark.parametrize("title,state", context.EXAMPLES, ids=[t for t, _ in context.EXAMPLES])
def test_every_example_node_reads_back_in_the_designer_unchanged(title: str, state: DesignerState) -> None:
    source = generate_source(state)
    parsed = parse_source(source)
    assert parsed.mode == "designer", parsed.issues
    assert parsed.designer_state == state
    assert edits.check_design(state) == []


@pytest.mark.parametrize("request_text,index,reply", context.OPERATION_EXAMPLES, ids=lambda v: str(v)[:30])
def test_every_example_reply_applies_and_passes_the_checks(request_text: str, index: int, reply: dict) -> None:
    base = context.EXAMPLES[index][1]
    if reply["kind"] == "new_node":
        assert node_designer_routes.holds_node(base, None)
        return
    applied = _apply(base, reply["operations"])
    assert edits.check_design(applied.candidate) == []
    assert edits.new_import_problems(base, applied.candidate) == []
    assert edits.render_checked(applied.candidate, base).problems == []


def test_the_system_prompt_holds_the_reference_and_every_example() -> None:
    prompt = context.system_prompt()
    assert "{{" not in prompt
    for name in ("ColumnSelector", "ToggleSwitch", "SingleSelect|MultiSelect"):
        assert name in prompt
    for _title, state in context.EXAMPLES:
        assert f"class {state.class_name}(nd.CustomNodeBase)" in prompt


def test_a_new_output_column_changes_the_form_and_process_together() -> None:
    applied = _apply(TRIM, context.OPERATION_EXAMPLES[0][2]["operations"])
    rendered = edits.render_checked(applied.candidate, TRIM)
    review = edits.review(TRIM, applied.candidate, generate_source(TRIM), rendered.source)

    assert [(row.kind, row.target, row.control) for row in review.form] == [("added", "control", "output_column")]
    assert review.controls == [{"section": "options", "control": "output_column"}]
    assert review.process_lines == [6, 7]
    assert any(line.kind == "+" and "output_column" in line.text for line in review.code)


def test_the_input_draft_is_never_changed() -> None:
    before = TRIM.model_dump()
    _apply(TRIM, context.OPERATION_EXAMPLES[2][2]["operations"])
    assert TRIM.model_dump() == before


def test_test_rows_and_unrelated_parts_are_kept() -> None:
    state = TRIM.model_copy(deep=True)
    state.example_inputs = [ExampleInput(data={"code": [" ab-12 "]})]
    state.extra_imports = ["import re"]
    state.class_extra = ["def helper(self):\n    return 1"]

    candidate = _apply(state, [{"op": "set_metadata", "title": "Trim codes"}]).candidate

    assert candidate.example_inputs == state.example_inputs
    assert candidate.extra_imports == ["import re"]
    assert candidate.class_extra == state.class_extra


def test_a_fragment_that_occurs_twice_is_ambiguous() -> None:
    state = TRIM.model_copy(deep=True)
    state.process_code = state.process_code.replace("    lf = inputs[0]\n", "    lf = inputs[0]\n    lf = inputs[0]\n")
    with pytest.raises(edits.AmbiguousEdit):
        _apply(state, [{"op": "edit_process_body", "old": "    lf = inputs[0]\n", "new": ""}])


def test_a_fragment_that_does_not_occur_is_refused() -> None:
    with pytest.raises(edits.EditError, match="does not occur"):
        _apply(TRIM, [{"op": "edit_process_body", "old": "return df", "new": "return lf"}])


def test_a_whole_process_is_only_accepted_over_the_scaffold() -> None:
    code = "def process(self, *inputs: pl.LazyFrame) -> pl.LazyFrame:\n    return inputs[0].head(1)"
    with pytest.raises(edits.EditError, match="holds code already"):
        _apply(TRIM, [{"op": "edit_process_body", "code": code}])

    blank = TRIM.model_copy(deep=True)
    blank.process_code = (
        "def process(self, *inputs: pl.LazyFrame) -> pl.LazyFrame:\n"
        "    # Get the first input LazyFrame\n    lf = inputs[0]\n\n    # Your transformation logic here\n    return lf"
    )
    assert "head(1)" in _apply(blank, [{"op": "edit_process_body", "code": code}]).candidate.process_code


def test_a_whole_process_must_keep_the_designers_signature() -> None:
    blank = TRIM.model_copy(deep=True)
    blank.process_code = "def process(self, *inputs: pl.LazyFrame) -> pl.LazyFrame:\n    return inputs[0]"
    with pytest.raises(edits.EditError, match=r"\*inputs"):
        _apply(blank, [{"op": "edit_process_body", "code": "def process(self, df):\n    return df"}])


def test_more_outputs_update_the_signature_the_designer_shows() -> None:
    candidate = _apply(TRIM, [{"op": "set_ports", "output_names": ["kept", "dropped"]}]).candidate
    assert candidate.number_of_outputs == 2
    assert candidate.process_code.startswith(edits.derived_signature(2))
    assert candidate.output_names == ["kept", "dropped"]


def test_unknown_operations_and_properties_are_refused() -> None:
    with pytest.raises(edits.EditError, match="unknown operation"):
        edits.read_operations([{"op": "write_file", "path": "/tmp/x"}])
    with pytest.raises(edits.EditError, match="no property"):
        _apply(TRIM, [{"op": "set_control", "section": "options", "name": "column", "changes": {"colour": "red"}}])
    with pytest.raises(edits.EditError, match="type cannot change"):
        _apply(
            TRIM,
            [{"op": "set_control", "section": "options", "name": "column", "changes": {"component_type": "TextInput"}}],
        )
    with pytest.raises(edits.EditError, match="no control"):
        _apply(TRIM, [{"op": "remove_control", "section": "options", "name": "missing"}])


def test_renaming_moves_the_references_that_show_a_group() -> None:
    candidate = _apply(
        FLAG,
        [
            {"op": "set_control", "section": "settings", "name": "use_limit", "changes": {"name": "limited"}},
            {"op": "set_section", "section": "settings", "name": "main"},
        ],
    ).candidate
    assert candidate.sections[1].visible_when.field == "main.limited"
    assert any("settings.use_limit" in p for p in edits.check_design(candidate))


def test_the_checks_name_what_process_reads_that_the_node_lacks() -> None:
    state = TRIM.model_copy(deep=True)
    state.process_code = state.process_code.replace(
        "    lf = inputs[0]\n", "    lf = inputs[1]\n    x = self.settings_schema.options.gone.value\n"
    )
    problems = edits.check_design(state)
    assert any("options.gone" in p for p in problems)
    assert any("inputs[1]" in p for p in problems)


def test_a_settings_alias_is_followed() -> None:
    state = FLAG.model_copy(deep=True)
    state.process_code = state.process_code.replace("s.limit.threshold.value", "s.limit.missing.value")
    assert any("limit.missing" in p for p in edits.check_design(state))


def test_removing_a_control_process_still_reads_is_a_problem() -> None:
    candidate = _apply(TRIM, [{"op": "remove_control", "section": "options", "name": "lowercase"}]).candidate
    assert any("options.lowercase" in p for p in edits.check_design(candidate))


def test_a_new_name_derives_the_class_names_as_the_designer_does() -> None:
    candidate = _apply(TRIM, [{"op": "set_metadata", "node_name": "clean product-codes"}]).candidate
    assert candidate.class_name == "CleanProductCodes"
    assert candidate.settings_class_name == "CleanProductCodesSettings"


def test_renaming_a_saved_node_warns_about_its_key() -> None:
    applied = _apply(TRIM, [{"op": "set_metadata", "node_name": "Trim more"}], saved=True)
    assert any("key" in warning for warning in applied.warnings)


def test_the_scanner_refuses_what_a_node_may_not_do() -> None:
    applied = _apply(
        TRIM,
        [{"op": "edit_process_body", "old": "    lf = inputs[0]\n", "new": '    lf = inputs[0]\n    eval("1")\n'}],
    )
    assert any("not allowed" in p for p in edits.render_checked(applied.candidate, TRIM).problems)


def test_a_new_capability_is_shown_with_its_line() -> None:
    applied = _apply(
        TRIM,
        [
            {"op": "add_import", "statement": "import subprocess"},
            {
                "op": "edit_process_body",
                "old": "    lf = inputs[0]\n",
                "new": "    lf = inputs[0]\n    subprocess.run(['ls'])\n",
            },
        ],
    )
    rendered = edits.render_checked(applied.candidate, TRIM)
    assert rendered.problems == []
    assert [c["capability"] for c in rendered.capabilities] == ["subprocess"]
    assert rendered.capabilities[0]["line"] > 0


HYPHENS = TRIM.model_copy(
    update={
        "process_code": TRIM.process_code.replace(
            "    return lf", '    expr = expr.str.replace_all("-", "")  # no hyphens\n    return lf'
        )
    },
    deep=True,
)


def test_masked_code_hides_text_numbers_and_comments_but_keeps_column_names() -> None:
    state = HYPHENS.model_copy(deep=True)
    state.process_code = state.process_code.replace("expr = pl.col(column)", 'expr = pl.col("code").head(250)')
    masked = edits.mask_process(state.process_code).masked
    assert '"-"' not in masked and "no hyphens" not in masked and "250" not in masked
    assert 'pl.col("code")' in masked
    assert "inputs[0]" in masked


def test_a_masked_edit_deletes_the_real_line() -> None:
    candidate = _apply(
        HYPHENS,
        [
            {
                "op": "edit_process_body",
                "old": "    expr = expr.str.replace_all(<value>, <value>)  # <value>\n",
                "new": "",
            }
        ],
        masked=True,
    ).candidate
    assert "replace_all" not in candidate.process_code
    assert candidate.process_code == TRIM.process_code


def test_a_masked_edit_puts_the_hidden_values_back() -> None:
    candidate = _apply(
        HYPHENS,
        [
            {
                "op": "edit_process_body",
                "old": "expr.str.replace_all(<value>, <value>)",
                "new": "expr.str.replace_all(<value>, <value>).str.to_uppercase()",
            }
        ],
        masked=True,
    ).candidate
    assert 'replace_all("-", "").str.to_uppercase()' in candidate.process_code
    assert edits.check_design(candidate) == []


def test_a_masked_edit_cannot_invent_a_hidden_value() -> None:
    with pytest.raises(edits.EditError, match="hidden value"):
        _apply(
            HYPHENS,
            [{"op": "edit_process_body", "old": "    return lf", "new": "    lf = lf.head(<value>)\n    return lf"}],
            masked=True,
        )


def test_a_masked_fragment_cannot_end_inside_a_hidden_value() -> None:
    with pytest.raises(edits.EditError, match="inside a hidden value"):
        _apply(HYPHENS, [{"op": "edit_process_body", "old": "replace_all(<val", "new": "x"}], masked=True)


def test_a_mark_left_in_the_result_is_a_problem() -> None:
    candidate = _apply(
        TRIM, [{"op": "set_control", "section": "options", "name": "column", "changes": {"label": "<value>"}}]
    ).candidate
    assert any("placeholder" in p for p in edits.check_design(candidate))


def test_the_fingerprint_follows_the_draft() -> None:
    assert edits.fingerprint(TRIM) == edits.fingerprint(TRIM.model_copy(deep=True))
    assert edits.fingerprint(TRIM) != edits.fingerprint(HYPHENS)


MATCH = context.EXAMPLES[2][1]
SCAFFOLD = (
    "def process(self, *inputs: pl.LazyFrame) -> pl.LazyFrame:\n"
    "    # Get the first input LazyFrame\n"
    "    lf = inputs[0]\n\n"
    "    # Your transformation logic here\n"
    '    # Example: lf = lf.filter(pl.col("column") > 0)\n\n'
    "    return lf"
)
BLANK = DesignerState(
    class_name="MyCustomNode",
    settings_class_name="MyCustomNodeSettings",
    node_name="",
    sections=[{"name": "settings", "title": "Settings", "components": []}],
    process_code=SCAFFOLD,
)


def test_adding_the_settings_group_a_new_draft_has_fills_it() -> None:
    applied = _apply(
        BLANK,
        [
            {"op": "set_metadata", "node_name": "String length"},
            {"op": "add_section", "section": "settings", "title": "Settings"},
            {
                "op": "add_control",
                "section": "settings",
                "control": {
                    "component_type": "ColumnSelector",
                    "name": "column",
                    "label": "String column",
                    "required": True,
                    "data_types": ["String"],
                },
            },
            {
                "op": "add_control",
                "section": "settings",
                "control": {"component_type": "TextInput", "name": "output", "default": "string_length"},
            },
            {
                "op": "edit_process_body",
                "code": (
                    "def process(self, *inputs: pl.LazyFrame) -> pl.LazyFrame:\n"
                    "    s = self.settings_schema.settings\n"
                    "    return inputs[0].with_columns(pl.col(s.column.value).str.len_chars().alias(s.output.value))"
                ),
            },
        ],
    )

    candidate = applied.candidate
    assert [s.name for s in candidate.sections] == ["settings"]
    assert [c.name for c in candidate.sections[0].components] == ["column", "output"]
    assert edits.check_design(candidate) == []
    assert edits.render_checked(candidate, BLANK).problems == []


def test_adding_a_group_that_exists_changes_only_what_it_gives_and_keeps_its_controls() -> None:
    before = FLAG.sections[0]
    candidate = _apply(
        FLAG, [{"op": "add_section", "section": "settings", "title": "Main", "after": "limit"}]
    ).candidate

    assert [s.name for s in candidate.sections] == ["settings", "limit"]
    assert candidate.sections[0].title == "Main"
    assert candidate.sections[0].components == before.components
    assert candidate.sections[0].description == before.description


def test_adding_a_group_that_exists_as_it_is_changes_nothing() -> None:
    work = FLAG.model_copy(deep=True)
    section = work.sections[0]
    edits._add_section(work, edits.read_operations([{"op": "add_section", "section": "settings"}])[0])
    assert work.sections[0] is section


def test_other_duplicates_are_still_refused() -> None:
    with pytest.raises(edits.EditError, match="has a control named 'column' already"):
        _apply(
            TRIM,
            [{"op": "add_control", "section": "options", "control": {"component_type": "TextInput", "name": "column"}}],
        )


SAMPLE = {"customer_id": [1, 2, 3, 4], "name": ["Ada", "Ben", "Cleo", "Dev"], "amount": [12.5, 40, None, 7]}


def test_test_data_is_written_to_its_input_and_reads_back() -> None:
    candidate = _apply(TRIM, [{"op": "set_test_data", "input": 0, "data": SAMPLE}]).candidate

    assert candidate.example_inputs == [ExampleInput(data=SAMPLE)]
    assert edits.check_design(candidate) == []
    assert edits.render_checked(candidate, TRIM).problems == []


def test_test_data_grows_the_tables_to_the_inputs() -> None:
    candidate = _apply(MATCH, [{"op": "set_test_data", "input": 1, "data": {"customer_id": [2]}}]).candidate
    assert candidate.example_inputs == [ExampleInput(data={}), ExampleInput(data={"customer_id": [2]})]


def test_test_data_may_name_an_input_the_same_reply_adds() -> None:
    candidate = _apply(
        TRIM,
        [
            {"op": "set_test_data", "input": 1, "data": {"key": ["a"]}},
            {"op": "set_ports", "number_of_inputs": 2},
        ],
    ).candidate
    assert candidate.example_inputs[1] == ExampleInput(data={"key": ["a"]})


@pytest.mark.parametrize(
    "data,message",
    [
        ({f"c{i}": [1] for i in range(9)}, "at most 8 columns"),
        ({"a": list(range(11))}, "at most 10 rows"),
        ({"a": [1, 2], "b": [1]}, "same number of values"),
        ({"a": []}, "at least one row"),
        ({}, "at least one column"),
        ({"a": ["x" * 81]}, "longer than 80"),
        ({"a": [[1, 2]]}, "list or object"),
        ({"a": [{"k": 1}]}, "list or object"),
        ({"a": [1, "x"]}, "mixes"),
        ({" ": [1]}, "needs a name"),
        ({"a": [float("nan")]}, "not finite"),
    ],
)
def test_test_data_out_of_bounds_is_refused(data: dict, message: str) -> None:
    with pytest.raises(edits.EditError, match=message):
        _apply(TRIM, [{"op": "set_test_data", "input": 0, "data": data}])


def test_test_data_for_an_input_the_node_lacks_is_refused() -> None:
    with pytest.raises(edits.EditError, match="input 1 does not exist"):
        _apply(TRIM, [{"op": "set_test_data", "input": 1, "data": {"a": [1]}}])


def test_the_persons_own_test_rows_are_kept_with_a_warning() -> None:
    state = MATCH.model_copy(deep=True)
    state.example_inputs = [ExampleInput(data={"key": ["mine"]})]
    operations = [
        {"op": "set_test_data", "input": 0, "data": {"customer_id": [1, 2]}},
        {"op": "set_test_data", "input": 1, "data": {"customer_id": [2]}},
    ]

    applied = _apply(state, operations)

    assert applied.candidate.example_inputs == [
        ExampleInput(data={"key": ["mine"]}),
        ExampleInput(data={"customer_id": [2]}),
    ]
    assert applied.warnings == ["Kept the test data of input 1 as it is."]


def test_a_starter_sample_named_replaceable_is_replaced() -> None:
    state = TRIM.model_copy(deep=True)
    state.example_inputs = [ExampleInput(data={"column": ["starter"]})]
    own = edits.person_test_inputs(state, [0])

    applied = edits.apply_operations(
        state,
        edits.read_operations([{"op": "set_test_data", "input": 0, "data": {"code": [" a "]}}]),
        edits.DraftInfo(person_test_inputs=own),
    )

    assert own == frozenset()
    assert applied.candidate.example_inputs == [ExampleInput(data={"code": [" a "]})]
    assert applied.warnings == []


@pytest.mark.parametrize("data", [{"a": ["<value>"]}, {"<kept back>": [1]}, {"a": ["x <left out>"]}])
def test_a_mark_in_model_written_test_data_is_refused(data: dict) -> None:
    with pytest.raises(edits.EditError, match="placeholder"):
        _apply(TRIM, [{"op": "set_test_data", "input": 0, "data": data}])


def test_a_mark_in_the_persons_own_test_rows_is_left_alone() -> None:
    state = TRIM.model_copy(deep=True)
    state.example_inputs = [ExampleInput(data={"code": ["<value>"]})]
    candidate = _apply(state, [{"op": "set_metadata", "title": "Trim codes"}]).candidate
    assert edits.check_design(candidate) == []


def test_the_review_names_the_test_tables_without_their_values() -> None:
    candidate = _apply(TRIM, [{"op": "set_test_data", "input": 0, "data": SAMPLE}]).candidate
    rows = [row for row in edits.review(TRIM, candidate, "", "").form if row.label == "Test data"]

    assert [(row.kind, row.target, row.details) for row in rows] == [
        ("added", "node", ["Input 1: 4 sample rows (customer_id, name, amount)"])
    ]
    assert "Ada" not in str(rows)


def test_the_draft_view_says_which_inputs_hold_test_rows_and_names_an_empty_group() -> None:
    state = MATCH.model_copy(deep=True)
    state.example_inputs = [ExampleInput(data={"key": ["mine-9921"]})]
    state.sections.append(SectionState(name="extra"))

    text = context.project_draft(state, values=True, file_name=None, unsaved=False).text

    assert "Test data: input 0 the person's own rows (kept as they are, not shown); input 1 none yet" in text
    assert "(no controls yet; put them in this group with add_control)" in text
    assert "mine-9921" not in text


FLAG_DATA = {"op": "set_test_data", "input": 0, "data": {"amount": [5, 150, 90], "name": ["a", "b", "c"]}}


def test_test_settings_give_a_new_required_picker_a_column_the_test_data_holds() -> None:
    state = TRIM.model_copy(update={"sections": [SectionState(name="settings")]}, deep=True)
    operations = [
        {
            "op": "add_control",
            "section": "settings",
            "control": {"component_type": "ColumnSelector", "name": "column", "required": True},
        },
        {"op": "set_test_data", "input": 0, "data": {"name": ["Ada", "Ben"]}},
        {"op": "set_test_settings", "values": {"settings": {"column": "name"}}},
    ]

    applied = _apply(state, operations, person_test_settings=frozenset())

    assert applied.candidate.example_settings == {"settings": {"column": "name"}}
    assert applied.warnings == []
    assert edits.render_checked(applied.candidate, state).problems == []
    rows = [row for row in edits.review(state, applied.candidate, "", "").form if row.label == "Test settings"]
    assert [(row.kind, row.target, row.details) for row in rows] == [("added", "node", ["settings.column: “name”"])]


def test_test_settings_merge_per_control_and_hide_typed_values_in_the_review() -> None:
    state = FLAG.model_copy(deep=True)
    state.example_inputs = [ExampleInput(data={"amount": [1]})]
    state.example_settings = {"settings": {"column": "amount"}}
    operations = [
        {
            "op": "set_test_settings",
            "values": {"settings": {"flag_column": "big-9917", "use_limit": True}, "limit": {"mode": "ge"}},
        }
    ]

    candidate = _apply(state, operations, person_test_settings=frozenset({"settings.column"})).candidate

    assert candidate.example_settings == {
        "settings": {"column": "amount", "flag_column": "big-9917", "use_limit": True},
        "limit": {"mode": "ge"},
    }
    (row,) = [row for row in edits.review(state, candidate, "", "").form if row.label == "Test settings"]
    assert row.kind == "added"
    assert row.details == ["settings.flag_column", "settings.use_limit", "limit.mode: “ge”"]
    assert "big-9917" not in str(row)


def test_a_test_setting_the_person_set_is_kept_with_a_warning_and_a_new_control_is_always_settable() -> None:
    state = FLAG.model_copy(deep=True)
    state.example_inputs = [ExampleInput(data={"amount": [1]})]
    state.example_settings = {"settings": {"column": "amount"}}
    own = edits.person_test_settings(state, ["settings.flag_column"])
    operations = [
        {"op": "add_control", "section": "limit", "control": {"component_type": "TextInput", "name": "note"}},
        {"op": "set_test_settings", "values": {"settings": {"column": "amount", "flag_column": "x"}}},
        {"op": "set_test_settings", "values": {"limit": {"note": "fresh"}}},
    ]

    applied = _apply(state, operations, person_test_settings=own)

    assert "settings.column" in own and "limit.note" not in own
    assert applied.candidate.example_settings == {
        "settings": {"column": "amount", "flag_column": "x"},
        "limit": {"note": "fresh"},
    }
    assert applied.warnings == ["Kept the test setting settings.column as you set it."]


def test_without_the_browsers_word_a_stored_value_other_than_the_default_is_the_persons() -> None:
    state = FLAG.model_copy(deep=True)
    state.example_settings = {"settings": {"column": "amount", "flag_column": "is_flagged"}, "limit": {"mode": "gt"}}
    assert edits.person_test_settings(state) == frozenset({"settings.column"})


@pytest.mark.parametrize(
    "values,message",
    [
        ({"nope": {"x": 1}}, "no section 'nope'"),
        ({"settings": {"nope": 1}}, "has no control 'nope'"),
        ({"settings": {"column": "missing"}}, "settings.column names 'missing', which is no column of input 0"),
        ({"settings": {"column": ["amount"]}}, "settings.column takes the name of one column"),
        ({"settings": {"use_limit": "yes"}}, "settings.use_limit is a toggle"),
        ({"settings": {"flag_column": 3}}, "settings.flag_column takes text"),
        ({"settings": {"flag_column": "x" * 81}}, "at most 80 characters"),
        ({"settings": {"flag_column": "<value>"}}, "placeholder"),
        ({"limit": {"mode": "lt"}}, "limit.mode names 'lt', which is no option value (gt, ge)"),
        ({"limit": {"threshold": True}}, "limit.threshold takes a number"),
    ],
)
def test_a_test_setting_that_does_not_fit_its_control_is_refused(values: dict, message: str) -> None:
    with pytest.raises(edits.EditError, match=re.escape(message)):
        _apply(FLAG, [FLAG_DATA, {"op": "set_test_settings", "values": values}])


def test_every_problem_of_the_test_settings_is_named_at_once() -> None:
    values = {"settings": {"column": "missing", "use_limit": 1}}
    with pytest.raises(edits.EditError) as caught:
        _apply(FLAG, [FLAG_DATA, {"op": "set_test_settings", "values": values}])
    assert "settings.column" in str(caught.value) and "settings.use_limit" in str(caught.value)


@pytest.mark.parametrize(
    "control,value",
    [
        ({"component_type": "SecretSelector", "name": "token"}, "abc"),
        ({"component_type": "FilePicker", "name": "path"}, "/tmp/a.csv"),
        ({"component_type": "ColumnActionInput", "name": "actions"}, {"rows": []}),
    ],
)
def test_no_test_setting_for_a_secret_a_file_or_column_actions(control: dict, value: object) -> None:
    operations = [
        {"op": "add_control", "section": "limit", "control": control},
        FLAG_DATA,
        {"op": "set_test_settings", "values": {"limit": {control["name"]: value}}},
    ]
    with pytest.raises(edits.EditError, match="whose test value the person sets"):
        _apply(FLAG, operations)


def test_numbers_columns_lists_and_limits_are_checked_against_the_reply() -> None:
    operations = [
        {
            "op": "add_control",
            "section": "limit",
            "control": {"component_type": "NumericInput", "name": "share", "min_value": 0, "max_value": 1},
        },
        {
            "op": "add_control",
            "section": "limit",
            "control": {"component_type": "ColumnSelector", "name": "keep", "multiple": True},
        },
        FLAG_DATA,
    ]
    with pytest.raises(edits.EditError, match="at most 1"):
        _apply(FLAG, [*operations, {"op": "set_test_settings", "values": {"limit": {"share": 2}}}])
    with pytest.raises(edits.EditError, match="takes a list of names"):
        _apply(FLAG, [*operations, {"op": "set_test_settings", "values": {"limit": {"keep": "name"}}}])
    candidate = _apply(
        FLAG, [*operations, {"op": "set_test_settings", "values": {"limit": {"share": 0.5, "keep": ["name"]}}}]
    ).candidate
    assert candidate.example_settings == {"limit": {"share": 0.5, "keep": ["name"]}}


def test_test_settings_without_test_data_are_refused() -> None:
    with pytest.raises(edits.EditError, match="no test data to pick from"):
        _apply(FLAG, [{"op": "set_test_settings", "values": {"settings": {"column": "amount"}}}])
    with pytest.raises(edits.EditError, match="test settings go with test data"):
        _apply(FLAG, [{"op": "set_test_settings", "values": {"settings": {"use_limit": True}}}])


def test_the_draft_view_names_the_persons_test_settings_without_their_values() -> None:
    state = FLAG.model_copy(deep=True)
    state.example_settings = {"settings": {"flag_column": "mine-4410"}}

    text = context.project_draft(
        state, values=True, file_name=None, unsaved=False, own_test_settings=frozenset({"settings.flag_column"})
    ).text

    assert "Test settings the person set (kept as they are, not shown): settings.flag_column" in text
    assert "mine-4410" not in text


def _turn(state: DesignerState) -> node_designer_routes._Turn:
    return node_designer_routes._Turn(
        start=state, base=state, base_source=generate_source(state), info=edits.DraftInfo(), offered=[]
    )


@pytest.mark.parametrize("request_text,answers,reply", context.PACKAGE_EXAMPLES, ids=["question", "proposal"])
def test_every_package_example_passes_evaluate_unchanged(request_text: str, answers: tuple, reply: dict) -> None:
    outcome = node_designer_routes.evaluate(reply, _turn(context.NEW_DRAFT))

    assert outcome.problems == []
    assert outcome.kind == reply["kind"]
    if reply["kind"] == "question":
        assert outcome.questions == [node_designer_routes.Question.model_validate(q) for q in reply["questions"]]
        assert [q.text for q in outcome.questions] == [question for question, _ in context.VECTOR_ANSWERS]
    else:
        environment = outcome.proposal.candidate.environment
        assert (environment.kind, environment.dependencies) == ("kernel", ["scikit-learn"])
        assert outcome.proposal.candidate.extra_imports == []


def test_the_system_prompt_holds_the_package_examples_and_the_new_operation() -> None:
    prompt = context.system_prompt()
    assert "### Packages and kernels" in prompt
    assert "### When to ask first" in prompt
    assert '"op": "set_environment"' in prompt
    assert context.VECTOR_REQUEST in prompt
    assert "TfidfVectorizer" in prompt


def test_set_environment_runs_the_node_in_a_kernel_with_its_packages_and_keeps_the_kernel_id() -> None:
    state = TRIM.model_copy(update={"environment": EnvironmentState(default_kernel_id="mine")}, deep=True)

    candidate = _apply(
        state, [{"op": "set_environment", "kind": "kernel", "dependencies": [" scikit-learn ", "numpy>=1.26"]}]
    ).candidate

    assert candidate.environment == EnvironmentState(
        kind="kernel", dependencies=["scikit-learn", "numpy>=1.26"], default_kernel_id="mine"
    )
    assert 'environment: str = "kernel"' in generate_source(candidate)
    assert state.environment.kind == "local"


def test_set_environment_reads_what_the_model_means_when_it_is_unambiguous() -> None:
    candidate = _apply(
        TRIM, [{"op": "set_environment", "kind": "Kernel", "dependencies": "sklearn, numpy, numpy"}]
    ).candidate
    assert candidate.environment.kind == "kernel"
    assert candidate.environment.dependencies == ["scikit-learn", "numpy"]


def test_set_environment_local_clears_the_packages_and_packages_alone_keep_the_kernel() -> None:
    kernel = TRIM.model_copy(
        update={"environment": EnvironmentState(kind="kernel", dependencies=["unidecode"])}, deep=True
    )
    assert _apply(kernel, [{"op": "set_environment", "kind": "local"}]).candidate.environment == EnvironmentState()
    more = _apply(kernel, [{"op": "set_environment", "dependencies": ["unidecode", "numpy"]}]).candidate
    assert (more.environment.kind, more.environment.dependencies) == ("kernel", ["unidecode", "numpy"])


@pytest.mark.parametrize(
    "operation,message",
    [
        ({"op": "set_environment"}, "give kind"),
        ({"op": "set_environment", "kind": "docker"}, 'kind is "local" or "kernel", not \'docker\''),
        ({"op": "set_environment", "kind": "local", "dependencies": ["numpy"]}, "runs locally takes no packages"),
        ({"op": "set_environment", "dependencies": ["numpy"]}, "packages need the node to run in a kernel"),
        ({"op": "set_environment", "kind": "kernel", "dependencies": ["git+https://x/y.git"]}, "not a plain PyPI"),
        ({"op": "set_environment", "kind": "kernel", "dependencies": ["https://x/y.whl"]}, "not a plain PyPI"),
        ({"op": "set_environment", "kind": "kernel", "dependencies": ["./wheels/pkg"]}, "not a plain PyPI"),
        ({"op": "set_environment", "kind": "kernel", "dependencies": ["--index-url"]}, "not a plain PyPI"),
        ({"op": "set_environment", "kind": "kernel", "dependencies": ["numpy", "NumPy>=2"]}, "named twice"),
        (
            {"op": "set_environment", "kind": "kernel", "dependencies": [f"pkg{i}" for i in range(11)]},
            "at most 10",
        ),
    ],
)
def test_set_environment_refuses_in_one_sentence(operation: dict, message: str) -> None:
    with pytest.raises(edits.EditError, match=re.escape(message)):
        _apply(TRIM, [operation])


def test_a_node_with_a_secret_cannot_run_in_a_kernel() -> None:
    state = TRIM.model_copy(deep=True)
    state.sections[0].components.append(SecretSelectorState(name="token", label="Token"))
    with pytest.raises(edits.EditError, match="secrets are not available"):
        _apply(state, [{"op": "set_environment", "kind": "kernel"}])


def test_the_review_says_where_the_node_runs_and_its_packages() -> None:
    candidate = _apply(TRIM, [{"op": "set_environment", "kind": "kernel", "dependencies": ["scikit-learn", "numpy"]}])
    review = edits.review(TRIM, candidate.candidate, generate_source(TRIM), generate_source(candidate.candidate))

    (row,) = [row for row in review.form if row.label == "Where it runs"]
    assert (row.kind, row.target) == ("changed", "node")
    assert row.details == ["Runs: locally → in a kernel", "Packages: none → scikit-learn, numpy"]
    assert review.controls == []


def _kernel(state: DesignerState, *dependencies: str) -> DesignerState:
    return state.model_copy(
        update={"environment": EnvironmentState(kind="kernel", dependencies=list(dependencies))}, deep=True
    )


SKLEARN = "from sklearn.feature_extraction.text import TfidfVectorizer"
INSIDE = [{"op": "edit_process_body", "old": "    lf = inputs[0]\n", "new": f"    {SKLEARN}\n    lf = inputs[0]\n"}]


def test_a_package_imported_at_the_top_of_a_local_node_is_refused() -> None:
    candidate = _apply(TRIM, [{"op": "add_import", "statement": SKLEARN}]).candidate
    assert edits.new_import_problems(TRIM, candidate) == [
        "The node runs locally, where only Polars and the standard library are there: "
        f"`{SKLEARN}` cannot be imported. Set the node to run in a kernel with set_environment and its packages, "
        "and import the package inside process; or do it with Polars."
    ]


def test_a_package_imported_at_the_top_of_a_kernel_node_is_refused() -> None:
    base = _kernel(TRIM, "scikit-learn")
    candidate = _apply(base, [{"op": "add_import", "statement": SKLEARN}]).candidate
    assert edits.new_import_problems(base, candidate) == [
        "Import `sklearn.feature_extraction.text` inside process, not at the top of the file: a package imported at "
        "the top breaks loading the node."
    ]


def test_a_package_imported_inside_process_of_a_local_node_is_refused() -> None:
    candidate = _apply(TRIM, INSIDE).candidate
    (problem,) = edits.new_import_problems(TRIM, candidate)
    assert problem.startswith("The node runs locally") and SKLEARN in problem


def test_a_package_imported_inside_process_of_a_kernel_node_needs_its_package_named() -> None:
    base = _kernel(TRIM)
    candidate = _apply(base, INSIDE).candidate
    assert edits.new_import_problems(base, candidate) == [
        "Name the package `sklearn` needs in set_environment's dependencies."
    ]


def test_a_package_imported_inside_process_of_a_kernel_node_with_packages_passes() -> None:
    candidate = _apply(TRIM, [{"op": "set_environment", "kind": "kernel", "dependencies": ["scikit-learn"]}, *INSIDE])
    assert edits.new_import_problems(TRIM, candidate.candidate) == []
    assert edits.render_checked(candidate.candidate, TRIM).problems == []


def test_the_persons_own_imports_and_the_standard_library_are_never_refused() -> None:
    own = TRIM.model_copy(deep=True)
    own.extra_imports = [SKLEARN, "import numpy as np"]
    own.process_code = own.process_code.replace("    lf = inputs[0]\n", "    import scipy\n    lf = inputs[0]\n")

    candidate = _apply(
        own,
        [
            {"op": "add_import", "statement": "import re"},
            {"op": "add_import", "statement": "from collections import Counter"},
            {"op": "set_metadata", "title": "Trim it"},
        ],
    ).candidate

    assert edits.new_import_problems(own, candidate) == []


def test_the_import_check_never_raises_on_code_that_does_not_parse() -> None:
    broken = TRIM.model_copy(update={"process_code": "def process(self, *inputs:\n    import sklearn"}, deep=True)
    assert edits.new_import_problems(TRIM, broken) == []
