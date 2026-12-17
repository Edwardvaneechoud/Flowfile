"""Build with AI's checked edits: operations applied to a copy, the result checked, masked code mapped back."""

from __future__ import annotations

import pytest

from flowfile_core.ai import node_designer_context as context
from flowfile_core.ai import node_designer_edits as edits
from flowfile_core.flowfile.node_designer.codegen import generate_source
from flowfile_core.flowfile.node_designer.parsing import parse_source
from flowfile_core.flowfile.node_designer.state import DesignerState, ExampleInput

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
    applied = _apply(base, reply["operations"])
    assert edits.check_design(applied.candidate) == []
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
        [{"op": "edit_process_body", "old": "    expr = expr.str.replace_all(<value>, <value>)  # <value>\n", "new": ""}],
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
