"""``POST /ai/node_designer/turn`` with a scripted model: each kind of turn, the repair round, staleness, the data
rule, and that a turn writes no node file and runs nothing."""

from __future__ import annotations

import json
from collections.abc import Iterator
from typing import Any

import pytest
from fastapi.testclient import TestClient

from flowfile_core import main
from flowfile_core.ai import node_designer_context as context
from flowfile_core.ai import node_designer_edits as edits
from flowfile_core.ai import node_designer_routes
from flowfile_core.ai.providers.base import ChatResponse, Usage
from flowfile_core.auth.jwt import get_current_active_user
from flowfile_core.auth.models import User as PydanticUser
from flowfile_core.flowfile.node_designer.state import (
    DesignerState,
    EnvironmentState,
    ExampleInput,
    SectionState,
    TextInputState,
)
from flowfile_core.flowfile.user_defined.registry import registry
from shared import storage

URL = "/ai/node_designer/turn"
TRIM = context.EXAMPLES[0][1]
HIDDEN_LITERAL = "SECRET-PART-9431"
SAMPLE_CELL = "row-value-5512"


class _Scripted:
    """Answers each call with the next scripted reply and keeps every message it was sent."""

    name = "openai"
    model = "gpt-test"
    supports_tools = False
    supports_streaming = False

    def __init__(self, *replies: dict[str, Any] | str) -> None:
        self.replies = [r if isinstance(r, str) else json.dumps(r) for r in replies]
        self.calls: list[list[Any]] = []

    async def chat(self, messages: Any, **_kw: Any) -> ChatResponse:
        self.calls.append(list(messages))
        return ChatResponse(model=self.model, content=self.replies.pop(0), finish_reason="stop", usage=Usage())

    def seen(self) -> str:
        return "\n".join(str(m.content or "") for call in self.calls for m in call)


@pytest.fixture
def client() -> Iterator[TestClient]:
    main.app.dependency_overrides[get_current_active_user] = lambda: PydanticUser(id=1, username="local_user")
    try:
        yield TestClient(main.app)
    finally:
        main.app.dependency_overrides.pop(get_current_active_user, None)


@pytest.fixture
def model(monkeypatch: pytest.MonkeyPatch):
    def install(*replies: dict[str, Any] | str) -> _Scripted:
        provider = _Scripted(*replies)
        monkeypatch.setattr(node_designer_routes, "resolve", lambda *_a, **_kw: provider)
        return provider

    return install


def _body(design=TRIM, **extra: Any) -> dict[str, Any]:
    return {
        "request_id": "r1",
        "draft_id": "7",
        "revision": 3,
        "design": design.model_dump(mode="json"),
        "prompt": "Write the result to a new column.",
        **extra,
    }


def _nodes_on_disk() -> dict[str, bytes]:
    folder = storage.user_defined_nodes_directory
    return {p.name: p.read_bytes() for p in folder.glob("*.py")} if folder.exists() else {}


def test_a_proposal_comes_back_checked_with_its_review_and_writes_nothing(client, model) -> None:
    reply = context.OPERATION_EXAMPLES[0][2]
    provider = model(reply)
    files, entries = _nodes_on_disk(), len(registry.all())

    response = client.post(URL, json=_body(file_name="trim_text.py"))

    data = response.json()
    assert response.status_code == 200
    assert data["kind"] == "proposal"
    assert (data["request_id"], data["draft_id"], data["revision"]) == ("r1", "7", 3)
    assert data["base_fingerprint"] == edits.fingerprint(TRIM)
    controls = [c["name"] for c in data["proposal"]["candidate"]["sections"][0]["components"]]
    assert controls == ["column", "output_column", "lowercase"]
    assert data["proposal"]["review"]["controls"] == [{"section": "options", "control": "output_column"}]
    assert data["proposal"]["review"]["process_lines"]
    assert len(provider.calls) == 1
    assert _nodes_on_disk() == files
    assert len(registry.all()) == entries


def test_a_reply_that_cannot_be_applied_gets_one_repair_round(client, model) -> None:
    good = context.OPERATION_EXAMPLES[1][2]
    bad = {"kind": "proposal", "summary": "x", "operations": [{"op": "edit_process_body", "old": "nope", "new": ""}]}
    provider = model(bad, good)

    data = client.post(URL, json=_body()).json()

    assert data["kind"] == "proposal"
    assert len(provider.calls) == 2
    assert "does not occur" in str(provider.calls[1][-1].content)


def test_a_reply_that_still_fails_leaves_the_draft_as_it_is(client, model) -> None:
    bad = {"kind": "proposal", "summary": "x", "operations": [{"op": "remove_section", "section": "missing"}]}
    model(bad, bad)

    data = client.post(URL, json=_body()).json()

    assert data["kind"] == "error"
    assert data["reason"] == "validation_error"
    assert data["proposal"] is None
    assert "missing" in data["message"]


def test_an_answer_that_is_no_json_object_twice_says_so_in_a_sentence(client, model) -> None:
    model("[1, 2]", "[1, 2]")

    data = client.post(URL, json=_body()).json()

    assert data["kind"] == "error"
    assert data["reason"] == "validation_error"
    assert data["message"] == "The model's answer was not a JSON object."


def test_operations_that_change_nothing_are_no_proposal_on_a_draft_with_trailing_spaces(client, model) -> None:
    spaced = TRIM.model_copy(update={"process_code": TRIM.process_code.replace("\n", "  \n", 1)})
    same = {
        "kind": "proposal",
        "summary": "x",
        "operations": [{"op": "set_metadata", "node_name": TRIM.node_name}],
    }
    model(same, same)

    data = client.post(URL, json=_body(spaced)).json()

    assert data["kind"] == "error"
    assert data["proposal"] is None
    assert "change nothing" in data["message"]


def test_a_question_card_keeps_its_ids_and_one_default_per_radio(client, model) -> None:
    model(
        {
            "kind": "question",
            "message": "Before I build it:",
            "questions": [
                {
                    "id": "destination",
                    "text": "Where should the result go?",
                    "type": "single",
                    "options": [
                        {"id": "replace", "label": "Replace", "default": True},
                        {"id": "new_column", "label": "New column", "default": True},
                    ],
                    "free_text": {"label": "Column name", "when_option": "new_column"},
                },
                {
                    "id": "drop",
                    "text": "Drop the old column?",
                    "type": "single",
                    "destructive": True,
                    "options": [{"id": "yes", "label": "Yes", "default": True}, {"id": "no", "label": "No"}],
                },
            ],
        }
    )

    data = client.post(URL, json=_body()).json()

    assert data["kind"] == "question"
    first, second = data["questions"]
    assert [o["default"] for o in first["options"]] == [True, False]
    assert first["free_text"]["when_option"] == "new_column"
    assert not any(o["default"] for o in second["options"])


def test_a_match_names_only_nodes_that_were_offered(client, model) -> None:
    blank = TRIM.model_copy(update={"sections": [], "node_name": ""}, deep=True)
    provider = model(
        {
            "kind": "match",
            "message": "This exists already.",
            "matches": [{"id": "builtin:filter", "reason": "It keeps the rows that match."}, {"id": "custom:nope"}],
        }
    )

    data = client.post(URL, json=_body(blank, prompt="Filter rows by a condition")).json()

    assert data["kind"] == "match"
    assert [m["id"] for m in data["matches"]] == ["builtin:filter"]
    assert data["matches"][0]["reason"] == "It keeps the rows that match."
    assert "builtin:filter" in provider.seen()


def test_a_saved_node_is_offered_no_matches(client, model) -> None:
    provider = model({"kind": "answer", "message": "ok"})
    client.post(URL, json=_body(file_name="trim.py", prompt="Filter rows by a condition"))
    assert "## Nodes that already exist" not in provider.calls[0][-1].content


def test_a_pending_proposal_for_another_draft_is_stale_and_asks_nothing(client, model) -> None:
    provider = model()
    pending = {"candidate": TRIM.model_dump(mode="json"), "base_fingerprint": "0" * 64}

    data = client.post(URL, json=_body(pending=pending)).json()

    assert data["kind"] == "stale"
    assert provider.calls == []


def test_a_test_run_since_the_pending_proposal_leaves_it_current(client, model) -> None:
    pending = TRIM.model_copy(update={"intro": "The model's own description."}, deep=True)
    ran = TRIM.model_copy(
        update={
            "example_inputs": [ExampleInput(data={"code": [" a "]})],
            "example_settings": {"options": {"column": "code"}},
        },
        deep=True,
    )
    provider = model({"kind": "answer", "message": "ok"})
    body = _body(
        ran, pending={"candidate": pending.model_dump(mode="json"), "base_fingerprint": edits.fingerprint(TRIM)}
    )

    data = client.post(URL, json=body).json()

    assert data["kind"] == "answer"
    assert len(provider.calls) == 1
    assert data["base_fingerprint"] == edits.fingerprint(TRIM)


def test_a_proposal_that_only_sets_test_data_or_test_settings_is_a_change(client, model) -> None:
    model(
        {
            "kind": "proposal",
            "summary": "Adds rows.",
            "operations": [{"op": "set_test_data", "input": 0, "data": {"code": [" a "]}}],
        }
    )
    data = client.post(URL, json=_body()).json()
    assert data["kind"] == "proposal"
    assert data["proposal"]["candidate"]["example_inputs"] == [{"data": {"code": [" a "]}}]

    design = TRIM.model_copy(update={"example_inputs": [ExampleInput(data={"code": [" a "]})]}, deep=True)
    model(
        {
            "kind": "proposal",
            "summary": "Picks the column.",
            "operations": [{"op": "set_test_settings", "values": {"options": {"column": "code"}}}],
        }
    )
    data = client.post(URL, json=_body(design, replaceable_test_settings=["options.column"])).json()
    assert data["kind"] == "proposal"
    assert data["proposal"]["candidate"]["example_settings"] == {"options": {"column": "code"}}


def test_a_follow_up_builds_on_the_pending_proposal_and_reviews_against_the_draft(client, model) -> None:
    first = edits.apply_operations(
        TRIM, edits.read_operations(context.OPERATION_EXAMPLES[0][2]["operations"]), edits.DraftInfo()
    ).candidate
    model(context.OPERATION_EXAMPLES[1][2])
    pending = {
        "candidate": first.model_dump(mode="json"),
        "base_fingerprint": edits.fingerprint(TRIM),
        "summary": "Adds an output column",
    }

    data = client.post(URL, json=_body(pending=pending, prompt="Make lowercase on by default.")).json()

    changed = {row["control"] for row in data["proposal"]["review"]["form"] if row["target"] == "control"}
    assert changed == {"output_column", "lowercase"}


def test_withheld_values_never_reach_the_model(client, model) -> None:
    design = TRIM.model_copy(deep=True)
    design.process_code = design.process_code.replace(
        "    return lf", f'    expr = expr.str.replace_all("{HIDDEN_LITERAL}", "")\n    return lf'
    )
    design.sections[0].components.insert(0, TextInputState(name="prefix", default=HIDDEN_LITERAL))
    design.example_inputs = [ExampleInput(data={"code": [SAMPLE_CELL]})]
    design.example_settings = {"options": {"prefix": SAMPLE_CELL}}
    provider = model(
        {
            "kind": "proposal",
            "summary": "Uppercases too.",
            "operations": [
                {
                    "op": "edit_process_body",
                    "old": "expr.str.replace_all(<value>, <value>)",
                    "new": "expr.str.replace_all(<value>, <value>).str.to_uppercase()",
                }
            ],
        }
    )

    data = client.post(URL, json=_body(design, send_values=False, turns=[{"role": "assistant", "content": "x"}])).json()

    seen = provider.seen()
    assert HIDDEN_LITERAL not in seen and SAMPLE_CELL not in seen
    assert "<value>" in seen
    assert data["sent"]["level"] == "structure"
    assert f'replace_all("{HIDDEN_LITERAL}", "").str.to_uppercase()' in data["proposal"]["candidate"]["process_code"]
    assert data["proposal"]["candidate"]["example_inputs"] == [{"data": {"code": [SAMPLE_CELL]}}]


def test_test_rows_never_reach_the_model_even_when_values_may_go(client, model) -> None:
    design = TRIM.model_copy(deep=True)
    design.example_inputs = [ExampleInput(data={"code": [SAMPLE_CELL]})]
    provider = model({"kind": "answer", "message": "ok"})

    data = client.post(URL, json=_body(design, send_values=True)).json()

    assert SAMPLE_CELL not in provider.seen()
    assert data["sent"]["level"] == "values"


def test_a_draft_that_cannot_be_read_is_an_error_without_a_model_call(client, model) -> None:
    provider = model()
    design = TRIM.model_dump(mode="json")
    design["sections"][0]["components"][0]["name"] = "not valid"

    data = client.post(URL, json={**_body(), "design": design}).json()

    assert data["kind"] == "error"
    assert data["reason"] == "draft_unreadable"
    assert provider.calls == []


def test_a_model_that_does_not_answer_is_an_error(client, monkeypatch) -> None:
    class _Down(_Scripted):
        async def chat(self, messages: Any, **_kw: Any) -> ChatResponse:
            raise ConnectionError("down")

    monkeypatch.setattr(node_designer_routes, "resolve", lambda *_a, **_kw: _Down())

    data = client.post(URL, json=_body()).json()

    assert data["kind"] == "error"
    assert data["reason"] == "provider_error"


def test_hand_edits_are_named_to_the_model_and_a_proposal_that_overwrites_one_is_flagged(client, model) -> None:
    design = TRIM.model_copy(update={"intro": "Typed by hand."}, deep=True)
    provider = model(
        {
            "kind": "proposal",
            "summary": "Rewrites the description.",
            "operations": [{"op": "set_metadata", "intro": "The model's own description."}],
        }
    )

    data = client.post(URL, json=_body(design, hand_edits=["intro", "options.column", "bad name!"])).json()

    sent = provider.calls[0][-1].content
    assert "## Changed by hand since your last proposal" in sent
    assert "- Description" in sent and "- the control options.column" in sent
    assert "bad name" not in sent
    assert "This changes Description, which you edited by hand." in data["proposal"]["warnings"]


def test_a_follow_up_sees_what_the_waiting_proposal_changes_from_the_persons_draft(client, model) -> None:
    design = TRIM.model_copy(update={"intro": "Typed by hand."}, deep=True)
    pending = design.model_copy(update={"intro": "The model's own description."}, deep=True)
    provider = model({"kind": "answer", "message": "ok"})

    client.post(
        URL,
        json=_body(
            design,
            prompt="Keep my description.",
            pending={"candidate": pending.model_dump(mode="json"), "base_fingerprint": edits.fingerprint(design)},
        ),
    )

    sent = provider.calls[0][-1].content
    assert "Compared with the person's own draft" in sent
    assert "Description: “Typed by hand.” → “The model's own description.”" in sent


def test_a_proposed_name_another_node_has_is_flagged_before_save(client, model, monkeypatch) -> None:
    class _Entry:
        node_key = "filter"
        file_name = "someone_else.py"

    monkeypatch.setattr(registry, "all", lambda include_broken=True: [_Entry()])
    model({"kind": "proposal", "summary": "Renames it.", "operations": [{"op": "set_metadata", "node_name": "Filter"}]})

    data = client.post(URL, json=_body(file_name="trim_text.py")).json()

    assert any("already called “Filter”" in w for w in data["proposal"]["warnings"])


def test_a_rework_keeps_the_node_fields_edited_by_hand(client, model) -> None:
    design = TRIM.model_copy(update={"intro": "Typed by hand."}, deep=True)
    model(
        {
            "kind": "proposal",
            "summary": "Builds it again.",
            "operations": [{"op": "set_metadata", "intro": "The model's own description.", "title": "Trim it"}],
        }
    )

    data = client.post(URL, json=_body(design, hand_edits=["intro"], rework=True)).json()

    candidate = data["proposal"]["candidate"]
    assert candidate["intro"] == "Typed by hand."
    assert candidate["title"] == "Trim it"
    assert "Kept Description as you edited it by hand." in data["proposal"]["warnings"]
    assert not any("which you edited by hand" in w for w in data["proposal"]["warnings"])


def test_test_data_reaches_the_candidate_and_the_persons_rows_never_reach_the_model(client, model) -> None:
    design = context.EXAMPLES[2][1].model_copy(deep=True)
    design.example_inputs = [
        ExampleInput(data={"key": [SAMPLE_CELL]}),
        ExampleInput(data={"starter": ["starter-cell-7710"]}),
    ]
    provider = model(
        {
            "kind": "proposal",
            "summary": "Adds sample rows.",
            "operations": [
                {"op": "set_test_data", "input": 0, "data": {"customer_id": [1, 2, 3]}},
                {"op": "set_test_data", "input": 1, "data": {"customer_id": [2, 3]}},
            ],
        }
    )

    data = client.post(URL, json=_body(design, send_values=True, replaceable_test_inputs=[1, -1, 99])).json()

    assert data["kind"] == "proposal"
    assert data["proposal"]["candidate"]["example_inputs"] == [
        {"data": {"key": [SAMPLE_CELL]}},
        {"data": {"customer_id": [2, 3]}},
    ]
    assert "Kept the test data of input 1 as it is." in data["proposal"]["warnings"]
    test_rows = [row for row in data["proposal"]["review"]["form"] if row["label"] == "Test data"]
    assert test_rows[0]["details"] == ["Input 2: 2 sample rows (customer_id)"]
    seen = provider.seen()
    assert SAMPLE_CELL not in seen and "starter-cell-7710" not in seen
    assert "input 0 the person's own rows" in seen and "input 1 a sample you may replace" in seen


def test_matches_follow_the_browsers_first_turn_word_whatever_the_chat_holds(client, model) -> None:
    blank = TRIM.model_copy(update={"sections": [], "node_name": ""}, deep=True)
    turns = [
        {"role": "user", "content": "create a custom node that filters rows"},
        {"role": "assistant", "content": "I asked whether to build this as a custom node."},
    ]
    provider = model({"kind": "answer", "message": "ok"}, {"kind": "answer", "message": "ok"})

    client.post(URL, json=_body(blank, prompt="Filter rows by a condition", turns=turns, offer_matches=True))
    client.post(URL, json=_body(blank, prompt="Filter rows by a condition", turns=turns, offer_matches=False))

    assert "## Nodes that already exist" in provider.calls[0][-1].content
    assert "builtin:filter" in provider.calls[0][-1].content
    assert "## Nodes that already exist" not in provider.calls[1][-1].content


def test_a_new_picker_with_test_data_gets_a_test_column_and_the_persons_settings_stay(client, model) -> None:
    design = context.EXAMPLES[1][1].model_copy(deep=True)
    design.example_settings = {"settings": {"flag_column": "typed-by-me-3381"}}
    provider = model(
        {
            "kind": "proposal",
            "summary": "Adds sample rows and picks the test column.",
            "operations": [
                {"op": "set_test_data", "input": 0, "data": {"amount": [5, 150, 90]}},
                {
                    "op": "set_test_settings",
                    "values": {"settings": {"column": "amount", "flag_column": "other"}, "limit": {"mode": "ge"}},
                },
            ],
        }
    )

    data = client.post(
        URL,
        json=_body(
            design,
            send_values=True,
            replaceable_test_settings=["settings.column", "settings.use_limit", "limit.mode", "limit.threshold", "x"],
        ),
    ).json()

    assert data["kind"] == "proposal"
    assert data["proposal"]["candidate"]["example_settings"] == {
        "settings": {"flag_column": "typed-by-me-3381", "column": "amount"},
        "limit": {"mode": "ge"},
    }
    assert "Kept the test setting settings.flag_column as you set it." in data["proposal"]["warnings"]
    (row,) = [row for row in data["proposal"]["review"]["form"] if row["label"] == "Test settings"]
    assert row["details"] == ["settings.column: “amount”", "limit.mode: “ge”"]
    seen = provider.seen()
    assert "typed-by-me-3381" not in seen
    assert "Test settings the person set (kept as they are, not shown): settings.flag_column" in seen
    assert "set_test_settings" in seen


def test_a_test_column_the_test_data_lacks_goes_back_for_repair(client, model) -> None:
    design = context.EXAMPLES[1][1].model_copy(deep=True)
    bad = {
        "kind": "proposal",
        "summary": "x",
        "operations": [
            {"op": "set_test_data", "input": 0, "data": {"amount": [5]}},
            {"op": "set_test_settings", "values": {"settings": {"column": "price"}}},
        ],
    }
    good = {
        **bad,
        "operations": [bad["operations"][0], {"op": "set_test_settings", "values": {"settings": {"column": "amount"}}}],
    }
    provider = model(bad, good)

    data = client.post(URL, json=_body(design, replaceable_test_settings=["settings.column"])).json()

    assert data["kind"] == "proposal"
    assert "names 'price', which is no column of input 0's test data" in str(provider.calls[1][-1].content)


FRESH = DesignerState(
    class_name="MyCustomNode",
    settings_class_name="MyCustomNodeSettings",
    node_name="",
    sections=[SectionState(name="settings", title="Settings")],
    process_code=(
        "def process(self, *inputs: pl.LazyFrame) -> pl.LazyFrame:\n"
        "    # Get the first input LazyFrame\n"
        "    lf = inputs[0]\n"
        "\n"
        "    return lf"
    ),
)
ANOTHER = {"kind": "new_node", "message": "A node that removes @ characters from a text column."}


def test_another_node_on_a_draft_that_holds_one_asks_instead_of_changing_it(client, model) -> None:
    provider = model(ANOTHER)

    data = client.post(
        URL, json=_body(file_name="trim_text.py", prompt="Create another node that removes @ from a string")
    ).json()

    assert data["kind"] == "new_node"
    assert data["message"] == "A node that removes @ characters from a text column."
    assert data["proposal"] is None
    assert len(provider.calls) == 1


def test_another_node_on_an_unsaved_draft_with_a_name_asks_too(client, model) -> None:
    model(ANOTHER)

    data = client.post(URL, json=_body(prompt="Now make a node that removes @")).json()

    assert data["kind"] == "new_node"


def test_another_node_on_an_empty_new_draft_goes_back_to_build_it_there(client, model) -> None:
    build = {
        "kind": "proposal",
        "summary": "Names the node.",
        "operations": [{"op": "set_metadata", "node_name": "Remove at signs"}],
    }
    provider = model(ANOTHER, build)

    data = client.post(URL, json=_body(FRESH, prompt="Create a node that removes @", offer_matches=False)).json()

    assert data["kind"] == "proposal"
    assert len(provider.calls) == 2
    assert "new, empty node" in str(provider.calls[1][-1].content)


def test_changing_this_node_instead_refuses_another_new_node_reply(client, model) -> None:
    change = context.OPERATION_EXAMPLES[1][2]
    provider = model(ANOTHER, change)

    data = client.post(URL, json=_body(file_name="trim_text.py", prompt="Make it lowercase", change_this=True)).json()

    assert data["kind"] == "proposal"
    assert len(provider.calls) == 2
    assert "## Change this node" in provider.calls[0][-1].content
    assert "chose to change the open node" in str(provider.calls[1][-1].content)


UPPERCASE_STEP = "Can you create a step that uppercases all string values"
UPPERCASE_NODE = {"kind": "new_node", "message": "A node that uppercases every text column."}


def test_a_step_for_another_job_on_an_open_node_is_another_node(client, model) -> None:
    tfidf = edits.apply_operations(
        context.NEW_DRAFT, edits.read_operations(context.PACKAGE_EXAMPLES[1][2]["operations"]), edits.DraftInfo()
    ).candidate
    assert node_designer_routes.holds_node(tfidf, None)
    provider = model(UPPERCASE_NODE)

    data = client.post(URL, json=_body(tfidf, prompt=UPPERCASE_STEP, offer_matches=False)).json()

    assert data["kind"] == "new_node"
    assert data["message"] == "A node that uppercases every text column."
    assert data["proposal"] is None
    assert len(provider.calls) == 1


def test_the_prompt_says_a_step_is_a_node_and_an_earlier_proposal_line_is_read_against_the_draft() -> None:
    prompt = context.system_prompt()
    assert '"step", "node", "transform", "component" and "block" all mean a custom node' in prompt
    assert "is ANOTHER node" in prompt
    assert "Never give a node an unrelated switch" in prompt
    assert UPPERCASE_STEP in prompt
    assert json.dumps(UPPERCASE_NODE) in prompt
    assert "also lowercase the text before counting" in prompt
    assert 'starts with "I proposed"' in prompt
    assert "Never ask the person to refresh or\nreload the draft." in prompt
    assert any(reply == UPPERCASE_NODE for _request, _index, reply in context.OPERATION_EXAMPLES)


def test_the_draft_holds_a_node_once_it_has_a_name_a_control_or_a_process() -> None:
    assert not node_designer_routes.holds_node(FRESH, None)
    assert node_designer_routes.holds_node(FRESH, "x.py")
    assert node_designer_routes.holds_node(FRESH.model_copy(update={"node_name": "Clean"}), None)
    assert node_designer_routes.holds_node(TRIM.model_copy(update={"node_name": ""}), None)
    with_process = FRESH.model_copy(update={"process_code": TRIM.process_code})
    assert node_designer_routes.holds_node(with_process, None)


VECTOR_QUESTION = context.PACKAGE_EXAMPLES[0][2]
TFIDF = context.PACKAGE_EXAMPLES[1][2]


def test_a_vague_request_for_a_package_node_gets_its_question_card_unchanged(client, model) -> None:
    provider = model(VECTOR_QUESTION)

    data = client.post(URL, json=_body(context.NEW_DRAFT, prompt=context.VECTOR_REQUEST, offer_matches=False)).json()

    assert data["kind"] == "question"
    assert len(provider.calls) == 1
    assert [q["id"] for q in data["questions"]] == ["vector_kind", "output_shape"]
    for sent, got in zip(VECTOR_QUESTION["questions"], data["questions"], strict=True):
        assert [o["label"] for o in got["options"]] == [o["label"] for o in sent["options"]]
        assert [o["default"] for o in got["options"]] == [bool(o.get("default")) for o in sent["options"]]
    assert "### Packages and kernels" in provider.calls[0][0].content


def test_a_package_imported_at_the_top_of_a_local_node_goes_back_and_the_kernel_proposal_comes_through(
    client, model
) -> None:
    bad = {
        "kind": "proposal",
        "summary": "Uses scikit-learn's TfidfVectorizer.",
        "operations": [
            {"op": "add_import", "statement": "from sklearn.feature_extraction.text import TfidfVectorizer"},
            *[op for op in TFIDF["operations"] if op["op"] != "set_environment"],
        ],
    }
    provider = model(bad, TFIDF)
    answers = [{"question": q, "choices": [c]} for q, c in context.VECTOR_ANSWERS]

    data = client.post(
        URL, json=_body(context.NEW_DRAFT, prompt=context.VECTOR_REQUEST, answers=answers, offer_matches=False)
    ).json()

    assert len(provider.calls) == 2
    repair = str(provider.calls[1][-1].content)
    assert "The node runs locally, where only Polars and the standard library are there" in repair
    assert "from sklearn.feature_extraction.text import TfidfVectorizer" in repair
    assert data["kind"] == "proposal"
    candidate = data["proposal"]["candidate"]
    assert candidate["environment"]["kind"] == "kernel"
    assert candidate["environment"]["dependencies"] == ["scikit-learn"]
    assert candidate["extra_imports"] == []
    assert (
        "This node runs in a kernel with scikit-learn. Testing and running it needs a kernel that has that package."
        in data["proposal"]["warnings"]
    )
    (row,) = [row for row in data["proposal"]["review"]["form"] if row["label"] == "Where it runs"]
    assert row["details"] == ["Runs: locally → in a kernel", "Packages: none → scikit-learn"]


def test_a_proposal_that_changes_where_the_node_runs_after_a_hand_edit_is_flagged(client, model) -> None:
    design = TRIM.model_copy(
        update={"environment": EnvironmentState(kind="kernel", dependencies=["unidecode"])}, deep=True
    )
    model(
        {"kind": "proposal", "summary": "Runs it locally.", "operations": [{"op": "set_environment", "kind": "local"}]}
    )

    data = client.post(URL, json=_body(design, hand_edits=["environment"])).json()

    assert data["kind"] == "proposal"
    assert "This changes Execution, which you edited by hand." in data["proposal"]["warnings"]
    assert not any("runs in a kernel" in w for w in data["proposal"]["warnings"])


def test_a_kernel_node_without_packages_is_told_it_needs_a_kernel(client, model) -> None:
    model(
        {
            "kind": "proposal",
            "summary": "Runs it in a kernel.",
            "operations": [{"op": "set_environment", "kind": "kernel"}],
        }
    )

    data = client.post(URL, json=_body()).json()

    assert data["proposal"]["warnings"] == ["This node runs in a kernel. Testing and running it needs a kernel."]


def test_the_last_tests_error_reaches_the_model_whole_only_where_values_may_go(client, model) -> None:
    error = "x" * 5000 + f"\nTypeError: cannot mask {SAMPLE_CELL}"
    provider = model(*[{"kind": "answer", "message": "ok"}] * 3)

    client.post(URL, json=_body(prompt="the test fails, fix it", test_error=error, send_values=True))
    client.post(URL, json=_body(prompt="the test fails, fix it", test_error=error))
    client.post(URL, json=_body(prompt="the test fails, fix it"))

    shown, hidden, none = (str(messages[-1].content) for messages in provider.calls)
    assert f"## The last test failed\n" in shown and f"TypeError: cannot mask {SAMPLE_CELL}" in shown
    assert "x" * 4000 not in shown
    assert "The run failed with TypeError" in hidden and SAMPLE_CELL not in hidden
    assert "## The last test failed" not in none
    # what to do with the error goes under the error, so only on a turn that carries one
    told = node_designer_routes.LAST_TEST_FAILED
    assert shown.index("cannot mask") < shown.index(told) < shown.index("## Request") and told in hidden
    assert "find the line of `process`" not in none and "only when the error comes from them" not in none
    for messages in provider.calls:
        assert "find the line of `process`" not in str(messages[0].content)
    assert "find the line of `process`" in told and "only when the error comes from them and not from `process`" in told
