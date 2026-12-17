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
from flowfile_core.flowfile.node_designer.state import ExampleInput, TextInputState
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
    provider = model({"kind": "proposal", "summary": "Rewrites the description.", "operations": [
        {"op": "set_metadata", "intro": "The model's own description."}
    ]})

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
    model({"kind": "proposal", "summary": "Builds it again.", "operations": [
        {"op": "set_metadata", "intro": "The model's own description.", "title": "Trim it"}
    ]})

    data = client.post(URL, json=_body(design, hand_edits=["intro"], rework=True)).json()

    candidate = data["proposal"]["candidate"]
    assert candidate["intro"] == "Typed by hand."
    assert candidate["title"] == "Trim it"
    assert "Kept Description as you edited it by hand." in data["proposal"]["warnings"]
    assert not any("which you edited by hand" in w for w in data["proposal"]["warnings"])
