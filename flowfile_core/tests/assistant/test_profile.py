"""What's in a file or a catalog table, through the route, on the session's worker, with a recorder at the provider: a
mostly empty column is flagged; with values off the on-device model is sent no cell either; a restricted column of a
table never reaches the prompt, and with none left no call is made; a summary stating a number the model was not sent
is dropped."""

import json
from types import SimpleNamespace

import polars as pl
import pytest

from flowfile_core.ai.providers import _litellm_base
from flowfile_core.ai.providers.base import ChatResponse
from flowfile_core.assistant import profile, routes
from tests.semantic.world import build_world, drop_world, say

CUSTOMERS = pl.DataFrame(
    {
        "city": ["Qorvath", "Lindmere", "Qorvath", "Tessaly", "Lindmere"],
        "spend": [4817.25, 1296.5, 1000.0, 312.75, 7.5],
        "notes": ["Vexmoor gate", None, None, None, None],
    }
)
CANARIES = ("Qorvath", "Lindmere", "Tessaly", "4817.25", "1296.5", "Vexmoor")
QUESTIONS = ["What is the total spend per city?", "Which city has the most rows?", "What is the average spend?"]


@pytest.fixture(autouse=True)
def _setup(running_worker, monkeypatch):
    monkeypatch.setenv("OPENAI_API_KEY", "sk-test")
    monkeypatch.delenv("FLOWFILE_AI_SEND_DATA", raising=False)


def _recorder(monkeypatch) -> list[str]:
    """Every prompt line the provider is sent; it answers a summary and three questions."""
    prompts: list[str] = []

    async def acompletion(**kwargs):
        prompts.extend(str(m.get("content")) for m in kwargs["messages"])
        reply = json.dumps({"summary": "Each row is a customer with a city and a spend.", "questions": QUESTIONS})
        message = SimpleNamespace(content=reply, tool_calls=None)
        return SimpleNamespace(choices=[SimpleNamespace(message=message, finish_reason="stop")], usage=None)

    monkeypatch.setattr(_litellm_base, "_lazy_litellm", lambda: SimpleNamespace(acompletion=acompletion))
    return prompts


def _profile(client, **body) -> dict:
    started = client.post("/ai/assistant/profile", json={"provider": "openai", **body})
    assert started.status_code == 200, started.text
    return client.get(f"/ai/assistant/tasks/{started.json()['id']}").json()


def test_the_profile_of_a_file_flags_its_mostly_empty_column(admin_client, monkeypatch, tmp_path):
    path = tmp_path / "customers.csv"
    CUSTOMERS.write_csv(path)
    prompts = _recorder(monkeypatch)

    task = _profile(admin_client, file=str(path), send_values=False)

    assert (task["kind"], task["status"], task["outcome"]) == ("profile", "done", "answer")
    columns = {c["name"]: c for c in task["profile"]["columns"]}
    assert task["profile"]["rows"] == 5 and columns["notes"]["empty"] == 4 and columns["city"]["distinct"] == 3
    assert [(f["kind"], f["column"]) for f in task["flags"]] == [("mostly_empty", "notes")]
    assert [q["text"] for q in task["questions"]] == QUESTIONS
    assert task["sentence"] == "customers.csv has 5 rows and 3 columns. 1 thing looks off."
    assert task["sent"] == {
        "level": "structure",
        "sources": [{"name": "customers.csv", "kind": "file", "columns": 3, "rows_sampled": 0, "columns_kept_back": 0}],
        "facts": {},
        "calls": ["profile"],
    }
    sent = "\n".join(prompts)
    assert "`notes` is mostly empty." in sent and "spend (Float64)" in sent
    assert not [canary for canary in CANARIES if canary in sent]


def test_with_values_off_the_on_device_model_is_sent_no_cell_either(admin_client, monkeypatch, tmp_path):
    path = tmp_path / "customers.csv"
    CUSTOMERS.write_csv(path)
    prompts: list[str] = []

    class OnDevice:
        name, model = "local", "on-device"

        async def chat(self, messages, **kwargs):
            prompts.extend(str(m.content) for m in messages)
            reply = json.dumps({"summary": "Each row is a customer with a city and a spend.", "questions": QUESTIONS})
            return ChatResponse(model=self.model, content=reply)

    monkeypatch.setattr(routes, "resolve", lambda *args, **kwargs: OnDevice())

    task = _profile(admin_client, file=str(path), send_values=False, provider="local")

    assert (task["provider"], task["outcome"], task["sent"]["level"]) == ("local", "answer", "structure")
    sent = "\n".join(prompts)
    assert "spend (Float64)" in sent and not [canary for canary in CANARIES if canary in sent]


def test_a_restricted_column_of_a_catalog_table_reaches_no_prompt_and_none_left_means_no_call(
    admin_client, monkeypatch
):
    world = build_world(owner_id=1)
    try:
        say(world.field("orders", "card_number"), "confidentiality", "restricted")
        prompts = _recorder(monkeypatch)

        task = _profile(admin_client, table_id=world.orders_id, send_values=True)

        sent = "\n".join(prompts)
        assert task["outcome"] == "answer" and "West" in sent
        assert "card_number" not in sent and "CARDVAL" not in sent
        assert {c["name"]: c["kept_back"] for c in task["profile"]["columns"]}["card_number"] is True
        calls = len(prompts)

        say(world.dataset("orders"), "confidentiality", "restricted")
        whole = _profile(admin_client, table_id=world.orders_id)

        assert (whole["outcome"], whole["reason"], whole["summary"]) == ("answer", "kept_from_ai", None)
        assert len(prompts) == calls
    finally:
        drop_world(world)


def test_a_summary_that_states_a_number_the_model_was_not_sent_is_dropped():
    given = (
        "## Table\n`orders.csv`: 1,200 rows\n## Columns\n- amount (Float64): 4 empty\n"
        "## What looks off\n- `note` is empty in 80% of rows (960 of 1,200)."
    )
    invented = json.dumps({"summary": "About 1,150 orders, mostly from Qorvath.", "questions": QUESTIONS})
    grounded = json.dumps({"summary": "1200 orders; the note is empty in 80% of them.", "questions": QUESTIONS})

    assert profile._words(invented, given) == (None, QUESTIONS)
    assert profile._words(grounded, given) == ("1200 orders; the note is empty in 80% of them.", QUESTIONS)


def test_a_key_role_that_repeats_by_design_is_not_flagged_but_a_repeated_primary_key_is(admin_client, monkeypatch):
    world = build_world(owner_id=1)
    try:
        _recorder(monkeypatch)
        say(world.field("orders", "customer_id"), "role", "key")

        pointing = _profile(admin_client, table_id=world.orders_id)

        assert pointing["outcome"] == "answer"
        assert not [f for f in pointing["flags"] if f["kind"] == "key_repeats"]

        say(world.dataset("orders"), "primary_key", ["customer_id"])
        keyed = _profile(admin_client, table_id=world.orders_id)

        repeats = [f for f in keyed["flags"] if f["kind"] == "key_repeats"]
        assert [f["column"] for f in repeats] == ["customer_id"]
        assert "the key in the table's semantic model" in repeats[0]["text"]
    finally:
        drop_world(world)


def test_a_summary_that_puts_a_real_number_on_another_column_is_dropped():
    given = (
        "## Table\n`customers.csv`: 1,000 rows\n## Columns\n- customer_id (Int64): 0 empty; 1,000 different\n"
        "- email (String): 211 empty; 789 different\n"
        "## What looks off\n- `email` is empty in 21% of rows (211 of 1,000)."
    )
    misplaced = json.dumps({"summary": "customer_id is empty in 211 of the 1000 rows.", "questions": QUESTIONS})
    placed = json.dumps({"summary": "Of 1000 customers, 211 have no email.", "questions": QUESTIONS})

    assert profile._words(misplaced, given) == (None, QUESTIONS)
    assert profile._words(placed, given) == ("Of 1000 customers, 211 have no email.", QUESTIONS)
