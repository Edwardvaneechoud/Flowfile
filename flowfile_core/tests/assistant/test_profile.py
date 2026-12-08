"""What's in a file, through the route, on the session's worker, with a recorder at the provider."""

import json
from types import SimpleNamespace

import polars as pl
import pytest
from fastapi.testclient import TestClient

from flowfile_core import main
from flowfile_core.ai.providers import _litellm_base
from flowfile_core.auth.jwt import get_current_active_user
from flowfile_core.auth.models import User
from flowfile_core.configs.settings import FEATURE_FLAG_AI
from flowfile_core.notebook.runner import install_notebook_runner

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
    install_notebook_runner()
    original = FEATURE_FLAG_AI.value
    FEATURE_FLAG_AI.set(True)
    monkeypatch.setenv("OPENAI_API_KEY", "sk-test")
    monkeypatch.delenv("FLOWFILE_AI_SEND_DATA", raising=False)
    main.app.dependency_overrides[get_current_active_user] = lambda: User(id=1, username="local_user")
    yield
    main.app.dependency_overrides.pop(get_current_active_user, None)
    FEATURE_FLAG_AI.set(original)


def test_the_profile_of_a_file_flags_its_mostly_empty_column(monkeypatch, tmp_path):
    path = tmp_path / "customers.csv"
    CUSTOMERS.write_csv(path)
    prompts: list[str] = []

    async def acompletion(**kwargs):
        prompts.extend(str(m.get("content")) for m in kwargs["messages"])
        reply = json.dumps({"summary": "Each row is a customer with a city and a spend.", "questions": QUESTIONS})
        message = SimpleNamespace(content=reply, tool_calls=None)
        return SimpleNamespace(choices=[SimpleNamespace(message=message, finish_reason="stop")], usage=None)

    monkeypatch.setattr(_litellm_base, "_lazy_litellm", lambda: SimpleNamespace(acompletion=acompletion))
    client = TestClient(main.app)

    started = client.post("/ai/assistant/profile", json={"provider": "openai", "file": str(path), "send_values": False})
    assert started.status_code == 200, started.text
    task = client.get(f"/ai/assistant/tasks/{started.json()['id']}").json()

    assert (task["kind"], task["status"], task["outcome"]) == ("profile", "done", "answer")
    columns = {c["name"]: c for c in task["profile"]["columns"]}
    assert task["profile"]["rows"] == 5 and columns["notes"]["empty"] == 4 and columns["city"]["distinct"] == 3
    assert [(f["kind"], f["column"]) for f in task["flags"]] == [("mostly_empty", "notes")]
    assert [q["text"] for q in task["questions"]] == QUESTIONS
    assert task["sentence"] == "customers.csv has 5 rows and 3 columns. 1 thing looks off."
    sent = "\n".join(prompts)
    assert "`notes` is mostly empty." in sent and "spend (Float64)" in sent
    assert not [canary for canary in CANARIES if canary in sent]
