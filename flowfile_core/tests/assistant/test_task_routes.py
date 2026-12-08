"""The flow behind an answer opens as an unregistered draft holding the answer's nodes; a verdict is kept on the task
and listed with the caller's own tasks."""

import uuid
from pathlib import Path

import polars as pl
import pytest
from fastapi.testclient import TestClient

from flowfile_core import flow_file_handler, main
from flowfile_core.ai.local_model import code_build
from flowfile_core.assistant import retention, tasks
from flowfile_core.auth.jwt import get_current_active_user
from flowfile_core.auth.models import User as AuthUser
from flowfile_core.configs.settings import FEATURE_FLAG_AI
from flowfile_core.database.connection import get_db_context
from flowfile_core.database.models import FlowRegistration, User
from flowfile_core.notebook.runner import install_notebook_runner


@pytest.fixture(autouse=True)
def _ai_on():
    install_notebook_runner()
    original = FEATURE_FLAG_AI.value
    FEATURE_FLAG_AI.set(True)
    yield
    FEATURE_FLAG_AI.set(original)


@pytest.fixture
def client():
    main.app.dependency_overrides[get_current_active_user] = lambda: AuthUser(id=1, username="local_user")
    try:
        yield TestClient(main.app)
    finally:
        main.app.dependency_overrides.pop(get_current_active_user, None)


def _task(owner_id: int, question: str, *, code: str | None = None, payload: dict | None = None) -> str:
    with get_db_context() as db:
        request = {"question": question}
        task = tasks.create(db, owner_id=owner_id, kind="ask", request=request, provider=None, model=None)
        task_id, task_uuid = task.id, task.task_uuid
    tasks.finish(
        task_id,
        outcome="answer",
        state={"sentence": f"{question} answered.", "label": "new"},
        result=None,
        code=code,
        payload=payload,
        tables=[],
    )
    return task_uuid


def test_the_opened_draft_holds_the_nodes_of_the_answers_code(client, tmp_path):
    path = tmp_path / "sales.csv"
    pl.DataFrame({"city": ["Qorvath", "Lindmere"], "amount": [4.5, 2.0]}).write_csv(path)
    code = (
        f"import flowfile as ff\nsales = ff.read_csv({str(path)!r})\n"
        'answer = sales.group_by(["city"]).agg(ff.col("amount").sum().alias("total")).sort(["total"])\n'
    )
    built = code_build.interpret_script(code, user_id=1, flow_id=0, ceiling=0)
    assert built.error is None, built.error
    task_uuid = _task(1, "Total per city?", code=code, payload=built.flowfile_data)

    opened = client.post(f"/ai/assistant/tasks/{task_uuid}/open")

    assert opened.status_code == 200, opened.text
    flow_id = opened.json()["flow_id"]
    flow = flow_file_handler.get_flow(flow_id, 1)
    try:
        assert flow is not None
        wanted = sorted(node["type"] for node in built.flowfile_data["nodes"])
        assert wanted == ["group_by", "read", "sort"]
        assert sorted(node.node_type for node in flow.nodes) == wanted
        assert flow.flow_settings.source_registration_id is None
        with get_db_context() as db:
            assert db.query(FlowRegistration).filter_by(flow_path=flow.flow_settings.path).count() == 0
        assert client.post(f"/ai/assistant/tasks/{_task(1, 'No flow?')}/open").status_code == 404
    finally:
        saved = Path(flow.flow_settings.path) if flow is not None else None
        flow_file_handler.delete_flow(flow_id, 1)
        if saved is not None:
            saved.unlink(missing_ok=True)


def test_a_verdict_is_kept_on_the_task_and_listed(client):
    with get_db_context() as db:
        name = f"assistant_{uuid.uuid4().hex[:10]}"
        other = User(username=name, email=f"{name}@example.com", hashed_password="x", must_change_password=False)
        db.add(other)
        db.commit()
        other_id = other.id
    try:
        judged = _task(1, "Which city sold most?")
        newer = _task(1, "How many orders?")
        theirs = _task(other_id, "Someone else's question?")

        given = client.post(
            f"/ai/assistant/tasks/{judged}/verdict", json={"verdict": "not_right", "note": "wrong period"}
        )

        assert given.status_code == 200, given.text
        assert given.json()["verdict"]["verdict"] == "not_right"
        listed = client.get("/ai/assistant/tasks").json()
        ids = [row["id"] for row in listed]
        assert theirs not in ids
        assert ids.index(newer) < ids.index(judged)
        row = listed[ids.index(judged)]
        assert (row["verdict"]["verdict"], row["verdict"]["note"]) == ("not_right", "wrong period")
        assert listed[ids.index(newer)]["verdict"] is None
        assert client.post(f"/ai/assistant/tasks/{judged}/verdict", json={"verdict": "maybe"}).status_code == 422
        assert client.post(f"/ai/assistant/tasks/{theirs}/verdict", json={"verdict": "right"}).status_code == 404
    finally:
        with get_db_context() as db:
            retention.delete_for_user(db, other_id)
            db.query(User).filter_by(id=other_id).delete()
            db.commit()
