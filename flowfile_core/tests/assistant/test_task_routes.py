"""The flow behind an answer opens as an unregistered draft holding the answer's nodes, laid out; a verdict is kept on
the task and listed with the caller's own tasks; My answers lists the assistant's own rows only, and every assistant
route reads another AI place's row as missing; a paste task reads back the parts it did not translate; the contract's
strings are checked when a task is written; a task left running by a stopped process reads as failed, and one past its
expiry as gone."""

from datetime import UTC, datetime, timedelta
from pathlib import Path

import polars as pl
import pytest

from flowfile_core import flow_file_handler
from flowfile_core.ai import byok, call, record
from flowfile_core.ai.local_model import code_build
from flowfile_core.assistant import ask, contract, fix_run, paste_flow, profile, tasks
from flowfile_core.database.connection import get_db_context
from flowfile_core.database.models import AssistantTask, FlowRegistration
from tests.conftest import _client_as


def _task(owner_id: int, question: str, *, code: str | None = None, payload: dict | None = None) -> str:
    with get_db_context() as db:
        request = {"question": question}
        task = tasks.create(db, owner_id=owner_id, kind="ask", request=request, provider=None, model=None)
        task_id, task_uuid = tasks.opened(task), task.task_uuid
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


def test_the_opened_draft_holds_the_nodes_of_the_answers_code(admin_client, tmp_path):
    path = tmp_path / "sales.csv"
    pl.DataFrame({"city": ["Qorvath", "Lindmere"], "amount": [4.5, 2.0]}).write_csv(path)
    code = (
        f"import flowfile as ff\nsales = ff.read_csv({str(path)!r})\n"
        'answer = sales.group_by(["city"]).agg(ff.col("amount").sum().alias("total")).sort(["total"])\n'
    )
    built = code_build.interpret_script(code, user_id=1, flow_id=0, ceiling=0)
    assert built.error is None, built.error
    task_uuid = _task(1, "Total per city?", code=code, payload=built.flowfile_data)

    opened = admin_client.post(f"/ai/assistant/tasks/{task_uuid}/open")

    assert opened.status_code == 200, opened.text
    flow_id = opened.json()["flow_id"]
    flow = flow_file_handler.get_flow(flow_id, 1)
    try:
        assert flow is not None
        wanted = sorted(node["type"] for node in built.flowfile_data["nodes"])
        assert wanted == ["group_by", "read", "sort"]
        assert sorted(node.node_type for node in flow.nodes) == wanted
        x = {node.node_type: node.setting_input.pos_x for node in flow.nodes}
        assert x["read"] < x["group_by"] < x["sort"]
        assert flow.flow_settings.source_registration_id is None
        with get_db_context() as db:
            assert db.query(FlowRegistration).filter_by(flow_path=flow.flow_settings.path).count() == 0
        assert admin_client.post(f"/ai/assistant/tasks/{_task(1, 'No flow?')}/open").status_code == 404
    finally:
        saved = Path(flow.flow_settings.path) if flow is not None else None
        flow_file_handler.delete_flow(flow_id, 1)
        if saved is not None:
            saved.unlink(missing_ok=True)


def test_a_verdict_is_kept_on_the_task_and_listed(admin_client, new_user):
    with get_db_context() as db:
        other_id = new_user(db)
        db.commit()
    judged = _task(1, "Which city sold most?")
    newer = _task(1, "How many orders?")
    theirs = _task(other_id, "Someone else's question?")

    given = admin_client.post(
        f"/ai/assistant/tasks/{judged}/verdict", json={"verdict": "not_right", "note": "wrong period"}
    )

    assert given.status_code == 200, given.text
    assert given.json()["verdict"]["verdict"] == "not_right"
    listed = admin_client.get("/ai/assistant/tasks").json()
    ids = [row["id"] for row in listed]
    assert theirs not in ids
    assert ids.index(newer) < ids.index(judged)
    row = listed[ids.index(judged)]
    assert (row["verdict"]["verdict"], row["verdict"]["note"]) == ("not_right", "wrong period")
    assert listed[ids.index(newer)]["verdict"] is None
    assert admin_client.post(f"/ai/assistant/tasks/{judged}/verdict", json={"verdict": "maybe"}).status_code == 422
    assert admin_client.post(f"/ai/assistant/tasks/{theirs}/verdict", json={"verdict": "right"}).status_code == 404


def test_my_answers_lists_answers_only_and_another_ai_places_row_reads_as_missing(new_user):
    with get_db_context() as db:
        owner = new_user(db)
        db.commit()
    answer = _task(owner, "How many orders?")
    with get_db_context() as db:
        chats = [
            record.create(db, owner_id=owner, kind="chat", request={"message": f"hi {n}"}, provider=None, model=None)
            for n in range(50)
        ]
        chat = chats[-1].task_uuid
    signed_in = _client_as(owner, f"chatter_{owner}", is_admin=False)
    client = next(signed_in)
    try:
        listed = client.get("/ai/assistant/tasks").json()
        answers = [
            client.get(f"/ai/assistant/tasks/{chat}"),
            client.post(f"/ai/assistant/tasks/{chat}/open"),
            client.post(f"/ai/assistant/tasks/{chat}/rerun"),
            client.post(f"/ai/assistant/tasks/{chat}/verdict", json={"verdict": "right"}),
            client.get(f"/ai/assistant/tasks/{chat}/knowledge"),
        ]
    finally:
        signed_in.close()

    assert [row["id"] for row in listed] == [answer]
    assert [a.status_code for a in answers] == [404, 404, 404, 404, 404]


def test_run_again_keeps_a_verdict_and_says_it_was_given_before_the_run(admin_client):
    judged, unjudged = _task(1, "Total amount?"), _task(1, "How many orders?")
    assert tasks.set_verdict(1, judged, "right", None)
    with get_db_context() as db:
        rows = db.query(AssistantTask).filter(AssistantTask.task_uuid.in_([judged, unjudged])).all()
        ids = {row.task_uuid: tasks.opened(row) for row in rows}
    for task_uuid in (judged, unjudged):
        tasks.keep_rerun(ids[task_uuid], outcome="answer", state={"sentence": "amount is 12."}, result=None)

    read = admin_client.get(f"/ai/assistant/tasks/{judged}").json()
    other = admin_client.get(f"/ai/assistant/tasks/{unjudged}").json()

    assert (read["sentence"], read["verdict"]["verdict"]) == ("amount is 12.", "right")
    assert read["judged_before_rerun"] is True
    assert other["sentence"] == "amount is 12." and "judged_before_rerun" not in other


def test_a_paste_task_reads_back_the_parts_it_did_not_translate(admin_client):
    with get_db_context() as db:
        request = {"question": "Make a flow from: SELECT 1"}
        task = tasks.create(db, owner_id=1, kind="paste_flow", request=request, provider=None, model=None)
        task_id, task_uuid = tasks.opened(task), task.task_uuid
    left_out = ["the nightly refresh by the report job; schedule the flow for it"]
    state = {"message": "Staged 2 nodes for review.", "not_translated": left_out}
    tasks.finish(task_id, outcome="proposed", state=state, result=None)

    read = admin_client.get(f"/ai/assistant/tasks/{task_uuid}").json()

    assert read["kind"] in contract.TASK_KINDS and read["outcome"] in contract.OUTCOMES
    assert read["not_translated"] == left_out


def test_a_kind_an_outcome_or_a_reason_the_contract_does_not_list_is_refused_before_anything_is_written():
    with get_db_context() as db:
        before = db.query(AssistantTask).count()
        with pytest.raises(ValueError, match="kind"):
            tasks.create(db, owner_id=1, kind="asks", request={"question": "?"}, provider=None, model=None)
        assert db.query(AssistantTask).count() == before
    task_uuid = _task(1, "Kept as it was?")
    with get_db_context() as db:
        task_id = tasks.opened(db.query(AssistantTask).filter_by(task_uuid=task_uuid).one())
    with pytest.raises(ValueError, match="outcome"):
        tasks.finish(task_id, outcome="answered", state={}, result=None)
    with pytest.raises(ValueError, match="reason"):
        tasks.finish(task_id, outcome="abstain", state={"reason": "too_slow"}, result=None)
    with pytest.raises(ValueError, match="error code"):
        tasks.fail(task_id, "crashed", "boom")
    assert tasks.read(1, task_uuid)["outcome"] == "answer"
    kept = set(ask.REASONS) | set(profile.REASONS) | set(fix_run.REASONS) | set(paste_flow.REASONS)
    assert kept <= contract.REASONS


def test_with_no_provider_set_up_an_ask_answers_the_one_not_set_up_body(admin_client, monkeypatch, tmp_path):
    monkeypatch.setattr(call, "_local_status", lambda: (False, True))
    for name in ("openai", *call.PROVIDERS):
        for variable in byok._PROVIDER_ENV_VARS.get(name, ()):
            monkeypatch.delenv(variable, raising=False)
    path = tmp_path / "sales.csv"
    pl.DataFrame({"city": ["Qorvath"], "amount": [4.5]}).write_csv(path)

    for provider in ("openai", None):
        answered = admin_client.post(
            "/ai/assistant/ask", json={"question": "Total?", "files": [str(path)], "provider": provider}
        )

        assert answered.status_code == 409, answered.text
        detail = answered.json()["detail"]
        assert (detail["code"], detail["message"]) == ("AI_NOT_SET_UP", call.NOT_SET_UP)
        assert isinstance(detail["local_available"], bool)


def test_a_task_left_running_by_a_stopped_process_reads_as_failed_and_one_past_its_expiry_as_gone(new_user):
    now = datetime.now(UTC).replace(tzinfo=None)
    with get_db_context() as db:
        owner = new_user(db)
        db.commit()
        running, fresh, expired = (
            tasks.create(db, owner_id=owner, kind="ask", request={"question": question}, provider=None, model=None)
            for question in ("Still going?", "Just asked?", "Long ago?")
        )
        running.status, running.created_at = "running", now - tasks.STOPPED_AFTER - timedelta(minutes=1)
        expired.expires_at = now - timedelta(minutes=1)
        db.commit()
        running_id, fresh_id, expired_id = running.task_uuid, fresh.task_uuid, expired.task_uuid
    # the list shows the newest rows only, so rows other tests wrote for user 1 would push an older one off it
    signed_in = _client_as(owner, "stopped_task_owner", is_admin=False)
    client = next(signed_in)
    try:
        stopped = client.get(f"/ai/assistant/tasks/{running_id}").json()

        assert (stopped["status"], stopped["error_code"], stopped["error_message"]) == (
            "failed",
            "interrupted",
            tasks.INTERRUPTED,
        )
        assert client.get(f"/ai/assistant/tasks/{fresh_id}").json()["status"] == "queued"
        listed = {row["id"]: row["status"] for row in client.get("/ai/assistant/tasks").json()}
        assert listed[running_id] == "failed" and expired_id not in listed
        assert client.get(f"/ai/assistant/tasks/{expired_id}").status_code == 404
    finally:
        signed_in.close()
