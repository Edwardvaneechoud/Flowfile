"""The record every AI place writes: a verdict on an answer keeps it a year, a verdict elsewhere keeps nothing longer,
a verdict can be taken back and a record forgotten, only its owner reads, judges or forgets it, the list holds the
caller's answers and flow changes newest first a page at a time, an accepted or rejected
change is noted on it, expired rows are swept at most once an hour as rows are written, and a row left running for
longer than every clock is closed at startup, while a younger one, maybe another core's, is not."""

import json
import time
import uuid
from datetime import UTC, datetime, timedelta

import pytest

from flowfile_core.ai import diff as diff_module
from flowfile_core.ai import record
from flowfile_core.database.connection import get_db_context
from flowfile_core.database.models import ASSISTANT_CONTENT_DAYS, AssistantScratchFlow, AssistantTask, User
from tests.conftest import _client_as


def _now() -> datetime:
    return datetime.now(UTC).replace(tzinfo=None)


def _record(owner_id: int, *, kind: str = "ask", done: bool = True, **finished) -> tuple[int, str]:
    with get_db_context() as db:
        row = record.create(db, owner_id=owner_id, kind=kind, request={"question": "?"}, provider=None, model=None)
        row_id, row_uuid = row.id, row.task_uuid
    if done:
        record.finish_state(row_id, row_uuid, outcome="answer", state=finished.pop("state", {}), **finished)
    return row_id, row_uuid


@pytest.fixture
def other_user():
    with get_db_context() as db:
        name = f"record_{uuid.uuid4().hex[:10]}"
        user = User(username=name, email=f"{name}@example.com", hashed_password="x", must_change_password=False)
        db.add(user)
        db.commit()
        user_id = user.id
    yield user_id
    with get_db_context() as db:
        record.delete_for_user(db, user_id)
        db.query(User).filter_by(id=user_id).delete()
        db.commit()


def test_a_verdict_keeps_an_answer_and_its_flow_a_year_and_leaves_a_chat_replys_expiry(admin_client):
    flow = ("answer = orders.count()", {"nodes": []}, [{"path": "/data/orders.csv"}])
    judged_id, judged = _record(1, flow=flow, state={"judged_before_rerun": True})
    chat_id, chat = _record(1, kind="chat")
    with get_db_context() as db:
        chat_expiry = db.get(AssistantTask, chat_id).expires_at

    given = admin_client.post(f"/ai/records/{judged}/verdict", json={"verdict": "right", "note": "checked"})
    chat_given = admin_client.post(f"/ai/records/{chat}/verdict", json={"verdict": "right"})

    assert given.status_code == 200, given.text
    assert chat_given.json()["verdict"]["verdict"] == "right"
    with get_db_context() as db:
        row, chat_row = db.get(AssistantTask, judged_id), db.get(AssistantTask, chat_id)
        assert (row.verdict, row.verdict_note) == ("right", "checked")
        assert row.expires_at - row.verdict_at == timedelta(days=record.KEPT_DAYS)
        assert "judged_before_rerun" not in json.loads(row.state_json)
        [kept] = db.query(AssistantScratchFlow).filter_by(task_id=judged_id).all()
        assert (kept.kept_by, kept.expires_at) == ("verdict", row.expires_at)
        assert row.case_json is None
        assert (chat_row.verdict, chat_row.expires_at) == ("right", chat_expiry)


def test_a_verdict_taken_back_keeps_the_answer_no_longer_and_a_forgotten_record_leaves_nothing(admin_client):
    row_id, mine = _record(1, flow=("answer = orders.count()", {"nodes": []}, []))
    assert admin_client.post(f"/ai/records/{mine}/verdict", json={"verdict": "right"}).status_code == 200

    taken_back = admin_client.post(f"/ai/records/{mine}/verdict", json={"verdict": None})

    assert taken_back.status_code == 200 and taken_back.json()["verdict"] is None
    with get_db_context() as db:
        row = db.get(AssistantTask, row_id)
        assert row.expires_at == row.created_at + timedelta(days=ASSISTANT_CONTENT_DAYS)
        [flow] = db.query(AssistantScratchFlow).filter_by(task_id=row_id).all()
        assert (flow.kept_by, flow.expires_at) == (None, row.expires_at)

    assert admin_client.delete(f"/ai/records/{mine}").status_code == 204
    with get_db_context() as db:
        assert db.get(AssistantTask, row_id) is None
        assert db.query(AssistantScratchFlow).filter_by(task_id=row_id).count() == 0


def test_another_persons_record_answers_404_on_every_route(admin_client, other_user):
    _, theirs = _record(other_user)
    _, mine = _record(1)

    assert admin_client.get(f"/ai/records/{mine}").json()["id"] == mine
    assert admin_client.get(f"/ai/records/{theirs}").status_code == 404
    assert admin_client.post(f"/ai/records/{theirs}/verdict", json={"verdict": "right"}).status_code == 404
    assert admin_client.delete(f"/ai/records/{theirs}").status_code == 404
    assert admin_client.delete(f"/ai/records/{uuid.uuid4()}").status_code == 404
    assert record.read(other_user, theirs)["verdict"] is None


def test_the_list_holds_the_callers_answers_and_flow_changes_newest_first_a_page_at_a_time(other_user):
    oldest_answer = _record(other_user)[1]
    _record(other_user, kind="chat")
    flow_change = _record(other_user, kind="agent")[1]
    profile = _record(other_user, kind="profile")[1]
    someone_elses = _record(1)[1]
    signed_in = _client_as(other_user, f"lister_{other_user}", is_admin=False)
    client = next(signed_in)
    try:
        first = client.get("/ai/records", params={"limit": 2}).json()
        rest = client.get("/ai/records", params={"limit": 2, "before": flow_change}).json()
        not_theirs = client.get("/ai/records", params={"before": someone_elses}).json()
    finally:
        signed_in.close()

    assert ([line["id"] for line in first["records"]], first["more"]) == ([profile, flow_change], True)
    assert ([line["id"] for line in rest["records"]], rest["more"]) == ([oldest_answer], False)
    assert not_theirs == {"records": [], "more": False}


def test_rejecting_a_staged_change_is_noted_on_the_record_that_holds_it(admin_client):
    diff_id = diff_module.register_diff(diff_module.GraphDiff(session_id="record", flow_id=1, user_id=1))
    held_id, held = _record(1, diff_id=diff_id)
    try:
        assert admin_client.post(f"/ai/diff/{diff_id}/reject").status_code == 200

        assert record.read(1, held)["change"]["action"] == "rejected"
        record.note_change("no-record-holds-this", "accepted")
    finally:
        diff_module.clear_for_tests()


def test_writing_a_record_sweeps_expired_rows_at_most_once_an_hour(monkeypatch):
    def expired() -> int:
        row_id, _ = _record(1, done=False)
        with get_db_context() as db:
            db.get(AssistantTask, row_id).expires_at = _now() - timedelta(minutes=1)
            db.commit()
        return row_id

    def present(row_id: int) -> bool:
        with get_db_context() as db:
            return db.get(AssistantTask, row_id) is not None

    first = expired()
    monkeypatch.setattr(record, "_last_sweep", None)
    _record(1, done=False)
    assert not present(first)

    second = expired()
    _record(1, done=False)
    assert present(second)

    monkeypatch.setattr(record, "_last_sweep", time.monotonic() - record.SWEEP_EVERY_SECONDS - 1)
    _record(1, done=False)
    assert not present(second)


def test_at_startup_only_a_record_queued_or_running_for_longer_than_every_clock_is_closed():
    old_queued_id, _ = _record(1, done=False)
    old_running_id, _ = _record(1, done=False)
    queued_id, _ = _record(1, done=False)
    running_id, _ = _record(1, done=False)
    done_id, _ = _record(1)
    long_ago = _now() - record.STALE_AFTER - timedelta(minutes=1)
    with get_db_context() as db:
        db.get(AssistantTask, old_queued_id).created_at = long_ago
        old_running = db.get(AssistantTask, old_running_id)
        old_running.status, old_running.started_at = "running", long_ago
        running = db.get(AssistantTask, running_id)
        running.status, running.created_at, running.started_at = "running", long_ago, _now()
        db.commit()

    record.close_interrupted()

    with get_db_context() as db:
        for row_id in (old_queued_id, old_running_id):
            row = db.get(AssistantTask, row_id)
            assert (row.status, row.error_code, row.error_message) == ("failed", "interrupted", record.INTERRUPTED)
        statuses = {row_id: db.get(AssistantTask, row_id).status for row_id in (queued_id, running_id, done_id)}
        assert statuses == {queued_id: "queued", running_id: "running", done_id: "done"}


def test_an_agent_run_past_the_request_clock_but_within_its_own_still_reads_as_running():
    agent_id, _ = _record(1, kind="agent", done=False)
    ask_id, _ = _record(1, done=False)
    a_while_ago = _now() - record.STALE_AFTER - timedelta(minutes=1)
    with get_db_context() as db:
        for row_id in (agent_id, ask_id):
            row = db.get(AssistantTask, row_id)
            row.status, row.created_at, row.started_at = "running", a_while_ago, a_while_ago
        db.commit()

    with get_db_context() as db:
        assert record.status_of(db.get(AssistantTask, agent_id))[0] == "running"
        assert record.status_of(db.get(AssistantTask, ask_id))[1] == "interrupted"

    record.close_interrupted()

    with get_db_context() as db:
        assert db.get(AssistantTask, agent_id).status == "running"
        assert db.get(AssistantTask, ask_id).error_code == "interrupted"


def test_a_late_write_for_a_forgotten_record_changes_nothing_on_the_record_that_took_its_id(admin_client):
    from flowfile_core.ai import place_record
    from flowfile_core.assistant import tasks

    gone_id, gone = _record(1, done=False)
    assert admin_client.delete(f"/ai/records/{gone}").status_code == 204
    new_id, new = _record(1, state={"sentence": "the new answer"})
    with get_db_context() as db:
        db.query(AssistantTask).filter_by(id=new_id).update({AssistantTask.id: gone_id})
        db.commit()
    late = place_record.Opened(gone_id, gone)

    record.start(gone_id, gone)
    record.finish_state(gone_id, gone, outcome="abstain", state={"sentence": "late"}, diff_id="late", flow=("x", {}, []))
    place_record.close_record(late, outcome="abstain", sent=record.Sent(), usage={})
    place_record.fail_record(late, "internal", "late")
    tasks.keep_rerun(late, outcome="abstain", state={"sentence": "late rerun"}, result={"rows": []})

    with get_db_context() as db:
        row = db.get(AssistantTask, gone_id)
        assert (row.task_uuid, row.status, row.outcome, row.diff_id) == (new, "done", "answer", None)
        assert json.loads(row.state_json)["sentence"] == "the new answer" and row.result_json is None
        assert db.query(AssistantScratchFlow).filter_by(task_id=gone_id).count() == 0
