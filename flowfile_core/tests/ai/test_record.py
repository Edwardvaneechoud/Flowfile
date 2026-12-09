"""The record every AI place writes: a verdict keeps it a year with what it read, only its owner reads or judges it,
an accepted or rejected change is noted on it, expired rows are swept at most once an hour as rows are written, and a
row left running for longer than every clock is closed at startup, while a younger one, maybe another core's, is not."""

import json
import time
import uuid
from datetime import UTC, datetime, timedelta

import polars as pl
import pytest

from flowfile_core.ai import diff as diff_module
from flowfile_core.ai import record
from flowfile_core.database.connection import get_db_context
from flowfile_core.database.models import AssistantScratchFlow, AssistantTask, CatalogTable, User


def _now() -> datetime:
    return datetime.now(UTC).replace(tzinfo=None)


def _record(owner_id: int, *, done: bool = True, **finished) -> tuple[int, str]:
    with get_db_context() as db:
        row = record.create(db, owner_id=owner_id, kind="ask", request={"question": "?"}, provider=None, model=None)
        row_id, row_uuid = row.id, row.task_uuid
    if done:
        record.finish_state(row_id, outcome="answer", state=finished.pop("state", {}), **finished)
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


def test_a_verdict_keeps_the_record_and_its_flow_a_year_and_writes_what_it_read(admin_client, tmp_path):
    path = tmp_path / "orders"
    pl.DataFrame({"region": ["north"], "amount": [2.0], "unused": [1]}).write_delta(path)
    pl.DataFrame({"region": ["south"], "amount": [3.0], "unused": [2]}).write_delta(path, mode="append")
    columns = [{"name": n, "dtype": t} for n, t in (("region", "String"), ("amount", "Float64"), ("unused", "Int64"))]
    with get_db_context() as db:
        table = CatalogTable(name=f"orders_{uuid.uuid4().hex[:8]}", owner_id=1, file_path=str(path))
        table.schema_json = json.dumps(columns)
        db.add(table)
        db.commit()
        table_id = table.id
    code = 'answer = orders.group_by("region").agg(ff.col("amount").sum().alias("total"))'
    sources = [{"table_id": table_id, "name": "orders"}, {"path": "/data/sales.csv"}]
    judged_id, judged = _record(1, flow=(code, {"nodes": []}, sources))
    unjudged_id, _ = _record(1)
    try:
        given = admin_client.post(f"/ai/records/{judged}/verdict", json={"verdict": "right", "note": "checked"})

        assert given.status_code == 200, given.text
        assert given.json()["verdict"]["verdict"] == "right"
        with get_db_context() as db:
            row, other = db.get(AssistantTask, judged_id), db.get(AssistantTask, unjudged_id)
            assert (row.verdict, row.verdict_note) == ("right", "checked")
            assert row.expires_at - row.verdict_at == timedelta(days=record.KEPT_DAYS)
            assert other.verdict is None and other.expires_at < _now() + timedelta(days=31)
            [flow] = db.query(AssistantScratchFlow).filter_by(task_id=judged_id).all()
            assert (flow.kept_by, flow.expires_at) == ("verdict", row.expires_at)
            assert json.loads(row.case_json)["tables"] == [
                {
                    "table_id": table_id,
                    "name": "orders",
                    "path": None,
                    "delta_version": 1,
                    "columns": ["region", "amount"],
                },
                {
                    "table_id": None,
                    "name": None,
                    "path": "/data/sales.csv",
                    "delta_version": None,
                    "columns": ["amount"],
                },
            ]
    finally:
        with get_db_context() as db:
            db.query(CatalogTable).filter_by(id=table_id).delete()
            db.commit()


def test_another_persons_record_answers_404_on_every_route_and_is_not_listed(admin_client, other_user):
    _, mine = _record(1)
    _, theirs = _record(other_user)

    listed = [row["id"] for row in admin_client.get("/ai/records").json()]

    assert mine in listed and theirs not in listed
    assert admin_client.get(f"/ai/records/{mine}").json()["id"] == mine
    assert admin_client.get(f"/ai/records/{theirs}").status_code == 404
    assert admin_client.post(f"/ai/records/{theirs}/verdict", json={"verdict": "right"}).status_code == 404
    assert record.read(other_user, theirs)["verdict"] is None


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
