"""The AI records go with the user who owns them, and expire on their own clocks."""

from datetime import UTC, datetime, timedelta

from flowfile_core.ai import record
from flowfile_core.database.connection import get_db_context
from flowfile_core.database.models import AssistantScratchFlow, AssistantTask


def _task(db, owner_id: int, **fields) -> int:
    task = AssistantTask(kind="ask", owner_id=owner_id, **fields)
    db.add(task)
    db.flush()
    return task.id


def test_deleting_a_user_leaves_none_of_their_ai_records(admin_client, new_user):
    with get_db_context() as db:
        doomed, kept = new_user(db), new_user(db)
        doomed_task = _task(db, doomed)
        db.add(AssistantScratchFlow(owner_id=doomed, task_id=doomed_task, code="x"))
        db.add(AssistantScratchFlow(owner_id=doomed, code="x", kept_by="verdict"))
        other_task = _task(db, kept)
        db.commit()

    assert admin_client.delete(f"/auth/users/{doomed}").status_code == 200

    with get_db_context() as db:
        tasks = db.query(AssistantTask).filter(AssistantTask.owner_id.in_([doomed, kept])).all()
        assert [task.id for task in tasks] == [other_task]
        assert db.query(AssistantScratchFlow).filter_by(owner_id=doomed).count() == 0


def test_the_sweep_removes_only_what_is_past_its_expiry(new_user):
    now = datetime.now(UTC).replace(tzinfo=None)
    past, ahead = now - timedelta(minutes=1), now + timedelta(days=record.KEPT_DAYS)
    with get_db_context() as db:
        owner = new_user(db)
        expired = _task(db, owner, expires_at=past)
        db.add(AssistantScratchFlow(owner_id=owner, task_id=expired, code="x", kept_by="verdict", expires_at=past))
        answered = _task(db, owner, result_json="[]", result_expires_at=past)
        db.add(AssistantScratchFlow(owner_id=owner, code="x", expires_at=past))
        judged = _task(db, owner, verdict="right", expires_at=ahead)
        kept_flow = AssistantScratchFlow(owner_id=owner, task_id=judged, code="x", kept_by="verdict", expires_at=ahead)
        db.add(kept_flow)
        db.commit()
        kept_flow_id = kept_flow.id

    record.sweep()

    with get_db_context() as db:
        tasks = db.query(AssistantTask).filter_by(owner_id=owner).order_by(AssistantTask.id).all()
        assert [(task.id, task.result_json) for task in tasks] == [(answered, None), (judged, None)]
        assert [flow.id for flow in db.query(AssistantScratchFlow).filter_by(owner_id=owner)] == [kept_flow_id]
