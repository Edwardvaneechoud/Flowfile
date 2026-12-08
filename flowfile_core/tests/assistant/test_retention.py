"""The assistant's records go with the user and the flow registration they name, and expire on their own clocks."""

import uuid
from datetime import UTC, datetime, timedelta

import pytest

from flowfile_core.assistant import retention
from flowfile_core.catalog.repository import SQLAlchemyCatalogRepository
from flowfile_core.database.connection import get_db_context
from flowfile_core.database.models import (
    AssistantChange,
    AssistantScratchFlow,
    AssistantTask,
    AssistantTaskEvent,
    User,
)


@pytest.fixture
def new_user():
    """Makes users for the test; each, with what the assistant keeps for it, goes after the test."""
    made: list[int] = []

    def make(db) -> int:
        name = f"assistant_{uuid.uuid4().hex[:10]}"
        user = User(username=name, email=f"{name}@example.com", hashed_password="x", must_change_password=False)
        db.add(user)
        db.flush()
        made.append(user.id)
        return user.id

    yield make
    with get_db_context() as db:
        for user_id in made:
            retention.delete_for_user(db, user_id)
            db.query(User).filter_by(id=user_id).delete()
        db.commit()


def _task(db, owner_id: int, **fields) -> int:
    task = AssistantTask(kind="ask", owner_id=owner_id, **fields)
    db.add(task)
    db.flush()
    db.add(AssistantTaskEvent(task_id=task.id, seq=1, type="started"))
    return task.id


def _change(db, owner_id: int, **fields) -> int:
    change = AssistantChange(kind="graph_diff", owner_id=owner_id, payload_json="{}", **fields)
    db.add(change)
    db.flush()
    return change.id


def test_deleting_a_user_and_a_registration_leaves_none_of_their_assistant_rows(admin_client, registration, new_user):
    _, registration_id = registration
    with get_db_context() as db:
        doomed, kept = new_user(db), new_user(db)
        doomed_task = _task(db, doomed)
        db.add(AssistantScratchFlow(owner_id=doomed, task_id=doomed_task, code="x"))
        db.add(AssistantScratchFlow(owner_id=doomed, code="x", kept_by="verdict", expires_at=None))
        parent = _change(db, doomed, task_id=doomed_task, status="applied")
        _change(db, kept, depends_on_change_id=parent)
        applied_for_kept = _change(db, kept, status="applied", applied_by=doomed)
        flow_task = _task(db, kept, registration_id=registration_id)
        _change(db, kept, registration_id=registration_id, task_id=flow_task)
        other_task = _task(db, kept)
        db.commit()

    assert admin_client.delete(f"/auth/users/{doomed}").status_code == 200
    with get_db_context() as db:
        SQLAlchemyCatalogRepository(db).delete_flow(registration_id)

    with get_db_context() as db:
        tasks = db.query(AssistantTask).filter(AssistantTask.owner_id.in_([doomed, kept])).all()
        assert [task.id for task in tasks] == [other_task]
        changes = db.query(AssistantChange).filter(AssistantChange.owner_id.in_([doomed, kept])).all()
        assert [(change.id, change.applied_by) for change in changes] == [(applied_for_kept, None)]
        assert db.query(AssistantTask).filter_by(registration_id=registration_id).count() == 0
        assert db.query(AssistantChange).filter_by(registration_id=registration_id).count() == 0
        assert db.query(AssistantScratchFlow).filter_by(owner_id=doomed).count() == 0
        events = db.query(AssistantTaskEvent.task_id).filter(
            AssistantTaskEvent.task_id.in_([doomed_task, flow_task, other_task])
        )
        assert [task_id for (task_id,) in events] == [other_task]


def test_the_sweep_removes_only_what_is_past_its_expiry(new_user):
    past = datetime.now(UTC).replace(tzinfo=None) - timedelta(minutes=1)
    with get_db_context() as db:
        owner = new_user(db)
        expired = _task(db, owner, expires_at=past)
        answered = _task(db, owner, result_json="[]", result_expires_at=past)
        db.add(AssistantScratchFlow(owner_id=owner, code="x", expires_at=past))
        kept_flow = AssistantScratchFlow(owner_id=owner, code="x", kept_by="verdict", expires_at=past)
        db.add(kept_flow)
        _change(db, owner, expires_at=past)
        applied = _change(db, owner, status="applied", expires_at=past)
        db.commit()
        kept_flow_id = kept_flow.id

    retention.sweep()

    with get_db_context() as db:
        tasks = db.query(AssistantTask).filter_by(owner_id=owner).all()
        assert [(task.id, task.result_json) for task in tasks] == [(answered, None)]
        assert db.query(AssistantTaskEvent).filter_by(task_id=expired).count() == 0
        assert [change.id for change in db.query(AssistantChange).filter_by(owner_id=owner)] == [applied]
        assert [flow.id for flow in db.query(AssistantScratchFlow).filter_by(owner_id=owner)] == [kept_flow_id]
