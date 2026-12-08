"""How long the assistant's records are kept: the rows that go with a user or a flow registration, and the sweep.

Each row carries its own expiry, written with it (``database.models.ASSISTANT_CONTENT_DAYS`` for a task, a pending
change and the flow behind an answer; a task's result rows until ``result_expires_at``). SQLite enforces no foreign
key here and reuses row ids, so a row that names a deleted user, registration, task or change is deleted, or the
reference cleared where the row outlives it, in the caller's session before its commit.
"""

from __future__ import annotations

from collections.abc import Collection
from datetime import UTC, datetime

from sqlalchemy.orm import Session

from flowfile_core.database.connection import get_db_context
from flowfile_core.database.models import AssistantChange, AssistantScratchFlow, AssistantTask, AssistantTaskEvent


def delete_for_user(db: Session, user_id: int) -> None:
    """Delete the tasks, changes and answer flows ``user_id`` owns; a change they applied for another forgets them."""
    _delete_tasks(db, _ids(db.query(AssistantTask.id).filter(AssistantTask.owner_id == user_id)))
    _delete_changes(db, _ids(db.query(AssistantChange.id).filter(AssistantChange.owner_id == user_id)))
    db.query(AssistantScratchFlow).filter(AssistantScratchFlow.owner_id == user_id).delete(synchronize_session=False)
    db.query(AssistantChange).filter(AssistantChange.applied_by == user_id).update(
        {AssistantChange.applied_by: None}, synchronize_session=False
    )


def delete_for_registration(db: Session, registration_id: int) -> None:
    """Delete the tasks and changes about the flow registered as ``registration_id``."""
    _delete_tasks(db, _ids(db.query(AssistantTask.id).filter(AssistantTask.registration_id == registration_id)))
    _delete_changes(db, _ids(db.query(AssistantChange.id).filter(AssistantChange.registration_id == registration_id)))


def sweep(now: datetime | None = None) -> int:
    """Delete the tasks, unapplied changes and unkept answer flows past their expiry, and clear result rows past
    theirs; answers how many rows were deleted or cleared."""
    now = now or datetime.now(UTC).replace(tzinfo=None)
    with get_db_context() as db:
        removed = _delete_tasks(db, _ids(db.query(AssistantTask.id).filter(AssistantTask.expires_at <= now)))
        removed += _delete_changes(
            db,
            _ids(
                db.query(AssistantChange.id).filter(
                    AssistantChange.status != "applied", AssistantChange.expires_at <= now
                )
            ),
        )
        removed += (
            db.query(AssistantScratchFlow)
            .filter(AssistantScratchFlow.kept_by.is_(None), AssistantScratchFlow.expires_at <= now)
            .delete(synchronize_session=False)
        )
        removed += (
            db.query(AssistantTask)
            .filter(AssistantTask.result_json.isnot(None), AssistantTask.result_expires_at <= now)
            .update({AssistantTask.result_json: None}, synchronize_session=False)
        )
        db.commit()
    return removed


def _ids(query) -> list[int]:
    return [row[0] for row in query]


def _delete_tasks(db: Session, task_ids: Collection[int]) -> int:
    """Delete these tasks with their events and unkept answer flows; a kept answer flow and a change outlive them."""
    if not task_ids:
        return 0
    db.query(AssistantTaskEvent).filter(AssistantTaskEvent.task_id.in_(task_ids)).delete(synchronize_session=False)
    of_tasks = AssistantScratchFlow.task_id.in_(task_ids)
    db.query(AssistantScratchFlow).filter(of_tasks, AssistantScratchFlow.kept_by.is_(None)).delete(
        synchronize_session=False
    )
    db.query(AssistantScratchFlow).filter(of_tasks).update(
        {AssistantScratchFlow.task_id: None}, synchronize_session=False
    )
    db.query(AssistantChange).filter(AssistantChange.task_id.in_(task_ids)).update(
        {AssistantChange.task_id: None}, synchronize_session=False
    )
    return db.query(AssistantTask).filter(AssistantTask.id.in_(task_ids)).delete(synchronize_session=False)


def _delete_changes(db: Session, change_ids: Collection[int]) -> int:
    """Delete these changes and every change that waits on one of them, however far down."""
    doomed: set[int] = set()
    waiting = set(change_ids)
    while waiting:
        doomed |= waiting
        waiting = (
            set(_ids(db.query(AssistantChange.id).filter(AssistantChange.depends_on_change_id.in_(waiting)))) - doomed
        )
    if not doomed:
        return 0
    return db.query(AssistantChange).filter(AssistantChange.id.in_(doomed)).delete(synchronize_session=False)
