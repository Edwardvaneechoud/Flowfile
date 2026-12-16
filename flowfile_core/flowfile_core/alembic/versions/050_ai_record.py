"""The record every AI place writes: the verdict as columns, the staged change a request made; what nothing wrote out.

``assistant_tasks`` gains ``verdict``, ``verdict_note``, ``verdict_at`` and ``diff_id``; a verdict kept in a row's
``state_json`` moves into the columns, and the row and the flow behind it are kept a year from that verdict. The tables
``assistant_task_events`` and ``assistant_changes`` and the ``assistant_tasks`` columns nothing writes go. A downgrade
writes each verdict back into ``state_json`` and puts the tables and columns back, empty.

Revision ID: 050
Revises: 049
Create Date: 2026-12-09
"""

import json
from collections.abc import Sequence
from datetime import UTC, datetime, timedelta

import sqlalchemy as sa
from alembic import op
from sqlalchemy import inspect

revision: str = "050"
down_revision: str | None = "049"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

KEPT_DAYS = 365
UNUSED = (
    ("job", sa.String()),
    ("key_id", sa.Integer()),
    ("flow_uuid", sa.String(36)),
    ("registration_id", sa.Integer()),
    ("request_hash", sa.String(64)),
    ("idempotency_key", sa.String()),
    ("budget_json", sa.Text()),
    ("runner_id", sa.String()),
    ("heartbeat_at", sa.DateTime()),
    ("cancel_requested_at", sa.DateTime()),
)
IDEMPOTENCY = "uq_assistant_task_idempotency"


def _columns(table: str) -> set[str]:
    return {c["name"] for c in inspect(op.get_bind()).get_columns(table)}


def _has_table(table: str) -> bool:
    return inspect(op.get_bind()).has_table(table)


def _indexes(table: str) -> set[str]:
    return {i["name"] for i in inspect(op.get_bind()).get_indexes(table)}


def _unique_constraints(table: str) -> set[str]:
    return {c["name"] for c in inspect(op.get_bind()).get_unique_constraints(table) if c["name"]}


def _at(value: object) -> datetime | None:
    if not isinstance(value, str):
        return None
    try:
        return datetime.fromisoformat(value).replace(tzinfo=None)
    except ValueError:
        return None


def _copy_verdicts_into_columns() -> None:
    bind = op.get_bind()
    tasks = sa.table(
        "assistant_tasks",
        sa.column("id", sa.Integer),
        sa.column("state_json", sa.Text),
        sa.column("verdict", sa.String),
        sa.column("verdict_note", sa.Text),
        sa.column("verdict_at", sa.DateTime),
        sa.column("expires_at", sa.DateTime),
    )
    flows = sa.table(
        "assistant_scratch_flows",
        sa.column("task_id", sa.Integer),
        sa.column("kept_by", sa.String),
        sa.column("expires_at", sa.DateTime),
    )
    rows = bind.execute(sa.select(tasks.c.id, tasks.c.state_json).where(tasks.c.state_json.like('%"verdict"%')))
    for task_id, state_json in rows.all():
        try:
            given = json.loads(state_json).get("verdict")
        except (TypeError, ValueError, AttributeError):
            continue
        if not isinstance(given, dict) or given.get("verdict") not in ("right", "not_right"):
            continue
        at = _at(given.get("at")) or datetime.now(UTC).replace(tzinfo=None)
        kept = at + timedelta(days=KEPT_DAYS)
        bind.execute(
            tasks.update()
            .where(tasks.c.id == task_id)
            .values(verdict=given["verdict"], verdict_note=given.get("note") or None, verdict_at=at, expires_at=kept)
        )
        bind.execute(flows.update().where(flows.c.task_id == task_id).values(kept_by="verdict", expires_at=kept))


def _copy_verdicts_into_state() -> None:
    bind = op.get_bind()
    tasks = sa.table(
        "assistant_tasks",
        sa.column("id", sa.Integer),
        sa.column("state_json", sa.Text),
        sa.column("verdict", sa.String),
        sa.column("verdict_note", sa.Text),
        sa.column("verdict_at", sa.DateTime),
    )
    query = sa.select(tasks.c.id, tasks.c.state_json, tasks.c.verdict, tasks.c.verdict_note, tasks.c.verdict_at)
    for task_id, state_json, verdict, note, at in bind.execute(query.where(tasks.c.verdict.isnot(None))).all():
        try:
            state = json.loads(state_json or "{}")
        except ValueError:
            state = {}
        state["verdict"] = {"verdict": verdict, "note": note, "at": at.isoformat() if at else None}
        bind.execute(tasks.update().where(tasks.c.id == task_id).values(state_json=json.dumps(state)))


def upgrade() -> None:
    present = _columns("assistant_tasks")
    with op.batch_alter_table("assistant_tasks") as batch:
        for name, kind in (
            ("verdict", sa.String()),
            ("verdict_note", sa.Text()),
            ("verdict_at", sa.DateTime()),
            ("diff_id", sa.String()),
        ):
            if name not in present:
                batch.add_column(sa.Column(name, kind, nullable=True))
    indexes = _indexes("assistant_tasks")
    for name in ("verdict", "diff_id"):
        if f"ix_assistant_tasks_{name}" not in indexes:
            op.create_index(f"ix_assistant_tasks_{name}", "assistant_tasks", [name])
    _copy_verdicts_into_columns()

    for table in ("assistant_task_events", "assistant_changes"):
        if _has_table(table):
            op.drop_table(table)

    present = _columns("assistant_tasks")
    if IDEMPOTENCY in _unique_constraints("assistant_tasks"):
        with op.batch_alter_table("assistant_tasks") as batch:
            batch.drop_constraint(IDEMPOTENCY, type_="unique")
    if "ix_assistant_tasks_registration_id" in _indexes("assistant_tasks"):
        op.drop_index("ix_assistant_tasks_registration_id", table_name="assistant_tasks")
    with op.batch_alter_table("assistant_tasks") as batch:
        for name, _ in UNUSED:
            if name in present:
                batch.drop_column(name)


def downgrade() -> None:
    _copy_verdicts_into_state()
    indexes = _indexes("assistant_tasks")
    for name in ("verdict", "diff_id"):
        if f"ix_assistant_tasks_{name}" in indexes:
            op.drop_index(f"ix_assistant_tasks_{name}", table_name="assistant_tasks")
    present = _columns("assistant_tasks")
    with op.batch_alter_table("assistant_tasks") as batch:
        for name in ("verdict", "verdict_note", "verdict_at", "diff_id"):
            if name in present:
                batch.drop_column(name)
        for name, kind in UNUSED:
            if name in present:
                continue
            if name == "registration_id":
                registration = sa.ForeignKey("flow_registrations.id", name="assistant_tasks_registration_id_fkey")
                batch.add_column(sa.Column(name, kind, registration, nullable=True))
            else:
                batch.add_column(sa.Column(name, kind, nullable=True))
    if "ix_assistant_tasks_registration_id" not in _indexes("assistant_tasks"):
        op.create_index("ix_assistant_tasks_registration_id", "assistant_tasks", ["registration_id"])
    if IDEMPOTENCY not in _unique_constraints("assistant_tasks"):
        with op.batch_alter_table("assistant_tasks") as batch:
            batch.create_unique_constraint(IDEMPOTENCY, ["owner_id", "source", "idempotency_key"])

    if not _has_table("assistant_task_events"):
        op.create_table(
            "assistant_task_events",
            sa.Column("id", sa.Integer(), primary_key=True),
            sa.Column("task_id", sa.Integer(), sa.ForeignKey("assistant_tasks.id"), nullable=False),
            sa.Column("seq", sa.Integer(), nullable=False),
            sa.Column("type", sa.String(), nullable=False),
            sa.Column("payload_json", sa.Text(), nullable=True),
            sa.Column("created_at", sa.DateTime(), nullable=False, server_default=sa.func.now()),
            sa.UniqueConstraint("task_id", "seq", name="uq_assistant_task_event_seq"),
        )
        for column in ("id", "task_id"):
            op.create_index(f"ix_assistant_task_events_{column}", "assistant_task_events", [column])
    if not _has_table("assistant_changes"):
        op.create_table(
            "assistant_changes",
            sa.Column("id", sa.Integer(), primary_key=True),
            sa.Column("change_uuid", sa.String(36), nullable=False, unique=True),
            sa.Column("kind", sa.String(), nullable=False),
            sa.Column("owner_id", sa.Integer(), sa.ForeignKey("users.id"), nullable=False),
            sa.Column("source", sa.String(), nullable=False),
            sa.Column("task_id", sa.Integer(), sa.ForeignKey("assistant_tasks.id"), nullable=True),
            sa.Column("depends_on_change_id", sa.Integer(), sa.ForeignKey("assistant_changes.id"), nullable=True),
            sa.Column("flow_uuid", sa.String(36), nullable=True),
            sa.Column("registration_id", sa.Integer(), sa.ForeignKey("flow_registrations.id"), nullable=True),
            sa.Column("flow_id", sa.Integer(), nullable=True),
            sa.Column("flow_path", sa.String(), nullable=True),
            sa.Column("flow_file_hash", sa.String(64), nullable=True),
            sa.Column("payload_json", sa.Text(), nullable=False),
            sa.Column("base_json", sa.Text(), nullable=True),
            sa.Column("summary_json", sa.Text(), nullable=True),
            sa.Column("required_level", sa.String(), nullable=True),
            sa.Column("max_data_level", sa.String(), nullable=True),
            sa.Column("verified", sa.String(), nullable=True),
            sa.Column("tainted_by", sa.Text(), nullable=True),
            sa.Column("status", sa.String(), nullable=False),
            sa.Column("rejected_note", sa.Text(), nullable=True),
            sa.Column("reverted_at", sa.DateTime(), nullable=True),
            sa.Column("applied_at", sa.DateTime(), nullable=True),
            sa.Column("applied_by", sa.Integer(), sa.ForeignKey("users.id"), nullable=True),
            sa.Column("applied_source", sa.String(), nullable=True),
            sa.Column("apply_json", sa.Text(), nullable=True),
            sa.Column("created_at", sa.DateTime(), nullable=False, server_default=sa.func.now()),
            sa.Column("updated_at", sa.DateTime(), nullable=False, server_default=sa.func.now()),
            sa.Column("expires_at", sa.DateTime(), nullable=False),
        )
        for column in ("id", "owner_id", "task_id", "depends_on_change_id", "registration_id", "expires_at"):
            op.create_index(f"ix_assistant_changes_{column}", "assistant_changes", [column])
