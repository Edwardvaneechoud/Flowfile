"""The assistant's records: its tasks and their events, the changes it proposes, and the flow behind an answer.

``assistant_tasks`` holds one row per request, ``assistant_task_events`` its steps in order, ``assistant_changes``
each proposed change with its apply record, and ``assistant_scratch_flows`` the code and payload an answer was built
from. Kinds and statuses are plain strings. Every row carries its own expiry; the rows go with their owner, and the
tasks and changes of a flow registration with it.

Revision ID: 049
Revises: 048
Create Date: 2026-12-08
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy import inspect

revision: str = "049"
down_revision: str | None = "048"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def _has_table(table: str) -> bool:
    return inspect(op.get_bind()).has_table(table)


def _indexes(table: str, *columns: str) -> None:
    for column in columns:
        op.create_index(f"ix_{table}_{column}", table, [column])


def upgrade() -> None:
    if not _has_table("assistant_tasks"):
        op.create_table(
            "assistant_tasks",
            sa.Column("id", sa.Integer(), primary_key=True),
            sa.Column("task_uuid", sa.String(36), nullable=False, unique=True),
            sa.Column("kind", sa.String(), nullable=False),
            sa.Column("job", sa.String(), nullable=True),
            sa.Column("status", sa.String(), nullable=False),
            sa.Column("outcome", sa.String(), nullable=True),
            sa.Column("owner_id", sa.Integer(), sa.ForeignKey("users.id"), nullable=False),
            sa.Column("source", sa.String(), nullable=False),
            sa.Column("key_id", sa.Integer(), nullable=True),
            sa.Column("flow_id", sa.Integer(), nullable=True),
            sa.Column("flow_uuid", sa.String(36), nullable=True),
            sa.Column("registration_id", sa.Integer(), sa.ForeignKey("flow_registrations.id"), nullable=True),
            sa.Column("request_json", sa.Text(), nullable=True),
            sa.Column("request_hash", sa.String(64), nullable=True),
            sa.Column("idempotency_key", sa.String(), nullable=True),
            sa.Column("provider", sa.String(), nullable=True),
            sa.Column("model", sa.String(), nullable=True),
            sa.Column("state_json", sa.Text(), nullable=True),
            sa.Column("result_json", sa.Text(), nullable=True),
            sa.Column("result_expires_at", sa.DateTime(), nullable=True),
            sa.Column("case_json", sa.Text(), nullable=True),
            sa.Column("budget_json", sa.Text(), nullable=True),
            sa.Column("error_code", sa.String(), nullable=True),
            sa.Column("error_message", sa.Text(), nullable=True),
            sa.Column("runner_id", sa.String(), nullable=True),
            sa.Column("heartbeat_at", sa.DateTime(), nullable=True),
            sa.Column("cancel_requested_at", sa.DateTime(), nullable=True),
            sa.Column("created_at", sa.DateTime(), nullable=False, server_default=sa.func.now()),
            sa.Column("started_at", sa.DateTime(), nullable=True),
            sa.Column("finished_at", sa.DateTime(), nullable=True),
            sa.Column("updated_at", sa.DateTime(), nullable=False, server_default=sa.func.now()),
            sa.Column("expires_at", sa.DateTime(), nullable=False),
            sa.UniqueConstraint("owner_id", "source", "idempotency_key", name="uq_assistant_task_idempotency"),
        )
        _indexes("assistant_tasks", "id", "owner_id", "registration_id", "expires_at")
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
        _indexes("assistant_task_events", "id", "task_id")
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
        _indexes(
            "assistant_changes", "id", "owner_id", "task_id", "depends_on_change_id", "registration_id", "expires_at"
        )
    if not _has_table("assistant_scratch_flows"):
        op.create_table(
            "assistant_scratch_flows",
            sa.Column("id", sa.Integer(), primary_key=True),
            sa.Column("scratch_uuid", sa.String(36), nullable=False, unique=True),
            sa.Column("owner_id", sa.Integer(), sa.ForeignKey("users.id"), nullable=False),
            sa.Column("task_id", sa.Integer(), sa.ForeignKey("assistant_tasks.id"), nullable=True),
            sa.Column("code", sa.Text(), nullable=False),
            sa.Column("payload_json", sa.Text(), nullable=True),
            sa.Column("parameters_json", sa.Text(), nullable=True),
            sa.Column("tables_json", sa.Text(), nullable=True),
            sa.Column("kept_by", sa.String(), nullable=True),
            sa.Column("created_at", sa.DateTime(), nullable=False, server_default=sa.func.now()),
            sa.Column("expires_at", sa.DateTime(), nullable=True),
        )
        _indexes("assistant_scratch_flows", "id", "owner_id", "task_id", "expires_at")


def downgrade() -> None:
    for table in ("assistant_scratch_flows", "assistant_changes", "assistant_task_events", "assistant_tasks"):
        if _has_table(table):
            op.drop_table(table)
