"""A server's own AI: a provider an administrator sets for everyone, and the policy every AI request is held to.

``ai_provider_credentials`` gains ``for_everyone``: an administrator's row with it set answers for every person on a
server who has no key of their own. ``ai_server_policy`` holds one row, the policy as JSON (``ai/policy.py`` reads
and checks it, so a new rule needs no migration), with who set it and when.

Revision ID: 051
Revises: 050
Create Date: 2026-12-16
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy import inspect

revision: str = "051"
down_revision: str | None = "050"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def _columns(table: str) -> set[str]:
    return {c["name"] for c in inspect(op.get_bind()).get_columns(table)}


def _has_table(table: str) -> bool:
    return inspect(op.get_bind()).has_table(table)


def upgrade() -> None:
    if _has_table("ai_provider_credentials") and "for_everyone" not in _columns("ai_provider_credentials"):
        with op.batch_alter_table("ai_provider_credentials") as batch:
            batch.add_column(sa.Column("for_everyone", sa.Boolean(), nullable=False, server_default=sa.false()))
    if not _has_table("ai_server_policy"):
        op.create_table(
            "ai_server_policy",
            sa.Column("id", sa.Integer(), primary_key=True),
            sa.Column("policy_json", sa.Text(), nullable=False),
            sa.Column("updated_by", sa.Integer(), nullable=True),
            sa.Column("updated_at", sa.DateTime(), nullable=False, server_default=sa.func.now()),
        )


def downgrade() -> None:
    if _has_table("ai_server_policy"):
        op.drop_table("ai_server_policy")
    if _has_table("ai_provider_credentials") and "for_everyone" in _columns("ai_provider_credentials"):
        with op.batch_alter_table("ai_provider_credentials") as batch:
            batch.drop_column("for_everyone")
