"""The share rows both sides of Delta Sharing read and delete: grants, a share's tables, a share with its rows."""

from __future__ import annotations

from collections.abc import Iterable

from sqlalchemy.orm import Query, Session

from flowfile_core.database import models as db_models


def shares_granted_to(db: Session, consumer_id: int) -> list[db_models.DeltaShare]:
    """The shares the consumer holds a grant on, by name, whether or not their owner is still active."""
    return (
        db.query(db_models.DeltaShare)
        .join(db_models.ApiConsumerDeltaShare, db_models.ApiConsumerDeltaShare.share_id == db_models.DeltaShare.id)
        .filter(db_models.ApiConsumerDeltaShare.consumer_id == consumer_id)
        .order_by(db_models.DeltaShare.name)
        .all()
    )


def share_entries(db: Session, share_id: int) -> list[db_models.DeltaShareTable]:
    """The share's table rows, by schema and table name."""
    return (
        db.query(db_models.DeltaShareTable)
        .filter(db_models.DeltaShareTable.share_id == share_id)
        .order_by(db_models.DeltaShareTable.schema_name, db_models.DeltaShareTable.table_name)
        .all()
    )


def delete_shares(db: Session, share_ids: Iterable[int] | Query) -> None:
    """Delete the shares *share_ids* names (ids or a subquery), their grants and table rows first; no commit."""
    db.query(db_models.ApiConsumerDeltaShare).filter(db_models.ApiConsumerDeltaShare.share_id.in_(share_ids)).delete(
        synchronize_session=False
    )
    db.query(db_models.DeltaShareTable).filter(db_models.DeltaShareTable.share_id.in_(share_ids)).delete(
        synchronize_session=False
    )
    db.query(db_models.DeltaShare).filter(db_models.DeltaShare.id.in_(share_ids)).delete(synchronize_session=False)
