"""Which catalog tables may be served over Delta Sharing, asked when a table is added and on every request."""

from __future__ import annotations

import logging

from sqlalchemy.orm import Session

from flowfile_core.auth.jwt import active_db_user
from flowfile_core.catalog.access import AccessResolver
from flowfile_core.catalog.constants import KEPT_ELSEWHERE_FORMAT
from flowfile_core.catalog.storage_backend import CatalogStorageTarget, resolve_for_table
from flowfile_core.database.models import CatalogTable, DeltaShareTable
from flowfile_core.delta_sharing import log_reader
from flowfile_core.delta_sharing.presign import signing_refusal

logger = logging.getLogger(__name__)


def row_refusal(table: CatalogTable) -> str | None:
    """Why the table's catalog row alone rules it out (no storage is read), or ``None``."""
    if table.table_type != "physical":
        return "Virtual tables cannot be shared; write the data to a table first."
    if table.storage_format != "delta":
        if table.storage_format == KEPT_ELSEWHERE_FORMAT:
            return "Tables kept in another catalog cannot be shared from Flowfile."
        return "Only Delta tables can be shared; this table is stored as legacy Parquet."
    if not table.file_path:
        return "The table has no stored data."
    return None


def storage_target(table: CatalogTable) -> CatalogStorageTarget:
    return resolve_for_table(table.file_path, table.namespace_id)


def _checked_target(table: CatalogTable) -> tuple[CatalogStorageTarget | None, str | None]:
    refusal = row_refusal(table)
    if refusal is not None:
        return None, refusal
    try:
        target = storage_target(table)
    except ValueError as exc:
        return None, str(exc)
    except Exception:
        logger.exception("Delta Sharing could not resolve the storage of catalog table %s", table.id)
        return None, "The table's storage connection could not be read."
    return target, signing_refusal(target, table.file_path)


def storage_refusal(table: CatalogTable) -> str | None:
    """:func:`row_refusal`, then whether its storage can sign links, or ``None``; no Delta log is read."""
    return _checked_target(table)[1]


def full_refusal(table: CatalogTable) -> str | None:
    """:func:`storage_refusal`, then what its Delta log says, or ``None`` when the table can be served."""
    target, refusal = _checked_target(table)
    if refusal is not None:
        return refusal
    try:
        delta = log_reader.open_table(table.file_path, target.storage_options)
    except Exception:
        return "The table's Delta log could not be read."
    return log_reader.reader_refusal(delta)


def owner_manages(db: Session, owner_id: int, table: CatalogTable) -> bool:
    """Whether the share's owner is active and still manages *table*: a share serves nothing its owner lost."""
    owner = active_db_user(db, owner_id)
    if owner is None:
        return False
    return AccessResolver(db, owner).can_manage("catalog_table", table.id, table.owner_id)


def entry_refusal(db: Session, entry: DeltaShareTable, owner_id: int) -> tuple[CatalogTable | None, str | None]:
    """The share entry's live table and why it cannot be served now, or ``(table, None)``.

    ``(None, sentence)`` when the row is stale: its table is gone or the id now names another table's storage. The
    storage is checked again too, as its connection may have changed since the table was added (a SAS token in place
    of the account key, say), so the drawer and the recipient's listings say what a query would refuse.
    """
    table = db.get(CatalogTable, entry.table_id)
    if table is None or table.file_path != entry.table_path:
        return None, "The table no longer exists."
    refusal = row_refusal(table)
    if refusal is None and not owner_manages(db, owner_id, table):
        refusal = "The share's owner no longer manages this table."
    if refusal is None:
        refusal = _checked_target(table)[1]
    return table, refusal
