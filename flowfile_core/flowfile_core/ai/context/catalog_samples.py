"""Cached, time-bounded sample rows for physical catalog tables in AI prompts.

Prompts are built on every chat, agent and Explain-and-fix request, so reading
preview rows for an unrun Read from Catalog step or a pinned table must never
run a flow node, never run on the asyncio event loop, read each table version
at most once, and fall back to no rows when the read fails or takes too long.
A read that outlasts its caller's wait still fills the cache, so the next
prompt has the rows, and requests for a table version being read wait on that
one read instead of starting another.
Permission and confidentiality checks (``node_policy.catalog_read_check`` or
the caller's ``withheld_for``) always run before the cache is consulted, so a
newly withheld or unshared table never receives cached rows.
"""

from __future__ import annotations

import asyncio
import concurrent.futures
import logging
import threading
from collections import OrderedDict
from pathlib import Path
from typing import Any

from flowfile_core.ai.feature_flag import send_data_allowed

logger = logging.getLogger(__name__)

# Wait cap for a single table preview read during prompt assembly.
CATALOG_PREVIEW_TIMEOUT_SECONDS = 2.0
# Read at least this many rows per cache fill so prompt context (3) and read_node_preview (5) share one read.
PREVIEW_CACHE_ROWS = 5
_CACHE_MAX_ENTRIES = 256
_MAX_WORKERS = 4

_CACHE_LOCK = threading.Lock()
_CACHE: OrderedDict[tuple[Any, ...], tuple[int, list[dict[str, Any]]]] = OrderedDict()
_IN_FLIGHT: dict[tuple[Any, ...], concurrent.futures.Future] = {}
_EXECUTOR_LOCK = threading.Lock()
_EXECUTOR: concurrent.futures.ThreadPoolExecutor | None = None


def clear_cache() -> None:
    """Drop all cached catalog table previews (used by tests); a read under way still finishes."""
    with _CACHE_LOCK:
        _CACHE.clear()
        _IN_FLIGHT.clear()


def _executor() -> concurrent.futures.ThreadPoolExecutor:
    global _EXECUTOR
    with _EXECUTOR_LOCK:
        if _EXECUTOR is None:
            _EXECUTOR = concurrent.futures.ThreadPoolExecutor(
                max_workers=_MAX_WORKERS, thread_name_prefix="ai-catalog-preview"
            )
        return _EXECUTOR


def _on_event_loop() -> bool:
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        return False
    return True


def _version_token(table: Any) -> tuple[Any, ...] | None:
    """Metadata-only version key for a physical catalog table, or ``None`` when unreadable.

    Local Delta tables use their live ``_delta_log`` version (no data I/O);
    local Parquet files use ``(mtime_ns, size)``; cloud URIs use the catalog
    row's metadata so version probing never makes an unbounded network call.
    """
    from flowfile_core.catalog.delta_utils import get_live_delta_version, is_delta_table
    from flowfile_core.catalog.storage_backend import _is_cloud_uri

    file_path = getattr(table, "file_path", None)
    if getattr(table, "table_type", "physical") != "physical" or not file_path:
        return None
    updated = table.updated_at.isoformat() if getattr(table, "updated_at", None) else None
    if _is_cloud_uri(file_path):
        return ("cloud", table.id, file_path, updated, table.row_count, table.size_bytes)
    if is_delta_table(file_path):
        try:
            version = get_live_delta_version(file_path)
        except Exception:  # noqa: BLE001
            version = None
        return ("delta", table.id, file_path, updated, version)
    path = Path(file_path)
    if path.is_file():
        try:
            stat = path.stat()
        except OSError:
            return None
        return ("file", table.id, file_path, updated, stat.st_mtime_ns, stat.st_size)
    return ("path", table.id, file_path, updated)


def _table_version_token(table_id: int) -> tuple[Any, ...] | None:
    from flowfile_core.database.connection import get_db_context
    from flowfile_core.database.models import CatalogTable

    try:
        with get_db_context() as db:
            table = db.get(CatalogTable, table_id)
            if table is None:
                return None
            return _version_token(table)
    except Exception:  # noqa: BLE001
        logger.warning("catalog preview: version lookup failed for table %s", table_id, exc_info=True)
        return None


def _read_preview(table_id: int, limit: int, user_id: int | None) -> list[dict[str, Any]]:
    from flowfile_core.catalog import CatalogService, SQLAlchemyCatalogRepository
    from flowfile_core.database.connection import get_db_context

    with get_db_context() as db:
        catalog = CatalogService(SQLAlchemyCatalogRepository(db))
        preview = catalog.get_table_preview(table_id, limit=limit, user_id=user_id)
    return [dict(zip(preview.columns, row, strict=False)) for row in preview.rows[:limit]]


def _read_into_cache(
    cache_key: tuple[Any, ...], table_id: int, limit: int, user_id: int | None
) -> list[dict[str, Any]]:
    """Read the rows and keep them under ``cache_key``, whether or not the caller that asked is still waiting."""
    try:
        rows = _read_preview(table_id, limit, user_id)
        with _CACHE_LOCK:
            _CACHE[cache_key] = (limit, [dict(row) for row in rows])
            _CACHE.move_to_end(cache_key)
            while len(_CACHE) > _CACHE_MAX_ENTRIES:
                _CACHE.popitem(last=False)
        return rows
    finally:
        with _CACHE_LOCK:
            _IN_FLIGHT.pop(cache_key, None)


def table_preview_rows(
    table_id: int,
    user_id: int | None,
    n: int,
    *,
    timeout: float | None = None,
    checked: bool = False,
) -> list[dict[str, Any]]:
    """Up to ``n`` preview rows of a physical catalog table, cached per table version and time-bounded.

    Returns ``[]`` when data values are disallowed server-side, when called on
    the asyncio event loop, when access or confidentiality checks fail, or when
    reading fails or exceeds ``timeout``. Pass ``checked=True`` only when the
    caller has already verified physical storage, user access and that nothing
    of the table is kept from AI.
    """
    if n <= 0 or not send_data_allowed():
        return []
    if _on_event_loop():
        logger.warning("catalog preview skipped on event loop for table %s", table_id)
        return []
    if not checked:
        from flowfile_core.ai import node_policy
        from flowfile_core.schemas import input_schema

        pinned = node_policy.catalog_read_check(
            input_schema.NodeCatalogReader(flow_id=0, node_id=0, catalog_table_id=table_id),
            user_id,
        )
        if pinned is None or pinned.catalog_table_id is None:
            return []
        table_id = pinned.catalog_table_id

    cache_key = _table_version_token(table_id)
    if cache_key is None:
        return []
    with _CACHE_LOCK:
        cached = _CACHE.get(cache_key)
        if cached is not None:
            cached_limit, cached_rows = cached
            if n <= cached_limit or len(cached_rows) < cached_limit:
                _CACHE.move_to_end(cache_key)
                return [dict(row) for row in cached_rows[:n]]
        future = _IN_FLIGHT.get(cache_key)
        if future is None:
            fetch_limit = max(n, PREVIEW_CACHE_ROWS)
            future = _executor().submit(_read_into_cache, cache_key, table_id, fetch_limit, user_id)
            _IN_FLIGHT[cache_key] = future

    wait = CATALOG_PREVIEW_TIMEOUT_SECONDS if timeout is None else timeout
    try:
        rows = future.result(timeout=wait)
    except concurrent.futures.TimeoutError:
        logger.warning("catalog preview not ready after %.2fs for table %s", wait, table_id)
        return []
    except Exception:  # noqa: BLE001
        logger.warning("catalog preview failed for table %s", table_id, exc_info=True)
        return []
    return [dict(row) for row in rows[:n]]


def catalog_reader_rows(
    node: Any,
    user_id: int | None,
    n: int,
    *,
    timeout: float | None = None,
) -> list[dict[str, Any]]:
    """Preview rows for a plain Read from Catalog step (current version, no change feed, no SCD2 view but all rows);
    ``[]`` for any other step."""
    from flowfile_core.ai import node_policy

    settings = getattr(node, "setting_input", None)
    if getattr(node, "node_type", None) != "catalog_reader" or settings is None or n <= 0:
        return []
    if getattr(settings, "delta_version", None) is not None or getattr(settings, "cdc_mode", "off") != "off":
        return []
    if getattr(settings, "scd2_view", None) not in (None, "all"):
        return []
    pinned = node_policy.catalog_read_check(settings, user_id)
    if pinned is None or pinned.catalog_table_id is None:
        return []
    return table_preview_rows(pinned.catalog_table_id, user_id, n, timeout=timeout, checked=True)


__all__ = [
    "CATALOG_PREVIEW_TIMEOUT_SECONDS",
    "PREVIEW_CACHE_ROWS",
    "catalog_reader_rows",
    "clear_cache",
    "table_preview_rows",
]
