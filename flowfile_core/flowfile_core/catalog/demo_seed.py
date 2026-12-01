"""The ``flowfile seed-demo`` / ``remove-demo`` entry points, now the retail sample dataset.

Kept for the CLI verbs and the ``/catalog/seed-demo`` routes; the datasets live in ``catalog/samples``.
"""

from flowfile_core.catalog.samples import RETAIL
from flowfile_core.catalog.samples import installer as _installer
from flowfile_core.catalog.samples.installer import _ensure_namespace, _trigger_immediate_populate

__all__ = ["seed_demo_catalog", "remove_demo_catalog", "_ensure_namespace", "_trigger_immediate_populate"]


def seed_demo_catalog(user_id: int = 1) -> dict:
    """Load the retail sample dataset in this thread. Idempotent: a loaded dataset is left as it is."""
    if _installer.is_installed(RETAIL, None):
        return {"loaded": False, "already_loaded": True}
    job = _installer.install(RETAIL, None, user_id)
    if job.status != "done":
        raise RuntimeError(job.error or f"Loading the retail sample stopped: {job.status}")
    return {"loaded": True, "tables": job.tables_done, "rows": job.rows_written}


def remove_demo_catalog(user_id: int = 1) -> dict:
    """Remove the retail sample dataset (and a ``Demo`` catalog an older Flowfile made)."""
    return _installer.remove(RETAIL, None, user_id)
