"""Load and remove the sample datasets, one background job at a time.

A load runs in a thread of core and waits on the compute backend, which generates and writes each table in chunks
(``write_generated_table``), so core holds no rows. The job's progress (rows written against the rows the dataset
will hold) is read by polling; a cancel is honoured between chunks, and a load that does not finish removes the
schemas it created. ``install`` runs the same steps in the caller's thread, for the CLI.
"""

import datetime
import logging
import shutil
import threading
import time
import uuid
from collections.abc import Callable
from dataclasses import dataclass, field, replace
from pathlib import Path

from flowfile_core.catalog import CatalogService
from flowfile_core.catalog.repository import SQLAlchemyCatalogRepository
from flowfile_core.catalog.samples import (
    DATASETS,
    LEGACY_CATALOG,
    RETAIL,
    RETAIL_SCHEMAS,
    SAMPLES_CATALOG,
    TPCH,
    TPCH_SCALES,
    retail,
    tpch,
)
from flowfile_core.database.connection import get_db_context
from shared.dtype_utils import dtype_text
from shared.storage_config import storage

logger = logging.getLogger(__name__)

DEMO_FLOWS_DIR = Path(__file__).resolve().parent.parent / "demo_flows"
FX_FLOW_NAME = "Daily FX Sync"
FX_CRON = "0 6 * * *"
SALES_FLOW_NAME = "Sales by Region"
_KEEP_FINISHED_SECONDS = 600


class SampleError(ValueError):
    """A load or removal refused before anything was written."""


class SampleConflict(SampleError):
    """The dataset is loaded already, or another load is running."""


class SampleRemovalIncomplete(SampleError):
    """A removal stopped partway; table files already deleted cannot come back, so it names what went."""


class _Cancelled(Exception):
    pass


@dataclass
class Job:
    """One load's state, as the polling client reads it."""

    id: str
    dataset: str
    scale: float | None
    rows_total: int
    tables_total: int
    status: str = "running"
    step: str = "Preparing the catalog"
    table: str | None = None
    tables_done: int = 0
    rows_written: int = 0
    started_at: float = field(default_factory=time.time)
    finished_at: float | None = None
    error: str | None = None
    namespace_id: int | None = None
    cancel_requested: bool = False

    @property
    def schema(self) -> str:
        return tpch.schema_name(self.scale) if self.dataset == TPCH else RETAIL_SCHEMAS[0]


_jobs: dict[str, Job] = {}
_jobs_lock = threading.Lock()


def _ensure_namespace(service, repo, db, name, parent_id, owner_id, description):
    """Get-or-create a public namespace, mirroring init_db's seeded containers."""
    existing = repo.get_namespace_by_name(name, parent_id)
    if existing is not None:
        return existing
    ns = service.create_namespace(name=name, owner_id=owner_id, parent_id=parent_id, description=description)
    ns.is_public = True
    db.commit()
    db.refresh(ns)
    return ns


def _trigger_immediate_populate(service, schedule_id: int, user_id: int) -> str:
    """Best-effort first FX run; never fails the load.

    The run happens in a spawned subprocess, where no in-process marker can reach it, so the child is told
    directly. Seeded runs are ours, not the user's.
    """
    try:
        service.trigger_schedule_now(schedule_id, user_id, suppress_telemetry=True)
        return "triggered"
    except Exception:
        logger.info("Immediate FX populate skipped", exc_info=True)
        return "skipped"


def schemas_of(dataset: str, scale: float | None) -> tuple[str, ...]:
    """The schemas under ``Samples`` that hold ``dataset`` (at ``scale`` for TPC-H)."""
    if dataset == RETAIL:
        return RETAIL_SCHEMAS
    if dataset == TPCH:
        return (tpch.schema_name(_checked_scale(scale)),)
    raise SampleError(f"There is no sample dataset named '{dataset}'.")


def _checked_scale(scale: float | None) -> float:
    if scale is None:
        raise SampleError("Choose a scale factor for the TPC-H dataset.")
    if not tpch.is_valid_scale(scale):
        raise SampleError("A TPC-H scale factor is between 0.001 and 1000.")
    return float(scale)


def estimate(dataset: str, scale: float | None) -> tuple[int, int]:
    """``(rows, bytes)`` the dataset will hold once loaded."""
    if dataset == RETAIL:
        return sum(t.rows for t in retail.TABLES), retail.ESTIMATED_BYTES
    scale = _checked_scale(scale)
    return sum(t.estimated_rows(scale) for t in tpch.TABLES), tpch.estimated_bytes(scale)


def free_bytes() -> int | None:
    """Free space where catalog tables are stored on this server's disk, ``None`` when it cannot be told."""
    try:
        folder = storage.catalog_tables_directory
        folder.mkdir(parents=True, exist_ok=True)
        return shutil.disk_usage(folder).free
    except OSError:
        return None


def _catalog_rows(repo, name: str):
    catalog = repo.get_namespace_by_name(name, None)
    return catalog, (repo.list_child_namespaces(catalog.id) if catalog is not None else [])


@dataclass
class Installed:
    dataset: str
    schema: str
    scale: float | None
    namespace_id: int
    catalog: str
    tables: int
    rows: int
    size_bytes: int
    legacy: bool = False


def _scale_of(schema: str) -> float | None:
    if not schema.startswith("tpch_sf"):
        return None
    try:
        scale = float(schema.removeprefix("tpch_sf").replace("_", "."))
    except ValueError:
        return None
    return scale if tpch.is_valid_scale(scale) and tpch.schema_name(scale) == schema else None


def installed() -> list[Installed]:
    """The sample datasets the catalog holds now, one entry per TPC-H scale and one for retail."""
    found: list[Installed] = []
    with get_db_context() as db:
        repo = SQLAlchemyCatalogRepository(db)
        service = CatalogService(repo)

        def totals(namespace_ids: list[int]) -> tuple[int, int, int]:
            tables = [
                t for ns in namespace_ids for t in service.list_tables(namespace_id=ns) if t.table_type != "virtual"
            ]
            return len(tables), sum(t.row_count or 0 for t in tables), sum(t.size_bytes or 0 for t in tables)

        _, schemas = _catalog_rows(repo, SAMPLES_CATALOG)
        by_name = {s.name: s for s in schemas}
        retail_ids = [by_name[name].id for name in RETAIL_SCHEMAS if name in by_name]
        if retail_ids:
            count, rows, size = totals(retail_ids)
            found.append(Installed(RETAIL, RETAIL_SCHEMAS[0], None, retail_ids[0], SAMPLES_CATALOG, count, rows, size))
        for schema in schemas:
            scale = _scale_of(schema.name)
            if scale is not None:
                count, rows, size = totals([schema.id])
                found.append(Installed(TPCH, schema.name, scale, schema.id, SAMPLES_CATALOG, count, rows, size))

        legacy, legacy_schemas = _catalog_rows(repo, LEGACY_CATALOG)
        if legacy is not None and not any(i.dataset == RETAIL for i in found):
            first = next((s for s in legacy_schemas if s.name == RETAIL_SCHEMAS[0]), None)
            count, rows, size = totals([s.id for s in legacy_schemas])
            namespace_id = first.id if first is not None else legacy.id
            found.append(
                Installed(RETAIL, RETAIL_SCHEMAS[0], None, namespace_id, LEGACY_CATALOG, count, rows, size, True)
            )
    return found


def is_installed(dataset: str, scale: float | None) -> bool:
    wanted = schemas_of(dataset, scale)[0]
    return any(i.dataset == dataset and i.schema == wanted for i in installed())


def jobs() -> list[Job]:
    """The running load and loads that ended in the last ten minutes, newest first."""
    now = time.time()
    with _jobs_lock:
        for job_id in [j.id for j in _jobs.values() if j.finished_at and now - j.finished_at > _KEEP_FINISHED_SECONDS]:
            del _jobs[job_id]
        return sorted((replace(j) for j in _jobs.values()), key=lambda j: j.started_at, reverse=True)


def get_job(job_id: str) -> Job | None:
    """A copy of the job, so a reader never holds the object the loading thread writes."""
    with _jobs_lock:
        job = _jobs.get(job_id)
        return replace(job) if job is not None else None


def cancel(job_id: str) -> Job | None:
    with _jobs_lock:
        job = _jobs.get(job_id)
        if job is None:
            return None
        if job.status == "running":
            job.cancel_requested = True
            job.step = "Cancelling"
        return replace(job)


def _new_job(dataset: str, scale: float | None) -> Job:
    """Check the load may start and register its job; one load runs at a time."""
    if dataset not in DATASETS:
        raise SampleError(f"There is no sample dataset named '{dataset}'.")
    scale = None if dataset == RETAIL else _checked_scale(scale)
    rows, size = estimate(dataset, scale)
    available = free_bytes()
    if available is not None and size * 1.25 > available:
        raise SampleError(
            f"This needs about {_human_bytes(size)} of disk space and {_human_bytes(available)} is free. "
            "Choose a smaller scale factor or free up space."
        )
    tables = len(retail.TABLES) if dataset == RETAIL else len(tpch.TABLES)
    job = Job(id=uuid.uuid4().hex[:12], dataset=dataset, scale=scale, rows_total=rows, tables_total=tables)
    with _jobs_lock:
        running = next((j for j in _jobs.values() if j.status == "running"), None)
        if running is not None:
            raise SampleConflict(f"{DATASETS[running.dataset].title} is loading; wait for it to finish.")
        if is_installed(dataset, scale):
            label = DATASETS[dataset].title + (f" at scale factor {tpch.scale_label(scale)}" if scale else "")
            raise SampleConflict(f"{label} is loaded already.")
        _jobs[job.id] = job
    return job


def _human_bytes(size: float) -> str:
    for unit in ("B", "KB", "MB", "GB"):
        if size < 1024:
            return f"{size:.0f} {unit}"
        size /= 1024
    return f"{size:.1f} TB"


def start(dataset: str, scale: float | None, user_id: int) -> Job:
    """Start loading ``dataset`` in the background and answer its job."""
    job = _new_job(dataset, scale)
    threading.Thread(target=_run, args=(job, user_id), name=f"sample-load-{job.id}", daemon=True).start()
    return job


def install(dataset: str, scale: float | None, user_id: int, on_progress: Callable[[Job], None] | None = None) -> Job:
    """Load ``dataset`` in this thread and answer the finished job; ``on_progress`` is called after each chunk."""
    job = _new_job(dataset, scale)
    _run(job, user_id, on_progress)
    return job


def _run(job: Job, user_id: int, on_progress: Callable[[Job], None] | None = None) -> None:
    """Load, and on a cancel or failure drop what was created; the job ends only once that is done."""
    created: list[int] = []
    status, step, error = "failed", "Failed", "The load stopped unexpectedly."
    try:
        try:
            if job.dataset == RETAIL:
                _load_retail(job, user_id, created, on_progress)
            else:
                _load_tpch(job, user_id, created, on_progress)
            status, step, error = "done", "Loaded", None
        except _Cancelled:
            status, step, error = "cancelled", "Cancelled", None
        except Exception as exc:
            logger.warning("Loading sample dataset %s failed", job.dataset, exc_info=True)
            error = str(exc) or exc.__class__.__name__
        if status != "done":
            job.step = "Removing what was written"
            _drop_namespaces(created, user_id)
    finally:
        with _jobs_lock:
            job.status, job.step, job.error, job.table, job.finished_at = status, step, error, None, time.time()
        if on_progress is not None:
            on_progress(job)


def _schema_namespace(schema: str, description: str, user_id: int, created: list[int]) -> int:
    with get_db_context() as db:
        repo = SQLAlchemyCatalogRepository(db)
        service = CatalogService(repo)
        catalog = _ensure_namespace(
            service, repo, db, SAMPLES_CATALOG, None, user_id, "Sample datasets for exploring and benchmarking"
        )
        existing = repo.get_namespace_by_name(schema, catalog.id)
        namespace = _ensure_namespace(service, repo, db, schema, catalog.id, user_id, description)
        if existing is None:
            created.append(namespace.id)
        return namespace.id


def _write(
    job: Job,
    name: str,
    description: str,
    plans,
    namespace_id: int,
    user_id: int,
    on_progress: Callable[[Job], None] | None,
) -> None:
    from flowfile_core.flowfile.flow_graph.catalog_write import write_generated_table

    rows_before = job.rows_written
    job.table, job.step = name, f"Writing {name}"
    if on_progress is not None:
        on_progress(job)

    def chunk_written(rows: int) -> None:
        job.rows_written = rows_before + rows
        if on_progress is not None:
            on_progress(job)
        if job.cancel_requested:
            raise _Cancelled

    if job.cancel_requested:
        raise _Cancelled
    write_generated_table(
        plans=plans,
        table_name=name,
        namespace_id=namespace_id,
        description=description,
        user_id=user_id,
        on_chunk=chunk_written,
    )
    job.tables_done += 1


def _load_tpch(job: Job, user_id: int, created: list[int], on_progress) -> None:
    scale = job.scale
    namespace_id = _schema_namespace(
        job.schema, f"TPC-H at scale factor {tpch.scale_label(scale)}, generated by Flowfile", user_id, created
    )
    job.namespace_id = namespace_id
    for table in tpch.TABLES:
        plans = (table.build(scale, low, high) for low, high in table.chunks(scale))
        _write(job, table.name, table.description, plans, namespace_id, user_id, on_progress)
    job.step, job.table = "Registering benchmark queries", None
    if on_progress is not None:
        on_progress(job)
    _register_queries(scale, job.schema, namespace_id, user_id)
    job.step = "Registering benchmark flows"
    if on_progress is not None:
        on_progress(job)
    _register_flows(job.schema, namespace_id, user_id)
    job.rows_total = job.rows_written


def _register_flows(schema: str, namespace_id: int, user_id: int) -> None:
    """Build and register the benchmark flows beside the tables they read; they are not run."""
    from flowfile_core.catalog.samples import tpch_flows
    from flowfile_core.flowfile.catalog_helpers import register_python_editor_flow

    for flow in tpch_flows.FLOWS:
        try:
            graph = tpch_flows.build(flow, schema)
            path = storage.python_editor_flows_directory / f"{schema}_bench_{flow.key}.yaml"
            register_python_editor_flow(
                graph, name=flow.name, namespace_id=namespace_id, flow_path=str(path), user_id=user_id
            )
        except Exception:
            logger.warning("Could not register the %s benchmark flow", flow.name, exc_info=True)


def _query_columns(sql: str, schema: str, scale: float) -> list[dict]:
    """A query's result columns, planned over the tables' empty plans, so no data is read."""
    import polars as pl

    from flowfile_core.catalog.text_utils import rewrite_qualified_references

    frames = {f"{schema}.{t.name}": t.build(scale, 0, 0) for t in tpch.TABLES}
    plan = pl.SQLContext(frames).execute(rewrite_qualified_references(sql, frames))
    return [{"name": name, "dtype": dtype_text(dtype)} for name, dtype in plan.collect_schema().items()]


def _register_queries(scale: float, schema: str, namespace_id: int, user_id: int) -> None:
    """Register each benchmark query as a query virtual table beside the tables it reads."""
    from flowfile_core.catalog.samples.tpch_queries import QUERIES

    with get_db_context() as db:
        service = CatalogService(SQLAlchemyCatalogRepository(db))
        for query in QUERIES:
            sql = query.for_schema(schema)
            try:
                service.create_query_virtual_table(
                    name=query.table_name,
                    owner_id=user_id,
                    sql_query=sql,
                    namespace_id=namespace_id,
                    description=f"TPC-H Q{query.number}: {query.title}. {query.description}",
                    schema=_query_columns(sql, schema, scale),
                )
            except Exception:
                logger.warning("Could not register TPC-H Q%s as a virtual table", query.number, exc_info=True)


def _import_demo_flow(yaml_name: str, name: str, namespace_id: int, user_id: int):
    """Load a bundled demo flow and register it under ``namespace_id``; answers ``(registration_id, flow)``.

    Catalog readers and writers in the bundled YAML name their target (``catalog_full_table_name`` /
    ``namespace_full_name``), resolved at run time, so no id needs repointing.
    """
    from flowfile_core.flowfile.catalog_helpers import register_python_editor_flow
    from flowfile_core.flowfile.manage.io_flowfile import open_flow

    flow = open_flow(DEMO_FLOWS_DIR / yaml_name, user_id=user_id)
    flow_path = storage.python_editor_flows_directory / yaml_name
    reg_id = register_python_editor_flow(
        flow, name=name, namespace_id=namespace_id, flow_path=str(flow_path), user_id=user_id
    )
    return reg_id, flow


def _load_retail(job: Job, user_id: int, created: list[int], on_progress) -> None:
    analytics_id = _schema_namespace(
        RETAIL_SCHEMAS[0], "Sales, customers and products of the retail starter", user_id, created
    )
    market_id = _schema_namespace(RETAIL_SCHEMAS[1], "Daily-synced market data", user_id, created)
    job.namespace_id = analytics_id
    today = datetime.date.today()
    for table in retail.TABLES:
        _write(job, table.name, table.description, [table.build(today)], analytics_id, user_id, on_progress)

    job.step = "Registering flows"
    if on_progress is not None:
        on_progress(job)
    _, sales_flow = _import_demo_flow("demo_sales_by_region.yaml", SALES_FLOW_NAME, analytics_id, user_id)
    try:
        sales_flow._system_run = True
        result = sales_flow.run_graph()
        if result is not None and not result.success:
            logger.warning("The %s flow did not finish its first run", SALES_FLOW_NAME)
    except Exception:
        logger.warning("The %s flow did not finish its first run", SALES_FLOW_NAME, exc_info=True)

    fx_reg, _ = _import_demo_flow("demo_fx_sync.yaml", FX_FLOW_NAME, market_id, user_id)
    with get_db_context() as db:
        service = CatalogService(SQLAlchemyCatalogRepository(db))
        existing = service.list_schedules(registration_id=fx_reg)
        if existing:
            schedule_id = existing[0].id
        else:
            schedule_id = service.create_schedule(
                registration_id=fx_reg,
                owner_id=user_id,
                schedule_type="cron",
                cron_expression=FX_CRON,
                cron_timezone="UTC",
                name=FX_FLOW_NAME,
                description="Daily FX rate sync",
            ).id
        _trigger_immediate_populate(service, schedule_id, user_id)
    job.rows_total = job.rows_written


def _removal_blocker(service, repo, namespace, user_id: int) -> str | None:
    """What in ``namespace`` a removal would not delete, so it is refused before anything goes."""
    if repo.count_children(namespace.id):
        return f"{namespace.name} holds schemas of its own"
    if repo.count_notebooks_in_namespace(namespace.id):
        return f"{namespace.name} holds a notebook"
    for flow in service.list_flows(user_id, namespace_id=namespace.id):
        if repo.count_active_artifacts_for_flow(flow.id):
            return f"the flow {flow.name} in {namespace.name} has artifacts"
    return None


def _drop_namespace(service, repo, namespace, user_id: int, summary: dict) -> None:
    for flow in service.list_flows(user_id, namespace_id=namespace.id):
        for schedule in service.list_schedules(registration_id=flow.id):
            service.delete_schedule(schedule.id)
            summary["schedules"] += 1
        service.delete_flow(flow.id, delete_file=True)
        summary["flows"] += 1
    for table in service.list_tables(namespace_id=namespace.id):
        service.delete_table(table.id, delete_file=True)
        summary["tables"] += 1
    service.delete_namespace(namespace.id)
    summary["namespaces"] += 1


def _drop_empty_catalog(service, repo, name: str, summary: dict) -> None:
    catalog = repo.get_namespace_by_name(name, None)
    if catalog is not None and not repo.list_child_namespaces(catalog.id):
        service.delete_namespace(catalog.id)
        summary["namespaces"] += 1


def _empty_summary() -> dict:
    return {"removed": False, "tables": 0, "flows": 0, "schedules": 0, "namespaces": 0}


def _drop_namespaces(namespace_ids: list[int], user_id: int) -> None:
    """Remove the schemas a load created before it stopped."""
    if not namespace_ids:
        return
    summary = _empty_summary()
    try:
        with get_db_context() as db:
            repo = SQLAlchemyCatalogRepository(db)
            service = CatalogService(repo)
            for namespace_id in namespace_ids:
                namespace = repo.get_namespace(namespace_id)
                if namespace is not None:
                    _drop_namespace(service, repo, namespace, user_id, summary)
            _drop_empty_catalog(service, repo, SAMPLES_CATALOG, summary)
    except Exception:
        logger.warning("Could not remove the schemas of an unfinished sample load", exc_info=True)


def remove(dataset: str, scale: float | None, user_id: int) -> dict:
    """Remove ``dataset`` (one TPC-H scale) with its tables, flows and schedules; answers what went."""
    wanted = set(schemas_of(dataset, scale))
    with _jobs_lock:
        if any(j.status == "running" and j.dataset == dataset for j in _jobs.values()):
            raise SampleConflict(f"{DATASETS[dataset].title} is loading; cancel it first.")
    summary = _empty_summary()
    with get_db_context() as db:
        repo = SQLAlchemyCatalogRepository(db)
        service = CatalogService(repo)
        _, schemas = _catalog_rows(repo, SAMPLES_CATALOG)
        targets = [schema for schema in schemas if schema.name in wanted]
        if dataset == RETAIL:
            targets += _catalog_rows(repo, LEGACY_CATALOG)[1]
        for schema in targets:
            blocker = _removal_blocker(service, repo, schema, user_id)
            if blocker is not None:
                raise SampleConflict(f"Nothing was removed: {blocker}. Move or delete it first.")
        removed: list[str] = []
        for schema in targets:
            try:
                _drop_namespace(service, repo, schema, user_id, summary)
            except Exception as exc:
                logger.warning("Removing sample schema %s failed", schema.name, exc_info=True)
                done = f"Removed {', '.join(removed)}; " if removed else ""
                raise SampleRemovalIncomplete(
                    f"{done}stopped at {schema.name}: {exc}. Remove the dataset again to finish."
                ) from exc
            removed.append(schema.name)
        _drop_empty_catalog(service, repo, SAMPLES_CATALOG, summary)
        if dataset == RETAIL:
            _drop_empty_catalog(service, repo, LEGACY_CATALOG, summary)
    summary["removed"] = summary["namespaces"] > 0
    logger.info("Sample dataset %s removed: %s", dataset, summary)
    return summary


__all__ = [
    "Installed",
    "Job",
    "SampleConflict",
    "SampleError",
    "SampleRemovalIncomplete",
    "TPCH_SCALES",
    "cancel",
    "estimate",
    "free_bytes",
    "get_job",
    "install",
    "installed",
    "jobs",
    "remove",
    "schemas_of",
    "start",
]
