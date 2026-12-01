"""Sample-data routes under ``/catalog/samples`` (``catalog/samples``).

JWT-only and no trailing slashes. Listing is open to every user; loading and removing write a shared catalog, so
where sharing is on (docker, server, package) only an administrator may. Refusals are 403 / 404 / 409 / 422, never
401, which the frontend's axios interceptor reads as an expired session.
"""

from fastapi import APIRouter, Depends, HTTPException, Query

from flowfile_core.auth.jwt import get_current_active_user
from flowfile_core.auth.sharing import sharing_enabled
from flowfile_core.catalog.samples import (
    DATASETS,
    RETAIL,
    SAMPLES_CATALOG,
    TPCH,
    TPCH_DEFAULT_SCALE,
    TPCH_SCALES,
    installer,
    retail,
    tpch,
)
from flowfile_core.catalog.samples.tpch_flows import FLOWS
from flowfile_core.catalog.samples.tpch_queries import QUERIES
from flowfile_core.schemas import samples_schema as s

router = APIRouter(prefix="/catalog/samples", tags=["catalog"], dependencies=[Depends(get_current_active_user)])


def _may_manage(user) -> bool:
    return not sharing_enabled() or bool(getattr(user, "is_admin", False))


def _require_manage(current_user=Depends(get_current_active_user)):
    if not _may_manage(current_user):
        raise HTTPException(403, "Only an administrator can load or remove sample data on a shared server.")
    return current_user


def _job_out(job: installer.Job) -> s.SampleJobOut:
    return s.SampleJobOut(
        id=job.id,
        dataset=job.dataset,
        scale=job.scale,
        schema_name=job.schema,
        status=job.status,
        step=job.step,
        table=job.table,
        tables_done=job.tables_done,
        tables_total=job.tables_total,
        rows_written=job.rows_written,
        rows_total=job.rows_total,
        started_at=job.started_at,
        finished_at=job.finished_at,
        error=job.error,
        namespace_id=job.namespace_id,
    )


def _tpch_tables(scale: float) -> list[s.SampleTableOut]:
    return [s.SampleTableOut(name=t.name, description=t.description, rows=t.estimated_rows(scale)) for t in tpch.TABLES]


def _dataset_out(key: str, found: list[installer.Installed]) -> s.SampleDatasetOut:
    dataset = DATASETS[key]
    mine = [i for i in found if i.dataset == key]
    installed = [
        s.InstalledSampleOut(
            schema_name=i.schema,
            scale=i.scale,
            namespace_id=i.namespace_id,
            catalog=i.catalog,
            tables=i.tables,
            rows=i.rows,
            size_bytes=i.size_bytes,
            legacy=i.legacy,
        )
        for i in sorted(mine, key=lambda i: i.scale or 0)
    ]
    if key == RETAIL:
        rows, size = installer.estimate(RETAIL, None)
        return s.SampleDatasetOut(
            key=key,
            title=dataset.title,
            tagline=dataset.tagline,
            description=dataset.description,
            kind=dataset.kind,
            tables=[s.SampleTableOut(name=t.name, description=t.description, rows=t.rows) for t in retail.TABLES],
            flows=[installer.SALES_FLOW_NAME, installer.FX_FLOW_NAME],
            estimated_rows=rows,
            estimated_bytes=size,
            scales=[],
            default_scale=None,
            installed=installed,
        )
    loaded = {i.schema for i in mine}
    scales = sorted({*TPCH_SCALES, *(i.scale for i in mine if i.scale is not None)})
    rows, size = installer.estimate(TPCH, TPCH_DEFAULT_SCALE)
    return s.SampleDatasetOut(
        key=key,
        title=dataset.title,
        tagline=dataset.tagline,
        description=dataset.description,
        kind=dataset.kind,
        tables=_tpch_tables(TPCH_DEFAULT_SCALE),
        flows=[flow.name.removeprefix("TPC-H ") for flow in FLOWS],
        estimated_rows=rows,
        estimated_bytes=size,
        scales=[
            s.SampleScaleOut(
                scale=scale,
                label=tpch.scale_label(scale),
                schema_name=tpch.schema_name(scale),
                rows=installer.estimate(TPCH, scale)[0],
                estimated_bytes=installer.estimate(TPCH, scale)[1],
                tables=_tpch_tables(scale),
                installed=tpch.schema_name(scale) in loaded,
            )
            for scale in scales
        ],
        default_scale=TPCH_DEFAULT_SCALE,
        installed=installed,
    )


@router.get("", response_model=s.SamplesOverviewOut)
def list_samples(current_user=Depends(get_current_active_user)) -> s.SamplesOverviewOut:
    """The sample datasets, what of them the catalog holds, and the running or recently finished loads."""
    found = installer.installed()
    return s.SamplesOverviewOut(
        catalog=SAMPLES_CATALOG,
        can_manage=_may_manage(current_user),
        free_bytes=installer.free_bytes(),
        datasets=[_dataset_out(key, found) for key in DATASETS],
        jobs=[_job_out(job) for job in installer.jobs()],
    )


@router.post("/{dataset}/load", response_model=s.SampleJobOut, status_code=202)
def load_sample(dataset: str, body: s.SampleLoadIn, current_user=Depends(_require_manage)) -> s.SampleJobOut:
    """Start loading ``dataset`` (``body.scale`` for TPC-H); poll ``/jobs/{id}`` for its progress."""
    if dataset not in DATASETS:
        raise HTTPException(404, f"There is no sample dataset named '{dataset}'.")
    try:
        job = installer.start(dataset, body.scale, current_user.id)
    except installer.SampleConflict as exc:
        raise HTTPException(409, str(exc)) from None
    except installer.SampleError as exc:
        raise HTTPException(422, str(exc)) from None
    return _job_out(job)


@router.get("/jobs/{job_id}", response_model=s.SampleJobOut)
def get_job(job_id: str) -> s.SampleJobOut:
    job = installer.get_job(job_id)
    if job is None:
        raise HTTPException(404, "That load is not known; it may have finished a while ago.")
    return _job_out(job)


@router.post("/jobs/{job_id}/cancel", response_model=s.SampleJobOut)
def cancel_job(job_id: str, current_user=Depends(_require_manage)) -> s.SampleJobOut:
    """Stop a load after the chunk it is writing; the schemas it created are removed."""
    job = installer.cancel(job_id)
    if job is None:
        raise HTTPException(404, "That load is not known; it may have finished a while ago.")
    return _job_out(job)


@router.delete("/{dataset}", response_model=s.SampleRemovedOut)
def remove_sample(
    dataset: str,
    scale: float | None = Query(None),
    current_user=Depends(_require_manage),
) -> s.SampleRemovedOut:
    """Remove ``dataset`` (one TPC-H ``scale``) with its tables, flows and schedules."""
    if dataset not in DATASETS:
        raise HTTPException(404, f"There is no sample dataset named '{dataset}'.")
    try:
        return s.SampleRemovedOut(**installer.remove(dataset, scale, current_user.id))
    except installer.SampleConflict as exc:
        raise HTTPException(409, str(exc)) from None
    except installer.SampleError as exc:
        raise HTTPException(422, str(exc)) from None


@router.get("/tpch/queries", response_model=list[s.BenchmarkQueryOut])
def benchmark_queries(scale: float = Query(TPCH_DEFAULT_SCALE)) -> list[s.BenchmarkQueryOut]:
    """The TPC-H queries the SQL editor runs, written for ``scale``'s schema."""
    if not tpch.is_valid_scale(scale):
        raise HTTPException(422, "A TPC-H scale factor is between 0.001 and 1000.")
    schema = tpch.schema_name(scale)
    return [
        s.BenchmarkQueryOut(number=q.number, title=q.title, description=q.description, sql=q.for_schema(schema))
        for q in QUERIES
    ]
