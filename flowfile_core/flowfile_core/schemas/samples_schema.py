"""Wire models of the sample-data routes (``routes/catalog_samples.py``)."""

from pydantic import BaseModel


class SampleTableOut(BaseModel):
    name: str
    description: str
    rows: int


class SampleScaleOut(BaseModel):
    scale: float
    label: str
    schema_name: str
    rows: int
    estimated_bytes: int
    tables: list[SampleTableOut]
    installed: bool


class InstalledSampleOut(BaseModel):
    schema_name: str
    scale: float | None
    namespace_id: int
    catalog: str
    tables: int
    rows: int
    size_bytes: int
    legacy: bool


class SampleJobOut(BaseModel):
    id: str
    dataset: str
    scale: float | None
    schema_name: str
    status: str
    step: str
    table: str | None
    tables_done: int
    tables_total: int
    rows_written: int
    rows_total: int
    started_at: float
    finished_at: float | None
    error: str | None
    namespace_id: int | None


class SampleDatasetOut(BaseModel):
    key: str
    title: str
    tagline: str
    description: str
    kind: str
    tables: list[SampleTableOut]
    flows: list[str]
    estimated_rows: int
    estimated_bytes: int
    scales: list[SampleScaleOut]
    default_scale: float | None
    installed: list[InstalledSampleOut]


class SamplesOverviewOut(BaseModel):
    catalog: str
    can_manage: bool
    free_bytes: int | None
    datasets: list[SampleDatasetOut]
    jobs: list[SampleJobOut]


class SampleLoadIn(BaseModel):
    scale: float | None = None


class SampleRemovedOut(BaseModel):
    removed: bool
    tables: int
    flows: int
    schedules: int
    namespaces: int


class BenchmarkQueryOut(BaseModel):
    number: int
    title: str
    description: str
    sql: str
