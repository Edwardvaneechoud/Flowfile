"""Sample data: the routes' refusals, and real loads, cancels and removals through the session's worker."""

from pathlib import Path

import polars as pl
import pytest
from fastapi.testclient import TestClient

from flowfile_core import main
from flowfile_core.catalog.samples import RETAIL, SAMPLES_CATALOG, TPCH, installer, retail, tpch
from flowfile_core.catalog.samples.tpch_flows import FLOWS
from flowfile_core.catalog.samples.tpch_queries import QUERIES
from flowfile_core.database.connection import get_db_context
from flowfile_core.database.models import (
    CatalogNamespace,
    CatalogNotebook,
    CatalogTable,
    FlowRegistration,
    FlowSchedule,
)
from flowfile_core.flowfile.flow_graph.catalog_write import write_generated_table
from shared.storage_config import storage

SMALLEST = 0.001


def _client() -> TestClient:
    with TestClient(main.app) as c:
        token = c.post("/auth/token").json()["access_token"]
    client = TestClient(main.app)
    client.headers = {"Authorization": f"Bearer {token}"}
    return client


client = _client()


def _drop_samples() -> None:
    with get_db_context() as db:
        catalog = db.query(CatalogNamespace).filter_by(name=SAMPLES_CATALOG, parent_id=None).first()
        if catalog is None:
            return
        schema_ids = [n.id for n in db.query(CatalogNamespace).filter_by(parent_id=catalog.id)]
        flow_ids = [f.id for f in db.query(FlowRegistration).filter(FlowRegistration.namespace_id.in_(schema_ids))]
        db.query(FlowSchedule).filter(FlowSchedule.registration_id.in_(flow_ids)).delete()
        db.query(CatalogNotebook).filter(CatalogNotebook.namespace_id.in_(schema_ids)).delete()
        db.query(CatalogTable).filter(CatalogTable.namespace_id.in_(schema_ids)).delete()
        db.query(FlowRegistration).filter(FlowRegistration.namespace_id.in_(schema_ids)).delete()
        db.query(CatalogNamespace).filter(CatalogNamespace.id.in_(schema_ids)).delete()
        db.delete(catalog)
        db.commit()


@pytest.fixture(autouse=True)
def no_samples():
    _drop_samples()
    yield
    _drop_samples()


def _schema(name: str) -> int:
    return installer._schema_namespace(name, "test", 1, [])


@pytest.mark.parametrize("name", ["tpch_sf0", "tpch_sf5000", "tpch_sf1e-2", "tpch_sfx"])
def test_a_schema_that_names_no_valid_scale_is_no_tpch_sample(name):
    assert installer._scale_of(name) is None


def test_the_listing_answers_with_an_out_of_range_tpch_schema_under_samples():
    _schema("tpch_sf0")
    _schema("tpch_sf0_01")

    response = client.get("/catalog/samples")

    assert response.status_code == 200
    tpch = next(d for d in response.json()["datasets"] if d["key"] == TPCH)
    assert [i["schema_name"] for i in tpch["installed"]] == ["tpch_sf0_01"]


def test_removing_a_sample_whose_schema_holds_a_notebook_removes_nothing():
    schema_id = _schema("tpch_sf1")
    with get_db_context() as db:
        db.add(FlowRegistration(name="bench", flow_path="/nonexistent/bench.yaml", namespace_id=schema_id, owner_id=1))
        db.add(CatalogNotebook(name="mine", namespace_id=schema_id, owner_id=1))
        db.commit()

    response = client.delete("/catalog/samples/tpch", params={"scale": 1})

    assert response.status_code == 409
    assert "notebook" in response.json()["detail"]
    with get_db_context() as db:
        assert db.get(CatalogNamespace, schema_id) is not None
        assert db.query(FlowRegistration).filter_by(namespace_id=schema_id).count() == 1


def test_the_old_demo_routes_are_gone():
    assert client.post("/catalog/seed-demo").status_code in (404, 405)
    assert client.post("/catalog/remove-demo").status_code in (404, 405)


def _catalog_files() -> set[Path]:
    return {p for p in storage.catalog_tables_directory.rglob("*") if p.is_file()}


def _installed(dataset: str) -> list[installer.Installed]:
    return [i for i in installer.installed() if i.dataset == dataset]


def _samples_catalog_exists() -> bool:
    with get_db_context() as db:
        return db.query(CatalogNamespace).filter_by(name=SAMPLES_CATALOG, parent_id=None).first() is not None


def test_tpch_loads_and_removes_at_the_smallest_scale():
    job = installer.install(TPCH, SMALLEST, 1)

    assert job.status == "done", job.error
    [found] = _installed(TPCH)
    assert (found.schema, found.tables, found.rows) == (tpch.schema_name(SMALLEST), len(tpch.TABLES), job.rows_written)
    assert job.rows_written > 0
    with get_db_context() as db:
        views = db.query(CatalogTable).filter_by(namespace_id=found.namespace_id, table_type="virtual").count()
        flows = db.query(FlowRegistration).filter_by(namespace_id=found.namespace_id).count()
    assert (views, flows) == (len(QUERIES), len(FLOWS))
    assert client.post("/catalog/samples/tpch/load", json={"scale": SMALLEST}).status_code == 409

    response = client.delete("/catalog/samples/tpch", params={"scale": SMALLEST})

    assert response.status_code == 200, response.text
    assert response.json()["tables"] == len(tpch.TABLES) + len(QUERIES)
    assert response.json()["flows"] == len(FLOWS)
    assert _installed(TPCH) == []
    assert not _samples_catalog_exists()


def test_retail_loads_with_its_flows_and_schedule_and_removes(monkeypatch):
    monkeypatch.setattr(installer, "_trigger_immediate_populate", lambda *args: "skipped")  # its first run calls a web API

    job = installer.install(RETAIL, None, 1)

    assert job.status == "done", job.error
    [found] = _installed(RETAIL)
    assert job.rows_written == sum(t.rows for t in retail.TABLES)
    assert found.tables == len(retail.TABLES) + 1  # the Sales by Region flow's first run writes its summary

    removed = installer.remove(RETAIL, None, 1)

    assert (removed["flows"], removed["schedules"]) == (2, 1)
    assert _installed(RETAIL) == []
    assert not _samples_catalog_exists()


def test_a_cancel_partway_through_a_table_keeps_no_rows_or_files():
    files_before = _catalog_files()
    third_table_started_at: dict[str, int] = {}

    def cancel_inside_the_third_table(job: installer.Job) -> None:
        if job.status != "running" or job.tables_done != 2:
            return
        started = third_table_started_at.setdefault("rows", job.rows_written)
        if job.rows_written > started:
            installer.cancel(job.id)

    job = installer.install(TPCH, SMALLEST, 1, on_progress=cancel_inside_the_third_table)

    assert job.status == "cancelled"
    assert job.tables_done == 2
    assert _installed(TPCH) == []
    assert not _samples_catalog_exists()
    assert _catalog_files() == files_before


def test_write_generated_table_commits_each_chunk_and_registers_the_table():
    namespace_id = _schema("generated")
    counts: list[int] = []

    table_id = write_generated_table(
        plans=iter([pl.LazyFrame({"id": [1, 2]}), pl.LazyFrame({"id": [3]})]),
        table_name="chunks",
        namespace_id=namespace_id,
        description="two chunks",
        user_id=1,
        on_chunk=counts.append,
    )

    assert counts == [2, 3]
    with get_db_context() as db:
        table = db.get(CatalogTable, table_id)
        assert (table.name, table.row_count) == ("chunks", 3)
        path = table.file_path
    assert sorted(pl.read_delta(path)["id"].to_list()) == [1, 2, 3]


def test_write_generated_table_stopped_by_on_chunk_leaves_no_table():
    namespace_id = _schema("generated")
    files_before = _catalog_files()

    def stop(_rows: int) -> None:
        raise RuntimeError("stop here")

    with pytest.raises(RuntimeError, match="stop here"):
        write_generated_table(
            plans=iter([pl.LazyFrame({"id": [1]}), pl.LazyFrame({"id": [2]})]),
            table_name="stopped",
            namespace_id=namespace_id,
            description=None,
            user_id=1,
            on_chunk=stop,
        )

    with get_db_context() as db:
        assert db.query(CatalogTable).filter_by(namespace_id=namespace_id).count() == 0
    assert _catalog_files() == files_before
