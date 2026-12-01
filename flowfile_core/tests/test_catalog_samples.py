"""The sample-data routes' refusals: none of these loads data, so no worker is needed."""

import pytest
from fastapi.testclient import TestClient

from flowfile_core import main
from flowfile_core.catalog.samples import SAMPLES_CATALOG, TPCH, installer
from flowfile_core.database.connection import get_db_context
from flowfile_core.database.models import CatalogNamespace, CatalogNotebook, FlowRegistration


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
        db.query(CatalogNotebook).filter(CatalogNotebook.namespace_id.in_(schema_ids)).delete()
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
