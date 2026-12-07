"""A notebook kernel writes a table into a schema of the hub's catalog, as a flow's Catalog Writer writes one.

The kernel stages its frame as Parquet in its own folder and posts ``POST /catalog/tables/write`` with the hub schema's
id; core asks the hub for the write's target under a run of its own, writes on the worker embedded in this process,
registers a new table on the hub and answers the hub's row. A kernel that names no schema is given the hub's default
one where the hub's catalog is of record. The hub is the served fake on the suite's MinIO (``test_hub_tables_e2e``).
"""

import uuid
from types import SimpleNamespace

import polars as pl
import pytest
from fastapi.testclient import TestClient

from flowfile_core import main
from flowfile_core.auth.jwt import create_kernel_token
from flowfile_core.catalog import table_sources
from flowfile_core.database import models as db_models
from flowfile_core.database.connection import get_db_context
from flowfile_core.hub_client import vend
from flowfile_core.routes.catalog import NO_REMOTE_DEFAULT_SCHEMA
from shared.server_extension import Identity
from shared.storage_config import storage
from shared.tests import toy_server_extension
from tests.flowfile.execution import test_hub_tables_e2e as e2e
from tests.test_catalog_cloud_virtual import requires_minio

pytestmark = [requires_minio, pytest.mark.usefixtures("protocol_on")]
serve_fake = e2e.serve_fake
store = e2e.store
hub = e2e.hub
FRAME = pl.DataFrame({"a": [1, 2, 3], "b": ["x", "y", "z"]})


@pytest.fixture(autouse=True)
def embedded_compute(monkeypatch):
    monkeypatch.setenv("FLOWFILE_COMPUTE_BACKEND", "local")
    monkeypatch.setattr(table_sources, "_listed", {})


@pytest.fixture
def kernel():
    """A kernel of user 1, the person ``hub`` connects: ``headers`` sign as its runtime does, ``stage`` writes a frame
    where the runtime stages one and answers its name."""
    kernel_id = f"kernel-{uuid.uuid4().hex[:8]}"
    with get_db_context() as db:
        db.add(db_models.Kernel(id=kernel_id, name="k", user_id=1, token_id="t1"))
        db.commit()
    staging = storage.kernel_directory(kernel_id) / "catalog_writes"
    staging.mkdir(parents=True, exist_ok=True)

    def stage(frame: pl.DataFrame) -> str:
        name = f"{uuid.uuid4().hex}.parquet"
        frame.write_parquet(staging / name)
        return name

    token = create_kernel_token(1, kernel_id, "t1")
    yield SimpleNamespace(headers={"X-Internal-Token": token, "X-Kernel-Id": kernel_id}, stage=stage, staging=staging)
    with get_db_context() as db:
        db.query(db_models.Kernel).filter(db_models.Kernel.id == kernel_id).delete()
        db.commit()


def _write(kernel, name: str, namespace_id: int, frame: pl.DataFrame, mode: str = "overwrite"):
    body = {"name": name, "namespace_id": namespace_id, "write_mode": mode, "merge_keys": None, "file": None}
    body["file"] = kernel.stage(frame)
    return TestClient(main.app).post("/catalog/tables/write", json=body, headers=kernel.headers), body["file"]


def test_a_kernel_writes_a_new_table_into_a_hub_schema_and_the_hub_registers_it(hub, kernel):
    resp, file = _write(kernel, "made_in_a_cell", -hub.sales["id"], FRAME)

    assert resp.status_code == 200, resp.text
    row = resp.json()
    assert (row["name"], row["source"], row["table_type"]) == ("made_in_a_cell", "hub", "virtual")
    assert row["id"] < 0 and row["namespace_id"] == -hub.sales["id"]
    [vended] = hub.fake.vend_calls
    assert vended["write_namespace_ids"] == [hub.sales["id"]] and vended["run_id"].startswith("kernel-write-")
    [registered] = hub.fake.registered
    assert registered["namespace_id"] == hub.sales["id"]
    assert registered["table_path"].startswith(f"{hub.storage_uri}/made_in_a_cell_")
    written = pl.read_delta(registered["table_path"], storage_options=e2e.MINIO_OPTIONS)
    assert written.sort("a").equals(FRAME)
    assert not (kernel.staging / file).exists()
    assert not any(run_id.startswith("kernel-write-") for run_id in vend._held)
    with get_db_context() as db:
        assert db.query(db_models.CatalogTable).filter_by(name="made_in_a_cell").count() == 0


def test_a_kernel_appends_to_a_hub_table_and_registers_nothing(hub, kernel):
    more = pl.DataFrame({"id": [6], "country": ["FR"], "amount": [60]})

    resp, _ = _write(kernel, "orders", -hub.sales["id"], more, mode="append")

    assert resp.status_code == 200, resp.text
    assert resp.json()["id"] == -hub.orders["id"]
    assert hub.fake.registered == []
    written = pl.read_delta(hub.orders["file_path"], storage_options=e2e.MINIO_OPTIONS)
    assert written.sort("id")["id"].to_list() == [1, 2, 3, 4, 5, 6]


def test_a_hub_schema_its_owner_may_only_read_is_refused_with_the_hubs_sentence(hub, kernel):
    hub.fake.grants[hub.sales["id"]] = "use"
    hub.fake.says_sentences = True

    resp, _ = _write(kernel, "made_in_a_cell", -hub.sales["id"], FRAME)

    assert resp.status_code == 403, resp.text
    assert resp.json()["detail"].startswith(f"You can read {hub.fake._full_name(hub.sales['id'])} but not write to it")
    assert hub.fake.registered == []


def test_a_namespace_the_hub_does_not_list_is_404_and_the_staged_file_stays(hub, kernel):
    resp, file = _write(kernel, "made_in_a_cell", -987654, FRAME)

    assert resp.status_code == 404, resp.text
    assert (kernel.staging / file).is_file()
    assert hub.fake.vend_calls == []


def test_on_a_joined_server_a_kernel_is_given_the_hubs_default_schema(hub, kernel, monkeypatch):
    own = Identity(name="team", url=None, issuer=None, joined=True)
    toy_server_extension.use(monkeypatch, SimpleNamespace(identity=lambda: own))
    hub.fake.default_namespace_id = hub.sales["id"]
    client = TestClient(main.app)

    assert client.get("/catalog/default-namespace-id", headers=kernel.headers).json() == -hub.sales["id"]

    hub.fake.default_namespace_id = None
    resp = client.get("/catalog/default-namespace-id", headers=kernel.headers)
    assert resp.status_code == 422 and resp.json()["detail"] == NO_REMOTE_DEFAULT_SCHEMA


def test_a_full_name_names_its_own_hub_schema_and_a_bare_name_the_default_one(hub, kernel):
    other = hub.fake.seed_schema(hub.fake._root(hub.sales["id"]), "other")
    full_name = f"{hub.fake._full_name(hub.sales['id'])}.orders"
    client = TestClient(main.app)

    def resolve(q: str, namespace_id: int):
        params = {"q": q, "namespace_id": namespace_id}
        return client.get("/catalog/tables/resolve", params=params, headers=kernel.headers)

    assert resolve(full_name, -other["id"]).json()["table"]["id"] == -hub.orders["id"]
    assert resolve("orders", -hub.sales["id"]).json()["table"]["id"] == -hub.orders["id"]
    assert resolve("orders", -other["id"]).status_code == 404


def test_off_a_joined_server_a_kernel_keeps_this_installs_default_schema(hub, kernel):
    hub.fake.default_namespace_id = hub.sales["id"]

    answer = TestClient(main.app).get("/catalog/default-namespace-id", headers=kernel.headers).json()

    assert answer is None or answer > 0
