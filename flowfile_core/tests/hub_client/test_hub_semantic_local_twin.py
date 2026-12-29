"""What computes on a hub schema reads the hub's tables only, whatever this Flowfile's own tables are called: beside a
local table of the same ``catalog.schema.table`` name and beside one that shares the short name.

The module skips when MinIO is not available, and its tests skip without the session worker, which reads the rows.
"""

import json
import shutil
from collections import Counter
from collections.abc import Iterator
from contextlib import contextmanager
from types import SimpleNamespace

import polars as pl
import pytest

from flowfile_core.ai import semantic_ask_service, semantic_routes
from flowfile_core.catalog.semantic import activity, remote
from flowfile_core.database.connection import get_db_context
from flowfile_core.database.models import CatalogNamespace, CatalogTable
from tests.ai.fake_providers import RecordingProvider, fake_litellm
from tests.flowfile.execution import test_hub_tables_e2e as e2e
from tests.hub_client import test_hub_assistant_ask as asked
from tests.hub_client import test_hub_semantic_compute as compute
from tests.semantic.world import _tables_root
from tests.test_catalog_cloud_virtual import _BUCKET, requires_minio

pytestmark = [requires_minio, pytest.mark.usefixtures("running_worker")]
serve_fake, store, seeded, api = asked.serve_fake, asked.store, asked.seeded, asked.api
hub, _assistant, ai_on = asked.hub, asked._assistant, compute.ai_on

LOCAL_ROWS = pl.DataFrame({"id": [1, 2, 3], "country": ["ZZ", "ZZ", "ZZ"], "amount": [1, 1, 1]})
BY_COUNTRY = dict(Counter(e2e.ORDERS["country"]))


@contextmanager
def _local_orders(catalog: str, schema: str) -> Iterator[None]:
    """``catalog.schema.orders`` in this Flowfile's own catalog, on its own disk, with ``LOCAL_ROWS``."""
    path = _tables_root() / f"{catalog}_{schema}_orders_beside"
    LOCAL_ROWS.write_delta(str(path))
    with get_db_context() as db:
        root = CatalogNamespace(name=catalog, level=0, owner_id=1)
        db.add(root)
        db.flush()
        holder = CatalogNamespace(name=schema, level=1, parent_id=root.id, owner_id=1)
        db.add(holder)
        db.flush()
        row = CatalogTable(
            name="orders",
            namespace_id=holder.id,
            owner_id=1,
            file_path=str(path),
            storage_format="delta",
            schema_json=json.dumps([{"name": n, "dtype": str(t)} for n, t in LOCAL_ROWS.schema.items()]),
            table_type="physical",
            row_count=LOCAL_ROWS.height,
            column_count=LOCAL_ROWS.width,
        )
        db.add(row)
        db.commit()
        table_id, namespaces = row.id, (root.id, holder.id)
    try:
        yield
    finally:
        with get_db_context() as db:
            db.query(CatalogTable).filter(CatalogTable.id == table_id).delete()
            db.query(CatalogNamespace).filter(CatalogNamespace.id.in_(namespaces)).delete()
            db.commit()
        shutil.rmtree(path, ignore_errors=True)


@pytest.fixture
def twin(hub) -> Iterator[None]:
    """A local table with the full name of the hub's ``orders``."""
    with _local_orders(hub.root["name"], "sales"):
        yield


@pytest.fixture
def namesake(hub) -> Iterator[None]:
    """A local table that shares only the short name ``orders``."""
    with _local_orders("elsewhere", "other"):
        yield


def _query(api, hub, *dimensions: str) -> dict:
    answered = api.post(
        f"{compute._model(hub)}/query", json={"metric": "order_count", "dimensions": list(dimensions)}
    )
    assert answered.status_code == 200, answered.text
    assert answered.json()["error"] is None, answered.text
    return answered.json()


def test_a_metric_counts_the_hubs_rows_beside_a_local_table_of_the_same_name(api, hub, twin):
    assert {country: n for country, n in _query(api, hub, "country")["rows"]} == BY_COUNTRY
    assert _query(api, hub)["rows"] == [[5]]


def test_a_metric_split_by_two_columns_is_answered_beside_a_local_table_of_the_same_short_name(api, hub, namesake):
    rows = _query(api, hub, "country", "id")["rows"]

    assert sorted((country, i) for country, i, _n in rows) == sorted(zip(e2e.ORDERS["country"], e2e.ORDERS["id"]))


def test_ask_answers_from_the_hubs_rows(api, hub, twin, ai_on, monkeypatch):
    monkeypatch.setattr(semantic_ask_service, "_known_cache", {})
    provider = RecordingProvider(lambda _m: {"metric": "order_count", "dimensions": ["country"], "filters": []})
    monkeypatch.setattr(semantic_routes, "resolve_semantic_provider", lambda *_a, **_k: provider)

    answered = api.post("/ai/semantic/ask", json={"namespace_id": -hub.sales["id"], "question": "orders by country?"})

    assert answered.status_code == 200, answered.text
    assert {country: n for country, n in answered.json()["result"]["rows"]} == BY_COUNTRY


def test_the_assistants_metric_answer_is_the_hubs_number(api, hub, twin, monkeypatch):
    fake_litellm(monkeypatch, [asked.ORDER_COUNT])

    task = asked._ask(api, question="What is our order count?", table_ids=[compute._orders_id(hub)])

    assert (task["outcome"], task["sentence"]) == ("answer", "order_count is 5."), task


def test_a_join_is_measured_on_the_hubs_rows(api, hub, twin):
    from glosslayer.modeling import Relationship

    name, storage_uri = hub.root["name"], f"s3://{_BUCKET}/{hub.root['name']}"
    frame = pl.DataFrame(compute.COUNTRIES)
    frame.write_delta(f"{storage_uri}/countries", storage_options=e2e.MINIO_OPTIONS)
    columns = [{"name": c, "dtype": str(t)} for c, t in frame.schema.items()]
    hub.seed_table(hub.sales, "countries", file_path=f"{storage_uri}/countries", schema_columns=columns)
    join = Relationship(
        "orders_countries", f"{name}.sales.orders", f"{name}.sales.countries", on={"country": "code"},
        namespace=f"{name}.sales",
    )  # fmt: skip
    compute._state(hub, list(join.proposals()))

    answered = api.post(f"{compute._model(hub)}/joins/check")

    assert answered.status_code == 200, answered.text
    [check] = answered.json()
    assert "4 distinct in 5 rows" in check["message"], check


def test_known_values_are_the_hubs(hub, twin):
    key = f"{hub.root['name']}.sales.orders"

    with get_db_context() as db:
        service = remote.service_for(db, SimpleNamespace(id=1, is_admin=True), -hub.sales["id"])
        found = service.known_values([(key, "country")])

    assert found == {(key, "country"): sorted(BY_COUNTRY)}


def test_suggest_measures_the_hubs_rows_and_sends_what_it_sends_without_the_local_table(api, hub, monkeypatch):
    monkeypatch.setattr(activity, "_last", {})

    def suggested() -> list[dict]:
        hub.proposed.clear()
        hub.vend_calls.clear()
        remote.forget(1)
        answered = api.post(f"{compute._model(hub)}/suggest")
        assert answered.status_code == 200 and answered.json()["stats_available"], answered.text
        assert hub.vend_calls, "the statistics were read from the hub's storage"
        return list(hub.proposed)

    alone = suggested()
    with _local_orders(hub.root["name"], "sales"):
        assert suggested() == alone
