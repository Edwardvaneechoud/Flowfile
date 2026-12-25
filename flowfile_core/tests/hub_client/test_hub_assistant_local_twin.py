"""A question on a hub table while this Flowfile's own catalog holds a table of the same ``catalog.schema.table``
name: the answer comes from the hub's rows in one model call, and nothing of the local twin reaches a prompt.

The module skips when MinIO is not available, and the test skips without the session worker, which reads the rows.
"""

import json
import shutil
from collections import Counter

import polars as pl
import pytest

from flowfile_core.database.connection import get_db_context
from flowfile_core.database.models import CatalogNamespace, CatalogTable
from tests.ai.fake_providers import fake_litellm
from tests.flowfile.execution import test_hub_tables_e2e as e2e
from tests.hub_client import test_hub_assistant_ask as asked
from tests.hub_client import test_hub_semantic_compute as compute
from tests.semantic.world import _tables_root
from tests.test_catalog_cloud_virtual import requires_minio

pytestmark = [requires_minio, pytest.mark.usefixtures("running_worker")]
serve_fake, store, seeded, api = asked.serve_fake, asked.store, asked.seeded, asked.api
hub, _assistant = asked.hub, asked._assistant


@pytest.fixture
def twin(hub):
    """A table of this Flowfile's own catalog named as the hub's ``orders`` is, holding one other column."""
    frame = pl.DataFrame({"twin_only_column": [1, 2, 3]})
    path = _tables_root() / f"{hub.root['name']}_orders_twin"
    frame.write_delta(str(path))
    with get_db_context() as db:
        catalog = CatalogNamespace(name=hub.root["name"], level=0, owner_id=1)
        db.add(catalog)
        db.flush()
        sales = CatalogNamespace(name="sales", level=1, parent_id=catalog.id, owner_id=1)
        db.add(sales)
        db.flush()
        row = CatalogTable(
            name="orders",
            namespace_id=sales.id,
            owner_id=1,
            file_path=str(path),
            storage_format="delta",
            schema_json=json.dumps([{"name": n, "dtype": str(t)} for n, t in frame.schema.items()]),
            table_type="physical",
            row_count=frame.height,
            column_count=frame.width,
        )
        db.add(row)
        db.commit()
        ids = row.id, sales.id, catalog.id
    try:
        yield ids[0]
    finally:
        with get_db_context() as db:
            db.query(CatalogTable).filter(CatalogTable.id == ids[0]).delete()
            db.query(CatalogNamespace).filter(CatalogNamespace.id.in_(ids[1:])).delete()
            db.commit()
        shutil.rmtree(path, ignore_errors=True)


def test_a_question_on_a_hub_table_is_answered_from_its_rows_beside_a_local_table_of_the_same_name(
    api, hub, twin, monkeypatch
):
    recorder = fake_litellm(monkeypatch, [asked.BY_COUNTRY, asked.BY_COUNTRY])

    task = asked._ask(api, question=asked.QUESTION, table_ids=[compute._orders_id(hub)])

    assert (task["status"], task["outcome"]) == ("done", "answer"), task
    assert {country: rows for country, rows in task["table"]["rows"]} == Counter(e2e.ORDERS["country"])
    assert task["tables"] == [{"table_id": compute._orders_id(hub), "name": asked._name(hub)}]
    assert len(recorder.calls) == 1, "no repair round"
    assert "twin_only_column" not in recorder.sent
