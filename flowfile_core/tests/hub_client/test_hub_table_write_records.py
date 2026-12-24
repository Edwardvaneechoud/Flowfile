"""A run or a notebook that writes a hub table again gives the hub that write's facts, once per write.

The Catalog Writer runs on the worker embedded in this process against the served fake hub on the suite's MinIO
(``test_hub_tables_e2e``). In every write mode the hub's refresh route gets the columns, row count and size the table
has after the write; a new table is registered and not refreshed, a write that changed nothing tells the hub nothing,
and a hub that takes no facts leaves the run green with a line in its log. A kernel's write does the same.
"""

from pathlib import Path

import httpx
import polars as pl
import pytest
from deltalake import DeltaTable

from flowfile_core.schemas import input_schema
from tests.flowfile.conftest import add_test_manual_input
from tests.flowfile.execution import test_hub_tables_e2e as e2e
from tests.flowfile.execution.graph_helpers import add_promise, connect, make_graph
from tests.hub_client import test_kernel_hub_table_writes as kernel_writes
from tests.test_catalog_cloud_virtual import requires_minio

pytestmark = [requires_minio, pytest.mark.usefixtures("protocol_on")]
serve_fake = e2e.serve_fake
store = e2e.store
hub = e2e.hub
embedded_compute = kernel_writes.embedded_compute
kernel = kernel_writes.kernel

CHANGED = [{"id": 1, "country": "FR", "amount": 11}, {"id": 6, "country": "FR", "amount": 60}]
WIDER = [{"id": 7, "country": "FR", "amount": 70, "note": "late"}]
ORDERS_COLUMNS = ["id", "country", "amount"]


def write(hub, rows: list[dict], table: str = "orders", mode: str = "overwrite", empty: bool = False, **settings):
    """Run a flow that writes ``rows`` to the hub table ``table`` in ``mode``, with ``empty`` none of them; its log."""
    graph = make_graph(9921, execution_location="local")
    try:
        add_test_manual_input(graph, rows, node_id=1)
        if empty:
            raw = input_schema.RawData.from_pylist(rows)
            raw.data = [[] for _ in raw.columns]
            graph.add_manual_input(input_schema.NodeManualInput(flow_id=9921, node_id=1, raw_data_format=raw))
        add_promise(graph, 2, "catalog_writer")
        writes = input_schema.CatalogWriteSettings(
            table_name=table,
            source="hub",
            namespace_full_name=hub.fake._full_name(hub.sales["id"]),
            write_mode=mode,
            **settings,
        )
        graph.add_catalog_writer(
            input_schema.NodeCatalogWriter(
                flow_id=9921, node_id=2, depending_on_id=1, user_id=1, catalog_write_settings=writes
            )
        )
        connect(graph, 1, 2)
        run_info = e2e.run(graph)
        assert run_info.success is True, [(r.node_id, r.error) for r in run_info.node_step_result]
        return Path(graph.flow_logger.log_file_path).read_text()
    finally:
        graph.close_flow()


def stored(path: str) -> dict:
    """What the table at ``path`` holds, read from its storage: the facts a refresh must carry."""
    frame = pl.read_delta(path, storage_options=e2e.MINIO_OPTIONS)
    files = pl.DataFrame(DeltaTable(path, storage_options=e2e.MINIO_OPTIONS).get_add_actions(flatten=True))
    return {
        "schema_columns": [{"name": name, "dtype": str(dtype)} for name, dtype in frame.schema.items()],
        "row_count": frame.height,
        "column_count": frame.width,
        "size_bytes": files["size_bytes"].sum(),
    }


def refuse_facts(hub, monkeypatch) -> None:
    """The hub answers its refresh route with a 403 and every other route as before."""
    answers = hub.fake._catalog_row

    def refusing(method, path, body, params=None):
        if path.endswith("/refresh"):
            return httpx.Response(403, json={"detail": "This table is closed to you"})
        return answers(method, path, body, params)

    monkeypatch.setattr(hub.fake, "_catalog_row", refusing)


@pytest.mark.parametrize(
    "mode, rows, keys, columns, count",
    [
        ("overwrite", WIDER, [], [*ORDERS_COLUMNS, "note"], 1),
        ("append", WIDER, [], [*ORDERS_COLUMNS, "note"], 6),
        ("upsert", CHANGED, ["id"], ORDERS_COLUMNS, 6),
        ("update", CHANGED, ["id"], ORDERS_COLUMNS, 5),
        ("delete", CHANGED, ["id"], ORDERS_COLUMNS, 4),
    ],
)
def test_each_write_to_an_existing_table_gives_the_hub_the_facts_of_the_table_after_it(
    hub, mode, rows, keys, columns, count
):
    write(hub, rows, mode=mode, merge_keys=keys)

    [(table_id, facts)] = hub.fake.refreshed
    assert table_id == hub.orders["id"]
    assert facts == stored(hub.orders["file_path"])
    assert ([column["name"] for column in facts["schema_columns"]], facts["row_count"]) == (columns, count)
    assert hub.fake.registered == []


def test_a_new_partitioned_table_is_registered_and_the_append_after_it_refreshed(hub):
    write(hub, CHANGED, table="parts", partition_by=["country"])
    [registered] = hub.fake.registered
    assert (registered["row_count"], hub.fake.refreshed) == (2, [])

    more = [{"id": 8, "country": "NL", "amount": 80}]
    write(hub, more, table="parts", mode="append", partition_by=["country"])

    [(_, facts)] = hub.fake.refreshed
    assert facts == stored(registered["table_path"]) and facts["row_count"] == 3
    assert len(hub.fake.registered) == 1


@pytest.mark.parametrize("mode, keys", [("append", []), ("update", ["id"])])
def test_a_write_that_changed_nothing_tells_the_hub_nothing(hub, mode, keys):
    write(hub, CHANGED, mode=mode, merge_keys=keys, empty=True)

    assert hub.fake.refreshed == [] and hub.fake.registered == []


def test_a_hub_that_takes_no_facts_leaves_the_run_green_and_the_log_says_so(hub, monkeypatch):
    refuse_facts(hub, monkeypatch)

    log = write(hub, WIDER)

    assert "Table 'orders' still shows in its catalog as it was before this write" in log
    assert "This table is closed to you" in log
    assert stored(hub.orders["file_path"])["row_count"] == 1


def test_a_kernels_write_gives_the_hub_the_facts_and_answers_the_new_row(hub, kernel):
    more = pl.DataFrame(WIDER)

    resp, _ = kernel_writes._write(kernel, "orders", -hub.sales["id"], more, mode="append")

    assert resp.status_code == 200, resp.text
    [(table_id, facts)] = hub.fake.refreshed
    assert (table_id, facts) == (hub.orders["id"], stored(hub.orders["file_path"]))
    assert (resp.json()["row_count"], hub.fake.registered) == (6, [])

    resp, _ = kernel_writes._write(kernel, "orders", -hub.sales["id"], more.clear(), mode="append")
    assert resp.status_code == 200, resp.text
    resp, _ = kernel_writes._write(kernel, "made_in_a_cell", -hub.sales["id"], more)
    assert resp.status_code == 200, resp.text
    assert len(hub.fake.refreshed) == 1 and len(hub.fake.registered) == 1


def test_a_kernels_write_stands_when_the_hub_takes_no_facts(hub, kernel, monkeypatch):
    refuse_facts(hub, monkeypatch)

    resp, _ = kernel_writes._write(kernel, "orders", -hub.sales["id"], pl.DataFrame(WIDER))

    assert resp.status_code == 200, resp.text
    assert stored(hub.orders["file_path"])["row_count"] == 1
