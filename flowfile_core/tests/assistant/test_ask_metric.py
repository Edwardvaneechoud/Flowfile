"""Ask over catalog tables with an approved metric, through the routes, on the session's worker, with a recorder at the
provider: a whole pick is the answer, with the metric on the task, its rows and no model-written code; a pick that
drops a filter falls through to the code path; a question that names a file never tries the metric; the flow behind a
metric answer is catalog readers into one SQL Query node, and Run again runs the metric with no model call; a metric
named only by closeness and a count of nothing under a filter fall through, the count then 0 with the step that left
no rows named; a metric by month reads its periods as months, run again too; a metric the code does not follow is the
model's claim."""

import json
from datetime import date
from pathlib import Path

import polars as pl
import pytest

from flowfile_core import flow_file_handler
from tests.ai.fake_providers import fake_litellm
from tests.assistant.test_ask import GOOD, SALES, _ask, _proposed, _py
from flowfile_core.database.connection import get_db_context
from flowfile_core.database.models import CatalogTable
from tests.semantic.world import _tables_root, add_table, build_world, drop_world, reset_process_state, say

REVENUE = '{"metric": "revenue", "dimensions": [], "filters": []}'


@pytest.fixture(autouse=True)
def _setup(running_worker, monkeypatch):
    monkeypatch.setenv("OPENAI_API_KEY", "sk-test")
    monkeypatch.delenv("FLOWFILE_AI_SEND_DATA", raising=False)


@pytest.fixture
def world(client):
    w = build_world(owner_id=1)
    metric = {"kind": "metric", "table_id": w.orders_id, "name": "revenue", "expression": "SUM(amount)"}
    _proposed(client, w.sales_id, metric)
    yield w
    drop_world(w)


def test_a_whole_pick_of_an_approved_metric_is_the_answer(client, monkeypatch, world):
    recorder = fake_litellm(monkeypatch, [REVENUE])

    task = _ask(client, question="What is our revenue?", table_ids=[world.orders_id])

    assert (task["status"], task["outcome"], task["sentence"]) == ("done", "answer", "revenue is 40.00.")
    assert task["metric"]["name"] == "revenue" and isinstance(task["metric"]["version"], int)
    assert task["uses"] == ["revenue"] and task["table"]["rows"] == [[40.0]]
    assert task["notes"] == [{"kind": "metric_reading", "text": "Read as: revenue."}] and task["claims"] == []
    assert "SUM" in task["code"] and "ff." not in task["code"] and task["assumptions"] == []
    assert task["sent"] == {
        "level": "structure",
        "sources": [
            {
                "name": world.key("orders"),
                "kind": "table",
                "columns": 5,
                "rows_sampled": 0,
                "columns_kept_back": 0,
                "used": ["amount"],
            }
        ],
        "facts": {"metrics": ["revenue"], "descriptions": 0, "other_names": 0, "instructions": 0},
        "calls": ["metric"],
        "on_device": False,
    }
    assert len(recorder.calls) == 1 and "revenue" in recorder.first_prompt()
    assert "West" not in recorder.sent and "CARDVAL" not in recorder.sent


def test_a_pick_that_drops_a_filter_falls_through_to_the_code(client, monkeypatch, world):
    say(world.field("orders", "region"), "role", "category")
    dropped = '{"metric": "revenue", "filters": [{"field": "region", "op": "=", "value": "Atlantis"}]}'
    code = _py('answer = orders.group_by([]).agg(ff.col("amount").sum().alias("total"))')
    recorder = fake_litellm(monkeypatch, [dropped, code])

    task = _ask(client, question="What was our revenue in Atlantis?", table_ids=[world.orders_id])

    assert len(recorder.calls) == 2 and task["metric"] is None
    assert (task["outcome"], task["sentence"]) == ("answer", "total is 40.00.")
    assert "group_by" in task["code"] and task["sent"]["calls"] == ["metric", "ask"]


def test_a_question_that_names_a_file_never_tries_the_metric(client, monkeypatch, world, tmp_path):
    path = tmp_path / "sales.csv"
    SALES.write_csv(path)
    recorder = fake_litellm(monkeypatch, [GOOD])

    task = _ask(client, question="What is our revenue?", files=[str(path)], table_ids=[world.orders_id])

    assert len(recorder.calls) == 1 and task["sent"]["calls"] == ["ask"]
    assert task["metric"] is None and "group_by" in task["code"]


def test_a_metric_answer_opens_as_readers_into_one_sql_node_and_runs_again_without_the_model(
    client, monkeypatch, world
):
    recorder = fake_litellm(monkeypatch, [REVENUE])
    task = _ask(client, question="What is our revenue?", table_ids=[world.orders_id])
    assert task["sentence"] == "revenue is 40.00."

    opened = client.post(f"/ai/assistant/tasks/{task['id']}/open")

    assert opened.status_code == 200, opened.text
    flow_id = opened.json()["flow_id"]
    flow = flow_file_handler.get_flow(flow_id, 1)
    try:
        assert sorted(node.node_type for node in flow.nodes) == ["catalog_reader", "sql_query"]
        [reader] = [node for node in flow.nodes if node.node_type == "catalog_reader"]
        [sql] = [node for node in flow.nodes if node.node_type == "sql_query"]
        assert reader.setting_input.catalog_table_id == world.orders_id
        assert sql.setting_input.sql_query_input.sql_code == task["code"]
    finally:
        saved = Path(flow.flow_settings.path) if flow is not None else None
        flow_file_handler.delete_flow(flow_id, 1)
        if saved is not None:
            saved.unlink(missing_ok=True)

    more = {"order_id": [7], "customer_id": [10], "amount": [10.0], "region": ["West"], "card_number": ["CARDVAL-0007"]}
    pl.DataFrame(more).write_delta(str(world.paths[0]), mode="append")
    again = client.post(f"/ai/assistant/tasks/{task['id']}/rerun")

    assert again.status_code == 200, again.text
    assert (again.json()["sentence"], again.json()["metric"]["name"]) == ("revenue is 50.00.", "revenue")
    assert len(recorder.calls) == 1


def test_run_again_on_a_metric_answer_keeps_the_sql_and_flow_that_produced_the_new_result(client, monkeypatch, world):
    fake_litellm(monkeypatch, [REVENUE])
    task = _ask(client, question="What is our revenue?", table_ids=[world.orders_id])
    assert task["sentence"] == "revenue is 40.00." and "* 2" not in task["code"]
    metric = {"kind": "metric", "table_id": world.orders_id, "name": "revenue", "expression": "SUM(amount) * 2"}
    _proposed(client, world.sales_id, {**metric, "edit": True})

    again = client.post(f"/ai/assistant/tasks/{task['id']}/rerun")

    assert again.status_code == 200, again.text
    assert again.json()["sentence"] == "revenue is 80.00." and "SUM(amount) * 2" in again.json()["code"]
    opened = client.post(f"/ai/assistant/tasks/{task['id']}/open")
    assert opened.status_code == 200, opened.text
    flow = flow_file_handler.get_flow(opened.json()["flow_id"], 1)
    try:
        [sql] = [node for node in flow.nodes if node.node_type == "sql_query"]
        assert sql.setting_input.sql_query_input.sql_code == again.json()["code"]
    finally:
        saved = Path(flow.flow_settings.path)
        flow_file_handler.delete_flow(flow.flow_id, 1)
        saved.unlink(missing_ok=True)


def _virtual_with_metric(client, world) -> int:
    from flowfile_core.catalog.semantic import service

    with get_db_context() as db:
        row = CatalogTable(
            name="top_orders",
            namespace_id=world.sales_id,
            owner_id=1,
            storage_format="delta",
            schema_json=json.dumps([{"name": "region", "dtype": "String"}, {"name": "total", "dtype": "Float64"}]),
            table_type="virtual",
            sql_query=f"SELECT region, amount AS total FROM {world.catalog}.sales.orders",
            column_count=2,
        )
        db.add(row)
        db.commit()
        view = row.id
    world.extra.append((view, _tables_root() / "does_not_exist", f"{world.catalog}.sales.top_orders"))
    service.maybe_sync(force=True)
    _proposed(client, world.sales_id, {"kind": "metric", "table_id": view, "name": "top_total", "expression": "SUM(total)"})
    say(f"field:{world.catalog}.sales.top_orders/region", "role", "category")
    return view


def test_an_ask_never_reads_a_virtual_table_through_an_approved_metric(client, monkeypatch, world):
    from flowfile_core.catalog.services.sql import SqlService

    view = _virtual_with_metric(client, world)
    read: list[int] = []
    real = SqlService._materialise_virtual_for_sql

    def spy(self, virtual_id, user_id):
        read.append(virtual_id)
        return real(self, virtual_id, user_id)

    monkeypatch.setattr(SqlService, "_materialise_virtual_for_sql", spy)
    reset_process_state()
    fake_litellm(monkeypatch, ['{"metric": "top_total", "dimensions": [], "filters": []}'])
    selected = _ask(client, question="What is the top total?", table_ids=[view])
    reset_process_state()
    recorder = fake_litellm(monkeypatch, [REVENUE])
    beside = _ask(client, question="What is our revenue?", table_ids=[world.orders_id])

    assert (selected["outcome"], selected["reason"], selected["table"]) == ("abstain", "virtual_table", None)
    assert (beside["outcome"], beside["sentence"]) == ("answer", "revenue is 40.00.")
    assert "top_total" not in recorder.first_prompt()
    assert read == []


def test_a_metric_name_matched_only_by_closeness_falls_through_to_the_code(client, monkeypatch, world):
    code = _py('answer = orders.group_by([]).agg(ff.col("amount").sum().alias("total"))')
    recorder = fake_litellm(monkeypatch, ['{"metric": "revenu", "dimensions": [], "filters": []}', code])

    task = _ask(client, question="What is our revenue?", table_ids=[world.orders_id])

    assert len(recorder.calls) == 2 and task["metric"] is None and task["sent"]["calls"] == ["metric", "ask"]
    assert (task["outcome"], task["sentence"]) == ("answer", "total is 40.00.")


def test_a_metric_count_of_nothing_under_a_filter_falls_through_and_counts_0_naming_the_empty_step(
    client, monkeypatch, world
):
    count = {"kind": "metric", "table_id": world.orders_id, "name": "order_count", "expression": "COUNT(order_id)"}
    _proposed(client, world.sales_id, count)
    picked = '{"metric": "order_count", "filters": [{"field": "amount", "op": ">", "value": 1000}]}'
    code = _py(
        'big = orders.filter(ff.col("amount") > 1000)\n'
        'answer = big.group_by([]).agg(ff.col("order_id").count().alias("orders"))'
    )
    recorder = fake_litellm(monkeypatch, [picked, code])

    task = _ask(client, question="What is the order count above 1000?", table_ids=[world.orders_id])

    assert len(recorder.calls) == 2 and task["metric"] is None and task["sent"]["calls"] == ["metric", "ask"]
    assert (task["outcome"], task["reason"], task["sentence"]) == ("answer", None, "orders is 0.")
    step = "No rows left after `big = orders.filter(ff.col('amount') > 1000)`, so the count is 0."
    assert task["notes"] == [
        {"kind": "empty", "text": step},
        {"kind": "filter", "text": "Only rows where amount is more than 1000."},
    ]


def test_a_metric_by_month_reads_each_period_as_a_month_and_so_does_run_again(client, monkeypatch, world):
    # "sum", "daily" and "order" are words of the metric and its SQL (a function, the table, a keyword), no column read
    days = pl.DataFrame(
        {
            "day": [date(2025, 1, 3), date(2025, 1, 20), date(2025, 2, 4)],
            "amount": [5.0, 7.5, 12.0],
            "sum": [1, 2, 3],
            "daily": [4, 5, 6],
            "order": [7, 8, 9],
        }
    )
    daily_id = add_table(world, world.sales_id, "daily", days, owner_id=1)
    metric = {"kind": "metric", "table_id": daily_id, "name": "takings", "expression": "SUM(amount)"}
    _proposed(client, world.sales_id, {**metric, "time_column": "day"})
    recorder = fake_litellm(monkeypatch, ['{"metric": "takings", "dimensions": [], "filters": [], "grain": "month"}'])

    task = _ask(client, question="Takings per month?", table_ids=[daily_id])
    again = client.post(f"/ai/assistant/tasks/{task['id']}/rerun")

    assert task["metric"]["name"] == "takings", task
    assert "January 2025" in task["sentence"] and "1 January" not in task["sentence"], task["sentence"]
    assert again.status_code == 200 and again.json()["sentence"] == task["sentence"]
    assert len(recorder.calls) == 1
    # the metric's own column and its time column under the grain, read off the metric, not the SQL
    assert task["sent"]["sources"][0]["used"] == ["day", "amount"]


def test_a_metric_the_code_does_not_follow_is_the_models_claim_not_a_use(client, monkeypatch, world):
    counted = _py('# Uses: revenue\nanswer = orders.group_by([]).agg(ff.col("order_id").count().alias("revenue"))')
    summed = _py('# Uses: revenue\nanswer = orders.group_by([]).agg(ff.col("amount").sum().alias("revenue"))')
    declined = '{"no_metric": true, "why": "Not this time."}'
    fake_litellm(monkeypatch, [declined, counted, declined, summed])

    claimed = _ask(client, question="What is our revenue?", table_ids=[world.orders_id])
    followed = _ask(client, question="What is our revenue, summed?", table_ids=[world.orders_id])

    assert (claimed["sentence"], claimed["uses"], claimed["claims"]) == ("revenue is 6.", [], ["revenue"])
    assert (followed["sentence"], followed["uses"], followed["claims"]) == ("revenue is 40.00.", ["revenue"], [])


def test_a_metric_answers_only_a_question_that_names_it_and_a_pick_of_another_metric_is_not_taken(
    client, monkeypatch, world
):
    count = {"kind": "metric", "table_id": world.orders_id, "name": "active_customers", "expression": "COUNT(order_id)"}
    _proposed(client, world.sales_id, count)
    code = _py('answer = orders.group_by([]).agg(ff.col("amount").sum().alias("total"))')
    recorder = fake_litellm(monkeypatch, [code])

    unnamed = _ask(client, question="How many enterprise customers do we have?", table_ids=[world.orders_id])

    assert len(recorder.calls) == 1 and unnamed["sent"]["calls"] == ["ask"] and unnamed["metric"] is None

    wrong = '{"metric": "active_customers", "dimensions": [], "filters": []}'
    recorder = fake_litellm(monkeypatch, [wrong, code])

    other = _ask(client, question="What was our total revenue in 2025?", table_ids=[world.orders_id])

    assert len(recorder.calls) == 2 and other["metric"] is None and other["sent"]["calls"] == ["metric", "ask"]

    recorder = fake_litellm(monkeypatch, [REVENUE])
    named = _ask(client, question="What was our total revenue in 2025?", table_ids=[world.orders_id])

    assert named["metric"]["name"] == "revenue" and named["sent"]["calls"] == ["metric"]
