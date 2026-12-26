"""Paste SQL, get a flow: a scripted model rewrites a pasted two-table SQL join as FlowFrame code, and the paste is
staged on a new draft as a change holding a join node over both reads, owned by the person who pasted it. A row count
the model writes as ``ff.len()`` is listed as not translated, not staged as a column no input has. A paste onto an open
flow numbers its nodes above the canvas; the model's calls wait for the provider's budget and are counted; a paste that
outlasts the clock, or stages nothing, leaves no draft behind."""

import asyncio

import pytest

from flowfile_core import flow_file_handler
from flowfile_core.ai import call
from flowfile_core.ai import diff as diff_module
from flowfile_core.ai.providers.base import ChatResponse
from flowfile_core.ai.scheduler import RateLimitScheduler
from flowfile_core.assistant import model as assistant_model
from tests.ai.fake_providers import ScriptedProvider
from tests.flowfile.conftest import add_test_manual_input

PASTE = """SELECT o.order_id, c.name, o.amount
FROM orders o
JOIN customers c ON o.customer_id = c.id
-- refreshed nightly by the report job"""

REPLY = """```python
import flowfile as ff
orders = ff.read_csv("orders.csv")
customers = ff.read_csv("customers.csv")
joined = orders.join(customers, left_on="customer_id", right_on="id", how="inner")
picked = joined.select(["order_id", "name", "amount"])
# not translated: the nightly refresh by the report job; schedule the flow for it
```"""


def _held_flows() -> set[int]:
    return {flow.flow_id for flow in flow_file_handler.get_user_flows(1)}


def test_a_pasted_two_table_sql_join_is_staged_as_a_join_node(client, monkeypatch):
    model = ScriptedProvider(then=REPLY)
    monkeypatch.setattr(call, "get_configured_provider", lambda *_a, **_k: model)

    answered = client.post("/ai/assistant/paste_flow", json={"text": PASTE, "provider": "openai"})

    assert answered.status_code == 200, answered.text
    body = answered.json()
    flow_id = body["flow_id"]
    try:
        assert flow_file_handler.get_flow(flow_id, 1) is not None and body["new_flow"] is True
        task, diff = body["task"], body["diff"]
        assert (task["kind"], task["outcome"], task["status"]) == ("paste_flow", "proposed", "done")
        assert task["sent"] == {"level": "nothing", "sources": [], "facts": {}, "calls": ["paste"], "on_device": False}
        assert (diff["flow_id"], diff["user_id"], diff["surface"]) == (flow_id, 1, "paste_flow")
        by_type = {}
        for addition in diff["additions"]:
            by_type.setdefault(addition["node_type"], []).append(addition)
        assert sorted(by_type) == ["join", "read", "select"] and len(by_type["read"]) == 2
        [join] = by_type["join"]
        orders, customers = (read["settings"]["node_id"] for read in by_type["read"])
        assert join["insertion_context"]["upstream_node_ids"] == [orders]
        assert join["insertion_context"]["right_input_node_id"] == customers
        [mapping] = join["settings"]["join_input"]["join_mapping"]
        assert (mapping["left_col"], mapping["right_col"]) == ("customer_id", "id")
        assert body["not_translated"] == ["the nightly refresh by the report job; schedule the flow for it"]
        assert model.calls[0][-1].content == PASTE
        assert diff_module.get_diff(diff["diff_id"]) is not None
    finally:
        flow_file_handler.delete_flow(flow_id, 1)


COUNT_PASTE = """SELECT c.segment, SUM(s.amount) AS revenue, COUNT(*) AS orders
FROM sales s JOIN customers c ON s.customer_id = c.customer_id
GROUP BY c.segment"""

COUNT_REPLY = """```python
import flowfile as ff
sales = ff.read_csv("sales.csv")
customers = ff.read_csv("customers.csv")
joined = sales.join(customers, on="customer_id", how="inner")
totals = joined.group_by(["segment"]).agg(ff.col("amount").sum().alias("revenue"), ff.len().alias("orders"))
```"""


def test_a_row_count_written_as_ff_len_is_listed_instead_of_staged_as_a_missing_column(client, monkeypatch):
    model = ScriptedProvider(then=COUNT_REPLY)
    monkeypatch.setattr(call, "get_configured_provider", lambda *_a, **_k: model)

    answered = client.post("/ai/assistant/paste_flow", json={"text": COUNT_PASTE, "provider": "openai"})

    assert answered.status_code == 200, answered.text
    body = answered.json()
    try:
        [group_by] = [add for add in body["diff"]["additions"] if add["node_type"] == "group_by"]
        aggregations = [(c["old_name"], c["agg"]) for c in group_by["settings"]["groupby_input"]["agg_cols"]]
        assert aggregations == [("segment", "groupby"), ("amount", "sum")]
        assert body["not_translated"] == ['the row count "orders"; count a column for it in the group by on the canvas']
        assert len(model.calls) == 1
    finally:
        flow_file_handler.delete_flow(body["flow_id"], 1)


def test_a_paste_onto_an_open_flow_numbers_its_nodes_above_the_canvas_and_leaves_it_as_it_was(client, monkeypatch):
    model = ScriptedProvider(then=REPLY)
    monkeypatch.setattr(call, "get_configured_provider", lambda *_a, **_k: model)
    flow_id = flow_file_handler.add_flow(user_id=1, persist=False)
    flow = flow_file_handler.get_flow(flow_id, 1)
    try:
        for node_id in (1, 2, 3):
            add_test_manual_input(flow, [{"n": node_id}], node_id=node_id)
        unknown = {"text": PASTE, "provider": "openai", "flow_id": 999_999_999}
        assert client.post("/ai/assistant/paste_flow", json=unknown).status_code == 404

        on_flow = {"text": PASTE, "provider": "openai", "flow_id": flow_id}
        answered = client.post("/ai/assistant/paste_flow", json=on_flow)

        assert answered.status_code == 200, answered.text
        body = answered.json()
        assert (body["flow_id"], body["new_flow"], body["diff"]["flow_id"]) == (flow_id, False, flow_id)
        added = [addition["settings"]["node_id"] for addition in body["diff"]["additions"]]
        assert len(added) == 4 and min(added) > 3
        assert sorted(node.node_id for node in flow.nodes) == [1, 2, 3]
    finally:
        flow_file_handler.delete_flow(flow_id, 1)


def test_a_pastes_model_calls_wait_for_the_providers_budget_and_are_counted(client, monkeypatch):
    monkeypatch.setenv("FLOWFILE_AI_OPENAI_RPM", "1")
    clock, waited = [1000.0], []

    async def sleep(seconds: float) -> None:
        waited.append(seconds)
        clock[0] += seconds

    scheduler = RateLimitScheduler(time_source=lambda: clock[0], sleep=sleep)
    monkeypatch.setattr(call, "default_scheduler", lambda: scheduler)
    model = ScriptedProvider(then="That query cannot be written as a flow.")
    monkeypatch.setattr(call, "get_configured_provider", lambda *_a, **_k: model)
    before = _held_flows()

    answered = client.post("/ai/assistant/paste_flow", json={"text": PASTE, "provider": "openai"})

    assert answered.status_code == 200, answered.text
    body = answered.json()
    assert (body["task"]["outcome"], body["task"]["reason"], body["flow_id"]) == ("abstain", "no_code", None)
    assert body["task"]["usage"] == {"calls": 2, "prompt_tokens": 0, "completion_tokens": 0, "total_tokens": 0, "cached_tokens": 0}
    assert waited == [pytest.approx(60.0)]
    assert model.surfaces == ["assistant_paste", "assistant_paste"]
    assert _held_flows() == before


class _Slow(ScriptedProvider):
    """Never answers within the clock."""

    async def chat(self, messages, **kwargs) -> ChatResponse:
        await asyncio.sleep(30)
        return await super().chat(messages, **kwargs)


def test_a_paste_that_outlasts_the_clock_abstains_as_a_timeout_and_leaves_no_draft(client, monkeypatch):
    monkeypatch.setattr(assistant_model, "WALL_SECONDS", 0.2)
    monkeypatch.setattr(call, "get_configured_provider", lambda *_a, **_k: _Slow(then=REPLY))
    before = _held_flows()

    answered = client.post("/ai/assistant/paste_flow", json={"text": PASTE, "provider": "openai"})

    assert answered.status_code == 200, answered.text
    body = answered.json()
    assert (body["task"]["outcome"], body["task"]["reason"], body["diff"]) == ("abstain", "timeout", None)
    assert body["task"]["usage"]["calls"] == 1
    assert _held_flows() == before


def test_the_repair_round_sends_a_raised_errors_class_and_not_its_text(client, monkeypatch, tmp_path):
    data = tmp_path / "sec.csv"
    data.write_text("HEADERCANARY-17,amount\n1,2\n")
    failing = (
        f"```python\nimport flowfile as ff\nsec = ff.read_csv({str(data)!r})\n"
        'totals = sec.group_by(["customer"]).agg(ff.col("amount").sum().alias("t"))\n```'
    )
    model = ScriptedProvider(then=failing)
    monkeypatch.setattr(call, "get_configured_provider", lambda *_a, **_k: model)

    answered = client.post("/ai/assistant/paste_flow", json={"text": PASTE, "provider": "openai"})

    assert answered.status_code == 200, answered.text
    assert answered.json()["task"]["outcome"] == "abstain" and len(model.calls) == 2
    repair = model.calls[1][-1].content
    assert "left out" in repair and 'find column "customer"' not in repair and "HEADERCANARY" not in repair


def test_a_row_count_given_as_a_keyword_is_taken_out_too() -> None:
    from flowfile_core.assistant.paste_flow import _without_row_counts

    code = 'totals = orders.group_by(["segment"]).agg(revenue=ff.col("amount").sum(), orders=ff.len())\n'
    cleaned = _without_row_counts(code)
    assert "ff.len()" not in cleaned
    assert 'agg(revenue=ff.col("amount").sum())' in cleaned
    assert '# not translated: the row count "orders"' in cleaned


def test_a_change_built_after_the_clock_stopped_the_paste_is_dropped(monkeypatch) -> None:
    from flowfile_core.assistant import paste_flow

    dropped: list[str] = []
    monkeypatch.setattr(paste_flow, "_build", lambda code, **_: {"diff_id": "late"})
    monkeypatch.setattr(paste_flow.diff_module, "pop_diff", lambda diff_id: dropped.append(diff_id))

    staged = paste_flow.Staged()
    staged.stop()
    paste_flow._build_into(staged, "x = 1", flow=None, user_id=1)
    assert staged.built is None and dropped == ["late"]

    kept = paste_flow.Staged()
    paste_flow._build_into(kept, "x = 1", flow=None, user_id=1)
    kept.stop()
    assert kept.built is None and dropped == ["late", "late"]
