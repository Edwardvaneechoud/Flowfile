"""Paste SQL, get a flow: a scripted model rewrites a pasted two-table SQL join as FlowFrame code, and the paste is
staged on a new draft as a change holding a join node over both reads, owned by the person who pasted it. A row count
the model writes as ``ff.len()`` is listed as not translated, not staged as a column no input has."""

import pytest
from fastapi.testclient import TestClient

from flowfile_core import flow_file_handler, main
from flowfile_core.ai import diff as diff_module
from flowfile_core.ai.providers.base import ChatResponse, Usage
from flowfile_core.assistant import build_routes
from flowfile_core.auth.jwt import get_current_active_user
from flowfile_core.auth.models import User as AuthUser
from flowfile_core.configs.settings import FEATURE_FLAG_AI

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


class _Scripted:
    """Answers every chat call with one reply and keeps the messages each call was sent."""

    name = "openai"
    model = "scripted"

    def __init__(self, reply: str) -> None:
        self.reply = reply
        self.calls: list[list] = []

    async def chat(self, messages, **_kwargs) -> ChatResponse:
        self.calls.append(list(messages))
        return ChatResponse(model=self.model, content=self.reply, tool_calls=[], finish_reason="stop", usage=Usage())


@pytest.fixture
def client():
    original = FEATURE_FLAG_AI.value
    FEATURE_FLAG_AI.set(True)
    main.app.dependency_overrides[get_current_active_user] = lambda: AuthUser(id=1, username="local_user")
    try:
        yield TestClient(main.app)
    finally:
        main.app.dependency_overrides.pop(get_current_active_user, None)
        FEATURE_FLAG_AI.set(original)
        diff_module.clear_for_tests()


def test_a_pasted_two_table_sql_join_is_staged_as_a_join_node(client, monkeypatch):
    model = _Scripted(REPLY)
    monkeypatch.setattr(build_routes, "get_configured_provider", lambda *_a, **_k: model)

    answered = client.post("/ai/assistant/paste_flow", json={"text": PASTE, "provider": "openai"})

    assert answered.status_code == 200, answered.text
    body = answered.json()
    flow_id = body["flow_id"]
    try:
        assert flow_file_handler.get_flow(flow_id, 1) is not None and body["new_flow"] is True
        task, diff = body["task"], body["diff"]
        assert (task["kind"], task["outcome"], task["status"]) == ("paste_flow", "proposed", "done")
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
    model = _Scripted(COUNT_REPLY)
    monkeypatch.setattr(build_routes, "get_configured_provider", lambda *_a, **_k: model)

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
