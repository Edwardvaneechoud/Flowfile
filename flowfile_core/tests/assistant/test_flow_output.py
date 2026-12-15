"""The answer uses the selected branch. Only an explicit Add edits the graph."""

import json

import pytest

from flowfile_core import flow_file_handler
from flowfile_core.ai import call
from flowfile_core.assistant import tasks
from flowfile_core.flowfile.flow_graph import add_connection
from flowfile_core.schemas import input_schema, schemas, transform_schema
from tests.ai.fake_providers import ScriptedProvider
from tests.flowfile.conftest import add_test_manual_input


@pytest.fixture
def sales(tmp_path):
    settings = schemas.FlowSettings(
        flow_id=9976,
        name="orders",
        execution_mode="Development",
        execution_location="local",
        path=str(tmp_path / "orders.yaml"),
    )
    flow = flow_file_handler.register_flow(settings, user_id=1)
    try:
        add_test_manual_input(
            flow, [{"region": "West", "amount": 12}, {"region": "East", "amount": 90}, {"region": "West", "amount": 19}]
        )
        flow.add_filter(
            input_schema.NodeFilter(
                flow_id=flow.flow_id,
                node_id=2,
                depending_on_id=1,
                filter_input=transform_schema.FilterInput(filter_type="advanced", advanced_filter="[region]=='West'"),
            )
        )
        add_connection(flow, input_schema.NodeConnection.create_from_simple_input(1, 2))
        yield flow
    finally:
        flow_file_handler.delete_flow(flow.flow_id, 1)


def question(client, text="Total amount?", **kwargs):
    started = client.post(
        "/ai/assistant/ask", json={"question": text, "provider": "openai", "send_values": False, **kwargs}
    )
    assert started.status_code == 200, started.text
    return client.get("/ai/assistant/tasks/" + started.json()["id"]).json()


def script(method="sum"):
    return ('```python\nanswer = step.group_by([]).agg(ff.col("amount").' + method + '().alias("value"))\n```', [])


def test_answer_follow_and_add(client, running_worker, sales, monkeypatch):
    model = ScriptedProvider([script(), script("max"), script()])
    monkeypatch.setattr(call, "get_configured_provider", lambda *_a, **_kw: model)
    before = sales.get_flowfile_data().model_dump(mode="json")
    first = question(client, flow_output={"flow_id": sales.flow_id})
    assert first["outcome"] == "answer", (first["reason"], first["detail"], first["error_message"])
    assert first["table"]["rows"] == [[31]]
    assert first["tables"][0]["node_id"] == 2
    assert "West" not in model.calls[0][-1].content
    assert "West" not in json.dumps(tasks.flow_of(1, first["id"]).payload)
    second = question(client, "And the maximum?", follows=first["id"])
    assert second["table"]["rows"] == [[19]], second
    assert "Total amount?" in model.calls[1][-1].content
    source = question(client, flow_output={"flow_id": sales.flow_id, "node_id": 1})
    assert source["table"]["rows"] == [[121]]
    url = "/ai/assistant/tasks/" + first["id"]
    assert client.post(url + "/open").status_code == 409
    assert client.post(url + "/rerun").json()["table"]["rows"] == [[31]]
    assert sales.get_flowfile_data().model_dump(mode="json") == before
    added = client.post(url + "/add", json={"flow_id": sales.flow_id})
    assert added.status_code == 200, added.text
    assert len(added.json()["node_ids"]) == first["calculation_steps"]
    assert sales.get_flowfile_data().nodes[-1].input_ids == [2]
    assert client.post(url + "/add", json={"flow_id": sales.flow_id}).json() == added.json()
    assert len(model.calls) == 3


def test_changed_source_refuses_stale_calculation(client, running_worker, sales, monkeypatch):
    model = ScriptedProvider([script()])
    monkeypatch.setattr(call, "get_configured_provider", lambda *_a, **_kw: model)
    first = question(client, flow_output={"flow_id": sales.flow_id})
    sales.get_node(2).setting_input.filter_input.advanced_filter = "[region]=='East'"
    url = "/ai/assistant/tasks/" + first["id"]
    assert client.post(url + "/add", json={"flow_id": sales.flow_id}).status_code == 409
    assert client.post(url + "/rerun").status_code == 409
    assert client.post("/ai/assistant/ask", json={"question": "Again?", "follows": first["id"]}).status_code == 409
    assert len(sales.nodes) == 2


def test_invalid_target_cannot_fall_back_to_tables(client, sales):
    def ask(**overrides):
        return client.post("/ai/assistant/ask", json={"question": "How many?", **overrides})

    assert ask(flow_output={"flow_id": sales.flow_id, "node_id": 99}).status_code == 409
    assert ask(flow_output={"flow_id": sales.flow_id}, find_tables=True).status_code == 422
    assert ask(flow_output={"flow_id": sales.flow_id}, table_ids=[1]).status_code == 422
    assert ask(flow_output={"flow_id": 12345555}).status_code == 404
    add_test_manual_input(sales, [{"amount": 400}], node_id=3)
    ambiguous = ask(flow_output={"flow_id": sales.flow_id})
    assert ambiguous.status_code == 422
    assert "Select one step" in ambiguous.json()["detail"]
