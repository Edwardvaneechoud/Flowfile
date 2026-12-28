"""Explain and fix: a flow whose filter names a column that is not there runs and fails; the failure is explained and
kept as a task with what was sent, and the staged agent started from it ends with a change on that node that names the
right column. With the data switch off the error's text, which can quote values, goes to no model, and a column kept
from AI in a table a Catalog Reader reads goes to none even when the budget leaves the reader out."""

import json

import pytest

from flowfile_core import flow_file_handler
from flowfile_core.ai import call
from flowfile_core.ai.providers.base import ToolCall
from flowfile_core.ai.tools.meta_ops import CLASSIFY_INTENT_TOOL_NAME
from flowfile_core.flowfile.flow_graph import add_connection
from flowfile_core.schemas import input_schema, schemas, transform_schema
from tests.ai.fake_providers import ScriptedProvider
from tests.flowfile.conftest import add_test_manual_input
from tests.semantic.world import build_world, drop_world, say

_FLOW_ID = 9931


@pytest.fixture
def failed_flow(tmp_path):
    settings = schemas.FlowSettings(
        flow_id=_FLOW_ID,
        name="fix_run_test",
        execution_mode="Development",
        execution_location="local",
        path=str(tmp_path / "fix.yaml"),
    )
    flow = flow_file_handler.register_flow(settings, user_id=1)
    add_test_manual_input(flow, [{"region": "EU", "amount": 10.0}, {"region": "US", "amount": 20.0}])
    flow.add_filter(
        input_schema.NodeFilter(
            flow_id=_FLOW_ID,
            node_id=2,
            depending_on_id=1,
            filter_input=transform_schema.FilterInput(filter_type="advanced", advanced_filter="[regin]=='EU'"),
        )
    )
    add_connection(flow, input_schema.NodeConnection.create_from_simple_input(1, 2))
    try:
        flow.run_graph()
        yield flow
    finally:
        flow_file_handler.delete_flow(_FLOW_ID, 1)


def test_a_failed_run_on_a_wrong_column_gets_a_staged_change_that_names_the_right_one(client, failed_flow, monkeypatch):
    [failed] = [r for r in failed_flow.latest_run_info.node_step_result if r.success is False]
    assert failed.node_id == 2 and "regin" in failed.error
    explainer = ScriptedProvider([("The filter reads `regin`, but the column is called `region`.", [])])
    monkeypatch.setattr(call, "get_configured_provider", lambda *_a, **_k: explainer)

    body = {"flow_id": _FLOW_ID, "provider": "openai", "send_values": True}
    explained = client.post("/ai/assistant/fix_run", json=body)

    assert explained.status_code == 200, explained.text
    task, agent = explained.json()["task"], explained.json()["agent"]
    assert (task["kind"], task["outcome"], task["status"]) == ("fix_run", "explanation", "done")
    assert "`region`" in task["model_said"]["text"]
    assert agent["selected_node_ids"] == [2] and agent["surface"] == "agent_staged"
    assert task["sent"] == {
        "level": "values",
        "sources": [
            # the two rows the run left in memory for the input step go with its columns, since values may go
            {"name": "fix_run_test", "kind": "flow", "columns": 2, "rows_sampled": 2, "columns_kept_back": 0, "open": True},
            # the failed step as the canvas names it, as its chip above the box does, its error's text sent whole
            {
                "name": "Filter data",
                "kind": "node",
                "columns": 0,
                "rows_sampled": 0,
                "columns_kept_back": 0,
                "error": True,
            },
        ],
        "facts": {},
        "calls": ["explain"],
        "on_device": False,
    }

    fixed = failed_flow.get_node(2).setting_input.model_dump(mode="json")
    fixed["filter_input"]["advanced_filter"] = "[region]=='EU'"
    classify = ToolCall(id="c", name=CLASSIFY_INTENT_TOOL_NAME, arguments={"op_kind": "modify", "rationale": "x"})
    update = ToolCall(id="u", name="flowfile.graph.update_node_settings", arguments={"node_id": 2, "settings": fixed})
    planner = ScriptedProvider([(None, [classify]), (None, [update])])
    monkeypatch.setattr(call, "get_configured_provider", lambda *_a, **_k: planner)

    started = client.post("/ai/agent/start", json={**agent, "flow_id": _FLOW_ID, "provider": "openai"})

    assert started.status_code == 200, started.text
    [complete] = [
        json.loads("".join(line[len("data: ") :] for line in block.splitlines() if line.startswith("data: ")))
        for block in started.text.split("\n\n")
        if "event: complete" in block.splitlines()
    ]
    [change] = complete["diff_payload"]["modifications"]
    assert change["node_id"] == 2
    assert change["new_settings"]["filter_input"]["advanced_filter"] == "[region]=='EU'"
    first_prompt = "\n".join(m.content for m in planner.calls[0] if m.role == "user")
    assert failed.error[:200] in first_prompt
    assert failed_flow.get_node(2).setting_input.filter_input.advanced_filter == "[regin]=='EU'"


def test_with_the_data_switch_off_the_errors_text_reaches_no_model(client, failed_flow, monkeypatch):
    [failed] = [r for r in failed_flow.latest_run_info.node_step_result if r.success is False]
    explainer = ScriptedProvider([("The filter names a column the data does not have.", [])])
    monkeypatch.setattr(call, "get_configured_provider", lambda *_a, **_k: explainer)

    explained = client.post("/ai/assistant/fix_run", json={"flow_id": _FLOW_ID, "provider": "openai"})

    assert explained.status_code == 200, explained.text
    task, agent = explained.json()["task"], explained.json()["agent"]
    prompt = "\n".join(m.content for m in explainer.calls[0])
    assert failed.error not in prompt and failed.error not in agent["prompt"]
    assert "'EU'" not in prompt
    assert "the error's text is left out" in prompt and "the error's text is left out" in agent["prompt"]
    assert (task["sent"]["level"], task["detail"]) == ("structure", failed.error.strip())


def test_a_kept_back_column_of_a_reader_the_budget_leaves_out_reaches_no_model(client, tmp_path, monkeypatch):
    world = build_world(owner_id=1)
    flow_id = _FLOW_ID + 1
    settings = schemas.FlowSettings(
        flow_id=flow_id,
        name="fix_run_reader",
        execution_mode="Development",
        execution_location="local",
        path=str(tmp_path / "reader.yaml"),
    )
    flow = flow_file_handler.register_flow(settings, user_id=1)
    try:
        say(world.field("orders", "card_number"), "confidentiality", "restricted")
        flow.add_node_promise(input_schema.NodePromise(flow_id=flow_id, node_id=1, node_type="catalog_reader"))
        flow.add_catalog_reader(
            input_schema.NodeCatalogReader(
                flow_id=flow_id, node_id=1, catalog_table_id=world.orders_id, description="padding " * 10_000
            )
        )
        flow.add_filter(
            input_schema.NodeFilter(
                flow_id=flow_id,
                node_id=2,
                depending_on_id=1,
                filter_input=transform_schema.FilterInput(filter_type="advanced", advanced_filter="[regin]=='EU'"),
            )
        )
        add_connection(flow, input_schema.NodeConnection.create_from_simple_input(1, 2))
        flow.run_graph()
        explainer = ScriptedProvider([("The filter reads `regin`, but the column is called `region`.", [])])
        monkeypatch.setattr(call, "get_configured_provider", lambda *_a, **_k: explainer)

        explained = client.post(
            "/ai/assistant/fix_run", json={"flow_id": flow_id, "provider": "openai", "send_values": True}
        )

        assert explained.status_code == 200, explained.text
        prompt = "\n".join(m.content for m in explainer.calls[0])
        assert "region" in prompt and "padding" not in prompt
        assert "card_number" not in prompt and "card_number" not in explained.json()["agent"]["prompt"]
        assert explained.json()["task"]["sent"]["sources"][0]["columns_kept_back"] == 1
    finally:
        flow_file_handler.delete_flow(flow_id, 1)
        drop_world(world)


def test_fix_run_carries_samples_for_unrun_catalog_reader_and_counts_rows_sampled(client, tmp_path, monkeypatch):
    """When a downstream step failed while its upstream Read from Catalog step has no in-memory rows, Explain and fix
    includes the catalog table's cached preview rows in the prompt and counts them in ``rows_sampled``."""
    import polars as pl

    from flowfile_core.ai.context import catalog_samples
    from flowfile_core.schemas.output_model import NodeResult, RunInformation
    from tests.semantic.world import add_table

    catalog_samples.clear_cache()
    world = build_world(owner_id=1)
    flow_id = _FLOW_ID + 2
    settings = schemas.FlowSettings(
        flow_id=flow_id,
        name="fix_run_unrun_cat",
        execution_mode="Performance",
        execution_location="local",
        path=str(tmp_path / "unrun_cat.yaml"),
    )
    flow = flow_file_handler.register_flow(settings, user_id=1)
    try:
        tid = add_table(
            world,
            world.sales_id,
            "liquor_fix",
            pl.DataFrame({"Date": ["11/20/2015", "11/21/2015"], "Sale (Dollars)": ["$162.84", "$45.10"]}),
            1,
        )
        flow.add_catalog_reader(
            input_schema.NodeCatalogReader(flow_id=flow_id, node_id=1, catalog_table_id=tid, user_id=1)
        )
        flow.get_node(1).get_predicted_schema(force=True)
        flow.add_filter(
            input_schema.NodeFilter(
                flow_id=flow_id,
                node_id=2,
                depending_on_id=1,
                filter_input=transform_schema.FilterInput(filter_type="advanced", advanced_filter="[BadCol]=='x'"),
            )
        )
        add_connection(flow, input_schema.NodeConnection.create_from_simple_input(1, 2))
        assert not flow.get_node(1).node_stats.has_run_with_current_setup
        flow.latest_run_info = RunInformation(
            flow_id=flow_id,
            run_type="full_run",
            success=False,
            node_step_result=[NodeResult(node_id=2, success=False, error="ColumnNotFoundError: BadCol")],
        )
        explainer = ScriptedProvider([("Use `Sale (Dollars)` instead of `BadCol`.", [])])
        monkeypatch.setattr(call, "get_configured_provider", lambda *_a, **_k: explainer)

        explained = client.post(
            "/ai/assistant/fix_run", json={"flow_id": flow_id, "provider": "openai", "send_values": True}
        )
        assert explained.status_code == 200, explained.text
        prompt = "\n".join(m.content for m in explainer.calls[0])
        assert "11/20/2015" in prompt and "$162.84" in prompt
        assert explained.json()["task"]["sent"]["sources"][0]["rows_sampled"] == 2
    finally:
        catalog_samples.clear_cache()
        flow_file_handler.delete_flow(flow_id, 1)
        drop_world(world)
