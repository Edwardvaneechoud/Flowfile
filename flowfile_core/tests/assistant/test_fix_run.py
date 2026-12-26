"""Explain and fix: a flow whose filter names a column that is not there runs and fails; the failure is explained and
kept as a task with what was sent, and the staged agent started from it ends with a change on that node that names the
right column. With the data switch off the error's text, which can quote values, goes to no model, and a column kept
from AI in a table a Catalog Reader reads goes to none even when the budget leaves the reader out."""

import json
from types import SimpleNamespace

import pytest

from flowfile_core import flow_file_handler
from flowfile_core.ai import call, record
from flowfile_core.ai.memory import ChatTurn
from flowfile_core.ai.providers.base import ToolCall
from flowfile_core.ai.tools import formula_check
from flowfile_core.ai.tools.meta_ops import CLASSIFY_INTENT_TOOL_NAME
from flowfile_core.assistant import fix_run
from flowfile_core.flowfile.flow_graph import add_connection
from flowfile_core.schemas import input_schema, schemas, transform_schema
from shared.storage_config import storage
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
    # the explaining model gets the whole entry of the node types it is shown and one line for every other
    reference = explainer.calls[0][0].content
    assert "### filter" in reference and "### manual_input" in reference and "### sort" not in reference
    assert "- Sort data (Transformations):" in reference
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


def test_the_fix_keeps_to_the_chat_it_was_asked_in_and_the_agent_gets_that_chat(client, failed_flow, monkeypatch):
    explainer = ScriptedProvider([("The filter reads `regin`.", [])] * 2)
    monkeypatch.setattr(call, "get_configured_provider", lambda *_a, **_k: explainer)
    history = [
        {"role": "user", "content": "compare march with zero, not with january"},
        {"role": "assistant", "content": "The total was 5,817.25."},
        {"role": "assistant", "content": "I staged a change to the flow.", "values": False},
        {"role": "user", "content": "[Rejected] that is the old way"},
    ]

    def asked(**body) -> tuple[str, dict]:
        said = {"flow_id": _FLOW_ID, "provider": "openai", "history": history, **body}
        explained = client.post("/ai/assistant/fix_run", json=said)
        assert explained.status_code == 200, explained.text
        return explainer.calls[-1][-1].content, explained.json()

    prompt, answer = asked(send_values=True)
    assert "compare march with zero" in prompt and "I rejected that change: that is the old way" in prompt
    assert "5,817.25" in prompt and prompt.index("## The chat so far") < prompt.index("## Failure")
    assert fix_run.KEEP_REQUEST in prompt
    agent = answer["agent"]
    assert [turn["content"] for turn in agent["history"]] == [turn["content"] for turn in history]
    assert fix_run.KEEP_REQUEST in agent["prompt"]
    # a wrong column name is no failure about a date: neither model is told how a formula reads dates
    assert "to_date" not in prompt and "to_date" not in agent["prompt"]
    assert answer["task"]["sent"]["turns"] == 4

    prompt, _answer = asked()
    assert "compare march with zero" in prompt and "5,817.25" not in prompt


def test_the_fix_reads_the_older_replies_of_its_chat_cut_short_and_the_persons_words_whole(failed_flow):
    meaning = "By a big order I mean one of 500 or more. " + "w" * 500
    history = [
        ChatTurn(role="user", content=meaning),
        ChatTurn(role="assistant", content="old reply " + "r" * 800),
        ChatTurn(role="user", content="keep the EU ones"),
        ChatTurn(role="assistant", content="newer reply " + "n" * 800),
        ChatTurn(role="user", content="and sort them"),
        ChatTurn(role="assistant", content="newest reply " + "m" * 800),
    ]

    prompt = fix_run.prepare(failed_flow, 2, "openai", send_values=True, user_id=1, history=history).messages[-1].content
    short = fix_run.prepare(failed_flow, 2, "openai", send_values=True, user_id=1, history=history[2:]).messages[-1].content

    section = prompt[prompt.index("## The chat so far") : prompt.index("## Failure")]
    # the reply before the newest four turns goes at 240 characters; everything else goes whole
    assert meaning in section and "n" * 800 in section and "m" * 800 in section
    assert "r" * 800 not in section and "r" * 200 + "..." in section
    assert fix_run.KEEP_REQUEST in section
    # a chat of the newest turns only is not touched
    assert "n" * 800 in short and "m" * 800 in short and "..." not in short[short.index("## The chat so far") :].split("##")[1]


def test_a_read_step_whose_file_is_not_there_is_pointed_at_the_attached_file_of_that_name(client, tmp_path, monkeypatch):
    flow_id = _FLOW_ID + 3
    attached = tmp_path / "in" / "orders.csv"
    attached.parent.mkdir()
    attached.write_text("order_id\n1\n")
    settings = schemas.FlowSettings(
        flow_id=flow_id, name="fix_missing", execution_mode="Development", execution_location="local",
        path=str(tmp_path / "missing.yaml"),
    )
    flow = flow_file_handler.register_flow(settings, user_id=1)
    try:
        flow.add_node_promise(input_schema.NodePromise(flow_id=flow_id, node_id=1, node_type="read"))
        table = input_schema.ReceivedTable.create_from_path("orders.csv")
        flow.add_read(input_schema.NodeRead(flow_id=flow_id, node_id=1, received_file=table))
        flow.run_graph()
        explainer = ScriptedProvider([("The file is not there.", [])])
        monkeypatch.setattr(call, "get_configured_provider", lambda *_a, **_k: explainer)
        files = [str(attached), str(tmp_path / "gone.csv")]

        explained = client.post("/ai/assistant/fix_run", json={"flow_id": flow_id, "provider": "openai", "files": files})

        assert explained.status_code == 200, explained.text
        agent = explained.json()["agent"]
        repair = f"Step 1 reads `orders.csv`, which does not exist. The attached file `{attached.resolve()}`"
        assert repair in agent["prompt"] and repair in explainer.calls[0][-1].content
        assert "gone.csv" not in agent["prompt"] and agent["selected_node_ids"] == [1] and "history" not in agent
    finally:
        flow_file_handler.delete_flow(flow_id, 1)


def test_how_a_formula_reads_dates_is_said_only_for_a_failure_about_a_date_on_a_step_with_no_formula_text():
    def step(node_type: str, settings=None) -> SimpleNamespace:
        return SimpleNamespace(node_type=node_type, setting_input=settings)

    def select(name: str, data_type: str) -> SimpleNamespace:
        column = transform_schema.SelectInput(old_name=name, data_type=data_type)
        checked = input_schema.OutputFieldConfig(enabled=True)
        return step(
            "select", input_schema.NodeSelect(flow_id=1, node_id=1, select_input=[column], output_field_config=checked)
        )

    about_a_date = "conversion from `str` to `date` failed in column 'signup' for 3 out of 10 values"
    said = fix_run.date_advice(step("select"), about_a_date)

    assert said.startswith("In a Flowfile formula: ") and said.endswith(fix_run.UNREAD_DATES)
    # the formula check's own line on dates, which it also lists with the formula functions
    assert formula_check.formula_advice("to_date") in said
    assert formula_check.formula_advice("to_date") in formula_check.FORMULA_PITFALLS
    assert fix_run.date_advice(step("select"), 'unable to find column "regin"') == ""
    assert fix_run.date_advice(step("read"), "No such file or directory: orders.csv") == ""
    # a step that holds formula text gets the advice with the formula functions, in its system prompt
    assert fix_run.date_advice(step("formula"), about_a_date) == ""
    # a value in the step's settings can say it too; a field's name such as validate_data_types never does
    assert fix_run.date_advice(select("signup", "Date"), "InvalidOperationError") != ""
    assert fix_run.date_advice(select("amount", "Float64"), "InvalidOperationError") == ""
    # the letters "date" inside another word are no date; a column named for one is
    assert fix_run.date_advice(step("select"), "could not validate the schema") == ""
    assert fix_run.date_advice(step("read"), "No such file or directory: /updates/orders.csv") == ""
    assert fix_run.date_advice(step("select"), 'unable to find column "order_date"') != ""
    assert fix_run.date_advice(step("select"), 'unable to find column "OrderDate"') != ""
    assert fix_run.date_advice(step("select"), "Validate failed for UPDATE") == ""
    assert fix_run.UNREAD_DATES == "Say so when some values fit none of the formats."


def test_the_agents_prompt_stays_within_what_the_agent_route_takes():
    failure = fix_run.Failure(
        1, 2, "Formula", "e", "e", [], record.Sent(), "e" * 9_000,
        history=[ChatTurn(role="user", content="x")], files=[f"/data/{'f' * 200}{i}.csv" for i in range(10)],
        missing=[(1, "a.csv", "/data/a.csv")],
    )

    prompt = fix_run.agent_prompt(failure, "w" * 9_000)

    assert len(prompt) <= fix_run.AGENT_PROMPT_CHARS and "Step 1 reads `a.csv`" in prompt
    assert fix_run.KEEP_REQUEST in prompt and "to_date" not in prompt
    assert prompt.endswith("Change only what the error needs, so the flow runs.") and "www" in prompt


def _reads(path: str):
    received = input_schema.ReceivedTable.create_from_path(path)
    received.set_absolute_filepath()
    node = input_schema.NodeRead(flow_id=1, node_id=1, received_file=received)
    return SimpleNamespace(nodes=[SimpleNamespace(node_id=1, node_type="read", setting_input=node)])


@pytest.mark.parametrize("url", ["https://example.com/data/orders.csv", "s3://bucket/orders.csv"])
def test_a_step_that_reads_a_url_is_never_pointed_at_an_attached_file(url):
    assert fix_run.missing_files(_reads(url), ["/data/orders.csv"], 1) == []


def test_a_path_the_person_may_not_use_is_left_out_whether_its_file_exists_or_not(tmp_path, monkeypatch):
    there = tmp_path / "orders.csv"
    flow = _reads(str(there))
    assert fix_run.missing_files(flow, ["/data/orders.csv"], 1) == [(1, str(there), "/data/orders.csv")]
    monkeypatch.setenv("FLOWFILE_MODE", "docker")
    monkeypatch.setattr(storage, "_user_data_dir", tmp_path / "server")

    gone = fix_run.missing_files(flow, ["/data/orders.csv"], 1)
    there.write_text("order_id\n1\n")

    assert gone == fix_run.missing_files(flow, ["/data/orders.csv"], 1) == []
