"""The chat and the one-shot helpers under the data rule, with one record per request.

The route tests drive ``/ai/chat/stream`` for real (the test database, the semantic ledger) with a scripted provider
that keeps every message it was sent; the sample rows test renders the flow context those routes send.
"""

from __future__ import annotations

import json
import sqlite3
from collections.abc import AsyncIterator, Iterator
from typing import Any

import pytest
from fastapi.testclient import TestClient

from flowfile_core import flow_file_handler, main
from flowfile_core.ai import (
    call,
    chat_routes,
    data_rule,
    diff,
    docgen_routes,
    inline_action_routes,
    lineage_routes,
    record,
    run_failure_routes,
)
from flowfile_core.ai.agents.planner.llm_replies import _summarise_result_for_llm
from flowfile_core.ai.context.builder import render_prompt_context
from flowfile_core.ai.providers import LOCAL_PROVIDER_ID
from flowfile_core.ai.providers.base import StreamChunk, Usage
from flowfile_core.ai.tools import InsertionContext, execute_tool_call
from flowfile_core.ai.tools.executor import refusals
from flowfile_core.ai.tools.executor.handlers import update as update_handler
from flowfile_core.assistant import fix_run
from flowfile_core.auth.jwt import get_current_active_user
from flowfile_core.auth.models import User as PydanticUser
from flowfile_core.database.connection import get_db_context
from flowfile_core.database.models import AssistantTask
from flowfile_core.flowfile.flow_graph import FlowGraph, add_connection
from flowfile_core.schemas import input_schema, schemas, transform_schema
from flowfile_core.schemas.analysis_schemas import graphic_walker_schemas
from tests.ai.fake_providers import ScriptedProvider as FakeProvider
from tests.semantic.world import build_world, drop_world, say

_FLOW_ID = 9931
_READER_FLOW_ID = 9932
_SAMPLE_FLOW_ID = 9933
_FIX_FLOW_ID = 9934
_DERIVED_FLOW_ID = 9935
_EXPLORED_FLOW_ID = 9936
_MARK_FLOW_ID = 9937
_HIDDEN_FLOW_ID = 9938
_ERROR = (
    "InvalidOperationError: conversion from `str` to `i64` failed in column 'amount' for 1 out of 2 values: "
    '["ERRCANARY-x1"]'
)


class ScriptedProvider:
    """Answers every stream with the same chunks and keeps what it was sent."""

    name = "scripted"
    model = "scripted-1"

    def __init__(self, chunks: list[StreamChunk] | None = None) -> None:
        self.chunks = chunks or [StreamChunk(content_delta="ok"), StreamChunk(finish_reason="stop")]
        self.sent: list[Any] = []

    def stream(self, messages: Any, **_kwargs: Any) -> AsyncIterator[StreamChunk]:
        self.sent = list(messages)

        async def _gen() -> AsyncIterator[StreamChunk]:
            for chunk in self.chunks:
                yield chunk

        return _gen()

    @property
    def prompt(self) -> str:
        return "\n".join(m.content or "" for m in self.sent)


def _client(user_id: int = 1) -> TestClient:
    main.app.dependency_overrides[get_current_active_user] = lambda: PydanticUser(id=user_id, username="local_user")
    return TestClient(main.app)


@pytest.fixture
def client() -> Iterator[TestClient]:
    try:
        yield _client()
    finally:
        main.app.dependency_overrides.pop(get_current_active_user, None)


@pytest.fixture
def provider(monkeypatch: pytest.MonkeyPatch) -> ScriptedProvider:
    scripted = ScriptedProvider()
    monkeypatch.setattr(chat_routes, "resolve", lambda *_a, **_k: scripted)
    return scripted


def _settings(flow_id: int) -> schemas.FlowSettings:
    return schemas.FlowSettings(flow_id=flow_id, execution_mode="Performance", execution_location="local")


def _open(flow: FlowGraph) -> None:
    flow_file_handler._flows[flow.flow_id] = flow
    flow_file_handler._register_user_session(1, flow.flow_id)


def _ask(client: TestClient, flow_id: int | None, send_values: bool | None = None) -> str:
    body: dict[str, Any] = {"provider": "scripted", "messages": [{"role": "user", "content": "what is this?"}]}
    if flow_id is not None:
        body["flow_id"] = flow_id
    else:
        body["catalog"] = False
    if send_values is not None:
        body["send_values"] = send_values
    response = client.post("/ai/chat/stream", json=body)
    assert response.status_code == 200, response.text
    return response.text


@pytest.fixture
def typed_in_flow() -> Iterator[FlowGraph]:
    """A Manual Input node holding a row canary, and a filter comparing a column with a literal canary."""
    flow = FlowGraph(flow_settings=_settings(_FLOW_ID), name="typed_in")
    flow.add_manual_input(
        input_schema.NodeManualInput(
            flow_id=_FLOW_ID,
            node_id=1,
            raw_data_format=input_schema.RawData(
                columns=[input_schema.MinimalFieldInfo(name="region", data_type="String")],
                data=[["ROWCANARY-71", "US"]],
            ),
        )
    )
    flow.add_filter(
        input_schema.NodeFilter(
            flow_id=_FLOW_ID,
            node_id=2,
            depending_on_id=1,
            filter_input=transform_schema.FilterInput(mode="advanced", advanced_filter="[region]=='LITCANARY-42'"),
        )
    )
    add_connection(flow, input_schema.NodeConnection.create_from_simple_input(1, 2))
    _open(flow)
    try:
        yield flow
    finally:
        flow_file_handler._flows.pop(_FLOW_ID, None)


def test_values_off_keeps_typed_in_rows_and_literals_out_of_the_prompt(
    client: TestClient, provider: ScriptedProvider, typed_in_flow: FlowGraph
) -> None:
    _ask(client, _FLOW_ID, send_values=False)
    assert "region" in provider.prompt
    assert "ROWCANARY-71" not in provider.prompt
    assert "LITCANARY-42" not in provider.prompt

    _ask(client, _FLOW_ID, send_values=True)
    assert "ROWCANARY-71" in provider.prompt
    assert "LITCANARY-42" in provider.prompt


@pytest.mark.parametrize("reads_by", ["id", "sql"])
def test_a_restricted_column_of_a_catalog_reader_is_not_named(
    client: TestClient, provider: ScriptedProvider, reads_by: str
) -> None:
    world = build_world(owner_id=1)
    try:
        say(world.field("orders", "card_number"), "confidentiality", "restricted")
        flow = FlowGraph(flow_settings=_settings(_READER_FLOW_ID), name="reader")
        reads = (
            {"catalog_table_id": world.orders_id}
            if reads_by == "id"
            else {"sql_query": "SELECT order_id, region, card_number FROM orders"}
        )
        flow.add_catalog_reader(input_schema.NodeCatalogReader(flow_id=_READER_FLOW_ID, node_id=1, **reads))
        flow.add_filter(
            input_schema.NodeFilter(
                flow_id=_READER_FLOW_ID,
                node_id=2,
                depending_on_id=1,
                filter_input=transform_schema.FilterInput(mode="advanced", advanced_filter="[card_number] != ''"),
            )
        )
        add_connection(flow, input_schema.NodeConnection.create_from_simple_input(1, 2))
        _open(flow)
        _ask(client, _READER_FLOW_ID, send_values=True)
    finally:
        flow_file_handler._flows.pop(_READER_FLOW_ID, None)
        drop_world(world)
    assert "region" in provider.prompt
    assert "card_number" not in provider.prompt


def test_a_restricted_column_stays_out_for_the_on_device_model_with_the_switch_off(
    client: TestClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    world = build_world(owner_id=1)
    try:
        say(world.field("orders", "card_number"), "confidentiality", "restricted")
        flow = FlowGraph(flow_settings=_settings(_READER_FLOW_ID), name="reader")
        flow.add_catalog_reader(
            input_schema.NodeCatalogReader(
                flow_id=_READER_FLOW_ID,
                node_id=1,
                sql_query="SELECT order_id, region, card_number FROM orders",
            )
        )
        flow.add_filter(
            input_schema.NodeFilter(
                flow_id=_READER_FLOW_ID,
                node_id=2,
                depending_on_id=1,
                filter_input=transform_schema.FilterInput(mode="advanced", advanced_filter="[card_number] != ''"),
            )
        )
        add_connection(flow, input_schema.NodeConnection.create_from_simple_input(1, 2))
        _open(flow)
        body = {"messages": [{"role": "user", "content": "what is this?"}]}
        on_device = _post_as(
            client, monkeypatch, chat_routes, "/ai/chat/stream", body, LOCAL_PROVIDER_ID, False, _READER_FLOW_ID
        )
    finally:
        flow_file_handler._flows.pop(_READER_FLOW_ID, None)
        drop_world(world)
    assert "region" in on_device.prompt
    assert "card_number" not in on_device.prompt


class _Rows:
    def __init__(self, rows: list[dict[str, Any]]) -> None:
        self._rows = rows

    def to_pylist(self) -> list[dict[str, Any]]:
        return self._rows


def test_a_kept_column_sends_no_sample_rows_under_another_name() -> None:
    flow = FlowGraph(flow_settings=_settings(_SAMPLE_FLOW_ID), name="derived")
    flow.add_manual_input(
        input_schema.NodeManualInput(
            flow_id=_SAMPLE_FLOW_ID,
            node_id=1,
            raw_data_format=input_schema.RawData(
                columns=[
                    input_schema.MinimalFieldInfo(name="card_number", data_type="String"),
                    input_schema.MinimalFieldInfo(name="region", data_type="String"),
                ],
                data=[["c"], ["West"]],
            ),
        )
    )
    flow.add_formula(
        input_schema.NodeFormula(
            flow_id=_SAMPLE_FLOW_ID,
            node_id=2,
            depending_on_id=1,
            function=transform_schema.FunctionInput(
                field=transform_schema.FieldInput(name="copied", data_type="String"), function="[card_number]"
            ),
        )
    )
    add_connection(flow, input_schema.NodeConnection.create_from_simple_input(1, 2))
    for node in flow.nodes:
        node.get_predicted_schema()
    formula = flow.get_node(2)
    formula.results.example_data_generator = lambda: _Rows(
        [{"card_number": "SAMPLECANARY-9", "region": "West", "copied": "SAMPLECANARY-9"}]
    )
    formula.node_stats.has_run_with_current_setup = True
    formula.node_stats.has_completed_last_run = True

    def _prompt(kept: frozenset[str]) -> str:
        ctx = render_prompt_context(
            flow, [2], surface="explain", samples_mode="regex", sample_rows=5, kept_columns=kept
        )
        return ctx.user

    assert "SAMPLECANARY-9" in _prompt(frozenset())
    kept_back = _prompt(frozenset({"card_number"}))
    assert "region" in kept_back
    assert "copied" not in kept_back
    assert "SAMPLECANARY-9" not in kept_back


def test_a_chat_writes_its_record_and_answers_its_id(client: TestClient, provider: ScriptedProvider) -> None:
    provider.chunks = [
        StreamChunk(content_delta="Count the "),
        StreamChunk(content_delta="rows."),
        StreamChunk(finish_reason="stop", usage=Usage(prompt_tokens=11, completion_tokens=3, total_tokens=14)),
    ]
    body = _ask(client, None)
    done = json.loads(body.split("event: done\ndata: ", 1)[1].split("\n", 1)[0])
    kept = record.read(1, done["record_id"])
    assert kept is not None
    assert (kept["kind"], kept["status"], kept["outcome"]) == ("chat", "done", "answered")
    assert kept["request"]["question"] == "what is this?"
    assert (kept["provider"], kept["model"]) == ("scripted", "scripted-1")
    assert kept["sent"]["level"] == "nothing" and kept["sent"]["calls"] == ["chat"]
    assert kept["usage"] == {"calls": 1, "prompt_tokens": 11, "completion_tokens": 3, "total_tokens": 14, "cached_tokens": 0}
    with get_db_context() as db:
        row = db.query(AssistantTask).filter(AssistantTask.task_uuid == done["record_id"]).one()
        assert json.loads(row.result_json) == {"text": "Count the rows."}


def test_a_place_with_nothing_set_up_answers_409(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(call, "detect_env_fallback", lambda _name: False)
    monkeypatch.setattr(call, "_local_status", lambda: (False, False))
    try:
        response = _client(user_id=987654).post(
            "/ai/chat/stream", json={"messages": [{"role": "user", "content": "hello"}]}
        )
    finally:
        main.app.dependency_overrides.pop(get_current_active_user, None)
    assert response.status_code == 409
    assert response.json()["detail"]["code"] == "AI_NOT_SET_UP"
    assert response.json()["detail"]["local_available"] is False


def test_a_run_error_goes_whole_only_with_values_on_and_nothing_kept_back(typed_in_flow: FlowGraph) -> None:
    def explained(values: bool, kept: frozenset[str]) -> str:
        _label, messages = run_failure_routes.failure_messages(
            typed_in_flow, 2, "anthropic", _ERROR, "off", send_values=values, kept=kept
        )
        return "\n".join(m.content or "" for m in messages)

    run = lineage_routes._RunSummary(
        run_id=7,
        started_at=None,
        ended_at=None,
        duration_seconds=None,
        success=False,
        nodes_completed=1,
        number_of_nodes=2,
        run_type="manual",
    )
    failed = lineage_routes._NodeAggregate(
        node_id=2, node_name="filter", node_type="filter", failure_count=1, most_recent_error=(7, _ERROR)
    )
    window = lineage_routes._LineageWindow(flow_name="typed_in", registration_id=None, runs=[run], per_node={2: failed})

    def history(values: bool, kept: frozenset[str]) -> str:
        return lineage_routes._format_run_history_block(window, focus_node_id=None, values=values, kept=kept)

    for render in (explained, history):
        assert "ERRCANARY-x1" in render(True, frozenset())
        assert "ERRCANARY-x1" not in render(False, frozenset())
        assert "InvalidOperationError" in render(False, frozenset())
        assert "ERRCANARY-x1" not in render(True, frozenset({"amount"}))


def test_explain_and_fix_keeps_a_restricted_column_a_sql_reader_reads_out_of_the_prompt() -> None:
    world = build_world(owner_id=1)
    flow = FlowGraph(flow_settings=_settings(_FIX_FLOW_ID), name="fix_reader")
    try:
        say(world.field("orders", "card_number"), "confidentiality", "restricted")
        flow.add_catalog_reader(
            input_schema.NodeCatalogReader(
                flow_id=_FIX_FLOW_ID, node_id=1, sql_query="SELECT order_id, region, card_number FROM orders"
            )
        )
        flow.add_filter(
            input_schema.NodeFilter(
                flow_id=_FIX_FLOW_ID,
                node_id=2,
                depending_on_id=1,
                filter_input=transform_schema.FilterInput(mode="advanced", advanced_filter="[card_number] != ''"),
            )
        )
        add_connection(flow, input_schema.NodeConnection.create_from_simple_input(1, 2))
        failure = fix_run.prepare(flow, 2, "anthropic", send_values=True)
        unasked = render_prompt_context(flow, [2], surface="explain")
        with get_db_context() as db:
            asked = render_prompt_context(flow, [2], surface="explain", kept_columns=data_rule.kept_columns(db, flow))
    finally:
        drop_world(world)
    sent = "\n".join(m.content or "" for m in failure.messages)
    assert "region" in sent
    assert "card_number" not in sent
    assert unasked.user == asked.user
    assert "card_number" not in unasked.user


def test_a_name_derived_from_a_kept_column_and_a_value_typed_against_it_stay_out() -> None:
    flow = FlowGraph(flow_settings=_settings(_DERIVED_FLOW_ID), name="derived_names")
    flow_id = _DERIVED_FLOW_ID

    def manual(node_id: int, columns: dict[str, str], data: list[list[Any]]) -> None:
        fields = [input_schema.MinimalFieldInfo(name=n, data_type=t) for n, t in columns.items()]
        flow.add_manual_input(
            input_schema.NodeManualInput(
                flow_id=flow_id, node_id=node_id, raw_data_format=input_schema.RawData(columns=fields, data=data)
            )
        )

    manual(1, {"name": "String", "email": "String", "salary": "Int64"}, [["Ann"], ["ann@example.org"], [100]])
    manual(2, {"email": "String", "phone": "String"}, [["c@example.org"], ["Ann"]])
    flow.add_join(
        input_schema.NodeJoin(
            flow_id=flow_id,
            node_id=3,
            depending_on_ids=[1, 2],
            join_input=transform_schema.JoinInput(
                join_mapping=[transform_schema.JoinMap("name", "phone")],
                left_select=[
                    transform_schema.SelectInput("name"),
                    transform_schema.SelectInput("email"),
                    transform_schema.SelectInput("salary"),
                ],
                right_select=[transform_schema.SelectInput("email"), transform_schema.SelectInput("phone")],
            ),
        )
    )
    add_connection(flow, input_schema.NodeConnection.create_from_simple_input(1, 3))
    add_connection(flow, input_schema.NodeConnection.create_from_simple_input(2, 3, input_type="right"))
    flow.add_group_by(
        input_schema.NodeGroupBy(
            flow_id=flow_id,
            node_id=4,
            depending_on_id=3,
            groupby_input=transform_schema.GroupByInput(
                agg_cols=[transform_schema.AggColl("name", "groupby"), transform_schema.AggColl("salary", "sum")]
            ),
        )
    )
    flow.add_select(
        input_schema.NodeSelect(
            flow_id=flow_id,
            node_id=5,
            depending_on_id=3,
            select_input=[transform_schema.SelectInput("email", "contact"), transform_schema.SelectInput("name")],
        )
    )
    flow.add_filter(
        input_schema.NodeFilter(
            flow_id=flow_id,
            node_id=6,
            depending_on_id=3,
            filter_input=transform_schema.FilterInput(
                mode="basic", basic_filter=transform_schema.BasicFilter(field="email", value="jane.doe@example.com")
            ),
        )
    )
    flow.add_formula(
        input_schema.NodeFormula(
            flow_id=flow_id,
            node_id=7,
            depending_on_id=3,
            function=transform_schema.FunctionInput(
                field=transform_schema.FieldInput(name="high_paid"), function="[salary] > 90000"
            ),
        )
    )
    for node_id in (4, 5, 6, 7):
        add_connection(flow, input_schema.NodeConnection.create_from_simple_input(3, node_id))
    for node in flow.nodes:
        node.get_predicted_schema()

    prompt = render_prompt_context(
        flow,
        [],
        surface="explain",
        mentions="@flow",
        send_values=True,
        kept_columns=frozenset({"salary", "email"}),
    ).user

    assert "phone" in prompt and "name" in prompt
    for leaked in ("salary", "email", "contact", "high_paid", "jane.doe@example.com", "90000"):
        assert leaked not in prompt, leaked


def test_with_values_off_a_description_and_the_literals_in_code_stay_out() -> None:
    description = "DESCCANARY Jane Doe"
    settings = [
        input_schema.NodePolarsCode(
            flow_id=1,
            node_id=1,
            description=description,
            polars_code_input=transform_schema.PolarsCodeInput(
                polars_code='input_df.filter(pl.col("name") == "PYCANARY-1").with_columns(pl.lit(4242).alias("n"))'
            ),
        ),
        input_schema.NodeSqlQuery(
            flow_id=1,
            node_id=2,
            description=description,
            sql_query_input=transform_schema.SqlQueryInput(
                sql_code="select * from input_1 where \"name\" = 'SQLCANARY-2' and amount > 4343.5"
            ),
        ),
        input_schema.NodePythonScript(
            flow_id=1,
            node_id=3,
            description=description,
            python_script_input=input_schema.PythonScriptInput(
                code='customer = "PYCANARY-3"',
                cells=[input_schema.NotebookCell(id="c1", code="limit = 4444")],
            ),
        ),
        input_schema.NodeCatalogReader(
            flow_id=1,
            node_id=4,
            description=description,
            sql_query="SELECT order_id FROM orders WHERE region = 'READERCANARY-4'",
        ),
        input_schema.NodeDatabaseReader(
            flow_id=1,
            node_id=5,
            description=description,
            database_settings=input_schema.DatabaseSettings(
                connection_mode="reference",
                database_connection_name="warehouse",
                query_mode="query",
                query="SELECT * FROM t WHERE a = 'DBCANARY-5'",
            ),
        ),
    ]
    stripped = [data_rule.settings_without_values(s) for s in settings]
    shown = json.dumps(stripped)

    for leaked in ("DESCCANARY", "CANARY-1", "4242", "CANARY-2", "4343", "CANARY-3", "4444", "CANARY-4", "CANARY-5"):
        assert leaked not in shown, leaked
    assert 'pl.col("name")' in stripped[0]["polars_code_input"]["polars_code"]
    assert '"name"' in stripped[1]["sql_query_input"]["sql_code"]
    assert "orders" in stripped[3]["sql_query"]


def test_settings_the_rule_has_no_rule_for_stay_out(client: TestClient, provider: ScriptedProvider) -> None:
    flow = FlowGraph(flow_settings=_settings(_EXPLORED_FLOW_ID), name="explored")
    flow.add_manual_input(
        input_schema.NodeManualInput(
            flow_id=_EXPLORED_FLOW_ID,
            node_id=1,
            raw_data_format=input_schema.RawData(
                columns=[
                    input_schema.MinimalFieldInfo(name="card_number", data_type="String"),
                    input_schema.MinimalFieldInfo(name="region", data_type="String"),
                ],
                data=[["c"], ["West"]],
            ),
        )
    )
    saved_filter = {"fid": "card_number", "name": "card_number", "rule": {"type": "one of", "value": ["GWCANARY-01"]}}
    flow.add_explore_data(
        input_schema.NodeExploreData(
            flow_id=_EXPLORED_FLOW_ID,
            node_id=2,
            depending_on_id=1,
            graphic_walker_input=graphic_walker_schemas.GraphicWalkerInput(
                is_initial=False, specList=[{"visId": "v1", "encodings": {"filters": [saved_filter]}}]
            ),
        )
    )
    add_connection(flow, input_schema.NodeConnection.create_from_simple_input(1, 2))
    _open(flow)
    try:
        body = _ask(client, _EXPLORED_FLOW_ID, send_values=False)
        kept_back = render_prompt_context(
            flow, [], surface="explain", mentions="@flow", kept_columns=frozenset({"card_number"})
        ).user
    finally:
        flow_file_handler._flows.pop(_EXPLORED_FLOW_ID, None)
    done = json.loads(body.split("event: done\ndata: ", 1)[1].split("\n", 1)[0])
    assert "region" in provider.prompt and "GWCANARY" not in provider.prompt
    assert record.read(1, done["record_id"])["sent"]["level"] == "structure"
    assert "region" in kept_back and "GWCANARY" not in kept_back

    others = [
        input_schema.UserDefinedNode(flow_id=1, node_id=3, settings={"main": {"customer": "UDNCANARY Jane"}}),
        input_schema.GoogleAnalyticsFilter(field="country", operator="equals", value="GACANARY"),
        input_schema.RestApiSettings(
            url="https://api.example.org/RESTCANARY-url",
            headers={"X-Key": "RESTCANARY-header"},
            query_params={"q": "RESTCANARY-query"},
            json_body={"name": "RESTCANARY-body"},
        ),
        input_schema.OutputFieldInfo(name="region", default_value="DEFCANARY"),
        transform_schema.GateInput(parameter="who", value="GATECANARY"),
        input_schema.RunFlowParameterBinding(parameter_name="who", source="constant", constant_value="BINDCANARY"),
    ]
    shown = json.dumps([data_rule.settings_without_values(s) for s in others])
    assert "CANARY" not in shown, shown
    assert '"output_names": ["main"]' in shown and '"field": "country"' in shown


def test_with_values_off_comments_and_quoted_text_in_code_stay_out() -> None:
    settings = [
        input_schema.NodePolarsCode(
            flow_id=1,
            node_id=1,
            polars_code_input=transform_schema.PolarsCodeInput(
                polars_code='# keep CMTCANARY-1 Jane\noutput_df = input_df.filter(pl.col("name") == "x")  # CMTCANARY-2'
            ),
        ),
        input_schema.NodePolarsCode(
            flow_id=1,
            node_id=2,
            polars_code_input=transform_schema.PolarsCodeInput(
                polars_code='note = """CMTCANARY-3\nJane"""  # CMTCANARY-4\noutput_df = input_df.filter('
            ),
        ),
        input_schema.NodeSqlQuery(
            flow_id=1,
            node_id=3,
            sql_query_input=transform_schema.SqlQueryInput(
                sql_code="select * from input_1 -- only CMTCANARY-5\nwhere \"name\" = 'x' /* CMTCANARY-6 */"
            ),
        ),
        input_schema.NodeDatabaseReader(
            flow_id=1,
            node_id=4,
            database_settings=input_schema.DatabaseSettings(
                connection_mode="reference",
                database_connection_name="warehouse",
                query_mode="query",
                query='SELECT * FROM t WHERE name = "MYSQLCANARY Jane"',
            ),
        ),
    ]
    stripped = [data_rule.settings_without_values(s) for s in settings]
    shown = json.dumps(stripped)
    assert "CANARY" not in shown, shown
    assert 'pl.col("name")' in stripped[0]["polars_code_input"]["polars_code"]
    assert '"name"' in stripped[2]["sql_query_input"]["sql_code"]


def test_with_values_off_a_double_slash_comment_and_dollar_quoted_text_stay_out() -> None:
    formula = data_rule.mask_literals("[a] > 5 // CMTCANARY-1 Jane\n and [b] == 'http://x' // CMTCANARY-2")
    assert "CANARY" not in formula and "[a] > <value>" in formula and "<value>" in formula and "http" not in formula
    database = data_rule.mask_code("select $$DOLLARCANARY Jane$$, $q$DOLLARCANARY2$q$ from t where id = 3", "database")
    assert "CANARY" not in database and database.count("<value>") == 3


def test_an_unclosed_dollar_quote_masks_the_rest_of_a_database_query() -> None:
    query = "select a, $t$UNCLOSEDCANARY Jane from t where id = 3"
    assert data_rule.mask_code(query, "database") == "select a, <value>"
    # Each unclosed opener used to rescan to the end, so this took seconds.
    many = "select " + " ".join(f"$t{i}$" for i in range(20_000))
    assert data_rule.mask_code(many, "database") == "select <value>"


def test_a_kept_column_with_an_everyday_name_leaves_the_settings_keys_alone() -> None:
    settings = {"columns": [{"name": "name", "data_type": "String"}, {"name": "region", "data_type": "String"}]}
    assert data_rule.without_names(settings, {"name"}) == {
        "columns": [{"name": "<kept back>", "data_type": "String"}, {"name": "region", "data_type": "String"}]
    }


def test_an_update_that_copies_a_mark_keeps_the_live_value() -> None:
    flow = FlowGraph(flow_settings=_settings(_MARK_FLOW_ID), name="marks")
    flow.add_manual_input(
        input_schema.NodeManualInput(
            flow_id=_MARK_FLOW_ID,
            node_id=1,
            raw_data_format=input_schema.RawData(
                columns=[input_schema.MinimalFieldInfo(name="region", data_type="String")], data=[["West", "East"]]
            ),
        )
    )
    flow.add_filter(
        input_schema.NodeFilter(
            flow_id=_MARK_FLOW_ID,
            node_id=2,
            depending_on_id=1,
            filter_input=transform_schema.FilterInput(
                mode="basic", basic_filter=transform_schema.BasicFilter(field="region", value="West")
            ),
        )
    )
    add_connection(flow, input_schema.NodeConnection.create_from_simple_input(1, 2))
    for node in flow.nodes:
        node.get_predicted_schema()

    def update(node_id: int, settings: dict[str, Any], mode: str) -> Any:
        return execute_tool_call(
            flow_id=_MARK_FLOW_ID,
            tool_name="flowfile.graph.update_node_settings",
            tool_args={"node_id": node_id, "settings": settings},
            insertion_context=InsertionContext(),
            session_id="marks",
            user_id=1,
            mode=mode,
            flow=flow,
        )

    shown = {**data_rule.settings_without_values(flow.get_node(2).setting_input), "description": "keeps the west"}
    assert shown["filter_input"]["basic_filter"]["value"] == "<value>"

    staged = update(2, shown, "stage")
    assert staged.status == "staged", staged.refusal_detail
    assert staged.staged_node_payload["new_settings"]["filter_input"]["basic_filter"]["value"] == "<value>"
    entry = diff.StagedToolEntry(tool_name=staged.tool_name, staged_node_payload=staged.staged_node_payload)
    reviewed = diff.bundle_staged_results([entry]).modifications[0].new_settings
    assert reviewed["filter_input"]["basic_filter"]["value"] == "West"

    applied = update(2, shown, "apply")
    assert applied.status in ("applied", "warned"), applied.refusal_detail
    assert flow.get_node(2).setting_input.filter_input.basic_filter.value == "West"
    assert flow.get_node(2).setting_input.description == "keeps the west"

    rows = {**data_rule.settings_without_values(flow.get_node(1).setting_input), "description": "kept rows"}
    assert update(1, rows, "apply").status in ("applied", "warned")
    assert flow.get_node(1).setting_input.raw_data_format.data == [["West", "East"]]

    rows["raw_data_format"]["columns"].append({"name": "<kept back>", "data_type": "String"})
    refused = update(1, rows, "apply")
    assert refused.status == "rejected" and "settings.raw_data_format.columns[1].name" in refused.refusal_detail_short


def test_a_mark_is_never_written_by_an_add_inside_changed_text_or_at_another_place() -> None:
    flow = FlowGraph(flow_settings=_settings(_HIDDEN_FLOW_ID), name="hidden")
    flow.add_manual_input(
        input_schema.NodeManualInput(
            flow_id=_HIDDEN_FLOW_ID,
            node_id=1,
            raw_data_format=input_schema.RawData(
                columns=[
                    input_schema.MinimalFieldInfo(name="region", data_type="String"),
                    input_schema.MinimalFieldInfo(name="amount", data_type="Int64"),
                ],
                data=[["West", "East"], [3, 9]],
            ),
        )
    )
    flow.add_filter(
        input_schema.NodeFilter(
            flow_id=_HIDDEN_FLOW_ID,
            node_id=2,
            depending_on_id=1,
            filter_input=transform_schema.FilterInput(mode="advanced", advanced_filter="[region] == 'West'"),
        )
    )
    add_connection(flow, input_schema.NodeConnection.create_from_simple_input(1, 2))
    for node in flow.nodes:
        node.get_predicted_schema()

    def call(tool_name: str, args: dict[str, Any]) -> Any:
        return execute_tool_call(
            flow_id=_HIDDEN_FLOW_ID,
            tool_name=tool_name,
            tool_args=args,
            insertion_context=InsertionContext(upstream_node_ids=[1]),
            session_id="hidden",
            user_id=1,
            mode="apply",
            flow=flow,
        )

    shown = data_rule.settings_without_values(flow.get_node(2).setting_input)
    assert shown["filter_input"]["advanced_filter"] == "[region] == <value>"
    copied = {k: v for k, v in shown.items() if k not in ("node_id", "depending_on_id")}
    added = call("flowfile.graph.add_filter", copied)
    assert added.status == "rejected" and added.refusal_detail == refusals.HIDDEN_VALUE_FOR_PERSON
    assert "settings.filter_input." in added.refusal_detail_short
    assert [node.node_id for node in flow.nodes] == [1, 2]

    shown["filter_input"]["advanced_filter"] = "[region] == <value> and [amount] > 5"
    edited = call("flowfile.graph.update_node_settings", {"node_id": 2, "settings": shown})
    assert edited.status == "rejected" and edited.refusal_detail == refusals.HIDDEN_VALUE_FOR_PERSON
    assert "inside text you changed" in edited.refusal_detail_short
    assert flow.get_node(2).setting_input.filter_input.advanced_filter == "[region] == 'West'"

    live = ["email", "region", "amount"]
    with pytest.raises(update_handler.MarkMoved):
        update_handler.put_back_marks(["amount", "region", "<kept back>"], live, ["<kept back>", "region", "amount"])
    kept, _ = update_handler.put_back_marks(
        ["<kept back>", "amount", "region"], live, ["<kept back>", "region", "amount"]
    )
    assert kept == ["email", "amount", "region"]


_ROUTES = [
    (chat_routes, "/ai/chat/stream", {"messages": [{"role": "user", "content": "what is this?"}]}),
    (inline_action_routes, "/ai/inline_action", {"node_id": 2, "action": "explain"}),
    (docgen_routes, "/ai/generate_documentation", {}),
    (lineage_routes, "/ai/lineage_question", {"question": "why?"}),
    (run_failure_routes, "/ai/explain_run_failure", {"node_id": 2, "error_message": _ERROR}),
]


def _post_as(
    client: TestClient,
    monkeypatch: pytest.MonkeyPatch,
    module: Any,
    path: str,
    body: dict[str, Any],
    name: str,
    send_values: bool | None,
    flow_id: int = _FLOW_ID,
) -> FakeProvider:
    scripted = FakeProvider()
    scripted.name = name
    monkeypatch.setattr(module, "resolve", lambda *_a, **_k: scripted)
    payload = {"provider": name, "flow_id": flow_id, **body}
    if send_values is not None:
        payload["send_values"] = send_values
    response = client.post(path, json=payload)
    assert response.status_code == 200, response.text
    return scripted


@pytest.mark.parametrize(("module", "path", "body"), _ROUTES)
def test_with_values_off_the_on_device_model_gets_values_and_a_cloud_model_does_not(
    client: TestClient,
    typed_in_flow: FlowGraph,
    monkeypatch: pytest.MonkeyPatch,
    module: Any,
    path: str,
    body: dict[str, Any],
) -> None:
    on_device = _post_as(client, monkeypatch, module, path, body, LOCAL_PROVIDER_ID, False)
    assert "region" in on_device.prompt
    assert any(c in on_device.prompt for c in ("ROWCANARY-71", "LITCANARY-42", "ERRCANARY-x1"))
    for send in (False, None):
        cloud = _post_as(client, monkeypatch, module, path, body, "scripted", send)
        assert "region" in cloud.prompt
        for canary in ("ROWCANARY-71", "LITCANARY-42", "ERRCANARY-x1"):
            assert canary not in cloud.prompt, canary


def test_a_chat_on_the_on_device_model_gets_a_value_with_the_switch_off_and_a_cloud_model_does_not(
    client: TestClient, typed_in_flow: FlowGraph, monkeypatch: pytest.MonkeyPatch
) -> None:
    body = {"messages": [{"role": "user", "content": "what is this?"}]}
    on_device = _post_as(client, monkeypatch, chat_routes, "/ai/chat/stream", body, LOCAL_PROVIDER_ID, False)
    assert "LITCANARY-42" in on_device.prompt
    cloud = _post_as(client, monkeypatch, chat_routes, "/ai/chat/stream", body, "scripted", False)
    assert "LITCANARY-42" not in cloud.prompt


def test_the_servers_switch_off_stops_values_for_the_on_device_model_too(
    client: TestClient, typed_in_flow: FlowGraph, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(data_rule, "send_data_allowed", lambda: False)
    body = {"messages": [{"role": "user", "content": "what is this?"}]}
    on_device = _post_as(client, monkeypatch, chat_routes, "/ai/chat/stream", body, LOCAL_PROVIDER_ID, True)
    assert "ROWCANARY-71" not in on_device.prompt and "LITCANARY-42" not in on_device.prompt


def test_may_send_values_by_provider_and_switch(monkeypatch: pytest.MonkeyPatch) -> None:
    on_device = FakeProvider()
    on_device.name = LOCAL_PROVIDER_ID
    for local in (LOCAL_PROVIDER_ID, on_device):
        assert data_rule.may_send_values(False, local)
        assert data_rule.may_send_values(None, local)
    for cloud in ("openai", FakeProvider(), None):
        assert not data_rule.may_send_values(False, cloud)
        assert not data_rule.may_send_values(None, cloud)
        assert data_rule.may_send_values(True, cloud)
    monkeypatch.setattr(data_rule, "send_data_allowed", lambda: False)
    assert not data_rule.may_send_values(True, LOCAL_PROVIDER_ID)
    assert not data_rule.may_send_values(False, LOCAL_PROVIDER_ID)
    assert not data_rule.may_send_values(True, "openai")


def test_the_record_says_values_stayed_on_the_computer_only_for_the_on_device_model(
    client: TestClient, typed_in_flow: FlowGraph, monkeypatch: pytest.MonkeyPatch
) -> None:
    kept = {}
    for name in (LOCAL_PROVIDER_ID, "scripted"):
        scripted = FakeProvider()
        scripted.name = name
        monkeypatch.setattr(chat_routes, "resolve", lambda *_a, _m=scripted, **_k: _m)
        body = {"provider": name, "flow_id": _FLOW_ID, "send_values": False, "messages": [{"role": "user", "content": "?"}]}
        response = client.post("/ai/chat/stream", json=body)
        done = json.loads(response.text.split("event: done\ndata: ", 1)[1].split("\n", 1)[0])
        kept[name] = (done["sent"], record.read(1, done["record_id"])["sent"])
    for shown in kept[LOCAL_PROVIDER_ID]:
        assert (shown["level"], shown["on_device"]) == ("values", True)
    for shown in kept["scripted"]:
        assert (shown["level"], shown["on_device"]) == ("structure", False)


def test_kept_columns_covers_a_virtual_table_from_its_upstream_sources_and_local_kept_names() -> None:
    from flowfile_core.database.models import CatalogTable, CatalogTableReadLink, FlowRegistration

    world = build_world(owner_id=1)
    flow_id = 9837
    producer_id: int | None = None
    view_ids: list[int] = []
    try:
        say(world.field("orders", "card_number"), "confidentiality", "restricted")
        with get_db_context() as db:
            producer = FlowRegistration(
                name="orders_view_producer",
                flow_path="/tmp/orders_view_producer.yaml",
                namespace_id=world.sales_id,
                owner_id=1,
            )
            db.add(producer)
            db.flush()
            producer_id = producer.id
            db.add(CatalogTableReadLink(table_id=world.orders_id, registration_id=producer.id))
            linked_view = CatalogTable(
                name="linked_orders_view",
                namespace_id=world.sales_id,
                owner_id=1,
                storage_format="delta",
                schema_json=json.dumps(
                    [{"name": "region", "dtype": "String"}, {"name": "card_number", "dtype": "String"}]
                ),
                table_type="virtual",
                producer_registration_id=producer.id,
            )
            clean_view = CatalogTable(
                name="clean_city_view",
                namespace_id=world.sales_id,
                owner_id=1,
                storage_format="delta",
                schema_json=json.dumps(
                    [{"name": "City", "dtype": "String"}, {"name": "total_sales", "dtype": "Float64"}]
                ),
                table_type="virtual",
            )
            db.add_all([linked_view, clean_view])
            db.commit()
            view_ids = [linked_view.id, clean_view.id]

        flow_linked = FlowGraph(flow_settings=_settings(flow_id), name="virtual_linked")
        flow_linked.add_catalog_reader(
            input_schema.NodeCatalogReader(flow_id=flow_id, node_id=1, catalog_table_id=view_ids[0])
        )
        flow_clean = FlowGraph(flow_settings=_settings(flow_id + 1), name="virtual_clean")
        flow_clean.add_catalog_reader(
            input_schema.NodeCatalogReader(flow_id=flow_id + 1, node_id=1, catalog_table_id=view_ids[1])
        )
        with get_db_context() as db:
            assert "card_number" in data_rule.kept_columns(db, flow_linked)
            assert data_rule.kept_columns(db, flow_clean) == frozenset()
            assert data_rule.virtual_tables_withheld(db, view_ids) == {view_ids[0]}
    finally:
        with get_db_context() as db:
            if producer_id is not None:
                db.query(CatalogTableReadLink).filter(CatalogTableReadLink.registration_id == producer_id).delete()
            if view_ids:
                db.query(CatalogTable).filter(CatalogTable.id.in_(view_ids)).delete()
            if producer_id is not None:
                db.query(FlowRegistration).filter(FlowRegistration.id == producer_id).delete()
            db.commit()
        drop_world(world)


def test_names_a_step_gives_to_a_kept_column_or_works_out_from_it_are_kept_too():
    """A window function's, a split column's and a bulk rename's names, also ones without an ``_`` before the name."""
    from flowfile_core.flowfile.flow_graph import FlowGraph, add_connection
    from flowfile_core.schemas import input_schema, schemas

    flow = FlowGraph(flow_settings=schemas.FlowSettings(flow_id=9833, execution_location="local"), name="derives")
    columns = [input_schema.MinimalFieldInfo(name=n, data_type="String") for n in ("region", "taxno")]
    raw = input_schema.RawData(columns=columns, data=[["EU"], ["1"]])
    flow.add_manual_input(input_schema.NodeManualInput(flow_id=9833, node_id=1, raw_data_format=raw))
    window = {"column": "taxno", "function": "count", "new_column_name": "seen"}
    order = [{"column": "region", "how": "asc"}]
    bodies = {
        "dynamic_rename": {"dynamic_rename_input": {"rename_mode": "suffix", "suffix": "x"}},
        "multi_field_formula": {
            "multi_field_formula_input": {
                "formula": "[_CurrentField_]", "output_mode": "new", "output_prefix": "new",
                "selection_mode": "list", "selected_columns": ["region", "taxno"],
            }
        },
        "window_functions": {"window_input": {"order_by": order, "window_functions": [window]}},
        "text_to_rows": {"text_to_rows_input": {"column_to_split": "taxno", "output_column_name": "part"}},
    }  # fmt: skip
    for node_id, (node_type, body) in enumerate(bodies.items(), start=2):
        settings = {"flow_id": 9833, "node_id": node_id, "depending_on_id": 1, **body}
        made = schemas.get_settings_class_for_node_type(node_type).model_validate(settings)
        getattr(flow, f"add_{node_type}")(made)
        add_connection(flow, input_schema.NodeConnection.create_from_simple_input(1, node_id))
        assert flow.get_node(node_id).get_predicted_schema()

    kept = data_rule.with_derived(flow, {"taxno"})

    assert kept == {"taxno", "taxnox", "newtaxno", "seen", "part"}


def _add_source_whose_error_quotes_a_cell(tmp_path: Any, send_values: bool, kept: tuple[str, ...] = ()) -> Any:
    database = str(tmp_path / "cells.db")
    with sqlite3.connect(database) as connection:
        connection.execute("create table if not exists t(name text)")
        connection.execute("insert into t values('CELLCANARY')")
    return execute_tool_call(
        flow_id=_MARK_FLOW_ID,
        tool_name="flowfile.graph.add_database_reader",
        tool_args={
            "flow_id": _MARK_FLOW_ID,
            "node_id": 5,
            "database_settings": {
                "connection_mode": "inline",
                "query_mode": "query",
                "query": "select json_extract('{}', name) x from t",
                "database_connection": {
                    "database_type": "sqlite",
                    "database": database,
                    "username": "",
                    "password_ref": "",
                },
            },
        },
        insertion_context=InsertionContext(),
        session_id="cells",
        user_id=1,
        mode="stage",
        flow=FlowGraph(flow_settings=_settings(_MARK_FLOW_ID), name="cells"),
        send_values=send_values,
        kept_columns=kept,
    )


def test_with_values_off_a_source_error_that_quotes_a_cell_reaches_the_card_and_not_the_model(tmp_path: Any) -> None:
    told = _add_source_whose_error_quotes_a_cell(tmp_path, send_values=True)
    assert "CELLCANARY" in _summarise_result_for_llm(told)

    for kept in (
        _add_source_whose_error_quotes_a_cell(tmp_path, send_values=False),
        _add_source_whose_error_quotes_a_cell(tmp_path, send_values=True, kept=("ssn",)),
    ):
        assert kept.status == "staged", kept.refusal_detail
        reply = _summarise_result_for_llm(kept)
        assert "could not be read" in reply and "CELLCANARY" not in reply
        assert "CELLCANARY" in json.dumps(kept.staged_node_payload["diff_warnings"])


@pytest.mark.parametrize(
    ("node_type", "settings"),
    [
        (
            "multi_field_formula",
            {
                "multi_field_formula_input": {
                    "formula": "[_CurrentField_] * 777123.5",
                    "selection_mode": "list",
                    "selected_columns": ["n"],
                }
            },
        ),
        ("formula", {"functions": [{"field": {"name": "o"}, "function": "[n] * 777123.5"}]}),
    ],
)
def test_a_formula_refused_after_a_mark_went_back_quotes_no_hidden_value_to_the_model(
    node_type: str, settings: dict[str, Any]
) -> None:
    flow = FlowGraph(flow_settings=_settings(_MARK_FLOW_ID), name="hidden")
    flow.add_manual_input(
        input_schema.NodeManualInput(
            flow_id=_MARK_FLOW_ID,
            node_id=1,
            raw_data_format=input_schema.RawData(
                columns=[
                    input_schema.MinimalFieldInfo(name="n", data_type="Int64"),
                    input_schema.MinimalFieldInfo(name="t", data_type="String"),
                ],
                data=[[1], ["a"]],
            ),
        )
    )
    flow.add_manual_input(
        input_schema.NodeManualInput(
            flow_id=_MARK_FLOW_ID,
            node_id=7,
            raw_data_format=input_schema.RawData(
                columns=[input_schema.MinimalFieldInfo(name="n", data_type="String")], data=[["a"]]
            ),
        )
    )
    for source in (1, 7):
        flow.get_node(source).get_predicted_schema()

    def call(tool: str, args: dict[str, Any]) -> Any:
        return execute_tool_call(
            flow_id=_MARK_FLOW_ID,
            tool_name=f"flowfile.graph.{tool}",
            tool_args=args,
            insertion_context=InsertionContext(upstream_node_ids=[1]),
            session_id="hidden",
            user_id=1,
            mode="apply" if tool.startswith("add_") else "stage",
            flow=flow,
        )

    added = call(f"add_{node_type}", {"flow_id": _MARK_FLOW_ID, "node_id": 2, **settings})
    assert added.status == "applied", added.refusal_detail
    shown = data_rule.settings_without_values(flow.get_node(2).setting_input)
    assert "777123.5" not in json.dumps(shown)
    if node_type == "formula":
        shown["depending_on_id"] = 7
    else:
        shown["multi_field_formula_input"]["selected_columns"] = ["n", "t"]

    refused = call("update_node_settings", {"node_id": 2, "settings": shown})
    assert refused.status == "rejected" and refused.refusal_reason == "formula_validation"
    assert "777123.5" in refused.refusal_detail
    assert "777123.5" not in _summarise_result_for_llm(refused)
