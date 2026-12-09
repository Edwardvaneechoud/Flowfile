"""The chat and the one-shot helpers under the data rule, with one record per request.

The route tests drive ``/ai/chat/stream`` for real (the test database, the semantic ledger) with a scripted provider
that keeps every message it was sent; the sample rows test renders the flow context those routes send.
"""

from __future__ import annotations

import json
from collections.abc import AsyncIterator, Iterator
from typing import Any

import pytest
from fastapi.testclient import TestClient

from flowfile_core import flow_file_handler, main
from flowfile_core.ai import call, chat_routes, record
from flowfile_core.ai.context.builder import render_prompt_context
from flowfile_core.ai.providers.base import StreamChunk, Usage
from flowfile_core.auth.jwt import get_current_active_user
from flowfile_core.auth.models import User as PydanticUser
from flowfile_core.database.connection import get_db_context
from flowfile_core.database.models import AssistantTask
from flowfile_core.flowfile.flow_graph import FlowGraph, add_connection
from flowfile_core.schemas import input_schema, schemas, transform_schema
from tests.semantic.world import build_world, drop_world, say

_FLOW_ID = 9931
_READER_FLOW_ID = 9932
_SAMPLE_FLOW_ID = 9933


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
    assert "copied" in kept_back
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
    assert kept["usage"] == {"calls": 1, "prompt_tokens": 11, "completion_tokens": 3, "total_tokens": 14}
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
