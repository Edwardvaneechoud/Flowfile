"""The staged agent with a strong model writes the whole flow in one call, and the notebook stages the difference."""

from __future__ import annotations

import json
import re
from collections.abc import Callable, Iterator
from typing import Any

import pytest
from fastapi.testclient import TestClient

from flowfile_core import flow_file_handler, main
from flowfile_core.ai import agent_routes, diff, record, sessions
from flowfile_core.ai.agents import one_call
from flowfile_core.ai.providers.base import ChatResponse, Usage
from flowfile_core.auth.jwt import get_current_active_user
from flowfile_core.auth.models import User as PydanticUser
from flowfile_core.flowfile.flow_graph import FlowGraph, add_connection
from flowfile_core.notebook.runner import install_notebook_runner
from flowfile_core.schemas import input_schema, schemas, transform_schema

_FLOW_ID = 9821
_USER = PydanticUser(id=1, username="local_user")
_STRONG = "openai/gpt-6-luna"
_BLOCK = re.compile(r"## Current flow\n```python\n(.*?)\n```", re.DOTALL)


class _Scripted:
    """An OpenAI provider whose replies come from ``reply(messages)``; it keeps every call's messages and options."""

    name = "openai"
    supports_tools = True
    supports_streaming = False

    def __init__(self, model: str, reply: Callable[[list[Any]], str]) -> None:
        self.model = model
        self.reply = reply
        self.calls: list[tuple[list[Any], dict[str, Any]]] = []

    async def chat(self, messages, **kwargs) -> ChatResponse:  # type: ignore[no-untyped-def]
        self.calls.append((list(messages), kwargs))
        return ChatResponse(
            model=self.model,
            content=self.reply(messages),
            finish_reason="stop",
            usage=Usage(prompt_tokens=10, completion_tokens=5, total_tokens=15),
        )


def _editing(edit: Callable[[str], str]) -> Callable[[list[Any]], str]:
    """A reply that sends back the canvas block it was shown, changed by ``edit``."""

    def reply(messages: list[Any]) -> str:
        block = _BLOCK.search(messages[-1].content)
        return f"```python\n# Changed as asked.\n{edit(block.group(1) if block else '')}\n```"

    return reply


def _settings() -> schemas.FlowSettings:
    return schemas.FlowSettings(
        flow_id=_FLOW_ID, execution_mode="Performance", execution_location="local", path="/tmp/test_agent_one_call"
    )


def _plain_canvas() -> FlowGraph:
    """A manual input, a filter and a sort: one chained statement in the notebook."""
    graph = FlowGraph(flow_settings=_settings(), name="one_call")
    graph.add_manual_input(
        input_schema.NodeManualInput(
            flow_id=_FLOW_ID,
            node_id=1,
            raw_data_format=input_schema.RawData(
                columns=[
                    input_schema.MinimalFieldInfo(name="region", data_type="String"),
                    input_schema.MinimalFieldInfo(name="amount", data_type="Int64"),
                ],
                data=[["EU", "US", "EU"], [1, 2, 9]],
            ),
        )
    )
    graph.add_filter(
        input_schema.NodeFilter(
            flow_id=_FLOW_ID,
            node_id=2,
            depending_on_id=1,
            filter_input=transform_schema.FilterInput(mode="advanced", advanced_filter="[amount] > 1"),
        )
    )
    add_connection(graph, input_schema.NodeConnection.create_from_simple_input(1, 2))
    graph.add_sort(
        input_schema.NodeSort(
            flow_id=_FLOW_ID,
            node_id=3,
            depending_on_id=2,
            sort_input=[transform_schema.SortByInput(column="amount", how="desc")],
        )
    )
    add_connection(graph, input_schema.NodeConnection.create_from_simple_input(2, 3))
    return graph


@pytest.fixture
def opened() -> Iterator[Callable[[FlowGraph], FlowGraph]]:
    install_notebook_runner()
    sessions.clear_for_tests()
    diff.clear_for_tests()

    def open_flow(graph: FlowGraph) -> FlowGraph:
        flow_file_handler._flows[_FLOW_ID] = graph
        flow_file_handler._register_user_session(_USER.id, _FLOW_ID)
        return graph

    try:
        yield open_flow
    finally:
        flow_file_handler._flows.pop(_FLOW_ID, None)
        flow_file_handler._unregister_user_session(_USER.id, _FLOW_ID)
        sessions.clear_for_tests()
        diff.clear_for_tests()


@pytest.fixture
def client() -> Iterator[TestClient]:
    main.app.dependency_overrides[get_current_active_user] = lambda: _USER
    try:
        yield TestClient(main.app)
    finally:
        main.app.dependency_overrides.pop(get_current_active_user, None)


def _start(client: TestClient, monkeypatch, provider: _Scripted, **body: Any) -> list[tuple[str, dict[str, Any]]]:
    monkeypatch.setattr(agent_routes, "resolve", lambda *_a, **_kw: provider)
    response = client.post(
        "/ai/agent/start",
        json={"flow_id": _FLOW_ID, "prompt": "change the flow", "surface": "agent_staged", "provider": "openai", **body},
    )
    assert response.status_code == 200, response.text
    events = []
    for block in response.text.split("\n\n"):
        lines = block.splitlines()
        names = [line[len("event: ") :] for line in lines if line.startswith("event: ")]
        data = "".join(line[len("data: ") :] for line in lines if line.startswith("data: "))
        if names and data:
            events.append((names[0], json.loads(data)))
    return events


def _closing(events: list[tuple[str, dict[str, Any]]]) -> dict[str, Any]:
    [payload] = [payload for name, payload in events if name in ("complete", "awaiting_user_input")]
    return payload


def _staged(events: list[tuple[str, dict[str, Any]]]) -> dict[str, Any]:
    complete = _closing(events)
    assert complete["path"] == "one_call" and complete["diff_id"], complete
    return complete["diff_payload"]


def _uses_one_call(provider: _Scripted) -> bool:
    return any(messages[0].content == one_call.system_prompt() for messages, _ in provider.calls)


def test_an_edited_line_changes_that_node_and_the_canvas_only_on_accept(client, opened, monkeypatch):
    flow = opened(_plain_canvas())
    provider = _Scripted(_STRONG, _editing(lambda b: b.replace('ff.col("amount") > 1', 'ff.col("amount") > 5')))

    staged = _staged(_start(client, monkeypatch, provider, send_values=True))

    assert [m["node_id"] for m in staged["modifications"]] == [2]
    assert not (staged["additions"] or staged["deletions"] or staged["connections_added"])
    assert flow.get_node(2).setting_input.filter_input.advanced_filter == "[amount] > 1"
    accepted = client.post(f"/ai/diff/{staged['diff_id']}/accept", json={"flow_id": _FLOW_ID})
    assert accepted.status_code == 200, accepted.text
    assert "5" in flow.get_node(2).setting_input.filter_input.advanced_filter
    assert sorted(n.node_id for n in flow.nodes) == [1, 2, 3]


def test_a_removed_line_stages_the_removal_of_its_node(client, opened, monkeypatch):
    opened(_plain_canvas())
    provider = _Scripted(_STRONG, _editing(lambda b: b.replace('    .sort(["amount"], descending=[True])\n', "")))

    staged = _staged(_start(client, monkeypatch, provider, send_values=True))

    assert [d["delete_node_id"] for d in staged["deletions"]] == [3]
    assert not (staged["additions"] or staged["modifications"])
    assert staged["rationale"] == "Removes 1 step. Changed as asked."


def test_an_added_line_stages_a_step_wired_to_the_live_node(client, opened, monkeypatch):
    opened(_plain_canvas())
    provider = _Scripted(_STRONG, _editing(lambda b: f"{b}\ntop = ordered_3.head(1)"))

    staged = _staged(_start(client, monkeypatch, provider, send_values=True))

    [addition] = staged["additions"]
    assert addition["insertion_context"]["upstream_node_ids"] == [3]
    assert not (staged["modifications"] or staged["deletions"] or staged["connections_added"])


def test_two_statements_on_one_line_stage_one_step_each(client, opened, monkeypatch):
    opened(_plain_canvas())
    provider = _Scripted(_STRONG, _editing(lambda b: f"{b}\ntop = ordered_3.head(2); first = top.head(1)"))

    staged = _staged(_start(client, monkeypatch, provider, send_values=True))

    assert len(staged["additions"]) == 2, staged["additions"]
    assert staged["additions"][0]["insertion_context"]["upstream_node_ids"] == [3]
    assert not (staged["modifications"] or staged["deletions"])


def test_a_canvas_with_a_catalog_reader_takes_the_stages_and_says_why(client, opened, monkeypatch):
    graph = FlowGraph(flow_settings=_settings(), name="reader")
    graph.add_catalog_reader(input_schema.NodeCatalogReader(flow_id=_FLOW_ID, node_id=1, sql_query="SELECT 1 AS x"))
    opened(graph)
    provider = _Scripted(_STRONG, lambda _messages: "Nothing to add.")

    events = _start(client, monkeypatch, provider, send_values=True, skip_plan=True)

    assert provider.calls and not _uses_one_call(provider)
    assert any(name == "info" and "Read from Catalog" in payload["message"] for name, payload in events)
    assert _closing(events)["fallback_reason"] == (
        "This flow has a Read from Catalog step, which a one-step change cannot edit, "
        "so the change was made step by step."
    )


def test_a_small_model_takes_the_stages(client, opened, monkeypatch):
    opened(_plain_canvas())
    provider = _Scripted("openai/gpt-4o-mini", lambda _messages: "Nothing to add.")

    events = _start(client, monkeypatch, provider, send_values=True, skip_plan=True)

    assert provider.calls[0][1].get("tools")
    assert not any(name == "started" and payload.get("path") == "one_call" for name, payload in events)
    assert "fallback_reason" not in _closing(events)


def test_the_started_and_complete_events_carry_the_path_and_the_record(client, opened, monkeypatch):
    opened(FlowGraph(flow_settings=_settings(), name="empty"))
    script = 'import flowfile as ff\norders = ff.read_csv("orders.csv")\npaid = orders.filter(ff.col("status") == "paid")'
    provider = _Scripted(_STRONG, lambda _messages: f"```python\n# Reads orders.csv and keeps paid orders.\n{script}\n```")
    asked_after_chat = (
        "The user previously had this chat conversation in the AI drawer:\n\n"
        "User: what is in orders?\n\nAssistant: It holds CHATCANARY-5.\n\n---\n\n"
        "User's latest message: keep the paid orders\n\nUse the conversation above as the context for what to build."
    )

    events = _start(client, monkeypatch, provider, prompt=asked_after_chat)

    names = [name for name, _ in events]
    started = next(payload for name, payload in events if name == "started")
    assert started["path"] == "one_call" and names.index("started") < names.index("complete")
    complete = _closing(events)
    assert complete["path"] == "one_call" and complete["record_id"]
    kept = record.read(_USER.id, complete["record_id"])
    assert kept["kind"] == "agent" and kept["sent"]["calls"] == [one_call.SURFACE]
    assert kept["request"]["prompt"] == "keep the paid orders"


def test_a_rejection_with_no_reason_ends_a_one_call_run_without_asking_the_model(client, opened, monkeypatch):
    opened(_plain_canvas())
    provider = _Scripted(_STRONG, _editing(lambda b: b.replace('ff.col("amount") > 1', 'ff.col("amount") > 5')))
    first = _closing(_start(client, monkeypatch, provider, send_values=True))
    asked = len(provider.calls)

    ended = _closing(_follow_up(client, first["session_id"], action="rejected_diff", rejected_diff_id=first["diff_id"]))

    assert len(provider.calls) == asked
    assert ended["diff_id"] is None and ended["diff_payload"] is None and "no reason" in ended["rationale"]


def test_with_values_off_a_strong_model_sends_no_script_and_takes_the_stages(client, opened, monkeypatch):
    opened(_plain_canvas())
    provider = _Scripted(_STRONG, lambda _messages: "Nothing to add.")

    events = _start(client, monkeypatch, provider, skip_plan=True)

    assert provider.calls
    assert not any("## Current flow" in str(m.content) for messages, _ in provider.calls for m in messages)
    assert _closing(events)["fallback_reason"] == one_call.VALUES_OFF


def test_with_values_off_the_repair_round_quotes_no_line_of_a_file(client, opened, monkeypatch, tmp_path):
    opened(FlowGraph(flow_settings=_settings(), name="empty"))
    data = tmp_path / "sec.csv"
    data.write_text("HEADERCANARY-17,x\n1,2\n")
    script = (
        f"import flowfile as ff\nsec = ff.read_csv({str(data)!r})\n"
        'totals = sec.group_by(["customer"]).agg(ff.col("amount").sum().alias("t"))'
    )
    replies = [f"```python\n# Totals per customer.\n{script}\n```"] * 2

    provider = _Scripted(_STRONG, lambda _messages: replies.pop(0) if replies else "Nothing to add.")
    _start(client, monkeypatch, provider, skip_plan=True)

    repair = provider.calls[1][0][-1].content
    assert repair.startswith("Your script failed")
    assert "HEADERCANARY" not in repair and "left out" in repair


def _follow_up(client: TestClient, session_id: str, **body: Any) -> list[tuple[str, dict[str, Any]]]:
    response = client.post(f"/ai/agent/{session_id}/followup", json=body)
    assert response.status_code == 200, response.text
    events = []
    for block in response.text.split("\n\n"):
        lines = block.splitlines()
        names = [line[len("event: ") :] for line in lines if line.startswith("event: ")]
        data = "".join(line[len("data: ") :] for line in lines if line.startswith("data: "))
        if names and data:
            events.append((names[0], json.loads(data)))
    return events


def test_a_follow_up_of_a_one_call_run_stays_on_the_one_call_path(client, opened, monkeypatch):
    opened(_plain_canvas())
    provider = _Scripted(_STRONG, _editing(lambda b: b.replace('ff.col("amount") > 1', 'ff.col("amount") > 5')))
    first = _closing(_start(client, monkeypatch, provider, send_values=True))

    rejected = _follow_up(
        client,
        first["session_id"],
        action="rejected_diff",
        message="keep amounts above 3",
        rejected_diff_id=first["diff_id"],
        send_values=True,
    )
    asked = provider.calls[-1][0][-1].content
    assert "change the flow" in asked
    assert "The person rejected the last proposed change. Their reason: keep amounts above 3." in asked
    assert _closing(rejected)["path"] == "one_call" and _closing(rejected)["diff_id"]

    typed = _follow_up(
        client, first["session_id"], action="user_message", message="sort the other way", send_values=True
    )
    asked = provider.calls[-1][0][-1].content
    assert asked.endswith("## Request\nsort the other way")
    assert _closing(typed)["path"] == "one_call"
    assert len(provider.calls) == 3
    assert all(messages[0].content == one_call.system_prompt() for messages, _ in provider.calls)
