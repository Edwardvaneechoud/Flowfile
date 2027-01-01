"""The agent and Simple build each write one AI record, which holds the staged change they made; an agent run's also
keeps the person's own words, the flow's name and the steps it added by name, and no setting or column."""

from __future__ import annotations

import json
import re
from collections.abc import Iterator
from typing import Any

import pytest
from fastapi.testclient import TestClient

from flowfile_core import flow_file_handler, main
from flowfile_core.ai import agent_routes, diff, generate_routes, record, sessions
from flowfile_core.ai.providers.base import ChatResponse, ToolCall, Usage
from flowfile_core.auth.jwt import get_current_active_user
from flowfile_core.auth.models import User as PydanticUser
from flowfile_core.flowfile.flow_graph import FlowGraph
from flowfile_core.schemas import input_schema, schemas

_FLOW_ID = 9811
_USER = PydanticUser(id=1, username="local_user")


class _Scripted:
    """Answers each ``chat`` with the next scripted reply, ten prompt and five completion tokens each."""

    name = "scripted"
    model = "scripted-model"
    supports_tools = True
    supports_streaming = False

    def __init__(self, *replies: tuple[str | None, list[ToolCall]]) -> None:
        self.replies = list(replies)

    async def chat(self, *_a: Any, **_kw: Any) -> ChatResponse:
        content, tool_calls = self.replies.pop(0) if self.replies else ("done", [])
        return ChatResponse(
            model=self.model,
            content=content,
            tool_calls=tool_calls,
            finish_reason="tool_calls" if tool_calls else "stop",
            usage=Usage(prompt_tokens=10, completion_tokens=5, total_tokens=15),
        )


@pytest.fixture
def flow() -> Iterator[FlowGraph]:
    graph = FlowGraph(
        flow_settings=schemas.FlowSettings(
            flow_id=_FLOW_ID, execution_mode="Performance", execution_location="local", path="/tmp/test_place_records"
        ),
        name="place_records",
    )
    graph.add_manual_input(
        input_schema.NodeManualInput(
            flow_id=_FLOW_ID,
            node_id=1,
            raw_data_format=input_schema.RawData(
                columns=[input_schema.MinimalFieldInfo(name="region", data_type="String")], data=[["EU", "US"]]
            ),
        )
    )
    graph.get_node(1).get_predicted_schema()
    flow_file_handler._flows[_FLOW_ID] = graph
    flow_file_handler._register_user_session(_USER.id, _FLOW_ID)
    sessions.clear_for_tests()
    diff.clear_for_tests()
    try:
        yield graph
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


def _event(text: str, name: str) -> dict[str, Any]:
    [payload] = [
        json.loads("".join(line[len("data: ") :] for line in block.splitlines() if line.startswith("data: ")))
        for block in text.split("\n\n")
        if f"event: {name}" in block.splitlines()
    ]
    return payload


def test_an_agent_run_writes_one_record_with_its_usage_and_change_and_accepting_marks_it(client, flow, monkeypatch):
    add = ToolCall(
        id="t1",
        name="flowfile.graph.add_filter",
        arguments={"filter_input": {"filter_type": "advanced", "advanced_filter": "[region]=='EU'"}},
    )
    monkeypatch.setattr(agent_routes, "resolve", lambda *_a, **_kw: _Scripted((None, [add])))

    started = client.post(
        "/ai/agent/start",
        json={"flow_id": _FLOW_ID, "prompt": "keep EU", "surface": "agent_complex", "provider": "openai"},
    )

    assert started.status_code == 200, started.text
    complete = _event(started.text, "complete")
    kept = record.read(_USER.id, complete["record_id"])
    assert (kept["kind"], kept["status"], kept["outcome"]) == ("agent", "done", "proposed")
    assert kept["diff_id"] == complete["diff_id"]
    assert kept["usage"] == {"calls": 2, "prompt_tokens": 20, "completion_tokens": 10, "total_tokens": 30, "cached_tokens": 0}
    assert kept["request"]["prompt"] == "keep EU" and kept["provider"] == "scripted"

    accepted = client.post(f"/ai/diff/{complete['diff_id']}/accept", json={"flow_id": _FLOW_ID})

    assert accepted.status_code == 200, accepted.text
    assert record.read(_USER.id, complete["record_id"])["change"]["action"] == "accepted"


def test_an_agent_runs_closing_event_carries_what_it_was_given_as_its_record_keeps_it(client, flow, monkeypatch):
    add = ToolCall(
        id="t1",
        name="flowfile.graph.add_filter",
        arguments={"filter_input": {"filter_type": "advanced", "advanced_filter": "[region]=='EU'"}},
    )
    monkeypatch.setattr(agent_routes, "resolve", lambda *_a, **_kw: _Scripted((None, [add])))
    prompt = "User: what is in here?\n\nAssistant: Regions.\n\n---\n\nUser's latest message: keep EU"

    started = client.post(
        "/ai/agent/start",
        json={
            "flow_id": _FLOW_ID,
            "prompt": prompt,
            "surface": "agent_complex",
            "provider": "openai",
            "selected_node_ids": [1],
        },
    )

    assert started.status_code == 200, started.text
    complete = _event(started.text, "complete")
    sent = complete["sent"]
    assert sent == record.read(_USER.id, complete["record_id"])["sent"]
    # the open flow, the node it was started on by the name its chip shows, and the two earlier chat turns
    assert [(s["name"], s["kind"], s.get("open", False)) for s in sent["sources"]] == [
        (f"Flow {_FLOW_ID}", "flow", True),
        ("Manual input", "node", False),
    ]
    assert sent["turns"] == 2 and sent["level"] == "structure"


def test_an_agent_runs_record_keeps_the_persons_words_the_flows_name_and_the_added_steps_by_name(
    client, flow, monkeypatch
):
    add = ToolCall(
        id="t1",
        name="flowfile.graph.add_filter",
        arguments={"filter_input": {"filter_type": "advanced", "advanced_filter": "[region]=='EU'"}},
    )
    monkeypatch.setattr(agent_routes, "resolve", lambda *_a, **_kw: _Scripted((None, [add])))
    flow.flow_settings.name = "Sales clean-up"
    asked = "keep the European rows"

    started = client.post(
        "/ai/agent/start",
        json={
            "flow_id": _FLOW_ID,
            "prompt": f"{asked}\n\nThe user asked a question about the data. Add the steps to this flow.",
            "asked": asked,
            "surface": "agent_complex",
            "provider": "openai",
        },
    )

    assert started.status_code == 200, started.text
    record_id = _event(started.text, "complete")["record_id"]
    [line] = [line for line in client.get("/ai/records").json()["records"] if line["id"] == record_id]
    assert (line["question"], line["flow_name"], line["op_count"]) == (asked, "Sales clean-up", 1)
    assert line["steps"] == {"added": ["Filter data"], "changed": 0, "removed": 0}
    assert not {"region", "EU", "advanced"} & set(re.findall(r"\w+", json.dumps(line)))


def test_a_simple_build_writes_its_record_with_the_change(client, flow, monkeypatch):
    spec = {
        "nodes": [
            {
                "id": "a",
                "type": "manual_input",
                "settings": {"raw_data_format": {"columns": [{"name": "x", "data_type": "Int64"}], "data": [[1]]}},
            }
        ],
        "edges": [],
    }
    monkeypatch.setattr(generate_routes, "resolve", lambda *_a, **_kw: _Scripted((json.dumps(spec), [])))

    built = client.post("/ai/generate", json={"flow_id": _FLOW_ID, "user_request": "one row", "mode": "simple"})

    assert built.status_code == 200, built.text
    body = built.json()
    kept = record.read(_USER.id, body["record_id"])
    assert (kept["kind"], kept["outcome"], kept["diff_id"]) == ("simple_build", "proposed", body["diff_id"])
    assert kept["usage"]["calls"] == 1 and kept["sent"]["level"] == "nothing"
    # the reply's pills are drawn from what the response says, which is what the record keeps
    assert body["sent"] == kept["sent"] and body["sent"]["sources"] == []
