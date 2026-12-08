"""Explain and fix: a flow whose filter names a column that is not there runs and fails; the failure is explained and
kept as a task, and the staged agent started from it ends with a change on that node that names the right column."""

import json

import pytest
from fastapi.testclient import TestClient

from flowfile_core import flow_file_handler, main
from flowfile_core.ai import agent_routes, sessions
from flowfile_core.ai import diff as diff_module
from flowfile_core.ai.providers.base import ChatResponse, ToolCall, Usage
from flowfile_core.ai.tools.meta_ops import CLASSIFY_INTENT_TOOL_NAME
from flowfile_core.assistant import build_routes
from flowfile_core.auth.jwt import get_current_active_user
from flowfile_core.auth.models import User as AuthUser
from flowfile_core.configs.settings import FEATURE_FLAG_AI
from flowfile_core.flowfile.flow_graph import FlowGraph, add_connection
from flowfile_core.schemas import input_schema, schemas, transform_schema

_FLOW_ID = 9931


class _Scripted:
    """Answers each chat call with the next scripted reply and keeps the messages each call was sent."""

    name = "openai"
    model = "scripted"
    supports_tools = True
    supports_streaming = True

    def __init__(self, replies: list[tuple[str | None, list[ToolCall]]]) -> None:
        self.replies = list(replies)
        self.calls: list[list] = []

    async def chat(self, *args, **kwargs) -> ChatResponse:
        self.calls.append(list(kwargs.get("messages", args[0] if args else [])))
        content, tool_calls = self.replies.pop(0) if self.replies else (None, [])
        finish = "tool_calls" if tool_calls else "stop"
        return ChatResponse(
            model=self.model, content=content, tool_calls=tool_calls, finish_reason=finish, usage=Usage()
        )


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
        sessions.clear_for_tests()
        diff_module.clear_for_tests()


@pytest.fixture
def failed_flow(tmp_path):
    settings = schemas.FlowSettings(
        flow_id=_FLOW_ID, execution_mode="Development", execution_location="local", path=str(tmp_path / "fix.yaml")
    )
    flow = FlowGraph(flow_settings=settings, name="fix_run_test")
    columns = [
        input_schema.MinimalFieldInfo(name="region", data_type="String"),
        input_schema.MinimalFieldInfo(name="amount", data_type="Double"),
    ]
    flow.add_manual_input(
        input_schema.NodeManualInput(
            flow_id=_FLOW_ID,
            node_id=1,
            raw_data_format=input_schema.RawData(columns=columns, data=[["EU", "US"], [10.0, 20.0]]),
        )
    )
    flow.add_filter(
        input_schema.NodeFilter(
            flow_id=_FLOW_ID,
            node_id=2,
            depending_on_id=1,
            filter_input=transform_schema.FilterInput(filter_type="advanced", advanced_filter="[regin]=='EU'"),
        )
    )
    add_connection(flow, input_schema.NodeConnection.create_from_simple_input(1, 2))
    flow.run_graph()
    flow_file_handler._flows[_FLOW_ID] = flow
    flow_file_handler._register_user_session(1, _FLOW_ID)
    try:
        yield flow
    finally:
        flow_file_handler._flows.pop(_FLOW_ID, None)


def test_a_failed_run_on_a_wrong_column_gets_a_staged_change_that_names_the_right_one(client, failed_flow, monkeypatch):
    [failed] = [r for r in failed_flow.latest_run_info.node_step_result if r.success is False]
    assert failed.node_id == 2 and "regin" in failed.error
    explainer = _Scripted([("The filter reads `regin`, but the column is called `region`.", [])])
    monkeypatch.setattr(build_routes, "get_configured_provider", lambda *_a, **_k: explainer)

    explained = client.post("/ai/assistant/fix_run", json={"flow_id": _FLOW_ID, "provider": "openai"})

    assert explained.status_code == 200, explained.text
    task, agent = explained.json()["task"], explained.json()["agent"]
    assert (task["kind"], task["outcome"], task["status"]) == ("fix_run", "explanation", "done")
    assert "`region`" in task["model_said"]["text"]
    assert agent["selected_node_ids"] == [2] and agent["surface"] == "agent_staged"

    fixed = failed_flow.get_node(2).setting_input.model_dump(mode="json")
    fixed["filter_input"]["advanced_filter"] = "[region]=='EU'"
    classify = ToolCall(id="c", name=CLASSIFY_INTENT_TOOL_NAME, arguments={"op_kind": "modify", "rationale": "x"})
    update = ToolCall(id="u", name="flowfile.graph.update_node_settings", arguments={"node_id": 2, "settings": fixed})
    planner = _Scripted([(None, [classify]), (None, [update])])
    monkeypatch.setattr(agent_routes, "get_configured_provider", lambda *_a, **_k: planner)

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
