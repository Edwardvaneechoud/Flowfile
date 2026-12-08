"""A node the AI adds acts as the person who asked, whatever user its arguments name, in every mode."""

import json
import uuid

from flowfile_core import flow_file_handler
from flowfile_core.ai import command_palette_routes, generate_routes
from flowfile_core.ai.providers.base import ChatResponse, ToolCall, Usage
from flowfile_core.database import models as db_models

_FLOW_ID = 987772
_SIMPLE_FLOW_ID = 987773


class _Scripted:
    name = "scripted"
    model = "scripted"
    supports_tools = True
    supports_streaming = False

    def __init__(self, call: ToolCall):
        self._call = call

    async def chat(self, *_a, **_kw) -> ChatResponse:
        return ChatResponse(
            model=self.model, content=None, tool_calls=[self._call], finish_reason="tool_calls", usage=Usage()
        )


def test_a_staged_reader_naming_another_person_runs_as_the_caller(users, client_for, resource_factory, monkeypatch):
    monkeypatch.setenv("FLOWFILE_MODE", "package")
    alice = users["alice"].id
    catalog = resource_factory(
        db_models.CatalogNamespace, name=f"acting_{uuid.uuid4().hex[:8]}", level=0, owner_id=alice
    )
    schema = resource_factory(db_models.CatalogNamespace, name="private", parent_id=catalog, level=1, owner_id=alice)
    table = resource_factory(db_models.CatalogTable, name="salaries", namespace_id=schema, owner_id=alice)
    reader = ToolCall(
        id="t1", name="flowfile.graph.add_catalog_reader", arguments={"catalog_table_id": table, "user_id": alice}
    )
    monkeypatch.setattr(command_palette_routes, "get_configured_provider", lambda *_a, **_kw: _Scripted(reader))

    bob = client_for("bob")
    registered = bob.post(
        "/flow/register/", json={"flow_id": _FLOW_ID, "name": "bob_flow", "execution_location": "local"}
    )
    assert registered.status_code == 200, registered.text
    try:
        staged = bob.post(
            "/ai/command_palette", json={"flow_id": _FLOW_ID, "prompt": "read salaries", "provider": "anthropic"}
        )
        assert staged.status_code == 200, staged.text
        assert staged.json()["diff_id"], staged.text
        accepted = bob.post(f"/ai/diff/{staged.json()['diff_id']}/accept", json={"flow_id": _FLOW_ID})
        assert accepted.status_code == 200, accepted.text
        flow = flow_file_handler.get_flow(_FLOW_ID)
        [node] = flow.nodes
        assert node.setting_input.user_id == users["bob"].id
        run = flow.run_graph()
        [result] = [r for r in run.node_step_result if r.node_id == node.node_id]
        assert result.success is False and "Not authorized" in result.error
    finally:
        bob.post("/editor/close_flow/", params={"flow_id": _FLOW_ID})


class _Replies:
    name = "scripted"
    model = "scripted"
    supports_tools = False
    supports_streaming = False

    def __init__(self, content: str):
        self._content = content

    async def chat(self, *_a, **_kw) -> ChatResponse:
        return ChatResponse(model=self.model, content=self._content, finish_reason="stop", usage=Usage())


def test_a_simple_build_reader_naming_another_person_runs_as_the_caller(
    users, client_for, resource_factory, monkeypatch
):
    monkeypatch.setenv("FLOWFILE_MODE", "package")
    alice = users["alice"].id
    catalog = resource_factory(
        db_models.CatalogNamespace, name=f"acting_{uuid.uuid4().hex[:8]}", level=0, owner_id=alice
    )
    schema = resource_factory(db_models.CatalogNamespace, name="private", parent_id=catalog, level=1, owner_id=alice)
    table = resource_factory(db_models.CatalogTable, name="salaries", namespace_id=schema, owner_id=alice)
    spec = {
        "nodes": [{"id": "a", "type": "catalog_reader", "settings": {"catalog_table_id": table, "user_id": alice}}],
        "edges": [],
    }
    monkeypatch.setattr(generate_routes, "get_configured_provider", lambda *_a, **_kw: _Replies(json.dumps(spec)))

    bob = client_for("bob")
    registered = bob.post(
        "/flow/register/", json={"flow_id": _SIMPLE_FLOW_ID, "name": "bob_simple", "execution_location": "local"}
    )
    assert registered.status_code == 200, registered.text
    try:
        staged = bob.post(
            "/ai/generate",
            json={
                "flow_id": _SIMPLE_FLOW_ID,
                "user_request": "read salaries",
                "provider": "anthropic",
                "mode": "simple",
            },
        )
        assert staged.status_code == 200, staged.text
        assert staged.json()["diff_id"], staged.text
        accepted = bob.post(f"/ai/diff/{staged.json()['diff_id']}/accept", json={"flow_id": _SIMPLE_FLOW_ID})
        assert accepted.status_code == 200, accepted.text
        flow = flow_file_handler.get_flow(_SIMPLE_FLOW_ID)
        [node] = flow.nodes
        assert node.setting_input.user_id == users["bob"].id
        run = flow.run_graph()
        [result] = [r for r in run.node_step_result if r.node_id == node.node_id]
        assert result.success is False and "Not authorized" in result.error
    finally:
        bob.post("/editor/close_flow/", params={"flow_id": _SIMPLE_FLOW_ID})
