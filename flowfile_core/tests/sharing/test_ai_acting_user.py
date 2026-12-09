"""A node the AI adds acts as the person who asked, whatever user its arguments name, in package mode."""

import json
import uuid

import pytest

from flowfile_core import flow_file_handler
from flowfile_core.ai import command_palette_routes, generate_routes
from flowfile_core.ai.providers.base import ToolCall
from flowfile_core.database import models as db_models
from tests.ai.fake_providers import ScriptedProvider


def _command_palette(flow_id: int, table: int, alice: int):
    reader = ToolCall(
        id="t1", name="flowfile.graph.add_catalog_reader", arguments={"catalog_table_id": table, "user_id": alice}
    )
    body = {"flow_id": flow_id, "prompt": "read salaries", "provider": "anthropic"}
    return command_palette_routes, ScriptedProvider(then=(None, [reader])), "/ai/command_palette", body


def _simple_build(flow_id: int, table: int, alice: int):
    spec = {
        "nodes": [{"id": "a", "type": "catalog_reader", "settings": {"catalog_table_id": table, "user_id": alice}}],
        "edges": [],
    }
    body = {"flow_id": flow_id, "user_request": "read salaries", "provider": "anthropic", "mode": "simple"}
    return generate_routes, ScriptedProvider(then=json.dumps(spec)), "/ai/generate", body


@pytest.fixture
def alices_table(users, resource_factory, monkeypatch) -> int:
    """Package mode, and a table in a catalog of alice's own."""
    monkeypatch.setenv("FLOWFILE_MODE", "package")
    alice = users["alice"].id
    catalog = resource_factory(
        db_models.CatalogNamespace, name=f"acting_{uuid.uuid4().hex[:8]}", level=0, owner_id=alice
    )
    schema = resource_factory(db_models.CatalogNamespace, name="private", parent_id=catalog, level=1, owner_id=alice)
    return resource_factory(db_models.CatalogTable, name="salaries", namespace_id=schema, owner_id=alice)


@pytest.mark.parametrize(
    ("flow_id", "flow_name", "staging"),
    [(987772, "bob_flow", _command_palette), (987773, "bob_simple", _simple_build)],
    ids=["command_palette", "simple_build"],
)
def test_a_staged_reader_naming_another_person_runs_as_the_caller(
    flow_id, flow_name, staging, users, client_for, alices_table, monkeypatch
):
    routes, provider, path, body = staging(flow_id, alices_table, users["alice"].id)
    monkeypatch.setattr(routes, "resolve", lambda *_a, **_kw: provider)

    bob = client_for("bob")
    registered = bob.post(
        "/flow/register/", json={"flow_id": flow_id, "name": flow_name, "execution_location": "local"}
    )
    assert registered.status_code == 200, registered.text
    try:
        staged = bob.post(path, json=body)
        assert staged.status_code == 200, staged.text
        assert staged.json()["diff_id"], staged.text
        accepted = bob.post(f"/ai/diff/{staged.json()['diff_id']}/accept", json={"flow_id": flow_id})
        assert accepted.status_code == 200, accepted.text
        flow = flow_file_handler.get_flow(flow_id)
        [node] = flow.nodes
        assert node.setting_input.user_id == users["bob"].id
        run = flow.run_graph()
        [result] = [r for r in run.node_step_result if r.node_id == node.node_id]
        assert result.success is False and "Not authorized" in result.error
    finally:
        bob.post("/editor/close_flow/", params={"flow_id": flow_id})
