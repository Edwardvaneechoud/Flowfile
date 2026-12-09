"""On a shared server the chat describes only what is on the page that the person may read: another person's table,
schema, flow, schedule, model and dashboard are left out and counted, and a table shared with them is described."""

import json

from flowfile_core.ai import chat_routes
from flowfile_core.database import models as db_models


class _Provider:
    name = "fake"
    model = "fake-model"
    supports_tools = True
    supports_streaming = True


def test_the_chat_leaves_out_what_is_on_the_page_that_the_person_may_not_read(
    users, client_for, resource_factory, group_factory, grant_factory, ai_enabled, monkeypatch
):
    monkeypatch.setattr(chat_routes, "resolve", lambda *args, **kwargs: _Provider())
    alice = users["alice"].id
    catalog = resource_factory(db_models.CatalogNamespace, name="PageChatCat", parent_id=None, level=0, owner_id=alice)
    schema = resource_factory(
        db_models.CatalogNamespace, name="page_chat_schema", parent_id=catalog, level=1, owner_id=alice
    )
    flow = resource_factory(
        db_models.FlowRegistration,
        name="page_chat_flow",
        flow_path="/tmp/page_chat_flow.flowfile",
        namespace_id=schema,
        owner_id=alice,
    )
    table = resource_factory(db_models.CatalogTable, name="page_chat_table", namespace_id=schema, owner_id=alice)
    schedule = resource_factory(
        db_models.FlowSchedule,
        name="page_chat_nightly",
        registration_id=flow,
        owner_id=alice,
        schedule_type="interval",
        interval_seconds=3600,
    )
    model = resource_factory(
        db_models.GlobalArtifact,
        name="page_chat_model",
        namespace_id=schema,
        status="active",
        owner_id=alice,
        source_registration_id=flow,
        serialization_format="joblib",
    )
    dashboard = resource_factory(
        db_models.CatalogDashboard,
        name="page_chat_dashboard",
        layout_json=json.dumps({"tiles": []}),
        namespace_id=schema,
        created_by=alice,
    )
    refs = [
        {"kind": "table", "id": table},
        {"kind": "namespace", "id": schema},
        {"kind": "flow", "id": flow},
        {"kind": "schedule", "id": schedule},
        {"kind": "artifact", "id": model},
        {"kind": "dashboard", "id": dashboard},
    ]
    bob = client_for("bob")

    def sent_to_model() -> str:
        body = {"messages": [{"role": "user", "content": "What is this?"}], "page": {"name": "catalog", "refs": refs}}
        response = bob.post("/ai/chat/preview", json=body)
        assert response.status_code == 200, response.text
        return "\n".join(m["content"] for m in response.json()["messages"])

    text = sent_to_model()

    for name in ("page_chat_table", "page_chat_schema", "page_chat_flow", "page_chat_nightly", "page_chat_model"):
        assert name not in text
    assert "page_chat_dashboard" not in text and "PageChatCat" not in text
    assert "6 more items on the page left out: not found, or not yours to read." in text

    team = group_factory("page-chat-team", users["admin"].id, {alice: "owner", users["bob"].id: "member"})
    grant_factory("catalog_table", table, team, granted_by=alice)
    text = sent_to_model()

    assert "page_chat_table" in text and "5 more items on the page left out" in text
    assert "page_chat_flow" not in text and "page_chat_dashboard" not in text
