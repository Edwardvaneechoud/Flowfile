"""On a shared server the chat describes only what is on the page that the person may read: another person's table,
schema, flow, schedule, model and dashboard are left out and counted, and a table shared with them is described. A name
on the page is masked against the columns of a table kept back whole, also one the person may not read."""

import json

from flowfile_core.ai import chat_routes
from flowfile_core.ai.data_rule import KEPT_PLACEHOLDER
from flowfile_core.database import models as db_models
from flowfile_core.database.connection import get_db_context
from tests.semantic.world import build_world, drop_world, reset_process_state, say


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


def test_a_table_the_chat_was_about_that_the_person_may_not_read_is_left_out(
    users, client_for, resource_factory, group_factory, grant_factory, ai_enabled, monkeypatch
):
    monkeypatch.setattr(chat_routes, "resolve", lambda *args, **kwargs: _Provider())
    alice = users["alice"].id
    catalog = resource_factory(
        db_models.CatalogNamespace, name="FollowChatCat", parent_id=None, level=0, owner_id=alice
    )
    schema = resource_factory(
        db_models.CatalogNamespace, name="follow_chat_schema", parent_id=catalog, level=1, owner_id=alice
    )
    table = resource_factory(db_models.CatalogTable, name="follow_chat_table", namespace_id=schema, owner_id=alice)
    bob = client_for("bob")

    def sent_to_model() -> list[str]:
        body = {
            "messages": [{"role": "user", "content": "How do those align?"}],
            "follow_tables": [table],
            "catalog": False,
        }
        response = bob.post("/ai/chat/preview", json=body)
        assert response.status_code == 200, response.text
        return [m["content"] for m in response.json()["messages"]]

    messages = sent_to_model()

    assert "follow_chat_table" not in "\n".join(messages)
    assert "1 more table left out: not found, or not yours to read." in messages[-2]
    assert "# The tables this chat is about" not in messages[0]

    team = group_factory("follow-chat-team", users["admin"].id, {alice: "owner", users["bob"].id: "member"})
    grant_factory("catalog_table", table, team, granted_by=alice)
    messages = sent_to_model()

    assert "follow_chat_table" in messages[-2] and "# The tables this chat is about" in messages[0]


def test_names_are_masked_against_a_table_kept_back_whole_that_the_person_may_not_read(
    users, client_for, group_factory, grant_factory, ai_enabled, monkeypatch
):
    monkeypatch.setattr(chat_routes, "resolve", lambda *args, **kwargs: _Provider())
    alice = users["alice"].id
    reset_process_state()
    world = build_world(owner_id=alice)
    say(world.dataset("customers"), "confidentiality", "restricted", user_id=alice)
    with get_db_context() as db:
        flow = db_models.FlowRegistration(name="segment lookup", flow_path="/tmp/page_mask.flowfile", owner_id=alice)
        chart = db_models.CatalogVisualization(
            name="Signups by email",
            spec_json="[]",
            source_type="sql",
            sql_query="SELECT email FROM customers",
            created_by=alice,
        )
        hidden = db_models.CatalogVisualization(
            name="Segments", spec_json="[]", catalog_table_id=world.customers_id, created_by=alice
        )
        db.add_all([flow, chart, hidden])
        db.flush()
        db.add(db_models.CatalogTableReadLink(table_id=world.customers_id, registration_id=flow.id))
        tile = {"id": "t1", "type": "viz", "viz_id": chart.id, "x": 0, "y": 0, "w": 6, "h": 4}
        layout = json.dumps({"tiles": [tile]})
        dashboard = db_models.CatalogDashboard(name="Growth", layout_json=layout, created_by=alice)
        audit_tile = {**tile, "viz_id": hidden.id, "tab_id": "tab1"}
        audit_layout = json.dumps({"tiles": [audit_tile], "tabs": [{"id": "tab1", "title": "segment by region"}]})
        audit = db_models.CatalogDashboard(name="segment audit", layout_json=audit_layout, created_by=alice)
        db.add_all([dashboard, audit])
        db.commit()
        flow_id, chart_id, dashboard_id = flow.id, chart.id, dashboard.id
        hidden_id, audit_id = hidden.id, audit.id
    team = group_factory("page-mask-team", users["admin"].id, {users["bob"].id: "member"})
    for kind, resource in (
        ("flow", flow_id),
        ("visualization", chart_id),
        ("dashboard", dashboard_id),
        ("dashboard", audit_id),
    ):
        grant_factory(kind, resource, team, granted_by=alice)
    try:
        refs = [
            {"kind": "flow", "id": flow_id},
            {"kind": "dashboard", "id": dashboard_id},
            {"kind": "dashboard", "id": audit_id},
        ]
        body = {"messages": [{"role": "user", "content": "What is this?"}], "page": {"name": "catalog", "refs": refs}}
        response = client_for("bob").post("/ai/chat/preview", json=body)
        assert response.status_code == 200, response.text
        page = next(m["content"] for m in response.json()["messages"] if m["content"].startswith("## On the page"))

        assert f'Registered flow "{KEPT_PLACEHOLDER} lookup"' in page
        assert "Reads the tables: 1 table not yours to read" in page
        assert f"- Signups by {KEPT_PLACEHOLDER}, reads a SQL query" in page
        assert f'Dashboard "{KEPT_PLACEHOLDER} audit"' in page and f"Tabs: {KEPT_PLACEHOLDER} by region" in page
        assert "1 chart not yours to read." in page
        assert "segment" not in page and "email" not in page and world.key("customers") not in page
    finally:
        with get_db_context() as db:
            db.query(db_models.CatalogDashboard).filter(
                db_models.CatalogDashboard.id.in_([dashboard_id, audit_id])
            ).delete()
            db.query(db_models.CatalogVisualization).filter(
                db_models.CatalogVisualization.id.in_([chart_id, hidden_id])
            ).delete()
            db.query(db_models.CatalogTableReadLink).filter(
                db_models.CatalogTableReadLink.registration_id == flow_id
            ).delete()
            db.query(db_models.FlowRegistration).filter(db_models.FlowRegistration.id == flow_id).delete()
            db.commit()
        drop_world(world)
