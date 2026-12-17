"""On a shared server the chat reads the catalog as the person may read it: another person's private schema shows
neither its tables nor their metrics, a public schema they hold no grant on is named with no tables, and a table
shared with them is listed, and named under its schema with no table they may not read. A registered flow shows only
once it is shared with them."""

from flowfile_core.ai import chat_routes
from flowfile_core.database import models as db_models
from tests.semantic.world import build_world, drop_world, reset_process_state, say


class _Provider:
    name = "fake"
    model = "fake-model"
    supports_tools = True
    supports_streaming = True


def test_the_chat_reads_only_the_catalog_the_person_may_read(
    users, client_for, resource_factory, group_factory, grant_factory, ai_enabled, monkeypatch
):
    monkeypatch.setattr(chat_routes, "resolve", lambda *args, **kwargs: _Provider())
    alice = users["alice"].id
    reset_process_state()
    world = build_world(owner_id=alice)
    try:
        say(f"metric:{world.key('orders')}/alice_total", "expression", {"sql": "SUM(amount)"}, user_id=alice)
        say(f"metric:{world.key('customers')}/segment_count", "expression", {"sql": "COUNT(segment)"}, user_id=alice)
        shared = resource_factory(
            db_models.CatalogNamespace,
            name="chat_catalog_open_shelf",
            parent_id=world.catalog_id,
            level=1,
            owner_id=alice,
            is_public=True,
        )
        resource_factory(
            db_models.CatalogTable,
            name="open_shelf_rates",
            namespace_id=shared,
            owner_id=alice,
            table_type="physical",
            storage_format="delta",
            schema_json='[{"name": "rate", "dtype": "Float64"}]',
        )
        flow_id = resource_factory(
            db_models.FlowRegistration,
            name="alice nightly load",
            flow_path="/tmp/alice_nightly_load.yaml",
            namespace_id=world.crm_id,
            owner_id=alice,
        )
        bob = client_for("bob")

        def sent_to_model() -> str:
            body = {"messages": [{"role": "user", "content": "Which tables do we have?"}], "catalog": True}
            response = bob.post("/ai/chat/preview", json=body)
            assert response.status_code == 200, response.text
            return next(m["content"] for m in response.json()["messages"] if m["content"].startswith("## The catalog"))

        def overview_of_world(text: str) -> str:
            return text.split(f"Catalog {world.catalog}", 1)[1].split("\n\n", 1)[0].split("\nCatalog ", 1)[0]

        text = sent_to_model()

        assert world.key("orders") not in text and "alice_total" not in text
        assert world.key("customers") not in text and "segment_count" not in text
        assert "No tables in its schema chat_catalog_open_shelf." in text and "open_shelf_rates" not in text
        assert "tables:" not in overview_of_world(text)
        assert "alice nightly load" not in text and "flows:" not in overview_of_world(text)

        team = group_factory("chat-catalog-team", users["admin"].id, {alice: "owner", users["bob"].id: "member"})
        grant_factory("catalog_table", world.customers_id, team, granted_by=alice)
        text = sent_to_model()

        assert f"- {world.key('customers')}\n" in text and "segment_count" in text
        assert world.key("orders") not in text and "alice_total" not in text
        assert "\n- crm (1 table)\n  tables: customers\n" in overview_of_world(text)
        assert "orders" not in overview_of_world(text)
        assert "alice nightly load" not in text

        grant_factory("flow", flow_id, team, granted_by=alice)
        text = sent_to_model()

        assert '\n- crm (1 table, 1 flow)\n  tables: customers\n  flows: "alice nightly load"\n' in overview_of_world(
            text
        )
        # the flow's own line names its schema only for a person who may see that schema
        assert '\n- "alice nightly load"\n  reads: none recorded\n' in text
    finally:
        drop_world(world)
