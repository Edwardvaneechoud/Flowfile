"""The semantic routes' answers: domain errors as 403/404/409/422 (never 401, which the frontend reads as an expired
session), 503 for the AI routes with AI off, and Suggest storing nothing twice.

Runs in electron mode (one user, solo review) on real Delta tables; the 403 paths of team review are in
``tests/sharing/test_sharing_semantic.py``.
"""

from __future__ import annotations

import json
from types import SimpleNamespace

import polars as pl
import pytest

from flowfile_core.ai import call
from flowfile_core.catalog.semantic import activity, host
from flowfile_core.catalog.semantic.service import SemanticModelService
from flowfile_core.configs.settings import FEATURE_FLAG_AI
from flowfile_core.database.connection import get_db_context
from flowfile_core.database.models import AssistantTask
from tests.ai.fake_providers import RecordingProvider
from tests.semantic.world import World, add_table, say

MISSING = 987654


def _base(ns_id: int) -> str:
    return f"/catalog/namespaces/{ns_id}/semantic-model"


def _metric(world: World, name: str = "order_count", **extra) -> dict:
    return {"kind": "metric", "table_id": world.orders_id, "name": name, "expression": "COUNT(*)", **extra}


def _field(world: World, column: str, attribute: str) -> dict:
    return {"kind": "field", "table_id": world.orders_id, "column": column, "attribute": attribute, "value": "x"}


def _join(world: World, from_id: int, to_id: int, name: str = "orders_customers") -> dict:
    return {
        "kind": "join",
        "name": name,
        "from_table_id": from_id,
        "to_table_id": to_id,
        "from_columns": ["customer_id"],
        "to_columns": ["customer_id"],
    }


def _propose(client, ns_id: int, *proposals: dict):
    return client.post(f"{_base(ns_id)}/proposals", json={"proposals": list(proposals)})


def test_domain_errors_map_to_404_409_and_422_and_never_401(world: World, client) -> None:
    assert _propose(client, world.sales_id, _metric(world)).status_code == 200
    accepted = _propose(client, world.sales_id, _metric(world, "revenue", expression="SUM(amount)")).json()

    cases = {
        "unknown namespace": (client.get(_base(MISSING)), 404),
        "unknown provider": (
            client.post("/ai/semantic/ask", json={"namespace_id": world.sales_id, "question": "x", "provider": "nope"}),
            404,
        ),
        "unknown fact": (client.post(f"{_base(world.sales_id)}/review", json={"action": "accept", "ids": ["x"]}), 404),
        "subject of another model": (
            client.get(f"{_base(world.crm_id)}/history", params={"subject": world.field("orders", "region")}),
            404,
        ),
        "unknown join": (
            client.get(f"{_base(world.sales_id)}/joins/dependents", params={"key": "relationship:x::y"}),
            404,
        ),
        "metric name taken": (_propose(client, world.sales_id, _metric(world)), 409),
        "accept an accepted fact": (
            client.post(f"{_base(world.sales_id)}/review", json={"action": "accept", "ids": [accepted[0]["id"]]}),
            409,
        ),
        "unknown column": (
            _propose(client, world.sales_id, _field(world, "nope", "description")),
            422,
        ),
        "attribute read from the catalog": (
            _propose(client, world.sales_id, _field(world, "amount", "datatype")),
            422,
        ),
        "table of another schema": (
            _propose(client, world.sales_id, _metric(world) | {"table_id": world.customers_id}),
            422,
        ),
        "metric that does not run": (
            _propose(client, world.sales_id, _metric(world, "broken", expression="SUM(nope)")),
            422,
        ),
        "reversed join": (_propose(client, world.catalog_id, _join(world, world.customers_id, world.orders_id)), 422),
        "unknown metric in a query": (client.post(f"{_base(world.sales_id)}/query", json={"metric": "nope"}), 422),
        "review without ids or group": (client.post(f"{_base(world.sales_id)}/review", json={"action": "accept"}), 422),
        "remove a column whole": (
            client.post(
                f"{_base(world.sales_id)}/review",
                json={"action": "retract", "subject": world.field("orders", "region")},
            ),
            422,
        ),
    }
    wrong = {name: (r.status_code, r.text[:200]) for name, (r, want) in cases.items() if r.status_code != want}
    assert wrong == {}
    assert all(r.status_code != 401 for r, _ in cases.values())


def test_the_ai_routes_answer_404_for_an_unknown_namespace(client, use_provider) -> None:
    provider = use_provider(RecordingProvider(lambda _m: {"no_metric": True, "why": "x"}))
    for path, body in (
        ("/ai/semantic/draft", {"namespace_id": MISSING}),
        ("/ai/semantic/ask", {"namespace_id": MISSING, "question": "how many?"}),
        ("/ai/semantic/suggest", {"namespace_id": MISSING, "request": "more"}),
    ):
        assert client.post(path, json=body).status_code == 404, path
    assert provider.calls == []


def test_save_as_flow_refuses_a_query_reading_another_schema(world: World, client) -> None:
    assert _propose(client, world.catalog_id, _join(world, world.orders_id, world.customers_id)).status_code == 200
    assert _propose(client, world.sales_id, _metric(world, dimensions=["customers.segment"])).status_code == 200
    query = {"metric": "order_count", "dimensions": ["customers.segment"]}
    ran = client.post(f"{_base(world.sales_id)}/query", json=query)
    assert ran.status_code == 200 and ran.json()["error"] is None, ran.text
    assert ran.json()["tables"] == [world.key("orders"), world.key("customers")]
    refused = client.post(f"{_base(world.sales_id)}/query/save-as-flow", json={"query": query, "name": "by segment"})
    assert refused.status_code == 422
    assert "in another schema" in refused.json()["detail"]


def test_no_ai_set_up_is_a_409_with_its_code(world: World, client) -> None:
    for path, body in (
        ("/ai/semantic/draft", {"namespace_id": world.sales_id}),
        ("/ai/semantic/ask", {"namespace_id": world.sales_id, "question": "how many?"}),
        ("/ai/semantic/suggest", {"namespace_id": world.sales_id, "request": "more"}),
    ):
        response = client.post(path, json=body)
        assert response.status_code == 409, (path, response.text)
        assert response.json()["error_code"] == "AI_NOT_SET_UP"
        assert response.json()["detail"] == {
            "code": "AI_NOT_SET_UP",
            "message": call.NOT_SET_UP,
            "local_available": response.json()["local_available"],
        }


def test_a_second_suggest_while_one_runs_is_a_409_with_its_code(world: World, client, use_provider) -> None:
    use_provider(RecordingProvider(lambda _m: {"nothing": True, "why": "x"}))
    with activity.tracking(world.sales_id, "suggest", "Suggesting a model…", user_id=1):
        for path, body in (
            (f"{_base(world.sales_id)}/suggest", None),
            ("/ai/semantic/draft", {"namespace_id": world.sales_id}),
            ("/ai/semantic/suggest", {"namespace_id": world.sales_id, "request": "more"}),
        ):
            response = client.post(path, json=body)
            assert response.status_code == 409, (path, response.text)
            assert response.json()["error_code"] == "SUGGEST_RUNNING"
    assert client.post(f"{_base(world.sales_id)}/suggest").status_code == 200


def test_the_ai_routes_answer_503_with_ai_off(world: World, client, use_provider) -> None:
    provider = use_provider(RecordingProvider(lambda _m: {"no_metric": True, "why": "x"}))
    FEATURE_FLAG_AI.set(False)
    for path, body in (
        ("/ai/semantic/draft", {"namespace_id": world.sales_id}),
        ("/ai/semantic/ask", {"namespace_id": world.sales_id, "question": "how many?"}),
        ("/ai/semantic/suggest", {"namespace_id": world.sales_id, "request": "more"}),
    ):
        assert client.post(path, json=body).status_code == 503, path
    assert provider.calls == []
    assert client.get(_base(world.sales_id)).status_code == 200


def test_ai_words_queue_even_on_a_desktop(world: World, client, use_provider) -> None:
    item = {"kind": "description", "table": "orders", "column": "region", "text": "Where the order ships to."}
    use_provider(RecordingProvider(lambda _m: {"suggestions": [item]}))
    response = client.post("/ai/semantic/suggest", json={"namespace_id": world.sales_id, "request": "describe region"})
    assert response.status_code == 200 and response.json()["proposed"], response.text
    model = client.get(_base(world.sales_id)).json()
    [orders] = model["tables"]
    [region] = [f for f in orders["fields"] if f["name"] == "region"]
    ai = [f for f in region["pending"] if f["source_kind"] == "ai"]
    assert model["review_mode"] == "solo" and [f["status"] for f in ai] == ["proposed"]


def test_the_ask_record_keeps_the_question_with_the_metric_and_the_query_it_ran(
    world: World, client, use_provider
) -> None:
    assert _propose(client, world.sales_id, _metric(world)).status_code == 200
    use_provider(RecordingProvider(lambda _m: {"metric": "order_count"}))
    question = "How many orders were placed?"
    response = client.post("/ai/semantic/ask", json={"namespace_id": world.sales_id, "question": question})
    assert response.status_code == 200, response.text
    body = response.json()
    assert body["answered_with"]["name"] == "order_count", body
    with get_db_context() as db:
        row = db.query(AssistantTask).filter(AssistantTask.task_uuid == body["record_id"]).one()
        kind, outcome, request, state = row.kind, row.outcome, json.loads(row.request_json), json.loads(row.state_json)
    assert (kind, outcome, request["question"]) == ("semantic_ask", "answered", question)
    assert (state["metric"], state["metric_version"]) == ("order_count", body["answered_with"]["version"])
    assert (state["query"]["metric"], state["sql"]) == ("order_count", body["result"]["sql"])


def test_a_text_column_with_no_role_can_be_asked_for_and_one_kept_from_ai_is_not_offered(
    world: World, client, use_provider
) -> None:
    from flowfile_core.ai import record

    assert _propose(client, world.sales_id, _metric(world)).status_code == 200
    say(world.field("orders", "card_number"), "confidentiality", "restricted")
    provider = use_provider(RecordingProvider(lambda _m: {"metric": "order_count", "dimensions": ["region"]}))
    asked = {"namespace_id": world.sales_id, "question": "orders by region"}
    body = client.post("/ai/semantic/ask", json=asked).json()
    assert body["query"]["dimensions"] == ["region"] and not body["partial"], body
    assert sorted(row[0] for row in body["result"]["rows"]) == ["East", "North", "West"]
    assert "- for order_count: region\n" in provider.sent
    sources = record.read(1, body["record_id"])["sent"]["sources"]
    assert [s["name"] for s in sources] == [world.key("orders")], "the table as the catalog names it"


def test_a_long_text_column_takes_no_room_from_a_group_by_columns_known_values(
    world: World, client, use_provider
) -> None:
    """A value in the wrong case is corrected, not answered as 0, beside a text column of hundreds of values."""
    kinds = ("a", "b", "c")
    events = {
        "reference": [f"REF-{i:07d}" for i in range(600)],
        "city": [f"City {i % 70}" for i in range(600)],
        "kind": [kinds[i % 3] for i in range(600)],
        "region": [None, "", *(f"Region {i % 51}" for i in range(2, 600))],
        "zone": [None, *(f"Zone {i % 50}" for i in range(1, 600))],
    }
    table = add_table(world, world.sales_id, "events", pl.DataFrame(events), 1)
    say(f"field:{world.catalog}.sales.events/kind", "role", "category")
    metric = {"kind": "metric", "table_id": table, "name": "event_count", "expression": "COUNT(*)"}
    assert _propose(client, world.sales_id, metric).status_code == 200

    said = {"metric": "event_count", "filters": [{"field": "kind", "op": "=", "value": "A"}]}
    use_provider(RecordingProvider(lambda _m: said))
    asked = {"namespace_id": world.sales_id, "question": "events of kind A"}
    body = client.post("/ai/semantic/ask", json=asked).json()
    assert body["query"]["filters"][0]["value"] == "a" and body["result"]["rows"] == [[200]], body
    assert not body["partial"]

    key = f"{world.catalog}.sales.events"
    with get_db_context() as db:
        known = SemanticModelService(db, SimpleNamespace(id=1), None).known_values([(key, "region"), (key, "zone")])
    assert (key, "region") not in known and known[(key, "zone")] == sorted({f"Zone {i}" for i in range(50)}), known


def test_an_ai_source_and_its_label_name_the_provider_once() -> None:
    from flowfile_core.ai import semantic_routes

    provider = SimpleNamespace(name="openai", model="openai/haiku")
    assert semantic_routes._source(provider, provider.model) == "ai:openai/haiku"
    assert semantic_routes._model_label(provider) == "haiku"
    assert semantic_routes._source(SimpleNamespace(name="local", model="qwen"), "qwen") == "ai:local/qwen"


def test_a_draft_with_values_off_sends_no_counts_or_range(world: World, client, use_provider) -> None:
    provider = use_provider(RecordingProvider(lambda _m: {"table": "One row is one order.", "columns": {}}))
    response = client.post("/ai/semantic/draft", json={"namespace_id": world.sales_id, "send_values": False})
    assert response.status_code == 200, response.text
    assert response.json()["stats_available"], "no statistics were read, so none could have been sent"
    assert provider.calls and "row count unknown" in provider.sent
    assert not any(word in provider.sent for word in ("values from", "distinct values", " rows)"))


def test_draft_values_are_masked_as_the_chart_profile_masks_them() -> None:
    from glosslayer.rules import ColumnStats, Suggestions, TableStats

    from flowfile_core.ai.safety import CARD_PLACEHOLDER
    from flowfile_core.ai.semantic_draft import chunks_for
    from flowfile_core.catalog.semantic.confidentiality import Withheld

    table = SimpleNamespace(uid=7, key="cat.sales.payments", name="payments", columns=[])
    card = ColumnStats("card", "Int64", distinct=2, nulls=0, min=4012888888881881, max=4111111111111111)
    stats = TableStats(table, row_count=2, columns=[card], available=True)
    [chunk] = chunks_for(Suggestions(stats={table.key: stats}), [7], share_values=True, withheld=Withheld())
    [(_name, text)] = chunk.columns
    assert text.endswith(f"values from {CARD_PLACEHOLDER} to {CARD_PLACEHOLDER}"), text


def _facts(world: World) -> int:
    from glosslayer.store.base import Query

    return len(host.host().gloss.store.find(Query(namespace=world.catalog)))


def test_a_unique_text_column_beside_a_number_identifier_is_not_proposed_as_an_identifier(world: World) -> None:
    with get_db_context() as db:
        sugg, _tables, _problem = SemanticModelService(db, SimpleNamespace(id=1), None).suggest_candidates(world.crm_id)
    roles = {r.column: r.role for r in sugg.roles}
    assert roles["customer_id"] == "key" and roles.get("email") != "key", roles


def test_suggest_twice_stores_nothing_the_second_time(world: World, client) -> None:
    first = client.post(f"{_base(world.sales_id)}/suggest")
    assert first.status_code == 200, first.text
    added = first.json()["added"]
    assert first.json()["stats_available"] and added["roles"] and added["metrics"]
    stored = _facts(world)

    second = client.post(f"{_base(world.sales_id)}/suggest")
    assert second.json()["added"] == {"roles": 0, "descriptions": 0, "joins": 0, "metrics": 0}
    assert _facts(world) == stored


def test_the_same_suggestions_stored_by_two_runs_add_nothing_the_second_time(world: World) -> None:
    """Two processes do not see each other's Suggest status; the ledger is what keeps the second run's candidates
    out. Both runs compute their candidates before either stores, as two processes would."""

    def run() -> tuple[SemanticModelService, object]:
        db = get_db_context().__enter__()
        service = SemanticModelService(db, type("U", (), {"id": 1})(), None)
        sugg, _tables, _problem = service.suggest_candidates(world.sales_id)
        return service, sugg

    (one, sugg_one), (two, sugg_two) = run(), run()
    first = one.store_suggestions(world.sales_id, sugg_one)
    stored = _facts(world)
    second = two.store_suggestions(world.sales_id, sugg_two)
    assert sum(first.added.model_dump().values()) > 0
    assert second.added.model_dump() == {"roles": 0, "descriptions": 0, "joins": 0, "metrics": 0}
    assert _facts(world) == stored
    one.db.close()
    two.db.close()


@pytest.mark.parametrize("accepted", [True, False])
def test_a_rejected_or_accepted_role_is_not_proposed_again(world: World, client, accepted: bool) -> None:
    if accepted:
        fact = say(world.field("orders", "region"), "role", "category")
    else:
        view = host.host().embedded.view(user_id=1, admin=True, via="ai:test")
        fact = view.propose(world.field("orders", "region"), "role", "category", source="ai:test")
        host.host().embedded.view(user_id=1, admin=True).reject(fact.id)
    before = _facts(world)
    client.post(f"{_base(world.sales_id)}/suggest", json={"kinds": ["role"]})
    from glosslayer.store.base import Query

    found = host.host().gloss.store.find(Query(subject=world.field("orders", "region"), attribute="role"))
    region = list(found)
    assert [a.id for a in region] == [fact.id]
    assert _facts(world) >= before


def test_the_facts_carry_the_semantic_types_a_column_takes_its_level_from(world: World, client) -> None:
    """A server's ledger in memory of a remote schema is loaded from ``facts``: a column's type, which is ledger-wide,
    comes with it, so the level the column takes from it keeps it from AI there too."""
    say("type:crm::email_address", "confidentiality", "restricted")
    say(world.field("customers", "email"), "semantic_type", "crm::email_address")

    answered = client.get(f"/catalog/namespaces/{world.crm_id}/semantic-model/facts")

    assert answered.status_code == 200, answered.text
    said = {(a["subject"], a["attribute"]): a["value"] for a in answered.json()["assertions"]}
    assert said[("type:crm::email_address", "confidentiality")] == "restricted"
    assert said[(world.field("customers", "email"), "semantic_type")] == "crm::email_address"


@pytest.mark.parametrize("stated_by", ["rules", "ai:test/model"])
def test_facts_stated_by_rules_or_an_ai_wait_for_review_even_solo(world: World, client, stated_by) -> None:
    own = _propose(client, world.sales_id, {**_field(world, "region", "description"), "value": "Where it ships."})
    body = {"proposals": [{**_field(world, "amount", "description"), "value": "What it cost."}], "stated_by": stated_by}
    stated = client.post(f"{_base(world.sales_id)}/proposals", json={**body, "comment": "Seen in the data."})

    assert own.json()[0]["status"] == "accepted", "a person's own words are accepted solo"
    assert stated.status_code == 200, stated.text
    [fact] = stated.json()
    source = "inferred:flowfile-rules" if stated_by == "rules" else stated_by
    assert (fact["status"], fact["source"], fact["rationale"]) == ("proposed", source, "Seen in the data.")
    assert fact["created_by"] != source


def test_stated_by_is_only_rules_or_an_ai(world: World, client) -> None:
    body = {"proposals": [_field(world, "amount", "description")], "stated_by": "human:1"}

    assert client.post(f"{_base(world.sales_id)}/proposals", json=body).status_code == 422


@pytest.mark.parametrize("namespace", ["catalog_id", "sales_id"])
def test_a_type_namespaced_by_the_answered_path_is_in_its_facts_once_and_they_load(world: World, client, namespace):
    """A type namespaced by the catalog (or the schema) lies under the path answered and is one of every type too: the
    facts hold it once, so a ledger in memory loads them."""
    from glosslayer import Gloss
    from glosslayer.model import Assertion
    from glosslayer.store.sql import SQLStore

    say(f"type:{world.catalog}::place", "confidentiality", "restricted")
    say(f"type:{world.catalog}.sales::code", "confidentiality", "confidential")

    answered = client.get(f"{_base(getattr(world, namespace))}/facts")

    assert answered.status_code == 200, answered.text
    facts = answered.json()["assertions"]
    ids = [a["id"] for a in facts]
    assert len(ids) == len(set(ids))
    assert {f"type:{world.catalog}::place", f"type:{world.catalog}.sales::code"} <= {a["subject"] for a in facts}
    Gloss(SQLStore("sqlite://")).store.reset_projection(Assertion.from_dict(a) for a in facts)
