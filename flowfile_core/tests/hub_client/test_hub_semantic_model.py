"""The semantic model of a schema of the hub's catalog, from a Flowfile signed in to the hub.

A request on a hub schema's model (a negative namespace id) goes to the hub's same route as the signed-in person, every
id the hub's own, and comes back with the ids negative again, a join's two tables too. The export is YAML and keeps
its content type, a refusal its own detail. What computes stays with this Flowfile: a metric query, a join check, Ask
the record of a Suggest run, Suggest, Draft and a run of the data rules are done here and what they find goes to the
hub (``test_hub_semantic_compute.py``); save-as-flow is not done for a hub schema yet. A schema of this Flowfile is
untouched.
"""

import json

import httpx
import pytest
from fastapi.testclient import TestClient

from flowfile_core import main
from flowfile_core.hub_client import client
from flowfile_core.routes.catalog_semantic import NOT_FOR_A_REMOTE_SCHEMA, RESULTS_OF_A_RUN_HERE
from tests.hub_client.conftest import HUB_URL, FakeHubWithCatalog

CONNECT = {"hub_url": HUB_URL, "username": "ana", "password": "s3cret", "device_name": "ana-laptop"}
YAML = "semantic_model:\n  name: sales\n"
MISSING_SUBJECT = [{"type": "missing", "loc": ["query", "subject"], "msg": "Field required", "input": None}]


class SemanticHub(FakeHubWithCatalog):
    """The catalog fake plus core's semantic-model routes as the hub mounts them; each request is kept in
    ``semantic_calls`` as ``(method, path, query string, body)``, the body as the hub received it."""

    def __init__(self):
        super().__init__()
        self.semantic_calls: list[tuple[str, str, str, object]] = []

    def handle(self, request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if "/semantic-model" not in path:
            return super().handle(request)
        body = json.loads(request.content) if request.content else None
        self.semantic_calls.append((request.method, path, request.url.query.decode(), body))
        if self._bearer_user(request) is None:
            return httpx.Response(401, json={"detail": "Could not validate credentials"})
        namespace_id = int(path.split("/")[3])
        tail = path.split("/semantic-model", 1)[1]
        if tail == "" and request.method == "GET":
            return httpx.Response(200, json=self._model(namespace_id))
        if tail == "/proposals":
            return httpx.Response(200, json=[{"id": "f-1", "subject": "join:orders_customers", **body["proposals"][0]}])
        if tail == "/review" and request.method == "GET":
            return httpx.Response(200, json=[{"id": "f-1", "subject": "field:orders/amount", "table_id": 101}])
        if tail == "/review":
            return httpx.Response(200, json={"decided": body["ids"], "errors": []})
        if tail == "/history" and "subject" not in request.url.params:
            return httpx.Response(422, json={"detail": MISSING_SUBJECT})
        if tail == "/history":
            return httpx.Response(200, json=[{"id": "e-1", "assertion_id": "f-1", "action": "accept"}])
        if tail == "/export":
            return httpx.Response(200, text=YAML, headers={"content-type": "application/yaml"})
        return httpx.Response(404, json={"detail": "Not Found"})

    @staticmethod
    def _model(namespace_id: int) -> dict:
        return {
            "namespace_id": namespace_id,
            "level": 1,
            "key": "model:sales.raw",
            "tables": [{"table_id": 101, "name": "orders"}, {"table_id": 102, "name": "customers"}],
            "joins": [{"key": "relationship:orders_customers", "from_table_id": 101, "to_table_id": 102}],
        }


@pytest.fixture
def hub(monkeypatch) -> SemanticHub:
    fake = SemanticHub()
    monkeypatch.setattr(client, "_module_http", fake.http())
    return fake


@pytest.fixture
def api(store, hub) -> TestClient:
    """A person on this Flowfile, connected to the hub."""
    c = TestClient(main.app)
    c.headers["Authorization"] = f"Bearer {c.post('/auth/token').json()['access_token']}"
    assert c.post("/hub_client/connection", json=CONNECT).status_code == 200
    return c


MODEL = "/catalog/namespaces/-11/semantic-model"


def test_a_hub_schemas_model_is_the_hubs_with_its_tables_and_joins_as_this_machine_names_them(api, hub):
    answered = api.get(MODEL)

    assert answered.status_code == 200, answered.text
    model = answered.json()
    assert model["namespace_id"] == -11
    assert [t["table_id"] for t in model["tables"]] == [-101, -102]
    assert (model["joins"][0]["from_table_id"], model["joins"][0]["to_table_id"]) == (-101, -102)
    assert hub.semantic_calls == [("GET", "/catalog/namespaces/11/semantic-model", "", None)]


def test_a_join_proposed_on_a_hub_schema_names_the_hubs_own_tables(api, hub):
    join = {
        "kind": "join",
        "name": "orders_customers",
        "from_table_id": -101,
        "to_table_id": -102,
        "from_columns": ["customer_id"],
        "to_columns": ["id"],
    }

    answered = api.post(f"{MODEL}/proposals", json={"proposals": [join], "stated_by": "rules"})

    assert answered.status_code == 200, answered.text
    method, path, _, sent = hub.semantic_calls[-1]
    assert (method, path) == ("POST", "/catalog/namespaces/11/semantic-model/proposals")
    assert (sent["proposals"][0]["from_table_id"], sent["proposals"][0]["to_table_id"]) == (101, 102)
    assert sent["stated_by"] == "rules", "who stated them goes to the hub with them"
    assert (answered.json()[0]["from_table_id"], answered.json()[0]["to_table_id"]) == (-101, -102)


def test_review_and_history_of_a_hub_schema_are_the_hubs(api, hub):
    queue = api.get(f"{MODEL}/review")
    decided = api.post(f"{MODEL}/review", json={"action": "accept", "ids": ["f-1"]})
    history = api.get(f"{MODEL}/history", params={"subject": "field:sales.raw.orders/amount"})

    assert queue.status_code == 200 and queue.json() == [
        {"id": "f-1", "subject": "field:orders/amount", "table_id": -101}
    ]
    assert decided.status_code == 200 and decided.json() == {"decided": ["f-1"], "errors": []}
    assert history.status_code == 200 and history.json()[0]["assertion_id"] == "f-1"
    assert hub.semantic_calls[-1][1:3] == (
        "/catalog/namespaces/11/semantic-model/history",
        "subject=field%3Asales.raw.orders%2Famount",
    )


def test_a_hub_schemas_export_is_its_yaml_as_the_hub_wrote_it(api, hub):
    exported = api.get(f"{MODEL}/export")

    assert exported.status_code == 200
    assert exported.headers["content-type"].startswith("application/yaml")
    assert exported.text == YAML


def test_a_query_of_a_hub_schema_is_not_saved_as_a_flow_yet(api, hub):
    answered = api.post(f"{MODEL}/query/save-as-flow", json={"name": "revenue"})

    assert answered.status_code == 422
    assert answered.json() == {"detail": NOT_FOR_A_REMOTE_SCHEMA}
    assert hub.semantic_calls == []


def test_results_of_data_rules_a_person_sends_do_not_reach_the_hub_as_this_servers(api, hub):
    """The hub trusts what this server counted, so counts nobody made stop here; reading the results is sent on."""
    results = f"{MODEL}/data-rules/results"
    counted = {"column": "amount", "rule": {"check": "not_null"}, "failed_rows": 0, "total_rows": 5}
    forged = {"tables": [{"table_id": -101, "results": [counted]}]}
    answered = api.post(results, json=forged)
    assert answered.status_code == 422, answered.text
    assert answered.json() == {"detail": RESULTS_OF_A_RUN_HERE}
    assert hub.semantic_calls == []
    api.get(results)
    assert [(call[0], call[1].rsplit("/", 1)[-1]) for call in hub.semantic_calls] == [("GET", "results")]


def test_a_hubs_refusal_keeps_its_own_detail(api, hub):
    answered = api.get(f"{MODEL}/history")

    assert answered.status_code == 422
    assert answered.json() == {"detail": MISSING_SUBJECT}


def test_a_schema_of_this_flowfile_is_not_sent_to_the_hub(api, hub):
    catalog = api.post("/catalog/namespaces", json={"name": "semantic_local_cat"})
    assert catalog.status_code in (200, 201), catalog.text
    schema = api.post("/catalog/namespaces", json={"name": "market", "parent_id": catalog.json()["id"]}).json()
    try:
        model = api.get(f"/catalog/namespaces/{schema['id']}/semantic-model")
        activity = api.get(f"/catalog/namespaces/{schema['id']}/semantic-model/activity")

        assert model.status_code == 200, model.text
        assert model.json()["namespace_id"] == schema["id"]
        assert activity.status_code == 200
        assert hub.semantic_calls == []
    finally:
        api.delete(f"/catalog/namespaces/{schema['id']}")
        api.delete(f"/catalog/namespaces/{catalog.json()['id']}")
