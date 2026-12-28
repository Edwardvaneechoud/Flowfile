"""A metric, a join check and Ask on a hub schema's semantic model, computed by this Flowfile's worker.

The hub keeps the model's facts and computes nothing. A metric query on a hub schema (a negative namespace id) is
compiled here from a ledger in memory, loaded from the hub's ``GET …/semantic-model/facts`` of the catalog, and runs
through the catalog SQL path, which reads the hub's table on MinIO with the keys the hub vends; a join is measured
the same way. What is kept from AI in a hub table is read from that ledger, and a table whose facts cannot be read is
kept whole. The facts the fake answers are written by glosslayer itself, as the hub's ledger would hold them: one
accepted metric and one still waiting for review, and what a test states besides.

The module skips when MinIO is not available, and every test skips without the session worker, which reads the rows.
"""

import json
import uuid
from collections import Counter

import httpx
import polars as pl
import pytest
from fastapi.testclient import TestClient

from flowfile_core import main
from flowfile_core.ai import semantic_routes
from flowfile_core.catalog.semantic import remote
from flowfile_core.catalog.semantic.confidentiality import read_withheld
from flowfile_core.configs.settings import FEATURE_FLAG_AI
from flowfile_core.database.connection import get_db_context
from flowfile_core.hub_client import client, session
from tests.ai.fake_providers import RecordingProvider
from tests.flowfile.conftest import catalog_cleanup
from tests.flowfile.execution import test_hub_tables_e2e as e2e
from tests.hub_client.conftest import FakeHubWithCatalog
from tests.test_catalog_cloud_virtual import _BUCKET, get_minio_client, requires_minio

pytestmark = [requires_minio, pytest.mark.usefixtures("running_worker")]
serve_fake = e2e.serve_fake
store = e2e.store


def _ledger_facts(table: str, stated: list | None = None) -> list[dict]:
    """``order_count`` accepted and ``revenue`` waiting for review on ``table``, and the proposals ``stated``
    accepted, as glosslayer's ``to_dict``."""
    from glosslayer import Gloss, Human
    from glosslayer.modeling import Metric
    from glosslayer.store.base import Query
    from glosslayer.store.sql import SQLStore
    from glosslayer_flowfile import policy_for

    solo = Gloss(SQLStore("sqlite://"), policy=policy_for(sharing=False))
    count = Metric("order_count", "COUNT(*)", dimensions=["country", "id"], table=table)
    solo.as_actor(Human("7")).propose_many([*count.proposals(), *(stated or [])])
    team = Gloss(solo.store, policy=policy_for(sharing=True))
    revenue = Metric("revenue", "SUM(amount)", dimensions=["country"], table=table)
    team.as_actor(Human("8"), context={"admin": False, "manage": (), "read": None}).propose_many(
        list(revenue.proposals())
    )
    return [a.to_dict() for a in solo.store.find(Query())]


def _waiting(stated_by: str | None) -> dict:
    """A fact the hub holds for review, as ``FactOut`` answers it."""
    source = {"rules": "inferred:flowfile-rules", None: "human:7"}.get(stated_by, stated_by)
    return {
        "id": uuid.uuid4().hex, "attribute": "description", "status": "proposed", "source": source,
        "source_kind": source.split(":", 1)[0], "created_by": "human:7", "updated_at": "2026-01-01T00:00:00Z",
    }  # fmt: skip


class SemanticHub(FakeHubWithCatalog):
    """The catalog fake plus the hub's semantic routes: ``facts`` per hub namespace id, ``facts_of`` an account's own
    answer in their place; every semantic request is kept in ``semantic_calls`` as ``(method, path)``. A write (any
    other method) calls ``during_write``, then puts ``after_write`` into ``facts``, and answers ``[]``; the body of
    each ``…/proposals`` is kept in ``proposed`` and answered with one fact waiting for review per proposal, that of
    each ``…/data-rules/results`` in ``kept`` and answered with a run id, or ``refuses_results`` with a 403."""

    def __init__(self, accounts: dict[str, str] | None = None):
        super().__init__()
        self.accounts = accounts or self.accounts
        self.facts: dict[int, dict] = {}
        self.facts_of: dict[str, dict[int, dict]] = {}
        self.semantic_calls: list[tuple[str, str]] = []
        self.during_write = lambda: None
        self.after_write: dict[int, dict] = {}
        self.proposed: list[dict] = []
        self.kept: list[dict] = []
        self.refuses_results = False

    def handle(self, request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if "/semantic-model" not in path:
            return super().handle(request)
        self.semantic_calls.append((request.method, path))
        account = self._bearer_user(request)
        if account is None:
            return httpx.Response(401, json={"detail": "Could not validate credentials"})
        if request.method != "GET":
            self.during_write()
            self.facts.update(self.after_write)
            if path.endswith("/proposals"):
                body = json.loads(request.content)
                self.proposed.append(body)
                return httpx.Response(200, json=[_waiting(body.get("stated_by")) for _ in body["proposals"]])
            if path.endswith("/data-rules/results"):
                if self.refuses_results:
                    return httpx.Response(403, json={"detail": "Nothing is changed from here"})
                self.kept.append(json.loads(request.content))
                return httpx.Response(200, json={"run_id": "hub-run", "tables": []})
            return httpx.Response(200, json=[])
        namespace_id = int(path.split("/")[3])
        facts = self.facts_of.get(account, self.facts)
        if path.endswith("/facts") and namespace_id in facts:
            return httpx.Response(200, json=facts[namespace_id])
        return httpx.Response(404, json={"detail": "Namespace not found"})

    def answers(self, stated: list | None = None) -> dict[int, dict]:
        """The facts of the catalog and of ``sales`` with ``stated`` accepted besides, as ``facts`` holds them."""
        facts = _ledger_facts(f"{self.root['name']}.sales.orders", stated)
        return {
            namespace["id"]: {"namespace_id": namespace["id"], "key": key, "assertions": facts}
            for namespace, key in ((self.root, self.root["name"]), (self.sales, f"{self.root['name']}.sales"))
        }


@pytest.fixture
def seeded(serve_fake, store):
    """``seeded(fake)`` serves ``fake`` with a catalog ``hub_<8 hex>`` on MinIO, ``orders`` in its schema ``sales`` and
    the model's facts answered for the catalog and the schema, and answers its URL; what it wrote is removed after."""
    names: list[str] = []

    def seed(fake: SemanticHub) -> str:
        url = serve_fake(fake)
        name = f"hub_{uuid.uuid4().hex[:8]}"
        names.append(name)
        storage_uri = f"s3://{_BUCKET}/{name}"
        root = fake.seed_catalog(name, storage_uri=storage_uri)
        sales = fake.seed_schema(root, "sales")
        fake.grants.update({root["id"]: "use", sales["id"]: "use"})
        fake.vend_options[storage_uri] = dict(e2e.MINIO_OPTIONS)
        frame = pl.DataFrame(e2e.ORDERS)
        frame.write_delta(f"{storage_uri}/orders", storage_options=e2e.MINIO_OPTIONS)
        columns = [{"name": c, "dtype": str(t)} for c, t in frame.schema.items()]
        fake.seed_table(
            sales, "orders", file_path=f"{storage_uri}/orders", is_remote_storage=True, schema_columns=columns
        )
        fake.root, fake.sales = root, sales
        fake.facts.update(fake.answers())
        return url

    catalog_cleanup()
    try:
        yield seed
    finally:
        remote.forget(1)
        remote.forget(2)
        minio = get_minio_client()
        for name in names:
            for obj in minio.list_objects_v2(Bucket=_BUCKET, Prefix=f"{name}/").get("Contents", []):
                minio.delete_object(Bucket=_BUCKET, Key=obj["Key"])
        catalog_cleanup()


def _connect(user_id: int, url: str, account: str = "ana", password: str = "s3cret") -> None:
    tokens = client.sign_in(url, account, password)
    session.save(user_id, {"hub_url": url, "refresh_token": tokens["refresh_token"], "device_name": "semantic"})


@pytest.fixture
def hub(seeded):
    """A served fake hub seeded by ``seeded``, with ``bo`` an account besides ``ana``; user 1 is connected to it as
    ``ana``."""
    fake = SemanticHub({"ana": "s3cret", "bo": "b0"})
    fake.url = seeded(fake)
    _connect(1, fake.url)
    fake.calls.clear()
    return fake


@pytest.fixture
def api() -> TestClient:
    c = TestClient(main.app)
    c.headers = {"Authorization": f"Bearer {c.post('/auth/token').json()['access_token']}"}
    return c


def _model(hub: SemanticHub) -> str:
    return f"/catalog/namespaces/{-hub.sales['id']}/semantic-model"


def test_a_metric_on_a_hub_schema_is_counted_here_equal_to_a_count_by_hand(api, hub):
    answered = api.post(f"{_model(hub)}/query", json={"metric": "order_count", "dimensions": ["country"]})

    assert answered.status_code == 200, answered.text
    result = answered.json()
    assert result["error"] is None, result
    by_hand = Counter(e2e.ORDERS["country"])
    assert {row[0]: row[1] for row in result["rows"]} == by_hand
    assert result["tables"] == [f"{hub.root['name']}.sales.orders"]
    assert [call["read_namespace_ids"] for call in hub.vend_calls] == [[hub.sales["id"]]]
    assert hub.semantic_calls == [("GET", f"/catalog/namespaces/{hub.root['id']}/semantic-model/facts")]


def test_a_metric_waiting_for_review_is_not_queried(api, hub):
    answered = api.post(f"{_model(hub)}/query", json={"metric": "revenue"})

    assert answered.status_code == 422, answered.text
    assert hub.vend_calls == []


def test_the_ledger_in_memory_is_read_once_within_its_lifetime(api, hub, monkeypatch):
    query = {"metric": "order_count"}
    first = api.post(f"{_model(hub)}/query", json=query)
    second = api.post(f"{_model(hub)}/query", json=query)
    activity = api.get(f"{_model(hub)}/activity")

    assert first.json()["rows"] == second.json()["rows"] == [[5]]
    assert activity.status_code == 200 and activity.json() == {"running": None, "last": None}
    assert [path for _, path in hub.semantic_calls] == [f"/catalog/namespaces/{hub.root['id']}/semantic-model/facts"]

    monkeypatch.setattr(remote, "LEDGER_SECONDS", 0.0)
    api.post(f"{_model(hub)}/query", json=query)
    assert len(hub.semantic_calls) == 2


def test_the_schemas_facts_are_read_when_the_catalogs_are_not_open(api, hub):
    del hub.facts[hub.root["id"]]

    answered = api.post(f"{_model(hub)}/query", json={"metric": "order_count"})

    assert answered.status_code == 200 and answered.json()["rows"] == [[5]], answered.text
    assert [path.split("/")[3] for _, path in hub.semantic_calls] == [str(hub.root["id"]), str(hub.sales["id"])]


def test_the_facts_of_a_hub_schema_are_the_hubs(api, hub):
    answered = api.get(f"{_model(hub)}/facts")

    assert answered.status_code == 200, answered.text
    assert answered.json()["namespace_id"] == -hub.sales["id"]
    assert json.dumps(answered.json()["assertions"], sort_keys=True) == json.dumps(
        hub.facts[hub.sales["id"]]["assertions"], sort_keys=True
    )
    assert hub.semantic_calls == [("GET", f"/catalog/namespaces/{hub.sales['id']}/semantic-model/facts")]


def test_a_schema_the_hub_does_not_list_is_not_found(api, hub):
    answered = api.post("/catalog/namespaces/-999/semantic-model/query", json={"metric": "order_count"})

    assert answered.status_code == 404
    assert hub.semantic_calls == []


COUNTRIES = {"code": ["NL", "US", "DE", "BR"], "name": ["Netherlands", "United States", "Germany", "Brazil"]}
SECRET_WORDS = ("SECRETDESC", "SECRETSYN", "SECRETLABEL")


def _state(hub: SemanticHub, stated: list) -> None:
    """The hub's facts of the catalog and the schema with ``stated`` accepted besides."""
    hub.facts.update(hub.answers(stated))


def _orders_id(hub: SemanticHub) -> int:
    return -next(t["id"] for t in hub.tables if t["name"] == "orders")


def _kept_country(hub: SemanticHub) -> None:
    """``country`` of orders at Restricted with words of its own, ``id`` described as a control."""
    _state(hub, _kept_facts(hub))


def _kept_facts(hub: SemanticHub) -> list:
    from glosslayer.ledger import Proposal

    field = f"field:{hub.root['name']}.sales.orders/"
    return [
        Proposal(f"{field}country", "confidentiality", "restricted"),
        Proposal(f"{field}country", "description", "SECRETDESC where it ships"),
        Proposal(f"{field}country", "synonyms", ["SECRETSYNcountry"]),
        Proposal(f"{field}country", "label", "SECRETLABELcountry"),
        Proposal(f"{field}country", "role", "category"),
        Proposal(f"{field}id", "synonyms", ["PUBLICSYNid"]),
        Proposal(f"{field}id", "role", "category"),
    ]


def test_a_join_of_a_hub_schema_is_measured_here(api, hub):
    from glosslayer.modeling import Relationship

    name, storage_uri = hub.root["name"], f"s3://{_BUCKET}/{hub.root['name']}"
    frame = pl.DataFrame(COUNTRIES)
    frame.write_delta(f"{storage_uri}/countries", storage_options=e2e.MINIO_OPTIONS)
    columns = [{"name": c, "dtype": str(t)} for c, t in frame.schema.items()]
    hub.seed_table(hub.sales, "countries", file_path=f"{storage_uri}/countries", schema_columns=columns)
    join = Relationship(
        "orders_countries", f"{name}.sales.orders", f"{name}.sales.countries", on={"country": "code"},
        namespace=f"{name}.sales",
    )  # fmt: skip
    _state(hub, list(join.proposals()))

    answered = api.post(f"{_model(hub)}/joins/check")

    assert answered.status_code == 200, answered.text
    [check] = answered.json()
    assert (check["name"], check["verdict"]) == ("orders_countries", "ok"), check
    assert hub.vend_calls and all(call["read_namespace_ids"] == [hub.sales["id"]] for call in hub.vend_calls)
    assert [method for method, _ in hub.semantic_calls] == ["GET"]


def test_what_is_kept_from_ai_in_a_hub_table_is_read_from_its_facts(hub):
    _kept_country(hub)
    orders = _orders_id(hub)

    with get_db_context() as db:
        found = read_withheld(db, [orders], 1)
        nobody = read_withheld(db, [orders])

    assert found.columns == {orders: frozenset({"country"})} and not found.whole_table(orders)
    assert nobody.whole_table(orders), "without a person a hub table's facts cannot be read"


@pytest.mark.parametrize("how", ["no_facts", "down"])
def test_a_hub_table_whose_facts_cannot_be_read_is_kept_whole(hub, how):
    orders = _orders_id(hub)
    if how == "down":
        hub.down = True
    else:
        hub.facts.clear()

    with get_db_context() as db:
        found = read_withheld(db, [orders], 1)

    assert found.unreadable == {orders}
    assert found.blocks(orders, "id") and found.blocks(orders, "country")


def _shipped_and_confidential(hub: SemanticHub) -> dict[int, dict]:
    """The hub's facts with ``shipped_count`` accepted besides and ``country`` of orders Confidential."""
    from glosslayer.ledger import Proposal
    from glosslayer.modeling import Metric

    shipped = Metric("shipped_count", "COUNT(*)", table=f"{hub.root['name']}.sales.orders")
    country = f"field:{hub.root['name']}.sales.orders/country"
    return hub.answers([*shipped.proposals(), Proposal(country, "confidentiality", "confidential")])


def _facts_read(hub: SemanticHub) -> int:
    return sum(1 for method, path in hub.semantic_calls if method == "GET" and path.endswith("/facts"))


@pytest.mark.parametrize("where", ["the_same_hub", "another_hub"])
def test_a_sign_in_as_another_account_within_the_lifetime_reads_that_accounts_facts(api, hub, seeded, where):
    orders = _orders_id(hub)
    with get_db_context() as db:
        assert read_withheld(db, [orders], 1).columns == {}
    assert api.post(f"{_model(hub)}/query", json={"metric": "order_count"}).json()["rows"] == [[5]]
    other = hub
    if where == "another_hub":
        other = SemanticHub({"bo": "b0"})
        other.url = seeded(other)
        assert (_orders_id(other), _model(other)) == (orders, _model(hub)), "both hubs number their rows alike"
    other.facts_of["bo"] = _shipped_and_confidential(other)

    _connect(1, other.url, "bo", "b0")
    with get_db_context() as db:
        found = read_withheld(db, [orders], 1)
    answered = api.post(f"{_model(other)}/query", json={"metric": "shipped_count"})

    assert found.columns == {orders: frozenset({"country"})}, "the second catalog's Confidential column is kept back"
    assert answered.status_code == 200 and answered.json()["rows"] == [[5]], answered.text


@pytest.mark.parametrize("read_during_write", [False, True], ids=["alone", "a_read_while_it_is_sent"])
def test_a_write_sent_to_the_hub_ends_the_persons_ledger(api, hub, read_during_write):
    assert api.post(f"{_model(hub)}/query", json={"metric": "order_count"}).status_code == 200
    hub.after_write = _shipped_and_confidential(hub)
    if read_during_write:
        hub.during_write = lambda: remote.ledger(1, -hub.root["id"], -hub.sales["id"])

    written = api.put(_model(hub), json={"description": "What sells"})
    answered = api.post(f"{_model(hub)}/query", json={"metric": "shipped_count"})

    assert written.status_code == 200, written.text
    assert ("PUT", f"/catalog/namespaces/{hub.sales['id']}/semantic-model") in hub.semantic_calls
    assert answered.status_code == 200 and answered.json()["rows"] == [[5]], answered.text


def test_a_second_person_never_reads_the_first_persons_ledger(hub):
    hub.facts_of["bo"] = _shipped_and_confidential(hub)
    _connect(2, hub.url, "bo", "b0")
    orders = _orders_id(hub)

    with get_db_context() as db:
        first = read_withheld(db, [orders], 1)
        second = read_withheld(db, [orders], 2)
        first_again = read_withheld(db, [orders], 1)

    assert first.columns == first_again.columns == {}
    assert second.columns == {orders: frozenset({"country"})}
    assert _facts_read(hub) == 2


@pytest.fixture
def ai_on():
    original = FEATURE_FLAG_AI.value
    FEATURE_FLAG_AI.set(True)
    try:
        yield
    finally:
        FEATURE_FLAG_AI.set(original)


def test_ask_on_a_hub_schema_sends_no_kept_back_column(api, hub, ai_on, monkeypatch):
    _kept_country(hub)
    provider = RecordingProvider(lambda _m: {"no_metric": True, "why": "Nothing fits."})
    monkeypatch.setattr(semantic_routes, "resolve_semantic_provider", lambda *_a, **_k: provider)

    answered = api.post("/ai/semantic/ask", json={"namespace_id": -hub.sales["id"], "question": "orders by country?"})

    assert answered.status_code == 200, answered.text
    assert answered.json()["no_metric_fits"] is True
    sent = provider.sent
    assert "- order_count:" in sent and "PUBLICSYNid" in sent
    for word in SECRET_WORDS:
        assert word not in sent, f"{word} reached the model"
    assert all(method == "GET" and path.endswith("/facts") for method, path in hub.semantic_calls)


@pytest.mark.parametrize("type_facts", ["answered", "not_answered"])
def test_a_column_kept_from_ai_by_its_namespaced_type_is_kept_back(api, hub, ai_on, monkeypatch, type_facts):
    """``country`` is typed ``crm::place``, which is Restricted. With the type's facts not answered the ledger cannot
    say the type's level, so the column is kept back all the same."""
    from glosslayer.ledger import Proposal

    field = f"field:{hub.root['name']}.sales.orders/"
    _state(
        hub,
        [
            Proposal("type:crm::place", "confidentiality", "restricted"),
            Proposal(f"{field}country", "semantic_type", "crm::place"),
            Proposal(f"{field}country", "description", "SECRETDESC where it ships"),
            Proposal(f"{field}country", "synonyms", ["SECRETSYNcountry"]),
            Proposal(f"{field}country", "label", "SECRETLABELcountry"),
            Proposal(f"{field}country", "role", "category"),
            Proposal(f"{field}id", "synonyms", ["PUBLICSYNid"]),
            Proposal(f"{field}id", "role", "category"),
        ],
    )
    if type_facts == "not_answered":
        for answer in hub.facts.values():
            answer["assertions"] = [a for a in answer["assertions"] if not a["subject"].startswith("type:")]
    orders = _orders_id(hub)
    provider = RecordingProvider(lambda _m: {"no_metric": True, "why": "Nothing fits."})
    monkeypatch.setattr(semantic_routes, "resolve_semantic_provider", lambda *_a, **_k: provider)

    with get_db_context() as db:
        found = read_withheld(db, [orders], 1)
    answered = api.post("/ai/semantic/ask", json={"namespace_id": -hub.sales["id"], "question": "orders by country?"})

    assert found.columns == {orders: frozenset({"country"})} and not found.whole_table(orders), found
    assert answered.status_code == 200, answered.text
    sent = provider.sent
    assert "- order_count:" in sent and "PUBLICSYNid" in sent
    for word in SECRET_WORDS:
        assert word not in sent, f"{word} reached the model"


def test_a_sign_in_to_another_hub_never_matches_the_first_ones_values(api, hub, seeded, ai_on, monkeypatch):
    """Ask keeps a schema's distinct values a while to match the question's words; a sign-in to another hub whose
    rows are numbered alike reads its own."""
    from glosslayer.ledger import Proposal

    from flowfile_core.ai import semantic_ask_service

    def category(fake: SemanticHub) -> list:
        return [Proposal(f"field:{fake.root['name']}.sales.orders/country", "role", "category")]

    _state(hub, category(hub))
    other = SemanticHub({"bo": "b0"})
    other.url = seeded(other)
    assert (_orders_id(other), _model(other)) == (_orders_id(hub), _model(hub)), "both hubs number their rows alike"
    other.facts_of["bo"] = other.answers(category(other))
    shipped = {**e2e.ORDERS, "country": ["ZZ"] * len(e2e.ORDERS["country"])}
    pl.DataFrame(shipped).write_delta(
        f"s3://{_BUCKET}/{other.root['name']}/orders", mode="overwrite", storage_options=e2e.MINIO_OPTIONS
    )
    matched: list[dict] = []
    known_values = semantic_ask_service.Menu.known_values

    def kept(self, *args, **kwargs):
        found = known_values(self, *args, **kwargs)
        matched.append({column: values for (_table, column), values in found.items()})
        return found

    monkeypatch.setattr(semantic_ask_service.Menu, "known_values", kept)
    monkeypatch.setattr(semantic_ask_service, "_known_cache", {})
    provider = RecordingProvider(lambda _m: {"no_metric": True, "why": "Nothing fits."})
    monkeypatch.setattr(semantic_routes, "resolve_semantic_provider", lambda *_a, **_k: provider)
    ask = {"namespace_id": -hub.sales["id"], "question": "orders by country?"}

    assert api.post("/ai/semantic/ask", json=ask).status_code == 200
    _connect(1, other.url, "bo", "b0")
    assert api.post("/ai/semantic/ask", json=ask).status_code == 200

    assert sorted(matched[0]["country"]) == sorted(set(e2e.ORDERS["country"]))
    assert matched[1].get("country") == ["ZZ"], matched


class _NoConnection:
    """The registered remote catalog, with no ``connection`` member (``answers_none`` False) or one answering
    ``None``."""

    def __init__(self, inner, answers_none: bool):
        self._inner, self._answers_none = inner, answers_none

    def __getattr__(self, name):
        if name == "connection":
            if self._answers_none:
                return lambda _user_id: None
            raise AttributeError(name)
        return getattr(self._inner, name)


@pytest.mark.parametrize("answers_none", [False, True], ids=["no_member", "answers_none"])
def test_a_remote_catalog_that_tells_no_connection_keeps_no_ledger(api, hub, monkeypatch, answers_none):
    from flowfile_core.catalog import table_sources

    monkeypatch.setattr(table_sources, "_remote", _NoConnection(table_sources._remote, answers_none))
    orders = _orders_id(hub)

    first = api.post(f"{_model(hub)}/query", json={"metric": "order_count"})
    second = api.post(f"{_model(hub)}/query", json={"metric": "order_count"})
    with get_db_context() as db:
        found = read_withheld(db, [orders], 1)

    assert first.status_code == second.status_code == 200, (first.text, second.text)
    assert first.json()["rows"] == second.json()["rows"] == [[5]]
    assert found.unreadable == frozenset() and not found.whole_table(orders)
    assert _facts_read(hub) == 3, "a ledger loaded without a connection is used once"


def _nothing_stored_here(hub: SemanticHub) -> None:
    from glosslayer.store.base import Query

    from flowfile_core.catalog.semantic import host

    assert host.host().gloss.store.find(Query(namespace=hub.root["name"])) == []
    assert not [key for key in remote._ledgers if key[0] == 1], "the ledger in memory is forgotten after a write"


def test_suggest_on_a_hub_schema_sends_its_proposals_to_the_hub_stated_by_rules(api, hub):
    answered = api.post(f"{_model(hub)}/suggest")

    assert answered.status_code == 200, answered.text
    added, skipped = answered.json()["added"], answered.json()["skipped"]
    assert answered.json()["stats_available"] and added["roles"], answered.json()
    assert skipped["metrics"] == 1, "the hub's revenue, waiting for review, is not proposed again"
    sent = [p for body in hub.proposed for p in body["proposals"]]
    assert {body["stated_by"] for body in hub.proposed} == {"rules"}
    assert len(hub.proposed) == added["roles"] + added["metrics"] + added["joins"], "one proposal per candidate"
    orders = -_orders_id(hub)
    assert {(p["kind"], p["table_id"], p["attribute"]) for p in sent} == {("field", orders, "role")}
    assert all(body["comment"] for body in hub.proposed), "each keeps its evidence"
    _nothing_stored_here(hub)


def _joinable(hub: SemanticHub) -> tuple[int, int]:
    """``customers`` and ``purchases`` in the hub's ``sales``, joinable on ``customer_id``; their ids on the hub."""
    rows = {
        "customers": {"customer_id": [1, 2, 3], "city": ["Utrecht", "Paris", "Paris"]},
        "purchases": {"customer_id": [1, 1, 2, 3, 3], "total": [10, 20, 30, 40, 40]},
    }
    ids = []
    for name, data in rows.items():
        frame, uri = pl.DataFrame(data), f"s3://{_BUCKET}/{hub.root['name']}/{name}"
        frame.write_delta(uri, storage_options=e2e.MINIO_OPTIONS)
        columns = [{"name": c, "dtype": str(t)} for c, t in frame.schema.items()]
        table = hub.seed_table(hub.sales, name, file_path=uri, is_remote_storage=True, schema_columns=columns)
        ids.append(table["id"])
    return ids[0], ids[1]


def _sent_joins(hub: SemanticHub) -> list[tuple]:
    sent = [p for body in hub.proposed for p in body["proposals"] if p["kind"] == "join"]
    return [(p["from_table_id"], p["to_table_id"], p["from_columns"], p["to_columns"]) for p in sent]


@pytest.mark.parametrize("asked_on", ["sales", "root"])
def test_suggest_sends_the_join_of_two_tables_of_a_hub_schema(api, hub, asked_on):
    customers, purchases = _joinable(hub)
    namespace_id = -getattr(hub, asked_on)["id"]

    answered = api.post(f"/catalog/namespaces/{namespace_id}/semantic-model/suggest")

    assert answered.status_code == 200, answered.text
    assert answered.json()["added"]["joins"] == 1
    assert _sent_joins(hub) == [(purchases, customers, ["customer_id"], ["customer_id"])]


def test_draft_keeps_the_ais_words_where_two_tables_of_a_hub_schema_join(api, hub, ai_on, monkeypatch):
    customers, purchases = _joinable(hub)
    provider = RecordingProvider(_draft_answer)
    monkeypatch.setattr(semantic_routes, "resolve_semantic_provider", lambda *_a, **_k: provider)

    answered = api.post("/ai/semantic/draft", json={"namespace_id": -hub.sales["id"]})

    assert answered.status_code == 200, answered.text
    assert _sent_joins(hub) == [(purchases, customers, ["customer_id"], ["customer_id"])]
    assert any((body["stated_by"] or "").startswith("ai:") for body in hub.proposed)


@pytest.mark.parametrize(("readable", "status"), [(False, 404), (True, 403)])
def test_suggest_where_one_may_not_write_tells_no_more_than_reading_the_model_does(api, hub, readable, status):
    hub.sales["can_write"] = False
    if not readable:
        hub.facts.clear()

    answered = api.post(f"{_model(hub)}/suggest")

    assert answered.status_code == status, answered.text
    assert hub.proposed == []


def _draft_answer(messages) -> dict:
    columns = [line[2:].split(" (", 1)[0] for line in messages[-1].content.splitlines() if line.startswith("- ")]
    return {"table": "One row is one order.", "columns": {c: f"About {c}." for c in columns}, "metrics": {}}


def test_draft_on_a_hub_schema_sends_the_ais_words_to_the_hub_and_keeps_back_what_its_facts_keep(
    api, hub, ai_on, monkeypatch
):
    _kept_country(hub)
    provider = RecordingProvider(_draft_answer)
    monkeypatch.setattr(semantic_routes, "resolve_semantic_provider", lambda *_a, **_k: provider)

    answered = api.post("/ai/semantic/draft", json={"namespace_id": -hub.sales["id"]})

    assert answered.status_code == 200, answered.text
    [outcome] = answered.json()["table_outcomes"]
    assert outcome["ok"] and outcome["withheld_columns"] == ["country"], outcome
    worded = [body for body in hub.proposed if body["stated_by"] == "ai:fake/fake-model"]
    described = {(p["kind"], p.get("column"), p["value"]) for body in worded for p in body["proposals"]}
    assert ("table", None, "One row is one order.") in described and ("field", "id", "About id.") in described
    assert not any(p.get("column") == "country" for body in worded for p in body["proposals"])
    assert {body["stated_by"] for body in hub.proposed} <= {"rules", "ai:fake/fake-model"}
    for word in SECRET_WORDS:
        assert word not in provider.sent
    _nothing_stored_here(hub)


def test_an_ai_suggestion_on_a_hub_schema_is_sent_to_the_hub_as_a_typed_proposal(api, hub, ai_on, monkeypatch):
    metric = {"kind": "metric", "table": "orders", "name": "average_amount", "expression": "AVG(amount)"}
    provider = RecordingProvider(lambda _m: {"suggestions": [metric]})
    monkeypatch.setattr(semantic_routes, "resolve_semantic_provider", lambda *_a, **_k: provider)

    answered = api.post("/ai/semantic/suggest", json={"namespace_id": -hub.sales["id"], "request": "an average"})

    assert answered.status_code == 200, answered.text
    [proposed] = answered.json()["proposed"]
    assert proposed["kind"] == "metric" and proposed["fact_ids"], answered.json()
    [body] = hub.proposed
    assert body["stated_by"] == "ai:fake/fake-model" and body["comment"].startswith("Suggested by AI.")
    [sent] = body["proposals"]
    assert (sent["kind"], sent["table_id"], sent["name"], sent["expression"]) == (
        "metric", -_orders_id(hub), "average_amount", "AVG(amount)"
    )  # fmt: skip
    _nothing_stored_here(hub)


def test_the_assistants_words_on_a_hub_table_are_its_facts_without_its_kept_back_column(hub):
    """The assistant's lines for a table asked about (``ask._semantic_facts``) read a hub table's model from its facts:
    its approved description, a column's other names and its approved metric go, the kept-back column and its words
    do not. The ask itself on a hub table is in ``test_hub_assistant_ask.py``; here the lines are read alone."""
    from types import SimpleNamespace

    from glosslayer.ledger import Proposal

    from flowfile_core.assistant import ask

    table = f"dataset:{hub.root['name']}.sales.orders"
    hub.facts.update(hub.answers([*_kept_facts(hub), Proposal(table, "description", "PUBLICDESC one row per order")]))
    orders = _orders_id(hub)
    columns = [(c, str(t)) for c, t in pl.DataFrame(e2e.ORDERS).schema.items()]
    found = ask.TableSource(orders, "orders", table.split(":", 1)[1], -hub.sales["id"], columns)
    source = ask._Source(var="orders", line="", shown={}, table=found)
    user = SimpleNamespace(id=1, is_admin=True)

    ask._list_columns(source, pl.DataFrame(e2e.ORDERS), ask.withheld_columns([orders], user.id), share=False)
    about = ask._semantic_facts(user, [source])

    said = "\n".join([*source.facts, *about.metrics])
    assert source.kept == ["country"] and "PUBLICDESC one row per order" in said and "PUBLICSYNid" in said, said
    assert "order_count" in said
    for word in [*SECRET_WORDS, "country"]:
        assert word not in said, f"{word} reached the assistant's words"


def _accepted_rules(hub: SemanticHub, *rules: dict) -> dict[int, dict]:
    """The hub's facts with ``rules`` accepted on ``amount`` of orders."""
    from glosslayer.ledger import Proposal

    return hub.answers([Proposal(f"field:{hub.root['name']}.sales.orders/amount", "checks", list(rules))])


AT_MOST_30, OVER_15 = {"check": "between", "max": 30}, {"check": "formula", "expression": "[amount] > 15"}


@pytest.mark.parametrize("kept", [True, False], ids=["kept", "not_kept"])
def test_the_accepted_rules_of_a_hub_schema_run_here_and_their_results_go_to_the_hub(api, hub, kept):
    """The counts are the table's on MinIO, read with vended keys; what was found goes to the hub by the hub's own
    table id. A hub that does not keep it leaves the person their answer, with no run id."""
    hub.facts.update(_accepted_rules(hub, AT_MOST_30, OVER_15))
    hub.refuses_results = not kept

    answered = api.post(f"{_model(hub)}/data-rules/run", json={"table_ids": [_orders_id(hub)]})

    assert answered.status_code == 200, answered.text
    [table] = answered.json()["tables"]
    found = {r["rule"]["check"]: (r["passed"], r["failed_rows"], r["total_rows"]) for r in table["results"]}
    assert table["table_id"] == _orders_id(hub) and found == {"between": (False, 2, 5), "formula": (False, 1, 5)}
    assert hub.vend_calls and all(call["read_namespace_ids"] == [hub.sales["id"]] for call in hub.vend_calls)
    results = f"/catalog/namespaces/{hub.sales['id']}/semantic-model/data-rules/results"
    assert hub.semantic_calls[-1] == ("POST", results)
    assert answered.json()["run_id"] == ("hub-run" if kept else None)
    if kept:
        [body] = hub.kept
        [sent] = body["tables"]
        assert sent["table_id"] == -_orders_id(hub)
        assert [(r["column"], r["rule"], r["failed_rows"]) for r in sent["results"]] == [
            ("amount", AT_MOST_30, 2), ("amount", OVER_15, 1)
        ]  # fmt: skip


def test_a_rule_accepted_elsewhere_a_moment_ago_runs(api, hub):
    before = api.post(f"{_model(hub)}/data-rules/run")
    hub.facts.update(_accepted_rules(hub, AT_MOST_30))
    after = api.post(f"{_model(hub)}/data-rules/run")

    assert before.status_code == 200 and before.json() == {"run_id": None, "tables": []}, before.text
    assert [len(t["results"]) for t in after.json()["tables"]] == [1], after.text
    assert len(hub.kept) == 1, "a run with no rule sends nothing"


def _rule(hub: SemanticHub, *rules: dict) -> dict:
    return {
        "kind": "field", "table_id": _orders_id(hub), "column": "amount", "attribute": "checks", "value": list(rules)
    }  # fmt: skip


def test_a_data_rule_of_a_hub_schema_is_checked_here_before_it_is_sent(api, hub):
    wrong = api.post(
        f"{_model(hub)}/proposals",
        json={"proposals": [_rule(hub, {"check": "formula", "expression": "[nope] > 1"})]},
    )
    assert wrong.status_code == 422 and "cannot run on column 'amount'" in wrong.json()["detail"], wrong.text
    assert hub.proposed == []

    right = api.post(f"{_model(hub)}/proposals", json={"proposals": [_rule(hub, OVER_15)]})
    assert right.status_code == 200 and right.json()[0]["status"] == "proposed", right.text
    cleared = api.post(f"{_model(hub)}/proposals", json={"proposals": [_rule(hub)]})
    assert cleared.status_code == 200, cleared.text
    sent = [(body["proposals"][0]["table_id"], body["proposals"][0]["value"]) for body in hub.proposed]
    assert sent == [(-_orders_id(hub), [OVER_15]), (-_orders_id(hub), [])]
    assert hub.proposed[0]["comment"] is None and hub.proposed[0]["stated_by"] is None
    _nothing_stored_here(hub)


def test_a_data_rule_that_cannot_be_checked_here_is_sent_with_a_note(api, hub, monkeypatch):
    from flowfile_core.catalog.semantic import data_rules

    monkeypatch.setattr(data_rules, "untyped_columns", lambda _table: ["amount"])

    sent = api.post(f"{_model(hub)}/proposals", json={"proposals": [_rule(hub, OVER_15)], "comment": "As agreed."})

    assert sent.status_code == 200, sent.text
    assert hub.proposed[0]["comment"] == (
        "Not checked: the catalog stores no type Flowfile knows for amount. As agreed."
    )
