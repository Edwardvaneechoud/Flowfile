"""A vend with targets: what core asks, what it keeps of the hub's sealed answer, and what it hands a worker.

The hub is ``SealingHubCatalog`` behind the hub client's seam. Core never opens a token for another node: the tests
open them as each target node would, through the server extension that node runs with. Here the hub is a stand-in
that seals nothing and the node one that reads its tokens (``StandInSigner``, ``StandInNode``); a suite that holds a
hub's node package runs these tests again with a hub that seals and nodes that open with keys of their own, by
giving its own ``signer``, ``node_keys`` and ``as_node``.
"""

import polars as pl
import pytest

from flowfile_core.hub_client import client, session, vend
from flowfile_core.hub_client.client import HubRefused
from shared import sealed as carriers
from shared.tests import toy_server_extension
from tests.hub_client import conftest as hub_conftest
from tests.hub_client.conftest import HUB_URL, SealingHubCatalog, StandInNode, StandInSigner

store = hub_conftest.store

OPTIONS = {
    "aws_region": "eu-west-1",
    "aws_access_key_id": "AKIAHUBVENDED",
    "aws_secret_access_key": "vended-secret-key",
    "endpoint_url": "http://minio.example.test:9000",
    "aws_allow_http": "true",
}
COLUMNS = {"id": pl.Int64, "name": pl.String}


@pytest.fixture
def signer():
    signer = StandInSigner()
    yield signer
    signer.close()


@pytest.fixture
def node_keys() -> dict[str, dict]:
    """The public encryption key the hub holds of each of the nodes ``team`` and ``worker``."""
    return {name: {"kty": "OKP", "crv": "X25519", "kid": f"{name}-enc"} for name in ("team", "worker")}


@pytest.fixture
def as_node(node_keys, monkeypatch):
    """``as_node(name)`` makes this process the node ``name``, as the server that opens a token is."""

    def become(name: str) -> None:
        toy_server_extension.use(monkeypatch, StandInNode(name, node_keys[name]))

    return become


@pytest.fixture
def hub(signer, node_keys, monkeypatch, store) -> SealingHubCatalog:
    fake = SealingHubCatalog(signer, issuer=signer.url)
    monkeypatch.setattr(client, "_module_http", fake.http())
    sales = fake.seed_catalog("sales", storage_uri="s3://acme/sales")
    raw = fake.seed_schema(sales, "raw")
    fake.vend_options["s3://acme/sales"] = dict(OPTIONS)
    fake.vend_options["s3://acme/exchange"] = dict(OPTIONS)
    fake.exchange_store = {"uri": "s3://acme/exchange", "connection": "org-exchange", "max_rows": None}
    fake.grants[raw["id"]] = "manage"
    fake.raw = "sales.raw"
    fake.raw_id = raw["id"]
    fake.enc_keys = dict(node_keys)
    tokens = client.sign_in(HUB_URL, "ana", "s3cret")
    session.save(1, {"hub_url": HUB_URL, "refresh_token": tokens["refresh_token"]})
    return fake


def test_the_vend_body_names_targets_and_the_exchange_only_when_asked(hub):
    vend.request(1, "run-a", set(), {hub.raw})
    vend.request(1, "run-b", set(), {hub.raw}, targets=["worker", "team", "worker"], exchange=True)

    first, second = hub.vend_calls
    assert "targets" not in first and "exchange" not in first
    assert (second["targets"], second["exchange"]) == (["worker", "team"], True)


def test_a_vend_without_targets_keeps_its_options_and_no_seal(hub):
    run_vend = vend.request(1, "run-a", set(), {hub.raw})

    assert not run_vend.sealed and run_vend.targets == ()
    [credential] = run_vend.credentials
    assert credential.storage_options == OPTIONS and credential.sealed == {}
    with pytest.raises(LookupError, match="sealed this run no credential"):
        run_vend.sealed_credential("s3://acme/sales/raw/t")


def test_a_sealed_vend_holds_no_option_and_each_target_opens_its_own_token(hub, as_node):
    run_vend = vend.request(1, "run-s", set(), {hub.raw}, targets=["team", "worker"], exchange=True)

    assert run_vend.sealed and run_vend.targets == ("team", "worker")
    assert all(credential.storage_options == {} for credential in run_vend.credentials)
    table = run_vend.sealed_credential("s3://acme/sales/raw/orders")
    exchange = run_vend.sealed_credential("s3://acme/exchange/7/run-s/1-output-0-2.parquet")
    assert (table.base_uri, exchange.base_uri) == ("s3://acme/sales", "s3://acme/exchange")
    assert "vended-secret-key" not in repr(table) + repr(run_vend)
    for name in ("team", "worker"):
        as_node(name)
        assert carriers.sealed_storage_options(exchange.sealed) == OPTIONS


def test_a_sealed_writes_connection_and_reads_plan_carry_the_map_and_no_secret(hub):
    run_vend = vend.request(1, "run-s", {hub.raw}, {hub.raw}, targets=["worker"])

    connection = run_vend.worker_connection("s3://acme/sales/raw/orders_1", user_id=1)
    plan = run_vend.scan_delta("s3://acme/sales/raw/orders_1", 1, COLUMNS).serialize()

    assert (connection.storage_type, connection.auth_method) == ("s3", "access_key")
    assert set(connection.sealed) == {"worker"}
    assert connection.aws_access_key_id is None and connection.aws_secret_access_key is None
    assert b"vended-secret-key" not in plan and b"AKIAHUBVENDED" not in plan


@pytest.mark.parametrize("joined", [True, False], ids=["joined server", "desktop"])
def test_hub_tables_on_the_runs_own_worker_are_sealed_to_a_joined_server_and_not_on_a_desktop(monkeypatch, joined):
    from types import SimpleNamespace

    from flowfile_core.configs import exchange_config
    from flowfile_core.flowfile.execution.exchange import ExchangeRun
    from shared.server_extension import Identity
    from tests.flowfile.execution.graph_helpers import input_then_sort, make_graph, ranks

    monkeypatch.delenv(exchange_config.URI_VAR, raising=False)
    if joined:
        own = Identity(name="team", url=None, issuer=None, joined=True)
        toy_server_extension.use(monkeypatch, SimpleNamespace(identity=lambda: own))
    graph = input_then_sort(make_graph(9871, execution_location="worker"), ranks(3), "rank")
    try:
        nodes = graph.nodes
        assert graph._seal_targets(nodes, nodes, ExchangeRun(graph.flow_id, "run-1")) == (
            (("team",), False, nodes) if joined else ((), False, [])
        )
    finally:
        graph.close_flow()


def test_a_hub_that_answers_targets_without_sealing_to_them_is_refused(hub, monkeypatch):
    def unsealed(body):
        response = SealingHubCatalog._vend(hub, {**body, "targets": []})
        return response

    monkeypatch.setattr(hub, "_vend", unsealed)

    with pytest.raises(HubRefused, match="did not answer /hub/vend as a Flowfile hub does"):
        client.vend(
            HUB_URL, client.sign_in(HUB_URL, "ana", "s3cret")["access_token"], "r", [], [hub.raw_id], targets=["x"]
        )


@pytest.mark.parametrize(
    ("refused", "status", "sentence"),
    [
        (None, 422, "The server nowhere has no keys on this hub"),
        ("worker", 403, "You may not run on the server worker"),
    ],
    ids=["no keys", "may not run"],
)
def test_a_target_the_hub_refuses_ends_the_vend_with_its_sentence(hub, refused, status, sentence):
    if refused:
        hub.refused_nodes.add(refused)

    with pytest.raises(LookupError) as raised:
        vend.request(1, "run-r", set(), {hub.raw}, targets=[refused or "nowhere"])

    assert str(raised.value) == sentence
    assert raised.value.__cause__.status == status
