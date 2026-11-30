"""Secrets by name in a sealed vend: which names a step uses, what core asks and keeps of the hub's answer, and what a
step on another server of the hub carries in place of its ``$ffsec$`` ciphertext.

The hub is ``SealingHubCatalog`` behind the hub client's seam (``test_sealed_vend``'s fixtures), sealing each secret
with a ``HubSigner`` to node keys made here. Core never opens a token: the tests open each as the target node would,
with that node's key, from what core's worker backend would send.
"""

import json
import uuid
from types import SimpleNamespace

import polars as pl
import pytest
from pydantic import SecretStr

from flowfile_core.auth.models import Secret, SecretInput
from flowfile_core.configs.node_store import add_to_custom_node_store
from flowfile_core.database import models as db_models
from flowfile_core.database.connection import get_db_context
from flowfile_core.flowfile.database_connection_manager.db_connections import (
    get_all_database_connections_interface,
    store_cloud_connection,
    store_database_connection,
)
from flowfile_core.flowfile.execution import run_secrets
from flowfile_core.flowfile.execution.backends import worker as worker_backend
from flowfile_core.flowfile.execution.payloads import DatabaseReadPayload, KafkaReadPayload, RestApiReadPayload
from flowfile_core.flowfile.flow_graph.builders.connectors import (
    _kafka_consumer_config,
    _step_database_credentials,
    _step_kafka_settings,
)
from flowfile_core.flowfile.node_designer import CustomNodeBase, NodeSettings, SecretSelector, Section
from flowfile_core.flowfile.sources.external_sources.rest_api_source import resolve_auth_secret_encrypted
from flowfile_core.flowfile.user_defined.dispatch import resolve_secret_payload
from flowfile_core.hub_client import client, session, vend
from flowfile_core.hub_client import connections as hub_connections
from flowfile_core.hub_client import secrets as hub_secrets
from flowfile_core.hub_client.client import HubRefused
from flowfile_core.kafka.connection_manager import list_kafka_connections, store_kafka_connection
from flowfile_core.schemas import input_schema
from flowfile_core.schemas.cloud_storage_schemas import FullCloudStorageConnection, FullCloudStorageConnectionInterface
from flowfile_core.schemas.kafka_schemas import KafkaConnectionCreate, KafkaConnectionOut
from flowfile_core.secret_manager import credential_sources
from flowfile_core.secret_manager.secret_manager import store_secret
from shared import sealed as carriers
from shared.kafka.models import KafkaReadSettings
from shared.server_extension import Identity
from shared.tests import toy_server_extension
from tests.hub_client import test_sealed_vend
from tests.hub_client.conftest import HUB_URL, SealingHubCatalog, sign_in_through_hub

store = test_sealed_vend.store
signer = test_sealed_vend.signer
node_keys = test_sealed_vend.node_keys
as_node = test_sealed_vend.as_node
hub = test_sealed_vend.hub

PASSWORD = "hub-only-password"


def open_secret_as(name: str, as_node, value: str) -> str:
    """The secret the sealed string ``value`` holds for the node ``name``, opened as that node."""
    as_node(name)
    return carriers.open_secret(value)


@pytest.fixture
def user_id() -> int:
    with get_db_context() as db:
        return db.query(db_models.User).filter(db_models.User.username == "local_user").one().id


@pytest.fixture
def local_secret(user_id):
    """A secret of ``local_user``'s on this server only; removed afterwards."""
    name = f"local_{uuid.uuid4().hex[:8]}"
    with get_db_context() as db:
        store_secret(db, SecretInput(name=name, value=SecretStr("local-value")), user_id)
    yield name
    with get_db_context() as db:
        db.query(db_models.Secret).filter(db_models.Secret.name == name).delete()
        db.commit()


@pytest.fixture
def stored_connections(user_id):
    """A stored database connection and a Kafka connection with SASL and SSL secrets; removed afterwards."""
    suffix = uuid.uuid4().hex[:8]
    database, kafka = f"warehouse_{suffix}", f"events_{suffix}"
    with get_db_context() as db:
        store_database_connection(
            db,
            input_schema.FullDatabaseConnection(
                connection_name=database, username="u", password=SecretStr("pw"), host="db", port=5432, database="d"
            ),
            user_id,
        )
        row = store_kafka_connection(
            db,
            KafkaConnectionCreate(
                connection_name=kafka,
                bootstrap_servers="broker:9092",
                security_protocol="SASL_SSL",
                sasl_mechanism="PLAIN",
                sasl_username="svc",
                sasl_password=SecretStr("sasl-pw"),
                ssl_key_pem=SecretStr("-----KEY-----"),
            ),
            user_id,
        )
    yield database, kafka, row.id
    with get_db_context() as db:
        db.query(db_models.DatabaseConnection).filter(db_models.DatabaseConnection.connection_name == database).delete()
        db.query(db_models.KafkaConnection).filter(db_models.KafkaConnection.connection_name == kafka).delete()
        db.query(db_models.Secret).filter(db_models.Secret.name.in_([database, *kafka_names(kafka)])).delete()
        db.commit()


def kafka_names(connection: str) -> tuple[str, str]:
    return f"kafka_{connection}_sasl", f"kafka_{connection}_ssl_key"


class Step:
    """A node as ``run_secrets.names_for`` reads it: its settings and its type."""

    def __init__(self, setting_input, node_type: str = ""):
        self.setting_input = setting_input
        self.node_type = node_type


def inline_reader(user_id: int, password_ref: str) -> input_schema.NodeDatabaseReader:
    connection = input_schema.DatabaseConnection(
        database_type="postgresql",
        username="testuser",
        host="db",
        port=5433,
        database="testdb",
        password_ref=password_ref,
    )
    return input_schema.NodeDatabaseReader(
        flow_id=1,
        node_id=1,
        user_id=user_id,
        database_settings=input_schema.DatabaseSettings(
            database_connection=connection, schema_name="public", table_name="movies"
        ),
    )


def rest_reader(user_id: int, secret_name: str) -> input_schema.NodeRestApiReader:
    return input_schema.NodeRestApiReader(
        flow_id=1,
        node_id=3,
        user_id=user_id,
        rest_api_settings=input_schema.RestApiSettings(
            url="http://api.example/people",
            auth=input_schema.RestApiAuthSettings(auth_type="bearer", secret_name=secret_name),
        ),
    )


class SecretNode(CustomNodeBase):
    node_name: str = "Sealed secret user"
    number_of_inputs: int = 1
    number_of_outputs: int = 1
    settings_schema: NodeSettings = NodeSettings(config=Section(title="Auth", api_key=SecretSelector(label="Key")))

    def process(self, *inputs: pl.LazyFrame) -> pl.LazyFrame:
        return inputs[0]


def test_each_kind_names_its_secrets(user_id, local_secret, stored_connections):
    database, kafka, kafka_id = stored_connections
    add_to_custom_node_store(SecretNode)
    reference = input_schema.NodeDatabaseReader(
        flow_id=1,
        node_id=2,
        user_id=user_id,
        database_settings=input_schema.DatabaseSettings(
            connection_mode="reference", database_connection_name=database, table_name="movies"
        ),
    )
    source = input_schema.NodeKafkaSource(
        flow_id=1,
        node_id=4,
        user_id=user_id,
        kafka_settings=input_schema.KafkaSourceSettings(kafka_connection_id=kafka_id),
    )
    custom = input_schema.UserDefinedNode(
        flow_id=1, node_id=5, user_id=user_id, settings={"config": {"api_key": "hub_api_key"}}, is_user_defined=True
    )

    assert run_secrets.names_for(Step(inline_reader(user_id, local_secret))) == [local_secret]
    assert run_secrets.names_for(Step(inline_reader(user_id, "on_the_hub"))) == ["on_the_hub"]
    assert run_secrets.names_for(Step(reference)) == [database]
    assert run_secrets.names_for(Step(source)) == list(kafka_names(kafka))
    assert run_secrets.names_for(Step(rest_reader(user_id, local_secret))) == [local_secret]
    assert run_secrets.names_for(Step(custom, SecretNode().item)) == ["hub_api_key"]
    assert run_secrets.names_for(Step(input_schema.NodeRecordCount(flow_id=1, node_id=6, user_id=user_id))) == []


def test_the_vend_asks_the_names_and_each_target_opens_its_own_secret(hub, as_node):
    hub.secret_values = {"warehouse": PASSWORD, "api": "tok-1"}

    run_vend = vend.request(1, "run-s", set(), set(), targets=["team", "worker"], secrets=["warehouse", "api"])

    [body] = hub.vend_calls
    assert (body["targets"], body["secrets"]) == (["team", "worker"], ["warehouse", "api"])
    assert PASSWORD not in repr(run_vend)
    sealed = run_vend.sealed_secrets(["warehouse", "unknown"])
    assert set(sealed) == {"warehouse"} and PASSWORD not in sealed["warehouse"]
    for name in ("team", "worker"):
        assert open_secret_as(name, as_node, sealed["warehouse"]) == PASSWORD


def test_a_vend_without_names_asks_none(hub):
    run_vend = vend.request(1, "run-a", set(), set(), targets=["worker"])

    assert "secrets" not in hub.vend_calls[0] and run_vend.secrets == {}


def test_names_without_targets_are_the_hubs_422(hub):
    with pytest.raises(LookupError, match="Secrets are vended only sealed to the servers that run the step"):
        vend.request(1, "run-n", set(), set(), secrets=["warehouse"])


def test_a_name_the_hub_refuses_ends_the_vend_with_its_sentence(hub):
    with pytest.raises(LookupError) as refused:
        vend.request(1, "run-r", set(), set(), targets=["worker"], secrets=["nowhere"])

    assert str(refused.value).startswith("You have no secret named nowhere on the hub")


def test_a_hub_that_answers_names_without_their_secrets_is_refused(hub, monkeypatch):
    def forgetful(body):
        return SealingHubCatalog._vend(hub, {**body, "secrets": []})

    hub.secret_values = {"warehouse": PASSWORD}
    monkeypatch.setattr(hub, "_vend", forgetful)

    with pytest.raises(HubRefused, match="did not answer /hub/vend as a Flowfile hub does"):
        client.vend(
            HUB_URL,
            client.sign_in(HUB_URL, "ana", "s3cret")["access_token"],
            "r",
            [],
            [],
            targets=["worker"],
            secrets=["warehouse"],
        )


@pytest.fixture
def sealed_for_worker(hub):
    """The run's vend of the secrets the tests name, sealed to ``worker``."""

    def seal(**values: str) -> dict[str, str]:
        hub.secret_values = dict(values)
        return vend.request(1, "run-w", set(), set(), targets=["worker"], secrets=list(values)).sealed_secrets(values)

    return seal


def test_a_database_step_carries_the_sealed_password_which_opens_where_it_runs(
    user_id, sealed_for_worker, as_node
):
    settings = inline_reader(user_id, "on_the_hub")
    sealed = sealed_for_worker(on_the_hub=PASSWORD)

    def resolved():
        raise AssertionError("a password the hub sealed is not looked up here")

    with pytest.raises(ValueError, match="on_the_hub is a hub secret, which only a hub server opens"):
        _step_database_credentials(settings.database_settings, user_id, resolved)
    with run_secrets.use_sealed(sealed):
        connection, password = _step_database_credentials(settings.database_settings, user_id, resolved)
    read = DatabaseReadPayload(
        flow_id=1, node_id=1, settings=settings, connection=connection, encrypted_password=password, cancel_check=bool
    )
    wire = worker_backend._database_read_settings(read).model_dump(mode="json")

    assert "$ffsec$" not in json.dumps(wire) and PASSWORD not in json.dumps(wire)
    assert connection is settings.database_settings.database_connection
    assert open_secret_as("worker", as_node, wire["connection"]["password"]) == PASSWORD


def test_a_kafka_step_carries_its_connections_secrets_sealed_and_core_keeps_its_own_to_commit(
    hub, user_id, stored_connections, sealed_for_worker, as_node
):
    _, kafka, kafka_id = stored_connections
    sasl, ssl_key = kafka_names(kafka)
    on_hub = f"hub_{kafka}"
    ref = ("kafka", on_hub)
    hub.stored_connections[ref] = (
        {
            "bootstrap_servers": "broker:9092",
            "security_protocol": "SASL_SSL",
            "sasl_mechanism": "PLAIN",
            "sasl_username": "svc",
            "sasl_password": "hub-sasl",
            "ssl_key_pem": "hub-key",
        },
        ("sasl_password", "ssl_key_pem"),
    )
    run_vend = vend.request(1, "run-k", set(), set(), targets=["worker"], connections=[ref])
    own = input_schema.KafkaSourceSettings(kafka_connection_id=kafka_id, kafka_connection_name=kafka)
    source = input_schema.KafkaSourceSettings(kafka_connection_name=on_hub)
    stored = KafkaReadSettings(
        bootstrap_servers="broker:9092", topic="t", sasl_password="$ffsec$1$1$core", ssl_key_pem="$ffsec$1$1$key"
    )

    with pytest.raises(ValueError, match=f"{on_hub} is a hub connection, which only a hub server opens"):
        _step_kafka_settings(stored, source, user_id)
    with run_secrets.use_sealed(
        sealed_for_worker(**{sasl: "own-sasl", ssl_key: "own-key"}),
        run_vend.sealed_connections([ref]),
        run_vend.secret_fields([ref]),
    ):
        assert _step_kafka_settings(stored, own, user_id) is stored
        carried = _step_kafka_settings(stored, source, user_id)
    read = KafkaReadPayload(flow_id=1, node_id=4, settings=carried, read_kafka_source=lambda *a, **k: None)
    wire = worker_backend._kafka_read_settings(read).model_dump(mode="json")

    assert "$ffsec$" not in json.dumps(wire) and stored.sasl_password == "$ffsec$1$1$core"
    sent = KafkaReadSettings.model_validate(wire)
    opened = [
        open_secret_as("worker", as_node, v) for v in (sent.sasl_password, sent.ssl_key_pem)
    ]
    assert opened == ["hub-sasl", "hub-key"]


def test_a_rest_step_carries_its_sealed_auth_secret_which_opens_where_it_runs(
    user_id, local_secret, sealed_for_worker, as_node
):
    node = rest_reader(user_id, local_secret)
    auth = node.rest_api_settings.auth
    sealed = sealed_for_worker(**{local_secret: "hub-token"})

    assert resolve_auth_secret_encrypted(auth, user_id).startswith("$ffsec$")
    with run_secrets.use_sealed(sealed):
        carried = run_secrets.sealed(auth.secret_name)
    wire = worker_backend._rest_api_read_settings(
        RestApiReadPayload(settings=node, encrypted_secret=carried, flow_id=1, node_id=3)
    )

    assert "$ffsec$" not in json.dumps(wire.model_dump(mode="json"))
    assert open_secret_as("worker", as_node, wire.auth.bearer_token_encrypted) == "hub-token"


def test_a_custom_step_carries_its_selected_secrets_sealed_and_needs_none_here(
    user_id, local_secret, sealed_for_worker, as_node
):
    node = SecretNode.from_settings({"config": {"api_key": "hub_api_key"}})
    sealed = sealed_for_worker(hub_api_key="hub-key")

    with pytest.raises(ValueError, match="not found for this user"):
        resolve_secret_payload(SecretNode.from_settings({"config": {"api_key": "nowhere"}}), user_id)
    with pytest.raises(ValueError, match="hub_api_key is a hub secret, which only a hub server opens"):
        resolve_secret_payload(node, user_id)
    with run_secrets.use_sealed(sealed):
        carried = resolve_secret_payload(node, user_id)

    assert set(carried) == {"hub_api_key"} and "$ffsec$" not in carried["hub_api_key"]
    assert open_secret_as("worker", as_node, carried["hub_api_key"]) == "hub-key"
    mine = SecretNode.from_settings({"config": {"api_key": local_secret}})
    assert resolve_secret_payload(mine, user_id)[local_secret].startswith("$ffsec$")


def test_rows_the_hub_lists_are_marked_hub_and_the_machines_own_local(hub, user_id, local_secret, stored_connections):
    database, kafka, _ = stored_connections
    hub.secret_values["hub_token"] = "v"
    now = "2026-01-01T00:00:00"
    hub.stored_connections[("cloud", "lake")] = ({"storage_type": "s3", "auth_method": "access_key"}, ())
    hub.stored_connections[("kafka", "stream")] = (
        {"bootstrap_servers": "b:9092", "security_protocol": "PLAINTEXT", "created_at": now, "updated_at": now},
        (),
    )
    hub.stored_connections[("database", "dwh")] = ({"username": "u"}, ())
    listed = [Secret.model_validate({"user_id": "hub", **row}) for row in hub_secrets.hub_rows(1)]
    models = {
        "cloud": FullCloudStorageConnectionInterface,
        "kafka": KafkaConnectionOut,
        "database": input_schema.FullDatabaseConnectionInterface,
    }
    for kind, model in models.items():
        listed += [model.model_validate(row) for row in hub_connections.hub_rows(1, kind)]
    with get_db_context() as db:
        row = db.query(db_models.Secret).filter(db_models.Secret.name == local_secret).one()
        own = [Secret(name=row.name, user_id=str(row.user_id), id=row.id)]
        own += [c for c in get_all_database_connections_interface(db, user_id) if c.connection_name == database]
        own += [c for c in list_kafka_connections(db, user_id) if c.connection_name == kafka]

    assert len(listed) == 4 and all(row.source == "hub" and row.id < 0 for row in listed)
    assert len(own) == 3 and all(row.source == "local" for row in own)


def iceberg_node(user_id: int, token_secret: str | None, *, writer: bool = False):
    """A cloud storage reader (or writer) on an Iceberg table whose catalog signs in with the stored secret named
    ``token_secret``, as a flow built in Python or opened from a file has it."""
    from flowfile_core.schemas import cloud_storage_schemas as cloud_ss

    catalog = cloud_ss.IcebergCatalogSettings(
        uri="http://catalog.example/api/catalog", warehouse="lake", token_secret=token_secret
    )
    if writer:
        return input_schema.NodeCloudStorageWriter(
            flow_id=1, node_id=8, user_id=user_id, depending_on_id=7,
            cloud_storage_settings=cloud_ss.CloudStorageWriteSettings(
                resource_path="sales.orders", file_format="iceberg", write_mode="overwrite", iceberg_catalog=catalog
            ),
        )
    return input_schema.NodeCloudStorageReader(
        flow_id=1, node_id=7, user_id=user_id,
        cloud_storage_settings=cloud_ss.CloudStorageReadSettings(
            resource_path="sales.orders", file_format="iceberg", iceberg_catalog=catalog
        ),
    )



def test_an_iceberg_nodes_hub_sign_in_moves_and_vends_nothing_and_a_local_one_runs_as_before(
    hub, user_id, local_secret
):
    """A hub secret cannot sign in to an Iceberg catalog yet (a sealed value is no ``$ffsec$`` ciphertext, which
    ``IcebergTableRef`` takes), so its name is asked of no vend and the step is moved to no hub server; the reader and
    the writer are refused in one sentence where their table is named. A secret stored here is resolved to its
    ciphertext as before."""
    from flowfile_core.flowfile.flow_graph.cloud import _iceberg_table_ref

    hub.secret_values = {"on_the_hub": "hub-token"}
    reader, writer = iceberg_node(user_id, "on_the_hub"), iceberg_node(user_id, "on_the_hub", writer=True)
    mine = iceberg_node(user_id, local_secret)

    assert run_secrets.is_provider_secret(user_id, "on_the_hub")
    assert [run_secrets.names_for(Step(node)) for node in (reader, writer, mine)] == [[], [], []]
    assert [run_secrets.provider_secret_names(Step(node)) for node in (reader, writer)] == [[], []]
    assert [run_secrets.connections_for(Step(node)) for node in (reader, writer)] == [[], []]
    said = []
    for node, writes in ((reader, False), (writer, True)):
        with pytest.raises(ValueError) as refused:
            _iceberg_table_ref(node.cloud_storage_settings, user_id, writes=writes)
        said.append(str(refused.value))
    assert said == [
        "A secret your hub keeps, 'on_the_hub', cannot sign in to an Iceberg catalog yet; store the token as a"
        " secret of your own in this Flowfile."
    ] * 2
    with get_db_context() as db:
        stored = db.query(db_models.Secret).filter(db_models.Secret.name == local_secret).one().encrypted_value
    resolved = _iceberg_table_ref(mine.cloud_storage_settings, user_id).token
    ciphertext, its_own = resolved.startswith("$ffsec$"), resolved == stored
    assert (ciphertext, its_own) == (True, True)


def join(monkeypatch) -> None:
    """Make this process a server joined with keys of its own."""
    own = Identity(name="worker", url=None, issuer=None, joined=True)
    toy_server_extension.use(monkeypatch, SimpleNamespace(identity=lambda: own))


@pytest.fixture
def own_cloud(user_id):
    """A cloud storage connection of ``local_user``'s on this server only, holding no secret; removed afterwards."""
    name = f"lake_{uuid.uuid4().hex[:8]}"
    with get_db_context() as db:
        connection = FullCloudStorageConnection(
            connection_name=name, storage_type="s3", auth_method="access_key", aws_access_key_id="k"
        )
        store_cloud_connection(db, connection, user_id)
    yield name
    with get_db_context() as db:
        db.query(db_models.CloudStorageConnection).filter_by(connection_name=name).delete()
        db.commit()


def connection_steps(user_id: int, cloud: str, database: str, kafka: str) -> list[Step]:
    """A cloud storage reader, a database reader by reference and a Kafka source by name, naming these connections."""
    read = input_schema.CloudStorageReadSettings(resource_path="s3://lake/orders.parquet", connection_name=cloud)
    by_reference = input_schema.DatabaseSettings(
        connection_mode="reference", database_connection_name=database, table_name="movies"
    )
    by_name = input_schema.KafkaSourceSettings(kafka_connection_name=kafka)
    return [
        Step(input_schema.NodeCloudStorageReader(flow_id=1, node_id=1, user_id=user_id, cloud_storage_settings=read)),
        Step(input_schema.NodeDatabaseReader(flow_id=1, node_id=2, user_id=user_id, database_settings=by_reference)),
        Step(input_schema.NodeKafkaSource(flow_id=1, node_id=3, user_id=user_id, kafka_settings=by_name)),
    ]


def test_on_a_joined_server_a_name_the_hub_does_not_list_is_asked_of_it_for_a_person_signed_in_through_it(
    hub, user_id, monkeypatch
):
    join(monkeypatch)
    sign_in_through_hub(hub, user_id)

    assert credential_sources.decides(user_id) is True
    assert [run_secrets.connections_for(step) for step in connection_steps(user_id, *["nowhere"] * 3)] == [
        [("cloud", "nowhere")],
        [("database", "nowhere")],
        [("kafka", "nowhere")],
    ]


def test_on_a_connected_desktop_only_a_name_the_hub_lists_is_asked_of_it(hub, user_id):
    hub.stored_connections[("cloud", "lake")] = ({"storage_type": "s3", "auth_method": "access_key"}, ())

    assert credential_sources.decides(user_id) is False
    assert [run_secrets.connections_for(step) for step in connection_steps(user_id, *["nowhere"] * 3)] == [[]] * 3
    assert run_secrets.connections_for(connection_steps(user_id, "lake", "x", "x")[0]) == [("cloud", "lake")]


@pytest.mark.parametrize(
    "where", ["desktop", "joined server, no session", "joined server, a desktop's session", "joined server, no source"]
)
def test_a_name_nothing_lists_is_asked_of_no_one_where_the_hub_does_not_decide(hub, user_id, monkeypatch, where):
    if where != "desktop":
        join(monkeypatch)
    if where == "joined server, no source":
        sign_in_through_hub(hub, user_id)
        monkeypatch.setattr(credential_sources, "_source", None)
    elif where == "joined server, a desktop's session":
        assert session.load(user_id).get("kind") is None
    else:
        session.clear(user_id)

    assert credential_sources.decides(user_id) is False
    assert [run_secrets.connections_for(step) for step in connection_steps(user_id, *["nowhere"] * 3)] == [[]] * 3


def test_on_a_joined_server_a_name_of_the_machine_s_own_is_asked_of_no_one(
    hub, user_id, stored_connections, own_cloud, monkeypatch
):
    database, kafka, _ = stored_connections
    join(monkeypatch)
    sign_in_through_hub(hub, user_id)

    assert [run_secrets.connections_for(step) for step in connection_steps(user_id, own_cloud, database, kafka)] == [
        []
    ] * 3


def test_on_a_joined_server_a_kafka_source_whose_own_connection_was_renamed_is_asked_of_no_one(
    hub, user_id, stored_connections, monkeypatch
):
    """The builder takes the id's connection when the saved name resolves nowhere; an id of none here is asked."""
    _, _, kafka_id = stored_connections
    renamed = input_schema.KafkaSourceSettings(kafka_connection_id=kafka_id, kafka_connection_name="name_it_had")
    elsewhere = input_schema.KafkaSourceSettings(kafka_connection_id=kafka_id + 10_000, kafka_connection_name="gone")
    join(monkeypatch)
    sign_in_through_hub(hub, user_id)

    steps = [
        Step(input_schema.NodeKafkaSource(flow_id=1, node_id=3, user_id=user_id, kafka_settings=settings))
        for settings in (renamed, elsewhere)
    ]
    assert _kafka_consumer_config(renamed, user_id)["bootstrap.servers"] == "broker:9092"
    assert [run_secrets.connections_for(step) for step in steps] == [[], [("kafka", "gone")]]


def writer_steps(user_id: int, cloud: str, database: str) -> list[Step]:
    """A cloud storage writer and a database writer by reference, naming these connections."""
    write = input_schema.CloudStorageWriteSettings(resource_path="s3://lake/out.parquet", connection_name=cloud)
    by_reference = input_schema.DatabaseWriteSettings(
        connection_mode="reference", database_connection_name=database, table_name="out"
    )
    return [
        Step(input_schema.NodeCloudStorageWriter(flow_id=1, node_id=4, user_id=user_id, cloud_storage_settings=write)),
        Step(
            input_schema.NodeDatabaseWriter(
                flow_id=1, node_id=5, user_id=user_id, database_write_settings=by_reference
            )
        ),
    ]


def test_where_the_hub_decides_a_writer_s_name_is_asked_of_it_and_a_step_naming_no_connection_is_not(
    hub, user_id, monkeypatch
):
    join(monkeypatch)
    sign_in_through_hub(hub, user_id)
    no_name = connection_steps(user_id, None, "x", "x")[0]

    assert [run_secrets.connections_for(step) for step in writer_steps(user_id, "nowhere", "nowhere")] == [
        [("cloud", "nowhere")],
        [("database", "nowhere")],
    ]
    assert run_secrets.connections_for(no_name) == []
    assert run_secrets.connections_for(Step(inline_reader(user_id, "on_the_hub"))) == []


def test_a_source_without_decides_names_a_connection_it_lists_and_decides_nothing(hub, user_id, monkeypatch):
    join(monkeypatch)
    sign_in_through_hub(hub, user_id)
    hub.stored_connections[("cloud", "lake")] = ({"storage_type": "s3", "auth_method": "access_key"}, ())
    listing = credential_sources.source()
    older = SimpleNamespace(secret_rows=listing.secret_rows, connection_rows=listing.connection_rows)
    monkeypatch.setattr(credential_sources, "_source", older)

    assert credential_sources.decides(user_id) is False
    assert [run_secrets.connections_for(step) for step in connection_steps(user_id, "lake", "nowhere", "nowhere")] == [
        [("cloud", "lake")],
        [],
        [],
    ]
