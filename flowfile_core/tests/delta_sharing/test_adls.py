"""Tables in a catalog on Azure Data Lake: a read-only SAS per file from the account key, never the connection's SAS."""

from __future__ import annotations

import datetime as dt
import uuid
from urllib.parse import parse_qs, urlsplit

import httpx
import polars as pl
import pytest
from pydantic import SecretStr

from flowfile_core.catalog.repository import SQLAlchemyCatalogRepository
from flowfile_core.catalog.services.namespaces import NamespaceService
from flowfile_core.catalog.storage_backend import CatalogStorageTarget
from flowfile_core.database import models as db_models
from flowfile_core.database.connection import get_db_context
from flowfile_core.delta_sharing import eligibility, presign
from flowfile_core.flowfile.database_connection_manager.db_connections import (
    delete_cloud_connection,
    store_cloud_connection,
    update_cloud_connection,
)
from flowfile_core.schemas.cloud_storage_schemas import (
    FullCloudStorageConnection,
    FullCloudStorageConnectionWorkerInterface,
)
from test_utils.azurite.fixtures import (
    AZURITE_ACCOUNT_KEY,
    AZURITE_ACCOUNT_NAME,
    AZURITE_BLOB_PORT,
    AZURITE_HOST,
    get_blob_service_client,
    is_azurite_available,
)
from tests.delta_sharing.helpers import BASE, file_entries, read_shared_frame

CONTAINER = "test-container"
TABLES_URI = f"az://{CONTAINER}/delta-sharing"
CONNECTION_SAS = "sv=2024-11-04&ss=b&srt=sco&sp=rwdlac&se=2099-01-01T00:00:00Z&sig=connection-token"
AZURITE_OPTIONS = {
    "account_name": AZURITE_ACCOUNT_NAME,
    "account_key": AZURITE_ACCOUNT_KEY,
    "azure_storage_use_emulator": "true",
    "azure_storage_allow_http": "true",
    "azure_storage_endpoint": f"http://{AZURITE_HOST}:{AZURITE_BLOB_PORT}/{AZURITE_ACCOUNT_NAME}",
}


@pytest.fixture(autouse=True)
def _no_env_catalog_storage(monkeypatch):
    monkeypatch.delenv("FLOWFILE_CATALOG_STORAGE_URI", raising=False)
    monkeypatch.delenv("FLOWFILE_CATALOG_STORAGE_CONNECTION", raising=False)


def _connection(name: str, auth_method: str) -> FullCloudStorageConnection:
    secret = (
        {"azure_account_key": SecretStr(AZURITE_ACCOUNT_KEY)}
        if auth_method == "access_key"
        else {"azure_sas_token": SecretStr(CONNECTION_SAS)}
    )
    return FullCloudStorageConnection(
        connection_name=name,
        storage_type="adls",
        auth_method=auth_method,
        azure_account_name=AZURITE_ACCOUNT_NAME,
        endpoint_url=f"http://{AZURITE_HOST}:{AZURITE_BLOB_PORT}",
        **secret,
    )


@pytest.fixture
def adls():
    """``adls.connection(auth_method, owner)`` stores a connection; ``adls.schema(name, owner)`` a schema behind it."""

    class _Adls:
        def __init__(self) -> None:
            self.namespaces: list[int] = []
            self.connections: list[tuple[str, int]] = []

        def connection(self, auth_method: str, owner_id: int) -> str:
            name = f"ds-adls-{uuid.uuid4().hex[:6]}"
            with get_db_context() as db:
                store_cloud_connection(db, _connection(name, auth_method), user_id=owner_id)
                db.commit()
            self.connections.append((name, owner_id))
            return name

        def schema(self, connection_name: str, owner_id: int) -> tuple[int, int]:
            with get_db_context() as db:
                svc = NamespaceService(SQLAlchemyCatalogRepository(db))
                root = svc.create_namespace(
                    f"DSAdls_{uuid.uuid4().hex[:6]}",
                    owner_id,
                    storage_uri=TABLES_URI,
                    storage_connection_name=connection_name,
                )
                schema = svc.create_namespace("lake", owner_id, parent_id=root.id)
                ids = (root.id, schema.id)
            self.namespaces += list(ids)
            return ids

        def switch_to_sas(self, connection_name: str, owner_id: int) -> None:
            """Edit the connection in place, as its form does, to sign in with a SAS token."""
            with get_db_context() as db:
                update_cloud_connection(db, _connection(connection_name, "sas_token"), user_id=owner_id)
                db.commit()

    made = _Adls()
    yield made
    with get_db_context() as db:
        repo = SQLAlchemyCatalogRepository(db)
        for ns_id in reversed(made.namespaces):
            repo.delete_namespace(ns_id)
        for name, owner_id in made.connections:
            delete_cloud_connection(db, name, owner_id)


def _target(auth_method: str = "access_key", storage_type: str = "adls", **options: str) -> CatalogStorageTarget:
    connection = FullCloudStorageConnectionWorkerInterface(storage_type=storage_type, auth_method=auth_method)
    return CatalogStorageTarget(is_cloud=True, base=TABLES_URI, storage_options=options, worker_interface=connection)


def test_only_the_account_key_signs_adls_links():
    table = f"{TABLES_URI}/orders"
    sas_target = _target("sas_token", account_name="acct", sas_token=CONNECTION_SAS)
    assert presign.signing_refusal(_target(account_name="acct", account_key="a2V5"), table) is None
    assert presign.signing_refusal(sas_target, table) == presign._ADLS_SAS
    assert presign.signing_refusal(_target(account_name="acct"), table) == presign._KEYLESS
    with pytest.raises(ValueError, match="SAS token"):
        presign._adls_url(sas_target, table, "part-0.parquet", dt.datetime(2026, 1, 1, tzinfo=dt.UTC))
    with pytest.raises(ValueError, match="SAS token"):
        presign.file_url(
            target=sas_target,
            table_path=table,
            rel_path="part-0.parquet",
            share_table_id=1,
            protocol_base_url="http://testserver/delta-sharing",
            ttl=600,
            now=0,
        )


@pytest.mark.parametrize("auth_method", ["aws-cli", "iam_role", "env_vars"])
def test_keys_the_server_fills_in_for_its_own_identity_never_sign(auth_method):
    """aws-cli and iam_role put the machine's or an assumed role's keys in the options; the method decides."""
    keys = {"aws_access_key_id": "AKIASERVER", "aws_secret_access_key": "c2VjcmV0", "aws_session_token": "tok"}
    table = "s3://bucket/delta-sharing/orders"
    assert presign.signing_refusal(_target(auth_method, "s3", **keys), table) == presign._KEYLESS
    assert presign.signing_refusal(_target("access_key", "s3", **keys), table) is None
    unknown = CatalogStorageTarget(is_cloud=True, base="s3://bucket", storage_options=keys)
    assert presign.signing_refusal(unknown, table) == presign._KEYLESS


def test_a_storage_connection_that_cannot_be_read_is_a_refusal_not_an_error(catalog, monkeypatch, caplog):
    def broken(_table):
        raise RuntimeError("the master key changed")

    monkeypatch.setattr(eligibility, "storage_target", broken)
    table_id = catalog.register("orders", f"{TABLES_URI}/orders")
    with get_db_context() as db:
        table = db.get(db_models.CatalogTable, table_id)
        assert eligibility.storage_refusal(table) == "The table's storage connection could not be read."
    assert "could not resolve the storage" in caplog.text


def test_an_adls_link_reads_one_blob_until_the_share_ttl():
    now = dt.datetime(2026, 1, 1, tzinfo=dt.UTC).timestamp()
    url, expires_ms = presign.file_url(
        target=_target(account_name="acct", account_key=AZURITE_ACCOUNT_KEY, sas_token=CONNECTION_SAS),
        table_path=f"{TABLES_URI}/orders",
        rel_path="region=eu/part-0.parquet",
        share_table_id=1,
        protocol_base_url="http://testserver/delta-sharing",
        ttl=600,
        now=now,
    )
    parts = urlsplit(url)
    assert f"{parts.scheme}://{parts.netloc}{parts.path}" == (
        f"https://acct.blob.core.windows.net/{CONTAINER}/delta-sharing/orders/region%3Deu/part-0.parquet"
    )
    sas = {k: v[0] for k, v in parse_qs(parts.query).items()}
    assert sas["sp"] == "r"
    assert sas["sr"] == "b"
    assert sas["se"] == "2026-01-01T00:10:00Z"
    assert "connection-token" not in url
    assert expires_ms == int(now + 600) * 1000


def test_a_catalog_whose_connection_holds_a_sas_token_cannot_share(designer, adls, catalog, cleanup_sharing):
    _, schema_id = adls.schema(adls.connection("sas_token", catalog.owner_id), catalog.owner_id)
    table_id = catalog.register("orders", f"{TABLES_URI}/never_written", schema_id)
    share_id = designer.post(f"{BASE}/manage/shares", json={"name": "adls-sas"}).json()["id"]

    refused = designer.post(f"{BASE}/manage/shares/{share_id}/tables", json={"table_id": table_id})
    assert refused.status_code == 422
    assert refused.json()["detail"] == presign._ADLS_SAS
    eligible = {t["table_id"]: t for t in designer.get(f"{BASE}/manage/eligible-tables").json()}
    assert eligible[table_id]["refusal"] == presign._ADLS_SAS


def test_a_share_stops_serving_a_table_whose_connection_switched_to_a_sas_token(
    designer, anonymous, adls, catalog, cleanup_sharing
):
    """The drawer and the recipient's listings say what a query would refuse, without anyone re-adding the table."""
    connection = adls.connection("access_key", catalog.owner_id)
    _, schema_id = adls.schema(connection, catalog.owner_id)
    path = f"{TABLES_URI}/orders_{uuid.uuid4().hex[:8]}"
    table_id = catalog.register("orders", path, schema_id)
    share_id = designer.post(f"{BASE}/manage/shares", json={"name": "adls-switch"}).json()["id"]
    with get_db_context() as db:
        db.add(
            db_models.DeltaShareTable(
                share_id=share_id, table_id=table_id, schema_name="lake", table_name="orders", table_path=path
            )
        )
        db.commit()
    consumer = designer.post("/api-consumers", json={"name": f"ds-test-{uuid.uuid4().hex[:6]}"}).json()
    designer.post(f"{BASE}/manage/shares/{share_id}/recipients", json={"consumer_id": consumer["id"]})
    profile = designer.post(
        f"{BASE}/manage/shares/{share_id}/profile",
        json={"consumer_id": consumer["id"], "endpoint": "http://testserver"},
    ).json()
    recipient = {"Authorization": f"Bearer {profile['profile']['bearerToken']}"}

    def drawer_entry() -> dict:
        return designer.get(f"{BASE}/manage/shares/{share_id}").json()["tables"][0]

    def listed() -> list[str]:
        answer = anonymous.get(f"{BASE}/shares/adls-switch/all-tables", headers=recipient)
        return [t["name"] for t in answer.json()["items"]]

    assert drawer_entry()["served"] is True
    assert listed() == ["orders"]

    adls.switch_to_sas(connection, catalog.owner_id)
    entry = drawer_entry()
    assert entry["served"] is False
    assert entry["refusal"] == presign._ADLS_SAS
    assert listed() == []
    query = anonymous.post(f"{BASE}/shares/adls-switch/schemas/lake/tables/orders/query", json={}, headers=recipient)
    assert query.status_code == 404
    assert "connection-token" not in query.text


@pytest.fixture
def azurite_prefix():
    """A fresh blob prefix in Azurite's test container, emptied afterwards."""
    prefix = f"delta-sharing/orders_{uuid.uuid4().hex[:8]}"
    yield prefix
    container = get_blob_service_client().get_container_client(CONTAINER)
    for blob in container.list_blobs(name_starts_with=prefix):
        container.delete_blob(blob.name)


@pytest.mark.skipif(not is_azurite_available(), reason="Azurite is not running (poetry run start_azurite)")
def test_an_adls_table_is_read_through_read_only_blob_links(anonymous, adls, catalog, share_tables, azurite_prefix):
    _, schema_id = adls.schema(adls.connection("access_key", catalog.owner_id), catalog.owner_id)
    path = f"az://{CONTAINER}/{azurite_prefix}"
    frame = pl.DataFrame({"id": [1, 2, 3], "region": ["eu", "us", "eu"]})
    frame.write_delta(path, storage_options=AZURITE_OPTIONS, delta_write_options={"partition_by": ["region"]})
    table_id = catalog.register("orders", path, schema_id)
    shared = share_tables(table_id)

    response = shared.query(anonymous, "orders", schema="lake")
    assert response.status_code == 200, response.text
    files = file_entries(response)
    assert len(files) == 2
    assert all(parse_qs(urlsplit(f["url"]).query)["sp"] == ["r"] for f in files)

    def fetch(url: str) -> bytes:
        body = httpx.get(url, timeout=10)
        assert body.status_code == 200, body.text
        return body.content

    got = read_shared_frame(files, fetch).select("id", "region").sort("id")
    assert got.equals(frame)

    overwrite = httpx.put(files[0]["url"], content=b"x", headers={"x-ms-blob-type": "BlockBlob"}, timeout=10)
    assert overwrite.status_code == 403
