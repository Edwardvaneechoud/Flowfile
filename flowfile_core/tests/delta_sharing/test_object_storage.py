"""Tables in an object-storage catalog: presigned S3 URLs from the catalog's connection, read like any client would."""

from __future__ import annotations

import uuid

import httpx
import polars as pl
import pytest

from flowfile_core.catalog.repository import SQLAlchemyCatalogRepository
from flowfile_core.catalog.services.namespaces import NamespaceService
from flowfile_core.database.connection import get_db_context
from flowfile_core.flowfile.database_connection_manager.db_connections import (
    delete_cloud_connection,
    store_cloud_connection,
)
from test_utils.s3.fixtures import MINIO_ENDPOINT_URL, MINIO_STORAGE_OPTIONS, wait_for_minio
from tests.delta_sharing.helpers import file_entries, read_shared_frame
from tests.utils import get_cloud_connection

BUCKET_URI = "s3://flowfile-test/delta-sharing"


@pytest.fixture(autouse=True)
def _no_env_catalog_storage(monkeypatch):
    monkeypatch.delenv("FLOWFILE_CATALOG_STORAGE_URI", raising=False)
    monkeypatch.delenv("FLOWFILE_CATALOG_STORAGE_CONNECTION", raising=False)


@pytest.fixture
def cloud_schema(catalog):
    """``cloud_schema(auth_method)``: a schema of a catalog on S3 behind a connection signing in that way."""
    namespaces: list[int] = []
    connections: list[str] = []

    def _make(auth_method: str) -> int:
        name = f"ds-conn-{uuid.uuid4().hex[:6]}"
        with get_db_context() as db:
            store_cloud_connection(db, get_cloud_connection(name, auth_method), user_id=catalog.owner_id)
            db.commit()
            connections.append(name)
            svc = NamespaceService(SQLAlchemyCatalogRepository(db))
            root = svc.create_namespace(
                f"DSCloud_{uuid.uuid4().hex[:6]}",
                catalog.owner_id,
                storage_uri=BUCKET_URI,
                storage_connection_name=name,
            )
            namespaces.append(root.id)
            schema = svc.create_namespace("lake", catalog.owner_id, parent_id=root.id)
            namespaces.append(schema.id)
            return schema.id

    yield _make
    with get_db_context() as db:
        repo = SQLAlchemyCatalogRepository(db)
        for ns_id in reversed(namespaces):
            repo.delete_namespace(ns_id)
        for name in connections:
            delete_cloud_connection(db, name, catalog.owner_id)


def _fetch(url: str) -> bytes:
    body = httpx.get(url, timeout=10)
    assert body.status_code == 200
    return body.content


def test_a_connection_without_keys_of_its_own_cannot_share(designer, catalog, cloud_schema, cleanup_sharing):
    schema_id = cloud_schema("env_vars")
    table_id = catalog.register("keyless", f"{BUCKET_URI}/never_written", schema_id)
    share_id = designer.post("/delta-sharing/manage/shares", json={"name": "keyless"}).json()["id"]
    refused = designer.post(f"/delta-sharing/manage/shares/{share_id}/tables", json={"table_id": table_id})
    assert refused.status_code == 422
    assert "no access key of its own" in refused.json()["detail"]
    eligible = {t["table_id"]: t for t in designer.get("/delta-sharing/manage/eligible-tables").json()}
    assert "no access key of its own" in eligible[table_id]["refusal"]


@pytest.mark.skipif(not wait_for_minio(max_retries=1), reason="MinIO is not running (poetry run start_minio)")
def test_an_s3_table_is_read_through_presigned_urls(anonymous, catalog, cloud_schema, share_tables):
    schema_id = cloud_schema("access_key")
    path = f"{BUCKET_URI}/orders_{uuid.uuid4().hex[:8]}"
    frame = pl.DataFrame({"id": [1, 2, 3], "region": ["eu", "us", "eu"]})
    frame.write_delta(path, storage_options=MINIO_STORAGE_OPTIONS, delta_write_options={"partition_by": ["region"]})
    table_id = catalog.register("orders", path, schema_id)
    shared = share_tables(table_id)

    response = shared.query(anonymous, "orders", schema="lake")
    assert response.status_code == 200, response.text
    files = file_entries(response)
    assert len(files) == 2
    assert all(f["url"].startswith(f"{MINIO_ENDPOINT_URL}/flowfile-test/delta-sharing/") for f in files)
    assert all("X-Amz-Signature=" in f["url"] for f in files)
    got = read_shared_frame(files, _fetch).select("id", "region").sort("id")
    assert got.equals(frame)

    unsigned = files[0]["url"].split("?", 1)[0]
    assert httpx.get(unsigned, timeout=10).status_code in (401, 403)
