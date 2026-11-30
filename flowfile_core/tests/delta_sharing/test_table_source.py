"""The protocol's three log answers for a Delta table given by its storage, which are the routes' answers."""

from __future__ import annotations

import json
import uuid
from pathlib import Path

import boto3
import httpx
import polars as pl
import pytest

from flowfile_core.catalog.storage_backend import CatalogStorageTarget
from flowfile_core.delta_sharing import server
from flowfile_core.delta_sharing.errors import SharingError
from flowfile_core.schemas.cloud_storage_schemas import FullCloudStorageConnectionWorkerInterface
from test_utils.s3.fixtures import (
    MINIO_ACCESS_KEY,
    MINIO_ENDPOINT_URL,
    MINIO_SECRET_KEY,
    MINIO_STORAGE_OPTIONS,
    wait_for_minio,
)
from tests.delta_sharing.helpers import BASE, download, file_entries, read_shared_frame

TABLE_URL = f"{BASE}/shares/retail/schemas/sales/tables/orders"
PROTOCOL = f"http://testserver{BASE}"
FRAME = pl.DataFrame({"id": [1, 2, 3], "name": ["a", "b", None]})


def _local(path, *, history: bool = True, share_table_id: int | None = None) -> server.TableSource:
    return server.TableSource(
        name="retail.sales.orders",
        path=str(path),
        target=CatalogStorageTarget(is_cloud=False, base=str(Path(path).parent)),
        share_history=history,
        url_ttl=600,
        share_table_id=share_table_id,
    )


def _lines(text: str) -> list[dict]:
    return [json.loads(line) for line in text.splitlines() if line.strip()]


def _without_links(lines: list[dict]) -> list[dict]:
    """The lines without each file's URL and expiry, the two parts minted anew on every call."""
    minted = ("url", "expirationTimestamp")
    return [{"file": {k: v for k, v in x["file"].items() if k not in minted}} if "file" in x else x for x in lines]


def test_the_answers_for_a_table_given_by_its_storage_are_the_routes(anonymous, catalog, share_tables):
    table_id, path = catalog.table("orders", FRAME)
    pl.DataFrame({"id": [4], "name": ["d"]}).write_delta(path, mode="append")
    shared = share_tables(table_id)
    source = _local(path, share_table_id=shared.share["tables"][0]["id"])

    head = anonymous.get(f"{TABLE_URL}/version", headers=shared.headers)
    assert server.source_version(source) == int(head.headers["Delta-Table-Version"]) == 1
    since = "2000-01-01T00:00:00Z"
    first = anonymous.get(f"{TABLE_URL}/version", params={"startingTimestamp": since}, headers=shared.headers)
    assert server.source_version(source, since) == int(first.headers["Delta-Table-Version"]) == 0

    metadata = anonymous.get(f"{TABLE_URL}/metadata", headers=shared.headers)
    assert server.source_metadata(source) == (1, _lines(metadata.text))

    def fetch(url: str) -> bytes:
        return download(anonymous, url)

    for body in ({}, {"version": 0}):
        routed = shared.query(anonymous, "orders", body)
        version, lines = server.source_query(source, body, PROTOCOL)
        assert version == int(routed.headers["Delta-Table-Version"])
        assert _without_links(lines) == _without_links(_lines(routed.text))
        got = read_shared_frame([x["file"] for x in lines if "file" in x], fetch).sort("id")
        assert got.equals(read_shared_frame(file_entries(routed), fetch).sort("id"))


def test_a_local_table_without_a_share_row_answers_its_log_but_hands_out_no_links(tmp_path):
    path = tmp_path / "orders"
    FRAME.write_delta(path)
    pl.DataFrame({"id": [4], "name": ["d"]}).write_delta(path, mode="append")
    source = _local(path)

    assert server.source_version(source) == 1
    version, lines = server.source_metadata(source)
    assert version == 1 and lines[0] == {"protocol": {"minReaderVersion": 1}}
    assert [f["name"] for f in json.loads(lines[1]["metaData"]["schemaString"])["fields"]] == ["id", "name"]
    with pytest.raises(SharingError) as unsigned:
        server.source_query(source, {}, PROTOCOL)
    assert unsigned.value.status == 500 and "share" in unsigned.value.message

    headless = _local(path, history=False)
    with pytest.raises(SharingError) as denied:
        server.source_version(headless, "2000-01-01T00:00:00Z")
    assert denied.value.status == 403
    with pytest.raises(SharingError) as denied:
        server.source_query(headless, {"version": 0}, PROTOCOL)
    assert denied.value.status == 403

    with pytest.raises(SharingError) as missing:
        server.source_metadata(_local(tmp_path / "never_written"))
    assert missing.value.status == 500


def test_object_storage_whose_keys_no_auth_method_vouches_for_is_refused_before_its_log_is_read():
    keys = {
        "aws_access_key_id": "AKIAEXAMPLEONLY",
        "aws_secret_access_key": "example-secret",
        "aws_endpoint_url": "http://127.0.0.1:1",  # a closed port, so a read that slips through fails here
        "aws_allow_http": "true",
    }
    target = CatalogStorageTarget(is_cloud=True, base="s3://bucket", storage_options=keys)
    source = server.TableSource(
        name="lake.orders", path="s3://bucket/orders", target=target, share_history=True, url_ttl=120
    )

    answers = (
        lambda: server.source_version(source),
        lambda: server.source_metadata(source),
        lambda: server.source_query(source, {}, PROTOCOL),
    )
    for answer in answers:
        with pytest.raises(SharingError) as refused:
            answer()
        assert refused.value.status == 404 and "lake.orders" in refused.value.message


@pytest.mark.skipif(not wait_for_minio(max_retries=1), reason="MinIO is not running (poetry run start_minio)")
def test_an_s3_table_is_signed_with_keys_that_carry_a_session_token():
    path = f"s3://flowfile-test/delta-sharing/source_{uuid.uuid4().hex[:8]}"
    FRAME.write_delta(path, storage_options=MINIO_STORAGE_OPTIONS)
    sts = boto3.client(
        "sts",
        endpoint_url=MINIO_ENDPOINT_URL,
        region_name="us-east-1",
        aws_access_key_id=MINIO_ACCESS_KEY,
        aws_secret_access_key=MINIO_SECRET_KEY,
    )
    keys = sts.assume_role(RoleArn="arn:aws:iam::123456789012:role/flowfile-test", RoleSessionName="table-source")
    options = {
        **MINIO_STORAGE_OPTIONS,
        "aws_access_key_id": keys["Credentials"]["AccessKeyId"],
        "aws_secret_access_key": keys["Credentials"]["SecretAccessKey"],
        "aws_session_token": keys["Credentials"]["SessionToken"],
    }
    target = CatalogStorageTarget(
        is_cloud=True,
        base="s3://flowfile-test/delta-sharing",
        storage_options=options,
        worker_interface=FullCloudStorageConnectionWorkerInterface(storage_type="s3", auth_method="access_key"),
    )
    source = server.TableSource(name="lake.orders", path=path, target=target, share_history=False, url_ttl=120)

    version, lines = server.source_query(source, {}, PROTOCOL)
    files = [x["file"] for x in lines if "file" in x]
    assert version == 0 and files
    assert all(f["url"].startswith(f"{MINIO_ENDPOINT_URL}/flowfile-test/delta-sharing/") for f in files)
    assert all("X-Amz-Security-Token=" in f["url"] and "X-Amz-Expires=120" in f["url"] for f in files)

    def fetch(url: str) -> bytes:
        answer = httpx.get(url, timeout=10)
        assert answer.status_code == 200
        return answer.content

    assert read_shared_frame(files, fetch).sort("id").equals(FRAME)
