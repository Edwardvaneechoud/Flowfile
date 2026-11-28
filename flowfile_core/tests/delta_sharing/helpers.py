"""Shared helpers for the Delta Sharing tests: catalog tables, shares, protocol queries and client reads."""

from __future__ import annotations

import io
import json
import shutil
import uuid
from collections.abc import Callable
from pathlib import Path
from urllib.parse import urlsplit

import polars as pl
from fastapi.testclient import TestClient

from flowfile_core.catalog.repository import SQLAlchemyCatalogRepository
from flowfile_core.database import models as db_models
from flowfile_core.database.connection import get_db_context
from flowfile_core.flowfile import api_consumer_manager
from shared.storage_config import storage

BASE = "/delta-sharing"


class Catalog:
    """Delta tables written under the catalog directory and registered on a schema of their own."""

    def __init__(self, owner_id: int | None = None, schema_name: str = "sales") -> None:
        self.table_ids: list[int] = []
        self.paths: list[Path] = []
        with get_db_context() as db:
            if owner_id is None:
                owner = db.query(db_models.User).filter_by(username="local_user").first()
                owner_id = owner.id if owner else 1
            self.owner_id = owner_id
            catalog = db_models.CatalogNamespace(name=f"DSCat_{uuid.uuid4().hex[:6]}", level=0, owner_id=self.owner_id)
            db.add(catalog)
            db.commit()
            schema = db_models.CatalogNamespace(name=schema_name, level=1, parent_id=catalog.id, owner_id=self.owner_id)
            db.add(schema)
            db.commit()
            self.catalog_id, self.schema_id = catalog.id, schema.id

    def register(self, name: str, path: str | Path, schema_id: int | None = None) -> int:
        """Register a physical Delta table at ``path`` on this catalog's schema (or ``schema_id``)."""
        with get_db_context() as db:
            row = SQLAlchemyCatalogRepository(db).create_table(
                db_models.CatalogTable(
                    name=name,
                    namespace_id=schema_id or self.schema_id,
                    owner_id=self.owner_id,
                    file_path=str(path),
                    storage_format="delta",
                    table_type="physical",
                )
            )
            self.table_ids.append(row.id)
            return row.id

    def table(self, name: str, frame: pl.DataFrame, **write) -> tuple[int, Path]:
        path = Path(storage.catalog_tables_directory) / f"ds_test_{uuid.uuid4().hex}"
        frame.write_delta(path, **write)
        self.paths.append(path)
        return self.register(name, path), path

    def cleanup(self) -> None:
        with get_db_context() as db:
            repo = SQLAlchemyCatalogRepository(db)
            for table_id in self.table_ids:
                repo.delete_table(table_id)
            repo.delete_namespace(self.schema_id)
            repo.delete_namespace(self.catalog_id)
        for path in self.paths:
            shutil.rmtree(path, ignore_errors=True)


def clear_delta_sharing(consumer_name_like: str) -> None:
    """Delete every share, its tables and grants, and the consumers whose name matches the LIKE pattern."""
    with get_db_context() as db:
        db.query(db_models.ApiConsumerDeltaShare).delete()
        db.query(db_models.DeltaShareTable).delete()
        db.query(db_models.DeltaShare).delete()
        consumers = db.query(db_models.ApiConsumer).filter(db_models.ApiConsumer.name.like(consumer_name_like)).all()
        for consumer in consumers:
            api_consumer_manager.delete_consumer(db, consumer)
        db.commit()


class Shared:
    """A share holding tables, granted to a consumer, with the bearer token of its profile."""

    def __init__(self, designer: TestClient, share: dict, consumer: dict, profile: dict) -> None:
        self.designer = designer
        self.share = share
        self.consumer = consumer
        self.profile = profile
        self.token = profile["profile"]["bearerToken"]

    @property
    def headers(self) -> dict[str, str]:
        return {"Authorization": f"Bearer {self.token}"}

    def query(self, client, table: str, body: dict | None = None, schema: str = "sales", headers=None):
        return client.post(
            f"{BASE}/shares/{self.share['name']}/schemas/{schema}/tables/{table}/query",
            json=body or {},
            headers={**self.headers, **(headers or {})},
        )


def make_share(
    client: TestClient,
    *table_ids: int,
    name: str = "retail",
    history: bool = True,
    endpoint: str | None = None,
    consumer_name: str | None = None,
) -> Shared:
    """A share of those tables made by ``client``, a consumer granted it and its profile."""
    share = client.post(f"{BASE}/manage/shares", json={"name": name})
    assert share.status_code == 201, share.text
    share_id = share.json()["id"]
    for table_id in table_ids:
        added = client.post(
            f"{BASE}/manage/shares/{share_id}/tables",
            json={"table_id": table_id, "share_history": history},
        )
        assert added.status_code == 200, added.text
    consumer = client.post("/api-consumers", json={"name": consumer_name or f"ds-test-{uuid.uuid4().hex[:6]}"})
    assert consumer.status_code == 201, consumer.text
    consumer_id = consumer.json()["id"]
    granted = client.post(f"{BASE}/manage/shares/{share_id}/recipients", json={"consumer_id": consumer_id})
    assert granted.status_code == 200, granted.text
    profile_body = {"consumer_id": consumer_id}
    if endpoint is not None:
        profile_body["endpoint"] = endpoint
    profile = client.post(f"{BASE}/manage/shares/{share_id}/profile", json=profile_body)
    assert profile.status_code == 200, profile.text
    return Shared(client, granted.json(), consumer.json(), profile.json())


def file_entries(response) -> list[dict]:
    """The ``file`` objects of a query response's NDJSON lines."""
    lines = [json.loads(line) for line in response.text.splitlines() if line.strip()]
    return [line["file"] for line in lines if "file" in line]


def download(client, url: str) -> bytes:
    """A file URL's bytes fetched through an in-process client, by its path."""
    response = client.get(urlsplit(url).path)
    assert response.status_code == 200, response.text
    return response.content


def read_shared_frame(files: list[dict], fetch: Callable[[str], bytes]) -> pl.DataFrame:
    """What a client reads: every file's rows, with the file's partition values added as columns."""
    frames = []
    for entry in files:
        frame = pl.read_parquet(io.BytesIO(fetch(entry["url"])))
        for column, value in entry["partitionValues"].items():
            frame = frame.with_columns(pl.lit(value).alias(column))
        frames.append(frame)
    return pl.concat(frames, how="diagonal") if frames else pl.DataFrame()
