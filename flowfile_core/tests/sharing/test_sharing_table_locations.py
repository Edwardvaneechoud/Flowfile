"""A table location named by a caller of ``/catalog/tables/from-data`` or ``/refresh`` is never another person's.

Bob may write his own schema and manage his own table; he still cannot register Alice's table folder, repoint his
table at it, or have it deleted with his table. A person's sign-in registers no local folder on a shared server, and
neither does a kernel's token there: a kernel writes a table through core (``POST /catalog/tables/write``).
"""

import uuid

import pytest
from fastapi.testclient import TestClient

from flowfile_core import main
from flowfile_core.auth.jwt import create_kernel_token
from flowfile_core.database import models as db_models
from flowfile_core.database.connection import get_db_context
from flowfile_core.routes.catalog import KERNEL_WRITES_THROUGH_CORE
from shared.storage_config import storage

META = {
    "storage_format": "delta",
    "schema_columns": [{"name": "a", "dtype": "Int64"}],
    "row_count": 1,
    "column_count": 1,
    "size_bytes": 10,
}


@pytest.fixture
def schemas(users, resource_factory):
    """A private catalog + schema for Alice and for Bob."""
    out = {}
    for key in ("alice", "bob"):
        catalog = resource_factory(db_models.CatalogNamespace, name=f"loc_{key}", level=0, owner_id=users[key].id)
        out[key] = resource_factory(
            db_models.CatalogNamespace, name=f"loc_{key}_s", parent_id=catalog, level=1, owner_id=users[key].id
        )
    return out


@pytest.fixture
def table_at(users, schemas, resource_factory):
    """table_at(owner, folder, name): a table row of ``owner`` in their schema, its folder made with a Delta log."""
    with get_db_context() as db:
        before = {row[0] for row in db.query(db_models.CatalogTable.id)}

    def _make(owner: str, folder, name: str) -> int:
        (folder / "_delta_log").mkdir(parents=True, exist_ok=True)
        return resource_factory(
            db_models.CatalogTable,
            name=name,
            namespace_id=schemas[owner],
            owner_id=users[owner].id,
            file_path=str(folder),
            storage_format="delta",
        )

    yield _make
    with get_db_context() as db:
        db.query(db_models.CatalogTable).filter(db_models.CatalogTable.id.notin_(before)).delete(
            synchronize_session=False
        )
        db.commit()


@pytest.fixture
def bob_kernel(users):
    """Headers of a call from a running kernel of Bob's, as the kernel runtime signs it."""
    kernel_id = f"kernel-{uuid.uuid4().hex[:8]}"
    with get_db_context() as db:
        db.add(db_models.Kernel(id=kernel_id, name="k", user_id=users["bob"].id, token_id="t1"))
        db.commit()
    yield {"X-Internal-Token": create_kernel_token(users["bob"].id, kernel_id, "t1"), "X-Kernel-Id": kernel_id}
    with get_db_context() as db:
        db.query(db_models.Kernel).filter(db_models.Kernel.id == kernel_id).delete()
        db.commit()


def _from_data(client: TestClient, headers: dict, schema_id: int, path, name: str = "bob_t"):
    body = {"name": name, "table_path": str(path), "namespace_id": schema_id, **META}
    return client.post("/catalog/tables/from-data", json=body, headers=headers)


def _registered(name: str) -> int:
    with get_db_context() as db:
        return db.query(db_models.CatalogTable).filter_by(name=name).count()


@pytest.mark.parametrize("relation", ["same", "inside", "around"])
def test_a_kernel_cannot_register_another_persons_table_folder(schemas, table_at, bob_kernel, relation):
    group = storage.catalog_tables_directory / "alice_group"
    table_at("alice", group / "alice_t", "alice_t")
    asked = {"same": group / "alice_t", "inside": group / "alice_t" / "part", "around": group}[relation]

    resp = _from_data(TestClient(main.app), bob_kernel, schemas["bob"], asked)

    assert resp.status_code == 403
    assert resp.json()["detail"] == KERNEL_WRITES_THROUGH_CORE
    assert _registered("bob_t") == 0


def test_a_kernel_registers_no_fresh_folder_on_a_shared_server(users, schemas, table_at, bob_kernel):
    resp = _from_data(TestClient(main.app), bob_kernel, schemas["bob"], storage.catalog_tables_directory / "bob_new")

    assert resp.status_code == 403, resp.text
    assert resp.json()["detail"] == KERNEL_WRITES_THROUGH_CORE
    assert _registered("bob_t") == 0


def test_a_persons_sign_in_registers_no_local_folder_on_a_shared_server(schemas, table_at, client_for):
    resp = _from_data(client_for("bob"), {}, schemas["bob"], storage.catalog_tables_directory / "bob_new")

    assert resp.status_code == 403
    assert "only a kernel registers" in resp.json()["detail"]
    assert _registered("bob_t") == 0


def test_a_persons_sign_in_still_registers_an_object_storage_location(users, resource_factory, table_at, client_for):
    """What the hub client does after writing a table to the hub's object storage (``hub_client/vend.py``)."""
    catalog = resource_factory(
        db_models.CatalogNamespace,
        name="loc_cloud",
        level=0,
        owner_id=users["bob"].id,
        storage_uri="s3://bucket/catalog",
        storage_connection_name="unresolved",
    )
    schema = resource_factory(
        db_models.CatalogNamespace, name="loc_cloud_s", parent_id=catalog, level=1, owner_id=users["bob"].id
    )

    resp = _from_data(client_for("bob"), {}, schema, "s3://bucket/catalog/bob_t_0a1b2c3d")

    assert resp.status_code == 201, resp.text


@pytest.mark.parametrize("caller", ["person", "kernel"])
def test_no_one_repoints_their_table_at_another_persons_folder(table_at, client_for, bob_kernel, caller):
    alice_dir = storage.catalog_tables_directory / "alice_t"
    bob_dir = storage.catalog_tables_directory / "bob_t"
    table_at("alice", alice_dir, "alice_t")
    bob_table = table_at("bob", bob_dir, "bob_t")
    client, headers = (client_for("bob"), {}) if caller == "person" else (TestClient(main.app), bob_kernel)

    resp = client.post(
        f"/catalog/tables/{bob_table}/refresh", json={"table_path": str(alice_dir), **META}, headers=headers
    )

    assert resp.status_code == 403
    expected = (
        "Not authorized to move this table to another folder" if caller == "person" else KERNEL_WRITES_THROUGH_CORE
    )
    assert resp.json()["detail"] == expected
    with get_db_context() as db:
        assert db.get(db_models.CatalogTable, bob_table).file_path == str(bob_dir)
    assert (alice_dir / "_delta_log").is_dir() and (bob_dir / "_delta_log").is_dir()


def test_a_kernel_reports_not_even_its_tables_own_folder_on_a_shared_server(table_at, bob_kernel):
    bob_dir = storage.catalog_tables_directory / "bob_t"
    bob_table = table_at("bob", bob_dir, "bob_t")

    resp = TestClient(main.app).post(
        f"/catalog/tables/{bob_table}/refresh", json={"table_path": str(bob_dir), **META}, headers=bob_kernel
    )

    assert resp.status_code == 403, resp.text
    assert resp.json()["detail"] == KERNEL_WRITES_THROUGH_CORE
    assert (bob_dir / "_delta_log").is_dir()


def test_deleting_a_tables_storage_keeps_a_folder_another_table_names(table_at, client_for):
    """A record made before locations were checked may name Alice's folder; deleting it leaves her data."""
    alice_dir = storage.catalog_tables_directory / "alice_t"
    bob_dir = storage.catalog_tables_directory / "bob_t"
    alice_table = table_at("alice", alice_dir, "alice_t")
    alias = table_at("bob", alice_dir, "bob_alias")
    own = table_at("bob", bob_dir, "bob_t")
    bob = client_for("bob")

    assert bob.delete(f"/catalog/tables/{alias}", params={"delete_file": True}).status_code == 204
    assert bob.delete(f"/catalog/tables/{own}", params={"delete_file": True}).status_code == 204

    assert (alice_dir / "_delta_log").is_dir()
    assert not bob_dir.exists(), "storage no other table names is still deleted"
    with get_db_context() as db:
        assert db.get(db_models.CatalogTable, alias) is None
        assert db.get(db_models.CatalogTable, alice_table) is not None


def test_registering_from_a_file_reads_nothing_under_the_catalog_tables_folder(schemas, table_at, client_for):
    """``POST /catalog/tables`` copies a file a person may read; another table's data is none of those."""
    legacy = storage.catalog_tables_directory / "alice_legacy.parquet"
    legacy.parent.mkdir(parents=True, exist_ok=True)
    legacy.write_bytes(b"PAR1")

    resp = client_for("bob").post(
        "/catalog/tables", json={"name": "bob_copy", "file_path": str(legacy), "namespace_id": schemas["bob"]}
    )

    assert resp.status_code == 403
    assert "is not in" in resp.json()["detail"], "refused as a file outside Bob's places"
    assert _registered("bob_copy") == 0
