"""A kernel of a shared server reads a catalog table in a folder of its own, holding only what its owner may read.

When a kernel resolves a table its owner may read, core hard-links the table's files into the kernel's folder at the
place the table has in the tables folder (``kernel_tables.show``); a removed grant, membership, group, table or
kernel takes them out again. A table folder that is a link is refused wherever a server reads or writes it.
"""

import os
import shutil
import threading
import uuid
from pathlib import Path
from types import SimpleNamespace

import polars as pl
import pytest
from deltalake import DeltaTable
from fastapi.testclient import TestClient

from flowfile_core import main
from flowfile_core.auth.jwt import create_kernel_token
from flowfile_core.catalog import CatalogService
from flowfile_core.catalog.exceptions import TableLocationTakenError
from flowfile_core.catalog.repository import SQLAlchemyCatalogRepository
from flowfile_core.catalog.services import kernel_tables
from flowfile_core.catalog.services.virtual_tables import stored_table_scan
from flowfile_core.catalog.storage_backend import CatalogStorageTarget
from flowfile_core.database import models as db_models
from flowfile_core.database.connection import get_db_context
from flowfile_core.schemas import input_schema
from shared.storage_config import storage

FRAME = pl.DataFrame({"a": [1, 2, 3], "b": ["x", "y", "z"]})


def _link_refusal(relative: str) -> str:
    return f"Catalog table storage {relative} is a link, not a folder of its own; an administrator must replace it."


@pytest.fixture
def schemas(users, resource_factory):
    """A private catalog + schema for Alice and for Bob."""
    out = {}
    for key in ("alice", "bob"):
        catalog = resource_factory(db_models.CatalogNamespace, name=f"kt_{key}", level=0, owner_id=users[key].id)
        out[key] = resource_factory(
            db_models.CatalogNamespace, name=f"kt_{key}_s", parent_id=catalog, level=1, owner_id=users[key].id
        )
    return out


@pytest.fixture
def delta_table(users, schemas, resource_factory):
    """delta_table(owner, name, folder=None): a real Delta table in the tables folder and its row in owner's schema."""

    def _make(owner: str, name: str, folder: Path | None = None) -> tuple[int, Path]:
        path = folder or storage.catalog_tables_directory / f"{name}_{uuid.uuid4().hex[:8]}"
        path.parent.mkdir(parents=True, exist_ok=True)
        if not path.exists():
            FRAME.write_delta(str(path))
        table_id = resource_factory(
            db_models.CatalogTable,
            name=name,
            namespace_id=schemas[owner],
            owner_id=users[owner].id,
            file_path=str(path),
            storage_format="delta",
            table_type="physical",
        )
        return table_id, path

    return _make


@pytest.fixture
def kernel_of(users):
    """kernel_of(owner): a running kernel of ``owner``; ``headers()`` signs a call as its runtime does, in the mode the
    test is in when it calls."""
    made = []

    def _make(owner: str) -> SimpleNamespace:
        kernel_id = f"kernel-{uuid.uuid4().hex[:8]}"
        with get_db_context() as db:
            db.add(db_models.Kernel(id=kernel_id, name="k", user_id=users[owner].id, token_id="t1"))
            db.commit()
        made.append(kernel_id)

        def headers() -> dict:
            token = create_kernel_token(users[owner].id, kernel_id, "t1")
            return {"X-Internal-Token": token, "X-Kernel-Id": kernel_id}

        return SimpleNamespace(id=kernel_id, headers=headers, folder=storage.kernel_tables_folder(kernel_id))

    yield _make
    with get_db_context() as db:
        db.query(db_models.Kernel).filter(db_models.Kernel.id.in_(made)).delete(synchronize_session=False)
        db.commit()


def _resolve(kernel, name: str, schema_id: int):
    params = {"q": name, "namespace_id": schema_id}
    return TestClient(main.app).get("/catalog/tables/resolve", params=params, headers=kernel.headers())


def _shown(kernel) -> list[str]:
    return sorted(os.listdir(kernel.folder)) if kernel.folder.is_dir() else []


def _mirror_of(kernel, path: Path) -> Path:
    return kernel.folder / path.relative_to(storage.catalog_tables_directory)


def _files(folder: Path, *, data_only: bool = False) -> set[str]:
    found = set()
    for root, _, names in os.walk(folder):
        for name in names:
            relative = os.path.relpath(os.path.join(root, name), folder)
            if not (data_only and relative.startswith("_delta_log")):
                found.add(relative)
    return found


def _rows(path: Path, **kwargs) -> pl.DataFrame:
    return pl.scan_delta(str(path), **kwargs).collect().sort("a")


def _symlink(link: Path, target: Path) -> None:
    try:
        link.symlink_to(target, target_is_directory=True)
    except OSError:
        pytest.skip("symlinks unavailable")


def test_a_kernel_is_shown_no_table_its_owner_may_not_read(schemas, delta_table, kernel_of):
    delta_table("alice", "alice_t")
    bob = kernel_of("bob")

    resp = _resolve(bob, "alice_t", schemas["alice"])

    assert resp.status_code in (403, 404)
    assert _shown(bob) == []


@pytest.mark.parametrize("whose", ["own", "shared with his group"])
def test_a_kernel_is_shown_a_table_its_owner_may_read(
    users, schemas, delta_table, kernel_of, group_factory, grant_factory, whose
):
    owner = "bob" if whose == "own" else "alice"
    table_id, path = delta_table(owner, "t")
    pl.DataFrame({"a": [4], "b": ["w"]}).write_delta(str(path), mode="append")
    DeltaTable(str(path)).create_checkpoint()
    assert (path / "_delta_log" / "_last_checkpoint").is_file()
    if whose != "own":
        group = group_factory("kt_readers", users["admin"].id, {users["bob"].id: "member"})
        grant_factory("catalog_table", table_id, group)
    bob = kernel_of("bob")

    resp = _resolve(bob, "t", schemas[owner])

    assert resp.status_code == 200, resp.text
    assert resp.json()["table"]["id"] == table_id
    assert resp.json()["table"]["file_path"] == str(path), "the answer names the table's own path, as before"
    mirror = _mirror_of(bob, path)
    assert _shown(bob) == [path.name]
    assert _rows(mirror).equals(_rows(path))
    assert _rows(mirror, version=0).equals(FRAME)
    assert not os.path.lexists(mirror / "_delta_log" / "_last_checkpoint")
    assert _files(mirror) == _files(path) - {os.path.join("_delta_log", "_last_checkpoint")}
    if hasattr(os, "link"):
        for relative in _files(mirror):
            assert os.stat(mirror / relative).st_ino == os.stat(path / relative).st_ino, relative


def test_reading_a_table_by_its_id_shows_it_too(delta_table, kernel_of):
    table_id, path = delta_table("bob", "t")
    bob = kernel_of("bob")

    resp = TestClient(main.app).get(f"/catalog/tables/{table_id}", headers=bob.headers())

    assert resp.status_code == 200, resp.text
    assert resp.json()["file_path"] == str(path)
    assert _rows(_mirror_of(bob, path)).equals(FRAME)


def test_a_persons_sign_in_is_shown_nothing(schemas, delta_table, kernel_of, client_for):
    _, path = delta_table("bob", "t")
    bob = kernel_of("bob")
    params = {"q": "t", "namespace_id": schemas["bob"]}

    resp = client_for("bob").get("/catalog/tables/resolve", params=params, headers={"X-Kernel-Id": bob.id})

    assert resp.status_code == 200, resp.text
    assert _shown(bob) == []


def test_off_a_server_a_kernel_is_shown_nothing(monkeypatch, schemas, delta_table, kernel_of):
    delta_table("bob", "t")
    bob = kernel_of("bob")
    monkeypatch.setenv("FLOWFILE_MODE", "electron")

    resp = _resolve(bob, "t", schemas["bob"])

    assert resp.status_code == 200, resp.text
    assert _shown(bob) == []


def test_the_next_resolve_shows_what_was_written_and_drops_what_was_vacuumed(schemas, delta_table, kernel_of):
    _, path = delta_table("bob", "t")
    bob = kernel_of("bob")
    mirror = _mirror_of(bob, path)
    assert _resolve(bob, "t", schemas["bob"]).status_code == 200
    pl.DataFrame({"a": [4], "b": ["w"]}).write_delta(str(path), mode="append")

    assert _resolve(bob, "t", schemas["bob"]).status_code == 200

    assert _rows(mirror)["a"].to_list() == [1, 2, 3, 4]
    before = _files(mirror, data_only=True)
    pl.DataFrame({"a": [9], "b": ["q"]}).write_delta(str(path), mode="overwrite")
    DeltaTable(str(path)).vacuum(retention_hours=0, enforce_retention_duration=False, dry_run=False)

    assert _resolve(bob, "t", schemas["bob"]).status_code == 200

    after = _files(mirror, data_only=True)
    assert after == _files(path, data_only=True)
    assert not before & after, "the vacuumed files left the mirror"
    assert _rows(mirror)["a"].to_list() == [9]


def test_the_folders_of_a_tables_log_are_shown_with_it(schemas, delta_table, kernel_of):
    _, path = delta_table("bob", "t")
    sidecar = path / "_delta_log" / "_sidecars" / "part-0001.parquet"
    sidecar.parent.mkdir()
    sidecar.write_bytes(b"PAR1 sidecar")
    bob = kernel_of("bob")

    assert _resolve(bob, "t", schemas["bob"]).status_code == 200
    shown = _mirror_of(bob, path) / "_delta_log" / "_sidecars" / "part-0001.parquet"
    assert shown.read_bytes() == b"PAR1 sidecar"
    assert _rows(_mirror_of(bob, path)).equals(_rows(path))

    shutil.rmtree(sidecar.parent)
    FRAME.write_delta(str(path), mode="append")
    assert _resolve(bob, "t", schemas["bob"]).status_code == 200
    assert not shown.parent.exists(), "a folder gone from the log goes from the kernel's folder"
    assert _rows(_mirror_of(bob, path)).equals(_rows(path))


def test_resolves_at_once_and_beside_an_append_leave_a_mirror_that_reads(schemas, delta_table, kernel_of):
    _, path = delta_table("bob", "t")
    bob = kernel_of("bob")
    mirror = _mirror_of(bob, path)
    answers = []
    resolvers = [
        threading.Thread(target=lambda: answers.append(_resolve(bob, "t", schemas["bob"]).status_code))
        for _ in range(2)
    ]
    for thread in resolvers:
        thread.start()
    for thread in resolvers:
        thread.join()
    assert answers == [200, 200]
    assert _rows(mirror).equals(FRAME)

    def append():
        for value in range(10, 15):
            pl.DataFrame({"a": [value], "b": ["n"]}).write_delta(str(path), mode="append")

    writer = threading.Thread(target=append)
    writer.start()
    heights = []
    while writer.is_alive() or len(heights) < 3:
        assert _resolve(bob, "t", schemas["bob"]).status_code == 200
        heights.append(_rows(mirror).height)
    writer.join()
    assert _resolve(bob, "t", schemas["bob"]).status_code == 200

    assert all(3 <= height <= 8 for height in heights), heights
    assert _rows(mirror).equals(_rows(path))


@pytest.mark.parametrize("linked", ["table folder", "folder on the way"])
def test_a_table_folder_that_is_a_link_is_refused_and_nothing_of_its_target_shown(
    schemas, delta_table, kernel_of, linked
):
    _, alice_path = delta_table("alice", "alice_t")
    if linked == "table folder":
        relative = "bob_link"
        _symlink(storage.catalog_tables_directory / relative, alice_path)
    else:
        relative = os.path.join("bob_group", alice_path.name)
        _symlink(storage.catalog_tables_directory / "bob_group", storage.catalog_tables_directory)
    delta_table("bob", "bob_link", folder=storage.catalog_tables_directory / relative)
    bob = kernel_of("bob")

    resp = _resolve(bob, "bob_link", schemas["bob"])

    assert resp.status_code == 422
    assert resp.json()["detail"] == _link_refusal(relative)
    assert _shown(bob) == []


def test_a_link_inside_a_table_folder_is_not_shown(tmp_path, schemas, delta_table, kernel_of):
    _, path = delta_table("bob", "t")
    secret = tmp_path / "secret.parquet"
    FRAME.write_parquet(secret)
    try:
        (path / "planted.parquet").symlink_to(secret)
    except OSError:
        pytest.skip("symlinks unavailable")
    bob = kernel_of("bob")

    assert _resolve(bob, "t", schemas["bob"]).status_code == 200

    mirror = _mirror_of(bob, path)
    assert not os.path.lexists(mirror / "planted.parquet")
    assert _rows(mirror).equals(FRAME)


def test_writing_or_scanning_a_table_folder_that_is_a_link_is_refused_on_a_server(
    users, schemas, delta_table, monkeypatch, tmp_path
):
    _, alice_path = delta_table("alice", "alice_t")
    link = storage.catalog_tables_directory / "bob_link"
    _symlink(link, alice_path)
    linked_id, _ = delta_table("bob", "bob_link", folder=link)
    plain_id, plain_path = delta_table("bob", "bob_plain")
    target = CatalogStorageTarget(is_cloud=False, base=str(storage.catalog_tables_directory))

    with get_db_context() as db:
        service = CatalogService(SQLAlchemyCatalogRepository(db))
        with pytest.raises(ValueError, match="is a link, not a folder of its own"):
            service.resolve_write_destination("bob_link", schemas["bob"], "append", target)
        with pytest.raises(ValueError, match="is a link, not a folder of its own"):
            stored_table_scan(db.get(db_models.CatalogTable, linked_id), users["bob"].id)
        _, destination, _ = service.resolve_write_destination("bob_plain", schemas["bob"], "append", target)
        assert destination == str(plain_path)
        assert stored_table_scan(db.get(db_models.CatalogTable, plain_id), users["bob"].id).collect().height == 3

        monkeypatch.setenv("FLOWFILE_MODE", "electron")
        with pytest.raises(TableLocationTakenError):
            service.resolve_write_destination("bob_link", schemas["bob"], "append", target)
        link.unlink()
        FRAME.write_delta(str(tmp_path / "unregistered"))
        _symlink(link, tmp_path / "unregistered")
        _, destination, _ = service.resolve_write_destination("bob_link", schemas["bob"], "append", target)
        assert destination == str(link), "off a server a link to no other table's folder is written"


@pytest.mark.parametrize("folder", ["link", "plain"])
def test_the_catalog_reader_refuses_a_table_folder_that_is_a_link_on_a_server(users, schemas, delta_table, folder):
    from tests.flowfile.conftest import create_test_graph

    _, alice_path = delta_table("alice", "alice_t")
    if folder == "link":
        path = storage.catalog_tables_directory / "bob_link"
        _symlink(path, alice_path)
        table_id, _ = delta_table("bob", "bob_link", folder=path)
    else:
        table_id, path = delta_table("bob", "bob_plain")
    graph = create_test_graph(flow_id=uuid.uuid4().int % 10**8 + 10**8, execution_location="local")
    graph.add_node_promise(input_schema.NodePromise(flow_id=graph.flow_id, node_id=1, node_type="catalog_reader"))
    graph.add_catalog_reader(
        input_schema.NodeCatalogReader(
            flow_id=graph.flow_id, node_id=1, catalog_table_id=table_id, user_id=users["bob"].id
        )
    )

    run = graph.run_graph()

    if folder == "plain":
        assert run.success, run.node_step_result
        assert graph.get_node(1).get_resulting_data().collect().sort("a").equals(FRAME)
        return
    assert not run.success
    assert _link_refusal("bob_link") in (run.node_step_result[0].error or "")
    assert graph.get_node(1).results.resulting_data.data_frame.collect().is_empty(), "nothing of her table"


@pytest.mark.parametrize("removal", ["share", "schema share", "membership", "group"])
def test_a_removed_grant_takes_the_table_out_of_the_kernels_folder(
    users, schemas, delta_table, kernel_of, client_for, group_factory, removal
):
    shared_id, shared_path = delta_table("alice", "alice_t")
    _, own_path = delta_table("bob", "bob_t")
    alice = client_for("alice")
    group = group_factory("kt_readers", users["alice"].id, {users["alice"].id: "owner", users["bob"].id: "member"})
    resource = ("catalog_namespace", schemas["alice"]) if removal == "schema share" else ("catalog_table", shared_id)
    granted = alice.post(
        "/shares",
        json={"resource_type": resource[0], "resource_id": resource[1], "group_id": group, "permission": "use"},
    )
    assert granted.status_code == 200, granted.text
    bob = kernel_of("bob")
    assert _resolve(bob, "alice_t", schemas["alice"]).status_code == 200
    assert _resolve(bob, "bob_t", schemas["bob"]).status_code == 200
    assert _shown(bob) == sorted([shared_path.name, own_path.name])

    if removal in ("share", "schema share"):
        resp = alice.delete(f"/shares/{granted.json()['id']}")
    elif removal == "membership":
        resp = alice.delete(f"/user-groups/{group}/members/{users['bob'].id}")
    else:
        resp = alice.delete(f"/user-groups/{group}")

    assert resp.status_code == 204, resp.text
    assert _shown(bob) == [own_path.name]
    assert _resolve(bob, "alice_t", schemas["alice"]).status_code in (403, 404)


def test_a_table_moved_out_of_a_shared_schema_leaves_the_kernels_folder(
    users, schemas, delta_table, kernel_of, client_for, group_factory, resource_factory
):
    table_id, path = delta_table("alice", "alice_t")
    _, own_path = delta_table("bob", "bob_t")
    alice = client_for("alice")
    group = group_factory("kt_readers", users["alice"].id, {users["alice"].id: "owner", users["bob"].id: "member"})
    share = {"resource_type": "catalog_namespace", "resource_id": schemas["alice"], "group_id": group}
    assert alice.post("/shares", json={**share, "permission": "use"}).status_code == 200
    with get_db_context() as db:
        catalog = db.get(db_models.CatalogNamespace, schemas["alice"]).parent_id
    private = resource_factory(
        db_models.CatalogNamespace, name="kt_alice_private", parent_id=catalog, level=1, owner_id=users["alice"].id
    )
    bob = kernel_of("bob")
    assert _resolve(bob, "alice_t", schemas["alice"]).status_code == 200
    assert _resolve(bob, "bob_t", schemas["bob"]).status_code == 200
    assert _shown(bob) == sorted([path.name, own_path.name])

    moved = alice.put(f"/catalog/tables/{table_id}", json={"namespace_id": private})

    assert moved.status_code == 200, moved.text
    assert _shown(bob) == [own_path.name]


def test_a_kernels_reads_recheck_its_folder_at_most_once_in_a_while(monkeypatch, schemas, delta_table, kernel_of):
    _, first = delta_table("bob", "t")
    _, second = delta_table("bob", "u")
    bob = kernel_of("bob")
    assert _resolve(bob, "t", schemas["bob"]).status_code == 200
    stray = bob.folder / "stray.parquet"
    stray.write_bytes(b"PAR1")

    assert _resolve(bob, "u", schemas["bob"]).status_code == 200
    assert _shown(bob) == sorted([first.name, second.name]), "the first recheck of a kernel is not held back"

    stray.write_bytes(b"PAR1")
    assert _resolve(bob, "t", schemas["bob"]).status_code == 200
    assert stray.exists(), "a read soon after a recheck does not recheck again"

    monkeypatch.setattr(kernel_tables, "RECHECK_EVERY_SECONDS", 0)
    assert _resolve(bob, "t", schemas["bob"]).status_code == 200
    assert not stray.exists()


def test_a_table_deleted_with_its_storage_leaves_the_kernels_folder(schemas, delta_table, kernel_of, client_for):
    table_id, path = delta_table("bob", "t")
    _, other = delta_table("bob", "u")
    bob = kernel_of("bob")
    assert _resolve(bob, "t", schemas["bob"]).status_code == 200
    assert _resolve(bob, "u", schemas["bob"]).status_code == 200

    resp = client_for("bob").delete(f"/catalog/tables/{table_id}", params={"delete_file": True})

    assert resp.status_code == 204, resp.text
    assert not path.exists()
    assert _shown(bob) == [other.name]


def test_what_no_table_lies_at_goes_with_the_next_show(schemas, delta_table, kernel_of):
    _, path = delta_table("bob", "t")
    bob = kernel_of("bob")
    (bob.folder / "stray_0a1b2c3d" / "_delta_log").mkdir(parents=True)
    (bob.folder / "stray.parquet").write_bytes(b"PAR1")

    assert _resolve(bob, "t", schemas["bob"]).status_code == 200

    assert _shown(bob) == [path.name]


@pytest.mark.parametrize("gone", ["kernel", "owner disabled"])
def test_a_gone_kernel_keeps_nothing_but_its_folder(users, schemas, delta_table, kernel_of, gone):
    _, path = delta_table("bob", "t")
    bob = kernel_of("bob")
    assert _resolve(bob, "t", schemas["bob"]).status_code == 200
    assert _shown(bob) == [path.name]
    folder = os.stat(bob.folder)
    with get_db_context() as db:
        if gone == "kernel":
            db.query(db_models.Kernel).filter(db_models.Kernel.id == bob.id).delete()
        else:
            db.get(db_models.User, users["bob"].id).disabled = True
        db.commit()

    kernel_tables.recheck()

    assert bob.folder.is_dir()
    assert (os.stat(bob.folder).st_dev, os.stat(bob.folder).st_ino) == (folder.st_dev, folder.st_ino)
    assert _shown(bob) == []
    assert (path / "_delta_log").is_dir(), "the table itself is untouched"
