"""A kernel of a shared server writes a catalog table by handing core a Parquet file staged in its own folder.

``POST /catalog/tables/write`` checks, as the kernel's owner, everything about the table before it touches the file,
takes the file out of the kernel's folder, has the compute write it as the Catalog Writer node does and registers the
table. The routes through which a kernel registered a folder it wrote itself refuse that on a server.

The writes are real: the compute is the worker embedded in the test process (``FLOWFILE_COMPUTE_BACKEND=local``), whose
jobs run here, so it writes the test's own catalog tables folder.
"""

import hashlib
import os
import shutil
import uuid
from pathlib import Path
from types import SimpleNamespace

import polars as pl
import pytest
from fastapi.testclient import TestClient

from flowfile_core import main
from flowfile_core.auth.jwt import create_kernel_token
from flowfile_core.database import models as db_models
from flowfile_core.database.connection import get_db_context
from flowfile_core.routes.catalog import KERNEL_WRITES_THROUGH_CORE
from shared.storage_config import storage
from tests.flowfile.conftest import add_test_catalog_writer, add_test_manual_input, create_test_graph, run_test_graph

SEED = pl.DataFrame({"a": [1, 2, 3], "b": ["x", "y", "z"]})
CHANGE = pl.DataFrame({"a": [2, 4], "b": ["Y", "w"]})
MERGE_MODES = ("upsert", "update", "delete")
ALL_MODES = ("overwrite", "append", "upsert", "update", "delete", "error")
VIEW_REFUSAL = "Catalog table 'v' is a view (virtual table); views cannot be written to."
SCD2_REFUSAL = (
    "Catalog table 'dim' is SCD2-tracked (managed by an SCD2 catalog writer). Kernel writes would corrupt its "
    "history: use the catalog-writer node's scd2 mode, or overwrite to rebuild it as a normal table."
)


@pytest.fixture(autouse=True)
def embedded_compute(monkeypatch):
    monkeypatch.setenv("FLOWFILE_COMPUTE_BACKEND", "local")


@pytest.fixture
def schemas(users, resource_factory):
    """A private catalog + schema for Alice and for Bob; the tables made in them go with them."""
    out = {}
    for key in ("alice", "bob"):
        catalog = resource_factory(db_models.CatalogNamespace, name=f"kw_{key}", level=0, owner_id=users[key].id)
        out[key] = resource_factory(
            db_models.CatalogNamespace, name=f"kw_{key}_s", parent_id=catalog, level=1, owner_id=users[key].id
        )
    yield out
    with get_db_context() as db:
        db.query(db_models.CatalogTable).filter(db_models.CatalogTable.namespace_id.in_(out.values())).delete(
            synchronize_session=False
        )
        db.commit()


@pytest.fixture
def delta_table(users, schemas):
    """delta_table(owner, name, frame=SEED): a real Delta table in the tables folder and its row in owner's schema."""
    made = []

    def _make(owner: str, name: str, frame: pl.DataFrame = SEED) -> tuple[int, Path]:
        path = storage.catalog_tables_directory / f"{name}_{uuid.uuid4().hex[:8]}"
        path.parent.mkdir(parents=True, exist_ok=True)
        frame.write_delta(str(path))
        with get_db_context() as db:
            row = db_models.CatalogTable(
                name=name,
                namespace_id=schemas[owner],
                owner_id=users[owner].id,
                file_path=str(path),
                storage_format="delta",
                table_type="physical",
            )
            db.add(row)
            db.commit()
            made.append(row.id)
            return row.id, path

    return _make


@pytest.fixture
def kernel_of(users):
    """kernel_of(owner): a running kernel of ``owner``; ``headers()`` signs a call as its runtime does, in the mode the
    test is in when it calls, and ``stage(frame)`` writes a frame where the runtime stages it, answering its name."""
    made = []

    def _make(owner: str) -> SimpleNamespace:
        kernel_id = f"kernel-{uuid.uuid4().hex[:8]}"
        with get_db_context() as db:
            db.add(db_models.Kernel(id=kernel_id, name="k", user_id=users[owner].id, token_id="t1"))
            db.commit()
        made.append(kernel_id)
        staging = storage.kernel_directory(kernel_id) / "catalog_writes"
        staging.mkdir(parents=True, exist_ok=True)

        def headers() -> dict:
            token = create_kernel_token(users[owner].id, kernel_id, "t1")
            return {"X-Internal-Token": token, "X-Kernel-Id": kernel_id}

        def stage(frame: pl.DataFrame) -> str:
            name = f"{uuid.uuid4().hex}.parquet"
            frame.write_parquet(staging / name)
            return name

        taken = storage.shared_directory / "node_outputs" / kernel_id / "catalog_writes"
        return SimpleNamespace(
            id=kernel_id,
            headers=headers,
            stage=stage,
            staging=staging,
            taken=taken,
            folder=storage.kernel_tables_folder(kernel_id),
        )

    yield _make
    with get_db_context() as db:
        db.query(db_models.Kernel).filter(db_models.Kernel.id.in_(made)).delete(synchronize_session=False)
        db.commit()
    for kernel_id in made:
        shutil.rmtree(storage.kernel_directory(kernel_id), ignore_errors=True)
        shutil.rmtree(storage.shared_directory / "node_outputs" / kernel_id, ignore_errors=True)


def _write(kernel, name: str, schema_id: int, file: str, mode: str = "overwrite", merge_keys=None, headers=None):
    body = {
        "name": name,
        "namespace_id": schema_id,
        "write_mode": mode,
        "merge_keys": merge_keys if merge_keys is not None else (["a"] if mode in MERGE_MODES else None),
        "description": None,
        "file": file,
    }
    sent = kernel.headers() if headers is None else headers
    return TestClient(main.app).post("/catalog/tables/write", json=body, headers=sent)


def _row(name: str, schema_id: int):
    with get_db_context() as db:
        return db.query(db_models.CatalogTable).filter_by(name=name, namespace_id=schema_id).first()


def _rows(path) -> pl.DataFrame:
    return pl.read_delta(str(path)).sort("a")


def _snapshot(folder: Path) -> dict[str, str | None]:
    """Every folder (``None``) and file (its sha256) below *folder*, by relative path."""
    found: dict[str, str | None] = {}
    for root, dirs, names in os.walk(folder):
        for name in dirs:
            found[os.path.relpath(os.path.join(root, name), folder)] = None
        for name in names:
            path = os.path.join(root, name)
            with open(path, "rb") as handle:
                found[os.path.relpath(path, folder)] = hashlib.sha256(handle.read()).hexdigest()
    return found


def _taken(kernel) -> list[str]:
    return sorted(os.listdir(kernel.taken)) if kernel.taken.is_dir() else []


def _shown(kernel) -> list[str]:
    return sorted(os.listdir(kernel.folder)) if kernel.folder.is_dir() else []


def _write_with_node(users, frame: pl.DataFrame, name: str, schema_id: int, mode: str, **writer) -> None:
    graph = create_test_graph(flow_id=uuid.uuid4().int % 10**8 + 10**8, execution_location="local")
    add_test_manual_input(graph, frame.to_dicts(), node_id=1)
    merge_keys = ["a"] if mode in (*MERGE_MODES, "scd2") else None
    add_test_catalog_writer(
        graph, 2, 1, name, schema_id, write_mode=mode, user_id=users["bob"].id, merge_keys=merge_keys, **writer
    )
    run_test_graph(graph)


@pytest.mark.parametrize("target", ["her table", "a new name in her schema"])
@pytest.mark.parametrize("mode", ALL_MODES)
def test_a_kernel_writes_nothing_its_owner_may_not_write(schemas, delta_table, kernel_of, target, mode):
    _, path = delta_table("alice", "alice_t")
    bob = kernel_of("bob")
    file = bob.stage(CHANGE)
    before = _snapshot(storage.catalog_tables_directory)

    resp = _write(bob, "alice_t" if target == "her table" else "fresh", schemas["alice"], file, mode)

    assert resp.status_code == 403, resp.text
    assert (bob.staging / file).is_file(), "core did not take the file"
    assert _taken(bob) == []
    assert _snapshot(storage.catalog_tables_directory) == before
    assert _rows(path).equals(SEED)
    assert _row("fresh", schemas["alice"]) is None


def test_a_kernel_creates_a_table_in_a_schema_its_owner_may_write(users, schemas, kernel_of):
    bob = kernel_of("bob")
    file = bob.stage(SEED)

    resp = _write(bob, "made", schemas["bob"], file)

    assert resp.status_code == 200, resp.text
    answer = resp.json()
    assert answer["name"] == "made" and answer["owner_id"] == users["bob"].id
    row = _row("made", schemas["bob"])
    assert row.owner_id == users["bob"].id and row.row_count == 3
    assert Path(row.file_path).parent == storage.catalog_tables_directory
    assert _rows(row.file_path).equals(SEED)
    assert not (bob.staging / file).exists()
    assert _taken(bob) == []


@pytest.mark.parametrize(
    "mode, expected",
    [
        ("overwrite", CHANGE),
        ("upsert", pl.DataFrame({"a": [1, 2, 3, 4], "b": ["x", "Y", "z", "w"]})),
        ("update", pl.DataFrame({"a": [1, 2, 3], "b": ["x", "Y", "z"]})),
        ("delete", pl.DataFrame({"a": [1, 3], "b": ["x", "z"]})),
    ],
)
def test_each_mode_writes_an_existing_table_of_the_kernels_owner(schemas, kernel_of, mode, expected):
    bob = kernel_of("bob")
    assert _write(bob, "t", schemas["bob"], bob.stage(SEED)).status_code == 200

    resp = _write(bob, "t", schemas["bob"], bob.stage(CHANGE), mode)

    assert resp.status_code == 200, resp.text
    assert _rows(_row("t", schemas["bob"]).file_path).equals(expected.sort("a"))


def test_an_append_with_a_new_column_evolves_the_schema(schemas, kernel_of):
    bob = kernel_of("bob")
    assert _write(bob, "t", schemas["bob"], bob.stage(SEED)).status_code == 200

    resp = _write(bob, "t", schemas["bob"], bob.stage(pl.DataFrame({"a": [4], "b": ["w"], "c": [1.5]})), "append")

    assert resp.status_code == 200, resp.text
    rows = _rows(_row("t", schemas["bob"]).file_path)
    assert rows.columns == ["a", "b", "c"]
    assert rows["a"].to_list() == [1, 2, 3, 4]
    assert rows["c"].to_list() == [None, None, None, 1.5]
    assert resp.json()["row_count"] == 4


def test_error_mode_on_an_existing_table_is_409_and_writes_nothing(schemas, kernel_of):
    bob = kernel_of("bob")
    assert _write(bob, "t", schemas["bob"], bob.stage(SEED)).status_code == 200
    before = _snapshot(storage.catalog_tables_directory)
    file = bob.stage(CHANGE)

    resp = _write(bob, "t", schemas["bob"], file, "error")

    assert resp.status_code == 409, resp.text
    assert (bob.staging / file).is_file()
    assert _snapshot(storage.catalog_tables_directory) == before


@pytest.mark.parametrize("mode", ["update", "delete"])
def test_an_update_or_delete_of_a_missing_table_is_404(schemas, kernel_of, mode):
    bob = kernel_of("bob")

    resp = _write(bob, "missing", schemas["bob"], bob.stage(CHANGE), mode)

    assert resp.status_code == 404, resp.text
    assert _row("missing", schemas["bob"]) is None
    assert _snapshot(storage.catalog_tables_directory) == {}


@pytest.mark.parametrize("mode", MERGE_MODES)
def test_a_merge_mode_without_merge_keys_is_422(schemas, kernel_of, mode):
    bob = kernel_of("bob")
    file = bob.stage(CHANGE)

    resp = _write(bob, "t", schemas["bob"], file, mode, merge_keys=[])

    assert resp.status_code == 422, resp.text
    assert resp.json()["detail"] == f"Write mode '{mode}' needs merge keys."
    assert (bob.staging / file).is_file()


@pytest.mark.parametrize("mode", ["overwrite", "append", "upsert", "update", "delete"])
def test_a_write_through_core_equals_what_the_catalog_writer_writes(users, schemas, kernel_of, mode):
    bob = kernel_of("bob")
    assert _write(bob, "by_kernel", schemas["bob"], bob.stage(SEED)).status_code == 200
    _write_with_node(users, SEED, "by_node", schemas["bob"], "overwrite")

    assert _write(bob, "by_kernel", schemas["bob"], bob.stage(CHANGE), mode).status_code == 200
    _write_with_node(users, CHANGE, "by_node", schemas["bob"], mode)

    by_kernel = _rows(_row("by_kernel", schemas["bob"]).file_path)
    by_node = _rows(_row("by_node", schemas["bob"]).file_path)
    assert by_kernel.schema == by_node.schema
    assert by_kernel.equals(by_node)
    assert _row("by_kernel", schemas["bob"]).row_count == _row("by_node", schemas["bob"]).row_count


def test_a_view_is_not_written(users, schemas, kernel_of, resource_factory):
    resource_factory(
        db_models.CatalogTable,
        name="v",
        namespace_id=schemas["bob"],
        owner_id=users["bob"].id,
        table_type="virtual",
        storage_format="virtual",
    )
    bob = kernel_of("bob")

    resp = _write(bob, "v", schemas["bob"], bob.stage(SEED))

    assert resp.status_code == 422, resp.text
    assert resp.json()["detail"] == VIEW_REFUSAL
    assert _snapshot(storage.catalog_tables_directory) == {}


def test_an_scd2_table_takes_no_append_and_is_rebuilt_by_an_overwrite_as_the_writer_does(users, schemas, kernel_of):
    for name in ("dim", "dim_node"):
        _write_with_node(users, SEED, name, schemas["bob"], "scd2")
    old_path = _row("dim", schemas["bob"]).file_path
    bob = kernel_of("bob")
    before = _snapshot(storage.catalog_tables_directory)

    refused = _write(bob, "dim", schemas["bob"], bob.stage(CHANGE), "append")

    assert refused.status_code == 422, refused.text
    assert refused.json()["detail"] == SCD2_REFUSAL
    assert _snapshot(storage.catalog_tables_directory) == before

    resp = _write(bob, "dim", schemas["bob"], bob.stage(CHANGE), "overwrite")
    _write_with_node(users, CHANGE, "dim_node", schemas["bob"], "overwrite")

    assert resp.status_code == 200, resp.text
    by_kernel, by_node = _row("dim", schemas["bob"]), _row("dim_node", schemas["bob"])
    assert by_kernel.scd2_config is None and by_node.scd2_config is None
    assert by_kernel.file_path != old_path and not Path(old_path).exists()
    assert _rows(by_kernel.file_path).equals(CHANGE.sort("a"))
    assert _rows(by_kernel.file_path).equals(_rows(by_node.file_path))


def test_a_schema_shared_for_use_only_is_not_written(
    users, schemas, delta_table, kernel_of, group_factory, grant_factory
):
    _, path = delta_table("alice", "alice_t")
    group = group_factory("kw_readers", users["admin"].id, {users["bob"].id: "member"})
    grant_factory("catalog_namespace", schemas["alice"], group, "use")
    bob = kernel_of("bob")
    before = _snapshot(storage.catalog_tables_directory)

    for name in ("alice_t", "fresh"):
        resp = _write(bob, name, schemas["alice"], bob.stage(CHANGE))
        assert resp.status_code == 403, resp.text
    assert _snapshot(storage.catalog_tables_directory) == before
    assert _rows(path).equals(SEED)


@pytest.mark.parametrize(
    "file",
    ["../x.parquet", "sub/x.parquet", "x.parquet/..", "x.csv", ".parquet", "é.parquet", "x y.parquet", "x.parquet\n"]
    + ["-" * 129 + ".parquet", "-" * 20000],
    ids=["dots", "folder", "dots after", "csv", "no name", "accent", "space", "newline", "too long", "all dashes"],
)
def test_a_staged_file_name_that_is_no_bare_parquet_name_is_refused(schemas, kernel_of, file):
    bob = kernel_of("bob")
    SEED.write_parquet(storage.kernel_directory(bob.id) / "x.parquet")

    resp = _write(bob, "t", schemas["bob"], file)

    assert resp.status_code == 422, resp.text
    assert _row("t", schemas["bob"]) is None
    assert _taken(bob) == []
    assert (storage.kernel_directory(bob.id) / "x.parquet").is_file()


def test_a_kernel_names_only_a_file_of_its_own_folder(schemas, kernel_of):
    bob, carol = kernel_of("bob"), kernel_of("carol")
    file = carol.stage(CHANGE)

    resp = _write(bob, "t", schemas["bob"], file)

    assert resp.status_code == 422, resp.text
    assert _row("t", schemas["bob"]) is None
    assert (carol.staging / file).is_file(), "the other kernel's file stays where it is"
    assert _taken(bob) == [] and _taken(carol) == []


def test_a_write_the_compute_refuses_is_answered_without_a_path_of_this_server(schemas, kernel_of):
    bob = kernel_of("bob")
    assert _write(bob, "t", schemas["bob"], bob.stage(SEED)).status_code == 200
    without_the_key = CHANGE.drop("a")

    resp = _write(bob, "t", schemas["bob"], bob.stage(without_the_key), mode="upsert", merge_keys=["a"])

    assert resp.status_code == 422, resp.text
    detail = resp.json()["detail"]
    assert detail.startswith("Writing catalog table 't' failed: ")
    assert str(storage.base_directory) not in detail and str(storage.catalog_tables_directory) not in detail
    assert _taken(bob) == []


def _symlink(link: Path, target: Path, *, folder: bool = False) -> None:
    try:
        link.symlink_to(target, target_is_directory=folder)
    except OSError:
        pytest.skip("symlinks unavailable")


@pytest.mark.parametrize("staged", ["missing", "link to a table's file", "link outside", "linked folder", "folder"])
def test_a_staged_file_that_is_no_regular_file_of_the_kernels_folder_is_refused(
    tmp_path, schemas, delta_table, kernel_of, staged
):
    _, alice_path = delta_table("alice", "alice_t")
    alice_file = next(alice_path.rglob("*.parquet"))
    outside = tmp_path / "outside" / "secret.parquet"
    outside.parent.mkdir()
    CHANGE.write_parquet(outside)
    bob = kernel_of("bob")
    name = f"{uuid.uuid4().hex}.parquet"
    if staged == "link to a table's file":
        _symlink(bob.staging / name, alice_file)
    elif staged == "link outside":
        _symlink(bob.staging / name, outside)
    elif staged == "linked folder":
        CHANGE.write_parquet(outside.parent / name)
        shutil.rmtree(bob.staging)
        _symlink(bob.staging, outside.parent, folder=True)
    elif staged == "folder":
        (bob.staging / name).mkdir()
    before = _snapshot(storage.catalog_tables_directory)
    outside_before = _snapshot(outside.parent)

    resp = _write(bob, "t", schemas["bob"], name)

    assert resp.status_code == 422, resp.text
    assert isinstance(resp.json()["detail"], str)
    assert _row("t", schemas["bob"]) is None
    assert _snapshot(storage.catalog_tables_directory) == before
    assert _snapshot(outside.parent) == outside_before
    assert _rows(alice_path).equals(SEED)
    assert _taken(bob) == []


def test_a_persons_sign_in_writes_nothing(schemas, kernel_of, client_for):
    bob = kernel_of("bob")
    file = bob.stage(SEED)

    resp = _write(bob, "t", schemas["bob"], file, headers={**client_for("bob").headers, "X-Kernel-Id": bob.id})

    assert resp.status_code == 403, resp.text
    assert resp.json()["detail"] == "Only a kernel writes a catalog table through this route."
    assert (bob.staging / file).is_file()


def test_a_namespace_no_remote_catalog_lists_for_the_owner_is_404(schemas, kernel_of):
    bob = kernel_of("bob")
    file = bob.stage(SEED)

    resp = _write(bob, "t", -5, file)

    assert resp.status_code == 404, resp.text
    assert resp.json()["detail"] == "Namespace not found"
    assert (bob.staging / file).is_file()


def _from_data(kernel, schema_id: int, path: Path, name: str = "bob_t"):
    body = {
        "name": name,
        "table_path": str(path),
        "namespace_id": schema_id,
        "storage_format": "delta",
        "schema_columns": [{"name": "a", "dtype": "Int64"}],
        "row_count": 1,
        "column_count": 1,
        "size_bytes": 10,
    }
    return TestClient(main.app).post("/catalog/tables/from-data", json=body, headers=kernel.headers())


def _refresh(kernel, table_id: int, path: Path | None):
    body = {"row_count": 1, "size_bytes": 10, "schema_columns": [{"name": "a", "dtype": "Int64"}]}
    if path is not None:
        body["table_path"] = str(path)
    return TestClient(main.app).post(f"/catalog/tables/{table_id}/refresh", json=body, headers=kernel.headers())


def test_a_kernel_registers_no_folder_it_wrote_itself_on_a_server(schemas, delta_table, kernel_of):
    bob = kernel_of("bob")
    folder = storage.catalog_tables_directory / f"bob_new_{uuid.uuid4().hex[:8]}"
    SEED.write_delta(str(folder))
    table_id, own = delta_table("bob", "bob_own")

    registered = _from_data(bob, schemas["bob"], folder)
    refreshed = _refresh(bob, table_id, own)
    without_a_path = _refresh(bob, table_id, None)

    assert (registered.status_code, registered.json()["detail"]) == (403, KERNEL_WRITES_THROUGH_CORE)
    assert (refreshed.status_code, refreshed.json()["detail"]) == (403, KERNEL_WRITES_THROUGH_CORE)
    assert (without_a_path.status_code, without_a_path.json()["detail"]) == (403, KERNEL_WRITES_THROUGH_CORE)
    assert _row("bob_t", schemas["bob"]) is None
    with get_db_context() as db:
        assert db.get(db_models.CatalogTable, table_id).row_count is None


def test_off_a_server_a_kernel_still_registers_a_folder_it_wrote(monkeypatch, schemas, kernel_of, resource_factory):
    bob = kernel_of("bob")
    monkeypatch.setenv("FLOWFILE_MODE", "electron")
    folder = storage.catalog_tables_directory / f"kw_electron_{uuid.uuid4().hex[:8]}"
    SEED.write_delta(str(folder))
    taken = storage.catalog_tables_directory / f"kw_taken_{uuid.uuid4().hex[:8]}"
    SEED.write_delta(str(taken))
    try:
        resource_factory(
            db_models.CatalogTable,
            name="kw_other",
            namespace_id=schemas["alice"],
            owner_id=1,
            file_path=str(taken),
            storage_format="delta",
        )

        registered = _from_data(bob, schemas["bob"], folder)
        refused = _from_data(bob, schemas["bob"], taken, name="bob_alias")
        refreshed = _refresh(bob, registered.json()["id"], folder)

        assert registered.status_code == 201, registered.text
        assert refused.status_code == 409, refused.text
        assert refreshed.status_code == 200, refreshed.text
        assert refreshed.json()["row_count"] == 1
    finally:
        shutil.rmtree(folder, ignore_errors=True)
        shutil.rmtree(taken, ignore_errors=True)


def test_a_table_deleted_without_its_storage_leaves_the_kernels_folder(schemas, delta_table, kernel_of, client_for):
    table_id, path = delta_table("bob", "t")
    _, other = delta_table("bob", "u")
    bob = kernel_of("bob")
    params = {"namespace_id": schemas["bob"]}
    for name in ("t", "u"):
        resolved = TestClient(main.app).get(
            "/catalog/tables/resolve", params={"q": name, **params}, headers=bob.headers()
        )
        assert resolved.status_code == 200, resolved.text
    assert _shown(bob) == sorted([path.name, other.name])

    resp = client_for("bob").delete(f"/catalog/tables/{table_id}", params={"delete_file": False})

    assert resp.status_code == 204, resp.text
    assert (path / "_delta_log").is_dir(), "the table's own storage stays"
    assert _shown(bob) == [other.name]


@pytest.mark.parametrize("change", ["disabled", "deleted"])
def test_a_disabled_or_deleted_owner_leaves_their_kernels_folder_empty(
    users, schemas, delta_table, kernel_of, client_for, change
):
    _, path = delta_table("bob", "t")
    bob = kernel_of("bob")
    resolved = TestClient(main.app).get(
        "/catalog/tables/resolve", params={"q": "t", "namespace_id": schemas["bob"]}, headers=bob.headers()
    )
    assert resolved.status_code == 200, resolved.text
    assert _shown(bob) == [path.name]
    admin = client_for("admin")

    if change == "disabled":
        resp = admin.put(f"/auth/users/{users['bob'].id}", json={"disabled": True})
    else:
        resp = admin.delete(f"/auth/users/{users['bob'].id}")

    assert resp.status_code == 200, resp.text
    assert bob.folder.is_dir()
    assert _shown(bob) == []
    assert (path / "_delta_log").is_dir()
