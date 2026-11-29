"""A kernel container of a multi-user server reads only the catalog tables its owner may read and writes one only
through core, on a real kernel image.

Core runs as a server on this machine (``FLOWFILE_MODE=server``, the manager's host branch): a kernel binds its own
folder of tables read-only at ``/catalog_tables``, which core fills when the kernel resolves a table its owner may
read (``kernel_tables.show``), and ``flowfile_ctx.write_catalog_table`` stages Parquet in the kernel's folder for
``POST /catalog/tables/write``. Core is served in this process on a free port, its internal storage in a scratch
folder, and writes on the worker embedded here (``FLOWFILE_COMPUTE_BACKEND=local``). Every kernel id starts with
``ffe2e-`` and its container is removed afterwards.

Run on its own, with a kernel image built from this checkout::

    FLOWFILE_KERNEL_IMAGE_BASE=<that image> poetry run pytest \
        flowfile_core/tests/sharing/test_sharing_kernel_tables_docker.py -m kernel

Skipped without Docker or without that image; the case of an older image is skipped without
``edwardvaneechoud/flowfile-kernel-base:0.7.1`` on this machine, which is never pulled.
"""

import asyncio
import hashlib
import json
import os
import socket
import subprocess
import threading
import time
import uuid
from pathlib import Path
from types import SimpleNamespace

import docker
import polars as pl
import pytest

from flowfile_core.database import models as db_models
from flowfile_core.database.connection import get_db_context
from flowfile_core.kernel.images import _kernel_image_base
from flowfile_core.kernel.manager import KernelManager
from flowfile_core.kernel.models import ExecuteRequest, ImageFlavour, KernelConfig
from shared.storage_config import storage

BASE_IMAGE = _kernel_image_base()
OLD_IMAGE = "edwardvaneechoud/flowfile-kernel-base:0.7.1"
MARK = "FFE2E-RESULT "
SEED = {"a": [1, 2, 3], "b": ["x", "y", "z"]}
MERGE_MODES = ("upsert", "update", "delete")


def _image_present(image: str) -> bool:
    try:
        return subprocess.run(["docker", "image", "inspect", image], capture_output=True, timeout=30).returncode == 0
    except (OSError, subprocess.TimeoutExpired):
        return False


pytestmark = [
    pytest.mark.kernel,
    pytest.mark.skipif(not _image_present(BASE_IMAGE), reason=f"no Docker, or no kernel image {BASE_IMAGE} here"),
]


def _free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


@pytest.fixture
def server(tmp_path, monkeypatch):
    """Core as a multi-user server on this machine, its internal storage (and so the kernels' shared folder and the
    catalog tables folder) in a scratch folder."""
    from flowfile_core import artifacts
    from flowfile_core.auth import jwt

    base = tmp_path / "internal"
    monkeypatch.setenv("FLOWFILE_MODE", "server")
    monkeypatch.setenv("FLOWFILE_SHARED_DIR", os.path.join(base, "temp", "kernel_shared"))
    monkeypatch.setenv("FLOWFILE_COMPUTE_BACKEND", "local")
    # Startup GC reaps nothing of anyone else's.
    monkeypatch.setenv("FLOWFILE_KERNEL_GC", "0")
    monkeypatch.setenv("FLOWFILE_INTERNAL_TOKEN", uuid.uuid4().hex)
    monkeypatch.setattr(jwt, "_internal_token", None)
    monkeypatch.setattr(storage, "_base_dir", base)
    storage._ensure_directories()
    artifacts.reset_storage_backend()
    yield storage
    artifacts.reset_storage_backend()


@pytest.fixture
def core_url(server, monkeypatch):
    """Core served on a free port, reachable from a kernel container as ``host.docker.internal``."""
    import uvicorn

    from flowfile_core.main import app

    port = _free_port()
    uvicorn_server = uvicorn.Server(uvicorn.Config(app, host="0.0.0.0", port=port, log_level="warning"))
    thread = threading.Thread(target=uvicorn_server.run, daemon=True)
    thread.start()
    deadline = time.monotonic() + 30
    while not uvicorn_server.started and time.monotonic() < deadline:
        time.sleep(0.2)
    assert uvicorn_server.started, "core did not start"
    monkeypatch.setenv("FLOWFILE_CORE_URL", f"http://host.docker.internal:{port}")
    yield f"http://127.0.0.1:{port}"
    uvicorn_server.should_exit = True
    thread.join(timeout=10)


@pytest.fixture
def make_manager(core_url, monkeypatch):
    """make_manager(): the kernel manager a core starting now builds, over this test's shared folder."""
    import flowfile_core.kernel as kernel_package

    # A manager's start removes stopped pip-resolver containers of any install; none of this test's.
    monkeypatch.setattr(KernelManager, "_remove_orphan_build_containers", lambda self: None)

    def _make() -> KernelManager:
        manager = KernelManager(shared_volume_path=str(storage.shared_directory))
        monkeypatch.setattr(kernel_package, "get_kernel_manager", lambda: manager)
        return manager

    return _make


class _Kernels:
    """The kernels a test starts, each deleted with the manager that holds it last, and its container removed."""

    def __init__(self, users):
        self._users = users
        self._held: dict[str, KernelManager] = {}

    def start(self, manager: KernelManager, owner: str, image: str | None = None) -> str:
        kernel_id = f"ffe2e-{uuid.uuid4().hex[:12]}"
        config = KernelConfig(
            id=kernel_id,
            name="kernel tables e2e",
            image_flavour=ImageFlavour.CUSTOM if image else ImageFlavour.BASE,
            custom_image=image,
            cpu_cores=1.0,
            memory_gb=2.0,
        )
        self._held[kernel_id] = manager
        asyncio.run(manager.create_kernel(config, user_id=self._users[owner].id))
        manager.start_kernel_sync(kernel_id)
        return kernel_id

    def moved(self, kernel_id: str, manager: KernelManager) -> None:
        self._held[kernel_id] = manager

    def remove_all(self) -> None:
        for kernel_id, manager in self._held.items():
            try:
                asyncio.run(manager.delete_kernel(kernel_id))
            except Exception as exc:  # noqa: BLE001
                print(f"Could not delete kernel {kernel_id}: {exc}")
            finally:
                subprocess.run(["docker", "rm", "-f", f"flowfile-kernel-{kernel_id}"], capture_output=True)


@pytest.fixture
def kernels(server, users):
    held = _Kernels(users)
    try:
        yield held
    finally:
        held.remove_all()


@pytest.fixture
def schemas(server, users, resource_factory):
    """Private schemas, each in a catalog of its own: Bob's, Alice's, and one of Alice's for a `use` grant."""
    out = {}
    for key, owner in (("bob", "bob"), ("alice", "alice"), ("alice_use", "alice")):
        catalog = resource_factory(db_models.CatalogNamespace, name=f"kte_{key}", level=0, owner_id=users[owner].id)
        out[key] = resource_factory(
            db_models.CatalogNamespace, name=f"kte_{key}_s", parent_id=catalog, level=1, owner_id=users[owner].id
        )
    yield out
    with get_db_context() as db:
        db.query(db_models.CatalogTable).filter(db_models.CatalogTable.namespace_id.in_(out.values())).delete(
            synchronize_session=False
        )
        db.commit()


@pytest.fixture
def delta_table(users, schemas):
    """delta_table(schema, name, frame=SEED): a real Delta table in the tables folder, its row in that schema."""

    def _make(schema: str, name: str, frame: dict = SEED) -> SimpleNamespace:
        owner = "bob" if schema == "bob" else "alice"
        path = storage.catalog_tables_directory / f"{name}_{uuid.uuid4().hex[:8]}"
        pl.DataFrame(frame).write_delta(str(path))
        with get_db_context() as db:
            row = db_models.CatalogTable(
                name=name,
                namespace_id=schemas[schema],
                owner_id=users[owner].id,
                file_path=str(path),
                storage_format="delta",
                table_type="physical",
            )
            db.add(row)
            db.commit()
            return SimpleNamespace(id=row.id, name=name, path=path)

    return _make


_PRELUDE = """
import json, os
import polars as pl


def raised(call):
    try:
        call()
    except Exception as exc:
        return [type(exc).__name__, str(exc)]
    return None


def tree(root):
    return sorted(
        os.path.relpath(os.path.join(folder, name), root)
        for folder, dirs, files in os.walk(root)
        for name in dirs + files
    )


def mount_options(target):
    return [line.split()[3] for line in open("/proc/mounts") if line.split()[1] == target]


out = {}
"""


def _cell(manager: KernelManager, kernel_id: str, body: str, **values) -> dict:
    """Run *body* in the kernel after the prelude, with *values* bound as names; answers the cell's ``out``."""
    bound = "".join(f"{name} = {value!r}\n" for name, value in values.items())
    code = _PRELUDE + bound + body + f"\nprint({MARK!r} + json.dumps(out, default=str))\n"
    result = manager.execute_sync(kernel_id, ExecuteRequest(node_id=1, code=code))
    assert result.success, f"{result.error}\n--- stdout\n{result.stdout}\n--- stderr\n{result.stderr}"
    line = next((line for line in result.stdout.splitlines() if line.startswith(MARK)), None)
    assert line is not None, result.stdout
    return json.loads(line[len(MARK) :])


def _rows(path) -> list[dict]:
    return pl.read_delta(str(path)).sort("a").to_dicts()


def _frame_rows(frame: dict) -> list[dict]:
    return pl.DataFrame(frame).sort("a").to_dicts()


def _row(name: str, schema_id: int):
    with get_db_context() as db:
        return db.query(db_models.CatalogTable).filter_by(name=name, namespace_id=schema_id).first()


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


def _listing(folder: Path) -> list[str]:
    return sorted(os.listdir(folder)) if folder.is_dir() else []


def _staged(kernel_id: str) -> list[str]:
    """What is left in the kernel's staging folder, and in core's folder of files taken out of it."""
    return _listing(storage.kernel_directory(kernel_id) / "catalog_writes") + _listing(
        storage.shared_directory / "node_outputs" / kernel_id / "catalog_writes"
    )


_READ_OWN = """
read = lambda **kwargs: flowfile_ctx.read_catalog_table(table, namespace_id=ns, **kwargs).collect().sort("a").to_dicts()
out["rows"] = read()
"""


def test_a_kernel_sees_only_the_tables_its_owner_may_read(
    users, schemas, delta_table, make_manager, kernels, group_factory, grant_factory
):
    own = delta_table("bob", "own_t")
    hers = delta_table("alice", "her_t")
    shared = delta_table("alice", "shared_t", {"a": [7], "b": ["s"]})
    group = group_factory("kte_readers", users["admin"].id, {users["bob"].id: "member"})
    grant_factory("catalog_table", shared.id, group)
    manager = make_manager()
    kernel_id = kernels.start(manager, "bob")

    started = _cell(
        manager,
        kernel_id,
        """
out["client"] = hasattr(flowfile_ctx, "_write_catalog_table_via_core")
out["tables"] = tree("/catalog_tables")
out["options"] = mount_options("/catalog_tables")
out["write"] = raised(lambda: open("/catalog_tables/x", "w"))
out["via_core"] = os.environ.get("FLOWFILE_KERNEL_TABLES_VIA_CORE")
""",
    )

    assert started["client"], f"{BASE_IMAGE} has no client that writes through core"
    assert started["tables"] == [], "nothing is shown before a read"
    assert len(started["options"]) == 1 and "ro" in started["options"][0].split(","), started["options"]
    assert started["write"] is not None and "Read-only file system" in started["write"][1], started["write"]
    assert started["via_core"] == "1"

    first = _cell(manager, kernel_id, _READ_OWN, table="own_t", ns=schemas["bob"])
    assert first["rows"] == _frame_rows(SEED)
    pl.DataFrame({"a": [4], "b": ["w"]}).write_delta(str(own.path), mode="append")

    second = _cell(
        manager,
        kernel_id,
        _READ_OWN
        + """
out["first_version"] = read(delta_version=0)
out["hers"] = raised(lambda: flowfile_ctx.read_catalog_table("her_t", namespace_id=alice_ns))
out["listed"] = sorted(os.listdir("/catalog_tables"))
out["tables"] = tree("/catalog_tables")
""",
        table="own_t",
        ns=schemas["bob"],
        alice_ns=schemas["alice"],
    )

    assert second["rows"] == _frame_rows({"a": [1, 2, 3, 4], "b": ["x", "y", "z", "w"]})
    assert second["first_version"] == _frame_rows(SEED)
    assert second["listed"] == [own.path.name]
    # The resolve answers 403 and the client raises httpx's error as it is.
    assert second["hers"][0] == "PermissionError" and second["hers"][1].startswith("Not authorized"), second["hers"]
    assert hers.path.is_dir() and _rows(hers.path) == _frame_rows(SEED), "her table is on the host"
    assert not [entry for entry in second["tables"] if hers.path.name in entry]
    assert _listing(storage.kernel_tables_folder(kernel_id)) == [own.path.name]

    granted = _cell(
        manager,
        kernel_id,
        _READ_OWN + 'out["listed"] = sorted(os.listdir("/catalog_tables"))\n',
        table="shared_t",
        ns=schemas["alice"],
    )

    assert granted["rows"] == [{"a": 7, "b": "s"}]
    assert granted["listed"] == sorted([own.path.name, shared.path.name])
    assert hers.path.name not in _listing(storage.kernel_tables_folder(kernel_id))


_WRITE = """
ref = flowfile_ctx.write_catalog_table(frame, table, namespace_id=ns, write_mode=mode, merge_keys=keys)
out["ref"] = {"name": ref.name, "id": ref.id, "schema": ref.schema.id, "rows": ref.row_count, "path": ref.file_path}
"""

_STEPS = [
    ("overwrite", SEED, None, {"a": [1, 2, 3], "b": ["x", "y", "z"]}),
    ("append", {"a": [4], "b": ["w"]}, None, {"a": [1, 2, 3, 4], "b": ["x", "y", "z", "w"]}),
    ("upsert", {"a": [2, 5], "b": ["Y", "v"]}, ["a"], {"a": [1, 2, 3, 4, 5], "b": ["x", "Y", "z", "w", "v"]}),
    ("update", {"a": [3, 9], "b": ["Z", "q"]}, ["a"], {"a": [1, 2, 3, 4, 5], "b": ["x", "Y", "Z", "w", "v"]}),
    ("delete", {"a": [1, 5], "b": ["-", "-"]}, ["a"], {"a": [2, 3, 4], "b": ["Y", "Z", "w"]}),
]


def test_a_kernel_writes_a_table_through_core_in_every_mode_and_reads_it_back(users, schemas, make_manager, kernels):
    manager = make_manager()
    kernel_id = kernels.start(manager, "bob")
    ns = schemas["bob"]
    location = None

    for mode, frame, keys, expected in _STEPS:
        answer = _cell(
            manager,
            kernel_id,
            "frame = pl.DataFrame(data)\n" + _WRITE,
            data=frame,
            table="made",
            ns=ns,
            mode=mode,
            keys=keys,
        )

        row = _row("made", ns)
        assert row is not None and row.owner_id == users["bob"].id, mode
        assert _rows(row.file_path) == _frame_rows(expected), mode
        assert answer["ref"] == {
            "name": "made",
            "id": row.id,
            "schema": ns,
            "rows": len(expected["a"]),
            "path": row.file_path,
        }, mode
        assert Path(row.file_path).parent == storage.catalog_tables_directory
        assert location in (None, row.file_path), "a write into the table keeps its folder"
        location = row.file_path
        assert _staged(kernel_id) == [], mode

    refused = _cell(
        manager,
        kernel_id,
        'out["error"] = raised(lambda: flowfile_ctx.write_catalog_table(pl.DataFrame(data), "made", '
        'namespace_id=ns, write_mode="error"))\n',
        data=SEED,
        ns=ns,
    )

    assert refused["error"] is not None and refused["error"][0] == "FileExistsError", refused["error"]
    assert _rows(location) == _frame_rows(_STEPS[-1][3])
    assert _staged(kernel_id) == []

    lazy = _cell(
        manager,
        kernel_id,
        'frame = pl.LazyFrame(data).filter(pl.col("a") > 6)\n' + _WRITE,
        data={"a": [6, 7, 8], "b": ["r", "s", "t"]},
        table="lazy_made",
        ns=ns,
        mode="overwrite",
        keys=None,
    )

    lazy_row = _row("lazy_made", ns)
    assert lazy["ref"]["name"] == "lazy_made" and lazy["ref"]["id"] == lazy_row.id
    assert _rows(lazy_row.file_path) == [{"a": 7, "b": "s"}, {"a": 8, "b": "t"}]
    assert _staged(kernel_id) == []

    back = _cell(
        manager,
        kernel_id,
        """
out["made"] = flowfile_ctx.read_catalog_table("made", namespace_id=ns).collect().sort("a").to_dicts()
out["lazy_made"] = ref.read().collect().sort("a").to_dicts()
out["listed"] = sorted(os.listdir("/catalog_tables"))
""",
        ns=ns,
    )

    assert back["made"] == _rows(location)
    assert back["lazy_made"] == _rows(lazy_row.file_path)
    assert back["listed"] == sorted([Path(location).name, Path(lazy_row.file_path).name])


def test_a_kernel_writes_nothing_its_owner_may_not_write(
    users, schemas, delta_table, make_manager, kernels, group_factory, grant_factory
):
    hers = delta_table("alice", "her_t")
    used = delta_table("alice_use", "used_t")
    group = group_factory("kte_users", users["admin"].id, {users["bob"].id: "member"})
    grant_factory("catalog_namespace", schemas["alice_use"], group, "use")
    manager = make_manager()
    kernel_id = kernels.start(manager, "bob")
    tables = storage.catalog_tables_directory
    before = _snapshot(tables)

    answer = _cell(
        manager,
        kernel_id,
        """
frame = pl.DataFrame({"a": [2, 4], "b": ["Y", "w"]})
her_catalog = flowfile_ctx.CatalogRef(id=0, name="kte_alice")
her_schema = flowfile_ctx.SchemaRef(id=alice_ns, name="kte_alice_s", catalog=her_catalog)
her_ref = flowfile_ctx.TableRef(name="her_t", schema=her_schema)
keys_for = lambda mode: ["a"] if mode in ("upsert", "update", "delete") else None
out["her_by_namespace"] = raised(lambda: flowfile_ctx.write_catalog_table(frame, "her_t", namespace_id=alice_ns))
out["her_by_ref"] = {
    mode: raised(lambda: her_ref.write(frame, write_mode=mode, merge_keys=keys_for(mode)))
    for mode in ("overwrite", "append", "upsert", "update", "delete", "error")
}
out["new_in_her_schema"] = raised(lambda: flowfile_ctx.TableRef(name="fresh", schema=her_schema).write(frame))
out["can_read_used"] = flowfile_ctx.read_catalog_table("used_t", namespace_id=use_ns).collect().height
used_schema = flowfile_ctx.SchemaRef(id=use_ns, name="kte_alice_use_s", catalog=her_catalog)
out["used_by_ref"] = {
    name: raised(lambda: flowfile_ctx.TableRef(name=name, schema=used_schema).write(frame, write_mode="append"))
    for name in ("fresh", "used_t")
}
out["staged"] = sorted(os.listdir("/shared/catalog_writes"))
""",
        alice_ns=schemas["alice"],
        use_ns=schemas["alice_use"],
    )

    assert answer["staged"] == [] and _staged(kernel_id) == []
    assert _snapshot(tables) == before, "no file of the tables folder changed and none was added"
    assert _rows(hers.path) == _frame_rows(SEED) and _rows(used.path) == _frame_rows(SEED)
    assert _row("fresh", schemas["alice"]) is None and _row("fresh", schemas["alice_use"]) is None
    assert answer["can_read_used"] == 3, "the `use` grant reads"
    # Her schema is not listed to him at all, so the client finds no schema to write into.
    assert answer["her_by_namespace"] == ["LookupError", f"Namespace id={schemas['alice']} not found in any catalog"]
    for mode, error in answer["her_by_ref"].items():
        assert error == ["PermissionError", "Not authorized to create items in this namespace"], mode
    assert answer["new_in_her_schema"] == ["PermissionError", "Not authorized to create items in this namespace"]
    for name, error in answer["used_by_ref"].items():
        assert error is not None and error[0] == "PermissionError", (name, error)


@pytest.mark.skipif(not _image_present(OLD_IMAGE), reason=f"{OLD_IMAGE} is not on this machine (never pulled)")
def test_a_kernel_image_before_0_7_2_reads_a_table_and_cannot_write_one(
    users, schemas, delta_table, make_manager, kernels
):
    own = delta_table("bob", "own_t")
    manager = make_manager()
    kernel_id = kernels.start(manager, "bob", image=OLD_IMAGE)
    assert manager.get_kernel_sync(kernel_id).kernel_version == "0.7.1"

    first = _cell(
        manager,
        kernel_id,
        _READ_OWN + 'out["client"] = hasattr(flowfile_ctx, "_write_catalog_table_via_core")\n',
        table="own_t",
        ns=schemas["bob"],
    )
    assert first["client"] is False
    assert first["rows"] == _frame_rows(SEED)
    pl.DataFrame({"a": [4], "b": ["w"]}).write_delta(str(own.path), mode="append")
    tables = storage.catalog_tables_directory
    before = _snapshot(tables)

    answer = _cell(
        manager,
        kernel_id,
        _READ_OWN
        + """
out["first_version"] = read(delta_version=0)
frame = pl.DataFrame({"a": [9], "b": ["q"]})
out["new"] = raised(lambda: flowfile_ctx.write_catalog_table(frame, "old_made", namespace_id=ns))
out["append"] = raised(lambda: flowfile_ctx.write_catalog_table(frame, table, namespace_id=ns, write_mode="append"))
out["listed"] = sorted(os.listdir("/catalog_tables"))
""",
        table="own_t",
        ns=schemas["bob"],
    )

    assert answer["rows"] == _frame_rows({"a": [1, 2, 3, 4], "b": ["x", "y", "z", "w"]})
    assert answer["first_version"] == _frame_rows(SEED)
    assert answer["new"][0] == "OSError" and "Read-only file system" in answer["new"][1], answer["new"]
    assert answer["append"] is not None and "Read-only file system" in answer["append"][1], answer["append"]
    assert _row("old_made", schemas["bob"]) is None
    assert _snapshot(tables) == before, "no file of the tables folder changed and none was added"
    assert answer["listed"] == [own.path.name]


def test_a_kernel_started_off_a_server_is_started_again_with_its_tables_read_only(
    users, schemas, delta_table, make_manager, kernels, monkeypatch
):
    own = delta_table("bob", "own_t")
    client = docker.from_env()
    monkeypatch.setenv("FLOWFILE_MODE", "electron")
    desktop = make_manager()
    kernel_id = kernels.start(desktop, "bob")
    first_container = desktop.get_kernel_sync(kernel_id).container_id
    probe = 'out["options"] = mount_options("/catalog_tables")\nout["listed"] = sorted(os.listdir("/catalog_tables"))\n'

    off_a_server = _cell(desktop, kernel_id, probe)

    assert "rw" in off_a_server["options"][0].split(","), off_a_server["options"]
    assert own.path.name in off_a_server["listed"], "off a server the kernel has the whole tables folder"

    monkeypatch.setenv("FLOWFILE_MODE", "server")
    server_core = make_manager()
    kernels.moved(kernel_id, server_core)

    with pytest.raises(docker.errors.NotFound):
        client.containers.get(first_container)
    server_core.start_kernel_sync(kernel_id)
    second_container = server_core.get_kernel_sync(kernel_id).container_id
    assert second_container is not None and second_container != first_container
    mounts = {m["Destination"]: m for m in client.containers.get(second_container).attrs["Mounts"]}
    assert mounts["/catalog_tables"]["RW"] is False
    assert mounts["/catalog_tables"]["Source"] == str(storage.kernel_tables_folder(kernel_id))

    on_a_server = _cell(server_core, kernel_id, probe)

    assert "ro" in on_a_server["options"][0].split(","), on_a_server["options"]
    assert on_a_server["listed"] == []
