"""A kernel mounts its own folder of the shared folder, ``kernels/<kernel id>``, and its owner's files at
``user_files`` in it, and nothing else of the mount those are in; on a server, where it saw the catalog tables folder,
only the tables core showed it, read-only. The first tests read the container's run arguments (no Docker); the rest
run a kernel image over a real volume and a real bind."""

import os
import subprocess
import uuid
from types import SimpleNamespace

import docker.utils
import pytest

from flowfile_core.kernel import manager as manager_module
from flowfile_core.kernel.manager import _OLD_DOCKER, _SUBPATH_MIN_API, KernelManager, KernelMountRefused
from flowfile_core.kernel.models import KernelInfo, KernelState
from shared.storage_config import storage

VOLUME = "flowfile-internal-storage"


def _manager(storage_dir, *, source=VOLUME, mount_type="volume", api="1.47", client=None, owners=None):
    """A manager as a core in a container builds it, its internal storage being *source* mounted at *storage_dir*.

    *api* stands in for the Engine API of a Docker older than the one at hand; *client* is a real Docker client.
    """
    mgr = KernelManager.__new__(KernelManager)
    mgr._shared_volume = _shared(storage_dir)
    mgr._catalog_tables_dir = f"{storage_dir}/catalog_tables"
    mgr._kernel_volume = source
    mgr._kernel_volume_type = mount_type
    mgr._kernel_mount_target = str(storage_dir)
    mgr._catalog_volume = None
    mgr._docker_network = None
    mgr._core_instance_id = mgr._runtime_id = "x"
    mgr._started_here = set()
    mgr._kernel_owners = {"k": 7} if owners is None else owners
    mgr._docker = client or SimpleNamespace(api=SimpleNamespace(api_version=api))
    mgr._subpaths_unsupported = docker.utils.version_lt(mgr._docker.api.api_version, _SUBPATH_MIN_API)
    return mgr


def _kernel(kernel_id: str = "k") -> KernelInfo:
    return KernelInfo(id=kernel_id, name=kernel_id, memory_gb=1, cpu_cores=1)


def _mounts(mgr) -> list[dict]:
    return mgr._build_run_kwargs("k", _kernel(), {})["mounts"]


def _shared(storage_dir, *parts: str) -> str:
    """A folder of the shared folder as core joins it, with the host's separator."""
    return os.path.join(str(storage_dir), "temp", "kernel_shared", *parts)


def test_of_a_named_volume_a_kernel_mounts_its_folder_and_its_owners_files_by_subpath(tmp_path):
    folder = _shared(tmp_path, "kernels", "k")
    assert _mounts(_manager(tmp_path)) == [
        {
            "Target": folder,
            "Source": VOLUME,
            "Type": "volume",
            "ReadOnly": False,
            "VolumeOptions": {"Subpath": "temp/kernel_shared/kernels/k"},
        },
        {
            "Target": os.path.join(folder, "user_files"),
            "Source": VOLUME,
            "Type": "volume",
            "ReadOnly": False,
            "VolumeOptions": {"Subpath": "temp/kernel_shared/owners/7"},
        },
    ]


def test_of_a_bind_a_kernel_mounts_the_matching_subfolders(tmp_path):
    mounts = _mounts(_manager(tmp_path, source="/srv/flowfile/internal", mount_type="bind"))
    assert [(m["Target"], m["Source"], m["Type"]) for m in mounts] == [
        (_shared(tmp_path, "kernels", "k"), "/srv/flowfile/internal/temp/kernel_shared/kernels/k", "bind"),
        (
            _shared(tmp_path, "kernels", "k", "user_files"),
            "/srv/flowfile/internal/temp/kernel_shared/owners/7",
            "bind",
        ),
    ]


def test_a_kernel_whose_owner_is_unknown_mounts_its_folder_only(tmp_path):
    assert [m["Target"] for m in _mounts(_manager(tmp_path, owners={}))] == [_shared(tmp_path, "kernels", "k")]


POLARS_CODE = "polars-code-7"


def _polars_code_manager(tmp_path, **settings):
    """A manager that knows person 7's Polars Code kernel and their kernel ``k``, with a user data mount."""
    mgr = _manager(tmp_path, owners={POLARS_CODE: 7, "k": 7}, **settings)
    mgr._catalog_volume, mgr._catalog_volume_type = "/srv/flowfile/data", "bind"
    mgr._catalog_mount_target = str(tmp_path)
    return mgr


@pytest.mark.parametrize("mode", ["docker", "electron"])
@pytest.mark.parametrize("mount_type", ["volume", "bind"])
def test_a_polars_code_kernel_of_a_core_in_a_container_mounts_its_own_folder_only(
    tmp_path, monkeypatch, mode, mount_type
):
    """Its code may be another person's than its owner's: no owner's files, no user data and no tables."""
    monkeypatch.setenv("FLOWFILE_MODE", mode)
    _storage_at(monkeypatch, tmp_path)
    mgr = _polars_code_manager(tmp_path, mount_type=mount_type)

    mounts = mgr._build_run_kwargs(POLARS_CODE, _kernel(POLARS_CODE), {})["mounts"]

    assert [m["Target"] for m in mounts] == [_shared(tmp_path, "kernels", POLARS_CODE)]
    assert mgr._user_data_mounts(POLARS_CODE) == []
    assert len(_mounts(mgr)) > 2, "the person's own kernel keeps their files, the user data and the tables"


@pytest.mark.parametrize("mode", ["server", "electron"])
def test_a_polars_code_kernel_of_a_core_on_this_machine_binds_its_own_folder_only(tmp_path, monkeypatch, mode):
    monkeypatch.setenv("FLOWFILE_MODE", mode)
    _storage_at(monkeypatch, tmp_path)
    mgr = _polars_code_manager(tmp_path)
    mgr._kernel_volume = None

    kwargs = mgr._build_run_kwargs(POLARS_CODE, KernelInfo(id=POLARS_CODE, name="Polars Code", port=19001), {})

    assert kwargs["volumes"] == {_shared(tmp_path, "kernels", POLARS_CODE): {"bind": "/shared", "mode": "rw"}}


def test_a_polars_code_kernel_that_runs_with_its_owners_files_is_started_again(tmp_path, monkeypatch):
    _storage_at(monkeypatch, tmp_path)
    mgr = _polars_code_manager(tmp_path)
    kernel = _kernel(POLARS_CODE)
    with monkeypatch.context() as before:
        before.setattr(manager_module, "is_managed_kernel", lambda kernel_id: False)
        before_this = mgr._build_run_kwargs(POLARS_CODE, kernel, {})

    assert len(before_this["mounts"]) > 1
    assert mgr._mounts_changed(POLARS_CODE, kernel, SimpleNamespace(labels=dict(before_this["labels"])))
    today = mgr._build_run_kwargs(POLARS_CODE, kernel, {})
    assert not mgr._mounts_changed(POLARS_CODE, kernel, SimpleNamespace(labels=dict(today["labels"])))


@pytest.mark.parametrize("kernel_id", ["..", "a/b", ""])
def test_an_id_that_names_no_folder_of_its_own_mounts_nothing(tmp_path, kernel_id):
    with pytest.raises(KernelMountRefused):
        _manager(tmp_path)._build_run_kwargs(kernel_id, _kernel("k"), {})


def test_docker_before_26_starts_no_kernel_on_a_named_volume(tmp_path):
    with pytest.raises(KernelMountRefused) as refused:
        _mounts(_manager(tmp_path, api="1.44"))
    assert (
        str(refused.value)
        == _OLD_DOCKER
        == (
            "Docker on this server is older than 26.0, so a kernel cannot mount only its own folders; upgrade Docker, "
            "or bind-mount core's storage and user data from host folders."
        )
    )


def test_docker_before_26_mounts_a_binds_subfolders(tmp_path):
    assert _mounts(_manager(tmp_path, source="/srv/flowfile/internal", mount_type="bind", api="1.44"))
    assert _mounts(_manager(tmp_path, api="1.45"))


def test_a_container_with_other_mounts_is_told_apart_by_its_label(tmp_path):
    mgr = _manager(tmp_path)
    label = mgr._build_run_kwargs("k", _kernel(), {})["labels"]["flowfile_mounts"]
    assert not mgr._mounts_changed("k", _kernel(), SimpleNamespace(labels={"flowfile_mounts": label}))
    assert mgr._mounts_changed("k", _kernel(), SimpleNamespace(labels={}))
    of_a_bind = _manager(tmp_path, source="/srv/flowfile/internal", mount_type="bind")
    assert of_a_bind._mounts_changed("k", _kernel(), SimpleNamespace(labels={"flowfile_mounts": label}))
    assert _manager(tmp_path, owners={})._mounts_changed(
        "k", _kernel(), SimpleNamespace(labels={"flowfile_mounts": label})
    )
    assert _manager(tmp_path, api="1.44")._mounts_changed("k", _kernel(), SimpleNamespace(labels={}))
    theirs = SimpleNamespace(labels={"flowfile_core_instance": "another-install"})
    assert not mgr._mounts_changed("k", _kernel(), theirs), "another install's kernel under the name is left alone"


def test_a_kernel_on_this_machine_binds_its_folders_and_is_replaced_when_its_binds_differ(tmp_path, monkeypatch):
    monkeypatch.setenv("FLOWFILE_MODE", "electron")
    mgr = _manager(tmp_path)
    mgr._kernel_volume = None
    kernel = KernelInfo(id="k", name="k", port=19001)
    kwargs = mgr._build_run_kwargs("k", kernel, {})
    assert kwargs["volumes"] == {
        _shared(tmp_path, "kernels", "k"): {"bind": "/shared", "mode": "rw"},
        _shared(tmp_path, "owners", "7"): {"bind": "/shared/user_files", "mode": "rw"},
        f"{tmp_path}/catalog_tables": {"bind": "/catalog_tables", "mode": "rw"},
    }
    assert "mounts" not in kwargs
    assert not mgr._mounts_changed("k", kernel, SimpleNamespace(labels=dict(kwargs["labels"])))
    assert mgr._mounts_changed("k", kernel, SimpleNamespace(labels={}))


def _storage_at(monkeypatch, folder) -> None:
    """Core's storage and user data at *folder*, so the catalog tables are ``<folder>/catalog_tables`` in every mode."""
    monkeypatch.setattr(storage, "_base_dir", folder)
    monkeypatch.setattr(storage, "_user_data_dir", folder)


def test_a_kernel_of_a_server_on_this_machine_binds_the_tables_core_shows_it_read_only(tmp_path, monkeypatch):
    monkeypatch.setenv("FLOWFILE_MODE", "server")
    _storage_at(monkeypatch, tmp_path)
    mgr = _manager(tmp_path)
    mgr._kernel_volume = None
    kwargs = mgr._build_run_kwargs("k", KernelInfo(id="k", name="k", port=19001), {})
    assert kwargs["volumes"] == {
        _shared(tmp_path, "kernels", "k"): {"bind": "/shared", "mode": "rw"},
        _shared(tmp_path, "owners", "7"): {"bind": "/shared/user_files", "mode": "rw"},
        os.path.join(str(tmp_path), "kernel_tables", "k"): {"bind": "/catalog_tables", "mode": "ro"},
    }


def test_a_kernel_of_a_server_in_a_container_mounts_the_tables_core_shows_it_read_only(tmp_path, monkeypatch):
    monkeypatch.setenv("FLOWFILE_MODE", "docker")
    _storage_at(monkeypatch, tmp_path)
    mounts = _mounts(_manager(tmp_path))
    assert [m["Target"] for m in mounts] == [
        _shared(tmp_path, "kernels", "k"),
        _shared(tmp_path, "kernels", "k", "user_files"),
        f"{tmp_path}/catalog_tables",
    ]
    assert mounts[2] == {
        "Target": f"{tmp_path}/catalog_tables",
        "Source": VOLUME,
        "Type": "volume",
        "ReadOnly": True,
        "VolumeOptions": {"Subpath": "kernel_tables/k"},
    }
    assert [m["ReadOnly"] for m in mounts[:2]] == [False, False]


@pytest.mark.parametrize(
    ("mode", "via_core"), [("docker", True), ("server", True), ("electron", False), ("package", False)]
)
@pytest.mark.parametrize("kernel_volume", [VOLUME, None], ids=["core in a container", "core on this machine"])
def test_a_kernel_is_told_when_core_shows_it_the_tables(tmp_path, monkeypatch, mode, via_core, kernel_volume):
    """The tables keep their path in every mode, so the kernel's translation of core's paths is unchanged."""
    monkeypatch.setenv("FLOWFILE_MODE", mode)
    mgr = _manager(tmp_path)
    mgr._kernel_volume = kernel_volume
    env = mgr._build_kernel_env("k", _kernel())
    assert env.get("FLOWFILE_KERNEL_TABLES_VIA_CORE") == ("1" if via_core else None)
    if kernel_volume:
        assert "FLOWFILE_HOST_CATALOG_TABLES_DIR" not in env
        assert env["FLOWFILE_KERNEL_CATALOG_TABLES_DIR"] == f"{tmp_path}/catalog_tables"
    else:
        assert env["FLOWFILE_HOST_CATALOG_TABLES_DIR"] == f"{tmp_path}/catalog_tables"
        assert env["FLOWFILE_KERNEL_CATALOG_TABLES_DIR"] == "/catalog_tables"


@pytest.mark.parametrize(
    ("kernel_volume", "server"), [(VOLUME, "docker"), (None, "server")], ids=["core in a container", "on this machine"]
)
def test_a_kernel_started_off_a_server_is_started_again_on_one(tmp_path, monkeypatch, kernel_volume, server):
    _storage_at(monkeypatch, tmp_path)
    mgr = _manager(tmp_path)
    mgr._kernel_volume = kernel_volume
    kernel = KernelInfo(id="k", name="k", port=19001)
    monkeypatch.setenv("FLOWFILE_MODE", "package")
    before = SimpleNamespace(labels=dict(mgr._build_run_kwargs("k", kernel, {})["labels"]))
    assert not mgr._mounts_changed("k", kernel, before)

    monkeypatch.setenv("FLOWFILE_MODE", server)
    assert mgr._mounts_changed("k", kernel, before)
    now = SimpleNamespace(labels=dict(mgr._build_run_kwargs("k", kernel, {})["labels"]))
    assert not mgr._mounts_changed("k", kernel, now)


def _docker_ready() -> bool:
    try:
        return subprocess.run(["docker", "info"], capture_output=True, timeout=10).returncode == 0
    except (OSError, subprocess.TimeoutExpired):
        return False


@pytest.fixture
def docker_client():
    import docker

    if not _docker_ready():
        pytest.skip("Docker is not available")
    client = docker.from_env()
    yield client
    client.close()


@pytest.fixture
def image(docker_client) -> str:
    import docker

    from flowfile_core.kernel.images import _kernel_image_base

    tag = _kernel_image_base()
    try:
        docker_client.images.get(tag)
    except docker.errors.ImageNotFound:
        pytest.skip(f"kernel image {tag} is not present locally")
    return tag


def _in_volume(client, image: str, volume: str, command: str) -> str:
    """Run *command* in a throwaway container that mounts the whole of *volume* at ``/v``, as core has it."""
    from docker.types import Mount

    return client.containers.run(
        image, entrypoint=["sh", "-c", command], mounts=[Mount(target="/v", source=volume, type="volume")], remove=True
    ).decode()


@pytest.fixture
def storage_volume(docker_client, image):
    """A named volume holding what internal storage holds: the catalog database beside the shared folder."""
    volume = docker_client.volumes.create(f"flowfile-test-internal-{uuid.uuid4().hex[:8]}")
    _in_volume(
        docker_client,
        image,
        volume.name,
        "mkdir -p /v/database /v/temp/kernel_shared && echo db > /v/database/flowfile_catalog.db"
        " && echo rows > /v/temp/kernel_shared/from_core.txt",
    )
    yield volume.name
    volume.remove(force=True)


def _prepare(client, image: str, volume: str, owners: dict[str, int]) -> None:
    """Make in *volume* the folders ``_prepare_kernel_folder`` makes, which core does on its own mount of it."""
    shared = "/v/temp/kernel_shared"
    folders = [f"{shared}/kernels/{k}/user_files {shared}/owners/{owner}" for k, owner in owners.items()]
    _in_volume(client, image, volume, f"mkdir -p {' '.join(folders)}")


def _ls(container, path) -> list[str]:
    return container.exec_run(["ls", str(path)]).output.decode().split()


def _remove(client, name: str) -> None:
    import docker

    try:
        client.containers.get(name).remove(force=True)
    except docker.errors.NotFound:
        pass


def _ids(n: int) -> list[str]:
    return [f"shared-mount-{uuid.uuid4().hex[:8]}" for _ in range(n)]


@pytest.mark.kernel
def test_a_kernel_sees_its_folder_and_its_owners_files_and_nothing_else_of_its_volume(
    tmp_path, docker_client, image, storage_volume
):
    mine, also_mine, theirs = _ids(3)
    owners = {mine: 7, also_mine: 7, theirs: 8}
    mgr = _manager(tmp_path, source=storage_volume, client=docker_client, owners=owners)
    if mgr._subpaths_unsupported:
        pytest.skip("Docker before 26.0 mounts no folder of a volume")
    _prepare(docker_client, image, storage_volume, owners)
    containers = {k: docker_client.containers.run(image, **mgr._build_run_kwargs(k, _kernel(k), {})) for k in owners}
    kernels = f"{mgr._shared_volume}/kernels"
    try:
        assert _ls(containers[mine], tmp_path) == ["temp"]
        assert _ls(containers[mine], mgr._shared_volume) == ["kernels"]
        assert _ls(containers[mine], kernels) == [mine]
        containers[mine].exec_run(["sh", "-c", f"echo rows > {kernels}/{mine}/user_files/report.csv"])
        assert _ls(containers[also_mine], f"{kernels}/{also_mine}/user_files") == ["report.csv"]
        assert _ls(containers[theirs], f"{kernels}/{theirs}/user_files") == []
        assert _in_volume(docker_client, image, storage_volume, "ls /v/temp/kernel_shared/owners/7").split() == [
            "report.csv"
        ]
    finally:
        for container in containers.values():
            container.remove(force=True)


@pytest.mark.kernel
def test_a_polars_code_kernel_sees_none_of_its_owners_files(tmp_path, docker_client, image, storage_volume):
    [mine] = _ids(1)
    polars_code = f"polars-code-{uuid.uuid4().hex[:8]}"
    owners = {mine: 7, polars_code: 7}
    mgr = _manager(tmp_path, source=storage_volume, client=docker_client, owners=owners)
    if mgr._subpaths_unsupported:
        pytest.skip("Docker before 26.0 mounts no folder of a volume")
    _prepare(docker_client, image, storage_volume, owners)
    containers = {k: docker_client.containers.run(image, **mgr._build_run_kwargs(k, _kernel(k), {})) for k in owners}
    kernels = f"{mgr._shared_volume}/kernels"
    try:
        containers[mine].exec_run(["sh", "-c", f"echo rows > {kernels}/{mine}/user_files/report.csv"])
        assert _ls(containers[mine], f"{kernels}/{mine}/user_files") == ["report.csv"]
        assert _ls(containers[polars_code], kernels) == [polars_code]
        assert _ls(containers[polars_code], f"{kernels}/{polars_code}/user_files") == []
    finally:
        for container in containers.values():
            container.remove(force=True)


@pytest.mark.kernel
def test_of_a_bind_a_kernel_sees_its_folder_only(tmp_path, docker_client, image):
    storage_dir = tmp_path / "internal"
    (storage_dir / "database").mkdir(parents=True)
    (storage_dir / "database" / "flowfile_catalog.db").write_text("db")
    shared = storage_dir / "temp" / "kernel_shared"
    (shared / "kernels" / "another").mkdir(parents=True)
    [kernel_id] = _ids(1)
    mgr = _manager(storage_dir, source=str(storage_dir), mount_type="bind", client=docker_client, owners={kernel_id: 7})
    mgr._prepare_kernel_folder(kernel_id)
    container = docker_client.containers.run(image, **mgr._build_run_kwargs(kernel_id, _kernel(kernel_id), {}))
    try:
        assert _ls(container, storage_dir) == ["temp"]
        assert _ls(container, shared / "kernels") == [kernel_id]
        container.exec_run(["sh", "-c", f"echo rows > {shared}/kernels/{kernel_id}/user_files/report.csv"])
        assert (shared / "owners" / "7" / "report.csv").read_text() == "rows\n"
    finally:
        container.remove(force=True)


@pytest.mark.kernel
def test_a_start_replaces_a_container_that_has_the_whole_volume(tmp_path, docker_client, image, storage_volume):
    from docker.types import Mount

    [kernel_id] = _ids(1)
    mgr = _manager(tmp_path, source=storage_volume, client=docker_client, owners={kernel_id: 7})
    if mgr._subpaths_unsupported:
        pytest.skip("Docker before 26.0 mounts no folder of a volume")
    _prepare(docker_client, image, storage_volume, mgr._kernel_owners)
    kernel = _kernel(kernel_id)
    name = f"flowfile-kernel-{kernel_id}"
    whole = docker_client.containers.run(
        image, name=name, detach=True, mounts=[Mount(target=str(tmp_path), source=storage_volume, type="volume")]
    )
    try:
        assert "database" in _ls(whole, tmp_path)
        assert mgr._mounts_changed(kernel_id, kernel, whole)
        run_kwargs = mgr._build_run_kwargs(kernel_id, kernel, {})
        container, found_running = mgr._create_or_adopt_container(kernel_id, kernel, image, run_kwargs)
        assert container.id != whole.id and not found_running
        assert _ls(container, tmp_path) == ["temp"]
        assert not mgr._mounts_changed(kernel_id, kernel, container)
    finally:
        _remove(docker_client, name)


@pytest.mark.kernel
def test_a_starting_core_removes_a_running_kernel_that_has_the_whole_volume(
    tmp_path, docker_client, image, storage_volume
):
    import docker
    from docker.types import Mount

    old_id, new_id = _ids(2)
    mgr = _manager(tmp_path, source=storage_volume, client=docker_client, owners={old_id: 7, new_id: 7})
    if mgr._subpaths_unsupported:
        pytest.skip("Docker before 26.0 mounts no folder of a volume")
    _prepare(docker_client, image, storage_volume, mgr._kernel_owners)
    # The kernels have no rows here, so the two steps that read and write them are left out.
    mgr._kernel_run_ids = lambda: {}
    mgr._begin_kernel_run = lambda *args, **kwargs: True
    mgr._kernels = {old_id: _kernel(old_id), new_id: _kernel(new_id)}
    docker_client.containers.run(
        image,
        name=f"flowfile-kernel-{old_id}",
        detach=True,
        mounts=[Mount(target=str(tmp_path), source=storage_volume, type="volume")],
    )
    run_kwargs = mgr._build_run_kwargs(new_id, mgr._kernels[new_id], {})
    run_kwargs["labels"]["flowfile_kernel_recipe"] = mgr._recipe(mgr._kernels[new_id], image)
    kept = docker_client.containers.run(image, **run_kwargs)
    try:
        mgr._reclaim_running_containers(prune_orphans=False)
        with pytest.raises(docker.errors.NotFound):
            docker_client.containers.get(f"flowfile-kernel-{old_id}")
        assert mgr._kernels[old_id].container_id is None
        assert mgr._kernels[old_id].state == KernelState.STOPPED
        assert mgr._kernels[new_id].container_id == kept.id
        assert mgr._kernels[new_id].state == KernelState.IDLE
    finally:
        _remove(docker_client, f"flowfile-kernel-{old_id}")
        _remove(docker_client, f"flowfile-kernel-{new_id}")


@pytest.mark.kernel
def test_a_kernel_persists_its_artifacts_in_the_folder_its_delete_removes(tmp_path, docker_client, image, monkeypatch):
    """The kernel image keeps them in ``<PERSISTENCE_PATH>/<kernel id>``: its own folder, taken in from where a core
    before a folder per kernel kept them, and removed by ``delete_kernel``."""
    monkeypatch.setenv("FLOWFILE_MODE", "electron")
    [kernel_id] = _ids(1)
    mgr = _manager(tmp_path, owners={kernel_id: 1})
    mgr._kernel_volume = None
    mgr._kernels = {}
    kernel = KernelInfo(id=kernel_id, name=kernel_id, memory_gb=1, cpu_cores=1, port=mgr._allocate_port())
    mgr._kernels[kernel_id] = kernel
    shared = tmp_path / "temp" / "kernel_shared"
    legacy = shared / "artifacts" / kernel_id / "9001" / "model" / "meta.json"
    legacy.parent.mkdir(parents=True)
    legacy.write_text("{}")
    mgr._prepare_kernel_folder(kernel_id)
    persisted = shared / "kernels" / kernel_id / "artifacts" / kernel_id
    env = mgr._build_kernel_env(kernel_id, kernel, "a-token")
    container = docker_client.containers.run(image, **mgr._build_run_kwargs(kernel_id, kernel, env))
    try:
        mgr._wait_for_healthy_sync(kernel_id, timeout=90)
        assert (persisted / "9001" / "model" / "meta.json").exists()
        assert _ls(container, "/shared") == ["artifacts", "user_files"]
    finally:
        container.remove(force=True)
    mgr._remove_kernel_folder(kernel_id)
    assert not (shared / "kernels" / kernel_id).exists() and not (shared / "artifacts" / kernel_id).exists()


def _showable_tables(tables, mirror, mine: str, theirs: str) -> None:
    """Two tables in the catalog's tables folder, and *mine* shown in a kernel's folder of tables as core shows one:
    its files hard-linked there. *theirs* is shown to another kernel."""
    for name in (mine, theirs):
        (tables / name).mkdir(parents=True)
        (tables / name / "part-0.parquet").write_text(f"rows of {name}\n")
    for folder, name in ((mirror, mine), (mirror.parent / "another-kernel", theirs)):
        (folder / name).mkdir(parents=True)
        os.link(tables / name / "part-0.parquet", folder / name / "part-0.parquet")


def _sees_only_the_tables_core_showed(container, tables: str, own_folder: str, mine: str, theirs: str) -> None:
    """At *tables* the kernel lists what core showed it and can change nothing of it; *theirs* is nowhere."""
    assert _ls(container, tables) == [mine]
    assert container.exec_run(["cat", f"{tables}/{mine}/part-0.parquet"]).output.decode() == f"rows of {mine}\n"
    def found(name: str) -> list[str]:
        command = f"find / \\( -path /proc -o -path /sys \\) -prune -o -name '{name}' -print"
        return container.exec_run(["sh", "-c", command]).output.decode().split()

    assert found(mine) == [f"{tables}/{mine}"]
    assert found(f"{theirs}*") == []
    mounts = container.exec_run(["cat", "/proc/mounts"]).output.decode().splitlines()
    assert not [line for line in mounts if theirs in line]
    [mounted] = [line.split() for line in mounts if line.split()[1] == tables]
    assert "ro" in mounted[3].split(","), mounted
    for command in (
        ["touch", f"{tables}/planted"],
        ["rm", f"{tables}/{mine}/part-0.parquet"],
        ["ln", f"{tables}/{mine}/part-0.parquet", f"{tables}/{mine}/again"],
        ["ln", f"{tables}/{mine}/part-0.parquet", f"{own_folder}/taken"],
    ):
        assert container.exec_run(command).exit_code != 0, command
    assert _ls(container, f"{tables}/{mine}") == ["part-0.parquet"]


def _ffk2_ids() -> tuple[str, str, str]:
    suffix = uuid.uuid4().hex[:8]
    return f"ffk2-{suffix}", f"mine-{suffix}", f"theirs-{suffix}"


@pytest.mark.kernel
@pytest.mark.parametrize("core_in_a_container", [False, True], ids=["core on this machine", "core in a container"])
def test_on_a_server_a_kernel_over_a_bind_sees_only_the_tables_core_showed_it(
    tmp_path, docker_client, image, monkeypatch, core_in_a_container
):
    monkeypatch.setenv("FLOWFILE_MODE", "docker" if core_in_a_container else "server")
    internal, user = tmp_path / "internal", tmp_path / "user"
    _storage_at(monkeypatch, user)
    kernel_id, mine, theirs = _ffk2_ids()
    mgr = _manager(internal, source=str(internal), mount_type="bind", client=docker_client, owners={kernel_id: 7})
    mgr._catalog_tables_dir = str(user / "catalog_tables")
    if core_in_a_container:
        mgr._catalog_volume, mgr._catalog_volume_type, mgr._catalog_mount_target = str(user), "bind", str(user)
    else:
        mgr._kernel_volume = None
    kernel = _kernel(kernel_id)
    mgr._kernels = {kernel_id: kernel}
    if not core_in_a_container:
        kernel.port = mgr._allocate_port()
    mgr._prepare_kernel_folder(kernel_id)
    _showable_tables(user / "catalog_tables", user / "kernel_tables" / kernel_id, mine, theirs)
    run_kwargs = {**mgr._build_run_kwargs(kernel_id, kernel, {}), "name": kernel_id}
    container = docker_client.containers.run(image, **run_kwargs)
    try:
        tables = str(user / "catalog_tables") if core_in_a_container else "/catalog_tables"
        own_folder = mgr._kernel_view(kernel_id, mgr.kernel_folder(kernel_id))
        _sees_only_the_tables_core_showed(container, tables, own_folder, mine, theirs)
        assert (user / "catalog_tables" / theirs / "part-0.parquet").exists()
    finally:
        container.remove(force=True)


def _in_ffk2_volume(client, image: str, volume: str, command: str) -> None:
    """Run *command* over the whole of *volume* at ``/v``, in a container named for this test and removed after."""
    from docker.types import Mount

    client.containers.run(
        image,
        name=f"ffk2-prep-{uuid.uuid4().hex[:8]}",
        entrypoint=["sh", "-c", command],
        mounts=[Mount(target="/v", source=volume, type="volume")],
        remove=True,
    )


@pytest.mark.kernel
def test_on_a_server_a_kernel_over_a_named_volume_sees_only_the_tables_core_showed_it(
    tmp_path, docker_client, image, monkeypatch
):
    monkeypatch.setenv("FLOWFILE_MODE", "docker")
    internal, user = tmp_path / "internal", tmp_path / "user"
    _storage_at(monkeypatch, user)
    kernel_id, mine, theirs = _ffk2_ids()
    volumes = [docker_client.volumes.create(f"{kernel_id}-{name}") for name in ("internal", "user")]
    try:
        mgr = _manager(internal, source=volumes[0].name, client=docker_client, owners={kernel_id: 7})
        if mgr._subpaths_unsupported:
            pytest.skip("Docker before 26.0 mounts no folder of a volume")
        mgr._catalog_tables_dir = str(user / "catalog_tables")
        mgr._catalog_volume, mgr._catalog_volume_type, mgr._catalog_mount_target = volumes[1].name, "volume", str(user)
        _in_ffk2_volume(
            docker_client, image, volumes[0].name, f"mkdir -p /v/temp/kernel_shared/kernels/{kernel_id}/user_files"
            " /v/temp/kernel_shared/owners/7"
        )
        tables, shown, other = "/v/catalog_tables", f"/v/kernel_tables/{kernel_id}", "/v/kernel_tables/another-kernel"
        _in_ffk2_volume(
            docker_client,
            image,
            volumes[1].name,
            f"mkdir -p /v/uploads /v/outputs /v/workspaces/7 {tables}/{mine} {tables}/{theirs} {shown}/{mine}"
            f" {other}/{theirs} && echo 'rows of {mine}' > {tables}/{mine}/part-0.parquet"
            f" && echo 'rows of {theirs}' > {tables}/{theirs}/part-0.parquet"
            f" && ln {tables}/{mine}/part-0.parquet {shown}/{mine}/part-0.parquet"
            f" && ln {tables}/{theirs}/part-0.parquet {other}/{theirs}/part-0.parquet",
        )
        kernel = _kernel(kernel_id)
        run_kwargs = {**mgr._build_run_kwargs(kernel_id, kernel, {}), "name": kernel_id}
        container = docker_client.containers.run(image, **run_kwargs)
        try:
            _sees_only_the_tables_core_showed(
                container, str(user / "catalog_tables"), mgr.kernel_folder(kernel_id), mine, theirs
            )
        finally:
            container.remove(force=True)
    finally:
        for volume in volumes:
            volume.remove(force=True)
