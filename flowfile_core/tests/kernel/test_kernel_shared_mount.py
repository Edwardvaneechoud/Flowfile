"""A kernel mounts its own folder of the shared folder, ``kernels/<kernel id>``, and its owner's files at
``user_files`` in it, and nothing else of the mount those are in. The first tests read the container's run arguments
(no Docker); the rest run a kernel image over a real volume and a real bind."""

import os
import subprocess
import uuid
from types import SimpleNamespace

import docker.utils
import pytest

from flowfile_core.kernel.manager import _OLD_DOCKER, _SUBPATH_MIN_API, KernelManager, KernelMountRefused
from flowfile_core.kernel.models import KernelInfo, KernelState

VOLUME = "flowfile-internal-storage"


def _manager(storage_dir, *, source=VOLUME, mount_type="volume", api="1.47", client=None, owners=None):
    """A manager as a core in a container builds it, its internal storage being *source* mounted at *storage_dir*.

    *api* stands in for the Engine API of a Docker older than the one at hand; *client* is a real Docker client.
    """
    mgr = KernelManager.__new__(KernelManager)
    mgr._shared_volume = f"{storage_dir}/temp/kernel_shared"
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
    return os.path.normpath(os.path.join(f"{storage_dir}/temp/kernel_shared", *parts))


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
    kept = docker_client.containers.run(image, **mgr._build_run_kwargs(new_id, mgr._kernels[new_id], {}))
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
