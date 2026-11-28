"""What a kernel in docker sees of the user data folder: the catalog's tables, the uploads and outputs folders and its
owner's workspace, at the paths core sees them: a bind's subfolders, a named volume's subpaths.

These read the container's run arguments and the folders a start makes; no Docker is needed.
"""

from flowfile_core.kernel.manager import KernelManager
from flowfile_core.kernel.models import KernelInfo
from shared.storage_config import storage


def _manager(monkeypatch, tmp_path, *, catalog_type, catalog_target=None, catalog_volume=None):
    monkeypatch.setenv("FLOWFILE_MODE", "docker")
    monkeypatch.setattr(storage, "_user_data_dir", tmp_path)
    internal = tmp_path.parent / f"{tmp_path.name}-internal"
    mgr = KernelManager.__new__(KernelManager)
    mgr._shared_volume = str(internal / "temp" / "kernel_shared")
    mgr._catalog_tables_dir = str(tmp_path / "catalog_tables")
    mgr._kernel_volume = "flowfile-internal-storage"
    mgr._kernel_volume_type = "volume"
    mgr._kernel_mount_target = str(internal)
    mgr._catalog_volume = catalog_volume or "/srv/flowfile_data"
    mgr._catalog_volume_type = catalog_type
    mgr._catalog_mount_target = catalog_target or str(tmp_path)
    mgr._docker_network = "flowfile-network"
    mgr._core_instance_id = mgr._runtime_id = "x"
    mgr._kernel_owners = {"k": 7}
    return mgr


def _user_data_mounts(mgr) -> dict[str, dict]:
    kernel = KernelInfo(id="k", name="k")
    mgr._kernels = {"k": kernel}
    mounts = mgr._build_run_kwargs("k", kernel, {})["mounts"]
    return {m["Target"]: m for m in mounts if not m["Target"].startswith(mgr._shared_volume)}


def test_a_bind_of_the_user_data_folder_gives_the_tables_uploads_outputs_and_the_owners_workspace(
    monkeypatch, tmp_path
):
    mounts = _user_data_mounts(_manager(monkeypatch, tmp_path, catalog_type="bind"))
    assert {target: m["Source"] for target, m in mounts.items()} == {
        str(tmp_path / "catalog_tables"): "/srv/flowfile_data/catalog_tables",
        str(tmp_path / "uploads"): "/srv/flowfile_data/uploads",
        str(tmp_path / "outputs"): "/srv/flowfile_data/outputs",
        str(tmp_path / "workspaces" / "7"): "/srv/flowfile_data/workspaces/7",
    }
    assert all(m["Type"] == "bind" for m in mounts.values())
    assert not (tmp_path / "workspaces" / "7").exists(), "reading the mounts makes nothing"


def test_a_start_makes_each_folder_a_kernel_mounts(monkeypatch, tmp_path):
    mgr = _manager(monkeypatch, tmp_path, catalog_type="bind")
    mgr._kernels = {"k": KernelInfo(id="k", name="k")}
    mgr._prepare_kernel_folder("k")
    for folder in ("catalog_tables", "uploads", "outputs", "workspaces/7"):
        assert (tmp_path / folder).is_dir(), folder


def test_a_kernel_without_an_owner_gets_no_workspace(monkeypatch, tmp_path):
    mgr = _manager(monkeypatch, tmp_path, catalog_type="bind")
    mgr._kernel_owners = {}
    assert str(tmp_path / "workspaces" / "7") not in _user_data_mounts(mgr)


def test_a_bind_of_the_tables_folder_itself_is_mounted_as_it_is(monkeypatch, tmp_path):
    mgr = _manager(
        monkeypatch,
        tmp_path,
        catalog_type="bind",
        catalog_volume="/srv/tables",
        catalog_target=str(tmp_path / "catalog_tables"),
    )
    mounts = _user_data_mounts(mgr)
    assert {target: m["Source"] for target, m in mounts.items()} == {str(tmp_path / "catalog_tables"): "/srv/tables"}


def test_of_a_named_volume_each_folder_is_mounted_by_subpath(monkeypatch, tmp_path):
    mounts = _user_data_mounts(_manager(monkeypatch, tmp_path, catalog_type="volume", catalog_volume="flowfile-data"))
    assert {target: (m["Source"], m["VolumeOptions"]["Subpath"]) for target, m in mounts.items()} == {
        str(tmp_path / "catalog_tables"): ("flowfile-data", "catalog_tables"),
        str(tmp_path / "uploads"): ("flowfile-data", "uploads"),
        str(tmp_path / "outputs"): ("flowfile-data", "outputs"),
        str(tmp_path / "workspaces" / "7"): ("flowfile-data", "workspaces/7"),
    }


def test_tables_in_the_internal_storage_volume_are_mounted_by_subpath(monkeypatch, tmp_path):
    internal = tmp_path.parent / f"{tmp_path.name}-internal"
    mgr = _manager(
        monkeypatch,
        tmp_path,
        catalog_type="volume",
        catalog_target=str(internal),
        catalog_volume="flowfile-internal-storage",
    )
    mgr._catalog_tables_dir = str(internal / "catalog_tables")
    mounts = _user_data_mounts(mgr)
    assert {target: m["VolumeOptions"]["Subpath"] for target, m in mounts.items()} == {
        str(internal / "catalog_tables"): "catalog_tables"
    }
