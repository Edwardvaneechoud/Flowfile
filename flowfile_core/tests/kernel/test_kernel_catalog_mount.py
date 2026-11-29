"""What a kernel of a core in a container sees of the user data folder: the uploads and outputs folders and its owner's
workspace at the paths core sees them, a bind's subfolders or a named volume's subpaths; and the catalog's tables
folder off a server, where on a server the folder of tables core shows the kernel is mounted read-only instead.

These read the container's run arguments and the folders a start makes, and the last asks the file places of a
server; no Docker is needed.
"""

import os
from types import SimpleNamespace

import pytest

from flowfile_core.kernel.manager import _OLD_DOCKER, KernelManager, KernelMountRefused
from flowfile_core.kernel.models import KernelInfo
from shared import storage_config
from shared.storage_config import storage

OFF_A_SERVER = ["electron", "package"]


def _manager(monkeypatch, tmp_path, *, catalog_type, catalog_target=None, catalog_volume=None, mode="docker"):
    monkeypatch.setenv("FLOWFILE_MODE", mode)
    # The user data folders sit at the same paths in every mode.
    monkeypatch.setattr(storage, "_user_data_dir", tmp_path)
    monkeypatch.setattr(storage, "_base_dir", tmp_path)
    internal = tmp_path.parent / f"{tmp_path.name}-internal"
    mgr = KernelManager.__new__(KernelManager)
    mgr._shared_volume = str(internal / "temp" / "kernel_shared")
    monkeypatch.setenv("FLOWFILE_SHARED_DIR", mgr._shared_volume)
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


def _kernel() -> KernelInfo:
    return KernelInfo(id="k", name="k")


def _user_data_mounts(mgr) -> dict[str, dict]:
    kernel = _kernel()
    mgr._kernels = {"k": kernel}
    mounts = mgr._build_run_kwargs("k", kernel, {})["mounts"]
    return {m["Target"]: m for m in mounts if not m["Target"].startswith(mgr._shared_volume)}


def _tables_as_a_mount_of_their_own(monkeypatch, tables: str) -> None:
    """The tables folder as a mount of its own, which a test cannot make, as the mount table would answer."""
    monkeypatch.setattr(storage_config, "is_mount_point", lambda path: os.fspath(path) == tables)


@pytest.mark.parametrize("mode", OFF_A_SERVER)
def test_off_a_server_a_bind_of_the_user_data_folder_gives_the_tables_uploads_outputs_and_the_owners_workspace(
    monkeypatch, tmp_path, mode
):
    mounts = _user_data_mounts(_manager(monkeypatch, tmp_path, catalog_type="bind", mode=mode))
    assert {target: m["Source"] for target, m in mounts.items()} == {
        str(tmp_path / "catalog_tables"): "/srv/flowfile_data/catalog_tables",
        str(tmp_path / "uploads"): "/srv/flowfile_data/uploads",
        str(tmp_path / "outputs"): "/srv/flowfile_data/outputs",
        str(tmp_path / "workspaces" / "7"): "/srv/flowfile_data/workspaces/7",
    }
    assert all(m["Type"] == "bind" and m["ReadOnly"] is False for m in mounts.values())
    assert not (tmp_path / "workspaces" / "7").exists(), "reading the mounts makes nothing"


@pytest.mark.parametrize("mode", ["docker", "server"])
def test_on_a_server_the_tables_core_shows_the_kernel_are_mounted_read_only_where_the_tables_folder_was(
    monkeypatch, tmp_path, mode
):
    mounts = _user_data_mounts(_manager(monkeypatch, tmp_path, catalog_type="bind", mode=mode))
    assert {target: (m["Source"], m["ReadOnly"]) for target, m in mounts.items()} == {
        str(tmp_path / "catalog_tables"): ("/srv/flowfile_data/kernel_tables/k", True),
        str(tmp_path / "uploads"): ("/srv/flowfile_data/uploads", False),
        str(tmp_path / "outputs"): ("/srv/flowfile_data/outputs", False),
        str(tmp_path / "workspaces" / "7"): ("/srv/flowfile_data/workspaces/7", False),
    }
    assert not (tmp_path / "kernel_tables").exists(), "reading the mounts makes nothing"


def test_off_a_server_a_start_makes_each_folder_a_kernel_mounts(monkeypatch, tmp_path):
    mgr = _manager(monkeypatch, tmp_path, catalog_type="bind", mode="package")
    mgr._kernels = {"k": _kernel()}
    mgr._prepare_kernel_folder("k")
    for folder in ("catalog_tables", "uploads", "outputs", "workspaces/7"):
        assert (tmp_path / folder).is_dir(), folder
    assert not (tmp_path / "kernel_tables").exists()
    assert not os.path.exists(os.path.join(mgr.kernel_folder("k"), "catalog_writes"))


def test_on_a_server_a_start_makes_the_folder_of_tables_core_shows_and_catalog_writes(monkeypatch, tmp_path):
    mgr = _manager(monkeypatch, tmp_path, catalog_type="bind")
    mgr._kernels = {"k": _kernel()}
    mgr._prepare_kernel_folder("k")
    for folder in ("kernel_tables/k", "uploads", "outputs", "workspaces/7"):
        assert (tmp_path / folder).is_dir(), folder
    assert os.path.isdir(os.path.join(mgr.kernel_folder("k"), "catalog_writes"))


def test_a_kernel_without_an_owner_gets_no_workspace(monkeypatch, tmp_path):
    mgr = _manager(monkeypatch, tmp_path, catalog_type="bind")
    mgr._kernel_owners = {}
    assert str(tmp_path / "workspaces" / "7") not in _user_data_mounts(mgr)


@pytest.mark.parametrize("mode", OFF_A_SERVER)
def test_off_a_server_a_bind_of_the_tables_folder_itself_is_mounted_as_it_is(monkeypatch, tmp_path, mode):
    mgr = _manager(
        monkeypatch,
        tmp_path,
        catalog_type="bind",
        catalog_volume="/srv/tables",
        catalog_target=str(tmp_path / "catalog_tables"),
        mode=mode,
    )
    mounts = _user_data_mounts(mgr)
    assert {target: m["Source"] for target, m in mounts.items()} == {str(tmp_path / "catalog_tables"): "/srv/tables"}


def test_on_a_server_tables_on_a_mount_of_their_own_are_shown_from_the_shared_folder(monkeypatch, tmp_path):
    """The folder of tables is then in the kernels' shared folder, and comes from the internal storage volume."""
    mgr = _manager(
        monkeypatch,
        tmp_path,
        catalog_type="bind",
        catalog_volume="/srv/tables",
        catalog_target=str(tmp_path / "catalog_tables"),
    )
    _tables_as_a_mount_of_their_own(monkeypatch, str(tmp_path / "catalog_tables"))
    mounts = _user_data_mounts(mgr)
    assert {target: (m["Source"], m["Type"], m["ReadOnly"], m["VolumeOptions"]) for target, m in mounts.items()} == {
        str(tmp_path / "catalog_tables"): (
            "flowfile-internal-storage",
            "volume",
            True,
            {"Subpath": "temp/kernel_shared/kernel_tables/k"},
        )
    }


def test_on_a_server_the_tables_are_shown_also_when_no_user_data_mount_was_found(monkeypatch, tmp_path):
    mgr = _manager(monkeypatch, tmp_path, catalog_type="bind")
    _tables_as_a_mount_of_their_own(monkeypatch, str(tmp_path / "catalog_tables"))
    mgr._catalog_volume = None
    mounts = _user_data_mounts(mgr)
    assert [(m["Target"], m["VolumeOptions"]["Subpath"], m["ReadOnly"]) for m in mounts.values()] == [
        (str(tmp_path / "catalog_tables"), "temp/kernel_shared/kernel_tables/k", True)
    ]


def test_on_a_server_tables_in_no_mount_of_core_start_no_kernel(monkeypatch, tmp_path):
    mgr = _manager(monkeypatch, tmp_path, catalog_type="bind")
    mgr._catalog_volume = None
    with pytest.raises(KernelMountRefused) as refused:
        _user_data_mounts(mgr)
    assert str(refused.value) == (
        f"The folder {tmp_path / 'kernel_tables'} is in no volume core has mounted, so no kernel can be shown "
        "catalog tables."
    )
    assert mgr._mounts_changed("k", _kernel(), SimpleNamespace(labels={})), "a kernel that cannot start is replaced"


@pytest.mark.parametrize("mode", OFF_A_SERVER)
def test_off_a_server_of_a_named_volume_each_folder_is_mounted_by_subpath(monkeypatch, tmp_path, mode):
    mgr = _manager(monkeypatch, tmp_path, catalog_type="volume", catalog_volume="flowfile-data", mode=mode)
    mounts = _user_data_mounts(mgr)
    assert {target: (m["Source"], m["VolumeOptions"]["Subpath"]) for target, m in mounts.items()} == {
        str(tmp_path / "catalog_tables"): ("flowfile-data", "catalog_tables"),
        str(tmp_path / "uploads"): ("flowfile-data", "uploads"),
        str(tmp_path / "outputs"): ("flowfile-data", "outputs"),
        str(tmp_path / "workspaces" / "7"): ("flowfile-data", "workspaces/7"),
    }


def test_on_a_server_of_a_named_volume_the_tables_shown_are_a_read_only_subpath(monkeypatch, tmp_path):
    mounts = _user_data_mounts(
        _manager(monkeypatch, tmp_path, catalog_type="volume", catalog_volume="flowfile-data")
    )
    assert {target: (m["Source"], m["VolumeOptions"]["Subpath"], m["ReadOnly"]) for target, m in mounts.items()} == {
        str(tmp_path / "catalog_tables"): ("flowfile-data", "kernel_tables/k", True),
        str(tmp_path / "uploads"): ("flowfile-data", "uploads", False),
        str(tmp_path / "outputs"): ("flowfile-data", "outputs", False),
        str(tmp_path / "workspaces" / "7"): ("flowfile-data", "workspaces/7", False),
    }


def test_on_a_server_docker_before_26_shows_no_tables_from_a_named_volume(monkeypatch, tmp_path):
    mgr = _manager(monkeypatch, tmp_path, catalog_type="volume", catalog_volume="flowfile-data")
    mgr._subpaths_unsupported = True
    with pytest.raises(KernelMountRefused) as refused:
        _user_data_mounts(mgr)
    assert str(refused.value) == _OLD_DOCKER


def _in_the_internal_storage_volume(monkeypatch, tmp_path, mode):
    internal = tmp_path.parent / f"{tmp_path.name}-internal"
    mgr = _manager(
        monkeypatch,
        tmp_path,
        catalog_type="volume",
        catalog_target=str(internal),
        catalog_volume="flowfile-internal-storage",
        mode=mode,
    )
    mgr._catalog_tables_dir = str(internal / "catalog_tables")
    return mgr, internal


@pytest.mark.parametrize("mode", OFF_A_SERVER)
def test_off_a_server_tables_in_the_internal_storage_volume_are_mounted_by_subpath(monkeypatch, tmp_path, mode):
    mgr, internal = _in_the_internal_storage_volume(monkeypatch, tmp_path, mode)
    mounts = _user_data_mounts(mgr)
    assert {target: m["VolumeOptions"]["Subpath"] for target, m in mounts.items()} == {
        str(internal / "catalog_tables"): "catalog_tables"
    }


def test_on_a_server_tables_in_the_internal_storage_volume_are_shown_by_subpath(monkeypatch, tmp_path):
    mgr, internal = _in_the_internal_storage_volume(monkeypatch, tmp_path, "docker")
    monkeypatch.setattr(storage, "_user_data_dir", internal)
    mounts = _user_data_mounts(mgr)
    assert {target: (m["VolumeOptions"]["Subpath"], m["ReadOnly"]) for target, m in mounts.items()} == {
        str(internal / "catalog_tables"): ("kernel_tables/k", True),
        str(internal / "uploads"): ("uploads", False),
        str(internal / "outputs"): ("outputs", False),
        str(internal / "workspaces" / "7"): ("workspaces/7", False),
    }


def test_the_tables_shown_to_kernels_are_reached_through_no_shared_folder(monkeypatch, tmp_path):
    """The user data folder is a server's shared folder; its ``kernel_tables`` is the app's own, like ``catalog_tables``:
    not listed, browsed, read by a node nor matched by a pattern over the shared folder."""
    from fastapi import HTTPException

    from flowfile_core.fileExplorer import workspace

    monkeypatch.setenv("FLOWFILE_MODE", "docker")
    monkeypatch.setattr(storage, "_user_data_dir", tmp_path)
    shown = tmp_path / "kernel_tables" / "some-kernel" / "t" / "x.parquet"
    shown.parent.mkdir(parents=True)
    shown.write_bytes(b"PAR1")
    (tmp_path / "team.csv").write_text("a\n1\n")
    uid = 7

    listed = workspace.explorer_for(str(tmp_path), uid, None).list_contents(recursive=True, show_hidden=True)
    assert "team.csv" in [entry.name for entry in listed]
    assert not [entry.path for entry in listed if "kernel_tables" in str(entry.path)]
    for place in (workspace.data_place, workspace.flow_file_place, workspace.file_folder):
        assert place(str(shown), uid) is None, place.__name__
    with pytest.raises(workspace.NotYours):
        workspace.explorer_for(str(shown.parent), uid, None)
    with pytest.raises(workspace.NotYours):
        workspace.upload_folder(str(shown.parent), uid)
    with pytest.raises(HTTPException) as refused:
        workspace.checked_data_path(str(shown), uid)
    assert refused.value.status_code == 403
    with pytest.raises(workspace.NotYours):
        workspace.require_data_paths(uid, str(tmp_path / "**" / "*.parquet"), expand_glob=True)
