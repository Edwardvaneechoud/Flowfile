"""The temp sweep and the kernels' shared folder, which lives in the temp folder: neither the folder nor a kernel's own
folder in it is ever removed, stored artifacts and people's files in them are kept, and the rest goes once nothing
in it was written for a day. Real files in a temp folder the storage singleton is pointed at."""

import os
import time
from pathlib import Path

import pytest

from shared import storage_config
from shared.storage_config import storage

DAYS = 24 * 3600


@pytest.fixture
def shared(tmp_path, monkeypatch) -> Path:
    monkeypatch.delenv("TESTING", raising=False)
    monkeypatch.delenv("FLOWFILE_SHARED_DIR", raising=False)
    monkeypatch.setattr(storage, "_base_dir", tmp_path)
    storage._ensure_directories()
    return storage.shared_directory


def _write(path: Path, age_days: float = 0.0) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("x")
    _age(path, age_days)
    return path


def _age(path: Path, days: float) -> None:
    stamp = time.time() - days * DAYS
    os.utime(path, (stamp, stamp))


def _age_tree(folder: Path, days: float) -> None:
    for path in [*folder.rglob("*"), folder]:
        _age(path, days)


def test_the_shared_folder_outlives_a_sweep_however_old_it_is(shared):
    inode = shared.stat().st_ino
    _age_tree(shared, 3)

    storage.cleanup_directories()

    assert shared.stat().st_ino == inode


def test_stored_artifacts_and_peoples_files_are_kept(shared):
    kept = [
        _write(storage.global_artifacts_directory / "7" / "model.pkl"),
        _write(shared / "artifacts" / "my-kernel" / "9001" / "model" / "data.artifact"),
        _write(shared / "user_files" / "reports" / "monthly.csv"),
    ]
    _age_tree(shared, 30)

    storage.cleanup_directories()

    assert all(path.exists() for path in kept)


def test_what_nothing_wrote_to_for_a_day_goes(shared):
    exchange = _write(shared / "9001" / "3" / "inputs" / "main_0.parquet")
    staged = _write(storage.artifact_staging_directory / "12_model.pkl")
    snapshot = _write(storage.shared_virtual_results_directory / "fvt-4-abc.arrow")
    _age_tree(shared, 2)

    storage.cleanup_directories()

    assert not (shared / "9001").exists()
    assert not exchange.exists() and not staged.exists() and not snapshot.exists()
    assert storage.artifact_staging_directory.is_dir()
    assert storage.shared_virtual_results_directory.is_dir()


def test_a_flows_folder_stays_while_one_file_in_it_is_fresh(shared):
    old = _write(shared / "9001" / "3" / "inputs" / "main_0.parquet")
    _age_tree(shared, 2)
    fresh = _write(shared / "9001" / "4" / "outputs" / "main.parquet")
    _age(shared / "9001", 2)

    storage.cleanup_directories()

    assert old.exists() and fresh.exists()


def test_a_kernels_folder_outlives_a_sweep_and_keeps_its_artifacts_and_its_owners_files(shared):
    folder = shared / "kernels" / "k1"
    kept = [
        _write(folder / "artifacts" / "k1" / "9001" / "model" / "data.artifact"),
        _write(folder / "user_files" / "left.csv"),
        _write(shared / "owners" / "7" / "reports" / "monthly.csv"),
    ]
    gone = [
        _write(folder / "9001" / "3" / "inputs" / "main_0.parquet"),
        _write(folder / "notebook" / "9001" / "held_3.parquet"),
        _write(folder / "artifact_staging" / "12_model.pkl"),
        _write(folder / "global_artifacts" / "7" / "model.pkl"),
        _write(shared / "node_outputs" / "k1" / "9001" / "3" / "main.parquet"),
        _write(shared / "kernels" / ".removed-k2-abc" / "artifacts" / "k2" / "data.artifact"),
    ]
    inode = folder.stat().st_ino
    _age_tree(shared, 2)

    storage.cleanup_directories()

    assert folder.stat().st_ino == inode
    assert all(path.exists() for path in kept)
    assert not any(path.exists() for path in gone)
    assert sorted(p.name for p in folder.iterdir()) == [
        "artifact_staging",
        "artifacts",
        "global_artifacts",
        "user_files",
    ]
    assert sorted(p.name for p in (shared / "kernels").iterdir()) == ["k1"]


def test_the_tables_core_showed_kernels_outlive_a_sweep_with_what_is_in_them(shared):
    """Where the tables folder is a mount of its own, core shows a kernel its tables in the shared folder."""
    folder = shared / "kernel_tables" / "k1"
    kept = _write(folder / "orders" / "part-0.parquet")
    inode = folder.stat().st_ino
    _age_tree(shared, 30)

    storage.cleanup_directories()

    assert kept.exists()
    assert folder.stat().st_ino == inode


def test_a_kernels_catalog_writes_folder_stays_while_an_old_write_in_it_goes(shared):
    folder = shared / "kernels" / "k1" / "catalog_writes"
    old = _write(folder / "orders-1" / "part-0.parquet")
    _age_tree(shared, 2)
    fresh = _write(folder / "orders-2" / "part-0.parquet")
    _age(folder, 2)
    inode = folder.stat().st_ino

    storage.cleanup_directories()

    assert folder.stat().st_ino == inode
    assert not old.exists() and not old.parent.exists()
    assert fresh.exists()


@pytest.mark.skipif(os.utime not in os.supports_follow_symlinks, reason="a link's own times cannot be set here")
def test_a_link_a_kernel_made_is_removed_and_never_followed(shared, tmp_path):
    stored = _write(storage.global_artifacts_directory / "7" / "model.pkl")
    link = shared / "kernels" / "k1" / "catalog_virtual_results"
    link.parent.mkdir(parents=True)
    link.symlink_to(storage.global_artifacts_directory)
    _age_tree(shared, 2)
    os.utime(link, (time.time() - 2 * DAYS,) * 2, follow_symlinks=False)

    storage.cleanup_directories()

    assert stored.exists()
    assert not link.is_symlink()


def test_the_rest_of_the_temp_folder_is_swept_as_before(shared):
    stale = _write(storage.temp_directory / "leftover.tmp", age_days=2)
    fresh = _write(storage.temp_directory / "in_use.tmp")

    storage.cleanup_directories()

    assert not stale.exists()
    assert fresh.exists()


def test_the_tables_shown_to_kernels_lie_beside_the_tables_folder_unless_it_is_a_mount_of_its_own(shared, monkeypatch):
    tables = storage.catalog_tables_directory
    monkeypatch.setattr(storage_config, "_mount_points", lambda: {"/", os.path.realpath(shared)})
    assert storage.kernel_tables_directory == tables.parent / "kernel_tables"
    assert storage.kernel_tables_folder("k1") == tables.parent / "kernel_tables" / "k1"

    tables.mkdir(parents=True, exist_ok=True)
    monkeypatch.setattr(storage_config, "_mount_points", lambda: {"/", os.path.realpath(tables)})
    assert storage.kernel_tables_directory == shared / "kernel_tables"


def test_without_a_mount_table_the_platform_says_what_a_mount_is(shared, monkeypatch):
    monkeypatch.setattr(storage_config, "_mount_points", lambda: None)
    assert storage_config.is_mount_point(os.path.abspath(os.sep))
    assert not storage_config.is_mount_point(shared)


@pytest.mark.parametrize("kernel_id", ["", ".", "..", "a/b", "a\\b"])
def test_an_id_that_names_no_folder_of_its_own_gets_no_tables_folder(shared, kernel_id):
    with pytest.raises(ValueError):
        storage.kernel_tables_folder(kernel_id)
