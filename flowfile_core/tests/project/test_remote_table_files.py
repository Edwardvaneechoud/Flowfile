"""A version holds a file for each table the project's flows write into a remote catalog, in a folder of its own.

On ``test_kinds_list.py``'s every-kind install, real git and the test database, with a flow that writes such tables:
a save writes ``remote_tables/<catalog>.<schema>.<name>.table.yaml``, also in a project that lists no such kind yet,
and drops one once its step is gone; what the last version lacks of them is no unsaved change and stops no pull,
switch, reload or restore; reading one back makes and deletes no table and no schema; a Flowfile without the kind
leaves the files as they are; and an unchanged flow is not parsed again for them.
"""

import shutil
import subprocess
from pathlib import Path
from types import SimpleNamespace

import pytest
import yaml

from flowfile_core.catalog import table_sources
from flowfile_core.database.connection import get_db_context
from flowfile_core.database.models import CatalogNamespace, CatalogTable, FlowRegistration, User
from flowfile_core.project import git_ops, kinds, merging, project_sync
from tests.project import test_kinds_list, test_status
from tests.project.test_kinds import CATALOG, SCHEMA, USERNAME, _flow_file
from tests.project.test_kinds_list import (
    _commit_everything,
    _drop_owner_and_projects,
    _init,
    _raw_manifest,
    _write_manifest,
)

every_kind = test_kinds_list.every_kind
loads = test_status.loads

WRITER = "00000000-0000-4000-8000-0000000000f7"
KIND = "remote_tables"
ORDERS = "remote_tables/finance.silver.orders.table.yaml"
TOTALS = "remote_tables/shared.gold.totals.table.yaml"
TRACKED = pytest.mark.parametrize("track", [True, False], ids=["tables listed", "tables not listed"])


@pytest.fixture(autouse=True)
def _require_git():
    if not git_ops.git_available():
        pytest.skip("git not available")


def _writer(node_id: int, table, schema, source="hub") -> dict:
    write = {"table_name": table, "source": source, "namespace_full_name": schema, "write_mode": "append"}
    return {"id": node_id, "type": "catalog_writer", "setting_input": {"catalog_write_settings": write}}


def _write_flow(tmp_path: Path, *nodes: dict, name: str = "writer") -> Path:
    path = tmp_path / f"{name}.yaml"
    _flow_file(path, name, list(nodes))
    test_status._age_flow_files(tmp_path)
    return path


def _register(owner_id: int, flow_uuid: str, path: Path) -> None:
    with get_db_context() as db:
        schema = db.query(CatalogNamespace).filter_by(name=SCHEMA, owner_id=owner_id).one().id
        flow = {"flow_uuid": flow_uuid, "name": path.stem, "flow_path": str(path), "namespace_id": schema}
        db.add(FlowRegistration(**flow, owner_id=owner_id))
        db.commit()


@pytest.fixture
def owner(tmp_path, every_kind):
    """The every-kind install with a flow that writes two tables into a remote catalog."""
    _register(
        every_kind,
        WRITER,
        _write_flow(tmp_path, _writer(1, "orders", "finance.silver"), _writer(2, "totals", "shared.gold")),
    )
    return every_kind


def _remote_files(root: Path) -> dict[str, bytes]:
    return {p.relative_to(root).as_posix(): p.read_bytes() for p in (root / "remote_tables").glob("*")}


def _catalog(uid: int) -> tuple[set, set]:
    """The owner's table rows and every namespace of the install."""
    with get_db_context() as db:
        tables = {(t.id, t.name, t.namespace_id) for t in db.query(CatalogTable).filter_by(owner_id=uid)}
        return tables, {(n.id, n.name) for n in db.query(CatalogNamespace)}


def _before_the_files(root: Path) -> str:
    """Make the last version one of a Flowfile that knew no such kind."""
    shutil.rmtree(root / "remote_tables")
    data = _raw_manifest(root)
    _write_manifest(root, {**data, "kinds": [name for name in data["kinds"] if name != KIND]})
    return _commit_everything(root, "by an older Flowfile")


def _older_flowfile(monkeypatch) -> None:
    """This process as a Flowfile without the kind."""
    kinds.registered()
    monkeypatch.delitem(kinds._KINDS, KIND)
    git_ops._managed_tree.cache_clear()


@TRACKED
@pytest.mark.parametrize("catalog", ["a desktop's", "a server's"])
def test_a_version_holds_a_file_per_table_a_flow_writes_into_a_remote_catalog(
    tmp_path, owner, track, catalog, monkeypatch
):
    """On a desktop that keeps its own catalog beside the remote one, and where the remote one is that of record."""
    of_record = catalog == "a server's"
    monkeypatch.setattr(table_sources, "_source", "hub")
    monkeypatch.setattr(table_sources, "_remote", SimpleNamespace(of_record=lambda: of_record))
    root = tmp_path / "project"
    _init(root, owner, track)
    assert (root / ORDERS).read_text(encoding="utf-8") == (
        "name: orders\nnamespace:\n  catalog: finance\n  schema: silver\ntable_type: physical\n"
        "storage_format: delta\npointer:\n  type: remote\n  source: hub\n"
    )
    files = _remote_files(root)
    assert set(files) == {ORDERS, TOTALS}
    assert len(list((root / "tables").glob("*"))) == (2 if track else 0)
    assert ("tables" in _raw_manifest(root)["kinds"]) is track
    assert {ORDERS, TOTALS} <= set(git_ops.read_tree_at(root, "HEAD"))

    head, manifest = git_ops.head_sha(root), (root / "project.yaml").read_bytes()
    project_sync.save_version(owner, "nothing changed")
    assert git_ops.head_sha(root) == head
    assert (root / "project.yaml").read_bytes() == manifest
    project_sync.update_settings(owner, not track)
    project_sync.save_version(owner, "data artifacts the other way")
    assert _remote_files(root) == files


def test_the_file_goes_with_the_step(tmp_path, owner):
    root = tmp_path / "project"
    _init(root, owner, track=False)
    _write_flow(tmp_path, _writer(1, "orders", "finance.silver"))
    assert [r["label"] for r in project_sync.unsaved_changes(owner)] == ["writer"]
    project_sync.save_version(owner, "one step less")
    assert set(_remote_files(root)) == {ORDERS}
    assert TOTALS not in git_ops.read_tree_at(root, "HEAD")


def test_a_name_a_file_cannot_hold_gives_none(tmp_path, owner):
    root = tmp_path / "project"
    _write_flow(
        tmp_path,
        _writer(1, "orders_${region}", "finance.silver"),
        _writer(2, "orders", "${team}.silver"),
        _writer(3, "orders", None),
        _writer(4, "", "finance.silver"),
        _writer(5, "orders", "finance"),
        _writer(6, "orders", f"{CATALOG}.{SCHEMA}", source="local"),
        {"id": 7, "type": "catalog_writer"},
        _writer(8, "silver.orders", "finance"),
        _writer(9, "orders", "finance.silver.raw"),
    )
    _init(root, owner, track=False)
    assert not (root / "remote_tables").exists()


@pytest.mark.parametrize("field", ["table", "schema", "source"])
@pytest.mark.parametrize("value", [2024, 5, ["a"], ["hub"], {"a": "b"}, True], ids=str)
def test_a_writer_whose_names_are_not_text_gives_no_file_and_stops_nothing(tmp_path, owner, field, value):
    root = tmp_path / "project"
    _write_flow(tmp_path, _writer(1, **{"table": "orders", "schema": "finance.silver", "source": "hub", field: value}))
    _init(root, owner, track=False)
    assert not (root / "remote_tables").exists()
    assert project_sync.unsaved_changes(owner) == []
    project_sync.save_version(owner, "again")


def test_a_dot_in_a_tables_name_stays_in_its_name(tmp_path, owner):
    root = tmp_path / "project"
    _write_flow(tmp_path, _writer(1, "orders.v2", "finance.silver"))
    _init(root, owner, track=False)
    assert set(_remote_files(root)) == {"remote_tables/finance.silver.orders.v2.table.yaml"}
    entry = yaml.safe_load((root / "remote_tables/finance.silver.orders.v2.table.yaml").read_text(encoding="utf-8"))
    assert (entry["name"], entry["namespace"]) == ("orders.v2", {"catalog": "finance", "schema": "silver"})


def test_a_table_of_the_owners_own_with_the_same_names_keeps_its_file_too(tmp_path, owner):
    root = tmp_path / "project"
    _write_flow(tmp_path, _writer(1, "kinds_table", f"{CATALOG}.{SCHEMA}"))
    _init(root, owner)
    name = f"{CATALOG}.{SCHEMA}.kinds_table.table.yaml"
    kept = {folder: yaml.safe_load((root / folder / name).read_text("utf-8")) for folder in ("tables", KIND)}
    assert {folder: entry["pointer"]["type"] for folder, entry in kept.items()} == {"tables": "managed", KIND: "remote"}


@TRACKED
def test_a_repo_from_before_the_files_reads_as_saved_and_applies(tmp_path, owner, track):
    root = tmp_path / "project"
    _init(root, owner, track)
    before = _catalog(owner)
    older = _before_the_files(root)
    assert project_sync.unsaved_changes(owner) == []
    assert not project_sync.has_uncommitted_changes(owner)
    assert project_sync.plan(owner) == []

    subprocess.run(["git", "init", "-q", "--bare", str(tmp_path / "remote.git")], check=True)
    project_sync.set_remote(owner, str(tmp_path / "remote.git"))
    main = git_ops.current_branch(root)
    project_sync.push(owner)
    project_sync.create_branch(owner, "feature")
    project_sync.save_version(owner, "with the files")
    assert set(_remote_files(root)) == {ORDERS, TOTALS}
    assert _raw_manifest(root)["kinds"][-1] == KIND
    assert project_sync.unsaved_changes(owner) == []

    project_sync.switch_branch(owner, main)
    assert _remote_files(root) == {}
    subprocess.run(["git", "push", "-q", "origin", f"feature:{main}"], cwd=root, check=True)
    assert project_sync.pull(owner).state == "fast_forward"
    assert set(_remote_files(root)) == {ORDERS, TOTALS}
    project_sync.reload_from_disk(owner)
    project_sync.restore_version(owner, older)
    assert project_sync.unsaved_changes(owner) == []
    assert _catalog(owner) == before


@TRACKED
def test_opening_such_a_folder_makes_no_table_and_no_schema(tmp_path, owner, track):
    root = tmp_path / "project"
    _init(root, owner, track)
    project_sync.close_project(owner)
    copy = tmp_path / "copy"
    shutil.copytree(root, copy)
    _drop_owner_and_projects()
    with get_db_context() as db:
        user = User(username=USERNAME, email=f"{USERNAME}@flowfile.app", hashed_password="x")
        db.add(user)
        db.commit()
        fresh = user.id
    try:
        _, result = project_sync.open_project(str(copy), fresh)
        tables, namespaces = _catalog(fresh)
        assert {name for _, name, _ in tables} == ({"kinds_table", "kinds_view"} if track else set())
        assert not {"finance", "silver", "shared", "gold"} & {name for _, name in namespaces}
        assert KIND not in result.by_kind and result.unknown_kinds == []
        assert not [r for r in project_sync.unsaved_changes(fresh) if KIND in r["path"]]
        project_sync.save_version(fresh, "opened and saved")
        assert _remote_files(copy) == _remote_files(root)
    finally:
        project_sync.close_project(fresh)


def test_a_folder_that_names_no_kinds_and_holds_only_such_files_deletes_no_table(tmp_path, owner):
    root = tmp_path / "project"
    _init(root, owner, track=False)
    (root / "project.yaml").unlink()
    before = _catalog(owner)
    assert not [c for c in project_sync.plan(owner) if c["change"] == "removed"]
    project_sync.reload_from_disk(owner, force=True)
    assert _catalog(owner) == before


def test_a_hand_edit_of_such_a_file_is_no_edit_and_the_next_save_undoes_it(tmp_path, owner):
    root = tmp_path / "project"
    _init(root, owner, track=False)
    written = _remote_files(root)
    (root / ORDERS).write_bytes(written[ORDERS] + b"description: mine\n")
    (root / TOTALS).unlink()
    assert not project_sync.external_edits(owner)
    assert project_sync.unsaved_changes(owner) == []
    project_sync.save_version(owner, "again")
    assert _remote_files(root) == written


def test_a_file_the_last_version_lacks_is_no_unsaved_change_and_the_next_save_writes_it(tmp_path, owner):
    root = tmp_path / "project"
    _init(root, owner, track=False)
    written = _remote_files(root)
    main = git_ops.current_branch(root)
    (root / TOTALS).unlink()
    _commit_everything(root, "a merge that dropped a file a flow still needs")
    assert KIND in _raw_manifest(root)["kinds"]
    assert project_sync.unsaved_changes(owner) == []
    assert not project_sync.has_uncommitted_changes(owner)
    project_sync.create_branch(owner, "feature")
    project_sync.switch_branch(owner, main)
    project_sync.reload_from_disk(owner)
    assert set(_remote_files(root)) == {ORDERS}
    project_sync.save_version(owner, "again")
    assert _remote_files(root) == written


@TRACKED
def test_a_flowfile_without_the_kind_leaves_the_files_as_they_are(tmp_path, owner, track, monkeypatch):
    root = tmp_path / "project"
    _init(root, owner, track)
    written, before = _remote_files(root), _catalog(owner)
    project_sync.close_project(owner)

    _older_flowfile(monkeypatch)
    _, opened = project_sync.open_project(str(root), owner)
    assert opened.unknown_kinds == [KIND]
    assert project_sync.unsaved_changes(owner) == []
    project_sync.reload_from_disk(owner)
    _write_flow(tmp_path, _writer(1, "orders", "finance.silver"), _writer(3, "more", "finance.silver"), name="extra")
    _register(owner, "00000000-0000-4000-8000-0000000000f8", tmp_path / "extra.yaml")
    sha = project_sync.save_version(owner, "by an older Flowfile")
    assert sha is not None and _remote_files(root) == written
    assert {ORDERS, TOTALS} <= set(git_ops.tree_blob_sizes(root, sha))
    assert _raw_manifest(root)["kinds"][-1] == KIND
    assert _catalog(owner) == before


@pytest.mark.parametrize("from_before", [True, False], ids=["neither branch had the kind", "both had it"])
def test_two_branches_that_each_add_a_table_merge_without_a_conflict(tmp_path, owner, from_before):
    root = tmp_path / "project"
    _init(root, owner)
    if from_before:
        _before_the_files(root)
    main = git_ops.current_branch(root)
    base = git_ops.head_sha(root)
    for n, name in enumerate(("ana", "ben")):
        project_sync.create_branch(owner, name)
        both = _writer(2, "shared_by_both", "finance.silver")
        path = _write_flow(tmp_path, _writer(1, name, "finance.silver"), both, name=name)
        _register(owner, f"00000000-0000-4000-8000-00000000000{n}", path)
        project_sync.save_version(owner, f"{name} adds a table")
        project_sync.switch_branch(owner, main)
    trees = [git_ops.read_tree_at(root, sha) for sha in (base, *(git_ops.branch_sha(root, n) for n in ("ana", "ben")))]
    assert merging.merge_trees(*trees, {"base": "base", "ours": "ana", "theirs": "ben"}).clean

    project_sync.switch_branch(owner, "ana")
    subprocess.run(["git", "merge-tree", "--write-tree", "ana", "ben"], cwd=root, check=True)
    subprocess.run(["git", "init", "-q", "--bare", str(tmp_path / "remote.git")], check=True)
    project_sync.set_remote(owner, str(tmp_path / "remote.git"))
    subprocess.run(["git", "push", "-q", "origin", "ben:ana"], cwd=root, check=True)
    assert project_sync.pull(owner).state == "merged"
    added = {f"remote_tables/finance.silver.{name}.table.yaml" for name in ("ana", "ben", "shared_by_both")}
    assert set(_remote_files(root)) == {ORDERS, TOTALS} | added
    assert _raw_manifest(root)["kinds"].count(KIND) == 1
    assert project_sync.unsaved_changes(owner) == []
    assert project_sync.save_version(owner, "nothing to add") is None


def test_an_unchanged_flow_is_not_parsed_again_for_its_tables(tmp_path, owner, loads):
    root = tmp_path / "project"
    _init(root, owner, track=False)
    project_sync.unsaved_changes(owner)
    loads.clear()
    assert project_sync.unsaved_changes(owner) == []
    project_sync.save_version(owner, "again")
    assert loads == []
    assert set(_remote_files(root)) == {ORDERS, TOTALS}
