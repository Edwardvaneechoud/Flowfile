"""A version holds a file for each table the project's flows write into a remote catalog, listed kinds or not.

On ``test_kinds_list.py``'s every-kind install, real git and the test database, with a flow that writes such tables:
a save writes the files, also in a project that lists no ``tables``, and drops one once its step is gone; what the
last version lacks of them is no unsaved change and stops no pull, switch, reload or restore; reading one back makes
and deletes no table and no schema; and an unchanged flow is not parsed again for them.
"""

import shutil
import subprocess
from dataclasses import replace
from pathlib import Path

import pytest
import yaml

from flowfile_core.database.connection import get_db_context
from flowfile_core.database.models import CatalogNamespace, CatalogTable, FlowRegistration, User
from flowfile_core.project import git_ops, importer, kinds, project_sync
from flowfile_core.project.importer import ImportTooLargeError, ProjectFileError
from tests.project import test_kinds_list, test_status
from tests.project.test_kinds import CATALOG, SCHEMA, USERNAME, _flow_file
from tests.project.test_kinds_list import _commit_everything, _drop_owner_and_projects, _init, _raw_manifest

every_kind = test_kinds_list.every_kind
loads = test_status.loads

WRITER = "00000000-0000-4000-8000-0000000000f7"
ORDERS = "tables/finance.silver.orders.table.yaml"
TOTALS = "tables/shared.gold.totals.table.yaml"


@pytest.fixture(autouse=True)
def _require_git():
    if not git_ops.git_available():
        pytest.skip("git not available")


def _writer(node_id: int, table: str, schema: str | None, source: str = "hub") -> dict:
    write = {"table_name": table, "source": source, "namespace_full_name": schema, "write_mode": "append"}
    return {"id": node_id, "type": "catalog_writer", "setting_input": {"catalog_write_settings": write}}


def _write_flow(tmp_path: Path, *nodes: dict) -> None:
    _flow_file(tmp_path / "writer.yaml", "writer", list(nodes))
    test_status._age_flow_files(tmp_path)


@pytest.fixture
def owner(tmp_path, every_kind):
    """The every-kind install with a flow that writes two tables into a remote catalog."""
    _write_flow(tmp_path, _writer(1, "orders", "finance.silver"), _writer(2, "totals", "shared.gold"))
    with get_db_context() as db:
        path = str(tmp_path / "writer.yaml")
        db.add(FlowRegistration(flow_uuid=WRITER, name="writer", flow_path=path, owner_id=every_kind))
        db.commit()
    return every_kind


def _remote_files(root: Path) -> set[str]:
    return {
        p.relative_to(root).as_posix()
        for p in (root / "tables").glob("*.table.yaml")
        if yaml.safe_load(p.read_text(encoding="utf-8")).get("pointer", {}).get("type") == "remote"
    }


def _catalog(uid: int) -> tuple[set, set]:
    """The owner's table rows and every namespace of the install."""
    with get_db_context() as db:
        tables = {(t.id, t.name, t.namespace_id) for t in db.query(CatalogTable).filter_by(owner_id=uid)}
        return tables, {(n.id, n.name) for n in db.query(CatalogNamespace)}


def _before_the_files(root: Path) -> str:
    """Make the last version one of a Flowfile that wrote no such files."""
    for rel in _remote_files(root):
        (root / rel).unlink()
    return _commit_everything(root, "by an older Flowfile")


@pytest.mark.parametrize("track", [True, False], ids=["tables listed", "tables not listed"])
def test_a_version_holds_a_file_per_table_a_flow_writes_into_a_remote_catalog(tmp_path, owner, track):
    root = tmp_path / "project"
    _init(root, owner, track)
    assert (root / ORDERS).read_text(encoding="utf-8") == (
        "name: orders\nnamespace:\n  catalog: finance\n  schema: silver\ntable_type: physical\n"
        "storage_format: delta\npointer:\n  type: remote\n  source: hub\n"
    )
    assert _remote_files(root) == {ORDERS, TOTALS}
    assert len(list((root / "tables").iterdir())) == (4 if track else 2)
    assert ("tables" in _raw_manifest(root)["kinds"]) is track
    assert {ORDERS, TOTALS} <= set(git_ops.read_tree_at(root, "HEAD"))

    head, manifest = git_ops.head_sha(root), (root / "project.yaml").read_bytes()
    project_sync.save_version(owner, "nothing changed")
    assert git_ops.head_sha(root) == head
    assert (root / "project.yaml").read_bytes() == manifest


def test_the_file_goes_with_the_step(tmp_path, owner):
    root = tmp_path / "project"
    _init(root, owner, track=False)
    _write_flow(tmp_path, _writer(1, "orders", "finance.silver"))
    assert [r["label"] for r in project_sync.unsaved_changes(owner)] == ["writer"]
    project_sync.save_version(owner, "one step less")
    assert _remote_files(root) == {ORDERS}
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
    assert not (root / "tables").exists()


def test_a_dot_in_a_tables_name_stays_in_its_name(tmp_path, owner):
    root = tmp_path / "project"
    _write_flow(tmp_path, _writer(1, "orders.v2", "finance.silver"))
    _init(root, owner, track=False)
    assert _remote_files(root) == {"tables/finance.silver.orders.v2.table.yaml"}
    entry = yaml.safe_load((root / "tables/finance.silver.orders.v2.table.yaml").read_text(encoding="utf-8"))
    assert (entry["name"], entry["namespace"]) == ("orders.v2", {"catalog": "finance", "schema": "silver"})


def test_a_table_of_the_owners_own_keeps_its_file(tmp_path, owner):
    root = tmp_path / "project"
    _write_flow(tmp_path, _writer(1, "kinds_table", f"{CATALOG}.{SCHEMA}"))
    _init(root, owner)
    entry = yaml.safe_load((root / f"tables/{CATALOG}.{SCHEMA}.kinds_table.table.yaml").read_text(encoding="utf-8"))
    assert entry["pointer"]["type"] == "managed"
    assert _remote_files(root) == set()


def test_a_project_that_lists_no_flows_holds_no_such_file(owner):
    with get_db_context() as db:
        assert kinds.snapshot(kinds.ExportContext(db=db, owner_id=owner, kinds=frozenset())) == {}


@pytest.mark.parametrize("track", [True, False], ids=["tables listed", "tables not listed"])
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
    assert _remote_files(root) == {ORDERS, TOTALS}
    assert project_sync.unsaved_changes(owner) == []

    project_sync.switch_branch(owner, main)
    assert _remote_files(root) == set()
    subprocess.run(["git", "push", "-q", "origin", f"feature:{main}"], cwd=root, check=True)
    assert project_sync.pull(owner).state == "fast_forward"
    assert _remote_files(root) == {ORDERS, TOTALS}
    project_sync.reload_from_disk(owner)
    project_sync.restore_version(owner, older)
    assert _catalog(owner) == before


@pytest.mark.parametrize("track", [True, False], ids=["tables listed", "tables not listed"])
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
        assert result.by_kind.get("tables") == (2 if track else None)
        assert not [r for r in project_sync.unsaved_changes(fresh) if r["path"].startswith("tables/")]
        project_sync.save_version(fresh, "opened and saved")
        assert _remote_files(copy) == {ORDERS, TOTALS}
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
    written = (root / ORDERS).read_text(encoding="utf-8")
    (root / ORDERS).write_text(written + "description: mine\n", encoding="utf-8")
    (root / TOTALS).unlink()
    assert not project_sync.external_edits(owner)
    project_sync.save_version(owner, "again")
    assert (root / ORDERS).read_text(encoding="utf-8") == written
    assert (root / TOTALS).is_file()


def test_an_unchanged_flow_is_not_parsed_again_for_its_tables(tmp_path, owner, loads):
    root = tmp_path / "project"
    _init(root, owner, track=False)
    project_sync.unsaved_changes(owner)
    loads.clear()
    assert project_sync.unsaved_changes(owner) == []
    project_sync.save_version(owner, "again")
    assert loads == []
    assert _remote_files(root) == {ORDERS, TOTALS}


def test_more_such_files_than_an_import_takes_still_open_where_tables_are_not_listed(tmp_path, owner, monkeypatch):
    root = tmp_path / "project"
    monkeypatch.setitem(kinds._KINDS, "tables", replace(kinds.get("tables"), cap=1))
    _init(root, owner, track=False)
    project_sync.reload_from_disk(owner)
    project_sync.restore_version(owner, git_ops.head_sha(root))

    project_sync.update_settings(owner, True)
    with pytest.raises(ImportTooLargeError):
        importer.preflight_import_caps_worktree(root)


def test_another_kind_a_project_does_not_list_keeps_its_cap(tmp_path, owner, monkeypatch):
    root = tmp_path / "project"
    _init(root, owner, track=False)
    (root / "models.yaml").write_text("models:\n- name: a\n- name: b\n", encoding="utf-8")
    sha = _commit_everything(root, "models by hand")
    monkeypatch.setitem(kinds._KINDS, "models", replace(kinds.get("models"), cap=1))
    with pytest.raises(ImportTooLargeError):
        importer.preflight_import_caps_worktree(root)
    with pytest.raises(ImportTooLargeError):
        importer.preflight_import_caps(root, sha)


@pytest.mark.parametrize("text", ["- a\n- b\n", "hello\n"], ids=["a list", "a word"])
def test_a_manifest_that_is_no_mapping_is_refused_with_a_sentence(tmp_path, owner, text):
    root = tmp_path / "project"
    _init(root, owner, track=False)
    good = (root / "project.yaml").read_text(encoding="utf-8")
    (root / "project.yaml").write_text(text, encoding="utf-8")
    bad = _commit_everything(root, "a manifest that is no mapping")
    with pytest.raises(ProjectFileError, match="must hold a mapping at the top level"):
        project_sync.reload_from_disk(owner, force=True)
    (root / "project.yaml").write_text(good, encoding="utf-8")
    _commit_everything(root, "mended")
    with pytest.raises(ProjectFileError, match="must hold a mapping at the top level"):
        project_sync.plan(owner, bad)
    with pytest.raises(ProjectFileError, match="must hold a mapping at the top level"):
        project_sync.restore_version(owner, bad)
