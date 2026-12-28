"""One reader of a project's or a flow's file per case, for ``test_refused_files`` to run in a child process.

``python -m tests.project.refused_file_cases <folder> <case>...`` prints one JSON line per case: what the person was
answered and what the read left changed. A reader that is not guarded ends this process, so a test run imports only
the names of the cases from here. The child has a storage folder of its own.
"""

import json
import shutil
import subprocess
import sys
import traceback
from pathlib import Path

DEEP = "[" * 100_000
LEVELS = 40


def repeated(use: str, first: str = "") -> str:
    """A small text in which ``use``, a line that names ``*big``, stands for 2**LEVELS values."""
    lines = [first] if first else []
    lines += ["x0: &x0 [v, v]", *(f"x{n}: &x{n} [*x{n - 1}, *x{n - 1}]" for n in range(1, LEVELS))]
    return "\n".join([*lines, f"last: &big [*x{LEVELS - 1}, v]", use, ""])


def chained(use: str) -> str:
    """A flat text in which ``*big`` holds 1,300 lists, one inside the other: enough for a save, not for a load, to
    fail on it."""
    links = ["x0: &x0 [v]", *(f"x{n}: &x{n} [*x{n - 1}]" for n in range(1, 1299))]
    return "\n".join([*links, "last: &big [*x1298]", use, ""])


def deep_json(key: str) -> str:
    return f'{{"{key}": {"[" * 100_000}{"]" * 100_000}}}'


NODES = "nodes: [{id: 1, type: manual_input, setting_input: {flow_id: 1, node_id: 1, raw_data_format: *big}}]"

# One file of every kind, with a line of the shape its reader takes.
PROJECT_FILES = {
    "project.yaml": "kinds: *big",
    "secrets.yaml": "required_secrets: *big",
    "kernels.yaml": "kernels: [{id: k, name: k, packages: *big}]",
    "namespaces.yaml": "namespaces: [{catalog: c, extra: *big}]",
    "models.yaml": "models: [{name: m, version: 1, tags: *big}]",
    "flows/a.flow.yaml": NODES,
    "schedules/a.yaml": "schedules: [{schedule_type: *big}]",
    "connections/database/a.yaml": "host: *big",
    "connections/cloud/a.yaml": "endpoint_url: *big",
    "tables/a.table.yaml": "schema: [{name: a, dtype: *big}]",
    "visualizations/a.visualization.yaml": "spec: *big",
    "dashboards/a.dashboard.yaml": "layout: {tiles: [], extra: *big}",
    "notebooks/a.notebook.yaml": "cells: [{cell_type: code, source: *big}]",
}
NAMED = "flow_uuid: 7b1c1c1e-0000-4000-8000-000000000001\nname: a\nconnection_name: a"


def texts(use: str) -> dict[str, str]:
    return {"deep": DEEP, "repeated": repeated(use, NAMED)}


class Bench:
    """The app on this process's own storage, with a signed-in client."""

    def __init__(self, folder: Path):
        from fastapi.testclient import TestClient

        from flowfile_core import main

        self.folder = folder
        folder.mkdir(parents=True, exist_ok=True)
        self.client = TestClient(main.app, raise_server_exceptions=False)
        self.client.headers = {"Authorization": f"Bearer {self.client.post('/auth/token').json()['access_token']}"}

    def ask(self, method: str, url: str, **kwargs) -> dict:
        response = self.client.request(method, url, **kwargs)
        try:
            body = response.json()
        except ValueError:
            body = response.text
        return {"status": response.status_code, "body": body}

    def git(self, cwd: Path, *args: str) -> str:
        identity = ["-c", "user.name=Ben", "-c", "user.email=ben@example.invalid"]
        return subprocess.run(["git", *identity, *args], cwd=cwd, check=True, capture_output=True, text=True).stdout

    def flow(self, name: str = "steady") -> Path:
        """A flow registered for the owner, saved by the app."""
        from flowfile_core.flowfile.catalog_helpers import auto_register_flow
        from flowfile_core.flowfile.handler import FlowfileHandler
        from flowfile_core.schemas import input_schema, schemas

        path = self.folder / f"{name}.yaml"
        handler = FlowfileHandler()
        handler.register_flow(schemas.FlowSettings(flow_id=717171, name=name, path="."))
        graph = handler.get_flow(717171)
        graph.add_node_promise(input_schema.NodePromise(flow_id=717171, node_id=1, node_type="manual_input"))
        raw = input_schema.RawData.from_pylist([{"a": 1}])
        graph.add_manual_input(input_schema.NodeManualInput(flow_id=717171, node_id=1, raw_data_format=raw))
        graph.save_flow(str(path))
        graph.close_flow()
        auto_register_flow(str(path), name, 1)
        return path

    def project(self) -> Path:
        """An active project that holds the flow, at its first version, on ``main``."""
        self.flow()
        root = self.folder / "project"
        made = self.ask("POST", "/project/init", json={"folder_path": str(root), "name": "Steady"})
        assert made["status"] == 201, made
        self.git(root, "branch", "-M", "main")
        return root


def _files(root: Path) -> dict[str, str]:
    files = [p for p in root.rglob("*") if p.is_file() and ".git" not in p.relative_to(root).parts]
    return {p.relative_to(root).as_posix(): p.read_text(encoding="utf-8") for p in files}


def _rows() -> dict[str, int]:
    from flowfile_core.database import models
    from flowfile_core.database.connection import get_db_context

    with get_db_context() as db:
        kept = (models.FlowRegistration, models.Kernel, models.CatalogTable, models.CatalogNamespace)
        return {model.__tablename__: db.query(model).count() for model in kept}


def _put(root: Path, rel: str, text: str) -> None:
    path = root / rel
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")


def _asked(bench: Bench, root: Path, method: str, url: str, **kwargs) -> dict:
    """The answer, and whether the folder or the database is another one after it."""
    files, rows = _files(root), _rows()
    answer = bench.ask(method, url, **kwargs)
    return {**answer, "changed": _files(root) != files or _rows() != rows}


def open_project(bench: Bench, rel: str, text: str) -> dict:
    root = bench.folder / "opened"
    _put(root, "project.yaml", "project_format: 4\nname: Opened\nproject_id: x\ncreated_with_version: '0'\n")
    _put(root, rel, text)
    return _asked(bench, root, "POST", "/project/open", json={"folder_path": str(root)})


def reload_project(bench: Bench, rel: str, text: str) -> dict:
    root = bench.project()
    _put(root, rel, text)
    return _asked(bench, root, "POST", "/project/reload", json={"force": True})


def plan_project(bench: Bench, rel: str, text: str) -> dict:
    root = bench.project()
    _put(root, rel, text)
    return _asked(bench, root, "POST", "/project/plan")


def active_project(bench: Bench, rel: str, text: str) -> dict:
    root = bench.project()
    _put(root, rel, text)
    return _asked(bench, root, "GET", "/project/active")


def _version(bench: Bench, root: Path, rel: str, text: str) -> str:
    """A version committed by hand that holds the text, the folder and the branch then back at the one before."""
    _put(root, rel, text)
    bench.git(root, "add", "-A")
    bench.git(root, "commit", "-qm", "by hand")
    sha = bench.git(root, "rev-parse", "HEAD").strip()
    bench.git(root, "tag", "kept", sha)
    bench.git(root, "reset", "-q", "--hard", "HEAD~1")
    return sha


def restore_project(bench: Bench, rel: str, text: str) -> dict:
    root = bench.project()
    sha = _version(bench, root, rel, text)
    return _asked(bench, root, "POST", "/project/restore", json={"sha": sha, "force": True})


def version_diff(bench: Bench, rel: str, text: str) -> dict:
    root = bench.project()
    sha = _version(bench, root, "flows/steady.flow.yaml", text)
    return _asked(bench, root, "GET", f"/project/versions/{sha}/diff")


def _pull(bench: Bench, rel: str, text: str, diverge: bool) -> dict:
    root = bench.project()
    bare, clone = bench.folder / "remote.git", bench.folder / "ben"
    bench.git(bench.folder, "init", "-q", "--bare", "-b", "main", str(bare))
    bench.git(root, "push", "-q", str(bare), "main")
    bench.git(bench.folder, "clone", "-q", str(bare), str(clone))
    _put(clone, rel, text)
    bench.git(clone, "add", "-A")
    bench.git(clone, "commit", "-qm", "elsewhere")
    bench.git(clone, "push", "-q", "origin", "main")
    assert bench.ask("PUT", "/project/remote", json={"url": str(bare)})["status"] == 200
    if diverge:
        ours = root / "flows/steady.flow.yaml"
        ours.write_text(ours.read_text().replace("catalog_name: steady", "catalog_name: ours"), encoding="utf-8")
        bench.git(root, "commit", "-qam", "here")
    return _asked(bench, root, "POST", "/project/pull", json={"force": True})


def pull_project(bench: Bench, rel: str, text: str) -> dict:
    return _pull(bench, rel, text, diverge=False)


def pull_merge(bench: Bench, rel: str, text: str) -> dict:
    return _pull(bench, "flows/steady.flow.yaml", text, diverge=True)


def save_with_a_flow_file(bench: Bench, rel: str, text: str) -> dict:
    root = bench.project()
    (bench.folder / "steady.yaml").write_text(text, encoding="utf-8")
    answer = _asked(bench, root, "POST", "/project/versions", json={"message": "next"})
    return {**answer, "active": bench.ask("GET", "/project/active")["status"]}


def _flow_file(bench: Bench, suffix: str, text: str) -> Path:
    path = bench.folder / f"sent{suffix}"
    path.write_text(text, encoding="utf-8")
    return path


def open_flow(bench: Bench, suffix: str, text: str) -> dict:
    return bench.ask("GET", "/import_flow/", params={"flow_path": str(_flow_file(bench, suffix, text))})


def run_flow(bench: Bench, suffix: str, text: str) -> dict:
    """``flowfile run flow <file>``, as a schedule or a shell starts one."""
    import contextlib
    import io

    from flowfile.__main__ import run_flow as run

    said = io.StringIO()
    with contextlib.redirect_stderr(said):
        status = run(str(_flow_file(bench, suffix, text)))
    return {"status": status, "said": said.getvalue().strip()}


def read_interface(bench: Bench, suffix: str, text: str) -> dict:
    from flowfile_core.flowfile.subflow import get_subflow_interface

    try:
        get_subflow_interface(_flow_file(bench, suffix, text))
    except Exception as e:
        return {"error": str(e)}
    return {"error": None}


def open_run_snapshot(bench: Bench, suffix: str, text: str) -> dict:
    from datetime import datetime

    from flowfile_core.database.connection import get_db_context
    from flowfile_core.database.models import FlowRun

    with get_db_context() as db:
        run = FlowRun(flow_name="kept", user_id=1, started_at=datetime(2026, 1, 1), success=True, flow_snapshot=text)
        db.add(run)
        db.commit()
        run_id = run.id
    return bench.ask("POST", f"/catalog/runs/{run_id}/open")


def read_notebook(bench: Bench, suffix: str, text: str) -> dict:
    from flowfile_core.catalog.services import notebook_store

    uuid = "7b1c1c1e-0000-4000-8000-000000000009"
    path = notebook_store._notebook_path(1, uuid)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")
    return {"cells": len(notebook_store.read_notebook_cells(1, uuid))}


def read_template(bench: Bench, suffix: str, text: str) -> dict:
    from flowfile_core.templates.template_definitions import _load_template_yaml, _replace_data_dir_placeholder

    try:
        _, _, flow = _load_template_yaml(_flow_file(bench, suffix, text))
        _replace_data_dir_placeholder(flow, Path("/data"))
    except Exception as e:
        return {"error": str(e)}
    return {"error": None}


def read_model_answer(bench: Bench, suffix: str, text: str) -> dict:
    from flowfile_core.ai.local_model.oneshot import _try_parse

    return {"parsed": json.dumps(_try_parse(text), default=str)[:20]}


TEMPLATE = (
    "_template_meta: {template_id: a, name: a, description: a, category: Beginner, tags: [], node_count: 1, icon: x}\n"
    "_required_csv_files: []"
)

CASES = {
    f"open/{rel}/{kind}": (open_project, rel, text)
    for rel, use in PROJECT_FILES.items()
    for kind, text in texts(use).items()
}
CASES["open/kernels.yaml/chained"] = (open_project, "kernels.yaml", chained(PROJECT_FILES["kernels.yaml"]))
CASES |= {f"open/{rel}/malformed": (open_project, rel, "a: [") for rel in ("kernels.yaml", "schedules/a.yaml")}
CASES |= {
    f"{name}/{rel}/{kind}": (reader, rel, text)
    for name, reader in (
        ("reload", reload_project),
        ("plan", plan_project),
        ("active", active_project),
        ("restore", restore_project),
        ("pull", pull_project),
    )
    for rel in ("flows/a.flow.yaml", "kernels.yaml", "project.yaml")
    for kind, text in texts(PROJECT_FILES[rel]).items()
}
CASES |= {
    f"{name}/{kind}": (reader, "", text)
    for name, reader in (("diff", version_diff), ("merge", pull_merge), ("save", save_with_a_flow_file))
    for kind, text in texts(NODES).items()
}
CASES |= {
    f"{name}/{suffix}/{kind}": (reader, suffix, text)
    for name, reader in (("flow", open_flow), ("run", run_flow), ("interface", read_interface))
    for suffix, kind, text in (
        (".yaml", "deep", DEEP),
        (".yaml", "repeated", repeated(NODES, "flowfile_name: a")),
        (".json", "deep", deep_json("nodes")),
    )
}
CASES |= {
    "snapshot/yaml/deep": (open_run_snapshot, "", DEEP),
    "snapshot/yaml/repeated": (open_run_snapshot, "", repeated(NODES)),
    "snapshot/json/deep": (open_run_snapshot, "", deep_json("nodes")),
    "notebook/deep": (read_notebook, "", DEEP),
    "notebook/repeated": (read_notebook, "", repeated("cells: [{cell_type: code, source: *big}]")),
    "template/deep": (read_template, ".yaml", DEEP),
    "template/repeated": (read_template, ".yaml", repeated(NODES, TEMPLATE)),
    "answer/deep": (read_model_answer, "", DEEP),
    "answer/deep json": (read_model_answer, "", deep_json("nodes")),
    "answer/repeated": (read_model_answer, "", repeated(NODES)),
}


def main(folder: str, names: list[str]) -> None:
    for number, name in enumerate(names):
        reader, what, text = CASES[name]
        bench = Bench(Path(folder) / f"case{number}")
        try:
            answer = reader(bench, what, text)
        except Exception as e:
            answer = {"raised": f"{type(e).__name__}: {str(e)[:300]}", "at": traceback.format_exc()[-1500:]}
        finally:
            from flowfile_core.project import project_sync

            project_sync.close_project(1)
            shutil.rmtree(bench.folder, ignore_errors=True)
        sys.stdout.write("CASE " + json.dumps({"name": name, "answer": answer}) + "\n")
        sys.stdout.flush()


if __name__ == "__main__":
    main(sys.argv[1], sys.argv[2:])
