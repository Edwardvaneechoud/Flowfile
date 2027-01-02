"""A small file that stands for too much (``shared.documents``) is refused by every reader of a project's or a flow's
files, in one sentence that names the file, with nothing changed.

Without the refusal such a file ends the process that reads it or fills its memory, so every case is read in a child
process (``refused_file_cases``) held to a time and a memory limit. A child that ends early fails the case it was at
and the cases after it run in the next one.
"""

import json
import os
from pathlib import Path

import pytest

from flowfile_core.project import git_ops
from test_utils.bounded_child import run_bounded
from tests.project.refused_file_cases import CASES, PROJECT_FILES

ROOT = Path(__file__).resolve().parents[3]
WHY = {
    "deep": "it nests values more than 200 levels deep. Write it flatter, or take an earlier version of it.",
    "repeated": "it repeats parts of itself (&name and *name) until it stands for far more than it holds. "
    "Write those parts out, or take an earlier version of it.",
}
KINDS = sorted(WHY)
SUFFIXES = [(".yaml", "deep"), (".yaml", "repeated"), (".json", "deep")]


def _run(names: list[str], folder: Path) -> dict[str, dict]:
    env = {
        "TESTING": "True",
        "FLOWFILE_DATABASE_URL": "",
        "FLOWFILE_DB_PATH": "",
        "FLOWFILE_STORAGE_DIR": str(folder / "storage"),
        "FLOWFILE_USER_DATA_DIR": str(folder / "user"),
        "FLOWFILE_SHARED_DIR": str(folder / "shared"),
        "FLOWFILE_SECURE_STORAGE_PATH": str(folder / "keys"),
        "FLOWFILE_KERNEL_WARMUP": "0",
        "PYTHONPATH": os.pathsep.join([str(ROOT), str(ROOT / "flowfile_core"), str(ROOT / "flowfile")]),
    }
    args = ["-m", "tests.project.refused_file_cases", str(folder / "work"), *names]
    ended = run_bounded(args, megabytes=1500, seconds=120 + 10 * len(names), env=env)
    rows = [json.loads(line[5:]) for line in ended.out.splitlines() if line.startswith("CASE ")]
    answers = {row["name"]: row["answer"] for row in rows}
    if len(answers) < len(names):
        answers[names[len(answers)]] = {"ended": ended.how, "said": ended.err[-2000:]}
    return answers


@pytest.fixture(scope="module")
def answers(tmp_path_factory) -> dict[str, dict]:
    if not git_ops.git_available():
        pytest.skip("git not available")
    got: dict[str, dict] = {}
    while left := [name for name in CASES if name not in got]:
        got |= _run(left, tmp_path_factory.mktemp("refused").resolve())
    return got


def _refused(where: str, kind: str, after: str = "") -> dict:
    return {"status": 422, "body": {"detail": f"{where} cannot be read: {WHY[kind]}{after}"}}


@pytest.mark.parametrize("kind", KINDS)
@pytest.mark.parametrize("rel", PROJECT_FILES)
def test_a_folder_with_such_a_file_does_not_open(answers, rel, kind):
    said = _refused(f"Project file {rel!r}", kind, " Nothing was changed.")
    assert answers[f"open/{rel}/{kind}"] == {**said, "changed": False}


def test_a_file_that_is_deep_only_through_the_parts_it_names_does_not_open(answers):
    said = _refused("Project file 'kernels.yaml'", "deep", " Nothing was changed.")
    assert answers["open/kernels.yaml/chained"] == {**said, "changed": False}


@pytest.mark.parametrize("rel", ["kernels.yaml", "schedules/a.yaml"])
def test_a_malformed_file_the_size_check_reads_first_is_refused_by_name_too(answers, rel):
    answer = answers[f"open/{rel}/malformed"]
    assert (answer.get("status"), answer.get("changed")) == (422, False), answer
    assert answer["body"]["detail"].startswith(f"Project file {rel!r} is not valid YAML: ")


@pytest.mark.parametrize("kind", KINDS)
@pytest.mark.parametrize("rel", ["flows/a.flow.yaml", "kernels.yaml", "project.yaml"])
@pytest.mark.parametrize("action", ["reload", "plan", "restore", "pull"])
def test_a_project_takes_no_version_with_such_a_file(answers, action, rel, kind):
    said = _refused(f"Project file {rel!r}", kind, " Nothing was changed.")
    assert answers[f"{action}/{rel}/{kind}"] == {**said, "changed": False}


@pytest.mark.parametrize("kind", KINDS)
@pytest.mark.parametrize("rel", ["flows/a.flow.yaml", "kernels.yaml", "project.yaml"])
def test_the_project_page_still_answers(answers, rel, kind):
    answer = answers[f"active/{rel}/{kind}"]
    assert (answer.get("status"), answer.get("changed")) == (200, False), answer
    assert answer["body"]["external_edits"] is True


@pytest.mark.parametrize("kind", KINDS)
def test_a_version_that_holds_one_is_listed_without_its_steps(answers, kind):
    answer = answers[f"diff/{kind}"]
    assert answer.get("status") == 200, answer
    assert [(c["change"], c["path"], c.get("steps")) for c in answer["body"]["changes"]] == [
        ("modified", "flows/steady.flow.yaml", None)
    ]


@pytest.mark.parametrize("kind", KINDS)
def test_a_pull_both_sides_changed_leaves_the_file_to_the_person(answers, kind):
    answer = answers[f"merge/{kind}"]
    assert (answer.get("status"), answer.get("changed")) == (200, False), answer
    assert answer["body"]["state"] == "conflicted"
    assert [(c["path"], c["kind"], c["message"]) for c in answer["body"]["conflicts"]] == [
        ("flows/steady.flow.yaml", "file", "Both changed the file; keep one of them whole.")
    ]


@pytest.mark.parametrize("kind", KINDS)
def test_a_save_names_the_registered_flow_whose_file_it_is(answers, kind):
    said = _refused("The flow file steady.yaml", kind)
    assert answers[f"save/{kind}"] == {**said, "changed": False, "active": 200}


@pytest.mark.parametrize(("suffix", "kind"), SUFFIXES)
def test_a_flow_is_not_opened_nor_run(answers, suffix, kind):
    said = _refused(f"The flow file sent{suffix}", kind)
    assert answers[f"flow/{suffix}/{kind}"] == said
    assert answers[f"run/{suffix}/{kind}"] == {"status": 1, "said": f"Error loading flow: {said['body']['detail']}"}
    assert answers[f"interface/{suffix}/{kind}"] == {"error": said["body"]["detail"]}


@pytest.mark.parametrize("case", ["snapshot/yaml/deep", "snapshot/yaml/repeated", "snapshot/json/deep"])
def test_a_run_that_kept_one_does_not_open(answers, case):
    assert answers[case] == _refused("The flow as this run kept it", case.rsplit("/", 1)[1])


@pytest.mark.parametrize("kind", KINDS)
def test_the_other_readers_treat_it_as_malformed(answers, kind):
    assert answers[f"notebook/{kind}"] == {"cells": 0}
    assert answers[f"template/{kind}"] == {"error": f"The template sent.yaml cannot be read: {WHY[kind]}"}
    assert answers[f"answer/{kind}"] == answers["answer/deep json"] == {"parsed": "null"}
