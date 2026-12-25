"""``GET /project/note``: what a server's extension says about the open project, and what it is told of it."""

import subprocess

import pytest
from fastapi import HTTPException
from fastapi.testclient import TestClient

from flowfile_core import main
from flowfile_core.auth.jwt import create_access_token
from flowfile_core.project import git_ops, project_sync
from shared.tests import toy_server_extension as toy

OWNER = 1
NOTHING = {"note": None, "link": None}
LINK = {"label": "Open a review", "url": "https://git.example.invalid/team/project/compare/main...feature/fx"}


@pytest.fixture
def client() -> TestClient:
    return TestClient(main.app, headers={"Authorization": f"Bearer {create_access_token({'sub': 'local_user'})}"})


@pytest.fixture
def project(client, tmp_path, monkeypatch):
    """An open project on the branch ``feature/fx``, on a server whose extension is the toy."""
    if not git_ops.git_available():
        pytest.skip("git not available")
    monkeypatch.setattr(toy, "calls", [])
    monkeypatch.setattr(toy, "answers", {})
    toy.use(monkeypatch, toy)
    root = tmp_path / "proj"
    project_sync.close_project(OWNER)
    assert client.post("/project/init", json={"folder_path": str(root), "name": "Finance"}).status_code == 201
    assert client.post("/project/branches", json={"name": "feature/fx"}).status_code == 201
    yield root
    project_sync.close_project(OWNER)


def _note(client) -> dict:
    response = client.get("/project/note")
    assert response.status_code == 200, response.text
    return response.json()


def _asked() -> list:
    return [call for call in toy.calls if call[0] == "project_note"]


def test_the_extension_is_told_the_project_and_its_words_are_answered(client, project):
    toy.answers["project_note"] = {"note": " No review is open for feature/fx. ", "link": LINK}

    assert _note(client) == {"note": "No review is open for feature/fx.", "link": LINK}
    assert _asked() == [("project_note", OWNER, {"name": "Finance", "branch": "feature/fx", "remote": None})]


def test_a_note_needs_no_link(client, project):
    toy.answers["project_note"] = {"note": "<b>5</b> reviews wait."}

    assert _note(client) == {"note": "<b>5</b> reviews wait.", "link": None}


@pytest.mark.parametrize(
    ("kept", "told"),
    [
        ("https://git.example.invalid/team/project.git", "https://git.example.invalid/team/project.git"),
        ("https://ben:hunter2@git.example.invalid:8443/x.git", "https://git.example.invalid:8443/x.git"),
        ("https://hunter2@git.example.invalid/x.git", "https://git.example.invalid/x.git"),
        ("https://ben:hunter@2@git.example.invalid/x.git", "https://git.example.invalid/x.git"),
        ("https://git.example.invalid/x.git?private_token=hunter2#hunter2", "https://git.example.invalid/x.git"),
        ("ssh://git@git.example.invalid:22/team/x.git", "ssh://git.example.invalid:22/team/x.git"),
        ("git@git.example.invalid:team/x.git", "git.example.invalid:team/x.git"),
        ("/srv/git/ben@home/x.git", "/srv/git/ben@home/x.git"),
        ("HTTPS://hunter2@[2001:db8::1]:8443/x.git", "https://[2001:db8::1]:8443/x.git"),
        ("https://ben:hunter2/hunter2=@git.example.invalid/x.git", None),
        ("https://ben:123/hunter2@git.example.invalid/x.git", None),
        ("https://hunter2/hunter2=@git.example.invalid/x.git", None),
        ("https://hunter2#hunter2@git.example.invalid/x.git", None),
        ("https://hunter2?hunter2@git.example.invalid/x.git", None),
        ("hunter2/hunter2@git.example.invalid:x.git", None),
        ("git@git.example.invalid:x.git?token=ben@hunter2", None),
        ("git@git.example.invalid:x.git?token=hunter2", "git.example.invalid:x.git"),
        ("file:hunter2@git.example.invalid:x.git", "git.example.invalid:x.git"),
        ("gcrypt::https://ben:hunter2@git.example.invalid/x.git", None),
    ],
)
def test_the_remote_is_told_without_a_name_a_password_or_a_token(client, project, kept, told):
    subprocess.run(["git", "remote", "add", "origin", kept], cwd=project, check=True)

    assert _note(client) == NOTHING
    [(_, _, asked)] = _asked()
    assert asked["remote"] == told


def test_a_windows_folder_is_told_as_it_is():
    assert git_ops.without_credentials(r"C:\repos\ben@home\x.git") == r"C:\repos\ben@home\x.git"


@pytest.mark.parametrize(
    "answer",
    [
        None,
        RuntimeError("no answer"),
        HTTPException(503),
        "No review is open.",
        7,
        [],
        {},
        {"note": None, "link": LINK},
        {"note": "  "},
        {"note": 7},
        {"note": "x" * 501},
        {"note": "Said.", "link": "https://git.example.invalid"},
        {"note": "Said.", "link": {"url": LINK["url"]}},
        {"note": "Said.", "link": {"label": " ", "url": LINK["url"]}},
        {"note": "Said.", "link": {"label": "x" * 101, "url": LINK["url"]}},
        *(
            {"note": "Said.", "link": {"label": "Open", "url": url}}
            for url in (
                "javascript:alert(1)",
                " java\nscript:alert(1)",
                "data:text/html,x",
                "file:///etc/passwd",
                "//git.example.invalid/x",
                "/project",
                "https://",
                "https://git.example.invalid/" + "x" * 2100,
            )
        ),
    ],
)
def test_an_extension_that_fails_or_answers_something_else_says_nothing(client, project, answer):
    toy.answers["project_note"] = answer

    assert _note(client) == NOTHING
    assert len(_asked()) == 1


def test_500_characters_are_a_note(client, project):
    toy.answers["project_note"] = {"note": "x" * 500}

    assert _note(client)["note"] == "x" * 500


def test_the_branches_say_whether_there_is_a_note_to_ask_for(client, project, monkeypatch):
    remote = {"url": "https://git.example.invalid/x.git"}
    assert client.get("/project/branches").json()["has_notes"] is True
    assert client.put("/project/remote", json=remote).json()["has_notes"] is True

    for extension in (None, object()):
        toy.use(monkeypatch, extension)
        assert client.get("/project/branches").json()["has_notes"] is False
        assert client.put("/project/remote", json=remote).json()["has_notes"] is False
        assert _note(client) == NOTHING
    assert _asked() == []


def test_only_a_person_with_an_open_project_is_answered(client, project):
    assert TestClient(main.app).get("/project/note").status_code == 401
    project_sync.close_project(OWNER)
    assert client.get("/project/note").status_code == 404
    assert _asked() == []
