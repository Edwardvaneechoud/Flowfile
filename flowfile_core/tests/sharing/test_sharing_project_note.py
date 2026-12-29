"""On a multi-user server ``GET /project/note`` is behind the project router's own gates."""

from pathlib import Path

import pytest

from flowfile_core.configs import settings
from flowfile_core.project import git_ops, project_sync
from shared.tests import toy_server_extension as toy


def test_only_an_administrator_of_a_server_with_projects_asks_and_only_of_their_own(users, client_for, monkeypatch):
    if not git_ops.git_available():
        pytest.skip("git not available")
    monkeypatch.setattr(settings, "FLOWFILE_MODE", "docker")
    monkeypatch.setattr(toy, "calls", [])
    monkeypatch.setattr(toy, "answers", {"project_note": {"note": "No review is open."}})
    toy.use(monkeypatch, toy)
    admin, alice = client_for("admin"), client_for("alice")
    settings.FLOWFILE_ENABLE_PROJECTS.set(True)
    try:
        folder = Path(admin.get("/project/root").json()["root"]) / "finance"
        assert admin.post("/project/init", json={"folder_path": str(folder)}).status_code == 201

        assert admin.get("/project/note").json() == {"note": "No review is open.", "link": None}
        assert alice.get("/project/note").status_code == 404
        settings.FLOWFILE_ENABLE_PROJECTS.set(False)
        assert admin.get("/project/note").status_code == 404
    finally:
        settings.FLOWFILE_ENABLE_PROJECTS.set(False)
        project_sync.close_project(users["admin"].id)
    asked = [call for call in toy.calls if call[0] == "project_note"]
    assert [(user_id, told["name"]) for _, user_id, told in asked] == [(users["admin"].id, "finance")]
