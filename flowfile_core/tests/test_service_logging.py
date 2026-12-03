"""Core configures root logging at import only in its own process (migration log lines belong in the service log);
a program importing it as a library keeps its logging."""

import sys

import flowfile_core


def test_core_recognises_its_own_entry_points(monkeypatch):
    monkeypatch.setattr(sys, "orig_argv", ["/venv/bin/python", "-m", "flowfile_core.main"])
    assert flowfile_core._runs_as_service()
    monkeypatch.setattr(sys, "orig_argv", ["/venv/bin/python", "/venv/bin/flowfile_core"])
    assert flowfile_core._runs_as_service()
    monkeypatch.setattr(sys, "orig_argv", ["C:/venv/Scripts/flowfile_core.exe"])  # the console-script launcher
    assert flowfile_core._runs_as_service()
    monkeypatch.setattr(sys, "orig_argv", ["/venv/bin/python", "-c", "import flowfile"])
    assert not flowfile_core._runs_as_service()
    monkeypatch.setattr(sys, "orig_argv", ["/venv/bin/python", "-m", "pytest", "flowfile_core/tests"])
    assert not flowfile_core._runs_as_service()
    monkeypatch.setattr(sys, "frozen", True, raising=False)
    assert flowfile_core._runs_as_service()


def test_only_the_serving_core_applies_a_staged_restore(monkeypatch):
    serving = [
        ["/venv/bin/python", "-m", "flowfile_core.main"],
        ["/venv/bin/python", "/venv/bin/flowfile", "run", "ui"],
        ["/venv/bin/python", "-m", "flowfile", "run", "ui", "--no-browser"],
        ["/venv/bin/python", "/venv/bin/flowfile", "run", "core"],
    ]
    not_serving = [
        ["/venv/bin/python", "-m", "flowfile", "run", "flow", "a.yaml", "--run-id", "3"],
        ["/venv/bin/python", "-m", "flowfile_core.main", "--run-flow", "a.yaml", "--run-id", "3"],
        ["/venv/bin/python", "-c", "import flowfile"],
        ["/venv/bin/python", "/venv/bin/flowfile", "project", "open"],
    ]
    monkeypatch.setattr(sys, "argv", ["x"])
    for argv in serving:
        monkeypatch.setattr(sys, "orig_argv", argv)
        assert flowfile_core._serves_core(), argv
    for argv in not_serving:
        monkeypatch.setattr(sys, "orig_argv", argv)
        assert not flowfile_core._serves_core(), argv
    monkeypatch.setattr(sys, "frozen", True, raising=False)
    monkeypatch.setattr(sys, "orig_argv", ["/app/flowfile_core"])
    assert flowfile_core._serves_core()
    monkeypatch.setattr(sys, "argv", ["/app/flowfile_core", "--run-flow", "a.yaml"])
    assert not flowfile_core._serves_core()
    monkeypatch.setattr(sys, "argv", ["/app/flowfile_core"])
    monkeypatch.setattr(sys, "orig_argv", ["/app/flowfile_core", "--multiprocessing-fork", "parent_pid=1"])
    assert not flowfile_core._serves_core()
