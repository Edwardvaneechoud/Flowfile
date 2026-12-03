"""``flowfile samples``: load, list and remove TPC-H at the smallest scale on the worker embedded in the CLI."""

import os
import subprocess
import sys

import pytest


@pytest.fixture
def run_cli(tmp_path):
    env = {
        **os.environ,
        "FLOWFILE_STORAGE_DIR": str(tmp_path / "storage"),
        "FLOWFILE_USER_DATA_DIR": str(tmp_path / "user"),
        "FLOWFILE_DB_PATH": str(tmp_path / "catalog.db"),
        "FLOWFILE_SECURE_STORAGE_PATH": str(tmp_path / "secure"),
        "FLOWFILE_TELEMETRY": "0",
        "TESTING": "True",
    }

    def run(*args: str) -> subprocess.CompletedProcess:
        return subprocess.run(
            [sys.executable, "-m", "flowfile", "samples", *args], capture_output=True, text=True, env=env, timeout=600
        )

    return run


def test_tpch_loads_lists_and_removes_from_the_command_line(run_cli):
    loaded = run_cli("load", "tpch", "--scale", "0.001")
    assert loaded.returncode == 0, loaded.stderr
    assert "into Samples.tpch_sf0_001" in loaded.stdout

    listed = run_cli("list")
    assert listed.returncode == 0, listed.stderr
    assert "loaded: Samples.tpch_sf0_001 (8 tables" in listed.stdout

    again = run_cli("load", "tpch", "--scale", "0.001")
    assert again.returncode == 1
    assert "loaded already" in again.stderr

    removed = run_cli("remove", "tpch", "--scale", "0.001")
    assert removed.returncode == 0, removed.stderr
    assert removed.stdout.startswith("Removed 18 tables, 4 flows")
    assert "loaded:" not in run_cli("list").stdout


def test_tpch_without_a_scale_is_refused(run_cli):
    result = run_cli("load", "tpch")

    assert result.returncode == 1
    assert "--scale" in result.stderr
