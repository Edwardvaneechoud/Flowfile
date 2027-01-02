"""What the generated PyInstaller specs leave out of the desktop bundle, and what they must keep."""

import ast
from pathlib import Path

import pytest
from build_backends.main import LLM_PACKAGES, create_spec_file


def _spec(tmp_path, monkeypatch, **options) -> ast.Module:
    monkeypatch.chdir(tmp_path)
    return ast.parse(Path(create_spec_file(".", "run.py", "probe", [], **options)).read_text(encoding="utf-8"))


def _excluded(spec: ast.Module) -> set[str]:
    [analysis] = [n for n in ast.walk(spec) if isinstance(n, ast.Call) and getattr(n.func, "id", "") == "Analysis"]
    [excludes] = [k.value for k in analysis.keywords if k.arg == "excludes"]
    return {n.value for n in ast.walk(excludes) if isinstance(n, ast.Constant)}


@pytest.mark.parametrize("with_llm", [True, False])
def test_only_the_64_bit_polars_runtime_ships(tmp_path, monkeypatch, with_llm):
    excluded = _excluded(_spec(tmp_path, monkeypatch, with_llm=with_llm))
    assert "_polars_runtime_32" in excluded
    assert "_polars_runtime_64" not in excluded


def test_core_keeps_all_of_litellms_modules(tmp_path, monkeypatch):
    """A failed model call imports a helper from ``litellm.proxy``; without it every provider error is an ImportError."""
    excluded = _excluded(_spec(tmp_path, monkeypatch))
    assert not {name for name in excluded if name.split(".")[0] in LLM_PACKAGES}


def test_a_service_without_ai_leaves_the_llm_packages_out(tmp_path, monkeypatch):
    assert set(LLM_PACKAGES) <= _excluded(_spec(tmp_path, monkeypatch, with_llm=False))


def test_the_worker_source_uses_no_llm_package():
    """The worker's build leaves them out, so an import there would fail only in the desktop app."""
    worker = Path(__file__).resolve().parents[2] / "flowfile_worker" / "flowfile_worker"
    for path in worker.rglob("*.py"):
        for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
            names = [a.name for a in node.names] if isinstance(node, ast.Import) else []
            if isinstance(node, ast.ImportFrom) and not node.level:
                names = [node.module or ""]
            assert not {n.split(".")[0] for n in names} & set(LLM_PACKAGES), path
