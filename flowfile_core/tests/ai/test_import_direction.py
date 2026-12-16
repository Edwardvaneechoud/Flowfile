"""The assistant imports ``ai/``; no module under ``ai/`` imports the assistant."""

import ast
from pathlib import Path

import flowfile_core

PACKAGE_ROOT = Path(flowfile_core.__file__).resolve().parent
AI_DIR = PACKAGE_ROOT / "ai"


def _imported_modules(path: Path) -> list[str]:
    package = ".".join(path.relative_to(PACKAGE_ROOT.parent).with_suffix("").parts[:-1])
    found = []
    for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
        if isinstance(node, ast.Import):
            found.extend(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom):
            if node.level:
                base = ".".join(package.split(".")[: len(package.split(".")) - node.level + 1])
                module = f"{base}.{node.module}" if node.module else base
            else:
                module = node.module or ""
            found.append(module)
            found.extend(f"{module}.{alias.name}" for alias in node.names)
    return found


def test_no_module_under_ai_imports_the_assistant():
    offenders = [
        f"{path.relative_to(PACKAGE_ROOT)}: {module}"
        for path in sorted(AI_DIR.rglob("*.py"))
        for module in _imported_modules(path)
        if module == "flowfile_core.assistant" or module.startswith("flowfile_core.assistant.")
    ]
    assert offenders == []
