"""Every committed `.yxmd` fixture must be hand-written, never a workflow saved by Alteryx Designer.

Designer's samples are proprietary and this repo is MIT (see fixtures/README.md). A real Designer save
carries markers no hand-written fixture needs; any of them in a committed fixture fails this test.
"""

import hashlib
from pathlib import Path

import pytest

FIXTURES = Path(__file__).parent / "fixtures"

# The only `.yxdb` files allowed in the repo, by SHA-256: built by `make_fixtures.py` beside them.
_YXDB_DIR = "flowfile_core/tests/support_files/data/yxdb"
SYNTHETIC_YXDB = {
    f"{_YXDB_DIR}/synthetic_classic.yxdb": "4d51a7c710856851af4a915cb262d85f2fbbd786694ec108eeadc36472f1fdb7",
    f"{_YXDB_DIR}/synthetic_amp.yxdb": "030fad0abfb99f4b539a7b0321acda6f11561537d06ee2dfcc60125717bf3a77",
    f"{_YXDB_DIR}/synthetic_classic_extras.yxdb": "c16123b755d0495b3397d8c43a7adfbbab7c20d1f76b07f2b0a45fd3c3d75091",
}

# Strings a Designer-saved workflow writes and a hand-written fixture never needs.
DESIGNER_MARKERS = (
    "Documents and Settings",  # an Alteryx employee's machine path in the sample tree
    "SampleData\\",  # Designer's install-relative sample data tree
    "WorkflowId value",  # Designer-generated workflow GUID
    "OriginWorkflowId",  # Designer telemetry lineage
    "Program Files\\Alteryx\\Samples",
    "One Tool Example",
)


@pytest.mark.parametrize("fixture", sorted(FIXTURES.glob("*.yxmd")), ids=lambda p: p.name)
def test_fixture_is_not_a_designer_sample(fixture: Path):
    text = fixture.read_text(encoding="utf-8", errors="replace")
    found = [marker for marker in DESIGNER_MARKERS if marker in text]
    assert not found, (
        f"{fixture.name} looks like an Alteryx Designer save (markers: {found}); replace it with a hand-written fixture"
    )


def test_no_alteryx_binary_or_package_files_committed():
    repo_root = Path(__file__).resolve().parents[4]
    stray = [
        p.relative_to(repo_root)
        for ext in ("yxmc", "yxwz", "yxdb", "yxzp", "yxi")
        for p in repo_root.rglob(f"*.{ext}")
        if "node_modules" not in p.parts and ".venv" not in p.parts
    ]
    stray = [p for p in stray if p.as_posix() not in SYNTHETIC_YXDB]
    assert not stray, f"Alteryx macro/data/package files must not be committed: {stray}"


@pytest.mark.parametrize("path, digest", sorted(SYNTHETIC_YXDB.items()))
def test_a_committed_yxdb_is_the_synthetic_file_it_claims_to_be(path: str, digest: str):
    """The allowed `.yxdb` files are built by a script; swapping in a real file changes the digest."""
    repo_root = Path(__file__).resolve().parents[4]
    assert hashlib.sha256((repo_root / path).read_bytes()).hexdigest() == digest
