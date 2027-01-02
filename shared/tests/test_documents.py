"""``shared.documents``: a small file that stands for too much is refused, and any other file reads as PyYAML reads it.

The texts that end or fill a process are read in a child held to a time and a memory limit, never here.
"""

import json
import sys
from pathlib import Path

import pytest
import yaml

from shared import documents
from shared.documents import DEEPEST, FREE, DocumentLoader, UnreadableDocument, load_json, load_yaml
from test_utils.bounded_child import run_bounded

ROOT = Path(__file__).resolve().parents[2]

_READ = """
import sys
from shared.documents import UnreadableDocument, load_json, load_yaml
DEEP, REPEATED = "[" * 100_000, "\\n".join(
    ["a0: &a0 [v, v]", *(f"a{n}: &a{n} [*a{n - 1}, *a{n - 1}]" for n in range(1, 60))]
)
TEXTS = {
    "brackets": DEEP,
    "closed brackets": DEEP + "]" * 100_000,
    "dashes": "- " * 100_000 + "x",
    "maps": "{a: " * 100_000,
    "lists of lists": REPEATED,
    "merged keys": "\\n".join(["a0: &a0 {k: v}",
        *(f"a{n}: &a{n} {{<<: [*a{n - 1}, *a{n - 1}], k{n}: v}}" for n in range(1, 60))]),
    "one long text": f"a: &a {'x' * 9_000}\\nb: [{', '.join(['*a'] * 900)}]",
    "one wide part": f"a: &a {{{', '.join(f'k{n}: 0' for n in range(50_000))}}}\\nb: [{', '.join(['*a'] * 50_000)}]",
    "holds itself": "a: &a [*a]",
    "merges itself": "a: &a {<<: *a}",
}
name = sys.argv[1]
try:
    if name.startswith("json"):
        load_json('{"nodes": ' + DEEP + "]" * 100_000 + "}", "The flow file a.json")
    else:
        load_yaml(TEXTS[name], "The flow file a.yaml")
except UnreadableDocument as e:
    print(e)
"""

FLATTER = "it nests values more than 200 levels deep. Write it flatter, or take an earlier version of it."
WRITTEN_OUT = (
    "it repeats parts of itself (&name and *name) until it stands for far more than it holds. "
    "Write those parts out, or take an earlier version of it."
)


@pytest.mark.parametrize(
    ("name", "said"),
    [
        *((name, FLATTER) for name in ("brackets", "closed brackets", "dashes", "maps", "json")),
        *(
            (name, WRITTEN_OUT)
            for name in (
                "lists of lists",
                "merged keys",
                "one long text",
                "one wide part",
                "holds itself",
                "merges itself",
            )
        ),
    ],
)
def test_a_text_that_stands_for_too_much_is_one_sentence(name, said):
    ended = run_bounded(["-c", _READ, name], megabytes=300, seconds=30, env={"PYTHONPATH": str(ROOT)})
    assert (ended.how, ended.err) == ("ok", "")
    file = "a.json" if name == "json" else "a.yaml"
    assert ended.out == f"The flow file {file} cannot be read: {said}\n"


def nested(levels: int) -> str:
    return "[" * levels + "]" * levels


@pytest.mark.parametrize("load", [load_yaml, load_json])
def test_the_deepest_text_that_is_read(load):
    assert load(nested(DEEPEST))
    with pytest.raises(UnreadableDocument):
        load(nested(DEEPEST + 1))


def test_depth_counts_through_the_parts_a_text_names():
    """A flat text whose every line holds the one before: 1,300 of them opened as a project and failed at its save."""

    def chain(links: int) -> str:
        return "\n".join(["a0: &a0 []", *(f"a{n}: &a{n} [*a{n - 1}]" for n in range(1, links))])

    assert load_yaml(chain(DEEPEST - 1))
    with pytest.raises(UnreadableDocument, match="levels deep"):
        load_yaml(chain(DEEPEST))


def test_a_path_resolver_of_another_library_still_works(monkeypatch):
    class Loader(DocumentLoader):
        yaml_path_resolvers = {}

    Loader.add_path_resolver("!seen", ["a"], dict)
    Loader.add_constructor("!seen", lambda loader, node: "seen")
    assert yaml.load("a: {b: 1}\nc: [2]", Loader=Loader) == {"a": "seen", "c": [2]}


def test_depth_is_counted_from_the_top_and_not_over_the_whole_file():
    data = [{"a": {"b": [1, {"c": None}]}} for _ in range(DEEPEST * 3)]
    assert load_yaml(yaml.safe_dump(data)) == load_json(json.dumps(data)) == data


def test_a_refusal_is_both_errors_a_malformed_file_gives():
    with pytest.raises(yaml.YAMLError):
        load_yaml(nested(DEEPEST + 1))
    with pytest.raises(ValueError) as refused:
        load_yaml(nested(DEEPEST + 1))
    assert str(refused.value) == refused.value.problem == FLATTER


def test_a_part_named_again_is_read_while_it_stands_for_little():
    columns = [{"name": f"column {n}", "data_type": "String"} for n in range(300)]
    data = {f"table {n}": columns for n in range(60)}
    text = yaml.safe_dump(data)
    assert "*id001" in text and len(json.dumps(data)) > 10 * len(text)
    assert load_yaml(text) == data
    assert load_yaml("a: &a {x: 1}\nb: {<<: *a, y: 2}") == {"a": {"x": 1}, "b": {"x": 1, "y": 2}}


@pytest.mark.parametrize(
    "text",
    [
        "a: &a [*a]",
        "a: &a [1,\t*a]",
        "a: &a {k: *a}",
        'a: &a {"k":*a}',
        "a: &a {<<: *a}",
        "a: &a\n  - *a",
        "a: &a\n  -   *a",
        "a: &a\n  ? *a\n  : 1",
        "a: &a\n  *a : 1",
        "a: &a\n  k:\n    *a",
        "a: &a\r  k:\r    *a",
        "--- !!seq &a\n- *a",
    ],
)
def test_a_part_that_holds_itself_is_found_wherever_yaml_lets_it_be_named(text):
    with pytest.raises(UnreadableDocument):
        load_yaml(text)


def test_a_long_text_that_repeats_nothing_is_never_too_much():
    data = {"code": "a & b *c &d *e " * (FREE // 5), "rows": [[1, "&x", "*x"]]}
    assert load_yaml(yaml.safe_dump(data)) == data


@pytest.mark.parametrize("text", ["a: [1", "a: b: c", "\tx", "*nothing", "a: \x00", "a: \ud800"])
def test_a_malformed_text_is_the_error_it_was(text):
    with pytest.raises(yaml.YAMLError) as said:
        load_yaml(text)
    assert not isinstance(said.value, UnreadableDocument)


def test_malformed_json_is_the_error_it_was():
    with pytest.raises(json.JSONDecodeError):
        load_json('{"a": ')


@pytest.mark.parametrize(
    "text", ["", "~", "a: 1", "d: 2026-12-23\n'5': yes\n? k\n: v", "x: |\n  é\n  \U0001f600\n", b"a: [1]"]
)
def test_any_other_text_reads_as_pyyaml_reads_it(text):
    assert load_yaml(text) == yaml.safe_load(text)
    assert yaml.load(text, Loader=DocumentLoader) == yaml.safe_load(text)


def test_every_yaml_file_of_this_repository_reads_as_pyyaml_reads_it():
    folders = ("flowfile_core/flowfile_core", "data/templates", "docs")
    files = [p for folder in folders for p in (ROOT / folder).rglob("*.y*ml")]
    assert files
    for path in files:
        text = path.read_text(encoding="utf-8")
        assert load_yaml(text, path.name) == yaml.safe_load(text), path


def test_it_works_on_pyyaml_without_its_c_loader(monkeypatch):
    monkeypatch.delattr(yaml, "CSafeLoader", raising=False)
    monkeypatch.delitem(sys.modules, "shared.documents")
    monkeypatch.setattr(sys.modules["shared"], "documents", documents)  # so that it is put back after the import
    import importlib

    plain = importlib.import_module("shared.documents")
    assert issubclass(plain.DocumentLoader, yaml.SafeLoader)
    assert plain.load_yaml("a: &a [1]\nb: *a") == {"a": [1], "b": [1]}
    for text in (nested(DEEPEST + 1), "a: &a [*a]"):
        with pytest.raises(plain.UnreadableDocument):
            plain.load_yaml(text)


@pytest.mark.parametrize("command", ["show", "check", "diff", "resolve", "merge-file"])
@pytest.mark.parametrize(("name", "said"), [("deep", FLATTER), ("repeated", WRITTEN_OUT)])
def test_the_merge_command_names_the_file_and_leaves_it(tmp_path, command, name, said):
    lines = ["a0: &a0 [v, v]", *(f"a{n}: &a{n} [*a{n - 1}, *a{n - 1}]" for n in range(1, 40))]
    text = (
        "[" * 100_000 if name == "deep" else "\n".join([*lines, "nodes: [{id: 1, type: sample, setting_input: *a39}]"])
    )
    bad, good = tmp_path / "bad.flow.yaml", tmp_path / "good.flow.yaml"
    bad.write_text(text, encoding="utf-8")
    good.write_text("nodes: []\n", encoding="utf-8")
    args = {
        "diff": [str(good), str(bad)],
        "resolve": [str(bad), "--take", "ours"],
        "merge-file": [str(good), str(good), str(bad)],
    }.get(command, [str(bad)])
    ended = run_bounded(
        ["-m", "shared.flow_merge.cli", command, *args], megabytes=300, seconds=30, env={"PYTHONPATH": str(ROOT)}
    )
    assert (ended.how, ended.err) == ("exit 2", f"flowfile-merge: cannot read {bad}: {said}\n")
    assert (bad.read_text(encoding="utf-8"), good.read_text(encoding="utf-8")) == (text, "nodes: []\n")
