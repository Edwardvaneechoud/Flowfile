"""What a source holds, as the quick path's prompt says it, and what the app says of a proposed change."""

from __future__ import annotations

from pathlib import Path

import polars as pl
import pytest

from flowfile_core.ai import diff, diff_checks
from flowfile_core.ai.agents import one_call
from flowfile_core.ai.context import source_facts
from flowfile_core.fileExplorer import workspace
from flowfile_core.flowfile.flow_graph import FlowGraph, add_connection
from flowfile_core.schemas import input_schema, schemas, transform_schema

_FLOW_ID = 9822


@pytest.fixture
def flow() -> FlowGraph:
    source_facts.clear_cache()
    settings = schemas.FlowSettings(
        flow_id=_FLOW_ID, execution_mode="Performance", execution_location="local", path="/tmp/test_source_facts"
    )
    return FlowGraph(flow_settings=settings, name="facts")


@pytest.fixture
def files(tmp_path: Path) -> dict[str, str]:
    orders = pl.DataFrame(
        {
            "customer_id": [1, 1, 2, 3],
            "discount_pct": [0, 5, 25, 10],
            "when": ["2026-01-02", "03/01/2026", None, "2026-01-05"],
            "rep": ["  Ann", "Bob", "Ann", "Bob"],
        }
    )
    customers = pl.DataFrame({"id": [1, 2, 2], "mail": ["a@b.com", None, "c@d.org"]})
    paths = {"orders": str(tmp_path / "orders.csv"), "customers": str(tmp_path / "customers.csv")}
    orders.write_csv(paths["orders"], separator=";")
    customers.write_csv(paths["customers"])
    return paths


def _facts(flow: FlowGraph, path: str) -> source_facts.SourceFacts:
    return source_facts.facts_of({"f": source_facts.file_settings(path, 1)}, flow, 1, wait=30)["f"]


def test_the_facts_show_ranges_text_dates_spaces_and_repeats(flow, files):
    facts = _facts(flow, files["orders"])
    text = "\n".join(source_facts.facts_lines("orders", facts, values=True))
    assert facts.separator == ";" and facts.rows == 4
    assert "discount_pct (Int64): 0 to 25; only 0, 5, 25, 10; no value repeats" in text
    assert 'when (String): only "2026-01-02", "03/01/2026", "2026-01-05"' in text and "1 missing" in text
    assert '"  Ann"' in text
    assert facts.repeats(["customer_id"]) == 1 and facts.repeats(["discount_pct"]) == 0


def test_without_values_only_names_and_types_are_written(flow, files):
    lines = source_facts.facts_lines("orders", _facts(flow, files["orders"]), values=False)
    assert lines[1:3] == ["  - customer_id (Int64)", "  - discount_pct (Int64)"]
    assert not any(value in "\n".join(lines) for value in ("25", "Ann", "4 rows", "missing"))


def test_an_address_is_masked_as_every_sample_is(flow, files):
    text = "\n".join(source_facts.facts_lines("c", _facts(flow, files["customers"]), values=True))
    assert "a@b.com" not in text and "<<email>>" in text


def test_a_changed_file_is_read_again(flow, files):
    assert _facts(flow, files["customers"]).rows == 3
    pl.DataFrame({"id": [1, 2, 3, 4], "mail": ["x"] * 4}).write_csv(files["customers"])
    assert _facts(flow, files["customers"]).rows == 4


def test_a_file_that_is_not_there_or_of_another_kind_gives_no_facts(flow, tmp_path):
    assert source_facts.file_settings(str(tmp_path / "gone.csv"), 1) is None
    gone = input_schema.ReceivedTable.create_from_path(str(tmp_path / "gone.csv"), "csv")
    assert source_facts.facts_of({"f": gone}, flow, 1) == {}
    assert source_facts.file_settings("/x/book.xlsx", 1) is None


def test_a_file_the_person_may_not_read_is_never_opened(files, monkeypatch):
    def refuse(*_a, **_kw):
        raise workspace.NotYours("not yours")

    monkeypatch.setattr(workspace, "require_data_paths", refuse)
    monkeypatch.setattr(source_facts, "separator_of", lambda _path: pytest.fail("the file was opened"))
    assert source_facts.file_settings(files["orders"], 1) is None


@pytest.mark.parametrize(
    ("message", "paths"),
    [
        ("read /data/my orders.csv and /data/b.parquet", ["/data/my orders.csv", "/data/b.parquet"]),
        ("Files in context: /data/a.csv, /data/b.csv", ["/data/a.csv", "/data/b.csv"]),
        ("see https://x.nl/a.csv", []),
        ("read orders.csv", []),
        (r"use C:\data\a.csv", [r"C:\data\a.csv"]),
    ],
)
def test_the_files_a_message_names(message, paths):
    assert one_call.named_files(message) == paths


def _read(flow: FlowGraph, node_id: int, path: str) -> None:
    flow.add_read(
        input_schema.NodeRead(flow_id=_FLOW_ID, node_id=node_id, received_file=source_facts.file_settings(path, 1))
    )


def _joined(flow: FlowGraph, files, left: int, right: int, left_key: str = "customer_id") -> diff.GraphDiff:
    join = input_schema.NodeJoin(
        flow_id=_FLOW_ID,
        node_id=9,
        depending_on_ids=[left, right],
        join_input=transform_schema.JoinInput(
            join_mapping=[transform_schema.JoinMap(left_key, "id")], left_select=[], right_select=[], how="left"
        ),
    )
    return diff.GraphDiff(
        session_id="s",
        flow_id=_FLOW_ID,
        user_id=1,
        additions=[
            diff.StagedAddition(
                node_type="join",
                settings=join.model_dump(mode="json"),
                insertion_context=diff.StagedInsertionContext(upstream_node_ids=[left], right_input_node_id=right),
            )
        ],
    )


def test_a_join_on_a_key_that_repeats_on_both_sides_warns_and_names_the_look_up(flow, files):
    _read(flow, 1, files["orders"])
    _read(flow, 2, files["customers"])
    proposed = _joined(flow, files, 1, 2)
    diff_checks.add_warnings(proposed, flow, 1)
    [warning] = proposed.warnings
    assert warning.kind == "join_repeats" and warning.node_id == 9
    assert "customers.csv" in warning.message or "orders.csv" in warning.message


def test_a_join_whose_look_up_is_made_unique_first_does_not_warn(flow, files):
    _read(flow, 1, files["orders"])
    _read(flow, 2, files["customers"])
    flow.add_unique(
        input_schema.NodeUnique(
            flow_id=_FLOW_ID, node_id=3, unique_input=transform_schema.UniqueInput(columns=["id"], strategy="first")
        )
    )
    add_connection(flow, input_schema.NodeConnection.create_from_simple_input(2, 3))
    proposed = _joined(flow, files, 1, 3)
    diff_checks.add_warnings(proposed, flow, 1)
    assert proposed.warnings == []


def test_a_new_read_of_a_file_that_is_not_there_warns(flow, tmp_path):
    read = input_schema.NodeRead(
        flow_id=_FLOW_ID,
        node_id=4,
        received_file=input_schema.ReceivedTable.create_from_path(str(tmp_path / "gone.csv"), "csv"),
    )
    proposed = diff.GraphDiff(
        session_id="s",
        flow_id=_FLOW_ID,
        user_id=1,
        additions=[
            diff.StagedAddition(
                node_type="read",
                settings=read.model_dump(mode="json"),
                insertion_context=diff.StagedInsertionContext(),
            )
        ],
    )
    diff_checks.add_warnings(proposed, flow, 1)
    assert [(w.kind, w.node_id) for w in proposed.warnings] == [("missing_file", 4)]
    assert diff_checks.summary(proposed, flow) == "Adds 1 step: Read data (gone.csv)."


@pytest.mark.parametrize(
    ("left", "right", "warned"),
    [
        ({"id": [1, 1, 2, 3]}, {"id": [1, 2, 2, 3]}, True),  # both repeat
        ({"id": [1, 2, 3, 4]}, {"id": [1, 2, 2, 3, 4]}, True),  # a look-up list with one key double
        ({"id": [1, 2, 3, 4]}, {"id": [1, 1, 1, 2, 2, 2]}, False),  # a customer's orders
        ({"id": [1, 1, 2, 3]}, {"id": [1, 2, 3]}, False),
    ],
)
def test_which_joins_warn(flow, tmp_path, left, right, warned):
    for node_id, (name, columns) in enumerate({"left": left, "right": right}.items(), 1):
        pl.DataFrame(columns).write_csv(tmp_path / f"{name}.csv")
        _read(flow, node_id, str(tmp_path / f"{name}.csv"))
    proposed = _joined(flow, {}, 1, 2, left_key="id")
    diff_checks.add_warnings(proposed, flow, 1)
    assert [w.kind for w in proposed.warnings] == (["join_repeats"] if warned else [])


def test_a_small_key_that_repeats_is_said_to_repeat(flow, tmp_path):
    pl.DataFrame({"sku": ["P1", "P1", "P2", "P3"]}).write_csv(tmp_path / "p.csv")
    text = source_facts.facts_lines("p", _facts(flow, str(tmp_path / "p.csv")), values=True)[1]
    assert text == '  - sku (String): only "P1", "P2", "P3"; 3 different values in 4 rows'
    assert text in one_call._PROMPT_PATH.read_text(encoding="utf-8")


def test_whether_a_file_outside_a_persons_places_exists_is_not_told(flow, tmp_path, monkeypatch):
    def refuse(*_a, **_kw):
        raise workspace.NotYours("not yours")

    monkeypatch.setattr(workspace, "require_data_paths", refuse)
    received = input_schema.ReceivedTable.create_from_path(str(tmp_path / "gone.csv"), "csv")
    step = diff_checks._Step(1, "read", input_schema.NodeRead(flow_id=_FLOW_ID, node_id=1, received_file=received))
    assert diff_checks._missing_file(step, 1) is None
