"""What a source holds, as the quick path's prompt says it, and what the app says of a proposed change."""

from __future__ import annotations

import concurrent.futures
from pathlib import Path
from typing import Any

import polars as pl
import pytest

from flowfile_core.ai import diff, diff_checks, sessions
from flowfile_core.ai.agents import one_call
from flowfile_core.ai.context import source_facts
from flowfile_core.fileExplorer import workspace
from flowfile_core.flowfile.execution import errors
from flowfile_core.flowfile.flow_data_engine import bounded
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
    stations = ["ST-A", "ST-A", "ST-B", "ST-C", "ST-D"]
    districts = ["Harbour", None, "Riverside", "Hill", "Hill"]
    pl.DataFrame({"station": stations, "district": districts}).write_csv(tmp_path / "s.csv")
    key, looked_up = source_facts.facts_lines("s", _facts(flow, str(tmp_path / "s.csv")), values=True)[1:]
    assert key == '  - station (String): only "ST-A", "ST-B", "ST-C", "ST-D"; 4 different values in 5 rows'
    district = '  - district (String): only "Harbour", "Riverside", "Hill"; 3 different values in 4 rows; 1 missing'
    assert looked_up == district
    prompt = one_call._PROMPT_PATH.read_text(encoding="utf-8")
    assert key in prompt and looked_up in prompt


def test_whether_a_file_outside_a_persons_places_exists_is_not_told(flow, tmp_path, monkeypatch):
    def refuse(*_a, **_kw):
        raise workspace.NotYours("not yours")

    monkeypatch.setattr(workspace, "require_data_paths", refuse)
    received = input_schema.ReceivedTable.create_from_path(str(tmp_path / "gone.csv"), "csv")
    step = diff_checks._Step(1, "read", input_schema.NodeRead(flow_id=_FLOW_ID, node_id=1, received_file=received))
    assert diff_checks._missing_file(step, 1) is None


def test_a_range_never_shows_what_the_values_beside_it_hide(flow, tmp_path):
    """The lowest and highest card number are whole card numbers; a plain number keeps its range."""
    path = str(tmp_path / "cards.parquet")
    cards = [4111111111111111, 5500005555555559, 4012888888881881]
    pl.DataFrame({"card": cards, "amount": [3, 1, 2]}).write_parquet(path)
    facts = _facts(flow, path)
    text = "\n".join(source_facts.facts_lines("cards", facts, values=True))
    assert not [card for card in cards if str(card) in text]
    assert facts.column("card").low is None and facts.column("card").high is None
    assert "amount (Int64): 1 to 3" in text


def _with_lead_time(path: Path, column: pl.Series) -> str:
    keys = pl.DataFrame({"id": [1, 2, 2, 3], "note": ["a", "b", "b", None]})
    keys.with_columns(column.alias("odd")).write_parquet(path)
    return str(path)


def test_a_duration_column_hides_no_fact_of_its_source_and_the_join_still_warns(flow, files, tmp_path):
    hours = pl.Series([1, 2, 3, None], dtype=pl.Int64) * 3_600_000
    files["customers"] = _with_lead_time(tmp_path / "lead.parquet", hours.cast(pl.Duration("ms")))
    facts = _facts(flow, files["customers"])
    text = "\n".join(source_facts.facts_lines("customers", facts, values=True))
    assert facts.repeats(["id"]) == 1
    assert "odd (Duration): 1h to 3h; only 1h, 2h, 3h; no value repeats; 1 missing" in text
    _read(flow, 1, files["orders"])
    _read(flow, 2, files["customers"])
    proposed = _joined(flow, files, 1, 2)
    diff_checks.add_warnings(proposed, flow, 1)
    assert [warning.kind for warning in proposed.warnings] == ["join_repeats"]


def test_an_extension_column_hides_no_fact_of_its_source(flow, tmp_path):
    points = pl.Series([b"a", b"b", b"c", None]).cast(pl.Extension("test.point", pl.Binary, ""))
    facts = _facts(flow, _with_lead_time(tmp_path / "points.parquet", points))
    assert facts.repeats(["id"]) == 1 and facts.column("note").missing == 1
    assert facts.column("odd").missing == 1 and facts.column("odd").values == ()


def test_only_counts_are_read_when_a_value_cannot_be_worked_out(flow, files, monkeypatch):
    monkeypatch.setattr(source_facts, "_text", lambda value, dtype: value.str.to_date("%Y", strict=True))
    facts = _facts(flow, files["customers"])
    assert facts.rows == 3 and facts.repeats(["id"]) == 1
    assert facts.column("id").values == () and facts.column("id").low is None


@pytest.mark.parametrize(
    ("error", "asks"),
    [
        (errors.TaskFailed("InvalidOperationError: casting from Duration to String not supported"), 2),
        (pl.exceptions.ComputeError("cannot cast extension types to String"), 2),
        (errors.TaskFailed("No data from the worker at http://w for 301s (submit x); worker presumed unresponsive."), 1),
        (errors.TaskFailed("The worker backend gave no answer to GET /v1/results/x within the 600s poll deadline"), 1),
        (errors.TaskFailed("The worker process ended without a result"), 1),
        (errors.PlanRejected("the task was killed at its time limit"), 1),
        (errors.ComputeUnavailable("Could not reach the worker"), 1),
        (TimeoutError("timed out"), 1),
    ],
)
def test_only_a_measure_that_could_not_be_worked_out_is_asked_a_second_time(monkeypatch, error, asks):
    """A worker that took the job and says nothing holds a thread of the shared pool for as long as it is asked."""
    asked: list[Any] = []

    def single_row(_backend: Any, plan: Any, _empty: str) -> dict[str, Any]:
        asked.append(plan)
        if len(asked) == 1:
            raise error
        return {"rows": 1}

    monkeypatch.setattr(bounded, "single_row", single_row)
    plan = pl.LazyFrame({"id": [1]})
    if asks == 2:
        assert source_facts._measured(plan, plan.collect_schema(), None) == {"rows": 1}
    else:
        with pytest.raises(type(error)):
            source_facts._measured(plan, plan.collect_schema(), None)
    assert len(asked) == asks


# A source with more columns than are shown


def _wide(path: Path, columns: int = 150) -> str:
    pl.DataFrame({f"col_{i}": [i, i + 1, i + 1] for i in range(1, columns + 1)}).write_parquet(path)
    return str(path)


def _shown(flow: FlowGraph, path: str, request: str | None = "") -> list[str]:
    source = {"f": source_facts.file_settings(path, 1)}
    facts = source_facts.facts_of(source, flow, 1, wait=30, request=request)["f"]
    return source_facts.facts_lines("wide", facts, values=True)[1:]


def _names(lines: list[str]) -> list[str]:
    return [line.split()[1] for line in lines]


def _add_step(flow: FlowGraph, kind: str, node_id: int, below: int, **settings: Any) -> None:
    model = {"filter": input_schema.NodeFilter, "select": input_schema.NodeSelect}[kind]
    getattr(flow, f"add_{kind}")(model(flow_id=_FLOW_ID, node_id=node_id, depending_on_id=below, **settings))
    add_connection(flow, input_schema.NodeConnection.create_from_simple_input(below, node_id))


def test_a_column_the_message_names_is_read_first_and_the_rest_by_position(flow, tmp_path):
    path = _wide(tmp_path / "wide.parquet")

    *lines, last = _shown(flow, path, "What is the total of COL_120, not of col_1200?")

    assert _names(lines) == ["col_120", *(f"col_{i}" for i in range(1, 40))]
    assert lines[0].startswith("  - col_120 (Int64): 120 to 121; only 120, 121; 2 different values in 3 rows")
    assert len(lines) == source_facts.MAX_COLUMNS and last == "  - 110 more columns are not shown"


def test_a_message_that_names_no_column_gets_the_first_ones_and_a_narrow_source_stays_as_it_is(flow, tmp_path):
    *lines, last = _shown(flow, _wide(tmp_path / "wide.parquet"), "col is a word, col_12x and xcol_120 are not columns")
    assert _names(lines) == [f"col_{i}" for i in range(1, 41)] and last.endswith("110 more columns are not shown")

    assert _names(_shown(flow, _wide(tmp_path / "forty.parquet", 40), "col_30")) == [f"col_{i}" for i in range(1, 41)]
    assert _shown(flow, _wide(tmp_path / "one_more.parquet", 41))[-1] == "  - 1 more column is not shown"


def test_a_column_a_step_reads_comes_after_the_named_ones_also_beside_a_select_of_every_column(flow, tmp_path):
    path = _wide(tmp_path / "wide.parquet")
    _read(flow, 1, path)
    every = [transform_schema.SelectInput(f"col_{i}", keep=i != 1) for i in range(1, 151)]
    _add_step(flow, "select", 2, 1, select_input=every)
    formula = transform_schema.FilterInput(mode="advanced", advanced_filter="[col_130] > 100")
    _add_step(flow, "filter", 3, 2, filter_input=formula)

    assert _names(_shown(flow, path, "and col_120?")[:4]) == ["col_120", "col_130", "col_2", "col_3"]
    assert "col_1" not in _names(_shown(flow, path, "and col_120?"))


def test_a_column_name_with_a_space_is_found_as_it_is_written(flow, tmp_path):
    path = tmp_path / "spaces.parquet"
    pl.DataFrame({**{f"c{i}": [i] for i in range(60)}, "net amount (EUR)": [1]}).write_parquet(path)

    assert _shown(flow, str(path), "sum the Net Amount (EUR) please")[0].startswith("  - net amount (EUR) (Int64)")


def test_another_named_column_is_read_again_and_a_check_takes_the_facts_there_are(flow, tmp_path, monkeypatch):
    path = _wide(tmp_path / "wide.parquet")
    read: list[Any] = []
    measure = source_facts._measure
    monkeypatch.setattr(source_facts, "_measure", lambda *a, **kw: read.append(a) or measure(*a, **kw))

    first = _names(_shown(flow, path, "col_120"))
    assert _names(_shown(flow, path, "col_120")) == _names(_shown(flow, path, None)) == first and len(read) == 1
    assert _names(_shown(flow, path, "nothing"))[-2] == "col_120" and len(read) == 1
    assert _names(_shown(flow, path, "col_90"))[0] == "col_90" and len(read) == 2


def test_the_facts_there_are_go_when_a_new_read_takes_too_long(flow, tmp_path, monkeypatch):
    path = _wide(tmp_path / "wide.parquet")
    _shown(flow, path, "col_120")
    never: Any = concurrent.futures.Future()
    monkeypatch.setattr(source_facts, "_facts_soon", lambda *_a: never)

    found = source_facts.facts_of({"f": source_facts.file_settings(path, 1)}, flow, 1, wait=0, request="col_90")

    assert found["f"].column("col_120") is not None and found["f"].column("col_90") is None


def test_without_values_a_wide_source_gives_names_types_and_what_is_left_out(flow, tmp_path):
    path = _wide(tmp_path / "wide.parquet")
    facts = source_facts.facts_of({"f": source_facts.file_settings(path, 1)}, flow, 1, wait=30, request="col_120")["f"]

    lines = source_facts.facts_lines("wide", facts, values=False)

    assert lines[1] == "  - col_120 (Int64)" and lines[-1] == "  - 110 more columns are not shown" and len(lines) == 42


def test_naming_a_column_kept_back_brings_no_facts_of_its_source(flow, tmp_path, monkeypatch):
    """The data rule decides before a source is read: naming the column changes nothing of that."""
    _read(flow, 1, _wide(tmp_path / "wide.parquet"))
    monkeypatch.setattr(source_facts, "facts_of", lambda *_a, **_kw: pytest.fail("the source was read"))
    session = sessions.AgentSession(
        flow_id=_FLOW_ID,
        user_id=1,
        user_prompt="what is the total of col_120?",
        send_values=True,
        provider_name="openai",
        kept_columns=["col_120"],
        snapshot=sessions.capture_graph_snapshot(flow),
    )

    with pytest.raises(one_call.FallBack, match="kept back"):
        one_call.prepare(flow, session)
