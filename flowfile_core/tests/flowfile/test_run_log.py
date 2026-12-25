"""What a run writes to the flow's log: a line on each node it touched, and how it ended."""

import re

import pytest

from flowfile_core.configs.flow_log_format import FlowLogLine, read_log_line
from flowfile_core.flowfile import catalog_cdc
from flowfile_core.flowfile.flow_graph import FlowGraph, add_connection
from flowfile_core.schemas import input_schema, transform_schema
from flowfile_core.schemas.schemas import FlowParameter
from shared.kafka import consumer

from tests.flowfile.conftest import add_test_manual_input, create_test_graph


SAMPLE_DATA = [{"name": "Alice", "age": 30}, {"name": "Bob", "age": 25}]


def _log(graph: FlowGraph) -> list[FlowLogLine]:
    return [read_log_line(line.rstrip("\n")) for line in graph.flow_logger.read_from_line()]


def _of(lines: list[FlowLogLine], node_id: int | None) -> list[str]:
    return [line.message for line in lines if line.node_id == node_id and not line.continuation]


def _connect(graph: FlowGraph, from_id: int, to_id: int) -> None:
    add_connection(graph, input_schema.NodeConnection.create_from_simple_input(from_id=from_id, to_id=to_id))


def _formula(graph: FlowGraph, node_id: int, after: int, expression: str) -> None:
    graph.add_node_promise(input_schema.NodePromise(flow_id=graph.flow_id, node_id=node_id, node_type="formula"))
    _connect(graph, after, node_id)
    graph.add_formula(
        input_schema.NodeFormula(
            flow_id=graph.flow_id,
            node_id=node_id,
            depending_on_id=after,
            function=transform_schema.FunctionInput(
                field=transform_schema.FieldInput(name="out", data_type="Auto"), function=expression
            ),
        )
    )


@pytest.fixture()
def graph():
    graph = create_test_graph(flow_id=7741, execution_location="local", execution_mode="Development")
    add_test_manual_input(graph, SAMPLE_DATA, node_id=1)
    return graph


def test_a_good_run_says_what_each_node_did_and_how_the_run_ended(graph):
    _formula(graph, 2, 1, "[age] + 1")

    assert graph.run_graph().success

    lines = _log(graph)
    assert [line.event for line in lines if line.event] == ["run_started", "run_finished"]
    assert _of(lines, None)[0] == "Run started: 2 nodes"
    assert re.fullmatch(r"Run finished in [\d.]+ m?s: 2 nodes succeeded", _of(lines, None)[-1])
    started, *_, finished = _of(lines, 2)
    assert started == 'Running formula on backend "local" (it has no finished result with these settings and inputs)'
    assert finished.startswith("Finished in ")
    assert not any("SubmitHints" in line.message or "_func" in line.message for line in lines)

    assert graph.run_graph().success
    again = _log(graph)
    assert _of(again, 2) == ["Up to date: its result from an earlier run is used"]
    assert _of(again, None)[-1].endswith(": 2 nodes succeeded")


def test_a_failed_run_ends_as_failed_and_every_node_it_left_out_says_why(graph):
    _formula(graph, 2, 1, "[no_such_column]")
    _formula(graph, 3, 2, "[out]")
    graph.add_node_promise(input_schema.NodePromise(flow_id=graph.flow_id, node_id=4, node_type="sort"))
    _connect(graph, 1, 4)

    assert graph.run_graph().success is False

    lines = _log(graph)
    assert lines[-1].event == "run_failed" and lines[-1].level == "ERROR"
    assert re.search(r": 1 node succeeded, 1 failed, 2 not run$", lines[-1].message), lines[-1].message
    [error] = [line for line in lines if line.node_id == 2 and line.level == "ERROR"]
    assert error.message.startswith("Failed: ") and "no_such_column" in error.message
    assert not any(message.startswith("Finished") for message in _of(lines, 2))
    assert _of(lines, 3) == ["Not run: a step before it did not finish"]
    assert _of(lines, 4) == ["Not run: it is not set up or misses an input"]


def test_a_run_that_crashes_says_so_before_the_stream_can_end(graph, monkeypatch):
    seen = {}
    release = graph.release_run
    monkeypatch.setattr(graph, "release_run", lambda: (seen.setdefault("last", _log(graph)[-1]), release()))
    monkeypatch.setattr(graph, "_execute_stages", lambda *a, **kw: 1 / 0)

    with pytest.raises(ZeroDivisionError):
        graph.run_graph()

    assert seen["last"].event == "run_failed"
    assert _of(_log(graph), None)[-2] == (
        "Something went wrong outside the nodes: ZeroDivisionError: division by zero"
    )


def test_a_cancelled_run_ends_as_cancelled_and_counts_the_node_it_stopped(graph, monkeypatch):
    _formula(graph, 2, 1, "[age] + 1")
    _formula(graph, 3, 2, "[age] + 2")

    def cancelled(*args):
        graph.cancel()
        raise RuntimeError("the job was stopped")

    monkeypatch.setattr(graph.get_node(2), "_do_execute", cancelled)

    assert graph.run_graph().cancelled

    lines = _log(graph)
    assert (lines[-1].event, lines[-1].level) == ("run_cancelled", "INFO")
    assert lines[-1].message.endswith(": 1 node succeeded, 1 stopped, 1 not run"), lines[-1].message
    assert _of(lines, 2)[-1] == "Cancelled"


def test_a_node_a_cancel_reached_too_late_to_stop_still_gets_a_closing_line(graph, monkeypatch):
    node = graph.get_node(1)
    execute = node._do_execute
    monkeypatch.setattr(node, "_do_execute", lambda *args: (execute(*args), graph.cancel()))

    graph.run_graph()

    assert _of(_log(graph), 1)[-1] == "Cancelled"


def test_a_run_of_some_nodes_says_how_many_of_how_many(graph):
    _formula(graph, 2, 1, "[age] + 1")
    assert graph.run_graph(node_ids=[1]).success
    flow_lines = _of(_log(graph), None)
    assert flow_lines[0] == "Run started: 1 of 2 nodes"
    assert flow_lines[-1].endswith(": 1 node succeeded")


def test_a_fetch_says_how_long_its_node_took(graph):
    graph.trigger_fetch_node(1)
    started, *_, finished = _of(_log(graph), 1)
    assert "a fresh result was asked for" in started
    assert finished.startswith("Finished in ")


def test_a_node_behind_a_closed_gate_is_skipped_in_a_run_that_finished(graph):
    graph.flow_settings.parameters = [FlowParameter(name="go", default_value="no", type="string")]
    graph.add_node_promise(input_schema.NodePromise(flow_id=graph.flow_id, node_id=2, node_type="gate"))
    _connect(graph, 1, 2)
    graph.add_gate(
        input_schema.NodeGate(
            flow_id=graph.flow_id,
            node_id=2,
            depending_on_id=1,
            is_setup=True,
            gate_input=transform_schema.GateInput(parameter="go", operator="equals", value="yes"),
        )
    )
    _formula(graph, 3, 2, "[age] + 1")

    assert graph.run_graph().success

    lines = _log(graph)
    assert lines[-1].event == "run_finished"
    assert lines[-1].message.endswith(": 2 nodes succeeded, 1 skipped"), lines[-1].message
    assert _of(lines, 3) == ["Skipped: a gate before it sends no data its way"]


@pytest.mark.parametrize("how", ["done", "not_finished", "failed"])
def test_what_a_source_commits_after_the_run_is_said_on_its_node(graph, monkeypatch, how):
    def commit(*_args, **_kwargs):
        if how == "failed":
            raise RuntimeError("no answer")

    monkeypatch.setattr(consumer, "commit_offsets", commit)
    monkeypatch.setattr(catalog_cdc, "commit_cursor", commit)
    logger = graph.flow_logger

    consumer.make_kafka_commit_callback(None, {0: 5}, 4, logger)(how != "not_finished")
    catalog_cdc.make_cdc_commit_callback(1, "a", 7, 6, logger)(how != "not_finished")

    said = [(line.node_id, line.message) for line in _log(graph)][-2:]
    assert [node_id for node_id, _ in said] == [4, 6]
    assert "Kafka offsets" in said[0][1] and "change cursor" in said[1][1].lower()
