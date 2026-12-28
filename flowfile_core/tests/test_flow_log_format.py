"""The flow log's one format: what is written to the file reads back as the records that were logged."""

import logging

import pytest

from flowfile_core.configs.flow_log_format import FlowLogFormatter, FlowLogLine, count, format_elapsed, read_log_line
from flowfile_core.configs.flow_logger import FlowLogger, get_flow_log_file


@pytest.fixture()
def flow_logger():
    flow_id = 913_551
    yield FlowLogger(flow_id, clear_existing_logs=True)
    FlowLogger.cleanup_instance(flow_id)
    get_flow_log_file(flow_id).unlink(missing_ok=True)


def _read(flow_logger: FlowLogger) -> list[FlowLogLine]:
    return [read_log_line(line.rstrip("\n")) for line in flow_logger.read_from_line()]


def test_a_record_reads_back_with_its_level_node_and_time(flow_logger):
    flow_logger.info("about the flow")
    flow_logger.get_node_logger(5).warning("about a node")
    flow_logger.error("about a node, by its id", node_id=6)

    lines = _read(flow_logger)

    assert [(line.level, line.node_id, line.message) for line in lines] == [
        ("INFO", None, "about the flow"),
        ("WARNING", 5, "about a node"),
        ("ERROR", 6, "about a node, by its id"),
    ]
    assert all(line.time and not line.continuation for line in lines)


@pytest.mark.parametrize("newline", ["\n", "\r\n", "\r"])
def test_text_a_record_quotes_never_reads_as_a_record_of_its_own(flow_logger, newline):
    forged = "2026-12-22 08:00:00,000 - ERROR - Node ID: 9 - not mine"
    flow_logger.info(f"printed:{newline}{forged}{newline}    indented", node_id=5)
    flow_logger.info("next")

    first, quoted, indented, following = _read(flow_logger)

    assert (first.message, first.node_id) == ("printed:", 5)
    assert quoted == FlowLogLine(message=forged, continuation=True)
    assert indented == FlowLogLine(message="    indented", continuation=True)
    assert following.message == "next"


def test_characters_outside_the_platforms_encoding_are_kept(flow_logger):
    flow_logger.info("✓ naïve → 東京")
    flow_logger.info("a lone surrogate \udc80")

    assert [line.message for line in _read(flow_logger)] == ["✓ naïve → 東京", "a lone surrogate \\udc80"]


def test_an_empty_message_and_one_that_ends_in_a_newline_are_one_line_each(flow_logger):
    flow_logger.info("")
    flow_logger.info("traceback\n")

    assert [(line.message, line.continuation) for line in _read(flow_logger)] == [("", False), ("traceback", False)]


def test_an_exception_logged_with_a_record_continues_it():
    try:
        raise ValueError("broke")
    except ValueError:
        import sys

        record = logging.LogRecord("x", logging.ERROR, "f", 1, "failed", None, sys.exc_info())

    first, *rest = FlowLogFormatter().format(record).split("\n")

    assert read_log_line(first).message == "failed"
    assert rest and all(read_log_line(line).continuation for line in rest)


def test_a_line_of_an_older_worker_still_names_its_node():
    line = read_log_line("2026-12-22 08:22:39,814 - INFO - Node Id: 5 - Starting submit")
    assert (line.node_id, line.message, line.time) == (5, "Starting submit", "2026-12-22 08:22:39.814")


def test_only_a_flows_own_records_open_and_close_a_run():
    start = "2026-12-22 08:22:39,814 - INFO - "
    assert read_log_line(f"{start}Run started: 3 nodes").event == "run_started"
    assert read_log_line(f"{start}Run cancelled after 2 s: 1 node succeeded").event == "run_cancelled"
    assert read_log_line(f"{start}Node ID: 5 - Run started").event is None
    assert read_log_line(f"{start}Node ID: -1 - x").node_id is None


@pytest.mark.parametrize(
    ("seconds", "text"),
    [(0.0124, "12 ms"), (0.9996, "1 s"), (4.2, "4.2 s"), (7, "7 s"), (59.97, "1 min"), (65, "1 min 5 s"), (3725, "62 min 5 s")],
)
def test_a_duration_is_written_as_the_results_tab_writes_it(seconds, text):
    assert format_elapsed(seconds) == text


def test_counts():
    assert (count(1, "node"), count(0, "node"), count(1204, "row")) == ("1 node", "0 nodes", "1,204 rows")
