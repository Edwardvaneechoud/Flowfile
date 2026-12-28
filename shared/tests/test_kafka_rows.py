"""How consumed Kafka messages become a frame; needs no broker, unlike ``shared/tests/kafka``."""

import logging

import polars as pl

from shared.kafka.consumer import _build_result, _IpcWriter


def _messages(count: int) -> list[dict]:
    return [{"id": i, "_kafka_key": None} for i in range(count)]


def test_a_field_that_first_appears_late_is_left_out_and_named(caplog):
    rows = [*_messages(150), {"id": 150, "note": "late", "_kafka_key": None}]

    with caplog.at_level(logging.WARNING, logger="shared.kafka.consumer"):
        frame = _build_result(rows, None)

    assert frame.columns == ["id", "_kafka_key"]
    assert frame["id"].to_list() == list(range(151))
    assert "['note']" in caplog.text


def test_a_late_field_does_not_fail_a_spilled_read(tmp_path):
    rows = [*_messages(150), {"id": 150, "note": "late", "_kafka_key": None}]

    frame = _build_result(rows, _IpcWriter(str(tmp_path / "topic.arrow")))

    assert frame.select(pl.len()).collect().item() == 151


def test_a_field_missing_from_the_first_message_is_kept():
    rows = [*_messages(1), {"id": 1, "note": "early", "_kafka_key": None}]

    frame = _build_result(rows, None)

    assert frame["note"].to_list() == [None, "early"]
