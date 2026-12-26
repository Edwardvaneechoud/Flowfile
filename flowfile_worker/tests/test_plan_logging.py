"""``FLOWFILE_LOG_PLANS`` makes a job log the plan Polars runs for it; without it only the one-line start is logged."""

import logging
from multiprocessing import Queue

import polars as pl
import pytest

from flowfile_worker import funcs, mp_context
from flowfile_worker.flow_logger import get_worker_logger


PREVIEW = "Computing the first 100 rows; the rest is computed when a step needs it"


class _Lines(logging.Handler):
    def __init__(self):
        super().__init__()
        self.lines: list[str] = []

    def emit(self, record):
        self.lines.append(record.getMessage())


@pytest.fixture
def lines():
    """Every message the node logger of flow -1, node -1 gets, which is posted nowhere."""
    handler = _Lines()
    logger = get_worker_logger(-1, -1)
    logger.addHandler(handler)
    yield handler.lines
    logger.removeHandler(handler)


def _joined() -> pl.LazyFrame:
    orders = pl.LazyFrame({"id": [1, 2, 3], "amount": [10, 20, 30], "note": ["a", "b", "c"]})
    customers = pl.LazyFrame({"id": [1, 2], "name": ["x", "y"]})
    return orders.join(customers, on="id").filter(pl.col("amount") > 10)


def _submit(tmp_path, preview_rows: int | None, materialise: bool = False) -> dict:
    progress, error_message, queue = mp_context.Value("i", 0), mp_context.Array("c", 1024), Queue(maxsize=1)
    funcs.submit_result(
        _joined().serialize(),
        progress,
        error_message,
        queue,
        str(tmp_path / "out.arrow"),
        -1,
        -1,
        materialise,
        preview_rows,
    )
    assert progress.value == 100, error_message.value
    return queue.get(timeout=5)


def test_nothing_of_the_plan_is_logged_by_default(lines, tmp_path, monkeypatch):
    monkeypatch.delenv(funcs.LOG_PLANS_ENV_VAR, raising=False)

    _submit(tmp_path, preview_rows=100)

    assert lines == [PREVIEW]


@pytest.mark.parametrize("value", ["1", "true", "On"])
def test_a_preview_logs_the_optimised_plan_it_collects(lines, tmp_path, monkeypatch, value):
    monkeypatch.setenv(funcs.LOG_PLANS_ENV_VAR, value)

    answer = _submit(tmp_path, preview_rows=100)

    assert answer["sample"] is not None
    start, plan = lines
    assert start == PREVIEW
    assert plan.startswith("Plan Polars runs (collecting the first 100 rows):\n")
    assert "INNER JOIN" in plan and 'col("amount")' in plan


def test_a_deferred_submit_that_collects_nothing_logs_no_plan(lines, tmp_path, monkeypatch):
    monkeypatch.setenv(funcs.LOG_PLANS_ENV_VAR, "1")

    _submit(tmp_path, preview_rows=None)

    assert lines == ["Checking the plan; its rows are computed when a step needs them"]


def test_a_stored_result_logs_the_plan_it_collects_whole(lines, tmp_path, monkeypatch):
    monkeypatch.setenv(funcs.LOG_PLANS_ENV_VAR, "1")

    answer = _submit(tmp_path, preview_rows=None, materialise=True)

    assert answer["row_count"] == 1
    assert lines[0] == "Computing every row and storing the result"
    assert lines[1].startswith("Plan Polars runs (collecting every row to store the result):\n")


def test_a_plan_that_cannot_be_explained_does_not_fail_the_job(lines, monkeypatch):
    monkeypatch.setenv(funcs.LOG_PLANS_ENV_VAR, "1")

    funcs._log_plan(get_worker_logger(-1, -1), pl.LazyFrame({"a": [1]}).select("missing"), "counting the rows")

    assert lines[0].startswith("Plan Polars runs (counting the rows):\n<the plan could not be explained: ")
