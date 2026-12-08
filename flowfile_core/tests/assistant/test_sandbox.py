"""The sandbox run, on the session's worker: a writer is refused and nothing is written; a large read comes back capped."""

import polars as pl
import pytest

from flowfile_core.assistant import sandbox
from flowfile_core.notebook.runner import install_notebook_runner

USER_ID = 1


@pytest.fixture(autouse=True)
def clean_runner(running_worker):
    install_notebook_runner()


def test_code_with_a_writer_is_refused_and_writes_nothing(tmp_path):
    source, target = tmp_path / "orders.csv", tmp_path / "copy.csv"
    pl.DataFrame({"n": [1, 2, 3]}).write_csv(source)
    code = f"import flowfile as ff\norders = ff.read_csv({str(source)!r})\norders.write_csv({str(target)!r})\n"

    result = sandbox.run(code + "result = orders\n", USER_ID)

    assert (result.rows, result.line) == (None, 3)
    assert "writes data" in result.refusal
    assert not target.exists()


def test_a_ten_thousand_row_read_comes_back_capped(tmp_path):
    source = tmp_path / "numbers.csv"
    pl.DataFrame({"n": range(10_000)}).write_csv(source)
    code = f'import flowfile as ff\nnumbers = ff.read_csv({str(source)!r})\nresult = numbers.filter(ff.col("n") >= 0)\n'

    result = sandbox.run(code, USER_ID, rows=10_000)

    assert (result.refusal, result.error) == (None, None)
    assert result.rows.height == sandbox.MAX_ROWS
    assert result.truncated
