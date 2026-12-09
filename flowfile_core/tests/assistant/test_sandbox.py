"""The sandbox run, on the session's worker: a writer is refused and nothing is written; a large read comes back capped;
a read is run only when the AI node policy calls it a local file."""

import polars as pl
import pytest

from flowfile_core.assistant import sandbox

USER_ID = 1


@pytest.fixture(autouse=True)
def _worker(running_worker):
    """The runs here read through the session's worker."""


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


def test_a_read_the_node_policy_does_not_call_a_local_file_is_refused(tmp_path):
    local = str(tmp_path / "orders.csv")

    def read(received: dict) -> list[dict]:
        return [{"type": "read", "setting_input": {"received_file": received}}]

    assert sandbox._payload_refusal(read({"path": local, "abs_file_path": local})) is None
    assert "s3:bucket/orders.csv" in sandbox._payload_refusal(read({"path": "s3:bucket/orders.csv"}))
    assert "names no file" in sandbox._payload_refusal(read({}))
