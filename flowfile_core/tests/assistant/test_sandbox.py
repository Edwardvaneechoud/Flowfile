"""The sandbox run, on the session's worker: a writer is refused and nothing is written; a large read comes back capped;
a read is run only when the AI node policy calls it a local file; a table of a remote catalog is read only as that
catalog answers the person for it."""

import polars as pl
import pytest

from flowfile_core.assistant import sandbox
from flowfile_core.catalog import table_sources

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


class _OneTable:
    """A remote catalog that answers one table to one person, by its qualified name."""

    def table_named(self, user_id: int | None, qualified_name: str) -> dict:
        if (user_id, qualified_name) != (USER_ID, "shop.sales.orders"):
            raise LookupError(f"No catalog table {qualified_name} for this account")
        return {"id": 5, "name": "orders", "file_path": "s3://bucket/shop/orders", "schema_columns": []}


def test_a_read_of_a_remote_catalogs_table_passes_only_as_that_catalog_answers_the_person(monkeypatch):
    monkeypatch.setattr(table_sources, "_source", "hub")
    monkeypatch.setattr(table_sources, "_remote", _OneTable())
    reader = {"source": "hub", "catalog_full_table_name": "shop.sales.orders", "catalog_table_name": "orders"}

    def refusal(settings: dict, user_id: int = USER_ID) -> str | None:
        return sandbox._payload_refusal([{"type": "catalog_reader", "setting_input": settings}], user_id)

    assert refusal(reader) is None
    assert refusal(reader, user_id=USER_ID + 1) == "The catalog table `shop.sales.orders` was not found"
    assert "was not found" in refusal({**reader, "catalog_full_table_name": "shop.sales.salaries"})
    assert "no SQL, no changes" in refusal({**reader, "cdc_mode": "since_version", "cdc_from_version": 1})
    assert "cannot be read" in refusal({**reader, "delta_version": 3})
