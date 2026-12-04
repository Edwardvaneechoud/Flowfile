"""Tests for the Alteryx .yxdb -> Parquet converter, on the synthetic files in `support_files/data/yxdb`.

Those files are built by flowfile-yxdb's test builders, never by Alteryx (see the README beside
them). `synthetic_classic.yxdb` and `synthetic_amp.yxdb` hold the same four rows in the two layouts
Alteryx writes, so every expectation below is asserted against both.
"""

from __future__ import annotations

import datetime as dt
from decimal import Decimal
from pathlib import Path

import polars as pl
import pytest

from flowfile_core.flowfile.converters.alteryx.yxdb import convert_tree, convert_yxdb, read_yxdb

YXDB_DIR = Path(__file__).resolve().parents[2] / "support_files" / "data" / "yxdb"
CLASSIC = YXDB_DIR / "synthetic_classic.yxdb"
AMP = YXDB_DIR / "synthetic_amp.yxdb"
EXTRAS = YXDB_DIR / "synthetic_classic_extras.yxdb"

# (column, Alteryx type, Polars dtype)
DTYPE_CASES = [
    ("id", "Int32", pl.Int32),
    ("name", "V_WString", pl.String),
    ("city", "String", pl.String),
    ("visits", "Byte", pl.UInt8),
    ("level", "Int16", pl.Int16),
    ("total", "Int64", pl.Int64),
    ("ratio", "Float", pl.Float32),
    ("score", "Double", pl.Float64),
    ("active", "Bool", pl.Boolean),
    ("joined", "Date", pl.Date),
    ("seen", "DateTime", pl.Datetime("us")),
    ("amount", "FixedDecimal", pl.Decimal(38, 2)),
    ("payload", "Blob", pl.Binary),
]


@pytest.fixture(scope="module", params=[CLASSIC, AMP], ids=["classic", "amp"])
def source(request) -> Path:
    return request.param


@pytest.fixture(scope="module")
def frame(source: Path) -> pl.DataFrame:
    return read_yxdb(source)[0]


def test_both_engines_hold_the_same_frame():
    assert read_yxdb(CLASSIC)[0].equals(read_yxdb(AMP)[0])


def test_every_row_is_read(frame: pl.DataFrame):
    assert frame["id"].to_list() == [1, 2, 3, 4]


@pytest.mark.parametrize("column, alteryx_type, dtype", DTYPE_CASES)
def test_dtype_table(frame: pl.DataFrame, column: str, alteryx_type: str, dtype):
    assert frame.schema[column] == dtype, f"{alteryx_type} should map to {dtype}"


def test_date_stays_a_date_not_a_datetime(frame: pl.DataFrame):
    assert frame["joined"].to_list() == [dt.date(2024, 1, 15), dt.date(2023, 12, 31), None, dt.date(1999, 7, 4)]
    assert frame["seen"][1] == dt.datetime(2023, 12, 31, 23, 59, 59)


def test_fixed_decimal_keeps_its_declared_scale(frame: pl.DataFrame):
    assert frame["amount"].to_list() == [Decimal("19.99"), Decimal("-5.00"), None, Decimal("1234567.80")]


def test_non_ascii_wide_string_survives(frame: pl.DataFrame):
    assert frame["name"].to_list() == ["Amélie", "Bram", None, "Chiara Østergaard-Vandenberg"]


def test_a_blob_keeps_its_bytes(frame: pl.DataFrame):
    assert frame["payload"].to_list() == [b"\x00\x01\x02\xff", b"abc", None, bytes(range(40))]


def test_nulls_stay_null_without_widening_the_dtype(frame: pl.DataFrame):
    """Row 3 is null in every column but `id`; no column widens to make room for it."""
    assert frame.schema["visits"] == pl.UInt8
    assert frame.drop("id").row(2) == (None,) * 12
    assert frame["visits"].to_list() == [3, 0, None, 255]


def test_a_plain_file_has_no_warnings(source: Path):
    assert read_yxdb(source)[1] == []


def test_a_time_column_is_read_as_a_time():
    frame, _ = read_yxdb(EXTRAS)
    assert frame.schema["opens"] == pl.Time
    assert frame["opens"].to_list() == [dt.time(8, 30), None]


def test_a_spatial_column_keeps_its_name_and_warns():
    frame, warnings = read_yxdb(EXTRAS)
    assert frame.schema["outline"] == pl.Binary
    assert warnings == ["'outline' holds Alteryx spatial objects; kept as raw bytes."]


def test_convert_writes_a_parquet_sibling_by_default(tmp_path: Path, source: Path):
    copy = tmp_path / "customers.yxdb"
    copy.write_bytes(source.read_bytes())

    stats = convert_yxdb(copy)

    assert stats.destination == tmp_path / "customers.parquet"
    assert (stats.rows, stats.columns, stats.error) == (4, 13, None)
    written = pl.read_parquet(stats.destination)
    assert written.equals(read_yxdb(source)[0])
    assert written.schema["amount"] == pl.Decimal(38, 2)


def test_convert_skips_an_existing_destination_unless_overwrite(tmp_path: Path, source: Path):
    destination = tmp_path / "out.parquet"
    destination.write_bytes(b"not parquet")

    skipped = convert_yxdb(source, destination)
    assert skipped.skipped is True
    assert destination.read_bytes() == b"not parquet"

    written = convert_yxdb(source, destination, overwrite=True)
    assert written.skipped is False
    assert pl.read_parquet(destination).height == 4


def test_csv_output_hex_encodes_binary_columns(tmp_path: Path, source: Path):
    stats = convert_yxdb(source, tmp_path / "out.csv", csv=True)

    assert stats.rows == 4
    written = pl.read_csv(stats.destination)
    assert written["payload"].to_list()[:2] == ["000102ff", "616263"]
    assert any("hex-encoded" in warning for warning in stats.warnings)


def test_convert_tree_mirrors_the_source_layout(tmp_path: Path):
    nested = tmp_path / "src" / "nested"
    nested.mkdir(parents=True)
    (nested / "a.yxdb").write_bytes(AMP.read_bytes())

    results = convert_tree(tmp_path / "src", tmp_path / "out")

    assert len(results) == 1
    assert results[0].destination == tmp_path / "out" / "nested" / "a.parquet"
    assert results[0].destination.exists()


def test_convert_tree_records_a_failure_instead_of_raising(tmp_path: Path):
    (tmp_path / "broken.yxdb").write_bytes(b"not an Alteryx file at all" + b"\0" * 512)
    (tmp_path / "good.yxdb").write_bytes(CLASSIC.read_bytes())

    results = sorted(convert_tree(tmp_path), key=lambda s: s.source.name)

    assert results[0].error is not None
    assert "is not a .yxdb file" in results[0].error
    assert results[1].ok
