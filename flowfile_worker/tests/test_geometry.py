"""Geometry in the worker: a child registers GeoPolars before it runs a plan, and text outputs hold WKT."""

import io
import multiprocessing
import pickle
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace

import geopolars as geo
import polars as pl
import pyarrow.ipc as ipc
import pytest

from flowfile_worker import funcs
from flowfile_worker.arrow_sample import sample_stream


@pytest.fixture
def points() -> pl.DataFrame:
    return pl.DataFrame({"x": [4.9], "y": [52.25]}).select(g=geo.point("x", "y", crs="EPSG:4326"))


def test_a_plan_of_plugin_calls_only_runs_in_a_child_that_did_not_import_geopolars(points, tmp_path):
    plan = tmp_path / "plan.bin"
    plan.write_bytes(points.lazy().select(geo.to_wkb("g")).serialize())
    script = (
        "import sys; from flowfile_worker.funcs import _load_plan; assert 'geopolars' not in sys.modules; "
        f"print(_load_plan(open({str(plan)!r}, 'rb').read()).collect().height)"
    )

    answer = subprocess.run([sys.executable, "-c", script], capture_output=True, text=True)

    assert answer.stdout.strip() == "1", answer.stderr


def test_a_plan_without_geometry_does_not_import_geopolars(tmp_path):
    plan = tmp_path / "plan.bin"
    plan.write_bytes(pl.LazyFrame({"a": [1]}).serialize())
    script = (
        "import sys; from flowfile_worker.funcs import _load_plan; "
        f"_load_plan(open({str(plan)!r}, 'rb').read()); print('geopolars' in sys.modules)"
    )

    answer = subprocess.run([sys.executable, "-c", script], capture_output=True, text=True)

    assert answer.stdout.strip() == "False", answer.stderr


def test_a_sample_shows_a_geometry_as_wkt(points):
    table = ipc.open_stream(io.BytesIO(sample_stream(points))).read_all()

    assert table.column("g").to_pylist() == ["POINT(4.9 52.25)"]


@pytest.mark.parametrize("data_type", ["csv", "excel"])
def test_a_text_file_holds_wkt(points, tmp_path, data_type):
    path = str(tmp_path / ("out.csv" if data_type == "csv" else "out.xlsx"))
    context = multiprocessing.get_context("spawn")
    progress, error = context.Value("i", 0), context.Array("c", 1024)

    funcs.write_output(
        points.lazy().serialize(), progress, error, context.Queue(), "", data_type, path, "overwrite", "Sheet1", ","
    )

    assert progress.value == 100, error.value
    written = pl.read_csv(path) if data_type == "csv" else pl.read_excel(path)
    assert written["g"].to_list() == ["POINT(4.9 52.25)"]


def test_every_plan_the_worker_reads_goes_through_read_plan():
    package = Path(funcs.__file__).parent
    assert [p.name for p in package.rglob("*.py") if "LazyFrame.deserialize" in p.read_text(encoding="utf-8")] == []


@pytest.mark.parametrize("task", ["write_delta", "write_parquet"])
def test_a_writer_child_reprojects_a_stored_geometry(points, tmp_path, task):
    """A catalog writer inlines the Polars Code node's plan over the table before it, in a child that is new."""
    source, plan, target = tmp_path / "source.parquet", tmp_path / "plan.bin", tmp_path / "out"
    points.write_parquet(source)
    plan.write_bytes(pl.scan_parquet(source).with_columns(rd=pl.col("g").geo.to_crs("EPSG:28992")).serialize())
    script = f"""
import inspect, multiprocessing, sys
from flowfile_worker import funcs
assert "geopolars" not in sys.modules
context = multiprocessing.get_context("spawn")
progress, error = context.Value("i", 0), context.Array("c", 1024)
names = {{"output_path": {str(target)!r}, "file_path": ""}}
task = funcs.{task}
wanted = {{k: v for k, v in names.items() if k in inspect.signature(task).parameters}}
task(polars_serializable_object=open({str(plan)!r}, "rb").read(), progress=progress, error_message=error,
     queue=context.SimpleQueue(), **wanted)
print(progress.value, error.value)
"""

    answer = subprocess.run([sys.executable, "-c", script], capture_output=True, text=True)

    assert answer.stdout.splitlines()[-1:] == ["100 b''"], answer.stdout + answer.stderr


def test_a_cloud_csv_and_a_database_table_hold_wkt(points, monkeypatch):
    from flowfile_worker.external_sources.s3_source import main as cloud
    from flowfile_worker.external_sources.sql_source import main as database

    written = []
    monkeypatch.setattr(cloud, "write_df_to_cloud", lambda df, *_: written.append(df.collect()))
    monkeypatch.setattr(database, "write_df_to_database", lambda df, *_: written.append(df))
    context = multiprocessing.get_context("spawn")
    progress, error = context.Value("i", 0), context.Array("c", 1024)
    plan = points.lazy().serialize()
    csv = SimpleNamespace(write_settings=SimpleNamespace(file_format="csv", resource_path="s3://b/k.csv"))

    funcs.write_to_cloud_storage(plan, progress, error, context.Queue(), "", csv)
    funcs.write_to_database(plan, progress, error, context.Queue(), "", SimpleNamespace(table_name="t"))

    assert [frame["g"].to_list() for frame in written] == [["POINT(4.9 52.25)"]] * 2


@pytest.mark.parametrize("suffix", ["csv", "xlsx"])
def test_a_text_write_of_a_stored_geometry_works_in_a_new_child(points, tmp_path, suffix):
    """The plan only scans the stored result, so nothing in it says that it holds a geometry."""
    source, plan, target = tmp_path / "source.arrow", tmp_path / "plan.bin", tmp_path / f"out.{suffix}"
    points.write_ipc(source)
    plan.write_bytes(pl.scan_ipc(source).serialize())
    script = f"""
import multiprocessing, sys
from flowfile_worker import funcs
assert "geopolars" not in sys.modules
context = multiprocessing.get_context("spawn")
progress, error = context.Value("i", 0), context.Array("c", 1024)
funcs.write_output(open({str(plan)!r}, "rb").read(), progress, error, context.SimpleQueue(), "",
                   {"csv" if suffix == "csv" else "excel"!r}, {str(target)!r}, "overwrite", "Sheet1", ",")
print(progress.value, error.value)
"""

    answer = subprocess.run([sys.executable, "-c", script], capture_output=True, text=True)

    assert answer.stdout.splitlines()[-1:] == ["100 b''"], answer.stdout + answer.stderr
    written = pl.read_csv(target) if suffix == "csv" else pl.read_excel(target)
    assert written["g"].to_list() == ["POINT(4.9 52.25)"]


def test_the_serving_process_reads_an_unsupported_layout_after_a_geometry_job(points, tmp_path):
    """A child's schema unpickles GeoPolars types in the server, which then has to keep reading other layouts."""
    storage = pl.Array(pl.Float64, 2)
    interleaved = pl.DataFrame({"g": pl.Series([[1.0, 2.0]], dtype=storage)})
    interleaved.select(pl.col("g").ext.to(pl.Extension("geoarrow.point", storage))).write_ipc(tmp_path / "i.arrow")
    (tmp_path / "schema.pickle").write_bytes(pickle.dumps(points.schema))
    script = f"""
import pickle, polars as pl
import flowfile_worker.service
pickle.loads(open({str(tmp_path / "schema.pickle")!r}, "rb").read())
print(pl.read_ipc({str(tmp_path / "i.arrow")!r})["g"].to_list())
"""

    answer = subprocess.run([sys.executable, "-c", script], capture_output=True, text=True)

    assert answer.stdout.splitlines()[-1:] == ["[[1.0, 2.0]]"], answer.stderr
