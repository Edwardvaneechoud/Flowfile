"""Geometry columns with GeoPolars imported, which changes how its dtypes print in the whole process."""

import ast
import re
import subprocess
import sys
import types
from pathlib import Path

import geopolars as geo
import polars as pl
import pytest
from polars.testing import assert_frame_equal

from shared import delta_utils, polars_code_parser
from shared.dtype_utils import dtype_text
from shared.geometry import geometry_as_text, geometry_preview

REPO = Path(__file__).resolve().parents[2]
POINT_TEXT = """Extension('geoarrow.point', Struct({'x': Float64, 'y': Float64}), '{"crs":"EPSG:4326"}')"""


def points(ids: list[int]) -> pl.DataFrame:
    frame = pl.DataFrame({"id": ids, "x": [float(i) for i in ids], "y": [52.0] * len(ids)})
    return frame.select("id", g=geo.point("x", "y", crs="EPSG:4326"))


def test_a_registered_geometry_is_spelled_as_an_unregistered_one():
    dtype = points([1]).schema["g"]

    assert str(dtype) != POINT_TEXT, "GeoPolars prints the generic text now, so dtype_text may be dropped"
    assert dtype_text(dtype) == POINT_TEXT
    assert dtype_text(pl.List(dtype)) == f"List({POINT_TEXT})"
    assert dtype_text(pl.Struct({"a": dtype})) == f"Struct({{'a': {POINT_TEXT}}})"


@pytest.mark.parametrize(
    "dtype",
    [
        pl.Int64,
        pl.String(),
        pl.Datetime("us", "UTC"),
        pl.Decimal(10, 2),
        pl.Enum(["a", "b"]),
        pl.Array(pl.Int8, (2, 3)),
        pl.List(pl.Struct({"a": pl.List(pl.Date)})),
        pl.Null(),
        pl.List,
    ],
)
def test_any_other_dtype_is_spelled_as_polars_does(dtype):
    assert dtype_text(dtype) == str(dtype)


def test_no_package_spells_a_dtype_around_the_helper():
    """``str`` of a dtype differs between a process that imported GeoPolars and one that did not."""
    spelled = re.compile(r"\bstr\((?:\w+\.)*(?:dtype|pl_type|pl_dtype|\w+\[\w+\]\.dtype|schema\[\w+\])\)")
    # Reads no stored text: it only asks whether a dtype's base name is a known quantitative or temporal one.
    allowed = {"shared/notebook_display.py"}
    found = set()
    for package in ("shared", "flowfile_core/flowfile_core", "flowfile_worker/flowfile_worker", "flowfile_frame/flowfile_frame"):
        for path in (REPO / package).rglob("*.py"):
            name = path.relative_to(REPO).as_posix()
            if "/tests/" in name or name in allowed:
                continue
            code = path.read_text(encoding="utf-8")
            for node in ast.walk(ast.parse(code)):
                if isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and node.func.id == "str":
                    if spelled.search(ast.unparse(node)):
                        found.add(f"{name}:{node.lineno}")
    assert not found


def test_geometry_becomes_text():
    polygon = pl.DataFrame({"w": ["POLYGON((0 0,1 0,1 1,0 0))", None]}).select(p=geo.from_wkt("w", geo.PolygonXY()))
    frame = polygon.with_columns(box=geo.bounds("p"), wkb=geo.to_wkb("p"), n=pl.lit(1))

    text = geometry_as_text(frame)

    assert text.schema == {"p": pl.String, "box": pl.String, "wkb": pl.String, "n": pl.Int32}
    assert text["p"].to_list() == ["POLYGON((0 0,1 0,1 1,0 0))", None]
    assert text["box"][0].startswith("POLYGON((")
    assert text["wkb"][0].startswith("0103000000")
    assert_frame_equal(geometry_as_text(frame.lazy()).collect(), text)


def test_a_geometry_survives_append_and_compaction_but_not_a_merge(tmp_path):
    table = str(tmp_path / "t")
    delta_utils.write_delta(points([1, 2]), table)
    delta_utils.write_delta(points([3]), table, mode="append")
    delta_utils.optimize_delta(table)
    assert_frame_equal(pl.scan_delta(table).sort("id").collect(), points([1, 2, 3]))

    with pytest.raises(ValueError, match=r"\['g'\].*Use overwrite or append"):
        delta_utils.merge_into_delta(points([3, 4]), table, "upsert", ["id"])
    with pytest.raises(ValueError, match=r"\['g'\]"):
        delta_utils.merge_into_delta(pl.DataFrame({"id": [1]}), table, "delete", ["id"])
    with pytest.raises(ValueError, match=r"\['g'\]"):
        delta_utils.scd2_into_delta(
            points([1]),
            str(tmp_path / "s"),
            business_keys=["id"],
            valid_from_iso="2026-01-01T00:00:00+00:00",
            compare_columns=None,
            full_snapshot=False,
        )
    assert pl.scan_delta(table).collect().height == 3


def run_code(code: str, frame: pl.DataFrame) -> pl.DataFrame:
    return polars_code_parser.polars_code_parser.get_executable(code)(frame.lazy()).collect()


def test_polars_code_computes_with_geo():
    frame = pl.DataFrame({"lon": [4.9], "lat": [52.37]})
    code = """
here = geo.point("lon", "lat", crs="EPSG:4326")
output_df = input_df.with_columns(g=here).with_columns(m=pl.col("g").geo.distance(pl.col("g")))
"""

    polars_code_parser.polars_code_parser.validate_code(code)
    assert polars_code_parser.polars_code_parser.contract_error(code, 1) is None
    assert run_code(code, frame)["m"].to_list() == [0.0]


def test_the_sandbox_geo_holds_no_module():
    members = vars(polars_code_parser._GEO)
    assert "point" in members
    assert not [name for name, value in members.items() if isinstance(value, types.ModuleType)]


@pytest.mark.parametrize(
    ("code", "uses"),
    [
        ('input_df.select(geo.point("x", "y"))', True),
        ('output_df = input_df.select(pl.col("g").geo.area())', True),
        ('geo = 1\noutput_df = input_df.with_columns(pl.lit(geo))', False),
        ('input_df.filter(pl.col.geo == "NL")', False),
        ("input_df.select(col.geo)", False),
        ("input_df.select(pl.col.geo.geo.area())", True),
        ("def f(df):\n    pick = lambda geo: geo\n    return df.select(pick(geo.point('x', 'y')))", True),
        ('input_df.select("geo")', False),
        ("output_df = (", False),
    ],
)
def test_which_code_uses_geopolars(code, uses):
    assert polars_code_parser.uses_geopolars(code) is uses


def test_without_geopolars_the_sandbox_says_how_to_get_it():
    """The sandbox's source alone, as a kernel runs it, in a process that cannot import GeoPolars."""
    script = f"""
import sys, types
sys.modules["geopolars"] = None
import polars as pl
parser = types.ModuleType("parser")
exec(compile(open({polars_code_parser.__file__!r}).read(), "parser", "exec"), parser.__dict__)
run = parser.polars_code_parser.get_executable
print(run("input_df.select(pl.col('a') + 1)")(pl.LazyFrame({{"a": [1]}})).collect().item())
for code in ("input_df.select(geo.point('a', 'a'))", "input_df.select(pl.col('a').geo.area())"):
    try:
        run(code)
    except ValueError as e:
        print(e)
"""
    answer = subprocess.run([sys.executable, "-c", script], capture_output=True, text=True, check=True).stdout
    sentence = '`geo` needs GeoPolars, which is not installed here: pip install "flowfile[geo]"'
    assert answer.splitlines() == ["2", sentence, sentence]


@pytest.mark.parametrize(
    "storage", [pl.Array(pl.Float64, 2), pl.Struct({"x": pl.Float32, "y": pl.Float32})], ids=["interleaved", "float32"]
)
def test_a_layout_geopolars_cannot_compute_on_stays_readable(storage, tmp_path):
    """GeoPolars alone makes Polars panic on these files, which hold what GeoPandas writes by default."""
    assert polars_code_parser.geopolars is not None
    point = pl.Extension("geoarrow.point", storage, '{"crs":"EPSG:4326"}')
    value = [1.0, 2.0] if isinstance(storage, pl.Array) else {"x": 1.0, "y": 2.0}
    path = tmp_path / "points.parquet"
    pl.DataFrame({"g": pl.Series([value], dtype=storage)}).select(pl.col("g").ext.to(point)).write_parquet(path)

    frame = pl.scan_parquet(path)

    assert dtype_text(frame.collect_schema()["g"]) == str(point)
    assert frame.collect()["g"].to_list() == [value]
    assert geometry_preview(frame.collect()).schema["g"] == point
    with pytest.raises(pl.exceptions.ComputeError, match="separated x/y"):
        run_code('input_df.select(geo.to_wkt("g"))', frame.collect())


def test_a_geometry_with_unreadable_metadata_stays_readable(tmp_path):
    storage = pl.Struct({"x": pl.Float64, "y": pl.Float64})
    point = pl.Extension("geoarrow.point", storage, "not json {")
    path = tmp_path / "points.parquet"
    column = pl.Series([{"x": 1.0, "y": 2.0}], dtype=storage)
    pl.DataFrame({"g": column}).select(pl.col("g").ext.to(point)).write_parquet(path)

    assert dtype_text(pl.read_parquet(path).schema["g"]) == str(point)


def shaped(shape: str, ids: list[int]) -> pl.DataFrame:
    """Rows *ids* with a column ``g`` of the kind *shape* names, or none for ``absent``."""
    frame = points(ids)
    if shape == "crs":
        return frame
    if shape == "no crs":
        return frame.with_columns(g=geo.point(pl.lit(1.0), pl.lit(2.0)))
    if shape == "wkt":
        return frame.with_columns(geo.to_wkt("g"))
    if shape == "text":
        return frame.with_columns(geo.to_wkt("g").ext.storage())
    return frame.drop("g")


@pytest.mark.parametrize("lazy", [False, True], ids=["eager", "lazy"])
@pytest.mark.parametrize(
    ("table", "incoming", "accepted"),
    [
        ("crs", "crs", True),
        ("no crs", "no crs", True),
        ("absent", "crs", True),
        ("text", "text", True),
        ("crs", "no crs", False),
        ("no crs", "crs", False),
        ("text", "wkt", False),
        ("wkt", "text", False),
        ("crs", "absent", False),
    ],
)
def test_an_append_never_leaves_a_table_unreadable(tmp_path, table, incoming, accepted, lazy):
    path = str(tmp_path / "t")
    delta_utils.write_delta(shaped(table, [1]), path)
    batch = shaped(incoming, [2])
    batch = batch.lazy() if lazy else batch

    if accepted:
        delta_utils.write_delta(batch, path, mode="append")
    else:
        with pytest.raises(ValueError, match=r"\['g'\] do not hold the geometry the table has"):
            delta_utils.write_delta(batch, path, mode="append")

    assert pl.scan_delta(path).collect().height == (2 if accepted else 1)


def test_a_fixed_size_layout_is_refused_before_it_replaces_a_table(tmp_path):
    path, storage = str(tmp_path / "t"), pl.Array(pl.Float64, 2)
    delta_utils.write_delta(points([1]), path)
    interleaved = pl.DataFrame({"g": pl.Series([[1.0, 2.0]], dtype=storage)}).select(
        pl.col("g").ext.to(pl.Extension("geoarrow.point", storage))
    )

    with pytest.raises(ValueError, match="fixed-size array"):
        delta_utils.write_delta(interleaved, path)

    assert_frame_equal(pl.scan_delta(path).collect(), points([1]))


def test_a_table_whose_extension_polars_reads_as_storage_still_merges(tmp_path):
    import pyarrow as pa
    from deltalake import write_deltalake

    path = str(tmp_path / "t")
    key = pa.array([b"0" * 16], pa.binary(16))
    field = pa.field("u", pa.binary(16), metadata={"ARROW:extension:name": "arrow.uuid"})
    write_deltalake(path, pa.table([pa.array([1]), key], schema=pa.schema([pa.field("id", pa.int64()), field])))
    assert pl.scan_delta(path).collect_schema()["u"] == pl.Binary

    delta_utils.merge_into_delta(pl.DataFrame({"id": [2], "u": [b"1" * 16]}), path, "upsert", ["id"])

    assert pl.scan_delta(path).collect().height == 2


def test_rows_whose_extension_polars_reads_as_storage_are_appended(tmp_path):
    def rows(ids: list[int], dtype) -> pl.DataFrame:
        uuids = pl.Series("u", [bytes([i]) * 16 for i in ids], dtype=pl.Binary)
        return pl.DataFrame({"id": ids}).with_columns(uuids if dtype is None else uuids.ext.to(dtype))

    uuid = pl.Extension("arrow.uuid", pl.Binary)
    table = str(tmp_path / "t")
    delta_utils.write_delta(rows([1], None), table)
    delta_utils.write_delta(rows([2], uuid), table, mode="append")

    assert_frame_equal(pl.scan_delta(table).sort("id").collect(), rows([1, 2], None))


def test_the_text_a_refused_merge_points_to_does_merge(tmp_path):
    path = str(tmp_path / "t")
    delta_utils.write_delta(shaped("text", [1, 2]), path)

    delta_utils.merge_into_delta(shaped("text", [2, 3]), path, "upsert", ["id"])

    assert pl.scan_delta(path).collect().height == 3


def test_a_table_with_a_geometry_refuses_an_edit_before_any_commit(tmp_path):
    table = str(tmp_path / "t")
    delta_utils.write_delta(points([1, 2]), table)

    with pytest.raises(delta_utils.DeltaEditError, match=r"cannot be edited here: column\(s\) \['g'\]"):
        delta_utils.apply_delta_edits(
            table,
            key_columns=["id"],
            upsert_columns=["id"],
            upsert_rows=[[1]],
            new_columns=[{"name": "note", "dtype": "String"}],
        )

    assert delta_utils.get_delta_head_version(table) == 0


def test_a_preview_keeps_the_geometry_type():
    preview = geometry_preview(points([1]))

    assert preview.schema["g"].ext_name() == "geoarrow.wkt"
    assert preview["g"].ext.storage().to_list() == ["POINT(1 52)"]
