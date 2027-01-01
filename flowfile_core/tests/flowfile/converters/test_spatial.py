"""Alteryx's spatial tools onto Flowfile's: which columns become geometry, and what the converted flows compute."""

import json
import math
import struct
from pathlib import Path

import polars as pl
import pytest
import yaml

from flowfile_core.flowfile.converters.alteryx import ConversionResult, convert_yxmd, spatial_code
from flowfile_core.flowfile.converters.alteryx.report import ToolReportRow
from flowfile_core.flowfile.flow_data_engine.polars_code_parser import polars_code_parser
from flowfile_core.flowfile.flow_graph import FlowGraph
from flowfile_core.flowfile.manage.io_flowfile import open_flow
from flowfile_core.schemas import schemas
from tests.flowfile.test_geospatial_nodes import vincenty

pytest.importorskip("geopolars")

FIXTURE = Path(__file__).parent / "fixtures" / "spatial.yxmd"
SYNTHETIC_YXDB = Path(__file__).parents[2] / "support_files" / "data" / "yxdb" / "synthetic_classic_extras.yxdb"
SPATIAL = (
    *("CreatePoints", "TradeArea", "Buffer", "SpatialInfo", "Distance", "SpatialMatch", "FindNearest", "MapInput"),
    *("Generalize", "SpatialProcess", "PolyBuild", "MakeGrid"),
)
PLUGINS = dict.fromkeys(SPATIAL, "AlteryxSpatialPluginsGui")

CUSTOMERS = [["p", "4.95", "52.35"], ["q", "9.0", "50.0"], ["r", "5.10", "52.10"]]
CREATE_POINTS = '<Fields fieldX="lon" fieldY="lat"/><Mode>Double</Mode>'
KEEP_ALL = '<SelectFields><SelectField field="*Unknown" selected="True"/></SelectFields>'


def square(west: float, south: float, east: float, north: float) -> list[list[float]]:
    return [[west, south], [east, south], [east, north], [west, north], [west, south]]


def polygon_text(*rings: list[list[float]], kind: str = "Polygon") -> str:
    return json.dumps({"type": kind, "coordinates": list(rings)})


def point_text(x: float, y: float, kind: str = "Point") -> str:
    return json.dumps({"type": kind, "coordinates": [x, y]})


NORTH, SOUTH = square(4.9, 52.3, 5.0, 52.4), square(5.0, 52.0, 5.2, 52.2)
ZONES = [["north", polygon_text(NORTH)], ["south", polygon_text(SOUTH)]]


def tool(tool_id: int, name: str, config: str = "", cached: dict[str, str] | None = None) -> str:
    """One tool; *cached* is Alteryx's cached column list, name to type."""
    fields = "".join(f'<Field name="{column}" type="{kind}"/>' for column, kind in (cached or {}).items())
    meta = f'<MetaInfo connection="Output"><RecordInfo>{fields}</RecordInfo></MetaInfo>' if fields else ""
    plugin = f"{PLUGINS.get(name, 'AlteryxBasePluginsGui')}.{name}.{name}"
    return (
        f'<Node ToolID="{tool_id}"><GuiSettings Plugin="{plugin}"/>'
        f"<Properties><Configuration>{config}</Configuration>{meta}</Properties></Node>"
    )


def typed(tool_id: int, fields: list[str], rows: list[list[str | None]], name: str = "TextInput") -> str:
    """A Text Input (or a Map Input in its drawing mode) holding *rows*."""
    cells = "".join("<r>" + "".join(f"<c>{cell or ''}</c>" for cell in row) + "</r>" for row in rows)
    mode = "<Mode>Draw</Mode>" if name == "MapInput" else ""
    names = "".join(f'<Field name="{field}"/>' for field in fields)
    return tool(tool_id, name, f"{mode}<Fields>{names}</Fields><Data>{cells}</Data>")


def customers(tool_id: int = 1) -> str:
    return typed(tool_id, ["customer", "lon", "lat"], CUSTOMERS)


def zones(tool_id: int = 3, column: str = "Shape") -> str:
    return typed(tool_id, ["zone", column], ZONES)


def yxdb(tool_id: int, path: str = "D:\\Maps\\places.yxdb", **cached: str) -> str:
    return tool(tool_id, "DbFileInput", f"<File>{path}</File>", cached)


def match(tool_id: int, method: str, target: str, universe: str, fields: str = "", **cached: str) -> str:
    selection = f'<Configuration outputConnection="Matched"><SelectFields>{fields}</SelectFields></Configuration>'
    config = (
        f'<Target SpatialObj="{target}"/><Universe SpatialObj="{universe}"/><Method method="{method}"/>'
        f"<SelectConfiguration>{selection if fields else ''}</SelectConfiguration>"
    )
    return tool(tool_id, "SpatialMatch", config, cached)


def selected(field: str, rename: str = "", keep: bool = True) -> str:
    return f'<SelectField field="{field}" selected="{keep}"' + (f' rename="{rename}"' if rename else "") + "/>"


def passes(tool_id: int) -> str:
    """A Select that keeps everything, to read what arrives on one wire."""
    return tool(tool_id, "AlteryxSelect", KEEP_ALL)


def union(tool_id: int) -> str:
    return tool(tool_id, "Union", "<Mode>ByName</Mode>")


def workflow(tools: list[str], *wires: tuple[int, str, int, str]) -> ConversionResult:
    connections = "".join(
        f'<Connection><Origin ToolID="{origin}" Connection="{out}"/><Destination ToolID="{to}" Connection="{into}"/>'
        "</Connection>"
        for origin, out, to, into in wires
    )
    document = (
        f'<?xml version="1.0"?><AlteryxDocument yxmdVer="2023.1"><Nodes>{"".join(tools)}</Nodes>'
        f"<Connections>{connections}</Connections></AlteryxDocument>"
    )
    return convert_yxmd(document.encode(), source_name="spatial_test.yxmd")


def report_row(result: ConversionResult, tool_id: int) -> ToolReportRow:
    return next(row for row in result.report.rows if row.alteryx_tool_id == tool_id)


def outcome(result: ConversionResult, tool_id: int) -> tuple[str, str]:
    row = report_row(result, tool_id)
    return row.status, row.reason


def says(result: ConversionResult, tool_id: int, text: str) -> bool:
    return any(text in message for message in report_row(result, tool_id).messages)


def nodes_of(result: ConversionResult, tool_id: int) -> list[schemas.FlowfileNode]:
    nodes = {node.id: node for node in result.flow_data.nodes}
    return [nodes[node_id] for node_id in report_row(result, tool_id).flowfile_node_ids]


def node_types(result: ConversionResult, tool_id: int) -> list[str]:
    return [node.type for node in nodes_of(result, tool_id)]


def code_of(node: schemas.FlowfileNode) -> str:
    return node.setting_input.polars_code_input.polars_code


def match_settings(result: ConversionResult, tool_id: int) -> tuple[str, str, str]:
    settings = nodes_of(result, tool_id)[0].setting_input.geo_spatial_match_input
    return settings.target_column, settings.relation, settings.universe_column


class RunFlow:
    """A converted flow, opened from its saved file and run."""

    def __init__(self, result: ConversionResult, folder: Path) -> None:
        self.result = result
        path = folder / "flow.yaml"
        path.write_text(yaml.dump(result.flow_data.model_dump(mode="json"), sort_keys=False), encoding="utf-8")
        self.flow: FlowGraph = open_flow(path)
        self.info = self.flow.run_graph()

    @property
    def errors(self) -> str:
        return " ".join(str(step.error) for step in self.info.node_step_result if not step.success)

    def frame(self, tool_id: int) -> pl.DataFrame:
        """What leaves the last node of one tool, with every geometry column as its plain coordinates."""
        assert self.info.success, self.errors
        node = self.flow.get_node(report_row(self.result, tool_id).flowfile_node_ids[-1])
        frame = node.get_resulting_data().data_frame.lazy().collect()
        shapes = [name for name, dtype in frame.schema.items() if isinstance(dtype, pl.datatypes.BaseExtension)]
        return frame.with_columns(pl.col(name).ext.storage() for name in shapes)


def read_from(result: ConversionResult, tool_id: int, frame: pl.DataFrame, path: Path) -> None:
    """Point the Read node of one tool at a Parquet copy of what the ``.yxdb`` it names would hold."""
    frame.write_parquet(path)
    node = next(node for node in nodes_of(result, tool_id) if node.type == "read")
    received = node.setting_input.received_file
    node.setting_input.received_file = type(received).create_from_path(str(path), file_type="parquet")


def corners(points: list[list[float]]) -> list[dict[str, float]]:
    return [{"x": float(x), "y": float(y)} for x, y in points]


# Hand-packed shapes, the way a .yxdb stores them


def point_blob(x: float, y: float) -> bytes:
    return struct.pack("<i2d", 1, x, y)


def ring_blob(kind: int, *rings: list[list[float]]) -> bytes:
    """A line (3) or a polygon (5): type, bounding box, counts, first point of every ring, points."""
    points = [corner for ring in rings for corner in ring]
    xs, ys = zip(*points, strict=True)
    starts = [sum(len(ring) for ring in rings[:index]) for index in range(len(rings))]
    return (
        struct.pack("<i4d2i", kind, min(xs), min(ys), max(xs), max(ys), len(rings), len(points))
        + struct.pack(f"<{len(starts)}i", *starts)
        + b"".join(struct.pack("<2d", *point) for point in points)
    )


OUTER = square(0, 0, 10, 10)[::-1]
HOLE = square(2, 2, 4, 4)
ISLAND = square(20, 0, 25, 5)[::-1]


def decode(blobs: list[bytes | None], shapes: str) -> pl.DataFrame:
    """Run the generated ``.yxdb`` step on *blobs*, in columns named after names the code uses itself."""
    frame = pl.LazyFrame({"points": range(len(blobs)), "blob": blobs}, schema={"points": pl.Int64, "blob": pl.Binary})
    code = spatial_code.fill(spatial_code.SHAPES_YXDB, shapes=shapes, column="blob", row="__ff_row", shape="__ff_shape")
    return polars_code_parser.get_executable(code, num_inputs=1)(frame).collect()


@pytest.mark.parametrize(
    ("shapes", "dtype", "blob", "expected"),
    [
        ("points", "geoarrow.point", point_blob(4.9, 52.37), {"x": 4.9, "y": 52.37}),
        (
            "lines",
            "geoarrow.multilinestring",
            ring_blob(3, [[0, 0], [1, 2]], [[5, 5], [6, 6], [7, 5]]),
            [corners([[0, 0], [1, 2]]), corners([[5, 5], [6, 6], [7, 5]])],
        ),
        (
            "polygons",
            "geoarrow.multipolygon",
            ring_blob(5, OUTER, HOLE, ISLAND),
            [[corners(OUTER), corners(HOLE)], [corners(ISLAND)]],
        ),
    ],
)
def test_yxdb_shapes_are_decoded_corner_by_corner(shapes: str, dtype: str, blob: bytes, expected: object):
    decoded = decode([None, blob, None], shapes)
    assert decoded.columns == ["points", "blob"]
    assert decoded.schema["blob"].ext_name() == dtype
    assert decoded["points"].to_list() == [0, 1, 2]
    assert decoded["blob"].ext.storage().to_list() == [None, expected, None]
    assert decode([None], shapes)["blob"].to_list() == [None]
    empty = decode([], shapes)
    assert (empty.height, empty.schema["blob"].ext_name()) == (0, dtype)


@pytest.mark.parametrize(
    ("blobs", "shapes", "found"),
    [
        ([ring_blob(5, OUTER)], "points", "polygons"),
        ([point_blob(1, 2)], "polygons", "points"),
        ([ring_blob(5, OUTER), point_blob(1, 2)], "polygons", "points and polygons"),
        ([struct.pack("<i", 8) + bytes(52)], "points", "unsupported shapes"),
    ],
)
def test_yxdb_shapes_of_another_kind_stop_the_run_and_are_named(blobs: list[bytes], shapes: str, found: str):
    with pytest.raises(pl.exceptions.InvalidOperationError) as error:
        decode([None, *blobs], shapes)
    assert f"holds {found}, but SHAPES in this Polars code node is {shapes}" in str(error.value)


def test_typed_shapes_become_points_and_polygons(tmp_path: Path):
    """Both spellings of the type, whole numbers, a hole and an empty cell; a label column is left alone."""
    with_hole = polygon_text(square(0, 0, 10, 10), HOLE)
    result = workflow(
        [
            typed(1, ["name", "at"], [["a", point_text(4, 52)], ["b", point_text(3.5, 3.5, "point")], ["c", None]]),
            typed(2, ["zone", "area"], [["box", with_hole], ["none", None]], name="MapInput"),
            match(3, "Within", "at", "area"),
        ],
        (1, "Output", 3, "Targets"),
        (2, "Output", 3, "Universe"),
    )
    assert [outcome(result, tool_id) for tool_id in (1, 2, 3)] == [("converted", "converted")] * 3
    assert says(result, 1, "Column 'at' holds points as text")
    assert says(result, 2, "Column 'area' holds polygons as text")
    assert (node_types(result, 1), node_types(result, 2)) == ([*["manual_input", "polars_code"]],) * 2
    run = RunFlow(result, tmp_path)
    assert run.frame(1).rows() == [("a", {"x": 4.0, "y": 52.0}), ("b", {"x": 3.5, "y": 3.5}), ("c", None)]
    assert run.frame(2)["area"].to_list() == [[corners(square(0, 0, 10, 10)), corners(HOLE)], None]
    assert run.frame(3).height == 0  # b lies in the hole


def test_customers_within_zones_keep_both_outputs(tmp_path: Path):
    """Both outputs into one Union, with a field renamed and one dropped after the matched output only."""
    fields = selected("zone", "sales_zone") + selected("Shape", keep=False) + selected("*Unknown")
    result = workflow(
        [
            customers(),
            tool(2, "CreatePoints", CREATE_POINTS),
            zones(),
            match(4, "Within", "Centroid", "Shape", fields),
            union(5),
            passes(6),
        ],
        (1, "Output", 2, "Input"),
        (2, "Output", 4, "Targets"),
        (3, "Output", 4, "Universe"),
        (4, "Matched", 5, "Input"),
        (4, "Unmatched", 5, "Input"),
        (4, "Unmatched", 6, "Input"),
    )
    assert [outcome(result, tool_id) for tool_id in (1, 2, 3, 4, 5)] == [("converted", "converted")] * 5
    assert node_types(result, 4) == ["geo_spatial_match", "select"]
    run = RunFlow(result, tmp_path)
    assert run.frame(2)["Centroid"].to_list()[0] == {"x": 4.95, "y": 52.35}
    matched = run.frame(4)
    assert matched.columns == ["customer", "lon", "lat", "Centroid", "sales_zone"]
    assert sorted(matched.select("customer", "sales_zone").rows()) == [("p", "north"), ("r", "south")]
    unmatched = run.frame(6)
    assert unmatched.columns == ["customer", "lon", "lat", "Centroid"]
    assert unmatched["customer"].to_list() == ["q"]
    assert sorted(run.frame(5).select("customer", "sales_zone").rows(), key=str) == [
        ("p", "north"),
        ("q", None),
        ("r", "south"),
    ]


@pytest.mark.parametrize(
    ("method", "relation", "status", "pairs"),
    [
        ("Contains", "contains", "converted", [("north", "in")]),
        ("Intersects", "intersects", "converted", [("north", "edge"), ("north", "in")]),
        ("Touches or Intersects", "intersects", "converted", [("north", "edge"), ("north", "in")]),
        ("Touches", "touches", "partial", [("north", "edge")]),
    ],
)
def test_each_match_type_finds_its_pairs(
    tmp_path: Path, method: str, relation: str, status: str, pairs: list[tuple[str, str]]
):
    places = [["in", point_text(4.95, 52.35)], ["edge", point_text(4.9, 52.35)], ["out", point_text(4.0, 52.0)]]
    result = workflow(
        [zones(1), typed(2, ["place", "at"], places), match(3, method, "Shape", "at")],
        (1, "Output", 3, "Targets"),
        (2, "Output", 3, "Universe"),
    )
    assert match_settings(result, 3) == ("Shape", relation, "at")
    assert outcome(result, 3)[0] == status
    assert says(result, 3, "not matched here" if method == "Contains" else "are matched here")
    assert sorted(RunFlow(result, tmp_path).frame(3).select("zone", "place").rows()) == pairs


def test_a_yxdb_of_customers_and_one_of_territories(tmp_path: Path):
    """Intersects does not say which side holds areas, so targets are taken as points; both files run."""
    result = workflow(
        [
            yxdb(1, id="Int32", spot="SpatialObj", outline="SpatialObj"),
            yxdb(2, region="V_String", area="SpatialObj"),
            match(3, "Intersects", "spot", "area"),
        ],
        (1, "Output", 3, "Targets"),
        (2, "Output", 3, "Universe"),
    )
    assert outcome(result, 1) == outcome(result, 2) == ("partial", "option_unsupported")
    assert says(result, 1, "'spot' holds Alteryx shapes. A Polars code node reads them as points")
    assert says(result, 2, "'area' holds Alteryx shapes. A Polars code node reads them as polygons")
    assert outcome(result, 3) == ("converted", "converted")
    assert node_types(result, 1) == ["read", "polars_code"]  # nothing reads `outline`, so it stays as it is

    spots = pl.DataFrame({"id": [1, 2, 3], "spot": [point_blob(1, 1), point_blob(3, 3), None], "outline": [b"x"] * 3})
    areas = pl.DataFrame({"region": ["ring", "isle"], "area": [ring_blob(5, OUTER, HOLE), ring_blob(5, ISLAND)]})
    read_from(result, 1, spots, tmp_path / "spots.parquet")
    read_from(result, 2, areas, tmp_path / "areas.parquet")
    run = RunFlow(result, tmp_path)
    assert run.frame(3).select("id", "outline", "region").rows() == [(1, b"x", "ring")]


def test_the_known_side_decides_what_the_other_file_holds():
    """Points in the universe make the unknown targets areas, whichever of the two is mapped first."""
    tools = [
        match(3, "Intersects", "SpatialObj", "Centroid"),
        yxdb(1),
        customers(2),
        tool(4, "CreatePoints", CREATE_POINTS),
    ]
    wires = [(1, "Output", 3, "Targets"), (2, "Output", 4, "Input"), (4, "Output", 3, "Universe")]
    assert "SHAPES = 'polygons'" in code_of(nodes_of(workflow(tools, *wires), 1)[1])


def test_a_wrong_guess_stops_on_the_real_file_and_names_what_it_holds(tmp_path: Path):
    """The committed synthetic file holds a point where Within needs polygons in the universe."""
    result = workflow(
        [
            customers(),
            tool(2, "CreatePoints", CREATE_POINTS),
            yxdb(3, str(SYNTHETIC_YXDB), id="Int32", opens="Time", outline="SpatialObj"),
            match(4, "Within", "Centroid", "outline"),
        ],
        (1, "Output", 2, "Input"),
        (2, "Output", 4, "Targets"),
        (3, "Output", 4, "Universe"),
    )
    run = RunFlow(result, tmp_path)
    assert not run.info.success
    assert "Column outline holds points, but SHAPES in this Polars code node is polygons" in run.errors


def with_universe_file(path: str) -> str:
    return match(3, "Within", "Centroid", "area").replace(
        '<Universe SpatialObj="area"/>',
        f'<Universe SpatialObj="area"><Passwords/><File>{path}</File></Universe>',
    )


def test_a_universe_named_as_a_file_gets_a_read_node(tmp_path: Path):
    """A wire Alteryx left on the Universe input is reported, and a second Targets wire is refused."""
    tools = [customers(), tool(2, "CreatePoints", CREATE_POINTS), with_universe_file("D:\\Maps\\areas.yxdb"), zones(4)]
    wires = [(1, "Output", 2, "Input"), (2, "Output", 3, "Targets")]
    result = workflow(tools, *wires)
    assert outcome(result, 3) == ("partial", "option_unsupported")
    assert says(result, 3, "comes from the file 'D:\\Maps\\areas.yxdb'")
    assert node_types(result, 3) == ["geo_spatial_match", "read", "polars_code"]
    areas = pl.DataFrame({"region": ["x"], "area": [ring_blob(5, NORTH[::-1])]})
    read_from(result, 3, areas, tmp_path / "areas.parquet")
    run = RunFlow(result, tmp_path)
    assert run.info.success, run.errors
    matched = run.flow.get_node(nodes_of(result, 3)[0].id).get_resulting_data().data_frame.lazy().collect()
    assert matched.select("customer", "region").rows() == [("p", "x")]

    stale = workflow(tools, *wires, (4, "Output", 3, "Universe"), (2, "Output", 3, "Targets"))
    node = nodes_of(stale, 3)[0]
    assert len(node.input_ids) == 1
    assert node.right_input_id == nodes_of(stale, 3)[2].id
    assert says(stale, 4, "was not carried over")


@pytest.mark.parametrize(
    ("path", "reason"),
    [("D:\\Maps\\areas.shp", "file_format"), ("odbc:DSN=maps;UID=me;PWD=secret.yxdb", "connection_string")],
)
def test_a_universe_file_the_import_cannot_read_is_refused(path: str, reason: str):
    result = workflow(
        [customers(), tool(2, "CreatePoints", CREATE_POINTS), with_universe_file(path)],
        (1, "Output", 2, "Input"),
        (2, "Output", 3, "Targets"),
    )
    assert outcome(result, 3) == ("placeholder", reason)
    assert says(result, 3, "Both outputs pass on the target rows.")
    assert "secret" not in result.model_dump_json()


# The names of new columns


def points_after(*between: str, wires: list[tuple[int, str, int, str]]) -> ConversionResult:
    return workflow([tool(2, "CreatePoints", CREATE_POINTS), *between], *wires)


def created(result: ConversionResult, tool_id: int) -> str:
    return nodes_of(result, tool_id)[0].setting_input.geo_create_points_input.output_column_name


CHAIN = [(1, "Output", 2, "Input"), (2, "Output", 3, "Input")]


def test_a_second_create_points_does_not_replace_the_first(tmp_path: Path):
    second = tool(3, "CreatePoints", '<Fields fieldX="x2" fieldY="y2"/><Mode>Double</Mode>')
    source = typed(1, ["lon", "lat", "x2", "y2"], [["1", "2", "3", "4"]])
    for tools in ([source, second], [second, source]):
        result = points_after(*tools, wires=CHAIN)
        assert created(result, 3) == "Centroid_1"
        assert outcome(result, 2) == ("converted", "converted")
        assert outcome(result, 3) == ("partial", "option_unsupported")
        assert says(result, 3, "already has a column 'Centroid', so the new one is called 'Centroid_1'")
    row = RunFlow(result, tmp_path).frame(3).row(0, named=True)
    assert (row["Centroid"], row["Centroid_1"]) == ({"x": 1.0, "y": 2.0}, {"x": 3.0, "y": 4.0})


def test_a_second_create_points_takes_the_name_a_later_tool_uses():
    """The match reads `Centroid2`, the name Alteryx gave it, so that is what it has to be called."""
    result = points_after(
        customers(),
        tool(3, "CreatePoints", CREATE_POINTS),
        zones(4),
        match(5, "Within", "Centroid2", "Shape"),
        wires=[*CHAIN, (3, "Output", 5, "Targets"), (4, "Output", 5, "Universe")],
    )
    assert created(result, 3) == "Centroid2"
    assert says(result, 3, "the name a later tool in this workflow uses")
    assert outcome(result, 5) == ("converted", "converted")


def test_a_name_that_differs_only_in_case_is_taken():
    """They are one name to Alteryx, also when another tool lies between."""
    source = typed(1, ["centroid", "lon", "lat"], [["x", "1", "2"]])
    result = workflow([source, passes(2), tool(3, "CreatePoints", CREATE_POINTS)], *CHAIN)
    assert (created(result, 3), outcome(result, 3)[0]) == ("Centroid_1", "partial")
    assert says(result, 3, "already has a column 'centroid', so the new one is called 'Centroid_1'")


def test_a_column_that_may_be_replaced_is_never_converted_silently():
    """A file without a cached schema can hold anything, a `Centroid` included."""
    unknown = points_after(tool(1, "DbFileInput", "<File>D:\\in.csv</File>"), wires=CHAIN[:1])
    assert (created(unknown, 2), outcome(unknown, 2)[0]) == ("Centroid", "partial")
    assert says(unknown, 2, "If it already has a column 'Centroid', that one is replaced.")
    for source in (
        typed(1, ["lon", "lat", "Centroid"], [["1", "2", "x"]]),
        tool(1, "DbFileInput", "<File>D:\\in.csv</File>", dict.fromkeys(("lon", "lat", "Centroid"), "V_String")),
    ):
        known = points_after(source, wires=CHAIN[:1])
        assert (created(known, 2), outcome(known, 2)[0]) == ("Centroid_1", "partial")


@pytest.mark.parametrize(
    ("rows", "text"),
    [
        ([["4.9", "95"]], "coordinate off the map"),
        ([["4.9", None], ["5", "52"]], "coordinate off the map"),
        ([["4.9", "north"]], "Column 'lat' is text"),
    ],
)
def test_coordinates_the_import_cannot_vouch_for_make_create_points_partial(rows: list, text: str):
    result = points_after(typed(1, ["lon", "lat"], rows), wires=CHAIN[:1])
    assert outcome(result, 2) == ("partial", "option_unsupported")
    assert says(result, 2, text)


@pytest.mark.parametrize(
    ("config", "reason", "text"),
    [
        ('<Fields fieldX="lon"/><Mode>Double</Mode>', "mapper_refused", "does not name its longitude and latitude"),
        ('<Fields fieldX="lon" fieldY="lat"/><Mode>Integer</Mode>', "option_unsupported", "as 'Integer'"),
        ('<Fields fieldX="lon" fieldY="lat"/>', "option_unsupported", "(not stated)"),
        ('<Fields fieldX="lon" fieldY="north"/><Mode>Double</Mode>', "mapper_refused", "'north' do not reach"),
    ],
)
def test_create_points_it_cannot_read_becomes_a_placeholder(config: str, reason: str, text: str):
    result = workflow([customers(), tool(2, "CreatePoints", config)], (1, "Output", 2, "Input"))
    assert outcome(result, 2) == ("placeholder", reason)
    assert says(result, 2, text)


def test_a_setting_the_import_does_not_know_is_named():
    config = f"{CREATE_POINTS}<Projection>EPSG:28992</Projection>"
    result = workflow([customers(), tool(2, "CreatePoints", config)], (1, "Output", 2, "Input"))
    assert outcome(result, 2) == ("partial", "option_unsupported")
    assert says(result, 2, "settings Flowfile does not read: Projection.")


# Following a shape through other tools


def two_points_joined(*fields: str, target: str) -> ConversionResult:
    """Two streams of points joined on `customer`, then matched on the column *target*; consumer first."""
    keys = "".join(f'<JoinInfo connection="{side}"><Field field="customer"/></JoinInfo>' for side in ("Left", "Right"))
    selection = f"<SelectFields>{''.join(fields)}</SelectFields>"
    join = tool(
        5,
        "Join",
        f'{keys}<SelectConfiguration><Configuration outputConnection="Join">{selection}</Configuration>'
        "</SelectConfiguration>",
    )
    return workflow(
        [
            match(7, "Within", target, "Shape"),
            customers(1),
            customers(2),
            tool(3, "CreatePoints", CREATE_POINTS),
            tool(4, "CreatePoints", CREATE_POINTS),
            join,
            zones(6),
        ],
        (1, "Output", 3, "Input"),
        (2, "Output", 4, "Input"),
        (3, "Output", 5, "Left"),
        (4, "Output", 5, "Right"),
        (5, "Join", 7, "Targets"),
        (6, "Output", 7, "Universe"),
    )


@pytest.mark.parametrize("target", ["Centroid", "Right_Centroid", "home"])
def test_a_shape_is_followed_through_a_join(target: str):
    """By its own name, by Alteryx's prefix and by a rename in the Join's own field list."""
    rename = selected("Right_Centroid", "home") if target == "home" else selected("Right_Centroid")
    result = two_points_joined(rename, selected("*Unknown"), target=target)
    assert not says(result, 7, "could not follow column")


def test_a_shape_the_import_loses_makes_the_match_partial():
    """A Transpose rebuilds the columns, so nothing says what `Centroid` holds behind it."""
    result = workflow(
        [
            customers(),
            tool(2, "CreatePoints", CREATE_POINTS),
            tool(3, "Transpose", '<KeyFields><Field field="Centroid"/></KeyFields><DataFields/>'),
            zones(4),
            match(5, "Within", "Centroid", "Shape"),
        ],
        *CHAIN,
        (3, "Output", 5, "Targets"),
        (4, "Output", 5, "Universe"),
    )
    assert outcome(result, 5) == ("partial", "option_unsupported")
    assert says(result, 5, "could not follow column 'Centroid' back")


def test_renames_and_row_tools_do_not_lose_a_shape(tmp_path: Path):
    summarize = (
        '<SummarizeFields><SummarizeField field="place" action="GroupBy" rename="place"/>'
        '<SummarizeField field="customer" action="Count" rename="n"/></SummarizeFields>'
    )
    result = workflow(
        [
            typed(1, ["customer", "at"], [["p", point_text(4.95, 52.35)], ["p2", point_text(4.95, 52.35)]]),
            tool(2, "AlteryxSelect", f"<SelectFields>{selected('at', 'place')}{selected('*Unknown')}</SelectFields>"),
            tool(3, "Sort", '<SortInfo><Field field="customer" order="Ascending"/></SortInfo>'),
            tool(4, "Summarize", summarize),
            zones(5),
            match(6, "Within", "place", "Shape"),
        ],
        (1, "Output", 2, "Input"),
        (2, "Output", 3, "Input"),
        (3, "Output", 4, "Input"),
        (4, "Output", 6, "Targets"),
        (5, "Output", 6, "Universe"),
    )
    assert outcome(result, 1) == ("converted", "converted")
    assert not says(result, 6, "could not follow column")
    assert RunFlow(result, tmp_path).frame(6).select("n", "zone").rows() == [(2, "north")]


def test_a_shape_a_select_hands_on_unlisted_is_not_refused():
    """The Select lists two columns of a file without a cached schema and passes the point on by `*Unknown`."""
    select = f"<SelectFields>{selected('lon')}{selected('lat')}{selected('*Unknown')}</SelectFields>"
    result = workflow(
        [
            tool(1, "DbFileInput", "<File>D:\\in.csv</File>"),
            tool(2, "CreatePoints", CREATE_POINTS),
            tool(3, "AlteryxSelect", select),
            zones(4),
            match(5, "Within", "Centroid", "Shape"),
        ],
        *CHAIN,
        (3, "Output", 5, "Targets"),
        (4, "Output", 5, "Universe"),
    )
    assert outcome(result, 5) == ("partial", "option_unsupported")
    assert node_types(result, 5) == ["geo_spatial_match"]


@pytest.mark.parametrize("is_mapped_first", [True, False])
def test_a_select_does_not_vouch_for_columns_it_only_hands_on(is_mapped_first: bool):
    """Neither a clash nor a missing column can be told from the fields it lists; it can also come before its source."""
    source = typed(1, ["zone", "lon", "lat"], [["home", "4.95", "52.35"]])
    file = tool(1, "DbFileInput", "<File>D:\\in.csv</File>")
    rename = tool(2, "AlteryxSelect", f"<SelectFields>{selected('id', 'key')}{selected('*Unknown')}</SelectFields>")
    tools = [
        rename,
        source if is_mapped_first else file,
        tool(3, "CreatePoints", CREATE_POINTS),
        zones(4),
        match(5, "Within", "Centroid", "Shape"),
    ]
    order = [2, 3, 0, 1] if not is_mapped_first else [0, 1, 2, 3]
    wires = [(1, "Output", 3, "Input"), (3, "Output", 2, "Input"), (2, "Output", 5, "Targets")]
    result = workflow([*(tools[index] for index in order), tools[4]], *wires, (4, "Output", 5, "Universe"))
    assert outcome(result, 5) == ("partial", "option_unsupported")
    assert says(result, 5, "does not know every column here")
    behind = workflow([file, rename, tools[2]], *CHAIN)
    assert outcome(behind, 3) == ("partial", "option_unsupported")
    assert node_types(behind, 3) == ["geo_create_points"]


def test_a_very_long_chain_and_a_loop_of_wires_still_convert():
    last = 400
    chain = [tool(number, "CreatePoints", CREATE_POINTS) for number in range(2, last)]
    wires = [(number, "Output", number + 1, "Input") for number in range(1, last - 1)]
    names = [created(workflow([customers(), *chain], *wires), number) for number in (2, 3, 4)]
    assert names == ["Centroid", "Centroid_1", "Centroid_2"]
    loop = workflow([chain[0], chain[1]], (2, "Output", 3, "Input"), (3, "Output", 2, "Input"))
    assert outcome(loop, 2)[0] == "partial"


@pytest.mark.parametrize("is_far_one_first", [True, False])
def test_a_far_reader_does_not_spoil_what_a_near_one_finds(is_far_one_first: bool):
    """The order of the tools in the file decides which column is followed first."""
    near, far = 20, 70
    readers = [info(near, "AreaMi"), buffer(far, "1", "Shape")]
    between = [passes(number) for number in range(2, far) if number != near]
    wires = [(number, "Output", number + 1, "Input") for number in range(1, far)]
    result = workflow([*(readers[::-1] if is_far_one_first else readers), zones(1), *between], *wires)
    alone = workflow([readers[0], zones(1), *between[: near - 2]], *wires[: near - 1])
    assert node_types(result, 1) == node_types(alone, 1)
    assert node_types(result, near) == node_types(alone, near)
    assert report_row(result, near).messages == report_row(alone, near).messages


def test_a_shape_is_followed_through_a_chain_of_any_length():
    def buffered(length: int) -> ConversionResult:
        between = [passes(number) for number in range(2, length)]
        wires = [(number, "Output", number + 1, "Input") for number in range(1, length)]
        return workflow([buffer(length, "1"), zones(1), *between], *wires)

    long, short = buffered(300), buffered(3)
    assert node_types(long, 1) == node_types(short, 1) == ["manual_input", "polars_code"]
    assert report_row(long, 300).messages == report_row(short, 3).messages


def test_the_kind_of_a_far_shape_does_not_depend_on_the_order_of_the_tools():
    """Every buffer goes around the one before it, so the kind of the last is known through all the others."""
    names = ["Shape", *(f"B{number}" for number in range(2, 72))]
    chain = [buffer(number, "1", names[number - 2], **{names[number - 1]: "SpatialObj"}) for number in range(2, 72)]
    wires = [(number, "Output", number + 1, "Input") for number in range(1, 71)]
    forward, backward = workflow([zones(1), *chain], *wires), workflow([*reversed(chain), zones(1)], *wires)
    for number in range(1, 72):
        assert report_row(forward, number).messages == report_row(backward, number).messages
        assert node_types(forward, number) == node_types(backward, number)


def test_branches_that_meet_again_do_not_double_the_work():
    """Two buffers of one shape meet in a Union, forty times in a row: 2 ** 40 ways back to the source."""
    tools, wires, last, column = [zones(1)], [], 1, "Shape"
    for number in range(2, 122, 3):
        tools += [buffer(number + side, str(side + 1), column, B="SpatialObj") for side in (0, 1)]
        tools.append(union(number + 2))
        wires += [(last, "Output", number + side, "Input") for side in (0, 1)]
        wires += [(number + side, "Output", number + 2, "Input") for side in (0, 1)]
        last, column = number + 2, "B" if number == 2 else f"B_{(number - 2) // 3}"
    result = workflow(tools[::-1], *wires)
    assert "geo_buffer" in node_types(result, 119)


def test_what_leaves_one_side_of_a_join_does_not_depend_on_the_other():
    """The left output holds the columns of the left input alone, which are all known."""
    select = f"<SelectFields>{selected('zone')}{selected('*Unknown')}</SelectFields>"
    keys = "".join(f'<JoinInfo connection="{side}"><Field field="zone"/></JoinInfo>' for side in ("Left", "Right"))
    fields = selected("zone", "area") + selected("Shape", keep=False) + selected("*Unknown")
    result = workflow(
        [
            zones(1),
            tool(2, "Mystery"),
            tool(3, "AlteryxSelect", select),
            tool(4, "Join", keys),
            customers(5),
            tool(6, "CreatePoints", CREATE_POINTS),
            match(7, "Contains", "Shape", "Centroid", fields),
        ],
        (1, "Output", 4, "Left"),
        (2, "Output", 3, "Input"),
        (3, "Output", 4, "Right"),
        (4, "Left", 7, "Targets"),
        (5, "Output", 6, "Input"),
        (6, "Output", 7, "Universe"),
    )
    assert node_types(result, 7) == ["geo_spatial_match", "select"]
    assert not says(result, 7, "The field selection was not converted")


def test_buffers_in_a_loop_or_a_long_chain_still_convert():
    """What a Buffer holds depends on what it is drawn around, which is another Buffer here."""
    both = [buffer(1, "1", "Buffer"), buffer(2, "1", "Buffer")]
    loop = workflow(both, (1, "Output", 2, "Input"), (2, "Output", 1, "Input"))
    assert outcome(loop, 1)[0] == "partial"
    names = ["Shape", "Buffer", *(f"Buffer_{number}" for number in range(1, 200))]
    chain = [buffer(number, "1", names[number - 2]) for number in range(2, 200)]
    wires = [(number, "Output", number + 1, "Input") for number in range(1, 199)]
    result = workflow([*reversed(chain), zones(1)], *wires)
    assert nodes_of(result, 199)[0].setting_input.geo_buffer_input.output_column_name.startswith("Buffer")


JOIN_KEYS = "".join(
    f'<JoinInfo connection="{side}"><Field field="customer"/></JoinInfo>' for side in ("Left", "Right")
)


def two_shapes_side_by_side(name: str, fields: str, *behind: str, wires: tuple, right: str = "") -> ConversionResult:
    """Points of customers beside *right*, by default other points of theirs, in tool 5: a Join or an Append Fields."""
    is_join = name == "Join"
    first, second, out = ("Left", "Right", "Join") if is_join else ("Targets", "Source", "Output")
    selection = (
        f'<SelectConfiguration><Configuration outputConnection="{out}"><SelectFields>{fields}</SelectFields>'
        "</Configuration></SelectConfiguration><CartesianMode>Allow</CartesianMode>"
    )
    shop = typed(3, ["customer", "Centroid"], [[key, point_text(5.12, 52.09)] for key in "pqr"])
    return workflow(
        [
            *behind,
            customers(1),
            tool(2, "CreatePoints", CREATE_POINTS),
            right or shop,
            tool(5, name, (JOIN_KEYS if is_join else "") + selection),
        ],
        (1, "Output", 2, "Input"),
        (2, "Output", 5, first),
        (3, "Output", 5, second),
        *((5, out, *wire) for wire in wires),
    )


@pytest.mark.parametrize(
    ("name", "fields", "read"),
    [
        ("Join", selected("*Unknown"), "Right_Centroid"),
        ("Join", "", "Right_Centroid"),
        ("Join", selected("Right_Centroid", "Store") + selected("*Unknown"), "Store"),
        ("AppendFields", selected("*Unknown"), "Source_Centroid"),
        ("AppendFields", selected("Source_Centroid", "Store") + selected("*Unknown"), "Store"),
    ],
)
def test_the_second_of_two_shapes_has_its_alteryx_name(tmp_path: Path, name: str, fields: str, read: str):
    """The Distance is mapped before the join and reads a name Flowfile's join does not give by itself."""
    result = two_shapes_side_by_side(name, fields, distance(6, "Centroid", read), wires=((6, "Input"),))
    assert outcome(result, 3) == ("converted", "converted")
    assert not says(result, 6, "could not follow")
    frame = RunFlow(result, tmp_path).frame(6)
    assert read in frame.columns
    nearby = frame.filter(pl.col("customer") == "r")["DistanceMiles"].to_list()
    assert nearby == [pytest.approx(1.096991, rel=1e-6)] * (1 if name == "Join" else 3)


def test_a_join_behind_inputs_it_does_not_know_still_gives_the_name(tmp_path: Path):
    """Its own selection is refused there, and the points in the file on its right are geometry all the same."""
    result = two_shapes_side_by_side(
        "Join",
        selected("Centroid", keep=False) + selected("Right_Centroid", "Centroid") + selected("*Unknown"),
        distance(6, "Centroid", "Centroid"),
        wires=((6, "Input"),),
        right=yxdb(3),
    )
    assert says(result, 5, "were not converted because")
    shop = pl.DataFrame({"customer": ["p"], "Centroid": [point_blob(5.12, 52.09)]})
    read_from(result, 3, shop, tmp_path / "shop.parquet")
    frame = RunFlow(result, tmp_path).frame(6)
    assert frame["Centroid"].to_list() == [{"x": 5.12, "y": 52.09}]


@pytest.mark.parametrize("name", ["Join", "AppendFields"])
def test_the_right_shape_can_take_the_name_of_the_left_one(tmp_path: Path, name: str):
    """The selection drops the left `Centroid` and calls the right one that."""
    prefix = "Right" if name == "Join" else "Source"
    fields = selected("Centroid", keep=False) + selected(f"{prefix}_Centroid", "Centroid") + selected("*Unknown")
    areas = typed(3, ["customer", "Centroid"], [["p", polygon_text(NORTH)]])
    result = two_shapes_side_by_side(
        name,
        fields,
        info(6, "RectXY", column="Centroid"),
        tool(7, "CreatePoints", CREATE_POINTS),
        wires=((6, "Input"), (7, "Input")),
        right=areas,
    )
    assert says(result, 3, "holds polygons as text")
    assert created(result, 7) == "Centroid_1"
    assert says(result, 7, "already has a column 'Centroid'")
    assert RunFlow(result, tmp_path).frame(6)["BR_Left"].unique().to_list() == [4.9]


def test_a_later_tool_names_the_universe_column_of_a_match(tmp_path: Path):
    result = workflow(
        [
            zones(1),
            zones(2),
            match(3, "Intersects", "Shape", "Shape"),
            info(4, "RectXY", column="Universe_Shape"),
        ],
        (1, "Output", 3, "Targets"),
        (2, "Output", 3, "Universe"),
        (3, "Matched", 4, "Input"),
    )
    assert outcome(result, 4)[0] == "converted"
    assert RunFlow(result, tmp_path).frame(4).columns[:4] == ["zone", "Shape", "zone_right", "Universe_Shape"]


def test_a_select_does_not_turn_a_shape_into_text(tmp_path: Path):
    typed_field = '<SelectField field="Centroid" selected="True" rename="spot" type="V_String" size="200"/>'
    select = f"<SelectFields>{typed_field}{selected('*Unknown')}</SelectFields>"
    result = points_after(customers(), tool(3, "AlteryxSelect", select), wires=CHAIN)
    assert outcome(result, 3) == ("partial", "option_unsupported")
    assert says(result, 3, "Column 'Centroid' stays a geometry column")
    assert RunFlow(result, tmp_path).frame(3)["spot"].to_list()[0] == {"x": 4.95, "y": 52.35}


def test_an_expression_can_test_whether_a_shape_is_missing(tmp_path: Path):
    def formula(tool_id: int, expression: str) -> str:
        assignment = f'<FormulaField expression="{expression}" field="found" size="1" type="Bool"/>'
        return tool(tool_id, "Formula", f"<FormulaFields>{assignment}</FormulaFields>")

    fields = '<Fields><Field name="Shape" selected="True"/><Field name="*Unknown" selected="False"/></Fields>'
    multi = f"<FieldType>Text</FieldType>{fields}<Expression>Uppercase([_CurrentField_])</Expression>"
    source = typed(1, ["zone", "Shape"], [["north", polygon_text(NORTH)], ["none", None]])
    tools = [
        source,
        info(2, "RectXY"),
        tool(3, "Filter", "<Expression>!IsEmpty([Shape])</Expression><Mode>Custom</Mode>"),
        formula(4, "IsEmpty([Shape]) OR IsNull([Shape])"),
    ]
    wires = [(1, "Output", number, "Input") for number in range(2, 7)]
    result = workflow(tools, *wires[:3])
    assert [outcome(result, number) for number in (3, 4)] == [("converted", "converted")] * 2
    run = RunFlow(result, tmp_path)
    assert run.frame(3)["zone"].to_list() == ["north"]
    assert run.frame(4)["found"].to_list() == [False, True]

    result = workflow([*tools[:2], formula(5, "Length([Shape])"), tool(6, "MultiFieldFormula", multi)], *wires)
    for number in (5, 6):
        assert outcome(result, number) == ("partial", "option_unsupported")
        assert says(result, number, "reads column 'Shape', which holds shapes")


# Shape columns that meet in a Union


def test_a_union_pulls_the_other_source_along(tmp_path: Path):
    """The match reads one stream of a Union: the points typed into the other one have to become geometry too."""
    result = workflow(
        [
            customers(),
            tool(2, "CreatePoints", CREATE_POINTS),
            typed(3, ["customer", "Centroid"], [["s", point_text(5.1, 52.1)]]),
            union(4),
            zones(5),
            match(6, "Within", "Centroid", "Shape"),
        ],
        (1, "Output", 2, "Input"),
        (2, "Output", 4, "Input"),
        (3, "Output", 4, "Input"),
        (4, "Output", 6, "Targets"),
        (5, "Output", 6, "Universe"),
    )
    assert outcome(result, 4) == ("converted", "converted")
    assert not says(result, 6, "could not follow column")
    found = RunFlow(result, tmp_path).frame(6).select("customer", "zone").rows()
    assert sorted(found) == [("p", "north"), ("r", "south"), ("s", "south")]


def test_a_shape_renamed_by_a_summarize_is_followed_into_a_union(tmp_path: Path):
    def grouped(column: str, name: str) -> str:
        field = f'<SummarizeField field="{column}" action="GroupBy" rename="{name}"/>'
        return tool(2, "Summarize", f"<SummarizeFields>{field}</SummarizeFields>")

    wires = [(1, "Output", 2, "Input"), (1, "Output", 3, "Input"), (2, "Output", 4, "Input"), (5, "Output", 4, "Input")]
    result = workflow([zones(1), grouped("Shape", "Area"), info(3, "AreaMi"), union(4), zones(5, "Area")], *wires)
    assert outcome(result, 4) == ("converted", "converted")
    assert says(result, 5, "'Area' holds polygons as text")
    assert RunFlow(result, tmp_path).frame(4)["Area"].null_count() == 0

    points_ = workflow(
        [customers(6), tool(1, "CreatePoints", CREATE_POINTS), grouped("Centroid", "Spot"), union(4), zones(5, "Spot")],
        (6, "Output", 1, "Input"),
        *wires[:1],
        *wires[2:],
    )
    assert outcome(points_, 4) == ("partial", "option_unsupported")
    assert says(points_, 4, "'Spot' reaches this Union as points and as single polygons")


def test_a_union_of_two_kinds_of_shape_is_flagged_and_stops(tmp_path: Path):
    result = workflow(
        [
            customers(),
            tool(2, "CreatePoints", CREATE_POINTS),
            zones(3, "Centroid"),
            union(4),
        ],
        (1, "Output", 2, "Input"),
        (2, "Output", 4, "Input"),
        (3, "Output", 4, "Input"),
    )
    assert outcome(result, 4) == ("partial", "option_unsupported")
    assert says(result, 4, "reaches this Union as points and as single polygons. Flowfile cannot stack them")
    assert not RunFlow(result, tmp_path).info.success


@pytest.mark.parametrize(
    ("other", "text"),
    [
        (yxdb(3, zone="V_String", Shape="SpatialObj"), "as polygons of several parts and as single polygons"),
        (tool(3, "DbFileInput", "<File>D:\\in.csv</File>"), "could not follow column 'Shape' back on every wire"),
    ],
)
def test_a_union_says_what_it_cannot_stack(other: str, text: str):
    result = workflow(
        [
            zones(1),
            customers(2),
            other,
            union(4),
            tool(5, "CreatePoints", CREATE_POINTS),
            match(6, "Within", "Centroid", "Shape"),
        ],
        (1, "Output", 4, "Input"),
        (3, "Output", 4, "Input"),
        (2, "Output", 5, "Input"),
        (5, "Output", 6, "Targets"),
        (4, "Output", 6, "Universe"),
    )
    assert outcome(result, 4) == ("partial", "option_unsupported")
    assert says(result, 4, text)


# Shapes nobody can read, and shapes nobody asks for


@pytest.mark.parametrize("name", ["TextInput", "MapInput"])
def test_a_column_of_points_and_polygons_stays_text(name: str):
    mixed = typed(1, ["id", "Shape"], [["1", point_text(1, 2)], ["2", polygon_text(NORTH)]], name=name)
    result = workflow(
        [mixed, customers(2), tool(3, "CreatePoints", CREATE_POINTS), match(4, "Within", "Centroid", "Shape")],
        (2, "Output", 3, "Input"),
        (3, "Output", 4, "Targets"),
        (1, "Output", 4, "Universe"),
    )
    assert outcome(result, 1) == ("partial", "option_unsupported")
    assert says(result, 1, "Column 'Shape' does not hold only points or only polygons")
    assert len([message for message in report_row(result, 1).messages if "geometry column" in message]) == 1
    assert node_types(result, 1) == ["manual_input"]
    assert outcome(result, 4) == ("placeholder", "option_unsupported")
    assert says(result, 4, "this tool has no geometry to read")


def test_shapes_without_a_spatial_tool_stay_as_they_were():
    """A refused Spatial Match does not count: its placeholder reads nothing."""
    result = workflow(
        [
            zones(1),
            yxdb(2, id="Int32", SpatialObj="SpatialObj"),
            match(3, "Custom DE-9IM Relation", "Shape", "SpatialObj"),
            typed(4, ["Shape"], [[point_text(1, 2)]], name="MapInput"),
        ],
        (1, "Output", 3, "Targets"),
        (2, "Output", 3, "Universe"),
    )
    assert [node_types(result, tool_id) for tool_id in (1, 2, 4)] == [["manual_input"], ["read"], ["manual_input"]]
    assert outcome(result, 3) == ("placeholder", "option_unsupported")
    assert says(result, 3, "The match type 'Custom DE-9IM Relation' has no Flowfile equivalent.")
    assert says(result, 4, "They are not a geometry column")


# Spatial Match: inputs, outputs and fields


def matched_on_zones(
    *extra: str,
    method: str = "Within",
    fields: str = "",
    wires: tuple = (),
    zone: str | None = None,
    **cached: str,
) -> ConversionResult:
    """Customers matched with zones that have a `customer` column too, unless *zone* is another source."""
    owned = typed(3, ["customer", "Shape"], [["north", polygon_text(NORTH)], ["south", polygon_text(SOUTH)]])
    return workflow(
        [
            customers(),
            tool(2, "CreatePoints", CREATE_POINTS),
            zone or owned,
            match(4, method, "Centroid", "Shape", fields, **cached),
            *extra,
        ],
        (1, "Output", 2, "Input"),
        (2, "Output", 4, "Targets"),
        (3, "Output", 4, "Universe"),
        *wires,
    )


def test_a_name_both_inputs_have_is_partial_when_the_workflow_does_not_show_alteryx_name():
    result = matched_on_zones()
    assert outcome(result, 4) == ("partial", "option_unsupported")
    assert says(result, 4, "Flowfile calls the universe's 'customer_right'; Alteryx uses another name")
    assert node_types(result, 4) == ["geo_spatial_match"]


def test_a_clash_behind_a_select_that_does_not_list_the_column_is_seen():
    """`*Unknown` hands `customer` on, so it is one of the columns leaving the Select."""
    result = workflow(
        [
            customers(),
            tool(2, "CreatePoints", CREATE_POINTS),
            tool(3, "AlteryxSelect", f"<SelectFields>{selected('lon', 'x')}{selected('*Unknown')}</SelectFields>"),
            typed(4, ["customer", "Shape"], [["north", polygon_text(NORTH)]]),
            match(5, "Within", "Centroid", "Shape"),
        ],
        *CHAIN,
        (3, "Output", 5, "Targets"),
        (4, "Output", 5, "Universe"),
    )
    assert says(result, 5, "Flowfile calls the universe's 'customer_right'")


@pytest.mark.parametrize(
    ("fields", "cached", "name"),
    [
        (selected("Universe_customer") + selected("*Unknown"), {}, "Universe_customer"),
        (selected("Universe_customer", "owner") + selected("*Unknown"), {}, "owner"),
        ("", {"customer": "V_String", "U_customer": "V_String", "lon": "Double"}, "U_customer"),
    ],
)
def test_a_name_both_inputs_have_takes_alteryx_name(tmp_path: Path, fields: str, cached: dict, name: str):
    """From the field list, from a rename there, and from the cached schema of the tool."""
    result = matched_on_zones(fields=fields, **cached)
    assert outcome(result, 4) == ("converted", "converted")
    frame = RunFlow(result, tmp_path).frame(4)
    assert frame.columns == ["customer", "lon", "lat", "Centroid", name, "Shape"]
    assert sorted(frame.select("customer", name).rows()) == [("p", "north"), ("r", "south")]


@pytest.mark.parametrize(
    ("fields", "text"),
    [
        (selected("depot") + selected("*Unknown"), "the selected field 'depot' does not match a column"),
        (selected("lon") + selected("*Unknown", keep=False), "drops every field it does not list"),
        (selected("lon", "lat") + selected("*Unknown"), "it gives two fields one name"),
    ],
)
def test_a_field_selection_it_cannot_follow_keeps_every_column(tmp_path: Path, fields: str, text: str):
    result = matched_on_zones(fields=fields, zone=zones(3))
    assert outcome(result, 4) == ("partial", "option_unsupported")
    assert says(result, 4, text)
    assert RunFlow(result, tmp_path).frame(4).columns == ["customer", "lon", "lat", "Centroid", "zone", "Shape"]


def test_a_selection_changes_types_and_the_order(tmp_path: Path):
    def field(name: str, alteryx_type: str) -> str:
        return f'<SelectField field="{name}" selected="True" type="{alteryx_type}" size="10"/>'

    fields = field("lon", "V_String") + field("lat", "Int32")
    result = matched_on_zones(zone=zones(3), fields=fields + selected("*Unknown"))
    assert outcome(result, 4) == ("converted", "converted")
    row = RunFlow(result, tmp_path).frame(4).sort("customer").row(0, named=True)
    assert (row["lon"], row["lat"]) == ("4.95", 52)

    ordered = selected("Shape") + selected("zone") + selected("*Unknown") + selected("customer")
    result = matched_on_zones(zone=zones(3), fields=ordered)
    assert node_types(result, 4) == ["geo_spatial_match"]
    tools = [customers(), tool(2, "CreatePoints", CREATE_POINTS), zones(3)]
    moved = match(4, "Within", "Centroid", "Shape", ordered).replace(
        "<SelectFields>", '<OrderChanged value="True"/><SelectFields>'
    )
    wires = [(1, "Output", 2, "Input"), (2, "Output", 4, "Targets"), (3, "Output", 4, "Universe")]
    result = workflow([*tools, moved], *wires)
    assert outcome(result, 4) == ("converted", "converted")
    assert RunFlow(result, tmp_path).frame(4).columns == ["Shape", "zone", "lon", "lat", "Centroid", "customer"]


def test_a_type_a_selection_cannot_change_is_reported(tmp_path: Path):
    fields = (
        '<SelectField field="Shape" selected="True" type="V_String" size="10"/>'
        '<SelectField field="zone" selected="True" type="Blob" size="10"/>'
    )
    result = matched_on_zones(zone=zones(3), fields=fields + selected("*Unknown"))
    assert outcome(result, 4) == ("partial", "option_unsupported")
    assert says(result, 4, "Column 'Shape' stays a geometry column")
    assert says(result, 4, "no Flowfile equivalent and were left unchanged: zone (Blob).")
    assert RunFlow(result, tmp_path).frame(4).height == 2


def test_names_both_inputs_have_share_one_sentence_behind_the_other_differences():
    shared = typed(3, ["customer", "lon", "lat", "Shape"], [["x", "1", "2", polygon_text(NORTH)]])
    messages = report_row(matched_on_zones(zone=shared), 4).messages
    assert "border" in messages[0]
    assert messages[1].startswith("Both inputs have 'customer', 'lon' and 'lat'. Flowfile adds _right")
    assert len(messages) == 2


def test_names_that_differ_in_case_are_reported():
    other = typed(3, ["Customer", "Shape"], [["x", polygon_text(NORTH)]])
    result = matched_on_zones(zone=other)
    assert says(result, 4, "The inputs have 'customer' and 'Customer', which are one name to Alteryx.")
    assert outcome(result, 4)[0] == "partial"


def test_a_clash_the_node_would_refuse_is_a_placeholder():
    other = typed(3, ["customer", "customer_right", "Shape"], [["x", "y", polygon_text(NORTH)]])
    result = matched_on_zones(zone=other)
    assert outcome(result, 4) == ("placeholder", "option_unsupported")
    assert says(result, 4, '"customer_right" is taken too')


def test_unknown_columns_make_a_match_partial():
    result = matched_on_zones(zone=yxdb(3), fields=selected("zone") + selected("*Unknown"))
    assert outcome(result, 4) == ("partial", "option_unsupported")
    assert says(result, 4, "The import does not know every column here.")
    assert says(result, 4, "The field selection was not converted because it does not know which input")


@pytest.mark.parametrize(
    ("wire", "anchor"), [((2, "Output", 4, "Targets"), "Universe"), ((3, "Output", 4, "Universe"), "Targets")]
)
def test_a_match_without_one_of_its_inputs_is_a_placeholder(wire: tuple, anchor: str):
    result = workflow(
        [customers(), tool(2, "CreatePoints", CREATE_POINTS), zones(), match(4, "Within", "Centroid", "Shape")],
        (1, "Output", 2, "Input"),
        wire,
    )
    assert outcome(result, 4) == ("placeholder", "mapper_refused")
    assert says(result, 4, f"Nothing is connected to this tool's {anchor} input.")


@pytest.mark.parametrize(("target", "text"), [("", "does not name its spatial fields"), ("where", "do not reach")])
def test_a_match_on_a_column_that_is_not_there_is_a_placeholder(target: str, text: str):
    result = workflow(
        [customers(), zones(), match(4, "Within", target, "Shape")],
        (1, "Output", 4, "Targets"),
        (3, "Output", 4, "Universe"),
    )
    assert outcome(result, 4) == ("placeholder", "mapper_refused")
    assert says(result, 4, text)


def test_an_output_flowfile_does_not_have_is_dropped_and_reported():
    result = matched_on_zones(passes(5), wires=((4, "Leftovers", 5, "Input"),))
    text = "The 'Leftovers' output of ToolID 4 has no Flowfile equivalent"
    assert says(result, 4, text) and says(result, 5, text)
    assert nodes_of(result, 5)[0].input_ids == []


@pytest.mark.parametrize(
    ("method", "text"),
    [
        ("Within", "sticks out by up to 0.01%"),
        ("Contains", "sticks out by up to 0.01%"),
        ("Intersects", "polygons that only share a border"),
    ],
)
def test_areas_against_areas_are_partial(method: str, text: str):
    result = workflow(
        [zones(1), zones(2, "Area"), match(3, method, "Shape", "Area")],
        (1, "Output", 3, "Targets"),
        (2, "Output", 3, "Universe"),
    )
    assert outcome(result, 3)[0] == "partial"
    assert says(result, 3, text)


def test_points_against_points_are_partial():
    result = workflow(
        [
            typed(1, ["at"], [[point_text(1, 2)]]),
            typed(2, ["there"], [[point_text(1, 2)]]),
            match(3, "Touches or Intersects", "at", "there"),
        ],
        (1, "Output", 3, "Targets"),
        (2, "Output", 3, "Universe"),
    )
    assert outcome(result, 3) == ("partial", "option_unsupported")
    assert says(result, 3, "how it matches points with points")


# The measuring tools; their expected numbers are worked out in plain Python, not by GeoPolars

MILE = 1609.344
SHOPS = [["a", "4.90", "52.37"], ["b", "5.12", "52.09"], ["c", None, None]]


def shops(tool_id: int = 1) -> str:
    return typed(tool_id, ["shop", "lon", "lat"], SHOPS)


def trade_area(tool_id: int, radii: str, column: str = "Centroid", units: str = "Miles", keep: str = "True") -> str:
    config = (
        f'<SpatialObj field="{column}" includeOut="{keep}"/><Units units="{units}" noOverlap="False"/>'
        f'<Radius_FromField value="False"/><Radii>{radii}</Radii>'
    )
    return tool(tool_id, "TradeArea", config)


def buffer(tool_id: int, size: str, column: str = "Shape", units: str = "Miles", keep: str = "True", **cached) -> str:
    config = (
        f'<SpatialObjectField>{column}</SpatialObjectField><IncludeSourceInOutput value="{keep}"/>'
        f'<GeneralizeToOnePercent value="True"/><BufferSizeSource>SpecificValue</BufferSizeSource>'
        f"<BufferSizeSpecificValue>{size}</BufferSizeSpecificValue><Units>{units}</Units>"
    )
    return tool(tool_id, "Buffer", config, cached)


def info(tool_id: int, *items: str, column: str = "Shape", **cached: str) -> str:
    asked = "".join(f'<Item name="{item}"/>' for item in items)
    return tool(tool_id, "SpatialInfo", f'<SpatialObj field="{column}"/><SelectedItems>{asked}</SelectedItems>', cached)


def distance(tool_id: int, start: str, end: str, units: str = "Miles", *on: str) -> str:
    """*on* are the settings that are ticked beside the distance itself."""
    ticked = "".join(f'<{setting} value="{setting in on}"/>' for setting in DISTANCE_SETTINGS)
    config = (
        f'<OutputDistance value="True"/>{ticked}<SpatialObjSource>{start}</SpatialObjSource>'
        f'<SpatialObjDest>{end}</SpatialObjDest><DriveTimeDataSet>Latest</DriveTimeDataSet><AllowReverseRoute value="True"/>'
        f'<MaxDriveTime value="30"/><DriveDistanceOnly value="False"/><IsMetric value="False"/>'
        f"<OutputUnits>{units}</OutputUnits>"
    )
    return tool(tool_id, "Distance", config)


DISTANCE_SETTINGS = (
    "ReturnNearest",
    "DistToInsideEdge",
    "OutputDriveTimeAndDistance",
    "OutputCardinalDirection",
    "OutputDirectionDegrees",
)


def nearest(
    tool_id: int, target: str, universe: str, matches: str = "1", reach: str = "20", units: str = "Miles", **options
) -> str:
    fields = options.get("fields", "")
    selection = f'<Configuration outputConnection="Matched"><SelectFields>{fields}</SelectFields></Configuration>'
    config = (
        f'<Target SpatialObj="{target}"/><Universe SpatialObj="{universe}">{options.get("file", "")}</Universe>'
        f'<HowMany value="{matches}"/><MaxDistance value="{reach}"/><MaxDistanceUnits>{units}</MaxDistanceUnits>'
        f'<Ignore0 value="{options.get("ignore", "False")}"/><DriveTimeDataSet>Latest</DriveTimeDataSet>'
        f"<SelectConfiguration>{selection if fields else ''}</SelectConfiguration>"
    )
    return tool(tool_id, "FindNearest", config)


def generalize(
    tool_id: int, distance_: str, column: str = "Shape", units: str = "Miles", keep: str = "True", layer: str = "False"
) -> str:
    config = (
        f'<SpatialObjectField>{column}</SpatialObjectField><IncludeSourceInOutput value="{keep}"/>'
        f'<Threshold>{distance_}</Threshold><Units>{units}</Units><Layerwise value="{layer}"/>'
    )
    return tool(tool_id, "Generalize", config)


def process(tool_id: int, action: str, first: str = "A", second: str = "B", no_empty: str = "False") -> str:
    config = f'<SpatialObjFields field1="{first}" field2="{second}"/><Action action="{action}" noEmpty="{no_empty}"/>'
    return tool(tool_id, "SpatialProcess", config)


def poly_build(tool_id: int, build: str, column: str = "at", group: str = "route", order: str | None = "step") -> str:
    sequence = "" if order is None else f'<SequenceField field="{order}"/>'
    return tool(
        tool_id,
        "PolyBuild",
        f'<SpatialObj field="{column}"/><GroupField field="{group}"/><BuildType>{build}</BuildType>{sequence}',
    )


def make_grid(
    tool_id: int, size: str = "1", column: str = "Shape", units: str = "Miles", each: bool = False, clip: str = ""
) -> str:
    cut = f'<ClipToPoly value="{clip}"/>' if clip else ""
    config = (
        f'<SpatialObjIn>{column}</SpatialObjIn><GridSize value="{size}"/><Units>{units}</Units>'
        f'<GridPerObject value="{each}"/>{cut}'
    )
    return tool(tool_id, "MakeGrid", config)


def square_miles(rings: list[list[dict[str, float]]]) -> float:
    """The area of one polygon, its holes taken off: shoelace on a map that keeps areas on the ellipsoid."""
    a, squared = 6378137.0, 0.00669437999014
    root = math.sqrt(squared)

    def height(latitude: float) -> float:
        sine = math.sin(math.radians(latitude))
        curve = math.log((1 + root * sine) / (1 - root * sine)) / (2 * root)
        return (1 - squared) / 2 * (sine / (1 - squared * sine**2) + curve)

    def area(ring: list[dict[str, float]]) -> float:
        flat = [(math.radians(corner["x"]) * a, height(corner["y"]) * a) for corner in ring]
        return abs(sum(x1 * y2 - x2 * y1 for (x1, y1), (x2, y2) in zip(flat, flat[1:], strict=False))) / 2

    outer, *holes = [area(ring) / MILE**2 for ring in rings]
    return outer - sum(holes)


def miles_from(x: float, y: float, ring: list[dict[str, float]]) -> list[float]:
    return [vincenty(x, y, corner["x"], corner["y"]) / MILE for corner in ring]


def sphere_miles(x: float, y: float, corner: dict[str, float]) -> float:
    """The haversine distance on the sphere Alteryx measures on."""
    east, north = math.radians(corner["x"] - x), math.radians(corner["y"] - y)
    flat = math.cos(math.radians(y)) * math.cos(math.radians(corner["y"]))
    return 2 * 3956.5625 * math.asin(math.sqrt(math.sin(north / 2) ** 2 + flat * math.sin(east / 2) ** 2))


PAIRS = [
    ["a-p", "4.90", "52.37", "4.95", "52.35"],
    ["b-p", "5.12", "52.09", "4.95", "52.35"],
    ["b-r", "5.12", "52.09", "5.10", "52.10"],
    ["none", None, None, "5.10", "52.10"],
]


@pytest.mark.parametrize(
    ("units", "column", "metres"),
    [
        ("Miles", "DistanceMiles", MILE),
        ("Kilometers", "DistanceKilometers", 1000),
        ("Meters", "DistanceMeters", 1),
        ("Feet", "DistanceFeet", 0.3048),
    ],
)
def test_distance_between_two_created_points(tmp_path: Path, units: str, column: str, metres: float):
    result = workflow(
        [
            typed(1, ["pair", "lon", "lat", "lon2", "lat2"], PAIRS),
            tool(2, "CreatePoints", CREATE_POINTS),
            tool(3, "CreatePoints", '<Fields fieldX="lon2" fieldY="lat2"/><Mode>Double</Mode>'),
            distance(4, "Centroid", "Centroid2", units),
        ],
        *CHAIN,
        (3, "Output", 4, "Input"),
    )
    assert node_types(result, 4) == ["geo_distance"]
    assert outcome(result, 4) == ("partial", "option_unsupported")
    assert says(result, 4, "Distances can differ from Alteryx by about 0.5%")
    assert says(result, 4, f"what Alteryx calls the new column '{column}'") == (units == "Feet")
    frame = RunFlow(result, tmp_path).frame(4)
    assert frame.columns == ["pair", "lon", "lat", "lon2", "lat2", "Centroid", "Centroid2", column]
    assert frame[column].to_list() == [
        pytest.approx(expected / metres, rel=1e-6) for expected in (4068.853, 31176.187, 1765.437)
    ] + [None]


def test_distance_runs_to_the_nearest_edge_and_from_the_middle(tmp_path: Path):
    """A slanted border 18.1369 miles off, a polygon around the point, and a small square as the start."""
    slanted, around = [[4, 52.5], [4.5, 52], [4.5, 52.5], [4, 52.5]], square(3, 51, 5, 53)
    rows = [
        [point_text(4, 52), polygon_text(slanted), polygon_text(NORTH), point_text(5.12, 52.09)],
        [point_text(4, 52), polygon_text(around), polygon_text(NORTH), None],
    ]
    result = workflow(
        [
            typed(1, ["at", "area", "home", "shop"], rows),
            distance(2, "at", "area", "Miles", "DistToInsideEdge"),
            distance(3, "home", "shop", "Kilometers"),
        ],
        *CHAIN,
    )
    assert says(result, 2, "from inside a polygon; here that distance is 0")
    assert node_types(result, 3) == ["geo_spatial_info", "geo_distance", "select"]
    assert says(result, 3, "'home' does not hold points, so the distance runs from the middle of each shape")
    frame = RunFlow(result, tmp_path).frame(3)
    assert frame.columns == ["at", "area", "home", "shop", "DistanceMiles", "DistanceKilometers"]
    assert frame["DistanceMiles"].to_list() == [pytest.approx(18.1369, rel=2e-3), 0]
    assert frame["DistanceKilometers"].to_list() == [pytest.approx(31.176187, rel=1e-3), None]


def test_what_a_distance_leaves_out_is_named():
    result = workflow(
        [
            typed(1, ["at", "to"], [[point_text(1, 2), point_text(3, 4)]]),
            distance(2, "at", "to", "Miles", "OutputCardinalDirection", "OutputDriveTimeAndDistance"),
        ],
        CHAIN[0],
    )
    assert says(result, 2, "Flowfile does not make these: direction, drive time.")
    assert not says(result, 2, "from inside a polygon")


def test_customers_within_a_trade_area_of_a_shop(tmp_path: Path):
    """The areas leave out the point they were drawn around, so the two inputs share no name but `lon` and `lat`."""
    result = workflow(
        [
            shops(1),
            tool(2, "CreatePoints", CREATE_POINTS),
            trade_area(3, "5.0", keep="False"),
            customers(4),
            tool(5, "CreatePoints", CREATE_POINTS),
            match(6, "Within", "Centroid", "SpatialObject_TradeArea"),
            passes(7),
        ],
        *CHAIN,
        (4, "Output", 5, "Input"),
        (5, "Output", 6, "Targets"),
        (3, "Output", 6, "Universe"),
        (6, "Unmatched", 7, "Input"),
    )
    assert node_types(result, 3) == ["geo_buffer", "formula", "select"]
    assert outcome(result, 3) == ("partial", "option_unsupported")
    assert not says(result, 6, "could not follow") and not says(result, 6, "'Centroid_right'")
    run = RunFlow(result, tmp_path)
    assert run.frame(3).columns == ["shop", "lon", "lat", "SpatialObject_TradeArea", "RadiusSize"]
    assert sorted(run.frame(6).select("customer", "shop").rows()) == [("p", "a"), ("r", "b")]
    assert run.frame(7)["customer"].to_list() == ["q"]


@pytest.mark.parametrize(("units", "metres"), [("Miles", MILE), ("Kilometers", 1000)])
def test_a_trade_area_of_one_size_is_a_circle_over_the_ground(tmp_path: Path, units: str, metres: float):
    result = points_after(shops(), trade_area(3, "5.0", units=units), wires=CHAIN)
    settings = nodes_of(result, 3)[0].setting_input.geo_buffer_input
    assert (settings.distance, settings.unit) == (5.0, units.lower())
    assert says(result, 3, "Areas in kilometres have not been compared") == (units == "Kilometers")
    frame = RunFlow(result, tmp_path).frame(3)
    assert frame["shop"].to_list() == ["a", "b", "c"]
    assert frame["RadiusSize"].to_list() == ["5.0"] * 3
    [ring], _other, empty = frame["SpatialObject_TradeArea"].to_list()
    assert empty is None
    assert [miles * MILE / metres for miles in miles_from(4.90, 52.37, ring)] == pytest.approx(
        [5] * len(ring), rel=1e-3
    )


def test_a_trade_area_of_several_sizes_makes_a_row_per_size(tmp_path: Path):
    """Point by point in the order typed, drawn as Alteryx draws them; a point that is missing keeps its rows."""
    result = points_after(shops(), trade_area(3, "15, 2 - 5,5.0"), wires=CHAIN)
    assert outcome(result, 3) == ("partial", "row_order_unknown")
    assert node_types(result, 3) == ["polars_code"]
    assert says(result, 3, "become rings") and says(result, 3, "for 3 and 5 miles only")
    frame = RunFlow(result, tmp_path).frame(3)
    assert frame.columns == ["shop", "lon", "lat", "Centroid", "SpatialObject_TradeArea", "RadiusSize"]
    assert frame.select("shop", "RadiusSize").rows() == [
        (shop, size) for shop in "abc" for size in ("15", "2 - 5", "5.0")
    ]
    areas = frame["SpatialObject_TradeArea"].to_list()
    assert areas[6:] == [None] * 3
    for (x, y), rows in (((4.90, 52.37), areas[:3]), ((5.12, 52.09), areas[3:6])):
        wide, ring, disc = rows
        for corners_, radius in ((wide[0], 15), (ring[0], 5), (ring[1], 2), (disc[0], 5)):
            assert len(corners_) == 101 and corners_[0] == corners_[-1]
            assert [sphere_miles(x, y, corner) for corner in corners_] == pytest.approx([radius] * 101, rel=2e-3)
        assert [len(ring), len(disc)] == [2, 1]
        assert square_miles(ring) == pytest.approx(math.pi * 21, rel=0.01)


def test_a_trade_area_around_polygons_starts_from_their_middle(tmp_path: Path):
    """For one size on the Buffer node and for several in code; what holds the middle leaves no column."""
    result = workflow([zones(1), trade_area(2, "3", "Shape"), trade_area(3, "1,2", "Shape")], *CHAIN)
    assert node_types(result, 2) == ["geo_spatial_info", "geo_buffer", "formula", "select"]
    assert node_types(result, 3) == ["geo_spatial_info", "polars_code", "select"]
    assert says(result, 2, "so the area is drawn around the middle of each shape")
    run = RunFlow(result, tmp_path)
    ring = run.frame(2)["SpatialObject_TradeArea"].to_list()[0][0]
    assert miles_from(4.95, 52.35, ring) == pytest.approx([3] * len(ring), rel=5e-3)
    frame = run.frame(3)
    names = ["SpatialObject_TradeArea", "RadiusSize"]
    assert frame.columns == ["zone", "Shape", *names, *(f"{name}_1" for name in names)]
    assert frame["RadiusSize_1"].to_list() == ["1", "2"] * 2
    assert says(result, 3, "'RadiusSize', so the new one is called 'RadiusSize_1'")


@pytest.mark.parametrize(("size", "area"), [("1", 64.399), ("-1", 16.329)])
def test_a_buffer_grows_or_shrinks_a_polygon(tmp_path: Path, size: str, area: float):
    """A square of 36.79 square miles; a tiny one shrinks away and leaves nothing."""
    shapes = [polygon_text(square(-105, 39.6, -104.9, 39.7)), polygon_text(square(-105, 39.6, -104.999, 39.601)), None]
    result = workflow([typed(1, ["Shape"], [[shape] for shape in shapes]), buffer(2, size)], CHAIN[0])
    settings = nodes_of(result, 2)[0].setting_input.geo_buffer_input
    assert (settings.distance, settings.unit, settings.output_column_name) == (float(size), "miles", "Buffer")
    assert outcome(result, 2) == ("partial", "option_unsupported")
    assert says(result, 2, "Alteryx also simplifies the outline")
    assert says(result, 2, "does not record what Alteryx calls the new column 'Buffer'")
    big, tiny, empty = RunFlow(result, tmp_path).frame(2)["Buffer"].to_list()
    assert square_miles(big if size == "1" else big[0]) == pytest.approx(area, rel=0.01)
    assert (tiny is None) == (size == "-1")
    assert empty is None


def test_a_buffer_takes_its_name_from_the_cached_schema_and_can_drop_its_source(tmp_path: Path):
    cached = {"zone": "V_String", "Shape_Zone": "SpatialObj"}
    result = workflow([zones(1), buffer(2, "0.5", units="Kilometers", keep="False", **cached), passes(3)], *CHAIN)
    assert not says(result, 2, "does not record")
    assert node_types(result, 2) == ["geo_buffer", "select"]
    assert RunFlow(result, tmp_path).frame(3).columns == ["zone", "Shape_Zone"]


INFO_SQUARE = polygon_text(square(-105, 39.6, -104.9, 39.7))


def test_one_area_is_measured_in_its_own_unit(tmp_path: Path):
    source = typed(1, ["id", "Shape", "note"], [["1", INFO_SQUARE, "x"], ["2", None, "y"]])
    result = workflow([source, info(2, "AreaMi"), info(3, "AreaKm", "RectObj")], *CHAIN)
    assert node_types(result, 2) == node_types(result, 3) == ["geo_spatial_info", "select"]
    assert outcome(result, 2) == ("partial", "option_unsupported")
    assert says(result, 2, "Areas can differ from Alteryx by about 1%")
    assert says(result, 3, "Flowfile does not make these: the bounding rectangle as points.")
    frame = RunFlow(result, tmp_path).frame(3)
    assert frame.columns == ["id", "Shape", "note", "AreaSqMi", "AreaSqKm"]
    assert frame["AreaSqMi"].to_list() == [pytest.approx(36.79294546, rel=1e-5), None]
    assert frame["AreaSqKm"].to_list() == [pytest.approx(95.29329128, rel=1e-5), None]


def test_spatial_info_splits_middles_and_rectangles_into_columns(tmp_path: Path):
    source = typed(1, ["Shape", "note"], [[INFO_SQUARE, "x"], [None, "y"]])
    items = ("RectXY", "AreaMi", "CentroidXY", "AreaKm", "CentroidObj", "RectPolygon")
    result = workflow([source, info(2, *items)], CHAIN[0])
    assert node_types(result, 2) == ["geo_spatial_info", "polars_code"]
    assert says(result, 2, "the new columns 'AreaSqKm', 'Centroid' and 'BoundingRectPolygon'")
    frame = RunFlow(result, tmp_path).frame(2)
    found, empty = frame.rows(named=True)
    new = ["BR_Left", "BR_Top", "BR_Right", "BR_Bottom", "AreaSqMi", "CentroidX", "CentroidY", "AreaSqKm"]
    assert frame.columns == ["Shape", "note", *new, "Centroid", "BoundingRectPolygon"]
    expected = [-105, 39.7, -104.9, 39.6, 36.79294546, -104.95, 39.65, 95.29329128]
    assert [found[name] for name in new] == pytest.approx(expected, rel=1e-5)
    assert found["Centroid"] == pytest.approx({"x": -104.95, "y": 39.65}, rel=1e-5)
    assert {tuple(corner.values()) for corner in found["BoundingRectPolygon"][0]} == {
        (-105, 39.6),
        (-104.9, 39.6),
        (-104.9, 39.7),
        (-105, 39.7),
    }
    assert [value for name, value in empty.items() if name != "note"] == [None] * 11


@pytest.mark.parametrize(
    ("items", "shape", "status"),
    [
        (("RectXY",), polygon_text(NORTH), "converted"),
        (("CentroidXY", "RectXY"), point_text(1, 2), "converted"),
        (("CentroidXY",), polygon_text(NORTH), "partial"),
        (("RectPolygon",), polygon_text(NORTH), "partial"),
    ],
)
def test_spatial_info_is_converted_when_nothing_can_differ(items: tuple, shape: str, status: str):
    result = workflow([typed(1, ["Shape"], [[shape]]), info(2, *items)], CHAIN[0])
    assert outcome(result, 2)[0] == status


def test_a_shape_spatial_info_adds_takes_its_name_from_the_cached_schema(tmp_path: Path):
    """A later match reads the middle under Alteryx's name for it."""
    cached = {"zone": "V_String", "Shape": "SpatialObj", "Middle": "SpatialObj"}
    result = workflow(
        [zones(1), info(2, "CentroidObj", **cached), zones(3, "Area"), match(4, "Within", "Middle", "Area")],
        CHAIN[0],
        (2, "Output", 4, "Targets"),
        (3, "Output", 4, "Universe"),
    )
    assert not says(result, 2, "does not record") and not says(result, 4, "could not follow")
    assert RunFlow(result, tmp_path).frame(4).select("zone", "zone_right").rows() == [
        ("north", "north"),
        ("south", "south"),
    ]


def customers_near_shops(near: str, *extra: str, wires: tuple = ()) -> ConversionResult:
    """Customers (tool 2) against shops (tool 4) in tool 5, its unmatched rows in tool 6."""
    return workflow(
        [
            customers(1),
            tool(2, "CreatePoints", CREATE_POINTS),
            typed(3, ["shop", "x", "y"], SHOPS),
            tool(4, "CreatePoints", '<Fields fieldX="x" fieldY="y"/><Mode>Double</Mode>'),
            near,
            passes(6),
            *extra,
        ],
        (1, "Output", 2, "Input"),
        (2, "Output", 5, "Targets"),
        (3, "Output", 4, "Input"),
        (4, "Output", 5, "Universe"),
        (5, "Unmatched", 6, "Input"),
        *wires,
    )


def test_the_nearest_shops_come_with_their_distance_and_rank(tmp_path: Path):
    """Two matches within 20 miles: `a` is 20.5 miles from `r`, and `q` has nothing in reach."""
    fields = selected("DistanceMiles", "far") + selected("Direction", keep=False) + selected("y", keep=False)
    result = customers_near_shops(nearest(5, "Centroid", "Centroid", "2", fields=fields + selected("*Unknown")))
    settings = nodes_of(result, 5)[0].setting_input.geo_find_nearest_input
    assert (settings.max_distance, settings.unit, settings.number_of_matches) == (20.0, "miles", 2)
    assert outcome(result, 5) == ("partial", "option_unsupported")
    assert says(result, 5, "A target gets at most 2 matches")
    assert not says(result, 5, "field selection")
    run = RunFlow(result, tmp_path)
    frame = run.frame(5)
    assert frame.columns == [
        *("customer", "lon", "lat", "Centroid", "shop", "x", "Centroid_right", "far", "FindNearestRank")
    ]
    assert sorted(frame.select("customer", "shop", "FindNearestRank", "far").rows()) == [
        ("p", "a", 1, pytest.approx(2.528268, rel=1e-6)),
        ("p", "b", 2, pytest.approx(19.371984, rel=1e-6)),
        ("r", "b", 1, pytest.approx(1.096991, rel=1e-6)),
    ]
    assert run.frame(6).rows() == [("q", 9.0, 50.0, {"x": 9.0, "y": 50.0})]


def test_the_middle_is_used_when_the_kind_in_a_file_turns_out_to_be_another(tmp_path: Path):
    """The user sets SHAPES to what the error names; the area and both distances then start from the middle."""
    result = workflow(
        [
            yxdb(1, zone="V_String", Shape="SpatialObj"),
            trade_area(2, "5", "Shape"),
            info(3, "AreaMi", column="SpatialObject_TradeArea"),
            distance(4, "Shape", "Shape"),
            typed(5, ["at"], [[point_text(4.95, 52.6)]]),
            nearest(6, "Shape", "at", "1", "50"),
        ],
        *CHAIN,
        (3, "Output", 4, "Input"),
        (1, "Output", 6, "Targets"),
        (5, "Output", 6, "Universe"),
    )
    assert node_types(result, 2) == ["geo_spatial_info", "geo_buffer", "formula", "select"]
    assert node_types(result, 4) == ["geo_spatial_info", "geo_distance", "select"]
    assert node_types(result, 6)[:2] == ["geo_spatial_info", "geo_find_nearest"]
    for tool_id in (2, 4, 6):
        assert says(result, tool_id, "does not say what kind of shape column 'Shape' holds")
    settings = nodes_of(result, 1)[1].setting_input.polars_code_input
    assert "SHAPES = 'points'" in settings.polars_code
    settings.polars_code = settings.polars_code.replace("SHAPES = 'points'", "SHAPES = 'polygons'")
    areas = pl.DataFrame({"zone": ["n"], "Shape": [ring_blob(5, NORTH[::-1])]})
    read_from(result, 1, areas, tmp_path / "areas.parquet")
    run = RunFlow(result, tmp_path)
    assert run.frame(3)["AreaSqMi"].to_list() == [pytest.approx(math.pi * 25, rel=1e-3)]
    middle_to_point = vincenty(4.95, 52.35, 4.95, 52.6) / MILE
    assert run.frame(6)["DistanceMiles"].to_list() == [pytest.approx(middle_to_point, rel=1e-3)]


def test_the_search_from_a_polygon_starts_at_its_middle(tmp_path: Path):
    """Neither output keeps the column that held the middle. The edge of `far` is within reach, its middle is not."""
    areas = [["near", polygon_text(NORTH)], ["far", polygon_text(square(5.0, 52.0, 7.0, 52.2))]]
    result = workflow(
        [
            typed(1, ["zone", "Shape"], areas),
            typed(2, ["shop", "at"], [["b", point_text(5.12, 52.09)]]),
            nearest(3, "Shape", "at", "1", "32", "Kilometers"),
            passes(4),
        ],
        (1, "Output", 3, "Targets"),
        (2, "Output", 3, "Universe"),
        (3, "Matched", 4, "Input"),
        (3, "Unmatched", 4, "Input"),
    )
    assert node_types(result, 3) == ["geo_spatial_info", "geo_find_nearest", "select", "select"]
    assert says(result, 3, "so the search starts from the middle of each shape")
    run = RunFlow(result, tmp_path)
    assert run.info.success, run.errors
    first, found, matched, rest = (
        run.flow.get_node(node.id).get_resulting_data().data_frame.lazy().collect() for node in nodes_of(result, 3)
    )
    assert matched.columns == ["zone", "Shape", "shop", "at", "DistanceKilometers", "FindNearestRank"]
    assert matched.select("zone", "DistanceKilometers").rows() == [("near", pytest.approx(31.176187, rel=1e-3))]
    assert (rest.columns, rest["zone"].to_list()) == (["zone", "Shape"], ["far"])


def test_a_universe_file_and_a_second_search(tmp_path: Path):
    """The import cannot see the file's columns, so it says what stops the run, and the second search has new names."""
    file = "<File>D:\\Maps\\shops.yxdb</File>"
    result = workflow(
        [
            customers(1),
            tool(2, "CreatePoints", CREATE_POINTS),
            nearest(3, "Centroid", "place", file=file),
            typed(4, ["depot", "spot"], [["d", point_text(4.95, 52.35)]]),
            nearest(5, "Centroid", "spot"),
        ],
        (1, "Output", 2, "Input"),
        (2, "Output", 3, "Targets"),
        (3, "Matched", 5, "Targets"),
        (4, "Output", 5, "Universe"),
    )
    assert node_types(result, 3) == ["geo_find_nearest", "read", "polars_code"]
    assert says(result, 3, "already has a column 'DistanceMiles' or 'FindNearestRank', the run stops here.")
    assert says(result, 3, "reads them as points")
    settings = nodes_of(result, 5)[0].setting_input.geo_find_nearest_input
    assert (settings.distance_column_name, settings.rank_column_name) == ("DistanceMiles_1", "FindNearestRank_1")
    shops_ = pl.DataFrame({"shop": ["a"], "place": [point_blob(4.90, 52.37)]})
    read_from(result, 3, shops_, tmp_path / "shops.parquet")
    row = RunFlow(result, tmp_path).frame(5).row(0, named=True)
    assert (row["customer"], row["shop"], row["depot"], row["DistanceMiles_1"]) == ("p", "a", "d", 0)
    assert row["DistanceMiles"] == pytest.approx(2.528268, rel=1e-6)


def test_a_column_out_of_a_universe_file_is_not_known_to_be_absent():
    """The file may hold a `Centroid` of its own, so the Create Points behind the search cannot vouch for the name."""
    result = workflow(
        [
            typed(1, ["at", "lon", "lat"], [[point_text(1, 2), "1", "2"]]),
            nearest(2, "at", "place", file="<File>D:\\Maps\\shops.yxdb</File>"),
            tool(3, "CreatePoints", CREATE_POINTS),
        ],
        (1, "Output", 2, "Targets"),
        (2, "Matched", 3, "Input"),
    )
    assert says(result, 3, "If it already has a column 'Centroid', that one is replaced.")


def test_a_renamed_distance_is_followed():
    """The first search renames its distance, so `DistanceMiles` is free again for the second."""
    renamed = nearest(5, "Centroid", "Centroid", fields=selected("DistanceMiles", "far") + selected("*Unknown"))
    second = nearest(7, "Centroid", "at")
    result = customers_near_shops(
        renamed,
        second,
        typed(8, ["at"], [[point_text(5, 52)]]),
        wires=((5, "Matched", 7, "Targets"), (8, "Output", 7, "Universe")),
    )
    settings = nodes_of(result, 7)[0].setting_input.geo_find_nearest_input
    assert (settings.distance_column_name, settings.rank_column_name) == ("DistanceMiles", "FindNearestRank_1")


def test_areas_from_every_source_stack_in_one_union(tmp_path: Path):
    """Typed in, drawn by both forms of Trade Area, and a positive Buffer: one polygon per row each."""
    area = f"<SelectFields>{selected('Shape', 'SpatialObject_TradeArea')}{selected('*Unknown')}</SelectFields>"
    zone = f"<SelectFields>{selected('Buffer', 'SpatialObject_TradeArea')}{selected('*Unknown')}</SelectFields>"
    result = workflow(
        [
            shops(1),
            tool(2, "CreatePoints", CREATE_POINTS),
            trade_area(3, "5.0"),
            trade_area(4, "2-5,1"),
            zones(5),
            tool(6, "AlteryxSelect", area),
            buffer(7, "1", keep="False"),
            tool(8, "AlteryxSelect", zone),
            union(9),
        ],
        (1, "Output", 2, "Input"),
        (2, "Output", 3, "Input"),
        (2, "Output", 4, "Input"),
        (5, "Output", 6, "Input"),
        (5, "Output", 7, "Input"),
        (7, "Output", 8, "Input"),
        *((tool_id, "Output", 9, "Input") for tool_id in (3, 4, 6, 8)),
    )
    assert outcome(result, 9) == ("converted", "converted")
    frame = RunFlow(result, tmp_path).frame(9)
    assert frame.height == 3 + 6 + 2 + 2
    assert frame["SpatialObject_TradeArea"].null_count() == 3


@pytest.mark.parametrize(
    ("other", "text"),
    [
        (buffer(3, "-1", keep="False"), "as polygons of several parts and as single polygons"),
        (buffer(3, "1", "Centroid", keep="False"), None),
    ],
)
def test_a_union_with_a_buffer_says_whether_it_stacks(tmp_path: Path, other: str, text: str | None):
    result = workflow(
        [zones(1, "Buffer"), customers(4), tool(2, "CreatePoints", CREATE_POINTS), zones(6), other, union(5)],
        (4, "Output", 2, "Input"),
        (6 if text else 2, "Output", 3, "Input"),
        (3, "Output", 5, "Input"),
        (1, "Output", 5, "Input"),
    )
    assert outcome(result, 5)[0] == ("partial" if text else "converted")
    assert text is None or says(result, 5, text)
    assert RunFlow(result, tmp_path).info.success == (text is None)


@pytest.mark.parametrize(
    ("reader", "shapes"),
    [
        (trade_area(2, "5", "SpatialObj"), "points"),
        (buffer(2, "1", "SpatialObj"), "polygons"),
        (info(2, "AreaMi", column="SpatialObj"), "polygons"),
        (distance(2, "SpatialObj", "SpatialObj"), "points"),
        (nearest(2, "SpatialObj", "at"), "points"),
        (generalize(2, "1", "SpatialObj"), "polygons"),
        (process(2, "Combine", "SpatialObj", "SpatialObj"), "polygons"),
        (poly_build(2, "ConvexHull", "SpatialObj", ""), "points"),
        (make_grid(2, column="SpatialObj"), "polygons"),
    ],
)
def test_what_a_yxdb_column_is_read_as_depends_on_the_tool(reader: str, shapes: str):
    result = workflow(
        [yxdb(1), reader, typed(3, ["at"], [[point_text(1, 2)]])],
        (1, "Output", 2, "Targets" if "FindNearest" in reader else "Input"),
        (3, "Output", 2, "Universe"),
    )
    assert f"SHAPES = '{shapes}'" in code_of(nodes_of(result, 1)[1])
    assert outcome(result, 2)[0] == "partial"


def test_a_match_on_a_buffer_knows_it_holds_areas():
    """Intersects works both ways, so the file in the universe is read as points once the Buffer claimed the other."""
    result = workflow(
        [
            yxdb(1, zone="V_String", Shape="SpatialObj"),
            match(3, "Intersects", "Buffer", "spot"),
            buffer(2, "1"),
            yxdb(4, id="Int32", spot="SpatialObj"),
        ],
        (1, "Output", 2, "Input"),
        (2, "Output", 3, "Targets"),
        (4, "Output", 3, "Universe"),
    )
    assert "SHAPES = 'points'" in code_of(nodes_of(result, 4)[1])


NO_OVERLAP = trade_area(2, "5").replace('noOverlap="False"', 'noOverlap="True"')
FROM_FIELD = trade_area(2, "5").replace('<Radius_FromField value="False"/>', '<Radius_FromField value="True"/>')
BUFFER_FROM_FIELD = buffer(2, "1").replace("SpecificValue</BufferSizeSource>", "FromField</BufferSizeSource>")
NO_DISTANCE = distance(2, "Centroid", "Centroid").replace('<OutputDistance value="True"/>', "")


@pytest.mark.parametrize(
    ("spatial", "reason", "text"),
    [
        (trade_area(2, "5", ""), "mapper_refused", "does not name its spatial field"),
        (trade_area(2, "5", "gone"), "mapper_refused", "'gone' do not reach"),
        (NO_OVERLAP, "option_unsupported", "so they do not overlap"),
        (trade_area(2, "5", units="Minutes"), "option_unsupported", "Areas by drive time"),
        (FROM_FIELD, "option_unsupported", "The size comes from a field"),
        *((trade_area(2, size), "mapper_refused", "could not be read") for size in ("5, far", "0", "3-3", "", "-5")),
        (trade_area(2, "5", units="Furlongs"), "option_unsupported", "The unit 'Furlongs' is not one"),
        (buffer(2, "1", ""), "mapper_refused", "does not name its spatial field"),
        (BUFFER_FROM_FIELD, "option_unsupported", "The distance comes from a field"),
        *((buffer(2, size), "mapper_refused", f"'{size}' could not be used") for size in ("0", "", "nan", "wide")),
        (buffer(2, "1", units="Meters"), "option_unsupported", "The unit 'Meters' is not one"),
        (info(2, column="Centroid"), "mapper_refused", "asks for nothing"),
        (info(2, "AreaMi", column=""), "mapper_refused", "does not name its spatial field"),
        (info(2, "RectObj", "PeanoKey", column="Centroid"), "option_unsupported", "these: the bounding rectangle as points, PeanoKey."),
        (distance(2, "Centroid", ""), "mapper_refused", "does not name its spatial fields"),
        (distance(2, "Centroid", "Centroid", "Parsecs"), "option_unsupported", "The unit 'Parsecs'"),
        (NO_DISTANCE, "option_unsupported", "asks for no straight-line distance"),
        (nearest(2, "", "Shape"), "mapper_refused", "does not name its spatial fields"),
        (nearest(2, "Centroid", "Shape", units="DriveTime"), "option_unsupported", "Nearest by drive time"),
        (nearest(2, "Centroid", "Shape", units="Leagues"), "option_unsupported", "The unit 'Leagues'"),
        (nearest(2, "Centroid", "Shape", ignore="True"), "option_unsupported", "skips matches at distance 0"),
        (nearest(2, "Centroid", "Shape", "0"), "mapper_refused", "The number of matches '0' could not be used"),
        (nearest(2, "Centroid", "Shape", "1", ""), "mapper_refused", "The maximum distance '(not stated)'"),
        (nearest(2, "Centroid", "Shape"), "mapper_refused", "connected to this tool's Universe input"),
        (generalize(2, "1", ""), "mapper_refused", "does not name its spatial field"),
        (generalize(2, "1", "gone"), "mapper_refused", "'gone' do not reach"),
        *((generalize(2, size), "mapper_refused", f"'{size}' could not be used") for size in ("0", "-1", "wide")),
        (generalize(2, "1", units="Feet"), "option_unsupported", "The unit 'Feet' is not one"),
        (process(2, "Combine", "Shape", ""), "mapper_refused", "does not name its two spatial fields"),
        (process(2, "Combine", "Shape", "gone"), "mapper_refused", "'gone' do not reach"),
        (process(2, "Union", "Shape", "Shape"), "option_unsupported", "The action 'Union' has no Flowfile equivalent"),
        (poly_build(2, "ConvexHull", ""), "mapper_refused", "does not name its spatial field"),
        (poly_build(2, "ConvexHull", "Centroid"), "mapper_refused", "'route' do not reach"),
        (poly_build(2, "SequencePolygon", "Centroid", ""), "mapper_refused", "'step' do not reach"),
        (poly_build(2, "AlphaShape", "Centroid"), "option_unsupported", "The build type 'AlphaShape'"),
        (make_grid(2, column=""), "mapper_refused", "does not name its spatial field"),
        (make_grid(2, column="gone"), "mapper_refused", "'gone' do not reach"),
        (make_grid(2, "0"), "mapper_refused", "The grid size '0' could not be used"),
        (make_grid(2, units="Acres"), "option_unsupported", "The unit 'Acres' is not one"),
    ],
)
def test_a_spatial_tool_it_cannot_convert_becomes_a_placeholder(spatial: str, reason: str, text: str):
    """Its input passes through, and the shapes nothing else reads stay as they were."""
    is_search = "FindNearest" in spatial
    result = workflow(
        [typed(1, ["Centroid", "Shape"], [[point_text(1, 2), polygon_text(NORTH)]]), spatial],
        (1, "Output", 2, "Targets" if is_search else "Input"),
    )
    assert outcome(result, 2) == ("placeholder", reason), report_row(result, 2).messages
    assert says(result, 2, text)
    assert says(result, 2, "Both outputs pass on the target rows.") == is_search


@pytest.mark.parametrize(
    "spatial",
    [
        trade_area(2, "5", "Shape"),
        buffer(2, "5"),
        info(2, "RectXY"),
        distance(2, "Shape", "at"),
        distance(2, "at", "Shape"),
        generalize(2, "1"),
        process(2, "Combine", "Shape", "Shape"),
        poly_build(2, "ConvexHull", "Shape", ""),
        make_grid(2),
    ],
)
def test_a_column_of_mixed_shapes_is_no_geometry(spatial: str):
    rows = [[point_text(1, 2), point_text(1, 2)], [polygon_text(NORTH), point_text(1, 2)]]
    result = workflow([typed(1, ["Shape", "at"], rows), spatial], CHAIN[0])
    assert outcome(result, 2) == ("placeholder", "option_unsupported")
    assert says(result, 2, "this tool has no geometry to read")


@pytest.mark.parametrize(
    ("spatial", "column"),
    [
        (info(2, "AreaMi"), "Shape_area"),
        (info(2, "RectXY"), "Shape_bounding_box"),
        (trade_area(2, "5", "Shape"), "Shape_centroid"),
        (distance(2, "Shape", "Shape"), "Shape_centroid"),
    ],
)
def test_a_column_the_spatial_info_node_would_replace_is_a_placeholder(spatial: str, column: str):
    result = workflow([typed(1, ["Shape", column], [[polygon_text(NORTH), "keep"]]), spatial], CHAIN[0])
    assert outcome(result, 2) == ("placeholder", "option_unsupported")
    assert says(result, 2, f"already has a column '{column}', which the Spatial info node needs")


def test_a_name_generated_code_cannot_hold_is_a_placeholder():
    for spatial in (trade_area(2, "1,2", "__at__"), info(2, "RectXY", column="__at__")):
        result = workflow([typed(1, ["__at__"], [[point_text(1, 2)]]), spatial], CHAIN[0])
        assert outcome(result, 2) == ("placeholder", "mapper_refused")


def test_an_area_behind_unknown_columns_keeps_their_order(tmp_path: Path):
    """A Select cannot list columns the import does not know, so code gives the area its unit and its name."""
    result = workflow([yxdb(1), info(2, "AreaMi", column="area")], CHAIN[0])
    assert node_types(result, 2) == ["geo_spatial_info", "polars_code"]
    blob = ring_blob(5, square(-105, 39.6, -104.9, 39.7)[::-1])
    read_from(result, 1, pl.DataFrame({"id": [1], "area": [blob], "note": ["x"]}), tmp_path / "areas.parquet")
    frame = RunFlow(result, tmp_path).frame(2)
    assert frame.columns == ["id", "area", "note", "AreaSqMi"]
    assert frame["AreaSqMi"].to_list() == pytest.approx([36.79294546], rel=1e-5)


def test_a_search_from_polygons_in_a_universe_file_lays_every_wire(tmp_path: Path):
    """The middle, the search, the file and its points, and one Select behind each output."""
    result = workflow(
        [zones(1), nearest(2, "Shape", "place", file="<File>D:\\Maps\\shops.yxdb</File>"), passes(3), passes(4)],
        (1, "Output", 2, "Targets"),
        (2, "Matched", 3, "Input"),
        (2, "Unmatched", 4, "Input"),
    )
    assert node_types(result, 2) == [
        *("geo_spatial_info", "geo_find_nearest", "read", "polars_code", "select", "select")
    ]
    places = pl.DataFrame({"shop": ["a"], "place": [point_blob(4.90, 52.37)]})
    read_from(result, 2, places, tmp_path / "places.parquet")
    run = RunFlow(result, tmp_path)
    assert run.frame(3).columns == ["zone", "Shape", "shop", "place", "DistanceMiles", "FindNearestRank"]
    assert run.frame(3).select("zone", "DistanceMiles").rows() == [("north", pytest.approx(2.528268, rel=1e-3))]
    assert run.frame(4).select("zone").rows() == [("south",)]
    assert run.frame(4).columns == ["zone", "Shape"]


def test_behind_unknown_columns_every_new_name_is_doubted():
    source = tool(1, "DbFileInput", "<File>D:\\in.csv</File>")
    result = workflow([source, trade_area(2, "5", "at"), info(3, "RectXY", column="at")], *CHAIN)
    assert says(result, 2, "a column 'SpatialObject_TradeArea' or 'RadiusSize', that one is replaced.")
    assert says(result, 2, "It has to be a geometry column of points: check it")
    assert says(result, 3, "'BR_Bottom' or 'at_bounding_box', that one is replaced.")
    assert outcome(result, 3) == ("partial", "option_unsupported")


# The tools that make other shapes


def flat_area(parts: list[list[list[dict[str, float]]]] | None) -> float | None:
    """The area of a multipolygon in square degrees, its holes taken off."""
    if parts is None:
        return None

    def area(ring: list[dict[str, float]]) -> float:
        return abs(sum(p["x"] * q["y"] - q["x"] * p["y"] for p, q in zip(ring, ring[1:], strict=False))) / 2

    return sum(area(part[0]) - sum(area(hole) for hole in part[1:]) for part in parts)


BUMPED = [[4.9, 52.3], [4.95, 52.3005], [5.0, 52.3], [5.0, 52.4], [4.9, 52.4], [4.9, 52.3]]
"""NORTH with a corner some 55.6 m, or 0.035 miles, above its south side."""


@pytest.mark.parametrize(
    ("distance_", "units", "is_dropped"),
    [(".1", "Miles", True), ("0.03", "Miles", False), (".06", "Kilometers", True), ("0.05", "Kilometers", False)],
)
def test_generalize_drops_the_corners_within_its_distance(tmp_path: Path, distance_: str, units: str, is_dropped: bool):
    tiny = polygon_text(square(4.9, 52.3, 4.9001, 52.3001))
    source = typed(1, ["zone", "Shape"], [["a", polygon_text(BUMPED)], ["tiny", tiny], ["none", None]])
    result = workflow([source, generalize(2, distance_, units=units)], CHAIN[0])
    assert outcome(result, 2) == ("partial", "option_unsupported")
    assert says(result, 2, "can keep other corner points than in Alteryx")
    assert says(result, 2, "up to about twice the distance across disappears here")
    assert not says(result, 2, "Preserve Consistency")
    frame = RunFlow(result, tmp_path).frame(2)
    assert frame.columns == ["zone", "Shape", "Shape_Generalize"]
    found, small, empty = frame["Shape_Generalize"].to_list()
    left = {(round(corner["x"], 6), round(corner["y"], 6)) for corner in found[0][0]}
    assert left == {tuple(corner) for corner in (NORTH if is_dropped else BUMPED)}
    assert small is None and empty is None


def test_generalize_can_leave_out_its_source_and_keeps_no_borders_together(tmp_path: Path):
    """The Buffer behind it reads the new column; the Spatial Info asks for the one that is gone."""
    result = workflow(
        [
            zones(1),
            generalize(2, "0.1", keep="False", layer="True"),
            buffer(3, "1", "Shape_Generalize"),
            info(4, "AreaMi"),
        ],
        *CHAIN,
        (2, "Output", 4, "Input"),
    )
    assert node_types(result, 2) == ["geo_generalize", "select"]
    assert says(result, 2, "Preserve Consistency for Entire Layer")
    assert outcome(result, 4) == ("placeholder", "mapper_refused")
    assert says(result, 4, "'Shape' do not reach this tool")
    assert not says(result, 3, "could not follow")
    run = RunFlow(result, tmp_path)
    assert run.frame(2).columns == ["zone", "Shape_Generalize"]
    assert run.frame(3)["Buffer"].null_count() == 0


def test_generalize_leaves_points_as_they_are(tmp_path: Path):
    points = [[4.95, 52.35], [9, 50], [5.1, 52.1]]
    result = workflow(
        [customers(), tool(2, "CreatePoints", CREATE_POINTS), generalize(3, "1", "Centroid", layer="True")], *CHAIN
    )
    assert outcome(result, 3) == ("converted", "converted")
    assert RunFlow(result, tmp_path).frame(3)["Centroid_Generalize"].to_list() == corners(points)


A, B = polygon_text(square(0, 0, 2, 1)), polygon_text(square(1, 0, 3, 1))
FAR, BESIDE = polygon_text(square(5, 0, 6, 1)), polygon_text(square(2, 0, 3, 1))
SHAPE_PAIRS = [["both", A, B], ["apart", A, FAR], ["beside", A, BESIDE], ["one", A, None], ["other", None, B]]


@pytest.mark.parametrize(
    ("action", "status", "areas", "west"),
    [
        ("Combine", "converted", [3, 3, 3, 2, 2, None], 0),
        ("Cut1_From2", "partial", [1, 1, 1, None, 2, None], 2),
        ("Cut2_From1", "partial", [1, 2, 2, 2, None, None], 0),
        ("Intersection", "converted", [1, None, None, None, None, None], 1),
        ("InverseIntersection", "converted", [2, 3, 3, 2, 2, None], 0),
    ],
)
def test_each_spatial_process_action(tmp_path: Path, action: str, status: str, areas: list, west: float):
    """Squares two wide that share one square degree, and pairs without an overlap or without a shape."""
    result = workflow(
        [
            typed(1, ["pair", "A", "B"], [*SHAPE_PAIRS, ["none", None, None]]),
            process(2, action),
            process(3, action, no_empty="True"),
        ],
        CHAIN[0],
        (1, "Output", 3, "Input"),
    )
    assert outcome(result, 2)[0] == status
    assert says(result, 2, "do not overlap, the cut gives the whole polygon here") == action.startswith("Cut")
    assert says(result, 3, "leave out rows without one")
    assert (node_types(result, 2), node_types(result, 3)) == (
        ["geo_spatial_process"],
        ["geo_spatial_process", "filter"],
    )
    run = RunFlow(result, tmp_path)
    frame = run.frame(2)
    assert frame.columns == ["pair", "A", "B", "SpatialObj_Process"]
    found = [flat_area(shape) for shape in frame["SpatialObj_Process"].to_list()]
    assert [area and round(area, 9) for area in found] == areas
    assert min(corner["x"] for part in frame["SpatialObj_Process"][0].to_list() for corner in part[0]) == west
    kept = [row for row, area in zip([*(name for name, *_ in SHAPE_PAIRS), "none"], areas, strict=True) if area]
    assert run.frame(3)["pair"].to_list() == kept


def test_a_second_spatial_process_gets_the_next_name(tmp_path: Path):
    """Alteryx numbers without a line in between, so the third tool finds the result of the second."""
    result = workflow(
        [
            process(4, "Intersection", "SpatialObj_Process", "SpatialObj_Process2"),
            process(3, "Combine", "SpatialObj_Process", "B"),
            process(2, "Combine"),
            typed(1, ["A", "B"], [[A, FAR]]),
            union(5),
            tool(
                6,
                "AlteryxSelect",
                f"<SelectFields>{selected('SpatialObj_Process', keep=False)}{selected('SpatialObj_Process2', 'SpatialObj_Process')}{selected('*Unknown')}</SelectFields>",
            ),
        ],
        *CHAIN,
        (3, "Output", 4, "Input"),
        (3, "Output", 6, "Input"),
        (2, "Output", 5, "Input"),
        (6, "Output", 5, "Input"),
    )
    assert [outcome(result, number) for number in (2, 3, 4, 5)] == [("converted", "converted")] * 4
    run = RunFlow(result, tmp_path)
    frame = run.frame(4)
    assert frame.columns == ["A", "B", "SpatialObj_Process", "SpatialObj_Process2", "SpatialObj_Process3"]
    assert flat_area(frame["SpatialObj_Process3"][0].to_list()) == 3
    assert run.frame(5).height == 2


def test_a_spatial_process_reads_a_file_as_polygons_before_a_trade_area_does():
    """A Trade Area starts from the middle of any shape, so its guess may not take the column from the Spatial Process."""
    readers = [trade_area(2, "5", "area"), process(3, "Combine", "area", "area")]
    result = workflow([yxdb(1), *readers], CHAIN[0], (1, "Output", 3, "Input"))
    assert "SHAPES = 'polygons'" in code_of(nodes_of(result, 1)[1])
    assert node_types(result, 3) == ["geo_spatial_process"]
    assert says(result, 3, "already has a column 'SpatialObj_Process', that one is replaced")
    build = poly_build(2, "ConvexHull", "area", "")
    points = workflow([yxdb(1), build, readers[1]], CHAIN[0], (1, "Output", 3, "Input"))
    assert outcome(points, 3) == ("partial", "option_unsupported")
    assert says(points, 3, "read column 'area' as points, and this one only takes polygons")


ROUTE = [
    *(["b", "3", 1, 1], ["b", "1", 0, 0], ["b", "4", 0, 1], ["b", "2", 1, 0]),
    *(["a", "2", 7, 5], ["a", "1", 5, 5], ["a", "3", 7, 7], ["a", "4", 6, 5.5]),
    *(["c", "1", 9, 9], ["c", "2", 9, 8]),
]
"""Corners of three routes, out of order; the last corner of route a lies inside the others."""


def route(tool_id: int = 1) -> str:
    return typed(tool_id, ["route", "step", "at"], [[name, step, point_text(x, y)] for name, step, x, y in ROUTE])


def ring_of(*points: tuple[float, float]) -> list[dict[str, float]]:
    return corners([list(point) for point in points])


@pytest.mark.parametrize(
    ("build", "b", "a", "c"),
    [
        (
            "SequencePolygon",
            [ring_of((0, 0), (1, 0), (1, 1), (0, 1), (0, 0))],
            [ring_of((5, 5), (7, 5), (7, 7), (6, 5.5), (5, 5))],
            None,
        ),
        (
            "SequencePolyline",
            ring_of((0, 0), (1, 0), (1, 1), (0, 1)),
            ring_of((5, 5), (7, 5), (7, 7), (6, 5.5)),
            ring_of((9, 9), (9, 8)),
        ),
    ],
)
def test_poly_build_follows_the_sequence(tmp_path: Path, build: str, b: list, a: list, c: list | None):
    result = workflow([route(), poly_build(2, build)], CHAIN[0])
    assert outcome(result, 2) == ("partial", "option_unsupported")
    assert report_row(result, 2).messages == [
        "Too few points for the shape give an empty shape here. Alteryx does not state what it does with those."
    ]
    assert node_types(result, 2) == ["geo_build_shapes", "sort"]
    frame = RunFlow(result, tmp_path).frame(2)
    assert frame.columns == ["route", "SpatialObj_Built"]
    assert frame.rows() == [("a", a), ("b", b), ("c", c)]


@pytest.mark.parametrize("order", [None, "step"])
def test_a_convex_hull_leaves_out_the_corner_inside(tmp_path: Path, order: str | None):
    """A sequence field a hull does not need is not read."""
    result = workflow(
        [route(), poly_build(2, "ConvexHull", order=order), poly_build(3, "ConvexHull", group="")],
        CHAIN[0],
        (1, "Output", 3, "Input"),
    )
    run = RunFlow(result, tmp_path)
    (_, hull), (_, whole_square), (_, line) = run.frame(2).rows()
    assert {tuple(corner.values()) for corner in hull[0]} == {(5, 5), (7, 5), (7, 7)}
    assert len(whole_square[0]) == 5 and line is None
    assert node_types(result, 3) == ["geo_build_shapes"]
    assert run.frame(3).shape == (1, 1)


def test_poly_build_without_a_sequence_takes_the_points_as_they_arrive(tmp_path: Path):
    """As typed in, or sorted; behind a Summarize nothing says in which order they arrive."""
    build = poly_build(3, "SequencePolyline", "Centroid", "", "")
    source = [customers(), tool(2, "CreatePoints", CREATE_POINTS)]
    typed_in = workflow([*source, build], *CHAIN)
    assert node_types(typed_in, 3) == ["record_id", "geo_build_shapes"]
    assert says(typed_in, 3, "joins the points in the order they arrive")
    points = [[4.95, 52.35], [9, 50], [5.1, 52.1]]
    assert RunFlow(typed_in, tmp_path).frame(3).rows() == [(corners(points),)]

    by_name = '<SortInfo><Field field="customer" order="Descending"/></SortInfo>'
    group = '<SummarizeFields><SummarizeField field="Centroid" action="GroupBy" rename="Centroid"/></SummarizeFields>'
    wires = [CHAIN[0], (2, "Output", 4, "Input"), (4, "Output", 3, "Input")]
    ordered = workflow([*source, tool(4, "Sort", by_name), build], *wires)
    assert RunFlow(ordered, tmp_path).frame(3).rows() == [(corners(points[::-1]),)]
    grouped = workflow([*source, tool(4, "Summarize", group), build], *wires)
    assert outcome(grouped, 3) == ("placeholder", "row_order_unknown")
    assert says(grouped, 3, "cannot tell in which order its points arrive")


def test_only_the_group_leaves_a_poly_build(tmp_path: Path):
    """A later tool can read the shape and the group, and not the points or the sequence."""
    result = workflow(
        [
            route(),
            poly_build(2, "SequencePolygon"),
            info(3, "RectXY", column="SpatialObj_Built"),
            info(4, "CentroidXY", column="at"),
            tool(5, "CreatePoints", '<Fields fieldX="route" fieldY="step"/><Mode>Double</Mode>'),
        ],
        CHAIN[0],
        *((2, "Output", number, "Input") for number in (3, 4, 5)),
    )
    assert outcome(result, 3) == ("converted", "converted")
    assert says(result, 4, "'at' do not reach this tool; what arrives is 'route', 'SpatialObj_Built'")
    assert says(result, 5, "the column(s) 'step' do not reach this tool")
    assert RunFlow(result, tmp_path).frame(3)["BR_Left"].to_list() == [5, 0, None]


def test_a_group_field_keeps_its_name_beside_the_built_shape():
    source = typed(1, ["SpatialObj_Built", "at"], [["x", point_text(1, 2)]])
    result = workflow([source, poly_build(2, "ConvexHull", group="SpatialObj_Built")], CHAIN[0])
    settings = nodes_of(result, 2)[0].setting_input.geo_build_shapes_input
    assert (settings.group_columns, settings.output_column_name) == (["SpatialObj_Built"], "SpatialObj_Built_1")
    assert says(result, 2, "so the new column is called 'SpatialObj_Built_1'")


def test_built_lines_stack_with_each_other_and_not_with_those_of_a_file(tmp_path: Path):
    """A built line has one part, one of a file can have several; a Buffer around the built ones has one part too."""
    lines = [poly_build(2, "SequencePolyline"), route(1), poly_build(3, "SequencePolyline")]
    wires = [CHAIN[0], (1, "Output", 3, "Input"), (2, "Output", 4, "Input"), (3, "Output", 4, "Input")]
    simple = generalize(6, "1", "SpatialObj_Built")
    result = workflow(
        [*lines, union(4), buffer(5, "1", "SpatialObj_Built"), simple],
        *wires,
        (4, "Output", 5, "Input"),
        (4, "Output", 6, "Input"),
    )
    assert outcome(result, 4) == ("converted", "converted")
    assert not says(result, 6, "smaller than the distance")
    run = RunFlow(result, tmp_path)
    assert run.frame(4).height == run.frame(5)["Buffer"].count() == 6
    assert run.frame(6)["SpatialObj_Built_Generalize"].to_list()[-1] == [
        pytest.approx(corner) for corner in ring_of((9, 9), (9, 8))
    ]

    file = yxdb(7, route="V_String", SpatialObj_Built="SpatialObj")
    mixed = workflow([*lines, union(4), file], *wires, (7, "Output", 4, "Input"))
    assert "SHAPES = 'lines'" in code_of(nodes_of(mixed, 7)[1])
    assert says(mixed, 4, "reaches this Union as lines of several parts and as single lines")


GRID_ZONES = [["1", polygon_text(square(4.9, 52.3, 4.93, 52.32))], ["2", polygon_text(square(5.0, 52.3, 5.01, 52.31))]]


def grid_of(*tools: str, wires: tuple = CHAIN[:1]) -> ConversionResult:
    return workflow([typed(1, ["zone", "Shape"], GRID_ZONES), *tools], *wires)


def test_one_grid_covers_the_rectangle_around_all_shapes(tmp_path: Path):
    """7.5 by 2.2 km, so 5 by 2 cells of a mile; a later tool finds the grid and no input column."""
    result = grid_of(
        make_grid(2), info(3, "AreaMi", column="Grid"), info(4, "AreaMi"), wires=(*CHAIN, (2, "Output", 4, "Input"))
    )
    assert outcome(result, 2) == ("partial", "option_unsupported")
    assert says(result, 2, "1 to 1.5% wider")
    assert says(result, 2, "from the north-west corner, such as Grid21_10")
    assert says(result, 2, "does not state the order of its rows")
    assert says(result, 2, "Only the grid comes out")
    assert says(result, 4, "'Shape' do not reach this tool; what arrives is 'GridName', 'Grid'")
    frame = RunFlow(result, tmp_path).frame(3)
    assert frame.columns == ["GridName", "Grid", "AreaSqMi"]
    assert set(frame["GridName"]) == {f"Grid{column}_{row}" for column in range(1, 6) for row in (1, 2)}
    assert frame["AreaSqMi"].to_list() == pytest.approx([1] * 10, rel=0.01)
    first = dict(zip(frame["GridName"], frame["Grid"].to_list(), strict=True))["Grid1_1"][0]
    assert min(corner["x"] for corner in first) == pytest.approx(4.9)
    assert max(corner["y"] for corner in first) == pytest.approx(52.32)


@pytest.mark.parametrize("clip", ["False", "True"])
def test_a_grid_per_shape_repeats_its_row(tmp_path: Path, clip: str):
    """The shapes are 2.05 by 2.23 and 0.68 by 1.11 km."""
    result = grid_of(make_grid(2, "1", units="Kilometers", each=True, clip=clip), passes(3), wires=CHAIN)
    assert node_types(result, 2) == ["geo_make_grid", "select"]
    assert says(result, 2, "The input column 'Shape' is left out, as Alteryx seems to do")
    frame = RunFlow(result, tmp_path).frame(3)
    assert frame.columns == ["zone", "GridName", "Grid"]
    second = frame.filter(pl.col("zone") == 2)
    assert sorted(second["GridName"]) == ["Grid1_1", "Grid1_2"]
    assert frame.height == 9 + 2
    if clip == "True":
        assert sum(flat_area(cell) for cell in second["Grid"].to_list()) == pytest.approx(0.0001, rel=1e-6)
    else:
        assert sum(square_miles(cell) for cell in second["Grid"].to_list()) == pytest.approx(2 * 0.386102, rel=0.01)


def test_a_grid_of_a_grid_keeps_both_names_apart(tmp_path: Path):
    """The second grid lies over the cells of the first, whose column it leaves out."""
    result = grid_of(
        make_grid(2, each=True),
        make_grid(3, "0.5", "Grid", each=True, clip="True"),
        union(4),
        zones(5, "Grid"),
        wires=(*CHAIN, (2, "Output", 4, "Input"), (5, "Output", 4, "Input")),
    )
    assert outcome(result, 4) == ("converted", "converted")
    assert says(result, 3, "already has a column 'GridName', so the new one is called 'GridName_1'")
    assert says(result, 3, "already has a column 'Grid', so the new one is called 'Grid_1'")
    frame = RunFlow(result, tmp_path).frame(3)
    assert frame.columns == ["zone", "GridName", "GridName_1", "Grid_1"]
    behind_a_file = workflow([yxdb(1), make_grid(2, column="Grid", each=True)], CHAIN[0])
    assert nodes_of(behind_a_file, 2)[0].setting_input.geo_make_grid_input.output_column_name == "Grid_1"


def test_points_get_a_grid_too(tmp_path: Path):
    result = workflow([route(), make_grid(2, "100", "at", each=True)], CHAIN[0])
    frame = RunFlow(result, tmp_path).frame(2)
    assert frame.columns == ["route", "step", "GridName", "Grid"]
    assert frame["GridName"].to_list() == ["Grid1_1"] * 10


@pytest.mark.parametrize(
    ("spatial", "text"),
    [
        (
            process(3, "Combine", "Centroid", "Shape"),
            "'Centroid' holds points. The Spatial process node only takes polygons.",
        ),
        (
            poly_build(3, "ConvexHull", "Shape", "", None),
            "'Shape' holds polygons. The Build shapes node only takes points.",
        ),
        (
            make_grid(3, "1", "Centroid", each=True, clip="True"),
            "'Centroid' holds points. Clipping a grid only takes polygons.",
        ),
    ],
)
def test_a_kind_of_shape_the_node_cannot_take_is_a_placeholder(tmp_path: Path, spatial: str, text: str):
    source = typed(1, ["lon", "lat", "Shape"], [["1", "2", polygon_text(NORTH)]])
    result = workflow([source, tool(2, "CreatePoints", CREATE_POINTS), spatial], *CHAIN)
    assert outcome(result, 3) == ("placeholder", "option_unsupported")
    assert says(result, 3, text)
    assert RunFlow(result, tmp_path).frame(3).columns == ["lon", "lat", "Shape", "Centroid"]


def test_the_shape_tools_behind_a_column_the_import_cannot_follow_are_partial():
    source = tool(1, "DbFileInput", "<File>D:\\in.csv</File>")
    for spatial in (generalize(2, "1"), process(2, "Combine"), poly_build(2, "ConvexHull"), make_grid(2)):
        result = workflow([source, spatial], CHAIN[0])
        assert outcome(result, 2) == ("partial", "option_unsupported")
        assert says(result, 2, "back to where it was made. It has to be a geometry column")


# The fixture


def test_the_spatial_fixture_reports_every_tool():
    result = convert_yxmd(FIXTURE.read_bytes(), source_name=FIXTURE.name)
    found = {row.alteryx_tool_id: (row.status, node_types(result, row.alteryx_tool_id)) for row in result.report.rows}
    assert found == {
        1: ("converted", ["manual_input"]),
        2: ("converted", ["geo_create_points"]),
        3: ("converted", ["manual_input", "polars_code"]),
        4: ("converted", ["geo_spatial_match", "select"]),
        5: ("converted", ["union"]),
        6: ("partial", ["geo_create_points"]),
        7: ("partial", ["read", "polars_code"]),
        8: ("partial", ["geo_spatial_match", "read", "polars_code"]),
        9: ("placeholder", ["polars_code"]),
        10: ("placeholder", ["polars_code"]),
        11: ("partial", ["geo_buffer", "formula"]),
        12: ("partial", ["polars_code"]),
        13: ("partial", ["geo_buffer"]),
        14: ("partial", ["geo_spatial_info", "polars_code"]),
        15: ("partial", ["geo_distance"]),
        16: ("partial", ["geo_find_nearest"]),
        17: ("placeholder", ["polars_code"]),
        18: ("partial", ["geo_generalize", "select"]),
        19: ("partial", ["geo_spatial_process", "filter"]),
        20: ("partial", ["geo_build_shapes"]),
        21: ("partial", ["geo_build_shapes", "sort"]),
        22: ("partial", ["geo_make_grid"]),
        23: ("partial", ["geo_make_grid", "select"]),
    }
    assert nodes_of(result, 2)[0].setting_input.geo_create_points_input.crs == "EPSG:4326"
    assert match_settings(result, 4) == ("Centroid", "within", "Shape")


def test_the_generated_code_runs_without_geopolars():
    """A server where Polars code cannot use `geo` still reads the shapes."""
    result = convert_yxmd(FIXTURE.read_bytes(), source_name=FIXTURE.name)
    tools = (3, 7, 8, 12, 14)
    code = [code_of(node) for tool_id in tools for node in nodes_of(result, tool_id) if node.type == "polars_code"]
    assert len(code) == 5
    for body in code:
        polars_code_parser.get_executable(body, num_inputs=1)
        assert "geo." not in body


JOIN_ON_ID = (
    '<JoinInfo connection="Left"><Field field="id"/></JoinInfo><JoinInfo connection="Right"><Field field="id"/></JoinInfo>'
)


@pytest.mark.parametrize(("build", "group", "order"), [("ConvexHull", "Right_route", None), ("SequencePolyline", "", "Right_step")])
def test_the_fields_of_a_poly_build_have_their_alteryx_name_behind_a_join(tmp_path: Path, build: str, group: str, order: str):
    """The Join comes first in the file, so only the plan can tell it which name a later tool reads."""
    left = typed(1, ["id", "route", "step"], [["1", "x", "9"], ["2", "x", "9"], ["3", "x", "9"]])
    corners_ = [["1", "a", "1", point_text(0, 0)], ["2", "a", "2", point_text(1, 0)], ["3", "a", "3", point_text(1, 1)]]
    result = workflow(
        [left, typed(2, ["id", "route", "step", "at"], corners_), tool(3, "Join", JOIN_ON_ID), poly_build(4, build, group=group, order=order)],
        (1, "Output", 3, "Left"), (2, "Output", 3, "Right"), (3, "Join", 4, "Input"),
    )  # fmt: skip
    assert RunFlow(result, tmp_path).frame(4)["SpatialObj_Built"].null_count() == 0


def test_a_poly_build_behind_a_sort_says_that_ties_can_change_places():
    rows = [["a", "1", "0", "0"], ["a", "2", "1", "0"], ["a", "3", "1", "1"]]
    sort = tool(3, "Sort", '<SortInfo><Field field="route" order="Ascending"/></SortInfo>')
    chain = [typed(1, ["route", "step", "lon", "lat"], rows), tool(2, "CreatePoints", CREATE_POINTS), sort]
    wires = ((1, "Output", 2, "Input"), (2, "Output", 3, "Input"), (3, "Output", 4, "Input"))
    result = workflow([*chain, poly_build(4, "SequencePolygon", column="Centroid", order="")], *wires)
    assert report_row(result, 4).status == "partial"
    assert says(result, 4, "equal in every field of the Sort in front")


@pytest.mark.parametrize(("each", "warns"), [(True, True), (False, False)])
def test_a_grid_says_when_it_stops_the_run(each: bool, warns: bool):
    result = grid_of(make_grid(2, each=each))
    assert says(result, 2, "more than 1,000,000 cells stops the run")
    assert says(result, 2, "crosses itself stops the run") is warns


def test_a_tool_behind_one_that_was_not_converted_says_the_run_stops(tmp_path: Path):
    """Points cannot be combined, which only the data shows, so the plan still counts on the column."""
    shapes = typed(1, ["A", "B"], [[point_text(0, 0), polygon_text(NORTH)]])
    result = workflow([shapes, process(2, "Combine"), process(3, "Combine", "SpatialObj_Process", "B")], *CHAIN)
    assert report_row(result, 2).status == "placeholder"
    assert report_row(result, 3).status in ("partial", "placeholder")
    assert says(result, 3, "SpatialObj_Process")
    assert not RunFlow(result, tmp_path).info.success
