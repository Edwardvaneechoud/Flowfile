"""The Polars code the importer writes for Alteryx's spatial tools.

It turns Alteryx's shapes into geometry columns, draws a Trade Area of several sizes and splits what the Spatial info
node measured into Alteryx's columns. The templates are filled with :func:`fill`. None of this uses ``geo``, so it runs
where GeoPolars is not installed; the columns it makes are the ones GeoPolars reads all the same. The coordinate system
is written as ``EPSG:4326`` because a spatial node compares that text between its two inputs.
"""


def fill(template: str, **values: object) -> str:
    """*template* with every ``{name}`` replaced by the Python literal of its value."""
    return template.strip().format(**{name: repr(value) for name, value in values.items()})


TEXT_POINTS = """
text = pl.when(pl.col({column}).str.strip_chars() != "").then(pl.col({column}))
corner = text.str.json_decode(pl.Struct({{"coordinates": pl.List(pl.Float64)}})).struct.field("coordinates")
vertex = pl.Struct({{"x": pl.Float64, "y": pl.Float64}})
point = pl.Extension("geoarrow.point", vertex, '{{"crs":"EPSG:4326"}}')
drawn = pl.when(corner.is_not_null()).then(pl.struct(x=corner.list.get(0), y=corner.list.get(1)))
output_df = input_df.with_columns(drawn.ext.to(point).alias({column}))
"""
"""Typed-in ``{"type":"Point","coordinates":[x,y]}`` cells to points; an empty cell gives null."""

TEXT_POLYGONS = """
text = pl.when(pl.col({column}).str.strip_chars() != "").then(pl.col({column}))
numbers = pl.List(pl.List(pl.List(pl.Float64)))
rings = text.str.json_decode(pl.Struct({{"coordinates": numbers}})).struct.field("coordinates")
vertex = pl.Struct({{"x": pl.Float64, "y": pl.Float64}})
polygon = pl.Extension("geoarrow.polygon", pl.List(pl.List(vertex)), '{{"crs":"EPSG:4326"}}')
corner = pl.struct(x=pl.element().list.get(0), y=pl.element().list.get(1))
drawn = pl.when(rings.is_not_null()).then(rings.list.eval(pl.element().list.eval(corner)))
output_df = input_df.with_columns(drawn.ext.to(polygon).alias({column}))
"""
"""Typed-in ``{"type":"Polygon","coordinates":[[[x,y],...]]}`` cells to polygons; an empty cell gives null."""

SHAPES_YXDB = """
SHAPES = {shapes}  # "points", "lines" or "polygons"

shape, blob = pl.col({column}), pl.col("blob")
vertex = pl.Struct({{"x": pl.Float64, "y": pl.Float64}})
crs = '{{"crs":"EPSG:4326"}}'
kinds = {{"01000000": "points", "03000000": "lines", "05000000": "polygons"}}
kind = shape.bin.slice(0, 4).bin.encode("hex").replace_strict(kinds, default="unsupported shapes")
found = kind.filter(shape.is_not_null()).unique().sort().str.join(" and ")
stop = pl.format(
    "Column {{}} holds {{}}, but SHAPES in this Polars code node is {{}}: a geometry column holds one kind",
    pl.lit({column}),
    found,
    pl.lit(SHAPES),
)
wrong = shape.is_not_null() & (found != SHAPES)
checked = shape.is_not_null() & pl.when(wrong).then(stop).cast(pl.Int64).is_null()


def whole(at):
    return blob.bin.slice(at, 4).bin.reinterpret(dtype=pl.Int32, endianness="little").cast(pl.Int64)


def number(at):
    return blob.bin.slice(at, 8).bin.reinterpret(dtype=pl.Float64, endianness="little")


if SHAPES == "points":
    blob = shape
    drawn = pl.when(checked).then(pl.struct(x=number(4), y=number(12)))
    output_df = input_df.with_columns(drawn.ext.to(pl.Extension("geoarrow.point", vertex, crs)).alias({column}))
else:
    rows = input_df.with_row_index({row})
    lines = (
        rows.filter(checked)
        .select(pl.col({row}).alias("row"), shape.alias("blob"))
        .with_columns(rings=whole(36), points=whole(40))
        .with_columns(ring=pl.int_ranges(0, pl.col("rings")))
        .explode("ring")
        .with_columns(
            first=whole(44 + 4 * pl.col("ring")),
            last=pl.when(pl.col("ring") + 1 < pl.col("rings"))
            .then(whole(48 + 4 * pl.col("ring")))
            .otherwise("points"),
        )
        .with_columns(at=pl.int_ranges("first", "last"))
        .explode("at")
        .with_columns(at=44 + 4 * pl.col("rings") + 16 * pl.col("at"))
        .select("row", "ring", x=number(pl.col("at")), y=number(pl.col("at") + 8))
        .group_by("row", "ring", maintain_order=True)
        .agg(
            line=pl.struct("x", "y"),
            turn=(pl.col("x").diff() * (pl.col("y") + pl.col("y").shift() - 2 * pl.col("y").first())).sum(),
        )
    )
    geometry = pl.Extension("geoarrow.multilinestring", pl.List(pl.List(vertex)), crs)
    if SHAPES == "polygons":
        # a clockwise ring starts a new part, the others are its holes
        lines = (
            lines.with_columns(part=(pl.col("turn") > 0).cum_sum().over("row", order_by="ring"))
            .group_by("row", "part", maintain_order=True)
            .agg("line")
        )
        geometry = pl.Extension("geoarrow.multipolygon", pl.List(pl.List(pl.List(vertex))), crs)
    shapes = lines.group_by("row", maintain_order=True).agg(pl.col("line").alias({shape}))
    output_df = (
        rows.join(shapes, left_on={row}, right_on="row", how="left", maintain_order="left")
        .with_columns(pl.col({shape}).ext.to(geometry).alias({column}))
        .drop({row}, {shape})
    )
"""
"""The shape bytes of a ``.yxdb`` file to geometry: points, or lines or polygons of one or more parts.

A shape is the content of an ESRI shapefile record, little-endian: its type (int32) and then x and y for a point, or
a bounding box, the numbers of rings and of points, the index of each ring's first point, and the points. The run
stops when the column holds another kind than ``SHAPES`` says, and names what it found.
"""

CIRCLES = """
SIZES = {sizes}  # as typed in Alteryx; "2-5" is a ring
MILES = {miles}  # miles in one unit

point = pl.col({column}).ext.storage().struct
lon, lat = point.field("x"), point.field("y")
corners = pl.List(pl.List(pl.Struct({{"x": pl.Float64, "y": pl.Float64}})))
polygon = pl.Extension("geoarrow.polygon", corners, '{{"crs":"EPSG:4326"}}')


def nest(rings):
    return pl.concat_list([pl.struct(ring=ring) for ring in rings]).list.eval(pl.element().struct.field("ring"))


def circle(radius, direction):
    # Alteryx draws 100 corners in a flat plane around the point, 69.055 miles to a degree
    height = radius * MILES / 69.05504268594017
    turns = [pl.lit(direction * (step % 100) * 3.141592653589793 / 50) for step in range(101)]
    return pl.concat_list(
        [pl.struct(x=lon + height / lat.radians().cos() * turn.cos(), y=lat - height * turn.sin()) for turn in turns]
    )


def area(size):
    first, *rest = [float(part) for part in size.split("-")]
    second = rest[0] if rest else 0.0
    inner, outer = (second, first) if first > second else (first, second)
    return nest([circle(outer, 1)] + ([circle(inner, -1)] if inner else []))


areas = pl.concat_list(
    [pl.struct(area=pl.when(lon.is_not_null()).then(area(size)), size=pl.lit(size)) for size in SIZES]
)
output_df = (
    input_df.with_columns(areas.alias({helper}))
    .explode({helper})
    .with_columns(
        pl.col({helper}).struct.field("area").ext.to(polygon).alias({area}),
        pl.col({helper}).struct.field("size").alias({size}),
    )
    .drop({helper})
)
"""
"""One row per point and size with the area as a polygon, a ring with its hole, and the size as text.

Alteryx's circle has 100 corners in a flat plane around the point, on a sphere with a radius of 3956.5625 miles. That
is taken from circles Alteryx saved, and gives their corners to 1e-14 degrees.
"""

_FROM_AREA = {"AreaSqMi": "2589988.110336", "AreaSqKm": "1000000"}
_FROM_MIDDLE = {"CentroidX": 'middle.field("x")', "CentroidY": 'middle.field("y")'}
_FROM_BOX = {
    "BR_Left": "x.list.min()",
    "BR_Top": "y.list.max()",
    "BR_Right": "x.list.max()",
    "BR_Bottom": "y.list.min()",
}


def info_code(column: str, names: list[tuple[str, str]], shapes: dict[str, str], measured: list[str]) -> str:
    """Code that reads Alteryx's Spatial Info columns out of what the Spatial info node measured on *column*.

    *names* are Alteryx's columns with the name each gets, *shapes* those that are a shape with the measure it is, and
    *measured* the columns the node made, which are dropped. Areas arrive in square metres.
    """
    asked = {name for name, _new_name in names}
    lines = []
    if asked & _FROM_BOX.keys():
        lines += [
            f"box = pl.col({f'{column}_bounding_box'!r}).ext.storage().list.first()",
            'x = box.list.eval(pl.element().struct.field("x"))',
            'y = box.list.eval(pl.element().struct.field("y"))',
        ]
    if asked & _FROM_MIDDLE.keys():
        lines.append(f"middle = pl.col({f'{column}_centroid'!r}).ext.storage().struct")
    lines.append("output_df = input_df.with_columns(")
    for name, new_name in names:
        if name in shapes:
            value = f"pl.col({f'{column}_{shapes[name]}'!r})"
        elif name in _FROM_AREA:
            value = f"(pl.col({f'{column}_area'!r}) / {_FROM_AREA[name]})"
        else:
            value = {**_FROM_MIDDLE, **_FROM_BOX}[name]
        lines.append(f"    {value}.alias({new_name!r}),")
    lines.append(f").drop({', '.join(repr(name) for name in measured)})")
    return "\n".join(lines)
