"""Geometry columns: GeoArrow extension dtypes, computed on by GeoPolars where the ``geo`` extra is installed.

GeoPolars is imported on first use only, so a process without the extra still carries geometry columns.
"""

import io

import polars as pl

_PLAN_MARKERS = (b"geoarrow.", b"geopolars")
_ENCODED = ("geoarrow.wkt", "geoarrow.wkb")


def is_geometry(dtype: pl.DataType) -> bool:
    return isinstance(dtype, pl.BaseExtension) and dtype.ext_name().startswith("geoarrow.")


def register_geopolars() -> bool:
    """Load GeoPolars, which registers its dtypes in this process; ``False`` where it is not installed."""
    from shared import polars_code_parser  # a kernel gets that file alone, so the import and its safeguard live there

    return polars_code_parser.geopolars is not None


def read_plan(plan: bytes) -> pl.LazyFrame:
    """The serialised *plan*, with GeoPolars registered first when it names a geometry type or calls GeoPolars.

    Every plan the worker runs is read here. One made only of plugin calls (``geo.to_crs``) unpickles no Python, so
    nothing else would import the package, and its library then answers that ``geoarrow.point`` is not registered.
    """
    if any(marker in plan for marker in _PLAN_MARKERS):
        register_geopolars()
    return pl.LazyFrame.deserialize(io.BytesIO(plan))


def _to_wkt(name: str, dtype: pl.BaseExtension) -> pl.Expr:
    """Column *name*, a geometry in coordinates, as a ``geoarrow.wkt`` column. Needs GeoPolars."""
    import geopolars as geo

    column = pl.col(name)
    return geo.to_wkt(geo.to_polygon(column) if dtype.ext_name() == "geoarrow.box" else column).alias(name)


def geometry_preview(df: pl.DataFrame) -> pl.DataFrame:
    """*df* with its geometries as readable WKT, still typed as geometry (``geoarrow.wkt``).

    A column GeoPolars cannot write, or every one where it is not installed, stays as it is: a preview never fails.
    """
    for name, dtype in df.schema.items():
        if is_geometry(dtype) and dtype.ext_name() not in _ENCODED and register_geopolars():
            try:
                df = df.with_columns(_to_wkt(name, dtype))
            except Exception:
                continue
    return df


def geometry_as_text(frame):
    """*frame* (lazy or eager) with its geometries as plain text, for a file or database that holds no geometry type.

    A geometry becomes WKT; a ``geoarrow.wkb`` column becomes hex, since its bytes do not say one kind.

    Raises:
        ValueError: A column needs GeoPolars to be written as WKT, and it is not installed.
    """
    register_geopolars()  # before the schema is read: a scan keeps the types it first resolved
    columns = []
    for name, dtype in frame.collect_schema().items():
        if not is_geometry(dtype):
            continue
        if dtype.ext_name() == "geoarrow.wkt":
            columns.append(pl.col(name).ext.storage())
        elif dtype.ext_name() == "geoarrow.wkb":
            columns.append(pl.col(name).ext.storage().bin.encode("hex"))
        elif register_geopolars():
            columns.append(_to_wkt(name, dtype).ext.storage())
        else:
            raise ValueError(
                f'Writing the geometry column "{name}" as text needs GeoPolars, which is not installed here: '
                'pip install "flowfile[geo]"'
            )
    return frame.with_columns(columns) if columns else frame
