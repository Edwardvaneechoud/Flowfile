"""Convert Alteryx ``.yxdb`` files into Parquet (or CSV).

Reading is delegated to ``flowfile_yxdb``, which reads both layouts Alteryx writes under the one
extension: the classic engine's and the AMP engine's. This module decodes no records itself.

The Read node opens a ``.yxdb`` directly, so an imported workflow needs no conversion.
``flowfile convert yxdb`` turns a folder of Alteryx data into files other tools read;
``<stem>.parquet`` is written beside the source unless a destination is given.

The column types are ``flowfile_yxdb``'s, so a converted file and a direct read of the same
``.yxdb`` agree:

==============  =====================  ==================================================
Alteryx         Polars                 Note
==============  =====================  ==================================================
Bool            Boolean
Byte            UInt8
Int16           Int16
Int32           Int32
Int64           Int64
Float           Float32
Double          Float64
FixedDecimal    Decimal(38, scale)
String          String
WString         String
V_String        String
V_WString       String
Date            Date
DateTime        Datetime("us")
Time            Time
Blob            Binary
SpatialObj      Binary                 Alteryx's raw shape bytes, with a warning
==============  =====================  ==================================================

Nulls stay null; a file holding zero records yields an empty frame with the full schema. A record
that does not decode exactly raises ``flowfile_yxdb.DecodeError`` naming the record and field.
"""

from __future__ import annotations

import time
from dataclasses import dataclass, field
from pathlib import Path

import flowfile_yxdb
import polars as pl

__all__ = ["ConversionStats", "convert_tree", "convert_yxdb", "read_yxdb"]


@dataclass
class ConversionStats:
    """What happened to one file: the line the CLI prints and what the tests assert on."""

    source: Path
    destination: Path | None = None
    rows: int = 0
    columns: int = 0
    seconds: float = 0.0
    warnings: list[str] = field(default_factory=list)
    skipped: bool = False
    error: str | None = None

    @property
    def ok(self) -> bool:
        return self.error is None


def convert_yxdb(src: Path, dst: Path | None = None, *, csv: bool = False, overwrite: bool = False) -> ConversionStats:
    """Convert one ``.yxdb`` file to Parquet (or CSV).

    ``dst`` defaults to ``<stem>.parquet`` beside the source. An existing destination is kept
    unless ``overwrite`` is set, so a run over a large tree is resumable.

    Raises:
        flowfile_yxdb.YxdbError: the file is not a ``.yxdb`` or a record does not decode.
    """
    src = Path(src)
    suffix = ".csv" if csv else ".parquet"
    dst = Path(dst) if dst is not None else src.with_suffix(suffix)
    if dst.exists() and not overwrite:
        return ConversionStats(source=src, destination=dst, skipped=True)

    started = time.perf_counter()
    frame, warnings = read_yxdb(src)
    if csv:
        frame, csv_warnings = _csv_safe(frame)
        warnings.extend(csv_warnings)
    dst.parent.mkdir(parents=True, exist_ok=True)
    if csv:
        frame.write_csv(dst)
    else:
        frame.write_parquet(dst)
    return ConversionStats(src, dst, frame.height, frame.width, time.perf_counter() - started, warnings)


def convert_tree(
    src_dir: Path, dst_dir: Path | None = None, *, csv: bool = False, overwrite: bool = False
) -> list[ConversionStats]:
    """Convert every ``.yxdb`` under ``src_dir``, mirroring the tree under ``dst_dir``.

    A file that cannot be read is recorded on its own :class:`ConversionStats` rather than
    raised, so one unreadable file never stops the walk.
    """
    src_dir = Path(src_dir)
    results: list[ConversionStats] = []
    for path in sorted(src_dir.rglob("*.yxdb")):
        target = None
        if dst_dir is not None:
            target = Path(dst_dir) / path.relative_to(src_dir).with_suffix(".csv" if csv else ".parquet")
        try:
            results.append(convert_yxdb(path, target, csv=csv, overwrite=overwrite))
        except Exception as exc:
            reason = str(exc) if isinstance(exc, flowfile_yxdb.YxdbError) else f"{type(exc).__name__}: {exc}"
            results.append(ConversionStats(source=path, error=reason))
    return results


def read_yxdb(src: Path) -> tuple[pl.DataFrame, list[str]]:
    """Read a ``.yxdb`` from either engine into a Polars frame, plus the warnings about its columns."""
    src = Path(src)
    warnings = [
        f"'{f.name}' holds Alteryx spatial objects; kept as raw bytes."
        for f in flowfile_yxdb.read_schema(src)
        if f.type == "SpatialObj"
    ]
    return flowfile_yxdb.read_yxdb(src), warnings


def _csv_safe(frame: pl.DataFrame) -> tuple[pl.DataFrame, list[str]]:
    """CSV cannot hold raw bytes, so binary columns go out hex-encoded."""
    binary = [name for name, dtype in frame.schema.items() if dtype == pl.Binary]
    if not binary:
        return frame, []
    encoded = frame.with_columns([pl.col(name).bin.encode("hex") for name in binary])
    return encoded, [f"binary column(s) {', '.join(binary)} were hex-encoded for CSV."]
