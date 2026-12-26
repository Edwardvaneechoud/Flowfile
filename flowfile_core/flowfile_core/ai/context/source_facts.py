"""What a flow's sources hold, in a few lines a model can build on: each column's type, a few of its values, how many
are missing, its lowest and highest, and whether a value repeats.

Without them a model reads ``discount_pct`` as a fraction where the column holds 5, 10 and 25, joins on a key that
repeats, and groups text dates as if they were dates. The numbers come from one row computed on the flow's compute
backend over at most :data:`ROWS_READ` rows, are kept per version of the data, and are waited for only so long: a source
that takes longer is left out of this message and is ready for the next one.

:func:`source_plan` gives a plan only for a source the person may read and that reads without running a step: a plain
local file (parquet, ipc, ndjson, UTF-8 csv) inside their places, or a plain Read from Catalog step of this install's
stored tables. Whether the values may go to a model is the caller's question (:mod:`flowfile_core.ai.data_rule`);
:func:`facts_lines` with ``values`` false writes names and types only.
"""

from __future__ import annotations

import concurrent.futures
import logging
import os
import re
import threading
from collections import OrderedDict
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from typing import Any

import polars as pl

from shared.dtype_utils import dtype_text

logger = logging.getLogger(__name__)

ROWS_READ = 200_000
SHOWN_VALUES = 5
ALL_VALUES = 12
SHOWN_CHARS = 40
MAX_COLUMNS = 40
MAX_SOURCES = 6
WAIT_SECONDS = 5.0
_CACHE_MAX_ENTRIES = 128
_SEPARATORS = (",", ";", "\t", "|")
_FILE_TYPES = {
    ".csv": "csv", ".tsv": "csv", ".txt": "csv", ".parquet": "parquet", ".ipc": "ipc", ".arrow": "ipc",
    ".feather": "ipc", ".ndjson": "ndjson", ".jsonl": "ndjson",
}  # fmt: skip

_LOCK = threading.Lock()
_CACHE: OrderedDict[tuple[Any, ...], SourceFacts] = OrderedDict()
_IN_FLIGHT: dict[tuple[Any, ...], concurrent.futures.Future] = {}


@dataclass(frozen=True)
class ColumnFacts:
    """One column: ``different`` counts its distinct values without missing ones; ``low`` and ``high`` are given for
    numbers and dates only."""

    name: str
    dtype: str
    missing: int = 0
    different: int = 0
    values: tuple[str, ...] = ()
    low: str | None = None
    high: str | None = None


@dataclass(frozen=True)
class SourceFacts:
    """A source's rows and columns; ``capped`` when only the first ``rows`` rows were read. ``separator`` is a csv
    file's, when it is not a comma."""

    rows: int
    columns: tuple[ColumnFacts, ...]
    capped: bool = False
    separator: str | None = None

    def column(self, name: str) -> ColumnFacts | None:
        return next((c for c in self.columns if c.name == name), None)

    def repeats(self, keys: Sequence[str]) -> int:
        """How many rows hold a value of the one key column that another row holds too, at least; 0 when none does or
        it cannot be told (more than one key, an unknown column)."""
        found = self.column(keys[0]) if len(keys) == 1 else None
        return max(self.rows - found.missing - found.different, 0) if found else 0


def clear_cache() -> None:
    """Forget every source's facts (used by tests)."""
    with _LOCK:
        _CACHE.clear()
        _IN_FLIGHT.clear()


def separator_of(path: str) -> str:
    """The separator a csv file's first line holds most of, a comma when none stands out."""
    try:
        with open(path, encoding="utf-8", errors="replace") as file:
            first = file.readline(65_536)
    except OSError:
        return ","
    outside = re.sub(r'"[^"]*"', "", first)
    best = max(_SEPARATORS, key=outside.count)
    return best if outside.count(best) else ","


def file_settings(path: str, user_id: int) -> Any | None:
    """Read settings for a local file by its extension, a csv with the separator its first line shows; ``None`` for a
    kind of file whose facts are not read, and, before anything of it is opened, for one that is not there or that
    the person may not read."""
    from flowfile_core.fileExplorer import workspace
    from flowfile_core.schemas.input_schema import ReceivedTable

    file_type = _FILE_TYPES.get(os.path.splitext(path)[1].lower())
    path = os.path.expanduser(path)
    if file_type is None or not os.path.isfile(path):
        return None
    try:
        workspace.require_data_paths(workspace.running_person(user_id), path)
    except workspace.NotYours:
        return None
    received = ReceivedTable.create_from_path(path, file_type)
    if file_type == "csv":
        received.table_settings.delimiter = separator_of(path)
    return received


def _file_plan(received: Any, user_id: int) -> tuple[pl.LazyFrame, tuple[Any, ...]] | None:
    """The plan of a plain local file read and the key its facts are kept under; ``None`` when the person may not read
    it, it is not there, or its kind is not read."""
    from flowfile_core.fileExplorer import workspace
    from flowfile_core.flowfile.flow_data_engine.create import funcs
    from shared.path_utils import is_utf8_encoding, refuse_cloud_path

    scanners = {
        "parquet": funcs.create_from_path_parquet,
        "ipc": funcs.create_from_path_ipc,
        "ndjson": funcs.create_from_path_ndjson,
        "csv": funcs.create_from_path_csv,
    }
    scanner = scanners.get(received.file_type)
    if scanner is None or getattr(received, "scan_mode", "file") == "directory":
        return None
    if received.file_type == "csv" and not is_utf8_encoding(getattr(received.table_settings, "encoding", None)):
        return None
    received = received.model_copy(deep=True)
    refuse_cloud_path(received.path, received.file_type)
    received.set_absolute_filepath()
    path = received.abs_file_path
    if not path or not os.path.isfile(path):
        return None
    workspace.require_data_paths(workspace.running_person(user_id), path, shown=received.path)
    stat = os.stat(path)
    key = ("file", path, stat.st_mtime_ns, stat.st_size, received.table_settings.model_dump_json())
    return scanner(received), key


def _table_plan(settings: Any, user_id: int, backend: Any) -> tuple[pl.LazyFrame, tuple[Any, ...]] | None:
    """The plan of a plain Read from Catalog step's stored table and its key; ``None`` for any other catalog read."""
    from flowfile_core.ai import node_policy
    from flowfile_core.ai.context.catalog_samples import _version_token
    from flowfile_core.catalog.services.virtual_tables import stored_table_scan
    from flowfile_core.database.connection import get_db_context
    from flowfile_core.database.models import CatalogTable

    if settings.delta_version is not None or (settings.cdc_mode or "off") != "off":
        return None
    if getattr(settings, "scd2_view", None) not in (None, "all"):
        return None
    pinned = node_policy.catalog_read_check(settings, user_id)
    if pinned is None or pinned.catalog_table_id is None:
        return None
    with get_db_context() as db:
        table = db.get(CatalogTable, pinned.catalog_table_id)
        token = _version_token(table) if table is not None else None
        if token is None:
            return None
        return stored_table_scan(table, user_id, backend), token


def source_plan(node: Any, user_id: int, backend: Any) -> tuple[pl.LazyFrame, tuple[Any, ...]] | None:
    """The plan of a source step's rows and the key its facts are kept under, or ``None`` (see the module)."""
    from flowfile_core.ai import node_policy

    settings = getattr(node, "setting_input", None)
    if settings is None:
        return None
    if node.node_type == "catalog_reader":
        return _table_plan(settings, user_id, backend)
    received = getattr(settings, "received_file", None)
    if node.node_type != "read" or received is None or node_policy._reads_a_url(settings):
        return None
    return _file_plan(received, user_id)


def _measures(schema: pl.Schema) -> list[pl.Expr]:
    out: list[pl.Expr] = [pl.len().alias("rows")]
    for i, (name, dtype) in enumerate(list(schema.items())[:MAX_COLUMNS]):
        column = pl.col(name)
        out.append(column.null_count().alias(f"missing_{i}"))
        if dtype.is_nested() or dtype in (pl.Binary, pl.Object, pl.Null):
            continue
        held = column.drop_nulls()
        distinct = held.unique(maintain_order=True)
        out.append(distinct.len().alias(f"different_{i}"))
        out.append(distinct.head(ALL_VALUES).cast(pl.String).implode().alias(f"values_{i}"))
        if dtype.is_numeric() or dtype.is_temporal():
            out.append(held.min().cast(pl.String).alias(f"low_{i}"))
            out.append(held.max().cast(pl.String).alias(f"high_{i}"))
    return out


_MIDNIGHT = re.compile(r" 00:00:00(?:\.0+)?$")
_NO_FRACTION = re.compile(r"(?<=:\d\d)\.0+$")


def _plain(value: str, dtype: pl.DataType) -> str:
    """A date and time without the zeros that say nothing."""
    return _NO_FRACTION.sub("", _MIDNIGHT.sub("", value)) if isinstance(dtype, pl.Datetime) else value


def _masked(values: Iterable[Any], dtype: pl.DataType) -> tuple[str, ...]:
    """Values as a prompt may show them: masked as every sample is, one short line each, text in quotes so a space or
    a comma in it shows."""
    from flowfile_core.ai.safety import scrub_value_regex

    texts = [str(scrub_value_regex(value)).replace("\n", " ") for value in values if value is not None]
    short = (t if len(t) <= SHOWN_CHARS else f"{t[: SHOWN_CHARS - 3]}..." for t in texts)
    return tuple(f'"{t}"' if dtype in (pl.String, pl.Categorical) else _plain(t, dtype) for t in short)


def _measure(plan: pl.LazyFrame, backend: Any, separator: str | None = None) -> SourceFacts:
    from flowfile_core.flowfile.flow_data_engine import bounded

    plan = plan.head(ROWS_READ)
    schema = plan.collect_schema()
    row = bounded.single_row(backend, plan.select(_measures(schema)), "no rows")
    columns = tuple(
        ColumnFacts(
            name=name,
            dtype=dtype_text(dtype.base_type() if not dtype.is_nested() else dtype),
            missing=row.get(f"missing_{i}") or 0,
            different=row.get(f"different_{i}") or 0,
            values=_masked(row.get(f"values_{i}") or [], dtype),
            low=_plain(low, dtype) if (low := row.get(f"low_{i}")) is not None else None,
            high=_plain(high, dtype) if (high := row.get(f"high_{i}")) is not None else None,
        )
        for i, (name, dtype) in enumerate(list(schema.items())[:MAX_COLUMNS])
    )
    return SourceFacts(row["rows"], columns, capped=row["rows"] >= ROWS_READ, separator=separator)


def _facts_soon(planned: tuple[pl.LazyFrame, tuple[Any, ...]], backend: Any, separator: str | None) -> Any:
    """The facts when they are kept, else a future that reads and keeps them; one read per version at a time."""
    from flowfile_core.ai.context.catalog_samples import _executor

    plan, key = planned

    def read() -> SourceFacts:
        try:
            facts = _measure(plan, backend, separator)
            with _LOCK:
                _CACHE[key] = facts
                _CACHE.move_to_end(key)
                while len(_CACHE) > _CACHE_MAX_ENTRIES:
                    _CACHE.popitem(last=False)
            return facts
        finally:
            with _LOCK:
                _IN_FLIGHT.pop(key, None)

    with _LOCK:
        if key in _CACHE:
            _CACHE.move_to_end(key)
            return _CACHE[key]
        if key not in _IN_FLIGHT:
            _IN_FLIGHT[key] = _executor().submit(read)
        return _IN_FLIGHT[key]


def _separator(received: Any) -> str | None:
    found = getattr(getattr(received, "table_settings", None), "delimiter", None)
    return found if getattr(received, "file_type", None) == "csv" and found != "," else None


def facts_of(sources: dict[Any, Any], flow: Any, user_id: int, *, wait: float = WAIT_SECONDS) -> dict[Any, SourceFacts]:
    """The facts of each source under its key: a source step of ``flow``, or a file's read settings
    (:func:`file_settings`). At most :data:`MAX_SOURCES`; one that cannot be read, or not in ``wait`` seconds together,
    is left out."""
    from flowfile_core.flowfile.execution.context import current_context

    if not sources:
        return {}
    try:
        backend = current_context(flow).backend
    except Exception:  # noqa: BLE001
        logger.debug("source facts: no backend for flow %s", getattr(flow, "flow_id", None), exc_info=True)
        return {}
    waiting: dict[Any, Any] = {}
    for key, source in list(sources.items())[:MAX_SOURCES]:
        try:
            is_node = hasattr(source, "node_type")
            planned = source_plan(source, user_id, backend) if is_node else _file_plan(source, user_id)
            if planned is not None:
                received = getattr(source.setting_input, "received_file", None) if is_node else source
                waiting[key] = _facts_soon(planned, backend, _separator(received))
        except Exception:  # noqa: BLE001
            logger.debug("source facts: %s could not be read", key, exc_info=True)
    futures = [f for f in waiting.values() if isinstance(f, concurrent.futures.Future)]
    concurrent.futures.wait(futures, timeout=wait)
    found: dict[Any, SourceFacts] = {}
    for key, facts in waiting.items():
        if isinstance(facts, SourceFacts):
            found[key] = facts
        elif facts.done() and facts.exception() is None:
            found[key] = facts.result()
    return found


def _column_line(column: ColumnFacts, facts: SourceFacts) -> str:
    said: list[str] = []
    held = facts.rows - column.missing
    if column.low is not None and column.different > 1:
        said.append(f"{column.low} to {column.high}")
    if column.values:
        every = column.different <= len(column.values)
        shown = ", ".join(column.values if every else column.values[:SHOWN_VALUES])
        said.append(f"only {shown}" if every else f"such as {shown}")
    if held and column.different == held:
        said.append("no value repeats")
    elif column.different and column.different < held:
        said.append(f"{column.different} different values in {held} rows")
    if column.missing:
        said.append(f"{column.missing} missing")
    return f"  - {column.name} ({column.dtype})" + (f": {'; '.join(said)}" if said else "")


def facts_lines(label: str, facts: SourceFacts, *, values: bool) -> list[str]:
    """A source as the prompt shows it: a line naming it by ``label``, then one per column."""
    if not values:
        return [f"- {label}", *(f"  - {c.name} ({c.dtype})" for c in facts.columns)]
    rows = f"the first {facts.rows:,} rows" if facts.capped else f"{facts.rows:,} rows"
    return [f"- {label}: {rows}", *(_column_line(c, facts) for c in facts.columns)]


__all__ = [
    "ColumnFacts",
    "MAX_COLUMNS",
    "SourceFacts",
    "clear_cache",
    "facts_lines",
    "facts_of",
    "file_settings",
    "separator_of",
    "source_plan",
]
