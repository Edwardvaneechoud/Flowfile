"""What a flow's sources hold, in a few lines a model can build on: each column's type, a few of its values, how many
are missing, its lowest and highest, and whether a value repeats.

Without them a model reads ``discount_pct`` as a fraction where the column holds 5, 10 and 25, joins on a key that
repeats, and groups text dates as if they were dates. The numbers come from one row computed on the flow's compute
backend over at most :data:`ROWS_READ` rows, are kept per version of the data, and are waited for only so long: a source
that takes longer is left out of this message and is ready for the next one.

:func:`source_plan` gives a plan only for a source the person may read and that reads without running a step: a plain
local file (parquet, ipc, ndjson, UTF-8 csv) inside their places, or a plain Read from Catalog step of this install's
stored tables. Of a source with more than :data:`MAX_COLUMNS` columns that many are read: first the ones the person's
message names, then the ones the flow's steps read, then the others by position (:func:`_picked`), and the last line
says how many are not shown. A name that is matched by accident only changes which columns are among them.

Whether the values may go to a model is the caller's question (:mod:`flowfile_core.ai.data_rule`);
:func:`facts_lines` with ``values`` false writes names and types only.
"""

from __future__ import annotations

import concurrent.futures
import functools
import logging
import os
import re
import threading
from collections import Counter, OrderedDict
from collections.abc import Iterable, Sequence
from dataclasses import dataclass, replace
from typing import Any

import polars as pl
from pydantic import BaseModel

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
    numbers, dates and times only, and not when one of the values read is masked."""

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
    file's, when it is not a comma. ``names`` holds every column of a source with more than :data:`MAX_COLUMNS`, in
    its own order, and is empty for any other: all of its columns are in ``columns``."""

    rows: int
    columns: tuple[ColumnFacts, ...]
    capped: bool = False
    separator: str | None = None
    names: tuple[str, ...] = ()

    @property
    def not_shown(self) -> int:
        """How many columns of the source are not in ``columns``."""
        return max(len(self.names) - len(self.columns), 0)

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


@functools.cache
def file_ending() -> re.Pattern[str]:
    """The ending of a file of a kind Flowfile reads, whether or not its facts are read here: the endings a Read step
    is made for (the workflow importer's table) and the ones the file manager takes, so a kind added there counts here.
    Both are imported on the first call: neither is needed to import this module."""
    from flowfile_core.flowfile.converters.alteryx.mappers import _READ_FILE_TYPES
    from flowfile_core.routes.file_manager import ALLOWED_EXTENSIONS

    endings = sorted({*_READ_FILE_TYPES, *ALLOWED_EXTENSIONS, *(e[1:] for e in _FILE_TYPES)}, key=len, reverse=True)
    return re.compile(rf"\.(?:{'|'.join(map(re.escape, endings))})\b", re.IGNORECASE)


def names_a_file(text: str) -> bool:
    """Whether ``text`` holds a file name with such an ending; the ending alone (``as .csv``) is no name."""
    return any(
        found.start() and not re.match(r"[\s./\\\"'`(]", text[found.start() - 1])
        for found in file_ending().finditer(text)
    )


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


def local_file(received: Any, user_id: int) -> tuple[Any, Any] | None:
    """The plain local file ``received`` names (parquet, ipc, ndjson, UTF-8 csv), as its own copy with the whole path
    filled in, and the function that makes its plan; ``None`` for another kind, a folder, or one that is not there.
    Raises for a cloud path and for a file the person may not read."""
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
    return received, scanner


def _file_plan(received: Any, user_id: int) -> tuple[pl.LazyFrame, tuple[Any, ...]] | None:
    """The plan of a plain local file read and the key its facts are kept under; ``None`` when :func:`local_file` finds
    none."""
    found = local_file(received, user_id)
    if found is None:
        return None
    received, scanner = found
    path = received.abs_file_path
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


def _holds_whole(text: str, name: str) -> bool:
    """Whether ``text`` holds ``name`` with no letter, digit or underscore right before or after it. A search by hand,
    since a pattern per column takes seconds to compile on a source of thousands of columns."""
    at = text.find(name)
    while at >= 0:
        beside = text[at - 1 : at] + text[at + len(name) : at + len(name) + 1]
        if not any(c.isalnum() or c == "_" for c in beside):
            return True
        at = text.find(name, at + 1)
    return False


def _named_in(names: Sequence[str], text: str) -> list[str]:
    """The columns of ``names`` that ``text`` holds as whole words, whatever their case, in the order of ``names``."""
    text = text.casefold()
    words = set(re.findall(r"\w+", text))

    def held(name: str) -> bool:
        name = name.casefold()
        if re.fullmatch(r"\w+", name):
            return name in words
        return bool(name.strip()) and _holds_whole(text, name)

    return [name for name in names if held(name)]


def _strings(value: Any) -> Iterable[str]:
    """Every text in a step's settings, without the columns it drops."""
    if isinstance(value, str):
        yield value
    elif isinstance(value, BaseModel):
        if getattr(value, "keep", True) is not False:
            yield from _strings([getattr(value, name, None) for name in type(value).model_fields])
    elif isinstance(value, dict):
        yield from _strings([*value, *value.values()])
    elif isinstance(value, list | tuple | set):
        for item in value:
            yield from _strings(item)


def _step_texts(flow: Any) -> list[str]:
    """The settings of each step of ``flow`` that reads from another one, as text: what may name a column."""
    from flowfile_core.ai.tools.classification import classify_node_type

    steps = [n for n in getattr(flow, "nodes", None) or [] if classify_node_type(n.node_type) != "source"]
    return ["\n".join(_strings(step.setting_input)) for step in steps]


def _wanted(names: Sequence[str], request: str, steps: Sequence[str]) -> list[str]:
    """The columns of ``names`` to read first: the ones ``request`` names, then the ones the flow's ``steps`` name,
    the one most steps name first, so a Select or a Join that lists every column does not hide the one a filter
    reads. At most :data:`MAX_COLUMNS`."""
    named = Counter(name for step in steps for name in _named_in(names, step))
    by_step = sorted((name for name in names if name in named), key=lambda name: -named[name])
    first = dict.fromkeys([*_named_in(names, request), *by_step])
    return list(first)[:MAX_COLUMNS]


def _picked(names: Sequence[str], request: str, steps: Sequence[str]) -> list[str]:
    """The columns of a source with the columns ``names`` that are read, in the order they are shown: all of them by
    position up to :data:`MAX_COLUMNS`, else that many with :func:`_wanted` first."""
    if len(names) <= MAX_COLUMNS:
        return list(names)
    return list(dict.fromkeys([*_wanted(names, request, steps), *names]))[:MAX_COLUMNS]


def _text(value: pl.Expr, dtype: pl.DataType) -> pl.Expr:
    """``value`` as text; Polars casts no Duration to one."""
    return value.dt.to_string("polars") if isinstance(dtype, pl.Duration) else value.cast(pl.String)


def _measures(schema: pl.Schema, values: bool = True) -> list[pl.Expr]:
    """One row of measures over each column, without ``values`` only its counts. A nested or an extension column (a
    geometry) is only counted for missing values."""
    out: list[pl.Expr] = [pl.len().alias("rows")]
    for i, (name, dtype) in enumerate(schema.items()):
        column = pl.col(name)
        out.append(column.null_count().alias(f"missing_{i}"))
        if dtype.is_nested() or isinstance(dtype, pl.BaseExtension) or dtype in (pl.Binary, pl.Object, pl.Null):
            continue
        held = column.drop_nulls()
        distinct = held.unique(maintain_order=True)
        out.append(distinct.len().alias(f"different_{i}"))
        if not values:
            continue
        out.append(_text(distinct.head(ALL_VALUES), dtype).implode().alias(f"values_{i}"))
        if dtype.is_numeric() or dtype.is_temporal():
            out.append(_text(held.min(), dtype).alias(f"low_{i}"))
            out.append(_text(held.max(), dtype).alias(f"high_{i}"))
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


def _range(row: dict[str, Any], i: int, dtype: pl.DataType) -> tuple[str | None, str | None]:
    """The lowest and highest value of column ``i``, or neither when the scrubber masks one of them or a value beside
    them: a range would then show whole what the values hide."""
    from flowfile_core.ai.safety import scrub_value_regex

    low, high = row.get(f"low_{i}"), row.get(f"high_{i}")
    if low is None or high is None:
        return None, None
    if any(scrub_value_regex(value) != value for value in (low, high, *(row.get(f"values_{i}") or []))):
        return None, None
    return _plain(low, dtype), _plain(high, dtype)


def _polars_said_no(error: Exception) -> bool:
    """Whether ``error`` is Polars failing on the plan it was given, also where a worker ran it: the worker's text then
    starts with the Polars exception's name. A worker that is out of reach, silent, too slow or gone says nothing of
    the plan."""
    from flowfile_core.ai.data_rule import exception_kind
    from flowfile_core.flowfile.execution.errors import TaskFailed

    return isinstance(error, pl.exceptions.PolarsError) or (
        isinstance(error, TaskFailed) and exception_kind(str(error)) is not None
    )


def _measured(plan: pl.LazyFrame, schema: pl.Schema, backend: Any) -> dict[str, Any]:
    """The row of measures of ``plan``, only its counts when Polars cannot work out a value of some column: one such
    column would else hide what every other one holds. No other failure is asked about again, as a worker that does
    not answer would hold a thread of the shared pool twice as long."""
    from flowfile_core.flowfile.flow_data_engine import bounded

    try:
        return bounded.single_row(backend, plan.select(_measures(schema)), "no rows")
    except Exception as exc:
        if not _polars_said_no(exc):
            raise
        logger.debug("source facts: only counts are read", exc_info=True)
        return bounded.single_row(backend, plan.select(_measures(schema, values=False)), "no rows")


def _measure(
    plan: pl.LazyFrame, backend: Any, separator: str | None = None, request: str = "", steps: Sequence[str] = ()
) -> SourceFacts:
    plan = plan.head(ROWS_READ)
    schema = plan.collect_schema()
    names = tuple(schema)
    schema = pl.Schema({name: schema[name] for name in _picked(names, request, steps)})
    row = _measured(plan, schema, backend)
    ranges = [_range(row, i, dtype) for i, dtype in enumerate(schema.values())]
    columns = tuple(
        ColumnFacts(
            name=name,
            dtype=dtype_text(dtype.base_type() if not dtype.is_nested() else dtype),
            missing=row.get(f"missing_{i}") or 0,
            different=row.get(f"different_{i}") or 0,
            values=_masked(row.get(f"values_{i}") or [], dtype),
            low=ranges[i][0],
            high=ranges[i][1],
        )
        for i, (name, dtype) in enumerate(schema.items())
    )
    return SourceFacts(
        row["rows"],
        columns,
        capped=row["rows"] >= ROWS_READ,
        separator=separator,
        names=names if len(names) > MAX_COLUMNS else (),
    )


def _kept(key: tuple[Any, ...]) -> SourceFacts | None:
    with _LOCK:
        if key in _CACHE:
            _CACHE.move_to_end(key)
        return _CACHE.get(key)


def _ordered(facts: SourceFacts, request: str, steps: Sequence[str]) -> SourceFacts | None:
    """Kept ``facts`` in the order this request shows them, ``None`` when a column it wants was not read."""
    if not facts.names:
        return facts
    held = {column.name: column for column in facts.columns}
    wanted = _wanted(facts.names, request, steps)
    if not held.keys() >= set(wanted):
        return None
    order = dict.fromkeys([*wanted, *(name for name in facts.names if name in held)])
    return replace(facts, columns=tuple(held[name] for name in order))


def _facts_soon(
    planned: tuple[pl.LazyFrame, tuple[Any, ...]],
    backend: Any,
    separator: str | None,
    request: str | None,
    steps: Sequence[str],
) -> Any:
    """The facts when they are kept, else a future that reads and keeps them; one read per version at a time, so a
    request that comes in during one gets the columns that read picked. Kept facts that miss a column ``request``
    or ``steps`` name are read again; with no ``request`` they do as they are."""
    from flowfile_core.ai.context.catalog_samples import _executor

    plan, key = planned
    kept = _kept(key)
    if kept is not None and (found := kept if request is None else _ordered(kept, request, steps)) is not None:
        return found

    def read() -> SourceFacts:
        try:
            facts = _measure(plan, backend, separator, request or "", steps)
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
        if key not in _IN_FLIGHT:
            _IN_FLIGHT[key] = _executor().submit(read)
        return _IN_FLIGHT[key]


def _separator(received: Any) -> str | None:
    found = getattr(getattr(received, "table_settings", None), "delimiter", None)
    return found if getattr(received, "file_type", None) == "csv" and found != "," else None


def facts_of(
    sources: dict[Any, Any], flow: Any, user_id: int, *, wait: float = WAIT_SECONDS, request: str | None = None
) -> dict[Any, SourceFacts]:
    """The facts of each source under its key: a source step of ``flow``, or a file's read settings
    (:func:`file_settings`). At most :data:`MAX_SOURCES`; one that cannot be read, or not in ``wait`` seconds together,
    is left out.

    ``request`` is the person's latest message, which decides with the steps of ``flow`` which columns of a wide
    source are read (see the module). When that takes a new read that is not done in time, the facts kept before it are
    given. A caller that shows no columns leaves it out and gets the kept facts whatever columns they hold."""
    from flowfile_core.flowfile.execution.context import current_context

    if not sources:
        return {}
    try:
        backend = current_context(flow).backend
    except Exception:  # noqa: BLE001
        logger.debug("source facts: no backend for flow %s", getattr(flow, "flow_id", None), exc_info=True)
        return {}
    steps = _step_texts(flow)
    waiting: dict[Any, Any] = {}
    before: dict[Any, SourceFacts | None] = {}
    for key, source in list(sources.items())[:MAX_SOURCES]:
        try:
            is_node = hasattr(source, "node_type")
            planned = source_plan(source, user_id, backend) if is_node else _file_plan(source, user_id)
            if planned is not None:
                received = getattr(source.setting_input, "received_file", None) if is_node else source
                before[key] = _kept(planned[1])
                waiting[key] = _facts_soon(planned, backend, _separator(received), request, steps)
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
        elif (kept := before.get(key)) is not None:
            found[key] = kept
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
    """A source as the prompt shows it: a line naming it by ``label``, then one per column, and one that says how many
    columns are left out when some are."""
    more = facts.not_shown
    end = [f"  - {more} more column{' is' if more == 1 else 's are'} not shown"] if more else []
    if not values:
        return [f"- {label}", *(f"  - {c.name} ({c.dtype})" for c in facts.columns), *end]
    rows = f"the first {facts.rows:,} rows" if facts.capped else f"{facts.rows:,} rows"
    return [f"- {label}: {rows}", *(_column_line(c, facts) for c in facts.columns), *end]


__all__ = [
    "ColumnFacts",
    "MAX_COLUMNS",
    "SourceFacts",
    "clear_cache",
    "facts_lines",
    "facts_of",
    "file_ending",
    "file_settings",
    "names_a_file",
    "separator_of",
    "source_plan",
]
