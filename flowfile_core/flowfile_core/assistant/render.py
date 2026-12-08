"""The sentence an answer states, written by code from the result rows, never by a model.

:func:`render` picks the shape from the result alone, the first rule that fits:

- no columns, or no rows: refused (``result_not_renderable``, ``empty_result``);
- one row and one column: ``value``; one row and up to six columns: ``row``;
- exactly one number column (the measure) and the rest text, boolean or temporal (the labels): ``trend`` when the one
  label is a date and the rows ascend by it, ``ranking`` up to six rows, ``grouping`` up to forty when no two rows
  share their labels (highest, lowest, number of groups);
- one text column: ``names``;
- anything else: ``table``, its row and column counts and its column names, no cell stated.

Two number columns are never guessed into a label and a measure. Labels are column names; every value goes through
:func:`format_cell`. The only numbers a sentence holds are cells, counts and differences, each a fact with its row,
column, the node it was read from and its place (``at``) in the sentence. A cell it cannot state (nested, binary, NaN,
infinite, a null value) refuses the result, and so does a trend over part of the rows; a truncated list or table says
"more than". A column in ``withheld`` that the sentence would state refuses it with ``withheld_for_key``.
"""

from __future__ import annotations

import math
from dataclasses import dataclass, field
from datetime import date, datetime, time, timedelta
from decimal import Decimal
from typing import Any

import polars as pl

from flowfile_core.ai.semantic_answer import format_number, format_period
from flowfile_core.catalog.semantic.activity import listed

MAX_LISTED = 6
MAX_GROUPS = 40
MAX_NAMED_COLUMNS = 8
TEXT_CHARS = 80


@dataclass(frozen=True)
class Rendered:
    """A sentence with the facts it was written from, or the reason there is none (and the withheld columns)."""

    shape: str | None = None
    sentence: str | None = None
    facts: list[dict[str, Any]] = field(default_factory=list)
    reason: str | None = None
    omitted: list[str] = field(default_factory=list)


class _Refused(Exception):
    def __init__(self, reason: str, omitted: list[str] | None = None) -> None:
        super().__init__(reason)
        self.reason = reason
        self.omitted = omitted or []


def format_cell(value: Any) -> str:
    """How a sentence states a cell: numbers with thousands separators (two decimals for a fraction), dates as
    ``2 March 2026``, text as one line of at most :data:`TEXT_CHARS` characters, a null as ``(empty)``."""
    if value is None:
        return "(empty)"
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, int | float):
        return format_number(value)
    if isinstance(value, datetime):
        day = format_period(value.date().isoformat(), "day")
        return day if value.time() == time() else f"{day} {value.strftime('%H:%M:%S')}"
    if isinstance(value, date):
        return format_period(value.isoformat(), "day")
    if isinstance(value, str):
        line = value.strip().splitlines()[0] if value.strip() else ""
        if not line:
            return "(empty)"
        return line if len(line) <= TEXT_CHARS else line[: TEXT_CHARS - 1] + "…"
    return str(value)


def _stateable(value: Any) -> bool:
    if isinstance(value, float):
        return math.isfinite(value)
    return value is None or isinstance(value, bool | int | str | date | time | timedelta | Decimal)


def _is_number(dtype: pl.DataType) -> bool:
    return dtype.is_integer() or dtype.is_float()


def _is_text(dtype: pl.DataType) -> bool:
    return isinstance(dtype, pl.String | pl.Categorical | pl.Enum)


def _is_label(dtype: pl.DataType) -> bool:
    return _is_text(dtype) or isinstance(dtype, pl.Boolean) or dtype.is_temporal()


def _is_date(dtype: pl.DataType) -> bool:
    return isinstance(dtype, pl.Date | pl.Datetime)


def _noun(n: int, word: str) -> str:
    return word if n == 1 else f"{word}s"


class _Sentence:
    """A sentence built from fixed words and facts, so each fact knows its place in it."""

    def __init__(self, rows: pl.DataFrame, node: int | None) -> None:
        self.rows = rows
        self.node = node
        self.parts: list[str] = []
        self.facts: list[dict[str, Any]] = []
        self.length = 0

    def words(self, text: str) -> None:
        self.parts.append(text)
        self.length += len(text)

    def fact(self, kind: str, text: str, row: int | None = None, column: str | None = None, **extra: Any) -> None:
        self.facts.append(
            {"kind": kind, "text": text, "row": row, "column": column, "node": self.node, "at": self.length, **extra}
        )
        self.words(text)

    def cell(self, row: int, column: str) -> None:
        value = self.rows[column][row]
        if not _stateable(value):
            raise _Refused("result_not_renderable")
        self.fact("cell", format_cell(value), row=row, column=column)

    def count(self, n: int, counts: str, **extra: Any) -> None:
        self.fact("count", format_number(n), counts=counts, **extra)

    def each(self, items: list[Any], write: Any) -> None:
        """``a``, ``a and b``, ``a, b and c``, each item written by ``write``."""
        for i, item in enumerate(items):
            if i:
                self.words(" and " if i == len(items) - 1 else ", ")
            write(item)

    def done(self, shape: str) -> Rendered:
        return Rendered(shape=shape, sentence="".join(self.parts), facts=self.facts)


def render(
    rows: pl.DataFrame, *, truncated: bool, node: int | None, withheld: frozenset[str] = frozenset()
) -> Rendered:
    """The sentence for ``rows`` (read from node ``node``; ``truncated`` when the result had more), or a refusal."""
    try:
        return _render(rows, truncated, node, frozenset(withheld))
    except _Refused as refused:
        return Rendered(reason=refused.reason, omitted=refused.omitted)


def _render(rows: pl.DataFrame, truncated: bool, node: int | None, withheld: frozenset[str]) -> Rendered:
    columns = rows.columns
    if not columns:
        raise _Refused("result_not_renderable")
    if rows.height == 0:
        raise _Refused("empty_result")
    schema = rows.schema
    s = _Sentence(rows, node)
    if not truncated and rows.height == 1 and len(columns) <= MAX_LISTED:
        _check_withheld(columns, withheld)
        if len(columns) == 1:
            if rows[columns[0]][0] is None:
                raise _Refused("result_not_renderable")
            s.words(f"{columns[0]} is ")
            s.cell(0, columns[0])
            s.words(".")
            return s.done("value")

        def column_is(column: str) -> None:
            s.words(f"{column} is ")
            s.cell(0, column)

        s.each(columns, column_is)
        s.words(".")
        return s.done("row")
    numbers = [c for c in columns if _is_number(schema[c])]
    labels = [c for c in columns if c not in numbers and _is_label(schema[c])]
    if len(numbers) == 1 and labels and len(labels) + 1 == len(columns):
        measure = numbers[0]
        if len(labels) == 1 and _is_date(schema[labels[0]]):
            if truncated:
                raise _Refused("result_not_renderable")
            if _ascending(rows[labels[0]]):
                _check_withheld(columns, withheld)
                return _trend(s, labels[0], measure)
        # a summary of groups only when each row is its own group
        one_per_group = rows.height <= MAX_LISTED or bool(rows.select(labels).is_unique().all())
        if not truncated and rows.height <= MAX_GROUPS and one_per_group:
            _check_withheld(columns, withheld)
            if rows[measure].null_count() == rows.height:
                raise _Refused("result_not_renderable")
            if rows.height <= MAX_LISTED:
                return _ranking(s, labels, measure)
            return _grouping(s, labels, measure)
    if len(columns) == 1 and _is_text(schema[columns[0]]):
        _check_withheld(columns, withheld)
        return _names(s, columns[0], truncated)
    return _table(s, truncated)


def _check_withheld(stated: list[str], withheld: frozenset[str]) -> None:
    kept = [c for c in stated if c in withheld]
    if kept:
        raise _Refused("withheld_for_key", kept)


def _ascending(series: pl.Series) -> bool:
    values = series.to_list()
    return len(values) > 1 and None not in values and all(a < b for a, b in zip(values, values[1:], strict=False))


def _order(values: list[Any]) -> str | None:
    """``desc`` or ``asc`` when the values are in that order with none missing, else ``None``."""
    if None in values:
        return None
    if all(a >= b for a, b in zip(values, values[1:], strict=False)):
        return "desc"
    if all(a <= b for a, b in zip(values, values[1:], strict=False)):
        return "asc"
    return None


def _entry(s: _Sentence, row: int, labels: list[str], measure: str) -> None:
    for i, label in enumerate(labels):
        if i:
            s.words(" / ")
        s.cell(row, label)
    s.words(": ")
    s.cell(row, measure)


def _ranking(s: _Sentence, labels: list[str], measure: str) -> Rendered:
    values = s.rows[measure].to_list()
    if not all(_stateable(v) for v in values):
        raise _Refused("result_not_renderable")
    order = _order(values)
    if order == "desc":
        s.words(f"Highest {measure} first: ")
    elif order == "asc":
        s.words(f"Lowest {measure} first: ")
    else:
        s.words(f"{measure} by {listed(labels)}: ")
    s.each(list(range(len(values))), lambda row: _entry(s, row, labels, measure))
    s.words(".")
    return s.done("ranking")


def _grouping(s: _Sentence, labels: list[str], measure: str) -> Rendered:
    values = s.rows[measure].to_list()
    if not all(_stateable(v) for v in values):
        raise _Refused("result_not_renderable")
    present = [(v, i) for i, v in enumerate(values) if v is not None]
    highest = min(present, key=lambda p: (-p[0], p[1]))[1]
    lowest = min(present, key=lambda p: (p[0], p[1]))[1]
    s.words(f"{measure} by {listed(labels)} across ")
    s.count(s.rows.select(labels).unique().height, "groups", of=labels)
    s.words(" groups: the highest is ")
    _entry(s, highest, labels, measure)
    s.words(", the lowest is ")
    _entry(s, lowest, labels, measure)
    s.words(".")
    return s.done("grouping")


def _trend(s: _Sentence, label: str, measure: str) -> Rendered:
    values = s.rows[measure].to_list()
    present = [i for i, v in enumerate(values) if v is not None]
    if len(present) < 2:
        raise _Refused("result_not_renderable")
    first, last = present[0], present[-1]
    s.words(f"{measure} by {label} went from ")
    s.cell(first, measure)
    s.words(" on ")
    s.cell(first, label)
    s.words(" to ")
    s.cell(last, measure)
    s.words(" on ")
    s.cell(last, label)
    change = values[last] - values[first]
    s.words(", a change of ")
    s.fact("difference", ("+" if change > 0 else "") + format_number(change), row=last, column=measure, minus_row=first)
    s.words(", over ")
    s.count(s.rows.height, "rows")
    s.words(f" {_noun(s.rows.height, 'row')}.")
    return s.done("trend")


def _names(s: _Sentence, column: str, truncated: bool) -> Rendered:
    n = s.rows.height
    shown = list(range(min(n, MAX_LISTED)))
    if truncated:
        s.words("More than ")
        s.count(n, "rows")
        s.words(f" {_noun(n, 'row')} of {column}, starting with ")
    else:
        s.words("The ")
        s.count(n, "rows")
        s.words(f" {_noun(n, 'row')} of {column} {'are' if n <= MAX_LISTED else 'start with'} ")
    s.each(shown, lambda row: s.cell(row, column))
    s.words(".")
    return s.done("names")


def _table(s: _Sentence, truncated: bool) -> Rendered:
    n, columns = s.rows.height, s.rows.columns
    if truncated:
        s.words("More than ")
    s.count(n, "rows")
    s.words(f" {_noun(n, 'row')}, ")
    s.count(len(columns), "columns")
    named = columns[:MAX_NAMED_COLUMNS] + (["others"] if len(columns) > MAX_NAMED_COLUMNS else [])
    s.words(f" {_noun(len(columns), 'column')}: {listed(named)}.")
    return s.done("table")
