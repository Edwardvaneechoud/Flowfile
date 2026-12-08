"""What's in a file or a catalog table: a profile made by code, what looks off, and the model's words about it.

:func:`answer` does one profile, in order:

1. The source line is the ask's (``ask._sources``), so the file or table is checked and read as an ask reads it.
2. The sandbox runs it and reads one row: the aggregate :class:`_Plan` builds over the whole frame, computed on the
   compute backend. It holds the row count and, per column, how many rows are empty, how many different values there
   are, the range of a number or date column, the commonest values seen more than once, and for a text column how
   many values match each of :data:`DATE_LAYOUTS`. Core collects nothing.
3. :func:`flags` says by rule what looks off: a column empty in at least half the rows, one holding one value only,
   dates written in more than one layout, a likely key whose values repeat.
4. One model call words a short summary and three questions. With the data switch off it gets names, types and the
   flags without their numbers; with it on, also the counts, ranges and commonest values, masked. A column
   ``read_withheld`` names is shown to the person and never put in the prompt; with no column left no call is made.

:func:`run_task` runs it under the ask's wall clock and keeps it on the task: the line code wrote as the sentence, the
summary and the questions as the model's words, the profile's values in the result, which goes after 24 hours.
"""

from __future__ import annotations

import asyncio
import functools
import logging
import re
from dataclasses import dataclass, field
from typing import Any

import polars as pl

from flowfile_core.ai import safety, semantic_draft
from flowfile_core.ai.feature_flag import send_data_allowed
from flowfile_core.ai.json_payload import parse_json_payload
from flowfile_core.ai.providers import LOCAL_PROVIDER_ID
from flowfile_core.ai.providers.base import Message
from flowfile_core.assistant import ask, sandbox, tasks

logger = logging.getLogger(__name__)

SURFACE = "assistant_profile"
PROMPT = "assistant_profile"
MAX_COLUMNS = 100
TOP_VALUES = 3
VALUE_CHARS = 40
MAX_TOKENS = 600
SUMMARY_CHARS = 600
QUESTION_CHARS = 200
QUESTIONS = 3
MOSTLY_EMPTY = 0.5
DATE_SHARE = 0.5
KEY_BY_NAME = 0.9
KEY_BY_VALUES = 0.99
KEY_MIN_ROWS = 100

DATE_LAYOUTS: tuple[tuple[str, str], ...] = (
    ("YYYY-MM-DD", r"^\d{4}-\d{1,2}-\d{1,2}"),
    ("YYYY/MM/DD", r"^\d{4}/\d{1,2}/\d{1,2}"),
    ("DD/MM/YYYY or MM/DD/YYYY", r"^\d{1,2}/\d{1,2}/\d{2,4}"),
    ("DD-MM-YYYY", r"^\d{1,2}-\d{1,2}-\d{2,4}"),
    ("DD.MM.YYYY", r"^\d{1,2}\.\d{1,2}\.\d{2,4}"),
    ("the month in words", r"^(?:\d{1,2} [A-Za-z]{3,9},? \d{2,4}|[A-Za-z]{3,9} \d{1,2},? \d{2,4})"),
)
"""The date layouts a text column is checked for, each with its name and the pattern its values start with."""

REASONS: dict[str, tuple[str, str]] = {
    **ask.REASONS,
    "kept_from_ai": (
        "This table is kept from AI by its confidentiality, so no summary was written.",
        "Ask a manager of the table to review its confidentiality.",
    ),
    "no_summary": ("The model wrote no summary or questions.", "Ask your own question below."),
}
"""Each reason's message and next step, as the person reads them."""


@dataclass
class ProfileRequest:
    """One checked file path or one readable table to profile."""

    file: str | None = None
    table: ask.TableSource | None = None
    send_values: bool = True


@dataclass(frozen=True)
class Flag:
    """Something that looks off in a column: the card's sentence, and a brief one without numbers."""

    kind: str
    column: str
    text: str
    brief: str


@dataclass
class Profiled:
    """What a profile came to, filled in as it goes, so a run stopped by the clock still keeps what it found."""

    outcome: str | None = None
    reason: str | None = None
    detail: str | None = None
    name: str = ""
    rows: int | None = None
    columns: list[dict[str, Any]] = field(default_factory=list)
    flags: list[Flag] = field(default_factory=list)
    summary: str | None = None
    questions: list[str] = field(default_factory=list)
    tables: list[dict[str, Any]] = field(default_factory=list)
    sent: dict[str, Any] = field(
        default_factory=lambda: {"calls": [], "values": False, "columns": [], "columns_kept_back": 0, "flags": 0}
    )
    usage: dict[str, int] = field(
        default_factory=lambda: {"calls": 0, "prompt_tokens": 0, "completion_tokens": 0, "total_tokens": 0}
    )

    def abstain(self, reason: str, detail: str | None = None) -> Profiled:
        self.outcome, self.reason, self.detail = "abstain", reason, detail
        return self


@functools.cache
def system_prompt() -> str:
    return semantic_draft.system_prompt(PROMPT)


def source_name(request: ProfileRequest) -> str:
    """The file's name or the table's qualified name, as the person reads it."""
    if request.table is not None:
        return request.table.qualified_name or request.table.name
    return re.split(r"[\\/]", request.file or "")[-1]


async def run_task(task_id: int, user: Any, provider: Any, request: ProfileRequest) -> None:
    """Run a profile task under the ask's wall clock and keep what it came to; anything unexpected fails the task."""
    try:
        await asyncio.to_thread(tasks.start, task_id)
        p = Profiled()
        limit = ask.LOCAL_WALL_SECONDS if getattr(provider, "name", None) == LOCAL_PROVIDER_ID else ask.WALL_SECONDS
        try:
            await asyncio.wait_for(answer(provider, request, user=user, profiled=p), limit)
        except TimeoutError:
            if p.columns:
                p.outcome, p.reason = "answer", "timeout"
            else:
                p.abstain("timeout")
        await asyncio.to_thread(_keep, task_id, p)
    except Exception as exc:
        logger.exception("assistant profile task %s failed", task_id)
        await asyncio.to_thread(tasks.fail, task_id, "internal", type(exc).__name__)


async def answer(provider: Any, request: ProfileRequest, *, user: Any, profiled: Profiled | None = None) -> Profiled:
    """Profile ``request``'s source for ``user`` and have ``provider`` word a summary and three questions."""
    p = profiled or Profiled()
    p.name = source_name(request)
    tables = [request.table] if request.table is not None else []
    files = [request.file] if request.file else []
    [source] = ask._sources(ask.AskRequest(question="", files=files, tables=tables))
    p.tables = [source.shown]
    planned = _Plan()
    result = await asyncio.to_thread(sandbox.run, f"{ask._IMPORT}\n{source.line}\n", user.id, rows=1, plan=planned)
    if result.rows is None or result.rows.height != 1 or planned.schema is None:
        return p.abstain("source_unreadable", result.refusal or result.error)
    row = result.rows.row(0, named=True)
    withheld = await asyncio.to_thread(ask._withheld, [t.id for t in tables])
    kept = set(withheld.names(request.table.id, planned.schema.names())) if request.table is not None else set()
    p.rows = int(row["__rows"])
    p.columns = _columns(planned.schema, row, kept)
    p.flags = flags(p.columns, p.rows)
    p.outcome = "answer"
    share = request.send_values and send_data_allowed()
    shown = [c for c in p.columns if not c["kept_back"]]
    if not shown:
        p.reason = "kept_from_ai"
        return p
    p.sent.update(
        values=share,
        columns=[c["name"] for c in shown[: ask.MAX_LISTED_COLUMNS]],
        columns_kept_back=len(kept),
        flags=sum(1 for f in p.flags if f.column not in kept),
    )
    messages = [
        Message(role="system", content=system_prompt()),
        Message(role="user", content=_user_message(p, shown, kept, share)),
    ]
    p.sent["calls"].append({"kind": "profile"})
    p.usage["calls"] += 1
    try:
        response = await provider.chat(
            messages,
            max_tokens=MAX_TOKENS,
            response_format={"type": "json_object"},
            surface=SURFACE,
            user_id=user.id,
        )
    except Exception as exc:  # noqa: BLE001
        logger.warning("assistant profile: the provider raised %s", type(exc).__name__)
        p.reason = "model_unavailable"
        return p
    for key in ("prompt_tokens", "completion_tokens", "total_tokens"):
        p.usage[key] += int(getattr(response.usage, key, 0) or 0)
    p.summary, p.questions = _words(response.content)
    if p.summary is None and not p.questions:
        p.reason = "no_summary"
    return p


class _Plan:
    """The one aggregate a profile reads, built over the source's frame; keeps the schema it was built from."""

    def __init__(self) -> None:
        self.schema: pl.Schema | None = None

    def __call__(self, frame: pl.LazyFrame, schema: pl.Schema) -> pl.LazyFrame:
        self.schema = schema
        exprs = [pl.len().alias("__rows")]
        for i, (name, dtype) in enumerate(list(schema.items())[:MAX_COLUMNS]):
            col = pl.col(name)
            exprs.append(col.null_count().alias(f"c{i}_empty"))
            if _counts_values(dtype):
                exprs.append(col.drop_nulls().n_unique().alias(f"c{i}_distinct"))
            if _has_range(dtype):
                exprs += [col.min().alias(f"c{i}_min"), col.max().alias(f"c{i}_max")]
            if _has_top(dtype):
                top = col.drop_nulls().alias("value").value_counts(sort=True, name="count").head(TOP_VALUES)
                exprs.append(top.implode().alias(f"c{i}_top"))
            if dtype == pl.String:
                exprs += [
                    col.str.contains(pattern).sum().alias(f"c{i}_date{k}")
                    for k, (_label, pattern) in enumerate(DATE_LAYOUTS)
                ]
        return frame.select(exprs)


def _counts_values(dtype: pl.DataType) -> bool:
    return not dtype.is_nested() and dtype not in (pl.Object, pl.Null)


def _has_range(dtype: pl.DataType) -> bool:
    return dtype.is_numeric() or dtype.is_temporal()


def _has_top(dtype: pl.DataType) -> bool:
    named = dtype in (pl.String, pl.Boolean, pl.Date) or isinstance(dtype, pl.Categorical | pl.Enum)
    return named or dtype.is_integer()


def _value(value: Any) -> Any:
    """A value as the card shows it: JSON-safe, text cut to :data:`VALUE_CHARS`."""
    value = ask._json_cell(value)
    return ask._one_line(value, VALUE_CHARS) if isinstance(value, str) else value


def _columns(schema: pl.Schema, row: dict[str, Any], kept: set[str]) -> list[dict[str, Any]]:
    out = []
    for i, (name, dtype) in enumerate(schema.items()):
        column: dict[str, Any] = {"name": name, "type": str(dtype), "kept_back": name in kept}
        column["profiled"] = i < MAX_COLUMNS
        if i < MAX_COLUMNS:
            top = [t for t in row.get(f"c{i}_top") or [] if t["count"] > 1]
            column.update(
                empty=row[f"c{i}_empty"],
                distinct=row.get(f"c{i}_distinct"),
                min=_value(row.get(f"c{i}_min")),
                max=_value(row.get(f"c{i}_max")),
                top=[{"value": _value(t["value"]), "count": t["count"]} for t in top],
                dates=[row[f"c{i}_date{k}"] for k in range(len(DATE_LAYOUTS))] if dtype == pl.String else [],
                key_type=dtype.is_integer() or dtype == pl.String,
            )
        out.append(column)
    return out


def _key_name(name: str) -> bool:
    """Whether a column's name says it is an id or a key: ``id``, ``order_id``, ``Order ID``, ``customerId``."""
    for word in ("id", "key"):
        if name.lower() == word:
            return True
        if len(name) > len(word) and name.lower().endswith(word):
            before, first = name[-len(word) - 1], name[-len(word)]
            if not before.isalpha() or (before.islower() and first.isupper()):
                return True
    return False


def flags(columns: list[dict[str, Any]], rows: int) -> list[Flag]:
    """What looks off in the profiled columns, by rule."""
    out = []
    for c in columns:
        if not c["profiled"]:
            continue
        name, empty, distinct = c["name"], c["empty"], c["distinct"]
        filled = rows - empty
        if rows > 0 and empty >= MOSTLY_EMPTY * rows:
            if empty == rows:
                out.append(Flag("mostly_empty", name, f"`{name}` is empty in every row.", f"`{name}` is empty."))
            else:
                share = round(100 * empty / rows)
                text = f"`{name}` is empty in {share}% of rows ({empty:,} of {rows:,})."
                out.append(Flag("mostly_empty", name, text, f"`{name}` is mostly empty."))
        if distinct == 1 and filled > 1:
            brief = f"`{name}` holds one value only."
            out.append(Flag("one_value", name, brief, brief))
        layouts = [(label, n) for (label, _), n in zip(DATE_LAYOUTS, c["dates"], strict=False) if n > 0]
        if len(layouts) > 1 and sum(n for _, n in layouts) >= DATE_SHARE * filled:
            ways = f"`{name}` holds dates written in {len(layouts)} ways"
            text = f"{ways}: " + ", ".join(f"{label} ({n:,})" for label, n in layouts) + "."
            out.append(Flag("mixed_dates", name, text, f"{ways}: {', '.join(label for label, _ in layouts)}."))
        if c["key_type"] and distinct is not None and 1 < filled and distinct < filled:
            by_name = _key_name(name) and distinct >= KEY_BY_NAME * filled
            if by_name or (filled >= KEY_MIN_ROWS and distinct >= KEY_BY_VALUES * filled):
                text = f"`{name}` looks like a key, but its {filled:,} filled rows hold {distinct:,} different values."
                brief = f"`{name}` looks like a key, but some of its values repeat."
                out.append(Flag("key_repeats", name, text, brief))
    return out


def _masked(value: Any) -> str:
    return ask._one_line(safety.scrub_value_regex(str(value)), VALUE_CHARS)


def _column_line(c: dict[str, Any], share: bool) -> str:
    line = f"- {ask._one_line(c['name'], ask.NAME_CHARS)} ({c['type']})"
    if not share or not c["profiled"]:
        return line
    said = [f"{c['empty']:,} empty"]
    if c["distinct"] is not None:
        said.append(f"{c['distinct']:,} different")
    if c["min"] is not None:
        said.append(f"from {_masked(c['min'])} to {_masked(c['max'])}")
    if c["top"]:
        said.append("commonest: " + ", ".join(f"{_masked(t['value'])} ({t['count']:,})" for t in c["top"]))
    return f"{line}: {'; '.join(said)}"


def _user_message(p: Profiled, shown: list[dict[str, Any]], kept: set[str], share: bool) -> str:
    title = f"`{ask._one_line(p.name, ask.NAME_CHARS)}`" + (f": {p.rows:,} rows" if share else "")
    lines = [_column_line(c, share) for c in shown[: ask.MAX_LISTED_COLUMNS]]
    more = len(shown) - ask.MAX_LISTED_COLUMNS
    if more > 0:
        lines.append(f"- … ({more} more)")
    parts = [f"## Table\n{title}", "## Columns\n" + "\n".join(lines)]
    off = [f"- {f.text if share else f.brief}" for f in p.flags if f.column not in kept]
    if off:
        parts.append("## What looks off\n" + "\n".join(off))
    return "\n".join(parts)


def _words(content: str | None) -> tuple[str | None, list[str]]:
    """The summary and at most :data:`QUESTIONS` distinct questions of the model's reply, each one line, cut."""
    payload, _problem = parse_json_payload(content, extract_object=True)
    if not isinstance(payload, dict):
        return None, []
    said = payload.get("summary")
    summary = ask._one_line(said, SUMMARY_CHARS) if isinstance(said, str) and said.strip() else None
    questions: list[str] = []
    for item in payload.get("questions") or []:
        if isinstance(item, str) and item.strip():
            question = ask._one_line(item, QUESTION_CHARS)
            if question not in questions:
                questions.append(question)
    return summary, questions[:QUESTIONS]


def _line(p: Profiled) -> str:
    """The line code writes about the profile: its size and how many things look off."""
    rows = f"{p.rows:,} {'row' if p.rows == 1 else 'rows'}"
    columns = f"{len(p.columns):,} {'column' if len(p.columns) == 1 else 'columns'}"
    n = len(p.flags)
    off = "Nothing looks off." if n == 0 else f"{n} {'thing looks' if n == 1 else 'things look'} off."
    return f"{p.name} has {rows} and {columns}. {off}"


def _keep(task_id: int, p: Profiled) -> None:
    profiled = p.outcome == "answer" and p.rows is not None
    message, next_step = REASONS.get(p.reason or "", (None, None))
    state = {
        "sentence": _line(p) if profiled else None,
        "shape": None,
        "facts": [],
        "label": None,
        "summary": {"text": p.summary, "model_written": True} if p.summary else None,
        "questions": [{"text": q, "model_written": True} for q in p.questions],
        "flags": [{"kind": f.kind, "column": f.column, "text": f.text} for f in p.flags],
        "reason": p.reason,
        "message": message,
        "next_step": next_step,
        "tables": p.tables,
        "sent": p.sent,
        "usage": p.usage,
    }
    result: dict[str, Any] | None = None
    if profiled:
        columns = [{k: v for k, v in c.items() if k not in ("dates", "key_type")} for c in p.columns]
        result = {"profile": {"rows": p.rows, "columns": columns}}
    if p.detail:
        result = {**(result or {}), "detail": p.detail}
    tasks.finish(
        task_id, outcome=p.outcome or "abstain", state=state, result=result, code=None, payload=None, tables=p.tables
    )
