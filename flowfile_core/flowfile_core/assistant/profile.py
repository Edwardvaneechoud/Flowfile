"""What's in a file or a catalog table: a profile made by code, what looks off, and the model's words about it.

:func:`answer` does one profile, in order:

1. The source line is the ask's (``ask.sources_of``), so the file or table is checked and read as an ask reads it.
2. The sandbox runs it and reads one row: the aggregate :class:`_Plan` builds over the whole frame, computed on the
   compute backend. It holds the row count and, per column, how many rows are empty, how many different values there
   are, the range of a number or date column, the commonest values seen more than once, and for a text column how
   many values match each of :data:`DATE_LAYOUTS`. Core collects nothing. A read the sandbox's clock stops abstains
   with ``timeout``, one the compute backend could not be reached for with ``worker_unreachable``.
3. :func:`flags` says by rule what looks off: a column empty in at least half the rows, one holding one value only,
   dates written in more than one layout, a likely key whose values repeat. A table whose semantic model names a key
   (its primary key, else its columns with the role key) has those as its likely keys; otherwise they are guessed
   from names and values. Any repeat counts in a one-column primary key; a column of a longer primary key or with
   the role key, which may point at another table and repeat by design, counts only when nearly all values differ.
4. One model call (:func:`model.call`) words a short summary and three questions. With the data switch off it gets
   names, types and the flags without their numbers; with it on, also the counts, ranges and commonest values,
   masked. A column ``read_withheld`` names is shown to the person and never put in the prompt (a remote catalog's
   table is read as the person, so only their own sign-in tells what is kept); with no column left no call is made.
   A summary that states a number the message did not hold is dropped.

:func:`run_task` runs it under the assistant's wall clock (:func:`model.wall_seconds`) and keeps it on the task: the
line code wrote as the sentence, the summary and the questions as the model's words, the profile's values in the
result, which goes after 24 hours.
"""

from __future__ import annotations

import asyncio
import functools
import logging
import re
from dataclasses import dataclass, field
from typing import Any

import polars as pl

from flowfile_core.ai import record, semantic_draft
from flowfile_core.ai.data_rule import may_send_values
from flowfile_core.ai.json_payload import parse_json_payload
from flowfile_core.ai.providers.base import Message
from flowfile_core.assistant import ask, model, sandbox, tasks
from shared.dtype_utils import dtype_text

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
_NUMBER = re.compile(r"(?<![\w.])\d[\d,]*(?:\.\d+)?")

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
        "This table is kept from AI, so there is no summary.",
        "Ask a manager to review its confidentiality.",
    ),
    "no_summary": ("The model wrote no summary or questions.", "Ask your own question below."),
}
"""Each reason's message and next step, as the person reads them."""


@dataclass
class ProfileRequest:
    """One checked file path or one readable table to profile; ``send_values`` left out means no values."""

    file: str | None = None
    table: ask.TableSource | None = None
    send_values: bool | None = None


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
    sent: record.Sent = field(default_factory=record.Sent)
    usage: dict[str, int] = field(default_factory=model.new_usage)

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


async def run_task(task_id: tasks.Opened, user: Any, provider: Any, request: ProfileRequest) -> None:
    """Run a profile task under the ask's wall clock and keep what it came to; anything unexpected fails the task."""
    try:
        await asyncio.to_thread(tasks.start, task_id)
        p = Profiled()
        try:
            await asyncio.wait_for(answer(provider, request, user=user, profiled=p), model.wall_seconds(provider))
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
    [source] = ask.sources_of(ask.AskRequest(question="", files=files, tables=tables))
    p.tables = [source.shown]
    planned = _Plan()
    result = await asyncio.to_thread(sandbox.run, f"{ask.IMPORT}\n{source.line}\n", user.id, rows=1, plan=planned)
    if result.rows is None or result.rows.height != 1 or planned.schema is None:
        unread = ask._unread_reason(result)
        return p.abstain("timeout" if result.stopped else unread, result.refusal or result.error)
    row = result.rows.row(0, named=True)
    withheld = await asyncio.to_thread(ask.withheld_columns, [t.id for t in tables], user.id)
    kept = set(withheld.names(request.table.id, planned.schema.names())) if request.table is not None else set()
    keys = await asyncio.to_thread(declared_keys, user, request.table)
    p.rows = int(row["__rows"])
    p.columns = _columns(planned.schema, row, kept)
    p.flags = flags(p.columns, p.rows, keys)
    p.outcome = "answer"
    share = may_send_values(request.send_values, provider)
    shown = [c for c in p.columns if not c["kept_back"]]
    if not shown:
        p.reason = "kept_from_ai"
        return p
    source = {
        "name": p.name,
        "kind": "table" if request.table is not None else "file",
        "columns": len(shown[: ask.MAX_LISTED_COLUMNS]),
        "rows_sampled": 0,
        "columns_kept_back": len(kept),
    }
    # a flag from the semantic model's key says an approved role
    roles = sum(1 for f in p.flags if keys and f.kind == "key_repeats" and f.column not in kept)
    p.sent = record.Sent(
        level="values" if share else "structure",
        sources=[source],
        facts={"roles": roles} if roles else {},
        calls=["profile"],
    )
    given = _user_message(p, shown, kept, share)
    messages = [Message(role="system", content=system_prompt()), Message(role="user", content=given)]
    try:
        content = await model.call(
            provider,
            messages,
            surface=SURFACE,
            max_tokens=MAX_TOKENS,
            user_id=user.id,
            usage=p.usage,
            response_format={"type": "json_object"},
        )
    except model.ModelUnavailable as exc:
        p.reason, p.detail = "model_unavailable", str(exc)
        return p
    p.summary, p.questions = _words(content, given)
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
    value = ask.json_cell(value)
    return ask.one_line(value, VALUE_CHARS) if isinstance(value, str) else value


def _columns(schema: pl.Schema, row: dict[str, Any], kept: set[str]) -> list[dict[str, Any]]:
    out = []
    for i, (name, dtype) in enumerate(schema.items()):
        column: dict[str, Any] = {"name": name, "type": dtype_text(dtype), "kept_back": name in kept}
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


def declared_keys(user: Any, table: ask.TableSource | None) -> dict[str, bool]:
    """The columns the table's accepted semantic model names as its key, each with whether it alone is the primary
    key: its primary key, else the columns whose role is ``key``; none for a file, a table its model says nothing of,
    or a model that cannot be read. A remote catalog's schema is read from its facts (``remote.service_for``)."""
    if table is None or table.namespace_id is None:
        return {}
    from flowfile_core.catalog.semantic import remote
    from flowfile_core.database.connection import get_db_context

    with get_db_context() as db:
        try:
            service = remote.service_for(db, user, table.namespace_id)
            snap, _scope = service.snapshot(table.namespace_id, accepted_only=True)
        except Exception:  # noqa: BLE001
            logger.warning("assistant profile: the semantic model of namespace %s was not read", table.namespace_id,
                           exc_info=True)  # fmt: skip
            return {}
    shown = snap.table(table.qualified_name or table.name)
    if shown is None:
        return {}
    primary = shown.value("primary_key")
    if isinstance(primary, list) and primary:
        return {str(name): len(primary) == 1 for name in primary}
    return {f.name: False for f in shown.fields if f.value("role") == "key"}


def flags(columns: list[dict[str, Any]], rows: int, keys: dict[str, bool] | None = None) -> list[Flag]:
    """What looks off in the profiled columns, by rule. With ``keys`` (the semantic model's, :func:`declared_keys`)
    those columns are the likely keys and none is guessed from its name or values: any repeat is flagged in a
    one-column primary key, and in another key column only when nearly all its values differ."""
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
        if (
            keys
            and name in keys
            and distinct is not None
            and 1 < filled
            and distinct < filled
            and (keys[name] or distinct >= KEY_BY_NAME * filled)
        ):
            said = f"`{name}` is {'the' if keys[name] else 'a'} key in the table's semantic model, but"
            text = f"{said} its {filled:,} filled rows hold {distinct:,} different values."
            out.append(Flag("key_repeats", name, text, f"{said} some of its values repeat."))
        elif not keys and c["key_type"] and distinct is not None and 1 < filled and distinct < filled:
            by_name = _key_name(name) and distinct >= KEY_BY_NAME * filled
            if by_name or (filled >= KEY_MIN_ROWS and distinct >= KEY_BY_VALUES * filled):
                text = f"`{name}` looks like a key, but its {filled:,} filled rows hold {distinct:,} different values."
                brief = f"`{name}` looks like a key, but some of its values repeat."
                out.append(Flag("key_repeats", name, text, brief))
    return out


def _column_line(c: dict[str, Any], share: bool) -> str:
    line = f"- {ask.one_line(c['name'], ask.NAME_CHARS)} ({c['type']})"
    if not share or not c["profiled"]:
        return line
    said = [f"{c['empty']:,} empty"]
    if c["distinct"] is not None:
        said.append(f"{c['distinct']:,} different")
    if c["min"] is not None:
        said.append(f"from {ask.masked(c['min'], VALUE_CHARS)} to {ask.masked(c['max'], VALUE_CHARS)}")
    if c["top"]:
        commonest = (f"{ask.masked(t['value'], VALUE_CHARS)} ({t['count']:,})" for t in c["top"])
        said.append("commonest: " + ", ".join(commonest))
    return f"{line}: {'; '.join(said)}"


def _user_message(p: Profiled, shown: list[dict[str, Any]], kept: set[str], share: bool) -> str:
    title = f"`{ask.one_line(p.name, ask.NAME_CHARS)}`" + (f": {p.rows:,} rows" if share else "")
    lines = [_column_line(c, share) for c in shown[: ask.MAX_LISTED_COLUMNS]]
    more = len(shown) - ask.MAX_LISTED_COLUMNS
    if more > 0:
        lines.append(f"- … ({more} more)")
    parts = [f"## Table\n{title}", "## Columns\n" + "\n".join(lines)]
    off = [f"- {f.text if share else f.brief}" for f in p.flags if f.column not in kept]
    if off:
        parts.append("## What looks off\n" + "\n".join(off))
    return "\n".join(parts)


def _numbers(text: str) -> set[str]:
    """The numbers written in ``text``, without thousands separators, leading or trailing zeros; digits inside a
    word (``Int64``, ``q1``) are not numbers."""
    out = set()
    for found in _NUMBER.findall(text):
        whole, _, part = found.replace(",", "").partition(".")
        part = part.rstrip("0")
        out.add((whole.lstrip("0") or "0") + (f".{part}" if part else ""))
    return out


def _lines_of(given: str) -> tuple[str, dict[str, str]]:
    """The message's table line, and per column the lines about it: its line under Columns and its lines under What
    looks off."""
    table, columns, section = "", {}, ""
    for line in given.splitlines():
        if line.startswith("## "):
            section = line[3:]
        elif section == "Table":
            table += line + "\n"
        elif section == "Columns" and line.startswith("- ") and " (" in line:
            name = line[2:].split(" (", 1)[0]
            columns[name] = columns.get(name, "") + line + "\n"
        elif section == "What looks off" and line.startswith("- `"):
            name = line[3:].split("`", 1)[0]
            columns[name] = columns.get(name, "") + line + "\n"
    return table, columns


def _mentions(sentence: str, names: list[str]) -> list[tuple[int, str]]:
    """Where ``sentence`` names a column, written as it is or with spaces for underscores; a longer name wins over one
    inside it."""
    found = []
    for name in names:
        for written in {name, name.replace("_", " ")}:
            pattern = rf"(?<!\w){re.escape(written)}(?!\w)"
            found += [(m.start(), m.end(), name) for m in re.finditer(pattern, sentence, re.IGNORECASE)]
    kept: list[tuple[int, int, str]] = []
    for start, end, name in sorted(found, key=lambda f: (f[0], f[0] - f[1])):
        if not any(start < e and s < end for s, e, _ in kept):
            kept.append((start, end, name))
    return [(start, name) for start, _end, name in kept]


def _grounded(summary: str, given: str) -> bool:
    """Whether every number of ``summary`` is in ``given``, each on the right column: a number in a sentence that
    names a column must be on the lines of the column named nearest before it (else the first after it) or on the
    table's line; a number in a sentence that names none, anywhere in the message."""
    table, columns = _lines_of(given)
    anywhere = _numbers(given)
    for sentence in re.split(r"[.;!?](?=\s|$)", summary):
        named = _mentions(sentence, list(columns))
        for number in _NUMBER.finditer(sentence):
            before = [name for at, name in named if at < number.start()]
            after = [name for at, name in named if at > number.start()]
            column = before[-1] if before else after[0] if after else None
            allowed = _numbers(columns[column] + table) if column is not None else anywhere
            if not _numbers(number.group()) <= allowed:
                return False
    return True


def _words(content: str | None, given: str) -> tuple[str | None, list[str]]:
    """The summary and at most :data:`QUESTIONS` distinct questions of the model's reply, each one line, cut. A
    summary that states a number ``given`` (the message the model was sent) does not hold, or puts it on another
    column than the one ``given`` holds it for (:func:`_grounded`), is dropped."""
    payload, _problem = parse_json_payload(content, extract_object=True)
    if not isinstance(payload, dict):
        return None, []
    said = payload.get("summary")
    summary = ask.one_line(said, SUMMARY_CHARS) if isinstance(said, str) and said.strip() else None
    if summary is not None and not _grounded(summary, given):
        summary = None
    questions: list[str] = []
    for item in payload.get("questions") or []:
        if isinstance(item, str) and item.strip():
            question = ask.one_line(item, QUESTION_CHARS)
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


def _keep(task_id: tasks.Opened, p: Profiled) -> None:
    profiled = p.outcome == "answer" and p.rows is not None
    state = {
        "sentence": _line(p) if profiled else None,
        "shape": None,
        "facts": [],
        "label": None,
        "summary": {"text": p.summary, "model_written": True} if p.summary else None,
        "questions": [{"text": q, "model_written": True} for q in p.questions],
        "flags": [{"kind": f.kind, "column": f.column, "text": f.text} for f in p.flags],
        **tasks.reason_fields(REASONS, p.reason),
        "tables": p.tables,
    }
    result: dict[str, Any] | None = None
    if profiled:
        columns = [{k: v for k, v in c.items() if k not in ("dates", "key_type")} for c in p.columns]
        result = {"profile": {"rows": p.rows, "columns": columns}}
    if p.detail:
        result = {**(result or {}), "detail": p.detail}
    tasks.finish(
        task_id,
        outcome=p.outcome or "abstain",
        state=state,
        result=result,
        sent=p.sent,
        usage=p.usage,
        tables=p.tables,
    )
