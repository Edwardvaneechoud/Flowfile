"""What a Formula node an AI wrote cannot run, read before the node is staged.

One check for every path that stages formula text (the executor's add and update handlers, the
one-call path), for every step that holds it: a Formula node's entries, an advanced filter, a gate's
formula, a Multi-field formula and a Dynamic rename in formula mode. It is the engine's own chain walk
over an empty frame
(:func:`flowfile_core.flowfile._extensions.real_time_interface.check_expression_chain`), which is
what the Formula drawer and the save gate trust, so a refusal here and an error on the canvas
can only agree. No data is read.
"""

from __future__ import annotations

import re
from collections.abc import Sequence
from typing import Any, Literal

from flowfile_core.flowfile.flow_data_engine.formula_entries import FORMULA_CASTS, entry_label

SchemaTrust = Literal["full", "names", "none"]
"""How far the input columns are known: names and types, names only (a staged step's prediction), or not at all."""

_CAST_ADVICE = (
    f"Type conversions are {', '.join(f'``{name}``' for name in FORMULA_CASTS)}: never ``to_int``, "
    "``to_int64``, ``to_float64`` or a Polars ``.cast(...)``."
)
_WRITING_ADVICE = (
    "Text replacement is ``replace([col], 'old', 'new')``. A column is ``[column name]``, never ``pl.col(...)``."
)
_IF_ADVICE = (
    "A condition is written ``if [c] = 'x' then 'a' elseif [c] = 'y' then 'b' else [c] endif``: every ``if`` has "
    "its ``then`` and ends with ``endif``, and there is no ``if(cond, a, b)``."
)
_CONTAINS_ADVICE = "Text is searched with ``contains([email], '@')``, never ``[email] contains '@'``."
DATE_ADVICE = (
    "``to_date([c], '%d/%m/%Y')`` takes a format and reads ``25/04/2026``; text that does not fit it silently "
    "becomes missing, so for a column with mixed formats write ``coalesce(to_date([c]), to_date([c], '%d/%m/%Y'))``. "
    "Say so when some values fit none. ``year``, ``month`` and ``day`` read a date, never text: "
    "``year(to_date([c]))``."
)
"""How text becomes a date in a formula, and what happens to text that fits no format."""

FORMULA_PITFALLS = f"{_CAST_ADVICE} {_WRITING_ADVICE} {_IF_ADVICE} {_CONTAINS_ADVICE} {DATE_ADVICE}"
"""The mistakes a model makes most in a formula; shown with the function list and with a refusal."""

_ADVICE_FOR: tuple[tuple[str, re.Pattern[str]], ...] = (
    (_IF_ADVICE, re.compile(r"\b(if|then|else|elseif|elif|endif|iif|ifnull|case|when|otherwise)\b", re.I)),
    (_CONTAINS_ADVICE, re.compile(r"\b(contains|like|ilike)\b|\.str\.", re.I)),
    (DATE_ADVICE, re.compile(r"date|strptime|\b(year|month|day|week|quarter)\b|\.dt\.|%[dmyYHMS]", re.I)),
    (
        _CAST_ADVICE,
        re.compile(r"\bto_(?!date)\w+|\bcast\b|astype|\b(int|float|str|bool)\s*\(|conversion|convert", re.I),
    ),
    (_WRITING_ADVICE, re.compile(r"\bpl\.|\bcol\s*\(|replace|\.str\.|\.dt\.", re.I)),
)


_GENERAL_ADVICE = f"{_CAST_ADVICE} {_WRITING_ADVICE}"
"""How a column, a conversion and a replacement are written: what fits a formula whose error names none of the
pitfalls (a bracket left open, a comma left out, a function that does not exist)."""


def formula_advice(*texts: str) -> str:
    """The lines of :data:`FORMULA_PITFALLS` that fit ``texts`` (the formulas that failed and what was said of
    them); :data:`_GENERAL_ADVICE` when none fits, so such a refusal carries no line about dates or conditions
    its formula has nothing to do with."""
    read = " ".join(text for text in texts if text)
    fitting = [advice for advice, pattern in _ADVICE_FOR if pattern.search(read)]
    return " ".join(fitting) if fitting else _GENERAL_ADVICE


EVERY_ENTRY = (
    "When a Formula node has several entries, check every entry's syntax and function names, not only the one an "
    "error names: the same mistake is usually in the entries beside it."
)

_KINDS: dict[SchemaTrust, frozenset[str]] = {
    "full": frozenset({"parse", "config", "type", "missing_column"}),
    "names": frozenset({"parse", "config", "missing_column"}),
    "none": frozenset({"parse", "config"}),
}


def _text_unknown(expression: str) -> bool:
    """Whether the expression's text is not what will run: a ``${param}`` in it, or a mark of the data rule."""
    from flowfile_core.ai import data_rule

    return "${" in expression or data_rule.holds_mark(expression)


def formula_problems(
    entries: Sequence[Any], columns: Sequence[Any] | None, *, trust: SchemaTrust = "full"
) -> list[tuple[str, str]]:
    """Each formula entry that cannot run as ``(kind, "Formula N (\\"name\\"): why")``, in entry order.

    ``columns`` are the node's input columns, ``None`` when they are not known: the entries are then read for
    syntax alone, which still finds an unknown function, Polars code and an unclosed bracket. An entry holding a
    ``${param}`` or a mark of the data rule is not read, and with one in the node only syntax is.
    """
    from flowfile_core.flowfile._extensions.real_time_interface import check_expression_chain
    from flowfile_core.flowfile.settings_validation import _polars_schema

    entries = [entry for entry in entries if entry is not None]
    if not entries:
        return []
    schema = _polars_schema(columns) if columns else None
    if schema is None:
        trust = "none"
    unread = [_text_unknown(entry.function or "") for entry in entries]
    if any(unread):
        trust = "none"
        blank = {"function": ""}
        entries = [e.model_copy(update=blank) if skip else e for e, skip in zip(entries, unread, strict=True)]
    try:
        result = check_expression_chain(schema if trust != "none" else {}, entries)
    except Exception:
        return []
    kinds = _KINDS[trust]
    return [
        (issue.kind, f"{entry_label(position, entry.field.name)}: {issue.message}")
        for position, (issue, entry) in enumerate(zip(result.issues, entries, strict=True), start=1)
        if issue is not None and issue.kind in kinds
    ]


def formula_refusal(
    entries: Sequence[Any], columns: Sequence[Any] | None, *, trust: SchemaTrust = "full"
) -> str | None:
    """One message listing every entry that cannot run and how a formula is written, or ``None`` when all can."""
    problems = formula_problems(entries, columns, trust=trust)
    if not problems:
        return None
    count = len(problems)
    lines = [f"{count} formula{'' if count == 1 else 's'} of this node cannot run:"]
    lines.extend(f"- {line}" for _kind, line in problems)
    if any(kind == "missing_column" for kind, _line in problems) and columns:
        lines.append(f"Input columns: {', '.join(f'[{c.column_name}]' for c in columns)}.")
    advice = _advice_for_problems(problems, [getattr(entry, "function", "") or "" for entry in entries])
    if advice:
        lines.append(advice)
    lines.append("Send the node again with every listed formula corrected, and the other entries as they were.")
    return "\n".join(lines)


def _advice_for_problems(problems: Sequence[tuple[str, str]], expressions: Sequence[str]) -> str | None:
    """How a formula is written, for the problems found: every pitfall that fits a formula that does not parse, and
    for a type error only the lines its own words call for (a ``year`` of text gets the date line)."""
    said = [line for _kind, line in problems]
    if any(kind == "parse" for kind, _line in problems):
        return formula_advice(*expressions, *said)
    if any(kind == "type" for kind, _line in problems):
        fitting = [advice for advice, pattern in _ADVICE_FOR if pattern.search(" ".join(said))]
        return " ".join(fitting) or None
    return None


def predicate_refusal(expression: str, columns: Sequence[Any] | None, *, trust: SchemaTrust = "full") -> str | None:
    """Why the one formula of an advanced filter or a gate cannot run as a row predicate, or ``None``."""
    from flowfile_core.flowfile._extensions.real_time_interface import check_expression
    from flowfile_core.flowfile.settings_validation import _polars_schema

    if not (expression or "").strip() or _text_unknown(expression):
        return None
    schema = _polars_schema(columns) if columns else None
    if schema is None:
        trust = "none"
    issue = check_expression(schema if trust != "none" else {}, expression, as_predicate=True)
    if issue is None or issue.kind not in _KINDS[trust]:
        return None
    lines = [f"The formula cannot run: {issue.message}"]
    if issue.kind == "missing_column" and columns:
        lines.append(f"Input columns: {', '.join(f'[{c.column_name}]' for c in columns)}.")
    advice = _advice_for_problems([(issue.kind, issue.message)], [expression])
    if advice:
        lines.append(advice)
    return "\n".join(lines)


MULTI_FIELD_EMPTY = (
    "This Multi-field formula step has no formula. Write one in `formula`: it is applied to each selected column, "
    "with `[_CurrentField_]` standing for the column, for example `trim([_CurrentField_])`. Name the columns in "
    '`selected_columns` with `selection_mode` "list", or pick a type with `selection_mode` "data_type".'
)
_SHOWN_COLUMNS = 3


def multi_field_refusal(settings: Any, columns: Sequence[Any] | None, *, trust: SchemaTrust = "full") -> str | None:
    """Why a Multi-field formula step cannot run, or ``None``: no formula, new columns with neither prefix nor
    suffix, or a formula that fails for a column it is applied to.

    The formula is bound to each selected column as the engine binds it and read like any formula. Without the
    input's columns it is bound to a stand-in name and read for syntax alone.
    """
    from flowfile_core.flowfile._extensions.real_time_interface import check_expression
    from flowfile_core.flowfile.flow_data_engine.flow_data_engine import FlowDataEngine
    from flowfile_core.flowfile.settings_validation import _polars_schema
    from flowfile_core.schemas.transform_schema import bind_multi_field_formula

    formula = getattr(settings, "formula", "") or ""
    if not formula.strip():
        return MULTI_FIELD_EMPTY
    if settings.output_mode == "new" and not settings.output_prefix and not settings.output_suffix:
        return (
            "A Multi-field formula that writes new columns needs `output_prefix` or `output_suffix` to name them; "
            'or set `output_mode` to "replace" to overwrite the selected columns.'
        )
    if _text_unknown(formula):
        return None
    try:
        written = check_expression({}, bind_multi_field_formula(formula, "column", "String"))
    except ValueError:
        written = None
    if written is not None and written.kind == "parse":
        lines = [f"The formula cannot run: {written.message}"]
        advice = _advice_for_problems([(written.kind, written.message)], [formula])
        return "\n".join([*lines, advice] if advice else lines)
    schema = _polars_schema(columns) if columns else None
    if schema is None or trust == "none":
        return None
    named = FlowDataEngine._select_target_columns(
        [(c.column_name, getattr(c, "data_type_group", None)) for c in columns],
        settings.selection_mode,
        settings.selected_columns,
        settings.selected_data_type,
    )
    types = {c.column_name: c.data_type for c in columns}
    targets = [(name, types.get(name, "")) for name in named]
    kinds = _KINDS[trust]
    failed: list[tuple[str, str, str]] = []
    for name, data_type in targets:
        try:
            bound = bind_multi_field_formula(formula, name, data_type)
        except ValueError as exc:
            return str(exc)
        issue = check_expression(schema, bound)
        if issue is not None and issue.kind in kinds:
            failed.append((name, issue.kind, issue.message))
    if not failed:
        return None
    lines = [f"The formula cannot run for {len(failed)} of the {len(targets)} columns it is applied to:"]
    lines.extend(f"- [{name}]: {message}" for name, _kind, message in failed[:_SHOWN_COLUMNS])
    if len(failed) > _SHOWN_COLUMNS:
        lines.append(f"- and {len(failed) - _SHOWN_COLUMNS} more")
    lines.append(
        'Apply it only to the columns it fits: name them in `selected_columns` with `selection_mode` "list", '
        'or pick their type with `selection_mode` "data_type".'
    )
    advice = _advice_for_problems([(kind, message) for _name, kind, message in failed], [formula])
    if advice:
        lines.append(advice)
    return "\n".join(lines)


def rename_formula_refusal(settings: Any) -> str | None:
    """Why the formula of a Dynamic rename step in formula mode cannot run, or ``None``. It reads one text column,
    ``[column_name]``, whatever the input is."""
    import polars as pl

    from flowfile_core.flowfile._extensions.real_time_interface import check_expression

    if getattr(settings, "rename_mode", None) != "formula":
        return None
    formula = getattr(settings, "formula", "") or ""
    if not formula.strip():
        return (
            "This Dynamic rename step is in formula mode and has no formula. Write one in `formula`: "
            "`[column_name]` is each column's current name, for example `lowercase([column_name])`."
        )
    if _text_unknown(formula):
        return None
    issue = check_expression({"column_name": pl.String}, formula)
    if issue is None:
        return None
    lines = [f"The formula cannot run: {issue.message}"]
    if issue.kind == "missing_column":
        lines.append("A Dynamic rename formula reads only `[column_name]`, each column's current name.")
    advice = _advice_for_problems([(issue.kind, issue.message)], [formula])
    if advice:
        lines.append(advice)
    return "\n".join(lines)


__all__ = [
    "EVERY_ENTRY",
    "DATE_ADVICE",
    "FORMULA_PITFALLS",
    "SchemaTrust",
    "MULTI_FIELD_EMPTY",
    "formula_advice",
    "formula_problems",
    "formula_refusal",
    "multi_field_refusal",
    "predicate_refusal",
    "rename_formula_refusal",
]
