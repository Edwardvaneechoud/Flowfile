"""What a Formula node an AI wrote cannot run, read before the node is staged.

One check for every path that stages a formula (the executor's add and update handlers, the
one-call path): the engine's own chain walk over an empty frame
(:func:`flowfile_core.flowfile._extensions.real_time_interface.check_expression_chain`), which is
what the Formula drawer and the save gate trust, so a refusal here and an error on the canvas
can only agree. No data is read.
"""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any, Literal

from flowfile_core.flowfile.flow_data_engine.formula_entries import FORMULA_CASTS, entry_label

SchemaTrust = Literal["full", "names", "none"]
"""How far the input columns are known: names and types, names only (a staged step's prediction), or not at all."""

FORMULA_PITFALLS = (
    f"Type conversions are {', '.join(f'``{name}``' for name in FORMULA_CASTS)}: never ``to_int``, "
    "``to_int64``, ``to_float64`` or a Polars ``.cast(...)``. Text replacement is "
    "``replace([col], 'old', 'new')``. A column is ``[column name]``, never ``pl.col(...)``."
)
"""The mistakes a model makes most in a formula; shown with the function list and with a refusal."""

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
    if any(kind == "parse" for kind, _line in problems):
        lines.append(FORMULA_PITFALLS)
    lines.append("Send the node again with every listed formula corrected, and the other entries as they were.")
    return "\n".join(lines)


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
    if issue.kind == "parse":
        lines.append(FORMULA_PITFALLS)
    return "\n".join(lines)


__all__ = [
    "EVERY_ENTRY",
    "FORMULA_PITFALLS",
    "SchemaTrust",
    "formula_problems",
    "formula_refusal",
    "predicate_refusal",
]
