"""A question answered with one approved metric, for ``POST /ai/semantic/ask`` and for the assistant's ask.

:class:`Menu` is the accepted metrics as the model sees them. :func:`pick` has the model pick one, code check it
(``semantic_ask.ask``) and run it through the catalog SQL path under the caller's rights (:func:`query`). Rows and known
values never reach the model. Database work runs in threads on sessions closed before any model call. Must not import
``litellm``.
"""

from __future__ import annotations

import asyncio
import time
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

from fastapi import HTTPException

from flowfile_core.schemas import semantic_schema as s

_KNOWN_TTL = 300.0
_known_cache: dict[tuple[int | None, int, bool, str | None], tuple[float, dict[tuple[str, str], list[str]]]] = {}
_TEXT_TYPES = ("str", "utf8", "bool", "cat", "enum")


def on_service(user: Any, work: Callable[[Any], Any], namespace_id: int | None = None) -> Any:
    """``work(service)`` on a session of its own, the service the semantic router takes for ``namespace_id``
    (``remote.service_for``: a remote catalog's schema is computed here from its facts); its errors answer as the
    semantic router's do."""
    from flowfile_core.catalog.semantic import remote
    from flowfile_core.database.connection import get_db_context
    from flowfile_core.routes.catalog import handle_catalog_exceptions

    @handle_catalog_exceptions()
    def run() -> Any:
        with get_db_context() as db:
            return work(remote.service_for(db, user, namespace_id))

    return run()


class Menu:
    """The accepted metrics as menu items, narrowed to ``MAX_MENU`` by glosslayer's keyword search.

    A column kept from AI stays on the menu by name only: no label or synonyms, no known values read; ``kept`` names
    those of the tables the caller reads, for the note a question no metric answers gets. With
    ``physical_only`` (the assistant's ask, which never reads a virtual table) a virtual table's metrics are left off
    and its columns read as unknown, so no value of one is read and no dimension on one is offered.
    """

    def __init__(self, service: Any, namespace_id: int, question: str, *, physical_only: bool = False) -> None:
        from flowfile_core.ai.semantic_ask import MAX_MENU, MenuItem
        from flowfile_core.catalog.semantic.confidentiality import read_withheld

        self.snap, _scope = service.snapshot(namespace_id, accepted_only=True)
        self.withheld = read_withheld(service.db, [t.uid for t in self.snap.tables], service.user_id)
        self.kept = [
            f"{t.name}.{c}" for t in self.snap.tables for c in self.withheld.names(t.uid, [f.name for f in t.fields])
        ]
        self.withheld_count = len(self.kept)
        self.physical_only = physical_only
        self.virtual = _virtual_uids(service, [t.uid for t in self.snap.tables]) if physical_only else frozenset()
        told = self.snap.value("ai_instructions")
        self.instructions = told if isinstance(told, str) and told.strip() else None
        metrics = [m for m in self.snap.metrics if self.snap.table(m.table).uid not in self.virtual]
        if len(metrics) > MAX_MENU:
            from glosslayer.ids import SubjectId

            with service.reading():
                hits = service.view.search(question, kinds=["metric"], limit=MAX_MENU, for_ai=True)
            wanted = {SubjectId.parse(h["subject"]).name for h in hits}
            metrics = ([m for m in metrics if m.name in wanted] or metrics)[:MAX_MENU]
        dims = {m.key: self.dimensions(m) for m in metrics}
        known = self.known_values(service, namespace_id, metrics, dims)
        self.items = []
        for m in metrics:
            table = self.snap.table(m.table)
            private = self.withheld.whole_table(table.uid)
            fields = {f: self.ref(m, f) for f in [*dims[m.key], *(c.name for c in table.fields)]}
            self.items.append(
                MenuItem(
                    metric=m,
                    meaning=None if private else m.description,
                    synonyms=[] if private else m.synonyms,
                    dimensions=dims[m.key],
                    columns=[c.name for c in table.fields],
                    dimension_words={d: self.column_words(m, d) for d in dims[m.key]},
                    known_values={f: known[ref] for f, ref in fields.items() if ref in known},
                )
            )

    def ref(self, m: Any, field: str) -> tuple[str, str] | None:
        """``(table key, column)`` of a menu field: a bare column of the metric's table, or ``<table>.<column>``."""
        owner, _, column = field.rpartition(".")
        t = self.snap.table(owner or m.table)
        return (t.key, column) if t is not None else None

    def column(self, ref: tuple[str, str] | None) -> Any | None:
        """The column, unless it is unknown, kept from AI or, with ``physical_only``, of a virtual table."""
        t = self.snap.table(ref[0]) if ref else None
        if t is None or t.uid in self.virtual or self.withheld.blocks(t.uid, ref[1]):
            return None
        return t.column(ref[1])

    def column_words(self, m: Any, dimension: str) -> list[str]:
        """A dimension's label and synonyms as the model holds them, for matching the question's words."""
        col = self.column(self.ref(m, dimension))
        found = [col.value("label"), *(col.value("synonyms") or [])] if col is not None else []
        return [x for x in found if isinstance(x, str)]

    def dimensions(self, m: Any) -> list[str]:
        """What a metric can be grouped by on the menu: its allowed dimensions, else the Group-by columns it reaches,
        then the text and yes/no columns it reaches that have no role yet.

        A metric stored with no allowed dimensions may be broken down by any column it reaches; offering all of those
        would crowd a small model's menu, so approved Group-by columns come first (the menu shows the first
        ``MAX_DIMENSIONS_SHOWN``) and a column with no role is offered only when it is text and not kept from AI. A
        reached table whose short name another one already took is left out, since that name would not say which.
        """
        from glosslayer.query import reachable

        if m.dimensions:
            return m.dimensions
        tables: dict[str, Any] = {}
        for t in map(self.snap.table, reachable(self.snap, m.table)):
            if t is not None:
                tables.setdefault(t.name, t)
        approved, plain = [], []
        for t in tables.values():
            for c in t.fields:
                name = c.name if t.key == m.table else f"{t.name}.{c.name}"
                if c.value("role") == "category":
                    approved.append(name)
                elif c.value("role") is None and _is_text(c) and self.column((t.key, c.name)) is not None:
                    plain.append(name)
        return [*approved, *plain]

    def known_values(
        self, service: Any, namespace_id: int, metrics: list[Any], dims: dict[str, list[str]]
    ) -> dict[tuple[str, str], list[str]]:
        """Distinct values of the menu's category columns, for matching the question's words to filter values.

        They stay in core, never in the prompt. One SQL statement per namespace, cached for ``_KNOWN_TTL`` seconds in
        this process per caller (and, on a remote catalog's schema, per their connection to it, so another sign-in
        never matches the values of the one before); a failed read is an empty map. A column kept from AI is never
        asked for, and filtered out of a cached answer too, so a level raised since counts at once.
        """
        key = (service.user_id, namespace_id, self.physical_only, _connection(service.user_id, namespace_id))
        hit = _known_cache.get(key)
        if hit is None or time.monotonic() - hit[0] >= _KNOWN_TTL:
            wanted = []
            for m in metrics:
                own = [c.name for c in self.snap.table(m.table).fields if c.value("role") == "category"]
                for ref in (self.ref(m, f) for f in [*dims[m.key], *own]):
                    col = self.column(ref)
                    role = col.value("role") if col is not None else "unknown"
                    if role == "category" or (role is None and _is_text(col)):
                        wanted.append(ref)
            hit = _known_cache[key] = (time.monotonic(), service.known_values(wanted))
        return {ref: values for ref, values in hit[1].items() if self.column(ref) is not None}


def _is_text(column: Any) -> bool:
    """Whether a column holds text or yes/no values, by its stored type."""
    return any(t in str(column.dtype or "").lower() for t in _TEXT_TYPES)


def _connection(user_id: int | None, namespace_id: int) -> str | None:
    """Who the caller is at the remote catalog for a remote schema's id (``table_sources.connection``); else None."""
    from flowfile_core.catalog import table_sources

    return table_sources.connection(user_id) if namespace_id < 0 else None


def _virtual_uids(service: Any, uids: list[Any]) -> frozenset[Any]:
    """Which of the catalog tables ``uids`` are virtual tables, as ``service.virtual_tables`` tells (a remote
    catalog's ids are negative)."""
    ids: dict[int, Any] = {}
    for u in uids:
        try:
            ids[int(u)] = u
        except (TypeError, ValueError):
            continue
    if not ids:
        return frozenset()
    return frozenset(ids[i] for i in service.virtual_tables(ids))


def query(user: Any, namespace_id: int, q: s.MetricQuery) -> s.MetricQueryResult:
    """``q`` run through the catalog SQL path under ``user``'s rights; a query that does not compile raises
    ``ValueError``, the catalog's other refusals their HTTP error."""
    try:
        return on_service(user, lambda service: service.query_metric(namespace_id, q), namespace_id)
    except HTTPException as exc:
        raise (ValueError(exc.detail) if exc.status_code == 422 else exc) from None


@dataclass
class Picked:
    """The model's pick as code checked it (``semantic_ask.AskAnswer``), the model calls it took, and what running it
    gave (``None`` when nothing ran)."""

    answer: Any
    attempts: int
    result: s.MetricQueryResult | None

    @property
    def whole(self) -> bool:
        """It ran, nothing the question asked for was dropped, and there was no error."""
        return self.result is not None and self.result.error is None and not self.answer.partial


async def pick(
    provider: Any,
    user: Any,
    namespace_id: int,
    items: list[Any],
    question: str,
    *,
    instructions: str | None,
    usage: dict[str, int] | None,
    repair: bool = True,
) -> Picked:
    """The model's pick of one of ``items`` for ``question``, checked and run under ``user``'s rights."""
    from flowfile_core.ai.semantic_ask import ask

    async def run(q: s.MetricQuery) -> s.MetricQueryResult:
        return await asyncio.to_thread(query, user, namespace_id, q)

    answer, attempts, result = await ask(
        provider, items, question, user_id=user.id, run=run, instructions=instructions, usage=usage, repair=repair
    )
    return Picked(answer, attempts, result)


def sent_of(menu: Menu, calls: int) -> Any:
    """What the ask sent: the accepted model's names and approved facts, never a value (known values stay in core)."""
    from flowfile_core.ai.chart_routes import call_words, table_source
    from flowfile_core.ai.record import Sent

    if not calls:
        return Sent()
    sources = [
        table_source(t.key, len(t.fields), len(menu.withheld.names(t.uid, [c.name for c in t.fields])))
        for t in menu.snap.tables
    ]
    facts = {
        "metrics": [item.name for item in menu.items],
        "descriptions": sum(1 for item in menu.items if item.meaning),
        "other_names": sum(len(item.synonyms) for item in menu.items),
        "instructions": 1 if menu.instructions else 0,
    }
    return Sent(level="structure", sources=sources, facts=facts, calls=call_words("ask", calls))
