"""What is on the person's page, read for them: the chat's page context (``page`` on ``POST /ai/chat/stream``).

The browser sends the page's route name and up to :data:`MAX_REFS` references, each a kind and a catalog id.
:func:`describe` reads each one as the caller, through a ``CatalogService`` built with the caller's
``AccessResolver`` (a model through the same resolver's ``global_artifact`` ids, the check the artifact service
makes), and writes a few lines per item: names, types, descriptions and what runs when. A reference the caller may
not read, or that is gone, is left out and counted.

What is kept from AI (:func:`~flowfile_core.ai.data_rule.withheld_for`) stays out: a table kept back whole is named
as kept back and nothing more, a kept-back column is left out, a description naming a kept-back column of a table
the item touches is left out, and such a name in a flow's, schedule's, model's, dashboard's or chart's name is replaced
by the kept-back mark. A row count goes only when ``values`` (``may_send_values``) says values may go. A dashboard is
its name, description, tabs and each chart's name with the table it reads, never a column of a chart or a filter.
"""

from __future__ import annotations

import logging
import re
from collections.abc import Callable, Iterable
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Literal

from pydantic import BaseModel, Field

from flowfile_core.ai.data_rule import withheld_for, without_names

logger = logging.getLogger(__name__)

MAX_REFS = 8
MAX_COLUMNS = 40
MAX_LISTED = 40
MAX_DESCRIPTION = 400
KEPT_BACK = "kept back from AI"
PAGE_WORDS: dict[str, str] = {
    "catalog": "on the catalog",
    "designer": "in the Designer",
    "dashboard-view": "looking at a dashboard",
    "dashboard-edit": "editing a dashboard",
    "home": "on the home page",
}

RefKind = Literal["table", "namespace", "flow", "schedule", "artifact", "dashboard"]


class PageRef(BaseModel):
    """One thing on the page: its kind and its catalog id."""

    kind: RefKind
    id: int


class PageContext(BaseModel):
    """The page the person asks from: its route name and what it shows."""

    name: str | None = Field(default=None, max_length=64)
    refs: list[PageRef] = Field(default_factory=list, max_length=MAX_REFS)


@dataclass
class PageBlock:
    """The page as the chat sends it: the text, one ``Sent`` source per item described, whether a row count went,
    and how many references were left out."""

    text: str = ""
    sources: list[dict[str, Any]] = field(default_factory=list)
    values: bool = False
    left_out: int = 0

    @property
    def described(self) -> bool:
        return bool(self.sources)


@dataclass
class _Item:
    text: str
    source: dict[str, Any]
    values: bool = False


@dataclass(frozen=True)
class _Kept:
    """The column names kept back among the tables an item touches; not ``complete`` when a table kept back whole
    could not be read, so some of its names are unknown."""

    names: frozenset[str] = frozenset()
    complete: bool = True


class _Reader:
    """The catalog as the caller reads it, for one request."""

    def __init__(self, db: Any, user: Any, values: bool) -> None:
        from flowfile_core.catalog import CatalogService, SQLAlchemyCatalogRepository
        from flowfile_core.catalog.access import AccessResolver

        self.db = db
        self.user_id = getattr(user, "id", None)
        self.access = AccessResolver(db, user)
        self.service = CatalogService(SQLAlchemyCatalogRepository(db), access=self.access)
        self.values = values

    def table(self, table_id: int | None) -> Any | None:
        """The table as the catalog shows it to the caller, ``None`` when it is gone or not theirs to read."""
        from flowfile_core.catalog import CatalogError

        if table_id is None or table_id <= 0:
            return None
        try:
            return self.service.get_table(table_id, self.user_id)
        except CatalogError:
            return None

    def flow(self, registration_id: int | None) -> Any | None:
        from flowfile_core.catalog import CatalogError

        if registration_id is None or registration_id <= 0:
            return None
        try:
            return self.service.get_flow(registration_id, self.user_id)
        except CatalogError:
            return None

    def schema_path(self, namespace_id: int | None) -> str | None:
        """``catalog.schema`` of a namespace the caller may see, or ``None``."""
        from flowfile_core.catalog import CatalogError

        if namespace_id is None or namespace_id <= 0 or not self.may_see_namespace(namespace_id):
            return None
        try:
            namespace = self.service.get_namespace(namespace_id)
            parent = self.service.get_namespace(namespace.parent_id) if namespace.parent_id else None
        except CatalogError:
            return None
        return f"{parent.name}.{namespace.name}" if parent is not None else namespace.name

    def may_see_namespace(self, namespace_id: int) -> bool:
        return not self.access.restricted or namespace_id in self.access.visible_namespace_ids()

    def table_ids_under(self, namespace_id: int) -> list[int]:
        """Every table id in a namespace and the schemas under it, readable or not; only to check a description
        against what is kept back, never written."""
        under = [namespace_id, *(n.id for n in self.service.repo.list_child_namespaces(namespace_id))]
        return [t.id for ns in under for t in self.service.repo.list_tables(namespace_id=ns)]

    def kept(self, table_ids: Iterable[int | None]) -> _Kept:
        """The column names kept back among ``table_ids``."""
        ids = sorted({t for t in table_ids if t is not None and t > 0})
        if not ids:
            return _Kept()
        withheld = withheld_for(self.db, ids)
        names: set[str] = set()
        complete = True
        for table_id in ids:
            names.update(withheld.columns.get(table_id, ()))
            if withheld.whole_table(table_id):
                table = self.table(table_id)
                if table is None:
                    complete = False
                else:
                    names.update(c.name for c in table.schema_columns)
        return _Kept(frozenset(names), complete)


def _plural(count: int, word: str) -> str:
    return f"{count} {word}{'' if count == 1 else 's'}"


def _names_one(text: str, names: Iterable[str]) -> bool:
    return any(re.search(rf"(?<!\w){re.escape(n)}(?!\w)", text) for n in names if n)


def _description(text: str | None, kept: _Kept) -> str | None:
    """A description as it may go: left out when it names a kept-back column, or when that cannot be told."""
    shown = " ".join((text or "").split())
    if not shown or not kept.complete or _names_one(shown, kept.names):
        return None
    return shown[:MAX_DESCRIPTION]


def _name(text: str, kept: _Kept) -> str:
    return without_names(text, kept.names)


def _source(name: str, kind: str, columns: int = 0, kept_back: int = 0) -> dict[str, Any]:
    return {"name": name, "kind": kind, "columns": columns, "rows_sampled": 0, "columns_kept_back": kept_back}


def _ran(started: datetime | None, success: bool | None, cancelled: bool) -> str:
    if started is None:
        return "it has not run"
    when = f"started {started:%Y-%m-%d %H:%M}"
    if cancelled:
        return f"stopped on purpose ({when})"
    if success is None:
        return f"not finished ({when})"
    return f"{'succeeded' if success else 'failed'} ({when})"


def _every(seconds: int) -> str:
    for size, word in ((86400, "day"), (3600, "hour"), (60, "minute")):
        if seconds % size == 0:
            return f"every {_plural(seconds // size, word)}"
    return f"every {_plural(seconds, 'second')}"


def _table(r: _Reader, table_id: int) -> _Item | None:
    table = r.service.get_table(table_id, r.user_id)
    name = table.qualified_name or table.full_table_name or table.name
    withheld = withheld_for(r.db, [table.id])
    if withheld.whole_table(table.id):
        return _Item(f"Table {name}: {KEPT_BACK}.", _source(name, "table", 0, len(table.schema_columns)))
    kept = _Kept(frozenset(withheld.columns.get(table.id, ())))
    columns = [c for c in table.schema_columns if c.name not in kept.names]
    kept_back = len(table.schema_columns) - len(columns)
    lines = [f"Table {name}" + (" (a virtual table)" if table.table_type == "virtual" else "")]
    if description := _description(table.description, kept):
        lines.append(f"Description: {description}")
    shown = columns[:MAX_COLUMNS]
    if shown:
        lines.append("Columns: " + ", ".join(f"{c.name} ({c.dtype})" for c in shown))
    if len(columns) > len(shown):
        lines.append(f"{_plural(len(columns) - len(shown), 'more column')} not listed.")
    if kept_back:
        lines.append(f"{_plural(kept_back, 'column')} {KEPT_BACK}.")
    rows = r.values and table.row_count is not None
    if rows:
        lines.append(f"Rows: {table.row_count}")
    return _Item("\n".join(lines), _source(name, "table", len(shown), kept_back), values=rows)


def _namespace(r: _Reader, namespace_id: int) -> _Item | None:
    from flowfile_core.catalog import NotAuthorizedError

    namespace = r.service.get_namespace(namespace_id)
    if not r.may_see_namespace(namespace_id):
        raise NotAuthorizedError(r.user_id or -1, "access this namespace")
    path = r.schema_path(namespace_id) or namespace.name
    if namespace.level == 0:
        children = [n.name for n in r.service.list_namespaces(parent_id=namespace_id)]
        tables: list[Any] = []
        lines = [f"Catalog {path}"]
    else:
        children = []
        tables = r.service.list_tables(namespace_id=namespace_id, user_id=r.user_id)
        lines = [f"Schema {path}"]
    withheld = withheld_for(r.db, [t.id for t in tables])
    kept = r.kept(r.table_ids_under(namespace_id))
    if description := _description(namespace.description, kept):
        lines.append(f"Description: {description}")
    if namespace.level == 0:
        lines.append(f"Schemas ({len(children)}): " + (", ".join(children[:MAX_LISTED]) or "none"))
    else:
        named = [t.name + (f" ({KEPT_BACK})" if withheld.whole_table(t.id) else "") for t in tables[:MAX_LISTED]]
        lines.append(f"Tables in it the person may read ({len(tables)}): " + (", ".join(named) or "none"))
    return _Item("\n".join(lines), _source(path, "namespace"))


def _flow(r: _Reader, registration_id: int) -> _Item | None:
    flow = r.service.get_flow(registration_id, r.user_id)
    kept = r.kept(t.id for t in (*flow.tables_read, *flow.tables_produced))
    name = _name(flow.name, kept)
    lines = [f'Registered flow "{name}"']
    if description := _description(flow.description, kept):
        lines.append(f"Description: {description}")
    if schema := r.schema_path(flow.namespace_id):
        lines.append(f"Schema: {schema}")
    lines.append(f"Last run: {_ran(flow.last_run_at, flow.last_run_success, flow.last_run_cancelled)}")
    return _Item("\n".join(lines), _source(name, "flow"))


def _when(r: _Reader, schedule: Any) -> str:
    if schedule.schedule_type == "interval":
        return _every(schedule.interval_seconds) if schedule.interval_seconds else "on an interval"
    if schedule.schedule_type == "cron":
        zone = f" ({schedule.cron_timezone})" if schedule.cron_timezone else ""
        return f'on the cron schedule "{schedule.cron_expression or ""}"{zone}'
    ids = schedule.trigger_table_ids or ([schedule.trigger_table_id] if schedule.trigger_table_id else [])
    tables = [t for t in (r.table(i) for i in ids) if t is not None]
    named = ", ".join(t.qualified_name or t.name for t in tables)
    others = len(ids) - len(tables)
    if others:
        named = f"{named} and {_plural(others, 'table')} not yours to read" if named else _plural(others, "table")
    if schedule.schedule_type == "table_set_trigger":
        return f"once each of these tables has been updated: {named}"
    return f"when this table is updated: {named}"


def _schedule(r: _Reader, schedule_id: int) -> _Item | None:
    schedule = r.service.get_schedule(schedule_id)
    flow = r.flow(schedule.registration_id)
    trigger_ids = [*(schedule.trigger_table_ids or []), schedule.trigger_table_id]
    flow_tables = [t.id for t in (*flow.tables_read, *flow.tables_produced)] if flow is not None else []
    kept = r.kept([*flow_tables, *trigger_ids])
    name = _name(schedule.name or f"schedule {schedule.id}", kept)
    lines = [f'Schedule "{name}"']
    if description := _description(schedule.description, kept):
        lines.append(f"Description: {description}")
    lines.append(f'Runs the flow: "{_name(flow.name, kept)}"' if flow is not None else "Runs a flow not yours to read")
    lines.append(f"When: {_when(r, schedule)}")
    reason = f" ({schedule.disabled_reason})" if not schedule.enabled and schedule.disabled_reason else ""
    lines.append(f"Turned {'on' if schedule.enabled else 'off'}{reason}")
    runs = r.service.list_runs(schedule_id=schedule.id, limit=1).items
    last = runs[0] if runs else None
    ran = _ran(last.started_at, last.success, last.cancelled) if last is not None else "it has not run"
    lines.append(f"Last run: {ran}")
    return _Item("\n".join(lines), _source(name, "schedule"))


def _artifact(r: _Reader, artifact_id: int) -> _Item | None:
    from flowfile_core.catalog import NotAuthorizedError
    from flowfile_core.database.models import GlobalArtifact

    if r.access.restricted and artifact_id not in r.access.accessible_ids("global_artifact"):
        raise NotAuthorizedError(r.user_id or -1, "access this model")
    artifact = r.db.get(GlobalArtifact, artifact_id)
    if artifact is None or artifact.status != "active":
        return None
    flow = r.flow(artifact.source_registration_id)
    kept = r.kept(t.id for t in (*flow.tables_read, *flow.tables_produced)) if flow is not None else _Kept()
    name = _name(artifact.name, kept)
    lines = [f'Model "{name}", version {artifact.version}']
    kind = artifact.python_type or artifact.python_module
    lines.append(f"Kind: {kind}, saved as {artifact.serialization_format}" if kind else "Kind: not recorded")
    if flow is not None:
        lines.append(f'Made by the flow: "{_name(flow.name, kept)}"')
    return _Item("\n".join(lines), _source(name, "artifact"))


def _dashboard(r: _Reader, dashboard_id: int) -> _Item | None:
    from flowfile_core.catalog import CatalogError

    dashboard = r.service.get_dashboard(dashboard_id, r.user_id)
    charts: list[tuple[str | None, str, int | None, bool]] = []
    refused = 0
    for tile in dashboard.layout.tiles:
        if tile.type not in ("viz", "kpi", "table"):
            continue
        if tile.viz_id is not None:
            try:
                chart = r.service.get_visualization(tile.viz_id, r.user_id)
            except CatalogError:
                refused += 1
                continue
            sql = chart.source_type == "sql"
            charts.append((tile.tab_id, tile.title or chart.name, None if sql else chart.catalog_table_id, sql))
        elif tile.table_id is not None:
            title = tile.title or ("a KPI" if tile.type == "kpi" else "a table of rows")
            charts.append((tile.tab_id, title, tile.table_id, False))
    tables = {i: r.table(i) for i in {c[2] for c in charts if c[2] is not None}}
    kept = r.kept(tables)
    withheld = withheld_for(r.db, [i for i, t in tables.items() if t is not None])
    name = _name(dashboard.name, kept)
    lines = [f'Dashboard "{name}"']
    if description := _description(dashboard.description, kept):
        lines.append(f"Description: {description}")
    tabs = {tab.id: _name(tab.title, kept) for tab in dashboard.layout.tabs}
    if tabs:
        lines.append("Tabs: " + ", ".join(tabs.values()))
    if charts:
        lines.append("Charts:")
    for tab_id, title, table_id, sql in charts[:MAX_LISTED]:
        table = tables.get(table_id) if table_id is not None else None
        if sql:
            reads = "reads a SQL query"
        elif table is None:
            reads = "reads a table not yours to read"
        else:
            reads = f"reads {table.qualified_name or table.name}"
            reads += f" ({KEPT_BACK})" if withheld.whole_table(table.id) else ""
        where = f" (tab {tabs[tab_id]})" if tab_id in tabs else ""
        lines.append(f"- {_name(title, kept)}, {reads}{where}")
    if len(charts) > MAX_LISTED:
        lines.append(f"{_plural(len(charts) - MAX_LISTED, 'more chart')} not listed.")
    if refused:
        lines.append(f"{_plural(refused, 'chart')} not yours to read.")
    return _Item("\n".join(lines), _source(name, "dashboard"))


_DESCRIBERS: dict[str, Callable[[_Reader, int], _Item | None]] = {
    "table": _table,
    "namespace": _namespace,
    "flow": _flow,
    "schedule": _schedule,
    "artifact": _artifact,
    "dashboard": _dashboard,
}


def _read(r: _Reader, ref: PageRef) -> _Item | None:
    from flowfile_core.catalog import CatalogError

    if ref.id <= 0:
        return None
    try:
        return _DESCRIBERS[ref.kind](r, ref.id)
    except CatalogError:
        return None
    except Exception:
        logger.warning("page item %s %s could not be read; left out", ref.kind, ref.id, exc_info=True)
        return None


def describe(db: Any, user: Any, page: PageContext, *, values: bool) -> PageBlock:
    """What ``page`` shows, read as ``user`` on ``db``: the block's text, its ``Sent`` sources, and how many
    references were left out. ``values`` says whether a row count may go."""
    reader = _Reader(db, user, values)
    items: list[_Item] = []
    left_out = 0
    seen: set[tuple[str, int]] = set()
    for ref in page.refs:
        if (ref.kind, ref.id) in seen:
            continue
        seen.add((ref.kind, ref.id))
        item = _read(reader, ref)
        if item is None:
            left_out += 1
        else:
            items.append(item)
    if not items and not left_out:
        return PageBlock()
    lines = ["## On the page", ""]
    if words := PAGE_WORDS.get(page.name or ""):
        lines += [f"The person is {words}.", ""]
    for item in items:
        lines += [item.text, ""]
    if left_out:
        lines.append(f"{_plural(left_out, 'more item')} on the page left out: not found, or not yours to read.")
    return PageBlock(
        text="\n".join(lines).strip(),
        sources=[item.source for item in items],
        values=any(item.values for item in items),
        left_out=left_out,
    )


__all__ = ["MAX_REFS", "PageBlock", "PageContext", "PageRef", "describe"]
