"""What is on the person's page, read for them: the chat's page context (``page`` on ``POST /ai/chat/stream``).

The browser sends the page's route name and up to :data:`MAX_REFS` references, each a kind and a catalog id.
:func:`describe` reads each one as the caller, through a ``CatalogService`` built with the caller's
``AccessResolver`` (a model through the same resolver's ``global_artifact`` ids, the check the artifact service
makes), and writes a few lines per item: names, types, descriptions and what runs when. A reference the caller may
not read, or that is gone, is left out and counted. A table or a schema of a remote catalog (a negative id) is read
as that catalog answers the person, from its row and from the tree kept for them; no other kind is read there. A
table sent with a name its id no longer has there is left out as one that is gone.

What is kept from AI (:func:`~flowfile_core.ai.data_rule.withheld_for`) stays out: a table kept back whole is named
as kept back and nothing more, a kept-back column is left out, a description naming a kept-back column of a table
the item touches is left out, and such a name in a flow's, schedule's, model's, dashboard's, tab's or chart's name is
replaced by the kept-back mark. The tables an item touches are all of them, also those the caller may not read (their
stored column names are read only to mask) and those a SQL chart's query names. A row count goes only when ``values``
(``may_send_values``) says values may go. A registered flow is said to be a flow, with the tables the catalog records
it reads and writes, each read as the caller. A dashboard is its name, description, tabs and each chart's name with
the table it reads, never a column of a chart or a filter. A table's description that went counts as an approved fact
(``PageBlock.descriptions``) by the assistant's ask's rule: when it is the table's description in the semantic model's
accepted snapshot (``SemanticModelService.snapshot(accepted_only=True)``), which glosslayer gives as the accepted
description, else the catalog's own. A table described carries its catalog ``id`` in its ``Sent`` source, as the
catalog block's do, so the browser can ask about it again; a table kept back whole carries none.
:func:`describe_tables` reads the tables the chat was just about (``follow_tables``) the same way, as a message of
their own, each source marked ``followed``; :func:`mark_named_sources` is the one rule for which sources a reply
names.
"""

from __future__ import annotations

import json
import logging
import re
from collections.abc import Callable, Iterable
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Literal

from pydantic import BaseModel, Field

from flowfile_core.ai.data_rule import KEPT_PLACEHOLDER, names_any, query_tables, withheld_for, without_names

logger = logging.getLogger(__name__)

MAX_REFS = 8
FOLLOW_HEADING = "## The tables this chat is about"
PAGE_HEADING = "## On the page"
ATTACHED_HEADING = "## Also attached to this chat"
MAX_COLUMNS = 40
MAX_LISTED = 40
MAX_DESCRIPTION = 400
KEPT_BACK = "kept back from AI"
# a route name: how the router's page line names the page, and how the chat's block says where the person is
PAGE_WORDS: dict[str, tuple[str, str]] = {
    "catalog": ("the catalog", "on the catalog"),
    "designer": ("the Designer", "in the Designer"),
    "dashboard-view": ("a dashboard", "looking at a dashboard"),
    "dashboard-edit": ("a dashboard, being edited", "editing a dashboard"),
    "home": ("the home page", "on the home page"),
}

RefKind = Literal["table", "namespace", "flow", "schedule", "artifact", "dashboard"]


class PageRef(BaseModel):
    """One thing on the page: its kind and its catalog id. ``name`` is the full name the browser kept with a table it
    sends again: a remote catalog's id is its own count, so under another sign-in it may name another table. It is sent
    to be checked, so no record holds it."""

    kind: RefKind
    id: int
    name: str | None = Field(default=None, exclude=True)


class PageContext(BaseModel):
    """The page the person asks from: its route name and what it shows."""

    name: str | None = Field(default=None, max_length=64)
    refs: list[PageRef] = Field(default_factory=list, max_length=MAX_REFS)


@dataclass
class PageBlock:
    """The page as the chat sends it: the text, one ``Sent`` source per item described, whether a row count went,
    how many descriptions went that count as approved facts and how many references were left out."""

    text: str = ""
    sources: list[dict[str, Any]] = field(default_factory=list)
    values: bool = False
    left_out: int = 0
    descriptions: int = 0

    @property
    def described(self) -> bool:
        return bool(self.sources)


@dataclass
class _Item:
    text: str
    source: dict[str, Any]
    values: bool = False
    descriptions: int = 0


@dataclass(frozen=True)
class _Kept:
    """The column names kept back among the tables an item touches; not ``complete`` when the stored columns of a
    table kept back whole could not be read, so some of its names are unknown."""

    names: frozenset[str] = frozenset()
    complete: bool = True


class _Reader:
    """The catalog as the caller reads it, for one request."""

    def __init__(self, db: Any, user: Any, values: bool) -> None:
        from flowfile_core.catalog import CatalogService, SQLAlchemyCatalogRepository
        from flowfile_core.catalog.access import AccessResolver

        self.db = db
        self.user = user
        self.user_id = getattr(user, "id", None)
        self.access = AccessResolver(db, user)
        self.service = CatalogService(SQLAlchemyCatalogRepository(db), access=self.access)
        self.values = values
        self._models: dict[int, Any] = {}

    def row(self, table_id: int) -> Any:
        """The table's row from the catalog that keeps it, as the caller reads it there: this catalog's own, or a
        remote catalog's (a negative id) as that catalog answers the person; a ``CatalogError`` when it does not."""
        from flowfile_core.catalog import TableNotFoundError, table_sources

        if table_sources.remote_of(table_id) is None:
            return self.service.get_table(table_id, self.user_id)
        try:
            return table_sources.table_row(None, table_id, self.user_id)
        except ValueError as exc:
            raise TableNotFoundError(table_id=table_id) from exc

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
        """The catalog's path of a namespace the caller may see (``catalog.schema``), or ``None``."""
        if namespace_id is None or namespace_id <= 0 or not self.may_see_namespace(namespace_id):
            return None
        return self.service.resolve_namespace_full_name(namespace_id)

    def may_see_namespace(self, namespace_id: int) -> bool:
        return not self.access.restricted or namespace_id in self.access.visible_namespace_ids()

    def model_description(self, table: Any) -> str | None:
        """The table's description as the assistant's ask reads it: the one in its schema's accepted semantic model
        snapshot (the accepted description, else the catalog's own), a remote catalog's schema read from its facts;
        ``None`` when that model cannot be read. Only compared, never sent."""
        from flowfile_core.catalog.semantic import remote

        if table.namespace_id is None:
            return None
        if table.namespace_id not in self._models:
            try:
                service = remote.service_for(self.db, self.user, table.namespace_id)
                self._models[table.namespace_id] = service.snapshot(table.namespace_id, accepted_only=True)[0]
            except Exception:  # noqa: BLE001
                logger.warning("the semantic model of namespace %s was not read", table.namespace_id, exc_info=True)
                self._models[table.namespace_id] = None
        snap = self._models[table.namespace_id]
        model = snap.table(table.qualified_name or table.name) if snap is not None else None
        return model.description if model is not None else None

    def table_ids_under(self, namespace_id: int) -> list[int]:
        """Every table id in a namespace and the schemas under it, readable or not; only to check a description
        against what is kept back, never written."""
        under = [namespace_id, *(n.id for n in self.service.repo.list_child_namespaces(namespace_id))]
        return [t.id for ns in under for t in self.service.repo.list_tables(namespace_id=ns)]

    def lineage(self, registration_id: int | None) -> list[int]:
        """The ids of the tables a registered flow reads and writes, read without the caller's scope: only to mask
        names, never written."""
        if registration_id is None or registration_id <= 0:
            return []
        repo = self.service.repo
        tables = (*repo.list_read_tables_for_flow(registration_id), *repo.list_tables_for_flow(registration_id))
        return [t.id for t in tables]

    def dashboard_tables(self, layout: Any) -> list[int]:
        """The ids of the tables a dashboard's tiles and filters read, its charts read without the caller's scope: only
        to mask names, never written."""
        ids = [t.table_id for t in layout.tiles] + [f.datasource_id for f in layout.filters]
        viz_ids = [t.viz_id for t in layout.tiles] + [f.datasource_viz_id for f in layout.filters]
        queries: list[str] = []
        for viz_id in {v for v in viz_ids if v is not None and v > 0}:
            chart = self.service.repo.get_visualization(viz_id)
            if chart is not None:
                ids.append(chart.catalog_table_id)
                queries.append(chart.sql_query or "")
        query = "\n".join(q for q in queries if q)
        return [i for i in ids if i is not None] + (query_tables(self.db, query) if query else [])

    def kept(self, table_ids: Iterable[int | None]) -> _Kept:
        """The column names kept back among ``table_ids``, those the caller may not read included."""
        ids = sorted({t for t in table_ids if t is not None and t > 0})
        if not ids:
            return _Kept()
        withheld = withheld_for(self.db, ids, self.user_id)
        names: set[str] = set()
        complete = True
        for table_id in ids:
            names.update(withheld.columns.get(table_id, ()))
            if withheld.whole_table(table_id):
                stored = self.stored_names(table_id)
                if stored is None:
                    complete = False
                else:
                    names.update(stored)
        return _Kept(frozenset(names), complete)

    def stored_names(self, table_id: int) -> list[str] | None:
        """A table's stored column names, read without the caller's scope: only to mask names, never written. An empty
        list for a table that is gone; ``None`` when its row is there but holds no column that reads."""
        row = self.service.repo.get_table(table_id)
        if row is None:
            return []
        try:
            names = [str(column["name"]) for column in json.loads(row.schema_json or "")]
        except (ValueError, KeyError, TypeError):
            return None
        return names or None


def _plural(count: int, word: str) -> str:
    return f"{count} {word}{'' if count == 1 else 's'}"


def _description(text: str | None, kept: _Kept) -> str | None:
    """A description as it may go: left out when it names a kept-back column, or when that cannot be told."""
    shown = " ".join((text or "").split())
    if not shown or not kept.complete or names_any(shown, kept.names):
        return None
    return shown[:MAX_DESCRIPTION]


def _name(text: str, kept: _Kept) -> str:
    """A name as it may go: each kept-back column name in it masked; the mark alone when some names are unknown."""
    return without_names(text, kept.names) if kept.complete else KEPT_PLACEHOLDER


def _source(name: str, kind: str, columns: int = 0, kept_back: int = 0) -> dict[str, Any]:
    from flowfile_core.ai.chart_routes import table_source

    return table_source(name, columns, kept_back, kind=kind)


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
    table = r.row(table_id)
    name = table.qualified_name or table.full_table_name or table.name
    withheld = withheld_for(r.db, [table.id], r.user_id)
    if withheld.whole_table(table.id):
        return _Item(f"Table {name}: {KEPT_BACK}.", _source(name, "table", 0, len(table.schema_columns)))
    kept = _Kept(frozenset(withheld.columns.get(table.id, ())))
    columns = [c for c in table.schema_columns if c.name not in kept.names]
    kept_back = len(table.schema_columns) - len(columns)
    lines = [f"Table {name}" + (" (a virtual table)" if table.table_type == "virtual" else "")]
    description = _description(table.description, kept)
    if description:
        lines.append(f"Description: {description}")
    shown = columns[:MAX_COLUMNS]
    if shown:
        lines.append("Columns: " + ", ".join(f"{c.name} ({c.dtype})" for c in shown))
    if len(columns) > len(shown):
        lines.append(f"{_plural(len(columns) - len(shown), 'more column')} not listed.")
    if kept_back:
        lines.append(f"{_plural(kept_back, 'column')} {KEPT_BACK}.")
    rows = r.values and table.row_count is not None
    source = {**_source(name, "table", len(shown), kept_back), "id": table.id}
    if table.table_type == "virtual":
        source["virtual"] = True
    if rows:
        lines.append(f"Rows: {table.row_count}")
        source["row_count"] = True
    # counted as the ask counts it: when what went is the model snapshot's description
    counted = description is not None and _description(r.model_description(table), kept) == description
    return _Item("\n".join(lines), source, values=rows, descriptions=int(counted))


def _namespace(r: _Reader, namespace_id: int) -> _Item | None:
    from flowfile_core.catalog import NotAuthorizedError

    if namespace_id < 0:
        return _remote_namespace(r, namespace_id)
    namespace = r.service.get_namespace(namespace_id)
    if not r.may_see_namespace(namespace_id):
        raise NotAuthorizedError(r.user_id or -1, "access this namespace")
    path = r.schema_path(namespace_id) or namespace.name
    kept = r.kept(r.table_ids_under(namespace_id))
    if namespace.level == 0:
        children = [n.name for n in r.service.list_namespaces(parent_id=namespace_id)]
        return _listed_namespace(r, path, namespace.description, kept, schemas=children)
    tables = r.service.list_tables(namespace_id=namespace_id, user_id=r.user_id)
    return _listed_namespace(r, path, namespace.description, kept, tables=tables)


def _remote_namespace(r: _Reader, namespace_id: int) -> _Item | None:
    """A catalog or schema of a remote catalog as that catalog's tree lists it for the caller
    (``table_sources.listed_tree``): what they may not see there is not in it, so it is left out as a schema not
    theirs to read is. What is kept from AI in its tables is read from the person's facts of them."""
    from flowfile_core.catalog import table_sources

    for root in table_sources.listed_tree(r.user_id):
        for node in (root, *root.children):
            if node.id != namespace_id:
                continue
            tables = [t for schema in ([node] if node is not root else root.children) for t in schema.tables]
            withheld = withheld_for(r.db, [t.id for t in tables], r.user_id)
            whole = [t for t in tables if withheld.whole_table(t.id)]
            names = {name for t in tables for name in withheld.columns.get(t.id, ())}
            names |= {c.name for t in whole for c in t.schema_columns}
            kept = _Kept(frozenset(names), all(t.schema_columns for t in whole))
            if node is root:
                return _listed_namespace(r, root.name, root.description, kept, schemas=[n.name for n in root.children])
            return _listed_namespace(r, f"{root.name}.{node.name}", node.description, kept, tables=list(node.tables))
    return None


def _listed_namespace(
    r: _Reader,
    path: str,
    description: str | None,
    kept: _Kept,
    *,
    schemas: list[str] | None = None,
    tables: list[Any] | None = None,
) -> _Item:
    """A catalog with its ``schemas`` by name, or a schema with the ``tables`` in it the person may read."""
    lines = [f"{'Catalog' if schemas is not None else 'Schema'} {path}"]
    if described := _description(description, kept):
        lines.append(f"Description: {described}")
    if schemas is not None:
        lines.append(f"Schemas ({len(schemas)}): " + (", ".join(schemas[:MAX_LISTED]) or "none"))
    else:
        tables = tables or []
        withheld = withheld_for(r.db, [t.id for t in tables], r.user_id)
        named = [t.name + (f" ({KEPT_BACK})" if withheld.whole_table(t.id) else "") for t in tables[:MAX_LISTED]]
        lines.append(f"Tables in it the person may read ({len(tables)}): " + (", ".join(named) or "none"))
    return _Item("\n".join(lines), _source(path, "namespace"))


def _named(r: _Reader, table_ids: Iterable[int | None]) -> str:
    """The tables ``table_ids`` as the caller reads them: each one's name, a table kept back whole marked so, and how
    many are not theirs to read; ``none recorded`` when there are none."""
    ids = [i for i in dict.fromkeys(table_ids) if i is not None]
    tables = [t for t in (r.table(i) for i in ids) if t is not None]
    withheld = withheld_for(r.db, [t.id for t in tables], r.user_id)
    parts = [
        (t.qualified_name or t.name) + (f" ({KEPT_BACK})" if withheld.whole_table(t.id) else "")
        for t in tables[:MAX_LISTED]
    ]
    if len(tables) > MAX_LISTED:
        parts.append(_plural(len(tables) - MAX_LISTED, "more table"))
    if len(ids) > len(tables):
        parts.append(f"{_plural(len(ids) - len(tables), 'table')} not yours to read")
    return ", ".join(parts) or "none recorded"


def produced_views(db: Any, registration_ids: Iterable[int]) -> dict[int, list[Any]]:
    """The virtual tables each of the flows ``registration_ids`` produces, by flow, as table summaries. The catalog
    keeps a virtual table's flow as its producer, so a flow's ``tables_produced`` does not hold it."""
    from flowfile_core.database.models import CatalogTable
    from flowfile_core.schemas.catalog_schema import CatalogTableSummary

    ids = [i for i in dict.fromkeys(registration_ids) if i is not None]
    if not ids:
        return {}
    rows = (
        db.query(CatalogTable.id, CatalogTable.name, CatalogTable.namespace_id, CatalogTable.producer_registration_id)
        .filter(CatalogTable.table_type == "virtual", CatalogTable.producer_registration_id.in_(ids))
        .order_by(CatalogTable.id)
        .all()
    )
    out: dict[int, list[Any]] = {}
    for row in rows:
        out.setdefault(row.producer_registration_id, []).append(
            CatalogTableSummary(id=row.id, name=row.name, namespace_id=row.namespace_id)
        )
    return out


def _flow(r: _Reader, registration_id: int) -> _Item | None:
    flow = r.service.get_flow(registration_id, r.user_id)
    views = produced_views(r.db, [flow.id]).get(flow.id, [])
    read, written = [t.id for t in flow.tables_read], [t.id for t in (*flow.tables_produced, *views)]
    kept = r.kept([*read, *written])
    name = _name(flow.name, kept)
    lines = [f'Registered flow "{name}"', "It is a flow, not a table: it holds steps, not rows."]
    if description := _description(flow.description, kept):
        lines.append(f"Description: {description}")
    if schema := r.schema_path(flow.namespace_id):
        lines.append(f"Schema: {schema}")
    lines.append(f"Reads the tables: {_named(r, read)}")
    lines.append(f"Writes the tables: {_named(r, written)}")
    lines.append(f"Last run: {_ran(flow.last_run_at, flow.last_run_success, flow.last_run_cancelled)}")
    return _Item("\n".join(lines), _source(name, "flow"))


def _when(r: _Reader, schedule: Any) -> str:
    if schedule.schedule_type == "interval":
        return _every(schedule.interval_seconds) if schedule.interval_seconds else "on an interval"
    if schedule.schedule_type == "cron":
        zone = f" ({schedule.cron_timezone})" if schedule.cron_timezone else ""
        return f'on the cron schedule "{schedule.cron_expression or ""}"{zone}'
    named = _named(r, schedule.trigger_table_ids or [schedule.trigger_table_id])
    if schedule.schedule_type == "table_set_trigger":
        return f"once each of these tables has been updated: {named}"
    return f"when this table is updated: {named}"


def _schedule(r: _Reader, schedule_id: int) -> _Item | None:
    schedule = r.service.get_schedule(schedule_id)
    flow = r.flow(schedule.registration_id)
    trigger_ids = [*(schedule.trigger_table_ids or []), schedule.trigger_table_id]
    kept = r.kept([*r.lineage(schedule.registration_id), *trigger_ids])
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
    kept = r.kept(r.lineage(artifact.source_registration_id))
    name = _name(artifact.name, kept)
    lines = [f'Model "{name}", version {artifact.version}']
    kind = artifact.python_type or artifact.python_module
    lines.append(f"Kind: {kind}, saved as {artifact.serialization_format}" if kind else "Kind: not recorded")
    if flow is not None:
        lines.append(f'Made by the flow: "{_name(flow.name, kept)}"')
    return _Item("\n".join(lines), _source(name, "artifact"))


@dataclass(frozen=True)
class Tile:
    """A chart, KPI or table tile of a dashboard: its tab, its title, the table it reads (``None`` for a SQL chart)
    and a SQL chart's query (``None`` for any other tile)."""

    tab_id: str | None
    title: str
    table_id: int | None
    sql: str | None = None


def dashboard_tiles(service: Any, dashboard: Any, user_id: int | None) -> tuple[list[Tile], int]:
    """The chart, KPI and table tiles of ``dashboard`` with the tables they read, each chart read through ``service``
    as ``user_id``, and how many of its charts that caller may not read."""
    from flowfile_core.catalog import CatalogError

    tiles: list[Tile] = []
    refused = 0
    for tile in dashboard.layout.tiles:
        if tile.type not in ("viz", "kpi", "table"):
            continue
        if tile.viz_id is not None:
            try:
                chart = service.get_visualization(tile.viz_id, user_id)
            except CatalogError:
                refused += 1
                continue
            if chart.source_type == "sql":
                tiles.append(Tile(tile.tab_id, tile.title or chart.name, None, chart.sql_query or ""))
            else:
                tiles.append(Tile(tile.tab_id, tile.title or chart.name, chart.catalog_table_id))
        elif tile.table_id is not None:
            title = tile.title or ("a KPI" if tile.type == "kpi" else "a table of rows")
            tiles.append(Tile(tile.tab_id, title, tile.table_id))
    return tiles, refused


def _dashboard(r: _Reader, dashboard_id: int) -> _Item | None:
    dashboard = r.service.get_dashboard(dashboard_id, r.user_id)
    charts, refused = dashboard_tiles(r.service, dashboard, r.user_id)
    tables = {i: r.table(i) for i in {c.table_id for c in charts if c.table_id is not None}}
    kept = r.kept(r.dashboard_tables(dashboard.layout))
    withheld = withheld_for(r.db, [i for i, t in tables.items() if t is not None], r.user_id)
    name = _name(dashboard.name, kept)
    lines = [f'Dashboard "{name}"']
    if description := _description(dashboard.description, kept):
        lines.append(f"Description: {description}")
    tabs = {tab.id: _name(tab.title, kept) for tab in dashboard.layout.tabs}
    if tabs:
        lines.append("Tabs: " + ", ".join(tabs.values()))
    if charts:
        lines.append("Charts:")
    for chart in charts[:MAX_LISTED]:
        table = tables.get(chart.table_id) if chart.table_id is not None else None
        if chart.sql is not None:
            reads = "reads a SQL query"
        elif table is None:
            reads = "reads a table not yours to read"
        else:
            reads = f"reads {table.qualified_name or table.name}"
            reads += f" ({KEPT_BACK})" if withheld.whole_table(table.id) else ""
        where = f" (tab {tabs[chart.tab_id]})" if chart.tab_id in tabs else ""
        lines.append(f"- {_name(chart.title, kept)}, {reads}{where}")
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


# the kinds a remote catalog's row (a negative id) is read for
_REMOTE_KINDS = frozenset({"table", "namespace"})


def _read(r: _Reader, ref: PageRef) -> _Item | None:
    from flowfile_core.catalog import CatalogError

    if ref.id == 0 or (ref.id < 0 and ref.kind not in _REMOTE_KINDS):
        return None
    try:
        kept = ref.kind == "table" and ref.id < 0 and ref.name is not None
        if kept and r.row(ref.id).qualified_name != ref.name:
            return None
        return _DESCRIBERS[ref.kind](r, ref.id)
    except CatalogError:
        return None
    except Exception:
        logger.warning("page item %s %s could not be read; left out", ref.kind, ref.id, exc_info=True)
        return None


def _read_all(r: _Reader, refs: Iterable[PageRef]) -> tuple[list[_Item], int]:
    """Each of ``refs`` read once, and how many were left out as gone or not the caller's to read."""
    items: list[_Item] = []
    left_out = 0
    seen: set[tuple[str, int]] = set()
    for ref in refs:
        if (ref.kind, ref.id) in seen:
            continue
        seen.add((ref.kind, ref.id))
        item = _read(r, ref)
        if item is None:
            left_out += 1
        else:
            items.append(item)
    return items, left_out


def describe(db: Any, user: Any, page: PageContext, *, values: bool, beside_flow: bool = False) -> PageBlock:
    """What ``page`` shows, read as ``user`` on ``db``: the block's text, its ``Sent`` sources, and how many
    references were left out. ``values`` says whether a row count may go.

    ``beside_flow`` is a chat on an open flow: the items are what the person attached besides it, so the block is
    headed :data:`ATTACHED_HEADING` and says the flow is open. Headed "On the page" with "The person is in the
    Designer" and one table, the same block read as all there is, and a model answered that no flow was open."""
    items, left_out = _read_all(_Reader(db, user, values), page.refs)
    if not items and not left_out:
        return PageBlock()
    if beside_flow:
        lines = [
            ATTACHED_HEADING,
            "",
            "A flow is open in the Designer and is described above. These items are attached in addition to it.",
            "",
        ]
    else:
        lines = [PAGE_HEADING, ""]
        if page.name in PAGE_WORDS:
            lines += [f"The person is {PAGE_WORDS[page.name][1]}.", ""]
    for item in items:
        lines += [item.text, ""]
    if left_out:
        where = "attached" if beside_flow else "on the page"
        lines.append(f"{_plural(left_out, 'more item')} {where} left out: not found, or not yours to read.")
    return PageBlock(
        text="\n".join(lines).strip(),
        sources=[item.source for item in items],
        values=any(item.values for item in items),
        left_out=left_out,
        descriptions=sum(item.descriptions for item in items),
    )


def describe_tables(
    db: Any, user: Any, table_ids: Iterable[int], *, values: bool, skip: Iterable[int] = ()
) -> PageBlock:
    """The tables the chat was just about (``follow_tables``) as the message headed :data:`FOLLOW_HEADING`, each read
    as ``user`` exactly as a table on the page is; one in ``skip`` (described on the page already) is not read again,
    one that is gone or not the caller's to read is left out and counted. Each table's ``Sent`` source is a page
    table's marked ``followed``, not ``offered`` (the catalog block marks one it also lists): the chat was handed it,
    it did not look it up, and it counts as the reply's own table only once the reply names it (``named``, set by the
    chat stream)."""
    skipped = set(skip)
    ids = [i for i in dict.fromkeys(table_ids) if i not in skipped]
    if not ids:
        return PageBlock()
    items, left_out = _read_all(_Reader(db, user, values), [PageRef(kind="table", id=i) for i in ids])
    lines = [FOLLOW_HEADING, ""]
    for item in items:
        lines += [item.text, ""]
    if left_out:
        lines.append(f"{_plural(left_out, 'more table')} left out: not found, or not yours to read.")
    return PageBlock(
        text="\n".join(lines).strip(),
        sources=[{**item.source, "followed": True} for item in items],
        values=any(item.values for item in items),
        left_out=left_out,
        descriptions=sum(item.descriptions for item in items),
    )


def names_whole(name: str, text: str) -> bool:
    """Whether ``text`` names ``name`` as a whole name, never as the start of a longer one: ``shop.sales.orders`` is
    not named by ``shop.sales.orders_by_day``. A qualified name is also named by one of its columns written in full,
    ``shop.sales.orders.amount``; a bare name is not, as ``shop`` would then be named by ``shop.sales``."""
    column = r"(?:\.\w+)?" if "." in name else ""
    return re.search(rf"(?<![\w.]){re.escape(name)}{column}(?!\w|\.\w)", text) is not None


def mark_named_sources(sources: Iterable[dict[str, Any]], text: str, mark: str) -> None:
    """Set ``mark`` on each of ``sources`` whose ``name`` ``text`` names as a whole name (:func:`names_whole`): the
    one rule for which ``Sent`` sources a reply names."""
    for source in sources:
        if names_whole(source["name"], text):
            source[mark] = True


__all__ = [
    "ATTACHED_HEADING",
    "FOLLOW_HEADING",
    "MAX_REFS",
    "PAGE_HEADING",
    "PAGE_WORDS",
    "PageBlock",
    "PageContext",
    "PageRef",
    "Tile",
    "dashboard_tiles",
    "describe",
    "describe_tables",
    "mark_named_sources",
    "names_whole",
]
