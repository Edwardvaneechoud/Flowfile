"""Find the catalog tables a question is about, for an ask that names no source (``find_tables`` on ``POST /ask``).

:func:`candidate_tables` lists the tables the person may read that the sandbox can read, physical tables kept here:
the ones glosslayer's search finds for the question first, then the newest, cut at the limit. The search only orders
them; every entry is a catalog row. With ``near`` (the schema or the dashboard the question was asked from) that
schema's tables, or the tables the dashboard's tiles read, come first; a schema or dashboard the person may not read
changes nothing. ``near.flow_id`` names the flow open in the person's session: the tables its Catalog Reader nodes
read come first too, and a flow that is not open in their session changes nothing. The menu says where it looked
first (the schema's, catalog's, dashboard's or flow's kind and name) when a table from there made it, and
:func:`sent_of` marks every entry ``offered`` and those from there ``near``, so the card can say how many tables the
assistant looked at and where first.

:func:`menu_for` makes the menu, structure only: each table's qualified name, its accepted description and its column
names with types, never a row count, a value or a statistic. ``read_withheld`` runs once over every candidate before
any text is built: a table kept from AI as a whole is left off, a kept-back column is left out, and a description
naming a kept-back column of any candidate is left out. The on-device model gets a smaller menu.

:func:`pick` has the model name up to :data:`MAX_PICKED` tables of the menu, or say why none fits, in one JSON-mode call
through :func:`call.ask_json`; code checks only that every name is on the menu and that there are at most
:data:`MAX_PICKED`, with ``ask_json``'s one repair round. The ask runs it under a clock of its own (:func:`seconds`).
A table's name is the catalog's (its namespace path and :func:`format_full_name`), which the ledger's keys equal.
"""

from __future__ import annotations

import functools
import json
import logging
from dataclasses import dataclass, field
from typing import Any

from flowfile_core.ai import call as ai_call
from flowfile_core.ai import record, semantic_draft
from flowfile_core.ai.context.page import dashboard_tiles
from flowfile_core.ai.data_rule import names_any
from flowfile_core.ai.json_payload import parse_json_payload
from flowfile_core.ai.providers.base import Message
from flowfile_core.ai.providers.local import is_on_device
from flowfile_core.assistant import ask

logger = logging.getLogger(__name__)

SURFACE = "assistant_find_tables"
PROMPT = "assistant_find_tables"
MAX_TABLES = 20
MAX_COLUMNS = 12
LOCAL_MAX_TABLES = 8
LOCAL_MAX_COLUMNS = 8
MAX_PICKED = 3
MAX_TOKENS = 400
PICK_SECONDS = 20.0
LOCAL_PICK_SECONDS = 60.0
_SEARCHED = ["dataset", "field", "metric"]
_UNREADABLE = frozenset({"empty_response", "parse_error", "validation_error"})  # ask_json's: no JSON object taken
_REWRITE = (
    f'Reply with one JSON object: {{"tables": [...]}} naming at most {MAX_PICKED} tables exactly as written under '
    '## Tables, or {"tables": [], "none": "<why>"} when none fits.'
)


@dataclass(frozen=True)
class Offered:
    """A table as the menu shows it: its source for the ask, its accepted description when it may go, the columns
    listed (kept-back ones left out, cut to the menu's limit), how many more are not listed, how many are kept back,
    and whether its description was left out for naming a kept-back column."""

    table: ask.TableSource
    description: str | None
    columns: list[tuple[str, str]]
    more: int = 0
    kept: int = 0
    description_kept: bool = False
    near: bool = False


@dataclass
class Menu:
    """The menu of tables, and where the assistant looked first (``{kind, name}``) when it looked near the page."""

    offered: list[Offered] = field(default_factory=list)
    looked_first: dict[str, str] | None = None


@dataclass
class Candidates:
    """The tables a menu is made from, the ids among them near the question and the place those came from."""

    tables: list[ask.TableSource] = field(default_factory=list)
    near_ids: set[int] = field(default_factory=set)
    place: dict[str, str] | None = None


@dataclass
class Picked:
    """The tables the model named, in its order; none, with its reason when it gave one."""

    tables: list[ask.TableSource] = field(default_factory=list)
    why: str | None = None


@functools.cache
def system_prompt() -> str:
    return semantic_draft.system_prompt(PROMPT)


def seconds(provider: Any) -> float:
    """How long the pick may take inside the ask's clock: longer for the on-device model."""
    return LOCAL_PICK_SECONDS if is_on_device(provider) else PICK_SECONDS


def candidate_tables(db: Any, user: Any, question: str, *, limit: int, near: ask.Near | None = None) -> Candidates:
    """The physical tables kept here that ``user`` may read, in one query: those ``near`` the question first, then
    those the ledger's search finds for ``question``, then by most recent update, cut at ``limit``; with the ids of
    those near and where they came from."""
    from flowfile_core.catalog import CatalogService, SQLAlchemyCatalogRepository
    from flowfile_core.catalog.access import AccessResolver
    from flowfile_core.catalog.repository import tables_kept_here
    from flowfile_core.catalog.validators import format_full_name
    from flowfile_core.database.models import CatalogNamespace, CatalogTable

    access = AccessResolver(db, user)
    query = db.query(CatalogTable.id, CatalogTable.name, CatalogTable.namespace_id, CatalogTable.schema_json).filter(
        CatalogTable.table_type == "physical", tables_kept_here()
    )
    if access.restricted:
        query = query.filter(CatalogTable.id.in_(access.accessible_ids("catalog_table")))
    rows = query.order_by(CatalogTable.updated_at.desc(), CatalogTable.id.desc()).all()
    parents = dict(db.query(CatalogNamespace.id, CatalogNamespace.parent_id).all())
    catalog = CatalogService(SQLAlchemyCatalogRepository(db))
    paths = {ns: catalog.resolve_namespace_full_name(ns) for ns in {row.namespace_id for row in rows}}
    by_key = {format_full_name(paths[row.namespace_id], row.name): row for row in rows}
    found = [key for key in _searched(db, user, access, question, 3 * limit) if key in by_key]
    first, place = _near_ids(db, user, access, near, rows, parents) if near is not None else (set(), None)
    keys = sorted(dict.fromkeys([*found, *by_key]), key=lambda k: by_key[k].id not in first)[:limit]
    tables = [
        ask.TableSource(by_key[k].id, by_key[k].name, k, by_key[k].namespace_id, _columns(by_key[k].schema_json))
        for k in keys
    ]
    return Candidates(tables, first, place)


def _near_ids(
    db: Any, user: Any, access: Any, near: ask.Near, rows: list[Any], parents: dict[int, int | None]
) -> tuple[set[int], dict[str, str] | None]:
    """The ids among ``rows`` near the question: the tables of the schema ``near`` names (of its schemas, for a
    catalog) when the person may see it, the tables the chart, KPI and table tiles of its dashboard read, each read
    as the person, and the tables their open flow reads; none for what they may not read, what is gone or a stored
    layout that no longer reads. With them the first place that gave any, as ``{kind, name}``."""
    from flowfile_core.catalog import CatalogError, CatalogService, SQLAlchemyCatalogRepository
    from flowfile_core.database.models import CatalogNamespace

    ids: set[int] = set()
    places: list[dict[str, str]] = []

    def add(found: set[int], kind: str, name: str | None) -> None:
        if found and name:
            places.append({"kind": kind, "name": name})
        ids.update(found)

    ns = near.namespace_id
    if ns is not None and ns > 0 and (not access.restricted or ns in access.visible_namespace_ids()):
        namespace = db.get(CatalogNamespace, ns)
        found = {r.id for r in rows if r.namespace_id == ns or parents.get(r.namespace_id) == ns}
        if namespace is not None:
            add(found, "catalog" if namespace.level == 0 else "schema", namespace.name)
    if near.flow_id is not None:
        add(*_flow_ids(db, user, near.flow_id, rows))
    if near.dashboard_id is not None and near.dashboard_id > 0:
        user_id = getattr(user, "id", None)
        service = CatalogService(SQLAlchemyCatalogRepository(db), access=access)
        try:
            dashboard = service.get_dashboard(near.dashboard_id, user_id)
            tiles, _refused = dashboard_tiles(service, dashboard, user_id)
        except (CatalogError, ValueError):
            tiles, dashboard = [], None
        read = {tile.table_id for tile in tiles if tile.table_id is not None}
        add(read, "dashboard", getattr(dashboard, "name", None))
    return ids, (places[0] if places else None)


def _flow_ids(db: Any, user: Any, flow_id: int, rows: list[Any]) -> tuple[set[int], str, str | None]:
    """The ids among ``rows`` the Catalog Reader nodes of the flow open in the person's session read: the table a node
    names by id, else by name as a run resolves it, and the tables its SQL query names; none for a flow that is not
    open in their session, another person's included. With ``"flow"`` and the flow's name."""
    from flowfile_core import flow_file_handler
    from flowfile_core.catalog import CatalogError, CatalogService, SQLAlchemyCatalogRepository
    from flowfile_core.catalog.text_utils import is_table_reference

    user_id = getattr(user, "id", None)
    flow = flow_file_handler.get_flow(flow_id, user_id) if user_id is not None else None
    if flow is None:
        return set(), "flow", None
    name = getattr(flow.flow_settings, "name", None) or f"Flow {flow_id}"
    service = CatalogService(SQLAlchemyCatalogRepository(db))
    ids: set[int] = set()
    for node in flow.nodes:
        settings = node.setting_input
        if node.node_type != "catalog_reader" or getattr(settings, "source", "local") != "local":
            continue
        table_id = getattr(settings, "catalog_table_id", None)
        reference = getattr(settings, "catalog_full_table_name", None) or getattr(settings, "catalog_table_name", None)
        if table_id is not None:
            ids.add(table_id)
        elif reference:
            try:
                ids.add(service.resolve_table(reference, getattr(settings, "catalog_namespace_id", None)).id)
            except CatalogError:
                pass
        sql = getattr(settings, "sql_query", None)
        if sql:
            ids |= {r.id for r in rows if r.name and is_table_reference(r.name, sql)}
    return ids, "flow", name


def _searched(db: Any, user: Any, access: Any, question: str, limit: int) -> list[str]:
    """The dataset keys of glosslayer's search hits for ``question``, best first; none when it cannot run. Only the
    keys are read: a hit's name or text never goes on the menu."""
    from flowfile_core.catalog.semantic.service import SemanticModelService

    try:
        from glosslayer.ids import SubjectId

        hits = SemanticModelService(db, user, access).view.search(question, kinds=_SEARCHED, limit=limit, for_ai=True)
        return [key for key in (SubjectId.parse(h["subject"]).dataset for h in hits) if key]
    except Exception:  # noqa: BLE001
        logger.warning("assistant find: the semantic search did not run", exc_info=True)
        return []


def _columns(schema_json: str | None) -> list[tuple[str, str]]:
    try:
        return [(str(c["name"]), str(c["dtype"])) for c in json.loads(schema_json or "[]")]
    except (json.JSONDecodeError, KeyError, TypeError):
        return []


def menu_for(user: Any, question: str, provider: Any, near: ask.Near | None = None) -> Menu:
    """The menu for ``question``: the candidates as they may go to ``provider``'s model, those ``near`` first, and
    where the assistant looked first when a table from there is on it."""
    from flowfile_core.catalog.semantic.service import maybe_sync
    from flowfile_core.database.connection import get_db_context

    local = is_on_device(provider)
    maybe_sync()
    with get_db_context() as db:
        found = candidate_tables(db, user, question, limit=LOCAL_MAX_TABLES if local else MAX_TABLES, near=near)
        offered = _offered(db, user, found.tables, LOCAL_MAX_COLUMNS if local else MAX_COLUMNS, found.near_ids)
    return Menu(offered, found.place if any(o.near for o in offered) else None)


def _offered(
    db: Any, user: Any, tables: list[ask.TableSource], columns: int, near_ids: set[int] | frozenset[int] = frozenset()
) -> list[Offered]:
    from flowfile_core.catalog.semantic.confidentiality import read_withheld

    withheld = read_withheld(db, [t.id for t in tables])
    shown = [t for t in tables if not withheld.whole_table(t.id)]
    kept = {t.id: withheld.names(t.id, [n for n, _ in t.columns]) for t in tables}
    every = list(dict.fromkeys(name for names in kept.values() for name in names))
    descriptions = _descriptions(db, user, shown)
    out = []
    for t in shown:
        listed = [(n, d) for n, d in t.columns if n not in kept[t.id]]
        text = descriptions.get(t.id)
        named = text is not None and names_any(text, every)
        described = ask.one_line(text, ask.DESCRIPTION_CHARS) if text is not None and not named else None
        more = max(len(listed) - columns, 0)
        out.append(Offered(t, described, listed[:columns], more, len(kept[t.id]), named, t.id in near_ids))
    return out


def _descriptions(db: Any, user: Any, tables: list[ask.TableSource]) -> dict[int, str]:
    """Each table's accepted description, by table id; none when the ledger cannot be read."""
    from flowfile_core.catalog.access import AccessResolver
    from flowfile_core.catalog.semantic import host
    from flowfile_core.catalog.semantic.service import SemanticModelService

    keyed = {t.qualified_name: t.id for t in tables if host.is_keyable(t.qualified_name)}
    if not keyed:
        return {}
    try:
        from glosslayer.ids import SubjectId

        view = SemanticModelService(db, user, AccessResolver(db, user)).view
        subjects = {str(SubjectId.for_dataset(key)): table_id for key, table_id in keyed.items()}
        found = view.current_many(list(subjects), attributes=["description"])
    except Exception:  # noqa: BLE001
        logger.warning("assistant find: the tables' descriptions were not read", exc_info=True)
        return {}
    texts = {table_id: (found.get(subject) or {}).get("description") for subject, table_id in subjects.items()}
    return {table_id: text for table_id, text in texts.items() if isinstance(text, str) and text.strip()}


def menu_text(offered: list[Offered]) -> str:
    """The ``## Tables`` section: per table its name, its description and its columns with their types."""
    lines = ["## Tables"]
    for o in offered:
        name = o.table.qualified_name or o.table.name
        lines.append(f"- {name}: {o.description}" if o.description else f"- {name}")
        shown = ", ".join(f"{ask.one_line(n, ask.NAME_CHARS)} ({d})" for n, d in o.columns)
        more = f", … ({o.more} more)" if o.more else ""
        lines.append(f"  columns: {shown}{more}" if shown else "  columns: none listed")
    return "\n".join(lines)


def sent_of(menu: Menu) -> record.Sent:
    """What the menu sent: each table's names and types, marked ``offered`` (and ``near`` when it came from where
    the assistant looked first), its description counted as an approved fact, the descriptions left out for naming a
    kept-back column, and where the assistant looked first."""
    from flowfile_core.ai.chart_routes import table_source

    facts = {
        "descriptions": sum(1 for o in menu.offered if o.description),
        "kept_back": sum(1 for o in menu.offered if o.description_kept),
    }
    sources = [
        {
            **table_source(o.table.qualified_name or o.table.name, len(o.columns), o.kept),
            "offered": True,
            **({"near": True} if o.near else {}),
        }
        for o in menu.offered
    ]
    return record.Sent(
        level="structure",
        sources=sources,
        facts={key: n for key, n in facts.items() if n},
        looked_first=menu.looked_first,
    )


def read_pick(content: str, offered: list[Offered]) -> tuple[Picked | None, str | None]:
    """The model's pick when it names only tables on the menu, at most :data:`MAX_PICKED`, or none with why; else
    what to fix. A name is matched as written, else without regard to case when that finds one table."""
    payload, _problem = parse_json_payload(content, extract_object=True)
    if not isinstance(payload, dict):
        return None, "Your reply was not one JSON object."
    return _read_names(payload, offered)


def _read_names(payload: dict[str, Any], offered: list[Offered]) -> tuple[Picked | None, str | None]:
    names = payload.get("tables", [])
    names = [names] if isinstance(names, str) else names
    if not isinstance(names, list) or not all(isinstance(n, str) for n in names):
        return None, '"tables" is not a list of table names.'
    names = [name for name in (n.strip().strip("`").strip() for n in names) if name]
    if not names:
        why = payload.get("none")
        said = ask.one_line(why, ask.MODEL_TEXT_CHARS) if isinstance(why, str) and why.strip() else None
        return Picked(why=said), None
    if len(names) > MAX_PICKED:
        return None, f"You named {len(names)} tables; name at most {MAX_PICKED}."
    menu = {o.table.qualified_name or o.table.name: o.table for o in offered}

    def on_menu(name: str) -> ask.TableSource | None:
        same = [t for key, t in menu.items() if key.casefold() == name.casefold()]
        return menu.get(name) or (same[0] if len(same) == 1 else None)

    found = [on_menu(n) for n in names]
    off = [ask.one_line(n, ask.NAME_CHARS) for n, t in zip(names, found, strict=True) if t is None]
    if off:
        return None, f"Not on the list under ## Tables: {', '.join(off)}."
    return Picked(tables=list({t.id: t for t in found if t is not None}.values())), None


async def pick(
    provider: Any, question: str, offered: list[Offered], *, user_id: int, usage: dict[str, int], calls: list[str]
) -> Picked:
    """The model's pick of the menu's tables for ``question``, through :func:`call.ask_json` with its one repair round;
    nothing picked when the answer taken still does not pass. Each call is named ``find`` in ``calls`` and counted in
    ``usage``."""
    messages = [
        Message(role="system", content=system_prompt()),
        Message(role="user", content=f"{menu_text(offered)}\n## Question\n{question}"),
    ]

    def repair(content: str) -> str | None:
        problem = read_pick(content, offered)[1]
        return f"{problem} {_REWRITE}" if problem else None

    before = usage.get("calls", 0)
    try:
        payload = await ai_call.ask_json(
            provider, messages, surface=SURFACE, user_id=user_id, usage=usage, max_tokens=MAX_TOKENS, repair=repair
        )
    except ai_call.ModelUnavailable as exc:
        if exc.reason not in _UNREADABLE:
            raise
        return Picked()
    finally:
        calls.extend(["find"] * (usage.get("calls", 0) - before))
    return _read_names(payload, offered)[0] or Picked()
