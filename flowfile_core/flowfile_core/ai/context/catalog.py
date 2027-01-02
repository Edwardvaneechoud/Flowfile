"""The catalog as AI reads it: the tables a question may be about, for the assistant's table finder and for the chat.

:func:`candidate_tables` lists the tables the person may read that the sandbox can read, physical tables kept here:
those whose names hold words of the question first, then the ones glosslayer's search finds for the question and then
those it finds for the person's own earlier messages in the chat, taking turns with the other tables of the schemas an
open flow's Catalog Readers read, then the newest, cut at the limit. The search only orders
them; every entry is a catalog row. With ``near`` (the schema or the dashboard the question was asked from) that
schema's tables, or the tables the dashboard's tiles read, come first; a schema or dashboard the person may not read
changes nothing. ``near.flow_id`` names the flow open in the person's session: the tables its Catalog Reader nodes
read come first too, and a flow that is not open in their session changes nothing. For the finder alone the tables of
the person's remote catalogs join them (:func:`_remote_tables`): near the page, named, and as fill only where that
catalog is of record. It also counts the readable tables
per namespace. :func:`_offered` reads them as they may go to a model, structure only: ``read_withheld`` runs once over
every candidate before any text is built, so a table kept from AI as a whole is left off, a kept-back column is left
out, and a description naming a kept-back column of any candidate is left out.

:func:`describe` writes the chat's ``## The catalog`` message for a question about which data there is: how many
tables the person may read, each catalog and schema they may see with its description and how many readable tables
it holds, then the tables that may fit the question, each with its accepted description, its columns and the accepted
metrics of its semantic model, by name and description. It is structure only, whatever values may go: never a row
count, a field's examples, a metric's expression or filter, a join, a table of a catalog kept elsewhere or a hub's
row. A catalog's or schema's description goes only for one the person may see and when it names
no kept-back column of any table under the catalogs shown, those they may not read included; a metric goes only when
the person may read it and its name, expression, filter and time column name no such column, and its description
only when it names none. :meth:`CatalogBlock.mark_named` marks ``chosen`` each listed table a reply names by its
qualified name; a listed table the request already sent as a table the chat was just about shares that source, so it
is one source, marked ``offered`` too. The on-device model gets smaller caps.

Every readable table is at least visible by name: under each schema line a ``tables:`` line names the tables in it the
person may read, sorted by name and written as the list of tables writes a name, a table kept back whole left out and
counted, within a per-schema cap of names and an overall cap of characters. Among the candidates a table the question
names comes right after those near it: the more words of its name split at underscores the question holds the earlier,
a whole name before a part of one on a tie (glosslayer's own content words of at least three letters, a plural folded
on both sides: a rule on names, never a list of words). A table only named on a ``tables:`` line that a reply names in
full gets a source of its own from :meth:`CatalogBlock.mark_named`.

The registered flows of this install the person may use are in the message too: a ``flows:`` line under each schema
names them, within caps of their own, and up to a few that may fit the question are listed with the summary of their
description (its first paragraph, ``FlowRegistrationOut.summary``), the tables they read and write and how their last
run went (:func:`_fitting_flows`: a name or summary holding words of the question first, then a flow that reads or
writes a listed table, then one that reads or writes any, then the newest). A summary naming a kept-back column is
neither sent nor allowed to move its flow.
A flow's steps are not read: the catalog keeps a flow's registration, not its file. A reply names a flow by its name
between backticks or quotes (:func:`names_flow`), which marks its source ``chosen``.

The chat's message and the agent's menu list virtual tables too (``candidate_tables(virtual=True)``; the ask finder
keeps to physical tables, which the sandbox can read): marked ``(virtual)`` on a ``tables:`` line and
``(a virtual table)`` where listed with columns, its source marked ``virtual``, and named among the tables its
producer flow writes. Its columns come from other tables, so one whose name is kept back in any table under the
catalogs shown is left out (:func:`_virtual_as_may_go`); never its query or plan.

:func:`agent_menu` gives the canvas agent the few tables a run's request may need that its flow does not read yet,
those named by the request, found by the search or beside the flow's own, each with its catalog id, and none of which
anything is kept from AI.
"""

from __future__ import annotations

import json
import logging
import re
import threading
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field, replace
from typing import Any

from flowfile_core.ai.context.page import (
    _description,
    _name,
    _named,
    _ran,
    _Reader,
    _source,
    dashboard_tiles,
    mark_named_sources,
    names_whole,
    produced_views,
)
from flowfile_core.ai.data_rule import names_any, withheld_for
from flowfile_core.schemas.flow_description import summary_source

logger = logging.getLogger(__name__)

NAME_CHARS = 128
DESCRIPTION_CHARS = 400
METRIC_CHARS = 160
MAX_TABLES = 12
MAX_COLUMNS = 12
WIDE_NAMED_TABLES = 3
MAX_METRICS = 8
MAX_SCHEMAS = 40
LOCAL_MAX_TABLES = 6
LOCAL_MAX_COLUMNS = 6
LOCAL_MAX_METRICS = 3
LOCAL_MAX_SCHEMAS = 12
MAX_NAMES_PER_SCHEMA = 40
MAX_NAME_CHARS = 3_000
LOCAL_MAX_NAMES_PER_SCHEMA = 12
LOCAL_MAX_NAME_CHARS = 700
MAX_FLOWS = 8
LOCAL_MAX_FLOWS = 4
MAX_FLOW_NAMES_PER_SCHEMA = 12
MAX_FLOW_NAME_CHARS = 1_500
LOCAL_MAX_FLOW_NAMES_PER_SCHEMA = 6
LOCAL_MAX_FLOW_NAME_CHARS = 400
MIN_NAME_WORD = 3
_ASKING_WORDS = frozenset({"flow", "workflow", "pipeline", "use", "question", "answer"})
"""Words that ask for a flow and say nothing of its subject, folded; almost every summary holds some of them."""
REMOTE_SECONDS = 3.0
"""How long a menu asked for from this install's own pages waits for a remote catalog's tree."""
KEPT_BACK = "kept back from AI"
_SEARCHED = ["dataset", "field", "metric"]
_METRIC_PARTS = ["description", "expression", "filter", "time_column"]


@dataclass(frozen=True)
class TableSource:
    """A catalog table the person may read, as the route found it. ``source`` names the catalog that keeps it:
    this one's own, or a remote catalog's (``table_sources``), whose id is negative."""

    id: int
    name: str
    qualified_name: str | None
    namespace_id: int | None
    columns: list[tuple[str, str]] = field(default_factory=list)
    virtual: bool = False
    source: str = "local"


@dataclass(frozen=True)
class Near:
    """Where a question was asked from: a schema, a dashboard, or the flow open in the asker's session, whose tables
    the finder lists first."""

    namespace_id: int | None = None
    dashboard_id: int | None = None
    flow_id: int | None = None


def one_line(text: Any, limit: int) -> str:
    """``text`` on one line, cut to ``limit`` characters."""
    line = " ".join(str(text).split())
    return line if len(line) <= limit else line[: limit - 1] + "…"


@dataclass(frozen=True)
class Offered:
    """A table as the menu shows it: its source for the ask, its accepted description when it may go, the columns
    listed (kept-back ones left out, cut to the menu's limit), how many more are not listed, how many are kept back,
    and whether its description was left out for naming a kept-back column."""

    table: TableSource
    description: str | None
    columns: list[tuple[str, str]]
    more: int = 0
    kept: int = 0
    description_kept: bool = False
    near: bool = False


@dataclass
class Candidates:
    """The tables a menu is made from, the ids among them near the question, the place those came from, how many
    readable tables each namespace holds, and those readable tables themselves by namespace id (columns not read).
    ``by_name`` and ``beside``: the ids among the tables placed for a name the question holds, and as another table of
    an open flow's schemas."""

    tables: list[TableSource] = field(default_factory=list)
    near_ids: set[int] = field(default_factory=set)
    place: dict[str, str] | None = None
    counts: dict[int, int] = field(default_factory=dict)
    named: dict[int, list[TableSource]] = field(default_factory=dict)
    by_name: set[int] = field(default_factory=set)
    beside: set[int] = field(default_factory=set)
    # The ids among the tables the search found for the question or for an earlier message.
    searched: set[int] = field(default_factory=set)


def candidate_tables(
    db: Any,
    user: Any,
    question: str,
    *,
    limit: int,
    near: Near | None = None,
    earlier: Sequence[str] = (),
    pinned: Sequence[int] = (),
    virtual: bool = False,
    remote: bool = False,
) -> Candidates:
    """The physical tables kept here (with ``virtual`` the virtual ones too) that ``user`` may read, in one query:
    those ``near`` the question or ``pinned`` by id first, then those ``question`` names (:func:`_name_rank`), then
    those the ledger's search finds for ``question`` and then for each of ``earlier`` (the person's own earlier
    messages, newest first), taking turns with the other tables of the schemas the open flow's Catalog Readers read,
    so neither crowds the other out, then by most recent update, cut at ``limit``; with the ids of those near (the
    first tier only), where they came from, and the readable tables per namespace id, counted and listed. With
    ``remote`` the tables of the person's remote catalogs join them by the same order (:func:`_remote_tables`): near,
    named, and before this install's newest where the remote catalog is of record; never by the search, and neither
    counted nor listed per namespace."""
    from flowfile_core.catalog import CatalogService, SQLAlchemyCatalogRepository
    from flowfile_core.catalog.access import AccessResolver
    from flowfile_core.catalog.repository import tables_kept_here
    from flowfile_core.catalog.validators import format_full_name
    from flowfile_core.database.models import CatalogNamespace, CatalogTable

    access = AccessResolver(db, user)
    kinds = ("physical", "virtual") if virtual else ("physical",)
    query = db.query(
        CatalogTable.id, CatalogTable.name, CatalogTable.namespace_id, CatalogTable.schema_json, CatalogTable.table_type
    ).filter(CatalogTable.table_type.in_(kinds), tables_kept_here())
    if access.restricted:
        query = query.filter(CatalogTable.id.in_(access.accessible_ids("catalog_table")))
    rows = query.order_by(CatalogTable.updated_at.desc(), CatalogTable.id.desc()).all()
    parents = dict(db.query(CatalogNamespace.id, CatalogNamespace.parent_id).all())
    catalog = CatalogService(SQLAlchemyCatalogRepository(db))
    paths = {ns: catalog.resolve_namespace_full_name(ns) for ns in {row.namespace_id for row in rows}}
    by_key = {format_full_name(paths[row.namespace_id], row.name): row for row in rows}
    found = [key for key in _searched(db, user, access, question, 3 * limit) if key in by_key]
    said = [key for text in earlier for key in _searched(db, user, access, text, 3 * limit) if key in by_key]
    first, place, beside = (
        _near_ids(db, user, access, near, rows, parents) if near is not None else (set(), None, set())
    )
    pinned_order = {tid: i for i, tid in enumerate(dict.fromkeys(tid for tid in pinned if tid > 0))}
    words = _question_words(question)
    held = {key: _name_rank(row.name, words) for key, row in by_key.items()}
    theirs, their_near, their_place = _remote_tables(user, near, words, by_key) if remote else ({}, set(), None)
    held |= {key: _name_rank(table.name, words) for key, table in theirs.items()}
    ids = {key: row.id for key, row in by_key.items()} | {key: table.id for key, table in theirs.items()}
    first, place = first | their_near, their_place or place
    keys = list(dict.fromkeys([*found, *said, *theirs, *by_key]))
    turn = {key: 2 * i for i, key in enumerate(dict.fromkeys([*found, *said]))}
    turn |= {key: 2 * i + 1 for i, key in enumerate(k for k in keys if ids[k] in beside)}

    def rank(key: str) -> tuple[int, int, bool]:
        tid = ids[key]
        if tid in first:
            return (0, 0, False)
        if tid in pinned_order:
            return (0, pinned_order[tid] + 1, False)
        if held[key][0]:
            return (1, *held[key])
        return (2, turn[key], False) if key in turn else (3, 0, False)

    keys = sorted(keys, key=rank)[:limit]
    by_name = {ids[k] for k in keys if held[k][0] and ids[k] not in first}
    nearby = {ids[k] for k in keys if ids[k] in beside and not held[k][0]}
    hits = {ids[k] for k in keys if k in found or k in said}
    tables = [
        theirs.get(k)
        or TableSource(
            by_key[k].id,
            by_key[k].name,
            k,
            by_key[k].namespace_id,
            _columns(by_key[k].schema_json),
            by_key[k].table_type == "virtual",
        )
        for k in keys
    ]
    counts: dict[int, int] = {}
    named: dict[int, list[TableSource]] = {}
    for row in rows:
        counts[row.namespace_id] = counts.get(row.namespace_id, 0) + 1
        key = format_full_name(paths[row.namespace_id], row.name)
        named.setdefault(row.namespace_id, []).append(
            TableSource(row.id, row.name, key, row.namespace_id, virtual=row.table_type == "virtual")
        )
    return Candidates(tables, first, place, counts, named, by_name, nearby, hits)


def _remote_tables(
    user: Any, near: Near | None, words: set[str], own: Mapping[str, Any]
) -> tuple[dict[str, TableSource], set[int], dict[str, str] | None]:
    """The tables of the person's remote catalogs that reach a menu, by qualified name: the physical tables their tree
    lists (``table_sources.listed_tree``, read once for the steps of a question) in the schema or catalog ``near``
    names, those the question's ``words`` name, and every one where the remote catalog is of record; with the ids of
    those near and the place they are in. The tree is the remote's answer to the person, so a table they hold no
    grant on, or are closed out of, is not in it. A name ``own``, this install's, holds stays this install's; a
    catalog whose storage this Flowfile cannot read is left out; without a connection to a remote catalog nothing is
    asked. A question from one of this install's own pages, on an install that keeps its own catalog, waits
    ``REMOTE_SECONDS`` for the tree and goes on without it: a remote catalog that does not answer costs a question
    about this install's tables no more than that."""
    from flowfile_core.catalog import table_sources

    user_id = getattr(user, "id", None)
    if table_sources.connection(user_id) is None:
        return {}, set(), None
    ns = near.namespace_id if near is not None else None
    every = not table_sources.local_catalog_offered()
    patient = every or (ns is not None and ns < 0)
    tree = _within(None if patient else REMOTE_SECONDS, lambda: table_sources.listed_tree(user_id)) or []
    found: dict[str, TableSource] = {}
    first: set[int] = set()
    place: dict[str, str] | None = None
    for root in tree:
        for schema in () if root.unavailable_reason else root.children:
            here = ns is not None and ns in (root.id, schema.id)
            for table in schema.tables:
                key = f"{root.name}.{schema.name}.{table.name}"
                if table.table_type != "physical" or key in own:
                    continue
                if not (here or every or _name_rank(table.name, words)[0]):
                    continue
                columns = [(c.name, c.dtype) for c in table.schema_columns]
                found[key] = TableSource(table.id, table.name, key, schema.id, columns, source=root.source)
                if here:
                    first.add(table.id)
                    at = ("catalog", root) if ns == root.id else ("schema", schema)
                    place = {"kind": at[0], "name": at[1].name}
    return found, first, place


def _within(seconds: float | None, read: Callable[[], Any]) -> Any:
    """What ``read`` answers; with ``seconds``, ``None`` when it has not answered by then, and it ends on a thread of
    its own."""
    if seconds is None:
        return read()
    answered: list[Any] = []
    worker = threading.Thread(target=lambda: answered.append(read()), daemon=True)
    worker.start()
    worker.join(seconds)
    return answered[0] if answered else None


_NAME_BREAK = re.compile(r"[\W_]+")


def _folded(word: str) -> str:
    """A word as the name rule compares it: in lower case, a plural folded ("ies" to "y", else one trailing "s")."""
    word = word.lower()
    if len(word) > 3 and word.endswith("ies"):
        return word[:-3] + "y"
    return word[:-1] if word.endswith("s") else word


def _question_words(question: str) -> set[str]:
    """The question's words as the name rule reads them: glosslayer's own content words, folded, each at least
    ``MIN_NAME_WORD`` letters."""
    from glosslayer.search_index import content_tokens

    return {word for word in map(_folded, content_tokens(question)) if len(word) >= MIN_NAME_WORD}


def _name_rank(name: str, words: set[str]) -> tuple[int, bool]:
    """How the question's ``words`` name a table, as a sort key: minus how many words of the name, split at
    anything that is no letter or digit (``order_lines``, ``liquor-sales``, ``big excel``) and folded as the
    question's are (each at least ``MIN_NAME_WORD`` letters), are among them, so a name holding more of the question
    comes first, then whether some word of the name is not, so on a tie a whole name comes before a part of one. The
    first is 0 when the question holds no word of the name."""
    parts = {part for part in map(_folded, _NAME_BREAK.split(name)) if len(part) >= MIN_NAME_WORD}
    held = len(parts & words)
    return (-held, held < len(parts))


def _near_ids(
    db: Any, user: Any, access: Any, near: Near, rows: list[Any], parents: dict[int, int | None]
) -> tuple[set[int], dict[str, str] | None, set[int]]:
    """The ids among ``rows`` near the question: the tables of the schema ``near`` names (of its schemas, for a
    catalog) when the person may see it, the tables the chart, KPI and table tiles of its dashboard read, each read
    as the person, and the tables their open flow reads; none for what they may not read, what is gone or a stored
    layout that no longer reads. With them the first place that gave any, as ``{kind, name}``, and the ids among
    ``rows`` of the other tables in the schemas of the tables the open flow reads, the second tier."""
    from flowfile_core.catalog import CatalogError, CatalogService, SQLAlchemyCatalogRepository
    from flowfile_core.database.models import CatalogNamespace

    ids: set[int] = set()
    beside: set[int] = set()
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
        flow_read, kind, name = _flow_ids(db, user, near.flow_id, rows)
        add(flow_read, kind, name)
        schemas = {r.namespace_id for r in rows if r.id in flow_read}
        beside = {r.id for r in rows if r.namespace_id in schemas}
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
    return ids, (places[0] if places else None), beside - ids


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


def _offered(
    db: Any,
    user: Any,
    tables: list[TableSource],
    columns: int,
    near_ids: set[int] | frozenset[int] = frozenset(),
    withheld: Any = None,
    *,
    wide_ids: set[int] | frozenset[int] = frozenset(),
    wide_columns: int | None = None,
) -> list[Offered]:
    from flowfile_core.catalog.semantic.confidentiality import read_withheld

    if withheld is None:
        withheld = read_withheld(db, [t.id for t in tables], getattr(user, "id", None))
    shown = [t for t in tables if not withheld.whole_table(t.id)]
    kept = {t.id: withheld.names(t.id, [n for n, _ in t.columns]) for t in tables}
    every = list(dict.fromkeys(name for names in kept.values() for name in names))
    descriptions = _descriptions(db, user, shown)
    out = []
    for t in shown:
        listed = [(n, d) for n, d in t.columns if n not in kept[t.id]]
        limit = wide_columns if wide_columns is not None and t.id in wide_ids else columns
        text = descriptions.get(t.id)
        named = text is not None and names_any(text, every)
        described = one_line(text, DESCRIPTION_CHARS) if text is not None and not named else None
        more = max(len(listed) - limit, 0)
        out.append(Offered(t, described, listed[:limit], more, len(kept[t.id]), named, t.id in near_ids))
    return out


def _descriptions(db: Any, user: Any, tables: list[TableSource]) -> dict[int, str]:
    """Each table's accepted description, by table id; none when the ledger cannot be read. A remote catalog's table
    has the one its schema's facts hold for the person (``remote.descriptions``)."""
    from flowfile_core.catalog.access import AccessResolver
    from flowfile_core.catalog.semantic import host, remote
    from flowfile_core.catalog.semantic.service import SemanticModelService

    theirs = [t.id for t in tables if t.source != "local"]
    told = remote.descriptions(getattr(user, "id", None), theirs) if theirs else {}
    keyed = {t.qualified_name: t.id for t in tables if t.source == "local" and host.is_keyable(t.qualified_name)}
    if not keyed:
        return told
    try:
        from glosslayer.ids import SubjectId

        view = SemanticModelService(db, user, AccessResolver(db, user)).view
        subjects = {str(SubjectId.for_dataset(key)): table_id for key, table_id in keyed.items()}
        found = view.current_many(list(subjects), attributes=["description"])
    except Exception:  # noqa: BLE001
        logger.warning("assistant find: the tables' descriptions were not read", exc_info=True)
        return told
    texts = {table_id: (found.get(subject) or {}).get("description") for subject, table_id in subjects.items()}
    return {table_id: text for table_id, text in texts.items() if isinstance(text, str) and text.strip()} | told


@dataclass
class CatalogBlock:
    """The ``## The catalog`` message and what it sent: one ``Sent`` source per listed table, the facts counted
    (``descriptions``, ``metrics`` by name, ``kept_back``) and where it looked first for tables. ``names_only``: the
    tables named on a ``tables:`` line and not listed with their columns, none the request already sent."""

    text: str
    sources: list[dict[str, Any]] = field(default_factory=list)
    facts: dict[str, Any] = field(default_factory=dict)
    looked_first: dict[str, str] | None = None
    names_only: list[TableSource] = field(default_factory=list)
    # The flows named on a ``flows:`` line and not listed with what they read and write: (registration id, name).
    flow_names_only: list[tuple[int, str]] = field(default_factory=list)

    def mark_named(self, text: str) -> list[dict[str, Any]]:
        """Mark ``chosen`` each listed table ``text`` names by its qualified name as a whole name, never as the start
        of a longer one: ``shop.sales.orders`` is not named by ``shop.sales.orders_by_day``. Each table of
        ``names_only`` it names so gets a source of its own, ``offered`` and ``chosen`` with its catalog ``id`` and no
        column sent; those are added to ``sources`` and answered, for the caller to add to what was sent. A flow is
        named by its name between backticks or quotes (:func:`names_flow`): a listed one is marked ``chosen``, one
        of ``flow_names_only`` gets a source of its own the same way."""
        from flowfile_core.ai.chart_routes import table_source

        mark_named_sources([s for s in self.sources if s.get("kind") != "flow"], text, "chosen")
        for source in self.sources:
            if source.get("kind") == "flow" and names_flow(source["name"], text):
                source["chosen"] = True
        named = [t for t in self.names_only if t.qualified_name and names_whole(t.qualified_name, text)]
        self.names_only = [t for t in self.names_only if t not in named]
        added = [
            {
                **table_source(t.qualified_name or t.name, 0, 0),
                "offered": True,
                "chosen": True,
                "id": t.id,
                **({"virtual": True} if t.virtual else {}),
            }
            for t in named
        ]
        flows = [entry for entry in self.flow_names_only if names_flow(entry[1], text)]
        self.flow_names_only = [entry for entry in self.flow_names_only if entry not in flows]
        added += [{**_source(name, "flow"), "offered": True, "chosen": True, "id": flow_id} for flow_id, name in flows]
        self.sources += added
        return added


def names_flow(name: str, text: str) -> bool:
    """Whether ``text`` names the flow ``name``: its name between backticks or quotes, as the catalog's rule file has
    a reply write it. A flow's name is free text, so a bare match would take any reply using its words."""
    return bool(name) and re.search(rf"[`\"“]{re.escape(name)}[`\"”]", text) is not None


@dataclass
class _Overview:
    lines: list[str]
    kept: Any
    catalogs: int
    schemas: int
    kept_back: int
    named: list[TableSource] = field(default_factory=list)
    # The flows a ``flows:`` line named, as (registration id, name as written).
    flows: list[tuple[int, str]] = field(default_factory=list)


@dataclass
class _Metrics:
    by_table: dict[int, tuple[list[str], int]] = field(default_factory=dict)
    names: list[str] = field(default_factory=list)
    kept_back: int = 0


def _plural(count: int, word: str) -> str:
    return f"{count:,} {word}{'' if count == 1 else 's'}"


def _text(value: Any) -> str:
    """A fact's value as the text a column name is looked for in: a mapping's or a list's values joined."""
    if isinstance(value, dict):
        return " ".join(_text(v) for v in value.values())
    if isinstance(value, list | tuple):
        return " ".join(_text(v) for v in value)
    return "" if value is None else str(value)


def _overview(
    reader: _Reader,
    counts: dict[int, int],
    cap: int,
    named: Mapping[int, list[TableSource]],
    withheld: Any,
    names_cap: tuple[int, int],
    flows: Mapping[int, list[Any]] | None = None,
    flow_names_cap: tuple[int, int] = (MAX_FLOW_NAMES_PER_SCHEMA, MAX_FLOW_NAME_CHARS),
) -> _Overview:
    """Each catalog the person may see, reads a table in or sees a schema of (as the catalog tree keeps it), those
    holding readable tables first: a line for the catalog, one per schema holding readable tables with how many (most
    first), and one naming the schemas they may see that hold none, at most ``cap`` schemas in all. Catalogs kept
    elsewhere and their schemas are left out. A description goes only for a namespace the person may see, when it
    names no kept-back column of any table under the catalogs shown, those they may not read included
    (:meth:`_Reader.kept`, one ``withheld_for`` call); a metric is checked against the same names.

    Under the line of a namespace holding readable tables (``named``) a ``tables:`` line names them, sorted by name,
    each as the list of tables writes a table's name, a virtual one followed by ``(virtual)``, those ``withheld``
    keeps back whole left out, at most
    ``names_cap[0]`` per namespace and ``names_cap[1]`` characters in all, then how many more.

    ``flows``: the registered flows the person may use, by namespace id. A namespace holding any is shown with how
    many, and a ``flows:`` line names them in quotes, sorted by name, each kept-back column name in a name masked,
    within ``flow_names_cap`` (per namespace, characters in all). The tables they read and write are checked for
    kept-back names with the tables under the catalogs shown."""
    from flowfile_core.database.models import CatalogNamespace, CatalogTable

    db = reader.db
    namespaces = (
        db.query(CatalogNamespace)
        .filter(CatalogNamespace.kept_elsewhere.is_(False))
        .order_by(CatalogNamespace.id)
        .all()
    )
    children: dict[int, list[Any]] = {}
    for ns in namespaces:
        if ns.parent_id is not None:
            children.setdefault(ns.parent_id, []).append(ns)

    flows = flows or {}

    def held(ns: Any) -> int:
        return counts.get(ns.id, 0)

    def flows_in(ns: Any) -> list[Any]:
        return flows.get(ns.id, [])

    shown: list[tuple[Any, list[Any], int]] = []
    for cat in namespaces:
        if cat.level != 0:
            continue
        schemas = [s for s in children.get(cat.id, []) if held(s) or flows_in(s) or reader.may_see_namespace(s.id)]
        total = held(cat) + sum(held(s) for s in schemas)
        if total or schemas or flows_in(cat) or reader.may_see_namespace(cat.id):
            shown.append((cat, schemas, total))
    shown.sort(key=lambda entry: entry[2] == 0)
    under = [ns.id for cat, _schemas, _total in shown for ns in (cat, *children.get(cat.id, []))]
    ids = [row[0] for row in db.query(CatalogTable.id).filter(CatalogTable.namespace_id.in_(under))] if under else []
    lineage = [t.id for here in flows.values() for f in here for t in (*f.tables_read, *f.tables_produced)]
    kept = reader.kept([*ids, *lineage])
    left_out = 0

    def described(ns: Any) -> str:
        nonlocal left_out
        if not reader.may_see_namespace(ns.id):
            return ""
        text = _description(ns.description, kept)
        if text is None:
            left_out += 1 if (ns.description or "").strip() else 0
            return ""
        return f": {text}"

    per_namespace, room = names_cap
    written: list[TableSource] = []

    def shown_name(t: TableSource) -> str:
        return f"{t.name} (virtual)" if t.virtual else t.name

    def names(ns: Any) -> list[str]:
        nonlocal room
        tables = sorted(
            (t for t in named.get(ns.id, []) if not withheld.whole_table(t.id)), key=lambda t: t.name.casefold()
        )
        if not tables:
            return []
        said: list[TableSource] = []
        for t in tables[:per_namespace]:
            if len(shown_name(t)) + 2 > room:
                break
            room -= len(shown_name(t)) + 2
            said.append(t)
        written.extend(said)
        more = [f"… ({len(tables) - len(said)} more)"] if len(tables) > len(said) else []
        return ["  tables: " + ", ".join([*(shown_name(t) for t in said), *more])]

    flows_per_namespace, flow_room = flow_names_cap
    flows_written: list[tuple[int, str]] = []

    def flow_names(ns: Any) -> list[str]:
        nonlocal flow_room
        here = sorted(flows_in(ns), key=lambda f: f.name.casefold())
        if not here:
            return []
        said: list[tuple[int, str]] = []
        for f in here[:flows_per_namespace]:
            name = one_line(_name(f.name, kept), NAME_CHARS)
            if len(name) + 4 > flow_room:
                break
            flow_room -= len(name) + 4
            said.append((f.id, name))
        flows_written.extend(said)
        more = [f"… ({len(here) - len(said)} more)"] if len(here) > len(said) else []
        return ["  flows: " + ", ".join([*(f'"{name}"' for _id, name in said), *more])]

    def holds(ns: Any) -> str:
        parts = [_plural(held(ns), "table")] if held(ns) else []
        return ", ".join([*parts, *([_plural(len(flows_in(ns)), "flow")] if flows_in(ns) else [])])

    lines: list[str] = []
    listed = hidden = 0
    for cat, schemas, _total in shown:
        lines.append(f"Catalog {cat.name}{described(cat)}")
        lines += names(cat)
        lines += flow_names(cat)
        empty: list[str] = []
        for schema in sorted(schemas, key=lambda s: (-held(s), -len(flows_in(s)), s.name.casefold())):
            if listed >= cap:
                hidden += 1
                continue
            listed += 1
            if held(schema) or flows_in(schema):
                lines.append(f"- {schema.name} ({holds(schema)}){described(schema)}")
                lines += names(schema)
                lines += flow_names(schema)
            else:
                empty.append(schema.name)
        if empty:
            lines.append(f"- No tables in its schema{'' if len(empty) == 1 else 's'} {', '.join(empty)}.")
    if hidden:
        lines.append(f"{_plural(hidden, 'more schema')} not listed.")
    holding = sum(1 for _cat, schemas, _total in shown for schema in schemas if held(schema))
    return _Overview(lines, kept, sum(1 for entry in shown if entry[2]), holding, left_out, written, flows_written)


def _registered_flows(reader: _Reader) -> list[Any]:
    """The registered flows of this install the person may use, as the catalog lists them to them, each with the
    virtual tables it produces among those it writes; none when the listing cannot be read, so the tables still
    go."""
    try:
        flows = reader.service.list_flows(reader.user_id)
    except Exception:  # noqa: BLE001
        logger.warning("the registered flows were not read for the catalog block", exc_info=True)
        return []
    flows = [f for f in flows if f.id > 0 and getattr(f, "source", "local") == "local"]
    try:
        views = produced_views(reader.db, [f.id for f in flows])
    except Exception:  # noqa: BLE001
        logger.warning("the virtual tables of the registered flows were not read", exc_info=True)
        views = {}
    return [
        f.model_copy(update={"tables_produced": [*f.tables_produced, *views[f.id]]}) if f.id in views else f
        for f in flows
    ]


def _virtual_as_may_go(o: Offered, kept: Any) -> Offered:
    """A listed virtual table as it may go. Its columns come from other tables, so one whose name is kept back in
    any table under the catalogs shown (``kept``) is left out and counted; when those names could not all be read,
    none of its columns goes."""
    if not o.table.virtual:
        return o
    if not kept.complete:
        return replace(o, columns=[], more=0, kept=o.kept + len(o.columns) + o.more)
    listed = [(n, d) for n, d in o.columns if n not in kept.names]
    return replace(o, columns=listed, kept=o.kept + len(o.columns) - len(listed))


def _fitting_flows(
    flows: list[Any], words: set[str], listed: set[int], cap: int, summaries: Mapping[int, str | None] | None = None
) -> list[Any]:
    """At most ``cap`` of ``flows`` for a question holding ``words``. The more of the words a flow's name and its
    summary hold between them the earlier, on a tie the one whose name holds more (:func:`_name_rank`); then a flow
    that reads or writes one of the ``listed`` tables, then one that reads or writes any table, then the rest; the
    most recently changed first within each. ``summaries``: each summary as it may go, by flow id, so one kept from
    AI moves nothing. The words that only ask for a flow (:data:`_ASKING_WORDS`) count when there are no others."""
    summaries = summaries or {}
    subject = words - _ASKING_WORDS or words

    def rank(flow: Any) -> tuple[int, int, bool, int]:
        text = f"{flow.name} {summaries.get(flow.id) or ''}"
        held = subject.intersection(map(_folded, _NAME_BREAK.split(text)))
        named, partly = _name_rank(flow.name, words) if held else (0, False)
        touched = {t.id for t in (*flow.tables_read, *flow.tables_produced)}
        return (-len(held), named, named < 0 and partly, 0 if touched & listed else 1 if touched else 2)

    newest = sorted(flows, key=lambda f: (f.updated_at, f.id), reverse=True)
    return sorted(newest, key=rank)[:cap]


def _summary(flow: Any, kept: Any) -> str | None:
    """A flow's summary as it may go. It is read as written too: the plain one has lost the underscores of a kept-back
    ``__salary__``, taken for Markdown's."""
    return _description(flow.summary, kept) if _description(summary_source(flow.description), kept) else None


def _flow_lines(reader: _Reader, flow: Any, kept: Any, summary: str | None) -> tuple[str, list[str]]:
    """A registered flow as the catalog block lists it: its name as written, and its lines, its ``summary`` and the
    tables it reads and writes each as the person reads them (:func:`flowfile_core.ai.context.page._named`)."""
    name = one_line(_name(flow.name, kept), NAME_CHARS)
    where = reader.schema_path(flow.namespace_id)
    head = f'- "{name}"' + (f" in {where}" if where else "")
    if summary:
        head += f": {summary}"
    return name, [
        head,
        f"  reads: {_named(reader, [t.id for t in flow.tables_read])}",
        f"  writes: {_named(reader, [t.id for t in flow.tables_produced])}",
        f"  last run: {_ran(flow.last_run_at, flow.last_run_success, flow.last_run_cancelled)}",
    ]


def _listed_metrics(reader: _Reader, offered: list[Offered], kept: Any, cap: int) -> _Metrics:
    """The accepted metrics of the listed tables, one ``find`` per schema among them: per table at most ``cap`` as
    ``name: description``, sorted by name, with how many more; the names sent; and how many metrics and descriptions
    were left out for naming a kept-back column. A metric another table's or the namespace's, or one the person may
    not read, is no listed table's. A remote catalog's schema is read from its facts (``remote.service_for``)."""
    from flowfile_core.catalog.semantic import host, remote
    from flowfile_core.catalog.semantic.service import ACCEPTED, SemanticModelService
    from flowfile_core.database.models import CatalogNamespace

    out = _Metrics()
    keys = {o.table.qualified_name: o.table.id for o in offered if o.table.qualified_name}
    if not keys:
        return out
    local = SemanticModelService(reader.db, reader.user, reader.access)
    found: dict[str, dict[str, Any]] = {}
    readers: dict[str, Any] = {}
    for namespace_id in sorted({o.table.namespace_id for o in offered if o.table.namespace_id is not None}):
        try:
            if remote.is_remote_schema(namespace_id):
                service = remote.service_for(reader.db, reader.user, namespace_id)
                _ns, path = service.namespace(namespace_id)
            else:
                service, namespace = local, reader.db.get(CatalogNamespace, namespace_id)
                if namespace is None:
                    continue
                path = host.namespace_path(namespace, reader.db)
            with service.reading():
                rows = service.view.find(namespace=path, kind="metric", statuses=[ACCEPTED], attributes=_METRIC_PARTS)
        except Exception:  # noqa: BLE001
            logger.warning("the metrics of namespace %s were not read", namespace_id, exc_info=True)
            continue
        for fact in rows:
            if not getattr(fact, "redacted", False):
                found.setdefault(fact.subject, {})[fact.attribute] = fact.value
                readers[fact.subject] = service
    if not found:
        return out
    from glosslayer.ids import SubjectId

    per_table: dict[int, list[tuple[str, str]]] = {}
    for subject, parts in found.items():
        sid = SubjectId.parse(subject)
        table_id = keys.get(sid.dataset or "")
        if table_id is None or not sid.name or not readers[subject].may_read(subject):
            continue
        named = [sid.name, *(_text(parts.get(part)) for part in ("expression", "filter", "time_column"))]
        if not kept.complete or any(names_any(text, kept.names) for text in named if text):
            out.kept_back += 1
            continue
        said = one_line(sid.name, NAME_CHARS)
        text = parts.get("description")
        if isinstance(text, str) and text.strip():
            shown = _description(text, kept)
            if shown is None:
                out.kept_back += 1
            else:
                said += f": {one_line(shown, METRIC_CHARS)}"
        per_table.setdefault(table_id, []).append((sid.name, said))
    for o in offered:
        metrics = sorted(per_table.get(o.table.id, []), key=lambda m: m[0].casefold())
        if metrics:
            out.by_table[o.table.id] = ([said for _name, said in metrics[:cap]], max(len(metrics) - cap, 0))
            out.names += [name for name, _said in metrics[:cap]]
    return out


def _how_chosen(place: dict[str, str] | None, kept: Any) -> str:
    """How the listed tables were chosen, the place looked at first named; a flow's or dashboard's name masked."""
    rest = "those the semantic model's search finds, then the newest"
    if place is None:
        return "those the semantic model's search finds first, then the newest"
    name = place["name"] if place["kind"] in ("schema", "catalog") else _name(place["name"], kept)
    first = {
        "schema": f"those in the schema {name}",
        "catalog": f"those in the catalog {name}",
        "flow": f'those the open flow "{name}" reads',
        "dashboard": f'those on the dashboard "{name}"',
    }.get(place["kind"], f"those near {name}")
    return f"{first} first, then {rest}"


def describe(
    db: Any,
    user: Any,
    question: str,
    *,
    near: Near | None,
    local: bool,
    earlier: Sequence[str] = (),
    sent_tables: Mapping[int, dict[str, Any]] | None = None,
) -> CatalogBlock:
    """The ``## The catalog`` message for ``question`` (the newest user turn), read as ``user`` on ``db``, the tables
    ``near`` first, then those the search finds for the question and for ``earlier`` (the person's own earlier
    messages, newest first), with the on-device caps when ``local``. For a non-local model, the first
    ``WIDE_NAMED_TABLES`` listed tables whose name holds a word of the question, a table near the question included,
    keep up to ``AGENT_MAX_COLUMNS`` columns while every other table keeps ``MAX_COLUMNS``: the table a question
    names is the one whose fields are asked for next. ``sent_tables``: the sources of the tables the
    chat was just about that this request already sent, by catalog id; a listed table among them shares that entry,
    marked ``offered`` (and ``near``) as every listed table is, so the reply's marks land on one source and the tables
    looked through count it, and its description is not counted again. What is kept from AI is read once for every
    readable table, for the tables listed and the ``tables:`` lines; every readable table kept back whole is counted
    in the line that says so."""
    from flowfile_core.ai.chart_routes import table_source
    from flowfile_core.catalog.semantic.service import maybe_sync

    sent_tables = sent_tables or {}
    tables, columns, metrics, schemas = (
        (LOCAL_MAX_TABLES, LOCAL_MAX_COLUMNS, LOCAL_MAX_METRICS, LOCAL_MAX_SCHEMAS)
        if local
        else (MAX_TABLES, MAX_COLUMNS, MAX_METRICS, MAX_SCHEMAS)
    )
    names_cap = (LOCAL_MAX_NAMES_PER_SCHEMA, LOCAL_MAX_NAME_CHARS) if local else (MAX_NAMES_PER_SCHEMA, MAX_NAME_CHARS)
    maybe_sync()
    found = candidate_tables(db, user, question, limit=tables, near=near, earlier=earlier, virtual=True)
    readable = [t.id for listed_here in found.named.values() for t in listed_here]
    virtual = sum(1 for listed_here in found.named.values() for t in listed_here if t.virtual)
    withheld = withheld_for(db, readable, getattr(user, "id", None))
    words = _question_words(question)
    named = [t for t in found.tables if _name_rank(t.name, words)[0] and not withheld.whole_table(t.id)]
    wide_ids = set() if local else {t.id for t in named[:WIDE_NAMED_TABLES]}
    offered = _offered(
        db,
        user,
        found.tables,
        columns,
        found.near_ids,
        withheld,
        wide_ids=wide_ids,
        wide_columns=AGENT_MAX_COLUMNS,
    )
    reader = _Reader(db, user, values=False)
    flows = _registered_flows(reader)
    flows_by_namespace: dict[int, list[Any]] = {}
    for flow in flows:
        if flow.namespace_id is not None:
            flows_by_namespace.setdefault(flow.namespace_id, []).append(flow)
    flow_names_cap = (
        (LOCAL_MAX_FLOW_NAMES_PER_SCHEMA, LOCAL_MAX_FLOW_NAME_CHARS)
        if local
        else (MAX_FLOW_NAMES_PER_SCHEMA, MAX_FLOW_NAME_CHARS)
    )
    overview = _overview(
        reader, found.counts, schemas, found.named, withheld, names_cap, flows_by_namespace, flow_names_cap
    )
    offered = [_virtual_as_may_go(o, overview.kept) for o in offered]
    listed = _listed_metrics(reader, offered, overview.kept, metrics)
    total = sum(found.counts.values())
    place = found.place if any(o.near for o in offered) else None

    lines = ["## The catalog", ""]
    if total:
        within = f" in {_plural(overview.schemas, 'schema')} of {_plural(overview.catalogs, 'catalog')}"
        within = within if overview.catalogs and overview.schemas else ""
        lines.append(
            f"What this person may read: {_plural(total, 'table')}{within}. Names, column types, descriptions and "
            "metrics only: no row counts and no values."
        )
    else:
        lines.append("This person may read no tables in the catalog.")
    if virtual:
        lines.append(
            f"Virtual tables among them: {virtual:,}, each marked (virtual). A virtual table stores no rows: its rows "
            "are worked out from its flow or query when it is read. The mark is not part of its name."
        )
    if flows:
        lines.append(
            f'Registered flows they may use: {len(flows):,}. A flow holds steps, not rows; a "flows:" line under '
            "its schema names it."
        )
    if overview.lines:
        lines += ["", *overview.lines]
    if offered:
        how = _how_chosen(place, overview.kept)
        if any(o.table.id in found.by_name for o in offered):
            how += "; a table whose name holds words of the question comes before those the search finds"
        if any(o.table.id in found.beside for o in offered):
            how += "; the other tables of the schemas the open flow reads take turns with those the search finds"
        lines += ["", f"Tables that may fit the question ({len(offered)} of {total}: {how}):"]
    sources = []
    for o in offered:
        name = o.table.qualified_name or o.table.name
        head = f"- {name} (a virtual table)" if o.table.virtual else f"- {name}"
        lines.append(f"{head}: {o.description}" if o.description else head)
        shown = ", ".join(f"{one_line(n, NAME_CHARS)} ({d})" for n, d in o.columns)
        more = f", … ({o.more} more)" if o.more else ""
        lines.append(f"  columns: {shown}{more}" if shown else "  columns: none listed")
        if o.kept:
            lines.append(f"  {_plural(o.kept, 'column')} {KEPT_BACK}.")
        said, more_metrics = listed.by_table.get(o.table.id, ([], 0))
        if said:
            lines.append("  metrics: " + "; ".join(said) + (f"; … ({more_metrics} more)" if more_metrics else ""))
        marks = {"offered": True, "near": True} if o.near else {"offered": True}
        if o.table.virtual:
            marks["virtual"] = True
        if o.table.id in sent_tables:
            sent_tables[o.table.id].update(marks)
            sources.append(sent_tables[o.table.id])
            continue
        sources.append({**table_source(name, len(o.columns), o.kept), **marks, "id": o.table.id})
    whole = sum(1 for table_id in readable if withheld.whole_table(table_id))
    if whole:
        lines.append(f"{_plural(whole, 'more table')} {'is' if whole == 1 else 'are'} {KEPT_BACK} and not listed.")
    summaries = {flow.id: _summary(flow, overview.kept) for flow in flows}
    most = LOCAL_MAX_FLOWS if local else MAX_FLOWS
    fitting = _fitting_flows(flows, words, {o.table.id for o in offered}, most, summaries)
    if fitting:
        lines += [
            "",
            f"Flows that may fit the question ({len(fitting)} of {len(flows)}: those whose name or description holds "
            "words of the question first, then those that read or write the tables listed above, then the newest):",
        ]
    detailed_flows: set[int] = set()
    for flow in fitting:
        name, flow_text = _flow_lines(reader, flow, overview.kept, summaries[flow.id])
        lines += flow_text
        detailed_flows.add(flow.id)
        sources.append({**_source(name, "flow"), "offered": True, "id": flow.id})
    facts = {
        "descriptions": sum(1 for o in offered if o.description and o.table.id not in sent_tables),
        "metrics": listed.names,
        "kept_back": sum(1 for o in offered if o.description_kept) + overview.kept_back + listed.kept_back,
    }
    detailed = {o.table.id for o in offered}
    return CatalogBlock(
        text="\n".join(lines).strip(),
        sources=sources,
        facts={key: value for key, value in facts.items() if value},
        looked_first=place,
        names_only=[t for t in overview.named if t.id not in detailed and t.id not in sent_tables],
        flow_names_only=[entry for entry in overview.flows if entry[0] not in detailed_flows],
    )


AGENT_MAX_TABLES = 6
AGENT_MAX_COLUMNS = 40
AGENT_CANDIDATES = 24
AGENT_MENU_HEADING = "## Catalog tables you can add"
_MENU_NO_ROWS = "Names and column types only; no rows were read."
_MENU_SAMPLED = (
    "Sample values are shown for the pinned tables this request starts from; no rows were read from any other table."
)
_MENU_READ = (
    "To use one, add a Read from Catalog step: call flowfile.graph.add_catalog_reader with the settings "
    '{"catalog_table_id": <its id>} and nothing else. The step has no input'
)
_MENU_WHEN_FLOW_HAS_STEPS = (
    " Add one only when the request needs data this flow does not hold. A request to change, clean, convert or check "
    "columns the flow already has is done with steps on the flow's own nodes: never read another table in their "
    "place, also not one that looks like a finished version of the flow's data, and never add a table only to look "
    "at its columns, since every step you add stays in the flow."
)


def _menu_intro(sampled: bool, flow_has_steps: bool) -> str:
    """The sentences that open the agent's table list: what the tables are to this flow, what was read of them and
    how one is added. A flow with steps is told when another table is wanted at all; an empty one that the table is
    where it starts."""
    rows = _MENU_SAMPLED if sampled else _MENU_NO_ROWS
    if flow_has_steps:
        return (
            f"These tables of the catalog are not read by this flow yet and may fit the request. {rows} {_MENU_READ}; "
            f"to combine it with the flow, add a join that takes it as the right input.{_MENU_WHEN_FLOW_HAS_STEPS}"
        )
    return (
        f"This flow reads no data yet. These tables of the catalog are what the request starts from. {rows} "
        f"{_MENU_READ}: it is the step the rest of the flow reads from. Add only the tables the request needs, never "
        "one only to look at its columns, since every step you add stays in the flow."
    )


def _names_in_full(table: TableSource, text: str) -> bool:
    """Whether ``text`` (in lower case) names ``table`` itself, by its full name or its own name as a whole name."""
    return any(names_whole(name.lower(), text) for name in (table.qualified_name, table.name) if name)


def _pinned_table_samples(
    table_id: int, user_id: int | None, columns: list[tuple[str, str]]
) -> tuple[dict[str, list[str]], int]:
    """Scrubbed sample values per listed column for a pinned catalog table, and how many rows were sampled."""
    from flowfile_core.ai.context.builder import CONTEXT_SAMPLE_ROWS, _stringify
    from flowfile_core.ai.context.catalog_samples import table_preview_rows
    from flowfile_core.ai.safety import FlowSafetyConfig, prepare_samples

    raw_rows = table_preview_rows(table_id, user_id, CONTEXT_SAMPLE_ROWS, checked=True)
    if not raw_rows:
        return {}, 0
    scrubbed = prepare_samples(raw_rows, FlowSafetyConfig(sample_mode="regex", sample_row_count=CONTEXT_SAMPLE_ROWS))
    if not scrubbed:
        return {}, 0
    samples: dict[str, list[str]] = {}
    for col_name, _ in columns:
        vals = [_stringify(row.get(col_name)) for row in scrubbed if col_name in row]
        if vals:
            samples[col_name] = vals
    return samples, max((len(vs) for vs in samples.values()), default=0)


@dataclass
class AgentMenu:
    """The catalog tables an agent run may add: the planner's section (``text``, empty when none fits) and each table
    as the one-call path and the record read it (``id``, ``name``, ``qualified_name``, ``schema`` (its schema's full
    name), ``columns`` as ``[name, type]`` pairs, ``more`` (columns not listed) and ``description``)."""

    text: str = ""
    tables: list[dict[str, Any]] = field(default_factory=list)


def agent_menu(
    db: Any,
    user: Any,
    question: str,
    *,
    flow_id: int,
    kept: Sequence[str] = (),
    table_ids: Sequence[int] = (),
    send_values: bool = False,
    named_only: bool = False,
) -> AgentMenu:
    """The few catalog tables that may fit an agent run's ``question`` on the flow ``flow_id`` open in ``user``'s
    session: up to ``AGENT_MAX_TABLES`` of :func:`candidate_tables`' tables kept here (physical and virtual) that the
    person may read, in one order of priority. The tables in ``table_ids`` (attached to the request, or carried over
    from the conversation) and the tables the question names itself, by full name or by their own name as a whole
    name, are the sources the request is known to be about: when there is any, only those are listed and nothing
    is searched for. Only when the source is unknown the list is found: the tables a word of the question names,
    those the search finds and those in a schema of a table the flow reads, never the newest tables that fill the
    rest; with ``named_only`` (a run on a flow that already has steps) only the first of these, since a request to
    change a step gets no table the search found for a column's name and no sibling of the flow's own tables, which
    it could only add by mistake. The list's opening says what the tables are to the flow: where a flow with no step
    starts, or for a flow with steps when another table is wanted at all (:func:`_menu_intro`).
    Left out: the tables the flow reads already, every table of which the semantic model keeps anything from
    AI (``read_withheld``, failing closed; for a virtual table also its upstream source tables and any kept-back
    column name of a local table via :func:`~flowfile_core.ai.data_rule.virtual_tables_withheld`), and every table
    holding a column named like one of ``kept`` (the flow's own kept-back names); a description naming one of those is
    left out. Names, column types (up to ``AGENT_MAX_COLUMNS`` for a table named in ``table_ids``, ``MAX_COLUMNS`` for
    any other, so the list stays within what the one-call path can send) and accepted descriptions; when
    ``send_values`` holds (and the server allows values and nothing of the flow is kept back), physical tables pinned
    by ``table_ids`` also carry a few scrubbed sample values per column, cached per table version and time-bounded,
    never any virtual table or other offered table."""
    from flowfile_core.ai import data_rule
    from flowfile_core.ai.context.builder import _PLAIN_COLUMN_NAME_RE, QUOTED_NAMES_NOTE
    from flowfile_core.ai.feature_flag import send_data_allowed
    from flowfile_core.catalog.semantic.service import maybe_sync

    maybe_sync()
    pinned = [tid for tid in dict.fromkeys(table_ids) if tid > 0]
    found = candidate_tables(
        db, user, question, limit=AGENT_CANDIDATES, near=Near(flow_id=flow_id), pinned=pinned, virtual=True
    )
    asked = question.lower()
    # a table in ``table_ids`` that is gone, or no longer the person's to read, is no known source
    fitting = {t.id for t in found.tables if t.id in pinned or _names_in_full(t, asked)}
    if not fitting:
        fitting = set(found.by_name) if named_only else found.by_name | found.beside | found.searched
    tables = [t for t in found.tables if t.id in fitting and t.id not in found.near_ids]
    withheld = withheld_for(db, [t.id for t in tables], getattr(user, "id", None))
    virtual_ids = [t.id for t in tables if t.virtual]
    local_kept: tuple[frozenset[str], bool] = (
        data_rule.all_local_kept_names(db) if virtual_ids else (frozenset(), True)
    )
    blocked_virtual = (
        data_rule.virtual_tables_withheld(db, virtual_ids, local_kept=local_kept) if virtual_ids else set()
    )
    kept_names = set(kept)
    tables = [
        t
        for t in tables
        if not withheld.whole_table(t.id)
        and not withheld.columns.get(t.id)
        and t.id not in blocked_virtual
        and not kept_names & {name for name, _ in t.columns}
    ]
    listed, named = tables[:AGENT_MAX_TABLES], set(pinned)
    offered = [
        *_offered(db, user, [t for t in listed if t.id in named], AGENT_MAX_COLUMNS, withheld=withheld),
        *_offered(db, user, [t for t in listed if t.id not in named], MAX_COLUMNS, withheld=withheld),
    ]
    if not offered:
        return AgentMenu()
    may_sample = send_values and send_data_allowed() and not kept_names
    user_id = getattr(user, "id", None)
    samples_by_table: dict[int, tuple[dict[str, list[str]], int]] = {}
    if may_sample:
        for o in offered:
            if o.table.id in named and not o.table.virtual:
                col_samples, row_count = _pinned_table_samples(o.table.id, user_id, o.columns)
                if row_count > 0:
                    samples_by_table[o.table.id] = (col_samples, row_count)
    lines = [AGENT_MENU_HEADING, "", _menu_intro(bool(samples_by_table), flow_has_steps=named_only)]
    if any(
        _PLAIN_COLUMN_NAME_RE.fullmatch(name) is None
        for col_samples, _ in samples_by_table.values()
        for name in col_samples
    ):
        lines.append(QUOTED_NAMES_NOTE)
    lines.append("")
    entries: list[dict[str, Any]] = []
    virtual_desc_kept = list(kept_names | local_kept[0])
    for o in offered:
        name = o.table.qualified_name or o.table.name
        desc_kept = virtual_desc_kept if o.table.virtual else list(kept_names)
        description = (
            o.description
            if o.description and (not o.table.virtual or local_kept[1]) and not names_any(o.description, desc_kept)
            else None
        )
        kind = f"catalog_table_id {o.table.id}, virtual table" if o.table.virtual else f"catalog_table_id {o.table.id}"
        head = f"- {name} ({kind})"
        lines.append(f"{head}: {description}" if description else head)
        shown = ", ".join(f"{one_line(n, NAME_CHARS)} ({d})" for n, d in o.columns)
        more = f", … ({o.more} more)" if o.more else ""
        lines.append(f"  columns: {shown}{more}" if shown else "  columns: none listed")
        col_samples, row_count = samples_by_table.get(o.table.id, ({}, 0))
        if col_samples:
            lines.append(f"  sample values ({_plural(row_count, 'row')}):")
            for col_name, values in col_samples.items():
                label = (
                    json.dumps(col_name, ensure_ascii=False)
                    if _PLAIN_COLUMN_NAME_RE.fullmatch(col_name) is None
                    else col_name
                )
                lines.append(f"    - {label}: {values}")
        entry: dict[str, Any] = {
            "id": o.table.id,
            "name": o.table.name,
            "qualified_name": name,
            "schema": name.rpartition(".")[0],
            "columns": [[one_line(n, NAME_CHARS), d] for n, d in o.columns],
            "more": o.more,
            "description": description,
        }
        if o.table.virtual:
            entry["virtual"] = True
        if row_count > 0:
            entry["rows_sampled"] = row_count
            entry["samples"] = col_samples
        entries.append(entry)
    return AgentMenu(text="\n".join(lines), tables=entries)


__all__ = [
    "AGENT_MENU_HEADING",
    "DESCRIPTION_CHARS",
    "NAME_CHARS",
    "AgentMenu",
    "CatalogBlock",
    "Candidates",
    "Near",
    "Offered",
    "TableSource",
    "agent_menu",
    "candidate_tables",
    "describe",
    "one_line",
]
