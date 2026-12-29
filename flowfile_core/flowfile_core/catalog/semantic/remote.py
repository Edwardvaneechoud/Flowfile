"""The semantic model of a remote catalog's schema, computed by this process.

A remote catalog (``table_sources``) keeps a schema's facts and computes nothing, so what computes on one of its
schemas (a negative namespace id) is done here: a metric query, a join check, Ask and the record of a Suggest run
(``activity``), and what is kept from AI in its tables (``withheld``). What a compute leaves, Suggest's and Draft's
proposals and an AI's suggestions, goes to the remote as the typed proposals a person sends, on
``POST …/semantic-model/proposals`` with ``stated_by``, so there they wait for review (``RemoteModelService.propose``).
A data rule is checked here before it is sent on, and a run of the accepted rules is this process's too, its results
kept by the remote (``POST …/semantic-model/data-rules/results``).
``RemoteModelService`` is core's service over the remote catalog's rows. Its tables are the remote tree's as
``table_sources.listed_tree`` keeps it for a few seconds, so the steps of one question read it once; its ledger
is one in memory (``SQLStore("sqlite://")``) loaded with ``reset_projection`` from the remote's
``GET …/semantic-model/facts`` of the catalog (of the schema, when the catalog's is not open to the person), and kept
``LEDGER_SECONDS`` per person, their connection to the remote (``table_sources.connection``) and the namespace it was
loaded from, so a sign-in as another account or to another remote catalog never reads it; its SQL is core's catalog
SQL path over the remote's tables alone (``RemoteModelService._sql``), each read through its storage target with vended
keys, so a table of this install with the same name is never read in its place. The remote answered only what the
person may read, so nothing is narrowed again here, and core's compile code runs on it unchanged.

The ledger in memory holds facts and no events: a compiled metric names no approver and no version.
"""

from __future__ import annotations

import logging
import threading
import time
from collections.abc import Iterable
from dataclasses import dataclass, field
from typing import Any

from flowfile_core.catalog import table_sources
from flowfile_core.catalog.exceptions import (
    NamespaceNotFoundError,
    NotAuthorizedError,
    SemanticConflictError,
    SemanticNotFoundError,
    SemanticValueError,
)
from flowfile_core.catalog.semantic import data_rules, host, notes
from flowfile_core.catalog.semantic.confidentiality import Withheld
from flowfile_core.catalog.semantic.service import (
    RULE_SOURCE,
    Scope,
    SemanticModelService,
    TableInfo,
    _ledger_errors,
)
from flowfile_core.schemas import semantic_schema as s

logger = logging.getLogger(__name__)

NOT_FOR_A_REMOTE_SCHEMA = "This action is not available yet for a schema of a remote catalog."
LEDGER_SECONDS = 60.0
"""How long a ledger loaded for a person and a catalog is used before the facts are read again."""


@dataclass
class _Ledger:
    gloss: Any
    loaded_from: int
    redacted: frozenset[str] = frozenset()
    """The tables (dataset keys) of which the remote withheld a fact's value from the person: kept from AI whole."""
    loaded_at: float = field(default_factory=time.monotonic)
    lock: threading.Lock = field(default_factory=threading.Lock)
    """One connection holds the database in memory, so its reads take turns."""


_lock = threading.Lock()
_ledgers: dict[tuple[int | None, str | None, int], _Ledger] = {}


def is_remote_schema(namespace_id: Any) -> bool:
    """Whether ``namespace_id`` names a namespace of the remote catalog (a negative id)."""
    return table_sources.has_remote() and str(namespace_id).startswith("-")


def service_for(db: Any, user: Any, namespace_id: Any) -> SemanticModelService:
    """Core's service for the model of ``namespace_id`` as ``user``, with the catalog router's ``AccessResolver``: a
    remote catalog's schema gets ``RemoteModelService``, never the local ledger."""
    from flowfile_core.catalog.access import AccessResolver

    service = RemoteModelService if is_remote_schema(namespace_id) else SemanticModelService
    return service(db, user, AccessResolver(db, user))


def forget(user_id: int | None) -> None:
    """Drop the ledgers kept for ``user_id``: they changed something in a remote model."""
    with _lock:
        for key in [k for k in _ledgers if k[0] == user_id]:
            del _ledgers[key]


def _facts(user_id: int | None, namespace_id: int) -> tuple[int, Any]:
    answered = table_sources.relayed(
        user_id, "GET", f"/catalog/namespaces/{namespace_id}/semantic-model/facts", None, None
    )
    return answered if answered is not None else (404, None)


def _load(user_id: int | None, catalog_id: int, namespace_id: int) -> _Ledger:
    """A ledger in memory holding the facts of the catalog ``catalog_id`` the remote answers ``user_id``, else those of
    the schema ``namespace_id``; an unknown or closed one is ``NamespaceNotFoundError``, another refusal its words."""
    from glosslayer import Gloss
    from glosslayer.ids import SubjectId
    from glosslayer.model import Assertion
    from glosslayer.store.sql import SQLStore
    from glosslayer_flowfile import policy_for

    loaded_from = catalog_id
    status, answer = _facts(user_id, catalog_id)
    if status in (403, 404) and namespace_id != catalog_id:
        loaded_from = namespace_id
        status, answer = _facts(user_id, namespace_id)
    if status in (403, 404):
        raise NamespaceNotFoundError(namespace_id=namespace_id)
    if status != 200 or not isinstance(answer, dict):
        detail = answer.get("detail") if isinstance(answer, dict) else None
        raise SemanticValueError(str(detail or f"The remote catalog answered {status}."))
    notes.register()
    gloss = Gloss(SQLStore("sqlite://"), policy=policy_for(sharing=True))
    facts = answer.get("assertions", [])
    gloss.store.reset_projection(Assertion.from_dict(a) for a in facts if not a.get("redacted"))
    redacted = {SubjectId.parse(a["subject"]).dataset for a in facts if a.get("redacted")}
    return _Ledger(gloss, loaded_from, frozenset(k for k in redacted if k))


def ledger(user_id: int | None, catalog_id: int, namespace_id: int) -> _Ledger:
    """The ledger in memory of ``user_id`` holding the schema ``namespace_id`` of the catalog ``catalog_id``: the
    catalog's, else the schema's own, loaded when none is younger than ``LEDGER_SECONDS`` for the person's connection
    to the remote as it is now. One loaded while that connection changed, or when the remote tells no connection, is
    answered once and not kept."""
    who = table_sources.connection(user_id)
    now = time.monotonic()
    with _lock:
        held = _ledgers.get((user_id, who, catalog_id)) or _ledgers.get((user_id, who, namespace_id))
    if held is not None and now - held.loaded_at < LEDGER_SECONDS:
        return held
    loaded = _load(user_id, catalog_id, namespace_id)
    unchanged = who is not None and table_sources.connection(user_id) == who
    with _lock:
        for key in [k for k, kept in _ledgers.items() if now - kept.loaded_at >= LEDGER_SECONDS]:
            del _ledgers[key]
        if unchanged:
            _ledgers[(user_id, who, loaded.loaded_from)] = loaded
    return loaded


def withheld(user_id: int | None, table_ids: Iterable[int]) -> Withheld:
    """What is kept from AI among the remote catalog's ``table_ids`` (negative ids), read from the person's ledger in
    memory of each one's schema (``glosslayer.visibility.above``), a table with a fact withheld from them kept whole. A
    table whose facts cannot be read (no person, the remote does not answer or does not list it) is kept whole, and a
    column typed by a type of which the ledger holds no fact is kept (``_of_untold_types``)."""
    ids = {int(t) for t in table_ids}
    if user_id is None or not ids:
        return Withheld(unreadable=frozenset(ids))
    from glosslayer.model import Confidentiality
    from glosslayer.visibility import above

    columns: dict[int, frozenset[str]] = {}
    whole: set[int] = set()
    read: set[int] = set()
    for catalog_id, schema_id, keys in _places(user_id, ids):
        try:
            held = ledger(user_id, catalog_id, schema_id)
            with held.lock:
                found = above(held.gloss.store, Confidentiality.INTERNAL)
                untold = _of_untold_types(held.gloss.store)
        except Exception:  # noqa: BLE001
            logger.warning("the facts of remote tables %s could not be read; keeping them from AI", keys, exc_info=True)
            continue
        for key, table_id in keys.items():
            columns[table_id] = found.columns.get(key, frozenset()) | untold.get(key, frozenset())
            if key in found.datasets or key in held.redacted:
                whole.add(table_id)
            read.add(table_id)
    return Withheld(
        columns={i: names for i, names in columns.items() if names},
        tables=frozenset(whole),
        unreadable=frozenset(ids - read),
    )


def withheld_columns(user_id: int | None, qualified_name: str | None) -> frozenset[str] | None:
    """The columns kept from AI of the remote table ``qualified_name`` (``catalog.schema.table``) as ``user_id`` reads
    them; ``None`` when the whole table is, which holds too for one the remote does not list or answer for them."""
    try:
        tree = table_sources.listed_tree(user_id)
    except Exception:  # noqa: BLE001
        logger.warning("the remote catalog's tree could not be read; keeping %s from AI", qualified_name, exc_info=True)
        return None
    listed = ((f"{r.name}.{s_.name}.{t.name}", t.id) for r in tree for s_ in r.children for t in s_.tables)
    table_id = next((i for name, i in listed if name == qualified_name), None)
    if table_id is None:
        return None
    found = withheld(user_id, [table_id])
    return None if found.whole_table(table_id) else frozenset(found.columns.get(table_id, ()))


def descriptions(user_id: int | None, table_ids: Iterable[int]) -> dict[int, str]:
    """The accepted description of each of the remote catalog's ``table_ids`` (negative ids) that has one, read from
    the person's ledger in memory of its schema; none for a table whose facts cannot be read."""
    from glosslayer.ids import SubjectId

    out: dict[int, str] = {}
    for catalog_id, schema_id, keys in _places(user_id, {int(t) for t in table_ids}) if user_id is not None else ():
        subjects = {str(SubjectId.for_dataset(key)): table_id for key, table_id in keys.items() if host.is_keyable(key)}
        try:
            held = ledger(user_id, catalog_id, schema_id)
            with held.lock:
                found = _as_person(held, user_id).current_many(list(subjects), attributes=["description"])
        except Exception:  # noqa: BLE001
            logger.warning("the descriptions of remote tables %s could not be read", list(keys), exc_info=True)
            continue
        for subject, table_id in subjects.items():
            text = (found.get(subject) or {}).get("description")
            if isinstance(text, str) and text.strip():
                out[table_id] = text
    return out


def _as_person(held: _Ledger, user_id: int | None) -> Any:
    """The ledger as the person reads it: the remote answered only what they may read, so nothing is narrowed."""
    from glosslayer_flowfile import actor_for

    return held.gloss.as_actor(actor_for(user_id), context={"admin": False, "manage": (), "read": None})


def _of_untold_types(store: Any) -> dict[str, frozenset[str]]:
    """The columns (by dataset key) whose ``semantic_type`` names a type the ledger holds no fact of: its level is not
    known here, so they are kept from AI as a Restricted type's would be."""
    from glosslayer.ids import Kind, SubjectId
    from glosslayer.model import LIVE_STATUSES
    from glosslayer.store.base import Query

    statuses = list(LIVE_STATUSES)
    told = {a.subject for a in store.find(Query(kind=Kind.TYPE.value, statuses=statuses))}
    out: dict[str, set[str]] = {}
    for a in store.find(Query(attribute="semantic_type", statuses=statuses)):
        sid = SubjectId.parse(a.subject)
        if sid.kind is Kind.FIELD and a.value and str(SubjectId.for_type(a.value)) not in told:
            out.setdefault(sid.dataset or "", set()).add(sid.name or "")
    return {key: frozenset(names) for key, names in out.items()}


def _places(user_id: int, ids: set[int]) -> Iterable[tuple[int, int, dict[str, int]]]:
    """Per schema of the remote tree holding some of ``ids``: its catalog's id, its own and those tables by key."""
    try:
        tree = table_sources.listed_tree(user_id)
    except Exception:  # noqa: BLE001
        logger.warning("the remote catalog's tree could not be read", exc_info=True)
        return
    for root in tree:
        for schema in root.children:
            keys = {f"{root.name}.{schema.name}.{t.name}": t.id for t in schema.tables if t.id in ids}
            if keys:
                yield root.id, schema.id, keys


class RemoteModelService(SemanticModelService):
    """Core's service for a remote catalog's schema: its rows from the remote tree, its facts from a ledger in memory
    (``ledger``), its SQL core's own catalog SQL path. Only what computes reaches it; the rest is the remote's."""

    def __init__(self, db: Any, user: Any, access: Any):
        super().__init__(db, user, access)
        self._tree: list[Any] | None = None
        self._held: _Ledger | None = None

    @property
    def rule(self) -> None:
        """The remote answered only what the person may read."""
        return None

    @property
    def view(self) -> Any:
        if self._view is None:
            raise RuntimeError("The ledger of a remote schema is read once its namespace is known")
        return self._view

    def _sync_ledger(self) -> None:
        """The remote catalog keeps its own ledger current."""

    def _node(self, namespace_id: int) -> tuple[Any, Any]:
        """The remote tree's catalog holding ``namespace_id`` and the namespace itself."""
        if self._tree is None:
            self._tree = table_sources.listed_tree(self.user_id)
        for root in self._tree:
            for node in (root, *root.children):
                if node.id == namespace_id:
                    return root, node
        raise NamespaceNotFoundError(namespace_id=namespace_id)

    def namespace(self, namespace_id: int, *, writable: bool = False) -> tuple[Any, str]:
        """The remote's namespace and its path. The model is read before ``writable`` is judged, so someone the remote
        does not let read it gets the unknown namespace's answer and only a reader the refusal to change it."""
        root, node = self._node(namespace_id)
        if self._held is None:
            self._held = ledger(self.user_id, root.id, namespace_id)
            self._view = _as_person(self._held, self.user_id)
        if writable and not node.can_write:
            raise NotAuthorizedError(self.user_id or -1, "change this namespace's semantic model")
        return node, root.name if node is root else f"{root.name}.{node.name}"

    def scope(self, namespace_id: int, *, writable: bool = False) -> Scope:
        ns, path = self.namespace(namespace_id, writable=writable)
        root, _ = self._node(namespace_id)
        tables: dict[int, TableInfo] = {}
        schema_of: dict[int, int] = {}
        for schema in root.children:
            for t in schema.tables:
                key = f"{root.name}.{schema.name}.{t.name}"
                if host.is_keyable(key):
                    tables[t.id] = TableInfo(t.id, key, t.name, t.description, tuple(t.schema_columns or ()))
                    schema_of[t.id] = schema.id
        own = {i: t for i, t in tables.items() if ns.level == 0 or schema_of[i] == ns.id}
        return Scope(ns, path, root, root.name, own, tables, schema_of)

    def reading(self) -> threading.Lock:
        """The ledger in memory's own lock: its one connection takes the reads in turn."""
        if self._held is None:
            raise RuntimeError("The ledger of a remote schema is read once its namespace is known")
        return self._held.lock

    def virtual_tables(self, table_ids: Iterable[int]) -> set[int]:
        """Which of ``table_ids`` the remote tree lists as virtual tables."""
        wanted = {int(i) for i in table_ids}
        if not wanted:
            return set()
        if self._tree is None:
            self._tree = table_sources.listed_tree(self.user_id)
        holders = (holder for root in self._tree for holder in (root, *root.children))
        return {t.id for holder in holders for t in holder.tables if t.id in wanted and t.table_type == "virtual"}

    def _sql(self, sql: str, max_rows: int = 1) -> Any:
        """The remote's tables alone: a table of this install would win a name both catalogs use."""
        return self._catalog_service().execute_remote_sql_query(sql, max_rows=max_rows, user_id=self.user_id)

    def _join_owner(self, f: TableInfo, t: TableInfo, scope: Scope) -> str:
        """As core's, the schema named by the remote tree: its id is no row of this install."""
        from_schema, to_schema = scope.schema_of[f.uid], scope.schema_of[t.uid]
        if from_schema != to_schema:
            return scope.catalog_path
        return f"{scope.catalog_path}.{self._node(from_schema)[1].name}"

    def people(self, actors: Iterable[str | None]) -> dict[str, str]:
        """No names: an actor's id is a person of the remote catalog, never one of this install's users."""
        return {}

    def _build(self, scope: Scope, **kwargs: Any) -> Any:
        with self.reading():
            return super()._build(scope, **kwargs)

    def propose(
        self,
        namespace_id: int,
        proposals: list[Any],
        *,
        ai_source: str | None = None,
        stated_by: str | None = None,
        comment: str | None = None,
    ) -> list[s.FactOut]:
        """The typed proposals sent to the remote catalog's ``…/proposals`` as the person, ``stated_by`` (or the AI
        ``ai_source``) saying who stated them; the remote checks and stores them. A data rule is checked here first
        (``_check_new_rules``), since the remote plans nothing; the note of one that could not be checked goes first in
        the comment. The person's ledger in memory is forgotten before and after, as a relayed write does."""
        self.namespace(namespace_id, writable=True)
        unchecked = self._checked_rules(namespace_id, proposals)
        if unchecked:
            comment = " ".join([*unchecked, comment or ""]).strip()[:1000]
        body = {
            "proposals": [p.model_dump(mode="json") for p in proposals],
            "stated_by": stated_by or ai_source,
            "comment": comment,
        }
        forget(self.user_id)
        try:
            path = f"/catalog/namespaces/{namespace_id}/semantic-model/proposals"
            status, answer = table_sources.relayed(self.user_id, "POST", path, None, body) or (404, None)
        finally:
            forget(self.user_id)
        if status == 200 and isinstance(answer, list):
            return [s.FactOut.model_validate(f) for f in answer]
        detail = answer.get("detail") if isinstance(answer, dict) else None
        said = detail if isinstance(detail, str) else f"The remote catalog answered {status}."
        if status == 403:
            refused = NotAuthorizedError(self.user_id or -1, "change this namespace's semantic model")
            refused.args = (said,)
            raise refused
        if status == 404:
            raise SemanticNotFoundError(said)
        raise (SemanticConflictError if status == 409 else SemanticValueError)(said)

    def _checked_rules(self, namespace_id: int, proposals: list[Any]) -> list[str]:
        """The notes of the data rules among ``proposals`` that could not be checked; one proved wrong is refused. A
        column the table does not have is the remote's to refuse."""
        rules = [p for p in proposals if p.kind == "field" and p.attribute == data_rules.ATTRIBUTE and p.value]
        if not rules:
            return []
        scope = self.scope(namespace_id, writable=True)
        found: list[str | None] = []
        with _ledger_errors(self.user_id):
            for p in rules:
                table = scope.model_table(p.table_id)
                if p.column in table.column_names:
                    found.append(self._check_new_rules(table, p.column, p.value))
        return list(dict.fromkeys(note for note in found if note))

    def run_data_rules(self, namespace_id: int, table_ids: list[int] | None = None) -> s.DataRulesRunOut:
        """Core's run, on facts read now: a rule another person accepted a moment ago runs, and none withdrawn does."""
        forget(self.user_id)
        return super().run_data_rules(namespace_id, table_ids)

    def _keep_results(self, namespace_id: int, runs: list[data_rules.TableRun]) -> str | None:
        """The results sent to the remote catalog, which keeps them where the model is, and its run id. When it does not
        keep them (the person may write nothing there, or it does not answer) the run still answers what it found."""
        body = {"tables": [self._run_out(run).model_dump(mode="json") for run in runs if run.results]}
        path = f"/catalog/namespaces/{namespace_id}/semantic-model/data-rules/results"
        status, answer = table_sources.relayed(self.user_id, "POST", path, None, body) or (404, None)
        if status == 200 and isinstance(answer, dict):
            return answer.get("run_id")
        logger.warning("The remote catalog did not keep a run's data rule results: %s %s", status, answer)
        return None

    def metric_flow_data(self, namespace_id: int, query: s.MetricQuery, name: str) -> tuple[dict, str]:
        """The flow of ``query`` over the remote catalog's tables, built and not saved, with the SQL its SQL node
        runs: a reader per table by its qualified name, as a flow reads a remote table, so nothing is looked up in
        this install's catalog and the flow reads storage with the keys its own run is given."""
        compiled, scope = self._compile_query(namespace_id, query)
        renamed = {key: f"input_{i + 1}" for i, key in enumerate(compiled.tables)}
        for_flow, _scope = self._compile_query(namespace_id, query, table_names=renamed)
        readers = [
            {
                "source": scope.catalog.source,
                "catalog_full_table_name": key,
                "catalog_table_name": key.rpartition(".")[2],
            }
            for key in compiled.tables
        ]
        return self._catalog_service().sql_query_flow_data(for_flow.sql, name, readers=readers), for_flow.sql

    def _stating(self, namespace_id: int, scope: Scope, via: str | None = None) -> Any:
        """Suggestions go to the remote catalog as typed proposals (``_Relay``), not into the ledger in memory."""
        return _Relay(self, namespace_id, scope)

    def store_suggestions(self, namespace_id: int, sugg: Any, **kwargs: Any) -> s.SuggestOut:
        try:
            return super().store_suggestions(namespace_id, sugg, **kwargs)
        finally:
            forget(self.user_id)


class _Relay:
    """What ``glosslayer.rules.propose`` stores through for a remote schema: each candidate's proposals turned into
    the typed proposal a person would send (``_typed``) and sent on its own with its evidence as the comment, so one
    the remote refuses costs only itself. A metric's new words for a metric the model holds come as its synonyms; a
    new description of such a metric has no typed proposal and is left out."""

    def __init__(self, service: RemoteModelService, namespace_id: int, scope: Scope):
        self.service, self.namespace_id = service, namespace_id
        self.ids = {t.key: t.uid for t in scope.all_tables.values()}

    def metric_names(self, namespace: str | None = None) -> dict[str, Any]:
        with self.service.reading():
            return self.service.view.metric_names(namespace)

    def propose_many(self, props: list[Any], source: str | None = None) -> list[Any]:
        from types import SimpleNamespace

        stated = "rules" if source == RULE_SOURCE else source
        made: set[int] = set()
        for indices, typed in self._typed(props):
            if typed is None:
                continue
            comment = next((props[i].comment for i in indices if props[i].comment), None)
            try:
                self.service.propose(self.namespace_id, [typed], stated_by=stated, comment=comment)
            except (SemanticValueError, SemanticConflictError, SemanticNotFoundError) as exc:
                logger.info("the remote catalog refused a suggestion: %s", exc)
                continue
            made.update(indices)
        return [SimpleNamespace(outcome="created" if i in made else "unchanged") for i in range(len(props))]

    def _typed(self, props: list[Any]) -> list[tuple[list[int], Any]]:
        """``props`` as typed proposals with the indices each stands for: a metric's or join's facts as one, a column's
        or table's each alone; ``None`` for what has no typed proposal."""
        from glosslayer.ids import Kind, SubjectId

        groups: dict[str, list[int]] = {}
        out: list[tuple[list[int], Any]] = []
        for i, p in enumerate(props):
            sid = SubjectId.parse(p.subject)
            if sid.kind in (Kind.METRIC, Kind.RELATIONSHIP):
                groups.setdefault(p.subject, []).append(i)
            elif sid.kind is Kind.FIELD and sid.dataset in self.ids:
                typed = s.FieldProposal(
                    kind="field", table_id=self.ids[sid.dataset], column=sid.name, attribute=p.attribute, value=p.value
                )
                out.append(([i], typed))
            elif sid.kind is Kind.DATASET and sid.dataset in self.ids:
                out.append(([i], s.TableProposal(kind="table", table_id=self.ids[sid.dataset], attribute=p.attribute,
                                                 value=p.value)))  # fmt: skip
            else:
                out.append(([i], None))
        for subject, indices in groups.items():
            facts = {props[i].attribute: props[i].value for i in indices}
            out.append((indices, self._grouped(SubjectId.parse(subject), facts)))
        return out

    def _grouped(self, sid: Any, facts: dict[str, Any]) -> Any:
        from glosslayer.ids import Kind

        if sid.kind is Kind.RELATIONSHIP:
            ends = facts.get("from"), facts.get("to")
            if not all(end in self.ids for end in ends):
                return None
            return s.JoinProposal(
                kind="join",
                name=sid.name,
                from_table_id=self.ids[ends[0]],
                to_table_id=self.ids[ends[1]],
                from_columns=facts.get("from_columns") or [],
                to_columns=facts.get("to_columns") or [],
                description=facts.get("description"),
            )
        if "expression" in facts and sid.dataset in self.ids:
            parts = ("description", "aggregate", "filter", "time_column", "dimensions", "format", "synonyms")
            return s.MetricProposal(
                kind="metric",
                table_id=self.ids[sid.dataset],
                name=sid.name,
                expression=facts["expression"],
                **{part: facts[part] for part in parts if part in facts},
            )
        if facts.get("synonyms"):
            return s.MetricSynonymsProposal(kind="metric_synonyms", name=sid.name, synonyms=facts["synonyms"])
        return None
