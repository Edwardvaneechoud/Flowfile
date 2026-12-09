"""What a judged answer adds to what Flowfile knows, kept in the semantic model of the tables it read.

:func:`read` answers what an answer offers: the catalog tables it read, the joins its code made between them (read from
its ``join`` calls and the ``read_catalog_table`` lines that name each source), each marked known when the model holds
it already, accepted or open, and the places a fact can go: each table, each column of those tables its code names and
each schema's instructions. Only tables in a schema the person may change offer anything.

:func:`save_fact` and :func:`remember` write through ``SemanticModelService`` as the person: the person's words go
first in a column's or a table's description and as the first line of a schema's instructions, since the ask sends
only the start of each, and a join goes through the service's own join check. Each carries a comment naming the
question it came from and whether AI drafted the words (:func:`source_comment`), so its history says where it came
from. A desktop's own proposal counts at once; with team review it waits. AI only drafts the words
(:func:`draft_messages`, :func:`read_draft`, what went in :func:`draft_sent`) and never accepts anything.

:func:`examples_for` and :func:`same_question` find the person's own answers judged right over the same sources,
leaving out one whose question or kept code depends on today's date and one whose kept code a later answer of theirs,
judged not right, ran too; :func:`examples_for` also leaves out one code wrote a warning beside, which is still offered
as the person's own checked answer. Every ``glosslayer`` import stays inside the service.
"""

from __future__ import annotations

import ast
import json
import re
from collections.abc import Iterable, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

from flowfile_core.ai import record, semantic_draft
from flowfile_core.ai.data_rule import without_names
from flowfile_core.ai.providers.base import Message
from flowfile_core.catalog.exceptions import NamespaceNotFoundError, NotAuthorizedError
from flowfile_core.catalog.semantic.service import ACCEPTED, SemanticModelService
from flowfile_core.database.connection import get_db_context
from flowfile_core.database.models import AssistantScratchFlow, AssistantTask
from flowfile_core.schemas import semantic_schema as s

SURFACE = "assistant_fact"
PROMPT = "assistant_fact"
MAX_TOKENS = 300
TEXT_CHARS = 1000
EXAMPLES = 3
NO_TABLE = "This answer read no catalog table, so there is no table to keep a fact on."
NOT_WRITABLE = "You may not change the semantic model of the schemas this answer read."
NOT_A_PLACE = "That is not a place this answer read."
NO_TEXT = "Write the fact before saving it."
QUESTION_CHARS = 200
_SOURCE_CALLS = frozenset({"read_catalog_table", "read_csv", "read_excel", "scan_parquet"})
_FOLLOWED = 64
_COUNT_WORDS = (
    r"\d+|a few|few|several|a couple of|couple of|one|two|three|four|five|six|seven|eight|nine|ten|eleven|twelve"
    r"|thirteen|fourteen|fifteen|sixteen|eighteen|twenty|twenty-four|thirty|forty-five|sixty|ninety|hundred"
)
_TODAY_WORDS = re.compile(
    r"\b(?:today|tonight|yesterday|tomorrow|ytd|mtd|qtd|so far|year[- ]to[- ]date|to[- ]date|latest|recent(?:ly)?"
    r"|older than|(?:this|last|next|past|previous|current|coming)(?: (?:" + _COUNT_WORDS + r"))?"
    r" (?:days?|weeks?|months?|quarters?|years?))\b"
)
_DATE = re.compile(r"\b(?:19|20)\d\d[-/.]\d\d?\b|\b\d\d?[/.-]\d\d?[/.-]\d{2,4}\b")
_YEAR = re.compile(r"(?:19|20)\d\d")
_YEARS = range(1900, 2100)
_PERIOD_CODE = re.compile(
    r"\b(?:(?:19|20)\d\d[- ]?q[1-4]|q[1-4][- ]?(?:19|20)\d\d|fy ?(?:19|20)\d\d|(?:19|20)\d\d(?:0[1-9]|1[0-2])"
    r"|(?:jan|feb|mar|apr|may|jun|jul|aug|sep|sept|oct|nov|dec)[a-z]*\.? (?:19|20)\d\d)\b",
    re.IGNORECASE,
)
_WARNING_NOTES = frozenset({"rows", "fan_out", "retry", "assumption"})


@dataclass(frozen=True)
class Table:
    """A catalog table an answer read, as the person's semantic model knows it."""

    id: int
    key: str
    name: str
    namespace_id: int
    schema: str
    columns: tuple[str, ...]
    writable: bool
    catalog_id: int


@dataclass(frozen=True)
class Join:
    """A join an answer's code made, ``from`` the left frame ``to`` the right one, as written. ``known`` is the
    status of the model's join on the same columns, ``None`` when the model has none."""

    from_table: Table
    from_columns: tuple[str, ...]
    to_table: Table
    to_columns: tuple[str, ...]
    known: str | None = None

    @property
    def label(self) -> str:
        pairs = zip(self.from_columns, self.to_columns, strict=True)
        return " and ".join(f"{self.from_table.name}.{a} = {self.to_table.name}.{b}" for a, b in pairs)


@dataclass(frozen=True)
class Place:
    """Where a fact can go: a column's or a table's description (``column`` / ``table``) or a schema's instructions
    (``schema``, named by a table in it)."""

    kind: str
    table_id: int
    column: str | None
    label: str


@dataclass
class Knowledge:
    can_save: bool
    why_not: str | None
    tables: dict[int, Table] = field(default_factory=dict)
    joins: list[Join] = field(default_factory=list)
    places: list[Place] = field(default_factory=list)
    join_names: set[str] = field(default_factory=set)

    def place(self, kind: str, table_id: int, column: str | None) -> Place | None:
        """The answer's place the person picked; a schema's instructions may be named by any table of it."""
        table = self.tables.get(table_id)
        if table is None or not table.writable:
            return None
        for p in self.places:
            if p.kind != kind:
                continue
            if kind == "schema" and self.tables[p.table_id].namespace_id == table.namespace_id:
                return p
            if p.table_id == table_id and (kind == "table" or p.column == column):
                return p
        return None


@dataclass(frozen=True)
class RightAnswer:
    """One of the person's answers judged right: its task id, question, kept code and when it was judged. ``warned``
    when code wrote a warning beside it (rows cut, a join that repeats rows, a second try, an assumption not shown)."""

    task_id: str
    question: str
    code: str
    judged_at: datetime | None = None
    warned: bool = False


def _pairs(left: int, left_columns: Sequence[str], right: int, right_columns: Sequence[str]) -> frozenset:
    return frozenset(frozenset({(left, a), (right, b)}) for a, b in zip(left_columns, right_columns, strict=False))


def read(service: SemanticModelService, code: str | None, sources: Sequence[dict[str, Any]]) -> Knowledge:
    """What the answer with this kept ``code`` and these ``sources`` offers the person behind ``service``."""
    tables = _tables(service, [int(t["table_id"]) for t in sources if t.get("table_id")])
    if not tables:
        return Knowledge(False, NO_TABLE)
    if not any(t.writable for t in tables.values()):
        return Knowledge(False, NOT_WRITABLE, tables)
    tree = _parsed(code)
    named = _source_variables(tree, sources)
    namespaces = sorted({t.namespace_id for t in tables.values()})
    model_joins = [j for namespace_id in namespaces for j in service.snapshot(namespace_id)[0].joins]
    known = {_pairs(j.from_uid, j.from_columns, j.to_uid, j.to_columns): _status(j) for j in model_joins}
    joins = [Join(f, fc, t, tc, known.get(_pairs(f.id, fc, t.id, tc))) for f, fc, t, tc in _joins(tree, named, tables)]
    return Knowledge(True, None, tables, joins, _places(tree, tables), {j.name for j in model_joins})


def _status(join: Any) -> str:
    return str(getattr(join.status, "value", join.status))


def _tables(service: SemanticModelService, table_ids: Iterable[int]) -> dict[int, Table]:
    """The tables among ``table_ids`` the person may still read, each saying whether its schema's model may change."""
    scopes: dict[int, tuple[Any, bool] | None] = {}
    out: dict[int, Table] = {}
    for table_id in dict.fromkeys(table_ids):
        row = service.repo.get_table(table_id)
        if row is None or row.namespace_id is None:
            continue
        if row.namespace_id not in scopes:
            scopes[row.namespace_id] = _scope(service, row.namespace_id)
        found = scopes[row.namespace_id]
        info = found[0].model_tables.get(table_id) if found is not None else None
        if info is None:
            continue
        out[table_id] = Table(
            info.uid,
            info.key,
            info.name,
            row.namespace_id,
            found[0].ns.name,
            tuple(info.column_names),
            found[1],
            found[0].catalog.id,
        )
    return out


def _scope(service: SemanticModelService, namespace_id: int) -> tuple[Any, bool] | None:
    try:
        return service.scope(namespace_id, writable=True), True
    except NotAuthorizedError:
        pass
    except NamespaceNotFoundError:
        return None
    try:
        return service.scope(namespace_id), False
    except (NotAuthorizedError, NamespaceNotFoundError):
        return None


def _parsed(code: str | None) -> ast.Module:
    try:
        return ast.parse(code or "")
    except SyntaxError:
        return ast.Module(body=[], type_ignores=[])


def _source_call(statement: ast.stmt) -> ast.Call | None:
    """The ``ff.read_…`` call of a source line ``var = ff.read_…(…)``."""
    if not (isinstance(statement, ast.Assign) and len(statement.targets) == 1):
        return None
    value = statement.value
    if (
        isinstance(statement.targets[0], ast.Name)
        and isinstance(value, ast.Call)
        and isinstance(value.func, ast.Attribute)
        and value.func.attr in _SOURCE_CALLS
    ):
        return value
    return None


def _text(node: ast.expr | None) -> str | None:
    return node.value if isinstance(node, ast.Constant) and isinstance(node.value, str) else None


def _keyword(call: ast.Call, name: str, position: int | None = None) -> ast.expr | None:
    """A call's argument by keyword, else at ``position``."""
    for kw in call.keywords:
        if kw.arg == name:
            return kw.value
    if position is not None and len(call.args) > position:
        return call.args[position]
    return None


def _source_variables(tree: ast.Module, sources: Sequence[dict[str, Any]]) -> dict[str, int]:
    """Each source variable of a catalog table, with the table's id, from the line that names it."""
    by_name = {t["name"]: int(t["table_id"]) for t in sources if t.get("table_id") and t.get("name")}
    named = {}
    for statement in tree.body:
        call = _source_call(statement)
        if call is None or call.func.attr != "read_catalog_table":
            continue
        name, namespace = _text(_keyword(call, "table_name", 0)), _text(_keyword(call, "namespace_full_name"))
        qualified = f"{namespace}.{name}" if namespace else name
        if qualified in by_name:
            named[statement.targets[0].id] = by_name[qualified]
    return named


def _single_assignments(tree: ast.Module) -> dict[str, ast.expr]:
    """Each name bound once in the script, by a plain ``name = value`` statement, with that value."""
    bound: dict[str, int] = {}
    for node in ast.walk(tree):
        if isinstance(node, ast.Name) and not isinstance(node.ctx, ast.Load):
            bound[node.id] = bound.get(node.id, 0) + 1
    return {
        st.targets[0].id: st.value
        for st in tree.body
        if isinstance(st, ast.Assign)
        and len(st.targets) == 1
        and isinstance(st.targets[0], ast.Name)
        and bound.get(st.targets[0].id) == 1
    }


def _other(call: ast.Call) -> ast.expr | None:
    return _keyword(call, "other", 0)


def _frames(node: ast.expr | None, named: dict[str, int], assigned: dict[str, ast.expr], left: int) -> set[int]:
    """The catalog tables whose rows a frame expression holds: a source variable's, followed through single
    assignments and method chains, both sides of a join."""
    if node is None or left <= 0:
        return set()
    if isinstance(node, ast.Name):
        if node.id in named:
            return {named[node.id]}
        return _frames(assigned.get(node.id), named, assigned, left - 1)
    if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute):
        held = _frames(node.func.value, named, assigned, left - 1)
        if node.func.attr == "join":
            held |= _frames(_other(node), named, assigned, left - 1)
        return held
    return set()


def _column_names(node: ast.expr | None) -> list[str] | None:
    """The names a join key gives: ``"a"``, ``ff.col("a")`` or a list of them; ``None`` when one cannot be read."""
    if node is None:
        return None
    if isinstance(node, ast.List | ast.Tuple):
        names = [_column_names(item) for item in node.elts]
        return None if any(n is None or len(n) != 1 for n in names) else [n[0] for n in names]
    if _text(node) is not None:
        return [node.value]
    if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute) and node.func.attr == "col":
        if len(node.args) == 1 and not node.keywords and _text(node.args[0]) is not None:
            return [node.args[0].value]
    return None


def _keys(call: ast.Call) -> tuple[list[str], list[str]] | None:
    """A ``join`` call's key columns on each side (FlowFrame's order: other, on, how, left_on, right_on)."""
    on = _keyword(call, "on", 1)
    if on is not None:
        names = _column_names(on)
        return (names, names) if names else None
    left, right = _column_names(_keyword(call, "left_on", 3)), _column_names(_keyword(call, "right_on", 4))
    if not left or not right or len(left) != len(right):
        return None
    return left, right


def _owner(columns: list[str], held: set[int], tables: dict[int, Table]) -> Table | None:
    """The one table a side holds that has every key column."""
    owners = [tables[i] for i in held if i in tables and all(c in tables[i].columns for c in columns)]
    return owners[0] if len(owners) == 1 else None


def _joins(
    tree: ast.Module, named: dict[str, int], tables: dict[int, Table]
) -> list[tuple[Table, tuple[str, ...], Table, tuple[str, ...]]]:
    """The joins the code makes between two catalog tables, once each, in the order they are written."""
    assigned = _single_assignments(tree)
    calls = [
        node
        for node in ast.walk(tree)
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute) and node.func.attr == "join"
    ]
    out, seen = [], set()
    for node in sorted(calls, key=lambda call: (call.func.end_lineno, call.func.end_col_offset)):
        keys = _keys(node)
        if keys is None:
            continue
        left = _owner(keys[0], _frames(node.func.value, named, assigned, _FOLLOWED), tables)
        right = _owner(keys[1], _frames(_other(node), named, assigned, _FOLLOWED), tables)
        if left is None or right is None or left.id == right.id:
            continue
        pairs = _pairs(left.id, keys[0], right.id, keys[1])
        if pairs not in seen:
            seen.add(pairs)
            out.append((left, tuple(keys[0]), right, tuple(keys[1])))
    return out


def _named_strings(tree: ast.Module) -> set[str]:
    """Every string the code names outside its source lines."""
    return {
        node.value
        for statement in tree.body
        if _source_call(statement) is None
        for node in ast.walk(statement)
        if isinstance(node, ast.Constant) and isinstance(node.value, str)
    }


def _places(tree: ast.Module, tables: dict[int, Table]) -> list[Place]:
    """Each table of a schema the person may change, the columns of it the code names, then each schema."""
    strings = _named_strings(tree)
    writable = [t for t in tables.values() if t.writable]
    places, schemas = [], {}
    for t in writable:
        places.append(Place("table", t.id, None, f"Table {t.name}"))
        places += [Place("column", t.id, c, f"Column {t.name}.{c}") for c in t.columns if c in strings]
        schemas.setdefault(t.namespace_id, t)
    places += [Place("schema", t.id, None, f"Instructions for schema {t.schema}") for t in schemas.values()]
    return places


def draft_messages(question: str, reason: str, k: Knowledge, withheld: Any) -> tuple[list[Message], set[int]]:
    """The draft's prompt: the question, the person's reason and the places a fact can go, each by its index. A place
    on a column kept back (``withheld``, a ``Withheld``), or on a table kept back whole, is left out, and every
    kept-back column's name is masked in the texts. Answers the messages and the indexes sent."""
    names = [n for t in k.tables.values() for n in withheld.names(t.id, t.columns)]
    lines, sent = [], set()
    for i, p in enumerate(k.places):
        if p.kind == "table" and withheld.whole_table(p.table_id):
            continue
        if p.kind == "column" and withheld.blocks(p.table_id, p.column):
            continue
        lines.append(f"{i}. {without_names(p.label, names)}")
        sent.add(i)
    user = "\n".join(
        [
            f"Question: {without_names(question, names)}",
            f"Why the answer was not right: {without_names(reason, names)}",
            "Places:",
            *(lines or ["(none)"]),
        ]
    )
    system = semantic_draft.system_prompt(PROMPT)
    return [Message(role="system", content=system), Message(role="user", content=user)], sent


def draft_sent(k: Knowledge, withheld: Any, sent: set[int]) -> record.Sent:
    """What the draft sends, as its record keeps it: the person's words and the labels of the places sent, so names
    and no values; one source per table, with the column places sent and the columns kept back."""
    sources = [
        {
            "name": t.key,
            "kind": "table",
            "columns": sum(1 for i in sent if k.places[i].kind == "column" and k.places[i].table_id == t.id),
            "rows_sampled": 0,
            "columns_kept_back": len(withheld.names(t.id, t.columns)),
        }
        for t in k.tables.values()
    ]
    return record.Sent(level="structure", sources=sources)


def read_draft(payload: dict[str, Any], sent: set[int]) -> tuple[int | None, str | None]:
    """The place the model picked, when it is one it was sent, and its words on one line."""
    place = payload.get("place")
    index = place if isinstance(place, int) and not isinstance(place, bool) and place in sent else None
    text = payload.get("text")
    words = " ".join(text.split())[:TEXT_CHARS] if isinstance(text, str) else ""
    return index, words or None


def _added(existing: Any, text: str) -> str:
    """``text`` put before a description already there, so the start the ask sends holds it."""
    before = existing.strip() if isinstance(existing, str) else ""
    if not before:
        return text
    return f"{text} {before}" if text[-1] in ".!?" else f"{text}. {before}"


def _settled(facts: Iterable[Any]) -> str:
    return "accepted" if all(f.status == ACCEPTED for f in facts) else "waiting"


def source_comment(question: str | None, drafted: bool = False) -> str:
    """The comment a fact or a join saved from an answer carries into its history: the question the answer was to, and
    that AI drafted the words when it did."""
    asked = " ".join((question or "").split())[:QUESTION_CHARS]
    said = f"From the answer to: {asked}" if asked else "From an answer."
    return f"{said} The words were drafted by AI." if drafted else said


def _read_chars(kind: str) -> int:
    """How much of the text at a place of ``kind`` the ask sends a model."""
    from flowfile_core.assistant import ask

    return ask.INSTRUCTION_CHARS if kind == "schema" else ask.DESCRIPTION_CHARS


def save_fact(
    service: SemanticModelService, k: Knowledge, place: Place, text: str, *, comment: str | None = None
) -> tuple[str, bool]:
    """Write ``text`` first at ``place`` as the person, with ``comment`` in its history: ``accepted`` when it counts
    at once, else ``waiting``, and whether the text there is now longer than the ask sends a model."""
    table = k.tables[place.table_id]
    snap, _scope = service.snapshot(table.namespace_id, accepted_only=True)
    if place.kind == "schema":
        before = snap.value("ai_instructions")
        after = f"{text}\n{before.strip()}" if isinstance(before, str) and before.strip() else text
        service.update_model(table.namespace_id, s.SemanticModelUpdate(ai_instructions=after), comment=comment)
        now, _scope = service.snapshot(table.namespace_id, accepted_only=True)
        status = "accepted" if now.value("ai_instructions") == after else "waiting"
        return status, len(" ".join(after.split())) > _read_chars(place.kind)
    shown = snap.table(table.key)
    if place.kind == "column":
        column = shown.column(place.column) if shown is not None else None
        value = _added(column.value("description") if column is not None else None, text)
        proposal = s.FieldProposal(
            kind="field", table_id=table.id, column=place.column, attribute="description", value=value
        )
    else:
        value = _added(shown.description if shown is not None else None, text)
        proposal = s.TableProposal(kind="table", table_id=table.id, attribute="description", value=value)
    status = _settled(service.propose(table.namespace_id, [proposal], comment=comment))
    return status, len(" ".join(value.split())) > _read_chars(place.kind)


def _clean_name(text: str) -> str:
    return re.sub(r"[^0-9A-Za-z_]+", "_", text).strip("_") or "join"


def _taken_names(service: SemanticModelService, k: Knowledge, table: Table) -> set[str]:
    """The names of every live join of the table's catalog, both layers, beside the answer's schemas' joins."""
    try:
        return k.join_names | {j.name for j in service.snapshot(table.catalog_id)[0].joins}
    except NotAuthorizedError:
        return k.join_names


def _join_name(join: Join, taken: set[str]) -> str:
    """A name for the join no live join of the catalog has: its tables', then with its columns, then numbered."""
    left, right = _clean_name(join.from_table.name), _clean_name(join.to_table.name)
    base = f"{left}_{right}"
    if base in taken:
        base = f"{left}_{_clean_name('_'.join(join.from_columns))}_{right}"
    name, n = base, 2
    while name in taken:
        name, n = f"{base}_{n}", n + 1
    return name


def remember(service: SemanticModelService, k: Knowledge, join: Join, *, comment: str | None = None) -> str:
    """Propose ``join`` as the person through the service's join check, with ``comment`` in its history; one the
    model holds is not proposed again."""
    if join.known is not None:
        return "accepted" if join.known == ACCEPTED else "waiting"
    proposal = s.JoinProposal(
        kind="join",
        name=_join_name(join, _taken_names(service, k, join.from_table)),
        from_table_id=join.from_table.id,
        to_table_id=join.to_table.id,
        from_columns=list(join.from_columns),
        to_columns=list(join.to_columns),
    )
    return _settled(service.propose(join.from_table.namespace_id, [proposal], comment=comment))


def _now() -> datetime:
    return datetime.now(UTC).replace(tzinfo=None)


def _sources(entries: Iterable[dict[str, Any]]) -> tuple[frozenset[int], frozenset[str]]:
    tables = frozenset(int(e["table_id"]) for e in entries if e.get("table_id"))
    files = frozenset(str(e["path"]) for e in entries if e.get("path"))
    return tables, files


def _right_answers(owner_id: int, table_ids: Iterable[int], files: Iterable[str]) -> list[RightAnswer]:
    """The owner's answers judged right over exactly these tables and files, newest first. Left out: one whose
    question or kept code depends on today's date (:func:`_depends_on_today`), and one whose kept code an answer of
    theirs judged not right after it ran too (Run again of it, or the same code asked again)."""
    wanted = (frozenset(int(t) for t in table_ids), frozenset(str(f) for f in files))
    now = _now()
    with get_db_context() as db:
        rows = (
            db.query(AssistantTask)
            .filter(
                AssistantTask.owner_id == owner_id,
                AssistantTask.kind == "ask",
                AssistantTask.verdict.in_(("right", "not_right")),
                AssistantTask.expires_at > now,
            )
            .order_by(AssistantTask.created_at.desc(), AssistantTask.id.desc())
            .all()
        )
        if not any(row.verdict == "right" for row in rows):
            return []
        unexpired = AssistantScratchFlow.expires_at.is_(None) | (AssistantScratchFlow.expires_at > now)
        flows: dict[int, AssistantScratchFlow] = {}
        for flow in (
            db.query(AssistantScratchFlow)
            .filter(AssistantScratchFlow.task_id.in_([row.id for row in rows]), unexpired)
            .order_by(AssistantScratchFlow.id)
        ):
            flows[flow.task_id] = flow
        rejected: dict[str, datetime] = {}
        for row in rows:
            flow = flows.get(row.id)
            if row.verdict == "not_right" and flow is not None and flow.code:
                at = row.verdict_at or datetime.min
                rejected[flow.code] = max(rejected.get(flow.code, at), at)
        out = []
        for row in rows:
            flow = flows.get(row.id)
            question = json.loads(row.request_json or "{}").get("question")
            if row.verdict != "right" or flow is None or not flow.code or not isinstance(question, str):
                continue
            if _sources(json.loads(flow.tables_json or "[]")) != wanted or _depends_on_today(question, flow.code):
                continue
            if rejected.get(flow.code, datetime.min) > (row.verdict_at or datetime.min):
                continue
            notes = json.loads(row.state_json or "{}").get("notes") or []
            warned = any(isinstance(n, dict) and n.get("kind") in _WARNING_NOTES for n in notes)
            out.append(RightAnswer(row.task_uuid, question, flow.code, row.verdict_at, warned))
        return out


def examples_for(owner_id: int, table_ids: Iterable[int], files: Iterable[str]) -> list[RightAnswer]:
    """Up to three of the owner's answers judged right over the same tables and files: question and kept code,
    newest first. One with a warning beside it is left out: its method is not one to teach."""
    return [a for a in _right_answers(owner_id, table_ids, files) if not a.warned][:EXAMPLES]


def _same_words(text: str) -> str:
    return " ".join(text.split()).casefold()


def _depends_on_today(question: str, code: str) -> bool:
    """Whether a question names a period relative to today ("last month", "this year"), or kept code holds a date or
    a year (:func:`_dated`)."""
    return bool(_TODAY_WORDS.search(_same_words(question))) or _dated(code)


def _dated(code: str) -> bool:
    """Whether kept code, its source lines aside, holds a date, a year or a period code (``2025Q3``, ``FY2026``,
    ``Dec 2026``, ``202507``): the model chose it on the day it was judged."""
    for statement in _parsed(code).body:
        if _source_call(statement) is not None:
            continue
        for node in ast.walk(statement):
            if not isinstance(node, ast.Constant) or isinstance(node.value, bool):
                continue
            if isinstance(node.value, int) and (node.value in _YEARS or _PERIOD_CODE.fullmatch(str(node.value))):
                return True
            text = node.value if isinstance(node.value, str) else ""
            if text and (_DATE.search(text) or _YEAR.fullmatch(text.strip()) or _PERIOD_CODE.search(text)):
                return True
    return False


def same_question(owner_id: int, question: str, table_ids: Iterable[int], files: Iterable[str]) -> RightAnswer | None:
    """The owner's newest answer judged right to the same question (case and extra spaces aside) over the same
    sources, as :func:`_right_answers` keeps them, or ``None``. A question about a period relative to today ("last
    month", "this year") finds none."""
    asked = _same_words(question)
    if _TODAY_WORDS.search(asked):
        return None
    return next((a for a in _right_answers(owner_id, table_ids, files) if _same_words(a.question) == asked), None)
