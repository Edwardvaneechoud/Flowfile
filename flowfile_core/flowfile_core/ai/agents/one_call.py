"""The canvas agent's one-call path: a strong model rewrites the whole flow as a script, and the notebook's reconcile
turns the difference into one staged change.

The model is shown the canvas as the notebook renders it (one cell per statement, each read on one line, a
``# columns:`` hint per step) and answers with the whole script as it should be after the change. Each top-level
statement of the reply is given a cell: a statement equal to a canvas cell's is that cell, unchanged (sent with the
canvas's own code); else one that assigns a name a canvas cell defines is that cell, changed; else it is a new cell.
Inside a cell the notebook matches nodes to canvas ids by type and order (``provenance``), so an edited line changes
its node instead of adding a twin.

A step leaves the canvas only when the reply says it means to: a comment line ``# removes: <name>, ...`` names each
statement of the canvas it deletes or takes a step out of (:func:`named_removals`). A canvas cell the reply leaves
out, or rewrites so that one of its nodes would go (another kind of step under its name, a step taken out of its
chain), stays as the canvas has it unless that line names it, and the rewritten statement becomes a new cell, staged
without the name. Whether a rewrite deletes a node is the reconcile's answer, so :func:`_keep_unnamed` keeps such a
cell and plans the push again until no unnamed cell loses a node; the change then says, in the app's words, how many
steps stayed. A change to a step's own settings deletes nothing and stays a change.

A script that changes nothing at all ends with the app's note and, beside it, the script's first comment line as the
model's own reason, so the person sees why nothing changed; when steps stayed against the script's will only the app's
sentence goes, since the comment may claim a removal that did not happen.

:func:`~flowfile_core.notebook.push.plan_push` gives the editor operations a push would apply, and nothing is
applied: they become one :class:`~flowfile_core.ai.diff.GraphDiff` for the review panel, which the person accepts
or rejects like the staged agent's change.

Nothing the model writes executes. The reply passes Simple build's pre-scan (``code_build.prescan``, plus visual
groups, which a proposed change cannot carry) before the notebook's exec-free interpreter sees it, and
:func:`prepare` refuses, with :class:`FallBack`, a canvas holding a node the code path may not touch (the node
policy's one-call rule, :func:`~flowfile_core.ai.node_policy.refused_by_one_call`) or a cell the pre-scan refuses;
the caller then takes the staged agent instead and says why. Where sharing is on, no cell that reaches the runner
holds a catalog lookup, as in Simple build. Where sharing is off, the cells may hold the canvas's own catalog reads
and the offered ones (below) and the runner makes their lookups, which that catalog, having no grants, checks none
of. This path, like ``POST /ai/generate``, runs outside the notebook's ``require_notebook_sync`` gate. The pre-scan
lets file reads through: the interpreter opens a file the script names to learn its columns only when the person may
read it, by the workspace check a read node makes (``flowfile_frame.native._canvas_probe``).

Where sharing is off (read at the time of the call) a canvas may hold Read from Catalog steps: that catalog has no
grants, so the lookup a reader cell makes skips none. Such a canvas is taken only when every table its readers read is
a table of this catalog (physical or virtual) of which the semantic model keeps nothing from AI, and that can be told
(:func:`_catalog_reads_refusal`); a masked name in the prompt could otherwise come back into a node through the
rewritten script. The reply may carry a catalog read only as the canvas has it or as one of the calls the message
offers, argument for argument (:func:`check_catalog_reads`). The offered calls are the session's catalog tables
(``session.catalog_offered``, built where sharing is off, none of which keeps anything from AI), each a plain
``ff.read_catalog_table(<name>, namespace_full_name=<schema>)`` under ``## Catalog tables you may read``
(:func:`offered_reads`), left out when the canvas and the list together pass the length budget. A staged change never
changes a Read from Catalog step of the canvas, and adds one only for an offered table, read plainly (no version,
history view or change feed), that passes the node policy's rule for an AI's catalog read, and pinned to that table
(:func:`_admitted_read`, :func:`stage`).

A run that only adds steps (``session.adds_only``: a question about the data, answered by the steps that work it
out) keeps every canvas cell as it is, whatever the reply leaves out, reuses the name of or names on its removes
line, and refuses a change that would still remove or alter one; when the reply left a step out or reused its name,
the change says in the app's words that every step stays, since the script's comment may describe the removal. A step
the change adds never takes the name of a step that stays. Such a run comes here also when steps are picked on the
canvas (any other run with a pick takes the stages): the message then names, in the app's words, the statements that
hold the picked steps (:func:`selected_steps`), so "this step" and "the input" can be read.
"""

from __future__ import annotations

import ast
import asyncio
import functools
import json
import logging
import re
from collections import defaultdict
from collections.abc import AsyncIterator
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from fastapi import HTTPException
from pydantic import ValidationError

from flowfile_core.ai import diff as diff_module
from flowfile_core.ai import node_policy, sessions
from flowfile_core.ai.agents.planner import PlannerEvent
from flowfile_core.ai.call import ModelUnavailable, ask_model
from flowfile_core.ai.local_model import code_build, oneshot
from flowfile_core.ai.providers.base import Message, Provider
from flowfile_core.ai.tools.formula_check import formula_refusal
from flowfile_core.notebook import compare, reconcile
from flowfile_core.schemas.schemas import get_settings_class_for_node_type

logger = logging.getLogger(__name__)

SURFACE = "agent_one_call"
MIN_REPLY_TOKENS = 4096
RATIONALE_MAX_LEN = 500
_PROMPT_PATH = Path(__file__).resolve().parent.parent / "prompts" / "agent_one_call.md"

_GROUP_REASON = "is not available here; a proposed change cannot carry a visual group"
REFUSED_FF: dict[str, str] = {**code_build.REFUSED_FF_NAMES, "FlowGroup": _GROUP_REASON}
REFUSED_METHODS: dict[str, str] = {**code_build.REFUSED_METHODS, "add_to_group": _GROUP_REASON}

CATALOG_READS: frozenset[str] = frozenset({"read_catalog_table", "read_catalog_sql"})
CATALOG_READ_REASON = (
    "is not available for a new or changed read; keep each catalog read of the current flow exactly as it is and "
    "build on its name"
)
OFFERED_HEADING = "## Catalog tables you may read"
OFFERED_READ_REASON = (
    f"is available for a new read only as a call listed under `{OFFERED_HEADING}`, written exactly as listed; keep "
    "each catalog read of the current flow exactly as it is"
)
_OFFERED_INTRO = (
    "These tables of the catalog are not read by this flow yet and may fit the request. Names and column types only; "
    "no rows were read. To read one, write its call exactly as listed, as a new statement with a new name. Read one "
    "only when the request needs data this flow does not hold. A request to change, clean, convert or check columns "
    "the flow already has is done with steps on the flow's own statements: never read another table in their place, "
    "also not one that looks like a finished version of the flow's data."
)
_WITH_CANVAS_READS: dict[str, str] = {k: v for k, v in REFUSED_FF.items() if k not in CATALOG_READS}

VALUES_OFF = "Sending data values is off, so it went step by step."
KEPT_BACK = "This flow reads a column kept back from AI, so it went step by step."
CANNOT_TELL = "Whether this flow reads a column kept back from AI could not be told, so it went step by step."
NOT_RENDERED = "This flow could not be written as a script."
CANNOT_REWRITE = "This flow has a step a one-step change cannot rewrite."
TOO_LONG = "This flow is too long to rewrite in one answer."
DID_NOT_BUILD = "The one-step change did not build, so the steps were taken one by one."
CANVAS_MOVED = "The flow changed while the change was being written."
UNCHANGED = "The model wrote the flow back as it stands."
KEPT_EVERY_STEP = "Adds the steps that work out the answer; every step already in the flow stays as it is."

CUT_OFF = "the reply was cut off before the script ended"
LEFT_OUT_EVERYTHING = (
    "the script leaves out every step of the current flow; send the whole flow back, with the statements you do "
    "not change exactly as they are"
)
CANNOT_CARRY = "the script changes something a proposed change cannot carry"
KEEP_EVERY_STEP = (
    "this request only adds steps; keep every statement of the current flow exactly as it is and write each new "
    "step as a new statement with a new name"
)

_REMOVES_LINE = re.compile(r"^\s*#\s*removes\s*:(.*)$", re.IGNORECASE)
_REMOVED_NAME = re.compile(r"([A-Za-z_]\w*)(?:\.\w+)*")


def kept_steps(count: int) -> str:
    """The change's words when ``count`` steps the reply would have removed stay, since it did not name them."""
    if count == 1:
        return "1 step the model would have removed stays as it is, since it did not say it meant to remove it."
    return f"{count} steps the model would have removed stay as they are, since it did not say it meant to remove them."


class FallBack(Exception):
    """The one-call path does not serve this run; ``reason`` is one plain sentence for the person."""

    def __init__(self, reason: str) -> None:
        super().__init__(reason)
        self.reason = reason


@dataclass
class _Cell:
    cell_id: str
    code: str
    node_ids: list[int]
    defines: set[str]
    key: str


@dataclass
class Prepared:
    """The canvas as the one-call path sees it: the rendering's fingerprint, its imports and node cells, the cells'
    canvas nodes, the live save-format nodes and the prompt block (empty on an empty canvas). ``menu`` is the
    message's section of the catalog tables the run may read and ``offered`` each listed call's statement key with its
    table's id; both empty where sharing is on or nothing was offered."""

    fingerprint: str
    imports: str
    cells: list[_Cell] = field(default_factory=list)
    provenance: dict[str, list[tuple[str, int]]] = field(default_factory=dict)
    live_nodes: dict[int, dict[str, Any]] = field(default_factory=dict)
    block: str = ""
    catalog_reads: set[str] = field(default_factory=set)
    selected: str = ""
    menu: str = ""
    offered: dict[str, int] = field(default_factory=dict)
    menu_samples: bool = False

    def cell(self, cell_id: str) -> _Cell:
        return next(c for c in self.cells if c.cell_id == cell_id)


def offered_reads(tables: list[dict[str, Any]], *, include_samples: bool = True) -> tuple[str, dict[str, int]]:
    """The message's section listing the catalog tables the session offers (``context.catalog.agent_menu``'s entries),
    one exact ``ff.read_catalog_table`` call per table, and each call's statement key with its table's id."""
    lines = [OFFERED_HEADING, _OFFERED_INTRO]
    offered: dict[str, int] = {}
    for table in tables:
        if not table.get("schema"):
            continue
        call = f"ff.read_catalog_table({json.dumps(table['name'])}, namespace_full_name={json.dumps(table['schema'])})"
        offered[code_build._statement_key(ast.parse(call, mode="eval").body)] = int(table["id"])
        head = f"- `{call}` (virtual table)" if table.get("virtual") else f"- `{call}`"
        lines.append(f"{head}: {table['description']}" if table.get("description") else head)
        more = f", … ({table['more']} more)" if table.get("more") else ""
        lines.append(f"  columns: {', '.join(f'{name} ({dtype})' for name, dtype in table['columns'])}{more}")
        samples = table.get("samples") if include_samples else None
        if isinstance(samples, dict) and samples:
            lines.append("  sample values:")
            for col_name, values in samples.items():
                lines.append(f"    - {col_name}: {values}")
    return ("\n".join(lines), offered) if offered else ("", {})


def selected_steps(prepared: Prepared, node_ids: list[int], flow: Any) -> str:
    """The app's sentence naming the steps picked on the canvas by the statements of the script that hold them, or
    ``""`` when none of them is in the script."""
    picked = set(node_ids)
    parts: list[str] = []
    for cell in prepared.cells:
        name = min(cell.defines) if cell.defines else None
        for index, node_id in enumerate(cell.node_ids):
            if node_id not in picked or name is None:
                continue
            shown = _shown_name(flow.get_node(node_id).node_type)
            if len(cell.node_ids) == 1:
                parts.append(f"the {shown} step `{name}`")
            else:
                parts.append(f"the {shown} step, step {index + 1} of {len(cell.node_ids)} in the chain `{name}`")
    if not parts:
        return ""
    return f"The person has selected on the canvas: {'; '.join(parts)}."


def _catalog_read_calls(tree: ast.AST) -> list[ast.Call]:
    """Every ``ff.read_catalog_table(...)`` and ``ff.read_catalog_sql(...)`` call in ``tree``."""
    return [
        node
        for node in ast.walk(tree)
        if isinstance(node, ast.Call)
        and isinstance(node.func, ast.Attribute)
        and isinstance(node.func.value, ast.Name)
        and node.func.value.id == "ff"
        and node.func.attr in CATALOG_READS
    ]


def check_catalog_reads(script: str, prepared: Prepared) -> None:
    """Refuse, with :class:`~flowfile_core.ai.local_model.code_build.CodeBuildRefusal`, any catalog read in the reply
    that is not one of the canvas's own or one of the calls the message offered, argument for argument; the name of a
    catalog read anywhere else (on another receiver, outside a call) is refused too."""
    try:
        tree = ast.parse(script)
    except SyntaxError:
        return
    keys = prepared.catalog_reads | prepared.offered.keys()
    allowed = {id(call.func) for call in _catalog_read_calls(tree) if code_build._statement_key(call) in keys}
    reason = OFFERED_READ_REASON if prepared.offered else CATALOG_READ_REASON
    for node in ast.walk(tree):
        if isinstance(node, ast.Attribute) and node.attr in CATALOG_READS and id(node) not in allowed:
            raise code_build.CodeBuildRefusal(f"`ff.{node.attr}` {reason}", getattr(node, "lineno", None))


def _catalog_reads_refusal(readers: list[Any]) -> str | None:
    """Why the one-call path may not take a canvas with these Read from Catalog steps, else ``None``: every table they
    read must be a table of this catalog that the semantic model keeps nothing of from AI, and each must be told. A
    reader's cell reads its table by name, so the name it stores must be the name of the table its id reads."""
    from flowfile_core.ai import data_rule
    from flowfile_core.catalog.constants import KEPT_ELSEWHERE_FORMAT
    from flowfile_core.catalog.repository import SQLAlchemyCatalogRepository
    from flowfile_core.catalog.service import CatalogService
    from flowfile_core.catalog.validators import format_full_name
    from flowfile_core.database.connection import get_db_context
    from flowfile_core.database.models import CatalogTable

    try:
        with get_db_context() as db:
            table_ids: set[int] = set()
            by_id: list[Any] = []
            for node in readers:
                settings = node.setting_input
                if getattr(settings, "sql_query", None):
                    table_ids.update(data_rule.query_tables(db, settings.sql_query))
                elif settings.catalog_table_id is not None:
                    table_ids.add(int(settings.catalog_table_id))
                    by_id.append(settings)
                else:
                    return CANNOT_TELL
            if not table_ids:
                return None
            rows = {row.id: row for row in db.query(CatalogTable).filter(CatalogTable.id.in_(table_ids)).all()}
            if len(rows) != len(table_ids) or any(
                row.table_type not in ("physical", "virtual") or row.storage_format == KEPT_ELSEWHERE_FORMAT
                for row in rows.values()
            ):
                return CANNOT_TELL
            catalog = CatalogService(SQLAlchemyCatalogRepository(db))
            for settings in by_id:
                row = rows[int(settings.catalog_table_id)]
                if settings.catalog_full_table_name:
                    named = format_full_name(catalog.resolve_namespace_full_name(row.namespace_id), row.name)
                    same = named == settings.catalog_full_table_name
                else:
                    same = settings.catalog_namespace_id == row.namespace_id
                if not same or settings.catalog_table_name != row.name:
                    return CANNOT_TELL
            physical_ids = sorted(row.id for row in rows.values() if row.table_type == "physical")
            virtual_ids = sorted(row.id for row in rows.values() if row.table_type == "virtual")
            if (physical_ids and data_rule.withheld_for(db, physical_ids)) or (
                virtual_ids and data_rule.virtual_tables_withheld(db, virtual_ids)
            ):
                return KEPT_BACK
    except Exception:
        logger.warning("one call: what the catalog reads keep from AI could not be read", exc_info=True)
        return CANNOT_TELL
    return None


@functools.cache
def system_prompt() -> str:
    """``prompts/agent_one_call.md`` plus the dialect block Simple build offers."""
    text = _PROMPT_PATH.read_text(encoding="utf-8")
    return f"{text.rstrip()}\n\n## Available calls\n\n{code_build.render_dialect_block()}\n"


def _event(name: str, payload: dict[str, Any]) -> PlannerEvent:
    return PlannerEvent.model_construct(event=name, payload=payload)


def _columns(schemas: dict, node_id: int) -> str:
    names = [c["name"] for c in (schemas.get(node_id) or {}).get("output-0") or []]
    cap = code_build._COLUMN_HINT_CAP
    return ", ".join(names[:cap]) + (", …" if len(names) > cap else "")


def _shown_name(node_type: str) -> str:
    """A node type's name as the app shows it, else its type in words."""
    from flowfile_core.configs.node_store import node_dict

    template = node_dict.get(node_type)
    return template.name if template is not None else str(node_type).replace("_", " ")


def _cannot_edit(node_type: str) -> str:
    name = _shown_name(node_type)
    article = "an" if name[:1].lower() in "aeiou" else "a"
    return f"A one-step change cannot edit {article} {name} step, so it went step by step."


def prepare(flow: Any, session: sessions.AgentSession) -> Prepared:
    """What the model is shown and what its reply is matched against; raises :class:`FallBack` for a canvas this
    path may not take. Renders and reads schemas, so call it in a thread."""
    from flowfile_core.notebook.push import seed_snapshot
    from flowfile_core.notebook.render import render

    nodes = list(getattr(flow, "nodes", None) or [])
    if nodes and not session.send_values:
        raise FallBack(VALUES_OFF)
    if nodes and session.kept_columns:
        raise FallBack(KEPT_BACK)
    for node in nodes:
        settings = node.setting_input
        if node_policy.refused_by_one_call(node.node_type, settings) or getattr(settings, "is_user_defined", False):
            raise FallBack(_cannot_edit(node.node_type))
    readers = [node for node in nodes if node.node_type == "catalog_reader"]
    if readers and (reason := _catalog_reads_refusal(readers)) is not None:
        raise FallBack(reason)
    try:
        rendering = render(flow)
        snapshot = seed_snapshot(flow)
    except Exception:
        logger.warning("one call: flow %s could not be rendered", getattr(flow, "flow_id", None), exc_info=True)
        raise FallBack(NOT_RENDERED) from None
    prepared = Prepared(
        fingerprint=rendering.code_fingerprint,
        imports=code_build._FLOWFILE_IMPORT,
        live_nodes={n["id"]: n for n in snapshot["flowfile_data"].get("nodes") or []},
    )
    hinted: list[str] = []
    for cell in rendering.cells:
        try:
            code_build.prescan(cell.code, _WITH_CANVAS_READS if readers else REFUSED_FF, REFUSED_METHODS)
        except code_build.CodeBuildRefusal as refusal:
            logger.info("one call: flow %s cell %s: %s", flow.flow_id, cell.cell_id, refusal.message)
            raise FallBack(CANNOT_REWRITE) from None
        prepared.catalog_reads.update(code_build._statement_key(c) for c in _catalog_read_calls(ast.parse(cell.code)))
        if cell.kind == "imports":
            prepared.imports = cell.code
            hinted.append(code_build._prompt_form(cell.code).rstrip())
            continue
        body = ast.parse(cell.code).body
        if cell.kind != "node" or cell.status != "code" or len(body) != 1 or not cell.node_ids:
            raise FallBack(CANNOT_REWRITE)
        node_ids = list(cell.node_ids)
        text = code_build._prompt_form(cell.code).rstrip()
        if last := _columns(snapshot["schemas"], node_ids[-1]):
            text = f"{text}  # columns: {last}"
        if len(node_ids) > 1 and (first := _columns(snapshot["schemas"], node_ids[0])):
            text = f"# columns after the first step: {first}\n{text}"
        hinted.append(text)
        prepared.cells.append(
            _Cell(cell.cell_id, cell.code, node_ids, set(cell.defines), code_build._statement_key(body[0]))
        )
        prepared.provenance[cell.cell_id] = [(flow.get_node(nid).node_type, nid) for nid in node_ids]
    if nodes:
        prepared.block = "\n".join(hinted)
    if len(prepared.block) > code_build.CONTEXT_CHAR_BUDGET:
        raise FallBack(TOO_LONG)
    prepared.selected = selected_steps(prepared, session.selected_node_ids, flow)
    # the offered tables go only where sharing is off, and only while the canvas still fits the budget with them
    if session.catalog_offered and not node_policy.refused_by_one_call("catalog_reader"):
        menu, offered = offered_reads(session.catalog_offered, include_samples=True)
        if len(prepared.block) + len(menu) <= code_build.CONTEXT_CHAR_BUDGET:
            prepared.menu, prepared.offered = menu, offered
            prepared.menu_samples = any(bool(t.get("samples")) for t in session.catalog_offered)
        else:
            menu, offered = offered_reads(session.catalog_offered, include_samples=False)
            if len(prepared.block) + len(menu) <= code_build.CONTEXT_CHAR_BUDGET:
                prepared.menu, prepared.offered = menu, offered
    return prepared


def _assigned(statement: ast.stmt) -> set[str]:
    return {n.id for n in ast.walk(statement) if isinstance(n, ast.Name) and isinstance(n.ctx, ast.Store)}


def named_removals(script: str) -> frozenset[str]:
    """The statement names on the reply's ``# removes:`` comment lines (``name.method`` names ``name``)."""
    names: set[str] = set()
    for line in script.splitlines():
        if found := _REMOVES_LINE.match(line):
            names.update(m.group(1) for m in _REMOVED_NAME.finditer(found.group(1)))
    return frozenset(names)


@dataclass
class _Match:
    cells: list[tuple[str, str]]
    changed: list[str]
    provenance: dict[str, list[tuple[str, int]]]
    first_line: dict[str, int]
    kept_aside: bool = False
    left_out: list[str] = field(default_factory=list)


def _with_kept(cells: list[tuple[str, str]], prepared: Prepared, held: set[str]) -> list[tuple[str, str]]:
    """``cells`` with each held canvas cell, as the canvas has it, right after the last cell placed of the canvas
    cells before it, so it reads what it reads on the canvas."""
    order = [c.cell_id for c in prepared.cells]
    cells = list(cells)
    for index, cell_id in enumerate(order):
        if cell_id not in held:
            continue
        before = set(order[:index])
        placed = [at for at, (cid, _) in enumerate(cells) if cid in before]
        cells.insert(max(placed) + 1 if placed else 1, (cell_id, prepared.cell(cell_id).code))
    return cells


def match(
    prepared: Prepared,
    script: str,
    *,
    adds_only: bool = False,
    removes: frozenset[str] | None = None,
    keep: frozenset[str] = frozenset(),
) -> _Match:
    """The reply's statements as notebook cells: equal to a canvas cell's statement is that cell unchanged, else
    assigning a name a free canvas cell defines is that cell changed, else a new cell; imports go to ``imports``.
    With ``adds_only`` no statement takes a canvas cell by its name, and every canvas cell comes first as the canvas
    has it, so the new cells only add steps.

    With ``removes`` (the names on the reply's removes line) a canvas cell no statement took stays as the canvas has
    it unless it defines one of those names (``left_out``), and so does every cell in ``keep``, whose statement
    becomes a new cell."""
    tree = ast.parse(script)
    imports: list[tuple[ast.stmt, str]] = []
    statements: list[tuple[ast.stmt, str]] = []
    for statement in tree.body:
        text = ast.get_source_segment(script, statement) or ""
        (imports if isinstance(statement, ast.Import) else statements).append((statement, text))
    free = [c.cell_id for c in prepared.cells if c.cell_id not in keep]
    taken: dict[int, str] = {}
    for index, (statement, _) in enumerate(statements):
        key = code_build._statement_key(statement)
        cell_id = next((cid for cid in free if prepared.cell(cid).key == key), None)
        if cell_id is not None:
            taken[index] = cell_id
            free.remove(cell_id)
    unchanged = set(taken)
    for index, (statement, _) in enumerate(statements):
        if index in taken or adds_only:
            continue
        names = _assigned(statement)
        cell_id = next((cid for cid in free if prepared.cell(cid).defines & names), None)
        if cell_id is not None:
            taken[index] = cell_id
            free.remove(cell_id)
    if prepared.cells and not taken and not adds_only and not keep:
        raise code_build.CodeBuildRefusal(LEFT_OUT_EVERYTHING)
    left_out = [] if removes is None else [cid for cid in free if not prepared.cell(cid).defines & removes]
    cells = [("imports", "\n".join(text for _, text in imports) or prepared.imports)]
    first_line = {"imports": imports[0][0].lineno} if imports else {}
    if adds_only:
        cells.extend((c.cell_id, c.code) for c in prepared.cells)
        first_line.update({cell_id: statements[index][0].lineno for index, cell_id in taken.items()})
    changed: list[str] = []
    new = 0
    for index, (statement, text) in enumerate(statements):
        if adds_only and index in taken:
            continue
        cell_id = taken.get(index)
        if cell_id is None:
            new += 1
            cell_id = f"new-{new}"
        if index in unchanged:
            cells.append((cell_id, prepared.cell(cell_id).code))
        else:
            cells.append((cell_id, text))
            changed.append(cell_id)
        first_line[cell_id] = statement.lineno
    held = set(keep) | set(left_out)
    if held:
        cells = _with_kept(cells, prepared, held)
    kept = [c.cell_id for c in prepared.cells] if adds_only else [*taken.values(), *held]
    provenance = {cid: prepared.provenance[cid] for cid in kept}
    defined = {name for c in prepared.cells for name in c.defines}
    kept_aside = adds_only and (
        len(taken) < len(prepared.cells)
        or any(_assigned(statement) & defined for index, (statement, _) in enumerate(statements) if index not in taken)
    )
    return _Match(
        cells=cells,
        changed=changed,
        provenance=provenance,
        first_line=first_line,
        kept_aside=kept_aside,
        left_out=left_out,
    )


@dataclass
class _Caller:
    id: int


def _plan(flow: Any, session: sessions.AgentSession, prepared: Prepared, matched: _Match):
    """The reconcile plan of a push of ``matched``, without applying it; a refusal names the script's line."""
    from flowfile_core.notebook.push import NotebookPushRequest, plan_push

    request = NotebookPushRequest(
        flow_id=flow.flow_id,
        cells=matched.cells,
        changed_cell_ids=matched.changed,
        provenance=matched.provenance,
        code_fingerprint=prepared.fingerprint,
    )
    try:
        plan, _ = plan_push(flow, _Caller(session.user_id), request)
    except HTTPException as exc:
        if exc.status_code == 409:
            raise FallBack(CANVAS_MOVED) from None
        detail = exc.detail if isinstance(exc.detail, dict) else {}
        if exc.status_code != 422 or not detail.get("message"):
            raise
        first = matched.first_line.get(detail.get("cell_id") or "")
        line = detail.get("line")
        raise code_build.CodeBuildRefusal(
            str(detail["message"]).replace(code_build._NEEDS_KERNEL, ""),
            first + line - 1 if first and line else first,
            raised=detail.get("kind") == "error",
        ) from None
    return plan


_READ_FIELDS = (
    "source", "catalog_table_id", "sql_query", "delta_version", "scd2_view", "scd2_as_of", "cdc_mode",
    "cdc_from_version", "cdc_from_timestamp", "cdc_consumer_name", "cdc_start", "cdc_include_preimage",
)  # fmt: skip


def _keeps_catalog_read(node: Any, settings: dict[str, Any]) -> bool:
    """Whether a changed cell's Read from Catalog step still reads what the canvas step reads, the same way."""
    live = getattr(node, "setting_input", None)
    if live is None:
        return False
    try:
        new = type(live).model_validate(settings)
    except ValidationError:
        return False
    return all(getattr(live, name, None) == getattr(new, name, None) for name in _READ_FIELDS)


def _admitted_read(settings: dict[str, Any], prepared: Prepared, session: sessions.AgentSession) -> dict[str, Any]:
    """A new Read from Catalog step's settings, pinned to its table, when it is a plain read (no version, history view
    or change feed) of a table the message offered that the node policy's rule lets an AI add; else a refusal for the
    repair round."""
    from flowfile_core.schemas.input_schema import NodeCatalogReader

    refusal = code_build.CodeBuildRefusal(f"`ff.read_catalog_table` {OFFERED_READ_REASON}")
    try:
        reader = NodeCatalogReader.model_validate({**settings, "user_id": session.user_id})
    except ValidationError:
        raise refusal from None
    if not node_policy.one_call_adds_catalog_read(reader):
        raise refusal
    pinned = node_policy.catalog_read_check(reader, session.user_id, virtual=True)
    if pinned is None or pinned.catalog_table_id not in set(prepared.offered.values()):
        raise refusal
    return pinned.model_dump(mode="json")


def _refuse_node(node_type: str, settings: dict[str, Any]) -> None:
    if code_build.refused_node_type(node_type, settings) or settings.get("is_user_defined"):
        label = settings.get("description") or node_type
        what = "a Polars Code node" if node_type == "polars_code" else f"a {node_type} node"
        raise code_build.CodeBuildRefusal(
            f"the step `{label}` becomes {what}, which a proposed change does not place; "
            "rewrite it with the listed methods"
        )


def _refuse_formula(node_type: str, settings: dict[str, Any]) -> None:
    """Refuse a Formula step whose text cannot run. Syntax only: a script may change the step's input as well."""
    if node_type != "formula":
        return
    try:
        entries = get_settings_class_for_node_type(node_type).model_validate(settings).entries
    except ValidationError:
        return
    detail = formula_refusal(entries, None, trust="none")
    if detail is not None:
        label = settings.get("description") or node_type
        raise code_build.CodeBuildRefusal(f"the step `{label}` holds formula text that cannot run. {detail}")


def _changed_settings(flow: Any, session: sessions.AgentSession, prepared: Prepared, op) -> dict[str, Any] | None:
    """The new settings of a live node, or ``None`` when only its name moves."""
    node_id = int(op.settings["node_id"])
    node = flow.get_node(node_id)
    old = node.setting_input.model_dump(mode="json")
    new = {**op.settings, "user_id": session.user_id}
    for key in ("pos_x", "pos_y", "group_id", "node_reference", "cache_results", "execution_location"):
        if key in old:
            new[key] = old[key]
    settings_class = get_settings_class_for_node_type(op.node_type)
    try:
        new = settings_class.model_validate(new).model_dump(mode="json")
    except ValidationError as exc:
        label = op.settings.get("description") or op.node_type
        reason = exc.errors()[0].get("msg")
        raise code_build.CodeBuildRefusal(
            f"the step `{label}` gives settings a {op.node_type} node does not take: {reason}"
        ) from None
    live = prepared.live_nodes.get(node_id)
    same_description = live is not None and reconcile.user_description(live) == (op.settings.get("description") or "")
    if same_description and compare.settings_equal(old, new, op.node_type):
        return None
    return new


def stage(flow: Any, session: sessions.AgentSession, prepared: Prepared, plan, rationale: str | None):
    """The plan's operations as one registered :class:`GraphDiff`; ``None`` when nothing is left to stage."""
    ops = list(plan.operations)
    added = {op.node_id: op for op in ops if op.op == "add_node"}
    deleted = {op.node_id for op in ops if op.op == "delete_node"}
    if added.keys() & deleted:
        raise code_build.CodeBuildRefusal(CANNOT_CARRY)
    staying = {
        ref
        for node in getattr(flow, "nodes", None) or []
        if node.node_id not in deleted and (ref := getattr(node.setting_input, "node_reference", None))
    }
    connects: dict[int, list[Any]] = defaultdict(list)
    for op in ops:
        if op.op == "connect":
            connects[op.connection.input_connection.node_id].append(op.connection)
    additions: list[diff_module.StagedAddition] = []
    modifications: list[diff_module.StagedSettingsUpdate] = []
    connections_added: list[diff_module.StagedConnection] = []
    deletions: list[diff_module.StagedDeletion] = []
    connections_removed: list[diff_module.StagedConnection] = []
    staged_adds: set[int] = set()
    for op in ops:
        if op.op in ("add_node", "connect"):
            continue
        if op.op == "delete_connection":
            connections_removed.append(diff_module.StagedConnection(connection=op.connection.model_dump(mode="json")))
        elif op.op == "delete_node":
            node = flow.get_node(op.node_id)
            digest = node.settings_digest() if node is not None else None
            deletions.append(diff_module.StagedDeletion(delete_node_id=op.node_id, settings_digest=digest))
        elif op.op == "update_settings" and int(op.settings["node_id"]) in added:
            node_id = int(op.settings["node_id"])
            if op.node_type == "catalog_reader":
                given = _admitted_read(op.settings, prepared, session)
            else:
                _refuse_node(op.node_type, op.settings)
                _refuse_formula(op.node_type, op.settings)
                given = op.settings
            add = added[node_id]
            upstream, right = [], None
            for connection in connects.pop(node_id, []):
                source = connection.output_connection.node_id
                from_main = connection.output_connection.connection_class == reconcile.DEFAULT_HANDLE
                slot = connection.input_connection.connection_class
                if from_main and slot == reconcile.MAIN:
                    upstream.append(source)
                elif from_main and slot == reconcile.RIGHT and right is None:
                    right = source
                else:
                    connections_added.append(
                        diff_module.StagedConnection(connection=connection.model_dump(mode="json"))
                    )
            settings = {
                **given,
                "flow_id": flow.flow_id,
                "pos_x": add.pos_x,
                "pos_y": add.pos_y,
                "user_id": session.user_id,
            }
            # a name a step that stays keeps would name two steps
            if settings.get("node_reference") in staying:
                settings["node_reference"] = None
            additions.append(
                diff_module.StagedAddition(
                    node_type=op.node_type,
                    settings=settings,
                    insertion_context=diff_module.StagedInsertionContext(
                        upstream_node_ids=upstream, right_input_node_id=right, pos_x=add.pos_x, pos_y=add.pos_y
                    ),
                )
            )
            staged_adds.add(node_id)
        elif op.op == "update_settings":
            live = flow.get_node(int(op.settings["node_id"]))
            if op.node_type == "catalog_reader" and _keeps_catalog_read(live, op.settings):
                continue
            _refuse_node(op.node_type, op.settings)
            new = _changed_settings(flow, session, prepared, op)
            if new is None:
                continue
            _refuse_formula(op.node_type, new)
            node = flow.get_node(int(op.settings["node_id"]))
            modifications.append(
                diff_module.StagedSettingsUpdate(
                    node_id=node.node_id,
                    node_type=op.node_type,
                    old_settings=node.setting_input.model_dump(mode="json"),
                    new_settings=new,
                    settings_digest=node.settings_digest(),
                )
            )
        else:
            raise code_build.CodeBuildRefusal(CANNOT_CARRY)
    if staged_adds != set(added):
        raise code_build.CodeBuildRefusal(CANNOT_CARRY)
    into_live = set(connects)
    for target in list(connects):
        connections_added.extend(
            diff_module.StagedConnection(connection=c.model_dump(mode="json")) for c in connects.pop(target)
        )
    if session.adds_only and (deletions or modifications or connections_removed or into_live):
        raise code_build.CodeBuildRefusal(KEEP_EVERY_STEP)
    if not (additions or modifications or connections_added or deletions or connections_removed):
        return None
    if not rationale:
        rationale = f"Proposed: {len(additions)} added, {len(modifications)} changed, {len(deletions)} removed."
    elif deletions:
        rationale = f"Removes {len(deletions)} step{'' if len(deletions) == 1 else 's'}. {rationale}"
    graph_diff = diff_module.GraphDiff(
        session_id=session.session_id,
        flow_id=session.flow_id,
        user_id=session.user_id,
        surface=session.surface,
        additions=additions,
        modifications=modifications,
        connections_added=connections_added,
        deletions=deletions,
        connections_removed=connections_removed,
        rationale=rationale[:RATIONALE_MAX_LEN],
    )
    diff_module.register_diff(graph_diff)
    return graph_diff


def _leading_comment(script: str) -> str | None:
    """The script's first line, the removes line aside, when it is a comment (the prompt asks for one saying what
    changed)."""
    first = next((line.strip() for line in script.splitlines() if line.strip() and not _REMOVES_LINE.match(line)), "")
    if not first.startswith("#"):
        return None
    return first.lstrip("#").strip()[:RATIONALE_MAX_LEN] or None


@dataclass
class _Outcome:
    """A staged change, else the model's answer (``rationale``) or, for a script that stages nothing, ``note``: the
    app's sentence, which says what happened. Beside the note, ``rationale`` is the script's first comment line, the
    model's own reason, only when the script changed nothing at all.

    ``told_later`` is what the session keeps for later requests: the app's sentence first, then the model's reason
    marked as the model's."""

    graph_diff: diff_module.GraphDiff | None = None
    rationale: str | None = None
    note: str | None = None

    @property
    def told_later(self) -> str | None:
        if self.note and self.rationale:
            return f"{self.note} The model says: {self.rationale}"[:RATIONALE_MAX_LEN]
        return self.rationale or self.note


def _keep_unnamed(
    flow: Any, session: sessions.AgentSession, prepared: Prepared, script: str, removes: frozenset[str], plan
) -> tuple[Any, set[int]]:
    """The plan once every canvas cell that would lose a node, and is not named on the removes line, is kept as the
    canvas has it (its statement a new cell), and the nodes those cells would have lost."""
    owner = {nid: c.cell_id for c in prepared.cells for nid in c.node_ids}
    keep: set[str] = set()
    lost: set[int] = set()
    for _ in prepared.cells:
        unnamed = {nid for nid in plan.deletions if nid in owner and not prepared.cell(owner[nid]).defines & removes}
        more = {owner[nid] for nid in unnamed} - keep
        if not more:
            break
        keep |= more
        lost |= unnamed
        matched = match(prepared, script, removes=removes, keep=frozenset(keep))
        plan = _plan(flow, session, prepared, matched)
    return plan, lost


def _read_reply(
    content: str, finish_reason: str | None, *, flow: Any, session: sessions.AgentSession, prepared: Prepared
) -> _Outcome:
    """The reply as a staged change, an answer, or a :class:`CodeBuildRefusal` for the repair round."""
    script = code_build.extract_code(content)
    if script is None:
        answer = oneshot.extract_answer(content)
        if answer is not None:
            return _Outcome(rationale=answer[:RATIONALE_MAX_LEN])
        raise code_build.CodeBuildRefusal(code_build.NO_BLOCK)
    if finish_reason == "length" or content.count("```") % 2 == 1:
        raise code_build.CodeBuildRefusal(CUT_OFF)
    reads = bool(prepared.catalog_reads or prepared.offered)
    if reads:
        if node_policy.refused_by_one_call("catalog_reader"):
            raise FallBack(_cannot_edit("catalog_reader"))
        check_catalog_reads(script, prepared)
    code_build.prescan(script, _WITH_CANVAS_READS if reads else REFUSED_FF, REFUSED_METHODS)
    removes = None if session.adds_only else named_removals(script)
    matched = match(prepared, script, adds_only=session.adds_only, removes=removes)
    plan = _plan(flow, session, prepared, matched)
    stayed = {nid for cid in matched.left_out for nid in prepared.cell(cid).node_ids}
    if removes is not None:
        plan, lost = _keep_unnamed(flow, session, prepared, script, removes, plan)
        stayed |= lost
    # the script's comment may describe a step it left out or renamed, which stays
    if matched.kept_aside:
        rationale = KEPT_EVERY_STEP
    elif stayed:
        rationale = kept_steps(len(stayed))
    else:
        rationale = _leading_comment(script)
    graph_diff = stage(flow, session, prepared, plan, rationale)
    if graph_diff is not None:
        return _Outcome(graph_diff=graph_diff, rationale=graph_diff.rationale)
    if stayed:
        return _Outcome(note=kept_steps(len(stayed)))
    return _Outcome(note=UNCHANGED, rationale=None if matched.kept_aside else _leading_comment(script))


async def run(
    *,
    session: sessions.AgentSession,
    flow: Any,
    provider: Provider,
    prepared: Prepared,
    max_tokens: int,
    usage: dict[str, int] | None,
) -> AsyncIterator[PlannerEvent]:
    """The one-call run's events: ``started``, then ``complete`` (a staged change, or none with the model's reply),
    ``error`` when the model gives no answer or ``abort``; raises :class:`FallBack` when the script still fails after
    its one repair round or the canvas moved meanwhile."""
    yield _event("started", {"path": "one_call", "session_id": session.session_id})
    asked = code_build.user_message(session.user_prompt, code_build.CanvasContext(block=prepared.block))
    if prepared.selected:
        asked = f"{asked}\n## Selected on the canvas\n{prepared.selected}"
    if prepared.menu:
        asked = f"{asked}\n{prepared.menu}"
    messages = [Message(role="system", content=system_prompt()), Message(role="user", content=asked)]
    for attempt in range(code_build.REPAIR_ROUNDS + 1):
        try:
            response = await ask_model(
                provider,
                messages,
                surface=SURFACE,
                user_id=session.user_id,
                usage=usage,
                max_tokens=max(max_tokens, MIN_REPLY_TOKENS),
                session_id=session.session_id,
            )
        except ModelUnavailable as exc:
            session.status = "failed"
            session.touch()
            yield _event("error", {"message": str(exc)})
            return
        session.step_count += 1
        session.touch()
        if session.status == "aborted":
            yield _event("abort", {"session_id": session.session_id})
            return
        content = response.content or ""
        try:
            outcome = await asyncio.to_thread(
                _read_reply, content, response.finish_reason, flow=flow, session=session, prepared=prepared
            )
        except code_build.CodeBuildRefusal as refusal:
            logger.info("one call attempt %d refused at line %s: %s", attempt + 1, refusal.line, refusal.message)
            messages = [
                *messages,
                Message(role="assistant", content=content),
                Message(
                    role="user",
                    content=code_build.repair_message(
                        refusal, values=session.send_values, kept=frozenset(session.kept_columns)
                    ),
                ),
            ]
            continue
        except FallBack:
            raise
        except Exception:
            logger.exception("one call: session %s failed while staging", session.session_id)
            raise FallBack(DID_NOT_BUILD) from None
        graph_diff = outcome.graph_diff
        session.diff_id = graph_diff.diff_id if graph_diff is not None else None
        session.rationale = outcome.told_later
        session.status = "completed"
        session.touch()
        yield _event(
            "complete",
            {
                "session_id": session.session_id,
                "diff_id": session.diff_id,
                "op_count": graph_diff.op_count if graph_diff is not None else 0,
                "rationale": outcome.rationale,
                "diff_payload": graph_diff.model_dump(mode="json") if graph_diff is not None else None,
                "stopped_early": False,
                "applied": [],
                "path": "one_call",
                **({"note": outcome.note} if outcome.note else {}),
            },
        )
        return
    raise FallBack(DID_NOT_BUILD)
