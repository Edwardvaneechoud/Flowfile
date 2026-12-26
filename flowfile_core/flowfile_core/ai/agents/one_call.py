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

Beside the flow the message carries what its sources hold (:mod:`flowfile_core.ai.context.source_facts`), and of the
files the request names: each column's type, a few values, its lowest and highest, and whether a value repeats, so a
percentage, a text date or a repeating key is seen before a script is written. Values go only when the run may send
them; else the names and types of a named file go alone.

The instructions are the sections of ``prompts/agent_one_call.md`` that apply (:func:`applying`): facts the server
has, never the words of the request. A fact that cannot be told sends its section. The system message holds the
sections the canvas and its own sources bring (:func:`_of_the_flow`), so it stays the same while a person works on one
flow and a provider's prompt cache is reused; a section that applies only because of a file this message names or the
catalog tables it lists goes at the start of the message, before the flow and the request (:func:`of_the_message`), in
the same words. How to read the message's section on what the sources hold goes only with that section, and what it
says of values only when values are shown. How a table is saved goes whole only in the repair round of a refused reply
that writes a catalog table, and the sections on joins, text and dates that were left out go in the repair round of
any refused reply (:func:`_unsent_rules`): what a request brings can stay unseen, as a table typed in it does.

The "Available calls" block is Simple build's with what this path does otherwise (:func:`available_calls`): the formula
form of ``with_columns``, the one catalog write where the person has a schema to write to, and no ``ff.len``, which
builds nowhere here.

A reply may say that the request needs a step the script has no call for, and name that step (:func:`_steps_named`,
from the list :func:`other_steps` ends the prompt with); :attr:`FallBack.steps` hands the names to the stages, and
:attr:`FallBack.facts` what was read of the sources, each named by its step, so the stages need not read it again.

A step the script dialect has no call for (Polars code, SQL, a union, a fuzzy match, a file writer) is shown as one
fixed line, ``name = ff.fixed_step("name", <inputs>)``: the reply keeps it as it is, the canvas's own code takes its
place before the notebook sees the script, and a reply that changes or removes it is refused.

What the change does is said by the app, from the change (:func:`flowfile_core.ai.diff_checks.summary`), with the
model's first comment under it as the model's note. A script that only reads, or whose comment names a kind of step it
neither adds nor changes, gets one more round before it is staged (:func:`_unkept_claim`).

:func:`~flowfile_core.notebook.push.plan_push` gives the editor operations a push would apply, and nothing is
applied: they become one :class:`~flowfile_core.ai.diff.GraphDiff` for the review panel, which the person accepts
or rejects like the staged agent's change.

Nothing the model writes executes. The reply passes Simple build's pre-scan (``code_build.prescan``, plus visual
groups, which a proposed change cannot carry) before the notebook's exec-free interpreter sees it, and
:func:`prepare` refuses, with :class:`FallBack`, a canvas holding a node the code path may not touch (the node
policy's one-call rule, :func:`~flowfile_core.ai.node_policy.refused_by_one_call`) or a cell the pre-scan refuses;
the caller then takes the staged agent instead and says why. The cells may hold the canvas's own catalog reads and
the offered ones (below); the runner makes their lookups as the person, so a table that is not theirs to use is not
read. The pre-scan
lets file reads through: the interpreter opens a file the script names to learn its columns only when the person may
read it, by the workspace check a read node makes (``flowfile_frame.native._canvas_probe``).

A canvas may hold Read from Catalog steps. Such a canvas is taken only when every table its readers read is
a table of this catalog (physical or virtual) of which the semantic model keeps nothing from AI, and that can be told
(:func:`_catalog_reads_refusal`); a masked name in the prompt could otherwise come back into a node through the
rewritten script. The reply may carry a catalog read only as the canvas has it or as one of the calls the message
offers, argument for argument (:func:`check_catalog_reads`). The offered calls are the session's catalog tables
(``session.catalog_offered``, tables the person may read, none of which keeps anything from AI), each a plain
``ff.read_catalog_table(<name>, namespace_full_name=<schema>)`` under ``## Catalog tables you may read``
(:func:`offered_reads`), left out when the canvas and the list together pass the length budget. A staged change never
changes a Read from Catalog step of the canvas, and adds one only for an offered table, read plainly (no version,
history view or change feed), that passes the node policy's rule for an AI's catalog read, and pinned to that table
(:func:`_admitted_read`, :func:`stage`).

A reply may save a result as a new catalog table with one call, ``.write_catalog_table("name",
namespace_full_name="catalog.schema", write_mode="error")``, for a schema the message lists
(``session.catalog_schemas``; :func:`check_catalog_writes`). :func:`stage` passes the step through
:func:`~flowfile_core.ai.context.catalog_targets.new_table`, as the stages do. A writer already on the canvas is a fixed
line.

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
from collections import Counter, defaultdict
from collections.abc import AsyncIterator
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Any

from fastapi import HTTPException
from pydantic import ValidationError

from flowfile_core.ai import diff as diff_module
from flowfile_core.ai import diff_checks, node_policy, sessions
from flowfile_core.ai.agents.planner import PlannerEvent
from flowfile_core.ai.call import ModelUnavailable, ask_model
from flowfile_core.ai.context import catalog_targets, source_facts
from flowfile_core.ai.diff_checks import RATIONALE_MAX_LEN
from flowfile_core.ai.json_payload import parse_json_payload
from flowfile_core.ai.local_model import code_build, oneshot
from flowfile_core.ai.memory import latest_message
from flowfile_core.ai.providers.base import Message, Provider
from flowfile_core.ai.tools.classification import classify_node_type
from flowfile_core.ai.tools.formula_check import formula_refusal
from flowfile_core.ai.tools.meta_ops import PICKABLE_NODE_TYPES
from flowfile_core.notebook import compare, reconcile
from flowfile_core.schemas.schemas import get_settings_class_for_node_type

logger = logging.getLogger(__name__)

SURFACE = "agent_one_call"
BLOCK_CHARS = 16_000
FACTS_CHARS = 10_000
COLUMNS_SHOWN = 40
MIN_REPLY_TOKENS = 4096
_PROMPT_PATH = Path(__file__).resolve().parent.parent / "prompts" / "agent_one_call.md"
_SECTION_MARK = re.compile(r"^<!-- (\w+) -->\n", re.MULTILINE)
_TEXT_TYPES: frozenset[str] = frozenset({"String", "Categorical", "Enum"})
_DATE_TYPES: frozenset[str] = frozenset({"Date", "Datetime"})
_DATE_HINT = re.compile(r"\((?:Date|Datetime)\b")
_DATE_OR_NUMBER = re.compile(r"^\W*\d|\d[-/.,:]\d|[$€£¥]|[^\W\d_][.,]?\s+\d")
"""A shown text value that may be a date or a number: it starts with a digit, holds two digits with a date or
number sign between them, a currency sign, or a word and then a number (``Jan 3, 2026``, ``EUR 12``). A code such as
``P1`` is none."""

CUSTOM_NODES_LISTED = 30
CUSTOM_TITLE_CHARS = 60
_HAS_A_CALL: frozenset[str] = frozenset(
    {
        "catalog_reader", "catalog_writer", "data_cleansing", "filter", "formula", "group_by", "join", "manual_input",
        "pivot", "read", "record_id", "sample", "select", "sort", "text_to_rows", "unique", "unpivot",
    }
)  # fmt: skip
"""The steps the script's calls make; every other step a run may add is listed by :func:`other_steps`."""
_STEP_WORDS: dict[str, str] = {
    "dynamic_rename": "many columns renamed by a rule",
    "explode_hierarchy": "every level of a bill of materials",
    "explore_data": "charts in the app",
    "fuzzy_match": "a join on names that are only similar",
    "gate": "go on only under a condition",
    "graph_solver": "groups of linked records",
    "multi_field_formula": "one formula on many columns",
    "polars_code": "code, when no other step does it",
    "random_split": "train and test parts",
    "record_count": "how many rows, which the calls can count too",
    "run_flow": "another saved flow",
    "sql_query": "SQL on the flow's tables",
    "union": "tables under each other",
    "wait_for": "one branch after another",
    "window_functions": "running totals, ranks, moving averages",
}
"""What a step does, where neither its type nor its name in the app says it."""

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
OTHER_STEPS = "This needs a step the one-step change does not have, so the steps were taken one by one."
CANVAS_MOVED = "The flow changed while the change was being written."
UNCHANGED = "The model wrote the flow back as it stands."
KEPT_EVERY_STEP = "Adds the steps that work out the answer; every step already in the flow stays as it is."

FACTS_HEADING = "## What the data holds"
_FACTS_INTRO = (
    "Read from the sources themselves: each column's type, some of its values and whether a value repeats. Build on "
    "what is shown here, not on what a column's name suggests."
)
_NAMES_INTRO = "The columns of the files the request names, with their types."
FIXED_STEP = "fixed_step"
FIXED_REASON = (
    "is a line of the current flow that stays exactly as it is; keep it word for word and build on its name, or send "
    "the `needs_other_steps` block when the request is about that step"
)
_FIXED_TYPES: frozenset[str] = frozenset({"polars_code", "sql_query", "output", "catalog_writer"})
_WRITER_TYPES: frozenset[str] = frozenset({"output", "catalog_writer"})
"""The fixed steps nothing can be built on, so what they give is no data the request can meet."""
WRITE_CALL = "write_catalog_table"
TELL_INSTEAD = "To tell or ask the person something, send the `answer` block instead of a script."
WRITE_REASON = (
    'makes a new catalog table only as `.write_catalog_table("<name>", namespace_full_name="<schema>", '
    'write_mode="error")`, with a schema listed under `## Catalog schemas you may write a new table to`'
)
WRITE_IS_LAST = (
    "saves the table and nothing can read from it. Make the later step read from the step above the save, by that "
    "step's name"
)

CUT_OFF = "the reply was cut off before the script ended"
NOTHING_CHANGED = (
    "That script is the current flow with nothing changed, so nothing would happen. Send exactly one of these:\n"
    '- `{"already_gives": "<name of the statement>"}` in a json block, only when a statement of the current flow '
    "already gives everything that was asked.\n"
    '- `{"needs_other_steps": "<what the listed calls cannot do>", "steps": ["<step>"]}` in a json block, when the '
    "listed calls cannot do what was asked.\n"
    "- The whole script with the change in it, when the listed calls can do it."
)
CANNOT_FIX = (
    "Rewrite the whole script and fix this. Keep the same steps. Do all of what was asked: never drop a part of it "
    "to make the script build. Output one ```python block, or the `needs_other_steps` block when the listed calls "
    "cannot do it."
)
"""The last line of this path's repair turn, in place of Simple build's, which asks for a script only."""
MORE_HEADING = "## More instructions for this request"
REQUEST_HEADING = "# This request"
"""Above the flow and the request when instructions stand before them, so the examples among those end there."""
_MORE_INTRO = "These apply because of a file the request names or the catalog tables listed below."
_MORE_EXAMPLES = "Each `User:` block among them is an example of another flow with its reply, not this request."
_MORE_END = f"The request to answer comes after them, under `{REQUEST_HEADING}`."
UNSENT_HEADING = "## More instructions for this script"
_UNSENT_INTRO = "These are about joins and about text, dates and numbers written as text, and were not sent before."
_UNSENT_END = "What failed in your script is said after them."
_OF_THE_DATA: frozenset[str] = frozenset({"dates", "look_up", "spelling", "typed_text"})
"""The conditions of the sections chosen by what the sources hold (:func:`applying`)."""
NO_SCHEMA_HEADING = "## Saving in the catalog"
"""Above the sentence that says why nothing can be saved. Not the heading of the schemas a run may write to: the
instructions tell the model to answer when the message has no such section."""
FORMULA_CALL = 'with_columns(flowfile_formulas=["<formula>"], output_column_names=["<column>"])'
SAVE_CALL = f'{WRITE_CALL}("<table>", namespace_full_name="<schema>", write_mode="error")'
_ALL_WRITES = "write_*, sink_*"
_OTHER_WRITES = "every other write_* and sink_*"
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
    """The one-call path does not serve this run; ``reason`` is one plain sentence for the person and ``steps`` the
    node types the reply said the request needs, empty when it named none. ``facts`` is what the path read of the
    sources before it handed the run over (:attr:`Prepared.facts_by_step`), ``""`` when it read nothing."""

    def __init__(self, reason: str, steps: tuple[str, ...] = ()) -> None:
        super().__init__(reason)
        self.reason = reason
        self.steps = steps
        self.facts = ""


@dataclass
class _Cell:
    cell_id: str
    code: str
    node_ids: list[int]
    defines: set[str]
    key: str
    formulas: list[list[str]] = field(default_factory=list)
    texts: dict[str, tuple[str, str, str]] = field(default_factory=dict)


@dataclass
class Prepared:
    """The canvas as the one-call path sees it: the rendering's fingerprint, its imports and node cells, the cells'
    canvas nodes, the live save-format nodes and the prompt block (empty on an empty canvas). ``menu`` is the
    message's section of the catalog tables the run may read and ``offered`` each listed call's statement key with its
    table's id; both empty when nothing was offered. ``fixed`` is each fixed line's call as a key with its statement's
    name, ``facts`` the message's section on what the sources hold (``values_shown`` when it quotes the data) and
    ``files`` the files the request names, by path. ``sources`` are the canvas's own files and tables that section
    tells of: each one's name, its catalog table id and its column count. ``told`` are the facts read of those sources
    and files, ``all_told`` whether they leave no source, no file the request names and no column out, and ``hidden``
    whether a fixed line makes data they do not tell of (any but a writer, which nothing is built on). ``own`` and
    ``own_told`` are ``told`` and ``all_told`` for the canvas's sources alone, without the files the request names, and
    ``made_text`` whether a step gives text those facts do not tell of (:func:`_makes_text`). ``facts_by_step`` is
    ``facts`` with each source of the canvas named by its step's id, for the stages a run is handed over to."""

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
    fixed: dict[str, str] = field(default_factory=dict)
    hidden: bool = False
    schemas: list[str] = field(default_factory=list)
    facts: str = ""
    files: dict[str, source_facts.SourceFacts | None] = field(default_factory=dict)
    values_shown: bool = False
    sources: list[tuple[str, int | None, int]] = field(default_factory=list)
    told: list[source_facts.SourceFacts] = field(default_factory=list)
    all_told: bool = False
    own: list[source_facts.SourceFacts] = field(default_factory=list)
    own_told: bool = False
    made_text: bool = False
    facts_by_step: str = ""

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
            shown = diff_checks.shown_name(flow.get_node(node_id).node_type)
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
def prompt_sections() -> tuple[tuple[str, str], ...]:
    """``prompts/agent_one_call.md`` in its order, each part with the condition on the marker line above it."""
    _, *found = _SECTION_MARK.split(_PROMPT_PATH.read_text(encoding="utf-8"))
    return tuple(zip(found[::2], found[1::2], strict=True))


def _shows_typed_text(prepared: Prepared, texts: list[source_facts.ColumnFacts]) -> bool:
    """Whether a text value the message shows may be a date or a number (:data:`_DATE_OR_NUMBER`), or no value of a
    text column could be shown."""
    if not prepared.values_shown:
        return True
    return any(
        not column.values or any(_DATE_OR_NUMBER.search(value.strip('"')) for value in column.values)
        for column in texts
    )


def _makes_text(flow: Any, schemas: dict, told: list[source_facts.SourceFacts]) -> bool:
    """Whether a step of the canvas gives text the facts of its sources do not tell of: a text column under a name no
    source holds as text, or that was no text in the step's own inputs, a text column a Formula step writes, or a step
    whose columns are not known. A source is told of by its own facts, and nothing is built on a writer."""

    def texts_of(node: Any) -> set[str]:
        columns = [column for found in (schemas.get(node.node_id) or {}).values() for column in found]
        return {column["name"] for column in columns if column.get("data_type") in _TEXT_TYPES}

    known = {column.name for facts in told for column in facts.columns if column.dtype in _TEXT_TYPES}
    for node in getattr(flow, "nodes", None) or []:
        if classify_node_type(node.node_type) == "source" or node.node_type in _WRITER_TYPES:
            continue
        texts = texts_of(node)
        given = set().union(*map(texts_of, node.all_inputs))
        written: set[str] = set()
        if node.node_type == "formula":
            written = {entry.field.name for _, entry in node.setting_input.active_entries()}
        elif node.node_type == "select":
            written = {item.new_name for item in node.setting_input.select_input if item.old_name not in given}
        if not any((schemas.get(node.node_id) or {}).values()) or texts - (known & given) or texts & written:
            return True
    return False


def applying(prepared: Prepared | None) -> frozenset[str]:
    """The conditions of ``prompts/agent_one_call.md`` that hold for this canvas and message, every one when it is not
    known.

    ``canvas`` a flow with steps, ``steps`` one with a step that is no source, ``fixed`` a fixed line, ``menu`` catalog
    tables to read, ``facts`` a message with a section on what the sources hold and ``values`` one that shows their
    values. ``dates`` when a column is a date or a text column may hold one. Of the examples built on what the sources
    hold ``look_up`` when a second table can be joined, ``spelling`` when a column is text and ``typed_text`` when a
    text value shown may be a date or a number.

    What cannot be told sends its sections. An empty canvas cannot be told: its request may name a file without the
    whole path, type its tables or name a kind of file that is not read, so it gets every one of these but
    ``spelling``. A source or a named file the facts leave out sends them all, a file named without its path or of a
    kind that is not read among them, and text a step makes (``made_text``) all that are about text. A table typed in
    the request of a flow is not seen here: :func:`_unsent_rules` is its way back. ``save`` holds for no canvas:
    :func:`_save_rules` sends that section."""
    if prepared is None:
        return frozenset(when for when, _ in prompt_sections())
    types = [node_type for nodes in prepared.provenance.values() for node_type, _ in nodes]
    sources = sum(classify_node_type(node_type) == "source" for node_type in types)
    columns = [column for facts in prepared.told for column in facts.columns]
    texts = [column for column in columns if column.dtype in _TEXT_TYPES]
    untold = not prepared.block or not prepared.all_told
    listed_text = any(f"({dtype})" in prepared.menu for dtype in _TEXT_TYPES)
    unknown_text = untold or prepared.made_text or listed_text
    # the values are looked at only where they may go to the model
    text_dates = unknown_text or any(not column.values or re.search(r"\d", "".join(column.values)) for column in texts)
    dated = any(column.dtype in _DATE_TYPES for column in columns) or bool(_DATE_HINT.search(prepared.block))
    holds = {
        "always": True,
        "canvas": bool(prepared.block),
        "steps": sources < len(types),
        "fixed": bool(prepared.fixed),
        "facts": bool(prepared.facts),
        "values": bool(prepared.facts) and prepared.values_shown,
        "dates": text_dates or dated or bool(_DATE_HINT.search(prepared.menu)),
        "look_up": untold or sources > 1 or bool(prepared.files or prepared.menu),
        "spelling": bool(texts) or not prepared.all_told or prepared.made_text,
        "typed_text": unknown_text or _shows_typed_text(prepared, texts),
        "menu": bool(prepared.menu),
    }
    return frozenset(when for when, applies in holds.items() if applies)


def _of_the_flow(prepared: Prepared) -> Prepared:
    """``prepared`` as the canvas alone gives it, without what this message brought: the files it names and the catalog
    tables it lists. What holds for it stays the same from one request to the next on a flow."""
    own = bool(prepared.sources)
    return replace(
        prepared,
        menu="",
        files={},
        told=prepared.own,
        all_told=prepared.own_told,
        facts=prepared.facts if own else "",
        values_shown=prepared.values_shown and own,
    )


def of_the_message(prepared: Prepared) -> str:
    """The sections that apply only because of what this message brought, for the start of the message; ``""`` when
    the canvas alone sends all that applies.

    They stay out of the system message so that a request that names a file or is offered catalog tables, between
    ordinary ones, does not make a system message no earlier request had: the prompt cache of the provider the runs
    were recorded with gives the system message back whole or not at all. They stand before the flow and the request
    (:data:`REQUEST_HEADING`), so the message ends with what the person asked and not with an example's reply."""
    more = applying(prepared) - applying(_of_the_flow(prepared))
    return _sections(more, MORE_HEADING, _MORE_INTRO, _MORE_END)


def _unsent_rules(prepared: Prepared) -> str:
    """For a refused reply's repair round, the sections on joins, text and dates the first call left out; ``""`` when
    it had them all. Whether they are needed cannot always be told before the script is there (a table typed in the
    request, text the script itself makes), so a wrong choice there is made good here."""
    return _sections(_OF_THE_DATA - applying(prepared), UNSENT_HEADING, _UNSENT_INTRO, _UNSENT_END)


def _sections(wanted: frozenset[str], heading: str, intro: str, end: str) -> str:
    """The sections of ``wanted`` in the prompt's order and words under ``heading``, with ``intro``, what the examples
    among them are and ``end``, which says what follows; ``""`` when there are none."""
    parts: list[str] = []
    last = None
    for index, (when, part) in enumerate(prompt_sections()):
        if when not in wanted:
            continue
        # parts that follow each other in the prompt stay one text, as the prompt has them
        if last == index - 1:
            parts[-1] += part
        else:
            parts.append(part)
        last = index
    if not parts:
        return ""
    examples = any(part.startswith("User:\n") or "\nUser:\n" in part for part in parts)
    said = " ".join([intro, *([_MORE_EXAMPLES] if examples else []), end])
    return "\n\n".join([f"{heading}\n{said}", *(part.strip("\n") for part in parts)])


def _custom_nodes() -> dict[str, str]:
    """The installed custom nodes a run may add, by type with their titles; reads no node's code. One whose type is no
    tool name (a hyphen in it) has no tool to add it with, so it is left out."""
    from flowfile_core.configs.node_store import CUSTOM_NODE_STORE, node_dict

    named = [t for t in sorted(CUSTOM_NODE_STORE) if t in node_dict and re.fullmatch(r"[a-z0-9_]+", t)]
    found = [t for t in named if not node_policy.refused(t, "add")]
    return {t: " ".join(node_dict[t].name.replace("`", "").split())[:CUSTOM_TITLE_CHARS] for t in found}


def other_steps() -> str:
    """The prompt's list of the steps a run may add and the script has no call for: each by its type, with a few words
    where the type does not say what it does, and the custom nodes installed here by type and title."""
    from flowfile_core.configs.node_store import node_dict

    steps: list[str] = []
    for node_type in PICKABLE_NODE_TYPES:
        template = node_dict.get(node_type)
        if template is None or not template.prod_ready or node_type in _HAS_A_CALL:
            continue
        said = set(template.name.casefold().split()) <= set(node_type.split("_"))
        words = _STEP_WORDS.get(node_type) or ("" if said else template.name)
        steps.append(f"`{node_type}` ({words})" if words else f"`{node_type}`")
    custom = _custom_nodes()
    named = [f"`{node_type}` ({title})" for node_type, title in custom.items()][:CUSTOM_NODES_LISTED]
    if len(custom) > len(named):
        named.append(f"and {len(custom) - len(named)} more, each chosen by its name")
    return f"{', '.join(steps)}.\n\nCustom nodes installed here, chosen by their name: {', '.join(named) or 'none'}."


def available_calls(saves: bool = True) -> str:
    """The "Available calls" block as this path has them: Simple build's without ``ff.len``, which builds in no step
    here, with the formula form of ``with_columns`` below the expression form and, when ``saves`` (the person has a
    schema to write to), the one catalog write, which the block's last line then no longer calls refused."""
    lines = code_build.render_dialect_block(refused=("len",)).splitlines()
    at = next(i for i, line in enumerate(lines) if line.startswith("- .with_columns("))
    lines.insert(at + 1, f"- .{FORMULA_CALL}")
    if saves:
        last = max(i for i, line in enumerate(lines) if line.startswith("- ."))
        lines.insert(last + 1, f"- .{SAVE_CALL}")
        lines[-1] = lines[-1].replace(_ALL_WRITES, _OTHER_WRITES)
    return "\n".join(lines)


def system_prompt(prepared: Prepared | None = None) -> str:
    """The instructions for ``prepared``: the sections of ``prompts/agent_one_call.md`` that apply to its canvas
    (:func:`_of_the_flow`; what only the message brings is :func:`of_the_message`), the steps the script has no call
    for and the calls it has (:func:`available_calls`); every section when nothing is known."""
    applies = applying(prepared and _of_the_flow(prepared))
    text = "".join(part for when, part in prompt_sections() if when in applies)
    calls = available_calls(prepared is None or bool(prepared.schemas))
    return (
        f"{text.rstrip()}\n\n## Steps the calls have no way to make\n\n{other_steps()}"
        f"\n\n## Available calls\n\n{calls}\n"
    )


def _save_rules(content: str) -> str:
    """How a table is saved, whole, for the repair round of a refused reply that writes a catalog table; ``""`` for
    any other reply, a refused file write among them."""
    if f".{WRITE_CALL}" not in content:
        return ""
    rules = "".join(part for when, part in prompt_sections() if when == "save")
    return f"\n\nThe rules for saving, with an example of another flow:\n\n{rules.rstrip()}"


def _repair_message(refusal: code_build.CodeBuildRefusal, session: sessions.AgentSession) -> str:
    """The repair round's user turn: Simple build's, which says what failed, with this path's last line
    (:data:`CANNOT_FIX`) in place of the one that asks for the same steps as a script only."""
    said = code_build.repair_message(refusal, values=session.send_values, kept=frozenset(session.kept_columns))
    return f"{said.rpartition(chr(10))[0]}\n{CANNOT_FIX}"


def _event(name: str, payload: dict[str, Any]) -> PlannerEvent:
    return PlannerEvent.model_construct(event=name, payload=payload)


def _columns(schemas: dict, node_id: int) -> str:
    found = (schemas.get(node_id) or {}).get("output-0") or []
    named = [f"{c['name']} ({c['data_type']})" if c.get("data_type") else c["name"] for c in found]
    return ", ".join(named[:COLUMNS_SHOWN]) + (", …" if len(named) > COLUMNS_SHOWN else "")


def _cannot_edit(node_type: str) -> str:
    name = diff_checks.shown_name(node_type)
    article = "an" if name[:1].lower() in "aeiou" else "a"
    return f"A one-step change cannot edit {article} {name} step, so it went step by step."


_NAMED_PATH = re.compile(
    r"""(?<![\w/:])(?:~|/|[A-Za-z]:[\\/])[^\n"'`,;<>|*?]*?\.(?:csv|tsv|txt|parquet|ipc|arrow|feather|ndjson|jsonl)\b""",
    re.IGNORECASE,
)


def named_files(message: str) -> list[str]:
    """The local files a message names by their whole path, each once, in order."""
    return list(dict.fromkeys(found.group(0).strip() for found in _NAMED_PATH.finditer(message)))


def _names_an_unread_file(message: str, read: list[str]) -> bool:
    """Whether ``message`` names a file of a kind Flowfile reads that is none of ``read``, the paths whose facts are
    known: one named without its whole path, one that is not there, or a kind whose facts are not read (Excel). A
    file of the flow named by its name alone is one of ``read``."""
    names = {*read, *(re.split(r"[/\\]", path)[-1] for path in read)} - {""}
    for name in sorted(names, key=len, reverse=True):
        message = re.sub(rf"(?<![\w./\\-]){re.escape(name)}(?!\.?\w)", " ", message, flags=re.IGNORECASE)
    return source_facts.names_a_file(message)


def _fixed(node: Any) -> bool:
    """Whether a step may stand in the script as one fixed line: a transformation or a file writer of this install, or
    a Polars code or SQL step. A custom node, a script and a step that reads a stored resource go to the stages."""
    if getattr(node.setting_input, "is_user_defined", False):
        return False
    return node.node_type in _FIXED_TYPES or node_policy.node_class(node.node_type, node.setting_input) == "transform"


def _fixed_line(cell: Any, names: set[str]) -> tuple[str, str] | None:
    """A cell as one fixed line and the name it assigns: ``name = ff.fixed_step("name", <the names it reads>)``;
    ``None`` for a cell that assigns no single name at its end."""
    last = ast.parse(cell.code).body[-1]
    if not isinstance(last, ast.Assign) or len(last.targets) != 1 or not isinstance(last.targets[0], ast.Name):
        return None
    name = last.targets[0].id
    read = [n.id for n in ast.walk(last.value) if isinstance(n, ast.Name) and n.id in names]
    return name, f"{name} = ff.{FIXED_STEP}({', '.join([json.dumps(name), *dict.fromkeys(read)])})"


def _facts_section(lines: list[str], values: bool) -> str:
    """The section on what the sources hold, cut at a whole line when it is too long; ``""`` without lines."""
    if not lines:
        return ""
    text = "\n".join([FACTS_HEADING, _FACTS_INTRO if values else _NAMES_INTRO, *lines])
    if len(text) <= FACTS_CHARS:
        return text
    return f"{text[:FACTS_CHARS].rpartition(chr(10))[0]}\n  (more columns are left out)"


def _sources_text(flow: Any, session: sessions.AgentSession, prepared: Prepared) -> str:
    """The message's section on what the flow's sources and the files the request names hold; ``""`` when nothing can
    be told. The same lines go on ``prepared.facts_by_step`` with each source named as the stages see it: a file by
    its path, a step of the canvas by what it reads and its id."""
    cells = {nid: c for c in prepared.cells if c.defines for nid in c.node_ids}
    nodes = [n for n in getattr(flow, "nodes", None) or [] if n.node_type in ("read", "catalog_reader")]
    named: dict[str, Any] = {}
    latest = latest_message(session.user_prompt)
    paths = named_files(latest) or ([] if nodes else named_files(session.user_prompt))
    for path in paths[-source_facts.MAX_SOURCES :]:
        if (received := source_facts.file_settings(path, session.user_id)) is not None:
            named[path] = received
    found = source_facts.facts_of(
        {**named, **{n.node_id: n for n in nodes if session.send_values}}, flow, session.user_id, request=latest
    )
    prepared.files = {path: found.get(path) for path in named}
    prepared.told = list(found.values())
    prepared.own = [facts for key, facts in found.items() if key not in named]
    sources = sum(classify_node_type(n.node_type) == "source" for n in getattr(flow, "nodes", None) or [])
    read = [str(received.path) for node in nodes if (received := getattr(node.setting_input, "received_file", None))]
    prepared.all_told = (
        len(found) == len(paths) + sources
        and not prepared.hidden
        and not _names_an_unread_file(latest, [*named, *read])
        and all(len(facts.columns) < source_facts.MAX_COLUMNS for facts in prepared.told)
    )
    prepared.own_told = (
        len(prepared.own) == sources
        and not prepared.hidden
        and all(len(facts.columns) < source_facts.MAX_COLUMNS for facts in prepared.own)
    )
    lines: list[str] = []
    by_step: list[str] = []
    for path in named:
        if (facts := found.get(path)) is None:
            continue
        reader = "scan_parquet" if named[path].file_type == "parquet" else "read_csv"
        if named[path].file_type not in ("csv", "parquet"):
            continue
        separator = f", separator={json.dumps(facts.separator)}" if facts.separator else ""
        label = f"`ff.{reader}({json.dumps(path)}{separator})`"
        lines.extend(source_facts.facts_lines(label, facts, values=session.send_values))
        by_step.extend(source_facts.facts_lines(f"the file `{path}`{separator}", facts, values=session.send_values))
    for node in nodes:
        if (facts := found.get(node.node_id)) is None or node.node_id not in cells:
            continue
        cell, source = cells[node.node_id], diff_checks.source_name(node)
        label = f"`{min(cell.defines)}`"
        if len(cell.node_ids) > 1:
            label = f"{source}, as it is read at the start of {label}, before the other steps of that statement"
        lines.extend(source_facts.facts_lines(label, facts, values=True))
        by_step.extend(source_facts.facts_lines(f"{source} (id={node.node_id})", facts, values=True))
        table_id = getattr(node.setting_input, "catalog_table_id", None)
        prepared.sources.append((source, table_id, len(facts.columns)))
    prepared.values_shown = bool(lines) and session.send_values
    prepared.facts_by_step = _facts_section(by_step, session.send_values)
    return _facts_section(lines, session.send_values)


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
        refused = node_policy.refused_by_one_call(node.node_type, settings)
        if (refused or getattr(settings, "is_user_defined", False)) and not _fixed(node):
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
    names: set[str] = set()
    for cell in _cells_to_show(flow, rendering.cells):
        try:
            code_build.prescan(cell.code, _WITH_CANVAS_READS if readers else REFUSED_FF, REFUSED_METHODS)
            if any(node_policy.refused_by_one_call(n.node_type, n.setting_input) for n in _nodes_of(flow, cell)):
                raise code_build.CodeBuildRefusal("holds a step the script has no call for")
        except code_build.CodeBuildRefusal as refusal:
            if cell.kind == "imports":
                prepared.imports = cell.code
                hinted.append(code_build._FLOWFILE_IMPORT)
                continue
            fixed = _hold(flow, cell, prepared, names, snapshot["schemas"])
            if fixed is None:
                logger.info("one call: flow %s cell %s: %s", flow.flow_id, cell.cell_id, refusal.message)
                raise FallBack(CANNOT_REWRITE) from None
            hinted.append(fixed)
            continue
        prepared.catalog_reads.update(code_build._statement_key(c) for c in _catalog_read_calls(ast.parse(cell.code)))
        if cell.kind == "imports":
            prepared.imports = cell.code
            hinted.append(
                code_build._FLOWFILE_IMPORT if "polars" in cell.code else code_build._prompt_form(cell.code).rstrip()
            )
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
            _Cell(
                cell.cell_id,
                cell.code,
                node_ids,
                set(cell.defines),
                code_build._statement_key(body[0]),
                _several_columns(flow, node_ids),
                _entry_texts(flow, node_ids, body[0]),
            )
        )
        prepared.provenance[cell.cell_id] = [(flow.get_node(nid).node_type, nid) for nid in node_ids]
        names |= set(cell.defines)
    if nodes:
        prepared.block = "\n".join(hinted)
    if len(prepared.block) > BLOCK_CHARS:
        raise FallBack(TOO_LONG)
    prepared.selected = selected_steps(prepared, session.selected_node_ids, flow)
    # the offered tables go only while the canvas still fits the budget with them
    if session.catalog_offered and not node_policy.refused_by_one_call("catalog_reader"):
        menu, offered = offered_reads(session.catalog_offered, include_samples=True)
        if len(prepared.block) + len(menu) <= BLOCK_CHARS:
            prepared.menu, prepared.offered = menu, offered
            prepared.menu_samples = any(bool(t.get("samples")) for t in session.catalog_offered)
        else:
            menu, offered = offered_reads(session.catalog_offered, include_samples=False)
            if len(prepared.block) + len(menu) <= BLOCK_CHARS:
                prepared.menu, prepared.offered = menu, offered
    prepared.facts = _sources_text(flow, session, prepared)
    prepared.made_text = _makes_text(flow, snapshot["schemas"], prepared.own)
    prepared.schemas = list(session.catalog_schemas)
    return prepared


@dataclass
class _Part:
    """A part of a canvas cell, shown and matched as a cell of its own."""

    cell_id: str
    code: str
    node_ids: list[int]
    defines: set[str]
    kind: str = "node"
    status: str = "code"


def _cells_to_show(flow: Any, cells: list[Any]) -> list[Any]:
    """The rendered cells, a chain that ends in steps the script has no call for (a file writer, mostly) in two: the
    steps before those as a statement the reply may edit, and the rest as a cell :func:`_hold` can keep."""
    out: list[Any] = []
    for cell in cells:
        out.extend(_in_two(flow, cell) or [cell])
    return out


def _in_two(flow: Any, cell: Any) -> list[_Part] | None:
    nodes = _nodes_of(flow, cell)
    at = next((i for i, n in enumerate(nodes) if node_policy.refused_by_one_call(n.node_type, n.setting_input)), 0)
    body = ast.parse(cell.code).body if at and cell.kind == "node" and cell.status == "code" else []
    if len(body) != 1 or not isinstance(body[0], ast.Assign) or not isinstance(body[0].targets[0], ast.Name):
        return None
    links: list[ast.Call] = []
    link: ast.expr = body[0].value
    while isinstance(link, ast.Call) and isinstance(link.func, ast.Attribute):
        links.append(link)
        link = link.func.value
    refused = [call for call in links[:-1] if call.func.attr in REFUSED_METHODS]
    if not refused:
        return None
    receiver = refused[-1].func.value
    name = body[0].targets[0].id
    before = nodes[at - 1]
    own = getattr(before.setting_input, "node_reference", None)
    head = own or reconcile._label(before.node_type, before.node_id)
    if head == name:
        return None
    text = ast.get_source_segment(cell.code, receiver) or ast.unparse(receiver)
    refused[-1].func.value = ast.Name(head, ast.Load())
    ids = list(cell.node_ids)
    return [
        _Part(f"{cell.cell_id}-start", f"{head} = (\n    {text}\n)", ids[:at], {head}),
        _Part(cell.cell_id, ast.unparse(body[0]), ids[at:], {name}),
    ]


def _nodes_of(flow: Any, cell: Any) -> list[Any]:
    return [node for nid in cell.node_ids or [] if (node := flow.get_node(nid)) is not None]


def _hold(flow: Any, cell: Any, prepared: Prepared, names: set[str], schemas: dict) -> str | None:
    """Keep ``cell`` as a fixed line of the script: its prompt text, or ``None`` when one of its steps may not be."""
    nodes = _nodes_of(flow, cell)
    if cell.kind != "node" or cell.status != "code" or not nodes or not all(_fixed(n) for n in nodes):
        return None
    line = _fixed_line(cell, names)
    if line is None:
        return None
    name, text = line
    statement = ast.parse(text).body[0]
    prepared.cells.append(
        _Cell(cell.cell_id, cell.code, list(cell.node_ids), {name}, code_build._statement_key(statement))
    )
    prepared.provenance[cell.cell_id] = [(n.node_type, n.node_id) for n in nodes]
    prepared.fixed[code_build._statement_key(statement)] = name
    prepared.hidden = prepared.hidden or not all(n.node_type in _WRITER_TYPES for n in nodes)
    names.add(name)
    what = " and ".join(dict.fromkeys(diff_checks.shown_name(n.node_type) for n in nodes))
    columns = _columns(schemas, nodes[-1].node_id)
    return f"{text}  # {what}, stays as it is" + (f"; columns: {columns}" if columns else "; columns not known yet")


def _refuse_reads_of_a_save(tree: ast.Module) -> None:
    """Refuse a statement that reads from a ``.write_catalog_table(...)``: one it calls a method on or passes on, or
    a name that holds one. A name given another value later is free again, and a line that is only the name reads
    nothing."""
    saved: set[str] = set()
    for statement in tree.body:
        value = getattr(statement, "value", None)
        is_save = isinstance(value, ast.Call) and getattr(value.func, "attr", None) == WRITE_CALL
        read_from = value.func.value if is_save else statement
        bare = isinstance(statement, ast.Expr) and isinstance(value, ast.Name)
        for node in () if bare else ast.walk(read_from):
            holds = isinstance(node, ast.Name) and isinstance(node.ctx, ast.Load) and node.id in saved
            if holds or (isinstance(node, ast.Call) and getattr(node.func, "attr", None) == WRITE_CALL):
                raise code_build.CodeBuildRefusal(f"`.{WRITE_CALL}` {WRITE_IS_LAST}", statement.lineno)
        for name in _assigned(statement):
            saved.add(name) if is_save else saved.discard(name)


def check_catalog_writes(script: str, schemas: list[str]) -> str:
    """The script with ``write_mode="error"`` written into each ``.write_catalog_table(...)`` that names none, once
    every such call is one :data:`WRITE_REASON` allows; else a :class:`CodeBuildRefusal`."""
    if WRITE_CALL not in script:
        return script
    tree = ast.parse(script)
    called = {id(n.func) for n in ast.walk(tree) if isinstance(n, ast.Call)}
    _refuse_reads_of_a_save(tree)
    lines = script.split("\n")
    edits: list[tuple[int, int]] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Attribute) and node.attr == WRITE_CALL and id(node) not in called:
            raise code_build.CodeBuildRefusal(f"`.{WRITE_CALL}` {WRITE_REASON}", node.lineno)
        if not (isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute) and node.func.attr == WRITE_CALL):
            continue
        given = {keyword.arg: getattr(keyword.value, "value", None) for keyword in node.keywords}
        name = node.args[0].value if len(node.args) == 1 and isinstance(node.args[0], ast.Constant) else None
        taken = (
            isinstance(name, str)
            and set(given) <= {"namespace_full_name", "write_mode", "description"}
            and given.get("write_mode", "error") in ("error", "overwrite")
            and given.get("namespace_full_name", schemas[0] if schemas else None) in schemas
            and isinstance(given.get("description", ""), str)
        )
        if not taken:
            raise code_build.CodeBuildRefusal(f"`.{WRITE_CALL}` {WRITE_REASON}", node.lineno)
        if "write_mode" not in given:
            last = max((*node.args, *(k.value for k in node.keywords)), key=lambda n: (n.end_lineno, n.end_col_offset))
            edits.append((last.end_lineno, last.end_col_offset))
    for line, end in sorted(edits, reverse=True):
        raw = lines[line - 1].encode()
        lines[line - 1] = (raw[:end] + b', write_mode="error"' + raw[end:]).decode()
    return "\n".join(lines)


def check_fixed(script: str, prepared: Prepared) -> None:
    """Refuse, with :class:`~flowfile_core.ai.local_model.code_build.CodeBuildRefusal`, a fixed line the reply wrote
    any other way than the message showed it, and one it names on its removes line."""
    try:
        tree = ast.parse(script)
    except SyntaxError:
        return
    kept = {id(n) for st in tree.body if code_build._statement_key(st) in prepared.fixed for n in ast.walk(st)}
    for node in ast.walk(tree):
        if isinstance(node, ast.Attribute) and node.attr == FIXED_STEP and id(node) not in kept:
            raise code_build.CodeBuildRefusal(f"`ff.{FIXED_STEP}(...)` {FIXED_REASON}", node.lineno)
    if named := sorted(named_removals(script) & set(prepared.fixed.values())):
        raise code_build.CodeBuildRefusal(f"`{named[0]}` {FIXED_REASON}")


def _several_columns(flow: Any, node_ids: list[int]) -> list[list[str]]:
    """The columns of each Formula step that makes more than one, which the script shows as one call per column."""
    out = []
    for node_id in node_ids:
        node = flow.get_node(node_id)
        if node.node_type == "formula" and len(entries := node.setting_input.active_entries()) > 1:
            out.append([entry.field.name for _, entry in entries])
    return out


def _entry_texts(flow: Any, node_ids: list[int], statement: ast.stmt) -> dict[str, tuple[str, str, str]]:
    """Per column a Formula step of several makes and is shown as an expression: that expression's ``ast``, the
    entry's formula text and its type, for a step that is shown partly as text and has to come back whole."""
    shown = {}
    for call in ast.walk(statement):
        makes = isinstance(call, ast.Call) and isinstance(call.func, ast.Attribute) and call.func.attr == "with_columns"
        if makes and len(call.args) == 1 and not call.keywords and (name := _alias_of(call.args[0])) is not None:
            shown[name] = ast.dump(call.args[0])
    out = {}
    for node_id in node_ids:
        node = flow.get_node(node_id)
        if node.node_type == "formula" and len(entries := node.setting_input.active_entries()) > 1:
            for _, entry in entries:
                if entry.field.name in shown:
                    kind = str(entry.field.data_type or "Auto")
                    out[entry.field.name] = (shown[entry.field.name], entry.function, kind)
    return out


class _AsText(ast.NodeTransformer):
    """Writes an expression a Formula step is shown as, and the reply left alone, as the formula text it came from, so
    a step of text and expressions can be one call again."""

    def __init__(self, texts: dict[str, tuple[str, str, str]]) -> None:
        self.texts = texts

    def visit_Call(self, node: ast.Call) -> ast.AST:
        self.generic_visit(node)
        if not isinstance(node.func, ast.Attribute) or node.func.attr != "with_columns" or node.keywords:
            return node
        name = _alias_of(node.args[0]) if len(node.args) == 1 else None
        known = self.texts.get(name) if name is not None else None
        if known is None or known[0] != ast.dump(node.args[0]):
            return node
        values = dict(zip(_FORMULA_LISTS, (known[1], name, known[2]), strict=True))
        node.args = []
        node.keywords = [ast.keyword(key, ast.List([ast.Constant(value)], ast.Load())) for key, value in values.items()]
        return node


class _OneStep(ast.NodeTransformer):
    """Puts the calls a Formula step was shown as back into one call, so an edited chain keeps that step whole: two
    ``with_columns`` calls in a row that each make columns of the same step, the later one reading none of the
    earlier one's."""

    def __init__(self, formulas: list[list[str]]) -> None:
        self.formulas = [set(names) for names in formulas]
        self.folded = False

    @staticmethod
    def _makes(node: ast.AST) -> set[str] | None:
        """The columns a ``with_columns`` call of plain expressions makes, else ``None``."""
        if not (isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)):
            return None
        if node.func.attr != "with_columns":
            return None
        if (written := _formula_lists(node)) is not None:
            return {c.value for c in written["output_column_names"].elts if isinstance(c, ast.Constant)}
        if node.keywords or not node.args:
            return None
        names = {name for arg in node.args if (name := _alias_of(arg)) is not None}
        return names if len(names) == len(node.args) else None

    def visit_Call(self, node: ast.Call) -> ast.AST:
        self.generic_visit(node)
        later = self._makes(node)
        before = node.func.value if isinstance(node.func, ast.Attribute) else None
        earlier = self._makes(before) if later else None
        if not earlier or not any(later | earlier <= names for names in self.formulas):
            return node
        lists, lists_before = _formula_lists(node), _formula_lists(before)
        if lists and lists_before:
            # formula text runs one entry after the other, in one step as in two
            for name, entries in lists.items():
                lists_before[name].elts.extend(entries.elts)
            self.folded = True
            return before
        if lists or lists_before:
            return node
        read = {c.value for arg in node.args for c in ast.walk(arg) if isinstance(c, ast.Constant)}
        if read & earlier or later & earlier:
            return node
        before.args.extend(node.args)
        self.folded = True
        return before


_FORMULA_LISTS = ("flowfile_formulas", "output_column_names", "output_column_datatypes")


def _formula_lists(call: ast.Call) -> dict[str, ast.List] | None:
    """The three lists of a ``with_columns`` call written as formula text, else ``None``."""
    given = {keyword.arg: keyword.value for keyword in call.keywords}
    if call.args or set(given) != set(_FORMULA_LISTS) or not all(isinstance(v, ast.List) for v in given.values()):
        return None
    return given


def _alias_of(expression: ast.expr) -> str | None:
    """The name ``.alias("name")`` gives at the end of an expression."""
    if (
        isinstance(expression, ast.Call)
        and isinstance(expression.func, ast.Attribute)
        and expression.func.attr == "alias"
        and len(expression.args) == 1
        and isinstance(expression.args[0], ast.Constant)
    ):
        return expression.args[0].value
    return None


def _kept_whole(text: str, formulas: list[list[str]], texts: dict[str, tuple[str, str, str]]) -> str:
    """A changed statement with each Formula step of ``formulas`` as one call again (:class:`_OneStep`), one shown
    partly as text all in text (:class:`_AsText`)."""
    if not formulas:
        return text
    tree = ast.parse(text)
    written = {
        c.value
        for call in ast.walk(tree)
        if isinstance(call, ast.Call) and (lists := _formula_lists(call))
        for c in lists["output_column_names"].elts
        if isinstance(c, ast.Constant)
    }
    mixed = {name for names in formulas if written & set(names) for name in names}
    tree = _AsText({name: known for name, known in texts.items() if name in mixed}).visit(tree)
    folding = _OneStep(formulas)
    tree = folding.visit(tree)
    return ast.unparse(tree) if folding.folded else text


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
    written = [text for _, text in imports]
    if prepared.fixed:
        written = [*prepared.imports.splitlines(), *written]
    cells = [("imports", "\n".join(dict.fromkeys(written)) or prepared.imports)]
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
            known = prepared.cell(cell_id) if index in taken else None
            cells.append((cell_id, _kept_whole(text, known.formulas, known.texts) if known else text))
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


def _admitted_write(settings: dict[str, Any], session: sessions.AgentSession) -> dict[str, Any]:
    """A new Write to Catalog step's settings when it makes a new table where the person may write; else a refusal for
    the repair round."""
    from flowfile_core.schemas.input_schema import NodeCatalogWriter

    try:
        writer = NodeCatalogWriter.model_validate({**settings, "user_id": session.user_id})
        return catalog_targets.new_table(writer, session.user_id).model_dump(mode="json")
    except ValidationError as exc:
        raise code_build.CodeBuildRefusal(str(exc)) from None
    except catalog_targets.NotWritable as exc:
        raise code_build.CodeBuildRefusal(f"{exc.for_model} {TELL_INSTEAD}") from None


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


def stage(
    flow: Any,
    session: sessions.AgentSession,
    prepared: Prepared,
    plan,
    model_note: str | None,
    app_note: str | None = None,
):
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
            elif op.node_type == "catalog_writer":
                given = _admitted_write(op.settings, session)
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
            new = _changed_settings(flow, session, prepared, op)
            if new is None:
                continue
            _refuse_node(op.node_type, op.settings)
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
    )
    if failure := diff_checks.first_failure(graph_diff, flow):
        raise code_build.CodeBuildRefusal(failure)
    diff_checks.finish(graph_diff, flow, session, model_note=model_note, app_note=app_note, judged=True)
    diff_module.register_diff(graph_diff)
    return graph_diff


def _leading_comment(script: str) -> str | None:
    """The script's first line, the removes line aside, when it is a comment (the prompt asks for one saying what
    changed)."""
    first = next((line.strip() for line in script.splitlines() if line.strip() and not _REMOVES_LINE.match(line)), "")
    if not first.startswith("#"):
        return None
    return first.lstrip("#").strip()[:RATIONALE_MAX_LEN] or None


class _Unkept(Exception):
    """The script does less than its own comment says; ``message`` is the next round's user turn."""

    def __init__(self, message: str) -> None:
        super().__init__(message)
        self.message = message


_CLAIMS: tuple[tuple[re.Pattern[str], str, frozenset[str]], ...] = tuple(
    (re.compile(pattern, re.IGNORECASE), what, frozenset(calls))
    for pattern, what, calls in (
        (r"\bsorts\b", "sorts", ("sort",)),
        (r"\brenames\b", "renames a column", ("rename", "select", "drop")),
        (r"\bjoins\b", "joins", ("join",)),
        (r"\brounds\b", "rounds", ("round", "with_columns")),
        (r"\b(?:removes|drops) (?:the )?duplicates?\b", "removes duplicates", ("unique", "group_by")),
        (r"\b(?:saves|stores|publishes|writes)\b[^.]*\bcatalog", "saves the result in the catalog", (WRITE_CALL,)),
        (r"\b(?:maps|marks|labels|flags)\b", "changes values", ("with_columns", "cast")),
    )
)
_FILE_NAMED = r"[\w./\\-]+\.\w{2,7}\b"
_FILES_NAMED = re.compile(rf"{_FILE_NAMED}(?:(?:,| and|, and) {_FILE_NAMED})*")
_READERS = frozenset({"read_csv", "scan_csv", "read_excel", "scan_parquet", "read_parquet", "read_catalog_table"})


def _calls_of(code: str) -> Counter[tuple[str, str]]:
    """Every method call of ``code`` by its name and what it is given."""
    return Counter(
        (node.func.attr, ast.dump(ast.Tuple(elts=[*node.args, *(k.value for k in node.keywords)], ctx=ast.Load())))
        for node in ast.walk(ast.parse(code))
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)
    )


def _unkept_claim(script: str, prepared: Prepared) -> str | None:
    """What the script's first comment says it does and the script does not, as the next round's words: a step of a
    kind it neither adds nor changes, or anything beside reading in a script whose only new statements read. A comment
    of one short claim about reading is taken as it stands."""
    comment = _leading_comment(script)
    if comment is None:
        return None
    before = Counter()
    for cell in prepared.cells:
        before += _calls_of(cell.code)
    after = _calls_of(script)
    moved = {name for name, _ in (after - before) + (before - after)}
    # a column a step makes is renamed in that step; a new column beside the old one renames nothing
    if {"alias", "with_columns"} & {name for name, _ in before - after}:
        moved.add("rename")
    keys = {c.key for c in prepared.cells}
    new = [
        st for st in ast.parse(script).body if isinstance(st, ast.Assign) and code_build._statement_key(st) not in keys
    ]
    if not new:
        return None
    if all(isinstance(st.value, ast.Call) and _reads(st.value) for st in new):
        if len(re.split(r"[,;]|\band\b", _FILES_NAMED.sub("it", comment))) > len(new):
            return "it only reads the data and adds no step after that"
        return None
    for pattern, what, calls in _CLAIMS:
        if pattern.search(comment) and not calls & moved:
            return f"its first comment says it {what}, but no such step is added or changed"
    return None


def _reads(call: ast.Call) -> bool:
    return isinstance(call.func, ast.Attribute) and call.func.attr in _READERS


def _unkept_message(claim: str) -> str:
    return (
        f"Check that script against the request: {claim}. Send the whole script again with every part of the request "
        "in it. When the script already does everything that was asked, send it again with a first comment that says "
        "only what it does. When the listed calls cannot do a part, send the `needs_other_steps` block instead."
    )


def _with_whole_paths(script: str, flow: Any, prepared: Prepared) -> str:
    """The script with a bare file name in a new read replaced by the whole path of the one file of that name the
    request or the canvas names. Whether the bare name is a file of its own is not looked up: a name alone says nothing
    of where it is, and on a server the answer would tell of files that are not the person's."""
    known: dict[str, set[str]] = defaultdict(set)
    paths = list(prepared.files)
    for node in getattr(flow, "nodes", None) or []:
        if node.node_type == "read" and (path := getattr(node.setting_input.received_file, "path", None)):
            paths.append(str(path))
    for path in paths:
        known[Path(path).name.casefold()].add(path)
    edits: list[tuple[int, int, int, str]] = []
    for call in ast.walk(ast.parse(script)):
        if not (isinstance(call, ast.Call) and _reads(call) and call.args and isinstance(call.args[0], ast.Constant)):
            continue
        given = call.args[0].value
        found = known.get(Path(given).name.casefold(), set()) if isinstance(given, str) else set()
        if isinstance(given, str) and given == Path(given).name and len(found) == 1:
            node = call.args[0]
            if node.lineno == node.end_lineno:
                edits.append((node.lineno, node.col_offset, node.end_col_offset, json.dumps(next(iter(found)))))
    lines = script.split("\n")
    for line, start, end, path in sorted(edits, reverse=True):
        raw = lines[line - 1].encode()
        lines[line - 1] = (raw[:start] + path.encode() + raw[end:]).decode()
    return "\n".join(lines)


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


def _said(content: str, key: str) -> bool:
    """Whether the reply is the JSON block holding ``key``: ``needs_other_steps`` when the request needs a step the
    script has no call for, ``already_gives`` when a statement of the flow gives what was asked."""
    found, _ = parse_json_payload(content, extract_object=True)
    return isinstance(found, dict) and bool(found.get(key))


def _steps_named(content: str) -> tuple[str, ...]:
    """The node types under ``steps`` in a ``needs_other_steps`` block, each once: a step a run may add, by its type or
    its name in the app, or an installed custom node by its type or title; any other name is left out."""
    from flowfile_core.configs.node_store import node_dict

    found, _ = parse_json_payload(content, extract_object=True)
    given = found.get("steps") if isinstance(found, dict) else None
    given = [given] if isinstance(given, str) else given if isinstance(given, list) else []
    names = {t: node_dict[t].name for t in PICKABLE_NODE_TYPES if t in node_dict} | _custom_nodes()
    known = {title.casefold(): node_type for node_type, title in reversed(names.items())}
    known |= {node_type.casefold(): node_type for node_type in names}
    asked = [name.strip().strip("`").casefold() for name in given if isinstance(name, str)]
    return tuple(dict.fromkeys(known[name] for name in asked if name in known))


def _read_reply(
    content: str,
    finish_reason: str | None,
    *,
    flow: Any,
    session: sessions.AgentSession,
    prepared: Prepared,
    check_claim: bool = False,
) -> _Outcome:
    """The reply as a staged change, an answer, or a :class:`CodeBuildRefusal` for the repair round; with
    ``check_claim`` a script that does less than it says is an :class:`_Unkept`."""
    script = code_build.extract_code(content)
    if script is None:
        if _said(content, "needs_other_steps"):
            raise FallBack(OTHER_STEPS, _steps_named(content))
        answer = oneshot.extract_answer(content)
        if answer is not None:
            return _Outcome(rationale=answer[:RATIONALE_MAX_LEN])
        raise code_build.CodeBuildRefusal(code_build.NO_BLOCK)
    script = code_build.in_dialect(script)
    if finish_reason == "length" or code_build.is_cut_off(content):
        raise code_build.CodeBuildRefusal(CUT_OFF)
    reads = bool(prepared.catalog_reads or prepared.offered)
    if reads:
        if node_policy.refused_by_one_call("catalog_reader"):
            raise FallBack(_cannot_edit("catalog_reader"))
        check_catalog_reads(script, prepared)
    if not prepared.schemas and f".{WRITE_CALL}" in script:
        raise code_build.CodeBuildRefusal(f"{session.no_catalog_schema or catalog_targets.NO_SCHEMA} {TELL_INSTEAD}")
    script = check_catalog_writes(script, prepared.schemas)
    saves = frozenset({WRITE_CALL}) if prepared.schemas else frozenset()
    code_build.prescan(script, _WITH_CANVAS_READS if reads else REFUSED_FF, REFUSED_METHODS, saves)
    check_fixed(script, prepared)
    script = _with_whole_paths(script, flow, prepared)
    removes = None if session.adds_only else named_removals(script)
    matched = match(prepared, script, adds_only=session.adds_only, removes=removes)
    plan = _plan(flow, session, prepared, matched)
    stayed = {nid for cid in matched.left_out for nid in prepared.cell(cid).node_ids}
    if removes is not None:
        plan, lost = _keep_unnamed(flow, session, prepared, script, removes, plan)
        stayed |= lost
    if check_claim and not matched.kept_aside and not stayed and (claim := _unkept_claim(script, prepared)):
        raise _Unkept(_unkept_message(claim))
    # the script's comment may describe a step it left out or renamed, which stays
    model_note = app_note = None
    if matched.kept_aside:
        app_note = KEPT_EVERY_STEP
    elif stayed:
        app_note = kept_steps(len(stayed))
    else:
        model_note = _leading_comment(script)
    graph_diff = stage(flow, session, prepared, plan, model_note, app_note)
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
    ``error`` when the model gives no answer or ``abort``; raises :class:`FallBack` when the reply says the request
    needs a step the script has no call for, when the script still fails after its one repair round or when the canvas
    moved meanwhile. The :class:`FallBack` carries what was read of the sources, for the run that goes on."""
    try:
        async for event in _events(
            session=session, flow=flow, provider=provider, prepared=prepared, max_tokens=max_tokens, usage=usage
        ):
            yield event
    except FallBack as fallback:
        fallback.facts = prepared.facts_by_step
        raise


async def _events(
    *,
    session: sessions.AgentSession,
    flow: Any,
    provider: Provider,
    prepared: Prepared,
    max_tokens: int,
    usage: dict[str, int] | None,
) -> AsyncIterator[PlannerEvent]:
    """:func:`run`'s events, the model's rounds one after another."""
    yield _event("started", {"path": "one_call", "session_id": session.session_id})
    asked = code_build.user_message(session.user_prompt, code_build.CanvasContext(block=prepared.block))
    if prepared.facts:
        asked = f"{asked}\n{prepared.facts}"
    if prepared.selected:
        asked = f"{asked}\n## Selected on the canvas\n{prepared.selected}"
    if prepared.menu:
        asked = f"{asked}\n{prepared.menu}"
    if targets := catalog_targets.listed(prepared.schemas):
        asked = f"{asked}\n{targets}"
    elif session.no_catalog_schema:
        asked = f"{asked}\n{NO_SCHEMA_HEADING}\n{session.no_catalog_schema}"
    if more := of_the_message(prepared):
        asked = f"{more}\n\n{REQUEST_HEADING}\n{asked}"
    messages = [Message(role="system", content=system_prompt(prepared)), Message(role="user", content=asked)]
    unchanged: _Outcome | None = None
    does_less: tuple[str, str | None] | None = None
    unsent = _unsent_rules(prepared)
    attempt = -1
    while attempt < code_build.REPAIR_ROUNDS:
        attempt += 1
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
            if unchanged is not None and _said(content, "already_gives"):
                outcome = unchanged
            else:
                read = functools.partial(_read_reply, flow=flow, session=session, prepared=prepared)
                try:
                    outcome = await asyncio.to_thread(
                        read, content, response.finish_reason, check_claim=does_less is None
                    )
                except code_build.CodeBuildRefusal:
                    if does_less is None or attempt < code_build.REPAIR_ROUNDS:
                        raise
                    outcome = await asyncio.to_thread(read, *does_less)
            if outcome.note == UNCHANGED and outcome is not unchanged:
                if attempt:
                    raise FallBack(OTHER_STEPS)
                unchanged = outcome
                messages = [
                    *messages,
                    Message(role="assistant", content=content),
                    Message(role="user", content=NOTHING_CHANGED),
                ]
                continue
        except _Unkept as less:
            # a question of its own, so it takes none of the repair rounds
            logger.info("one call: session %s asked again: %s", session.session_id[:8], less.message)
            does_less = (content, response.finish_reason)
            attempt -= 1
            messages = [
                *messages,
                Message(role="assistant", content=content),
                Message(role="user", content=less.message),
            ]
            continue
        except code_build.CodeBuildRefusal as refusal:
            logger.info("one call attempt %d refused at line %s: %s", attempt + 1, refusal.line, refusal.message)
            failed = _repair_message(refusal, session) + _save_rules(content)
            messages = [
                *messages,
                Message(role="assistant", content=content),
                Message(role="user", content=f"{unsent}\n\n{failed}" if unsent else failed),
            ]
            unsent = ""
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
