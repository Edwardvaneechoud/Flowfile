"""Ask a file or a catalog table: the model writes FlowFrame code, the sandbox runs it, code writes the sentence.

:func:`answer` does one ask, in order:

1. The sources are written by code, never by the model: one variable and one ``ff.read_*`` line per file or table.
   A table kept from AI as a whole abstains (``kept_from_ai``) before anything is read.
2. Each source is read once in the sandbox, for its column types and, when the person's switch (left out meaning no)
   and ``send_data_allowed()`` both allow it, up to :data:`SAMPLE_ROWS` sample rows (masked, each cell cut to
   :data:`SAMPLE_CHARS` characters). A source the sandbox cannot read abstains (``source_unreadable``), one its clock
   stops abstains with ``timeout``.
3. A column ``read_withheld`` names is taken out where a source's column list is made, so its name, its facts, a join
   on it and its sample values are all left out. Accepted semantic facts come from the tables' schema models: the
   tables' and columns' descriptions, roles in words, other names and instructions (a column's own, else its semantic
   type's), the tables' approved metrics, the joins between them and the schemas' and catalogs' instructions. A
   kept-back column's name is taken out of every fact text, and a metric that reads one, or a table not asked about,
   is left out. The record's ``Sent.facts`` records what went.
4. The model writes the new lines only; its part is pre-scanned with every call that starts a frame refused (the
   readers, ``ff.from_raw_data`` and the frame constructors ``ff.DataFrame`` and ``ff.LazyFrame``), so the only sources
   are the ones named and no answer frame is typed in, and run behind the source lines by :func:`sandbox.run`. A check
   before the run refuses lines that can state a wrong number without saying so: a last assignment that is not to
   ``answer``, a ``unique`` over some columns that keeps any row, a first or last row kept from a frame not sorted
   first, rows cut by ``head``, ``sample`` and the like and then grouped with no ``# Assumes:`` line, a column of
   the ``answer`` frame made from no column, such as a bare ``ff.lit(...)`` given a name, followed through the
   variables that hold it, and a column the Data block lists as text compared with ``<``, ``<=``, ``>`` or ``>=``
   against text, which compares letter by letter; a variable assigned more than once counts as unknown and is refused
   too (``code_check``). An ``# Assumes:`` line holding a number the code does not use goes back once; still there
   after the repair round, it is not shown and an ``assumption`` note says one was left out.
   The ``# Uses:`` lines naming a metric that was sent are kept as ``uses`` when the code names every column the
   metric's expression, filter and time column name, else as ``claims``, the model's words.
5. One repair round, with feedback made by code: a refusal's or a build error's message and its line within the
   model's part; for a run error only the Polars exception class and the columns its text names of those listed or
   named by the model's own lines, never the text, which can quote cells; a missing column of either kind gets a line
   on joining the frame that holds it; a fixed sentence for no code, no rows or a result the renderer refuses. A
   column name kept back is taken out of the feedback too.
6. A result of one row whose numbers are 0 or empty is counted back piece by piece (:class:`_Lineage`): when the
   frame an aggregate on its way reads, on either side of a join, or the rows where an ``ff.when`` condition making a
   column it reads holds, number no rows, the ask ends with ``no_rows_match`` and no number, without a repair round;
   when the last aggregate is a count, 0 is the answer and an ``empty`` note names the step that left no rows.
   A total ``count()`` of a column below the rows it reads skips empty values (``count_skips_empty``, one repair
   round). A run the sandbox's clock stopped ends with ``timeout``, also without a repair round. :func:`rerun` judges
   a run the same way (:func:`_judge`).
7. :func:`render.render` writes the sentence from the result rows, after the last model call, and code writes its own
   ``notes`` beside it (:func:`_code_notes`, kinds in ``contract.NOTE_KINDS``): the sheet read of a workbook with more
   than one, rows cut before an aggregate, each join between sources and whether it is approved, a join that returns
   more rows than its left side before a sum, mean or count, and what a second try changed after a first that matched
   no rows. The message holds today's date, for periods relative to it.

Before step 2, a question over catalog tables alone, not a follow-up, first takes the semantic ask's pick when one
schema holds approved metrics on the tables asked about (:func:`_from_metric`): one call, no repair round, with no
value and no kept-back column sent. Whole (it ran, nothing was dropped, no error, a sentence written) it is the
answer, with the metric on the task, the semantic ask's own ``Read as:`` line as a ``metric_reading`` note, the rows,
the flow save-as-flow builds (readers into one SQL Query node) and no model-written code; :func:`rerun_metric` runs the
metric again. A metric name matched by closeness, or one row of nothing under a filter, is not whole, and a grouped
pick that fills its own ``LIMIT`` is part of its answer. Anything less falls through to step 2 as if nothing had been
tried but for the call, which ``sent.calls`` names ``metric``.

A follow-up (``AskRequest.follows``) also sends the earlier question, its assumptions and the model's earlier lines,
never the earlier result, and the model writes its lines again; :func:`changes` then says, by code, which steps changed.
With values off, the literals in those lines are masked (:func:`without_literals`) and the assumptions left out, since
they may have been copied from sample rows. Lines or assumptions that name a column kept back now are left out whole.

A question the person asked before over the same sources, whose answer they judged right, is offered, never answered
from that answer by itself: the ask runs as for a new question, and the task's ``checked_before`` names the checked
answer (``task_id``, ``judged_at``), which Run again runs (:func:`_checked_before`, :func:`knowledge.same_question`).
Up to three of the person's own answers judged right over the same sources go into the prompt as worked examples
(:func:`_examples`, ``examples_used`` on the task): the question and the model's lines, masked as a follow-up's are
with values off, never one that names a kept-back column. Neither is one whose question or code depends on today's
date, nor one a later Not right was given to.

:func:`run_task` runs it on the event loop under the wall clock (:func:`model.wall_seconds`) and keeps the outcome on
the task. Every model call goes through :func:`model.call`.
"""

from __future__ import annotations

import ast
import asyncio
import copy
import functools
import keyword
import logging
import math
import re
from collections import Counter, deque
from dataclasses import dataclass, field
from datetime import date, time, timedelta
from decimal import Decimal
from typing import Any

import polars as pl

from flowfile_core.ai import record, safety, semantic_ask, semantic_ask_service, semantic_draft
from flowfile_core.ai.data_rule import VALUE_PLACEHOLDER, may_send_values
from flowfile_core.ai.local_model import code_build, oneshot
from flowfile_core.ai.providers.base import Message
from flowfile_core.ai.semantic_answer import decide_intent
from flowfile_core.assistant import contract, knowledge, model, render, sandbox, tasks
from flowfile_core.catalog.semantic import activity
from flowfile_core.notebook import allowlist

logger = logging.getLogger(__name__)

SURFACE = "assistant_ask"
PROMPT = "assistant_ask"
MAX_SOURCES = 6
MAX_TOKENS = 1500
SAMPLE_ROWS = 20
SAMPLE_CHARS = 200
MAX_LISTED_COLUMNS = 80
NAME_CHARS = 128
NOTE_CHARS = 200
DESCRIPTION_CHARS = 400
INSTRUCTION_CHARS = NOTE_CHARS * 5
OTHER_NAMES = 10
MODEL_TEXT_CHARS = 500
FILE_SUFFIXES = (".csv", ".xlsx", ".xls", ".parquet")

IMPORT = "import flowfile as ff"
_READERS = {".csv": "read_csv", ".xlsx": "read_excel", ".xls": "read_excel", ".parquet": "scan_parquet"}
_RESERVED = allowlist.RESERVED_NAMES | {"answer"}
_FRAME_STARTS = (
    "read_csv", "scan_csv", "read_excel", "scan_parquet", "read_catalog_table", "from_raw_data",
    *allowlist.INPUT_ONLY["ff"],
)  # fmt: skip
_STARTS_A_FRAME = "starts a frame of its own; the frames in ## Data are the only sources, build on their variables"
REFUSED_FF_NAMES: dict[str, str] = {**sandbox.REFUSED_FF_NAMES, **{name: _STARTS_A_FRAME for name in _FRAME_STARTS}}
"""``ff.<name>`` refused in the model's part: the sandbox's set plus every call that starts a frame."""

REASONS: dict[str, tuple[str, str]] = {
    "source_unreadable": (
        "A file or table you asked about could not be read.",
        "Check that the file opens in Flowfile, or ask about another file or table.",
    ),
    "kept_from_ai": (
        "A table you asked about is kept from AI by its confidentiality.",
        "Ask about another table, or ask a manager of the table to review its confidentiality.",
    ),
    "model_unavailable": ("The model could not be reached.", "Check the provider in Settings → AI, then ask again."),
    "timeout": ("The answer took too long and was stopped.", "Ask a narrower question, or ask again."),
    "no_code": ("The model wrote no code for this question.", "Ask again, naming the columns the question is about."),
    "model_cannot": (
        "The model says the data cannot answer this question.",
        "Ask about columns the data has, or add the file or table that holds the answer.",
    ),
    "not_built": (
        "The model's code could not be built into a flow.",
        "Ask again, naming the columns the question is about.",
    ),
    "run_failed": ("The flow ran and failed.", "Read the error below, then ask again in other words."),
    "sandbox_refused": (
        "The model's code does something an answer may not do: an answer only reads the data named and transforms it.",
        "Build that step yourself in the Designer.",
    ),
    "empty_result": (
        "The flow ran and found no rows.",
        "Check the values the question compares with, or ask more broadly.",
    ),
    "result_not_renderable": ("The result could not be put into words.", "Read the table below."),
    "code_check": (
        "The model's code could give a wrong number without saying so, so it was not run.",
        "Ask again in other words, naming the columns the question is about.",
    ),
    "no_rows_match": (
        "No rows match the question, so there is no number to give.",
        "Check the period and the values the question names: the data may not hold any. Open the flow to see "
        "which step leaves no rows.",
    ),
    "count_skips_empty": (
        "The model's code counts a column that is empty in some rows, and a count skips empty values, so the number "
        "is not the number of rows.",
        "Ask again, naming a column that is never empty, such as an id.",
    ),
}
"""Each reason's message and next step, as the person reads them."""

_REPAIR = {
    "no_code": "Your reply held no ```python block.",
    "empty_result": (
        "Your code ran, but its `answer` frame has no rows. Check the filters and the values you compare with."
    ),
    "result_not_renderable": (
        "Your code ran, but its `answer` frame cannot be put into a sentence. Keep only the columns that answer: "
        "text label columns and one number column, or one row with one value."
    ),
}
_REWRITE = (
    "Rewrite your lines and fix this. Build on the variables in ## Data and assign the result to `answer` last. "
    "Output only one ```python block, or the ```json answer block when the data cannot answer."
)
_ASSUMES = re.compile(r"^\s*#\s*Assumes:\s*(.+)$", re.IGNORECASE | re.MULTILINE)
_NUMBER = re.compile(r"\d(?:[\d,]*\d)?(?:\.\d+)?")
_EXCEPTION = re.compile(r"\s*(?:polars\.exceptions\.)?([A-Za-z]+)\b")
_NOT_FOUND = re.compile(r"""column ['"]([^'"]+)['"] not found|unable to find column ['"]([^'"]+)['"]""")
_LIMITS = frozenset({"head", "limit", "tail", "top_k", "bottom_k", "sample"})
_UNIQUE_ANY = (
    "`.unique(...)` over some columns keeps any one row of each group, so the row it keeps can change from run to "
    'run. For the top row of each group, sort first, then write keep="first" (or keep="last").'
)
_UNSORTED = (
    "`.{call}(...)` keeps the first or last row in the frame's order, and your code does not sort that frame first "
    "(a join or a grouping in between loses the order), so the row it keeps can be any row. Sort so the row you want "
    "comes first, then keep it."
)
_ANSWER_LAST = (
    "Your last assignment is not to `answer`, so the frame the answer is read from is not the one the checks read. "
    "Assign the frame that answers the question last, to `answer`."
)
_COUNT_SKIPS = (
    "count() skips empty values, so it does not count rows. To count rows, count a column that is never empty, such "
    "as an id; to count the rows that have a value, filter with `.is_not_null()` first."
)
_MEASURES = ("sum", "mean", "count")
_PIECES = 8
_CUT_UNSAID = (
    "Your code keeps only some rows (`.head`, `.sample` or the like) and then groups them, so the answer covers only "
    "those rows. When the question ranks by a total, group over all the rows; otherwise add a `# Assumes:` line before "
    "`answer` that says which rows the answer covers. `.sample` takes rows at random: for a total, use all the rows."
)
_CUT_NUMBER_UNSAID = (
    "Your code keeps only some rows (`.head`, `.sample` or the like) and then groups them, and your `# Assumes:` line "
    "holds a number your code does not use, so it is not shown. Say which rows the answer covers with the numbers your "
    "code uses."
)
_ASSUMPTION_UNSHOWN = (
    "Your `# Assumes:` line holds a number your code does not use, so it would not be shown with the answer. Say what "
    "the answer assumes with the numbers your code uses, or without a number."
)
_ASSUMPTION_LEFT_OUT = "The model stated an assumption that is not shown: it held a number the code does not use."
_TEXT_ORDER = (
    '`{name}` is text, so `{op}` compares it letter by letter, not as a number or a date: "2025-1-1" comes after '
    '"2025-03-07". Compare text with `==`, `.is_in([...])` or `.str.starts_with(...)`; use `<`, `<=`, `>` and `>=` '
    "only on number and date columns."
)
_ORDERS = {ast.Lt: "<", ast.LtE: "<=", ast.Gt: ">", ast.GtE: ">="}
_TEXT_TYPES = frozenset({"string", "str", "utf8"})
_COUNTS = frozenset({"count", "len", "n_unique"})
_NOT_OFFERED = ("read_csv", "read_excel", "scan_parquet", "from_raw_data", "len", "sample")
"""The calls of Simple build's list the ask leaves out of its own: readers, ``ff.len`` and ``.sample(n)``."""
_WRITTEN = {"unique": 'unique(["a"], keep="first")'}
_FED = "rows_fed"
_USES = re.compile(r"^\s*#\s*Uses:\s*(.+)$", re.IGNORECASE | re.MULTILINE)
_TYPED_IN = (
    "The column `{name}` of your `answer` frame is made from no column (a value written into the code, such as "
    "ff.lit(...)), so it does not come from the data. Compute every value of the answer from the columns in ## Data; "
    "a literal used with columns, such as a threshold or a division by 100, is fine."
)
_DEFINES = frozenset({"with_columns", "select", "agg"})
_FOLLOWED = 64
_ROW_COUNTS = frozenset({"len", "count"})
_INHERITED = ("description", "label", "synonyms", "ai_instructions")
ROLE_WORDS: dict[str, str] = {
    "key": "Identifier (tells rows apart; counted, never added up)",
    "time": "Date (when it happened; used for trends over time)",
    "category": "Group by (a label to split a number by)",
    "amount": "Amount (a number to add up or average)",
}
"""Each stored role in the semantic panel's words, with its hint."""


@dataclass(frozen=True)
class TableSource:
    """A catalog table the person may read, as the route found it."""

    id: int
    name: str
    qualified_name: str | None
    namespace_id: int | None
    columns: list[tuple[str, str]] = field(default_factory=list)


@dataclass(frozen=True)
class Earlier:
    """The answer a follow-up changes: its question, its assumptions and the model's lines, never its result."""

    task_id: str
    question: str
    assumptions: list[str] = field(default_factory=list)
    lines: str = ""


def earlier(found: tasks.Followed) -> Earlier:
    """The earlier answer as a follow-up sends it: its lines are its kept code without the import and the one source
    line per file or table that :func:`answer` put before them."""
    lines = "\n".join(found.code.splitlines()[1 + len(found.tables) :]).strip() if found.code else ""
    return Earlier(found.task_uuid, found.question or "", list(found.assumptions), lines)


@dataclass
class AskRequest:
    """One question over checked file paths and readable tables; ``follows`` when it changes an earlier answer.
    ``send_values`` left out means no values."""

    question: str
    files: list[str] = field(default_factory=list)
    tables: list[TableSource] = field(default_factory=list)
    send_values: bool | None = None
    follows: Earlier | None = None


@dataclass
class _Source:
    var: str
    line: str
    shown: dict[str, Any]
    table: TableSource | None = None
    columns: list[tuple[str, str]] = field(default_factory=list)
    kept: list[str] = field(default_factory=list)
    sample: pl.DataFrame | None = None
    facts: list[str] = field(default_factory=list)


@dataclass
class _About:
    """What the asked tables' semantic models add beside each source's own lines (``_Source.facts``): the approved
    metrics, the joins, the schemas' and catalogs' instructions, and how many facts of each kind went, and how many
    were kept back for naming a column kept back."""

    metrics: list[str] = field(default_factory=list)
    joins: list[str] = field(default_factory=list)
    instructions: list[str] = field(default_factory=list)
    metric_names: list[str] = field(default_factory=list)
    metric_columns: dict[str, set[str]] = field(default_factory=dict)
    joined: list[list[str]] = field(default_factory=list)
    approved: list[tuple[str, str, frozenset[tuple[str, str]]]] = field(default_factory=list)
    counts: dict[str, int] = field(
        default_factory=lambda: {"descriptions": 0, "roles": 0, "instructions": 0, "other_names": 0, "kept_back": 0}
    )

    def shown(self, text: str, kept: list[str]) -> bool:
        """Whether a fact's ``text`` may go; one that names a column kept back is counted as kept back instead."""
        if without_kept(text, kept) == text:
            return True
        self.counts["kept_back"] += 1
        return False

    def record(self) -> dict[str, Any]:
        """The facts that went, as the record's ``Sent.facts`` keeps them, with ``kept_back`` when some were; empty
        when none went."""
        facts = {
            "descriptions": self.counts["descriptions"],
            "roles": self.counts["roles"],
            "joins": self.joined,
            "metrics": self.metric_names,
            "instructions": self.counts["instructions"] + len(self.instructions),
            "other_names": self.counts["other_names"],
        }
        if self.counts["kept_back"]:
            facts["kept_back"] = self.counts["kept_back"]
        return facts if any(facts.values()) else {}


@dataclass
class Outcome:
    """What an ask came to, filled in as it goes, so a run stopped by the clock still keeps what it sent."""

    outcome: str | None = None
    reason: str | None = None
    rendered: render.Rendered | None = None
    assumptions: list[str] = field(default_factory=list)
    uses: list[str] = field(default_factory=list)
    claims: list[str] = field(default_factory=list)
    notes: list[dict[str, str]] = field(default_factory=list)
    model_said: str | None = None
    rows: pl.DataFrame | None = None
    truncated: bool = False
    detail: str | None = None
    code: str | None = None
    payload: dict[str, Any] | None = None
    tables: list[dict[str, Any]] = field(default_factory=list)
    follows: str | None = None
    changed: str | None = None
    metric: dict[str, Any] | None = None
    metric_query: dict[str, Any] | None = None
    checked_before: dict[str, Any] | None = None
    examples_used: int = 0
    sent: record.Sent = field(default_factory=record.Sent)
    usage: dict[str, int] = field(default_factory=model.new_usage)

    def abstain(self, reason: str, detail: str | None = None) -> Outcome:
        self.outcome, self.reason, self.detail = "abstain", reason, detail
        return self


@functools.cache
def system_prompt() -> str:
    """``prompts/assistant_ask.md`` plus the dialect block of Simple build's code mode as the ask offers it: no
    reader (the sources are written for the model), no ``ff.len`` (it does not build), no ``.sample(n)`` (random rows
    an answer may not total), and ``.unique`` with the ``keep`` the check asks for."""
    text = semantic_draft.system_prompt(PROMPT).rstrip()
    calls = code_build.render_dialect_block(refused=_NOT_OFFERED, signatures=_WRITTEN)
    return f"{text}\n\n## Available calls\n\n{calls}\n"


async def run_task(task_id: int, user: Any, provider: Any, request: AskRequest) -> None:
    """Run an ask task under its wall clock and keep what it came to; anything unexpected fails the task."""
    try:
        await asyncio.to_thread(tasks.start, task_id)
        outcome = Outcome()
        try:
            await asyncio.wait_for(answer(provider, request, user=user, outcome=outcome), model.wall_seconds(provider))
        except TimeoutError:
            outcome.abstain("timeout")
            outcome.rendered = None
        await asyncio.to_thread(_keep, task_id, outcome)
    except Exception as exc:
        logger.exception("assistant ask task %s failed", task_id)
        await asyncio.to_thread(tasks.fail, task_id, "internal", type(exc).__name__)


async def answer(provider: Any, request: AskRequest, *, user: Any, outcome: Outcome | None = None) -> Outcome:
    """Answer ``request`` for ``user`` with ``provider``: a sentence written from the result, or why there is none."""
    o = outcome or Outcome()
    o.follows = request.follows.task_id if request.follows is not None else None
    sources = sources_of(request)
    o.tables = [s.shown for s in sources]
    withheld = await asyncio.to_thread(withheld_columns, [t.id for t in request.tables])
    if any(withheld.whole_table(s.table.id) for s in sources if s.table is not None):
        return o.abstain("kept_from_ai")
    if request.follows is None:
        o.checked_before = await asyncio.to_thread(_checked_before, user.id, request)
    if request.tables and not request.files and request.follows is None:
        if await _from_metric(o, provider, request, sources, withheld, user):
            return o
    share = may_send_values(request.send_values)
    for s in sources:
        probe = await asyncio.to_thread(sandbox.run, f"{IMPORT}\n{s.line}\n", user.id, rows=SAMPLE_ROWS if share else 0)
        if probe.rows is None:
            return o.abstain("timeout" if probe.stopped else "source_unreadable", probe.refusal or probe.error)
        _list_columns(s, probe.rows, withheld, share)
    about = await asyncio.to_thread(_semantic_facts, user, sources)
    header = "\n".join([IMPORT, *(s.line for s in sources)])
    block = _data_block(sources)
    o.sent.sources = [
        {
            "name": (s.table.qualified_name or s.table.name) if s.table is not None else _file_name(s.shown["path"]),
            "kind": "table" if s.table is not None else "file",
            "columns": len(s.columns[:MAX_LISTED_COLUMNS]),
            "rows_sampled": s.sample.height if s.sample is not None else 0,
            "columns_kept_back": len(s.kept),
        }
        for s in sources
    ]
    o.sent.level = "values" if any(source["rows_sampled"] for source in o.sent.sources) else "structure"
    o.sent.facts = about.record()
    kept = [name for s in sources for name in s.kept]
    before = None
    if request.follows is not None:
        before = without_kept(_earlier_text(request.follows, share, kept), kept)
    examples = await asyncio.to_thread(_examples, user.id, request, len(sources), kept, share)
    o.examples_used = len(examples)
    messages = [
        Message(role="system", content=system_prompt()),
        Message(role="user", content=_user_message(request.question, block, sources, about, share, before, examples)),
    ]
    listed = [name for s in sources for name, _ in s.columns]
    text = frozenset(name for s in sources for name, kind in s.columns if str(kind).lower() in _TEXT_TYPES)
    failure = "no_code"
    empty: str | None = None
    for attempt in range(code_build.REPAIR_ROUNDS + 1):
        o.sent.calls.append("ask" if attempt == 0 else "repair")
        try:
            content = await model.call(
                provider, messages, surface=SURFACE, max_tokens=MAX_TOKENS, user_id=user.id, usage=o.usage
            )
        except model.ModelUnavailable as exc:
            return o.abstain("model_unavailable", str(exc))
        o.rows, o.rendered, o.code, o.payload, o.detail, o.assumptions, o.uses = None, None, None, None, None, [], []
        o.claims, o.notes = [], []
        code = code_build.extract_code(content)
        if code is None:
            # only an answer object ends the ask; extract_answer returns plain prose as it is
            said = oneshot.extract_answer(content) if "{" in content else None
            if said:
                # a number the question and the column list do not hold may be worked out of sample rows
                given = _numbers_in(f"{request.question}\n{block}")
                o.model_said = said[:MODEL_TEXT_CHARS] if _numbers_in(said) <= given else None
                return o.abstain("model_cannot")
            failure, feedback = "no_code", _REPAIR["no_code"]
        else:
            part = code_build.strip_echoed(code, code_build.CanvasContext(block=block))
            repair_left = attempt < code_build.REPAIR_ROUNDS
            failure, feedback = await _try(o, part, header, user.id, listed, about.metric_columns, text, repair_left)
            if failure is None:
                o.outcome, o.reason = "answer", None
                if request.follows is not None and request.follows.lines:
                    o.changed = changes(request.follows.lines, part)
                o.notes += await asyncio.to_thread(_code_notes, o.code, user.id, sources, about)
                if empty is not None:
                    o.notes.append(_note("retry", _retried(empty, part)))
                if _unshown(part) is not None:
                    o.notes.append(_note("assumption", _ASSUMPTION_LEFT_OUT))
                return o
            if failure in ("no_rows_match", "timeout"):
                # the code ran as asked; a repair could only change the question or run as long again
                return o.abstain(failure, o.detail)
            empty = part if failure == "empty_result" else None
        if attempt < code_build.REPAIR_ROUNDS:
            messages = [
                *messages,
                Message(role="assistant", content=content),
                Message(role="user", content=f"{without_kept(feedback, kept)}\n{_REWRITE}"),
            ]
    o.outcome, o.reason = ("refused" if failure == "sandbox_refused" else "abstain"), failure
    return o


def _flowframe_code(code: str) -> bool:
    """Whether kept code is a FlowFrame script; an answer from an approved metric keeps its SQL instead."""
    return code.startswith(f"{IMPORT}\n")


def _checked_before(user_id: int, request: AskRequest) -> dict[str, Any] | None:
    """The person's own answer judged right to the same question over the same sources (:func:`knowledge.same_question`)
    as the card offers it: its task id and when it was judged; ``None`` when there is none."""
    try:
        found = knowledge.same_question(user_id, request.question, [t.id for t in request.tables], request.files)
    except Exception:  # noqa: BLE001
        logger.warning("assistant ask: the person's checked answers were not read", exc_info=True)
        return None
    if found is None:
        return None
    return {"task_id": found.task_id, "judged_at": found.judged_at.isoformat() if found.judged_at else None}


def _examples(user_id: int, request: AskRequest, sources: int, kept: list[str], share: bool) -> list[tuple[str, str]]:
    """The person's own answers judged right over these sources (:func:`knowledge.examples_for`) as worked examples:
    each question with the lines the model wrote, never one that names a kept-back column; with values off their
    literals are masked. An example that cannot be read is left out."""
    try:
        found = knowledge.examples_for(user_id, [t.id for t in request.tables], request.files)
    except Exception:  # noqa: BLE001
        logger.warning("assistant ask: the person's checked answers were not read", exc_info=True)
        return []
    out = []
    for right in found:
        if not _flowframe_code(right.code):
            continue
        lines = "\n".join(right.code.splitlines()[1 + sources :]).strip()
        named = f"{right.question}\n{lines}"
        if not lines or without_kept(named, kept) != named:
            continue
        shown = lines if share else without_literals(lines)
        if shown:
            out.append((one_line(right.question, 2000), shown))
    return out


async def _from_metric(
    o: Outcome, provider: Any, request: AskRequest, sources: list[_Source], withheld: Any, user: Any
) -> bool:
    """Answer from the semantic ask's pick of an approved metric of the tables asked about, when it comes back whole:
    it ran, nothing was dropped, no error, and the renderer stated it. One call without a repair round, in the task's
    usage and named ``metric`` in ``sent.calls``; anything less, or any error, leaves the rest of ``o`` as it was."""
    from flowfile_core.ai.chart_routes import table_source

    tables = [s.table for s in sources if s.table is not None]
    kept_by = {t.id: withheld.names(t.id, [n for n, _ in t.columns]) for t in tables}
    kept = [name for names in kept_by.values() for name in names]
    found = await asyncio.to_thread(_metric_menu, user, request, sources, kept)
    if found is None:
        return False
    namespace_id, menu, items, kept_back = found
    told = menu.instructions
    instructions = told if told and without_kept(told, kept) == told else None
    kept_back += 1 if told and instructions is None else 0
    o.sent.calls.append("metric")
    try:
        picked = await semantic_ask_service.pick(
            provider, user, namespace_id, items, request.question, instructions=instructions, usage=o.usage,
            repair=False,
        )  # fmt: skip
        if not picked.whole or _matched_by_closeness(picked.answer):
            return False
        result, query = picked.result, picked.answer.query
        payload, sql = await asyncio.to_thread(
            semantic_ask_service.on_service,
            user,
            lambda service: service.metric_flow_data(namespace_id, query, result.metric.name),
        )
        rows = _metric_rows(result)
    except Exception:  # noqa: BLE001
        logger.warning("assistant ask: the approved metric did not answer", exc_info=True)
        return False
    truncated = _metric_cut(result, query, picked.answer.intent)
    if query.filters and not truncated and _nothing_counted(rows):
        # a filter may match nothing; the code path counts what feeds the number
        return False
    rendered = render.render(rows, truncated=truncated, node=_sql_node(payload), grain=query.grain)
    if rendered.sentence is None:
        return False
    o.outcome, o.reason = "answer", None
    o.rows, o.truncated, o.rendered, o.code, o.payload = rows, truncated, rendered, sql, payload
    o.notes = [_note("metric_reading", semantic_ask.reading(query))]
    o.uses = [result.metric.name]
    o.metric = {"name": result.metric.name, "version": result.metric.version}
    o.metric_query = {"namespace_id": namespace_id, "query": query.model_dump(mode="json")}
    o.sent.level = "structure"
    o.sent.sources = [
        table_source(t.qualified_name or t.name, len(t.columns) - len(kept_by[t.id]), len(kept_by[t.id]))
        for t in tables
    ]
    o.sent.facts = {
        "metrics": [item.name for item in items],
        "descriptions": sum(1 for item in items if item.meaning),
        "other_names": sum(len(item.synonyms) for item in items),
        "instructions": 1 if instructions else 0,
    }
    if kept_back:
        o.sent.facts["kept_back"] = kept_back
    return True


def _metric_menu(
    user: Any, request: AskRequest, sources: list[_Source], kept: list[str]
) -> tuple[int, Any, list[Any], int] | None:
    """The schema of the tables asked about whose approved metrics the dock may send (:func:`_metric_items`), its menu,
    those metrics and how many facts were kept back; ``None`` when no schema has one, or more than one does."""
    found = []
    for namespace_id in sorted({t.namespace_id for t in request.tables if t.namespace_id is not None}):
        work = functools.partial(semantic_ask_service.Menu, namespace_id=namespace_id, question=request.question)
        try:
            menu = semantic_ask_service.on_service(user, work)
        except Exception:  # noqa: BLE001
            logger.warning("assistant ask: the metrics of namespace %s were not read", namespace_id, exc_info=True)
            continue
        items, kept_back = _metric_items(menu, sources, kept)
        if items:
            found.append((namespace_id, menu, items, kept_back))
    return found[0] if len(found) == 1 else None


def _metric_items(menu: Any, sources: list[_Source], kept: list[str]) -> tuple[list[Any], int]:
    """The menu's metrics on the tables asked about, as the dock may send them: none whose definition names a kept-back
    column or a table not asked about; of each, only the columns of the tables asked about that are not kept back, and
    none of its words that names a kept-back column. Answers them with how many metrics, meanings and other names were
    kept back for naming one."""
    from flowfile_core.ai.semantic_ask import MenuItem

    asked = {s.table.id for s in sources if s.table is not None}

    def shown(metric: Any, name: str) -> bool:
        ref = menu.ref(metric, name)
        return menu.column(ref) is not None and menu.snap.table(ref[0]).uid in asked

    def unkept(text: str) -> bool:
        return without_kept(text, kept) == text

    items, kept_back = [], 0
    for item in menu.items:
        m = item.metric
        table = menu.snap.table(m.table)
        texts = [t for t in (m.expression, m.filter, m.time_column) if isinstance(t, str) and t]
        if table is None or table.uid not in asked:
            continue
        if not all(unkept(t) for t in texts):
            kept_back += 1
            continue
        if _reads_other_table(texts, sources):
            continue
        dimensions = [d for d in item.dimensions if shown(m, d)]
        words = {d: [w for w in item.dimension_words.get(d, []) if unkept(w)] for d in dimensions}
        meaning = item.meaning if item.meaning and unkept(item.meaning) else None
        synonyms = [w for w in item.synonyms if unkept(w)]
        kept_back += (1 if item.meaning and meaning is None else 0) + len(item.synonyms) - len(synonyms)
        items.append(
            MenuItem(
                metric=m,
                meaning=meaning,
                synonyms=synonyms,
                dimensions=dimensions,
                columns=[c for c in item.columns if shown(m, c)],
                dimension_words=words,
                known_values={f: values for f, values in item.known_values.items() if shown(m, f)},
            )
        )
    return items, kept_back


def _metric_rows(result: Any) -> pl.DataFrame:
    """A metric's result rows as a frame, its date, datetime and decimal columns, which the SQL path answers as text,
    read back as the types it names."""
    from flowfile_core.flowfile.flow_data_engine.flow_file_column.utils import known_polars_type

    def read_back(name: str, dtype: Any) -> pl.Expr:
        if dtype == pl.Date:
            return pl.col(name).str.to_date(strict=False)
        if dtype == pl.Datetime:
            return pl.col(name).str.to_datetime(strict=False)
        return pl.col(name).cast(dtype, strict=False)

    frame = pl.DataFrame(result.rows, schema=result.columns, orient="row", infer_schema_length=None)
    typed = {name: known_polars_type(dtype) for name, dtype in zip(result.columns, result.dtypes, strict=False)}
    return frame.with_columns(
        [
            read_back(name, dtype)
            for name, dtype in typed.items()
            if dtype in (pl.Date, pl.Datetime, pl.Decimal) and frame.schema[name] == pl.String
        ]
    )


def _sql_node(payload: dict[str, Any]) -> int | None:
    """The SQL Query node of a metric answer's flow, which the answer's facts are read from."""
    return next((node["id"] for node in payload["nodes"] if node["type"] == "sql_query"), None)


def _matched_by_closeness(answer: Any) -> bool:
    """Whether the pick's metric is the closest menu name to one the model wrote, not the name it wrote."""
    return answer.query is not None and any(note.endswith(f" read as {answer.query.metric!r}") for note in answer.notes)


def _metric_cut(result: Any, query: Any, intent: Any) -> bool:
    """Whether a metric's rows are part of its answer: the result says so, or a grouped query that is not a top N
    filled its own ``LIMIT``."""
    grouped = bool(query.dimensions or query.grain)
    return bool(result.truncated) or (grouped and len(result.rows) >= query.limit and (intent is None or intent.n == 1))


async def _try(
    o: Outcome,
    part: str,
    header: str,
    user_id: int,
    listed: list[str],
    metrics: dict[str, set[str]],
    text: frozenset[str] = frozenset(),
    repair_left: bool = False,
) -> tuple[str | None, str]:
    """Pre-scan the model's part, run it behind the source lines and render; the reason and feedback when it fails.
    A metric its ``# Uses:`` lines name is kept in ``uses`` when the code names every column the metric's definition
    names (``metrics``), else in ``claims``. ``text`` are the listed text columns the check before the run knows; with
    a repair round left an ``# Assumes:`` line the number rule drops goes back before the run. The step that left no
    rows for a count of 0 is the first of ``o.notes``."""
    try:
        code_build.prescan(part, REFUSED_FF_NAMES)
    except code_build.CodeBuildRefusal as refused:
        o.detail = refused.message
        return "sandbox_refused", _failed_at(refused.message, refused.line)
    if not any(isinstance(statement, ast.Assign) for statement in ast.parse(part).body):
        return "no_code", "Your lines assign no frame."
    checked = _checked(part, text)
    if checked is None and repair_left and (line := _unshown(part)) is not None:
        checked = _ASSUMPTION_UNSHOWN, line
    if checked is not None:
        o.detail = checked[0]
        return "code_check", f"Your code was not run; line {checked[1]} of your lines: {checked[0]}"
    script = f"{header}\n{part}"
    offset = header.count("\n") + 1
    result = await asyncio.to_thread(sandbox.run, script, user_id)
    o.code, o.payload, o.assumptions = script, result.flowfile_data, _assumptions(part)
    claimed = _uses(part, list(metrics))
    named = {text.lower() for text in _string_constants(part)}
    o.uses = [m for m in claimed if metrics[m] and {c.lower() for c in metrics[m]} <= named]
    o.claims = [m for m in claimed if m not in o.uses]
    line = result.line - offset if result.line and result.line > offset else None
    own = [*listed, *_own_names(part)]
    reason, detail, rendered, o.notes = await asyncio.to_thread(_judge, result, script, user_id)
    o.detail = detail
    if reason == "sandbox_refused":
        return reason, _failed_at(detail, line)
    if reason == "not_built":
        return reason, _failed_at(detail, line) + _join_hint(detail, own)
    if reason == "run_failed":
        return reason, _run_feedback(detail, own)
    if reason == "count_skips_empty":
        return reason, f"Your code ran, but {detail[0].lower()}{detail[1:]} {_COUNT_SKIPS}"
    if rendered is None:
        return reason, ""
    o.rows, o.truncated, o.rendered = result.rows, result.truncated, rendered
    if reason is None:
        return None, ""
    return reason, _REPAIR.get(reason, _REPAIR["result_not_renderable"])


def _judge(
    result: sandbox.SandboxResult, script: str, user_id: int
) -> tuple[str | None, str | None, render.Rendered | None, list[dict[str, str]]]:
    """What a sandbox run of ``script`` came to: its reason (``None`` when it answered), the detail kept with it, the
    rendered sentence once rows were read, and the ``empty`` note of a count of 0. A result of nothing is counted back
    in the sandbox piece by piece (:meth:`_Lineage.empty_step`): no number, unless the last aggregate is a count, whose
    0 is the answer, with the step that left no rows named. A total count below the rows it reads skips empty values."""
    if result.stopped:
        return "timeout", result.refusal, None, []
    if result.refusal:
        return "sandbox_refused", result.refusal, None, []
    if result.error:
        return ("not_built" if result.flowfile_data is None else "run_failed"), result.error, None, []
    lineage = None if result.truncated else _Lineage.of(script)
    notes = []
    if lineage is not None:
        step = lineage.empty_step(user_id) if _nothing_counted(result.rows) else None
        if step is not None and not lineage.counts_last():
            return "no_rows_match", None, None, []
        if step is not None:
            notes.append(_note("empty", f"No rows are left {step}, so the count is 0."))
        skipped = lineage.skipped_empty(result.rows, user_id)
        if skipped is not None:
            said = f"The count reads `{skipped}`, which is empty in some of the rows it counts."
            return "count_skips_empty", said, None, []
    rendered = render.render(result.rows, truncated=result.truncated, node=result.node_id)
    return rendered.reason, None, rendered, notes


def without_kept(text: str, names: list[str]) -> str:
    """``text`` with every column name kept back replaced, so a build error that lists a table's columns names none."""
    for name in names:
        text = re.sub(rf"(?<!\w){re.escape(name)}(?!\w)", "<kept back>", text)
    return text


class _MaskLiterals(ast.NodeTransformer):
    """Puts the placeholder in place of every string and number literal; the text inside ``col(...)`` stays."""

    def visit_Call(self, node: ast.Call) -> ast.AST:
        func = node.func
        name = func.attr if isinstance(func, ast.Attribute) else func.id if isinstance(func, ast.Name) else None
        if name == "col":
            node.func = self.visit(func)
            return node
        return self.generic_visit(node)

    def visit_Constant(self, node: ast.Constant) -> ast.AST:
        if isinstance(node.value, str | bytes | int | float | complex) and not isinstance(node.value, bool):
            return ast.Name(id=VALUE_PLACEHOLDER, ctx=ast.Load())
        return node

    def visit_JoinedStr(self, node: ast.JoinedStr) -> ast.AST:
        return ast.Name(id=VALUE_PLACEHOLDER, ctx=ast.Load())


def without_literals(code: str) -> str | None:
    """``code`` with every string and number literal masked, the column names inside ``col(...)`` kept and the
    comments left out: what a model may read of lines written while it saw sample rows, when values may not go now.
    ``None`` when it does not parse."""
    try:
        tree = ast.parse(code)
    except SyntaxError:
        return None
    return ast.unparse(_MaskLiterals().visit(tree))


def _failed_at(message: str, line: int | None) -> str:
    where = f" at line {line} of your lines" if line else ""
    return f"Your code failed{where}: {message}"


def exception_kind(error: str) -> str | None:
    """The Polars exception class an error's text starts with, or ``None``: all a model may read of a run error whose
    text can quote cells."""
    import polars.exceptions

    match = _EXCEPTION.match(error)
    return match.group(1) if match and isinstance(getattr(polars.exceptions, match.group(1), None), type) else None


def _run_feedback(error: str, listed: list[str]) -> str:
    """The run error as the model may see it: the Polars exception class and the columns its text names, of those
    listed or named by the model's own lines."""
    kind = exception_kind(error)
    named = [n for n in dict.fromkeys(listed) if re.search(rf"(?<!\w){re.escape(n)}(?!\w)", error)]
    text = "Your code built, but running it failed"
    if kind:
        text += f" with {kind}"
    if named:
        text += f"; the error names the columns {', '.join(named)}"
    text += ". Check the types of the columns you use and the values you compare them with."
    return text + _join_hint(error, listed)


def _join_hint(error: str, known: list[str]) -> str:
    """For a column the error says is missing, of those listed or named by the model's own lines: where it went."""
    for match in _NOT_FOUND.finditer(error):
        name = match.group(1) or match.group(2)
        if name in known:
            return (
                f" The frame you used has no column `{name}`: a column made in another frame is there only after you "
                'join that frame on; join a one-row total with how="cross", then divide.'
            )
    return ""


def _own_names(part: str) -> list[str]:
    """The column names the model's lines write themselves: the text in each ``ff.col(...)`` and ``.alias(...)``."""
    names = []
    for node in ast.walk(ast.parse(part)):
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute) and node.func.attr in ("col", "alias"):
            names += [a.value for a in node.args if isinstance(a, ast.Constant) and isinstance(a.value, str)]
    return names


def _method_call(node: Any, *names: str) -> bool:
    return isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute) and node.func.attr in names


def _checked(part: str, text: frozenset[str] = frozenset()) -> tuple[str, int] | None:
    """What the check before the run refuses, with its line in the model's lines: a last assignment that is not to
    ``answer`` (the frame the sandbox reads), a ``unique`` over some columns that may keep any row, a first or last
    row kept from a frame not sorted first, rows cut by ``head`` and then grouped with no ``# Assumes:`` line, a
    column of the ``answer`` frame made from no column (:func:`_typed_in`), or one of the ``text`` columns compared
    with ``<``, ``<=``, ``>`` or ``>=`` against text (:func:`_text_ordered`)."""
    tree = ast.parse(part)
    last = next((s for s in reversed(tree.body) if isinstance(s, ast.Assign)), None)
    if last is not None and [ast.unparse(t) for t in last.targets] != ["answer"]:
        return _ANSWER_LAST, last.lineno
    for node in ast.walk(tree):
        if _method_call(node, "unique") and _over_some_columns(node):
            keep = next((k.value for k in node.keywords if k.arg == "keep"), None)
            if not (isinstance(keep, ast.Constant) and keep.value in ("first", "last")):
                return _UNIQUE_ANY, node.lineno
    for index, statement in enumerate(tree.body):
        for node in ast.walk(statement):
            kept = _kept_by_order(node)
            if kept is not None and not _sorted(kept[1], tree.body, index):
                return _UNSORTED.format(call=kept[0]), node.lineno
    cut: set[str] = set()
    for statement in tree.body:
        for node in ast.walk(statement):
            if _method_call(node, "group_by") and _reads_cut_rows(node.func.value, cut) and not _assumptions(part):
                return (_CUT_NUMBER_UNSAID if _ASSUMES.search(part) else _CUT_UNSAID), node.lineno
        if isinstance(statement, ast.Assign) and _reads_cut_rows(statement.value, cut):
            cut |= {t.id for t in statement.targets if isinstance(t, ast.Name)}
    typed = _typed_in(tree.body)
    if typed is not None:
        return _TYPED_IN.format(name=typed[0]), typed[1]
    for node in ast.walk(tree):
        ordered = _text_ordered(node, text)
        if ordered is not None:
            return _TEXT_ORDER.format(name=ordered[0], op=ordered[1]), node.lineno
    return None


def _text_ordered(node: ast.AST, text: frozenset[str]) -> tuple[str, str] | None:
    """The column and the operator of a comparison by order (``<``, ``<=``, ``>``, ``>=``) between one of the
    ``text`` columns, as ``ff.col("name")``, and text written into the code, either way round."""
    if not isinstance(node, ast.Compare):
        return None
    sides = [node.left, *node.comparators]
    for op, left, right in zip(node.ops, sides, sides[1:], strict=False):
        if type(op) not in _ORDERS:
            continue
        for column, other in ((left, right), (right, left)):
            name = _plain_column(column)
            if name in text and _text_literal(other):
                return name, _ORDERS[type(op)]
    return None


def _text_literal(node: ast.expr) -> bool:
    """A text written into the code: ``"x"`` or ``ff.lit("x")``."""
    if _method_call(node, "lit") and len(node.args) == 1:
        node = node.args[0]
    return isinstance(node, ast.Constant) and isinstance(node.value, str)


def _kept_by_order(node: ast.AST) -> tuple[str, ast.expr] | None:
    """A call that keeps a row by its place in the frame, with the frame it reads: ``unique(..., keep="first")`` or
    ``"last"``, or ``.first()`` / ``.last()`` inside a grouping's ``.agg(...)``."""
    if _method_call(node, "unique") and _over_some_columns(node):
        keep = next((k.value for k in node.keywords if k.arg == "keep"), None)
        if isinstance(keep, ast.Constant) and keep.value in ("first", "last"):
            return "unique", node.func.value
    if _method_call(node, "agg") and _method_call(node.func.value, "group_by"):
        args = [*node.args, *(k.value for k in node.keywords)]
        found = next((n.func.attr for a in args for n in ast.walk(a) if _method_call(n, "first", "last")), None)
        if found is not None:
            return found, node.func.value.func.value
    return None


def _sorted(frame: ast.expr, body: list[ast.stmt], before: int) -> bool:
    """Whether ``frame`` is sorted with no step after the sort that loses the order (a join, a grouping, a ``unique``
    or a pivot), followed back through the names it builds on."""
    for _ in range(len(body) + 1):
        calls = _calls(frame)
        for call in reversed(calls):
            if call.func.attr == "sort":
                return True
            if call.func.attr in ("join", "group_by", "agg", "unique", "pivot", "unpivot"):
                return False
        base = calls[0].func.value if calls else frame
        at = _bound_at(body, before, base.id) if isinstance(base, ast.Name) else None
        if at is None:
            return False
        frame, before = body[at].value, at
    return False


def _typed_in(body: list[ast.stmt]) -> tuple[str, int] | None:
    """A column the ``answer`` frame ends with whose last making reads no column at all, such as a bare
    ``ff.lit(...)`` given a name, with that line; a literal used with columns reads them and passes. A variable is
    followed to its single value first (:func:`_followed`); one the check cannot follow is unknown, so an expression
    that reads no column and names one is refused, and so is an argument that is one (named after the variable). Only
    the statements the ``answer`` frame is built from count."""
    at = _bound_at(body, len(body), "answer")
    if at is None:
        return None
    on_way = _built_from(body, at)
    assigned = _single_assignments(body)
    made: dict[str, int | None] = {}
    for index, statement in enumerate(body):
        if index not in on_way or not isinstance(statement, ast.Assign):
            continue
        for call in _calls(statement.value):
            if call.func.attr in _DEFINES:
                for name, expr in _items(call, assigned):
                    if expr is None:
                        continue
                    if name is None:
                        if not _reads_columns(expr):
                            return _first_variable(expr), expr.lineno
                        continue
                    made[name] = None if _reads_columns(expr) else expr.lineno
            elif call.func.attr == "rename" and call.args and isinstance(call.args[0], ast.Dict):
                for old, new in zip(call.args[0].keys, call.args[0].values, strict=False):
                    if isinstance(old, ast.Constant) and isinstance(new, ast.Constant) and isinstance(new.value, str):
                        made[new.value] = made.get(old.value)
    for name in _frame_columns(body[at].value, body, at, assigned):
        if made.get(name) is not None:
            return name, made[name]
    return None


def _built_from(body: list[ast.stmt], at: int) -> set[int]:
    """The statements the one at ``at`` is built from, itself included: each that binds a name it reads, and so on."""
    found: set[int] = set()
    todo = [at]
    while todo:
        index = todo.pop()
        if index in found:
            continue
        found.add(index)
        for node in ast.walk(body[index]):
            if isinstance(node, ast.Name) and isinstance(node.ctx, ast.Load):
                bound = _bound_at(body, index, node.id)
                if bound is not None:
                    todo.append(bound)
    return found


def _single_assignments(body: list[ast.stmt]) -> dict[str, ast.expr]:
    """Each name the script binds once, by a plain ``name = value`` statement of its own, with that value. A name
    bound twice, in a loop or a comprehension, by a ``def`` or an import, or any other way is left out: its value
    cannot be told, so it counts as unknown."""
    bound: Counter[str] = Counter()
    for node in (node for statement in body for node in ast.walk(statement)):
        if isinstance(node, ast.Name) and not isinstance(node.ctx, ast.Load):
            bound[node.id] += 1
        elif isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef | ast.ClassDef):
            bound[node.name] += 1
        elif isinstance(node, ast.alias):
            bound[(node.asname or node.name).split(".")[0]] += 1
    return {
        statement.targets[0].id: statement.value
        for statement in body
        if isinstance(statement, ast.Assign)
        and len(statement.targets) == 1
        and isinstance(statement.targets[0], ast.Name)
        and bound[statement.targets[0].id] == 1
    }


class _Follow(ast.NodeTransformer):
    """Puts each variable's single value in its place, followed through the variables that value names, at most
    :data:`_FOLLOWED` of them; a name it cannot follow stays as it is."""

    def __init__(self, assigned: dict[str, ast.expr]) -> None:
        self.assigned, self.left, self.seen = assigned, _FOLLOWED, set()

    def visit_Name(self, node: ast.Name) -> ast.AST:
        value = self.assigned.get(node.id)
        if value is None or node.id in self.seen or self.left <= 0 or not isinstance(node.ctx, ast.Load):
            return node
        self.left -= 1
        self.seen.add(node.id)
        followed = self.visit(copy.deepcopy(value))
        self.seen.discard(node.id)
        return followed


def _followed(expr: ast.expr, assigned: dict[str, ast.expr]) -> ast.expr:
    """``expr`` with each variable it names replaced by the value it was assigned (:func:`_single_assignments`)."""
    return _Follow(assigned).visit(copy.deepcopy(expr))


def _first_variable(expr: ast.expr) -> str:
    return next((n.id for n in ast.walk(expr) if isinstance(n, ast.Name) and n.id != "ff"), "literal")


def _calls(node: ast.expr) -> list[ast.Call]:
    """The method calls of a chain such as ``frame.filter(...).select(...)``, the first applied first."""
    calls = []
    while isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute):
        calls.append(node)
        node = node.func.value
    return calls[::-1]


def _plain_column(node: ast.expr) -> str | None:
    """The name in ``ff.col("name")``."""
    if (
        isinstance(node, ast.Call)
        and isinstance(node.func, ast.Attribute)
        and node.func.attr == "col"
        and isinstance(node.func.value, ast.Name)
        and node.func.value.id == "ff"
        and len(node.args) == 1
        and isinstance(node.args[0], ast.Constant)
        and isinstance(node.args[0].value, str)
    ):
        return node.args[0].value
    return None


def _items(call: ast.Call, assigned: dict[str, ast.expr]) -> list[tuple[str | None, ast.expr | None]]:
    """The columns a ``with_columns``, ``select``, ``agg`` or ``group_by`` call names, each with the expression that
    makes it, or ``None`` for a column named as it is. Each variable is followed to its value first, so
    ``select(keep)`` with ``keep = ["total"]`` names ``total``; an argument whose column name still depends on a
    variable that cannot be followed has the name ``None``."""
    args: list[ast.expr] = []
    for arg in (_followed(a, assigned) for a in call.args):
        inner = arg.value if isinstance(arg, ast.Starred) else arg
        args += inner.elts if isinstance(inner, ast.List | ast.Tuple) else [arg]
    out: list[tuple[str | None, ast.expr | None]] = []
    for arg in args:
        if isinstance(arg, ast.Constant) and isinstance(arg.value, str):
            out.append((arg.value, None))
        elif (name := _plain_column(arg)) is not None:
            out.append((name, None))
        else:
            out.append((_output_name(arg), arg))
    return out + [(k.arg, _followed(k.value, assigned)) for k in call.keywords if k.arg]


def _output_name(expr: ast.expr) -> str | None:
    """The name Polars gives an expression's column: its ``.alias(...)``, else its first column, else ``literal``;
    ``None`` when it names a variable instead, whose value the check cannot follow."""
    node = expr
    while isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute):
        if node.func.attr == "alias" and node.args and isinstance(node.args[0], ast.Constant):
            return str(node.args[0].value)
        node = node.func.value
    first = next((name for n in ast.walk(expr) if (name := _plain_column(n)) is not None), None)
    if first is not None:
        return first
    return None if _names_variable(expr) else "literal"


def _names_variable(expr: ast.expr) -> bool:
    """Whether ``expr`` names a variable of the script (anything but ``ff``), which may hold columns."""
    return any(isinstance(n, ast.Name) and n.id != "ff" for n in ast.walk(expr))


def _reads_columns(expr: ast.expr) -> bool:
    """Whether ``expr`` reads the data: an ``ff.<name>(...)`` naming a column, or a row count."""
    for node in ast.walk(expr):
        if not (
            isinstance(node, ast.Call)
            and isinstance(node.func, ast.Attribute)
            and isinstance(node.func.value, ast.Name)
            and node.func.value.id == "ff"
        ):
            continue
        name = node.func.attr
        if name in _ROW_COUNTS or (name == "col" and node.args):
            return True
        if name != "lit" and any(isinstance(a, ast.Constant) and isinstance(a.value, str) for a in node.args):
            return True
    return False


def _frame_columns(
    frame: ast.expr, body: list[ast.stmt], before: int, assigned: dict[str, ast.expr], depth: int = 0
) -> list[str]:
    """The columns a step of the script names that ``frame`` ends with, followed back through the names it builds
    on and the frames it joins; columns read from a source are not listed."""
    if depth > len(body):
        return []
    names: list[str] = []
    calls = _calls(frame)
    for call in reversed(calls):
        attr = call.func.attr
        if attr == "with_columns":
            names += [name for name, _ in _items(call, assigned) if name is not None]
        elif attr in ("select", "agg"):
            names += [name for name, _ in _items(call, assigned) if name is not None]
            if attr == "agg" and _method_call(call.func.value, "group_by"):
                names += [name for name, _ in _items(call.func.value, assigned) if name is not None]
            return names
        elif attr in ("pivot", "unpivot"):
            return names
        elif attr == "join" and call.args:
            names += _frame_columns(call.args[0], body, before, assigned, depth + 1)
    base = calls[0].func.value if calls else frame
    if isinstance(base, ast.Name):
        at = _bound_at(body, before, base.id)
        if at is not None:
            names += _frame_columns(body[at].value, body, at, assigned, depth + 1)
    return names


def _over_some_columns(call: ast.Call) -> bool:
    """A ``unique`` call given a subset of columns; an expression's ``unique()`` takes none."""
    subset = [k.value for k in call.keywords if k.arg == "subset"] or call.args[:1]
    return any(not (isinstance(s, ast.Constant) and (s.value is None or isinstance(s.value, bool))) for s in subset)


def _reads_cut_rows(node: ast.expr, cut: set[str]) -> bool:
    return any(_method_call(n, *_LIMITS) or (isinstance(n, ast.Name) and n.id in cut) for n in ast.walk(node))


def _nothing_counted(rows: pl.DataFrame) -> bool:
    """One row whose number cells are all 0 or empty, or whose cells are all empty: what an aggregate gives over no
    rows."""
    if rows.height != 1 or not rows.columns:
        return False
    cells = rows.row(0, named=True)
    if all(value is None for value in cells.values()):
        return True
    numbers = [c for c in rows.columns if rows.schema[c].is_numeric()]
    return bool(numbers) and all(cells[c] is None or cells[c] == 0 for c in numbers)


def _count_rows(cut: str, user_id: int) -> int | None:
    """How many rows the frame a cut script's last line binds holds, counted in the sandbox; ``None`` when the count
    does not run."""
    result = sandbox.run(cut, user_id, rows=1, plan=lambda frame, _schema: frame.select(pl.len().alias("rows")))
    if result.rows is None or result.rows.shape != (1, 1):
        return None
    return int(result.rows.item())


@dataclass
class _Lineage:
    """What the frame a script binds last is made from, walked back from that assignment through the names its lines
    build on and both sides of each join: each grouping's ``.agg(...)`` with the frame it reads (the last one on the
    way first), the columns those aggregates read, each ``ff.when`` condition of a ``with_columns`` with the column it
    makes, each row cut that feeds an aggregate, and each join with the measures an aggregate after it takes. Counts
    in the sandbox are kept per cut script, so a piece is counted once."""

    body: list[ast.stmt]
    fed_name: str
    assigned: dict[str, ast.expr]
    aggregates: list[tuple[int, ast.Call, ast.expr]] = field(default_factory=list)
    read: set[str] = field(default_factory=set)
    whens: list[tuple[int, ast.expr, ast.expr, str | None]] = field(default_factory=list)
    cuts: list[tuple[ast.Call, ast.expr]] = field(default_factory=list)
    joins: dict[int, tuple[int, ast.Call, frozenset[str]]] = field(default_factory=dict)
    counted: dict[str, int | None] = field(default_factory=dict)

    @classmethod
    def of(cls, script: str) -> _Lineage | None:
        try:
            body = ast.parse(script).body
        except SyntaxError:
            return None
        last = next((i for i in range(len(body) - 1, -1, -1) if isinstance(body[i], ast.Assign)), None)
        if last is None:
            return None
        taken = {n.id for s in body for n in ast.walk(s) if isinstance(n, ast.Name)}
        fed = next(name for n in range(len(taken) + 1) if (name := f"{_FED}_{n}" if n else _FED) not in taken)
        walk = cls(body, fed, _single_assignments(body))
        walk._walk(last)
        return walk

    def _walk(self, last: int) -> None:
        start = (last, self.body[last].value, False, frozenset())
        todo: deque[tuple[int, ast.expr, bool, frozenset[str]]] = deque([start])
        seen: set[tuple[int, bool, frozenset[str]]] = set()
        visited: set[int] = set()
        while todo:
            i, node, aggregated, measures = todo.popleft()
            while isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute):
                attr, receiver = node.func.attr, node.func.value
                first = id(node) not in visited
                visited.add(id(node))
                if attr == "agg" and _method_call(receiver, "group_by"):
                    args = [_followed(a, self.assigned) for a in [*node.args, *(k.value for k in node.keywords)]]
                    inner = [n for a in args for n in ast.walk(a)]
                    if first:
                        self.aggregates.append((i, node, receiver.func.value))
                        self.read |= {name for n in inner if (name := _plain_column(n)) is not None}
                    aggregated = True
                    measures = measures | {n.func.attr for n in inner if _method_call(n, *_MEASURES)}
                    node = receiver.func.value
                    continue
                if attr in _LIMITS and aggregated and not any(cut is node for cut, _ in self.cuts):
                    self.cuts.append((node, receiver))
                elif attr == "join" and node.args:
                    kept = self.joins.get(id(node), (i, node, frozenset()))[2]
                    self.joins[id(node)] = (i, node, kept | (measures if aggregated else frozenset()))
                    todo.append((i, node.args[0], aggregated, measures))
                elif attr == "with_columns" and first:
                    for name, expr in _items(node, self.assigned):
                        whens = [n for n in ast.walk(expr) if _method_call(n, "when") and n.args] if expr else []
                        self.whens += [(i, receiver, when.args[0], name) for when in whens]
                node = receiver
            if isinstance(node, ast.Name):
                j = _bound_at(self.body, i, node.id)
                if j is not None and (j, aggregated, measures) not in seen:
                    seen.add((j, aggregated, measures))
                    todo.appendleft((j, self.body[j].value, aggregated, measures))

    def cut(self, i: int, frame: ast.expr) -> str | None:
        """The script before statement ``i``, ending in a line that binds ``frame``: the line that binds a name, or a
        new line for an expression."""
        if isinstance(frame, ast.Name):
            j = _bound_at(self.body, i, frame.id)
            return None if j is None else "\n".join(ast.unparse(s) for s in self.body[: j + 1])
        return "\n".join([*(ast.unparse(s) for s in self.body[:i]), f"{self.fed_name} = {ast.unparse(frame)}"])

    def count(self, cut: str | None, user_id: int) -> int | None:
        if cut is None:
            return None
        if cut not in self.counted:
            self.counted[cut] = _count_rows(cut, user_id)
        return self.counted[cut]

    def fed(self, user_id: int) -> int | None:
        """The rows the last aggregate on the way reads; ``None`` when there is none or the count does not run."""
        if not self.aggregates:
            return None
        i, _agg, frame = self.aggregates[0]
        return self.count(self.cut(i, frame), user_id)

    def empty_step(self, user_id: int) -> str | None:
        """Where a result of nothing lost its rows, in words for its note: the first piece it is made from that holds
        no rows (the frame an aggregate reads, on either side of a join, named by the line that makes it; or for a
        condition that makes a column an aggregate reads, the rows where it holds); ``None`` when each holds rows."""
        pieces: dict[str, str] = {}
        for i, _agg, frame in self.aggregates:
            at = _bound_at(self.body, i, frame.id) if isinstance(frame, ast.Name) else None
            line = ast.unparse(self.body[at] if at is not None else frame)
            pieces.setdefault(self.cut(i, frame) or "", f"after `{one_line(line, NOTE_CHARS)}`")
        for i, receiver, condition, name in self.whens:
            if name in self.read:
                held = ast.Call(ast.Attribute(receiver, "filter", ast.Load()), [condition], [])
                said = f"where `{one_line(ast.unparse(condition), NOTE_CHARS)}` holds"
                pieces.setdefault(self.cut(i, held) or "", said)
        pieces.pop("", None)
        return next((said for cut, said in list(pieces.items())[:_PIECES] if self.count(cut, user_id) == 0), None)

    def counts_last(self) -> bool:
        """Whether every column the last aggregate on the way makes is a count (``count``, ``len``, ``n_unique``),
        whose 0 over no rows is the answer."""
        if not self.aggregates:
            return False
        _i, agg, _frame = self.aggregates[0]
        items = _items(agg, self.assigned)
        return bool(items) and all(expr is not None and _counts(expr) for _name, expr in items)

    def skipped_empty(self, rows: pl.DataFrame, user_id: int) -> str | None:
        """The column a total's ``count()`` reads when the result's count is below the rows that aggregate reads."""
        if rows.height != 1 or not self.aggregates:
            return None
        _i, agg, _frame = self.aggregates[0]
        grouping = agg.func.value
        if grouping.keywords or any(not (isinstance(a, ast.List | ast.Tuple) and not a.elts) for a in grouping.args):
            return None
        counts = []
        for name, expr in _items(agg, self.assigned):
            column = _counted_column(expr) if expr is not None else None
            if column is not None and name in rows.columns and isinstance(rows[name][0], int):
                counts.append((column, rows[name][0]))
        fed = self.fed(user_id) if counts else None
        return next((column for column, cell in counts if fed is not None and cell < fed), None)

    def fans_out(self, i: int, join: ast.Call, user_id: int) -> tuple[int, int] | None:
        """``(rows after, rows before)`` when the join returns more rows than its left side holds."""
        before = self.count(self.cut(i, join.func.value), user_id)
        after = self.count(self.cut(i, join), user_id)
        return (after, before) if before is not None and after is not None and after > before else None


def _counts(expr: ast.expr) -> bool:
    """Whether an aggregate expression is a count: ``ff.col("x").count()``, ``.n_unique()`` or ``ff.len()``, with or
    without an alias."""
    node = expr
    while _method_call(node, "alias"):
        node = node.func.value
    return _method_call(node, *_COUNTS)


def _counted_column(expr: ast.expr) -> str | None:
    """The column in ``ff.col("x").count()``, with or without an alias."""
    node = expr
    while _method_call(node, "alias"):
        node = node.func.value
    return _plain_column(node.func.value) if _method_call(node, "count") and not node.args else None


def _note(kind: str, text: str) -> dict[str, str]:
    """A line code writes beside an answer, of a kind :data:`contract.NOTE_KINDS` holds; never model text."""
    if kind not in contract.NOTE_KINDS:
        raise ValueError(f"unknown note kind {kind!r}")
    return {"kind": kind, "text": text}


def _code_notes(script: str, user_id: int, sources: list[_Source], about: _About | None) -> list[dict[str, str]]:
    """The lines code writes about what the answer's code chose (:func:`_written_notes`); none when writing them
    fails, which never fails the answer."""
    try:
        return _written_notes(script, user_id, sources, about)
    except Exception:  # noqa: BLE001
        logger.warning("assistant ask: the notes on the answer's code were not written", exc_info=True)
        return []


def _written_notes(script: str, user_id: int, sources: list[_Source], about: _About | None) -> list[dict[str, str]]:
    """The sheet read of a workbook with more than one, rows cut before an aggregate, each join between sources and
    whether it is an approved join (left out when ``about`` is ``None``, as which joins are approved is not known), and
    a left or inner join that returns more rows than its left side with a sum, mean or count after it, counted in the
    sandbox."""
    from flowfile_core.utils.excel_file_manager import get_sheet_names

    notes = []
    for s in sources:
        path = s.shown.get("path")
        sheets = get_sheet_names(path) if path and path.lower().endswith((".xlsx", ".xls")) else None
        if sheets and len(sheets) > 1:
            notes.append(_note("sheet", f"Read the first sheet of the workbook {_file_name(path)}, {sheets[0]!r}."))
    lineage = _Lineage.of(script)
    if lineage is None:
        return notes
    notes += [_note("rows", _covers(call, receiver)) for call, receiver in lineage.cuts]
    names = {s.var for s in sources}
    for i, join, measures in lineage.joins.values():
        given = join.args[2] if len(join.args) > 2 else next((k.value for k in join.keywords if k.arg == "how"), None)
        how = given.value if isinstance(given, ast.Constant) else "inner" if given is None else None
        if how == "cross":
            continue
        said = _joined(join, i, lineage.body, names, about.approved) if about is not None else None
        if said is not None:
            notes.append(_note("join", said))
        measure = next((m for m in _MEASURES if m in measures), None)
        more = lineage.fans_out(i, join, user_id) if measure and how in ("left", "inner") else None
        if more is not None:
            left, counts = _frame_name(join.func.value), f"{more[0]:,} for {more[1]:,}"
            said = f"This join returns more rows than {left} has ({counts}), and a {measure} follows it."
            notes.append(_note("fan_out", said))
    return notes


def _frame_name(frame: ast.expr) -> str:
    """The name a chain of frame calls starts from, as the code wrote it."""
    calls = _calls(frame)
    base = calls[0].func.value if calls else frame
    return base.id if isinstance(base, ast.Name) else "the frame"


def _covers(call: ast.Call, receiver: ast.expr) -> str:
    """The ``rows`` line for a row cut that feeds an aggregate: which rows of which frame the answer covers."""
    arg = call.args[0] if call.args else next((k.value for k in call.keywords if k.arg == "n"), None)
    name, attr = _frame_name(receiver), call.func.attr
    literal = isinstance(arg, ast.Constant) and isinstance(arg.value, int) and not isinstance(arg.value, bool)
    n = arg.value if literal else None
    amount = "some of the rows" if n is None else "1 row" if n == 1 else f"{n:,} rows"
    if attr == "sample":
        return f"Covers only {amount} of {name}, taken at random."
    if n is not None and attr in ("head", "limit", "tail"):
        place = "first" if attr != "tail" else "last"
        return f"Covers only the {place} {'row' if n == 1 else amount} of {name}."
    return f"Covers only {amount} of {name}."


def _joined(join: ast.Call, at: int, body: list[ast.stmt], sources: set[str], approved: list[Any]) -> str | None:
    """The ``join`` line for a join between sources: the two sources, the columns and whether the join is one of
    ``approved`` (sent as facts, either way round); ``None`` when a side or the columns cannot be read."""
    left, right = _root(join.func.value, body, at, sources), _root(join.args[0], body, at, sources)
    keywords = {k.arg: k.value for k in join.keywords if k.arg}
    on = keywords.get("on", join.args[1] if len(join.args) > 1 else None)
    if on is not None:
        left_on = right_on = _column_names(on)
    else:
        left_on = _column_names(keywords["left_on"]) if "left_on" in keywords else None
        right_on = _column_names(keywords["right_on"]) if "right_on" in keywords else None
    if left is None or right is None or not left_on or not right_on or len(left_on) != len(right_on):
        return None
    pairs = list(zip(left_on, right_on, strict=True))
    known = (left, right, frozenset(pairs)) in approved or (
        right, left, frozenset((b, a) for a, b in pairs)
    ) in approved  # fmt: skip
    on_words = " and ".join(f"{a} = {b}" for a, b in pairs)
    return f"Joined {left} to {right} on {on_words} ({'an approved join' if known else 'not an approved join'})."


def _root(frame: ast.expr, body: list[ast.stmt], before: int, sources: set[str]) -> str | None:
    """The source a frame is built on: the name its chain starts from, followed back until it is a source's."""
    for _ in range(len(body) + 1):
        calls = _calls(frame)
        base = calls[0].func.value if calls else frame
        if not isinstance(base, ast.Name):
            return None
        if base.id in sources:
            return base.id
        at = _bound_at(body, before, base.id)
        if at is None:
            return None
        frame, before = body[at].value, at
    return None


def _bound_at(body: list[ast.stmt], before: int, name: str) -> int | None:
    """The index of the last statement before ``before`` that assigns ``name``."""
    for j in range(before - 1, -1, -1):
        targets = body[j].targets if isinstance(body[j], ast.Assign) else []
        if any(isinstance(t, ast.Name) and t.id == name for t in targets):
            return j
    return None


def _file_name(path: str) -> str:
    return re.split(r"[\\/]", path)[-1]


def sources_of(request: AskRequest) -> list[_Source]:
    """One variable and one source line per file and per table, in that order, as the model reads them."""
    taken: set[str] = set()
    out = []
    for path in request.files:
        stem = _file_name(path).rsplit(".", 1)[0]
        reader = _READERS[next(s for s in FILE_SUFFIXES if path.lower().endswith(s))]
        var = _var_name(stem, taken)
        out.append(_Source(var=var, line=f"{var} = ff.{reader}({path!r})", shown={"path": path}))
    for table in request.tables:
        var = _var_name(table.name, taken)
        namespace, _, name = (table.qualified_name or "").rpartition(".")
        line = (
            f"{var} = ff.read_catalog_table({name!r}, namespace_full_name={namespace!r})"
            if namespace
            else f"{var} = ff.read_catalog_table({table.name!r})"
        )
        out.append(_Source(var=var, line=line, shown={"table_id": table.id, "name": table.qualified_name}, table=table))
    return out


def _var_name(raw: str, taken: set[str]) -> str:
    """A valid identifier made from a file stem or a table name, distinct from the ones taken."""
    base = re.sub(r"[^a-z0-9]+", "_", raw.lower()).strip("_") or "data"
    if not base.isidentifier() or keyword.iskeyword(base) or base in _RESERVED:
        base = f"data_{base}" if f"data_{base}".isidentifier() else "data"
    name, n = base, 2
    while name in taken:
        name, n = f"{base}_{n}", n + 1
    taken.add(name)
    return name


def withheld_columns(table_ids: list[int]) -> Any:
    """What ``read_withheld`` keeps from AI in the tables asked about."""
    from flowfile_core.catalog.semantic.confidentiality import Withheld, read_withheld
    from flowfile_core.database.connection import get_db_context

    if not table_ids:
        return Withheld()
    with get_db_context() as db:
        return read_withheld(db, table_ids)


def _list_columns(s: _Source, frame: pl.DataFrame, withheld: Any, share: bool) -> None:
    """The source's column list, kept columns taken out; the listing, its facts and its sample all read from it."""
    columns = (s.table.columns if s.table is not None else []) or [(n, str(t)) for n, t in frame.schema.items()]
    kept = set(withheld.names(s.table.id, [n for n, _ in columns])) if s.table is not None else set()
    s.columns = [(n, t) for n, t in columns if n not in kept]
    s.kept = [n for n, _ in columns if n in kept]
    if share:
        s.sample = frame.select([n for n, _ in s.columns if n in frame.columns]).head(SAMPLE_ROWS)


def one_line(text: Any, limit: int) -> str:
    """``text`` on one line, cut to ``limit`` characters."""
    line = " ".join(str(text).split())
    return line if len(line) <= limit else line[: limit - 1] + "…"


def masked(value: Any, limit: int) -> str:
    """A value as it may leave for a model: masked, on one line, cut to ``limit`` characters."""
    return one_line(safety.scrub_value_regex(str(value)), limit)


def _semantic_facts(user: Any, sources: list[_Source]) -> _About:
    """The accepted facts of the tables asked about: per source its table's and columns' descriptions, roles in
    words, other names and instructions (a column's own, else its semantic type's); the approved metrics of those
    tables; the joins between them; the schemas' and their catalogs' instructions. A fact whose text names a kept-back
    column is left out and counted as kept back, and so is a metric that reads one; a metric that reads a table not
    asked about is left out. A model that cannot be read leaves its facts out."""
    about = _About()
    tables = [s for s in sources if s.table is not None and s.table.namespace_id is not None]
    if not tables:
        return about
    from flowfile_core.catalog.access import AccessResolver
    from flowfile_core.catalog.semantic.service import SemanticModelService
    from flowfile_core.database.connection import get_db_context

    kept = [name for s in sources for name in s.kept]
    by_id = {s.table.id: s for s in tables}
    joins: dict[str, str] = {}
    read: set[str] = set()
    with get_db_context() as db:
        service = SemanticModelService(db, user, AccessResolver(db, user))
        for namespace_id in sorted({s.table.namespace_id for s in tables}):
            try:
                snap, scope = service.snapshot(namespace_id, accepted_only=True)
            except Exception:  # noqa: BLE001
                logger.warning("assistant ask: the semantic model of namespace %s was not read", namespace_id,
                               exc_info=True)  # fmt: skip
                continue
            for s in tables:
                if s.table.namespace_id == namespace_id:
                    table = snap.table(s.table.qualified_name or s.table.name)
                    s.facts = _table_facts(s, table, _type_facts(service, table), kept, about)
                    about.metrics += _metric_lines(s, table, tables, kept, about)
            for j in snap.joins:
                left, right = by_id.get(j.from_uid), by_id.get(j.to_uid)
                if left is None or right is None or j.key in joins:
                    continue
                if not set(j.from_columns) <= {n for n, _ in left.columns}:
                    continue
                if not set(j.to_columns) <= {n for n, _ in right.columns}:
                    continue
                pairs = list(zip(j.from_columns, j.to_columns, strict=False))
                joins[j.key] = " and ".join(f"{left.var}.{a} = {right.var}.{b}" for a, b in pairs)
                about.joined.append([left.table.name, right.table.name])
                about.approved.append((left.var, right.var, frozenset(pairs)))
            own = snap.value("ai_instructions") if scope.path not in read else None
            read.add(scope.path)
            for told in (own, _catalog_instructions(service, scope, read)):
                text = one_line(told, INSTRUCTION_CHARS) if isinstance(told, str) else ""
                if text and about.shown(text, kept):
                    about.instructions.append(text)
    about.joins = list(joins.values())
    return about


def _catalog_instructions(service: Any, scope: Any, read: set[str]) -> Any:
    """The accepted instructions of the scope's catalog, once per catalog and when the caller may read them."""
    if scope.catalog_path in read:
        return None
    read.add(scope.catalog_path)
    from glosslayer.ids import SubjectId

    subject = SubjectId.model(scope.catalog_path)
    try:
        return service.view.current(subject).get("ai_instructions") if service.may_read(subject) else None
    except Exception:  # noqa: BLE001
        logger.warning("assistant ask: the instructions of catalog %s were not read", scope.catalog_path, exc_info=True)
        return None


def _type_facts(service: Any, table: Any) -> dict[str, dict[str, Any]]:
    """The accepted facts of the semantic types the table's columns use, by the type's name."""
    fields = table.fields if table is not None else []
    names = {f.value("semantic_type") for f in fields if isinstance(f.value("semantic_type"), str)}
    if not names:
        return {}
    from glosslayer.ids import SubjectId

    try:
        found = service.view.current_many([SubjectId.for_type(name) for name in names])
    except Exception:  # noqa: BLE001
        logger.warning("assistant ask: the semantic types %s were not read", sorted(names), exc_info=True)
        return {}
    return {name: found.get(str(SubjectId.for_type(name))) or {} for name in names}


def _other_names(label: Any, synonyms: Any) -> list[str]:
    """A label and synonyms as the ``also called`` list: one line each, distinct, at most :data:`OTHER_NAMES`."""
    names = [label] if isinstance(label, str) else []
    names += [w for w in synonyms if isinstance(w, str)] if isinstance(synonyms, list) else []
    return list(dict.fromkeys(one_line(n, NAME_CHARS) for n in names if n.strip()))[:OTHER_NAMES]


def _table_facts(s: _Source, table: Any, types: dict[str, dict[str, Any]], kept: list[str], about: _About) -> list[str]:
    """The source's lines: one for its table, one per listed column, each with what its model says."""
    if table is None:
        return []
    facts = []
    said = _said(about, kept, table.description, None, None, table.value("synonyms"), table.value("ai_instructions"))
    if said:
        facts.append(without_kept(f"{s.var}: {'; '.join(said)}", kept))
    for name, _ in s.columns[:MAX_LISTED_COLUMNS]:
        column = table.column(name)
        if column is None:
            continue
        own = {attribute: column.value(attribute) for attribute in _INHERITED}
        kind = column.value("semantic_type")
        for attribute, value in (types.get(kind) or {}).items() if isinstance(kind, str) else ():
            if attribute in _INHERITED and own[attribute] in (None, "", []):
                own[attribute] = value
        said = _said(
            about, kept, own["description"], column.value("role"), own["label"], own["synonyms"], own["ai_instructions"]
        )
        if said:
            facts.append(without_kept(f"{s.var}.{one_line(name, NAME_CHARS)}: {'; '.join(said)}", kept))
    return facts


def _said(
    about: _About, kept: list[str], description: Any, role: Any, label: Any, synonyms: Any, instructions: Any
) -> list[str]:
    """A table's or a column's facts as the parts of its line, each counted in ``about``; a role in the semantic
    panel's words. A description, other name or instruction that names a column kept back is left out."""
    said = []
    if isinstance(description, str) and description.strip():
        text = one_line(description, DESCRIPTION_CHARS)
        if about.shown(text, kept):
            said.append(text)
            about.counts["descriptions"] += 1
    if isinstance(role, str) and role:
        said.append(f"role: {ROLE_WORDS.get(role, role)}")
        about.counts["roles"] += 1
    names = [name for name in _other_names(label, synonyms) if about.shown(name, kept)]
    if names:
        said.append(f"also called: {', '.join(names)}")
        about.counts["other_names"] += len(names)
    if isinstance(instructions, str) and instructions.strip():
        text = one_line(instructions, DESCRIPTION_CHARS)
        if about.shown(text, kept):
            said.append(f"instructions: {text}")
            about.counts["instructions"] += 1
    return said


def _metric_lines(s: _Source, table: Any, sources: list[_Source], kept: list[str], about: _About) -> list[str]:
    """One line per approved metric of the source's table: its description, expression, filter, time column and
    other names; a metric whose definition names a kept-back column or a table not asked about is left out, and so is
    a description or other name that names a kept-back column."""
    out = []
    for m in table.metrics if table is not None else []:
        if m.status != "accepted" or not isinstance(m.expression, str) or not m.expression.strip():
            continue
        texts = [t for t in (m.expression, m.filter, m.time_column) if isinstance(t, str) and t]
        if any(without_kept(t, kept) != t for t in texts):
            about.counts["kept_back"] += 1
            continue
        if _reads_other_table(texts, sources):
            continue
        described = one_line(m.description, DESCRIPTION_CHARS) if isinstance(m.description, str) else ""
        said = [described] if described and about.shown(described, kept) else []
        said.append(f"expression: {one_line(m.expression, DESCRIPTION_CHARS)}")
        if isinstance(m.filter, str) and m.filter.strip():
            said.append(f"filter: {one_line(m.filter, DESCRIPTION_CHARS)}")
        if isinstance(m.time_column, str) and m.time_column.strip():
            said.append(f"time column: {one_line(m.time_column, NAME_CHARS)}")
        names = [name for name in _other_names(None, m.synonyms) if about.shown(name, kept)]
        if names:
            said.append(f"also called: {', '.join(names)}")
            about.counts["other_names"] += len(names)
        out.append(without_kept(f"metric {one_line(m.name, NAME_CHARS)} on {s.var}: {'; '.join(said)}", kept))
        about.metric_names.append(m.name)
        about.metric_columns[m.name] = _metric_columns(texts, sources)
    return out


def _metric_columns(texts: list[str], sources: list[_Source]) -> set[str]:
    """The listed columns of the sources that a metric's expression, filter and time column name, read outside the
    quoted text, as whole words in any case."""
    plain = " ".join(re.sub(r"'(?:[^']|'')*'", "''", text) for text in texts)
    names = {name for s in sources for name, _ in s.columns}
    return {name for name in names if re.search(rf"(?<!\w){re.escape(name)}(?!\w)", plain, re.IGNORECASE)}


def _reads_other_table(texts: list[str], sources: list[_Source]) -> bool:
    """Whether a metric's texts name a ``table.column`` of a table that is not among the sources."""
    from glosslayer.query import column_references

    names = {
        n.lower() for s in sources if s.table is not None for n in (s.table.name, s.table.qualified_name, s.var) if n
    }
    for text in texts:
        for ref in column_references(text):
            table = ".".join(ref.parts[:-1]).lower()
            if not any(name == table or name.endswith(f".{table}") for name in names):
                return True
    return False


def _uses(part: str, sent: list[str]) -> list[str]:
    """The metrics the model's ``# Uses:`` lines name, of those sent, as they were sent."""
    known = {name.lower(): name for name in sent}
    out: list[str] = []
    for match in _USES.finditer(part):
        for word in match.group(1).split(","):
            name = known.get(word.strip().strip("`'\" .").lower())
            if name is not None and name not in out:
                out.append(name)
    return out


def _string_constants(part: str) -> list[str]:
    """Every text the model's lines write, column names among them."""
    return [n.value for n in ast.walk(ast.parse(part)) if isinstance(n, ast.Constant) and isinstance(n.value, str)]


def _data_block(sources: list[_Source]) -> str:
    lines = [IMPORT]
    for s in sources:
        shown = [f"{one_line(n, NAME_CHARS)} ({t})" for n, t in s.columns[:MAX_LISTED_COLUMNS]]
        more = len(s.columns) - MAX_LISTED_COLUMNS
        lines.append(f"{s.line}  # columns: {', '.join(shown)}{f', … ({more} more)' if more > 0 else ''}")
    return "\n".join(lines)


def _user_message(
    question: str,
    block: str,
    sources: list[_Source],
    about: _About,
    share: bool,
    before: str | None = None,
    examples: list[tuple[str, str]] | None = None,
) -> str:
    parts = [f"## Data\n```python\n{block}\n```"]
    lines = [
        *(f for s in sources for f in s.facts),
        *about.metrics,
        *(f"join: {j}" for j in about.joins),
        *about.instructions,
    ]
    if lines:
        parts.append("## About the data\n" + "\n".join(f"- {line}" for line in lines))
    if share:
        samples = [_sample_text(s) for s in sources if s.sample is not None and s.sample.height]
        if samples:
            parts.append("## Sample rows\n" + "\n".join(samples))
    if examples:
        shown = [f"Question: {q}\n```python\n{lines}\n```" for q, lines in examples]
        parts.append("## Worked examples\n" + "\n".join(shown))
    if before:
        parts.append(before)
    parts.append(f"Today: {date.today().isoformat()}")
    parts.append(f"## Question\n{question}")
    return "\n".join(parts)


def _earlier_text(e: Earlier, share: bool, kept: list[str]) -> str:
    """The ``## The answer before`` section: the earlier question, its assumptions and lines, never its result. With
    values off the literals of the model's lines are masked and its assumptions left out, as they may have come from
    sample rows; lines or assumptions that name a column kept back now are left out whole."""
    parts = [
        "## The answer before",
        "The question below follows this earlier one. Your lines replace the earlier lines: write them all again, "
        "changed for the new question, and keep every step the new question does not change.",
        f"Earlier question: {one_line(e.question, 2000)}",
    ]
    written = "\n".join([*e.assumptions, e.lines])
    if without_kept(written, kept) != written:
        parts.append("The earlier lines are left out.")
        return "\n".join(parts)
    if share and e.assumptions:
        parts.append("Earlier assumptions:\n" + "\n".join(f"- {one_line(a, NOTE_CHARS)}" for a in e.assumptions))
    lines = e.lines if share or not e.lines else without_literals(e.lines)
    if lines is None:
        parts.append("The earlier lines are left out.")
    else:
        parts.append(f"Earlier lines:\n```python\n{lines}\n```" if lines else "The earlier question got no lines.")
    return "\n".join(parts)


_STEPS: dict[str, str] = {
    "group_by": "grouping",
    "agg": "measure",
    "filter": "filter",
    "sort": "order",
    "head": "row limit",
    "limit": "row limit",
    "tail": "row limit",
    "top_k": "row limit",
    "bottom_k": "row limit",
    "sample": "row limit",
    "join": "join",
    "select": "columns",
    "with_columns": "computed columns",
    "unique": "duplicate removal",
}
"""The steps :func:`changes` names, by the frame method that makes them."""


def changes(before: str, after: str) -> str:
    """The line a follow-up's card shows, made by code: which steps of the earlier lines the new lines changed."""
    said = _changed_steps(before, after)
    if said is None:
        return "The same steps as the previous answer."
    return f"Changed from the previous answer: {', '.join(said) if said else 'the code'}."


def _retried(before: str, after: str) -> str:
    """The ``retry`` line of an answer whose first try matched no rows: what the second try changed."""
    said = _changed_steps(before, after)
    return f"The first try matched no rows. Changed since: {', '.join(said) if said else 'the code'}."


def _changed_steps(before: str, after: str) -> list[str] | None:
    """Which steps of the lines ``before`` the lines ``after`` changed, in :data:`_STEPS`' words; ``None`` when they
    hold the same statements."""
    if _statements(before) == _statements(after):
        return None
    old, new = _steps(before), _steps(after)
    said = []
    for kind in dict.fromkeys(_STEPS.values()):
        was, now = old.get(kind, []), new.get(kind, [])
        if sorted(map(_arguments, was)) == sorted(map(_arguments, now)):
            continue
        if kind == "grouping":
            said.append(_grouping_change(was, now))
        elif not was:
            said.append(f"{kind} added")
        elif not now:
            said.append(f"{kind} removed")
        else:
            said.append(f"{kind} changed")
    return said


def _statements(code: str) -> list[str] | str:
    """The code's statements without imports and comments, to tell the same steps from changed ones."""
    try:
        tree = ast.parse(code)
    except SyntaxError:
        return code.strip()
    return [ast.dump(s) for s in tree.body if not isinstance(s, ast.Import | ast.ImportFrom)]


def _steps(code: str) -> dict[str, list[ast.Call]]:
    try:
        tree = ast.parse(code)
    except SyntaxError:
        return {}
    found: dict[str, list[ast.Call]] = {}
    for node in ast.walk(tree):
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute) and node.func.attr in _STEPS:
            found.setdefault(_STEPS[node.func.attr], []).append(node)
    return found


def _arguments(call: ast.Call) -> str:
    return ", ".join([*(ast.unparse(a) for a in call.args), *(ast.unparse(k) for k in call.keywords)])


def _grouping_change(was: list[ast.Call], now: list[ast.Call]) -> str:
    """``grouped by month instead of region`` when both groupings name plain columns; ``group_by([])`` is one total."""
    if not now:
        return "no longer grouped"
    after = _grouped_by(now)
    before = _grouped_by(was) if was else None
    if after is None or (was and (before is None or before == after)):
        return "grouping added" if not was else "grouping changed"
    if not after:
        return f"one total instead of grouped by {activity.listed(before)}" if before else "one total"
    instead = "" if not was else f" instead of {activity.listed(before) if before else 'one total'}"
    return f"grouped by {activity.listed(after)}{instead}"


def _grouped_by(calls: list[ast.Call]) -> list[str] | None:
    """The columns the grouping calls name, when each is a plain name; ``None`` when one is an expression."""
    names: list[str] = []
    for call in calls:
        for arg in [*call.args, *(k.value for k in call.keywords if k.arg == "by")]:
            found = _column_names(arg)
            if found is None:
                return None
            names += found
    return names


def _column_names(node: ast.expr) -> list[str] | None:
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        return [node.value]
    if isinstance(node, ast.List | ast.Tuple):
        found = [_column_names(e) for e in node.elts]
        return None if any(f is None for f in found) else [name for f in found for name in f]
    if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute | ast.Name) and len(node.args) == 1:
        func = node.func.attr if isinstance(node.func, ast.Attribute) else node.func.id
        arg = node.args[0]
        if func in ("col", "alias") and isinstance(arg, ast.Constant) and isinstance(arg.value, str):
            return [arg.value]
    return None


def _sample_text(s: _Source) -> str:
    """The one place sample text is made: masked cells, each one line of at most :data:`SAMPLE_CHARS` characters."""

    def cell(value: Any) -> str:
        return "null" if value is None else masked(value, SAMPLE_CHARS)

    rows = [" | ".join(one_line(c, NAME_CHARS) for c in s.sample.columns)]
    rows += [" | ".join(cell(v) for v in row) for row in s.sample.iter_rows()]
    return f"### {s.var}\n" + "\n".join(rows)


def _stated(part: str) -> list[tuple[str, int, bool]]:
    """Each ``# Assumes:`` line of the code, cut to :data:`NOTE_CHARS`, with its line and whether it is shown: one
    holding a number that is not a literal of the code is not."""
    literals = _literal_numbers(part)
    out = []
    for match in _ASSUMES.finditer(part):
        text = match.group(1).strip()[:NOTE_CHARS]
        if text:
            shown = all(_number(token) in literals for token in _NUMBER.findall(text))
            out.append((text, part.count("\n", 0, match.start(1)) + 1, shown))
    return out


def _assumptions(part: str) -> list[str]:
    """The ``# Assumes:`` lines of the code that are shown (:func:`_stated`)."""
    return [text for text, _line, shown in _stated(part) if shown]


def _unshown(part: str) -> int | None:
    """The line of the first ``# Assumes:`` line that is not shown (:func:`_stated`), or ``None``."""
    return next((line for _text, line, shown in _stated(part) if not shown), None)


def _number(token: str) -> float:
    return float(token.replace(",", ""))


def _literal_numbers(code: str) -> set[float]:
    """The numbers the code uses: its number literals and the numbers in its texts, but for the names it gives
    columns with ``.alias(...)``, which are the model's words."""
    try:
        tree = ast.parse(code)
    except SyntaxError:
        return set()
    names = {id(a) for n in ast.walk(tree) if _method_call(n, "alias") for a in n.args}
    found: set[float] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Constant) and isinstance(node.value, int | float) and not isinstance(node.value, bool):
            found.add(float(node.value))
        elif isinstance(node, ast.Constant) and isinstance(node.value, str) and id(node) not in names:
            found |= _numbers_in(node.value)
    return found


def _numbers_in(text: str) -> set[float]:
    return {_number(token) for token in _NUMBER.findall(text)}


def json_cell(value: Any) -> Any:
    """A cell as JSON keeps it: temporal values as ISO text, NaN and infinity as null, binary as null."""
    if isinstance(value, float):
        return value if math.isfinite(value) else None
    if isinstance(value, date | time):
        return value.isoformat()
    if isinstance(value, timedelta | Decimal):
        return str(value)
    if isinstance(value, bytes | bytearray):
        return None
    if isinstance(value, list):
        return [json_cell(v) for v in value]
    if isinstance(value, dict):
        return {k: json_cell(v) for k, v in value.items()}
    return value


def _json_table(rows: pl.DataFrame, truncated: bool) -> dict[str, Any]:
    """The result as JSON: temporal values as ISO text, NaN and infinity as null, binary columns left out."""
    columns = [c for c in rows.columns if not isinstance(rows.schema[c], pl.Binary)]
    frame = rows.select(columns)
    return {
        "columns": columns,
        "types": [str(frame.schema[c]) for c in columns],
        "rows": [[json_cell(v) for v in row] for row in frame.iter_rows()],
        "truncated": truncated,
    }


def rerun(task_id: int, user_id: int, code: str) -> None:
    """Run an answer's kept code again in the sandbox and write the sentence from today's rows, with this run's step
    that left no rows for a count of 0; no model is called."""
    result = sandbox.run(code, user_id)
    reason, detail, rendered, empty = _judge(result, code, user_id)
    answered = rendered is not None and rendered.sentence is not None
    outcome = "answer" if answered else "refused" if reason == "sandbox_refused" else "abstain"
    rows = result.rows if rendered is not None else None
    state = {**_state(rendered if answered else None), **tasks.reason_fields(REASONS, reason)}
    tasks.keep_rerun(
        task_id,
        outcome=outcome,
        state=state,
        result=_result(rows, result.truncated, detail),
        empty=empty if answered else [],
    )


def rerun_metric(kept: tasks.TaskFlow, user: Any) -> None:
    """Run a metric answer's approved metric again and write the sentence from today's rows; no model is called."""
    from flowfile_core.schemas.semantic_schema import MetricQuery

    asked = kept.metric_query
    rows, rendered, metric, truncated, reason = None, None, None, False, "run_failed"
    try:
        query = MetricQuery.model_validate(asked["query"])
        result = semantic_ask_service.query(user, asked["namespace_id"], query)
    except ValueError as exc:
        result, detail = None, str(exc)
    else:
        detail = result.error
    if result is not None and result.error is None:
        rows = _metric_rows(result)
        truncated = _metric_cut(result, query, decide_intent(query))
        if query.filters and not truncated and _nothing_counted(rows):
            reason = "no_rows_match"
        else:
            rendered = render.render(rows, truncated=truncated, node=_sql_node(kept.payload), grain=query.grain)
            metric = {"name": result.metric.name, "version": result.metric.version}
    answered = rendered is not None and rendered.sentence is not None
    reason = None if answered else rendered.reason if rendered is not None else reason
    state = {
        **_state(rendered if answered else None),
        **tasks.reason_fields(REASONS, reason),
        "metric": metric if answered else None,
    }
    tasks.keep_rerun(
        kept.task_id, outcome="answer" if answered else "abstain", state=state, result=_result(rows, truncated, detail)
    )


def _state(rendered: render.Rendered | None) -> dict[str, Any]:
    """The sentence a task states, with its shape, facts and trust label; empty without an answer."""
    return {
        "sentence": rendered.sentence if rendered is not None else None,
        "shape": rendered.shape if rendered is not None else None,
        "facts": rendered.facts if rendered is not None else [],
        "label": "new" if rendered is not None else None,
    }


def _result(rows: pl.DataFrame | None, truncated: bool, detail: str | None) -> dict[str, Any] | None:
    """The result rows as JSON with the detail beside them, or ``None`` when there is neither."""
    if rows is None and not detail:
        return None
    result = _json_table(rows, truncated) if rows is not None else {}
    if detail:
        result["detail"] = detail
    return result


def _keep(task_id: int, o: Outcome) -> None:
    answered = o.outcome == "answer" and o.rendered is not None
    state = {
        **_state(o.rendered if answered else None),
        "assumptions": [{"text": a, "model_written": True} for a in o.assumptions],
        "uses": o.uses,
        "claims": o.claims,
        "notes": o.notes if answered else [],
        "model_said": {"text": o.model_said, "model_written": True} if o.model_said else None,
        **tasks.reason_fields(REASONS, o.reason),
        "tables": o.tables,
        "follows": o.follows,
        "changed": o.changed if answered else None,
        "metric": o.metric if answered else None,
        "metric_query": o.metric_query if answered else None,
        "checked_before": o.checked_before,
        "examples_used": o.examples_used,
    }
    tasks.finish(
        task_id,
        outcome=o.outcome or "abstain",
        state=state,
        result=_result(o.rows, o.truncated, o.detail),
        sent=o.sent,
        usage=o.usage,
        code=o.code,
        payload=o.payload,
        tables=o.tables,
    )
