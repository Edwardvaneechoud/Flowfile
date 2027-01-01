"""Ask a file or a catalog table: the model writes FlowFrame code, the sandbox runs it, code writes the sentence.

:func:`answer` does one ask, in order:

1. The sources are written by code, never by the model: one variable and one ``ff.read_*`` line per file or table.
   A table kept from AI as a whole abstains (``kept_from_ai``) before anything is read.
2. Each source is read once in the sandbox, for its column types and, when ``may_send_values`` allows it (the person's
   switch, left out meaning no, and ``send_data_allowed()``; the on-device model needs no yes from the person), up to
   :data:`SAMPLE_ROWS` sample rows (masked, each cell cut to :data:`SAMPLE_CHARS` characters; a column of numbers or
   dates as one line with its lowest and highest value in those rows, :func:`_sample_text`). A source the sandbox
   cannot read abstains (``source_unreadable``), one its clock stops abstains with ``timeout``, and one it cannot read
   because the compute backend cannot be reached (``SandboxResult.unreachable``) with ``worker_unreachable``. A
   virtual table is never read (``SandboxResult.virtual``): the ask abstains with ``virtual_table``, as it does when
   the finder found no table for a question that names one (:func:`_virtual_named`). A table a remote catalog keeps
   is read by its qualified name from that catalog (``ff.read_catalog_table(..., source=)``), each run of it asking
   that catalog for its storage keys as a flow's run does; with no values to send it is not read here, since its
   row lists its columns (:func:`_listed_by_its_row`) and a read of it costs the remote a vend.
3. A column ``read_withheld`` names is taken out where a source's column list is made, so its name, its facts, a join
   on it and its sample values are all left out. Accepted semantic facts come from the tables' schema models: the
   tables' and columns' descriptions, roles in words, other names and instructions (a column's own, else its semantic
   type's) and up to five of their own facts (``notes``), the tables' approved metrics, the joins between them and the
   schemas' and catalogs' instructions. A
   kept-back column's name is taken out of every fact text, and a metric that reads one, or a table not asked about,
   is left out. The record's ``Sent.facts`` records what went.
4. The model writes the new lines only; its part is pre-scanned with every call that starts a frame refused (the
   readers, ``ff.from_raw_data`` and the frame constructors ``ff.DataFrame`` and ``ff.LazyFrame``), so the only sources
   are the ones named and no answer frame is typed in, and run behind the source lines by :func:`sandbox.run`. A check
   before the run narrows what a script may be, so every check after it can follow the names (each step assigned to
   one name, ``.agg`` straight after ``.group_by``), and refuses lines that can state a wrong number without saying
   so: a last assignment that is not to ``answer``, a ``unique`` over some columns that keeps any row, a first or last
   row kept from a frame not sorted first, rows cut by ``head``, ``sample`` and the like and then grouped or pivoted
   with no ``# Assumes:`` line, a ``head`` the answer is read from with no aggregate after it on a frame not sorted
   first, a column of the ``answer`` frame made from no column, such as a bare ``ff.lit(...)`` given a name, followed
   through the variables that hold it, and a text column (listed as text, or made from one by an alias, a rename, a
   text method or a cast) compared with ``<``, ``<=``, ``>`` or ``>=`` against text, which compares letter by letter,
   unless the text is digits and separators and every value of the column has its length (one count in the sandbox);
   a variable assigned more than once counts as unknown and is refused too (``code_check``). An ``# Assumes:`` line
   holding a number the code does not use goes back once; still there after the repair round, it is not shown and an
   ``assumption`` note says one was left out. A question naming a period relative to today
   (``knowledge._TODAY_WORDS``) with no ``# Assumes:`` line goes back once too; still none, a ``period`` note says
   from the code which date filters it keeps rows by, with today's date, or that it has none.
   The ``# Uses:`` lines naming a metric that was sent are kept as ``uses`` when the code names every column the
   metric's expression, filter and time column name, applies its aggregate to its column and compares with its
   filter's values as the filter does, else as ``claims``, the model's words.
5. One repair round, with feedback made by code: a refusal's or a build error's message and its line within the
   model's part; for a run error only the Polars exception class and the columns its text names of those listed or
   named by the model's own lines, never the text, which can quote cells; a missing column of either kind gets a line
   on joining the frame that holds it; a fixed sentence for no code, no rows or a result the renderer refuses. A
   column name kept back is taken out of the feedback too. A second try that only picks columns and orders rows after
   a first that grouped or measured is no answer (:func:`_gave_up`): the ask ends with the first try's reason.
6. A result whose number cells, its group keys aside, are all 0 or empty is counted back piece by piece in script
   order (:class:`_Lineage`): each comparison of a column with a written value (``==``, ``.is_in``) on the frame it is
   evaluated on, each ``filter``'s output, each ``ff.when`` condition and each aggregate's input, on either side of a
   join. At the earliest piece that holds no rows, a comparison of that step with a value no row has ends the ask
   with ``no_rows_match``, no number and a sentence naming the value, without a repair round; when every aggregate
   reading that piece makes counts, 0 is the answer and an ``empty`` note names the step; anything else is
   ``no_rows_match``. A ``count()`` of the last aggregate over a column empty in some of the rows it reads skips empty
   values (``count_skips_empty``, one repair round), unless the question names that column: then it runs with a
   ``rows`` note saying what it counted. A run the sandbox's clock stopped ends with ``timeout``, and one the compute
   backend could not be reached for with ``worker_unreachable``, both also without a repair round. :func:`rerun`
   judges a run the same way (:func:`_judge`).
7. :func:`render.render` writes the sentence from the result rows, after the last model call, and code writes its own
   ``notes`` beside it (:func:`_code_notes`, kinds in ``contract.NOTE_KINDS``), also when the rows are kept without a
   sentence: the sheet read of a workbook with more than one, rows cut before an aggregate, how many rows a sorted
   ``head`` shows of how many and the rows that tie with its last one, what each filter leaves out (``filter``: "Only
   rows where status is paid.", "Leaves out 29 rows with no segment."), each join between sources and whether it is
   approved, each side of a join whose rows the join repeats before a sum, mean or count, compared with the rows that
   match when the join also leaves rows out, and, after any first try
   whose code gave no answer, why and what the second try changed. Its counts have a clock of their own and a budget
   in all, so the answer is kept when they run out. The message holds today's date, for periods relative to it.

The model writes no code for a question only the names and types in ``## Data`` answer (which files, tables or
columns there are, a column's type, the table that holds a column): its ``{"names": "..."}`` block ends the ask with
the outcome ``explanation``, no reason, no code, no flow and no rows, and no repair round. Its text is kept as the
model's (``model_said``) under the check the ``{"answer": "..."}`` block's text gets, the column counts aside (how
many columns each source lists, in all, and how many sources there are): a text holding any other number the
question and the column list do not hold is not shown, and the ask then abstains with ``names_not_shown`` instead,
since no words of the model's are left to stand as the answer. Such a task is never a worked example nor a checked
answer, since neither is read from a task without a flow.

The model may offer other readings of the question as requests the person can click: an answer's ``# Or:`` comment
lines (at most :data:`SCRIPT_OPTIONS`) and the ``{"answer": "..."}`` block's ``options`` list (at most
:data:`MAX_OPTIONS`), kept on the task as ``options`` (:func:`_options`). They are the model's text, under the number
check its block's text gets and holding no cell of the sample rows that went, since a click asks one as the person's
question wherever values may go or not, and change neither the outcome nor the reason; none goes to a model again
as the model's, since a follow-up's earlier lines and a worked example leave the ``# Or:`` lines out
(:func:`_without_options`).

Before step 2, a question over catalog tables alone, not a follow-up, first takes the semantic ask's pick when one
schema holds approved metrics on the tables asked about (:func:`_from_metric`): one call, no repair round, with no
value and no kept-back column sent. Whole (it ran, nothing was dropped, no error, a sentence written) it is the
answer, with the metric on the task, the semantic ask's own ``Read as:`` line as a ``metric_reading`` note, the rows,
the flow save-as-flow builds (readers into one SQL Query node) and no model-written code; :func:`rerun_metric` runs the
metric again. A metric name matched by closeness, or one row of nothing under a filter, is not whole, and a grouped
pick that fills its own ``LIMIT`` is part of its answer. Anything less falls through to step 2 as if nothing had been
tried but for the call, which ``sent.calls`` names ``metric``.

A question that names no file or table and asks for ``find_tables``, not a follow-up, first has the assistant pick
its tables from a menu of the catalog's (:mod:`find_tables`: names, types and accepted descriptions, nothing kept from
AI), in calls ``sent.calls`` names ``find``. The tables picked are the request's tables from then on, as if the person
had named them, and the task keeps them as ``picked``; none picked ends with ``no_table_found``. ``sent`` lists the
menu's tables beside the ones the ask read, each marked ``offered`` (``near`` when it came from where the assistant
looked first, which ``sent.looked_first`` names), and the ones it chose marked ``chosen``, also on a follow-up that asks
over them. An answer's ``sent`` names, per source, the columns of that source its code read (``used``:
:func:`_columns_used`, which follows each name to the source it comes from on the step's frame, or the columns an
approved metric's query names); a column the answer made is no source's. A follow-up's ``sent.turns`` counts 1
for the earlier answer it sends, plus the chat's turns that went with it; the worked examples count as
``facts.examples``.

The chat's settled turns before the question (``AskRequest.turns``, the whole chat, cut to :data:`TURNS_CHARS` with
each turn at most :data:`TURN_CHARS`, a list a reply offers kept whole; :data:`LOCAL_TURNS_CHARS` for the on-device
model) go to the ask's model as ``## The chat so far`` just before ``Today:`` and the
question, and to the table finder before its question, one line each (:func:`chat_so_far`), so the model reads what
"this" and "it" mean and what was just proposed. The assistant's replies before the newest turns go short from the
start, a reply that offers a list aside (``memory.remember(short_replies=True)``): the section is part of one message
that no later call reuses, and most of a long chat was those replies. Only the ask, and only when part of that chat is
left out, cut short or kept back by the data rule, is told under it not to guess what the question points at
(:func:`not_shown_note`). Which go is
:func:`turns_to_send`: all of them where
``may_send_values`` holds for the provider, else the person's own and the app's fixed card lines
(``data_rule.turns_that_may_go``, the router's rule), and for every model no assistant turn naming a column kept from
AI in a source (for the finder, in any candidate, and so for the ask that follows it too). The finder also searches the
catalog for the person's own turns among those, after the question, so a table they named earlier reaches its menu.
``sent.turns`` counts the most that reached one model; the turns' text is kept nowhere, neither in the task's request
nor in its state. An answer asked with them is never matched as the same question nor shown as a worked example
(:func:`knowledge.same_question`, :func:`knowledge.examples_for`), since its words may lean on turns no one kept.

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
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from datetime import date, time, timedelta
from decimal import Decimal
from time import monotonic
from typing import Any

import polars as pl

from flowfile_core.ai import record, safety, semantic_ask, semantic_ask_service, semantic_draft
from flowfile_core.ai.context.catalog import DESCRIPTION_CHARS, NAME_CHARS, Near, TableSource, one_line
from flowfile_core.ai.data_rule import (
    exception_kind,
    mask_code,
    may_send_values,
    names_any,
    turns_that_may_go,
    withheld_for,
    without_names,
)
from flowfile_core.ai.json_payload import parse_json_payload
from flowfile_core.ai.local_model import code_build, oneshot
from flowfile_core.ai.memory import ChatTurn, Memory, left_out_line, remember
from flowfile_core.ai.providers.base import Message
from flowfile_core.ai.providers.local import is_on_device
from flowfile_core.ai.semantic_answer import decide_intent
from flowfile_core.assistant import contract, flow_output, knowledge, model, render, sandbox, tasks
from flowfile_core.catalog.semantic import activity
from flowfile_core.catalog.semantic import notes as semantic_notes
from flowfile_core.notebook import allowlist
from shared.dtype_utils import dtype_text

logger = logging.getLogger(__name__)

SURFACE = "assistant_ask"
PROMPT = "assistant_ask"
MAX_SOURCES = 6
MAX_TOKENS = 1500
SAMPLE_ROWS = 20
SAMPLE_CHARS = 200
MAX_LISTED_COLUMNS = 80
NOTE_CHARS = 200
INSTRUCTION_CHARS = NOTE_CHARS * 5
OTHER_NAMES = 10
FACTS_SAID = 5
MODEL_TEXT_CHARS = 500
TURNS_CHARS = 16_000
LOCAL_TURNS_CHARS = 6000
KEPT_NAMED = 8
"""How many columns kept from AI an ask that found no table names."""
TURN_CHARS = 1000
NOT_SHOWN = (
    'When the `## Question` points at something you cannot see here, such as "the last option" or "as I said '
    'before", do not guess it: reply with the `{"answer": ...}` block and say what you cannot see.'
)
EARLIER_SEARCHED = 12
FILTER_LINES = 6
FILTER_VALUES = 5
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
        "A file or table could not be read.",
        "Check that the file opens in Flowfile, or ask about another.",
    ),
    "worker_unreachable": (
        "Flowfile's worker, which reads the data, could not be reached.",
        "Check that it is running, then ask again.",
    ),
    "kept_from_ai": (
        "A table is kept from AI by its confidentiality.",
        "Ask about another table, or ask a manager to review its confidentiality.",
    ),
    "virtual_table": (
        "This data cannot be read here because it is a virtual table.",
        "Ask about the tables it is made from, or open the table in the catalog to see its rows.",
    ),
    "model_unavailable": ("The model could not be reached.", "Check the provider in Settings → AI."),
    "timeout": ("The answer took too long.", "Ask a narrower question, or ask again."),
    "no_code": ("The model wrote no code.", "Ask again, naming the columns."),
    "model_cannot": (
        "The model says the data cannot answer this.",
        "Ask about columns the data has, or pick the table that has the answer.",
    ),
    "not_built": ("The model's code could not be built.", "Ask again, naming the columns."),
    "run_failed": ("The flow failed.", "See the error below, then rephrase."),
    "sandbox_refused": (
        "The model's code does more than read and transform the named data.",
        "Build that step in the Designer.",
    ),
    "empty_result": ("The flow found no rows.", "Check the values the question uses, or ask more broadly."),
    "result_not_renderable": ("The result could not be put into words.", "See the table below."),
    "code_check": (
        "The code was not run; it could give a wrong number without saying so.",
        "Rephrase, naming the columns.",
    ),
    "no_rows_match": (
        "No rows match, so there is no number.",
        "Check the period and values named; the flow shows which step leaves no rows.",
    ),
    "count_skips_empty": (
        "The code counts a column that is empty in some rows, so the number is not the row count.",
        "Ask again, naming a column that is never empty.",
    ),
    "no_table_found": ("No table fits the question.", "Pick the table to use, or name it in your question."),
    "names_not_shown": (
        "The model's reply held a number that is not in the names and types, so it is not shown.",
        "Ask again; for a count or a total, ask for it on its own.",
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
_OR = re.compile(r"^\s*#\s*Or:\s*(.*)$", re.IGNORECASE | re.MULTILINE)
OPTION_CHARS = 120
MAX_OPTIONS = 4
SCRIPT_OPTIONS = 2
_NUMBER = re.compile(r"\d(?:[\d,]*\d)?(?:\.\d+)?")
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
_OUTER_JOINS = frozenset({"left", "right", "full", "outer"})
_TEXT_MATCHES = {"starts_with": "starting with", "ends_with": "ending with", "contains": "containing"}
"""``.str`` methods that match written text, with how the sentence for no match says it."""
_LOSES_ORDER = ("join", "group_by", "agg", "unique", "pivot", "unpivot")
_PERIOD_WORDS = re.compile(
    r"\b(?:ytd|mtd|qtd|year[- ]to[- ]date|today|yesterday"
    r"|(?:this|last|next|past)(?: \d+)? (?:days?|weeks?|months?|quarters?|years?))\b"
)
"""A period the question names relative to the day it is asked, which the code must say it read."""
_PIECES = 12
_PIVOT_AGGREGATES = {"sum": "sum", "mean": "mean", "count": "count", "len": "count", "min": "", "max": "", "median": ""}
"""A pivot's aggregate functions that make it an aggregate, with the measure each is for the fan-out line."""
COUNT_SECONDS = 10.0
"""The clock of one count the checks and the notes make in the sandbox."""
NOTES_SECONDS = 20.0
"""How long the notes on an answer's code may count in all; a count after that is not made and its note not written."""
_ONE_NAME = (
    "Assign each step to one name of its own, as `name = previous.method(...)`: no `a, b = ...`, no `[a] = ...` and "
    "no `a = b = ...`."
)
_GROUP_THEN_AGG = (
    "Write `.agg(...)` straight after `.group_by(...)` in the same step, as `totals = frame.group_by([...]).agg(...)`; "
    "do not keep a grouping in a variable."
)
_UNSORTED_HEAD = (
    "`.head(n)` keeps the first rows in the frame's order, and your code does not sort that frame first (a join, a "
    "grouping or a `unique` in between loses the order), so the rows it keeps can be any rows. Sort so the rows you "
    "want come first, then take `.head(n)`; to list every value, leave out `.head`."
)
_PERIOD_UNSAID = (
    "The question names a period relative to today, and your lines hold no `# Assumes:` line that says which period "
    "the answer covers. Add one before `answer`, with the dates or the year your code keeps, or say that it keeps "
    "every row."
)
_TEXT_METHODS = frozenset(
    {
        "to_lowercase", "to_uppercase", "to_titlecase", "strip_chars", "strip_chars_start", "strip_chars_end", "slice",
        "head", "tail", "replace", "replace_all", "zfill", "pad_start", "pad_end", "reverse",
    }
)  # fmt: skip
"""``.str`` methods whose result is text again."""
_DIGITS = re.compile(r"(?=.*\d)[\d\-/.: ]+")
_EVALUATES = frozenset({"filter", "with_columns", "select", "agg"})
"""Frame calls whose expressions are evaluated on the frame they are called on."""
_RECOUNTED = frozenset({"rows", "shown", "ties", "fan_out", "sheet", "empty", "filter"})
"""The note kinds Run again counts and writes again."""
_ROW = "__flowfile_row"
_METRIC_AGGREGATE = re.compile(r"\s*(SUM|COUNT|AVG)\s*\(\s*([A-Za-z_]\w*|\*)\s*\)\s*", re.IGNORECASE)
_METRIC_CALLS = {"sum": "sum", "count": "count", "avg": "mean"}
_FILTER_EQUAL = re.compile(r"(<>|!=|=)\s*'((?:[^']|'')*)'")
_FILTER_IN = re.compile(r"\b(NOT\s+)?IN\s*\(([^)]*)\)", re.IGNORECASE)
_QUOTED = re.compile(r"'((?:[^']|'')*)'")
_NOT_WRITTEN = object()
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
_ASSUMPTION_LEFT_OUT = "An assumption is not shown: it held a number the code does not use."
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
class Earlier:
    """The answer a follow-up changes: its question, its assumptions and the model's lines, never its result.
    ``picked``: the tables the assistant chose for it, when the follow-up asks over them."""

    task_id: str
    question: str
    assumptions: list[str] = field(default_factory=list)
    lines: str = ""
    picked: list[dict[str, Any]] = field(default_factory=list)


def earlier(found: tasks.Followed, inherited: bool = False) -> Earlier:
    """The earlier answer as a follow-up sends it: its lines are its kept code without the import and the one source
    line per file or table that :func:`answer` put before them. ``inherited``: the follow-up asks over the earlier
    answer's own sources, so the tables the assistant chose for it stay marked as chosen."""
    lines = _without_options("\n".join(found.code.splitlines()[1 + len(found.tables) :])).strip() if found.code else ""
    picked = list(found.picked) if inherited else []
    return Earlier(found.task_uuid, found.question or "", list(found.assumptions), lines, picked)


@dataclass
class AskRequest:
    """One question over checked file paths and readable tables; ``follows`` when it changes an earlier answer.
    ``send_values`` left out means no values. ``find_tables``: with no file or table, the assistant picks the tables,
    those ``near`` first. ``turns``: the chat's turns before the question, oldest first, never kept on the task."""

    question: str
    files: list[str] = field(default_factory=list)
    tables: list[TableSource] = field(default_factory=list)
    send_values: bool | None = None
    follows: Earlier | None = None
    find_tables: bool = False
    near: Near | None = None
    turns: list[ChatTurn] = field(default_factory=list)
    output: flow_output.FlowOutput | None = None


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
    prompt_line: str | None = None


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
    metric_defs: dict[str, tuple[str, str | None]] = field(default_factory=dict)
    joined: list[list[str]] = field(default_factory=list)
    approved: list[tuple[str, str, frozenset[tuple[str, str]]]] = field(default_factory=list)
    counts: dict[str, int] = field(
        default_factory=lambda: {
            "descriptions": 0,
            "roles": 0,
            "instructions": 0,
            "other_names": 0,
            "notes": 0,
            "kept_back": 0,
        }
    )

    def shown(self, text: str, kept: list[str]) -> bool:
        """Whether a fact's ``text`` may go; one that names a column kept back is counted as kept back instead."""
        if not names_any(text, kept):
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
        if self.counts["notes"]:
            facts["notes"] = self.counts["notes"]
        if self.counts["kept_back"]:
            facts["kept_back"] = self.counts["kept_back"]
        return facts if any(facts.values()) else {}


@dataclass
class Outcome:
    """What an ask came to, filled in as it goes, so a run stopped by the clock still keeps what it sent. ``picked``:
    the tables the assistant chose, when it chose them; ``offered``: what its menu of tables sent. ``total_rows``: how
    many rows a result cut to the sandbox's limit has in all."""

    outcome: str | None = None
    reason: str | None = None
    rendered: render.Rendered | None = None
    assumptions: list[str] = field(default_factory=list)
    uses: list[str] = field(default_factory=list)
    claims: list[str] = field(default_factory=list)
    notes: list[dict[str, str]] = field(default_factory=list)
    model_said: str | None = None
    options: list[str] = field(default_factory=list)
    rows: pl.DataFrame | None = None
    truncated: bool = False
    total_rows: int | None = None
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
    picked: list[dict[str, Any]] | None = None
    offered: record.Sent | None = None
    metric_facts: dict[str, Any] = field(default_factory=dict)

    def abstain(self, reason: str, detail: str | None = None) -> Outcome:
        self.outcome, self.reason, self.detail = "abstain", reason, detail
        return self


def _unread_reason(result: sandbox.SandboxResult) -> str:
    """Why a source gave no rows: it is a virtual table, the compute backend could not be reached, or it could not
    be read."""
    if result.virtual:
        return "virtual_table"
    return "worker_unreachable" if result.unreachable else "source_unreadable"


@functools.cache
def system_prompt() -> str:
    """``prompts/assistant_ask.md`` plus the dialect block of Simple build's code mode as the ask offers it: no
    reader (the sources are written for the model), no ``ff.len`` (it does not build), no ``.sample(n)`` (random rows
    an answer may not total), and ``.unique`` with the ``keep`` the check asks for."""
    text = semantic_draft.system_prompt(PROMPT).rstrip()
    calls = code_build.render_dialect_block(refused=_NOT_OFFERED, signatures=_WRITTEN)
    return f"{text}\n\n## Available calls\n\n{calls}\n"


async def run_task(task_id: tasks.Opened, user: Any, provider: Any, request: AskRequest) -> None:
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
    with flow_output.using(request.output):
        return await _answer(provider, request, user, outcome or Outcome())


async def _answer(provider: Any, request: AskRequest, user: Any, o: Outcome) -> Outcome:
    o.follows = request.follows.task_id if request.follows is not None else None
    if request.follows is not None:
        o.sent.turns = 1
        o.picked = list(request.follows.picked) or None
    share = may_send_values(request.send_values, provider)
    # what the finder kept from the chat for any candidate, the ask keeps from it too
    menu_kept: list[str] = []
    if (
        request.find_tables
        and not request.output
        and not request.tables
        and not request.files
        and request.follows is None
    ):
        found = await _find_tables(o, provider, request.question, user, request.near, request.turns, share)
        if found is None:
            return o
        request.tables, menu_kept = found
    sources = sources_of(request)
    o.tables = [s.shown for s in sources]
    withheld = await asyncio.to_thread(withheld_columns, [t.id for t in request.tables], user.id)
    if any(withheld.whole_table(s.table.id) for s in sources if s.table is not None):
        return o.abstain("kept_from_ai")
    if request.follows is None and not request.output:
        o.checked_before = await asyncio.to_thread(_checked_before, user.id, request)
    virtual = await asyncio.to_thread(_virtual_selected, request.tables)
    if virtual is not None:
        return o.abstain("virtual_table", _virtual_detail(virtual))
    if request.tables and not request.files and request.follows is None:
        if await _from_metric(o, provider, request, sources, withheld, user):
            return o
    for s in sources:
        if not share and _listed_by_its_row(s):
            _list_columns(s, pl.DataFrame(), withheld, share)
            continue
        probe = await asyncio.to_thread(sandbox.run, f"{IMPORT}\n{s.line}\n", user.id, rows=SAMPLE_ROWS if share else 0)
        if probe.rows is None:
            unread = _unread_reason(probe)
            return o.abstain("timeout" if probe.stopped else unread, probe.refusal or probe.error)
        _list_columns(s, probe.rows, withheld, share)
        if request.output:
            request.output.schema = [{"name": name, "data_type": kind} for name, kind in s.columns]
    about = await asyncio.to_thread(_semantic_facts, user, sources)
    header = "\n".join([IMPORT, *(s.line for s in sources)])
    block = _data_block(sources)
    o.sent.sources = [
        {
            "name": s.shown["name"]
            if request.output
            else ((s.table.qualified_name or s.table.name) if s.table is not None else _file_name(s.shown["path"])),
            "kind": "node" if request.output else "table" if s.table is not None else "file",
            "columns": len(s.columns[:MAX_LISTED_COLUMNS]),
            "rows_sampled": s.sample.height if s.sample is not None else 0,
            "columns_kept_back": len(s.kept),
        }
        for s in sources
    ]
    o.sent.level = "values" if any(source["rows_sampled"] for source in o.sent.sources) else "structure"
    # a metric menu sent before this path took over still went
    o.sent.facts = _add_facts(about.record(), o.metric_facts)
    kept = [name for s in sources for name in s.kept]
    before = None
    if request.follows is not None:
        before = without_names(_earlier_text(request.follows, share, kept), kept)
    listed = [name for s in sources for name, _ in s.columns]
    text = frozenset(name for s in sources for name, kind in s.columns if str(kind).lower() in _TEXT_TYPES)
    dated = frozenset(name for s in sources for name, kind in s.columns if str(kind).lower().startswith("date"))
    examples = (
        [] if request.output else await asyncio.to_thread(_examples, user.id, request, sources, kept, share, text)
    )
    o.examples_used = len(examples)
    if examples:
        o.sent.facts["examples"] = len(examples)
    turns = turns_to_send(request.turns, share, [*kept, *menu_kept], provider)
    o.sent.turns = max(o.sent.turns, (1 if request.follows is not None else 0) + len(turns.turns))
    chat = "\n".join(part for part in (chat_so_far(turns), not_shown_note(turns)) if part)
    message = _user_message(request.question, block, sources, about, share, before, examples, chat)
    messages = [Message(role="system", content=system_prompt()), Message(role="user", content=message)]
    defs = about.metric_defs
    metrics = {name: (columns, *defs.get(name, ("", None))) for name, columns in about.metric_columns.items()}
    failure = "no_code"
    first: tuple[str, str, str | None] | None = None
    for attempt in range(code_build.REPAIR_ROUNDS + 1):
        o.sent.calls.append("ask" if attempt == 0 else "repair")
        try:
            content = await model.call(
                provider, messages, surface=SURFACE, max_tokens=MAX_TOKENS, user_id=user.id, usage=o.usage
            )
        except model.ModelUnavailable as exc:
            return o.abstain("model_unavailable", str(exc))
        o.rows, o.rendered, o.code, o.payload, o.detail, o.assumptions, o.uses = None, None, None, None, None, [], []
        o.claims, o.notes, o.total_rows = [], [], None
        code = code_build.extract_code(content)
        if code is None:
            named = _names_said(content)
            if named:
                widths = [len(s.columns) for s in sources]
                o.model_said = _shown_said(named, request.question, block, [*widths, sum(widths), len(sources)])
                if o.model_said is None:
                    return o.abstain("names_not_shown")
                o.outcome, o.reason = "explanation", None
                return o
            # only an answer object ends the ask; extract_answer returns plain prose as it is
            said = oneshot.extract_answer(content) if "{" in content else None
            if said:
                o.model_said = _shown_said(said, request.question, block)
                o.options = _options(
                    _block_options(content), request.question, block, MAX_OPTIONS, values=_sample_values(sources)
                )
                return o.abstain("model_cannot")
            failure, feedback = "no_code", _REPAIR["no_code"]
        else:
            part = code_build.strip_echoed(code, code_build.CanvasContext(block=block))
            repair_left = attempt < code_build.REPAIR_ROUNDS
            failure, feedback = await _try(
                o, part, header, user.id, listed, metrics, text, repair_left, request.question
            )  # fmt: skip
            if failure is None and first is not None and _gave_up(first[0], part):
                o.rows, o.rendered, o.code, o.payload, o.assumptions, o.uses = None, None, None, None, [], []
                o.claims, o.notes, o.truncated = [], [], False
                o.outcome, o.reason = ("refused" if first[1] == "sandbox_refused" else "abstain"), first[1]
                o.detail = first[2]
                return o
            if failure is None:
                o.outcome, o.reason = "answer", None
                o.options = _options(
                    _or_lines(part), request.question, block, SCRIPT_OPTIONS, o.assumptions, _sample_values(sources)
                )
                _with_used(o.sent, sources, _columns_used(part, {s.var: {n for n, _ in s.columns} for s in sources}))
                if request.follows is not None and request.follows.lines:
                    o.changed = changes(request.follows.lines, part)
                o.notes += await asyncio.to_thread(_code_notes, o.code, user.id, sources, about)
                await asyncio.to_thread(_count_total, o, user.id)
                if first is not None:
                    o.notes.append(_note("retry", _retried(first, part)))
                if _unshown(part) is not None:
                    o.notes.append(_note("assumption", _ASSUMPTION_LEFT_OUT))
                if _period_unsaid(request.question, part):
                    o.notes.append(_note("period", _period_line(part, dated)))
                return o
            if failure in ("no_rows_match", "timeout", "worker_unreachable"):
                # the code ran as asked; a repair could only change the question or run as long again
                return o.abstain(failure, o.detail)
            first = (part, failure, o.detail)
        if attempt < code_build.REPAIR_ROUNDS:
            messages = [
                *messages,
                Message(role="assistant", content=content),
                Message(role="user", content=f"{without_names(_without_paths(feedback, sources), kept)}\n{_REWRITE}"),
            ]
    o.outcome, o.reason = ("refused" if failure == "sandbox_refused" else "abstain"), failure
    if o.rows is not None and o.rows.height and o.code is not None:
        o.notes += await asyncio.to_thread(_code_notes, o.code, user.id, sources, about)
        await asyncio.to_thread(_count_total, o, user.id)
    return o


def _count_total(o: Outcome, user_id: int) -> None:
    """Count the rows of a result cut to the sandbox's limit, so a card can say how many it does not show."""
    if o.truncated and o.code is not None:
        o.total_rows = _count_rows(o.code, user_id)


async def _find_tables(
    o: Outcome,
    provider: Any,
    question: str,
    user: Any,
    near: Near | None = None,
    turns: Sequence[ChatTurn] = (),
    values: bool = False,
) -> tuple[list[TableSource], list[str]] | None:
    """The tables the assistant picks for a question that names none (:mod:`find_tables`), those ``near`` first on the
    menu, kept as ``picked``, with the names of the columns kept from AI in any candidate; ``None``, with ``o``
    abstained, when no table fits, the pick's own clock stops or the model cannot be reached. The chat's ``turns`` go
    with the question by :func:`turns_to_send`, ``values`` and those kept names; the person's own among those that may
    go are searched too, so the tables they named earlier reach the menu."""
    from flowfile_core.assistant import find_tables

    said = turns_to_send(turns, values, (), provider).turns
    earlier = [t.content for t in reversed(said) if t.role == "user"][:EARLIER_SEARCHED]
    menu = await asyncio.to_thread(find_tables.menu_for, user, question, provider, near, earlier)
    if not menu.offered:
        _none_found(o, await asyncio.to_thread(_virtual_named, user, question, *earlier))
        return None
    o.offered = find_tables.sent_of(menu)
    sent = turns_to_send(turns, values, menu.kept, provider)
    o.sent.turns = max(o.sent.turns, len(sent.turns))
    try:
        picked = await asyncio.wait_for(
            find_tables.pick(
                provider, question, menu.offered, user_id=user.id, usage=o.usage, calls=o.sent.calls, turns=sent
            ),
            find_tables.seconds(provider),
        )
    except TimeoutError:
        o.abstain("timeout")
        return None
    except model.ModelUnavailable as exc:
        o.abstain("model_unavailable", str(exc))
        return None
    if not picked.tables:
        o.model_said = picked.why
        _none_found(o, await asyncio.to_thread(_virtual_named, user, question, picked.why), menu.kept)
        return None
    o.picked = [{"table_id": t.id, "name": t.qualified_name or t.name} for t in picked.tables]
    return picked.tables, list(menu.kept)


def _none_found(o: Outcome, virtual: str | None, kept: Sequence[str] = ()) -> None:
    """End an ask the finder found no table for: as ``virtual_table`` when the question (or the model's reason for
    picking none) names one, which the menu never holds, else as ``no_table_found``, naming the columns ``kept`` from
    AI in the tables looked at, since the model does not know of them and one may be what was asked for."""
    if virtual is None:
        names = ", ".join(kept[:KEPT_NAMED]) + (f" and {len(kept) - KEPT_NAMED} more" if len(kept) > KEPT_NAMED else "")
        o.abstain("no_table_found", f"Kept from AI, so no question about them is answered: {names}." if kept else None)
        return
    # the reason is the app's own, so the model's why for picking nothing is not shown beside it
    o.model_said = None
    o.abstain("virtual_table", _virtual_detail(virtual))


def _virtual_detail(name: str) -> str:
    return (
        f"`{name}` is a virtual table. Reading it would run the flow or the query that produces it, and the "
        "assistant runs neither."
    )


def _virtual_selected(tables: Sequence[TableSource]) -> str | None:
    """The name of the first of ``tables`` that is a virtual table, refused before anything reads it (the approved
    metric path included); ``None`` when none is."""
    from flowfile_core.database.connection import get_db_context
    from flowfile_core.database.models import CatalogTable

    if not tables:
        return None
    with get_db_context() as db:
        rows = db.query(CatalogTable.id).filter(
            CatalogTable.id.in_([t.id for t in tables]), CatalogTable.table_type == "virtual"
        )
        virtual = {row.id for row in rows.all()}
    return next((t.qualified_name or t.name for t in tables if t.id in virtual), None)


def _virtual_named(user: Any, *texts: str | None) -> str | None:
    """The full name of a virtual table ``user`` may read that any of ``texts`` (checked in order) names, in full or
    by the table's own name as a whole name; ``None`` when none is named or the catalog cannot be read."""
    from flowfile_core.ai.context.page import names_whole
    from flowfile_core.catalog import CatalogService, SQLAlchemyCatalogRepository
    from flowfile_core.catalog.access import AccessResolver
    from flowfile_core.catalog.repository import tables_kept_here
    from flowfile_core.catalog.validators import format_full_name
    from flowfile_core.database.connection import get_db_context
    from flowfile_core.database.models import CatalogTable

    checked = [t for t in texts if t]
    if not checked:
        return None
    try:
        with get_db_context() as db:
            access = AccessResolver(db, user)
            query = db.query(CatalogTable.id, CatalogTable.name, CatalogTable.namespace_id).filter(
                CatalogTable.table_type == "virtual", tables_kept_here()
            )
            if access.restricted:
                query = query.filter(CatalogTable.id.in_(access.accessible_ids("catalog_table")))
            catalog = CatalogService(SQLAlchemyCatalogRepository(db))
            views = [
                (format_full_name(catalog.resolve_namespace_full_name(row.namespace_id), row.name), row.name)
                for row in query.order_by(CatalogTable.id).all()
            ]
            for text in checked:
                for full, short in views:
                    if names_whole(full, text) or names_whole(short, text):
                        return full
    except Exception:  # noqa: BLE001
        logger.warning("assistant ask: the virtual tables were not read", exc_info=True)
    return None


def _with_offered(sent: record.Sent, offered: record.Sent | None) -> record.Sent:
    """What was sent, with the tables the menu of tables offered that the ask did not read, a table it read marked as
    on the menu too, the menu's facts counted and where the assistant looked first."""
    if offered is None:
        return sent
    read = {source["name"]: source for source in sent.sources}
    for source in offered.sources:
        if source["name"] in read:
            read[source["name"]].update({k: v for k, v in source.items() if k in ("offered", "near")})
        else:
            sent.sources.append(source)
    _add_facts(sent.facts, offered.facts)
    sent.looked_first = offered.looked_first
    if sent.level == "nothing":
        sent.level = offered.level
    return sent


def _with_chosen(sent: record.Sent, picked: list[dict[str, Any]] | None) -> record.Sent:
    """What was sent, each table the assistant chose marked ``chosen``."""
    names = {table["name"] for table in picked or []}
    for source in sent.sources:
        if source["name"] in names:
            source["chosen"] = True
    return sent


def _add_facts(into: dict[str, Any], more: dict[str, Any]) -> dict[str, Any]:
    """``into`` with ``more``'s facts added: counts summed, named lists joined without repeats."""
    for key, value in more.items():
        if isinstance(value, list):
            into[key] = [*into.get(key, []), *(v for v in value if v not in into.get(key, []))]
        elif value:
            into[key] = into.get(key, 0) + value
    return into


def _columns_used(part: str, columns: dict[str, set[str]]) -> dict[str, list[str]]:
    """The column names the model's lines read, per source variable of ``columns`` (each with its listed columns):
    each ``ff.col(...)``, each column a step names as text (:func:`_items` of a select, a grouping or an aggregate,
    :func:`_sort_columns`, the arguments :data:`_COLUMN_ARGUMENTS` names, a join's keys). A name counts for the source
    whose column it is on the frame its step runs on (:func:`_owners`: each variable followed to its value, a join's
    left side keeping the plain name); a join's key, as text or an ``ff.col`` in an expression, counts for the side
    its argument reads, ``on`` for both. The name an ``.alias(...)`` or a keyword gives a new column is not read, and
    a source no step runs on reads none."""
    body = ast.parse(part).body
    assigned = _single_assignments(body)
    used: dict[str, list[str]] = {var: [] for var in columns}

    def add(names: list[str] | None, owners: dict[str, tuple[str, str]]) -> None:
        for n in names or []:
            if n in owners:
                var, name = owners[n]
                used[var].append(name)

    def key_sides(join: ast.Call, owners: dict[str, tuple[str, str]], at: int) -> dict[str, tuple[dict, ...]]:
        other = _join_arguments(join).get("other")
        right = _owners(other, body, at, columns, assigned) if other is not None else {}
        return {"on": (owners, right), "left_on": (owners,), "right_on": (right,)}

    for index, statement in enumerate(body):
        value = _followed(statement.value, assigned) if isinstance(statement, ast.Assign) else statement
        parents = {id(child): node for node in ast.walk(value) for child in ast.iter_child_nodes(node)}
        for node in ast.walk(value):
            if (name := _plain_column(node)) is not None:
                step = _step_owners(node, parents, body, index, columns, assigned)
                if step is not None and step[0].func.attr == "join":
                    # a join key counts for the side of the argument that holds it
                    given = _join_arguments(step[0])
                    for k, sides in key_sides(step[0], step[1], index).items():
                        if k in given and any(n is node for n in ast.walk(given[k])):
                            for side in sides:
                                add([name], side)
                elif step is not None:
                    add([name], step[1])
                continue
            if not isinstance(node, ast.Call) or not isinstance(node.func, ast.Attribute):
                continue
            owners = _owners(_receiver(node), body, index, columns, assigned)
            attr = node.func.attr
            if not owners:
                continue
            if attr in ("select", "group_by", "agg", "with_columns"):
                add([n for n, expr in _items(node, assigned) if expr is None and n], owners)
            elif attr == "sort":
                add(_sort_columns(node), owners)
            elif attr in _COLUMN_ARGUMENTS:
                given = _by_name(node, _COLUMN_ARGUMENTS[attr])
                for k in _COLUMN_ARGUMENTS[attr]:
                    if k in given:
                        add(_column_names(given[k]), owners)
            elif attr == "join":
                given = _join_arguments(node)
                for k, sides in key_sides(node, owners, index).items():
                    keys = given.get(k)
                    for key in keys.elts if isinstance(keys, ast.List | ast.Tuple) else [keys] if keys else []:
                        for side in sides:
                            add(_column_names(key), side)
    return {var: list(dict.fromkeys(names)) for var, names in used.items()}


def _receiver(call: ast.Call) -> ast.expr:
    """The frame a method call runs on; a grouping's ``agg`` runs on the frame it groups."""
    frame = call.func.value
    return frame.func.value if call.func.attr == "agg" and _method_call(frame, "group_by") else frame


def _step_owners(
    node: ast.AST,
    parents: dict[int, ast.AST],
    body: list[ast.stmt],
    before: int,
    columns: dict[str, set[str]],
    assigned: dict[str, ast.expr],
) -> tuple[ast.Call, dict[str, tuple[str, str]]] | None:
    """The nearest method call whose arguments hold ``node`` and whose frame holds a source's columns, with
    :func:`_owners` of that frame; ``None`` when no step on a source's frame holds it."""
    child, up = node, parents.get(id(node))
    while up is not None:
        if isinstance(up, ast.Call) and isinstance(up.func, ast.Attribute) and child is not up.func:
            owners = _owners(_receiver(up), body, before, columns, assigned)
            if owners:
                return up, owners
        child, up = up, parents.get(id(up))
    return None


def _owners(
    frame: ast.expr, body: list[ast.stmt], before: int, columns: dict[str, set[str]], assigned: dict[str, ast.expr]
) -> dict[str, tuple[str, str]]:
    """Each column name a frame holds from a source, with that source's variable and its own name for the column,
    followed back like :func:`_held`: a join keeps its left side's names, a right-side name the left side also has
    takes the join's ``suffix`` (``_right`` unless given), and a semi or anti join keeps none of the right side's; a
    ``select``, ``drop`` or ``rename`` before it changes the names held as Polars does (:func:`_reshaped`)."""
    left = [4 * len(body) + 8]

    def walk(node: ast.expr, at: int) -> dict[str, tuple[str, str]]:
        left[0] -= 1
        calls = _calls(node)
        base = calls[0].func.value if calls else node
        owners: dict[str, tuple[str, str]] = {}
        if left[0] < 0 or not isinstance(base, ast.Name):
            return owners
        if base.id in columns:
            owners = {name: (base.id, name) for name in columns[base.id]}
        elif (j := _bound_at(body, at, base.id)) is not None:
            owners = walk(body[j].value, j)
        for call in calls:
            if call.func.attr in ("select", "drop", "rename"):
                owners = _reshaped(call, owners, assigned)
                continue
            other = _join_other(call) if call.func.attr == "join" else None
            if other is None or _join_how(call, assigned) in ("semi", "anti"):
                continue
            suffix = _join_arguments(call).get("suffix")
            end = suffix.value if isinstance(suffix, ast.Constant) and isinstance(suffix.value, str) else "_right"
            taken = set(owners)
            for name, owner in walk(other, at).items():
                owners.setdefault(name + end if name in taken else name, owner)
        return owners

    return walk(frame, before)


def _reshaped(
    call: ast.Call, owners: dict[str, tuple[str, str]], assigned: dict[str, ast.expr]
) -> dict[str, tuple[str, str]]:
    """The owners after a ``select``, ``drop`` or ``rename``: a select keeps the columns it names as they are and a
    column it only renames, a drop takes out the columns it names, a rename with a literal mapping renames them; a
    column a select makes is no source's. What it cannot tell (a name behind a variable, every column, a pattern)
    leaves the owners as they were."""
    attr = call.func.attr
    if attr == "drop":
        named = [_column_names(_followed(a, assigned)) for a in call.args]
        if any(n is None for n in named):
            return owners
        gone = {name for names in named for name in names}
        return {name: owner for name, owner in owners.items() if name not in gone}
    if attr == "rename":
        mapping = _followed(call.args[0], assigned) if len(call.args) == 1 else None
        if not isinstance(mapping, ast.Dict) or not all(
            isinstance(n, ast.Constant) and isinstance(n.value, str) for n in [*mapping.keys, *mapping.values]
        ):
            return owners
        renames = {k.value: v.value for k, v in zip(mapping.keys, mapping.values, strict=True)}
        return {renames.get(name, name): owner for name, owner in owners.items()}
    kept: dict[str, tuple[str, str]] = {}
    for name, expr in _items(call, assigned):
        wide = expr is not None and any(
            isinstance(n, ast.Attribute) and isinstance(n.value, ast.Name) and n.value.id == "ff"
            and n.attr in ("all", "exclude", "selectors")
            for n in ast.walk(expr)
        )  # fmt: skip
        if name is None or wide or name == "*" or name.startswith("^"):
            return owners
        source = name if expr is None else _renamed_column(expr)
        if source in owners:
            kept[name] = owners[source]
    return kept


def _renamed_column(expr: ast.expr) -> str | None:
    """The column ``expr`` only renames: ``ff.col("x")`` or ``ff.col("x").alias("y")``."""
    if isinstance(expr, ast.Call) and isinstance(expr.func, ast.Attribute) and expr.func.attr == "alias":
        expr = expr.func.value
    return _plain_column(expr)


def _with_used(sent: record.Sent, sources: list[_Source], used: dict[str, list[str]]) -> None:
    """Each source in ``sent`` with the columns ``used`` names for its variable that it lists, as ``used``, in its own
    order; a name it does not list, such as a column the answer made, is left out."""
    for entry, s in zip(sent.sources, sources, strict=False):
        wanted = set(used.get(s.var, ()))
        names = [name for name, _ in s.columns if name in wanted]
        if names:
            entry["used"] = names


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


def _examples(
    user_id: int,
    request: AskRequest,
    sources: list[_Source],
    kept: list[str],
    share: bool,
    text: frozenset[str] = frozenset(),
) -> list[tuple[str, str]]:
    """The person's own answers judged right over these sources (:func:`knowledge.examples_for`) as worked examples:
    each question with the lines the model wrote, never one that names a kept-back column; with values off their
    literals are masked. Only an answer whose source lines are this ask's, in the same order (so each variable names
    the same file or table), and whose lines pass today's checks before the run is used; one that cannot be read is
    left out."""
    try:
        found = knowledge.examples_for(user_id, [t.id for t in request.tables], request.files)
    except Exception:  # noqa: BLE001
        logger.warning("assistant ask: the person's checked answers were not read", exc_info=True)
        return []
    wanted = [s.line for s in sources]
    out = []
    for right in found:
        if not _flowframe_code(right.code):
            continue
        written = right.code.splitlines()
        if written[1 : 1 + len(sources)] != wanted:
            continue
        lines = _without_options("\n".join(written[1 + len(sources) :])).strip()
        named = f"{right.question}\n{lines}"
        if not lines or names_any(named, kept) or not _passes_checks(lines, text):
            continue
        shown = lines if share else without_literals(lines)
        if shown:
            out.append((one_line(right.question, 2000), shown))
    return out


def _passes_checks(lines: str, text: frozenset[str]) -> bool:
    """Whether a kept answer's lines pass the pre-scan and the check before the run as they are today."""
    try:
        code_build.prescan(lines, REFUSED_FF_NAMES)
        return _checked(lines, text) is None
    except (code_build.CodeBuildRefusal, SyntaxError):
        return False


async def _from_metric(
    o: Outcome, provider: Any, request: AskRequest, sources: list[_Source], withheld: Any, user: Any
) -> bool:
    """Answer from the semantic ask's pick of an approved metric of the tables asked about, when the question names
    that metric (:func:`_names_metric`) and the pick comes back whole: it ran, nothing was dropped, no error, and the
    renderer stated it. No pick is asked for when the question names no metric on the menu. One call without a repair
    round, in the task's usage and named ``metric`` in ``sent.calls``; anything less, or any error, leaves the rest of
    ``o`` as it was."""
    from flowfile_core.ai.chart_routes import table_source

    tables = [s.table for s in sources if s.table is not None]
    kept_by = {t.id: withheld.names(t.id, [n for n, _ in t.columns]) for t in tables}
    kept = [name for names in kept_by.values() for name in names]
    found = await asyncio.to_thread(_metric_menu, user, request, sources, kept)
    if found is None:
        return False
    namespace_id, menu, items, kept_back = found
    named = {item.metric.name for item in items if _names_metric(request.question, item)}
    if not named:
        return False
    told = menu.instructions
    instructions = told if told and not names_any(told, kept) else None
    kept_back += 1 if told and instructions is None else 0
    o.sent.calls.append("metric")
    o.metric_facts = {
        "metrics": [item.name for item in items],
        "descriptions": sum(1 for item in items if item.meaning),
        "other_names": sum(len(item.synonyms) for item in items),
        "instructions": 1 if instructions else 0,
        **({"kept_back": kept_back} if kept_back else {}),
    }
    try:
        picked = await semantic_ask_service.pick(
            provider, user, namespace_id, items, request.question, instructions=instructions, usage=o.usage,
            repair=False,
        )  # fmt: skip
        if not picked.whole or _matched_by_closeness(picked.answer) or picked.answer.query.metric not in named:
            return False
        result, query = picked.result, picked.answer.query
        payload, sql = await asyncio.to_thread(
            semantic_ask_service.on_service,
            user,
            lambda service: service.metric_flow_data(namespace_id, query, result.metric.name),
            namespace_id,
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
    o.sent.facts = dict(o.metric_facts)
    shown = [_Source("", "", {}, t, [(n, d) for n, d in t.columns if n not in kept_by[t.id]]) for t in tables]
    item = next((i for i in items if i.metric.name == result.metric.name), None)
    if item is not None:
        _metric_used(o.sent, shown, item.metric, query)
    return True


def _metric_used(sent: record.Sent, shown: list[_Source], metric: Any, query: Any) -> None:
    """Each source in ``sent`` with the listed columns the picked metric read as ``used``: those its expression and
    filter name, its time column under a grain, and the query's dimensions and filter fields, a ``table.column`` only
    on that table. Never read off the compiled SQL, whose keywords and quoted table name are no columns."""
    texts = [metric.expression, metric.filter, metric.time_column if query.grain else None]
    named = _metric_columns([t for t in texts if isinstance(t, str) and t], shown)
    fields = [*query.dimensions, *(f.field for f in query.filters)]
    for entry, s in zip(sent.sources, shown, strict=False):
        names = {n.lower() for n in (s.table.name, s.table.qualified_name) if n} if s.table is not None else set()
        mine = set(named)
        for written in fields:
            table, _, column = written.rpartition(".")
            if not table or any(n == table.lower() or n.endswith(f".{table.lower()}") for n in names):
                mine.add(column)
        used = [name for name, _ in s.columns if name in mine]
        if used:
            entry["used"] = used


def _metric_menu(
    user: Any, request: AskRequest, sources: list[_Source], kept: list[str]
) -> tuple[int, Any, list[Any], int] | None:
    """The schema of the tables asked about whose approved metrics the dock may send (:func:`_metric_items`), its menu,
    those metrics and how many facts were kept back; ``None`` when no schema has one, or more than one does."""
    found = []
    for namespace_id in sorted({t.namespace_id for t in request.tables if t.namespace_id is not None}):
        work = functools.partial(
            semantic_ask_service.Menu, namespace_id=namespace_id, question=request.question, physical_only=True
        )
        try:
            menu = semantic_ask_service.on_service(user, work, namespace_id)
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
        return not names_any(text, kept)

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


def _names_metric(question: str, item: Any) -> bool:
    """Whether the question names a menu item's metric: its name or one of its approved other names appears in it as
    words, in any case, an underscore read as a space and a plural s left out."""
    asked = _words(question)
    for name in [item.metric.name, *item.synonyms]:
        wanted = _words(name) if isinstance(name, str) else []
        if wanted and any(asked[k : k + len(wanted)] == wanted for k in range(len(asked) - len(wanted) + 1)):
            return True
    return False


def _words(text: str) -> list[str]:
    """``text``'s words in lower case, each without a last ``s``."""
    return [w[:-1] if len(w) > 1 and w.endswith("s") else w for w in re.findall(r"[^\W_]+", text.casefold())]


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
    metrics: dict[str, tuple[set[str], str, str | None]],
    text: frozenset[str] = frozenset(),
    repair_left: bool = False,
    question: str | None = None,
) -> tuple[str | None, str]:
    """Pre-scan the model's part, run it behind the source lines and render; the reason and feedback when it fails.
    A metric its ``# Uses:`` lines name is kept in ``uses`` when the code does what the metric's definition says
    (``metrics``: its columns, expression and filter; :func:`_does_metric`), else in ``claims``. ``text`` are the
    listed text columns the check before the run knows; with a repair round left an ``# Assumes:`` line the number rule
    drops goes back before the run, and so does code with no ``# Assumes:`` line for a ``question`` that names a period
    relative to today. The step that left no rows for a count of 0 is the first of ``o.notes``."""
    try:
        code_build.prescan(part, REFUSED_FF_NAMES)
    except code_build.CodeBuildRefusal as refused:
        o.detail = refused.message
        return "sandbox_refused", _failed_at(refused.message, refused.line)
    if not any(isinstance(statement, ast.Assign) for statement in ast.parse(part).body):
        return "no_code", "Your lines assign no frame."
    lengths = functools.partial(_lengths_match, header, part, user_id)
    checked = await asyncio.to_thread(_checked, part, text, lengths)
    if checked is None and repair_left and (line := _unshown(part)) is not None:
        checked = _ASSUMPTION_UNSHOWN, line
    if checked is None and repair_left and _period_unsaid(question, part):
        checked = _PERIOD_UNSAID, _answer_line(part)
    if checked is not None:
        o.detail = checked[0]
        return "code_check", f"Your code was not run; line {checked[1]} of your lines: {checked[0]}"
    script = f"{header}\n{part}"
    offset = header.count("\n") + 1
    result = await asyncio.to_thread(sandbox.run, script, user_id)
    o.code, o.payload, o.assumptions = script, result.flowfile_data, _assumptions(part)
    claimed = _uses(part, list(metrics))
    o.uses = [m for m in claimed if _does_metric(part, *metrics[m])]
    o.claims = [m for m in claimed if m not in o.uses]
    line = result.line - offset if result.line and result.line > offset else None
    own = [*listed, *_own_names(part)]
    reason, detail, rendered, o.notes = await asyncio.to_thread(_judge, result, script, user_id, question)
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
    result: sandbox.SandboxResult, script: str, user_id: int, question: str | None = None
) -> tuple[str | None, str | None, render.Rendered | None, list[dict[str, str]]]:
    """What a sandbox run of ``script`` came to: its reason (``None`` when it answered), the detail kept with it, the
    rendered sentence once rows were read, and the notes the judging wrote. A result whose number cells are all 0 or
    empty is counted back in the sandbox piece by piece (:meth:`_Lineage.nothing_found`): no number, with the value no
    row has named when that is why, unless every aggregate reading the earliest empty piece makes counts, whose 0 is
    the answer, with that step named in an ``empty`` note. A ``count()`` of the last aggregate over a column that is
    empty in some of the rows it reads skips empty values; when the ``question`` names that column it is what was
    asked, and when a left, right or full join leaves it empty where nothing matched it counts the matches
    (:meth:`_Lineage.left_empty`), so either runs with a ``rows`` note saying what it counted."""
    if result.stopped:
        return "timeout", result.refusal, None, []
    if result.unreachable:
        return "worker_unreachable", result.error, None, []
    if result.refusal:
        return "sandbox_refused", result.refusal, None, []
    if result.error:
        return ("not_built" if result.flowfile_data is None else "run_failed"), result.error, None, []
    lineage = None if result.truncated else _Lineage.of(script)
    notes = []
    if lineage is not None:
        found = lineage.nothing_found(user_id) if _nothing_counted(result.rows, lineage.keys()) else None
        if found is not None and found[0] == "no_rows_match":
            return "no_rows_match", found[1], None, []
        if found is not None:
            notes.append(_note("empty", found[1]))
        skipped = lineage.empty_counted(user_id)
        if skipped is not None:
            column, empty, rows = skipped
            asked = (question and _names_column(question, column)) or lineage.left_empty(column, user_id)
            if asked and rows is not None and empty < rows:
                said = f"Counts only rows with a value in `{column}`; {empty:,} of {rows:,} are empty."
                notes.append(_note("rows", said))
            else:
                said = f"The count reads `{column}`, which is empty in some of the rows it counts."
                return "count_skips_empty", said, None, []
    rendered = render.render(result.rows, truncated=result.truncated, node=result.node_id)
    return rendered.reason, None, rendered, notes


def without_literals(code: str) -> str | None:
    """``code`` with every string and number literal masked, the column names inside ``col(...)`` kept and the
    comments left out (``data_rule.mask_code``): what a model may read of lines written while it saw sample rows, when
    values may not go now. ``None`` when it does not parse, so such lines are left out whole."""
    try:
        ast.parse(code)
    except SyntaxError:
        return None
    return mask_code(code, "python")


def _failed_at(message: str, line: int | None) -> str:
    where = f" at line {line} of your lines" if line else ""
    return f"Your code failed{where}: {message}"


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


def _checked(part: str, text: frozenset[str] = frozenset(), lengths: Any = None) -> tuple[str, int] | None:
    """What the check before the run refuses, with its line in the model's lines. The script's shape first, so every
    check after it can follow the names: an assignment to anything but one name, a last assignment that is not to
    ``answer`` (the frame the sandbox reads), a ``group_by`` with no ``.agg`` straight after it. Then a ``unique`` over
    some columns that may keep any row, a first or last row kept from a frame not sorted first, rows cut by ``head``
    and then grouped or pivoted with no ``# Assumes:`` line, a ``head`` the answer is read from with no aggregate after
    it on a frame not sorted first, a column of the ``answer`` frame made from no column (:func:`_typed_in`), and a
    text column compared with ``<``, ``<=``, ``>`` or ``>=`` against text (:func:`_text_ordered`), unless the text is
    digits and separators and ``lengths`` (``(statement, frame, column, n) -> bool``, a count in the sandbox) says every
    value of the column has its length."""
    tree = ast.parse(part)
    for statement in tree.body:
        if isinstance(statement, ast.Assign) and not (
            len(statement.targets) == 1 and isinstance(statement.targets[0], ast.Name)
        ):
            return _ONE_NAME, statement.lineno
    last = next((s for s in reversed(tree.body) if isinstance(s, ast.Assign)), None)
    if last is not None and [ast.unparse(t) for t in last.targets] != ["answer"]:
        return _ANSWER_LAST, last.lineno
    aggregated = {id(n.func.value) for n in ast.walk(tree) if _method_call(n, "agg")}
    for node in ast.walk(tree):
        if _method_call(node, "group_by") and id(node) not in aggregated:
            return _GROUP_THEN_AGG, node.lineno
    assigned = _single_assignments(tree.body)
    for node in ast.walk(tree):
        if _method_call(node, "unique") and _over_some_columns(node) and not _whole_rows(node, assigned):
            keep = next((k.value for k in node.keywords if k.arg == "keep"), None)
            if not (isinstance(keep, ast.Constant) and keep.value in ("first", "last")):
                return _UNIQUE_ANY, node.lineno
    for index, statement in enumerate(tree.body):
        for node in ast.walk(statement):
            kept = _kept_by_order(node, assigned)
            if kept is not None and not _sorted(kept[1], tree.body, index):
                return _UNSORTED.format(call=kept[0]), node.lineno
    cut: set[str] = set()
    for statement in tree.body:
        for node in ast.walk(statement):
            grouped = _method_call(node, "group_by") or _pivots(node)
            if grouped and _reads_cut_rows(node.func.value, cut) and not _assumptions(part):
                return (_CUT_NUMBER_UNSAID if _ASSUMES.search(part) else _CUT_UNSAID), node.lineno
        if isinstance(statement, ast.Assign) and _reads_cut_rows(statement.value, cut):
            cut |= {t.id for t in statement.targets if isinstance(t, ast.Name)}
    lineage = _Lineage.of(part)
    for index, head, receiver in lineage.tops if lineage is not None else []:
        if not _sorted(receiver, lineage.body, index) and not _straight_on_source(receiver, lineage.body, index):
            return _UNSORTED_HEAD, head.lineno
    typed = _typed_in(tree.body)
    if typed is not None:
        return _TYPED_IN.format(name=typed[0]), typed[1]
    return _text_order_refused(tree, text, lengths)


def _text_order_refused(tree: ast.Module, text: frozenset[str], lengths: Any) -> tuple[str, int] | None:
    """The first comparison by order of text with text the check refuses: text columns are the listed ones and those
    made from them by an alias, a rename, a text method or a cast to text; a value is followed through the variable
    that holds it. Text of digits and separators compared within a frame call passes when ``lengths`` says every
    value of the column has the same length as it."""
    assigned = _single_assignments(tree.body)
    names = _text_columns(tree.body, text, assigned)
    parents = {id(child): node for node in ast.walk(tree) for child in ast.iter_child_nodes(node)}
    statement_of = {id(node): index for index, statement in enumerate(tree.body) for node in ast.walk(statement)}
    for node in ast.walk(tree):
        ordered = _text_ordered(node, names, assigned)
        if ordered is None:
            continue
        name, op, side, value = ordered
        frame = _enclosing_frame(node, parents)
        if lengths is not None and frame is not None and _DIGITS.fullmatch(value):
            if lengths(statement_of[id(node)], frame, side, len(value)):
                continue
        return _TEXT_ORDER.format(name=name, op=op), node.lineno
    return None


def _text_columns(body: list[ast.stmt], text: frozenset[str], assigned: dict[str, ast.expr]) -> frozenset[str]:
    """The listed ``text`` columns and the names the script gives a text column: an alias, a rename, a text method's
    result or a cast to text, in any frame."""
    names = set(text)
    for _ in range(len(body) + 1):
        before = len(names)
        for node in (n for statement in body for n in ast.walk(statement)):
            if _method_call(node, "with_columns", "select"):
                names |= {name for name, expr in _items(node, assigned) if name and expr is not None
                          and _text_side(expr, names) is not None}  # fmt: skip
            elif _method_call(node, "rename") and node.args and isinstance(node.args[0], ast.Dict):
                for old, new in zip(node.args[0].keys, node.args[0].values, strict=False):
                    if isinstance(old, ast.Constant) and old.value in names and isinstance(new, ast.Constant):
                        names.add(str(new.value))
        if len(names) == before:
            break
    return frozenset(names)


def _text_side(expr: ast.expr, names: set[str] | frozenset[str]) -> str | None:
    """The text column an expression reads as text, through aliases, ``.str`` methods that give text and casts to
    text; ``None`` when it is not text."""
    node = expr
    while isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute):
        attr, inner = node.func.attr, node.func.value
        if attr == "alias":
            node = inner
        elif attr == "cast" and node.args and ast.unparse(node.args[0]).rsplit(".", 1)[-1] in ("String", "Utf8"):
            return _plain_column(inner) or ast.unparse(inner)
        elif attr in _TEXT_METHODS and isinstance(inner, ast.Attribute) and inner.attr == "str":
            node = inner.value
        else:
            break
    name = _plain_column(node)
    return name if name in names else None


def _text_ordered(
    node: ast.AST, text: frozenset[str], assigned: dict[str, ast.expr] | None = None
) -> tuple[str, str, ast.expr, str] | None:
    """A comparison by order (``<``, ``<=``, ``>``, ``>=``) between a ``text`` column read as text
    (:func:`_text_side`) and text written into the code, either way round, the text followed through the variable
    that holds it: the column, the operator, the column's side as written and the text."""
    if not isinstance(node, ast.Compare):
        return None
    sides = [node.left, *node.comparators]
    for op, left, right in zip(node.ops, sides, sides[1:], strict=False):
        if type(op) not in _ORDERS:
            continue
        for column, other in ((left, right), (right, left)):
            name = _text_side(_followed(column, assigned or {}), text)
            value = _written_value(_followed(other, assigned or {}))
            if name is not None and isinstance(value, str):
                return name, _ORDERS[type(op)], column, value
    return None


def _written_value(node: ast.expr) -> Any:
    """The value written into the code as ``"x"``, ``1`` or ``ff.lit("x")``; :data:`_NOT_WRITTEN` for anything else."""
    if _method_call(node, "lit") and len(node.args) == 1:
        node = node.args[0]
    if isinstance(node, ast.Constant) and isinstance(node.value, str | int | float):
        return _NOT_WRITTEN if isinstance(node.value, bool) else node.value
    return _NOT_WRITTEN


def _enclosing_frame(node: ast.AST, parents: dict[int, ast.AST]) -> ast.expr | None:
    """The frame an expression is evaluated on: the receiver of the frame call (``filter``, ``with_columns``,
    ``select``, a grouping's ``agg``) whose arguments hold it; ``None`` when it is held by none."""
    child, up = node, parents.get(id(node))
    while up is not None:
        if isinstance(up, ast.Call) and isinstance(up.func, ast.Attribute) and child is not up.func:
            frame = up.func.value
            if up.func.attr == "agg" and _method_call(frame, "group_by"):
                frame = frame.func.value
            if up.func.attr in _EVALUATES and _frame_name(frame) != "ff":
                return frame
        child, up = up, parents.get(id(up))
    return None


def _lengths_match(header: str, part: str, user_id: int, index: int, frame: ast.expr, side: ast.expr, n: int) -> bool:
    """Whether every value of ``side`` in ``frame`` (as statement ``index`` of the model's lines reads it) is ``n``
    characters long, counted in the sandbox; ``False`` when the count does not run."""
    body = ast.parse(part).body
    taken = {node.id for node in ast.walk(ast.parse(f"{header}\n{part}")) if isinstance(node, ast.Name)}
    fed = next(name for k in range(len(taken) + 1) if (name := f"{_FED}_{k}" if k else _FED) not in taken)
    other = f"{fed} = ({ast.unparse(frame)}).filter(({ast.unparse(side)}).str.len_chars() != {n})"
    script = "\n".join([header, *(ast.unparse(s) for s in body[:index]), other])
    return _count_rows(script, user_id) == 0


def _pivots(node: Any) -> bool:
    """A ``pivot`` with an aggregate function that makes it an aggregate (a sum, a mean, a count and the like)."""
    return _method_call(node, "pivot") and _aggregate_function(node) in _PIVOT_AGGREGATES


def _aggregate_function(node: ast.Call) -> str | None:
    """A pivot's ``aggregate_function``, ``"first"`` when it names none (the frame's default)."""
    given = next((k.value for k in node.keywords if k.arg == "aggregate_function"), None)
    if given is None:
        return "first"
    return given.value if isinstance(given, ast.Constant) and isinstance(given.value, str) else None


def _aggregates(node: Any) -> bool:
    """A step that aggregates: a grouping's ``.agg(...)`` or a pivot with an aggregate function."""
    return (_method_call(node, "agg") and _method_call(node.func.value, "group_by")) or _pivots(node)


def _aggregate_input(node: ast.Call) -> ast.expr:
    """The frame an aggregate (:func:`_aggregates`) reads."""
    return node.func.value.func.value if node.func.attr == "agg" else node.func.value


def _whole_rows(call: ast.Call, assigned: dict[str, ast.expr]) -> bool:
    """Whether a ``unique``'s subset names every column of the frame it is called on, read from a ``select`` straight
    before it (followed through the variable that holds it), so the rows of a group are the same row."""
    subset = next((k.value for k in call.keywords if k.arg == "subset"), call.args[0] if call.args else None)
    named = _column_names(_followed(subset, assigned)) if subset is not None else None
    receiver = _followed(call.func.value, assigned) if isinstance(call.func.value, ast.Name) else call.func.value
    if not named or not _method_call(receiver, "select"):
        return False
    selected = [name for name, _expr in _items(receiver, assigned)]
    return bool(selected) and None not in selected and set(selected) <= set(named)


def _kept_by_order(node: ast.AST, assigned: dict[str, ast.expr] | None = None) -> tuple[str, ast.expr] | None:
    """A call that keeps a row by its place in the frame, with the frame it reads: ``unique(..., keep="first")`` or
    ``"last"`` (not one over every column, :func:`_whole_rows`), or ``.first()`` / ``.last()`` inside a grouping's
    ``.agg(...)``."""
    if _method_call(node, "unique") and _over_some_columns(node) and not _whole_rows(node, assigned or {}):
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
    return _sort_call(frame, body, before) is not None


def _sort_call(frame: ast.expr, body: list[ast.stmt], before: int) -> ast.Call | None:
    """The ``sort`` that orders ``frame`` (:func:`_sorted`), or ``None``."""
    for _ in range(len(body) + 1):
        calls = _calls(frame)
        for call in reversed(calls):
            if call.func.attr == "sort":
                return call
            if call.func.attr in _LOSES_ORDER:
                return None
        base = calls[0].func.value if calls else frame
        at = _bound_at(body, before, base.id) if isinstance(base, ast.Name) else None
        if at is None:
            return None
        frame, before = body[at].value, at
    return None


def _straight_on_source(frame: ast.expr, body: list[ast.stmt], before: int) -> bool:
    """Whether ``frame`` is a source read as it is, with no sort, join, grouping, ``unique`` or filter between it and
    the frame it is, so its first rows are the first rows of the file."""
    for _ in range(len(body) + 1):
        calls = _calls(frame)
        if any(c.func.attr in ("sort", "filter", *_LOSES_ORDER) for c in calls):
            return False
        base = calls[0].func.value if calls else frame
        if not isinstance(base, ast.Name):
            return False
        at = _bound_at(body, before, base.id)
        if at is None:
            return True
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


def _nothing_counted(rows: pl.DataFrame, keys: frozenset[str] = frozenset()) -> bool:
    """A result whose cells are all empty, or whose number cells, its group keys aside, are all 0 or empty, whatever
    its number of rows: what an aggregate gives over no rows."""
    if rows.height == 0 or not rows.columns:
        return False
    if all(rows[c].null_count() == rows.height for c in rows.columns):
        return True
    numbers = [c for c in rows.columns if rows.schema[c].is_numeric() and c not in keys]
    return bool(numbers) and all(value is None or value == 0 for c in numbers for value in rows[c].to_list())


def _count_rows(cut: str, user_id: int, wall: float = COUNT_SECONDS, names: list[str] | None = None) -> int | None:
    """How many rows the frame a cut script's last line binds holds, counted in the sandbox on a clock of ``wall``
    seconds; ``None`` when the count does not run or its clock runs out. ``names`` gets the frame's columns."""
    if wall <= 0:
        return None

    def plan(frame: pl.LazyFrame, schema: pl.Schema) -> pl.LazyFrame:
        if names is not None:
            names.extend(schema.names())
        return frame.select(pl.len().alias("rows"))

    result = sandbox.run(cut, user_id, rows=1, plan=plan, wall=wall)
    if result.rows is None or result.rows.shape != (1, 1):
        return None
    return int(result.rows.item())


@dataclass
class _Piece:
    """A place a result of nothing may have lost its rows: the cut script that binds its rows, where it stands in the
    script, how a note names it, the comparisons of a column with a written value it makes (each a cut script and the
    sentence for none) and the aggregates that read it."""

    cut: str
    at: tuple[int, int]
    said: str
    comparisons: list[tuple[str, str]] = field(default_factory=list)
    readers: list[ast.Call] = field(default_factory=list)


@dataclass
class _Lineage:
    """What the frame a script binds last is made from, walked back from that assignment through the names its lines
    build on and both sides of each join: each aggregate (a grouping's ``.agg(...)`` or a pivot with an aggregate
    function) with the frame it reads, the last one on the way first; each piece a result of nothing may have lost its
    rows at (:class:`_Piece`: an aggregate's input, a ``filter``'s output, the rows where an ``ff.when`` condition holds
    and the rows where a comparison of a column with a written value holds), with the aggregates that read it; each row
    cut that feeds an aggregate, and whether it sits on the side of a left or right join that only looks rows up; each
    ``head`` with no aggregate after it; each ``filter``; each join with the measures an aggregate after it takes, each
    with the columns it reads (``None`` when they cannot be told), a ``unique`` after the join taking them off; and
    each left, right or full join with the nearest aggregate after it. Counts in the sandbox are kept per cut script,
    with the columns of the frame counted, so a piece is counted once, each on its own short clock
    (:data:`COUNT_SECONDS`) and, once ``deadline`` is set, none after it."""

    body: list[ast.stmt]
    fed_name: str
    assigned: dict[str, ast.expr]
    aggregates: list[tuple[int, ast.Call, ast.expr]] = field(default_factory=list)
    pieces: dict[str, _Piece] = field(default_factory=dict)
    cuts: list[tuple[int, ast.Call, ast.expr, bool]] = field(default_factory=list)
    tops: list[tuple[int, ast.Call, ast.expr]] = field(default_factory=list)
    filters: list[tuple[int, ast.Call, ast.expr]] = field(default_factory=list)
    joins: dict[int, tuple[int, ast.Call, frozenset[tuple[str, frozenset[str] | None]]]] = field(default_factory=dict)
    outer: list[tuple[int, ast.Call, ast.Call]] = field(default_factory=list)
    counted: dict[str, int | None] = field(default_factory=dict)
    names: dict[str, frozenset[str] | None] = field(default_factory=dict)
    deadline: float | None = None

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
        start = (last, self.body[last].value, None, frozenset(), False)
        todo: deque[tuple[int, ast.expr, ast.Call | None, frozenset[str], bool]] = deque([start])
        seen: set[tuple[int, int | None, frozenset[str], bool]] = set()
        while todo:
            i, node, reader, measures, looked_up = todo.popleft()
            while isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute):
                attr, receiver = node.func.attr, node.func.value
                if _aggregates(node):
                    frame = _aggregate_input(node)
                    if not any(agg is node for _i, agg, _frame in self.aggregates):
                        self.aggregates.append((i, node, frame))
                    self._read(i, frame, node)
                    self._conditions(i, node, frame, node)
                    measures = measures | self._measures(node)
                    reader, node = node, frame
                    continue
                if attr in _LIMITS and reader is not None:
                    if not any(cut is node for _i, cut, _receiver, _looked_up in self.cuts):
                        self.cuts.append((i, node, receiver, looked_up))
                elif attr == "head" and reader is None:
                    if not any(top is node for _i, top, _receiver in self.tops):
                        self.tops.append((i, node, receiver))
                elif attr == "join" and (other := _join_other(node)) is not None:
                    how = _join_how(node, self.assigned)
                    kept = self.joins.get(id(node), (i, node, frozenset()))[2]
                    self.joins[id(node)] = (i, node, kept | (measures if reader is not None else frozenset()))
                    if (
                        how in _OUTER_JOINS
                        and reader is not None
                        and not any(j is node and r is reader for _i, j, r in self.outer)
                    ):
                        self.outer.append((i, node, reader))
                    todo.append((i, other, reader, measures, looked_up or how == "left"))
                    looked_up = looked_up or how == "right"
                elif attr == "unique":
                    measures = frozenset()
                elif attr in _EVALUATES:
                    self._conditions(i, node, receiver, reader)
                    if attr == "filter":
                        self._filtered(i, node, receiver, reader)
                        if not any(kept is node for _i, kept, _receiver in self.filters):
                            self.filters.append((i, node, receiver))
                node = receiver
            if isinstance(node, ast.Name):
                j = _bound_at(self.body, i, node.id)
                key = (j, id(reader) if reader is not None else None, measures, looked_up)
                if j is not None and key not in seen:
                    seen.add(key)
                    todo.appendleft((j, self.body[j].value, reader, measures, looked_up))

    def _measures(self, node: ast.Call) -> frozenset[tuple[str, frozenset[str] | None]]:
        """The measures an aggregate takes that a join before it can change: its sums, means and counts, each with the
        columns it reads (``None`` when they cannot be told)."""
        if node.func.attr == "pivot":
            measure = _PIVOT_AGGREGATES.get(_aggregate_function(node) or "")
            values = next((k.value for k in node.keywords if k.arg == "values"), None)
            named = _column_names(_followed(values, self.assigned)) if values is not None else None
            return frozenset({(measure, frozenset(named) if named else None)}) if measure else frozenset()
        args = [_followed(a, self.assigned) for a in [*node.args, *(k.value for k in node.keywords)]]
        out = set()
        for n in (n for a in args for n in ast.walk(a) if _method_call(n, *_MEASURES)):
            read = frozenset(c for m in ast.walk(n.func.value) if (c := _plain_column(m)) is not None)
            out.add((n.func.attr, read or None))
        return frozenset(out)

    def read_columns(self, measures: frozenset[tuple[str, frozenset[str] | None]]) -> frozenset[str] | None:
        """The columns ``measures`` read, with every column the script makes them from, followed through each
        ``with_columns``, ``select``, ``agg`` and ``rename``; ``None`` when a measure's columns cannot be told."""
        if any(read is None for _kind, read in measures):
            return None
        made: dict[str, set[str]] = {}
        for node in (n for statement in self.body for n in ast.walk(statement)):
            if _method_call(node, "with_columns", "select", "agg"):
                for name, expr in _items(node, self.assigned):
                    if name and expr is not None:
                        made.setdefault(name, set()).update(
                            c for m in ast.walk(expr) if (c := _plain_column(m)) is not None
                        )
            elif _method_call(node, "rename") and node.args and isinstance(node.args[0], ast.Dict):
                for old, new in zip(node.args[0].keys, node.args[0].values, strict=False):
                    if isinstance(old, ast.Constant) and isinstance(new, ast.Constant):
                        made.setdefault(str(new.value), set()).add(str(old.value))
        found = {c for _kind, read in measures for c in read or ()}
        todo = list(found)
        while todo:
            for c in made.get(todo.pop(), ()):
                if c not in found:
                    found.add(c)
                    todo.append(c)
        return frozenset(found)

    def _add(
        self, cut: str | None, at: tuple[int, int], said: str, comparisons: list[tuple[str, str]], reader: Any
    ) -> None:
        if cut is None:
            return
        piece = self.pieces.setdefault(cut, _Piece(cut, at, said))
        if at < piece.at:
            piece.at, piece.said = at, said
        piece.comparisons += [c for c in comparisons if c not in piece.comparisons]
        if reader is not None and not any(r is reader for r in piece.readers):
            piece.readers.append(reader)

    def _read(self, i: int, frame: ast.expr, reader: ast.Call) -> None:
        """The piece an aggregate reads: its input frame, named by the line that makes it."""
        if isinstance(frame, ast.Name):
            j = _bound_at(self.body, i, frame.id)
            if j is None:
                return
            at, line = (self.body[j].end_lineno or 0, 10**9), ast.unparse(self.body[j])
        else:
            at, line = _place(reader), ast.unparse(frame)
        self._add(self.cut(i, frame), at, f"after `{one_line(line, NOTE_CHARS)}`", [], reader)

    def _filtered(self, i: int, call: ast.Call, frame: ast.expr, reader: Any) -> None:
        """The piece a ``filter`` leaves, with the comparisons of a column with a written value it makes; a keyword,
        ``filter(status="R")``, is the comparison ``ff.col("status") == "R"``."""
        predicates = [_followed(a, self.assigned) for a in [*call.args, *_keyword_predicates(call)]]
        comparisons = [c for p in predicates for c in self._comparisons(i, frame, p)]
        statement = self.body[i]
        whole = isinstance(statement, ast.Assign) and statement.value is call
        cut = "\n".join(ast.unparse(s) for s in self.body[: i + 1]) if whole else self.cut(i, call)
        self._add(cut, _place(call), f"after `{one_line(ast.unparse(statement), NOTE_CHARS)}`", comparisons, reader)

    def _conditions(self, i: int, call: ast.Call, frame: ast.expr, reader: Any) -> None:
        """The pieces a frame call's expressions hold: the rows where each ``ff.when`` condition holds, and where each
        comparison of a column with a written value holds, on the frame the call is evaluated on."""
        floor = _place(call)
        for arg in [*call.args, *(k.value for k in call.keywords)]:
            for node in ast.walk(_followed(arg, self.assigned)):
                at = max(floor, (getattr(node, "lineno", 0), getattr(node, "col_offset", 0)))
                if _method_call(node, "when") and node.args:
                    condition = node.args[0]
                    said = f"where `{one_line(ast.unparse(condition), NOTE_CHARS)}` holds"
                    found = self._comparisons(i, frame, condition)
                    self._add(self.cut(i, _filtered_by(frame, condition)), at, said, found, reader)
                elif _written_comparison(node) is not None:
                    found = self._comparisons(i, frame, node)
                    said = f"where `{one_line(ast.unparse(node), NOTE_CHARS)}` holds"
                    self._add(self.cut(i, _filtered_by(frame, node)), at, said, found, reader)

    def _comparisons(self, i: int, frame: ast.expr, expr: ast.expr) -> list[tuple[str, str]]:
        """Each comparison of a column with written text in ``expr``: the cut script of the rows it holds for in
        ``frame`` with the filters before it taken off (:meth:`_unfiltered`), so none means no row of the data has the
        text, and the sentence for when none does. A comparison with a number is left to the count rule."""
        j, base = self._unfiltered(i, frame)
        out = []
        for node in ast.walk(expr):
            written = _written_comparison(node)
            if written is None or not all(isinstance(v, str) for v in written[1]):
                continue
            cut = self.cut(j, _filtered_by(base, node))
            if cut is not None:
                out.append((cut, _no_row(base, *written)))
        return out

    def _unfiltered(self, i: int, frame: ast.expr) -> tuple[int, ast.expr]:
        """``frame`` with the filters before it taken off, followed back through its ``.filter(...)`` calls and the
        names bound to a filtered frame to the frame its columns come from, with the statement it stands in."""
        for _ in range(len(self.body) + 1):
            while _method_call(frame, "filter"):
                frame = frame.func.value
            j = _bound_at(self.body, i, frame.id) if isinstance(frame, ast.Name) else None
            if j is None or not _method_call(self.body[j].value, "filter"):
                break
            i, frame = j, self.body[j].value
        return i, frame

    def cut(self, i: int, frame: ast.expr) -> str | None:
        """The script before statement ``i``, ending in a line that binds ``frame``: the line that binds a name, or a
        new line for an expression."""
        if isinstance(frame, ast.Name):
            j = _bound_at(self.body, i, frame.id)
            return None if j is None else "\n".join(ast.unparse(s) for s in self.body[: j + 1])
        return "\n".join([*(ast.unparse(s) for s in self.body[:i]), f"{self.fed_name} = {ast.unparse(frame)}"])

    def _wall(self) -> float:
        return COUNT_SECONDS if self.deadline is None else min(COUNT_SECONDS, self.deadline - monotonic())

    def count(self, cut: str | None, user_id: int) -> int | None:
        if cut is None:
            return None
        if cut not in self.counted:
            names: list[str] = []
            self.counted[cut] = _count_rows(cut, user_id, self._wall(), names)
            self.names[cut] = frozenset(names) if names else None
        return self.counted[cut]

    def columns(self, cut: str | None, user_id: int) -> frozenset[str] | None:
        """The columns of the frame a cut script binds, read with its count; ``None`` when the count did not run."""
        self.count(cut, user_id)
        return self.names.get(cut) if cut is not None else None

    def left_empty(self, column: str, user_id: int) -> bool:
        """Whether ``column``, counted by the last aggregate on the way, comes from a side a left, right or full join
        before that aggregate leaves empty where nothing matches: the right side of a left join that the left side
        does not also hold, the left side of a right join that the right side does not, either side of a full join."""
        if not self.aggregates:
            return False
        last = self.aggregates[0][1]
        for i, join, reader in self.outer:
            if reader is not last:
                continue
            left = self.columns(self.cut(i, join.func.value), user_id) or frozenset()
            right = self.columns(self.cut(i, _join_other(join)), user_id) or frozenset()
            how = _join_how(join, self.assigned)
            if (how == "left" and column in right - left) or (how == "right" and column in left - right):
                return True
            if how in ("full", "outer") and column in left | right:
                return True
        return False

    def keys(self) -> frozenset[str]:
        """The columns the last aggregate on the way groups by: labels, not numbers it computed."""
        if not self.aggregates:
            return frozenset()
        _i, agg, _frame = self.aggregates[0]
        if agg.func.attr == "pivot":
            index = next((k.value for k in agg.keywords if k.arg == "index"), None)
            return frozenset(_column_names(index) or []) if index is not None else frozenset()
        return frozenset(name for name, _expr in _items(agg.func.value, self.assigned) if name)

    def fed(self, user_id: int) -> int | None:
        """The rows the last aggregate on the way reads; ``None`` when there is none or the count does not run."""
        if not self.aggregates:
            return None
        i, _agg, frame = self.aggregates[0]
        return self.count(self.cut(i, frame), user_id)

    def nothing_found(self, user_id: int) -> tuple[str, str | None] | None:
        """Where a result of nothing lost its rows, read from the earliest piece in the script that holds no rows:
        ``("no_rows_match", sentence)`` when a comparison of that step with a written value finds no row (the sentence
        names the value), ``("empty", note)`` when every aggregate that reads it makes counts, whose 0 is then the
        answer, else ``("no_rows_match", None)``, which is also the answer when more pieces are left than
        :data:`_PIECES` counts reach. ``None`` when every piece holds rows."""
        for index, piece in enumerate(sorted(self.pieces.values(), key=lambda p: p.at)):
            if index >= _PIECES:
                return "no_rows_match", None
            if self.count(piece.cut, user_id) != 0:
                continue
            for cut, sentence in piece.comparisons:
                if self.count(cut, user_id) == 0:
                    return "no_rows_match", sentence
            if piece.readers and all(self._counts_only(reader) for reader in piece.readers):
                return "empty", f"No rows left {piece.said}, so the count is 0."
            return "no_rows_match", None
        return None

    def _counts_only(self, reader: ast.Call) -> bool:
        """Whether every column an aggregate makes is a count (``count``, ``len``, ``n_unique``), whose 0 over no rows
        is the answer."""
        if reader.func.attr == "pivot":
            return _aggregate_function(reader) in ("count", "len")
        items = _items(reader, self.assigned)
        return bool(items) and all(expr is not None and _counts(expr) for _name, expr in items)

    def empty_counted(self, user_id: int) -> tuple[str, int, int | None] | None:
        """The first column a ``count()`` of the last aggregate on the way reads that is empty in some of the rows that
        aggregate reads, with how many are empty and how many it reads; ``None`` when there is none."""
        if not self.aggregates or self.aggregates[0][1].func.attr != "agg":
            return None
        i, agg, frame = self.aggregates[0]
        for _name, expr in _items(agg, self.assigned):
            column = _counted_column(expr) if expr is not None else None
            if column is None:
                continue
            missing = ast.parse(f"ff.col({column!r}).is_null()", mode="eval").body
            empty = self.count(self.cut(i, _filtered_by(frame, missing)), user_id)
            if empty:
                return column, empty, self.fed(user_id)
        return None

    def covers(self, i: int, call: ast.Call, receiver: ast.expr, looked_up: bool, user_id: int) -> str | None:
        """The ``rows`` line for a row cut that feeds an aggregate; ``None`` when the cut keeps every row."""
        n = _row_count(call)
        if n is not None:
            rows = self.count(self.cut(i, receiver), user_id)
            if rows is not None and rows <= n:
                return None
        return _covers(call.func.attr, n, receiver, looked_up)

    def shown(self, i: int, head: ast.Call, receiver: ast.expr, user_id: int) -> list[dict[str, str]]:
        """The lines for a ``head`` the answer is read from: how many of how many rows it shows, and how many rows it
        leaves out that tie with the last one shown on the columns it is sorted by."""
        n = _row_count(head)
        rows = self.count(self.cut(i, receiver), user_id) if n is not None and n > 0 else None
        if n is None or rows is None or rows <= n:
            return []
        sort = _sort_call(receiver, self.body, i)
        if sort is None and _straight_on_source(receiver, self.body, i):
            return [_note("shown", f"The first {n:,} of {rows:,} rows, in file order.")]
        notes = [_note("shown", f"Shows {n:,} of {rows:,} rows.")]
        columns = _sort_columns(sort) if sort is not None else None
        tied = self._tied(i, receiver, columns, n, user_id) if columns else None
        if tied:
            said = f"{tied:,} more {'row ties' if tied == 1 else 'rows tie'} with the last one shown."
            notes.append(_note("ties", said))
        return notes

    def _tied(self, i: int, receiver: ast.expr, columns: list[str], n: int, user_id: int) -> int | None:
        """How many rows after the first ``n`` of ``receiver`` equal row ``n`` on ``columns``, counted in the
        sandbox."""
        cut, wall = self.cut(i, receiver), self._wall()
        if cut is None or wall <= 0:
            return None

        def plan(frame: pl.LazyFrame, _schema: pl.Schema) -> pl.LazyFrame:
            indexed = frame.with_row_index(_ROW)
            last = indexed.filter(pl.col(_ROW) == n - 1).select(columns)
            later = indexed.filter(pl.col(_ROW) >= n)
            return later.join(last, on=columns, how="semi", nulls_equal=True).select(pl.len().alias("rows"))

        result = sandbox.run(cut, user_id, rows=1, plan=plan, wall=wall)
        return int(result.rows.item()) if result.rows is not None and result.rows.shape == (1, 1) else None

    def _sources(self) -> dict[str, set[str]]:
        """The names the script binds to a source it reads, as :func:`_held` takes them."""
        return {
            name: set()
            for name, value in self.assigned.items()
            if isinstance(value, ast.Call)
            and isinstance(value.func, ast.Attribute)
            and isinstance(value.func.value, ast.Name)
            and value.func.value.id == "ff"
            and value.func.attr not in ("col", "lit")
        }

    def leaves_out(self, user_id: int) -> list[str]:
        """What the script's filters keep and leave out, one sentence per condition: the rows with no value counted,
        the others as the code's own comparison in words (a negated one also leaves out the rows with no value, and says
        so). With more than one source each names the one its rows come from, so a filter on a side a join only looks
        up in is not read as one on the answer."""
        sources = self._sources()
        lines: list[str] = []
        for i, call, frame in sorted(self.filters, key=lambda found: _place(found[1])):
            held = _held(frame, self.body, i, sources)[0] if len(sources) > 1 else set()
            rows = f"rows of {next(iter(held))}" if len(held) == 1 else "rows"
            kept: list[str] = []
            for condition in self._conjuncts(call):
                column, empty = _null_check(condition)
                if column is not None and empty:
                    lines.append(f"Only {rows} with no {column}.")
                elif column is not None:
                    missing = ast.parse(f"ff.col({column!r}).is_null()", mode="eval").body
                    count = self.count(self.cut(i, _filtered_by(frame, missing)), user_id)
                    if count is None:
                        lines.append(f"Leaves out {rows} with no {column}.")
                    elif count:
                        shown = rows if count != 1 else rows.replace("rows", "row", 1)
                        lines.append(f"Leaves out {count:,} {shown} with no {column}.")
                else:
                    words, negated = _condition_words(condition)
                    if negated:
                        lines.append(f"Leaves out {rows} where {words}{'' if '`' in words else ' or has no value'}.")
                    else:
                        kept.append(words)
            if kept:
                lines.append(f"Only {rows} where {' and '.join(kept)}.")
        return [one_line(line, NOTE_CHARS * 2) for line in dict.fromkeys(lines)][:FILTER_LINES]

    def _conjuncts(self, call: ast.Call) -> list[ast.expr]:
        todo = [_followed(a, self.assigned) for a in [*call.args, *_keyword_predicates(call)]]
        out: list[ast.expr] = []
        while todo:
            node = todo.pop(0)
            if isinstance(node, ast.BinOp) and isinstance(node.op, ast.BitAnd):
                todo[:0] = [node.left, node.right]
            else:
                out.append(node)
        return out

    def repeated(
        self, i: int, join: ast.Call, how: str | None, user_id: int, read: frozenset[str] | None = None
    ) -> list[tuple[str, int, int, ast.expr]]:
        """Each side of ``join`` a row of which the join's result holds more than once, with the rows that show it and
        the side's own rows: a side the join keeps every row of (both of a cross join, a left join's left side, a right
        join's right side) when the join returns more rows than the side holds; any other side when the rows the join
        matches, counted as an inner join, are more than it holds, or more than the rows of it that match (a semi
        join), since a join that also leaves rows out hides the ones it repeats. With ``read``, the columns an
        aggregate reads, only a side that holds one of them."""
        other = _join_other(join)
        out = []
        for frame, whole, flipped in (
            (join.func.value, how in ("left", "cross"), False),
            (other, how in ("right", "cross"), True),
        ):
            if frame is None:
                continue
            cut = self.cut(i, frame)
            rows = self.count(cut, user_id)
            held = self.columns(cut, user_id) if read is not None else None
            if rows is None or (held is not None and not read & held):
                continue
            kept = join if whole or how == "inner" else _with_how(join, "inner")
            proof = self.count(self.cut(i, kept), user_id)
            if proof is None:
                continue
            if proof <= rows and not whole:
                matching = _matching(join, flipped)
                rows = self.count(self.cut(i, matching), user_id) if matching is not None else None
            if rows is not None and proof > rows:
                out.append((_frame_name(frame), proof, rows, frame))
        return out


def _null_check(node: ast.expr) -> tuple[str | None, bool]:
    """The column a condition checks for having a value and whether it keeps the rows without one; ``None`` for any
    other condition."""
    empty = True
    while isinstance(node, ast.UnaryOp) and isinstance(node.op, ast.Invert):
        node, empty = node.operand, not empty
    if _method_call(node, "is_null", "is_not_null") and not node.args:
        return _plain_column(node.func.value), empty is (node.func.attr == "is_null")
    return None, False


_DATE_PARTS = {"year": "the year of", "month": "the month of", "day": "the day of", "weekday": "the weekday of"}
_SAME_COLUMN = frozenset({"cast", "to_lowercase", "to_uppercase", "strip_chars", "to_date", "to_datetime"})
_COMPARED = {
    ast.Gt: ("is more than", "is after"),
    ast.GtE: ("is at least", "is on or after"),
    ast.Lt: ("is less than", "is before"),
    ast.LtE: ("is at most", "is on or before"),
}
_FLIPPED = {ast.Gt: ast.Lt, ast.GtE: ast.LtE, ast.Lt: ast.Gt, ast.LtE: ast.GtE}
_MATCH_WORDS = {"starts_with": "starts with", "ends_with": "ends with", "contains": "contains"}


def _column_words(node: ast.expr) -> str | None:
    """A column as a sentence names it: its name, a part of its date, or its name again under a cast or a change of
    letter case; ``None`` for anything worked out."""
    column = _plain_column(node)
    if column is not None:
        return column
    if not (isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)):
        return None
    inner, attr = node.func.value, node.func.attr
    if isinstance(inner, ast.Attribute) and inner.attr in ("dt", "str"):
        inner = inner.value
    base = _column_words(inner)
    if base is None:
        return None
    if attr in _DATE_PARTS:
        return f"{_DATE_PARTS[attr]} {base}"
    return base if attr in _SAME_COLUMN else None


def _value_words(value: Any) -> str:
    return value.strip() or "empty text" if isinstance(value, str) else str(value)


def _written(node: ast.expr) -> Any:
    """:func:`_written_value`, with a written ``True`` or ``False`` too."""
    if isinstance(node, ast.Constant) and isinstance(node.value, bool):
        return "true" if node.value else "false"
    return _written_value(node)


def _compared_words(node: ast.expr) -> tuple[str, bool] | None:
    """A comparison of a column with written values in words, and whether it says which rows are left out."""
    if isinstance(node, ast.Compare) and len(node.ops) == 1:
        left, right, op = node.left, node.comparators[0], type(node.ops[0])
        if _written(left) is not _NOT_WRITTEN:
            left, right, op = right, left, _FLIPPED.get(op, op)
        column, value = _column_words(left), _written(right)
        if column is None or value is _NOT_WRITTEN:
            return None
        if op in (ast.Eq, ast.NotEq):
            return f"{column} is {_value_words(value)}", op is ast.NotEq
        if op in _COMPARED:
            return f"{column} {_COMPARED[op][isinstance(value, str)]} {_value_words(value)}", False
        return None
    if _method_call(node, "is_in") and len(node.args) == 1 and isinstance(node.args[0], ast.List | ast.Tuple):
        column, values = _column_words(node.func.value), [_written(e) for e in node.args[0].elts]
        if column is None or not values or _NOT_WRITTEN in values:
            return None
        shown = [_value_words(v) for v in values[:FILTER_VALUES]]
        if len(values) > FILTER_VALUES:
            shown.append(f"one of {len(values) - FILTER_VALUES} more")
        listed = shown[0] if len(shown) == 1 else f"{', '.join(shown[:-1])} or {shown[-1]}"
        return f"{column} is {listed}", False
    if _method_call(node, *_MATCH_WORDS) and node.args and isinstance(node.func.value, ast.Attribute):
        column, value = _column_words(node.func.value.value), _written(node.args[0])
        if column is not None and isinstance(value, str):
            return f"{column} {_MATCH_WORDS[node.func.attr]} {_value_words(value)}", False
    column = _plain_column(node)
    return (f"{column} is true", False) if column is not None else None


def _condition_words(node: ast.expr) -> tuple[str, bool]:
    """A filter's condition in words, and whether it says which rows are left out; one that has no words as the code
    writes it."""
    if isinstance(node, ast.UnaryOp) and isinstance(node.op, ast.Invert):
        words, negated = _condition_words(node.operand)
        return words, not negated
    if isinstance(node, ast.BinOp) and isinstance(node.op, ast.BitOr):
        sides = [_condition_words(side) for side in (node.left, node.right)]
        if not any(negated or "`" in words for words, negated in sides):
            return " or ".join(words for words, _negated in sides), False
    return _compared_words(node) or (f"`{one_line(ast.unparse(node), NOTE_CHARS)}` holds", False)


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
    """The sheet read of a workbook with more than one; rows cut before an aggregate (none when the cut keeps every
    row); for a ``head`` the answer is read from, how many rows it shows of how many and how many left out tie with
    its last one; what each filter keeps and leaves out; each join between sources, named by the source whose listed
    columns hold its key, and whether it is an approved join (left out when ``about`` is ``None``, as which joins are
    approved is not known, and when a key column was made or renamed on the way); and each side of a join, semi and
    anti joins aside, whose rows the join repeats with a sum, mean or count after it. Counted in the sandbox, for at
    most :data:`NOTES_SECONDS` in all."""
    from flowfile_core.utils.excel_file_manager import get_sheet_names

    notes = []
    for s in sources:
        path = s.shown.get("path")
        sheets = get_sheet_names(path) if path and path.lower().endswith((".xlsx", ".xls")) else None
        if sheets and len(sheets) > 1:
            notes.append(_note("sheet", f"Read the first sheet of {_file_name(path)}, {sheets[0]!r}."))
    lineage = _Lineage.of(script)
    if lineage is None:
        return notes
    lineage.deadline = monotonic() + NOTES_SECONDS
    for i, call, receiver, looked_up in lineage.cuts:
        said = lineage.covers(i, call, receiver, looked_up, user_id)
        if said is not None:
            notes.append(_note("rows", said))
    for i, head, receiver in lineage.tops:
        notes += lineage.shown(i, head, receiver, user_id)
    notes += [_note("filter", line) for line in lineage.leaves_out(user_id)]
    columns = {s.var: {name for name, _ in s.columns} for s in sources}
    for i, join, measures in lineage.joins.values():
        how = _join_how(join, lineage.assigned)
        said = _joined(join, i, lineage.body, columns, about.approved) if about is not None and how != "cross" else None
        if said is not None:
            notes.append(_note("join", said))
        if how in ("semi", "anti") or not measures:
            continue
        read = lineage.read_columns(measures)
        for side, rows, alone, _frame in lineage.repeated(i, join, how, user_id, read):
            said = f"This join repeats rows of {side}: {rows:,} rows for {alone:,}."
            notes.append(_note("fan_out", said))
    return notes


def _frame_name(frame: ast.expr) -> str:
    """The name a chain of frame calls starts from, as the code wrote it."""
    calls = _calls(frame)
    base = calls[0].func.value if calls else frame
    return base.id if isinstance(base, ast.Name) else "the frame"


def _frame_text(frame: ast.expr) -> str:
    """A frame as a note names it: its variable, or the code that makes it."""
    return frame.id if isinstance(frame, ast.Name) else f"`{one_line(ast.unparse(frame), NOTE_CHARS)}`"


def _row_count(call: ast.Call) -> int | None:
    """The number of rows a ``head``, ``sample`` or the like keeps, when it is written into the code."""
    arg = call.args[0] if call.args else next((k.value for k in call.keywords if k.arg == "n"), None)
    literal = isinstance(arg, ast.Constant) and isinstance(arg.value, int) and not isinstance(arg.value, bool)
    return arg.value if literal else None


def _covers(attr: str, n: int | None, receiver: ast.expr, looked_up: bool) -> str:
    """The ``rows`` line for a row cut that feeds an aggregate: which rows of which frame the answer covers, or, on the
    side of a join that only looks rows up, which rows it joins on."""
    name = _frame_text(receiver)
    amount = "some of the rows" if n is None else "1 row" if n == 1 else f"{n:,} rows"
    verb = "Joins on only" if looked_up else "Covers only"
    if attr == "sample":
        return f"{verb} {amount} of {name}, taken at random."
    if n is not None and attr in ("head", "limit", "tail"):
        place = "first" if attr != "tail" else "last"
        return f"{verb} the {place} {'row' if n == 1 else amount} of {name}."
    return f"{verb} {amount} of {name}."


_JOIN_ARGUMENTS = ("other", "on", "how", "left_on", "right_on", "suffix", "validate", "nulls_equal", "coalesce")
"""``FlowFrame.join``'s arguments in their order, so one given by place is read by its name."""


_COLUMN_ARGUMENTS: dict[str, tuple[str | None, ...]] = {
    "pivot": ("on", "index", "values"),
    "unique": ("subset",),
    "top_k": (None, "by"),
    "bottom_k": (None, "by"),
}
"""Frame calls that name columns as text, with the arguments that hold them in their order (``None`` for one that
holds none), so one given by place is read by its name too."""


def _by_name(call: ast.Call, names: tuple[str | None, ...]) -> dict[str, ast.expr]:
    """A call's arguments by name, those given by place named by ``names`` in their order."""
    given = {k.arg: k.value for k in call.keywords if k.arg}
    for name, arg in zip(names, call.args, strict=False):
        if name is not None:
            given.setdefault(name, arg)
    return given


def _join_arguments(join: ast.Call) -> dict[str, ast.expr]:
    """A join's arguments by name, those given by place included."""
    return _by_name(join, _JOIN_ARGUMENTS)


def _join_other(join: ast.Call) -> ast.expr | None:
    """The frame a join joins on, given by place or as ``other=``."""
    return _join_arguments(join).get("other")


def _join_how(join: ast.Call, assigned: dict[str, ast.expr]) -> str | None:
    """A join's ``how``, followed through the variable that holds it; ``inner`` when it names none, ``None`` when it
    cannot be read."""
    given = _join_arguments(join).get("how")
    if given is None:
        return "inner"
    given = _followed(given, assigned)
    return given.value if isinstance(given, ast.Constant) and isinstance(given.value, str) else None


def _with_how(join: ast.Call, how: str) -> ast.Call:
    """The same join with another ``how``."""
    given = _join_arguments(join)
    other = given.pop("other", None)
    given["how"] = ast.Constant(how)
    return ast.Call(join.func, [other] if other is not None else [], [ast.keyword(k, v) for k, v in given.items()])


def _matching(join: ast.Call, flipped: bool) -> ast.Call | None:
    """The rows of a join's left side that match its other side, or of the other side when ``flipped``, as a semi
    join; ``None`` when the join names no key columns."""
    given = _join_arguments(join)
    other, left = given.get("other"), join.func.value
    if other is None or not ("on" in given or ("left_on" in given and "right_on" in given)):
        return None
    if "on" in given:
        keys = {"on": given["on"]}
    elif flipped:
        keys = {"left_on": given["right_on"], "right_on": given["left_on"]}
    else:
        keys = {"left_on": given["left_on"], "right_on": given["right_on"]}
    frame, matched = (other, left) if flipped else (left, other)
    keywords = [ast.keyword(k, v) for k, v in {**keys, "how": ast.Constant("semi")}.items()]
    return ast.Call(ast.Attribute(frame, "join", ast.Load()), [matched], keywords)


def _joined(
    join: ast.Call, at: int, body: list[ast.stmt], columns: dict[str, set[str]], approved: list[Any]
) -> str | None:
    """The ``join`` line for a join between sources: each side named by the one source it holds whose listed columns
    have every key column, the columns, and whether the join is one of ``approved`` (sent as facts, either way round);
    that last is left out when a key column was made or renamed on the way, as its name then says nothing of what it
    holds. ``None`` when a side's source or the columns cannot be read."""
    given = _join_arguments(join)
    on, other = given.get("on"), given.get("other")
    if on is not None:
        left_on = right_on = _column_names(on)
    else:
        left_on = _column_names(given["left_on"]) if "left_on" in given else None
        right_on = _column_names(given["right_on"]) if "right_on" in given else None
    if other is None or not left_on or not right_on or len(left_on) != len(right_on):
        return None
    left_held, left_made = _held(join.func.value, body, at, columns)
    right_held, right_made = _held(other, body, at, columns)
    left, right = _owner(left_on, left_held, columns), _owner(right_on, right_held, columns)
    if left is None or right is None:
        return None
    pairs = list(zip(left_on, right_on, strict=True))
    on_words = " and ".join(f"{a} = {b}" for a, b in pairs)
    if set(left_on) & left_made or set(right_on) & right_made:
        return f"Joined {left} to {right} on {on_words}."
    known = (left, right, frozenset(pairs)) in approved or (
        right, left, frozenset((b, a) for a, b in pairs)
    ) in approved  # fmt: skip
    return f"Joined {left} to {right} on {on_words} ({'an approved join' if known else 'not an approved join'})."


def _held(
    frame: ast.expr, body: list[ast.stmt], before: int, columns: dict[str, set[str]]
) -> tuple[set[str], set[str]]:
    """The sources (keys of ``columns``) whose rows a frame holds, followed back through the names it builds on and
    both sides of each join, and the column names made or renamed on the way."""
    held: set[str] = set()
    made: set[str] = set()
    todo, left = [(frame, before)], 4 * len(body) + 8
    while todo and left > 0:
        left -= 1
        node, at = todo.pop()
        calls = _calls(node)
        for call in calls:
            attr = call.func.attr
            if attr == "join" and (other := _join_other(call)) is not None:
                todo.append((other, at))
            elif attr in ("with_columns", "select", "agg"):
                made |= {name for name, expr in _items(call, {}) if name and expr is not None}
            elif attr == "rename" and call.args and isinstance(call.args[0], ast.Dict):
                made |= {str(v.value) for v in call.args[0].values if isinstance(v, ast.Constant)}
            elif attr == "with_row_index":
                made |= {str(a.value) for a in call.args[:1] if isinstance(a, ast.Constant)} or {"index"}
        base = calls[0].func.value if calls else node
        if isinstance(base, ast.Name):
            if base.id in columns:
                held.add(base.id)
            elif (j := _bound_at(body, at, base.id)) is not None:
                todo.append((body[j].value, j))
    return held, made


def _owner(keys: list[str], held: set[str], columns: dict[str, set[str]]) -> str | None:
    """The one source of ``held`` whose listed columns have every key column."""
    owners = [s for s in sorted(held) if all(k in columns[s] for k in keys)]
    return owners[0] if len(owners) == 1 else None


def _sort_columns(sort: ast.Call) -> list[str] | None:
    """The columns a ``sort`` orders by, when each is named plainly."""
    by = sort.args[0] if sort.args else next((k.value for k in sort.keywords if k.arg == "by"), None)
    return _column_names(by) if by is not None else None


def _written_comparison(node: ast.AST) -> tuple[ast.expr, list[Any], str] | None:
    """A comparison of a column with values written into the code: ``col == value`` either way round,
    ``col.is_in([...])``, or ``col.str.starts_with("x")``, ``.ends_with("x")`` or ``.contains("x")`` with written text;
    the column's side, the values and how the text matches (empty for an equal value)."""
    if isinstance(node, ast.Compare) and len(node.ops) == 1 and isinstance(node.ops[0], ast.Eq):
        for side, other in ((node.left, node.comparators[0]), (node.comparators[0], node.left)):
            value = _written_value(other)
            if value is not _NOT_WRITTEN and any(_plain_column(n) for n in ast.walk(side)):
                return side, [value], ""
    if _method_call(node, "is_in") and len(node.args) == 1 and isinstance(node.args[0], ast.List | ast.Tuple):
        values = [_written_value(e) for e in node.args[0].elts]
        side = node.func.value
        if values and _NOT_WRITTEN not in values and any(_plain_column(n) for n in ast.walk(side)):
            return side, values, ""
    if _method_call(node, *_TEXT_MATCHES) and node.args and isinstance(node.func.value, ast.Attribute):
        text, side = _written_value(node.args[0]), node.func.value.value
        if node.func.value.attr == "str" and isinstance(text, str) and any(_plain_column(n) for n in ast.walk(side)):
            return side, [text], _TEXT_MATCHES[node.func.attr]
    return None


def _keyword_predicates(call: ast.Call) -> list[ast.expr]:
    """A call's keyword arguments, each ``name=value`` as the comparison ``ff.col("name") == value``."""
    out: list[ast.expr] = []
    for k in call.keywords:
        if k.arg is None:
            out.append(k.value)
        else:
            column = ast.Call(ast.Attribute(ast.Name("ff", ast.Load()), "col", ast.Load()), [ast.Constant(k.arg)], [])
            out.append(ast.copy_location(ast.Compare(column, [ast.Eq()], [k.value]), k.value))
    return out


def _no_row(frame: ast.expr, side: ast.expr, values: list[Any], matched: str = "") -> str:
    """The sentence for a comparison of a column with a written value that no row of ``frame`` meets."""
    shown = " or ".join(repr(v) if isinstance(v, str) else str(v) for v in values)
    column = _plain_column(side)
    if column is not None:
        return f"No row of {_frame_text(frame)} has {column} {f'{matched} ' if matched else ''}{shown}."
    how = matched or "equal to"
    return f"No row of {_frame_text(frame)} has `{one_line(ast.unparse(side), NOTE_CHARS)}` {how} {shown}."


def _filtered_by(frame: ast.expr, condition: ast.expr) -> ast.Call:
    return ast.Call(ast.Attribute(frame, "filter", ast.Load()), [condition], [])


def _place(call: ast.Call) -> tuple[int, int]:
    """Where a method call stands in the script: the end of its name, so the calls of one chain are in their order."""
    return call.func.end_lineno or 0, call.func.end_col_offset or 0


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
    """One variable and one source line per file and per table, in that order, as the model reads them. A table a
    remote catalog keeps is read by its qualified name from that catalog (``source``)."""
    if request.output:
        return [_Source(var="step", line=request.output.line, shown=request.output.source)]
    taken: set[str] = set()
    out = []
    for path in request.files:
        stem = _file_name(path).rsplit(".", 1)[0]
        reader = _READERS[next(s for s in FILE_SUFFIXES if path.lower().endswith(s))]
        var = _var_name(stem, taken)
        line, shown_line = f"{var} = ff.{reader}({path!r})", f"{var} = ff.{reader}({_file_name(path)!r})"
        out.append(_Source(var=var, line=line, shown={"path": path}, prompt_line=shown_line))
    for table in request.tables:
        var = _var_name(table.name, taken)
        namespace, _, name = (table.qualified_name or "").rpartition(".")
        line = (
            f"{var} = ff.read_catalog_table({name!r}, namespace_full_name={namespace!r})"
            if namespace
            else f"{var} = ff.read_catalog_table({table.name!r})"
        )
        if table.source != "local":
            line = f"{line[:-1]}, source={table.source!r})"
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


def withheld_columns(table_ids: list[int], user_id: int | None = None) -> Any:
    """What ``read_withheld`` keeps from AI in the tables asked about, a remote catalog's as ``user_id`` reads it."""
    from flowfile_core.catalog.semantic.confidentiality import Withheld
    from flowfile_core.database.connection import get_db_context

    if not table_ids:
        return Withheld()
    with get_db_context() as db:
        return withheld_for(db, table_ids, user_id)


def _listed_by_its_row(s: _Source) -> bool:
    """Whether a source's columns are known without reading it: a table a remote catalog keeps, whose row there
    lists them. Reading it would ask that catalog for keys, so it is read only for the values it may send."""
    return s.table is not None and s.table.source != "local" and bool(s.table.columns)


def _list_columns(s: _Source, frame: pl.DataFrame, withheld: Any, share: bool) -> None:
    """The source's column list, kept columns taken out; the listing, its facts and its sample all read from it."""
    columns = (s.table.columns if s.table is not None else []) or [(n, dtype_text(t)) for n, t in frame.schema.items()]
    kept = set(withheld.names(s.table.id, [n for n, _ in columns])) if s.table is not None else set()
    s.columns = [(n, t) for n, t in columns if n not in kept]
    s.kept = [n for n, _ in columns if n in kept]
    if share:
        s.sample = frame.select([n for n, _ in s.columns if n in frame.columns]).head(SAMPLE_ROWS)


def masked(value: Any, limit: int) -> str:
    """A value as it may leave for a model: masked, on one line, cut to ``limit`` characters."""
    return one_line(safety.scrub_value_regex(str(value)), limit)


def _semantic_facts(user: Any, sources: list[_Source]) -> _About:
    """The accepted facts of the tables asked about: per source its table's and columns' descriptions, roles in
    words, other names and instructions (a column's own, else its semantic type's); the approved metrics of those
    tables; the joins between them; the schemas' and their catalogs' instructions. A fact whose text names a kept-back
    column is left out and counted as kept back, and so is a metric that reads one; a metric that reads a table not
    asked about is left out. A remote catalog's schema is read from its facts (``remote.service_for``). A model that
    cannot be read leaves its facts out."""
    about = _About()
    tables = [s for s in sources if s.table is not None and s.table.namespace_id is not None]
    if not tables:
        return about
    from flowfile_core.catalog.semantic import remote
    from flowfile_core.database.connection import get_db_context

    kept = [name for s in sources for name in s.kept]
    by_id = {s.table.id: s for s in tables}
    joins: dict[str, str] = {}
    read: set[str] = set()
    with get_db_context() as db:
        for namespace_id in sorted({s.table.namespace_id for s in tables}):
            service = remote.service_for(db, user, namespace_id)
            try:
                snap, scope = service.snapshot(namespace_id, accepted_only=True)
            except Exception:  # noqa: BLE001
                logger.warning("assistant ask: the semantic model of namespace %s was not read", namespace_id,
                               exc_info=True)  # fmt: skip
                continue
            for s in tables:
                if s.table.namespace_id == namespace_id:
                    table = snap.table(s.table.qualified_name or s.table.name)
                    with service.reading():
                        types = _type_facts(service, table)
                    s.facts = _table_facts(s, table, types, kept, about)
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
            with service.reading():
                catalog_told = _catalog_instructions(service, scope, read)
            for told in (own, catalog_told):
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
    said = _said(
        about,
        kept,
        table.description,
        None,
        None,
        table.value("synonyms"),
        table.value("ai_instructions"),
        table.value(semantic_notes.ATTRIBUTE),
    )
    if said:
        facts.append(without_names(f"{s.var}: {'; '.join(said)}", kept))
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
            about,
            kept,
            own["description"],
            column.value("role"),
            own["label"],
            own["synonyms"],
            own["ai_instructions"],
            column.value(semantic_notes.ATTRIBUTE),
        )
        if said:
            facts.append(without_names(f"{s.var}.{one_line(name, NAME_CHARS)}: {'; '.join(said)}", kept))
    return facts


def _said(
    about: _About,
    kept: list[str],
    description: Any,
    role: Any,
    label: Any,
    synonyms: Any,
    instructions: Any,
    notes: Any = None,
) -> list[str]:
    """A table's or a column's facts as the parts of its line, each counted in ``about``; a role in the semantic
    panel's words. A description, other name or instruction that names a column kept back is left out. After the
    instructions come up to :data:`FACTS_SAID` of its own facts (``notes``, newest first), each cut as a description
    is; one that names a column kept back is left out on its own and the rest stay."""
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
    facts: list[str] = []
    for entry in semantic_notes.entries(notes):
        if len(facts) == FACTS_SAID:
            break
        text = one_line(entry["text"], DESCRIPTION_CHARS)
        if about.shown(text, kept):
            facts.append(text)
    if facts:
        said.append(f"facts: {'; '.join(facts)}")
        about.counts["notes"] += len(facts)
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
        if any(names_any(t, kept) for t in texts):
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
        out.append(without_names(f"metric {one_line(m.name, NAME_CHARS)} on {s.var}: {'; '.join(said)}", kept))
        about.metric_names.append(m.name)
        about.metric_columns[m.name] = _metric_columns(texts, sources)
        about.metric_defs[m.name] = (m.expression, m.filter if isinstance(m.filter, str) else None)
    return out


def _metric_columns(texts: list[str], sources: list[_Source]) -> set[str]:
    """The listed columns of the sources that a metric's expression, filter and time column name, read outside the
    quoted text, as whole words in any case; a word called as a function (``SUM(``) is none."""
    plain = " ".join(re.sub(r"'(?:[^']|'')*'", "''", text) for text in texts)
    names = {name for s in sources for name, _ in s.columns}
    return {name for name in names if re.search(rf"(?<!\w){re.escape(name)}(?!\w)(?!\s*\()", plain, re.IGNORECASE)}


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


def _does_metric(part: str, columns: set[str], expression: str, filter_text: str | None) -> bool:
    """Whether the model's lines do what a metric's definition says, as far as code can tell: they name every column
    its expression, filter and time column name; they apply its aggregate to its column (``SUM`` as ``.sum()``,
    ``COUNT`` as ``.count()``, ``AVG`` as ``.mean()``; any other expression cannot be told); and they compare with
    each value its filter quotes the way it does (``=`` and ``IN`` as ``==`` or ``.is_in``, ``<>``, ``!=`` and ``NOT
    IN`` as ``!=`` or a negated ``.is_in``)."""
    named = {text.lower() for text in _string_constants(part)}
    found = _METRIC_AGGREGATE.fullmatch(expression or "")
    if not columns or not {c.lower() for c in columns} <= named or found is None:
        return False
    tree = ast.parse(part)
    assigned = _single_assignments(tree.body)
    call, column = _METRIC_CALLS[found.group(1).lower()], found.group(2).lower()
    applied = set()
    for node in ast.walk(tree):
        if _method_call(node, *_METRIC_CALLS.values()) and not node.args:
            applied.add((node.func.attr, (_plain_column(_followed(node.func.value, assigned)) or "").lower()))
    if (call, column) not in applied and not (column == "*" and any(c == "count" for c, _ in applied)):
        return False
    equal, unequal = _compared_values(tree, assigned)
    for wanted, value in _filter_values(filter_text or ""):
        if value not in (equal if wanted else unequal):
            return False
    return True


def _compared_values(tree: ast.Module, assigned: dict[str, ast.expr]) -> tuple[set[str], set[str]]:
    """The texts the code compares a column with: by ``==`` or ``.is_in``, and by ``!=`` or a negated ``.is_in``."""
    equal: set[str] = set()
    unequal: set[str] = set()
    negated = {id(n.operand) for n in ast.walk(tree) if isinstance(n, ast.UnaryOp) and isinstance(n.op, ast.Invert)}
    for node in ast.walk(tree):
        if isinstance(node, ast.Compare) and len(node.ops) == 1 and isinstance(node.ops[0], ast.Eq | ast.NotEq):
            values = {_written_value(_followed(side, assigned)) for side in (node.left, node.comparators[0])}
            (equal if isinstance(node.ops[0], ast.Eq) else unequal).update(v for v in values if isinstance(v, str))
        elif _method_call(node, "is_in") and node.args:
            listed = _followed(node.args[0], assigned)
            values = {_written_value(e) for e in listed.elts} if isinstance(listed, ast.List | ast.Tuple) else set()
            (unequal if id(node) in negated else equal).update(v for v in values if isinstance(v, str))
    return equal, unequal


def _filter_values(text: str) -> list[tuple[bool, str]]:
    """Each value a metric's SQL filter quotes, with whether the filter keeps it (``=``, ``IN``) or leaves it out
    (``<>``, ``!=``, ``NOT IN``)."""
    out: list[tuple[bool, str]] = []
    for match in _FILTER_EQUAL.finditer(text):
        out.append((match.group(1) == "=", match.group(2).replace("''", "'")))
    for match in _FILTER_IN.finditer(text):
        out += [(match.group(1) is None, v.replace("''", "'")) for v in _QUOTED.findall(match.group(2))]
    return out


def _period_unsaid(question: str | None, part: str) -> bool:
    """Whether the question names a period relative to today (:data:`_PERIOD_WORDS`) and the lines show no
    ``# Assumes:`` line."""
    if not question or _assumptions(part):
        return False
    return bool(_PERIOD_WORDS.search(knowledge._same_words(question)))


def _answer_line(part: str) -> int:
    """The line of the model's lines that assigns ``answer``."""
    last = next((s for s in reversed(ast.parse(part).body) if isinstance(s, ast.Assign)), None)
    return last.lineno if last is not None else 1


def _period_line(part: str, dated: frozenset[str]) -> str:
    """The ``period`` line, written from the code: the filters on a date column it keeps rows by, with the date it was
    asked on; when it has no filter and no ``ff.when`` it does not limit the rows, and else it lists the filters it
    has."""
    today = date.today().isoformat()
    tree = ast.parse(part)
    assigned = _single_assignments(tree.body)
    kept, others = [], []
    for node in ast.walk(tree):
        if not _method_call(node, "filter") or _frame_name(node.func.value) == "ff":
            continue
        for arg in node.args:
            followed = _followed(arg, assigned)
            names = {name for n in ast.walk(followed) if (name := _plain_column(n)) is not None}
            uses_dates = any(isinstance(n, ast.Attribute) and n.attr == "dt" for n in ast.walk(followed))
            text = f"`{one_line(ast.unparse(followed), NOTE_CHARS)}`"
            (kept if names & dated or uses_dates else others).append(text)
        others += [f"`{one_line(ast.unparse(k.value), NOTE_CHARS)}`" for k in node.keywords]
    whens = any(_is_when(n) for n in ast.walk(tree))
    if kept:
        return f"Keeps rows where {' and '.join(dict.fromkeys(kept))} (asked on {today})."
    if others or whens:
        listed = " and ".join(dict.fromkeys(others)) or "an `ff.when` condition"
        return f"No date filter; the code keeps {listed} (asked on {today})."
    return f"No row filter (asked on {today})."


def _is_when(node: ast.AST) -> bool:
    """Whether ``node`` is a call of ``ff.when``."""
    return (
        isinstance(node, ast.Call)
        and isinstance(node.func, ast.Attribute)
        and node.func.attr == "when"
        and isinstance(node.func.value, ast.Name)
        and node.func.value.id == "ff"
    )


def _names_column(question: str, column: str) -> bool:
    """Whether a question names a column, as written or with spaces for its underscores, in any case."""
    spellings = {column, column.replace("_", " ")}
    return any(re.search(rf"(?<!\w){re.escape(s)}(?!\w)", question, re.IGNORECASE) for s in spellings)


def _data_block(sources: list[_Source]) -> str:
    lines = [IMPORT]
    for s in sources:
        shown = [f"{one_line(n, NAME_CHARS)} ({t})" for n, t in s.columns[:MAX_LISTED_COLUMNS]]
        more = len(s.columns) - MAX_LISTED_COLUMNS
        line = s.prompt_line or s.line
        lines.append(f"{line}  # columns: {', '.join(shown)}{f', … ({more} more)' if more > 0 else ''}")
    return "\n".join(lines)


def _without_paths(text: str, sources: list[_Source]) -> str:
    """``text`` with each file source's path written as its file name, as the prompt shows the file."""
    for s in sources:
        path = s.shown.get("path")
        if s.prompt_line is not None and path:
            text = text.replace(path, _file_name(path))
    return text


def _user_message(
    question: str,
    block: str,
    sources: list[_Source],
    about: _About,
    share: bool,
    before: str | None = None,
    examples: list[tuple[str, str]] | None = None,
    chat: str = "",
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
    if chat:
        parts.append(chat)
    parts.append(f"Today: {date.today().isoformat()}")
    parts.append(f"## Question\n{question}")
    return "\n".join(parts)


_SPEAKERS = {"user": "The person", "assistant": "The assistant"}


def turns_to_send(turns: Sequence[ChatTurn], values: bool, kept: Sequence[str], provider: Any = None) -> Memory:
    """The chat's turns a model may read, in :data:`TURNS_CHARS` (:data:`LOCAL_TURNS_CHARS` for the on-device model;
    :func:`flowfile_core.ai.memory.remember`, the older replies short from the start), and how many that left out:
    those :func:`data_rule.turns_that_may_go` lets go for ``values``, less, whatever the model, an assistant turn that
    names a column of ``kept`` (kept from AI). ``held_back`` on the answer says that rule kept a turn back."""
    shown = turns_that_may_go(turns, values, kept)
    room = LOCAL_TURNS_CHARS if is_on_device(provider) else TURNS_CHARS
    return remember(shown, room, TURN_CHARS, short_replies=True)._replace(held_back=len(shown) < len(turns))


def chat_so_far(memory: Memory) -> str:
    """The ``## The chat so far`` section, one line per turn, oldest first, after how many earlier messages are left
    out; empty with no turn."""
    if not memory.turns:
        return ""
    lines = [f"- {_SPEAKERS.get(t.role, t.role)}: {one_line(t.content, len(t.content))}" for t in memory.turns]
    if memory.left_out:
        lines.insert(0, left_out_line(memory.left_out))
    return "## The chat so far\n" + "\n".join(lines)


def not_shown_note(memory: Memory) -> str:
    """The line under the ask's ``## The chat so far`` when a message of that chat is left out or cut short, or the
    data rule kept a turn of it back (then also with no turn left to show): not to guess what the question points at.
    Empty for a chat that goes whole. It is the ask's own and not part of :func:`chat_so_far`: the table finder and
    the model that explains a failed run read that section too, and their callers read no ``{"answer": ...}`` block."""
    return NOT_SHOWN if memory.held_back or (memory.turns and not memory.whole) else ""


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
    if names_any(written, kept):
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
        return "Same steps as before."
    return f"Changed: {', '.join(said) if said else 'the code'}."


_CHECKED_WHY: tuple[tuple[tuple[str, ...], str], ...] = (
    ((_ONE_NAME, _GROUP_THEN_AGG, _ANSWER_LAST), "The first try was sent back for how its steps were written."),
    ((_UNSORTED, _UNSORTED_HEAD), "The first try took rows from a frame it had not sorted."),
    ((_UNIQUE_ANY,), "The first try kept any one row per group, which can change between runs."),
    ((_CUT_UNSAID,), "The first try grouped only some of the rows without saying which."),
    (
        (_CUT_NUMBER_UNSAID,),
        "The first try grouped only some rows; its `# Assumes:` line did not say which in numbers its code uses.",
    ),
    ((_TYPED_IN,), "The first try wrote a value of the answer into the code, not read from the data."),
    ((_TEXT_ORDER,), "The first try compared text letter by letter, not as a number or a date."),
    ((_ASSUMPTION_UNSHOWN, _PERIOD_UNSAID), "The first try was sent back for its `# Assumes:` line."),
)
"""What a first try the check before the run sent back did, by the messages of that check."""


def _fills(template: str, detail: str | None) -> bool:
    """Whether ``detail`` is ``template`` with its ``{fields}`` filled in."""
    if detail is None:
        return False
    pattern = ".+?".join(re.escape(part) for part in re.split(r"\{\w+\}", template))
    return re.fullmatch(pattern, detail, re.DOTALL) is not None


def _retried(first: tuple[str, str, str | None], after: str) -> str:
    """The ``retry`` line of an answer found on a second try: why the first try's lines gave no answer and what the
    second try changed."""
    before, failure, detail = first
    checked = next((said for templates, said in _CHECKED_WHY if any(_fills(t, detail) for t in templates)), None)
    if failure == "empty_result":
        why = "The first try matched no rows."
    elif failure == "code_check" and checked is not None:
        why = checked
    else:
        message = REASONS.get(failure, REASONS["run_failed"])[0]
        why = f"The first try gave no answer: {message[0].lower()}{message[1:]}"
    said = _changed_steps(before, after)
    if said is None:
        return f"{why} The steps are the same."
    return f"{why} Changed since: {', '.join(said) if said else 'the code'}."


def _gave_up(before: str, after: str) -> bool:
    """Whether a second try gave up on computing what the first set out to: the first try's lines group or measure,
    and the second's only pick columns as they are and order rows, with no filter, grouping, measure, join, row limit,
    computed column, duplicate removal or any other call. Its rows then no longer answer the question, so the ask ends
    as it would have with no retry left; a second try that filters or computes anything is kept."""
    if not {"grouping", "measure"} & _steps(before).keys():
        return False
    try:
        tree = ast.parse(after)
    except SyntaxError:
        return False
    for node in ast.walk(tree):
        if not isinstance(node, ast.Call) or _plain_column(node) is not None:
            continue
        if not isinstance(node.func, ast.Attribute) or node.func.attr not in ("select", "sort"):
            return False
        if node.func.attr == "select" and any(expr is not None for _name, expr in _items(node, {})):
            return False
    return True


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
    """The one place sample text is made: masked cells, each one line of at most :data:`SAMPLE_CHARS` characters.

    A column of numbers, or of dates or times, goes as one line (:func:`_range_line`): its lowest and highest value
    in the sample rows, how many different values they hold and how many are empty. That keeps what the rows are
    there for, how a value is written (``0.05`` or ``5``, a date or a moment) and whether a key repeats; twenty cells
    of each such column were most of the section. Every other column goes row by row, as text is read for its case
    and spelling. The values are taken from the rows the sandbox gave back, so nothing more is read."""

    def cell(value: Any) -> str:
        return "null" if value is None else masked(value, SAMPLE_CHARS)

    frame = s.sample
    ranged = [name for name, kind in frame.schema.items() if kind.is_numeric() or kind.is_temporal()]
    lines = [f"### {s.var}"]
    if ranged:
        lines.append(f"In these {frame.height} rows:")
        lines += [_range_line(frame.get_column(name), cell) for name in ranged]
    by_row = [name for name in frame.columns if name not in ranged]
    if by_row:
        lines.append(" | ".join(one_line(c, NAME_CHARS) for c in by_row))
        lines += [" | ".join(cell(v) for v in row) for row in frame.select(by_row).iter_rows()]
    return "\n".join(lines)


def _range_line(column: pl.Series, cell: Callable[[Any], str]) -> str:
    """One line for a sampled column of numbers or dates: its lowest and highest value among the rows, how many
    different values they hold, and how many rows are empty when any is."""
    name, held = f"- {one_line(column.name, NAME_CHARS)} ({dtype_text(column.dtype)})", column.drop_nulls()
    empty = column.len() - held.len()
    if not held.len():
        return f"{name}: empty in every row"
    different = held.n_unique()
    values = "value" if different == 1 else "values"
    said = f"{name}: lowest {cell(held.min())}, highest {cell(held.max())}; {different} different {values}"
    return f"{said}, {empty} empty" if empty else said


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


def _or_lines(part: str) -> list[str]:
    """The text of each ``# Or:`` comment line of the code: another reading of the question the person can ask for.
    Comments only, so the check before the run, the sandbox and the renderer never read them."""
    return [match.group(1) for match in _OR.finditer(part)]


def _without_options(lines: str) -> str:
    """Kept lines without their ``# Or:`` lines, as a later model reads them: an answer's options go to no model."""
    return "\n".join(line for line in lines.splitlines() if not _OR.match(line))


def _block_options(content: str) -> list[Any]:
    """The ``options`` list of the model's ``{"answer": ...}`` block as written; empty when it holds no list."""
    payload, _error = parse_json_payload(content, extract_object=True)
    options = payload.get("options") if isinstance(payload, dict) else None
    return options if isinstance(options, list) else []


def _option_key(text: str) -> str:
    return " ".join(text.casefold().split()).rstrip(" .?!")


def _sample_values(sources: Sequence[_Source]) -> list[str]:
    """Each cell of the sample rows the model was given, as a cell goes (:func:`masked`), that holds a letter, also of
    a column that went as its lowest and highest value (:func:`_sample_text`); numbers are :func:`_shown_said`'s to
    judge."""
    cells = [
        masked(value, SAMPLE_CHARS)
        for s in sources
        if s.sample is not None
        for row in s.sample.iter_rows()
        for value in row
        if value is not None
    ]
    return [cell for cell in dict.fromkeys(cells) if re.search(r"[^\W\d_]", cell)]


def _holds(text: str, value: str) -> bool:
    return re.search(rf"(?<!\w){re.escape(value)}(?!\w)", text, re.IGNORECASE) is not None


def _options(
    written: Sequence[Any],
    question: str,
    block: str,
    most: int,
    assumptions: Sequence[str] = (),
    values: Sequence[str] = (),
) -> list[str]:
    """The model's other readings of the question as the card offers them, in the model's order, at most ``most``:
    text only, whitespace collapsed, at most :data:`OPTION_CHARS` characters (a longer one is dropped, not cut), none
    twice without regard to case, none that repeats the question or an assumption, none holding a number the
    question and the column list do not (:func:`_shown_said`, the check the model's own words get), and none holding
    one of ``values`` (the sample cells that went, :func:`_sample_values`) the question and the column list do not: a
    click asks an option as the person's question, which goes to a model whatever the data rule says then. Anything
    else is dropped, never raised."""
    taken = {_option_key(question), *(_option_key(a) for a in assumptions)}
    shown = f"{question}\n{block}"
    unshown = [value for value in values if not _holds(shown, value)]
    out: list[str] = []
    for text in written:
        if len(out) == most:
            break
        if not isinstance(text, str):
            continue
        line = " ".join(text.split())
        key = _option_key(line)
        if not key or len(line) > OPTION_CHARS or key in taken or _shown_said(line, question, block) is None:
            continue
        if any(_holds(line, value) for value in unshown):
            continue
        taken.add(key)
        out.append(line)
    return out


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


def _names_said(content: str) -> str | None:
    """The text of the model's ``{"names": "..."}`` block, its reply to a question only the names and types in
    ``## Data`` answer; ``None`` when the reply holds no such block."""
    payload, _error = parse_json_payload(content, extract_object=True)
    named = payload.get("names") if isinstance(payload, dict) else None
    return named.strip() if isinstance(named, str) and named.strip() else None


def _shown_said(said: str, question: str, block: str, counts: list[int] | None = None) -> str | None:
    """The model's words as the card shows them, cut to :data:`MODEL_TEXT_CHARS`; ``None`` when they hold a number
    the question and the column list do not, which may have been worked out of sample rows. ``counts`` are numbers
    the column list gives without holding them as text: how many columns a source lists, in all, and how many
    sources there are."""
    given = _numbers_in(f"{question}\n{block}") | {float(n) for n in counts or []}
    return said[:MODEL_TEXT_CHARS] if _numbers_in(said) <= given else None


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


def _json_table(rows: pl.DataFrame, truncated: bool, total: int | None = None) -> dict[str, Any]:
    """The result as JSON: temporal values as ISO text, NaN and infinity as null, binary columns left out.
    ``total_rows`` is how many rows the result has in all, ``None`` when it was cut and not counted."""
    columns = [c for c in rows.columns if not isinstance(rows.schema[c], pl.Binary)]
    frame = rows.select(columns)
    return {
        "columns": columns,
        "types": [dtype_text(frame.schema[c]) for c in columns],
        "rows": [[json_cell(v) for v in row] for row in frame.iter_rows()],
        "truncated": truncated,
        "total_rows": total if truncated else rows.height,
    }


def rerun(
    task_id: tasks.Opened, user_id: int, code: str, tables: Sequence[dict[str, Any]] = (), question: str | None = None
) -> None:
    """Run an answer's kept code again in the sandbox and write the sentence from today's rows; no model is called.
    Whenever rows are kept, this run's counts are written again in place of the first run's: the step that left no
    rows for a count of 0, what a count of a column with empty values counted, the rows covered and shown and the ties
    after them, the joins that repeat rows and the sheet read from ``tables``, the answer's sources."""
    result = sandbox.run(code, user_id)
    reason, detail, rendered, judged = _judge(result, code, user_id, question)
    answered = rendered is not None and rendered.sentence is not None
    outcome = "answer" if answered else "refused" if reason == "sandbox_refused" else "abstain"
    rows = result.rows if rendered is not None else None
    total = _count_rows(code, user_id) if rows is not None and result.truncated else None
    notes = []
    if rows is not None and rows.height:
        sources = [_Source(var="", line="", shown=dict(t)) for t in tables]
        notes = [*judged, *_code_notes(code, user_id, sources, None)]
    state = {**_state(rendered if answered else None), **tasks.reason_fields(REASONS, reason)}
    tasks.keep_rerun(
        task_id,
        outcome=outcome,
        state=state,
        result=_result(rows, result.truncated, detail, total),
        notes=notes,
        replaces=_RECOUNTED,
    )


def rerun_metric(kept: tasks.TaskFlow, user: Any) -> None:
    """Run a metric answer's approved metric again and write the sentence from today's rows; no model is called. The
    task's code and flow become the SQL compiled from the metric as it is approved today, the one that ran."""
    from flowfile_core.schemas.semantic_schema import MetricQuery

    asked = kept.metric_query
    rows, rendered, metric, truncated, reason, flow = None, None, None, False, "run_failed", None
    try:
        query = MetricQuery.model_validate(asked["query"])
        result = semantic_ask_service.query(user, asked["namespace_id"], query)
    except ValueError as exc:
        result, detail = None, str(exc)
    else:
        detail = result.error
    if result is not None and result.error is None:
        payload, sql = semantic_ask_service.on_service(
            user,
            lambda service: service.metric_flow_data(asked["namespace_id"], query, result.metric.name),
            asked["namespace_id"],
        )
        flow = (sql, payload)
        rows = _metric_rows(result)
        truncated = _metric_cut(result, query, decide_intent(query))
        if query.filters and not truncated and _nothing_counted(rows):
            reason = "no_rows_match"
        else:
            rendered = render.render(rows, truncated=truncated, node=_sql_node(payload), grain=query.grain)
            metric = {"name": result.metric.name, "version": result.metric.version}
    answered = rendered is not None and rendered.sentence is not None
    reason = None if answered else rendered.reason if rendered is not None else reason
    state = {
        **_state(rendered if answered else None),
        **tasks.reason_fields(REASONS, reason),
        "metric": metric if answered else None,
    }
    tasks.keep_rerun(
        kept.task,
        outcome="answer" if answered else "abstain",
        state=state,
        result=_result(rows, truncated, detail),
        flow=flow,
    )


def _state(rendered: render.Rendered | None) -> dict[str, Any]:
    """The sentence a task states, with its shape, facts and trust label; empty without an answer."""
    return {
        "sentence": rendered.sentence if rendered is not None else None,
        "shape": rendered.shape if rendered is not None else None,
        "facts": rendered.facts if rendered is not None else [],
        "label": "new" if rendered is not None else None,
    }


def _result(
    rows: pl.DataFrame | None, truncated: bool, detail: str | None, total: int | None = None
) -> dict[str, Any] | None:
    """The result rows as JSON with the detail beside them, or ``None`` when there is neither."""
    if rows is None and not detail:
        return None
    result = _json_table(rows, truncated, total) if rows is not None else {}
    if detail:
        result["detail"] = detail
    return result


def _keep(task_id: tasks.Opened, o: Outcome) -> None:
    answered = o.outcome == "answer" and o.rendered is not None
    state = {
        **_state(o.rendered if answered else None),
        "assumptions": [{"text": a, "model_written": True} for a in o.assumptions],
        "uses": o.uses,
        "claims": o.claims,
        "notes": o.notes if answered or o.rows is not None else [],
        "model_said": {"text": o.model_said, "model_written": True} if o.model_said else None,
        **({"options": o.options} if o.options else {}),
        **tasks.reason_fields(REASONS, o.reason),
        "tables": o.tables,
        **(
            {"calculation_steps": len(o.payload["calculation"]["nodes"])}
            if answered and o.payload and "calculation" in o.payload
            else {}
        ),
        "follows": o.follows,
        "changed": o.changed if answered else None,
        "metric": o.metric if answered else None,
        "metric_query": o.metric_query if answered else None,
        "checked_before": o.checked_before,
        "examples_used": o.examples_used,
        **({"picked": o.picked} if o.picked is not None else {}),
    }
    tasks.finish(
        task_id,
        outcome=o.outcome or "abstain",
        state=state,
        result=_result(o.rows, o.truncated, o.detail, o.total_rows),
        sent=_with_chosen(_with_offered(o.sent, o.offered), o.picked),
        usage=o.usage,
        code=o.code,
        payload=o.payload,
        tables=o.tables,
    )
