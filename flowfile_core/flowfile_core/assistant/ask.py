"""Ask a file or a catalog table: the model writes FlowFrame code, the sandbox runs it, code writes the sentence.

:func:`answer` does one ask, in order:

1. The sources are written by code, never by the model: one variable and one ``ff.read_*`` line per file or table.
   A table kept from AI as a whole abstains (``kept_from_ai``) before anything is read.
2. Each source is read once in the sandbox, for its column types and, when the person's switch and
   ``send_data_allowed()`` both allow it, up to :data:`SAMPLE_ROWS` sample rows (masked, each cell cut to
   :data:`SAMPLE_CHARS` characters). A source the sandbox cannot read abstains (``source_unreadable``), one its clock
   stops abstains with ``timeout``.
3. A column ``read_withheld`` names is taken out where a source's column list is made, so its name, its facts, a join
   on it and its sample values are all left out. Accepted semantic facts come from the tables' schema models.
4. The model writes the new lines only; its part is pre-scanned with every call that starts a frame refused (the
   readers, ``ff.from_raw_data`` and the frame constructors ``ff.DataFrame`` and ``ff.LazyFrame``), so the only sources
   are the ones named and no answer frame is typed in, and run behind the source lines by :func:`sandbox.run`. A check
   before the run refuses lines that can state a wrong number without saying so: a ``unique`` over some columns that
   keeps any row, and rows cut by ``head`` and then grouped with no ``# Assumes:`` line (``code_check``).
5. One repair round, with feedback made by code: a refusal's or a build error's message and its line within the
   model's part; for a run error only the Polars exception class and the columns its text names of those listed or
   named by the model's own lines, never the text, which can quote cells; a missing column of either kind gets a line
   on joining the frame that holds it; a fixed sentence for no code, no rows or a result the renderer refuses. A
   column name kept back is taken out of the feedback too.
6. A result of one row whose numbers are 0 or empty is counted back: when the frame its last aggregate reads holds no
   rows, the ask ends with ``no_rows_match`` and no number, without a repair round. A run the sandbox's clock stopped
   ends with ``timeout``, also without a repair round. :func:`rerun` judges a run the same way (:func:`_judge`).
7. :func:`render.render` writes the sentence from the result rows, after the last model call.

A follow-up (``AskRequest.follows``) also sends the earlier question, its assumptions and the model's earlier lines,
never the earlier result, and the model writes its lines again; :func:`changes` then says, by code, which steps changed.

:func:`run_task` runs it on the event loop under the wall clock (:func:`model.wall_seconds`) and keeps the outcome on
the task. Every model call goes through :func:`model.call`.
"""

from __future__ import annotations

import ast
import asyncio
import functools
import keyword
import logging
import math
import re
from dataclasses import dataclass, field
from datetime import date, time, timedelta
from decimal import Decimal
from typing import Any

import polars as pl

from flowfile_core.ai import safety, semantic_draft
from flowfile_core.ai.feature_flag import send_data_allowed
from flowfile_core.ai.local_model import code_build, oneshot
from flowfile_core.ai.providers.base import Message
from flowfile_core.assistant import model, render, sandbox, tasks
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
_LIMITS = frozenset({"head", "limit", "tail", "top_k", "bottom_k"})
_UNIQUE_ANY = (
    "`.unique(...)` over some columns keeps any one row of each group, so the row it keeps can change from run to "
    'run. For the top row of each group, sort first, then write keep="first" (or keep="last").'
)
_CUT_UNSAID = (
    "Your code keeps only some rows (`.head`) and then groups them, so the answer covers only those rows. When the "
    "question ranks by a total, group over all the rows; otherwise add a `# Assumes:` line before `answer` that says "
    "which rows the answer covers."
)
_CUT_NUMBER_UNSAID = (
    "Your code keeps only some rows (`.head`) and then groups them, and your `# Assumes:` line holds a number your "
    "code does not use, so it is not shown. Say which rows the answer covers with the numbers your code uses."
)
_FED = "rows_fed"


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
    """One question over checked file paths and readable tables; ``follows`` when it changes an earlier answer."""

    question: str
    files: list[str] = field(default_factory=list)
    tables: list[TableSource] = field(default_factory=list)
    send_values: bool = True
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
class Outcome:
    """What an ask came to, filled in as it goes, so a run stopped by the clock still keeps what it sent."""

    outcome: str | None = None
    reason: str | None = None
    rendered: render.Rendered | None = None
    assumptions: list[str] = field(default_factory=list)
    model_said: str | None = None
    rows: pl.DataFrame | None = None
    truncated: bool = False
    detail: str | None = None
    code: str | None = None
    payload: dict[str, Any] | None = None
    tables: list[dict[str, Any]] = field(default_factory=list)
    follows: str | None = None
    changed: str | None = None
    sent: dict[str, Any] = field(default_factory=lambda: {"calls": [], "sources": [], "joins": 0, "instructions": 0})
    usage: dict[str, int] = field(default_factory=model.new_usage)

    def abstain(self, reason: str, detail: str | None = None) -> Outcome:
        self.outcome, self.reason, self.detail = "abstain", reason, detail
        return self


@functools.cache
def system_prompt() -> str:
    """``prompts/assistant_ask.md`` plus the dialect block Simple build's code mode offers."""
    text = semantic_draft.system_prompt(PROMPT).rstrip()
    return f"{text}\n\n## Available calls\n\n{code_build.render_dialect_block()}\n"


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
    share = request.send_values and send_data_allowed()
    for s in sources:
        probe = await asyncio.to_thread(sandbox.run, f"{IMPORT}\n{s.line}\n", user.id, rows=SAMPLE_ROWS if share else 0)
        if probe.rows is None:
            return o.abstain("timeout" if probe.stopped else "source_unreadable", probe.refusal or probe.error)
        _list_columns(s, probe.rows, withheld, share)
    joins, instructions = await asyncio.to_thread(_semantic_facts, user, sources)
    header = "\n".join([IMPORT, *(s.line for s in sources)])
    block = _data_block(sources)
    o.sent["sources"] = [
        {
            "name": s.var,
            "columns": [name for name, _ in s.columns[:MAX_LISTED_COLUMNS]],
            "rows_sampled": s.sample.height if s.sample is not None else 0,
            "columns_kept_back": len(s.kept),
            "facts": len(s.facts),
        }
        for s in sources
    ]
    o.sent["joins"], o.sent["instructions"] = len(joins), len(instructions)
    kept = [name for s in sources for name in s.kept]
    before = None
    if request.follows is not None:
        before = _without(_earlier_text(request.follows), kept)
        o.sent["follows"] = request.follows.task_id
    messages = [
        Message(role="system", content=system_prompt()),
        Message(
            role="user", content=_user_message(request.question, block, sources, joins, instructions, share, before)
        ),
    ]
    listed = [name for s in sources for name, _ in s.columns]
    failure = "no_code"
    for attempt in range(code_build.REPAIR_ROUNDS + 1):
        o.sent["calls"].append({"kind": "ask" if attempt == 0 else "repair"})
        try:
            content = await model.call(
                provider, messages, surface=SURFACE, max_tokens=MAX_TOKENS, user_id=user.id, usage=o.usage
            )
        except model.ModelUnavailable as exc:
            return o.abstain("model_unavailable", exc.detail)
        o.rows, o.rendered, o.code, o.payload, o.detail, o.assumptions = None, None, None, None, None, []
        code = code_build.extract_code(content)
        if code is None:
            # only an answer object ends the ask; extract_answer returns plain prose as it is
            said = oneshot.extract_answer(content) if "{" in content else None
            if said:
                o.model_said = said[:MODEL_TEXT_CHARS]
                return o.abstain("model_cannot")
            failure, feedback = "no_code", _REPAIR["no_code"]
        else:
            part = code_build.strip_echoed(code, code_build.CanvasContext(block=block))
            failure, feedback = await _try(o, part, header, user.id, listed)
            if failure is None:
                o.outcome, o.reason = "answer", None
                if request.follows is not None and request.follows.lines:
                    o.changed = changes(request.follows.lines, part)
                return o
            if failure in ("no_rows_match", "timeout"):
                # the code ran as asked; a repair could only change the question or run as long again
                return o.abstain(failure, o.detail)
        if attempt < code_build.REPAIR_ROUNDS:
            messages = [
                *messages,
                Message(role="assistant", content=content),
                Message(role="user", content=f"{_without(feedback, kept)}\n{_REWRITE}"),
            ]
    o.outcome, o.reason = ("refused" if failure == "sandbox_refused" else "abstain"), failure
    return o


async def _try(o: Outcome, part: str, header: str, user_id: int, listed: list[str]) -> tuple[str | None, str]:
    """Pre-scan the model's part, run it behind the source lines and render; the reason and feedback when it fails."""
    try:
        code_build.prescan(part, REFUSED_FF_NAMES)
    except code_build.CodeBuildRefusal as refused:
        o.detail = refused.message
        return "sandbox_refused", _failed_at(refused.message, refused.line)
    if not any(isinstance(statement, ast.Assign) for statement in ast.parse(part).body):
        return "no_code", "Your lines assign no frame."
    checked = _checked(part)
    if checked is not None:
        o.detail = checked[0]
        return "code_check", f"Your code was not run; line {checked[1]} of your lines: {checked[0]}"
    script = f"{header}\n{part}"
    offset = header.count("\n") + 1
    result = await asyncio.to_thread(sandbox.run, script, user_id)
    o.code, o.payload, o.assumptions = script, result.flowfile_data, _assumptions(part)
    line = result.line - offset if result.line and result.line > offset else None
    own = [*listed, *_own_names(part)]
    reason, detail, rendered = await asyncio.to_thread(_judge, result, script, user_id)
    o.detail = detail
    if reason == "sandbox_refused":
        return reason, _failed_at(detail, line)
    if reason == "not_built":
        return reason, _failed_at(detail, line) + _join_hint(detail, own)
    if reason == "run_failed":
        return reason, _run_feedback(detail, own)
    if rendered is None:
        return reason, ""
    o.rows, o.truncated, o.rendered = result.rows, result.truncated, rendered
    if reason is None:
        return None, ""
    return reason, _REPAIR.get(reason, _REPAIR["result_not_renderable"])


def _judge(
    result: sandbox.SandboxResult, script: str, user_id: int
) -> tuple[str | None, str | None, render.Rendered | None]:
    """What a sandbox run of ``script`` came to: its reason (``None`` when it answered), the detail kept with it, and
    the rendered sentence once rows were read; counts back a result of nothing in the sandbox."""
    if result.stopped:
        return "timeout", result.refusal, None
    if result.refusal:
        return "sandbox_refused", result.refusal, None
    if result.error:
        return ("not_built" if result.flowfile_data is None else "run_failed"), result.error, None
    if not result.truncated and _nothing_counted(result.rows) and _rows_fed(script, user_id) == 0:
        return "no_rows_match", None, None
    rendered = render.render(result.rows, truncated=result.truncated, node=result.node_id)
    return rendered.reason, None, rendered


def _without(text: str, names: list[str]) -> str:
    """``text`` with every column name kept back replaced, so a build error that lists a table's columns names none."""
    for name in names:
        text = re.sub(rf"(?<!\w){re.escape(name)}(?!\w)", "<kept back>", text)
    return text


def _failed_at(message: str, line: int | None) -> str:
    where = f" at line {line} of your lines" if line else ""
    return f"Your code failed{where}: {message}"


def _run_feedback(error: str, listed: list[str]) -> str:
    """The run error as the model may see it: the Polars exception class and the columns its text names, of those
    listed or named by the model's own lines."""
    import polars.exceptions

    match = _EXCEPTION.match(error)
    kind = match.group(1) if match and isinstance(getattr(polars.exceptions, match.group(1), None), type) else None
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


def _checked(part: str) -> tuple[str, int] | None:
    """What the check before the run refuses, with its line in the model's lines: a ``unique`` over some columns
    that may keep any row, or rows cut by ``head`` and then grouped with no ``# Assumes:`` line."""
    tree = ast.parse(part)
    for node in ast.walk(tree):
        if _method_call(node, "unique") and _over_some_columns(node):
            keep = next((k.value for k in node.keywords if k.arg == "keep"), None)
            if not (isinstance(keep, ast.Constant) and keep.value in ("first", "last")):
                return _UNIQUE_ANY, node.lineno
    cut: set[str] = set()
    for statement in tree.body:
        for node in ast.walk(statement):
            if _method_call(node, "group_by") and _reads_cut_rows(node.func.value, cut) and not _assumptions(part):
                return (_CUT_NUMBER_UNSAID if _ASSUMES.search(part) else _CUT_UNSAID), node.lineno
        if isinstance(statement, ast.Assign) and _reads_cut_rows(statement.value, cut):
            cut |= {t.id for t in statement.targets if isinstance(t, ast.Name)}
    return None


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


def _rows_fed(script: str, user_id: int) -> int | None:
    """How many rows the frame the script's answer last aggregates holds, counted in the sandbox; ``None`` when the
    answer aggregates nothing the script can name or the count does not run."""
    cut = _fed_script(script)
    if cut is None:
        return None
    result = sandbox.run(cut, user_id, rows=1, plan=lambda frame, _schema: frame.select(pl.len().alias("rows")))
    if result.rows is None or result.rows.shape != (1, 1):
        return None
    return int(result.rows.item())


def _fed_script(script: str) -> str | None:
    """The script cut so its last line binds the frame the answer's last ``group_by(...).agg(...)`` reads, following
    the answer back through the names its lines build on."""
    try:
        body = ast.parse(script).body
    except SyntaxError:
        return None
    i: int | None = len(body) - 1
    while i is not None and isinstance(body[i], ast.Assign):
        node = body[i].value
        while isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute):
            if node.func.attr == "agg" and _method_call(node.func.value, "group_by"):
                frame = node.func.value.func.value
                if isinstance(frame, ast.Name):
                    j = _bound_at(body, i, frame.id)
                    return None if j is None else "\n".join(ast.unparse(s) for s in body[: j + 1])
                taken = {n.id for n in ast.walk(ast.parse(script)) if isinstance(n, ast.Name)}
                fed = next(name for n in range(len(taken) + 1) if (name := f"{_FED}_{n}" if n else _FED) not in taken)
                return "\n".join([*(ast.unparse(s) for s in body[:i]), f"{fed} = {ast.unparse(frame)}"])
            node = node.func.value
        i = _bound_at(body, i, node.id) if isinstance(node, ast.Name) else None
    return None


def _bound_at(body: list[ast.stmt], before: int, name: str) -> int | None:
    """The index of the last statement before ``before`` that assigns ``name``."""
    for j in range(before - 1, -1, -1):
        targets = body[j].targets if isinstance(body[j], ast.Assign) else []
        if any(isinstance(t, ast.Name) and t.id == name for t in targets):
            return j
    return None


def sources_of(request: AskRequest) -> list[_Source]:
    """One variable and one source line per file and per table, in that order, as the model reads them."""
    taken: set[str] = set()
    out = []
    for path in request.files:
        stem = re.split(r"[\\/]", path)[-1].rsplit(".", 1)[0]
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


def _semantic_facts(user: Any, sources: list[_Source]) -> tuple[list[str], list[str]]:
    """The accepted facts of the tables asked about: descriptions and roles per source, joins between them, the
    schemas' instructions. A model that cannot be read leaves its facts out."""
    tables = [s for s in sources if s.table is not None and s.table.namespace_id is not None]
    if not tables:
        return [], []
    from flowfile_core.catalog.access import AccessResolver
    from flowfile_core.catalog.semantic.service import SemanticModelService
    from flowfile_core.database.connection import get_db_context

    by_id = {s.table.id: s for s in tables}
    joins: dict[str, str] = {}
    instructions: list[str] = []
    with get_db_context() as db:
        service = SemanticModelService(db, user, AccessResolver(db, user))
        for namespace_id in sorted({s.table.namespace_id for s in tables}):
            try:
                snap, _scope = service.snapshot(namespace_id, accepted_only=True)
            except Exception:  # noqa: BLE001
                logger.warning("assistant ask: the semantic model of namespace %s was not read", namespace_id,
                               exc_info=True)  # fmt: skip
                continue
            for s in tables:
                if s.table.namespace_id == namespace_id:
                    s.facts = _table_facts(s, snap.table(s.table.qualified_name or s.table.name))
            for j in snap.joins:
                left, right = by_id.get(j.from_uid), by_id.get(j.to_uid)
                if left is None or right is None or j.key in joins:
                    continue
                if not set(j.from_columns) <= {n for n, _ in left.columns}:
                    continue
                if not set(j.to_columns) <= {n for n, _ in right.columns}:
                    continue
                pairs = zip(j.from_columns, j.to_columns, strict=False)
                joins[j.key] = " and ".join(f"{left.var}.{a} = {right.var}.{b}" for a, b in pairs)
            told = snap.value("ai_instructions")
            if isinstance(told, str) and told.strip():
                instructions.append(one_line(told, NOTE_CHARS * 5))
    return list(joins.values()), instructions


def _table_facts(s: _Source, table: Any) -> list[str]:
    if table is None:
        return []
    facts = []
    if table.description:
        facts.append(f"{s.var}: {one_line(table.description, NOTE_CHARS)}")
    for name, _ in s.columns[:MAX_LISTED_COLUMNS]:
        column = table.column(name)
        if column is None:
            continue
        said = [one_line(column.value("description"), NOTE_CHARS)] if column.value("description") else []
        if isinstance(column.value("role"), str):
            said.append(f"role: {column.value('role')}")
        if said:
            facts.append(f"{s.var}.{one_line(name, NAME_CHARS)}: {'; '.join(said)}")
    return facts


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
    joins: list[str],
    instructions: list[str],
    share: bool,
    before: str | None = None,
) -> str:
    parts = [f"## Data\n```python\n{block}\n```"]
    about = [*(f for s in sources for f in s.facts), *(f"join: {j}" for j in joins), *instructions]
    if about:
        parts.append("## About the data\n" + "\n".join(f"- {line}" for line in about))
    if share:
        samples = [_sample_text(s) for s in sources if s.sample is not None and s.sample.height]
        if samples:
            parts.append("## Sample rows\n" + "\n".join(samples))
    if before:
        parts.append(before)
    parts.append(f"## Question\n{question}")
    return "\n".join(parts)


def _earlier_text(e: Earlier) -> str:
    """The ``## The answer before`` section: the earlier question, its assumptions and lines, never its result."""
    parts = [
        "## The answer before",
        "The question below follows this earlier one. Your lines replace the earlier lines: write them all again, "
        "changed for the new question, and keep every step the new question does not change.",
        f"Earlier question: {one_line(e.question, 2000)}",
    ]
    if e.assumptions:
        parts.append("Earlier assumptions:\n" + "\n".join(f"- {one_line(a, NOTE_CHARS)}" for a in e.assumptions))
    parts.append(f"Earlier lines:\n```python\n{e.lines}\n```" if e.lines else "The earlier question got no lines.")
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
    "join": "join",
    "select": "columns",
    "with_columns": "computed columns",
    "unique": "duplicate removal",
}
"""The steps :func:`changes` names, by the frame method that makes them."""


def changes(before: str, after: str) -> str:
    """The line a follow-up's card shows, made by code: which steps of the earlier lines the new lines changed."""
    if _statements(before) == _statements(after):
        return "The same steps as the previous answer."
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
    return f"Changed from the previous answer: {', '.join(said) if said else 'the code'}."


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


def _assumptions(part: str) -> list[str]:
    """The ``# Assumes:`` lines of the code, each cut to :data:`NOTE_CHARS`; one holding a number that is not a
    literal of the code is dropped."""
    literals = _literal_numbers(part)
    out = []
    for match in _ASSUMES.finditer(part):
        text = match.group(1).strip()[:NOTE_CHARS]
        if text and all(_number(token) in literals for token in _NUMBER.findall(text)):
            out.append(text)
    return out


def _number(token: str) -> float:
    return float(token.replace(",", ""))


def _literal_numbers(code: str) -> set[float]:
    try:
        tree = ast.parse(code)
    except SyntaxError:
        return set()
    found: set[float] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Constant) and isinstance(node.value, int | float) and not isinstance(node.value, bool):
            found.add(float(node.value))
        elif isinstance(node, ast.Constant) and isinstance(node.value, str):
            found |= {_number(token) for token in _NUMBER.findall(node.value)}
    return found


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
    """Run an answer's kept code again in the sandbox and write the sentence from today's rows; no model is called."""
    result = sandbox.run(code, user_id)
    reason, detail, rendered = _judge(result, code, user_id)
    answered = rendered is not None and rendered.sentence is not None
    outcome = "answer" if answered else "refused" if reason == "sandbox_refused" else "abstain"
    rows = result.rows if rendered is not None else None
    state = {**_state(rendered if answered else None), **tasks.reason_fields(REASONS, reason)}
    tasks.keep_rerun(task_id, outcome=outcome, state=state, result=_result(rows, result.truncated, detail))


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
        "model_said": {"text": o.model_said, "model_written": True} if o.model_said else None,
        **tasks.reason_fields(REASONS, o.reason),
        "tables": o.tables,
        "sent": o.sent,
        "usage": o.usage,
        "follows": o.follows,
        "changed": o.changed if answered else None,
    }
    tasks.finish(
        task_id,
        outcome=o.outcome or "abstain",
        state=state,
        result=_result(o.rows, o.truncated, o.detail),
        code=o.code,
        payload=o.payload,
        tables=o.tables,
    )
