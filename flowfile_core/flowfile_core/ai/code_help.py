"""AI help in a code editor: write or change the code, fix its error, explain it.

One module for every editor that holds code: the Polars Code, SQL Query and Python Script steps, the flow's notebook and
the catalog's notebook (:data:`Place`). The model gets the code on screen, the data that code can use and one section on
what this editor's code must look like (``prompts/code_help_<place>.md``). It answers with a sentence or two and the
whole code of the editor, which :mod:`flowfile_core.ai.code_check` checks; a problem goes back to the model once, and
one that stays is told with the code. Nothing is saved, placed or run here: the browser shows the code as a change the
person keeps or discards.

What goes: names and types of the columns, and, where values may go (:func:`flowfile_core.ai.data_rule.may_send_values`)
and nothing is kept back, some values and what the flow's sources hold. Otherwise the texts, numbers and comments of the
code go as numbered marks (:class:`flowfile_core.ai.data_rule.HiddenLiterals`) that are put back into the answer, and an
error goes as its kind. Must not import ``litellm`` at module load.
"""

from __future__ import annotations

import ast
import asyncio
import functools
import logging
import re
import time
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Literal

from flowfile_core.ai import code_check, data_rule
from flowfile_core.ai.call import ModelUnavailable, ask_model
from flowfile_core.ai.code_check import NOT_CHECKED, Check
from flowfile_core.ai.providers.base import Message, Provider

logger = logging.getLogger(__name__)

SURFACE = "node_code"
TIME_LIMIT_SECONDS = 90.0
CHECK_SECONDS = 15.0
MAX_TOKENS = 4096
OTHER_CELLS_CHARS = 10_000
FACTS_CHARS = 8_000
ERROR_CHARS = 3_000
COLUMNS_SHOWN = 60
SAMPLE_ROWS = 5
MAX_FRAMES = 20
STEP_TYPES: tuple[str, ...] = ("polars_code", "sql_query", "python_script")
_PACKAGES_WORTH_NAMING = frozenset(
    {
        "polars", "numpy", "pandas", "pyarrow", "deltalake", "duckdb", "scipy", "scikit-learn", "statsmodels",
        "xgboost", "lightgbm", "matplotlib", "seaborn", "plotly", "altair", "pillow", "requests", "httpx", "flowfile",
    }
)  # fmt: skip
_PROMPTS = Path(__file__).resolve().parent / "prompts"

Place = Literal["polars_code", "sql_query", "python_script", "flow_notebook", "notebook"]
Action = Literal["write", "fix", "explain"]


@dataclass
class Frame:
    """A table the code can use: its ``name`` in the code, its columns with their types, and a few values by column."""

    name: str
    columns: list[tuple[str, str]] = field(default_factory=list)
    values: dict[str, list[str]] = field(default_factory=dict)
    known: bool = True
    rows_sampled: int = 0


@dataclass
class Asked:
    """One request with what the model may see; built by the ``*_context`` functions, all of which read the flow, the
    catalog or a source, so call them in a thread."""

    place: Place
    action: Action
    prompt: str
    code: str
    error: str = ""
    frames: list[Frame] = field(default_factory=list)
    held: list[Frame] = field(default_factory=list)
    packages: list[str] = field(default_factory=list)
    facts: str = ""
    above: str = ""
    below: str = ""
    tables: str = ""
    kernel: bool = False
    values: bool = False
    kept: frozenset[str] = frozenset()
    names: set[str] = field(default_factory=set)
    offered: list[dict[str, Any]] = field(default_factory=list)
    check: Callable[[str], Check] = lambda _code: NOT_CHECKED

    @property
    def dialect(self) -> str:
        return "sql" if self.place == "sql_query" else "python"


@dataclass
class Answer:
    """What came of it: ``code`` is the whole text for the editor, ``explanation`` the model's sentences; ``reason``
    when there is no code to show (``no_code``, ``unchanged``, or why the model gave nothing)."""

    code: str | None = None
    explanation: str | None = None
    check: Check = NOT_CHECKED
    reason: str | None = None


@functools.cache
def system_prompt(place: Place, kernel: bool = False) -> str:
    """The shared prompt and this editor's section; the flow's notebook also gets the calls its dialect has."""
    parts = [(_PROMPTS / "code_help.md").read_text(encoding="utf-8").rstrip(), "## The editor"]
    parts.append((_PROMPTS / f"code_help_{place}.md").read_text(encoding="utf-8").rstrip())
    if place == "flow_notebook":
        from flowfile_core.ai.local_model import code_build

        calls = code_build.render_dialect_block().replace(code_build.REFUSED_CALLS_LINE, "").rstrip()
        parts += ["## Available calls", calls, 'A Polars code step: .polars_code("output_df = input_df...")']
        if kernel:
            parts.append((_PROMPTS / "code_help_flow_notebook_kernel.md").read_text(encoding="utf-8").rstrip())
    return "\n\n".join(parts) + "\n"


def _shown_columns(frame: Frame, kept: frozenset[str]) -> list[tuple[str, str]]:
    return [(name, dtype) for name, dtype in frame.columns if name not in kept]


def _frame_lines(frame: Frame, kept: frozenset[str], values: bool) -> list[str]:
    """A frame and its columns, each name written as the flow's context writes it (``context.builder``): whole, and
    in quotes when it holds more than plain characters."""
    from flowfile_core.ai.context.builder import (
        INEXACT_NAME_NOTE,
        ColumnSnapshot,
        _sanitize_column_name,
        _shown_column_name,
    )

    if not frame.known:
        return [f"- `{frame.name}`: its columns are not known"]
    columns = _shown_columns(frame, kept)
    lines = [f"- `{frame.name}`"]
    for name, dtype in columns[:COLUMNS_SHOWN]:
        written = _sanitize_column_name(name)
        column = ColumnSnapshot(name=written, data_type=dtype, name_exact=written == name)
        line = f"  - {_shown_column_name(column)} ({dtype})"
        if not column.name_exact:
            line += f" {INEXACT_NAME_NOTE}"
        shown = frame.values.get(name) if values else None
        lines.append(line + (f": such as {', '.join(shown)}" if shown else ""))
    if len(columns) > COLUMNS_SHOWN:
        lines.append(f"  - and {len(columns) - COLUMNS_SHOWN} more columns")
    return lines


def _frames_section(heading: str, frames: Sequence[Frame], kept: frozenset[str], values: bool) -> str:
    from flowfile_core.ai.context.builder import QUOTED_NAMES_NOTE

    lines = [line for frame in frames[:MAX_FRAMES] for line in _frame_lines(frame, kept, values)]
    quoted = any(line.startswith('  - "') for line in lines)
    return "\n".join([heading, *([QUOTED_NAMES_NOTE] if quoted else []), *lines])


def _cut(text: str, limit: int, *, end: bool = False) -> str:
    if len(text) <= limit:
        return text
    return f"...\n{text[-limit:]}" if end else f"{text[:limit]}\n..."


_ASKS: dict[str, str] = {
    "fix": "Fix the error in the code in the editor.",
    "explain": "Explain the code in the editor.",
}


def user_message(asked: Asked, hidden: data_rule.HiddenLiterals | None) -> str:
    """The message with the data, the code around it, the code in the editor and what is asked."""

    def shown(code: str) -> str:
        return hidden.hide(code, asked.dialect) if hidden is not None else code

    fence = "sql" if asked.dialect == "sql" else "python"
    parts: list[str] = []
    if asked.frames:
        heading = "## Inputs" if asked.place in STEP_TYPES else "## Frames of the other cells"
        parts.append(_frames_section(heading, asked.frames, asked.kept, asked.values))
    elif asked.place in STEP_TYPES:
        parts.append("## Inputs\nThis step has no inputs.")
    if asked.held:
        parts.append(_frames_section("## Frames the kernel holds after the last run", asked.held, asked.kept, False))
    if asked.packages:
        parts.append(f"## Packages on the kernel\n{', '.join(asked.packages)}")
    if asked.facts and asked.values:
        parts.append(_cut(asked.facts, FACTS_CHARS))
    if asked.tables:
        parts.append(asked.tables)
    if asked.above:
        parts.append(f"## The cells above\n```{fence}\n{_cut(shown(asked.above), OTHER_CELLS_CHARS, end=True)}\n```")
    if asked.below:
        parts.append(f"## The cells below\n```{fence}\n{_cut(shown(asked.below), OTHER_CELLS_CHARS // 2)}\n```")
    code = shown(asked.code).strip("\n")
    parts.append(f"## The code in the editor\n```{fence}\n{code}\n```" if code else "## The editor is empty")
    if asked.error:
        error = data_rule.error_for_model(_cut(asked.error, ERROR_CHARS, end=True), asked.values, asked.kept)
        parts.append(f"## The error\n{error}")
    request = asked.prompt.strip()
    if asked.action in _ASKS:
        request = f"{_ASKS[asked.action]} {request}".strip()
    parts.append(f"## Request\n{request}")
    return "\n\n".join(parts)


def read_reply(text: str) -> tuple[str, str | None]:
    """The sentences and the code of a reply; ``None`` without a code block. The longest block is the code, and a block
    the reply never closed counts, so a cut-off answer is seen as one that does not parse."""
    from flowfile_core.ai.local_model.code_build import fenced_blocks

    text, blocks = fenced_blocks(text)
    if not blocks:
        return text, None
    code = max(blocks, key=lambda block: len(block.group(2)))
    said = f"{text[: code.start()]}\n{text[code.end() :]}".strip()
    return re.sub(r"\n{3,}", "\n\n", said), code.group(2).strip("\n")


def _same(one: str, other: str) -> bool:
    return [line.rstrip() for line in one.strip().split("\n")] == [line.rstrip() for line in other.strip().split("\n")]


async def _checked(asked: Asked, code: str) -> Check:
    if data_rule.left_hidden(code) and not data_rule.left_hidden(asked.code):
        return Check("problem", "It still holds a mark in the place of a value or a column that was not sent.")
    try:
        return await asyncio.wait_for(asyncio.to_thread(asked.check, code), timeout=CHECK_SECONDS)
    except TimeoutError:
        logger.info("%s: the check of a %s answer took too long", SURFACE, asked.place)
    except Exception:  # noqa: BLE001
        logger.warning("%s: the check of a %s answer failed", SURFACE, asked.place, exc_info=True)
    return NOT_CHECKED


def _repair(check: Check, asked: Asked, hidden: data_rule.HiddenLiterals | None) -> str:
    problem = check.problem or ""
    if hidden is not None:
        problem = data_rule.error_for_model(problem, False) if check.raised else hidden.hide_in(problem)
    where = f" (line {check.line})" if check.line else ""
    return (
        f"That code does not work{where}: {problem}\n"
        "Answer again in the same two parts, with the whole code, and still do all of what was asked. When a part of "
        "it is not possible here, say so in one sentence and send no code block. The person did not see that answer: "
        "do not mention it, or what was wrong with it."
    )


_NO_BLOCK = (
    "There is no code block in that answer. When you can write the code, answer again in the two parts, with the whole "
    "code in one block. When you cannot, say only why not, in one or two sentences."
)


async def help_with_code(
    asked: Asked,
    *,
    provider: Provider,
    user_id: int,
    usage: dict[str, int] | None = None,
    timeout: float = TIME_LIMIT_SECONDS,
) -> Answer:
    """Ask the model and check its code; never raises for what the model does."""
    from flowfile_core.ai.local_model.code_build import is_cut_off

    hides = not asked.values or bool(asked.kept)
    hidden = data_rule.HiddenLiterals(asked.names, asked.kept) if hides else None
    messages = [
        Message(role="system", content=system_prompt(asked.place, asked.kernel)),
        Message(role="user", content=user_message(asked, hidden)),
    ]
    deadline = time.monotonic() + timeout
    best: Answer | None = None
    for attempt in (1, 2):
        try:
            response = await ask_model(
                provider,
                messages,
                surface=SURFACE,
                user_id=user_id,
                usage=usage,
                max_tokens=MAX_TOKENS,
                timeout=max(1.0, deadline - time.monotonic()),
            )
        except ModelUnavailable as exc:
            return best or Answer(reason=exc.reason)
        text = response.content or ""
        said, code = read_reply(text)
        if hidden is not None:
            said = hidden.restore_in(said)
        if asked.action == "explain":
            return Answer(explanation=said or None, reason=None if said else "empty_response")
        if is_cut_off(text) and response.finish_reason != "stop":
            # Half the code would replace all of it.
            return best or Answer(reason="cut_off")
        if code is None or not code.strip():
            # An answer can describe code and leave it out, so one without a block is asked about once.
            if attempt == 1 and said and deadline - time.monotonic() > 5:
                messages += [Message(role="assistant", content=text), Message(role="user", content=_NO_BLOCK)]
                continue
            # A second answer that gives up beats code that is known not to work.
            return Answer(explanation=said or None, reason="no_code" if said else "empty_response")
        if hidden is not None:
            code = hidden.restore(code)
        if _same(code, asked.code):
            return best or Answer(explanation=said or None, reason="unchanged")
        check = await _checked(asked, code)
        best = Answer(code=code, explanation=said or None, check=check)
        if check.state != "problem" or attempt == 2 or deadline - time.monotonic() < 5:
            return best
        messages += [
            Message(role="assistant", content=text),
            Message(role="user", content=_repair(check, asked, hidden)),
        ]
    return best or Answer(reason="empty_response")


def _sample_values(node: Any, columns: Sequence[tuple[str, str]]) -> tuple[dict[str, list[str]], int]:
    """A few values per column from rows already in core's memory, masked as every sample is, and how many rows they
    come from; none without them."""
    from flowfile_core.ai.context.builder import _safe_get_sample_data
    from flowfile_core.ai.context.source_facts import masked_values
    from flowfile_core.flowfile.flow_data_engine.flow_file_column.utils import get_polars_type

    rows = _safe_get_sample_data(node, SAMPLE_ROWS) or []
    found: dict[str, list[str]] = {}
    for name, dtype in columns:
        shown = masked_values((row.get(name) for row in rows), get_polars_type(dtype))
        if shown:
            found[name] = list(dict.fromkeys(shown))
    return found, len(rows) if found else 0


def _output_schema(source: Any, handle: str) -> list[Any] | None:
    """The columns of an output other than a step's first, when the step has told them."""
    known = source._named_schemas.get(handle)
    if known is None and handle in source._named_outputs:
        known = source._named_outputs[handle].schema
    return list(known) if known else None


def _sources_above(nodes: Sequence[Any]) -> list[Any]:
    """The file and catalog reads the steps ``nodes`` get their rows from, themselves included, nearest first."""
    seen: set[int] = set()
    found: list[Any] = []
    waiting = list(nodes)
    while waiting:
        node = waiting.pop(0)
        if node.node_id in seen:
            continue
        seen.add(node.node_id)
        if node.node_type in ("read", "catalog_reader"):
            found.append(node)
        waiting.extend(getattr(node, "all_inputs", None) or [])
    return found


def _facts(sources: Sequence[Any], flow: Any, user_id: int, labels: dict[int, str]) -> str:
    """What the sources hold (:mod:`flowfile_core.ai.context.source_facts`), under the name the code has for each."""
    from flowfile_core.ai import diff_checks
    from flowfile_core.ai.context import source_facts

    found = source_facts.facts_of({node.node_id: node for node in sources}, flow, user_id)
    lines: list[str] = []
    for node in sources:
        if (facts := found.get(node.node_id)) is not None:
            label = labels.get(node.node_id) or f"{diff_checks.source_name(node)}, a source of this flow"
            lines += source_facts.facts_lines(label, facts, values=True)
    if not lines:
        return ""
    return "\n".join(["## What the data holds", "Read from the sources themselves.", *lines])


def input_names(node: Any, place: str) -> list[str]:
    """What the step's code calls each input, in connection order."""
    inputs = list(node.all_inputs)
    if place == "sql_query":
        return [f"input_{number}" for number in range(1, len(inputs) + 1)]
    if place == "polars_code":
        return ["input_df"] if len(inputs) == 1 else [f"input_df_{number}" for number in range(1, len(inputs) + 1)]
    named = [getattr(source.setting_input, "node_reference", None) or f"df_{source.node_id}" for source in inputs]
    return [str(name) for name in named]


def step_context(
    asked: Asked,
    *,
    flow: Any,
    node: Any,
    user_id: int,
    cells: Sequence[tuple[str, str]] = (),
    cell_id: str | None = None,
    held: Sequence[Frame] = (),
) -> Asked:
    """The inputs of a code step with their columns, and the check of its code. ``cells`` are a Python Script step's,
    the one being written under ``cell_id``, and ``held`` the frames its kernel holds."""
    from flowfile_core.ai.tools.predictor import _resolve_upstream_schemas
    from flowfile_core.flowfile.flow_node.multi_output import DEFAULT_OUTPUT_HANDLE

    inputs = list(node.all_inputs)
    schemas, _ = _resolve_upstream_schemas(flow, [source.node_id for source in inputs])
    for source, handle in node._incoming_edges():
        if handle != DEFAULT_OUTPUT_HANDLE:
            # The schema found by step is its first output's.
            schemas[source.node_id] = _output_schema(source, handle)
    sees = asked.values and not asked.kept
    labels: dict[int, str] = {}
    for name, source in zip(input_names(node, asked.place), inputs, strict=True):
        schema = schemas.get(source.node_id)
        columns = [(column.column_name, column.data_type) for column in schema or []]
        values, rows = _sample_values(source, columns) if sees else ({}, 0)
        asked.frames.append(Frame(name, columns, values, known=bool(schema), rows_sampled=rows))
        asked.names.update([name, *(column for column, _ in columns)])
        labels[source.node_id] = f"`{name}`"
    if sees:
        asked.facts = _facts(_sources_above(inputs), flow, user_id, labels)
    asked.above, asked.below = _around(cells, cell_id)
    asked.held = list(held)
    asked.names.update(name for frame in held for name in (frame.name, *(column for column, _ in frame.columns)))
    if asked.place == "python_script":
        names = [frame.name for frame in asked.frames]
        asked.check = lambda code: code_check.check_kernel_code(code, names)
    else:
        ordered = {source.node_id: list(schemas.get(source.node_id) or []) for source in inputs}
        asked.check = lambda code: code_check.check_step(
            asked.place, code, flow=flow, node_id=node.node_id, inputs=[s.node_id for s in inputs], schemas=ordered
        )
    return asked


def kernel_packages(kernel_id: str | None, user_id: int) -> list[str]:
    """The packages of the person's own kernel by name, but for the ones every kernel needs for itself; empty when
    they are not known."""
    from flowfile_core.kernel import get_kernel_manager_if_initialized
    from flowfile_core.kernel.matching import kernel_provides

    manager = get_kernel_manager_if_initialized() if kernel_id else None
    kernel = manager.get_kernel_sync(kernel_id) if manager is not None else None
    if kernel is None or manager.get_kernel_owner(kernel_id) != user_id:
        return []
    provided, opaque = kernel_provides(kernel)
    return [] if opaque else sorted(set(provided) & _PACKAGES_WORTH_NAMING | {p.split("[")[0] for p in kernel.packages})


def _around(cells: Sequence[tuple[str, str]], cell_id: str | None) -> tuple[str, str]:
    """The code of the cells above and below the one being written."""
    index = next((i for i, (known, _) in enumerate(cells) if known == cell_id), len(cells))
    above = "\n\n".join(code.strip("\n") for _, code in cells[:index] if code.strip())
    below = "\n\n".join(code.strip("\n") for _, code in cells[index + 1 :] if code.strip())
    return above, below


def _menu(asked: Asked, db: Any, user: Any, *, flow_id: int, table_ids: Sequence[int], call: str) -> Any:
    """The catalog tables that fit the request as calls the cell can use; the entries, for the checks and the record."""
    from flowfile_core.ai.agents.one_call import offered_reads
    from flowfile_core.ai.context.catalog import agent_menu

    menu = agent_menu(
        db,
        user,
        asked.prompt,
        flow_id=flow_id,
        kept=sorted(asked.kept),
        table_ids=table_ids,
        send_values=asked.values,
        named_only=bool(asked.above or asked.code.strip()),
    )
    text, offered = offered_reads(menu.tables, include_samples=asked.values)
    if text:
        asked.names.update(table["name"] for table in menu.tables)
        asked.names.update(table["schema"] for table in menu.tables if table.get("schema"))
        lines = text.split("\n")[2:]
        if call != "ff":
            lines = [_READ_CALL.sub(r"flowfile_ctx.read_catalog_table(\1, schema=\2)", line) for line in lines]
        asked.tables = "\n".join(["## Catalog tables", _TABLES_INTRO, *lines])
        asked.offered = [table for table in menu.tables if table.get("schema")]
    return SimpleNamespace(tables=menu.tables, offered=offered)


_READ_CALL = re.compile(r"ff\.read_catalog_table\((\"(?:[^\"\\]|\\.)*\"), namespace_full_name=(\"(?:[^\"\\]|\\.)*\")\)")
_TABLES_INTRO = "Tables of the catalog that may fit. Read one only when the request needs it."


def flow_notebook_context(
    asked: Asked,
    *,
    flow: Any,
    user: Any,
    db: Any,
    cells: Sequence[tuple[str, str]],
    cell_id: str,
) -> Asked:
    """The other cells of the flow's notebook, each frame of the canvas with its columns, the tables that may be read
    and the check through the notebook's interpreter."""
    from flowfile_core.ai.agents.one_call import _catalog_read_calls
    from flowfile_core.ai.local_model.code_build import _statement_key
    from flowfile_core.notebook.push import node_schemas
    from flowfile_core.notebook.render import render

    rendering = render(flow)
    asked.above, asked.below = _around(cells, cell_id)
    sees = asked.values and not asked.kept
    generated = {cell.cell_id: cell for cell in rendering.cells}
    labels: dict[int, str] = {}
    canvas: list[Any] = []
    keys: set[str] = set()
    reached = False
    for known, code in cells:
        reached = reached or known == cell_id
        try:
            tree = ast.parse(code)
        except SyntaxError:
            continue
        keys.update(_statement_key(call) for call in _catalog_read_calls(tree))
        cell = generated.get(known)
        if known == cell_id or cell is None or not cell.node_ids or cell.code != code:
            continue
        node = flow.get_node(cell.node_ids[-1])
        assigned = [
            target.id
            for s in tree.body
            if isinstance(s, ast.Assign)
            for target in s.targets
            if isinstance(target, ast.Name)
        ]
        if node is None or not assigned:
            continue
        columns = [(c["name"], c["data_type"]) for c in (node_schemas(node).get("output-0") or [])]
        asked.names.update(column for column, _ in columns)
        if reached:
            continue  # a cell runs before the ones below it, so their frames are not there yet
        values, rows = _sample_values(node, columns) if sees else ({}, 0)
        asked.frames.append(Frame(assigned[-1], columns, values, known=bool(columns), rows_sampled=rows))
        canvas.append(node)
        if len(cell.node_ids) == 1:
            labels[node.node_id] = f"`{assigned[-1]}`"
    if sees:
        asked.facts = _facts(_sources_above(canvas), flow, user.id, labels)
    menu = _menu(asked, db, user, flow_id=flow.flow_id, table_ids=(), call="ff")
    reads = SimpleNamespace(catalog_reads=keys, offered=menu.offered)
    asked.check = lambda code: code_check.check_cell(
        code,
        before=asked.code,
        cells=cells,
        cell_id=cell_id,
        flow=flow,
        user_id=user.id,
        rendering=rendering,
        kernel=asked.kernel,
        reads=reads,
    )
    return asked


def notebook_context(
    asked: Asked,
    *,
    user: Any,
    db: Any,
    cells: Sequence[tuple[str, str]],
    cell_id: str,
    frames: Sequence[Frame],
    table_ids: Sequence[int],
) -> Asked:
    """The other cells of a catalog notebook, the frames its kernel holds and the tables it reads or may read."""
    asked.above, asked.below = _around(cells, cell_id)
    asked.frames = list(frames)
    for frame in frames:
        asked.names.update([frame.name, *(column for column, _ in frame.columns)])
    _menu(asked, db, user, flow_id=0, table_ids=table_ids, call="flowfile_ctx")
    asked.check = code_check.check_kernel_code
    return asked


__all__ = [
    "Answer",
    "Asked",
    "Frame",
    "STEP_TYPES",
    "SURFACE",
    "flow_notebook_context",
    "help_with_code",
    "notebook_context",
    "read_reply",
    "step_context",
    "system_prompt",
    "user_message",
]
