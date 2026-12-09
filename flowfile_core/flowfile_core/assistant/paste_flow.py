"""Paste SQL or Python, get a flow: the model rewrites the paste as FlowFrame code, and Simple build's code mode turns
the code into a staged change without running it.

:func:`run` does one paste, as a ``paste_flow`` task:

1. The model gets the paste as the user turn, with ``prompts/assistant_paste.md`` and the code-build dialect block, and
   never the canvas, so the staged nodes stand beside what the flow already holds.
2. The script passes Simple build's gates: the ``ast`` pre-scan, the notebook's clean run and the spec. Unlike Simple
   build, a step no node expresses may be a Polars Code or a SQL Query node; each first passes the checks the staged
   planner puts it through (network egress, and the Polars Code sandbox check). Everything else is refused as Simple
   build refuses it: writers, stored connections and catalog tables, Python Script, ``collect``.
3. ``oneshot._build_simple_diff`` registers the change with the caller as its owner, and a person accepts or rejects
   it in the diff preview. A refusal at any gate goes back to the model in one repair round.

Every model call goes through :func:`model.call`, under the surface ``assistant_paste``, and the whole paste runs under
the assistant's wall clock (:func:`model.wall_seconds`); a paste that outlasts it abstains with ``timeout``.

The reply lists in plain words each part the model left out (its ``# not translated:`` lines), each node staged as
code and each step dropped. A row count written as ``ff.len()`` inside ``.agg(...)``, which the frame would stage as
the first value of a column named after the count, is taken out of the script first and listed the same way. The
task's outcome is ``proposed`` with the diff's id, or ``abstain`` with the reason.
"""

from __future__ import annotations

import ast
import asyncio
import functools
import logging
import re
from dataclasses import dataclass, field
from typing import Any

from flowfile_core.ai import safety, semantic_draft
from flowfile_core.ai.local_model import code_build, oneshot
from flowfile_core.ai.providers.base import Message
from flowfile_core.assistant import ask, model, tasks
from flowfile_core.flowfile.flow_data_engine.polars_code_parser import polars_code_parser

logger = logging.getLogger(__name__)

KIND = "paste_flow"
PROMPT = "assistant_paste"
SURFACE = "assistant_paste"
MAX_CHARS = 20_000
MAX_TOKENS = 2000
MAX_LISTED = 20
LINE_CHARS = 200
STEP_CHARS = 80
QUESTION_CHARS = 120
NEXT_STEP = "Review the staged change, then accept or reject it."

REFUSED_FF_NAMES: dict[str, str] = {
    name: reason for name, reason in code_build.REFUSED_FF_NAMES.items() if name not in ("polars_code", "sql")
}
"""Simple build's ``ff.<name>`` refusals, with ``ff.polars_code`` and ``ff.sql`` let through."""

REFUSED_METHODS: dict[str, str] = {
    name: reason for name, reason in code_build.REFUSED_METHODS.items() if name not in code_build.CODE_NODE_METHODS
}
"""Simple build's method refusals, with the methods that place a Polars Code or SQL Query node let through."""

REASONS: dict[str, tuple[str, str]] = {
    "model_unavailable": ask.REASONS["model_unavailable"],
    "no_code": (
        "The assistant wrote no flow for this paste.",
        "Paste the query or the script again, or a smaller part of it.",
    ),
    "not_built": (
        "The assistant could not turn this paste into nodes.",
        "Paste a smaller part, or build the step it names by hand.",
    ),
    "timeout": ("The assistant took too long and was stopped.", "Paste a smaller part, or paste it again."),
}
"""Each reason's message and next step, as the person reads them."""

_CODE_STEPS_LINE = (
    'Code steps, only for a step no call above expresses: .polars_code("output_df = input_df...") and '
    '.sql("SELECT ... FROM self"). Nothing else exists. ff.concat, collect(), write_*, sink_* and database, catalog '
    "or cloud readers are refused."
)
_NOT_TRANSLATED_RE = re.compile(r"^\s*#\s*not translated:\s*(.+?)\s*$", re.IGNORECASE | re.MULTILINE)
_CODE_FIELDS = {"polars_code": ("polars_code_input", "polars_code"), "sql_query": ("sql_query_input", "sql_code")}
_NODE_NAMES = {"polars_code": "a Polars Code node", "sql_query": "a SQL Query node"}
_NEEDS_KERNEL = "; this needs a kernel"
_ROW_COUNT_REFUSAL = (
    "ff.len() inside .agg(...) is no count Flowfile can stage; count a column instead, for example "
    'ff.col("order_id").count().alias("orders")'
)
_COUNT_IT = "count a column for it in the group by on the canvas"


@functools.cache
def system_prompt() -> str:
    """``prompts/assistant_paste.md`` plus the code-build dialect block, its last line naming the code steps."""
    text = semantic_draft.system_prompt(PROMPT).rstrip()
    block = code_build.render_dialect_block().replace(code_build.REFUSED_CALLS_LINE, _CODE_STEPS_LINE)
    return f"{text}\n\n## Available calls\n\n{block}\n"


def question(text: str) -> str:
    """How the task names the request in "My answers": the paste's first line, cut."""
    first = next((line.strip() for line in text.splitlines() if line.strip()), "")
    return f"Make a flow from: {first[:QUESTION_CHARS]}"


@dataclass
class Staged:
    """What one paste came to: the change ``_build_simple_diff`` registered, or why there is none."""

    built: dict[str, Any] | None = None
    reason: str | None = None
    detail: str | None = None
    code: str | None = None
    not_translated: list[str] = field(default_factory=list)
    usage: dict[str, int] = field(default_factory=model.new_usage)


async def run(task_id: int, provider: Any, text: str, *, flow: Any, user_id: int) -> Staged:
    """Stage ``text`` on ``flow`` as the task ``task_id`` under the wall clock and keep what it came to on the task."""
    await asyncio.to_thread(tasks.start, task_id)
    staged = Staged()
    work = stage(provider, text, flow=flow, user_id=user_id, staged=staged)
    try:
        await asyncio.wait_for(work, model.wall_seconds(provider))
    except TimeoutError:
        staged.built, staged.reason, staged.detail = None, "timeout", None
    await asyncio.to_thread(_keep, task_id, staged, flow.flow_id)
    return staged


async def stage(provider: Any, text: str, *, flow: Any, user_id: int, staged: Staged | None = None) -> Staged:
    """The model's script for ``text`` through the gates, with one repair round; nothing is applied. ``staged`` is
    filled in as it goes, so a paste stopped by the clock still keeps its usage."""
    staged = staged or Staged()
    messages = [Message(role="system", content=system_prompt()), Message(role="user", content=text)]
    for attempt in range(code_build.REPAIR_ROUNDS + 1):
        try:
            content = await model.call(
                provider, messages, surface=SURFACE, max_tokens=MAX_TOKENS, user_id=user_id, usage=staged.usage
            )
        except model.ModelUnavailable as exc:
            staged.reason, staged.detail = "model_unavailable", exc.detail
            return staged
        code = code_build.extract_code(content)
        if code is None:
            staged.reason = "no_code"
            refusal = code_build.CodeBuildRefusal("the reply held no ```python block with the script")
        else:
            staged.code = code = code_build.ensure_import(code)
            try:
                staged.code = code = _without_row_counts(code)
                staged.built = await asyncio.to_thread(_build, code, flow=flow, user_id=user_id)
            except code_build.CodeBuildRefusal as exc:
                staged.reason, refusal = "not_built", exc
            else:
                staged.reason, staged.detail = None, None
                staged.not_translated = _listed(code, staged.built)
                return staged
        staged.detail = f"Line {refusal.line}: {refusal.message}" if refusal.line else refusal.message
        logger.info("assistant paste_flow attempt %d refused: %s", attempt + 1, staged.detail)
        if attempt < code_build.REPAIR_ROUNDS:
            where = f"at line {refusal.line}" if refusal.line else "and could not be placed"
            messages = [
                *messages,
                Message(role="assistant", content=content),
                Message(
                    role="user",
                    content=f"Your script failed {where}: {refusal.message}\n"
                    "Rewrite the whole script and fix this. Keep the same steps. Output only one ```python block.",
                ),
            ]
    return staged


def _build(code: str, *, flow: Any, user_id: int) -> dict[str, Any]:
    """Simple build's gates on the script, code nodes let through once checked, then the diff; raises
    :class:`code_build.CodeBuildRefusal` at the first failure."""
    code_build.prescan(code, REFUSED_FF_NAMES, REFUSED_METHODS)
    ceiling = int(getattr(flow, "node_id_ceiling", 0) or 0)
    result = code_build.interpret_script(code, user_id=user_id, flow_id=flow.flow_id, ceiling=ceiling)
    if result.error is not None:
        raise code_build.CodeBuildRefusal(result.error.strip().replace(_NEEDS_KERNEL, ""), result.line)
    spec = code_build.spec_from_flowfile_data(result.flowfile_data, allowed=code_build.CODE_NODE_TYPES)
    for node in spec["nodes"]:
        _check_code(node["type"], node["settings"])
    try:
        return oneshot._build_simple_diff(
            flow=flow,
            flow_id=flow.flow_id,
            spec=spec,
            rationale="Rewritten from a pasted query or script",
            user_id=user_id,
            allowed=code_build.CODE_NODE_TYPES,
            surface=KIND,
        )
    except oneshot.OneShotError as exc:
        raise code_build.CodeBuildRefusal(str(exc)) from exc


def _is_row_count(node: ast.AST) -> bool:
    """``ff.len()``, alone or named with ``.alias(...)``."""
    if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute) and node.func.attr == "alias":
        node = node.func.value
    return (
        isinstance(node, ast.Call)
        and not node.args
        and not node.keywords
        and isinstance(node.func, ast.Attribute)
        and node.func.attr == "len"
        and isinstance(node.func.value, ast.Name)
        and node.func.value.id == "ff"
    )


def _row_count_line(item: ast.AST) -> str:
    name = getattr(item.args[0], "value", None) if isinstance(item, ast.Call) and item.args else None
    if isinstance(name, str) and name.split():
        return f'# not translated: the row count "{" ".join(name.split())[:STEP_CHARS]}"; {_COUNT_IT}'
    return f"# not translated: a row count; {_COUNT_IT}"


def _without_row_counts(code: str) -> str:
    """``code`` with each row count ``ff.len()`` taken out of its ``.agg(...)`` and named on a ``# not translated:``
    line: the frame stages one as the first value of a column named after the count, which no input has. Raises
    :class:`code_build.CodeBuildRefusal` when the count is all the call aggregates."""
    try:
        tree = ast.parse(code)
    except SyntaxError:
        return code
    lines = code.split("\n")

    def offset(lineno: int, col: int) -> int:
        return sum(len(line) + 1 for line in lines[: lineno - 1]) + len(lines[lineno - 1].encode()[:col].decode())

    edits: list[tuple[int, int, str]] = []
    notes: list[str] = []
    for call in ast.walk(tree):
        if not (isinstance(call, ast.Call) and isinstance(call.func, ast.Attribute) and call.func.attr == "agg"):
            continue
        listed = len(call.args) == 1 and not call.keywords and isinstance(call.args[0], ast.List | ast.Tuple)
        items = list(call.args[0].elts) if listed else [*call.args, *call.keywords]
        counts = [item for item in items if _is_row_count(item)]
        if not counts:
            continue
        if len(counts) == len(items):
            raise code_build.CodeBuildRefusal(_ROW_COUNT_REFUSAL, call.lineno)
        kept = ", ".join(ast.get_source_segment(code, item) or "" for item in items if item not in counts)
        first, last = (call.args[0], call.args[0]) if listed else (items[0], items[-1])
        start, end = offset(first.lineno, first.col_offset), offset(last.end_lineno, last.end_col_offset)
        edits.append((start, end, f"[{kept}]" if listed else kept))
        notes.extend(_row_count_line(item) for item in counts)
    for start, end, text in sorted(edits, reverse=True):
        code = code[:start] + text + code[end:]
    return code.rstrip("\n") + "\n" + "\n".join(notes) + "\n" if notes else code


def _code_of(node_type: str, settings: dict[str, Any]) -> str | None:
    path = _CODE_FIELDS.get(node_type)
    if path is None:
        return None
    text = (settings.get(path[0]) or {}).get(path[1])
    return text if isinstance(text, str) else None


def _step(text: str) -> str:
    last = next((line.strip() for line in reversed(text.splitlines()) if line.strip()), "")
    return last if len(last) <= STEP_CHARS else f"{last[: STEP_CHARS - 1]}…"


def _check_code(node_type: str, settings: dict[str, Any]) -> None:
    """The staged planner's checks on a Polars Code or SQL Query node: no network egress, and Polars code the
    sandbox would run."""
    text = _code_of(node_type, settings)
    if text is None:
        return
    egress = safety.detect_network_egress(text)
    if egress:
        raise code_build.CodeBuildRefusal(
            f'the step "{_step(text)}" reaches the network ({", ".join(egress)}); write it without that'
        )
    if node_type == "polars_code":
        try:
            polars_code_parser.validate_code(text)
        except ValueError as exc:
            raise code_build.CodeBuildRefusal(f'the Polars code "{_step(text)}" is refused: {exc}') from None


def _listed(code: str, built: dict[str, Any]) -> list[str]:
    """What the reply lists: the model's ``# not translated:`` lines, each node staged as code, each step dropped."""
    lines = [match.group(1)[:LINE_CHARS] for match in _NOT_TRANSLATED_RE.finditer(code)]
    for addition in (built.get("diff_payload") or {}).get("additions") or []:
        node_type = addition.get("node_type")
        text = _code_of(node_type, addition.get("settings") or {})
        if text is not None:
            lines.append(f'"{_step(text)}" has no node of its own, so it is staged as {_NODE_NAMES[node_type]}.')
    lines.extend(f"Left out: {warning}" for warning in built.get("warnings") or [])
    return lines[:MAX_LISTED]


def _keep(task_id: int, staged: Staged, flow_id: int) -> None:
    state: dict[str, Any] = {"flow_id": flow_id, "code": staged.code, "usage": staged.usage}
    if staged.built is not None:
        count = int(staged.built.get("op_count") or 0)
        state.update(
            diff_id=staged.built.get("diff_id"),
            nodes=count,
            message=f"Staged {count} node{'s' if count != 1 else ''} for review.",
            next_step=NEXT_STEP,
            not_translated=staged.not_translated,
        )
        tasks.finish(task_id, outcome="proposed", state=state, result=None)
        return
    state.update(tasks.reason_fields(REASONS, staged.reason or "not_built"))
    result = {"detail": staged.detail} if staged.detail else None
    tasks.finish(task_id, outcome="abstain", state=state, result=result)
