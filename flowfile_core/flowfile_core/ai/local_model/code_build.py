"""Simple build in ``code`` mode: the model writes FlowFrame code and core turns it into nodes without running it.

The model answers a plain-English request with one ```python block in the dialect the canvas notebook renders
(``import flowfile as ff``, one assignment per step; ``prompts/code_build.md``). LLMs have seen far more Polars-shaped
code than Flowfile's settings JSON, so the script comes back faster and better structured than the ``{nodes, edges}``
object the JSON modes ask for, and it is the same language the user sees in the Notebook pane.

Nothing the model writes ever executes in core. The script passes three gates, in order:

1. :func:`prescan`, ``ast`` only: it refuses a ``def``, ``lambda``, a loop, a comprehension, an import other than
   ``flowfile`` / ``polars`` / ``datetime``, a bare function call, a dunder or private name, and every call that would
   reach a stored resource (``ff.read_database``, catalog and cloud readers), write data (``write_*``, ``sink_*``),
   place code that runs (``polars_code``, ``sql``, ``PythonScript``) or run the flow (``collect``). This is what keeps
   ``POST /ai/generate`` JWT-only in every mode: nothing the pre-scan lets through reaches a stored resource.
   The canvas's own rendered cells are not scanned, so where sharing is enabled a canvas holding a node that reaches
   a stored resource other than a catalog table (:data:`STORED_RESOURCE_NODE_TYPES` less
   :data:`READ_AS_THE_PERSON`, a custom node) gets no context at all (:func:`canvas_context`) and the build starts
   from scratch. The pre-scan lets file reads through: the interpreter
   opens a file the script names to learn its columns only when the person may read it, by the workspace check a
   read node makes (``flowfile_frame.native._canvas_probe``).
2. The notebook's clean run (:func:`~flowfile_core.notebook.bridge.get_clean_runner`): the installed
   :class:`~flowfile_core.notebook.runner.NotebookRunner` interprets the cell through
   :mod:`flowfile_core.notebook.allowlist` and builds the nodes in frame build mode, executing none of them.
3. :func:`spec_from_flowfile_data`: the clean run's save-format payload becomes the ``{nodes, edges}`` spec
   :func:`~flowfile_core.ai.local_model.oneshot._build_simple_diff` already consumes, after refusing any node that
   would carry executable text or reach a stored resource (:func:`refused_node_type`, which reads the node
   policy). Writers are dropped there as in every other mode.

A failure at any gate names a line when it has one. The model gets exactly one repair round
(:data:`REPAIR_ROUNDS`), so a small model cannot loop; a second failure is a :class:`CodeBuildError` with the line and
the code, which the route answers as a 422 the chat renders with the offending line.
"""

from __future__ import annotations

import ast
import asyncio
import copy
import functools
import logging
import os
import re
from collections.abc import Callable, Collection, Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from flowfile_core.ai import data_rule, node_policy
from flowfile_core.ai.call import ask_model
from flowfile_core.ai.providers.base import Message, Provider
from flowfile_core.auth import sharing
from flowfile_core.notebook import allowlist, reconcile
from flowfile_core.notebook.bridge import CleanRunRequest, CleanRunResult, get_clean_runner

logger = logging.getLogger(__name__)

SURFACE = "code_build"
REPAIR_ROUNDS = 1
BUILD_CELL = "build"
CONTEXT_CHAR_BUDGET = 6000
_COLUMN_HINT_CAP = 12
_PROMPT_PATH = Path(__file__).resolve().parent.parent / "prompts" / "code_build.md"
_THINK_RE = re.compile(r"<think>.*?</think>", re.DOTALL)
_FENCE_RE = re.compile(r"```[ \t]*([A-Za-z0-9_+-]*)[^\n]*\n(.*?)```", re.DOTALL)
_OPEN_FENCE_RE = re.compile(r"```[ \t]*([A-Za-z0-9_+-]*)[^\n]*\n([^`]*)\Z", re.DOTALL)
_DAMAGED_FENCE_RE = re.compile(
    r"```[ \t]*([A-Za-z0-9_+-]*)[^\n]*\n((?:(?!```).)*?)\n[ \t]*`{1,2}(?!`)[^\n]*\s*\Z", re.DOTALL
)
_IMPORT_RE = re.compile(r"^\s*import flowfile\b", re.MULTILINE)
_FLOWFILE_IMPORT = "import flowfile as ff"
_NEEDS_KERNEL = "; this needs a kernel"

_STORED_SOURCE = (
    "read_database", "read_kafka", "read_api", "read_from_cloud_storage", "read_catalog_table", "read_catalog_sql",
    "list_files",
)  # fmt: skip
_WRITERS = ("write_catalog_table", "write_database", "write_to_cloud_storage")
_RUNS_CODE = ("polars_code", "sql", "PythonScript", "python_script")
_NOT_IN_SIMPLE_BUILD = (
    "RunFlow", "flow_ref", "FlowInput", "canvas_node", "custom_nodes", "Gate", "Parameter", "add_flow_parameter",
    "concat", "FuzzyMapping",
)  # fmt: skip

_STORED_REASON = "reads a stored connection or catalog table; Simple build reads files and inline data only"
_WRITES_REASON = "writes data; Simple build never writes, attach the destination after inserting"
_RUNS_CODE_REASON = "places code that would run; write the step with the listed methods instead"
_UNAVAILABLE_REASON = "is not available in Simple build"
_POLARS_CODE_REASON = "becomes a Polars Code node, which Simple build does not place; use the listed methods"

REFUSED_FF_NAMES: dict[str, str] = {
    **{name: _STORED_REASON for name in _STORED_SOURCE},
    **{name: _WRITES_REASON for name in _WRITERS},
    **{name: _RUNS_CODE_REASON for name in _RUNS_CODE},
    **{name: _UNAVAILABLE_REASON for name in _NOT_IN_SIMPLE_BUILD},
}
"""``ff.<name>`` the pre-scan refuses, with the reason the model is told."""

_FRAME_WRITERS = (
    "write_csv", "write_excel", "write_parquet", "to_flow_output",
    *(name for name in allowlist.INPUT_ONLY["FlowFrame"] if name.startswith(("write_", "sink_"))),
)  # fmt: skip
_FRAME_CODE_NODES = ("polars_code", "sql")
_FRAME_OTHER = ("apply_model", "train_model", "evaluate_model", "fuzzy_join", "wait_for", "solve_graph")
_FRAME_PURE = tuple(
    name
    for name in allowlist.INPUT_ONLY["FlowFrame"]
    if not name.startswith(("write_", "sink_"))
    and name not in _FRAME_CODE_NODES
    and name not in allowlist.ALLOWLIST["Expr"]
)
"""Frame methods that fall back to a Polars Code node and share no name with an expression method (``count``,
``sum``, ``cast`` stay: the pre-scan sees names, not receivers; the node-type net below catches those)."""

REFUSED_METHODS: dict[str, str] = {
    "collect": "runs the flow; Simple build only describes it",
    **{name: _WRITES_REASON for name in _FRAME_WRITERS},
    **{name: _RUNS_CODE_REASON for name in _FRAME_CODE_NODES},
    **{name: _UNAVAILABLE_REASON for name in _FRAME_OTHER},
    **{name: _POLARS_CODE_REASON for name in _FRAME_PURE},
}
"""Method names the pre-scan refuses on any receiver, with the reason the model is told."""

CODE_NODE_METHODS: frozenset[str] = frozenset((*_FRAME_CODE_NODES, *_FRAME_PURE))
"""Frame methods that place a Polars Code or SQL Query node, which Simple build refuses."""

CODE_NODE_TYPES: frozenset[str] = node_policy.PASTED_CODE_TYPES
"""The code nodes paste lets through, as the node policy names them; what a caller passes as ``allowed``."""


def refused_node_type(node_type: str, settings: Any = None) -> bool:
    """Whether Simple build refuses a node a clean run produced: the node policy's rule for code mode
    (:func:`~flowfile_core.ai.node_policy.refused_by_code_build`: writers, code nodes, ``run_flow``, custom and
    internal types such as ``polars_lazy_frame``, and readers of a stored resource). The pre-scan catches the direct
    routes; this is the second net, for a frame method that falls back to a Polars Code node."""
    return node_policy.refused_by_code_build(node_type, settings)


STORED_RESOURCE_NODE_TYPES: frozenset[str] = frozenset(
    {
        "database_reader", "database_writer", "cloud_storage_reader", "cloud_storage_writer", "catalog_reader",
        "catalog_writer", "kafka_source", "rest_api_reader", "google_analytics_reader", "external_source", "run_flow",
        "apply_model", "list_files",
    }
)  # fmt: skip
"""Live node types whose rendered cell reaches a stored resource when the clean run rebuilds it."""

READ_AS_THE_PERSON: frozenset[str] = frozenset({"catalog_reader"})
"""Those whose cell the clean run rebuilds as the caller, reading only what they may use: a Read from Catalog step
(``_resolve_catalog_table_info``'s ``authorized``). With sharing enabled a canvas holding any other gets no context."""

_ALLOWED_IMPORTS = frozenset((module, alias) for (module, alias), kind in allowlist.IMPORTS.items() if kind != "inert")
_IDENTITY_KEYS = frozenset(
    {"flow_id", "node_id", "pos_x", "pos_y", "is_setup", "user_id", "depending_on_id", "depending_on_ids"}
)
_REFUSED_EXPRESSIONS = (
    ast.Lambda, ast.ListComp, ast.SetComp, ast.DictComp, ast.GeneratorExp, ast.Await, ast.Yield, ast.YieldFrom,
    ast.NamedExpr,
)  # fmt: skip

_ADVERTISED_FF = ("read_csv", "read_excel", "scan_parquet", "from_raw_data", "col", "lit", "len", "when")
_ADVERTISED_DTYPES = ("Int64", "Float64", "String", "Boolean", "Date", "Datetime")
_FRAME_SIGNATURES: dict[str, str] = {
    "filter": 'filter(ff.col("a") > 1)',
    "select": 'select(["a", "b"])',
    "rename": 'rename({"old": "new"})',
    "drop": 'drop(["a"])',
    "with_columns": 'with_columns(<expr>.alias("name"), ...)',
    "group_by": 'group_by(["a"]).agg(<expr>.sum().alias("name"), ...)',
    "sort": 'sort(["a"], descending=[True])',
    "unique": 'unique(["a"])',
    "head": "head(n)",
    "sample": "sample(n)",
    "join": 'join(other, left_on="a", right_on="b", how="left")',
    "pivot": 'pivot(on="col", index=["a"], values="v", aggregate_function="sum")',
    "unpivot": 'unpivot(on=["jan", "feb"], index=["region"])',
    "text_to_rows": 'text_to_rows("col", delimiter=",")',
    "with_row_index": 'with_row_index("id")',
    "data_cleansing": (
        'data_cleansing(["a"], trim_whitespace=True, replace_nulls_with_blank=False, replace_nulls_with_zero=False)'
    ),
}
_ADVERTISED_EXPR = (
    "alias", "cast", "is_in", "is_null", "is_not_null", "fill_null", "round", "sum", "mean", "min", "max", "count",
    "n_unique", "first", "last", "median", "std", "abs", "floor", "ceil",
)  # fmt: skip
_ADVERTISED_STR = ("to_uppercase", "to_lowercase", "to_titlecase", "len_chars", "starts_with", "ends_with")
_ADVERTISED_DT = ("year", "month", "day")


class CodeBuildRefusal(Exception):
    """One gate refused the script: ``message`` for the model, ``line`` (1-based in the script) when known.

    ``raised`` when ``message`` is the text of an exception a call of the script raised, which can quote a line of a
    file the script names (:func:`repair_message`)."""

    def __init__(self, message: str, line: int | None = None, *, raised: bool = False) -> None:
        super().__init__(message)
        self.message = message
        self.line = line
        self.raised = raised


class CanvasCellFailure(CodeBuildRefusal):
    """A canvas cell, not the script, failed in the clean run: the context is dropped and the build restarts."""


class CodeBuildError(RuntimeError):
    """The script still failed after the repair round; carries the line and the code the chat shows."""

    def __init__(self, message: str, *, line: int | None, code: str | None) -> None:
        super().__init__(message)
        self.message = message
        self.line = line
        self.code = code


def advertised_names() -> dict[str, tuple[str, ...]]:
    """Every name the dialect block offers, by receiver kind, so a test can pin them to the allowlist."""
    return {
        "ff": (*_ADVERTISED_FF, *_ADVERTISED_DTYPES),
        "FlowFrame": tuple(_FRAME_SIGNATURES),
        "Expr": _ADVERTISED_EXPR,
        "StringNS": _ADVERTISED_STR,
        "DateTimeNS": _ADVERTISED_DT,
    }


REFUSED_CALLS_LINE = (
    "Nothing else exists. ff.concat, collect(), write_*, sink_*, polars_code, sql and database or cloud readers "
    "are refused."
)
"""The dialect block's last line, which a surface that stages code nodes words otherwise."""


def render_dialect_block(refused: Collection[str] = (), signatures: Mapping[str, str] | None = None) -> str:
    """The "Available calls" section, built from the allowlist so the prompt never offers a refused call. A surface
    that refuses more names those ``ff`` calls and frame methods in ``refused``, and writes a frame method its own way
    in ``signatures``; with neither the block is Simple build's."""
    verdicts = allowlist.FL_VERDICTS
    frame = allowlist.ALLOWLIST["FlowFrame"]
    ff_calls = [
        n
        for n in _ADVERTISED_FF
        if verdicts.get(n, ("",))[0] == allowlist.ALLOW and n not in REFUSED_FF_NAMES and n not in refused
    ]
    dtypes = [n for n in _ADVERTISED_DTYPES if verdicts.get(n, ("",))[0] == allowlist.ALLOW]
    written = signatures or {}
    methods = [
        written.get(name, sig)
        for name, sig in _FRAME_SIGNATURES.items()
        if name in frame and name not in REFUSED_METHODS and name not in refused
    ]
    exprs = [n for n in _ADVERTISED_EXPR if n in allowlist.ALLOWLIST["Expr"]]
    strs = [n for n in _ADVERTISED_STR if n in allowlist.ALLOWLIST["StringNS"]]
    dts = [n for n in _ADVERTISED_DT if n in allowlist.ALLOWLIST["DateTimeNS"]]
    lines = [
        "Readers and helpers: " + ", ".join(f"ff.{n}" for n in ff_calls),
        "Types for cast: " + ", ".join(f"ff.{n}" for n in dtypes),
        "Frame methods (each is one node):",
        *(f"- .{sig}" for sig in methods),
        "Expression methods on ff.col(...): " + ", ".join(f".{n}()" for n in exprs),
        "Text helpers: " + ", ".join(f".str.{n}()" for n in strs),
        "Date helpers: " + ", ".join(f".dt.{n}()" for n in dts),
        REFUSED_CALLS_LINE,
    ]
    return "\n".join(lines)


@functools.cache
def system_prompt() -> str:
    """``prompts/code_build.md`` plus the generated dialect block."""
    try:
        text = _PROMPT_PATH.read_text(encoding="utf-8")
    except OSError as exc:  # pragma: no cover - the prompt ships with the package
        logger.warning("code_build prompt missing at %s: %s", _PROMPT_PATH, exc)
        text = "You write a Flowfile FlowFrame script (import flowfile as ff) in one ```python block and nothing else."
    return f"{text.rstrip()}\n\n## Available calls\n\n{render_dialect_block()}\n"


def extract_code(text: str) -> str | None:
    """The script in the model's reply: the first ```python block, an untagged block that imports flowfile, or the
    whole reply when it starts with the import; ``None`` for anything else (an answer object, prose)."""
    text = _THINK_RE.sub("", text or "").strip()
    if not text:
        return None
    for lang, body in _FENCE_RE.findall(text):
        body = body.strip()
        if lang.lower() in ("python", "py") or (not lang and _IMPORT_RE.search(body)):
            return body or None
    if _IMPORT_RE.search(text) and "```" not in text:
        return text
    # A fence the reply never closed (the output was cut off): the script so far, so the gates report the
    # broken line and the repair round rewrites it, instead of the half script passing for an answer.
    # A closing fence written with too few backticks closes the block all the same.
    if (damaged := _DAMAGED_FENCE_RE.search(text)) is not None and text.count("```") % 2 == 1:
        lang, body = damaged.group(1), damaged.group(2).strip()
        if lang.lower() in ("python", "py") or (not lang and _IMPORT_RE.search(body)):
            return body or None
    unclosed = _OPEN_FENCE_RE.search(text)
    if unclosed and text.count("```") % 2 == 1:
        lang, body = unclosed.group(1), unclosed.group(2).strip()
        if lang.lower() in ("python", "py") or (not lang and _IMPORT_RE.search(body)):
            return body or None
    return None


def fenced_blocks(text: str) -> tuple[str, list[re.Match[str]]]:
    """A reply without its thinking and the fenced blocks in it, each a match of the language (group 1) and the body
    (group 2): the closed ones, else the one the reply never closed, which a closing fence written with too few
    backticks closes all the same."""
    text = _THINK_RE.sub("", text or "").strip()
    blocks = list(_FENCE_RE.finditer(text))
    if not blocks and text.count("```") % 2 == 1:
        cut = _DAMAGED_FENCE_RE.search(text) or _OPEN_FENCE_RE.search(text)
        blocks = [cut] if cut is not None else []
    return text, blocks


def is_cut_off(text: str) -> bool:
    """Whether a reply ended inside its block: a fence it never closed, not even with too few backticks."""
    return text.count("```") % 2 == 1 and _DAMAGED_FENCE_RE.search(text.strip()) is None


def ensure_import(code: str) -> str:
    """The script with ``import flowfile as ff`` on its first line when the model left it out."""
    return code if _IMPORT_RE.search(code) else f"{_FLOWFILE_IMPORT}\n{code}"


class _InDialect(ast.NodeTransformer):
    """Rewrites two forms the interpreter takes only one way: a chained ``.when(...)`` becomes a ``ff.when`` inside the
    ``otherwise`` before it, and a formula with no output type gets ``"Auto"``."""

    @staticmethod
    def _links(node: ast.expr) -> list[ast.Call] | None:
        """The calls of a ``ff.when(...).then(...)...`` chain, first to last, else ``None``."""
        links: list[ast.Call] = []
        while isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute):
            if node.func.attr not in ("when", "then", "otherwise") or len(node.args) != 1 or node.keywords:
                return None
            links.append(node)
            if isinstance(node.func.value, ast.Name):
                return links[::-1] if node.func.value.id == "ff" and node.func.attr == "when" else None
            node = node.func.value
        return None

    def visit_Call(self, node: ast.Call) -> ast.AST:
        links = self._links(node)
        names = [link.func.attr for link in links or []]
        last = names[-1:] == ["otherwise"]
        pairs = names[:-1] if last else names
        if links and len(pairs) > 2 and pairs == ["when", "then"] * (len(pairs) // 2):
            out = self.visit(links[-1].args[0]) if last else None
            for i in range(len(pairs) - 2, -1, -2):
                when = ast.Call(ast.Attribute(ast.Name("ff"), "when"), [self.visit(links[i].args[0])], [])
                then = ast.Call(ast.Attribute(when, "then"), [self.visit(links[i + 1].args[0])], [])
                out = then if out is None else ast.Call(ast.Attribute(then, "otherwise"), [out], [])
            return out
        self.generic_visit(node)
        given = {keyword.arg: keyword.value for keyword in node.keywords}
        formulas = given.get("flowfile_formulas")
        if isinstance(formulas, ast.List) and "output_column_datatypes" not in given:
            types = ast.List([ast.Constant("Auto") for _ in formulas.elts], ast.Load())
            node.keywords.append(ast.keyword("output_column_datatypes", types))
        return node


def in_dialect(code: str) -> str:
    """The script with each statement that holds a form of :class:`_InDialect` rewritten on its first line, and every
    other line, comment and line number as it was. A script that does not parse comes back as it is."""
    try:
        body = ast.parse(code).body
    except SyntaxError:
        return code
    lines = code.split("\n")
    starts = [statement.lineno for statement in body]
    for statement in reversed(body):
        first, last = statement.lineno, statement.end_lineno or statement.lineno
        if starts.count(first) > 1 or any(first < other <= last for other in starts):
            continue
        before = ast.dump(statement)
        written = _InDialect().visit(copy.deepcopy(statement))
        if ast.dump(written) != before:
            lines[first - 1 : last] = [ast.unparse(written), *[""] * (last - first)]
    return "\n".join(lines)


def prescan(
    code: str,
    refused_ff: dict[str, str] = REFUSED_FF_NAMES,
    refused_methods: dict[str, str] = REFUSED_METHODS,
    allowed: frozenset[str] = frozenset(),
) -> None:
    """Refuse, with :class:`CodeBuildRefusal`, anything outside plain assignments in the dialect (see the module
    docstring); reads the ``ast`` only and runs nothing. ``refused_ff`` is the ``ff.<name>`` set refused and
    ``refused_methods`` the method names, each with the reason it is told (Simple build's by default); ``allowed``
    names the methods taken all the same, whose calls the caller has checked itself."""
    try:
        tree = ast.parse(code)
    except SyntaxError as exc:
        raise CodeBuildRefusal(f"invalid Python: {exc.msg}", exc.lineno) from None
    for statement in tree.body:
        if isinstance(statement, ast.Import):
            for alias in statement.names:
                if (alias.name, alias.asname) not in _ALLOWED_IMPORTS:
                    raise CodeBuildRefusal(
                        f"`import {alias.name}` is not allowed; the script imports only flowfile as ff",
                        statement.lineno,
                    )
        elif isinstance(statement, ast.ImportFrom):
            raise CodeBuildRefusal("`from ... import` is not allowed; use `import flowfile as ff`", statement.lineno)
        elif not isinstance(statement, ast.Assign | ast.Expr):
            raise CodeBuildRefusal(
                f"`{type(statement).__name__}` statements are not allowed; write one assignment per step",
                statement.lineno,
            )
    for node in ast.walk(tree):
        line = getattr(node, "lineno", None)
        if isinstance(node, _REFUSED_EXPRESSIONS):
            raise CodeBuildRefusal(f"`{type(node).__name__}` is not allowed; write one assignment per step", line)
        if isinstance(node, ast.Name) and node.id.startswith("_"):
            raise CodeBuildRefusal(f"`{node.id}` is not allowed; use plain names", line)
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Name):
            raise CodeBuildRefusal(f"`{node.func.id}(...)` is not available; call ff.<name> or a frame method", line)
        if isinstance(node, ast.Attribute):
            attr = node.attr
            if attr.startswith("_"):
                raise CodeBuildRefusal(f"`.{attr}` is not allowed", line)
            if isinstance(node.value, ast.Name) and node.value.id == "ff" and attr in refused_ff:
                raise CodeBuildRefusal(f"`ff.{attr}` {refused_ff[attr]}", line)
            if attr in allowed and not (isinstance(node.value, ast.Name) and node.value.id == "ff"):
                continue
            if attr in refused_methods:
                raise CodeBuildRefusal(f"`.{attr}` {refused_methods[attr]}", line)
            if attr.startswith(("write_", "sink_")):
                raise CodeBuildRefusal(f"`.{attr}` {_WRITES_REASON}", line)


@dataclass
class CanvasContext:
    """The flow on the canvas as the model and the clean run see it.

    ``cells`` are the notebook's rendered cells and ``provenance`` their canvas nodes, exactly what a push sends,
    so the clean run rebuilds them onto their canvas ids; ``snapshot`` seeds the session; ``block`` is the prompt
    text: the same code, each read on one line without its default arguments (:func:`_prompt_form`), with a
    ``# columns:`` hint per step, capped at :data:`CONTEXT_CHAR_BUDGET` characters
    (the oldest steps go first when it is over). An empty canvas gives an empty context.
    """

    cells: list[tuple[str, str]] = field(default_factory=list)
    provenance: dict[str, list[tuple[str, int]]] = field(default_factory=dict)
    snapshot: dict[str, Any] = field(default_factory=dict)
    block: str = ""


def stored_resource_nodes(flow: Any, read_as_the_person: frozenset[str] = frozenset()) -> list[str]:
    """The live nodes whose cell would reach a stored resource in the clean run, as ``type:id``, those of
    ``read_as_the_person`` left out."""
    found = []
    stored = STORED_RESOURCE_NODE_TYPES - read_as_the_person
    for node in getattr(flow, "nodes", None) or []:
        node_type = getattr(node, "node_type", None)
        if node_type in stored or getattr(node.setting_input, "is_user_defined", False):
            found.append(f"{node_type}:{node.node_id}")
    return found


def canvas_context(flow: Any, kept: frozenset[str] = frozenset()) -> CanvasContext:
    """Render the live flow for the model; an empty context when there is nothing on the canvas, the exporter
    cannot express it (logged), or sharing is enabled and a live node reaches a stored resource other than a catalog
    table (the pre-scan keeps those out of the model's code), so a build then starts from scratch.

    ``kept`` (columns kept back from AI) are left out of the column hints."""
    if not getattr(flow, "nodes", None):
        return CanvasContext()
    if sharing.sharing_enabled() and (stored := stored_resource_nodes(flow, READ_AS_THE_PERSON)):
        logger.info("code build: flow %s holds %s; building without context", flow.flow_id, ", ".join(stored))
        return CanvasContext()
    from flowfile_core.notebook.push import seed_snapshot
    from flowfile_core.notebook.render import render

    try:
        rendering = render(flow)
        snapshot = seed_snapshot(flow)
    except Exception:
        logger.warning(
            "code build: could not render flow %s for the prompt; building without context", flow.flow_id, exc_info=True
        )
        return CanvasContext()
    cells = [(cell.cell_id, cell.code) for cell in rendering.cells]
    provenance: dict[str, list[tuple[str, int]]] = {}
    hinted: list[str] = []
    for cell in rendering.cells:
        text = _prompt_form(cell.code).rstrip()
        if cell.node_ids:
            provenance[cell.cell_id] = [(flow.get_node(nid).node_type, nid) for nid in cell.node_ids]
            columns = [c["name"] for c in (snapshot["schemas"].get(cell.node_ids[-1]) or {}).get("output-0") or []]
            columns = [name for name in columns if name not in kept]
            if columns:
                shown = ", ".join(columns[:_COLUMN_HINT_CAP]) + (", …" if len(columns) > _COLUMN_HINT_CAP else "")
                text = f"{text}  # columns: {shown}"
        hinted.append(text)
    block = "\n".join(hinted)
    if len(block) > CONTEXT_CHAR_BUDGET:
        kept: list[str] = []
        size = 0
        for text in reversed(hinted[1:]):
            if size + len(text) > CONTEXT_CHAR_BUDGET:
                break
            kept.insert(0, text)
            size += len(text) + 1
        block = "\n".join([hinted[0], "# ... earlier steps omitted ...", *kept])
    return CanvasContext(cells=cells, provenance=provenance, snapshot=snapshot, block=block)


def user_message(user_request: str, context: CanvasContext) -> str:
    """The user turn: the request alone on an empty canvas, else the current flow block first."""
    if not context.block:
        return user_request
    return f"## Current flow\n```python\n{context.block}\n```\n## Request\n{user_request}"


@functools.cache
def _reader_defaults(name: str) -> dict[str, Any]:
    """The keyword defaults of the frame's reader ``ff.<name>``; empty when there is no such reader."""
    import inspect

    import flowfile_frame

    reader = getattr(flowfile_frame, name, None)
    try:
        parameters = inspect.signature(reader).parameters.values() if callable(reader) else ()
    except (TypeError, ValueError):
        return {}
    return {p.name: p.default for p in parameters if p.default is not inspect.Parameter.empty}


def _reader_name(node: ast.AST) -> str | None:
    """The reader's name when ``node`` is an ``ff.read_*`` or ``ff.scan_*`` call."""
    if (
        isinstance(node, ast.Call)
        and isinstance(node.func, ast.Attribute)
        and isinstance(node.func.value, ast.Name)
        and node.func.value.id == "ff"
        and node.func.attr.startswith(("read_", "scan_"))
    ):
        return node.func.attr
    return None


def _is_default(reader: str, keyword: ast.keyword) -> bool:
    defaults = _reader_defaults(reader)
    if keyword.arg not in defaults:
        return False
    try:
        value = ast.literal_eval(keyword.value)
    except (ValueError, TypeError, SyntaxError, MemoryError, RecursionError):
        return False
    default = defaults[keyword.arg]
    return type(value) is type(default) and value == default


def _prompt_form(code: str) -> str:
    """A canvas cell as the prompt shows it: each read on one line without the keyword arguments that equal the
    reader's default, which a model would otherwise copy back in full; the cell as it is when it does not parse."""
    try:
        tree = ast.parse(code)
    except SyntaxError:
        return code
    source = code.encode()
    starts = [0]
    for line in source.splitlines(keepends=True):
        starts.append(starts[-1] + len(line))
    edits: list[tuple[int, int, str]] = []
    for call in ast.walk(tree):
        reader = _reader_name(call)
        if reader is None:
            continue
        parts = [ast.get_source_segment(code, arg) for arg in call.args]
        for keyword in call.keywords:
            if not _is_default(reader, keyword):
                value = ast.get_source_segment(code, keyword.value)
                parts.append(f"**{value}" if keyword.arg is None else f"{keyword.arg}={value}")
        if any(part is None for part in parts):
            return code
        start = starts[call.lineno - 1] + call.col_offset
        end = starts[call.end_lineno - 1] + call.end_col_offset
        edits.append((start, end, f"ff.{reader}({', '.join(parts)})"))
    outer = [e for e in edits if not any(o != e and o[0] <= e[0] and e[1] <= o[1] for o in edits)]
    for start, end, text in sorted(outer, reverse=True):
        source = source[:start] + text.encode() + source[end:]
    return source.decode()


def _statement_key(statement: ast.stmt) -> str:
    """A statement as echoes are compared: its ``ast``, without the default keyword arguments of a read."""
    statement = copy.deepcopy(statement)
    for node in ast.walk(statement):
        if (reader := _reader_name(node)) is not None:
            node.keywords = [keyword for keyword in node.keywords if not _is_default(reader, keyword)]
    return ast.dump(statement)


def _canvas_keys(context: CanvasContext) -> set[str]:
    texts = [code for _, code in context.cells]
    try:
        ast.parse(context.block)
        texts.append(context.block)
    except SyntaxError:
        texts.extend(context.block.splitlines())
    keys: set[str] = set()
    for text in texts:
        try:
            keys.update(_statement_key(statement) for statement in ast.parse(text).body)
        except SyntaxError:
            continue
    return keys


def strip_echoed(code: str, context: CanvasContext) -> str:
    """The script without the statements it copied from the canvas.

    A model tends to restate the context before adding to it; run as written, every restated step would become a
    second copy of a node already on the canvas. A statement is echoed when its ``ast`` equals a canvas statement's
    (a read's default arguments aside, so the one-line read the prompt shows matches its cell) and it neither reads
    nor assigns a name a new statement of the script bound before it: a statement on a new step is a new node, even
    when its text matches a canvas line. Only whole statements go, so what is left parses whenever the script did; a
    script that does not parse comes back as it is, for the gates to name its line. Imports are never dropped.
    """
    if not context.block and not context.cells:
        return code
    code = code.replace("\r\n", "\n").replace("\r", "\n")
    try:
        tree = ast.parse(code)
    except SyntaxError:
        return code
    canvas = _canvas_keys(context)
    rebound: set[str] = set()
    dropped: set[int] = set()
    kept: set[int] = set()
    for statement in tree.body:
        first = min([statement.lineno, *(d.lineno for d in getattr(statement, "decorator_list", ()))])
        lines = set(range(first, (statement.end_lineno or statement.lineno) + 1))
        names = [node for node in ast.walk(statement) if isinstance(node, ast.Name)]
        assigned = {node.id for node in names if isinstance(node.ctx, ast.Store)}
        echoed = (
            not isinstance(statement, ast.Import | ast.ImportFrom)
            and not {node.id for node in names} & rebound
            and _statement_key(statement) in canvas
        )
        if echoed:
            dropped |= lines
        else:
            kept |= lines
            rebound |= assigned
    dropped -= kept
    source = code.removesuffix("\n").split("\n")
    return "\n".join(line for number, line in enumerate(source, 1) if number not in dropped)


def interpret_script(
    code: str, *, user_id: int, flow_id: int, ceiling: int, context: CanvasContext | None = None
) -> CleanRunResult:
    """Interpret ``code`` as the last notebook cell through the installed runner, after the canvas's own cells
    when ``context`` has them (so their nodes keep their canvas ids and the script's variables resolve)."""
    context = context or CanvasContext()
    request = CleanRunRequest(
        cells=[*context.cells, (BUILD_CELL, code)],
        provenance=context.provenance,
        ceiling=ceiling,
        snapshot=context.snapshot,
    )
    return get_clean_runner().clean_run(user_id, flow_id, request)


def _relative_paths(settings: Any) -> None:
    """Undo the frame's cwd-absolute path for a file that does not exist: the user typed a bare name and will point
    the Read node at the real file; a path under core's working directory would only mislead."""
    if not isinstance(settings, dict):
        return
    cwd = os.getcwd()
    for key in ("path", "abs_file_path"):
        value = settings.get(key)
        if isinstance(value, str) and value.startswith(cwd + os.sep) and not os.path.exists(value):
            settings[key] = value[len(cwd) + 1 :]
    for value in settings.values():
        _relative_paths(value)


def spec_from_flowfile_data(
    flowfile_data: dict[str, Any],
    new_ids: set[int] | None = None,
    allowed: frozenset[str] = frozenset(),
    *,
    refused: Callable[[str, Any], bool] | None = None,
) -> dict[str, Any]:
    """The clean run's save-format payload as the ``{nodes, edges}`` spec ``_build_simple_diff`` consumes.

    Each node keeps its ``setting_input`` minus the identity and wiring keys the diff assigns again (the ids are
    renumbered onto the target flow); edges come from ``input_ids`` and, for a join, ``right_input_id`` second,
    each with the source handle it leaves from (``source_handle`` on the edge when it is not ``output-0``: a
    split's second frame, a gate's else side). With ``new_ids`` (the nodes the script's own cell built) only
    those become spec nodes, and an input that is not one of them is a live canvas node, carried as
    ``canvas_upstream_ids`` / ``canvas_right_input_id`` with ``canvas_source_handles``.
    Raises :class:`CodeBuildRefusal` for any node the door's node-policy rule refuses (``refused``; code mode's,
    :func:`refused_node_type`, by default), or an installed custom node. A type in ``allowed`` (from
    :data:`CODE_NODE_TYPES`) gets paste's rule, :func:`~flowfile_core.ai.node_policy.refused_by_paste`, so the
    policy stays the ceiling of what a caller lets through.
    """
    nodes: list[dict[str, Any]] = []
    edges: list[dict[str, str]] = []
    by_id = {node["id"]: node for node in flowfile_data.get("nodes") or [] if isinstance(node, dict) and "id" in node}
    for node in by_id.values():
        if new_ids is not None and node.get("id") not in new_ids:
            continue
        node_type = str(node.get("type") or "")
        settings = node.get("setting_input") if isinstance(node.get("setting_input"), dict) else {}
        label = node.get("description") or node_type
        rule = refused or (node_policy.refused_by_paste if node_type in allowed else refused_node_type)
        if rule(node_type, settings) or settings.get("is_user_defined"):
            what = "a Polars Code node" if node_type == "polars_code" else f"a {node_type} node"
            raise CodeBuildRefusal(
                f"the step `{label}` becomes {what}, which Simple build does not place; "
                "rewrite it with the listed methods"
            )
        kept = {key: value for key, value in settings.items() if key not in _IDENTITY_KEYS}
        _relative_paths(kept)
        node_id = str(node["id"])
        entry: dict[str, Any] = {"id": node_id, "type": node_type, "settings": kept}
        incoming = reconcile.incoming_edges(node, by_id)
        for slot in (reconcile.MAIN, reconcile.RIGHT):
            for upstream, handle in incoming.get(slot) or []:
                if new_ids is None or upstream in new_ids:
                    edge = {"source": str(upstream), "target": node_id}
                    if handle != reconcile.DEFAULT_HANDLE:
                        edge["source_handle"] = handle
                    edges.append(edge)
                    continue
                if slot == reconcile.MAIN:
                    entry.setdefault("canvas_upstream_ids", []).append(upstream)
                else:
                    entry["canvas_right_input_id"] = upstream
                if handle != reconcile.DEFAULT_HANDLE:
                    entry.setdefault("canvas_source_handles", {})[upstream] = handle
        nodes.append(entry)
    return {"nodes": nodes, "edges": edges}


def build_script(
    code: str,
    *,
    flow: Any,
    flow_id: int,
    user_id: int,
    context: CanvasContext | None = None,
    refused_ff: dict[str, str] = REFUSED_FF_NAMES,
    refused_methods: dict[str, str] = REFUSED_METHODS,
    allowed: frozenset[str] = frozenset(),
    check: Callable[[str, dict[str, Any]], None] | None = None,
    rationale: str = "Generated flow (code mode)",
    surface: str = "simple_build",
) -> dict[str, Any]:
    """The three gates on one script, then the diff; raises :class:`CodeBuildRefusal` at the first failure.

    The defaults are Simple build's. Paste passes its own refusal sets, the code node types it lets through
    (``allowed``, which then get :func:`~flowfile_core.ai.node_policy.refused_by_paste`), a ``check`` run on each
    spec node's type and settings before the diff, and the rationale and surface the diff carries.

    A failure inside a canvas cell (a live node this caller's clean run cannot rebuild) is a
    :class:`CanvasCellFailure`: not the script's fault, so the caller builds again without the context.
    """
    from flowfile_core.ai.local_model import oneshot

    context = context or CanvasContext()
    prescan(code, refused_ff, refused_methods)
    ceiling = int(getattr(flow, "node_id_ceiling", 0) or 0)
    result = interpret_script(code, user_id=user_id, flow_id=flow_id, ceiling=ceiling, context=context)
    if result.error is not None:
        message = result.error.strip().replace(_NEEDS_KERNEL, "")
        if result.cell_id not in (None, BUILD_CELL):
            raise CanvasCellFailure(f"cell {result.cell_id}: {message}", result.line)
        raise CodeBuildRefusal(message, result.line, raised=result.kind == "error")
    new_ids = set(result.node_ids_by_cell.get(BUILD_CELL) or []) if context.cells else None
    if new_ids is not None and not new_ids:
        raise CodeBuildRefusal("the script added no new step; write the new lines that continue from the current flow")
    spec = spec_from_flowfile_data(result.flowfile_data, new_ids, allowed)
    if check is not None:
        for node in spec["nodes"]:
            check(node["type"], node["settings"])
    try:
        built = oneshot._build_simple_diff(
            flow=flow,
            flow_id=flow_id,
            spec=spec,
            rationale=rationale,
            user_id=user_id,
            allowed=allowed,
            surface=surface,
        )
    except oneshot.OneShotError as exc:
        raise CodeBuildRefusal(str(exc)) from exc
    # The interpreter's "placed unchecked" warnings are expected here: the files the script names rarely exist yet.
    built["code"] = code
    built["answer"] = None
    return built


NO_BLOCK = "the reply held no ```python block with the script"
"""The refusal a reply without a script gets, for the repair round."""

CANVAS_VALUES_OFF = "Sending data values is off, so the canvas was not sent; the steps start from scratch."
CANVAS_KEPT_BACK = "The canvas names a column kept back from AI, so it was not sent; the steps start from scratch."


_VALID_COLUMNS = re.compile(r";?[ \t]*valid columns: [^\n]*")


def repair_message(refusal: CodeBuildRefusal, *, values: bool = True, kept: Collection[str] = ()) -> str:
    """The repair round's user turn for a refused script.

    Polars' list of a frame's columns and its plan are cut from the message in any case: the columns of a file the
    script names come from its first line, which can be data. The text of an exception the script raised
    (``refusal.raised``) goes as :func:`data_rule.error_for_model` allows: whole only when ``values`` may go and
    nothing is ``kept`` back, else its class alone; the gates' own refusals go as written."""
    message = data_rule.error_without_plan(_VALID_COLUMNS.sub("", refusal.message))
    if refusal.raised:
        message = data_rule.error_for_model(message, values, kept)
    where = f"at line {refusal.line}" if refusal.line else "and could not be placed"
    return (
        f"Your script failed {where}: {message}\n"
        "Rewrite the whole script and fix this. Keep the same steps. Output only one ```python block."
    )


async def generate_code_flow(
    *,
    provider: Provider,
    flow: Any,
    flow_id: int,
    user_id: int,
    user_request: str,
    max_tokens: int | None = None,
    usage: dict[str, int] | None = None,
    values: bool = False,
    kept: frozenset[str] = frozenset(),
) -> dict[str, Any]:
    """Ask the model for a FlowFrame script and turn it into a registered GraphDiff.

    Returns the ``_build_simple_diff`` result plus ``code`` (the accepted script) and ``answer`` (``None``); when the
    model answered instead of building, the answer result ``oneshot.generate_flow`` documents. Either carries
    ``canvas_sent``: whether the canvas went to the model, for the record. A script that fails a
    gate, or a reply without one, gets one repair round; a second failure raises :class:`CodeBuildError`.

    With nodes on the canvas the model sees them as the notebook's rendered code (:func:`canvas_context`) and
    writes only the new steps; those are staged wired to the live nodes they continue from. A canvas cell the
    clean run cannot rebuild drops the context and the build starts over from scratch (logged). ``usage`` counts the
    model calls (:func:`~flowfile_core.ai.call.ask_model`) and their tokens.

    The canvas carries the data typed into it, so it goes only when ``values`` (data values may go, for every
    provider). ``kept`` names the columns kept back from AI: they leave the column hints, and a canvas
    whose code still names one is left out, since the block cannot be masked (:func:`strip_echoed` compares the
    model's lines with it). A canvas left out is said in ``warnings``. The repair round's message follows the same
    rule (:func:`repair_message`).
    """
    left_out = None
    if not values and getattr(flow, "nodes", None):
        context, left_out = CanvasContext(), CANVAS_VALUES_OFF
    else:
        context = await asyncio.to_thread(canvas_context, flow, kept)
        if kept and data_rule.without_names(context.block, kept) != context.block:
            context, left_out = CanvasContext(), CANVAS_KEPT_BACK
    # the first call goes with the block, also when the clean run then drops it
    canvas_sent = bool(context.block)
    while True:
        try:
            result = await _generate_with(
                provider,
                context,
                flow=flow,
                flow_id=flow_id,
                user_id=user_id,
                user_request=user_request,
                max_tokens=max_tokens,
                usage=usage,
                values=values,
                kept=kept,
            )
            break
        except CanvasCellFailure as failure:
            logger.warning("code build: flow %s canvas failed in the clean run (%s); retrying without context",
                           flow_id, failure.message)  # fmt: skip
            context = CanvasContext()
    if left_out is not None:
        result["warnings"] = [*result.get("warnings", []), left_out]
    result["canvas_sent"] = canvas_sent
    return result


async def _generate_with(
    provider: Provider,
    context: CanvasContext,
    *,
    flow: Any,
    flow_id: int,
    user_id: int,
    user_request: str,
    max_tokens: int | None,
    usage: dict[str, int] | None,
    values: bool,
    kept: frozenset[str],
) -> dict[str, Any]:
    """One generation with ``context``: the model call, the gates and the repair round."""
    from flowfile_core.ai.local_model import oneshot

    messages = [
        Message(role="system", content=system_prompt()),
        Message(role="user", content=user_message(user_request, context)),
    ]
    for attempt in range(REPAIR_ROUNDS + 1):
        response = await ask_model(
            provider, messages, surface=SURFACE, user_id=user_id, usage=usage, max_tokens=max_tokens or 1024
        )
        content = response.content or ""
        code = extract_code(content)
        if code is None:
            answer = oneshot.extract_answer(content)
            if answer is not None:
                return {
                    "diff_id": None,
                    "op_count": 0,
                    "created": [],
                    "warnings": [],
                    "rationale": "Answered without building (the request did not describe a pipeline)",
                    "diff_payload": None,
                    "answer": answer,
                    "code": None,
                }
            refusal = CodeBuildRefusal(NO_BLOCK)
        else:
            code = ensure_import(strip_echoed(in_dialect(code), context))
            try:
                return await asyncio.to_thread(
                    build_script, code, flow=flow, flow_id=flow_id, user_id=user_id, context=context
                )
            except CanvasCellFailure:
                raise
            except CodeBuildRefusal as exc:
                refusal = exc
        logger.info("code build attempt %d refused at line %s: %s", attempt + 1, refusal.line, refusal.message)
        if attempt == REPAIR_ROUNDS:
            raise CodeBuildError(refusal.message, line=refusal.line, code=code) from refusal
        messages = [
            *messages,
            Message(role="assistant", content=content),
            Message(role="user", content=repair_message(refusal, values=values, kept=kept)),
        ]
    raise AssertionError("unreachable")  # pragma: no cover
