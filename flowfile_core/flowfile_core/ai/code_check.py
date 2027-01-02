"""Whether code a model wrote for an editor can work, told before the person sees it.

Nothing here runs the code over the person's rows. A Polars Code step is read against the sandbox's rules and its
contract, then, when it is plain Polars (:mod:`~flowfile_core.ai.plain_polars`), run by the flow's own compute over
inputs that have the right columns and no rows, which finds a missing column and a type that does not fit. On a
multi-user server a Polars Code step runs on its owner's kernel only, so there it is read and not run. An SQL step is
predicted as the canvas predicts it. A cell of the flow's notebook goes through the notebook's exec-free interpreter
after the cells above it, once the Polars code it places passed the same rule, and each step it makes is predicted.
Code that runs on a kernel is parsed and its ``flowfile_ctx`` calls are checked by name.
"""

from __future__ import annotations

import ast
import functools
import re
import textwrap
from collections import Counter
from collections.abc import Sequence
from dataclasses import dataclass, field, replace
from typing import Any, Literal

import polars as pl

from flowfile_core.ai.data_rule import error_without_plan
from flowfile_core.ai.plain_polars import is_plain_polars
from flowfile_core.configs import logger
from flowfile_core.schemas import input_schema, transform_schema

State = Literal["ok", "problem", "not_checked"]
Columns = tuple[tuple[str, str], ...]


@dataclass(frozen=True)
class Check:
    """What was found: ``problem`` in one sentence with the ``line`` of the code when known, and the ``columns`` the
    code gives when they could be told. ``raised`` marks a problem that is an exception's own text."""

    state: State
    problem: str | None = None
    line: int | None = None
    columns: Columns = ()
    raised: bool = False
    schema: tuple[Any, ...] = field(default=(), repr=False, compare=False)


NOT_CHECKED = Check("not_checked")


def _syntax(code: str) -> Check | None:
    try:
        ast.parse(code)
    except SyntaxError as exc:
        return Check("problem", f"This is not valid Python: {exc.msg}.", exc.lineno)
    return None


def _columns(schema: Any) -> Columns:
    return tuple((column.column_name, column.data_type) for column in schema or [])


def _sentence(text: str) -> str:
    text = error_without_plan(text)
    return text if text.endswith((".", "!", "?")) else f"{text}."


_FROM_PANDAS = {
    "groupby": "group_by", "assign": "with_columns", "sort_values": "sort", "fillna": "fill_null", "isna": "is_null",
    "isnull": "is_null", "notna": "is_not_null", "notnull": "is_not_null", "astype": "cast", "merge": "join",
    "drop_duplicates": "unique", "reset_index": "with_row_index", "nunique": "n_unique", "isin": "is_in",
    "cumsum": "cum_sum", "dropna": "drop_nulls", "melt": "unpivot", "with_column": "with_columns",
    "with_row_count": "with_row_index", "cumcount": "cum_count",
}  # fmt: skip


def _another_name(code: str) -> Check | None:
    """The first call of a method Polars has under another name, such as pandas' ``groupby``; any other name nothing
    knows is left for the run to judge."""
    for node in ast.walk(ast.parse(code)):
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute) and node.func.attr in _FROM_PANDAS:
            name = node.func.attr
            if not any(hasattr(owner, name) for owner in (pl.LazyFrame, pl.DataFrame, pl.Expr)):
                return Check(
                    "problem", f"Polars has no `.{name}`; it has `.{_FROM_PANDAS[name]}`.", node.func.end_lineno
                )
    return None


def _with_parameters(code: str, flow: Any) -> str:
    """Polars code with the flow's ``${parameters}`` filled in, as a run fills them in before the code is read."""
    from flowfile_core.flowfile.param_types import typed_parameter_values
    from flowfile_core.flowfile.parameter_resolver import resolve_code_parameters

    parameters = typed_parameter_values(getattr(getattr(flow, "flow_settings", None), "parameters", None))
    return resolve_code_parameters(code, parameters) if parameters else code


def polars_problem(code: str, num_inputs: int | None) -> Check | None:
    """What rules a Polars Code step out without running it, else ``None``."""
    from flowfile_core.flowfile.flow_data_engine.polars_code_parser import polars_code_parser

    code = textwrap.dedent(code)  # as the sandbox does
    if (broken := _syntax(code)) is not None:
        return broken
    try:
        polars_code_parser.validate_code(code)
    except ValueError as exc:
        return Check("problem", _sentence(str(exc)))
    contract = polars_code_parser.contract_error(code, num_inputs)
    if contract:
        return Check("problem", _sentence(contract[0].upper() + contract[1:]))
    return _another_name(code)


def _predict(
    node_type: str, settings: Any, inputs: Sequence[int], schemas: dict[int, Any], flow: Any, right: int | None = None
) -> Check:
    """The columns a step gives over ``schemas``, those of its ``inputs`` in connection order, or what is wrong
    with it."""
    from flowfile_core.ai.tools.predictor import predict_schema_checked
    from shared.storage_config import is_server_mode

    plain = False
    if node_type == "polars_code":
        code = _with_parameters(settings.polars_code_input.polars_code, flow)
        if (problem := polars_problem(code, len(inputs))) is not None:
            return problem
        plain = not is_server_mode() and is_plain_polars(textwrap.dedent(code))
        if not plain:
            return NOT_CHECKED
    # The prediction joins its inputs by step, so one that comes in twice cannot be told apart there.
    if len(set(inputs)) < len(inputs) or not all(schemas.values()):
        return NOT_CHECKED
    columns, problem = predict_schema_checked(
        node_type, settings, schemas, right_input_node_id=right, flow=flow, check_types=True, code_is_plain=plain
    )
    # Plain code over inputs with known columns has nothing outside itself to fail on.
    if problem is not None and (problem.kind != "unknown" or plain):
        return Check("problem", _sentence(problem.text), raised=True)
    return Check("ok", columns=_columns(columns), schema=tuple(columns)) if columns else NOT_CHECKED


def check_step(
    node_type: str, code: str, *, flow: Any, node_id: int, inputs: Sequence[int], schemas: dict[int, Any]
) -> Check:
    """Code for a ``polars_code`` or ``sql_query`` step whose ``inputs`` (in connection order) give ``schemas``."""
    where = {"flow_id": flow.flow_id, "node_id": node_id, "depending_on_ids": list(inputs), "is_setup": True}
    if node_type == "polars_code":
        settings = input_schema.NodePolarsCode(
            polars_code_input=transform_schema.PolarsCodeInput(polars_code=code), **where
        )
    else:
        settings = input_schema.NodeSqlQuery(sql_query_input=transform_schema.SqlQueryInput(sql_code=code), **where)
    return _predict(node_type, settings, inputs, schemas, flow)


@functools.cache
def kernel_calls() -> frozenset[str]:
    """What ``flowfile_ctx`` offers, read from the stand-in the custom node test run uses."""
    from flowfile_core.flowfile.community_nodes import dry_run_local

    return frozenset(re.findall(r"^    def ([a-z]\w*)\(self", dry_run_local._RUNNER, re.MULTILINE))


def check_kernel_code(code: str, inputs: Sequence[str] | None = None) -> Check:
    """Code that runs on a kernel: that it parses, calls only what ``flowfile_ctx`` has and, with ``inputs``, reads only
    those."""
    if (broken := _syntax(code)) is not None:
        return broken
    for node in ast.walk(ast.parse(code)):
        if not isinstance(node, ast.Attribute) or not isinstance(node.value, ast.Name):
            continue
        if node.value.id == "flowfile_ctx" and node.attr not in kernel_calls():
            return Check("problem", f"`flowfile_ctx.{node.attr}` does not exist.", node.lineno)
    if inputs is not None:
        for call in ast.walk(ast.parse(code)):
            named = _read_input_name(call)
            if named is not None and named not in (*inputs, "main"):
                known = ", ".join(f'"{name}"' for name in inputs) or "none"
                return Check("problem", f'This step has no input named "{named}"; it has {known}.', call.lineno)
    return NOT_CHECKED


def _read_input_name(call: ast.AST) -> str | None:
    if not (isinstance(call, ast.Call) and isinstance(call.func, ast.Attribute)):
        return None
    if call.func.attr not in ("read_input", "read_first") or not call.args:
        return None
    first = call.args[0]
    return first.value if isinstance(first, ast.Constant) and isinstance(first.value, str) else None


_WRITES = "writes data; add that step on the canvas"


def _refusals() -> tuple[dict[str, str], dict[str, str]]:
    """``ff`` names and frame methods a new statement of a cell may not use, each with why."""
    from flowfile_core.ai.local_model import code_build

    stored = "reads a stored connection; add that step on the canvas and build on it here"
    writes = _WRITES
    runs = "is not available in this notebook without a kernel"
    ff = {name: stored for name in code_build._STORED_SOURCE if name not in ("read_catalog_table", "read_catalog_sql")}
    ff.update({name: writes for name in code_build._WRITERS})
    ff.update({name: runs for name in ("PythonScript", "python_script", "RunFlow")})
    methods = {name: writes for name in code_build._FRAME_WRITERS}
    methods["collect"] = "computes rows, which a cell without a kernel does not"
    return ff, methods


def _passed_to_polars_code(tree: ast.AST) -> set[str]:
    return {
        call.args[0].id
        for call in ast.walk(tree)
        if isinstance(call, ast.Call) and isinstance(call.func, ast.Attribute) and call.func.attr == "polars_code"
        if call.args and isinstance(call.args[0], ast.Name)
    }


def _polars_in(new: str, code: str, kernel: bool = False) -> tuple[str, list[str] | None]:
    """The Polars code the new statements of a cell place, a ``def`` or the text of a ``.polars_code(...)``, and the
    statements without those ``def``s; ``None`` for the code when one of the texts cannot be read off the page. A
    ``def`` the cell already had (``code`` is the whole cell) is the person's and is not judged. A name the notebook
    gave a ``def`` starts with an underscore, which the pre-scan refuses, so it is written without one here. With
    ``kernel`` a cell may hold other functions: only a ``def`` the cell hands to ``.polars_code`` is a step's code."""
    tree = ast.parse(new)
    lines = new.split("\n")
    placed: list[str] = []
    steps = _passed_to_polars_code(ast.parse(code)) if kernel else None
    for statement in tree.body:
        if isinstance(statement, ast.FunctionDef) and (steps is None or statement.name in steps):
            placed.append(ast.get_source_segment(new, statement) or "")
            for number in range(statement.lineno - 1, statement.end_lineno or statement.lineno):
                lines[number] = ""
    nodes = list(ast.walk(tree))
    bound = {n.id for n in nodes if isinstance(n, ast.Name) and isinstance(n.ctx, ast.Store)}
    written = {s.name for s in ast.parse(code).body if isinstance(s, ast.FunctionDef)} - bound
    read: set[int] = set()
    for call in nodes:
        if isinstance(call, ast.Call) and isinstance(call.func, ast.Attribute) and call.func.attr == "polars_code":
            first = call.args[0] if call.args else None
            if isinstance(first, ast.Constant) and isinstance(first.value, str):
                placed.append(first.value)
                read.add(id(call.func))
            elif isinstance(first, ast.Name) and first.id in written:
                read.add(id(call.func))
    unread = any(isinstance(n, ast.Attribute) and n.attr == "polars_code" and id(n) not in read for n in nodes)
    rest = "\n".join(lines)
    for name in written:
        rest = re.sub(rf"(?<!\w){re.escape(name)}(?!\w)", name.lstrip("_") or "step", rest)
    return rest, None if unread else placed


def _refuse_reach(code: str, refused_ff: dict[str, str], refused_methods: dict[str, str]) -> None:
    """The pre-scan's rule for a cell on a kernel, which may hold any Python: only what writes data or opens a stored
    connection is refused."""
    from flowfile_core.ai.local_model import code_build

    reaches = {**refused_ff, **refused_methods}
    for name in ("collect", "PythonScript", "python_script", "RunFlow"):
        reaches.pop(name, None)
    for node in ast.walk(ast.parse(code)):
        if isinstance(node, ast.Attribute) and (node.attr in reaches or node.attr.startswith(("write_", "sink_"))):
            why = reaches.get(node.attr, _WRITES)
            raise code_build.CodeBuildRefusal(f"`.{node.attr}` {why}", node.lineno)


def new_statements(code: str, before: str) -> str:
    """``code`` with every statement that ``before`` already had blanked out, its line numbers kept."""
    from flowfile_core.ai.local_model.code_build import _statement_key

    try:
        old = {_statement_key(statement) for statement in ast.parse(before).body}
    except SyntaxError:
        old = set()
    lines = code.split("\n")
    body = ast.parse(code).body
    alone = Counter(statement.lineno for statement in body) + Counter(
        s.end_lineno for s in body if s.end_lineno != s.lineno
    )
    for statement in body:
        if _statement_key(statement) in old and alone[statement.lineno] == alone[statement.end_lineno] == 1:
            for number in range(statement.lineno - 1, statement.end_lineno or statement.lineno):
                lines[number] = ""
    return "\n".join(lines)


def check_cell(
    code: str,
    *,
    before: str,
    cells: Sequence[tuple[str, str]],
    cell_id: str,
    flow: Any,
    user_id: int,
    rendering: Any,
    kernel: bool = False,
    reads: Any = None,
) -> Check:
    """A cell of the flow's notebook: ``cells`` are all its Python cells in order, the one being written among them
    under ``cell_id``. ``reads`` names the catalog reads a new statement may make (``one_call.check_catalog_reads``).
    With ``kernel`` the cell may hold any Python, so what only a kernel can run is not a problem."""
    from flowfile_core.ai.agents.one_call import check_catalog_reads
    from flowfile_core.ai.local_model import code_build
    from flowfile_core.notebook.bridge import CleanRunRequest, get_clean_runner
    from flowfile_core.notebook.push import seed_snapshot

    if (broken := _syntax(code)) is not None:
        return broken
    refused_ff, refused_methods = _refusals()
    new = new_statements(code, before)
    try:
        rest, placed = _polars_in(new, code, kernel)
        if kernel:
            _refuse_reach(rest, refused_ff, refused_methods)
        else:
            code_build.prescan(rest, refused_ff, refused_methods)
        if reads is not None:
            check_catalog_reads(new, reads)
    except code_build.CodeBuildRefusal as refusal:
        return Check("problem", _sentence(refusal.message), refusal.line)

    # The interpreter may run a Polars step over no rows to learn its columns, so its code is judged first.
    placed = None if placed is None else [_with_parameters(text, flow) for text in placed]
    for text in placed or ():
        if (problem := polars_problem(text, None)) is not None:
            return replace(problem, line=None)
    if placed is None or not all(is_plain_polars(text) for text in placed):
        return NOT_CHECKED

    index = next((i for i, (known, _) in enumerate(cells) if known == cell_id), len(cells))
    written = [*cells[:index], (cell_id, code), *cells[index + 1 :]]
    snapshot = seed_snapshot(flow)
    provenance = {
        cell.cell_id: [(flow.get_node(node_id).node_type, node_id) for node_id in cell.node_ids]
        for cell in rendering.cells
        if cell.node_ids and any(cell.cell_id == known for known, _ in written)
    }

    def run(upto: list[tuple[str, str]]) -> Any:
        held = {known: entries for known, entries in provenance.items() if any(known == name for name, _ in upto)}
        request = CleanRunRequest(cells=upto, provenance=held, ceiling=flow.node_id_ceiling, snapshot=snapshot)
        return get_clean_runner().clean_run(user_id, flow.flow_id, request)

    result = run(written[: index + 1])
    if result.error is not None:
        if result.cell_id != cell_id or (kernel and result.kind == "needs_kernel"):
            return NOT_CHECKED
        return Check("problem", _sentence(result.error), result.line, raised=result.kind == "error")
    generated = {cell.cell_id: cell.code for cell in rendering.cells}
    first = next((i for i, (known, text) in enumerate(written) if generated.get(known) != text), index)
    edited = {known for known, _ in written[first:]}
    found = _check_steps(result, flow, edited, cell_id)
    if found.state == "problem" or index + 1 >= len(cells) or not before.strip():
        return found
    after = run(written)
    if after.error is not None and after.cell_id != cell_id and run(list(cells)).error is None:
        below = next((text for known, text in written if known == after.cell_id), "").strip().split("\n")[0]
        said = f"The cell below that starts with `{below[:60]}` no longer works with this: {_sentence(after.error)}"
        return Check("problem", said, raised=True)
    return found


def _check_steps(result: Any, flow: Any, edited: set[str], cell_id: str) -> Check:
    """Predict each step of the edited cells over the columns above it, and answer for the cell ``cell_id``."""
    from flowfile_core.ai.tools.predictor import _resolve_upstream_schemas
    from flowfile_core.notebook import reconcile
    from flowfile_core.schemas.schemas import get_settings_class_for_node_type

    by_id = {node["id"]: node for node in result.flowfile_data.get("nodes") or []}
    own = list(result.node_ids_by_cell.get(cell_id) or [])
    wanted = [node_id for known, ids in result.node_ids_by_cell.items() if known in edited for node_id in ids]
    predicted: dict[int, Any] = {}
    unsure: set[int] = set()
    last = NOT_CHECKED
    for node_id in wanted:
        node = by_id.get(node_id)
        if node is None:
            continue
        incoming = reconcile.incoming_edges(node, by_id)
        main = [source for source, _ in incoming.get(reconcile.MAIN) or []]
        right = next((source for source, _ in incoming.get(reconcile.RIGHT) or []), None)
        ids = [*main, *([right] if right is not None else [])]
        settings_class = get_settings_class_for_node_type(node["type"])
        # The columns found by step are its first output's.
        first_outputs = all(handle == reconcile.DEFAULT_HANDLE for edges in incoming.values() for _, handle in edges)
        checked = NOT_CHECKED
        if settings_class is not None and first_outputs and not unsure.intersection(ids):
            live = [i for i in ids if i not in predicted]
            schemas, _ = _resolve_upstream_schemas(flow, live) if live else ({}, [])
            schemas = {i: predicted.get(i) or schemas.get(i) for i in ids}
            try:
                settings = settings_class.model_validate(
                    {**(node.get("setting_input") or {}), "flow_id": flow.flow_id, "node_id": node_id}
                )
                checked = _predict(node["type"], settings, ids, schemas, flow, right)
            except Exception:  # noqa: BLE001
                logger.debug("code check: step %s could not be predicted", node_id, exc_info=True)
        if checked.state == "problem":
            # Its line counts in the step's own text, not in the cell.
            return replace(checked, line=None) if node_id in own else NOT_CHECKED
        if checked.columns:
            predicted[node_id] = list(checked.schema)
        else:
            unsure.add(node_id)
        if node_id in own:
            last = checked
    return last if own else Check("ok")


__all__ = [
    "Check",
    "NOT_CHECKED",
    "check_cell",
    "check_kernel_code",
    "check_step",
    "is_plain_polars",
    "kernel_calls",
    "new_statements",
    "polars_problem",
]
