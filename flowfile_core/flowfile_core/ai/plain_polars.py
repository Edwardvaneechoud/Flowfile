"""Whether Polars code a model wrote may run over inputs with no rows, before the person has seen it.

:func:`is_plain_polars` says yes only to code that builds one query out of its inputs. It is a security line, and a list
of what may be there, never of what may not: each kind of syntax, each call by name and each name behind a dot has to
be one known to build an expression or a lazy step, and a name behind a dot is taken only on such a chain, never on a
text, a list or a number. Such code opens no file or address, calls no Python per row, has no
loop but one over a short written-out list, and stays small: the size of the query is worked out with every name filled
in, and what makes rows out of nothing is left off the list. Anything else is read and not run.
"""

from __future__ import annotations

import ast
import functools
import inspect
import re
import types
from typing import Any

import polars as pl

MAX_CODE = 8_000
MAX_SIZE = 5_000
_MAX_NUMBER = 10**6
_MAX_LOOPED = 100

_REACHES_OUT = re.compile(
    r"^(?:read_|scan_|write_|sink_|map_|collect|fetch|serialize|deserialize|pipe|inspect|profile|show|explain|remote|"
    r"plugin|register|sql|to_(?!lowercase|uppercase|titlecase|date|datetime|time|integer|decimal|struct|physical|dummies)|"
    r"defer|apply|rolling_map|cache|using_|set_random|fold|reduce|cum_fold|cum_reduce|with_context)"
)
_MAKES_ROWS = re.compile(
    r"^(?:.*_ranges?|arange|linear_spaces?|repeat.*|zeros|ones|upsample|extend_constant|join_where|clear|sample|"
    r"new_from_index|hist)$"
)
_GIVES_A_VALUE = frozenset({"describe", "execute", "escape_regex", "expand_selector", "is_selector"})
_NAMESPACES = ("str", "dt", "list", "arr", "struct", "cat", "bin", "name")
_INPUT = re.compile(r"input_df(?:_\d+)?")
_ROWS_FROM_ONE = frozenset({"concat", "explode", "unpivot", "merge_sorted", "LazyFrame"})

_NODES = (
    ast.Module, ast.FunctionDef, ast.arguments, ast.arg, ast.Return, ast.Assign, ast.AnnAssign, ast.Expr, ast.Pass,
    ast.Name, ast.Load, ast.Store, ast.Attribute, ast.Call, ast.keyword, ast.Constant, ast.List, ast.Tuple, ast.Dict,
    ast.Set, ast.Starred, ast.Subscript, ast.Slice, ast.BinOp, ast.UnaryOp, ast.Compare, ast.BoolOp, ast.JoinedStr,
    ast.FormattedValue, ast.ListComp, ast.GeneratorExp, ast.comprehension, ast.Add, ast.Sub, ast.Mult, ast.Div,
    ast.FloorDiv, ast.Mod, ast.Pow, ast.BitAnd, ast.BitOr, ast.BitXor, ast.Invert, ast.Not, ast.USub, ast.UAdd, ast.And,
    ast.Or, ast.cmpop,
)  # fmt: skip
_CALLS = frozenset({"col", "lit", "len", "str", "int", "float", "bool", "list", "tuple", "dict", "set"})
_ROOTS = frozenset({"pl", "col", "lit", "cs"})
_DATE_MEMBERS = frozenset({"date", "datetime", "time", "timedelta"})


def _public(owner: Any) -> set[str]:
    return {name for name in dir(owner) if not name.startswith("_")}


def _own_methods(owner: Any) -> set[str]:
    """The methods ``owner`` defines as functions, and Polars' own namespaces: a property answers a plain value
    (``columns``, ``width``, ``meta``) and a namespace a plugin registered is not Polars'."""
    kinds = (types.FunctionType, classmethod, staticmethod)
    return {n for n in _public(owner) if isinstance(inspect.getattr_static(owner, n), kinds)} | set(_NAMESPACES)


def _stays_small(name: str) -> bool:
    return not _REACHES_OUT.match(name) and not _MAKES_ROWS.match(name) and name not in _GIVES_A_VALUE


@functools.cache
def _methods() -> frozenset[str]:
    column = pl.col("a")
    owners = [pl.LazyFrame, pl.Expr, pl.expr.whenthen.Then, pl.expr.whenthen.ChainedThen, pl.expr.whenthen.When]
    owners += [type(pl.LazyFrame().group_by([]))]
    owners += [type(getattr(column, name)) for name in _NAMESPACES]
    return frozenset(name for owner in owners for name in _own_methods(owner) if _stays_small(name))


@functools.cache
def _pl_names() -> frozenset[str]:
    functions = {name for name in _public(pl.functions) if callable(getattr(pl, name, None))} - {"select"}
    dtypes = {n for n in _public(pl) if isinstance(getattr(pl, n), type) and issubclass(getattr(pl, n), pl.DataType)}
    names = functions | dtypes | {"LazyFrame", "Expr", "element", "selectors", "concat"}
    return frozenset(name for name in names if _stays_small(name))


@functools.cache
def _selectors() -> frozenset[str]:
    return frozenset(name for name in _public(pl.selectors) if _stays_small(name))


def _is_expression(node: ast.AST, names: set[str]) -> bool:
    """Whether ``node`` is a chain that starts at ``pl``, ``col``, ``lit``, ``cs``, an input or a name bound to such a
    chain, so an operator or a call on it adds to a query and computes nothing."""
    while True:
        if isinstance(node, ast.Call):
            node = node.func
        elif isinstance(node, ast.Attribute | ast.Subscript):
            node = node.value
        elif isinstance(node, ast.UnaryOp):
            node = node.operand
        elif isinstance(node, ast.BinOp):
            return _is_expression(node.left, names) or _is_expression(node.right, names)
        elif isinstance(node, ast.Compare):
            return any(_is_expression(side, names) for side in (node.left, *node.comparators))
        else:
            return isinstance(node, ast.Name) and (node.id in _ROOTS or node.id in names)


def _written_out(node: ast.AST, lists: dict[str, ast.AST]) -> int:
    """How many plain values ``node``, or the list its name is bound to, writes out; 0 for anything else."""
    node = lists.get(node.id, node) if isinstance(node, ast.Name) else node
    if not isinstance(node, ast.List | ast.Tuple) or not all(isinstance(e, ast.Constant) for e in node.elts):
        return 0
    return len(node.elts) if len(node.elts) <= _MAX_LOOPED else 0


def _attribute(node: ast.Attribute, names: set[str]) -> bool:
    if not isinstance(node.ctx, ast.Load) or isinstance(node.value, ast.Constant | ast.JoinedStr):
        return False
    on = node.value.id if isinstance(node.value, ast.Name) else None
    if on == "pl":
        return node.attr in _pl_names()
    if on == "cs" or (isinstance(node.value, ast.Attribute) and node.value.attr == "selectors"):
        return node.attr in _selectors()
    if on == "datetime":
        return node.attr in _DATE_MEMBERS
    return node.attr in _methods() and _is_expression(node.value, names)


def _allowed(node: ast.AST, names: set[str], lists: dict[str, ast.AST]) -> bool:
    if not isinstance(node, _NODES):
        return False
    if isinstance(node, ast.Attribute):
        return _attribute(node, names)
    if isinstance(node, ast.Constant):
        if isinstance(node.value, int | float) and abs(node.value) > _MAX_NUMBER:
            return False
        return not isinstance(node.value, complex | bytes) and node.value != "cross"
    if isinstance(node, ast.BinOp) and isinstance(node.op, ast.Mult | ast.Pow | ast.Mod):
        return _is_expression(node, names)
    if isinstance(node, ast.FormattedValue):
        return node.format_spec is None
    if isinstance(node, ast.keyword):
        return node.arg not in (None, "eager")
    if isinstance(node, ast.arguments):
        # A parameter holds an input only when nothing else can fill it.
        return not (node.defaults or node.kw_defaults or node.kwonlyargs or node.vararg or node.kwarg)
    if isinstance(node, ast.Call):
        return isinstance(node.func, ast.Attribute) or (isinstance(node.func, ast.Name) and node.func.id in _CALLS)
    if isinstance(node, ast.ListComp | ast.GeneratorExp):
        nested = any(isinstance(n, ast.ListComp | ast.GeneratorExp) for n in ast.walk(node.elt))
        return len(node.generators) == 1 and not nested and _written_out(node.generators[0].iter, lists) > 0
    return True


def _size(node: ast.AST, sizes: dict[str, int], lists: dict[str, ast.AST]) -> int:
    """The parts of ``node`` with each name counted as what it is bound to, a loop as many times as it goes round."""
    if isinstance(node, ast.Name):
        return sizes.get(node.id, 1)
    inside = 1 + sum(_size(child, sizes, lists) for child in ast.iter_child_nodes(node))
    if isinstance(node, ast.ListComp | ast.GeneratorExp):
        return inside * max(1, _written_out(node.generators[0].iter, lists))
    return inside


def _stays_in_size(body: list[ast.stmt], lists: dict[str, ast.AST]) -> bool:
    sizes: dict[str, int] = {}
    for statement in body:
        size = _size(statement, sizes, lists)
        if size > MAX_SIZE:
            return False
        for name in ast.walk(statement):
            if isinstance(name, ast.Name) and isinstance(name.ctx, ast.Store):
                sizes[name.id] = size
    return True


def _queries(nodes: list[ast.AST], stored: list[str], parameters: set[str]) -> set[str]:
    """The names that hold a query wherever the code reads them: the inputs, and a name every assignment gives a
    query. A name that is once given anything else, or bound in another way, is none."""
    names = parameters | {n.id for n in nodes if isinstance(n, ast.Name) and _INPUT.fullmatch(n.id)}
    other: set[str] = set()
    given: list[str] = []
    for node in sorted((n for n in nodes if isinstance(n, ast.Assign)), key=lambda n: n.lineno):
        target = node.targets[0]
        if len(node.targets) == 1 and isinstance(target, ast.Name):
            given.append(target.id)
            if _is_expression(node.value, names - other):
                names.add(target.id)
                continue
        other.update(n.id for t in node.targets for n in ast.walk(t) if isinstance(n, ast.Name))
    other.update(name for name in set(stored) if stored.count(name) != given.count(name))
    return names - other


def is_plain_polars(code: str) -> bool:
    """Whether ``code`` only builds a query out of its inputs (see the module)."""
    if len(code) > MAX_CODE:
        return False
    try:
        tree = ast.parse(code)
    except (SyntaxError, ValueError, RecursionError, MemoryError):
        return False
    nodes = list(ast.walk(tree))
    functions = [node for node in nodes if isinstance(node, ast.FunctionDef)]
    if len(functions) > 1 or any(f.decorator_list or f not in tree.body for f in functions):
        return False
    stored = [node.id for node in nodes if isinstance(node, ast.Name) and isinstance(node.ctx, ast.Store)]
    parameters = {node.arg for node in nodes if isinstance(node, ast.arg)}
    if (set(stored) | parameters | {f.name for f in functions}) & (_ROOTS | _CALLS | {"datetime"}):
        return False
    once = [
        (node.targets[0].id, node.value)
        for node in sorted((n for n in nodes if isinstance(n, ast.Assign)), key=lambda n: n.lineno)
        if len(node.targets) == 1
        and isinstance(node.targets[0], ast.Name)
        and stored.count(node.targets[0].id) == 1
        and node.targets[0].id not in parameters
    ]
    lists = dict(once)
    names = _queries(nodes, stored, parameters)
    if not all(_allowed(node, names, lists) for node in nodes):
        return False
    called = {n.func.attr for n in nodes if isinstance(n, ast.Call) and isinstance(n.func, ast.Attribute)}
    if "join" in called and called & _ROWS_FROM_ONE:
        return False
    body = [s for s in tree.body if s not in functions] + [s for f in functions for s in f.body]
    return _stays_in_size(body, lists)


__all__ = ["is_plain_polars"]
