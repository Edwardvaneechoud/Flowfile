import __future__

import ast
import base64
import datetime as _datetime
import decimal
import json
import os
import re
import symtable
import textwrap
import time
import types
import zoneinfo
from collections.abc import Callable, Sequence
from difflib import SequenceMatcher
from io import BytesIO
from typing import Any

import polars as pl


def _load_geopolars() -> types.ModuleType | None:
    """GeoPolars with its dtypes registered, or ``None`` where it is not installed or does not load.

    GeoPolars 0.1 raises for a geometry stored in a layout it does not compute on, such as the interleaved points
    GeoPandas writes, or with metadata it cannot read, and Polars turns that into a panic, so the file could no longer
    be read at all in a process that imported it. Such a column keeps the plain ``pl.Extension``.
    """
    try:
        import geopolars
        from geopolars.datatypes import registry

        kinds = (*registry.GEOMETRY_DTYPES, registry.BoxType, *registry.ENCODINGS)
    except Exception:
        return None

    def plain_when_unsupported(from_params: Callable) -> classmethod:
        def ext_from_params(cls, name, storage, metadata):
            try:
                dtype = from_params(name, storage, metadata)
                dtype._string_repr()  # Polars calls this next, and it raises for metadata that is no JSON object
                return dtype
            except ValueError:
                return pl.Extension(name, storage, metadata)

        return classmethod(ext_from_params)

    for kind in kinds:
        kind.ext_from_params = plain_when_unsupported(kind.ext_from_params)
    return geopolars


geopolars = _load_geopolars()


def _namespace(**members: Any) -> types.SimpleNamespace:
    """A stand-in for a module that exposes only ``members``.

    A real module carries imported submodules (``datetime.sys``, ``pl.config.os``) that reach ``os`` by
    attribute walk, so the sandbox hands user code these instead.
    """
    return types.SimpleNamespace(**members)


def _module_namespace(module: types.ModuleType) -> types.SimpleNamespace:
    """A namespace of ``module``'s public, non-module attributes, used for ``pl`` and its subpackages.

    Polars' submodules (``pl.config``, ``pl.plugins``) reach ``os``/``sys``, so they are dropped.
    ``shared/tests`` proves no module survives.
    """
    members = {}
    for name in dir(module):
        if name.startswith("_"):
            continue
        try:
            value = getattr(module, name)
        except Exception:
            continue
        if isinstance(value, types.ModuleType):
            continue
        members[name] = value
    return _namespace(**members)


_PL_SELECTORS = _module_namespace(pl.selectors)
_PL_EXPR = _module_namespace(pl.expr)
_PL = _module_namespace(pl)
_PL.selectors = _PL_SELECTORS
_PL.expr = _PL_EXPR
_GEO = _module_namespace(geopolars) if geopolars is not None else _namespace()

_DATETIME = _namespace(
    datetime=_datetime.datetime,
    date=_datetime.date,
    time=_datetime.time,
    timedelta=_datetime.timedelta,
    timezone=_datetime.timezone,
)
_ZONEINFO = _namespace(ZoneInfo=zoneinfo.ZoneInfo, ZoneInfoNotFoundError=zoneinfo.ZoneInfoNotFoundError)
_BASE64 = _namespace(
    b64encode=base64.b64encode,
    b64decode=base64.b64decode,
    urlsafe_b64encode=base64.urlsafe_b64encode,
    urlsafe_b64decode=base64.urlsafe_b64decode,
    b32encode=base64.b32encode,
    b32decode=base64.b32decode,
    b16encode=base64.b16encode,
    b16decode=base64.b16decode,
)
_DECIMAL = _namespace(
    Decimal=decimal.Decimal,
    Context=decimal.Context,
    getcontext=decimal.getcontext,
    localcontext=decimal.localcontext,
    InvalidOperation=decimal.InvalidOperation,
    ROUND_HALF_UP=decimal.ROUND_HALF_UP,
    ROUND_HALF_EVEN=decimal.ROUND_HALF_EVEN,
    ROUND_DOWN=decimal.ROUND_DOWN,
    ROUND_UP=decimal.ROUND_UP,
    ROUND_FLOOR=decimal.ROUND_FLOOR,
    ROUND_CEILING=decimal.ROUND_CEILING,
)
_TIME = _namespace(
    time=time.time,
    time_ns=time.time_ns,
    perf_counter=time.perf_counter,
    perf_counter_ns=time.perf_counter_ns,
    monotonic=time.monotonic,
    monotonic_ns=time.monotonic_ns,
    sleep=time.sleep,
    strftime=time.strftime,
    strptime=time.strptime,
    gmtime=time.gmtime,
    localtime=time.localtime,
    struct_time=time.struct_time,
)


def remove_comments_and_docstrings(source: str) -> str:
    """
    Remove comments and docstrings from Python source code.

    Args:
        source: Python source code as string

    Returns:
        Cleaned Python source code
    """
    if not source.strip():
        return ""

    def remove_comments_from_line(line: str) -> str:
        """Remove comments while preserving string literals."""
        result = []
        i = 0
        in_string = False
        string_char = None

        while i < len(line):
            char = line[i]

            if char in ('"', "'"):
                if i > 0 and line[i - 1] == "\\":
                    result.append(char)
                    i += 1
                    continue

                if not in_string:
                    in_string = True
                    string_char = char
                elif string_char == char:
                    in_string = False
                    string_char = None

            elif char == "#" and not in_string:
                break

            result.append(char)
            i += 1

        return "".join(result).rstrip()

    lines = [remove_comments_from_line(line) for line in source.splitlines()]
    source = "\n".join(line for line in lines if line.strip())

    try:
        tree = ast.parse(source)
    except SyntaxError:
        return source

    class DocstringRemover(ast.NodeTransformer):
        def visit_Module(self, node):
            while (
                node.body
                and isinstance(node.body[0], ast.Expr)
                and isinstance(node.body[0].value, ast.Constant)
                and isinstance(node.body[0].value.value, str)
            ):
                node.body.pop(0)
            return self.generic_visit(node)

        def visit_FunctionDef(self, node):
            if (
                node.body
                and isinstance(node.body[0], ast.Expr)
                and isinstance(node.body[0].value, ast.Constant)
                and isinstance(node.body[0].value.value, str)
            ):
                node.body.pop(0)
            return self.generic_visit(node)

        def visit_ClassDef(self, node):
            if (
                node.body
                and isinstance(node.body[0], ast.Expr)
                and isinstance(node.body[0].value, ast.Constant)
                and isinstance(node.body[0].value.value, str)
            ):
                node.body.pop(0)
            return self.generic_visit(node)

        def visit_AsyncFunctionDef(self, node):
            if (
                node.body
                and isinstance(node.body[0], ast.Expr)
                and isinstance(node.body[0].value, ast.Constant)
                and isinstance(node.body[0].value.value, str)
            ):
                node.body.pop(0)
            return self.generic_visit(node)

        def visit_Expr(self, node):
            if isinstance(node.value, ast.Constant) and isinstance(node.value.value, str):
                return None
            return self.generic_visit(node)

    try:
        tree = DocstringRemover().visit(tree)
        ast.fix_missing_locations(tree)
        result = ast.unparse(tree)
        return "\n".join(line for line in result.splitlines() if line.strip())
    except Exception:
        return source


def _lone_def(code: str) -> ast.FunctionDef | ast.AsyncFunctionDef | None:
    """The one top-level def of ``code`` (after an optional module docstring), plain or not, else ``None``."""
    try:
        body = ast.parse(textwrap.dedent(code).strip()).body
    except SyntaxError:
        return None
    if body and isinstance(body[0], ast.Expr) and isinstance(getattr(body[0].value, "value", None), str):
        body = body[1:]
    if len(body) == 1 and isinstance(body[0], ast.FunctionDef | ast.AsyncFunctionDef):
        return body[0]
    return None


def function_form(code: str) -> ast.FunctionDef | None:
    """The ``def`` of function-form Polars Code, else ``None`` (snippet form, or code that does not parse).

    Function form is code whose top level is exactly one undecorated ``def``, optionally after a module
    docstring; the node calls it with its inputs, in connection order, and its ``return`` is the output.
    """
    entry = _lone_def(code)
    if isinstance(entry, ast.FunctionDef) and not entry.decorator_list:
        return entry
    return None


def unrunnable_def_error(code: str) -> str | None:
    """Why a lone top-level def is not function form: it is async or decorated, which Polars Code cannot run."""
    entry = _lone_def(code)
    if entry is None or not (isinstance(entry, ast.AsyncFunctionDef) or entry.decorator_list):
        return None
    what = "async" if isinstance(entry, ast.AsyncFunctionDef) else "decorated"
    return f"`{entry.name}` is {what}: Polars Code runs a plain `def` (no `async`, no decorator)"


def function_form_error(entry: ast.FunctionDef, num_inputs: int) -> str | None:
    """Why ``entry`` cannot run as the node's code with ``num_inputs`` frames, or ``None`` when it can."""
    if not _returns_a_value(entry):
        return f"`{entry.name}` returns nothing: end it with `return <frame>`, which is the node's output"
    args = entry.args
    keywords = [arg.arg for arg, default in zip(args.kwonlyargs, args.kw_defaults, strict=True) if default is None]
    if keywords:
        names = ", ".join(f"`{name}`" for name in keywords)
        return f"`{entry.name}` has keyword-only {names} without a default: the node passes its inputs by position"
    positional = len(args.posonlyargs) + len(args.args)
    required = positional - len(args.defaults)
    if required <= num_inputs <= positional or (args.vararg and num_inputs >= required):
        return None
    if args.vararg:
        takes = f"at least {_count(required, 'frame')}"
    elif required == positional:
        takes = _count(positional, "frame")
    elif required == 0:
        takes = f"up to {_count(positional, 'frame')}"
    else:
        takes = f"{required} to {_count(positional, 'frame')}"
    return (
        f"`{entry.name}` takes {takes} but the node has {_count(num_inputs, 'input')}: "
        "give it one parameter per connected input"
    )


def _returns_a_value(entry: ast.FunctionDef) -> bool:
    """Whether ``entry`` has a ``return <value>`` of its own (not one of a function nested in it)."""
    stack: list[ast.AST] = list(entry.body)
    while stack:
        node = stack.pop()
        if isinstance(node, ast.Return) and node.value is not None:
            return True
        if not isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef | ast.Lambda | ast.ClassDef):
            stack.extend(ast.iter_child_nodes(node))
    return False


def _count(number: int, noun: str) -> str:
    return f"{number} {noun}" if number == 1 else f"{number or 'no'} {noun}s"


_INPUT_NAME = re.compile(r"input_df(?:_[1-9]\d*)?")


def _input_names(num_inputs: int) -> list[str]:
    """The names snippet code gets its inputs under, as ``_wrap_in_function`` passes them."""
    if num_inputs == 1:
        return ["input_df"]
    return [f"input_df_{i + 1}" for i in range(num_inputs)]


def _inputs_sentence(num_inputs: int | None, inputs: list[str]) -> str:
    if num_inputs is None:
        return "the node's input is `input_df`"
    if not inputs:
        return "the node has no input"
    named = " and ".join(f"`{name}`" for name in inputs)
    return f"its {'input is' if len(inputs) == 1 else 'inputs are'} {named}"


def _names_read(tree: ast.AST) -> set[str]:
    """Every name ``tree`` reads, but for an ``except`` clause's class, which is looked up only once it catches."""
    lazy = {
        id(name)
        for node in ast.walk(tree)
        if isinstance(node, ast.ExceptHandler) and node.type is not None
        for name in ast.walk(node.type)
    }
    return {
        node.id
        for node in ast.walk(tree)
        if isinstance(node, ast.Name) and isinstance(node.ctx, ast.Load) and id(node) not in lazy
    }


_OWN_SCOPE = (
    ast.Lambda,
    ast.FunctionDef,
    ast.AsyncFunctionDef,
    ast.ClassDef,
    ast.ListComp,
    ast.SetComp,
    ast.DictComp,
    ast.GeneratorExp,
)


def _in_this_scope(nodes: list[ast.AST]) -> list[ast.AST]:
    """``nodes`` and what they hold, without the insides of a function, lambda, class or comprehension among them."""
    found: list[ast.AST] = []
    stack = list(nodes)
    while stack:
        node = stack.pop()
        found.append(node)
        if not isinstance(node, _OWN_SCOPE):
            stack.extend(ast.iter_child_nodes(node))
    return found


def _used_before_assignment(body: list[ast.stmt], assigned: set[str]) -> str | None:
    """A name one of ``body``'s leading statements reads before the code has assigned it, else ``None``.

    ``body`` runs as a function's (snippet code is wrapped in one), so a name it assigns anywhere at its own level
    is local from its first line, and reading it earlier fails whatever the sandbox provides under that name:
    ``lf = lf.with_columns(...)`` with no ``lf`` yet. Only the leading assignments, expressions and ``return`` are
    read, each always reached; a compound statement ends the walk, since what it assigns depends on the path taken.
    ``assigned`` holds what is bound on entry (the parameters).
    """
    level = _in_this_scope(list(body))
    outer = {name for node in level if isinstance(node, ast.Global | ast.Nonlocal) for name in node.names}
    local = {node.id for node in level if isinstance(node, ast.Name) and not isinstance(node.ctx, ast.Load)} - outer
    assigned = set(assigned)
    for statement in body:
        if not isinstance(statement, ast.Assign | ast.AnnAssign | ast.AugAssign | ast.Expr | ast.Return):
            return None
        parts = _in_this_scope([statement])
        reads = [node.id for node in parts if isinstance(node, ast.Name) and isinstance(node.ctx, ast.Load)]
        if isinstance(statement, ast.AugAssign) and isinstance(statement.target, ast.Name):
            reads.append(statement.target.id)
        early = sorted(name for name in set(reads) if name in local and name not in assigned)
        if early:
            return early[0]
        if isinstance(statement, ast.Return):
            return None
        assigned |= {node.id for node in parts if isinstance(node, ast.Name) and isinstance(node.ctx, ast.Store)}
    return None


def _returns_at_top_level(tree: ast.Module) -> bool:
    """Whether snippet code has a ``return <value>`` of its own, outside any function, lambda or class in it."""
    stack: list[ast.AST] = list(tree.body)
    while stack:
        node = stack.pop()
        if isinstance(node, ast.Return) and node.value is not None:
            return True
        if not isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef | ast.Lambda | ast.ClassDef):
            stack.extend(ast.iter_child_nodes(node))
    return False


def _assigns_attribute(target: ast.AST) -> bool:
    """Whether an assignment target rebinds an attribute (``pl.X = …``, ``lf.sink = …``), unpacking included.

    Item assignment (``d['k'] = …``) stays allowed. Attribute rebinding is refused because it is how user
    code would patch a shared Polars function for a later task.
    """
    if isinstance(target, ast.Attribute):
        return True
    if isinstance(target, ast.Tuple | ast.List):
        return any(_assigns_attribute(element) for element in target.elts)
    if isinstance(target, ast.Starred):
        return _assigns_attribute(target.value)
    return False


STALE_PLAN_MESSAGE = (
    "This Polars Code step holds a query plan saved by an older Polars, which this version cannot load. "
    "flowfile_frame writes such a plan for an operation it cannot express as code: rebuild the step from code."
)

_STALE_PLAN_MARKERS = ("DSL_SCHEMA_HASH", "DSL_VERSION", "could not deserialize input into an expression")


def _stale_plan_guard(function: Callable) -> Callable:
    """``function``, with a Polars error loading a plan saved by another Polars raised as ``STALE_PLAN_MESSAGE``."""

    def _guarded(*frames):
        try:
            return function(*frames)
        except pl.exceptions.ComputeError as e:
            if any(marker in str(e) for marker in _STALE_PLAN_MARKERS):
                raise ValueError(STALE_PLAN_MESSAGE) from e
            raise

    return _guarded


PLAN_LOAD_REFUSED_MESSAGE = (
    "This Polars Code step loads a serialized Polars plan, which can run arbitrary code, so this server does not "
    "allow it: rebuild the step from code."
)


def plan_loads_refused() -> bool:
    """Whether the sandbox refuses ``deserialize``: on a multi-user server (``FLOWFILE_MODE`` docker or server).

    Read per call, like ``flowfile_core.auth.sharing``. A desktop or pip user already runs their own Python, and
    flowfile_frame writes a pickled plan for a function it cannot spell as code.
    """
    return os.environ.get("FLOWFILE_MODE", "electron") in ("docker", "server")


IN_PROCESS_REFUSED_MESSAGE = "On a multi-user server Polars Code runs on a kernel, never in a server process."


def refuse_in_process_on_server() -> None:
    """Raise ``IN_PROCESS_REFUSED_MESSAGE`` on a multi-user server, the mode ``plan_loads_refused`` reads.

    The sandbox limits the names code can use, which is no boundary for code that means to leave it, so the
    processes that hold a server's secrets (core, the worker, a run's children) call this before they run Polars
    Code. A kernel's environment has no ``FLOWFILE_MODE``, so the same sandbox runs the code in the person's own
    kernel.
    """
    if plan_loads_refused():
        raise PermissionError(IN_PROCESS_REFUSED_MESSAGE)


_PLAN_BYTE_KEYS = frozenset({"List", "Series", "Binary"})
_CALLABLE_PLAN_KEYS = frozenset({"AnonymousFunction", "callback", "Map"})
_CALLABLE_KEY_FRAGMENTS = ("python", "opaque", "udf", "pickle", "plugin")
_PLAN_NAMES = frozenset({"pl", "BytesIO"})


def _unique_keys(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    keys = [key for key, _ in pairs]
    if len(set(keys)) != len(keys):
        raise ValueError("duplicate key in plan")
    return dict(pairs)


def _is_byte_list(value: list) -> bool:
    return bool(value) and all(type(item) is int and 0 <= item <= 255 for item in value)


def _plan_part_is_inert(value: Any, key: str | None = None) -> bool:
    if isinstance(value, dict):
        return all(
            name not in _CALLABLE_PLAN_KEYS
            and not any(fragment in name.lower() for fragment in _CALLABLE_KEY_FRAGMENTS)
            and _plan_part_is_inert(part, name)
            for name, part in value.items()
        )
    if isinstance(value, list):
        if _is_byte_list(value) and key not in _PLAN_BYTE_KEYS:
            return False
        return all(_plan_part_is_inert(part) for part in value)
    return True


def expression_plan_is_inert(plan: str | bytes) -> bool:
    """Whether a JSON expression plan holds nothing Polars would unpickle or load as a plugin.

    Polars unpickles a Python function wherever its plan carries one (``map_elements``, ``fold``, ``name.map``),
    as bytes. Bytes are accepted only as the value of a literal (``List``, ``Series``, ``Binary``, which Polars reads
    as Arrow IPC or raw bytes), and no key may name a callable. The plan is parsed, not searched, so whitespace or
    ``\\u`` escapes cannot hide a key, and a duplicated key refuses it.
    """
    try:
        return _plan_part_is_inert(json.loads(plan, object_pairs_hook=_unique_keys))
    except (ValueError, TypeError, RecursionError):
        return False


def _bound_names(tree: ast.AST) -> set[str]:
    """Every name ``tree`` binds anywhere: assignment targets, parameters, definitions, ``global``, handlers."""
    names: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Name) and not isinstance(node.ctx, ast.Load):
            names.add(node.id)
        elif isinstance(node, ast.arg):
            names.add(node.arg)
        elif isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef | ast.ClassDef):
            names.add(node.name)
        elif isinstance(node, ast.Global | ast.Nonlocal):
            names.update(node.names)
        elif isinstance(node, ast.ExceptHandler | ast.MatchAs | ast.MatchStar) and node.name:
            names.add(node.name)
        elif isinstance(node, ast.MatchMapping) and node.rest:
            names.add(node.rest)
        elif type(node).__name__ in ("TypeVar", "ParamSpec", "TypeVarTuple"):
            names.add(node.name)
    return names


def uses_geopolars(code: str) -> bool:
    """Whether *code* reads the sandbox's ``geo`` or the ``.geo`` namespace of an expression.

    A column named ``geo`` (``pl.col.geo``) does not count, nor does a ``geo`` the code binds itself where it reads it.
    """
    code = textwrap.dedent(code).strip()
    try:
        tree = ast.parse(code)
        module = symtable.symtable(code, "<polars_code>", "exec")
    except SyntaxError:
        return False
    for node in ast.walk(tree):
        if isinstance(node, ast.Attribute) and node.attr == "geo" and ast.unparse(node.value) not in ("pl.col", "col"):
            return True
    if "geo" in module.get_identifiers() and module.lookup("geo").is_assigned():
        return False
    scopes = [module]
    while scopes:
        scope = scopes.pop()
        scopes.extend(scope.get_children())
        if "geo" in scope.get_identifiers():
            name = scope.lookup("geo")
            if name.is_referenced() and (scope is module or name.is_global()):
                return True
    return False


def _is_inert_expression_load(call: ast.Call) -> bool:
    """Whether ``call`` is ``pl.Expr.deserialize(BytesIO(<bytes literal>), format='json')`` over an inert plan.

    This is the form flowfile_frame writes for an expression it cannot spell as code; every other
    ``deserialize`` can unpickle, so the validator refuses it.
    """
    func = call.func
    if not (
        isinstance(func, ast.Attribute)
        and func.attr == "deserialize"
        and isinstance(func.value, ast.Attribute)
        and func.value.attr == "Expr"
        and isinstance(func.value.value, ast.Name)
        and func.value.value.id == "pl"
    ):
        return False
    if len(call.args) != 1 or len(call.keywords) != 1:
        return False
    keyword = call.keywords[0]
    if keyword.arg != "format" or not (isinstance(keyword.value, ast.Constant) and keyword.value.value == "json"):
        return False
    source = call.args[0]
    if not (
        isinstance(source, ast.Call)
        and isinstance(source.func, ast.Name)
        and source.func.id == "BytesIO"
        and len(source.args) == 1
        and not source.keywords
        and isinstance(source.args[0], ast.Constant)
        and isinstance(source.args[0].value, bytes)
    ):
        return False
    return expression_plan_is_inert(source.args[0].value)


def _refuse_plan_loads(tree: ast.AST) -> None:
    """Raise ``PLAN_LOAD_REFUSED_MESSAGE`` for any ``deserialize`` in ``tree`` but an inert expression load.

    A class pattern's keyword (``case pl.LazyFrame(deserialize=load)``) reads that attribute too, so it counts.
    """
    inert_loads = {
        id(node.func) for node in ast.walk(tree) if isinstance(node, ast.Call) and _is_inert_expression_load(node)
    }
    if inert_loads and _PLAN_NAMES & _bound_names(tree):
        raise ValueError(PLAN_LOAD_REFUSED_MESSAGE)
    for node in ast.walk(tree):
        if isinstance(node, ast.Attribute) and node.attr == "deserialize" and id(node) not in inert_loads:
            raise ValueError(PLAN_LOAD_REFUSED_MESSAGE)
        if isinstance(node, ast.MatchClass) and "deserialize" in node.kwd_attrs:
            raise ValueError(PLAN_LOAD_REFUSED_MESSAGE)


def _string_literal(node: ast.AST) -> str | None:
    return node.value if isinstance(node, ast.Constant) and isinstance(node.value, str) else None


def _is_col_call(call: ast.Call) -> bool:
    if isinstance(call.func, ast.Name):
        return call.func.id == "col"
    return (
        isinstance(call.func, ast.Attribute)
        and call.func.attr == "col"
        and isinstance(call.func.value, ast.Name)
        and call.func.value.id == "pl"
    )


def _col_call_names(call: ast.Call) -> list[str]:
    names: list[str] = []
    for arg in call.args:
        literal = _string_literal(arg)
        if literal is not None:
            names.append(literal)
        elif isinstance(arg, ast.List | ast.Tuple | ast.Set):
            for elt in arg.elts:
                elt_literal = _string_literal(elt)
                if elt_literal is not None:
                    names.append(elt_literal)
    return names


def _is_polars_selector_pattern(name: str) -> bool:
    return name == "*" or (len(name) >= 2 and name.startswith("^") and name.endswith("$"))


def _nearest_column(name: str, columns: Sequence[str]) -> str:
    """Closest column in ``columns`` to ``name``, favouring case-insensitive, word and stripped matches."""
    lower = name.lower()
    for col in columns:
        if col.lower() == lower:
            return col
    norm = re.sub(r"[^a-z0-9]+", " ", lower).strip()
    norm_tokens = set(norm.split()) if norm else set()

    def score(col: str) -> tuple[float, int, float, float]:
        col_lower = col.lower()
        col_norm = re.sub(r"[^a-z0-9]+", " ", col_lower).strip()
        col_tokens = set(col_norm.split()) if col_norm else set()
        token_overlap = len(norm_tokens & col_tokens) / max(len(norm_tokens), 1) if norm_tokens and col_tokens else 0.0
        contains = int(bool(norm and col_norm and (norm in col_norm or col_norm in norm)))
        norm_ratio = SequenceMatcher(None, norm, col_norm).ratio() if norm and col_norm else 0.0
        raw_ratio = SequenceMatcher(None, lower, col_lower).ratio()
        return (token_overlap, contains, max(norm_ratio, raw_ratio), raw_ratio)

    return max(columns, key=score)


_KWARG_COLUMN_METHODS = frozenset({"with_columns", "select", "agg"})
_PARALLEL_EXPR_METHODS = frozenset({"with_columns", "select", "agg"})


def _kwarg_value(call: ast.Call, name: str) -> ast.AST | None:
    for kw in call.keywords:
        if kw.arg == name:
            return kw.value
    return None


def _record_created_columns(call: ast.Call, known: set[str], created: set[str], sink: set[str]) -> None:
    """Record column names that ``call`` defines into ``sink`` so later expressions see them."""
    if not isinstance(call.func, ast.Attribute):
        return
    method = call.func.attr
    if method == "alias":
        target = _string_literal(call.args[0]) if call.args else None
        if target is None:
            kw_val = _kwarg_value(call, "name")
            target = _string_literal(kw_val) if kw_val is not None else None
        if target:
            sink.add(target)
    elif method in _KWARG_COLUMN_METHODS:
        for kw in call.keywords:
            if kw.arg is not None:
                sink.add(kw.arg)
    elif method == "group_by":
        for kw in call.keywords:
            if kw.arg is not None and kw.arg != "maintain_order":
                sink.add(kw.arg)
    elif method == "rename":
        mapping = call.args[0] if call.args else _kwarg_value(call, "mapping")
        if isinstance(mapping, ast.Dict):
            for val in mapping.values:
                literal = _string_literal(val)
                if literal:
                    sink.add(literal)
    elif method in ("with_row_index", "with_row_count"):
        default = "index" if method == "with_row_index" else "row_nr"
        arg_val = call.args[0] if call.args else _kwarg_value(call, "name")
        literal = _string_literal(arg_val) if arg_val is not None else None
        sink.add(literal if literal is not None else default)
    elif method in ("unpivot", "melt"):
        var_arg = _kwarg_value(call, "variable_name")
        val_arg = _kwarg_value(call, "value_name")
        var_name = _string_literal(var_arg) if var_arg is not None else None
        val_name = _string_literal(val_arg) if val_arg is not None else None
        sink.add(var_name if var_name is not None else "variable")
        sink.add(val_name if val_name is not None else "value")
    elif (
        method in ("prefix", "suffix") and isinstance(call.func.value, ast.Attribute) and call.func.value.attr == "name"
    ):
        affix = _string_literal(call.args[0]) if call.args else None
        if affix:
            existing = known | created
            if method == "prefix":
                sink.update(f"{affix}{col}" for col in existing)
            else:
                sink.update(f"{col}{affix}" for col in existing)
    elif method == "join":
        suffix_arg = _kwarg_value(call, "suffix")
        suffix = _string_literal(suffix_arg) if suffix_arg is not None else None
        effective_suffix = suffix if suffix is not None else "_right"
        sink.update(f"{col}{effective_suffix}" for col in (known | created))
    elif (
        method in ("DataFrame", "LazyFrame", "from_dict")
        and isinstance(call.func.value, ast.Name)
        and call.func.value.id == "pl"
    ):
        data_arg = call.args[0] if call.args else _kwarg_value(call, "data")
        if isinstance(data_arg, ast.Dict):
            for key in data_arg.keys:
                literal = _string_literal(key) if key is not None else None
                if literal:
                    sink.add(literal)
    elif method == "Series" and isinstance(call.func.value, ast.Name) and call.func.value.id == "pl":
        name_arg = call.args[0] if call.args else _kwarg_value(call, "name")
        literal = _string_literal(name_arg) if name_arg is not None else None
        if literal:
            sink.add(literal)


class PolarsCodeParser:
    """
    Securely executes Polars code with restricted access to Python functionality.
    Supports multiple input DataFrames or no input DataFrames.
    """

    def __init__(self):
        self.safe_globals = {
            "__builtins__": {},
            # Polars functionality (narrow namespaces, never the raw modules)
            "pl": _PL,
            "cs": _PL_SELECTORS,
            "col": pl.col,
            "lit": pl.lit,
            "expr": _PL_EXPR,
            "geo": _GEO,
            # Polars datatypes - added directly
            "Int8": pl.Int8,
            "Int16": pl.Int16,
            "Int32": pl.Int32,
            "Int64": pl.Int64,
            "Int128": pl.Int128,
            "UInt8": pl.UInt8,
            "UInt16": pl.UInt16,
            "UInt32": pl.UInt32,
            "UInt64": pl.UInt64,
            "UInt128": pl.UInt128,
            "Float16": pl.Float16,
            "Float32": pl.Float32,
            "Float64": pl.Float64,
            "Boolean": pl.Boolean,
            "String": pl.String,
            "Utf8": pl.Utf8,
            "Binary": pl.Binary,
            "Null": pl.Null,
            "List": pl.List,
            "Array": pl.Array,
            "Struct": pl.Struct,
            "Object": pl.Object,
            "Date": pl.Date,
            "Time": pl.Time,
            "Datetime": pl.Datetime,
            "Duration": pl.Duration,
            "Categorical": pl.Categorical,
            "Decimal": pl.Decimal,
            "Enum": pl.Enum,
            "Unknown": pl.Unknown,
            # Basic Python built-ins
            "print": print,
            "len": len,
            "range": range,
            "enumerate": enumerate,
            "zip": zip,
            "list": list,
            "dict": dict,
            "set": set,
            "str": str,
            "int": int,
            "float": float,
            "bool": bool,
            "True": True,
            "False": False,
            "None": None,
            "time": _TIME,
            "BytesIO": BytesIO,
            "base64": _BASE64,
            "datetime": _DATETIME,
            "decimal": _DECIMAL,
            "zoneinfo": _ZONEINFO,
            "ZoneInfo": zoneinfo.ZoneInfo,
        }

    @staticmethod
    def _validate_code(code: str) -> None:
        """
        Validate code for security concerns before execution.
        """
        # Blocked function names that can be used to escape the sandbox
        _blocked_functions = {
            "exec",
            "eval",
            "compile",
            "__import__",
            "globals",
            "locals",
            "getattr",
            "setattr",
            "delattr",
            "vars",
            "dir",
            "open",
            "breakpoint",
            "input",
            "memoryview",
            "super",
            "classmethod",
            "staticmethod",
            "property",
        }
        try:
            tree = ast.parse(code)
            if plan_loads_refused():
                _refuse_plan_loads(tree)
            for node in ast.walk(tree):
                if isinstance(node, ast.Import | ast.ImportFrom):
                    raise ValueError("Import statements are not allowed")

                if isinstance(node, ast.Call):
                    if isinstance(node.func, ast.Name):
                        if node.func.id in _blocked_functions:
                            raise ValueError(f"Function '{node.func.id}' is not allowed")

                if isinstance(node, ast.Attribute):
                    if node.attr.startswith("_"):
                        raise ValueError(f"Access to '{node.attr}' is not allowed")

                if isinstance(node, ast.MatchClass):
                    # A class pattern's keyword reads that attribute of the subject.
                    for name in node.kwd_attrs:
                        if name.startswith("_"):
                            raise ValueError(f"Access to '{name}' is not allowed")

                if isinstance(node, ast.Assign | ast.AugAssign | ast.AnnAssign | ast.Delete):
                    targets = node.targets if isinstance(node, ast.Assign | ast.Delete) else [node.target]
                    for target in targets:
                        if _assigns_attribute(target):
                            raise ValueError("Assigning to an attribute is not allowed")

                if isinstance(node, ast.Constant) and isinstance(node.value, str):
                    if re.search(r"__\w+__", node.value):
                        raise ValueError("Strings containing dunder patterns are not allowed")

        except SyntaxError as e:
            raise ValueError(f"Invalid Python syntax: {str(e)}") from e

    def _wrap_in_function(self, code: str, num_inputs: int = 1) -> str:
        """
        Wraps code in a function definition that can accept multiple input DataFrames or none.

        Args:
            code: The code to wrap
            num_inputs: Number of expected input DataFrames (0 for none)

        Returns:
            Wrapped code as a function
        """
        # Dedent the code first to handle various indentation styles
        code = textwrap.dedent(code).strip()

        if num_inputs == 0:
            function_def = "def _transform():\n"
        elif num_inputs == 1:
            function_def = "def _transform(input_df):\n"
        else:
            params = ", ".join([f"input_df_{i+1}" for i in range(num_inputs)])
            function_def = f"def _transform({params}):\n"

        if "\n" not in code:
            if self._is_expression(code):
                return function_def + f"    return {code}"
            else:
                return function_def + f"    {code}\n    return output_df"

        indented_code = "\n".join(f"    {line}" for line in code.split("\n"))
        return function_def + indented_code + "\n    return output_df"

    def get_executable(self, code: str, num_inputs: int = 1) -> Callable:
        """
        Securely get a function that can be executed with multiple DataFrames or none.

        Args:
            code: The code to execute
            num_inputs: Number of expected input DataFrames (0 for none)

        Returns:
            Callable: A function that takes the specified number of DataFrames
        """
        code = remove_comments_and_docstrings(code)
        code = textwrap.dedent(code).strip()
        self._validate_code(code)
        if geopolars is None and uses_geopolars(code):
            raise ValueError('`geo` needs GeoPolars, which is not installed here: pip install "flowfile[geo]"')

        entry = function_form(code)
        if entry is not None:
            error = function_form_error(entry, num_inputs)
            if error is not None:
                raise ValueError(error)
            return self._function_form_executable(code, entry.name)
        error = unrunnable_def_error(code)
        if error is not None:
            raise ValueError(error)

        wrapped_code = self._wrap_in_function(code, num_inputs)
        try:
            local_namespace: dict[str, Any] = {}

            exec(wrapped_code, self._fresh_globals(), local_namespace)

            transform_func = local_namespace["_transform"]
        except Exception as e:
            raise ValueError(f"Error executing code: {str(e)}") from e

        return _stale_plan_guard(transform_func)

    def _fresh_globals(self) -> dict[str, Any]:
        """A copy of the sandbox globals for one executable, builtins included.

        No task can then rebind a name (``global col``, ``__builtins__[...] = ...``) for the tasks after it.
        """
        namespace = dict(self.safe_globals)
        namespace["__builtins__"] = dict(self.safe_globals["__builtins__"])
        return namespace

    def _function_form_executable(self, code: str, name: str) -> Callable:
        """The ``def`` of function-form code, called with the node's inputs positionally as LazyFrames.

        The code runs in its own copy of the sandbox globals (one namespace, so the shared globals
        never see it) and its annotations are never evaluated, so they are documentation only.
        """
        namespace = self._fresh_globals()
        try:
            flags = __future__.annotations.compiler_flag
            compiled = compile(code, "<polars_code>", "exec", flags=flags, dont_inherit=True)
            exec(compiled, namespace)
        except Exception as e:
            raise ValueError(f"Error executing code: {str(e)}") from e
        function = namespace[name]

        def _call(*frames):
            result = function(*(frame.lazy() for frame in frames))
            if not isinstance(result, pl.LazyFrame | pl.DataFrame):
                raise ValueError(f"`{name}` returned {type(result).__name__}, not a Polars LazyFrame or DataFrame")
            return result

        return _stale_plan_guard(_call)

    def validate_code(self, code: str):
        """
        Validate code for security concerns before execution
        """
        code = remove_comments_and_docstrings(code)
        code = textwrap.dedent(code).strip()
        self._validate_code(code)

    def contract_error(self, code: str, num_inputs: int | None = None) -> str | None:
        """Why ``code`` cannot give the node its output, read without running it; ``None`` when nothing rules it out.

        It names only what fails for certain, so code is never refused for a guess: a function whose signature does
        not fit ``num_inputs`` or that returns nothing, a lone ``def`` the node cannot run, a name the code reads
        that the sandbox does not provide, that is no input of the node and that the code binds nowhere (a name bound
        anywhere counts as bound everywhere, whatever the order or scope), a name one of the leading statements reads
        before the code has assigned it (:func:`_used_before_assignment`), and snippet code that neither assigns
        ``output_df`` nor returns a value. Column names, types and anything that depends on the data are not looked
        at. ``num_inputs=None`` is for inputs not known yet: every ``input_df`` / ``input_df_<n>`` then counts as an
        input and a function's parameters are not counted. Code that does not parse answers ``None``; the syntax
        error is :meth:`validate_code`'s to report.
        """
        code = textwrap.dedent(remove_comments_and_docstrings(code)).strip()
        try:
            tree = ast.parse(code)
        except SyntaxError:
            return None
        entry = function_form(code)
        if entry is not None:
            signature = function_form_error(entry, num_inputs) if num_inputs is not None else None
            if signature is None and not _returns_a_value(entry):
                signature = f"`{entry.name}` returns nothing: end it with `return <frame>`, which is the node's output"
            if signature is not None:
                return signature
            inputs: list[str] = []
            has_inputs = "the function's own parameters are its inputs"
            body, on_entry = entry.body, {node.arg for node in ast.walk(entry.args) if isinstance(node, ast.arg)}
        else:
            unrunnable = unrunnable_def_error(code)
            if unrunnable is not None:
                return unrunnable
            inputs = [] if num_inputs is None else _input_names(num_inputs)
            has_inputs = _inputs_sentence(num_inputs, inputs)
            body, on_entry = tree.body, set(inputs)
        provided = set(self.safe_globals) - {"__builtins__"}
        unknown = sorted(
            name
            for name in _names_read(tree) - provided - _bound_names(tree) - set(inputs)
            if not (entry is None and num_inputs is None and _INPUT_NAME.fullmatch(name))
        )
        if unknown:
            names = ", ".join(f"`{name}`" for name in unknown)
            return (
                f"{names} {'is' if len(unknown) == 1 else 'are'} not defined: {has_inputs}, and besides that the code "
                "can use only the names it assigns itself, `pl`, `col`, `lit`, `cs`, the Polars data types and the "
                "builtins len, range, enumerate, zip, list, dict, set, str, int, float, bool and print"
            )
        early = _used_before_assignment(body, on_entry)
        if early is not None:
            return f"`{early}` is read before the code assigns it: {has_inputs}"
        if entry is None and not self._is_expression(code) and not _returns_at_top_level(tree):
            if "output_df" not in _bound_names(tree):
                return (
                    "the code never assigns `output_df`: end snippet code with `output_df = <frame>`, or write it as "
                    "one `def` that returns the frame"
                )
        return None

    def unknown_column_warnings(self, code: str, input_columns: Sequence[str]) -> list[str]:
        """One warning sentence per literal ``pl.col`` / ``col`` name absent from ``input_columns`` and earlier writes.

        Returns no warning for ``*``, ``^...$`` regex selectors, non-literal arguments, or code that does not parse.
        Columns created earlier via ``.alias(...)``, keyword expressions, ``.rename(...)``, ``.with_row_index(...)``,
        ``.unpivot(...)``, ``.name.prefix/suffix(...)`` or ``.join(...)`` are recognised in left-to-right order.
        """
        if not input_columns:
            return []
        source = textwrap.dedent(code).strip()
        try:
            tree = ast.parse(source)
        except SyntaxError:
            return []
        entry = function_form(source)
        body: Sequence[ast.AST] = entry.body if entry is not None else tree.body
        known = set(input_columns)
        created: set[str] = set()
        warned: set[str] = set()
        warnings: list[str] = []

        def visit(node: ast.AST, sink: set[str]) -> None:
            if isinstance(node, ast.Call):
                visit(node.func, sink)
                is_parallel = isinstance(node.func, ast.Attribute) and node.func.attr in _PARALLEL_EXPR_METHODS
                arg_sink = set() if is_parallel else sink
                for arg in node.args:
                    visit(arg, arg_sink)
                for kw in node.keywords:
                    visit(kw.value, arg_sink)
                if _is_col_call(node):
                    for name in _col_call_names(node):
                        if _is_polars_selector_pattern(name):
                            continue
                        if name not in known and name not in created and name not in warned:
                            warned.add(name)
                            nearest = _nearest_column(name, input_columns)
                            warnings.append(
                                f'Polars code references column "{name}", which is not in the input schema '
                                f'(nearest input column: "{nearest}").'
                            )
                if is_parallel:
                    sink.update(arg_sink)
                _record_created_columns(node, known, created, sink)
                return
            for child in ast.iter_child_nodes(node):
                visit(child, sink)

        for stmt in body:
            visit(stmt, created)
        return warnings

    @staticmethod
    def _is_expression(code: str) -> bool:
        """Whether ``_wrap_in_function`` returns one-line snippet ``code`` as it is, with no ``output_df``."""
        return "\n" not in code and code.startswith(("pl.", "col(", "input_df", "expr("))


polars_code_parser = PolarsCodeParser()
