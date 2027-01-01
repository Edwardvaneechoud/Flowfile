"""What an AI request may send to a model, decided in one place.

:func:`may_send_values` is the server's switch (``FLOWFILE_AI_SEND_DATA``), the person's own and the model that
answers together: the on-device model may always see values unless the server's switch is off, any other model only
when the person said yes, and a request that does not say counts as "no values". :func:`withheld_for` is what the
semantic model keeps from AI among some catalog tables (Confidential and Restricted columns, whole tables, and tables
whose level could not be read).

For a flow's context: :func:`settings_without_values` is a node's settings with the data typed into them left out (a
Manual Input node's rows, a basic filter's values, the literals of every formula field and of the code in a code
node or a reader's query with its comments, the node's description, and every list or mapping it has no rule for);
:func:`kept_columns` names the columns a flow's Catalog Reader nodes read that are kept from AI, with every name the
flow derives from one of them (:func:`with_derived`), and :func:`without_names` takes those names out of settings and
text. :func:`error_for_model` is a run's error as a model may read it: the whole text only when values may go and
nothing is kept back, as it can quote cells. :func:`is_mark` tells the marks these leave in a value's place, and
:func:`holds_mark` a text with one inside.

For a conversation: :func:`turns_that_may_go` is the earlier turns a model may read, all of them where values may go,
else the person's own and the app's fixed card lines (:data:`APP_LINES`), since an earlier reply can quote the values
its chat was given.
"""

from __future__ import annotations

import ast
import io
import json
import logging
import re
import tokenize
from collections.abc import Iterable
from dataclasses import dataclass
from types import SimpleNamespace
from typing import Any

from pydantic import BaseModel

from flowfile_core.ai.feature_flag import send_data_allowed
from flowfile_core.ai.providers.local import is_on_device
from flowfile_core.flowfile.param_types import FlowParameter
from flowfile_core.schemas.input_schema import (
    DatabaseSettings,
    GoogleAnalyticsFilter,
    NodeCatalogReader,
    NotebookCell,
    OutputFieldInfo,
    PythonScriptInput,
    RawData,
    RestApiSettings,
    RunFlowParameterBinding,
)
from flowfile_core.schemas.transform_schema import (
    AggColl,
    BasicFilter,
    DynamicRenameInput,
    FunctionInput,
    GateInput,
    MultiFieldFormulaInput,
    PolarsCodeInput,
    SelectInput,
    SqlQueryInput,
    TextToRowsInput,
    WindowFunctionInput,
)

logger = logging.getLogger(__name__)

VALUE_PLACEHOLDER = "<value>"
KEPT_PLACEHOLDER = "<kept back>"
_EVERY_COLUMN_OF = "every column of "
LEFT_OUT_MARK = "<left out>"
LEFT_OUT = "the error's text is left out, as it can quote values"
_MARK = re.compile(r"<(?:value|kept back|left out|\d+ (?:rows?|charts?) left out)>")
_FILTER_VALUES = frozenset({"value", "value2", "filter_value"})
# Fields that hold only column, output or node names and ids; any other list or mapping is left out.
_NAMES_ONLY = frozenset(
    {
        "columns",
        "fields",
        "selected_columns",
        "index_columns",
        "value_columns",
        "group_by_columns",
        "compare_columns",
        "feature_columns",
        "partition_by",
        "merge_keys",
        "join_mapping",
        "aggregations",
        "depending_on_ids",
        "output_names",
        "output_schemas",
        "input_slots",
        "output_slots",
    }
)
_VALUE_FIELDS: tuple[tuple[type[BaseModel], str], ...] = (
    (GoogleAnalyticsFilter, "value"),
    (GateInput, "value"),
    (OutputFieldInfo, "default_value"),
    (FlowParameter, "default_value"),
    (RunFlowParameterBinding, "constant_value"),
    (RestApiSettings, "url"),
    (RestApiSettings, "json_body"),
)
_LITERAL = re.compile(
    r"""(?P<keep>\[[^\]]*\]|\$\{[^}]*\})|(?P<comment>//[^\n]*)|'(?:[^'\\]|\\.)*'|"(?:[^"\\]|\\.)*"|(?<![\w.])\d+(?:\.\d+)?(?![\w.])"""
)
_SQL_COMMENT = r"""(?P<comment>--[^\n]*|/\*[\s\S]*?(?:\*/|\Z))"""
_SQL_NUMBER = r"""(?<![\w.])(?:\d[\d_]*(?:\.[\d_]*)?|\.\d[\d_]*)(?:[eE][+-]?\d+)?(?![\w.])"""
_DATABASE_LITERAL = re.compile(
    rf"""(?P<keep>`[^`]*`)|{_SQL_COMMENT}|\$(?P<tag>\w*)\$[\s\S]*?(?:\$(?P=tag)\$|\Z)|'(?:[^']|'')*'|"(?:[^"]|"")*"|{_SQL_NUMBER}"""
)
_LINE_BREAK = re.compile(rb"\r\n|\r|\n")
_EXCEPTION = re.compile(r"\s*(?:polars\.exceptions\.)?([A-Za-z]+)")
_WORD_CHAR = re.compile(r"\w")
_CODE_FIELDS: tuple[tuple[type[BaseModel], str, str], ...] = (
    (PolarsCodeInput, "polars_code", "python"),
    (PythonScriptInput, "code", "python"),
    (NotebookCell, "code", "python"),
    (SqlQueryInput, "sql_code", "sql"),
    (NodeCatalogReader, "sql_query", "sql"),
    (DatabaseSettings, "query", "database"),
)


def may_send_values(request_allows: bool | None, provider: Any = None) -> bool:
    """Whether data values may go to the model that answers, ``provider`` (its name or the provider itself).

    The server's own switch decides first: with it off no model gets values. Then the on-device model always may,
    as what it is sent stays on this computer, whatever the person's switch says; any other model only when the
    person said yes (``request_allows``), a request that does not say counting as no. Columns kept back from AI stay
    out for every model (:func:`kept_columns`)."""
    if not send_data_allowed():
        return False
    return is_on_device(provider) or request_allows is True


APP_LINES: tuple[str, ...] = (
    "I answered that from the data.",
    "I showed what the data holds.",
    "I could not answer that from the data.",
    "I could not show what the data holds.",
    "I answered that from the names and types.",
    "I asked whether to build this as a custom node.",
)
"""The browser's own fixed lines for an answer card and for its question whether to build a custom node, which name
nothing and carry no value: an earlier assistant turn that is exactly one of them goes also when values may not, so a
model can tell a retry, a follow-up and a confirmation."""


def turns_that_may_go(turns: Iterable[Any], values: bool, kept: Iterable[str] = ()) -> list[Any]:
    """The earlier turns of a conversation (each with ``role`` and ``content``) a model may read: all of them when
    ``values`` (:func:`may_send_values` for that model), else the person's own and the assistant turns that are exactly
    one of :data:`APP_LINES` or that the browser marks as written with no data (``values`` false on the turn). An
    assistant turn that names a column of ``kept`` (kept from AI) goes to no model, and none but the app's lines while
    a kept table's columns are not known (:func:`columns_not_known`)."""
    kept = list(kept)
    unknown = columns_not_known(kept)

    def may_go(turn: Any) -> bool:
        if unknown:
            return turn.content in APP_LINES
        return (values or not holds_values(turn)) and not names_any(turn.content, kept)

    return [t for t in turns if t.role == "user" or may_go(t)]


def holds_values(turn: Any) -> bool:
    """Whether an earlier turn may quote data values: an assistant turn, unless it is one of :data:`APP_LINES` or its
    ``values`` says it was written with none."""
    return turn.role == "assistant" and turn.content not in APP_LINES and getattr(turn, "values", True) is not False


def is_mark(value: Any) -> bool:
    """Whether ``value`` is one of the marks this module leaves where data was left out (``<value>``, ``<kept back>``,
    ``<left out>``, ``<2 rows left out>``), the whole value."""
    return isinstance(value, str) and _MARK.fullmatch(value) is not None


def holds_mark(text: Any) -> bool:
    """Whether ``text`` holds one of the marks, as the whole text or inside it (``[region] = <value>``)."""
    return isinstance(text, str) and _MARK.search(text) is not None


def withheld_for(db: Any, table_ids: list[int], user_id: int | None = None):
    """What the semantic model keeps from AI among ``table_ids``, a ``Withheld``; read fails closed. A remote
    catalog's table is kept by its facts as ``user_id`` reads them, whole without a person."""
    from flowfile_core.catalog.semantic.confidentiality import read_withheld

    return read_withheld(db, table_ids, user_id)


def mask_literals(expression: str) -> str:
    """``expression`` with each quoted text and each number replaced by the placeholder; ``[column]`` references and
    ``${parameter}`` references stay as written; a ``//`` comment is dropped to the line's end."""
    return _LITERAL.sub(lambda m: m.group("keep") or ("" if m.group("comment") else VALUE_PLACEHOLDER), expression)


def mask_code(code: str, dialect: str) -> str:
    """``code`` with each string and number literal replaced by the placeholder and its comments dropped. SQL:
    single-quoted strings and numbers, identifiers in double quotes or backticks kept; a database's own query
    (``database``) has double-quoted text masked too, since MySQL reads it as a string. Python: the literals of its
    syntax tree, the column names inside ``col(...)`` kept; code that does not parse has every quoted text and number
    masked."""
    if dialect == "database":
        return _DATABASE_LITERAL.sub(
            lambda m: m.group("keep") or ("" if m.group("comment") else VALUE_PLACEHOLDER), code
        )
    if dialect == "sql":
        return _without_parts(code, True)
    try:
        code = _without_comments(code)
        tree = ast.parse(code)
    except (SyntaxError, ValueError, tokenize.TokenError):
        return _without_parts(code, False)
    kept = {id(n) for call in ast.walk(tree) if _is_col_call(call) for arg in call.args for n in ast.walk(arg)}
    joined = [n for n in ast.walk(tree) if isinstance(n, ast.JoinedStr)]
    kept |= {id(part) for js in joined for part in ast.walk(js) if part is not js}
    spans = [
        n
        for n in ast.walk(tree)
        if id(n) not in kept and (isinstance(n, ast.JoinedStr) or isinstance(n, ast.Constant) and _is_literal(n.value))
    ]
    data = code.encode()
    starts = [0] + [m.end() for m in _LINE_BREAK.finditer(data)]
    placeholder = VALUE_PLACEHOLDER.encode()
    edges = ((starts[n.lineno - 1] + n.col_offset, starts[n.end_lineno - 1] + n.end_col_offset) for n in spans)
    for start, end in sorted(edges, reverse=True):
        data = data[:start] + placeholder + data[end:]
    return data.decode()


_NUMBER = r"""(?<!\w)(?:0[xXoObB][0-9a-fA-F_]+|(?:\d[\d_]*(?:\.[\d_]*)?|\.\d[\d_]*)(?:[eE][+-]?\d[\d_]*)?[jJ]?)"""
_ESCAPE = r"\\(?:\r\n|[\s\S])"
_PYTHON_PART = re.compile(
    r"""(?P<comment>\#[^\n]*)|\'\'\'[\s\S]*?(?:\'\'\'|\Z)|\"\"\"[\s\S]*?(?:\"\"\"|\Z)"""
    rf"""|'(?:[^'\\\n]|{_ESCAPE})*(?:'|\\?$)|"(?:[^"\\\n]|{_ESCAPE})*(?:"|\\?$)|{_NUMBER}""",
    re.MULTILINE,
)
_SQL_PART = re.compile(
    r"""(?P<keep>"(?:[^"]|"")*"|`[^`]*`)|(?P<comment>--[^\n]*|/\*(?:/\*[\s\S]*?\*/|[\s\S])*?(?:\*/|\Z))"""
    rf"""|\$(?P<tag>\w*)\$[\s\S]*?(?:\$(?P=tag)\$|\Z)|'(?:[^']|'')*(?:'|\Z)|{_NUMBER}"""
)
_PLACES_CODE = re.compile(r"(?:\bff\.(sql)|\.(sql|polars_code))\(\s*\Z")
_A_MARK = r"<(?:value|kept back) \d+>"
_QUOTED_BACK = re.compile(r"`[^`]*`")
_NUMBERED = re.compile(
    r"""(['"])<value (\d+)>\1|(?:\#|--)[ \t]*<value (\d+)>|/\*[ \t]*<value (\d+)>[ \t]*\*/|<kept back (\d+)>"""
)
_NUMBERED_LEFT = re.compile(_A_MARK)
_A_VALUE_MARK = re.compile(r"<value (\d+)>")
_INSIDE_COL = re.compile(r"""\bcol\(\s*\[?\s*(?:(?:"[^"\n]*"|'[^'\n]*')\s*,\s*)*\Z""")
_AN_OPTION = re.compile(
    r"""[(,]\s*(?:how|strategy|closed|every|period|offset|validate|interval|aggregate_function|format|label)\s*=\s*\Z"""
    r"""|\.agg\(\s*\{[^{}]*:\s*\[?\s*\Z"""
    r"""|\.(?:truncate|round|offset_by|strftime|strptime|to_string|to_date|to_datetime|to_time)\(\s*(?:pl\.\w+\s*,\s*)?\Z"""
)
_A_WORD_OF_THE_API = re.compile(
    r"sum|mean|median|min|max|first|last|len|count|n_unique|std|var|left|right|inner|full|outer|semi|anti|cross|any|"
    r"none|both|forward|backward|nearest|horizontal|vertical|diagonal|diagonal_relaxed|vertical_relaxed|m:m|m:1|1:m|"
    r"1:1|(?:-?\d{1,3}(?:ns|us|ms|s|m|h|d|w|mo|q|y))+|(?:%-?[A-Za-z]|[-/.:, T])+"
)


class HiddenLiterals:
    """Code as a model may read it when its values may not go, and the way back.

    :meth:`hide` puts a numbered mark (``"<value 3>"``) in the place of each text, number and comment of the code and
    remembers what stood there; :meth:`restore` puts it back into the code the model answers with, so the person's
    values never leave and never go missing. A text that names a column in ``shown``, a name inside ``col(...)`` and,
    in Python, a word of the library where the library reads one (``how="left"``, ``.dt.truncate("1mo")``) stay as
    written. A name in ``kept`` (kept back from AI) gets a mark of its own wherever it stands (``<kept back 4>``)."""

    def __init__(self, shown: Iterable[str] = (), kept: Iterable[str] = ()) -> None:
        self._shown = frozenset(shown)
        self._kept = frozenset(kept)
        self._originals: list[str] = []

    def _number(self, text: str) -> int:
        self._originals.append(text)
        return len(self._originals)

    def _stays(self, text: str, before: str, sql: bool) -> bool:
        if text[0] not in "'\"" or text[:3] in ('"""', "'''") or names_any(text, self._kept):
            return False
        inside = text[1:-1]
        if _NUMBERED_LEFT.search(inside):
            return False
        if inside in self._shown:
            return True
        if sql:
            return False
        return bool(_INSIDE_COL.search(before) or (_AN_OPTION.search(before) and _A_WORD_OF_THE_API.fullmatch(inside)))

    def _code_inside(self, text: str, before: str) -> str | None:
        """A text that is itself code (``ff.sql("...")``, ``.polars_code("...")``) with its own values hidden; ``None``
        for any other text, and for one whose escapes would have to be read first."""
        placed = _PLACES_CODE.search(before)
        quote = next((q for q in ('"""', "'''", '"', "'") if text.startswith(q)), None)
        if placed is None or quote is None or "\\" in text or len(text) < 2 * len(quote) or not text.endswith(quote):
            return None
        dialect = "sql" if "sql" in placed.groups() else "python"
        inside = self._hidden(text[len(quote) : -len(quote)], dialect, "'" if quote[0] == '"' else '"')
        return f"{quote}{inside}{quote}"

    def _hidden(self, code: str, dialect: str, quote: str) -> str:
        sql = dialect == "sql"
        out: list[str] = []
        end = 0
        for start, stop, kind in _parts(code, sql):
            text = code[start:stop]
            before = code[max(0, start - 400) : start]
            out.append(code[end:start])
            end = stop
            if kind == "keep" and not _NUMBERED_LEFT.search(text):
                out.append(text)
            elif kind == "comment":
                number = f"<value {self._number(text)}>"
                out.append(f"/* {number} */" if text.startswith("/*") else f"-- {number}" if sql else f"# {number}")
            elif self._stays(text, before, sql):
                out.append(text)
            elif not sql and (inside := self._code_inside(text, before)) is not None:
                out.append(inside)
            else:
                out.append(f"{quote}<value {self._number(text)}>{quote}")
        return "".join([*out, code[end:]])

    def hide(self, code: str, dialect: str = "python") -> str:
        shown = self._hidden(code, dialect, "'" if dialect == "sql" else '"')
        names = _names_pattern(self._kept)
        if names is None:
            return shown
        either = re.compile(rf"{_A_MARK}|(?P<kept>{names.pattern})")
        return either.sub(lambda m: f"<kept back {self._number(m.group())}>" if m.group("kept") else m.group(), shown)

    def restore(self, code: str) -> str:
        """The code with every mark back to what it stood for; a number no mark had stays, for
        :func:`left_hidden` to find."""

        def original(match: re.Match[str]) -> str:
            index = int(next(number for number in match.groups()[1:] if number is not None)) - 1
            return self._originals[index] if 0 <= index < len(self._originals) else match.group()

        return _NUMBERED.sub(original, code) if self._originals else code

    def restore_in(self, text: str) -> str:
        """The model's sentences about the code with every mark back, also one it wrote bare or between backticks."""

        def original(match: re.Match[str]) -> str:
            index = int(match.group(1)) - 1
            return self._originals[index] if 0 <= index < len(self._originals) else match.group()

        return _A_VALUE_MARK.sub(original, self.restore(text))

    def hide_in(self, text: str) -> str:
        """A message about the restored code without the values it quotes. The message can cut or respace the code it
        quotes between backticks, so every text and number left in such a quote goes too, but for shown names."""
        for number, original in enumerate(self._originals, 1):
            inside = original.strip("'\"")
            if len(inside) > 1:
                text = text.replace(inside, f"<value {number}>")

        def unquoted(quote: re.Match[str]) -> str:
            def value(part: re.Match[str]) -> str:
                found = part.group()
                named = found.strip("'\"")
                before = part.string[: part.start()]
                marked = _NUMBERED_LEFT.fullmatch(named) or before.endswith(("<value ", "<kept back "))
                return found if marked or named in self._shown else VALUE_PLACEHOLDER

            return f"`{_PYTHON_PART.sub(value, quote.group()[1:-1])}`"

        return without_names(_QUOTED_BACK.sub(unquoted, text), self._kept)


def _parts(code: str, sql: bool) -> list[tuple[int, int, str]]:
    """Where each text, number and comment of ``code`` stands, in order, with its kind (``value``, ``comment``, and
    ``keep`` for an SQL name in quotes). Python is read by its own tokenizer, which alone pairs the quotes of a nested
    f-string; code it cannot read, such as half a line, by pattern."""
    if not sql:
        try:
            return _python_parts(code)
        except (tokenize.TokenError, SyntaxError, ValueError, IndexError):
            pass
    found = (_SQL_PART if sql else _PYTHON_PART).finditer(code)
    return [
        (m.start(), m.end(), "keep" if sql and m.group("keep") else "comment" if m.group("comment") else "value")
        for m in found
    ]


_F_STRING = re.compile(r"[A-Za-z]*[fF][A-Za-z]*['\"]")


def _open_fields(token: tokenize.TokenInfo) -> int:
    """How many replacement fields of an f-string ``token`` opens more than it closes."""
    if token.type == tokenize.OP:
        return (token.string == "{") - (token.string == "}")
    if token.type != tokenize.STRING:
        return 0
    text = token.string.replace("{{", "").replace("}}", "")
    return text.count("{") - text.count("}")


def _python_parts(code: str) -> list[tuple[int, int, str]]:
    """The texts, numbers and comments the tokenizer finds. Before Python 3.12 it ends an f-string at a quote of its
    own kind inside a field, so there an f-string that leaves a field open runs on to the text that closes it, else to
    the line's end; a text that never closes is an error there and raises, as it does from 3.12 on."""
    starts = [0]
    for line in io.StringIO(code, newline=""):
        starts.append(starts[-1] + len(line))
    opens = {getattr(tokenize, name, None) for name in ("FSTRING_START", "TSTRING_START")} - {None}
    closes = {getattr(tokenize, name, None) for name in ("FSTRING_END", "TSTRING_END")} - {None}
    parts: list[tuple[int, int, str]] = []
    depth = begin = fields = 0
    joined: int | None = None
    lines = io.StringIO(code, newline="")
    for token in tokenize.generate_tokens(lines.readline):
        at = starts[token.start[0] - 1] + token.start[1]
        to = starts[token.end[0] - 1] + token.end[1]
        if token.type == tokenize.ERRORTOKEN and token.string[:1] in ("'", '"'):
            raise ValueError("a text that never closes")
        if joined is not None:
            fields += _open_fields(token)
            closed = token.type == tokenize.STRING and fields <= 0
            if closed or token.type in (tokenize.NEWLINE, tokenize.NL, tokenize.ENDMARKER):
                parts.append((joined, to if closed else at, "value"))
                joined = None
        elif not opens and token.type == tokenize.STRING and _F_STRING.match(token.string) and _open_fields(token) > 0:
            joined, fields = at, _open_fields(token)
        elif token.type in opens:
            begin = at if depth == 0 else begin
            depth += 1
        elif token.type in closes:
            depth -= 1
            if depth == 0:
                parts.append((begin, to, "value"))
        elif depth == 0 and token.type in (tokenize.STRING, tokenize.NUMBER, tokenize.COMMENT):
            parts.append((at, to, "comment" if token.type == tokenize.COMMENT else "value"))
    if any(code[start] in " \t\n" for start, _, _ in parts):
        raise ValueError("the tokenizer counted lines another way")
    return parts


def left_hidden(code: str) -> bool:
    """Whether ``code`` still holds a mark in a value's or a kept-back name's place."""
    return _NUMBERED_LEFT.search(code) is not None or holds_mark(code)


def _without_parts(code: str, sql: bool) -> str:
    """``code`` with each text and number :func:`_parts` finds replaced by the placeholder and its comments dropped."""
    out: list[str] = []
    end = 0
    for start, stop, kind in _parts(code, sql):
        out.append(code[end:start])
        end = stop
        out.append(code[start:stop] if kind == "keep" else "" if kind == "comment" else VALUE_PLACEHOLDER)
    return "".join([*out, code[end:]])


def _without_comments(code: str) -> str:
    """Python ``code`` with each comment taken out, its lines kept; raises when the tokenizer cannot read it."""
    lines = io.StringIO(code).readlines()
    comments = [t for t in tokenize.generate_tokens(io.StringIO(code).readline) if t.type == tokenize.COMMENT]
    for token in reversed(comments):
        (row, start), (_row, end) = token.start, token.end
        line = lines[row - 1]
        lines[row - 1] = line[:start].rstrip(" \t") + line[end:]
    return "".join(lines)


def _is_col_call(node: ast.AST) -> bool:
    if not isinstance(node, ast.Call):
        return False
    func = node.func
    return isinstance(func, ast.Name) and func.id == "col" or isinstance(func, ast.Attribute) and func.attr == "col"


def _is_literal(value: Any) -> bool:
    return isinstance(value, str | bytes | int | float | complex) and not isinstance(value, bool)


def exception_kind(error: str) -> str | None:
    """The Polars exception class an error's text starts with, or ``None``."""
    import polars.exceptions

    match = _EXCEPTION.match(error)
    if not match or _WORD_CHAR.match(error, match.end()):
        return None
    return match.group(1) if isinstance(getattr(polars.exceptions, match.group(1), None), type) else None


_UNDER_AN_ERROR = re.compile(
    r"\s*(?:This error occurred in the following|Resolved plan until failure|You might want to).*", re.DOTALL
)


def error_without_plan(error: str) -> str:
    """A Polars error's own words, without the plan, the context and the advice Polars prints under them."""
    return _UNDER_AN_ERROR.sub("", error).strip()


def error_for_model(error: str, values: bool, kept: Iterable[str] = ()) -> str:
    """A run's error as a model may read it: whole only when ``values`` may go and nothing is ``kept`` back, since
    the text can quote cells; else only its Polars exception class."""
    if values and not set(kept):
        return error
    kind = exception_kind(error)
    return f"The run failed with {kind}; {LEFT_OUT}." if kind else f"The run failed; {LEFT_OUT}."


def settings_without_values(settings: Any) -> dict[str, Any]:
    """A node's settings as a prompt shows them, without the data typed into them and without the node's description.
    Settings that are not a model, or do not dump, show nothing."""
    if not isinstance(settings, BaseModel):
        return {}
    try:
        dumped = settings.model_dump(mode="json", exclude_none=True)
    except Exception:  # noqa: BLE001
        logger.warning("settings of %s could not be read without values", type(settings).__name__, exc_info=True)
        return {}
    stripped = _strip(settings, dumped)
    stripped.pop("description", None)
    return stripped


def _is_expression(model: BaseModel, name: str) -> bool:
    extra = type(model).model_fields[name].json_schema_extra
    return isinstance(extra, dict) and extra.get("expression") is True


def _code_dialect(model: BaseModel, name: str) -> str | None:
    return next((dialect for cls, field, dialect in _CODE_FIELDS if field == name and isinstance(model, cls)), None)


def _is_value_field(model: BaseModel, name: str) -> bool:
    return any(field == name and isinstance(model, cls) for cls, field in _VALUE_FIELDS)


def _left_out(name: str, shown: Any) -> str:
    if name == "specList" and isinstance(shown, list):
        return f"<{len(shown)} chart{'' if len(shown) == 1 else 's'} left out>"
    return LEFT_OUT_MARK


def _strip(model: BaseModel, dumped: dict[str, Any]) -> dict[str, Any]:
    """``dumped`` with the rules applied field by field: a list or mapping that is not settings models, and not a
    field of names, is left out whole, since what the rule does not know may hold data."""
    for name in type(model).model_fields:
        if name not in dumped:
            continue
        value = getattr(model, name, None)
        shown = dumped[name]
        if isinstance(model, RawData) and name == "data":
            rows = len(value[0]) if value else 0
            dumped[name] = f"<{rows} rows left out>"
        elif isinstance(model, BasicFilter) and name in _FILTER_VALUES:
            dumped[name] = VALUE_PLACEHOLDER if shown else shown
        elif _is_value_field(model, name):
            dumped[name] = VALUE_PLACEHOLDER if shown not in (None, "", [], {}) else shown
        elif isinstance(shown, str) and _is_expression(model, name):
            dumped[name] = mask_literals(shown)
        elif isinstance(shown, str) and (dialect := _code_dialect(model, name)):
            dumped[name] = mask_code(shown, dialect)
        elif isinstance(value, BaseModel) and isinstance(shown, dict):
            _strip(value, shown)
        elif isinstance(shown, list) and value and all(isinstance(i, BaseModel) for i in value):
            for item, out in zip(value, shown, strict=False):
                if isinstance(out, dict):
                    _strip(item, out)
        elif isinstance(shown, dict | list) and shown and name not in _NAMES_ONLY:
            dumped[name] = _left_out(name, shown)
    return dumped


def _reader_columns(db: Any, node: Any, table_id: int) -> set[str]:
    """Every column a Catalog Reader node's table has: its stored columns and the node's own schema."""
    from flowfile_core.database.models import CatalogTable

    names: set[str] = set()
    row = db.get(CatalogTable, table_id)
    if row is not None and row.schema_json:
        try:
            names.update(column["name"] for column in json.loads(row.schema_json))
        except (TypeError, ValueError, KeyError):
            logger.warning("stored columns of catalog table %s could not be read", table_id)
    return names | _node_columns(node, predict=not names)


def _node_columns(node: Any, *, predict: bool = True) -> set[str]:
    """The columns of a node's own schema, worked out now when it holds none and ``predict``."""
    predicted = getattr(getattr(node, "node_schema", None), "predicted_schema", None)
    if not predicted and predict:
        try:
            predicted = node.get_predicted_schema()
        except Exception:  # noqa: BLE001
            predicted = None
    return {column.column_name for column in predicted or []}


def query_tables(db: Any, sql_query: str) -> list[int]:
    """The ids of the catalog tables whose name ``sql_query`` holds as a word: every table the query may read."""
    from flowfile_core.database.models import CatalogTable

    return [
        table_id
        for table_id, name in db.query(CatalogTable.id, CatalogTable.name).all()
        if name and re.search(rf"(?<!\w){re.escape(name)}(?!\w)", sql_query, re.IGNORECASE)
    ]


def _named_table_id(db: Any, settings: Any) -> int | None:
    named = any(getattr(settings, field, None) for field in ("catalog_full_table_name", "catalog_table_name"))
    if not named or getattr(settings, "source", "local") != "local":
        return None
    from flowfile_core.ai.node_policy import _catalog_row
    from flowfile_core.catalog import CatalogService, SQLAlchemyCatalogRepository

    row = _catalog_row(db, CatalogService(SQLAlchemyCatalogRepository(db)), settings)
    return row.id if row is not None else None


def _reader_tables(db: Any, settings: Any) -> list[int]:
    """The catalog tables a Catalog Reader node reads: the one it names, by id or else by name as a run resolves it,
    and the ones its SQL query names."""
    table_id = getattr(settings, "catalog_table_id", None)
    sql_query = getattr(settings, "sql_query", None)
    if table_id is None and not sql_query:
        table_id = _named_table_id(db, settings)
    return ([table_id] if table_id is not None else []) + (query_tables(db, sql_query) if sql_query else [])


def _stored_column_names(schema_json: str | None) -> list[str] | None:
    """Column names parsed from a ``CatalogTable.schema_json`` string; ``None`` when absent, empty or unreadable."""
    if not schema_json:
        return None
    try:
        names = [str(column["name"]) for column in json.loads(schema_json)]
    except (TypeError, ValueError, KeyError):
        return None
    return names or None


def _source_version_table_ids(source_table_versions: str | None) -> list[int]:
    """Positive integer ``table_id``s from ``CatalogTable.source_table_versions`` JSON."""
    if not source_table_versions:
        return []
    try:
        parsed = json.loads(source_table_versions)
    except (TypeError, ValueError):
        return []
    if not isinstance(parsed, list):
        return []
    out: list[int] = []
    for entry in parsed:
        tid = entry.get("table_id") if isinstance(entry, dict) else None
        if isinstance(tid, int) and not isinstance(tid, bool) and tid > 0:
            out.append(tid)
    return out


def virtual_source_ids(db: Any, table_ids: Iterable[int]) -> dict[int, set[int]]:
    """For each virtual table among ``table_ids``, the transitive upstream ``CatalogTable`` ids it reads from:
    tables named in its ``sql_query``, tables read by its ``producer_registration_id`` (``CatalogTableReadLink``), and
    tables recorded in ``source_table_versions``. Non-virtual tables are omitted; a virtual table with no recorded
    upstream still appears mapped to ``set()``."""
    from flowfile_core.database.models import CatalogTable, CatalogTableReadLink

    seed = sorted({int(tid) for tid in table_ids if tid is not None and tid > 0})
    if not seed:
        return {}

    def _fetch_virtual(ids: list[int]) -> dict[int, Any]:
        rows = (
            db.query(
                CatalogTable.id,
                CatalogTable.producer_registration_id,
                CatalogTable.sql_query,
                CatalogTable.source_table_versions,
            )
            .filter(CatalogTable.id.in_(ids), CatalogTable.table_type == "virtual")
            .all()
        )
        return {row.id: row for row in rows}

    def _direct(rows: dict[int, Any]) -> dict[int, set[int]]:
        producers = sorted({r.producer_registration_id for r in rows.values() if r.producer_registration_id})
        read_by_flow: dict[int, set[int]] = {}
        if producers:
            for reg_id, tid in (
                db.query(CatalogTableReadLink.registration_id, CatalogTableReadLink.table_id)
                .filter(CatalogTableReadLink.registration_id.in_(producers))
                .all()
            ):
                if tid is not None and tid > 0:
                    read_by_flow.setdefault(reg_id, set()).add(tid)
        out: dict[int, set[int]] = {}
        for tid, row in rows.items():
            upstream: set[int] = set()
            if row.producer_registration_id:
                upstream.update(read_by_flow.get(row.producer_registration_id, ()))
            if row.sql_query:
                upstream.update(query_tables(db, row.sql_query))
            if row.source_table_versions:
                upstream.update(_source_version_table_ids(row.source_table_versions))
            upstream.discard(tid)
            out[tid] = upstream
        return out

    initial = _fetch_virtual(seed)
    if not initial:
        return {}
    direct: dict[int, set[int]] = _direct(initial)
    seen: set[int] = set(direct)
    frontier = sorted({sid for s in direct.values() for sid in s} - seen)
    for _ in range(16):
        if not frontier:
            break
        seen.update(frontier)
        nested = _fetch_virtual(frontier)
        if not nested:
            break
        more = _direct(nested)
        direct.update(more)
        frontier = sorted({sid for s in more.values() for sid in s} - seen)

    resolved: dict[int, set[int]] = {}
    for root_id in initial:
        reached: set[int] = set()
        stack = list(direct.get(root_id, ()))
        while stack:
            current = stack.pop()
            if current == root_id or current in reached:
                continue
            reached.add(current)
            if current in direct:
                stack.extend(direct[current] - reached)
        resolved[root_id] = reached
    return resolved


def all_local_kept_names(db: Any) -> tuple[frozenset[str], bool]:
    """Every column name kept back from AI across all local catalog tables, and whether all such names could be read
    (``complete`` is ``False`` when a whole-table-withheld table has no readable ``schema_json``)."""
    from flowfile_core.catalog.repository import tables_kept_here
    from flowfile_core.database.models import CatalogTable

    rows = db.query(CatalogTable.id, CatalogTable.schema_json).filter(tables_kept_here()).all()
    if not rows:
        return frozenset(), True
    withheld = withheld_for(db, [row.id for row in rows])
    if not withheld:
        return frozenset(), True
    names: set[str] = set()
    complete = True
    for row in rows:
        names.update(withheld.columns.get(row.id, ()))
        if withheld.whole_table(row.id):
            stored = _stored_column_names(row.schema_json)
            if stored is None:
                complete = False
            else:
                names.update(stored)
    return frozenset(names), complete


def virtual_tables_withheld(
    db: Any,
    table_ids: Iterable[int],
    *,
    local_kept: tuple[frozenset[str], bool] | None = None,
) -> set[int]:
    """The ids among ``table_ids`` whose virtual table keeps anything from AI: the table itself or any recursive
    upstream source table has a withheld table or column, or any column of the virtual table matches a kept-back
    column of a local catalog table (failing closed when those names or the virtual table's own columns cannot be
    read)."""
    from flowfile_core.database.models import CatalogTable

    ids = sorted({int(tid) for tid in table_ids if tid is not None and tid > 0})
    if not ids:
        return set()
    rows = (
        db.query(CatalogTable.id, CatalogTable.table_type, CatalogTable.schema_json)
        .filter(CatalogTable.id.in_(ids))
        .all()
    )
    by_id = {row.id: row for row in rows}
    blocked: set[int] = {tid for tid in ids if tid not in by_id}
    virtual_rows = [row for row in rows if row.table_type == "virtual"]
    if not virtual_rows:
        return blocked
    sources_by_view = virtual_source_ids(db, [row.id for row in virtual_rows])
    checked_ids = sorted({row.id for row in virtual_rows} | {sid for s in sources_by_view.values() for sid in s})
    withheld = withheld_for(db, checked_ids)
    kept_names, complete = local_kept if local_kept is not None else all_local_kept_names(db)
    for row in virtual_rows:
        if withheld.whole_table(row.id) or withheld.columns.get(row.id):
            blocked.add(row.id)
            continue
        if any(withheld.whole_table(sid) or withheld.columns.get(sid) for sid in sources_by_view.get(row.id, ())):
            blocked.add(row.id)
            continue
        if not complete:
            blocked.add(row.id)
            continue
        if kept_names:
            cols = _stored_column_names(row.schema_json)
            if cols is None or kept_names.intersection(cols):
                blocked.add(row.id)
    return blocked


def _remote_kept(graph: Any, node: Any, user_id: int | None) -> set[str]:
    """What is kept from AI of the remote catalog's table a reader names, its parameters filled in, as ``user_id``
    reads its facts. A table kept whole names every column of the node; when none is known, which later steps name
    cannot be told, so every column the flow knows is named with a mark (:func:`columns_not_known`)."""
    from flowfile_core.catalog.semantic.remote import withheld_columns
    from flowfile_core.flowfile.parameter_resolver import resolved_settings

    name = node.setting_input.catalog_full_table_name
    if not name:
        return set()
    try:
        name = resolved_settings(node).catalog_full_table_name
    except ValueError:
        kept = None
    else:
        kept = withheld_columns(user_id, name)
    if kept is not None:
        return set(kept)
    return _node_columns(node) or {f"{_EVERY_COLUMN_OF}{name}"}.union(*(_node_columns(n) for n in graph.nodes))


def columns_not_known(kept: Iterable[str]) -> bool:
    """Whether ``kept`` holds a table kept whole whose columns are not known: no step's settings may go then."""
    return any(name.startswith(_EVERY_COLUMN_OF) for name in kept)


def kept_columns(db: Any, graph: Any, user_id: int | None = None, table_ids: Iterable[int] = ()) -> frozenset[str]:
    """The names of the columns ``graph``'s Catalog Reader nodes read that are kept from AI, with every name the flow
    derives from one of them, and those of the catalog tables ``table_ids``, which no node reads yet; a whole table
    kept back names all of its columns. A virtual table also checks its
    upstream source tables and any kept-back column name of a local catalog table. A remote catalog's table is kept by
    its facts as ``user_id``, the person asking, reads them, whole without a person."""
    from flowfile_core.catalog import table_sources

    all_readers = [node for node in graph.nodes if node.node_type == "catalog_reader"]
    remote_readers = [n for n in all_readers if table_sources.is_remote(getattr(n.setting_input, "source", None))]
    remote_kept = set().union(*(_remote_kept(graph, node, user_id) for node in remote_readers))
    readers = {node: _reader_tables(db, node.setting_input) for node in all_readers if node not in remote_readers}
    if table_ids:
        readers[None] = set(table_ids)
    direct_ids = sorted({table_id for ids in readers.values() for table_id in ids})
    if not direct_ids:
        return with_derived(graph, remote_kept)
    virtual_sources = virtual_source_ids(db, direct_ids)
    all_ids = sorted(set(direct_ids) | {sid for s in virtual_sources.values() for sid in s})
    withheld = withheld_for(db, all_ids, user_id)
    local_kept, complete = all_local_kept_names(db) if virtual_sources else (frozenset(), True)
    if not withheld and not local_kept and complete:
        return with_derived(graph, remote_kept)
    names: set[str] = set(remote_kept)
    for node, ids in readers.items():
        for table_id in ids:
            if withheld.whole_table(table_id):
                # A remote catalog's table named by id has no row here to list its columns.
                names.update(_reader_columns(db, node, table_id) or {f"{_EVERY_COLUMN_OF}table {table_id}"})
            else:
                names.update(withheld.columns.get(table_id, ()))
            if table_id in virtual_sources:
                cols: set[str] | None = None
                for sid in virtual_sources[table_id]:
                    if withheld.whole_table(sid):
                        cols = cols if cols is not None else _reader_columns(db, node, table_id)
                        names.update(cols)
                    else:
                        names.update(withheld.columns.get(sid, ()))
                if not complete:
                    cols = cols if cols is not None else _reader_columns(db, node, table_id)
                    names.update(cols)
                elif local_kept:
                    cols = cols if cols is not None else _reader_columns(db, node, table_id)
                    names.update(cols & local_kept)
    return with_derived(graph, names)


def flow_kept_columns(graph: Any, user_id: int | None = None) -> frozenset[str]:
    """:func:`kept_columns` on a database session of its own; a flow without a Catalog Reader asks no database."""
    if not any(node.node_type == "catalog_reader" for node in getattr(graph, "nodes", ())):
        return frozenset()
    from flowfile_core.database.connection import get_db_context

    with get_db_context() as db:
        return kept_columns(db, graph, user_id)


def kept_in_open_flows(user_id: int) -> frozenset[str]:
    """What :func:`flow_kept_columns` keeps in any flow ``user_id`` has open, for a request that names no flow: the
    earlier turns it carries can be about each of them."""
    from flowfile_core import flow_file_handler

    return frozenset().union(*(flow_kept_columns(flow, user_id) for flow in flow_file_handler.get_user_flows(user_id)))


@dataclass(frozen=True, eq=False)
class _Reader:
    """A Catalog Reader node that is on no canvas, as far as :func:`kept_columns` reads one."""

    setting_input: NodeCatalogReader
    node_type: str = "catalog_reader"
    node_schema: None = None


def kept_columns_of_reader(settings: dict[str, Any], user_id: int | None = None) -> frozenset[str]:
    """The names of the columns kept from AI in what a Catalog Reader node with ``settings`` reads, a node a change
    adds or edits and the canvas does not have yet; a remote catalog's table as ``user_id`` reads its facts."""
    reader = _Reader(NodeCatalogReader.model_validate(settings))
    return flow_kept_columns(SimpleNamespace(nodes=[reader]), user_id)


def with_derived(graph: Any, names: Iterable[str]) -> frozenset[str]:
    """``names`` and every output name ``graph``'s nodes derive from one of them, until nothing new turns up: a rename's
    or an aggregate's new name, a window function's, a split column's, a formula's output that reads one, the name a
    rename of many columns at once gives one, and a column a node adds whose name holds one as an ``_``-separated part
    (a join's ``right_email``, a group by's ``salary_sum``). A node is anything with the ``setting_input``,
    ``node_schema`` and ``all_inputs`` of one, so the steps a run staged count as the canvas's own do."""
    kept = {n for n in names if n}
    if not kept:
        return frozenset()
    nodes = list(getattr(graph, "nodes", ()))
    for _ in range(len(nodes) + 1):
        words = "|".join(re.escape(n) for n in sorted(kept, key=len, reverse=True))
        part = re.compile(rf"(?<![^\W_])(?:{words})(?![^\W_])")
        found = set().union(*(_derived(node, kept, part) for node in nodes)) - kept
        if not found:
            break
        kept |= found
    return frozenset(kept)


def _derived(node: Any, kept: set[str], part: re.Pattern[str]) -> set[str]:
    names = _derived_in(getattr(node, "setting_input", None), kept)
    inputs = getattr(node, "all_inputs", None) or []
    if inputs:
        before = {name for source in inputs for name in _schema_names(source)}
        names |= {name for name in _schema_names(node) if name not in before and part.search(name)}
        names |= _renamed_in_bulk(node, inputs[0], kept)
    return names


def _renamed_in_bulk(node: Any, source: Any, kept: set[str]) -> set[str]:
    """The names a step that renames many columns by one rule gives to those of ``kept``: the rule's prefix and suffix
    around each, and for a Rename columns step, which keeps the columns' order, the name in each one's place."""
    settings = getattr(node, "setting_input", None)
    rename = getattr(settings, "dynamic_rename_input", None)
    many = getattr(settings, "multi_field_formula_input", None)
    before, after = _columns_in_order(source), _columns_in_order(node)
    if isinstance(rename, DynamicRenameInput):
        affixes = {"prefix": (rename.prefix, ""), "suffix": ("", rename.suffix)}.get(rename.rename_mode, ("", ""))
        by_place = {new for old, new in zip(before, after, strict=False) if old in kept and len(before) == len(after)}
    elif isinstance(many, MultiFieldFormulaInput) and many.output_mode == "new":
        affixes, by_place = (many.output_prefix, many.output_suffix), set()
    else:
        return set()
    return by_place | ({f"{affixes[0]}{name}{affixes[1]}" for name in kept} & _schema_names(node))


def _columns_in_order(node: Any) -> list[str]:
    schema = getattr(node, "node_schema", None)
    columns = getattr(schema, "predicted_schema", None) or getattr(schema, "result_schema", None) or []
    return [column.column_name for column in columns]


def _schema_names(node: Any) -> set[str]:
    schema = getattr(node, "node_schema", None)
    columns = [*(getattr(schema, "result_schema", None) or []), *(getattr(schema, "predicted_schema", None) or [])]
    return {column.column_name for column in columns}


def _derived_in(value: Any, kept: set[str]) -> set[str]:
    if isinstance(value, SelectInput | AggColl):
        return {value.new_name} if value.old_name in kept and value.new_name else set()
    if isinstance(value, WindowFunctionInput):
        return {value.new_column_name} if value.column in kept else set()
    if isinstance(value, TextToRowsInput):
        return {value.output_column_name} if value.column_to_split in kept and value.output_column_name else set()
    if isinstance(value, FunctionInput):
        return {value.field.name} if any(f"[{name}]" in (value.function or "") for name in kept) else set()
    if isinstance(value, RawData):
        return set()
    if isinstance(value, BaseModel):
        return set().union(*(_derived_in(getattr(value, name, None), kept) for name in type(value).model_fields))
    if isinstance(value, list | tuple):
        return set().union(*(_derived_in(item, kept) for item in value))
    if isinstance(value, dict):
        return set().union(*(_derived_in(item, kept) for item in value.values()))
    return set()


def _names_pattern(names: Iterable[str]) -> re.Pattern[str] | None:
    words = sorted({n for n in names if n}, key=len, reverse=True)
    if not words:
        return None
    return re.compile(r"(?<!\w)(?:" + "|".join(re.escape(w) for w in words) + r")(?!\w)")


def names_any(text: str, names: Iterable[str]) -> bool:
    """Whether ``text`` holds one of ``names`` as a word, as :func:`without_names` would replace it."""
    pattern = _names_pattern(names)
    return pattern is not None and pattern.search(text) is not None


def without_names(value: Any, names: Iterable[str]) -> Any:
    """``value`` (text, or settings of dicts and lists) with each of ``names`` replaced by the kept-back mark in text
    and in the values of settings; a settings key is a field's name, never a column's, and stays as written."""
    pattern = _names_pattern(names)
    return value if pattern is None else _replace(value, pattern)


def _replace(value: Any, pattern: re.Pattern[str]) -> Any:
    if isinstance(value, str):
        return pattern.sub(KEPT_PLACEHOLDER, value)
    if isinstance(value, dict):
        return {k: _replace(v, pattern) for k, v in value.items()}
    if isinstance(value, list):
        return [_replace(v, pattern) for v in value]
    return value


__all__ = [
    "APP_LINES",
    "HiddenLiterals",
    "KEPT_PLACEHOLDER",
    "LEFT_OUT",
    "LEFT_OUT_MARK",
    "VALUE_PLACEHOLDER",
    "all_local_kept_names",
    "error_for_model",
    "error_without_plan",
    "exception_kind",
    "flow_kept_columns",
    "holds_mark",
    "left_hidden",
    "is_mark",
    "kept_columns",
    "mask_code",
    "mask_literals",
    "may_send_values",
    "names_any",
    "query_tables",
    "settings_without_values",
    "holds_values",
    "kept_columns_of_reader",
    "kept_in_open_flows",
    "turns_that_may_go",
    "virtual_source_ids",
    "virtual_tables_withheld",
    "with_derived",
    "withheld_for",
    "without_names",
]
