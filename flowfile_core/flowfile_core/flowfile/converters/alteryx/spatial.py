"""Alteryx's spatial tools onto Flowfile's Spatial nodes.

Alteryx hands a spatial tool its shapes as text typed into the workflow or as bytes out of a ``.yxdb`` file, where
Flowfile's nodes need a geometry column. Which columns to turn into geometry, and whether they hold points, lines or
polygons, is decided once per workflow by the :class:`ShapePlan`. It reads the workflow XML and never what the mappers
emitted, because they run in document order, which is not the order the data flows in. The source tools then make the
geometry columns the plan names and the spatial tools use them.

A spatial tool is one entry of ``SPATIAL_TOOLS``. A tool that is not in there is a column the plan cannot follow.
``mappers`` never imports this module: ``convert`` merges ``SPATIAL_MAPPERS`` into its table.
"""

from __future__ import annotations

import json
import math
import re
import xml.etree.ElementTree as ET
from collections.abc import Callable, Hashable, Iterable
from dataclasses import dataclass, field
from typing import Any, Literal, NamedTuple

import polars as pl

from flowfile_core.flowfile.converters.alteryx import spatial_code
from flowfile_core.flowfile.converters.alteryx.expression import DUNDER_RE
from flowfile_core.flowfile.converters.alteryx.mappers import (
    ANTI_DY,
    DEFAULT_INPUT_ANCHOR,
    DEFAULT_OUTPUT_ANCHOR,
    FAIL_HANDLE,
    FORMULA_STEP_DX,
    FORMULA_STEP_DY,
    MAIN,
    MAP_INPUT_DRAW_MODE,
    PASS_HANDLE,
    RIGHT,
    SUMMARIZE_GROUP_BY,
    YXDB_EXTENSION,
    EmitContext,
    ToolMapper,
    _attribute,
    _backslash_refusal,
    _carries_credentials,
    _config,
    _description,
    _extension,
    _feeds_in_stated_order,
    _file_element_path,
    _flag_connection_source,
    _input_column_type,
    _is_true,
    _join_output_columns,
    _known_columns,
    _link,
    _looks_like_connection,
    _map_alteryx_type,
    _map_input_rows,
    _missing_column_refusal,
    _normalise_mode,
    _one_line,
    _original_config_lines,
    _passes_column_through,
    _placeholder_row,
    _received_file,
    _row,
    _safe_extension,
    _safe_path,
    _split_path,
    _summarizations,
    _text,
    _text_input_columns,
    _unique_column,
    _whole_number,
    map_append_fields,
    map_file_input,
    map_filter,
    map_formula,
    map_join,
    map_map_input,
    map_multi_field_formula,
    map_select,
    map_text_input,
    tool_label,
)
from flowfile_core.flowfile.converters.alteryx.report import ToolReportRow
from flowfile_core.flowfile.converters.alteryx.yxmd_parser import AlteryxTool
from flowfile_core.flowfile.flow_data_engine.geospatial import MAX_GRID_CELLS, RIGHT_SUFFIX, universe_renames
from flowfile_core.schemas import input_schema, schemas, transform_schema

ShapeKind = Literal["points", "lines", "multilines", "polygons", "multipolygons", "mixed"]
"""What a geometry column holds. ``lines`` and ``polygons`` have one part each, ``multilines`` and ``multipolygons`` one
or more, which Flowfile cannot stack in one column; ``mixed`` is text that holds something else than only points or
only polygons."""

LINES = ("lines", "multilines")
POLYGONS = ("polygons", "multipolygons")
KIND_WORDS: dict[ShapeKind, str] = {
    "points": "points",
    "lines": "single lines",
    "multilines": "lines of several parts",
    "polygons": "single polygons",
    "multipolygons": "polygons of several parts",
    "mixed": "text",
}
TARGETS_ANCHOR = "Targets"
UNIVERSE_ANCHOR = "Universe"
MATCHED_ANCHOR = "Matched"
UNMATCHED_ANCHOR = "Unmatched"
CENTROID = "Centroid"
WALK_LIMIT = 30
"""How many questions about the workflow may lead to one another in one go, so a long chain cannot exhaust the stack."""


Step = tuple[int, str, str]
"""A column as it leaves a tool: the tool's id, its output anchor and the column's name."""

Refusal = tuple[str, str]
"""Why a tool becomes a placeholder: the message and the reason slug of its report row."""


def _plain_word(kind: ShapeKind) -> str:
    """*kind* without saying whether its shapes can have several parts."""
    return kind.removeprefix("multi")


class Read(NamedTuple):
    """A geometry column a spatial tool reads, and the kind to assume when the workflow does not show it."""

    anchor: str
    column: str
    kind: ShapeKind


@dataclass(frozen=True)
class SpatialTool:
    """What the importer knows of one Alteryx spatial tool.

    ``refusal`` reads the configuration alone, since the plan asks it before anything is mapped. ``adds`` names the
    columns the tool adds as Flowfile will call them, each with the kind of shape it holds (``None``: a plain value).
    ``settings`` are the configuration tags the mapper reads.
    """

    mapper: ToolMapper
    refusal: Callable[[AlteryxTool], Refusal | None]
    reads: Callable[[EmitContext, AlteryxTool], list[Read]]
    adds: Callable[[EmitContext, AlteryxTool], dict[str, ShapeKind | None]]
    settings: frozenset[str]


class Origin(NamedTuple):
    """Where a column was made.

    ``source``: shapes typed in or read from a ``.yxdb`` file; ``added``: by a converted spatial tool; ``present``: the
    column is there and nothing says it holds shapes; ``unknown``: the import could not follow it.
    """

    role: Literal["source", "added", "present", "unknown"]
    tool_id: int
    column: str


@dataclass
class _Notes:
    """The messages of one report row, and whether one of them makes the row ``partial``."""

    messages: list[str] = field(default_factory=list)
    is_partial: bool = False

    def tell(self, message: str | None) -> None:
        """Add a message that leaves the status alone."""
        if message and message not in self.messages:
            self.messages.append(message)

    def differ(self, message: str | None) -> None:
        """Add a message about something the user has to check, or that Alteryx does differently."""
        self.tell(message)
        self.is_partial = self.is_partial or bool(message)

    def row(self, tool: AlteryxTool, node_ids: list[int], node_type: str) -> ToolReportRow:
        status, reason = ("partial", "option_unsupported") if self.is_partial else ("converted", "converted")
        return _row(tool, status, node_ids, node_type, self.messages, reason=reason)

    def add_to(self, row: ToolReportRow) -> ToolReportRow:
        """Give *row*, whose messages these are, the status they call for."""
        if row.status == "converted" and self.is_partial:
            row.status, row.reason = "partial", "option_unsupported"
        return row


class Field(NamedTuple):
    """What a Select does to one column: its new name, whether it stays, and the type it is changed to."""

    column: str
    name: str
    keep: bool = True
    data_type: str | None = None

    @property
    def is_changed(self) -> bool:
        return not self.keep or self.name != self.column or self.data_type is not None


# The shape plan


class _TooDeep(Exception):
    """A question led to ``WALK_LIMIT`` others that are still open; *unfinished* names them, the last one deepest."""

    def __init__(self, asked: _Answers, unfinished: list[Hashable]) -> None:
        super().__init__(unfinished)
        self.asked, self.unfinished = asked, unfinished


class _Answers:
    """Answers to questions that lead to other questions of the same sort, each worked out once.

    One that leads too deep for Python's stack stops, and the questions it left open are then answered one by one from
    the far end. So an answer does not depend on which question came first, unless the wires make a loop: a question
    that leads back to itself gets *in_a_loop*.
    """

    def __init__(self, work: Callable[[Any], Any], in_a_loop: Any) -> None:
        self.known: dict[Hashable, Any] = {}
        self._work, self._in_a_loop = work, in_a_loop
        self._open: dict[Hashable, None] = {}  # a set that keeps its order
        self._waiting: list[Hashable] = []

    def ask(self, question: Hashable) -> Any:
        if question in self.known:
            return self.known[question]
        if self._open:
            return self._answer(question)
        self._waiting = [question]
        try:
            while self._waiting:
                try:
                    self._answer(self._waiting[-1])
                    self._waiting.pop()
                except _TooDeep as stopped:
                    if stopped.asked is not self:
                        raise
                    self._waiting += stopped.unfinished
        finally:
            self._waiting = []
        return self.known[question]

    def _answer(self, question: Hashable) -> Any:
        if question in self._open or (self._open and question in self._waiting):
            return self._in_a_loop
        if len(self._open) >= WALK_LIMIT:
            raise _TooDeep(self, [*list(self._open)[1:], question])
        self._open[question] = None
        try:
            self.known[question] = self._work(question)
        finally:
            del self._open[question]
        return self.known[question]


class ShapePlan:
    """Which columns the source tools turn into geometry, and what every geometry column holds."""

    def __init__(self, ctx: EmitContext) -> None:
        self.ctx = ctx
        self.columns: dict[tuple[int, str], ShapeKind] = {}
        """(source tool id, column) -> the kind it holds, for every shape column a spatial tool reads."""
        self.joined_names: dict[int, dict[tuple[str, str], str]] = {}
        """Tool that puts two inputs side by side -> (input anchor, column) -> the name Alteryx gives that column in
        the result, for those a spatial tool reads whose own name does not say which input they come from."""
        self._names: dict[tuple[int, str], tuple[str, str | None]] = {}
        self._steps = _Answers(self._made_at, in_a_loop=frozenset())
        self._kinds = _Answers(self._kind_added, in_a_loop=None)
        self._spellings: dict[str, set[str]] | None = None

    def build(self) -> None:
        """Claim the source columns the spatial tools read, then those that meet them in a Union.

        The first claim on a column wins, so the tools that can only read one kind go first, with the matches whose
        settings fix it on both sides. The other matches, which go by what they find on either side, go last.
        """

        def turn(tool: AlteryxTool) -> tuple[bool, bool]:
            needs_one_kind = _states_both_kinds(tool) or tool.tool_name in ("SpatialProcess", "PolyBuild")
            return not needs_one_kind, tool.tool_name == "SpatialMatch"

        for tool in sorted(self._spatial_tools(), key=turn):
            for read in SPATIAL_TOOLS[tool.tool_name].reads(self.ctx, tool):
                self._claim(self.arriving(tool.tool_id, read.anchor, read.column), read.kind)
            if tool.tool_name == "CreatePoints":
                for column in _coordinate_fields(tool):
                    self.arriving(tool.tool_id, DEFAULT_INPUT_ANCHOR, column)
            if tool.tool_name == "PolyBuild":
                for column in filter(None, (_group_field(tool), _sequence_field(tool))):
                    self.arriving(tool.tool_id, DEFAULT_INPUT_ANCHOR, column)
        while self._claim_across_unions():
            pass

    def of_tool(self, tool_id: int) -> list[tuple[str, ShapeKind]]:
        """The shape columns of one source tool that a spatial tool reads, each with its kind."""
        return [(column, kind) for (source_id, column), kind in self.columns.items() if source_id == tool_id]

    def arriving(self, tool_id: int, anchor: str, column: str) -> frozenset[Origin]:
        """Where *column* as it arrives on one anchor was made; empty when it does not arrive."""
        unknown = Origin("unknown", tool_id, column)
        is_union = self.ctx.tools[tool_id].tool_name == "Union"
        wires = self.ctx.inbound.get(tool_id, []) if is_union else self.ctx.anchor_wires(tool_id, (anchor,))
        if len(wires) != 1 and not is_union:
            return frozenset({unknown} if wires else ())
        found: set[Origin] = set()
        for wire in wires:
            source = self.ctx.resolve_output(wire.origin_tool_id, wire.origin_anchor)
            found |= self._leaving(*source, column) if source is not None else {unknown}
        return frozenset(found)

    def arrives(self, tool_id: int, anchor: str, column: str) -> bool | None:
        """Whether *column* arrives on one anchor; ``None`` when the workflow does not show it."""
        origins = self.arriving(tool_id, anchor, column)
        if any(origin.role == "unknown" or self._is_assumed(origin) for origin in origins):
            return None
        return bool(origins)

    def kind_of(self, origin: Origin) -> ShapeKind | None:
        """The kind of shape a column holds where it was made, as Flowfile makes it."""
        key = (origin.tool_id, origin.column)
        if origin.role != "added":
            return self.columns.get(key)
        return self._kinds.ask(key)

    def _kind_added(self, key: tuple[int, str]) -> ShapeKind | None:
        tool_id, column = key
        tool = self.ctx.tools[tool_id]
        return SPATIAL_TOOLS[tool.tool_name].adds(self.ctx, tool).get(column)

    def shape_of(self, tool_id: int, anchor: str, column: str) -> ShapeKind | None:
        """The one kind of shape arriving in *column*; ``None`` when it is not known or not one."""
        kinds = {self.kind_of(origin) for origin in self.arriving(tool_id, anchor, column)}
        return kinds.pop() if len(kinds) == 1 else None

    def holds_shapes(self, tool_id: int, anchor: str, column: str) -> bool:
        """Whether *column* arrives as geometry, of whatever kind."""
        return any(self.kind_of(origin) not in (None, "mixed") for origin in self.arriving(tool_id, anchor, column))

    def is_guess(self, tool_id: int, anchor: str, column: str) -> bool:
        """Whether the kind of *column* is only what its reader needs: it comes out of a ``.yxdb`` file."""
        return any(
            origin.role == "source" and self.ctx.tools[origin.tool_id].tool_name == "DbFileInput"
            for origin in self.arriving(tool_id, anchor, column)
        )

    def name_for(self, tool: AlteryxTool, wanted: str) -> tuple[str, str | None]:
        """The name Flowfile gives a column *tool* adds, and what to tell the user when that needs checking:
        ``MAY_BE_TAKEN`` when the workflow does not show whether the input has that name already.

        Decided once from the workflow alone, so the tools behind this one look for the same name whether they are
        mapped before or after it. How Alteryx numbers a name that is taken is only known for Spatial Process.
        """
        key = (tool.tool_id, wanted)
        if key not in self._names:
            self._names[key] = (wanted, None)  # ends the walk on a loop of wires
            try:
                self._names[key] = self._free_name(tool, wanted)
            except _TooDeep:
                del self._names[key]
                raise
        return self._names[key]

    def unions(self) -> Iterable[tuple[AlteryxTool, str, frozenset[Origin]]]:
        """Every Union with every shape column that arrives there, and where that column was made."""
        names = self._shape_names()
        for tool in self.ctx.tools.values():
            if tool.tool_name != "Union":
                continue
            for column in names:
                origins = self.arriving(tool.tool_id, DEFAULT_INPUT_ANCHOR, column)
                if any(self.kind_of(origin) for origin in origins):
                    yield tool, column, origins

    def _spatial_tools(self) -> list[AlteryxTool]:
        return [tool for tool in self.ctx.tools.values() if _is_converted(tool)]

    def _claim(self, origins: Iterable[Origin], kind: ShapeKind) -> bool:
        """Turn the source columns among *origins* into geometry; whether that added any.

        Typed-in shapes show their own kind. Those of a ``.yxdb`` file hold what the reader needs, *kind*: when that
        is wrong the run stops with a sentence naming what the column holds. A name that generated code cannot hold
        is left alone.
        """
        claimed = False
        for origin in origins:
            key = (origin.tool_id, origin.column)
            if origin.role != "source" or key in self.columns or _refuse_in_code(origin.column):
                continue
            typed = _typed_kind(self.ctx.tools[origin.tool_id], origin.column)
            self.columns[key] = typed or {"polygons": "multipolygons", "lines": "multilines"}.get(kind, kind)
            self._kinds.known.clear()
            claimed = True
        return claimed

    def _claim_across_unions(self) -> bool:
        """Claim the columns that are stacked with a geometry column in a Union; whether that added any."""
        claimed = False
        for _tool, _column, origins in list(self.unions()):
            kinds = {self.kind_of(origin) for origin in origins} - {None, "mixed"}
            if kinds:
                claimed = self._claim(origins, min(kinds)) or claimed
        return claimed

    def _shape_names(self) -> list[str]:
        """Every name a shape column can have in this workflow, renames included."""
        names = {column for _tool_id, column in self.columns}
        for tool in self._spatial_tools():
            names.update(name for name, kind in SPATIAL_TOOLS[tool.tool_name].adds(self.ctx, tool).items() if kind)
        renames: list[tuple[str, str]] = []
        for tool in self.ctx.tools.values() if names else ():
            for element in _config(tool).iter("SelectField"):
                old, new = element.get("field") or "", element.get("rename")
                if new:
                    bare = [old.removeprefix(f"{side}_") for side in _TWO_INPUT_SIDES]
                    renames += [(name, new) for name in dict.fromkeys([old, *bare])]
            if tool.tool_name == "Summarize":
                items, _unmapped = _summarizations(_config(tool))
                renames += [(item.column, item.output) for item in items if item.action in _SUMMARIZE_KEEPS_VALUE]
        while more := {new for old, new in renames if old in names} - names:
            names |= more
        return sorted(names)

    def _is_assumed(self, origin: Origin) -> bool:
        """Whether nothing but a reader's settings says that this column exists: a file without a cached schema."""
        tool = self.ctx.tools[origin.tool_id]
        return origin.role == "source" and tool.tool_name == "DbFileInput" and not tool.output_fields

    def _spelled_otherwise(self, name: str) -> list[str]:
        """The names in this workflow that differ from *name* in case alone, which are one name to Alteryx."""
        if self._spellings is None:
            self._spellings = {}
            for tool in self.ctx.tools.values():
                config = _config(tool)
                named = [
                    *tool.output_fields,
                    *(element.get("name") for element in config.iterfind("Fields/Field")),
                    *(element.get("rename") for element in config.iter("SelectField")),
                    *(element.get("field") for element in config.iterfind("FormulaFields/FormulaField")),
                ]
                for found in filter(None, named):
                    self._spellings.setdefault(found.lower(), set()).add(found)
        return sorted(self._spellings.get(name.lower(), set()) - {name})

    def _free_name(self, tool: AlteryxTool, wanted: str) -> tuple[str, str | None]:
        read = {read.column for read in SPATIAL_TOOLS[tool.tool_name].reads(self.ctx, tool)}

        def taken_by(name: str) -> str | None:
            if name in read:
                return name
            for found in (name, *self._spelled_otherwise(name)):
                if any(self.arrives(tool.tool_id, anchor, found) for anchor in _input_anchors(tool)):
                    return found
            return None

        def is_doubtful(name: str) -> bool:
            arrives = [self.arrives(tool.tool_id, anchor, name) for anchor in _input_anchors(tool)]
            return None in arrives or bool(_universe_file(tool))

        if (taken := taken_by(wanted)) is None:
            return wanted, MAY_BE_TAKEN if is_doubtful(wanted) else None
        if tool.tool_name == "SpatialProcess":
            number = 2
            while taken_by(name := f"{wanted}{number}"):
                number += 1
            return name, MAY_BE_TAKEN if is_doubtful(name) else None
        later = _name_used_later(self.ctx, tool, wanted)
        if later is not None and not taken_by(later):
            return later, (
                f"The input already has a column '{taken}'. The new one is called '{later}', the name a later tool "
                "in this workflow uses."
            )
        number = 1
        while taken_by(name := f"{wanted}_{number}"):
            number += 1
        return name, f"The input already has a column '{taken}', so the new one is called '{name}'."

    def _leaving(self, tool_id: int, anchor: str, column: str) -> frozenset[Origin]:
        """Where *column* as it leaves one output anchor was made."""
        return self._steps.ask((tool_id, anchor, column))

    def _made_at(self, step: Step) -> frozenset[Origin]:
        tool_id, anchor, column = step
        tool = self.ctx.tools.get(tool_id)
        return frozenset({Origin("unknown", tool_id, column)}) if tool is None else _follow(self, tool, anchor, column)


def _plan(ctx: EmitContext) -> ShapePlan:
    """The shape plan of this conversion, built the first time a mapper asks."""
    if ctx.shapes is None:
        ctx.shapes = ShapePlan(ctx)
        ctx.shapes.build()
    return ctx.shapes


def _is_converted(tool: AlteryxTool) -> bool:
    """Whether this is a spatial tool whose configuration the importer converts."""
    spatial = SPATIAL_TOOLS.get(tool.tool_name)
    return spatial is not None and spatial.refusal(tool) is None


def _refuse_in_code(column: str) -> bool:
    """Whether a column name cannot stand in generated code."""
    return bool(_backslash_refusal({"the column": column}) or DUNDER_RE.search(column))


def _name_used_later(ctx: EmitContext, tool: AlteryxTool, wanted: str) -> str | None:
    """The numbered form of *wanted* (``Centroid2``) that the tools behind this one use, when they use just one."""
    numbered = re.compile(re.escape(wanted) + r"[ _]?\d+")
    found: set[str] = set()
    reached, waiting = {tool.tool_id}, [tool.tool_id]
    while waiting:
        for connection in ctx.outbound.get(waiting.pop(), []):
            behind = ctx.tools.get(connection.dest_tool_id)
            if behind is None or behind.tool_id in reached:
                continue
            reached.add(behind.tool_id)
            waiting.append(behind.tool_id)
            for element in _config(behind).iter():
                values = [(element.text or "").strip(), *element.attrib.values()]
                found.update(value for value in values if numbered.fullmatch(value))
    return found.pop() if len(found) == 1 else None


# Following a column back through one tool

_TWO_INPUTS: dict[str, tuple[str, str]] = {
    "Join": ("Left", "Right"),
    "AppendFields": (TARGETS_ANCHOR, "Source"),
    "SpatialMatch": (TARGETS_ANCHOR, UNIVERSE_ANCHOR),
    "FindNearest": (TARGETS_ANCHOR, UNIVERSE_ANCHOR),
}
"""The two input anchors of a tool that puts their columns side by side, the one whose names win first."""
_TWO_INPUT_SIDES = tuple(dict.fromkeys(side for sides in _TWO_INPUTS.values() for side in sides))
_SUMMARIZE_KEEPS_VALUE = frozenset({SUMMARIZE_GROUP_BY, "first", "last"})


def _input_anchors(tool: AlteryxTool) -> tuple[str, ...]:
    """The input anchors of a tool, the one its placeholder passes on first."""
    return _TWO_INPUTS.get(tool.tool_name, (DEFAULT_INPUT_ANCHOR,))


def _follow(plan: ShapePlan, tool: AlteryxTool, anchor: str, column: str) -> frozenset[Origin]:
    """Where a column leaving *tool* was made; empty when the tool has no such column."""
    if tool.tool_name in SPATIAL_TOOLS and not _is_converted(tool):
        return plan.arriving(tool.tool_id, _input_anchors(tool)[0], column)
    if tool.tool_name in _TWO_INPUTS:
        return _follow_two_inputs(plan, tool, anchor, column)
    if _adds_column(plan, tool, column):
        return frozenset({Origin("added", tool.tool_id, column)})
    if tool.tool_name in _FOLLOW:
        return _FOLLOW[tool.tool_name](plan, tool, column)
    if _passes_column_through(tool, column):
        return _follow_input(plan, tool, column)
    return _follow_cached_schema(tool, column)


def _adds_column(plan: ShapePlan, tool: AlteryxTool, column: str) -> bool:
    return tool.tool_name in SPATIAL_TOOLS and column in SPATIAL_TOOLS[tool.tool_name].adds(plan.ctx, tool)


def _follow_input(plan: ShapePlan, tool: AlteryxTool, column: str) -> frozenset[Origin]:
    return plan.arriving(tool.tool_id, DEFAULT_INPUT_ANCHOR, column)


def _follow_cached_schema(tool: AlteryxTool, column: str) -> frozenset[Origin]:
    """What Alteryx's own cached column list says about a tool the plan cannot read."""
    if not tool.output_fields:
        return frozenset({Origin("unknown", tool.tool_id, column)})
    return frozenset({Origin("present", tool.tool_id, column)} if column in tool.output_fields else ())


def _follow_typed_data(plan: ShapePlan, tool: AlteryxTool, column: str) -> frozenset[Origin]:
    if tool.tool_name == "MapInput" and _normalise_mode(_text(_config(tool), "Mode")) != MAP_INPUT_DRAW_MODE:
        return frozenset({Origin("unknown", tool.tool_id, column)})
    if _typed_cells(tool, column) is None:
        return frozenset()
    role = "source" if _typed_kind(tool, column) else "present"
    return frozenset({Origin(role, tool.tool_id, column)})


def _follow_file(plan: ShapePlan, tool: AlteryxTool, column: str) -> frozenset[Origin]:
    """A ``.yxdb`` column is a shape when the cached schema types it so, or when there is no cached schema."""
    path, _table = _file_element_path(_config(tool))
    if _extension(_split_path(path)[1]) == YXDB_EXTENSION:
        if not tool.output_fields or tool.output_field_types.get(column) == "SpatialObj":
            return frozenset({Origin("source", tool.tool_id, column)})
    return _follow_cached_schema(tool, column)


def _follow_formula(plan: ShapePlan, tool: AlteryxTool, column: str) -> frozenset[Origin]:
    if any(element.get("field") == column for element in _config(tool).iterfind("FormulaFields/FormulaField")):
        return frozenset({Origin("present", tool.tool_id, column)})
    return _follow_input(plan, tool, column)


def _follow_summarize(plan: ShapePlan, tool: AlteryxTool, column: str) -> frozenset[Origin]:
    items, unmapped = _summarizations(_config(tool))
    if unmapped:
        return frozenset({Origin("unknown", tool.tool_id, column)})
    for item in items:
        if item.output == column:
            if item.action in _SUMMARIZE_KEEPS_VALUE:
                return _follow_input(plan, tool, item.column)
            return frozenset({Origin("present", tool.tool_id, column)})
    return frozenset()


def _follow_select(plan: ShapePlan, tool: AlteryxTool, column: str) -> frozenset[Origin]:
    fields = {element.get("field"): element for element in _config(tool).iterfind("SelectFields/SelectField")}
    others = fields.pop("*Unknown", None)
    for name, element in fields.items():
        if _is_true(element.get("selected")) and (element.get("rename") or name) == column:
            return _follow_input(plan, tool, name)
    if column in fields or others is None or not _is_true(others.get("selected")):
        return frozenset()
    return _follow_input(plan, tool, column)


def _follow_unless_dropped(plan: ShapePlan, tool: AlteryxTool, column: str) -> frozenset[Origin]:
    """A tool that only adds columns, except that it can leave out the shape it read."""
    if column == _dropped_source(tool):
        return frozenset()
    return _follow_input(plan, tool, column)


def _follow_built(plan: ShapePlan, tool: AlteryxTool, column: str) -> frozenset[Origin]:
    """A Poly-Build hands on its group field alone."""
    return _follow_input(plan, tool, column) if column == _group_field(tool) else frozenset()


def _follow_grid(plan: ShapePlan, tool: AlteryxTool, column: str) -> frozenset[Origin]:
    """One grid over all shapes has no column of the input."""
    return _follow_unless_dropped(plan, tool, column) if _is_grid_per_shape(tool) else frozenset()


def _follow_two_inputs(plan: ShapePlan, tool: AlteryxTool, anchor: str, column: str) -> frozenset[Origin]:
    """A column of a joined output is one the tool adds, or comes from the first input that provably has it, else
    from the input Alteryx names in front of it (``Right_Shape``), else from either. What a universe file holds is not
    known.

    An output that carries one input's rows alone keeps that input's columns.
    """
    first, second = _TWO_INPUTS[tool.tool_name]
    if anchor in (first, UNMATCHED_ANCHOR):
        return plan.arriving(tool.tool_id, first, column)
    if anchor == second:
        return plan.arriving(tool.tool_id, second, column)

    name = _selected_as(tool, column)
    if name is None:
        return frozenset()
    if _adds_column(plan, tool, name):
        return frozenset({Origin("added", tool.tool_id, name)})
    for side in (first, second):
        if plan.arrives(tool.tool_id, side, name):
            return _from_side(plan, tool, side, name, column)
    for side in (first, second):
        if name.startswith(f"{side}_") and plan.arriving(tool.tool_id, side, bare := name.removeprefix(f"{side}_")):
            return _from_side(plan, tool, side, bare, column)
    if tool.tool_name in SPATIAL_TOOLS and _universe_file(tool):
        return plan.arriving(tool.tool_id, first, name) | {Origin("unknown", tool.tool_id, name)}
    return plan.arriving(tool.tool_id, first, name) | plan.arriving(tool.tool_id, second, name)


def _selected_as(tool: AlteryxTool, column: str) -> str | None:
    """The field that leaves a two-input tool as *column*: one its selection gives that name, else *column* itself.
    ``None`` when the selection drops it or gives it another name."""
    fields = _selection_fields(tool)
    for element in fields:
        if _is_true(element.get("selected")) and (element.get("rename") or element.get("field")) == column:
            return element.get("field")
    return None if any(element.get("field") == column for element in fields) else column


def _selection_fields(tool: AlteryxTool) -> list[ET.Element]:
    """The fields a two-input tool lists in its selection."""
    listed = _config(tool).iterfind("SelectConfiguration/Configuration/SelectFields/SelectField")
    return [element for element in listed if element.get("field") not in (None, "", "*Unknown")]


def _from_side(plan: ShapePlan, tool: AlteryxTool, side: str, name: str, column: str) -> frozenset[Origin]:
    """Where *column* was made: it is *name* on one input. A name both inputs have, or that changes here, is noted, so
    the tool can give the column the name it has in Alteryx."""
    first, _second = _TWO_INPUTS[tool.tool_name]
    if name != column or (side != first and plan.arrives(tool.tool_id, first, name)):
        plan.joined_names.setdefault(tool.tool_id, {})[(side, name)] = column
    return plan.arriving(tool.tool_id, side, name)


_FOLLOW: dict[str, Callable[[ShapePlan, AlteryxTool, str], frozenset[Origin]]] = {
    "TextInput": _follow_typed_data,
    "MapInput": _follow_typed_data,
    "DbFileInput": _follow_file,
    "Union": _follow_input,
    "Formula": _follow_formula,
    "Summarize": _follow_summarize,
    "AlteryxSelect": _follow_select,
    "CreatePoints": _follow_input,
    "TradeArea": _follow_unless_dropped,
    "Buffer": _follow_unless_dropped,
    "SpatialInfo": _follow_input,
    "Distance": _follow_input,
    "Generalize": _follow_unless_dropped,
    "SpatialProcess": _follow_input,
    "PolyBuild": _follow_built,
    "MakeGrid": _follow_grid,
}


# Shapes at the source


def _typed_cells(tool: AlteryxTool, column: str) -> list[str | None] | None:
    """The cells of one column typed into a Text Input or Map Input; ``None`` when it has no such column."""
    if tool.tool_name not in ("TextInput", "MapInput"):
        return None
    config = _config(tool)
    names = [element.get("name") for element in config.iterfind("Fields/Field")]
    if column not in names:
        return None
    return [cells[names.index(column)] for cells in _map_input_rows(config, len(names))]


def _typed_kind(tool: AlteryxTool, column: str) -> ShapeKind | None:
    """The kind of shape typed into one column; ``None`` when its filled cells are not all shapes."""
    kinds = {_literal_kind(cell) for cell in _typed_cells(tool, column) or [] if (cell or "").strip()}
    if not kinds or None in kinds:
        return None
    return kinds.pop() if len(kinds) == 1 else "mixed"


def _literal_kind(cell: str) -> ShapeKind | None:
    """What one ``{"type": ..., "coordinates": ...}`` cell holds; ``None`` when it is no such text."""
    try:
        shape = json.loads(cell)
    except (ValueError, RecursionError):
        return None
    if not isinstance(shape, dict) or not isinstance(shape.get("type"), str) or "coordinates" not in shape:
        return None
    kind, corners = shape["type"].lower(), shape["coordinates"]
    if kind == "point" and _is_corner(corners):
        return "points"
    if kind == "polygon" and _is_list_of(corners, lambda ring: _is_list_of(ring, _is_corner)):
        return "polygons"
    return "mixed"


def _is_list_of(value: object, holds: Callable[[object], bool]) -> bool:
    return isinstance(value, list) and bool(value) and all(holds(item) for item in value)


def _is_corner(value: object) -> bool:
    return _is_list_of(value, lambda number: type(number) in (int, float)) and len(value) >= 2


def map_text_input_with_shapes(tool: AlteryxTool, ctx: EmitContext) -> ToolReportRow:
    """A Text Input, with the shape columns a spatial tool reads turned into geometry."""
    return _add_geometry_steps(tool, ctx, map_text_input(tool, ctx))


def map_map_input_with_shapes(tool: AlteryxTool, ctx: EmitContext) -> ToolReportRow:
    """A Map Input, with the shape columns a spatial tool reads turned into geometry."""
    geometry = frozenset(column for column, _kind in _plan(ctx).of_tool(tool.tool_id))
    return _add_geometry_steps(tool, ctx, map_map_input(tool, ctx, geometry))


def map_file_input_with_shapes(tool: AlteryxTool, ctx: EmitContext) -> ToolReportRow:
    """An Input Data tool, with the shape columns of a ``.yxdb`` a spatial tool reads turned into geometry."""
    return _add_geometry_steps(tool, ctx, map_file_input(tool, ctx))


def _add_geometry_steps(tool: AlteryxTool, ctx: EmitContext, row: ToolReportRow) -> ToolReportRow:
    """Chain one code node per planned column behind a source tool that was converted."""
    columns = _plan(ctx).of_tool(tool.tool_id)
    if row.status == "placeholder" or not columns:
        return row
    notes = _Notes(row.messages, is_partial=row.status == "partial")
    for step, (column, kind) in enumerate(columns, start=1):
        if kind == "mixed":
            notes.differ(
                f"Column '{column}' does not hold only points or only polygons. A Flowfile geometry column holds one "
                "kind, so it stays text and the spatial tools cannot read it."
            )
            continue
        node_id = _emit_geometry_step(
            tool, ctx, column, kind, notes, taken=ctx.tool_columns.get(tool.tool_id), dx=step * FORMULA_STEP_DX, dy=0
        )
        _link(ctx, row.flowfile_node_ids[-1], node_id)
        row.flowfile_node_ids.append(node_id)
    ctx.register_all_outputs(tool.tool_id, row.flowfile_node_ids[-1])
    return notes.add_to(row)


def _emit_geometry_step(
    tool: AlteryxTool,
    ctx: EmitContext,
    column: str,
    kind: ShapeKind,
    notes: _Notes,
    *,
    taken: list[str] | None,
    dx: int,
    dy: int,
) -> int:
    """Emit the code node that turns one column of text or ``.yxdb`` shapes into geometry; its input is not wired."""
    word = _plain_word(kind)
    if _typed_kind(tool, column):
        template = spatial_code.TEXT_POINTS if kind == "points" else spatial_code.TEXT_POLYGONS
        code = spatial_code.fill(template, column=column)
        notes.tell(f"Column '{column}' holds {word} as text. A Polars code node turns them into a geometry column.")
    else:
        code = spatial_code.fill(
            spatial_code.SHAPES_YXDB,
            shapes=word,
            column=column,
            row=_unique_column("__ff_row", taken),
            shape=_unique_column("__ff_shape", taken),
        )
        notes.differ(
            f"Column '{column}' holds Alteryx shapes. A Polars code node reads them as {word}. If the run stops "
            "there, change SHAPES in that node to the word in the error."
        )
    header = f"# Alteryx {_one_line(tool_label(tool))} (ToolID {tool.tool_id}): '{_one_line(column)}' as geometry"
    settings = input_schema.NodePolarsCode(
        flow_id=ctx.flow_id,
        node_id=ctx.new_node_id(),
        polars_code_input=transform_schema.PolarsCodeInput(polars_code=f"{header}\n{code}"),
    )
    return ctx.add_node(tool, "polars_code", settings, dx=dx, dy=dy, description=f"{column}: {word} as geometry")


def _nodes_of(ctx: EmitContext, row: ToolReportRow) -> list[schemas.FlowfileNode]:
    """The nodes one tool became."""
    return [node for node in ctx.nodes if node.id in row.flowfile_node_ids]


# The tools between the spatial ones


def map_join_with_shapes(tool: AlteryxTool, ctx: EmitContext) -> ToolReportRow:
    """A Join, with the columns a spatial tool reads behind it under the names they have in Alteryx."""
    return _keep_alteryx_names(tool, ctx, map_join(tool, ctx))


def map_append_fields_with_shapes(tool: AlteryxTool, ctx: EmitContext) -> ToolReportRow:
    """An Append Fields, with the columns a spatial tool reads behind it under the names they have in Alteryx."""
    return _keep_alteryx_names(tool, ctx, map_append_fields(tool, ctx))


def _keep_alteryx_names(tool: AlteryxTool, ctx: EmitContext, row: ToolReportRow) -> ToolReportRow:
    """Rename the columns that reach a spatial tool under another name than Flowfile's join gives them.

    Alteryx calls the second of two columns ``Right_Shape`` where Flowfile says ``Shape_right``, and a selection that
    could not be converted leaves its renames out. The column of the other input that has the wanted name gets what the
    selection says about it, since the result has one column of a name.
    """
    plan, notes = _plan(ctx), _Notes(row.messages)
    wanted = plan.joined_names.get(tool.tool_id, {})
    for node in _nodes_of(ctx, row) if wanted else ():
        if node.type == "cross_join":
            settings = node.setting_input.cross_join_input
        elif node.type == "join" and node.setting_input.join_input.how == "inner":
            settings = node.setting_input.join_input
        else:
            continue
        sides = dict(zip(_TWO_INPUTS[tool.tool_name], (settings.left_select, settings.right_select), strict=True))
        for (side, column), name in wanted.items():
            if _rename_in_join(ctx, tool, side, sides[side], Field(column, name)):
                notes.tell(f"Column '{column}' of the {side} input is called '{name}' here, its name in Alteryx.")
            for other in sides.keys() - {side}:
                if (other, name) not in wanted and plan.arrives(tool.tool_id, other, name):
                    _rename_in_join(ctx, tool, other, sides[other], _selection_of(tool, name))
        for columns in (ctx.tool_columns, ctx.listed_columns):
            if columns.get(tool.tool_id) is not None:
                columns[tool.tool_id] = _join_output_columns(
                    settings.left_select.renames, settings.right_select.renames
                )
    return row


def _selection_of(tool: AlteryxTool, column: str) -> Field:
    """What the field selection of a two-input tool does to *column*; one it does not list makes way for another."""
    for element in _selection_fields(tool):
        if element.get("field") == column:
            return Field(column, element.get("rename") or column, _is_true(element.get("selected")))
    return Field(column, column, keep=False)


def _rename_in_join(
    ctx: EmitContext, tool: AlteryxTool, side: str, select: transform_schema.JoinInputs, field_: Field
) -> bool:
    """Put *field_* in the list of columns a join takes from one input; whether that changed anything.

    The list names every column when they are known, because a join puts those it names first.
    """
    if not select.renames:
        known = _known_columns(ctx, tool.tool_id, side) or []
        select.renames = [transform_schema.SelectInput(name, name) for name in known]
    for item in select.renames:
        if item.old_name == field_.column:
            is_new = (item.new_name, item.keep) != (field_.name, field_.keep)
            item.new_name, item.keep = field_.name, field_.keep
            return is_new
    select.renames.append(transform_schema.SelectInput(field_.column, field_.name, keep=field_.keep))
    return True


def map_select_with_shapes(tool: AlteryxTool, ctx: EmitContext) -> ToolReportRow:
    """A Select, without a change of type on a column that holds shapes: that would stop the run."""
    row = map_select(tool, ctx)
    notes = _Notes(row.messages)
    for item in (item for node in _nodes_of(ctx, row) for item in node.setting_input.select_input):
        if item.data_type_change and _plan(ctx).holds_shapes(tool.tool_id, DEFAULT_INPUT_ANCHOR, item.old_name):
            item.data_type, item.data_type_change = None, False
            _note_kept_shape(notes, item.old_name)
    return notes.add_to(row)


def _note_kept_shape(notes: _Notes, column: str) -> None:
    notes.differ(f"Column '{column}' stays a geometry column: Flowfile cannot change shapes to another type here.")


def map_filter_with_shapes(tool: AlteryxTool, ctx: EmitContext) -> ToolReportRow:
    """A Filter, whose expression may test a column that holds shapes."""
    return _adapt_expressions(tool, ctx, map_filter(tool, ctx))


def map_formula_with_shapes(tool: AlteryxTool, ctx: EmitContext) -> ToolReportRow:
    """A Formula, whose expressions may test a column that holds shapes."""
    return _adapt_expressions(tool, ctx, map_formula(tool, ctx))


def map_multi_field_formula_with_shapes(tool: AlteryxTool, ctx: EmitContext) -> ToolReportRow:
    """A Multi-Field Formula, which may run over a column that holds shapes."""
    return _adapt_expressions(tool, ctx, map_multi_field_formula(tool, ctx))


def _adapt_expressions(tool: AlteryxTool, ctx: EmitContext, row: ToolReportRow) -> ToolReportRow:
    """Make IsEmpty on a shape the test for a missing one, and say so where an expression reads a shape otherwise."""
    if row.status not in ("converted", "partial"):
        return row
    misread: list[str] = []
    for node in _nodes_of(ctx, row):
        settings = node.setting_input
        if node.type == "filter":
            filters = settings.filter_input
            filters.advanced_filter = _read_shapes(tool, ctx, filters.advanced_filter, misread)
        elif node.type == "formula":
            settings.function.function = _read_shapes(tool, ctx, settings.function.function, misread)
        elif node.type == "multi_field_formula":
            chosen = settings.multi_field_formula_input
            columns = {"list": chosen.selected_columns, "all": _known_columns(ctx, tool.tool_id, DEFAULT_INPUT_ANCHOR)}
            misread += [
                column
                for column in columns.get(chosen.selection_mode) or []
                if _plan(ctx).holds_shapes(tool.tool_id, DEFAULT_INPUT_ANCHOR, column)
            ]
    notes = _Notes(row.messages)
    for column in misread:
        notes.differ(
            f"This tool's expression reads column '{column}', which holds shapes. A Flowfile formula can only test "
            "whether a shape is missing, so the run can stop here."
        )
    return notes.add_to(row)


def _read_shapes(tool: AlteryxTool, ctx: EmitContext, expression: str, misread: list[str]) -> str:
    """*expression* as it works on shapes; the shape columns it does more with than test or copy join *misread*."""
    for column in dict.fromkeys(re.findall(r"\[([^\]]+)\]", expression)):
        if not _plan(ctx).holds_shapes(tool.tool_id, DEFAULT_INPUT_ANCHOR, column):
            continue
        shape, is_missing = f"[{column}]", f"is_empty([{column}])"
        expression = expression.replace(f'({is_missing} or {shape} = "")', is_missing)
        if shape in expression.replace(is_missing, "") and expression != shape:
            misread.append(column)
    return expression


def flag_mixed_unions(ctx: EmitContext, rows: dict[int, ToolReportRow]) -> None:
    """Say so on every Union where a geometry column does not hold one kind of shape on all wires."""
    plan = _plan(ctx)
    for tool, column, origins in plan.unions():
        kinds = {plan.kind_of(origin) for origin in origins}
        if len(kinds) == 1:
            continue
        if None in kinds:
            message = (
                f"The import could not follow column '{column}' back on every wire into this Union. The run stops "
                "here unless it holds the same kind of shape on all of them: check it before you run."
            )
        else:
            words = " and as ".join(sorted(KIND_WORDS[kind] for kind in kinds))
            message = (
                f"Column '{column}' reaches this Union as {words}. Flowfile cannot stack them: the run stops here."
            )
        row = rows[tool.tool_id]
        row.messages.append(message)
        if row.status == "converted":
            row.status, row.reason = "partial", "option_unsupported"


def flag_unmade_shapes(ctx: EmitContext, rows: dict[int, ToolReportRow]) -> None:
    """Say so on every spatial tool that reads a column of one that became a placeholder while it was mapped.

    The plan goes by the configuration alone, so to it such a tool still adds its column.
    """
    plan = _plan(ctx)
    for tool in ctx.tools.values():
        row = rows[tool.tool_id]
        if row.status == "placeholder" or not _is_converted(tool):
            continue
        for read in SPATIAL_TOOLS[tool.tool_name].reads(ctx, tool):
            for origin in plan.arriving(tool.tool_id, read.anchor, read.column):
                if origin.role == "added" and rows[origin.tool_id].status == "placeholder":
                    notes = _Notes(row.messages)
                    notes.differ(
                        f"Column '{read.column}' is not made here, because ToolID {origin.tool_id} was not converted. "
                        "The run stops at this tool until you rebuild that one."
                    )
                    notes.add_to(row)


# What the spatial mappers share

MAY_BE_TAKEN = "may be taken"
"""What ``ShapePlan.name_for`` says of a name when the workflow does not show whether the input has it already."""
CROSSED_STOPS = "A polygon that crosses itself stops the run here."
ZONE_STOPS = "An area that crosses the 180 degree meridian or comes too close to a pole stops the run here."
NOT_POINTS = (*LINES, *POLYGONS)
ANY_SHAPE = "points, lines or polygons"
EARTH_DIFFERS = "the two programs use a slightly different shape of the earth"
DISTANCE_DIFFERS = f"Distances can differ from Alteryx by about 0.5%: {EARTH_DIFFERS}."
_UNITS: dict[str, transform_schema.SpatialUnit] = {
    "miles": "miles",
    "kilometers": "kilometers",
    "meters": "meters",
    "feet": "feet",
}
"""Alteryx's units, normalised, to those of the spatial nodes."""
_MILES_OR_KILOMETERS = ("miles", "kilometers")


def _refused(tool: AlteryxTool, ctx: EmitContext, refusal: Refusal) -> ToolReportRow:
    """The placeholder of a spatial tool; one with two outputs says what comes out of them."""
    message, reason = refusal
    messages = [message]
    if len(_input_anchors(tool)) > 1:
        messages.append("Both outputs pass on the target rows.")
    return _placeholder_row(tool, ctx, messages, reason=reason)


def _absent(tool: AlteryxTool, ctx: EmitContext, anchor: str, columns: list[str]) -> Refusal | None:
    """Why a tool that names *columns* cannot run here: one of them is known not to arrive.

    The known columns can be short of one the plan could not follow, so both have to say that it is not there.
    """
    known = _known_columns(ctx, tool.tool_id, anchor)
    absent = _missing_column_refusal(
        known, [column for column in columns if _plan(ctx).arrives(tool.tool_id, anchor, column) is False]
    )
    if absent is None:
        return None
    return f"This Alteryx {tool_label(tool)} was not converted because {absent}.", "mapper_refused"


def _refuse_mixed(column: str, kind: ShapeKind | None) -> Refusal | None:
    """Why a tool cannot read *column*: its shapes are not of one kind, so it stayed text."""
    if kind != "mixed":
        return None
    return (
        f"Column '{column}' stays text because it does not hold only points or only polygons, so this tool has no "
        "geometry to read."
    ), "option_unsupported"


def _refuse_kind(
    ctx: EmitContext, tool: AlteryxTool, column: str, kind: ShapeKind | None, needed: ShapeKind, node: str
) -> Refusal | None:
    """Why *node*, which takes only *needed*, cannot read *column*: the workflow shows that it holds other shapes."""
    if kind is None or _plain_word(kind) == needed or _plan(ctx).is_guess(tool.tool_id, DEFAULT_INPUT_ANCHOR, column):
        return None
    if kind == "mixed":
        return _refuse_mixed(column, kind)
    return f"Column '{column}' holds {_plain_word(kind)}. {node} only takes {needed}.", "option_unsupported"


def _note_other_guess(notes: _Notes, column: str, kind: ShapeKind | None, needed: ShapeKind) -> None:
    """Say so when another tool made the import read the shapes of a file as a kind this tool cannot take."""
    if kind is not None and _plain_word(kind) != needed:
        notes.differ(
            f"Another tool made the import read column '{column}' as {_plain_word(kind)}, and this one only takes "
            f"{needed}. The run stops here, or already where the file is read if it holds {needed}."
        )


def _note_unknown_shape(
    notes: _Notes,
    column: str,
    kind: ShapeKind | None,
    known: list[str] | None,
    holds: str = ANY_SHAPE,
) -> None:
    if kind is None or (known is not None and column not in known):
        notes.differ(
            f"The import could not follow column '{column}' back to where it was made. It has to be a geometry column "
            f"of {holds}: check it before you run."
        )


def _note_unread_settings(notes: _Notes, tool: AlteryxTool) -> None:
    unread = sorted({element.tag for element in _config(tool)} - SPATIAL_TOOLS[tool.tool_name].settings)
    if unread:
        notes.differ(f"This tool carries settings Flowfile does not read: {', '.join(unread)}.")


def _listed(names: list[str], word: str) -> str:
    """Quoted names as one phrase: ``'a', 'b' or 'c'``."""
    quoted = [f"'{name}'" for name in names]
    return f" {word} ".join([", ".join(quoted[:-1]), quoted[-1]] if len(quoted) > 1 else quoted)


def _new_names(
    ctx: EmitContext, tool: AlteryxTool, wanted: Iterable[str], notes: _Notes, helpers: Iterable[str] = ()
) -> list[str]:
    """The names Flowfile gives the columns *tool* adds, with every doubt about them noted.

    *helpers* are columns the emitted nodes make and drop again, under a name that cannot be chosen.
    """
    plan, names, unsure = _plan(ctx), [], []
    for column in wanted:
        name, problem = plan.name_for(tool, column)
        names.append(name)
        if problem != MAY_BE_TAKEN:
            notes.differ(problem)
        known = [_known_columns(ctx, tool.tool_id, anchor) or [] for anchor in _input_anchors(tool)]
        if problem == MAY_BE_TAKEN or any(name in columns for columns in known):
            unsure.append(name)
    for helper in helpers:
        if any(plan.arrives(tool.tool_id, anchor, helper) is None for anchor in _input_anchors(tool)):
            unsure.append(helper)
    if unsure and len(_input_anchors(tool)) > 1:
        notes.differ(
            "The import does not know every column of these inputs. If one already has a column "
            f"{_listed(unsure, 'or')}, the run stops here."
        )
    elif unsure:
        notes.differ(
            "The import does not know every column of this input. If it already has a column "
            f"{_listed(unsure, 'or')}, that one is replaced."
        )
    return names


def _refuse_helpers(ctx: EmitContext, tool: AlteryxTool, helpers: Iterable[str]) -> Refusal | None:
    """Why the Spatial info node cannot be put in front: an input has a column under a name it needs."""
    for helper in helpers:
        for anchor in _input_anchors(tool):
            known = _known_columns(ctx, tool.tool_id, anchor) or []
            if helper in known or _plan(ctx).arrives(tool.tool_id, anchor, helper):
                return (
                    f"The input already has a column '{helper}', which the Spatial info node needs for its result."
                ), "option_unsupported"
    return None


def _refuse_code_name(column: str) -> Refusal | None:
    """Why a tool that becomes generated code cannot read *column*."""
    if not _refuse_in_code(column):
        return None
    return f"Column '{_one_line(column)}' has a name that generated code cannot hold.", "mapper_refused"


def _refuse_unit(text: str, units: Iterable[str]) -> Refusal | None:
    if _normalise_mode(text) in units:
        return None
    return f"The unit '{_one_line(text) or '(not stated)'}' is not one the import knows.", "option_unsupported"


def _number(text: str) -> float | None:
    """A finite number an Alteryx setting states; ``None`` for anything else."""
    try:
        value = float(text)
    except ValueError:
        return None
    return value if math.isfinite(value) else None


def _new_shape_name(ctx: EmitContext, tool: AlteryxTool, source: str, fallback: str) -> tuple[str, bool]:
    """What Alteryx calls the one shape column *tool* adds, and whether the workflow shows that.

    It is the one spatial field in the tool's cached schema that does not come from its input.
    """
    found = [
        name
        for name, alteryx_type in tool.output_field_types.items()
        if alteryx_type == "SpatialObj"
        and name != source
        and not _refuse_in_code(name)
        and not _plan(ctx).arrives(tool.tool_id, DEFAULT_INPUT_ANCHOR, name)
    ]
    return (found[0], True) if len(found) == 1 else (fallback, False)


def _note_guessed_names(notes: _Notes, names: list[str]) -> None:
    if names:
        word = "column" if len(names) == 1 else "columns"
        notes.differ(
            f"The workflow does not record what Alteryx calls the new {word} {_listed(names, 'and')}: rename "
            f"{'it' if len(names) == 1 else 'them'} if later tools expect another name."
        )


class _Chain:
    """The nodes one tool becomes, each wired to the one before it and set down to its lower right."""

    def __init__(self, tool: AlteryxTool, ctx: EmitContext) -> None:
        self.tool, self.ctx = tool, ctx
        self.node_ids: list[int] = []

    def add(
        self,
        node_type: str,
        settings_class: type,
        *,
        behind: tuple[int, str] | None = None,
        description: str = "",
        **settings: object,
    ) -> int:
        """Add a node behind the last one, or behind one output of another."""
        node_id, step = self.ctx.new_node_id(), len(self.node_ids)
        self.ctx.add_node(
            self.tool,
            node_type,
            settings_class(flow_id=self.ctx.flow_id, node_id=node_id, **settings),
            dx=step * FORMULA_STEP_DX,
            dy=step * FORMULA_STEP_DY,
            description=description,
        )
        if behind is not None or self.node_ids:
            source_id, handle = behind or (self.node_ids[-1], PASS_HANDLE)
            _link(self.ctx, source_id, node_id, handle)
        self.node_ids.append(node_id)
        return node_id

    def middle_of(self, column: str) -> str:
        """Add the middle of every shape in *column*, and return the name of the column that holds it."""
        self.add(
            "geo_spatial_info",
            input_schema.NodeGeoSpatialInfo,
            geo_spatial_info_input=transform_schema.GeoSpatialInfoInput(geometry_column=column, measures=["centroid"]),
        )
        return _middle_name(column)

    def code(self, body: str) -> int:
        """Generated code under the tool's name and its original configuration."""
        header = [f"Alteryx {_one_line(tool_label(self.tool))} (ToolID {self.tool.tool_id})"]
        lines = [f"# {line}" for line in [*header, *_original_config_lines(self.tool)]]
        return self.add(
            "polars_code",
            input_schema.NodePolarsCode,
            description=_description(self.tool),
            polars_code_input=transform_schema.PolarsCodeInput(polars_code="\n".join([*lines, body])),
        )

    def select(self, fields: list[Field], *, behind: tuple[int, str] | None = None) -> int:
        """A Select over *fields*, in their order, that keeps every column it does not list."""
        return self.add(
            "select",
            input_schema.NodeSelect,
            behind=behind,
            keep_missing=True,
            select_input=[
                transform_schema.SelectInput(
                    old_name=field_.column,
                    new_name=field_.name,
                    keep=field_.keep,
                    data_type=field_.data_type,
                    data_type_change=field_.data_type is not None,
                )
                for field_ in fields
            ],
        )

    def drop(self, columns: list[str]) -> None:
        if columns:
            self.select([Field(column, column, keep=False) for column in columns])

    def finish(self, notes: _Notes, node_type: str, known: list[str] | None, new: Iterable[str]) -> ToolReportRow:
        """Register a tool with one input and one output that keeps the columns *known* and adds *new*."""
        tool_id = self.tool.tool_id
        self.ctx.register_all_inputs(tool_id, self.node_ids[0])
        self.ctx.register_all_outputs(tool_id, self.node_ids[-1])
        dropped = _dropped_source(self.tool)
        self.ctx.tool_columns[tool_id] = (
            None if known is None else [name for name in dict.fromkeys([*known, *new]) if name != dropped]
        )
        _note_unread_settings(notes, self.tool)
        return notes.row(self.tool, self.node_ids, node_type)


def _middle_name(column: str) -> str:
    """The column the Spatial info node puts the middle of the shapes in *column* in."""
    return f"{column}_centroid"


def _dropped_source(tool: AlteryxTool) -> str | None:
    """The shape a tool read, when it leaves that column out."""
    config = _config(tool)
    if tool.tool_name == "TradeArea" and _attribute(config, "SpatialObj", "includeOut").lower() == "false":
        return _attribute(config, "SpatialObj", "field")
    if tool.tool_name in ("Buffer", "Generalize"):
        is_left_out = _attribute(config, "IncludeSourceInOutput", "value").lower() == "false"
        return _text(config, "SpatialObjectField") if is_left_out else None
    if tool.tool_name == "MakeGrid" and _is_grid_per_shape(tool):
        return _text(config, "SpatialObjIn")
    return None


# Create Points

OFF_THE_MAP = (
    "Rows with a coordinate off the map (latitude beyond 90, longitude beyond 180) can stop Distance, Buffer and Find "
    "nearest here. Filter them out first if your data can hold any; Alteryx is reported to leave those points empty."
)


def _coordinate_fields(tool: AlteryxTool) -> tuple[str, str]:
    """The longitude and the latitude field of a Create Points tool."""
    return _attribute(_config(tool), "Fields", "fieldX"), _attribute(_config(tool), "Fields", "fieldY")


def _refuse_create_points(tool: AlteryxTool) -> Refusal | None:
    if not all(_coordinate_fields(tool)):
        return "This Alteryx Create Points does not name its longitude and latitude fields.", "mapper_refused"
    mode = _text(_config(tool), "Mode")
    if _normalise_mode(mode) != "double":
        return (
            f"This tool reads its coordinates as '{_one_line(mode) or '(not stated)'}'. The import only converts "
            "plain longitude and latitude (Double)."
        ), "option_unsupported"
    return None


def _is_typed_within(ctx: EmitContext, tool_id: int, column: str, limit: float) -> bool:
    """Whether a column comes from a Text Input where every cell is filled with a number no larger than *limit*."""
    origins = _plan(ctx).arriving(tool_id, DEFAULT_INPUT_ANCHOR, column)
    if len(origins) != 1:
        return False
    origin = next(iter(origins))
    source = ctx.tools[origin.tool_id]
    if source.tool_name != "TextInput" or origin.role != "present":
        return False
    names, _types, values, _inferred, _times = _text_input_columns(source)
    return all(isinstance(value, int | float) and abs(value) <= limit for value in values[names.index(origin.column)])


def map_create_points(tool: AlteryxTool, ctx: EmitContext) -> ToolReportRow:
    """Alteryx's Create Points onto the Create points node, on longitude and latitude."""
    longitude, latitude = _coordinate_fields(tool)
    known = _known_columns(ctx, tool.tool_id, DEFAULT_INPUT_ANCHOR)
    refusal = _refuse_create_points(tool) or _absent(tool, ctx, DEFAULT_INPUT_ANCHOR, [longitude, latitude])
    if refusal is not None:
        return _refused(tool, ctx, refusal)

    notes = _Notes()
    [name] = _new_names(ctx, tool, [CENTROID], notes)
    for column in (longitude, latitude):
        is_followed = _plan(ctx).arrives(tool.tool_id, DEFAULT_INPUT_ANCHOR, column)
        if known is not None and column not in known and not is_followed:
            notes.differ(f"The import could not follow column '{column}' back to where it was made: check it.")
        if _input_column_type(ctx, tool.tool_id, column) == "String":
            notes.differ(
                f"Column '{column}' is text. The run stops on a value that is not a number, an empty text included."
            )
    if not (_is_typed_within(ctx, tool.tool_id, longitude, 180) and _is_typed_within(ctx, tool.tool_id, latitude, 90)):
        notes.differ(OFF_THE_MAP)
    _note_unread_settings(notes, tool)

    settings = input_schema.NodeGeoCreatePoints(
        flow_id=ctx.flow_id,
        node_id=ctx.new_node_id(),
        geo_create_points_input=transform_schema.GeoCreatePointsInput(
            x_column=longitude, y_column=latitude, output_column_name=name
        ),
    )
    node_id = ctx.add_node(tool, "geo_create_points", settings, description=_description(tool))
    ctx.register_all_outputs(tool.tool_id, node_id)
    ctx.register_all_inputs(tool.tool_id, node_id)
    ctx.tool_columns[tool.tool_id] = list(dict.fromkeys([*known, name])) if known is not None else None
    return notes.row(tool, [node_id], "geo_create_points")


# Trade Area

TRADE_AREA = "SpatialObject_TradeArea"
RADIUS_SIZE = "RadiusSize"
_AREA_SIZE = re.compile(r"[0-9]+(?:\.[0-9]+)?(?:\s*-\s*[0-9]+(?:\.[0-9]+)?)?")
_COMPARED_MILES = 10


def _area_sizes(tool: AlteryxTool) -> list[str]:
    """The sizes of a Trade Area as typed: ``5.0``, or ``2-5`` for a ring."""
    return [size.strip() for size in _text(_config(tool), "Radii").split(",")]


def _size_edges(size: str) -> list[float] | None:
    """The outer and any inner distance of one size; ``None`` when it is no distance above 0."""
    if not _AREA_SIZE.fullmatch(size):
        return None
    edges = sorted((float(part) for part in size.split("-")), reverse=True)
    return edges if 0 < edges[0] < math.inf and len(set(edges)) == len(edges) else None


def _refuse_trade_area(tool: AlteryxTool) -> Refusal | None:
    config = _config(tool)
    column, unit = _attribute(config, "SpatialObj", "field"), _attribute(config, "Units", "units")
    if not column:
        return "This Alteryx Trade Area does not name its spatial field.", "mapper_refused"
    if _is_true(_attribute(config, "Units", "noOverlap")):
        return (
            "Alteryx cuts these areas so they do not overlap, which Flowfile has no equivalent for."
        ), "option_unsupported"
    if _normalise_mode(unit) == "minutes":
        return "Areas by drive time need Alteryx's road data, which Flowfile does not have.", "option_unsupported"
    if _is_true(_attribute(config, "Radius_FromField", "value")):
        return "The size comes from a field, and the import does not read which one.", "option_unsupported"
    for size in _area_sizes(tool):
        if _size_edges(size) is None:
            return f"The size '{_one_line(size)}' could not be read as a distance.", "mapper_refused"
    return _refuse_unit(unit, _MILES_OR_KILOMETERS)


def _note_area_differences(notes: _Notes, sizes: list[str], unit: transform_schema.SpatialUnit) -> None:
    """Say how the areas compare with those of Alteryx, whose circles are known for 3 and 5 miles only."""
    if len(sizes) > 1:
        notes.differ(
            "Each row comes out once per size, in the order the sizes are listed. Alteryx does not state its row order."
        )
    if any("-" in size for size in sizes):
        notes.differ("Sizes such as '2-5' become rings, and RadiusSize holds that text. Not compared with Alteryx.")
    furthest = max(_size_edges(size)[0] for size in sizes) * transform_schema.METRES_PER_UNIT[unit]
    if furthest > _COMPARED_MILES * transform_schema.METRES_PER_UNIT["miles"]:
        notes.differ("Compared with Alteryx for 3 and 5 miles only; areas this large can differ more.")
    if unit != "miles":
        notes.differ("Areas in kilometres have not been compared with Alteryx.")


def map_trade_area(tool: AlteryxTool, ctx: EmitContext) -> ToolReportRow:
    """Alteryx's Trade Area: one size onto the Buffer node, several sizes or a ring onto generated code.

    A Buffer node draws one zone per row, where Alteryx makes a row per size. The generated code draws the circle
    Alteryx draws. Around a line or a polygon Alteryx starts from its middle.
    """
    column = _attribute(_config(tool), "SpatialObj", "field")
    known = _known_columns(ctx, tool.tool_id, DEFAULT_INPUT_ANCHOR)
    refusal = _refuse_trade_area(tool) or _absent(tool, ctx, DEFAULT_INPUT_ANCHOR, [column])
    if refusal is not None:
        return _refused(tool, ctx, refusal)
    kind = _plan(ctx).shape_of(tool.tool_id, DEFAULT_INPUT_ANCHOR, column)
    helpers = [_middle_name(column)] if _needs_middle(ctx, tool, DEFAULT_INPUT_ANCHOR, column, kind) else []
    sizes, unit = _area_sizes(tool), _UNITS[_normalise_mode(_attribute(_config(tool), "Units", "units"))]
    is_code = len(sizes) > 1 or "-" in sizes[0]
    refusal = (
        _refuse_mixed(column, kind)
        or _refuse_helpers(ctx, tool, helpers)
        or (_refuse_code_name(column) if is_code else None)
    )
    if refusal is not None:
        return _refused(tool, ctx, refusal)

    notes = _Notes()
    _note_unknown_shape(notes, column, kind, known, holds="points")
    names = area, size_name = _new_names(ctx, tool, [TRADE_AREA, RADIUS_SIZE], notes, helpers)
    chain = _Chain(tool, ctx)
    source = chain.middle_of(column) if helpers else column
    if helpers:
        notes.differ(_from_the_middle(column, kind, "the area is drawn around"))
    if is_code:
        code = spatial_code.fill(
            spatial_code.CIRCLES,
            sizes=sizes,
            miles=transform_schema.METRES_PER_UNIT[unit] / transform_schema.METRES_PER_UNIT["miles"],
            column=source,
            helper=_unique_column("__ff_area", known),
            area=area,
            size=size_name,
        )
        chain.code(code)
        notes.tell(
            "A Polars code node draws these areas, because a Buffer node draws one size without a hole. Change the "
            "sizes in SIZES. A row without a point keeps an empty area."
        )
    else:
        chain.add(
            "geo_buffer",
            input_schema.NodeGeoBuffer,
            description=_description(tool),
            geo_buffer_input=transform_schema.GeoBufferInput(
                geometry_column=source, distance=float(sizes[0]), unit=unit, output_column_name=area
            ),
        )
        chain.add(
            "formula",
            input_schema.NodeFormula,
            function=transform_schema.FunctionInput(
                field=transform_schema.FieldInput(name=size_name, data_type="String"), function=f'"{sizes[0]}"'
            ),
        )
        notes.differ(
            f"The edge of the area can differ from Alteryx by about 0.5%: {EARTH_DIFFERS}. A row without a point "
            "keeps an empty area."
        )
        notes.tell(ZONE_STOPS)
    chain.drop([*helpers, *([column] if _dropped_source(tool) else [])])
    _note_area_differences(notes, sizes, unit)
    row = chain.finish(notes, "polars_code" if is_code else "geo_buffer", known, names)
    if len(sizes) > 1:
        row.reason = "row_order_unknown"
    return row


def _needs_middle(ctx: EmitContext, tool: AlteryxTool, anchor: str, column: str, kind: ShapeKind | None) -> bool:
    """Whether a tool that starts from points has to make the middle of the shapes in *column* first.

    So also when points are a guess: once the user sets the right kind in the node that reads the file, the run would
    go on and measure from the edge. The middle of a point is that point.
    """
    return kind in NOT_POINTS or (kind == "points" and _plan(ctx).is_guess(tool.tool_id, anchor, column))


def _from_the_middle(column: str, kind: ShapeKind | None, what: str) -> str:
    if kind == "points":
        return (
            f"The workflow does not say what kind of shape column '{column}' holds, so {what} the middle of each: for "
            "a point that is the point itself, for another shape Alteryx may place it slightly differently."
        )
    return (
        f"Column '{column}' does not hold points, so {what} the middle of each shape, which Alteryx may place "
        "slightly differently."
    )


# Buffer


def _buffer_size(tool: AlteryxTool) -> float | None:
    """The distance of a Buffer, below 0 to shrink the shape; ``None`` when it states none that draws anything."""
    return _number(_text(_config(tool), "BufferSizeSpecificValue")) or None


def _refuse_buffer(tool: AlteryxTool) -> Refusal | None:
    config = _config(tool)
    if not _text(config, "SpatialObjectField"):
        return "This Alteryx Buffer does not name its spatial field.", "mapper_refused"
    if _normalise_mode(_text(config, "BufferSizeSource")) != "specificvalue":
        return "The distance comes from a field, which the import does not read.", "option_unsupported"
    if _buffer_size(tool) is None:
        distance = _one_line(_text(config, "BufferSizeSpecificValue"))
        return f"The distance '{distance}' could not be used.", "mapper_refused"
    return _refuse_unit(_text(config, "Units"), _MILES_OR_KILOMETERS)


def _buffer_name(ctx: EmitContext, tool: AlteryxTool) -> tuple[str, bool]:
    return _new_shape_name(ctx, tool, _text(_config(tool), "SpatialObjectField"), "Buffer")


def _buffer_adds(ctx: EmitContext, tool: AlteryxTool) -> dict[str, ShapeKind | None]:
    """The zone around a shape of one part is one polygon; any other can fall into parts."""
    source = _plan(ctx).shape_of(tool.tool_id, DEFAULT_INPUT_ANCHOR, _text(_config(tool), "SpatialObjectField"))
    kind: ShapeKind | None = None
    if _buffer_size(tool) < 0 or source in ("multilines", "multipolygons"):
        kind = "multipolygons"
    elif source in ("points", "lines", "polygons"):
        kind = "polygons"
    return {_plan(ctx).name_for(tool, _buffer_name(ctx, tool)[0])[0]: kind}


def map_buffer(tool: AlteryxTool, ctx: EmitContext) -> ToolReportRow:
    """Alteryx's Buffer onto the Buffer node, in the unit and with the distance it states."""
    config = _config(tool)
    column = _text(config, "SpatialObjectField")
    known = _known_columns(ctx, tool.tool_id, DEFAULT_INPUT_ANCHOR)
    kind = _plan(ctx).shape_of(tool.tool_id, DEFAULT_INPUT_ANCHOR, column)
    refusal = _refuse_buffer(tool) or _absent(tool, ctx, DEFAULT_INPUT_ANCHOR, [column]) or _refuse_mixed(column, kind)
    if refusal is not None:
        return _refused(tool, ctx, refusal)

    notes = _Notes()
    _note_unknown_shape(notes, column, kind, known)
    wanted, is_shown = _buffer_name(ctx, tool)
    names = _new_names(ctx, tool, [wanted], notes)
    if not is_shown:
        _note_guessed_names(notes, names)
    simplifies = _is_true(_attribute(config, "GeneralizeToOnePercent", "value"))
    notes.differ(
        "The outline has other corner points than in Alteryx, and its distance can differ by about 0.5%: "
        f"{EARTH_DIFFERS}."
        + (" Alteryx also simplifies the outline to 1% of the distance, which Flowfile does not." if simplifies else "")
    )
    notes.tell(ZONE_STOPS)
    chain = _Chain(tool, ctx)
    chain.add(
        "geo_buffer",
        input_schema.NodeGeoBuffer,
        description=_description(tool),
        geo_buffer_input=transform_schema.GeoBufferInput(
            geometry_column=column,
            distance=_buffer_size(tool),
            unit=_UNITS[_normalise_mode(_text(config, "Units"))],
            output_column_name=names[0],
        ),
    )
    chain.drop([column] if _dropped_source(tool) else [])
    return chain.finish(notes, "geo_buffer", known, names)


# Spatial Info


class InfoItem(NamedTuple):
    """One thing Spatial Info can add: what Flowfile measures for it, and the columns it becomes."""

    measure: transform_schema.SpatialMeasure
    columns: tuple[str, ...]
    shape: ShapeKind | None = None
    is_guessed: bool = False


_INFO_ITEMS: dict[str, InfoItem] = {
    "areami": InfoItem("area", ("AreaSqMi",)),
    "areakm": InfoItem("area", ("AreaSqKm",), is_guessed=True),
    "areasqkm": InfoItem("area", ("AreaSqKm",), is_guessed=True),
    "centroidobj": InfoItem("centroid", (CENTROID,), "points", is_guessed=True),
    "centroidxy": InfoItem("centroid", ("CentroidX", "CentroidY")),
    "rectpolygon": InfoItem("bounding_box", ("BoundingRectPolygon",), "polygons", is_guessed=True),
    "rectxy": InfoItem("bounding_box", ("BR_Left", "BR_Top", "BR_Right", "BR_Bottom")),
}
"""Alteryx's items, normalised. ``is_guessed`` is a column name no Alteryx source confirms."""
_AREA_UNITS: dict[str, transform_schema.SpatialUnit] = {"AreaSqMi": "miles", "AreaSqKm": "kilometers"}


_UNMADE_ITEMS = {
    "rectobj": "the bounding rectangle as points",
    "endpointsobj": "the end points as points",
    "endpointsxy": "the end points as X and Y",
}
"""What Alteryx's own window calls the items Flowfile does not make, for the names its samples show."""


def _asked_items(tool: AlteryxTool) -> list[str]:
    return [element.get("name") or "" for element in _config(tool).iterfind("SelectedItems/Item")]


def _info_items(ctx: EmitContext, tool: AlteryxTool) -> tuple[list[InfoItem], list[str]]:
    """What a Spatial Info adds, in its own order, and the items Flowfile cannot make.

    The cached schema names a shape column when it is the only one asked for.
    """
    asked = _asked_items(tool)
    items = list(dict.fromkeys(_INFO_ITEMS[key] for name in asked if (key := _normalise_mode(name)) in _INFO_ITEMS))
    if len([name for name in asked if _normalise_mode(name).endswith(("obj", "polygon"))]) == 1:
        for index, item in enumerate(items):
            if item.shape is not None:
                source = _attribute(_config(tool), "SpatialObj", "field")
                name, is_shown = _new_shape_name(ctx, tool, source, item.columns[0])
                items[index] = item._replace(columns=(name,), is_guessed=not is_shown)
    return items, _in_words(name for name in asked if _normalise_mode(name) not in _INFO_ITEMS)


def _in_words(items: Iterable[str]) -> list[str]:
    return [_UNMADE_ITEMS.get(_normalise_mode(name), _one_line(name)) for name in items]


def _refuse_spatial_info(tool: AlteryxTool) -> Refusal | None:
    if not _attribute(_config(tool), "SpatialObj", "field"):
        return "This Alteryx Spatial Info does not name its spatial field.", "mapper_refused"
    asked = _asked_items(tool)
    if not asked:
        return "This Alteryx Spatial Info asks for nothing.", "mapper_refused"
    if not any(_normalise_mode(name) in _INFO_ITEMS for name in asked):
        return _not_made(_in_words(asked)), "option_unsupported"
    return None


def _not_made(items: list[str]) -> str:
    return f"Flowfile does not make these: {', '.join(items)}. Later tools that read them need another source."


def _info_adds(ctx: EmitContext, tool: AlteryxTool) -> dict[str, ShapeKind | None]:
    items, _unmade = _info_items(ctx, tool)
    return {_plan(ctx).name_for(tool, column)[0]: item.shape for item in items for column in item.columns}


def map_spatial_info(tool: AlteryxTool, ctx: EmitContext) -> ToolReportRow:
    """Alteryx's Spatial Info onto the Spatial info node, and a step that gives its columns Alteryx's form.

    One area is measured in its own unit and only renamed, in a Select that lists every column to keep their order.
    Anything else is read out of the measured columns by generated code.
    """
    column = _attribute(_config(tool), "SpatialObj", "field")
    known = _known_columns(ctx, tool.tool_id, DEFAULT_INPUT_ANCHOR)
    refusal = _refuse_spatial_info(tool) or _absent(tool, ctx, DEFAULT_INPUT_ANCHOR, [column])
    if refusal is not None:
        return _refused(tool, ctx, refusal)
    kind = _plan(ctx).shape_of(tool.tool_id, DEFAULT_INPUT_ANCHOR, column)
    items, unmade = _info_items(ctx, tool)
    measures = list(dict.fromkeys(item.measure for item in items))
    helpers = [f"{column}_{measure}" for measure in measures]
    is_one_area = known is not None and [item.measure for item in items] == ["area"]
    refusal = (
        _refuse_mixed(column, kind)
        or _refuse_helpers(ctx, tool, helpers)
        or (None if is_one_area else _refuse_code_name(column))
    )
    if refusal is not None:
        return _refused(tool, ctx, refusal)

    notes = _Notes()
    if unmade:
        notes.differ(_not_made(unmade))
    _note_unknown_shape(notes, column, kind, known)
    wanted = [name for item in items for name in item.columns]
    new_names = dict(zip(wanted, _new_names(ctx, tool, wanted, notes, helpers), strict=True))
    _note_guessed_names(notes, [new_names[name] for item in items if item.is_guessed for name in item.columns])
    if "area" in measures:
        notes.differ(f"Areas can differ from Alteryx by about 1%: {EARTH_DIFFERS}.")
    if "centroid" in measures and kind != "points":
        notes.differ("Alteryx may place the middle of a shape slightly differently.")

    chain = _Chain(tool, ctx)
    chain.add(
        "geo_spatial_info",
        input_schema.NodeGeoSpatialInfo,
        description=_description(tool),
        geo_spatial_info_input=transform_schema.GeoSpatialInfoInput(
            geometry_column=column, measures=measures, unit=_AREA_UNITS[wanted[0]] if is_one_area else "meters"
        ),
    )
    if is_one_area:
        chain.select([*(Field(name, name) for name in known), Field(helpers[0], new_names[wanted[0]])])
    else:
        read = [(name, new_names[name]) for name in wanted]
        shapes = {item.columns[0]: item.measure for item in items if item.shape is not None}
        chain.code(spatial_code.info_code(column, read, shapes, helpers))
    return chain.finish(notes, "geo_spatial_info", known, new_names.values())


# Distance


def _distance_columns(tool: AlteryxTool) -> tuple[str, str]:
    """The spatial field measured from and the one measured to."""
    return _text(_config(tool), "SpatialObjSource"), _text(_config(tool), "SpatialObjDest")


def _distance_name(tool: AlteryxTool) -> str:
    return f"Distance{_normalise_mode(_text(_config(tool), 'OutputUnits')).capitalize()}"


def _refuse_distance(tool: AlteryxTool) -> Refusal | None:
    config = _config(tool)
    if not all(_distance_columns(tool)):
        return "This Alteryx Distance does not name its spatial fields.", "mapper_refused"
    if not _is_true(_attribute(config, "OutputDistance", "value")):
        return (
            "This tool asks for no straight-line distance, and Flowfile has no drive time or direction."
        ), "option_unsupported"
    return _refuse_unit(_text(config, "OutputUnits"), _UNITS)


def _distance_reads(ctx: EmitContext, tool: AlteryxTool) -> list[Read]:
    start, end = _distance_columns(tool)
    measures_edge = _is_true(_attribute(_config(tool), "DistToInsideEdge", "value"))
    return [
        Read(DEFAULT_INPUT_ANCHOR, start, "points"),
        Read(DEFAULT_INPUT_ANCHOR, end, "polygons" if measures_edge else "points"),
    ]


_DISTANCE_EXTRAS = {
    "OutputCardinalDirection": "direction",
    "OutputDirectionDegrees": "direction in degrees",
    "ReturnNearest": "nearest point",
    "OutputDriveTimeAndDistance": "drive time",
}
"""The settings of a Distance that add a column Flowfile does not make."""


def map_distance(tool: AlteryxTool, ctx: EmitContext) -> ToolReportRow:
    """Alteryx's Distance onto the Distance node, in the unit it states.

    Alteryx measures from the middle of a line or a polygon to the nearest part of the other shape, so the middle is
    made first.
    """
    config = _config(tool)
    start, end = _distance_columns(tool)
    known = _known_columns(ctx, tool.tool_id, DEFAULT_INPUT_ANCHOR)
    refusal = _refuse_distance(tool) or _absent(tool, ctx, DEFAULT_INPUT_ANCHOR, [start, end])
    if refusal is not None:
        return _refused(tool, ctx, refusal)
    start_kind = _plan(ctx).shape_of(tool.tool_id, DEFAULT_INPUT_ANCHOR, start)
    end_kind = _plan(ctx).shape_of(tool.tool_id, DEFAULT_INPUT_ANCHOR, end)
    helpers = [_middle_name(start)] if _needs_middle(ctx, tool, DEFAULT_INPUT_ANCHOR, start, start_kind) else []
    refusal = _refuse_mixed(start, start_kind) or _refuse_mixed(end, end_kind) or _refuse_helpers(ctx, tool, helpers)
    if refusal is not None:
        return _refused(tool, ctx, refusal)

    notes = _Notes()
    extras = [word for setting, word in _DISTANCE_EXTRAS.items() if _is_true(_attribute(config, setting, "value"))]
    if extras:
        notes.differ(_not_made(extras))
    _note_unknown_shape(notes, start, start_kind, known, holds="points")
    _note_unknown_shape(notes, end, end_kind, known)
    names = _new_names(ctx, tool, [_distance_name(tool)], notes, helpers)
    unit = _UNITS[_normalise_mode(_text(config, "OutputUnits"))]
    if unit == "feet":
        _note_guessed_names(notes, names)
    may_be_area = end_kind in (None, *POLYGONS) or _plan(ctx).is_guess(tool.tool_id, DEFAULT_INPUT_ANCHOR, end)
    if _is_true(_attribute(config, "DistToInsideEdge", "value")) and may_be_area:
        notes.differ("Alteryx measures to the nearest edge from inside a polygon; here that distance is 0.")
    chain = _Chain(tool, ctx)
    if helpers:
        notes.differ(_from_the_middle(start, start_kind, "the distance runs from"))
    chain_start = chain.middle_of(start) if helpers else start
    chain.add(
        "geo_distance",
        input_schema.NodeGeoDistance,
        description=_description(tool),
        geo_distance_input=transform_schema.GeoDistanceInput(
            from_column=chain_start, to_column=end, unit=unit, output_column_name=names[0]
        ),
    )
    chain.drop(helpers)
    notes.differ(DISTANCE_DIFFERS)
    return chain.finish(notes, "geo_distance", known, names)


# Spatial Match

_RELATIONS: dict[str, transform_schema.SpatialRelation] = {
    "within": "within",
    "contains": "contains",
    "intersects": "intersects",
    "touchesorintersects": "intersects",
    "touches": "touches",
}
"""Alteryx's match type, normalised, to the relation of the Spatial match node."""
_POINT_AND_AREA = frozenset({("points", "polygons"), ("polygons", "points")})
_SAME_MATCHES: dict[str, frozenset[tuple[str, str]]] = {
    "within": frozenset({("points", "polygons")}),
    "contains": frozenset({("polygons", "points")}),
    "intersects": _POINT_AND_AREA,
    "touchesorintersects": _POINT_AND_AREA | {("polygons", "polygons")},
}
"""The (target, universe) kinds for which both programs find the same pairs, borders apart."""
_SLIVER = "Alteryx accepts a shape that sticks out by up to 0.01%; Flowfile does not."
_MATCH_DIFFERENCES = {
    "within": _SLIVER,
    "contains": _SLIVER,
    "intersects": "Flowfile also matches polygons that only share a border, which Alteryx's Intersects leaves out.",
}
POINTS_DIFFER = "Alteryx does not state how it matches points with points. Here they need the same coordinates."
LINES_DIFFER = (
    "Matches on lines can differ: Alteryx may compare the rectangle around a line, Flowfile compares the line itself."
)


def _match_method(tool: AlteryxTool) -> str:
    return _normalise_mode(_attribute(_config(tool), "Method", "method"))


def _states_both_kinds(tool: AlteryxTool) -> bool:
    """Whether a tool's settings say which side holds polygons: a Spatial Match on Within or Contains."""
    return tool.tool_name == "SpatialMatch" and _match_method(tool) in ("within", "contains")


def _match_columns(tool: AlteryxTool) -> tuple[str, str]:
    """The spatial field of the targets and of the universe."""
    config = _config(tool)
    return _attribute(config, "Target", "SpatialObj"), _attribute(config, "Universe", "SpatialObj")


def _universe_file(tool: AlteryxTool) -> str:
    """The path of the file a two-input tool names as its universe; empty when it reads a wire."""
    universe = _config(tool).find("Universe")
    return "" if universe is None else _file_element_path(universe)[0]


def _refuse_universe_file(tool: AlteryxTool) -> Refusal | None:
    path = _universe_file(tool)
    if not path:
        return None
    if _carries_credentials(path) or _looks_like_connection(path):
        return "The universe comes from a database or connection, not a file.", "connection_string"
    filename = _split_path(path)[1]
    if _extension(filename) != YXDB_EXTENSION:
        return (
            f"The universe comes from a file Flowfile's import does not read here ({_safe_extension(filename)}).",
            "file_format",
        )
    return None


def _refuse_spatial_match(tool: AlteryxTool) -> Refusal | None:
    if not all(_match_columns(tool)):
        return "This Alteryx Spatial Match does not name its spatial fields.", "mapper_refused"
    if _match_method(tool) not in _RELATIONS:
        method = _one_line(_attribute(_config(tool), "Method", "method")) or "(not stated)"
        return f"The match type '{method}' has no Flowfile equivalent.", "option_unsupported"
    return _refuse_universe_file(tool)


def _assumed_kinds(ctx: EmitContext, tool: AlteryxTool) -> tuple[ShapeKind, ShapeKind]:
    """What to take the targets and the universe for when the workflow does not show it: points and polygons.

    Which is which comes from the match type. Those other than Within and Contains work both ways, so there the side
    that is known decides. A Find Nearest is taken to compare points.
    """
    if tool.tool_name == "FindNearest":
        return "points", "points"
    if _states_both_kinds(tool):
        targets_are_areas = _match_method(tool) == "contains"
    else:
        target, universe = _match_columns(tool)
        targets_are_areas = _plan(ctx).shape_of(tool.tool_id, TARGETS_ANCHOR, target) in POLYGONS or (
            not _universe_file(tool) and _plan(ctx).shape_of(tool.tool_id, UNIVERSE_ANCHOR, universe) == "points"
        )
    return ("polygons", "points") if targets_are_areas else ("points", "polygons")


def _match_reads(ctx: EmitContext, tool: AlteryxTool) -> list[Read]:
    """The spatial fields a Spatial Match reads from its wires; a universe file is no wire."""
    target, universe = _match_columns(tool)
    target_kind, universe_kind = _assumed_kinds(ctx, tool)
    reads = [Read(TARGETS_ANCHOR, target, target_kind)]
    return reads if _universe_file(tool) else [*reads, Read(UNIVERSE_ANCHOR, universe, universe_kind)]


def _refuse_wires(ctx: EmitContext, tool: AlteryxTool) -> Refusal | None:
    """Why a two-input tool cannot run: an input has no wire, and no file either."""
    for anchor in _TWO_INPUTS[tool.tool_name]:
        if not ctx.anchor_wires(tool.tool_id, (anchor,)) and not (anchor == UNIVERSE_ANCHOR and _universe_file(tool)):
            return f"Nothing is connected to this tool's {anchor} input.", "mapper_refused"
    return None


def _note_match_differences(notes: _Notes, method: str, target: ShapeKind | None, universe: ShapeKind | None) -> None:
    """Say where the two programs can find other pairs, for the kinds of shape on both sides."""
    is_matched = "not matched" if method in ("within", "contains") else "matched"
    border = f"Points exactly on a border are {is_matched} here. Alteryx does not state its rule."
    if method == "touches":
        notes.differ(border)
    kinds = tuple(kind and _plain_word(kind) for kind in (target, universe))
    if kinds == ("points", "points"):
        notes.differ(POINTS_DIFFER)
    elif kinds not in _SAME_MATCHES.get(method, ()):
        notes.differ(_MATCH_DIFFERENCES.get(method))
    if not {"lines", None}.isdisjoint(kinds):
        notes.differ(LINES_DIFFER)
    notes.tell(border)


@dataclass
class _Sides:
    """The two inputs of a tool that compares targets with a universe, which can be a file it names itself."""

    path: str
    target: str
    universe: str
    targets: list[str] | None
    universes: list[str] | None
    target_kind: ShapeKind | None
    universe_kind: ShapeKind | None


def _sides(ctx: EmitContext, tool: AlteryxTool) -> _Sides:
    target, universe = _match_columns(tool)
    path = _universe_file(tool)
    return _Sides(
        path=path,
        target=target,
        universe=universe,
        targets=_known_columns(ctx, tool.tool_id, TARGETS_ANCHOR),
        universes=None if path else _known_columns(ctx, tool.tool_id, UNIVERSE_ANCHOR),
        target_kind=_plan(ctx).shape_of(tool.tool_id, TARGETS_ANCHOR, target),
        universe_kind=(
            _assumed_kinds(ctx, tool)[1] if path else _plan(ctx).shape_of(tool.tool_id, UNIVERSE_ANCHOR, universe)
        ),
    )


def _refuse_sides(ctx: EmitContext, tool: AlteryxTool, sides: _Sides) -> Refusal | None:
    """Why the two inputs cannot be compared."""
    return (
        _refuse_wires(ctx, tool)
        or _absent(tool, ctx, TARGETS_ANCHOR, [sides.target])
        or (None if sides.path else _absent(tool, ctx, UNIVERSE_ANCHOR, [sides.universe]))
        or _refuse_clash(sides.targets, sides.universes)
        or _refuse_mixed(sides.target, sides.target_kind)
        or _refuse_mixed(sides.universe, sides.universe_kind)
    )


def map_spatial_match(tool: AlteryxTool, ctx: EmitContext) -> ToolReportRow:
    """Alteryx's Spatial Match onto the Spatial match node, whose two outputs are Alteryx's two."""
    sides = _sides(ctx, tool)
    refusal = _refuse_spatial_match(tool) or _refuse_sides(ctx, tool, sides)
    if refusal is not None:
        return _refused(tool, ctx, refusal)

    notes = _Notes()
    _note_unknown_shape(notes, sides.target, sides.target_kind, sides.targets)
    _note_unknown_shape(notes, sides.universe, sides.universe_kind, sides.universes)
    chain = _Chain(tool, ctx)
    chain.add(
        "geo_spatial_match",
        input_schema.NodeGeoSpatialMatch,
        description=_description(tool),
        geo_spatial_match_input=transform_schema.GeoSpatialMatchInput(
            target_column=sides.target,
            universe_column=sides.universe,
            relation=_RELATIONS[_match_method(tool)],
        ),
    )
    _note_match_differences(notes, _match_method(tool), sides.target_kind, sides.universe_kind)
    node_ids = _emit_match_outputs(chain, sides, notes)
    return _match_row(tool, sides, notes, node_ids, "geo_spatial_match")


def _emit_match_outputs(
    chain: _Chain, sides: _Sides, notes: _Notes, added: tuple[str, ...] = (), helpers: tuple[str, ...] = ()
) -> list[int]:
    """Lay the inputs and the outputs of a two-input tool around the last node of *chain*; all its node ids.

    The field selection applies to the matched rows alone, so it becomes a Select behind that output. *added* are the
    columns the node adds to those rows, *helpers* the ones made in front of it, which leave neither output.
    """
    tool, ctx, tool_id = chain.tool, chain.ctx, chain.tool.tool_id
    first_id, node_id = chain.node_ids[0], chain.node_ids[-1]
    if sides.path:
        chain.node_ids += _emit_universe_file(tool, ctx, sides, node_id, notes)
    fields = _matched_fields(tool, ctx, sides, added, notes)
    drops = [Field(name, name, keep=False) for name in helpers]
    matched, unmatched = (node_id, PASS_HANDLE), (node_id, FAIL_HANDLE)
    if drops or any(field_.is_changed for field_ in fields or []) or (fields and _orders_fields(tool)):
        matched = chain.select([*(fields or []), *drops], behind=matched), PASS_HANDLE
    if drops and ctx.has_outgoing(tool_id, UNMATCHED_ANCHOR):
        unmatched = chain.select(drops, behind=unmatched), PASS_HANDLE
    _register_match(tool, ctx, first_id, node_id, matched, unmatched)
    ctx.tool_columns[tool_id] = None if fields is None else [field_.name for field_ in fields if field_.keep]
    ctx.anchor_columns[(tool_id, UNMATCHED_ANCHOR)] = sides.targets
    return chain.node_ids


def _match_row(tool: AlteryxTool, sides: _Sides, notes: _Notes, node_ids: list[int], node_type: str) -> ToolReportRow:
    _note_unread_settings(notes, tool)
    row = notes.row(tool, node_ids, node_type)
    return _flag_connection_source(tool, sides.path, row) if sides.path else row


def _register_match(
    tool: AlteryxTool,
    ctx: EmitContext,
    targets_id: int,
    universe_id: int,
    matched: tuple[int, str],
    unmatched: tuple[int, str],
) -> None:
    """Register the anchors of a two-input tool; an output Flowfile does not have is dropped and reported."""
    tool_id = tool.tool_id
    ctx.register_input(tool_id, DEFAULT_INPUT_ANCHOR, targets_id, MAIN)
    ctx.register_input(tool_id, TARGETS_ANCHOR, targets_id, MAIN)
    ctx.register_input(tool_id, UNIVERSE_ANCHOR, universe_id, RIGHT)
    ctx.register_output(tool_id, DEFAULT_OUTPUT_ANCHOR, *matched)
    ctx.register_output(tool_id, MATCHED_ANCHOR, *matched)
    ctx.register_output(tool_id, UNMATCHED_ANCHOR, *unmatched)
    for connection in ctx.outbound.get(tool_id, []):
        if (tool_id, connection.origin_anchor) not in ctx.output_map:
            ctx.inactive_outputs[(tool_id, connection.origin_anchor)] = (
                f"The '{connection.origin_anchor}' output of ToolID {tool_id} has no Flowfile equivalent, so the "
                "connection was not carried over."
            )


def _emit_universe_file(tool: AlteryxTool, ctx: EmitContext, sides: _Sides, node_id: int, notes: _Notes) -> list[int]:
    """Read the ``.yxdb`` a tool names as its universe into the right-hand input of *node_id*.

    The Universe anchor is suppressed, so a wire Alteryx left on it is reported rather than laid.
    """
    settings = input_schema.NodeRead(
        flow_id=ctx.flow_id, node_id=ctx.new_node_id(), received_file=_received_file(sides.path, YXDB_EXTENSION)
    )
    read_id = ctx.add_node(tool, "read", settings, dx=-FORMULA_STEP_DX, dy=ANTI_DY, is_start_node=True)
    notes.differ(
        f"The universe comes from the file '{_safe_path(sides.path)}' named in this tool; repoint the Read node at "
        "your own copy."
    )
    geometry_id = _emit_geometry_step(
        tool, ctx, sides.universe, sides.universe_kind, notes, taken=None, dx=0, dy=ANTI_DY
    )
    _link(ctx, read_id, geometry_id)
    _link(ctx, geometry_id, node_id, kind=RIGHT)
    ctx.suppress_input(tool.tool_id, (UNIVERSE_ANCHOR,))
    return [read_id, geometry_id]


# The fields of the matched rows


def _universe_names(targets: list[str], universe: list[str]) -> dict[str, str]:
    """The universe columns the node renames because the targets have them too, by their own name.

    Raises:
        ValueError: The new name is taken as well.
    """
    return universe_renames(pl.Schema(dict.fromkeys(targets, pl.Null)), pl.Schema(dict.fromkeys(universe, pl.Null)))


def _refuse_clash(targets: list[str] | None, universe: list[str] | None) -> Refusal | None:
    """Why the node cannot put the columns of both inputs side by side."""
    if targets is None or universe is None:
        return None
    try:
        _universe_names(targets, universe)
    except ValueError as error:
        return f"{error}.", "option_unsupported"
    return None


def _matched_selection(tool: AlteryxTool) -> ET.Element | None:
    """The field selection of the matched rows."""
    return _config(tool).find(f"SelectConfiguration/Configuration[@outputConnection='{MATCHED_ANCHOR}']")


def _orders_fields(tool: AlteryxTool) -> bool:
    """Whether the selection puts the fields of the matched rows in an order of its own."""
    return _is_true(_attribute(_matched_selection(tool), "OrderChanged", "value"))


def _matched_fields(
    tool: AlteryxTool, ctx: EmitContext, sides: _Sides, added: tuple[str, ...], notes: _Notes
) -> list[Field] | None:
    """Every column of the matched rows, from its name after the node to its name in Alteryx, in Alteryx's order.
    Those the node itself adds, *added*, come last unless the selection places them.

    ``None`` when the columns of an input are not known. Alteryx's name for a column both inputs have is not
    documented, so it is taken from the workflow: a field that ends with the column's name and is no column itself.
    """
    targets, universe, selection = sides.targets, sides.universes, _matched_selection(tool)
    elements = [] if selection is None else selection.findall("SelectFields/SelectField")
    entries = [element for element in elements if element.get("field") not in ("*Unknown", *_missing_fields(tool))]
    drops_others = any(e.get("field") == "*Unknown" and not _is_true(e.get("selected")) for e in elements)
    if targets is None or universe is None:
        notes.differ(
            "The import does not know every column here. If both inputs have a column with the same name, Flowfile "
            "adds _right to the universe's."
        )
        if entries or drops_others:
            notes.differ(_selection_dropped("it does not know which input each field comes from"))
        for (_side, column), name in _plan(ctx).joined_names.get(tool.tool_id, {}).items():
            notes.differ(
                f"A later tool reads '{name}'. That column is called '{column}' or '{column}{RIGHT_SUFFIX}' here: "
                "choose it in that tool."
            )
        return None

    renamed = _universe_names(targets, universe)
    columns = [*targets, *(renamed.get(name, name) for name in universe), *added]
    chosen, problem = _chosen_fields(tool, entries, {*targets, *universe, *added}, renamed)
    if drops_others:
        problem = "the selection drops every field it does not list, which Flowfile cannot express"
    if problem is None and _orders_fields(tool):
        names = [element.get("field") for element in elements if element.get("field") not in _missing_fields(tool)]
        columns = _in_stated_order(names, list(chosen)[: len(entries)], columns)
    if problem is None:
        for (side, column), name in _plan(ctx).joined_names.get(tool.tool_id, {}).items():
            own = column if side == TARGETS_ANCHOR else renamed.get(column, column)
            chosen.setdefault(own, Field(own, name))
    fields = [chosen.get(name, Field(name, name)) for name in columns]
    kept = [field_.name for field_ in fields if field_.keep]
    if problem is None and len(set(kept)) < len(kept):
        problem = "it gives two fields one name"
    if problem is not None:
        notes.differ(_selection_dropped(problem))
        chosen, fields = {}, [Field(name, name) for name in columns]
    _note_clashes(notes, targets, universe, [name for name, new_name in renamed.items() if new_name not in chosen])
    return _with_types(tool, ctx, sides, fields, renamed, [] if problem else entries, notes)


def _in_stated_order(names: list[str | None], listed: list[str], columns: list[str]) -> list[str]:
    """*columns* as the *names* of a selection order them: the *listed* ones, and the others at its ``*Unknown``."""
    others = [name for name in columns if name not in listed]
    place = names.index("*Unknown") if "*Unknown" in names else len(listed)
    return [*listed[:place], *others, *listed[place:]]


def _with_types(
    tool: AlteryxTool,
    ctx: EmitContext,
    sides: _Sides,
    fields: list[Field],
    renamed: dict[str, str],
    entries: list[ET.Element],
    notes: _Notes,
) -> list[Field]:
    """*fields* with the changes of type Flowfile can make, and a note on the others."""
    unmapped = [
        f"{element.get('field')} ({alteryx_type})"
        for element in entries
        if (alteryx_type := element.get("type")) not in (None, "", "SpatialObj")
        and _is_true(element.get("selected"))
        and _map_alteryx_type(alteryx_type) is None
    ]
    if unmapped:
        notes.differ(f"These data types have no Flowfile equivalent and were left unchanged: {', '.join(unmapped)}.")
    plan = _plan(ctx)
    shapes = {name for name in sides.targets if plan.holds_shapes(tool.tool_id, TARGETS_ANCHOR, name)}
    shapes |= {
        renamed.get(name, name) for name in sides.universes if plan.holds_shapes(tool.tool_id, UNIVERSE_ANCHOR, name)
    }
    typed = []
    for field_ in fields:
        if field_.data_type is not None and field_.column in shapes:
            _note_kept_shape(notes, field_.name)
            field_ = field_._replace(data_type=None)
        typed.append(field_)
    return typed


def _missing_fields(tool: AlteryxTool) -> set[str]:
    """The columns Alteryx adds to the matched rows and Flowfile does not."""
    return {"Direction"} if tool.tool_name == "FindNearest" else set()


def _selection_dropped(problem: str) -> str:
    return f"The field selection was not converted because {problem}; Flowfile keeps every column from both inputs."


def _chosen_fields(
    tool: AlteryxTool, entries: list[ET.Element], own_names: set[str], renamed: dict[str, str]
) -> tuple[dict[str, Field], str | None]:
    """What the workflow says about single columns, by the node's name for them, and a field it could not place.

    The cached schema of the tool names the clashing columns too, when the selection does not list them.
    """

    def universe_column(alteryx_name: str) -> str | None:
        clashing = [name for name in renamed if alteryx_name.endswith(name)]
        return renamed[max(clashing, key=len)] if clashing else None

    chosen: dict[str, Field] = {}
    for element in entries:
        name = element.get("field") or ""
        column = name if name in own_names else universe_column(name)
        if column is None:
            return {}, f"the selected field '{_one_line(name)}' does not match a column on either input"
        is_kept = _is_true(element.get("selected"))
        data_type = _map_alteryx_type(element.get("type")) if is_kept else None
        chosen[column] = Field(column, element.get("rename") or name, is_kept, data_type)
    given = own_names | _missing_fields(tool) | {field_.name for field_ in chosen.values()}
    extra = [name for name in tool.output_fields if name not in given and universe_column(name)]
    for name in extra:
        if [universe_column(other) for other in extra].count(universe_column(name)) == 1:
            chosen.setdefault(universe_column(name), Field(universe_column(name), name))
    return chosen, None


def _note_clashes(notes: _Notes, targets: list[str], universe: list[str], unnamed: list[str]) -> None:
    """Name the columns both inputs have whose name in Alteryx the workflow does not show."""
    if len(unnamed) == 1:
        notes.differ(
            f"Both inputs have '{unnamed[0]}'. Flowfile calls the universe's '{unnamed[0]}{RIGHT_SUFFIX}'; Alteryx "
            "uses another name, so later tools may not find it."
        )
    elif unnamed:
        notes.differ(
            f"Both inputs have {_listed(unnamed, 'and')}. Flowfile adds {RIGHT_SUFFIX} to the universe's; Alteryx "
            "uses other names, so later tools may not find them."
        )
    by_lower_case = {name.lower(): name for name in targets}
    for name in universe:
        if by_lower_case.get(name.lower(), name) != name:
            notes.differ(
                f"The inputs have '{by_lower_case[name.lower()]}' and '{name}', which are one name to Alteryx. It "
                "renames the universe's and Flowfile does not, so later tools may not find it."
            )


# Find Nearest

NEAREST_RANK = "FindNearestRank"


def _nearest_unit(tool: AlteryxTool) -> str:
    return _normalise_mode(_text(_config(tool), "MaxDistanceUnits"))


def _nearest_limits(tool: AlteryxTool) -> tuple[int | None, float | None]:
    """How many matches a Find Nearest asks for and how far it looks; ``None`` for one that cannot be used."""
    distance = _number(_attribute(_config(tool), "MaxDistance", "value"))
    return (
        _whole_number(_attribute(_config(tool), "HowMany", "value"), minimum=1),
        distance if distance is not None and distance > 0 else None,
    )


def _refuse_find_nearest(tool: AlteryxTool) -> Refusal | None:
    config = _config(tool)
    if not all(_match_columns(tool)):
        return "This Alteryx Find Nearest does not name its spatial fields.", "mapper_refused"
    if _nearest_unit(tool).startswith("drive"):
        return "Nearest by drive time needs Alteryx's road data, which Flowfile does not have.", "option_unsupported"
    if _is_true(_attribute(config, "Ignore0", "value")):
        return "This tool skips matches at distance 0, which Find nearest cannot do.", "option_unsupported"
    if unit := _refuse_unit(_text(config, "MaxDistanceUnits"), _MILES_OR_KILOMETERS):
        return unit
    for setting, limit in zip(("HowMany", "MaxDistance"), _nearest_limits(tool), strict=True):
        if limit is None:
            what = "number of matches" if setting == "HowMany" else "maximum distance"
            stated = _one_line(_attribute(config, setting, "value")) or "(not stated)"
            return f"The {what} '{stated}' could not be used.", "mapper_refused"
    return _refuse_universe_file(tool)


def _nearest_columns(tool: AlteryxTool) -> tuple[str, str]:
    """What Alteryx calls the distance and the rank."""
    return f"Distance{_nearest_unit(tool).capitalize()}", NEAREST_RANK


def map_find_nearest(tool: AlteryxTool, ctx: EmitContext) -> ToolReportRow:
    """Alteryx's Find Nearest onto the Find nearest node, whose two outputs are Alteryx's two.

    Alteryx searches from the middle of a target that is a line or a polygon, so that is made first.
    """
    sides = _sides(ctx, tool)
    starts_from_middle = _needs_middle(ctx, tool, TARGETS_ANCHOR, sides.target, sides.target_kind)
    helpers = (_middle_name(sides.target),) if starts_from_middle else ()
    refusal = _refuse_find_nearest(tool) or _refuse_sides(ctx, tool, sides) or _refuse_helpers(ctx, tool, helpers)
    if refusal is not None:
        return _refused(tool, ctx, refusal)

    notes = _Notes()
    _note_unknown_shape(notes, sides.target, sides.target_kind, sides.targets, holds="points")
    _note_unknown_shape(notes, sides.universe, sides.universe_kind, sides.universes)
    distance, rank = added = tuple(_new_names(ctx, tool, _nearest_columns(tool), notes, helpers))
    matches, furthest = _nearest_limits(tool)
    chain = _Chain(tool, ctx)
    target = chain.middle_of(sides.target) if helpers else sides.target
    chain.add(
        "geo_find_nearest",
        input_schema.NodeGeoFindNearest,
        description=_description(tool),
        geo_find_nearest_input=transform_schema.GeoFindNearestInput(
            target_column=target,
            universe_column=sides.universe,
            number_of_matches=matches,
            unit=_UNITS[_nearest_unit(tool)],
            max_distance=furthest,
            distance_column_name=distance,
            rank_column_name=rank,
        ),
    )
    if helpers:
        notes.differ(_from_the_middle(sides.target, sides.target_kind, "the search starts from"))
    is_guess = sides.path or _plan(ctx).is_guess(tool.tool_id, UNIVERSE_ANCHOR, sides.universe)
    if sides.universe_kind != "points" or is_guess:
        notes.differ(
            f"The distance to a line or polygon in '{sides.universe}' runs to its nearest edge. Alteryx may measure to "
            "its middle."
        )
    notes.differ(DISTANCE_DIFFERS)
    notes.differ(
        f"A target gets at most {matches} {'match' if matches == 1 else 'matches'}; Alteryx returns more when several "
        "are equally near. There is no Direction column."
    )
    notes.tell(
        "Every target is compared with every universe row, also with a maximum distance. Filter two large inputs first."
    )
    node_ids = _emit_match_outputs(chain, sides, notes, added, helpers)
    return _match_row(tool, sides, notes, node_ids, "geo_find_nearest")


# Generalize


def _refuse_generalize(tool: AlteryxTool) -> Refusal | None:
    config = _config(tool)
    if not _text(config, "SpatialObjectField"):
        return "This Alteryx Generalize does not name its spatial field.", "mapper_refused"
    if (_number(_text(config, "Threshold")) or 0) <= 0:
        distance = _one_line(_text(config, "Threshold")) or "(not stated)"
        return f"The distance '{distance}' could not be used.", "mapper_refused"
    return _refuse_unit(_text(config, "Units"), _MILES_OR_KILOMETERS)


def _generalized_name(tool: AlteryxTool) -> str:
    return f"{_text(_config(tool), 'SpatialObjectField')}_Generalize"


def _generalize_adds(ctx: EmitContext, tool: AlteryxTool) -> dict[str, ShapeKind | None]:
    """Points and lines stay what they are; a polygon can fall apart when it loses corner points."""
    source = _plan(ctx).shape_of(tool.tool_id, DEFAULT_INPUT_ANCHOR, _text(_config(tool), "SpatialObjectField"))
    kind = {"polygons": "multipolygons", "mixed": None}.get(source, source)
    return {_plan(ctx).name_for(tool, _generalized_name(tool))[0]: kind}


def map_generalize(tool: AlteryxTool, ctx: EmitContext) -> ToolReportRow:
    """Alteryx's Generalize onto the Generalize node, in the unit and with the distance it states."""
    config = _config(tool)
    column = _text(config, "SpatialObjectField")
    known = _known_columns(ctx, tool.tool_id, DEFAULT_INPUT_ANCHOR)
    kind = _plan(ctx).shape_of(tool.tool_id, DEFAULT_INPUT_ANCHOR, column)
    refusal = (
        _refuse_generalize(tool) or _absent(tool, ctx, DEFAULT_INPUT_ANCHOR, [column]) or _refuse_mixed(column, kind)
    )
    if refusal is not None:
        return _refused(tool, ctx, refusal)

    notes = _Notes()
    _note_unknown_shape(notes, column, kind, known)
    names = _new_names(ctx, tool, [_generalized_name(tool)], notes)
    if kind != "points":
        notes.differ(f"The outline can keep other corner points than in Alteryx: {EARTH_DIFFERS}.")
        if kind not in LINES:
            notes.differ(
                "A polygon, a part or a hole up to about twice the distance across disappears here. Alteryx does not "
                "state what it does with those."
            )
        if _is_true(_attribute(config, "Layerwise", "value")):
            notes.differ(
                "Alteryx is set to keep the borders that shapes share equal (Preserve Consistency for Entire Layer). "
                "Flowfile does every row by itself, so gaps and overlaps can appear between neighbours."
            )
    chain = _Chain(tool, ctx)
    chain.add(
        "geo_generalize",
        input_schema.NodeGeoGeneralize,
        description=_description(tool),
        geo_generalize_input=transform_schema.GeoGeneralizeInput(
            geometry_column=column,
            distance=_number(_text(config, "Threshold")),
            unit=_UNITS[_normalise_mode(_text(config, "Units"))],
            output_column_name=names[0],
        ),
    )
    chain.drop([column] if _dropped_source(tool) else [])
    return chain.finish(notes, "geo_generalize", known, names)


# Spatial Process

PROCESSED = "SpatialObj_Process"
_ACTIONS: dict[str, transform_schema.SpatialAction] = {
    "combine": "combine",
    "cut1from2": "second_minus_first",
    "cut2from1": "first_minus_second",
    "intersection": "intersection",
    "inverseintersection": "inverse_intersection",
}
"""Alteryx's action, normalised, to that of the Spatial process node. Alteryx's help text describes the two cuts the
other way round; its own table of results and a real workflow show that Cut1_From2 is the second without the first."""


def _process_columns(tool: AlteryxTool) -> tuple[str, str]:
    """The two spatial fields of a Spatial Process."""
    config = _config(tool)
    return _attribute(config, "SpatialObjFields", "field1"), _attribute(config, "SpatialObjFields", "field2")


def _refuse_spatial_process(tool: AlteryxTool) -> Refusal | None:
    if not all(_process_columns(tool)):
        return "This Alteryx Spatial Process does not name its two spatial fields.", "mapper_refused"
    action = _attribute(_config(tool), "Action", "action")
    if _normalise_mode(action) not in _ACTIONS:
        return f"The action '{_one_line(action) or '(not stated)'}' has no Flowfile equivalent.", "option_unsupported"
    return None


def map_spatial_process(tool: AlteryxTool, ctx: EmitContext) -> ToolReportRow:
    """Alteryx's Spatial Process onto the Spatial process node, with a Filter behind it when it leaves out empties."""
    columns = _process_columns(tool)
    known = _known_columns(ctx, tool.tool_id, DEFAULT_INPUT_ANCHOR)
    kinds = {column: _plan(ctx).shape_of(tool.tool_id, DEFAULT_INPUT_ANCHOR, column) for column in columns}
    refusal = _refuse_spatial_process(tool) or _absent(tool, ctx, DEFAULT_INPUT_ANCHOR, list(kinds))
    for column, kind in kinds.items():
        refusal = refusal or _refuse_kind(ctx, tool, column, kind, "polygons", "The Spatial process node")
    if refusal is not None:
        return _refused(tool, ctx, refusal)

    notes = _Notes()
    for column, kind in kinds.items():
        _note_unknown_shape(notes, column, kind, known, holds="polygons")
        _note_other_guess(notes, column, kind, "polygons")
    names = _new_names(ctx, tool, [PROCESSED], notes)
    action = _ACTIONS[_normalise_mode(_attribute(_config(tool), "Action", "action"))]
    chain = _Chain(tool, ctx)
    chain.add(
        "geo_spatial_process",
        input_schema.NodeGeoSpatialProcess,
        description=_description(tool),
        geo_spatial_process_input=transform_schema.GeoSpatialProcessInput(
            first_column=columns[0], second_column=columns[1], action=action, output_column_name=names[0]
        ),
    )
    if action in ("first_minus_second", "second_minus_first"):
        notes.differ(
            "Where the two polygons do not overlap, the cut gives the whole polygon here. Alteryx's help says that it "
            "gives an empty shape."
        )
    if _is_true(_attribute(_config(tool), "Action", "noEmpty")):
        chain.add(
            "filter",
            input_schema.NodeFilter,
            filter_input=transform_schema.FilterInput(mode="advanced", advanced_filter=f"not(is_empty([{names[0]}]))"),
        )
        notes.differ("This tool is set to give no empty shapes. The import takes that as: leave out rows without one.")
    notes.tell(CROSSED_STOPS)
    return chain.finish(notes, "geo_spatial_process", known, names)


# Poly-Build

BUILT = "SpatialObj_Built"
_BUILD_TYPES: dict[str, transform_schema.BuiltShape] = {
    "convexhull": "convex_hull",
    "sequencepolygon": "polygon",
    "sequencepolyline": "line",
}
"""Alteryx's build type, normalised, to the shape of the Build shapes node."""
_KEEPS_ROW_ORDER = frozenset(
    {
        *("AlteryxSelect", "Filter", "Formula", "MultiFieldFormula"),
        *("CreatePoints", "Buffer", "SpatialInfo", "Distance", "Generalize", "SpatialProcess"),
    }
)
"""Tools that hand on their rows in the order they arrive, in Alteryx and in Flowfile."""


def _group_field(tool: AlteryxTool) -> str:
    """The field a Poly-Build makes a shape per value of; empty when it makes one of all points."""
    return _attribute(_config(tool), "GroupField", "field")


def _sequence_field(tool: AlteryxTool) -> str:
    """The field a Poly-Build joins its points in the order of; a convex hull has none."""
    return "" if _built_shape(tool) == "convex_hull" else _attribute(_config(tool), "SequenceField", "field")


def _built_shape(tool: AlteryxTool) -> transform_schema.BuiltShape | None:
    return _BUILD_TYPES.get(_normalise_mode(_text(_config(tool), "BuildType")))


def _built_name(tool: AlteryxTool) -> str:
    """What the new shape is called; only the group field can be in the way, since no other column stays."""
    return f"{BUILT}_1" if _group_field(tool).lower() == BUILT.lower() else BUILT


def _refuse_poly_build(tool: AlteryxTool) -> Refusal | None:
    if not _attribute(_config(tool), "SpatialObj", "field"):
        return "This Alteryx Poly-Build does not name its spatial field.", "mapper_refused"
    if _built_shape(tool) is None:
        build_type = _one_line(_text(_config(tool), "BuildType")) or "(not stated)"
        return f"The build type '{build_type}' has no Flowfile equivalent.", "option_unsupported"
    return None


def _arrival_order(ctx: EmitContext, tool: AlteryxTool) -> Literal["sorted", "as made"] | None:
    """How the rows reach *tool* in the order they have in Alteryx: sorted, or as typed in or read from a file.
    ``None`` when that is not certain."""
    seen: set[int] = set()
    while tool.tool_id not in seen:
        seen.add(tool.tool_id)
        if _feeds_in_stated_order(ctx, tool.tool_id):
            return "sorted"
        wires = ctx.inbound.get(tool.tool_id, [])
        origin = ctx.resolve_output(wires[0].origin_tool_id, wires[0].origin_anchor) if len(wires) == 1 else None
        if origin is None or origin[0] not in ctx.tools:
            return None
        tool = ctx.tools[origin[0]]
        if tool.tool_name in ("TextInput", "MapInput", "DbFileInput"):
            return "as made"
        if tool.tool_name not in _KEEPS_ROW_ORDER:
            return None
    return None


def map_poly_build(tool: AlteryxTool, ctx: EmitContext) -> ToolReportRow:
    """Alteryx's Poly-Build onto the Build shapes node, and a Sort, since Alteryx's rows are in the order of the group.

    Without a sequence field a Record ID numbers the points as they arrive, but only where Flowfile provably keeps the
    order they have in Alteryx: another order draws another shape, and nothing would show it.
    """
    config, shape = _config(tool), _built_shape(tool)
    column, group = _attribute(config, "SpatialObj", "field"), _group_field(tool)
    order = _sequence_field(tool)
    needs_order = shape != "convex_hull" and not order
    known = _known_columns(ctx, tool.tool_id, DEFAULT_INPUT_ANCHOR)
    kind = _plan(ctx).shape_of(tool.tool_id, DEFAULT_INPUT_ANCHOR, column)
    refusal = (
        _refuse_poly_build(tool)
        or _absent(tool, ctx, DEFAULT_INPUT_ANCHOR, [name for name in (column, group, order) if name])
        or _refuse_kind(ctx, tool, column, kind, "points", "The Build shapes node")
    )
    arrival = _arrival_order(ctx, tool) if needs_order else None
    if refusal is None and needs_order and arrival is None:
        refusal = (
            (
                "This tool names no sequence field, and the import cannot tell in which order its points arrive. Add a "
                "column with their order and use a Build shapes node."
            ),
            "row_order_unknown",
        )
    if refusal is not None:
        return _refused(tool, ctx, refusal)

    notes, name = _Notes(), _built_name(tool)
    _note_unknown_shape(notes, column, kind, known, holds="points")
    _note_other_guess(notes, column, kind, "points")
    if name != BUILT:
        notes.differ(f"The group field is called '{group}', so the new column is called '{name}'.")
    chain = _Chain(tool, ctx)
    if needs_order:
        order = _unique_column("__ff_order", known)
        chain.add(
            "record_id",
            input_schema.NodeRecordId,
            record_id_input=transform_schema.RecordIdInput(output_column_name=order, offset=1),
        )
        notes.differ("This tool names no sequence field. The import joins the points in the order they arrive.")
        if arrival == "sorted":
            notes.differ(
                "Points that are equal in every field of the Sort in front can be joined in another order here: add "
                "the field with their order to that Sort."
            )
    chain.add(
        "geo_build_shapes",
        input_schema.NodeGeoBuildShapes,
        description=_description(tool),
        geo_build_shapes_input=transform_schema.GeoBuildShapesInput(
            point_column=column,
            shape=shape,
            group_columns=[group] if group else [],
            order_column=order or None,
            output_column_name=name,
        ),
    )
    if group:
        chain.add("sort", input_schema.NodeSort, sort_input=[transform_schema.SortByInput(column=group, how="asc")])
    notes.differ(
        "Too few points for the shape give an empty shape here. Alteryx does not state what it does with those."
    )
    return chain.finish(notes, "geo_build_shapes", [group] if group else [], [name])


# Make Grid

GRID_NAME, GRID = "GridName", "Grid"


def _is_grid_per_shape(tool: AlteryxTool) -> bool:
    return _is_true(_attribute(_config(tool), "GridPerObject", "value"))


def _is_grid_clipped(tool: AlteryxTool) -> bool:
    """Whether the cells are cut along the shape, which Alteryx only offers for a grid per shape."""
    return _is_grid_per_shape(tool) and _is_true(_attribute(_config(tool), "ClipToPoly", "value"))


def _refuse_make_grid(tool: AlteryxTool) -> Refusal | None:
    config = _config(tool)
    if not _text(config, "SpatialObjIn"):
        return "This Alteryx Make Grid does not name its spatial field.", "mapper_refused"
    size = _attribute(config, "GridSize", "value")
    if (_number(size) or 0) <= 0:
        return f"The grid size '{_one_line(size) or '(not stated)'}' could not be used.", "mapper_refused"
    return _refuse_unit(_text(config, "Units"), _MILES_OR_KILOMETERS)


def _grid_adds(ctx: EmitContext, tool: AlteryxTool) -> dict[str, ShapeKind | None]:
    """A cell is one square, unless it is cut. One grid over all shapes has no other column its names can meet."""
    names = (GRID_NAME, GRID)
    if _is_grid_per_shape(tool):
        names = tuple(_plan(ctx).name_for(tool, name)[0] for name in names)
    return dict(zip(names, (None, "multipolygons" if _is_grid_clipped(tool) else "polygons"), strict=True))


def map_make_grid(tool: AlteryxTool, ctx: EmitContext) -> ToolReportRow:
    """Alteryx's Make Grid onto the Make grid node: one grid over all shapes, or one per shape."""
    config = _config(tool)
    column = _text(config, "SpatialObjIn")
    is_per_shape, is_clipped = _is_grid_per_shape(tool), _is_grid_clipped(tool)
    known = _known_columns(ctx, tool.tool_id, DEFAULT_INPUT_ANCHOR)
    kind = _plan(ctx).shape_of(tool.tool_id, DEFAULT_INPUT_ANCHOR, column)
    refusal = (
        _refuse_make_grid(tool)
        or _absent(tool, ctx, DEFAULT_INPUT_ANCHOR, [column])
        or _refuse_mixed(column, kind)
        or (_refuse_kind(ctx, tool, column, kind, "polygons", "Clipping a grid") if is_clipped else None)
    )
    if refusal is not None:
        return _refused(tool, ctx, refusal)

    notes = _Notes()
    _note_unknown_shape(notes, column, kind, known, holds="polygons" if is_clipped else ANY_SHAPE)
    if is_clipped:
        _note_other_guess(notes, column, kind, "polygons")
    cell_name, cell = _new_names(ctx, tool, [GRID_NAME, GRID], notes) if is_per_shape else (GRID_NAME, GRID)
    notes.differ(
        "The cells can lie a little differently than in Alteryx, whose 1-mile cells seem to be 1 to 1.5% wider, so a "
        "shape can also get other cells."
    )
    notes.differ(
        "Cells are named by column and row from the north-west corner, such as Grid21_10, which Alteryx seems to do "
        "too. Alteryx does not state the order of its rows."
    )
    if is_per_shape:
        notes.differ(f"The input column '{column}' is left out, as Alteryx seems to do. The other columns stay.")
    else:
        notes.differ("Only the grid comes out, without the columns of the input, as Alteryx seems to do.")
    notes.tell(
        f"A grid of more than {MAX_GRID_CELLS:,} cells stops the run: choose a larger cell size, or filter the shapes "
        "first."
    )
    if is_per_shape and kind not in ("points", *LINES):
        notes.tell(CROSSED_STOPS)
    chain = _Chain(tool, ctx)
    chain.add(
        "geo_make_grid",
        input_schema.NodeGeoMakeGrid,
        description=_description(tool),
        geo_make_grid_input=transform_schema.GeoMakeGridInput(
            geometry_column=column,
            cell_size=_number(_attribute(config, "GridSize", "value")),
            unit=_UNITS[_normalise_mode(_text(config, "Units"))],
            per_shape=is_per_shape,
            clip=is_clipped,
            name_column_name=cell_name,
            output_column_name=cell,
        ),
    )
    chain.drop([column] if is_per_shape else [])
    return chain.finish(notes, "geo_make_grid", known if is_per_shape else [], [cell_name, cell])


SPATIAL_TOOLS: dict[str, SpatialTool] = {
    "CreatePoints": SpatialTool(
        mapper=map_create_points,
        refusal=_refuse_create_points,
        reads=lambda ctx, tool: [],
        adds=lambda ctx, tool: {_plan(ctx).name_for(tool, CENTROID)[0]: "points"},
        settings=frozenset({"Fields", "Mode"}),
    ),
    "SpatialMatch": SpatialTool(
        mapper=map_spatial_match,
        refusal=_refuse_spatial_match,
        reads=_match_reads,
        adds=lambda ctx, tool: {},
        settings=frozenset({"Target", "Universe", "Method", "SelectConfiguration"}),
    ),
    "TradeArea": SpatialTool(
        mapper=map_trade_area,
        refusal=_refuse_trade_area,
        reads=lambda ctx, tool: [
            Read(DEFAULT_INPUT_ANCHOR, _attribute(_config(tool), "SpatialObj", "field"), "points")
        ],
        adds=lambda ctx, tool: {
            _plan(ctx).name_for(tool, TRADE_AREA)[0]: "polygons",
            _plan(ctx).name_for(tool, RADIUS_SIZE)[0]: None,
        },
        settings=frozenset({"SpatialObj", "Units", "DriveTimeDataSet", "Radius_FromField", "Radii"}),
    ),
    "Buffer": SpatialTool(
        mapper=map_buffer,
        refusal=_refuse_buffer,
        reads=lambda ctx, tool: [Read(DEFAULT_INPUT_ANCHOR, _text(_config(tool), "SpatialObjectField"), "polygons")],
        adds=_buffer_adds,
        settings=frozenset(
            {
                "SpatialObjectField",
                "IncludeSourceInOutput",
                "GeneralizeToOnePercent",
                "BufferSizeSource",
                "BufferSizeSpecificValue",
                "Units",
            }
        ),
    ),
    "SpatialInfo": SpatialTool(
        mapper=map_spatial_info,
        refusal=_refuse_spatial_info,
        reads=lambda ctx, tool: [
            Read(DEFAULT_INPUT_ANCHOR, _attribute(_config(tool), "SpatialObj", "field"), "polygons")
        ],
        adds=_info_adds,
        settings=frozenset({"SpatialObj", "SelectedItems"}),
    ),
    "Distance": SpatialTool(
        mapper=map_distance,
        refusal=_refuse_distance,
        reads=_distance_reads,
        adds=lambda ctx, tool: {_plan(ctx).name_for(tool, _distance_name(tool))[0]: None},
        settings=frozenset(
            {
                *_DISTANCE_EXTRAS,
                "OutputDistance",
                "DistToInsideEdge",
                "SpatialObjSource",
                "SpatialObjDest",
                "OutputUnits",
                "IsMetric",
                "DriveTimeDataSet",
                "AllowReverseRoute",
                "MaxDriveTime",
                "DriveDistanceOnly",
            }
        ),
    ),
    "FindNearest": SpatialTool(
        mapper=map_find_nearest,
        refusal=_refuse_find_nearest,
        reads=_match_reads,
        adds=lambda ctx, tool: {_plan(ctx).name_for(tool, name)[0]: None for name in _nearest_columns(tool)},
        settings=frozenset(
            {
                "Target",
                "Universe",
                "HowMany",
                "MaxDistance",
                "MaxDistanceUnits",
                "Ignore0",
                "DriveTimeDataSet",
                "SelectConfiguration",
            }
        ),
    ),
    "Generalize": SpatialTool(
        mapper=map_generalize,
        refusal=_refuse_generalize,
        reads=lambda ctx, tool: [Read(DEFAULT_INPUT_ANCHOR, _text(_config(tool), "SpatialObjectField"), "polygons")],
        adds=_generalize_adds,
        settings=frozenset({"SpatialObjectField", "IncludeSourceInOutput", "Threshold", "Units", "Layerwise"}),
    ),
    "SpatialProcess": SpatialTool(
        mapper=map_spatial_process,
        refusal=_refuse_spatial_process,
        reads=lambda ctx, tool: [Read(DEFAULT_INPUT_ANCHOR, column, "polygons") for column in _process_columns(tool)],
        adds=lambda ctx, tool: {_plan(ctx).name_for(tool, PROCESSED)[0]: "multipolygons"},
        settings=frozenset({"SpatialObjFields", "Action"}),
    ),
    "PolyBuild": SpatialTool(
        mapper=map_poly_build,
        refusal=_refuse_poly_build,
        reads=lambda ctx, tool: [
            Read(DEFAULT_INPUT_ANCHOR, _attribute(_config(tool), "SpatialObj", "field"), "points")
        ],
        adds=lambda ctx, tool: {_built_name(tool): "lines" if _built_shape(tool) == "line" else "polygons"},
        settings=frozenset({"SpatialObj", "GroupField", "BuildType", "SequenceField"}),
    ),
    "MakeGrid": SpatialTool(
        mapper=map_make_grid,
        refusal=_refuse_make_grid,
        reads=lambda ctx, tool: [Read(DEFAULT_INPUT_ANCHOR, _text(_config(tool), "SpatialObjIn"), "polygons")],
        adds=_grid_adds,
        settings=frozenset({"SpatialObjIn", "GridSize", "Units", "GridPerObject", "ClipToPoly"}),
    ),
}

SPATIAL_MAPPERS: dict[str, ToolMapper] = {
    **{name: tool.mapper for name, tool in SPATIAL_TOOLS.items()},
    "TextInput": map_text_input_with_shapes,
    "MapInput": map_map_input_with_shapes,
    "DbFileInput": map_file_input_with_shapes,
    "Join": map_join_with_shapes,
    "AppendFields": map_append_fields_with_shapes,
    "AlteryxSelect": map_select_with_shapes,
    "Filter": map_filter_with_shapes,
    "Formula": map_formula_with_shapes,
    "MultiFieldFormula": map_multi_field_formula_with_shapes,
}
"""The mappers this module adds, by tool; those of tools that are not spatial replace the ones in ``mappers``."""
