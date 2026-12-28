"""The sandbox run: FlowFrame code a model wrote, built without running it and run where nothing is written.

:func:`run` takes the code and the person it runs for and answers a capped result or a refusal:

1. Simple build's ``ast`` pre-scan (``code_build.prescan``), with ``ff.read_catalog_table`` let through.
2. The notebook's clean run builds the nodes on a fresh graph and executes none of them.
3. The built payload is checked before any graph exists: at most :data:`MAX_NODES` nodes, each of a type on
   :data:`ALLOWED_NODE_TYPES`; a file read names a local file as the AI node policy decides (``node_class``), never a
   URL or object storage; a catalog read names a table read as it is now (no SQL, no changes): one of this catalog
   that is neither a virtual table, whose producer flow may run, nor kept by another catalog, or one of a remote
   catalog (``table_sources``) by its qualified name, which that catalog answers the person for. A virtual table's
   refusal is a :class:`VirtualTableRefusal`, so a result says ``virtual`` and a card can give that as its reason.
4. The graph lives for the call (``ephemeral_graph._ephemeral_graph``: a fresh flow id, never handed to the flow
   handler, so no tab, feed event or run record), every node stamped with the person, in Performance mode on the
   default backend, and runs with ``commit_sources=False`` inside ``registry.acting_for``.
5. One capped read (``bounded.capped_rows``) of the frame the code's last assignment binds, or of the aggregate a
   caller's ``plan`` builds over it, made before the run ends (``run_graph(before_end=)``): a remote table's reader
   is given its storage keys for the run, as in any flow's run, and its plan does not outlive it.

A timer stops the run and the read once :data:`WALL_SECONDS` (or the shorter ``wall`` a caller gives) have passed since
the call began; the result then says ``stopped``.

Where sharing is on the run reads as the person it is for: the clean run's catalog lookups keep what is not theirs
from them (``flowfile_frame._metadata``), a catalog read is one they may use (:func:`_catalog_refusal`, and the
node's own ``authorized`` when it runs) and a file one of their places (``workspace.require_data_paths``).
"""

from __future__ import annotations

import ast
import contextlib
import threading
import time
import uuid
from collections.abc import Callable
from dataclasses import dataclass, replace
from typing import Any

import polars as pl
from pydantic import ValidationError

from flowfile_core.ai import node_policy
from flowfile_core.ai.local_model import code_build
from flowfile_core.assistant import flow_output
from flowfile_core.catalog import table_sources
from flowfile_core.flowfile.execution import registry
from flowfile_core.flowfile.execution.errors import ComputeUnavailable
from flowfile_core.flowfile.execution.protocol import ComputeBackend, JobHandle
from flowfile_core.flowfile.flow_data_engine.bounded import capped_rows
from flowfile_core.flowfile.flow_graph import FlowGraph
from flowfile_core.flowfile.flow_graph.catalog_resolution import _resolve_catalog_table_info
from flowfile_core.flowfile.manage.ephemeral_graph import _ephemeral_graph
from flowfile_core.flowfile.manage.io_flowfile import _flowfile_data_to_flow_information
from flowfile_core.schemas import input_schema, schemas

MAX_NODES = 40
DEFAULT_ROWS = 200
MAX_ROWS = 1_000
WALL_SECONDS = 60.0

ALLOWED_NODE_TYPES: frozenset[str] = frozenset(
    {
        "read", "manual_input", "catalog_reader",
        "select", "filter", "formula", "multi_field_formula", "dynamic_rename", "data_cleansing", "sort", "record_id",
        "sample", "unique", "text_to_rows",
        "group_by", "window_functions", "pivot", "unpivot", "record_count",
        "join", "cross_join", "union",
    }
)  # fmt: skip
"""Node types the sandbox runs: local file reads, inline data, catalog table reads, transforms, aggregates, joins and
unions. Every other type is refused, writers, code nodes, subflows and connection readers among them."""

REFUSED_FF_NAMES: dict[str, str] = {
    name: reason for name, reason in code_build.REFUSED_FF_NAMES.items() if name != "read_catalog_table"
}
"""Simple build's refused ``ff.<name>`` set, less the catalog table read the sandbox runs."""

Plan = Callable[[pl.LazyFrame, pl.Schema], pl.LazyFrame]
"""A plan built over the last frame and its schema, read in its place (an aggregate of one row, say)."""


class VirtualTableRefusal(str):
    """The refusal for a virtual table. Reading one runs its producer flow or its query, which may hold any step, so
    the sandbox never does; a card words this refusal as a reason of its own."""


@dataclass(frozen=True)
class SandboxResult:
    """What a sandbox run answers: the rows, or why there are none.

    ``rows`` holds at most the rows asked for and ``truncated`` says the result had more. ``refusal`` says why the
    code was not run or was stopped (a refused call, node type, file or table, too many nodes, the wall clock),
    ``error`` why it did not build or failed while it ran; ``line`` is the line of the code either names, when known.
    ``stopped`` is set with the refusal when the wall clock stopped the run or the read. ``virtual`` is set with the
    refusal when a source is a virtual table. ``unreachable`` is set with
    the error when the run or the read failed because the compute backend could not be reached (a node's
    ``compute_error`` or the read's error is ``ComputeUnavailable``). ``flowfile_data`` is the built payload, set once
    it passed the payload check (also when the run then failed), and ``node_id`` the node the rows were read from.
    """

    rows: pl.DataFrame | None = None
    truncated: bool = False
    refusal: str | None = None
    error: str | None = None
    line: int | None = None
    node_id: int | None = None
    flowfile_data: dict[str, Any] | None = None
    stopped: bool = False
    unreachable: bool = False
    virtual: bool = False


def run(
    code: str, user_id: int, *, rows: int = DEFAULT_ROWS, plan: Plan | None = None, wall: float | None = None
) -> SandboxResult:
    """Run the FlowFrame ``code`` for ``user_id`` and read at most ``rows`` (at most :data:`MAX_ROWS`) of the frame
    its last assignment binds; with ``plan``, of the plan it builds from that frame and its schema. ``wall`` is a
    shorter clock for this call, never a longer one than :data:`WALL_SECONDS`."""
    started = time.monotonic()
    limit = WALL_SECONDS if wall is None else min(wall, WALL_SECONDS)
    code = code_build.ensure_import(code)
    try:
        code_build.prescan(code, REFUSED_FF_NAMES)
    except code_build.CodeBuildRefusal as refused:
        return SandboxResult(refusal=refused.message, line=refused.line)
    output = flow_output.active()
    if output and code.strip() == f"import flowfile as ff\n{output.line}":
        return _run_graph(output.payload, output.node_id, user_id, min(max(rows, 0), MAX_ROWS), started, plan, limit)
    name = _last_assigned_name(code)
    if name is None:
        return SandboxResult(refusal="The code assigns no frame; assign the answer last")
    built = code_build.interpret_script(
        code,
        user_id=user_id,
        flow_id=0,
        ceiling=max(n["id"] for n in output.payload["nodes"]) if output else 0,
        context=output.context() if output else None,
    )
    if built.error:
        if built.kind == "error":
            return SandboxResult(error=built.error, line=built.line)
        return SandboxResult(refusal=built.error, line=built.line)
    refusal = _payload_refusal(built.flowfile_data.get("nodes") or [], user_id)
    if refusal is not None:
        return SandboxResult(refusal=refusal, virtual=isinstance(refusal, VirtualTableRefusal))
    node_id = next((node_id for node_id, bound in built.names.items() if bound == name), None)
    if node_id is None:
        refusal = f"`{name}` is not a frame; assign the answer last"
        return SandboxResult(refusal=refusal, flowfile_data=None if output else built.flowfile_data)
    payload = kept = built.flowfile_data
    if output:
        try:
            payload, kept = output.attach(payload, node_id)
        except (ValueError, code_build.CodeBuildRefusal) as exc:
            return SandboxResult(refusal=str(exc))
        if refusal := _payload_refusal(payload["nodes"], user_id):
            return SandboxResult(refusal=refusal, virtual=isinstance(refusal, VirtualTableRefusal))
    result = _run_graph(payload, node_id, user_id, min(max(rows, 0), MAX_ROWS), started, plan, limit)
    return replace(result, node_id=node_id, flowfile_data=kept)


def _last_assigned_name(code: str) -> str | None:
    """The name the code's last plain assignment binds."""
    for statement in reversed(ast.parse(code).body):
        if isinstance(statement, ast.Assign) and len(statement.targets) == 1:
            target = statement.targets[0]
            return target.id if isinstance(target, ast.Name) else None
    return None


def _payload_refusal(nodes: list[dict[str, Any]], user_id: int | None = None) -> str | None:
    """Why the built nodes may not run in the sandbox for ``user_id``, or ``None``."""
    if len(nodes) > MAX_NODES:
        return f"The code builds {len(nodes)} nodes; the sandbox runs at most {MAX_NODES}"
    for node in nodes:
        node_type = node.get("type")
        settings = node.get("setting_input") if isinstance(node.get("setting_input"), dict) else {}
        if node_type not in ALLOWED_NODE_TYPES or settings.get("is_user_defined"):
            label = node.get("description") or node_type
            return f"The step `{label}` becomes a {node_type} node, which the sandbox does not run"
        if node_type == "read" and node_policy.node_class(node_type, settings) != "local_file":
            received = settings.get("received_file") or {}
            path = received.get("path") or received.get("abs_file_path")
            if path:
                return f"`{path}` is not a local file; the sandbox reads local files only"
            return "The read names no file; the sandbox reads local files only"
        if node_type == "catalog_reader":
            refusal = _catalog_refusal(settings, user_id)
            if refusal is not None:
                return refusal
    return None


def _catalog_refusal(settings: dict[str, Any], user_id: int | None) -> str | None:
    """Why a catalog read may not run in the sandbox: it is not a table of this catalog read as it is now, or not
    one ``user_id`` may use, which is worded like a table that does not exist. A table of a remote catalog is read
    as it is now by its qualified name when that catalog answers ``user_id`` for it (``RemoteCatalog.table_named``),
    and worded the same way when it does not."""
    try:
        # The save format keeps a node's ids and its person beside its settings, not in them.
        reader = input_schema.NodeCatalogReader.model_validate(
            {**settings, "flow_id": 0, "node_id": 0, "user_id": user_id}
        )
    except ValidationError as exc:
        return f"A catalog read cannot be read ({exc.error_count()} errors)"
    if reader.sql_query or reader.cdc_mode != "off":
        return "The sandbox reads a catalog table as it is now: no SQL, no changes"
    if table_sources.is_remote(reader.source):
        named = reader.catalog_full_table_name
        try:
            table_sources.remote(reader.source).table_named(user_id, named or "")
        except (LookupError, ValueError):
            return f"The catalog table `{named}` was not found"
        return None
    info = _resolve_catalog_table_info(reader)
    shown = info.table_name or reader.catalog_full_table_name or reader.catalog_table_name
    if info.kept_elsewhere is not None:
        return f"`{info.kept_elsewhere}` is kept by another catalog, which the sandbox does not read"
    if not info.authorized or info.table_id is None:
        return f"The catalog table `{shown}` was not found"
    if info.table_type == "virtual":
        return VirtualTableRefusal(
            f"`{shown}` is a virtual table. Reading it would run the flow or the query that produces it, and the "
            "assistant runs neither."
        )
    return None


class _Clock:
    """The wall clock's hand on one run: stops the graph and, once one is under way, the read."""

    def __init__(self, graph: FlowGraph) -> None:
        self.graph = graph
        self.fired = False
        self._read: tuple[ComputeBackend, str] | None = None
        self._lock = threading.Lock()

    def fire(self) -> None:
        with self._lock:
            self.fired = True
            read = self._read
        self.graph.cancel()
        if read is not None:
            backend, result_id = read
            with contextlib.suppress(Exception):
                backend.cancel(JobHandle(backend.id, result_id))

    def reading(self, backend: ComputeBackend, result_id: str) -> bool:
        """Note the read about to start; ``False`` when the clock already ran out."""
        with self._lock:
            self._read = (backend, result_id)
            return not self.fired


def _run_graph(
    flowfile_data: dict[str, Any],
    node_id: int,
    user_id: int,
    n: int,
    started: float,
    plan: Plan | None = None,
    wall: float | None = None,
) -> SandboxResult:
    """Build the payload on a graph that lives for the call, run it and read ``n`` rows of node ``node_id``, or of
    ``plan`` over it, stopped once ``wall`` seconds (:data:`WALL_SECONDS` when not given) have passed."""
    wall = WALL_SECONDS if wall is None else wall
    took = f"The run took longer than {wall:.0f} seconds and was stopped"
    stopped = SandboxResult(refusal=took, stopped=True)
    remaining = wall - (time.monotonic() - started)
    if remaining <= 0:
        return stopped
    info = _flowfile_data_to_flow_information(schemas.FlowfileData.model_validate(flowfile_data))
    info.flow_settings.execution_location = schemas.default_execution_location()
    info.flow_settings.execution_mode = "Performance"
    info.flow_settings.auto_save = False
    clock: _Clock | None = None
    read: dict[str, Any] = {}
    try:
        with _ephemeral_graph(info, "assistant-sandbox", user_id) as graph:
            graph._system_run = True
            clock = _Clock(graph)
            timer = threading.Timer(remaining, clock.fire)
            timer.start()

            def read_rows() -> None:
                if clock.fired or not all(step.success for step in graph.latest_run_info.node_step_result):
                    return
                try:
                    read["rows"] = _read(graph, node_id, n, plan, clock)
                except Exception as exc:
                    read["failed"] = exc

            try:
                with registry.acting_for(user_id):
                    outcome = graph.run_graph(commit_sources=False, before_end=read_rows)
                    if clock.fired:
                        return stopped
                    failed = next((step for step in outcome.node_step_result if step.success is False), None)
                    if failed is not None or not outcome.success:
                        return SandboxResult(
                            error=failed.error if failed is not None else "The run did not finish",
                            unreachable=failed is not None and failed.compute_error == ComputeUnavailable.__name__,
                        )
                    if "failed" in read:
                        raise read["failed"]
                    if read.get("rows") is None:
                        return stopped
                    table, truncated = read["rows"]
            finally:
                timer.cancel()
    except Exception as exc:
        if clock is not None and clock.fired:
            return stopped
        return SandboxResult(error=str(exc) or type(exc).__name__, unreachable=isinstance(exc, ComputeUnavailable))
    return SandboxResult(rows=pl.from_arrow(table), truncated=truncated)


def _read(graph: FlowGraph, node_id: int, n: int, plan: Plan | None, clock: _Clock) -> tuple[Any, bool] | None:
    """One capped read of ``n`` rows of node ``node_id``'s result, or of ``plan`` over it, with whether there were
    more; ``None`` when the clock ran out before it began."""
    node = graph.get_node(node_id)
    engine = node.get_resulting_data()
    ref = node.results.result_ref
    backend = registry.backend(ref.backend_id) if ref is not None else graph.execution_context.backend
    read_id = f"sandbox_{uuid.uuid4().hex}"
    if not clock.reading(backend, read_id):
        return None
    frame = engine.data_frame
    if plan is not None:
        frame = plan(frame.lazy(), engine.polars_schema())
    return capped_rows(backend, frame, n, result_id=read_id)
