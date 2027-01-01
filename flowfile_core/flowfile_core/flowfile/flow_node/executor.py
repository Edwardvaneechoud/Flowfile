"""
Node execution logic - separate from node definition.

Handles the 'how to run' independently from 'what to run'.
Enables stateless execution by accepting external state providers.
"""

from __future__ import annotations

import os
from collections.abc import Collection
from dataclasses import replace
from time import perf_counter
from typing import TYPE_CHECKING, Protocol

from flowfile_core.configs import logger, settings
from flowfile_core.configs.flow_log_format import count, format_elapsed
from flowfile_core.fileExplorer import workspace
from flowfile_core.flowfile.execution.context import (
    DEFAULT_PREVIEW_ROWS,
    ExecutionContext,
    current_context,
    use_context,
)
from flowfile_core.flowfile.execution.errors import ComputeError, ResultMissing
from flowfile_core.flowfile.execution.protocol import SubmitHints, worker_stores
from flowfile_core.flowfile.flow_node.models import (
    ExecutionDecision,
    InvalidationReason,
    InvalidExpressionError,
)
from flowfile_core.flowfile.flow_node.state import NodeExecutionState, SourceFileInfo
from flowfile_core.flowfile.parameter_resolver import node_parameters_resolved
from flowfile_core.schemas import input_schema
from shared.path_utils import is_url

if TYPE_CHECKING:
    from flowfile_core.configs.flow_logger import NodeLogger
    from flowfile_core.flowfile.flow_node.flow_node import FlowNode

IN_CORE_NODE_TYPES = frozenset({"output", "api_response", "flow_output", "run_flow"})
"""Node types whose result is computed when their function returns: a sink's is the input it wrote, a ``run_flow``
node's the child flow's output. They are never wide, ask no preview, and are materialised only for a boundary input,
so otherwise no backend computes or samples their rows during the run."""

OPERATION_NODE_TYPES = frozenset(
    {
        "database_writer",
        "cloud_storage_writer",
        "catalog_writer",
        "fuzzy_match",
        "random_split",
        "train_model",
        "apply_model",
        "polars_code",
        "sql_query",
        "python_script",
    }
)
"""Built-in node types whose function hands its inputs' plans to an operation (``FlowNode.run_op``) or a kernel, which
runs them itself: the writers, the fuzzy join, the random split, the ML nodes, Polars Code and SQL Query, and the
Python Script node, whose inputs are written for its kernel. Custom nodes (``UserDefinedNode`` settings) do too."""


def is_narrow_transform(node: FlowNode) -> bool:
    """Whether ``node`` maps rows without reshaping data across them, by its template's ``transform_type``.

    A custom node declares its own in its manifest. A node without a template default (manual input, the readers)
    is not narrow.
    """
    return node.node_default is not None and node.node_default.transform_type == "narrow"


RESCANNABLE_FILE_TYPES = frozenset({"parquet", "ipc"})
RESCANNABLE_CLOUD_FORMATS = frozenset({"parquet", "delta", "iceberg"})


def is_rescannable_scan(node: FlowNode) -> bool:
    """Whether ``node``'s plan is a scan of stored files that each consumer can run again for less than storing it.

    Every plan that executes such a scan pushes its own slice, filter and columns into it, so storing the whole scan
    for two consumers costs a full read and a write where each consumer would read only what it needs. A Delta scan
    resolves its version when each plan runs, so ``hints_for`` keeps storing a scan a writer below it writes to.
    It holds for a ``read`` of Parquet or IPC, a ``cloud_storage_reader`` of Parquet, Delta or Iceberg that is not a
    change read, and a ``catalog_reader`` of one stored table: not SQL, not a change read, not a virtual table, whose
    plan is whatever its producer does; a pinned version, a history view, a hub table and a table kept elsewhere are
    each still a scan of stored files. A database, API or stream reader is not one: reading it again
    costs the source and may answer other rows, and neither is a CSV, JSON or Excel read, whose limit does not reach
    the file.

    ``hints_for`` caps such a node's fan-out at 1, so it stays deferred however many plans execute it and is stored
    only for a preview, which keeps its row count and its one storage key for a Development run.
    """
    setting = node.setting_input
    if isinstance(setting, input_schema.NodeRead):
        return setting.received_file.file_type in RESCANNABLE_FILE_TYPES
    if isinstance(setting, input_schema.NodeCloudStorageReader):
        cloud = setting.cloud_storage_settings
        return cloud.file_format in RESCANNABLE_CLOUD_FORMATS and cloud.cdc_mode == "off"
    if isinstance(setting, input_schema.NodeCatalogReader):
        return not setting.sql_query and setting.cdc_mode == "off" and setting.is_virtual_optimized is None
    return False


def _read_target(setting: object) -> tuple[str, str | None] | None:
    """What a scan reads, as ``(kind, name)``: a file's path, a cloud resource path, or a catalog table's name."""
    if isinstance(setting, input_schema.NodeRead):
        return "file", os.path.normpath(setting.received_file.abs_file_path or setting.received_file.path)
    if isinstance(setting, input_schema.NodeCloudStorageReader):
        return "cloud", setting.cloud_storage_settings.resource_path.rstrip("/")
    if isinstance(setting, input_schema.NodeCatalogReader):
        name = (setting.catalog_full_table_name or "").rpartition(".")[2] or setting.catalog_table_name
        return "catalog", name.lower() if name else None
    return None


def _write_target(setting: object) -> tuple[str, str | None] | None:
    """What a writer writes, in ``_read_target``'s terms."""
    if isinstance(setting, input_schema.NodeOutput):
        output = setting.output_settings
        return "file", os.path.normpath(output.abs_file_path or os.path.join(output.directory, output.name))
    if isinstance(setting, input_schema.NodeCloudStorageWriter):
        return "cloud", setting.cloud_storage_settings.resource_path.rstrip("/")
    if isinstance(setting, input_schema.NodeCatalogWriter):
        name = setting.catalog_write_settings.table_name
        return "catalog", name.lower() if name else None
    return None


def _writes_what_it_reads(scan: FlowNode, below: Collection[FlowNode]) -> bool:
    """Whether a writer in ``below`` may write what ``scan`` reads, so its deferred plans could read two versions.

    A scan resolves its table's version when each plan runs, so a writer below it that changes the table would make
    the plans after it read other rows than those before. A catalog table is matched by name, so one of the same name
    in another schema counts too, and an unnamed side matches every writer of its kind.
    """
    read = _read_target(scan.setting_input)
    if read is None:
        return False
    for writer in below:
        written = _write_target(writer.setting_input)
        if written is None or written[0] != read[0]:
            continue
        if None in (read[1], written[1]) or written[1] == read[1]:
            return True
    return False


def _runs_its_inputs(node: FlowNode) -> bool:
    """Whether executing ``node`` runs its inputs' plans itself rather than composing its plan on them."""
    return (
        node.node_type in IN_CORE_NODE_TYPES
        or node.node_type in OPERATION_NODE_TYPES
        or isinstance(node.setting_input, input_schema.UserDefinedNode)
    )


def hints_for(
    node: FlowNode,
    context: ExecutionContext,
    performance_mode: bool,
    running: Collection[int | str] | None = None,
) -> SubmitHints:
    """The hints ``node`` submits its plan with, which the backend's materialisation policy reads.

    - ``must_materialise``: a ``cache_results`` node outside ``IN_CORE_NODE_TYPES``, or any node reading an input
      that crossed from another backend (``_boundary_inputs``), so no result refers to the exchange prefix once the
      run removes it.
    - ``wide``: neither ``is_narrow_transform`` nor in ``IN_CORE_NODE_TYPES``.
    - ``fanout``: how many distinct plans this run executes the result in, so the worker stores a wide result only
      when more than one would otherwise compute it again. Counted over the consumers among *running*, the ids of the
      nodes this run executes (every consumer when *running* is ``None``): a consumer that collects counts as one, a
      deferred one passes on its own fan-out, since every plan that executes it inlines this node's plan. A consumer
      collects when it runs its inputs itself (``IN_CORE_NODE_TYPES``, ``OPERATION_NODE_TYPES``, a custom node) or
      its own hints make the worker store it (``worker_stores``). A node no sink, operation or stored result reads
      has fan-out 0, as in a Performance run of a read into group-bys with no writer, which stays deferred. A
      consumer reading the node on two inputs (a self-join) is one plan and counts once. The consumers are walked
      depth first with an explicit stack, so a long chain never reaches the recursion limit. A scan of stored files
      (``is_rescannable_scan``) has fan-out 1 at most, so it is stored for its preview and never for its consumers,
      unless a writer below it writes what it reads (``_writes_what_it_reads``).
    - ``preview_rows``: the context's, else ``DEFAULT_PREVIEW_ROWS``. ``None`` for ``IN_CORE_NODE_TYPES`` and in
      *performance_mode*, except for a ``cache_results`` node.
    """
    known: dict[int | str, SubmitHints] = {}
    below: list[FlowNode] = []
    pending = [node]
    while pending:
        current = pending[-1]
        if current.node_id in known:
            pending.pop()
            continue
        consumers = [
            consumer
            for consumer_id, consumer in {c.node_id: c for c in current.leads_to_nodes}.items()
            if running is None or consumer_id in running
        ]
        unknown = [consumer for consumer in consumers if consumer.node_id not in known]
        if unknown:
            pending.extend(unknown)
            continue
        pending.pop()
        in_core = current.node_type in IN_CORE_NODE_TYPES
        caches = current.node_settings.cache_results
        preview_rows = None
        if not in_core and (caches or not performance_mode):
            preview_rows = context.preview_rows if context.preview_rows is not None else DEFAULT_PREVIEW_ROWS
        fanout = sum(
            1
            if _runs_its_inputs(consumer) or worker_stores(known[consumer.node_id])
            else known[consumer.node_id].fanout
            for consumer in consumers
        )
        known[current.node_id] = SubmitHints(
            must_materialise=(caches and not in_core) or bool(current._boundary_inputs),
            wide=not in_core and not is_narrow_transform(current),
            fanout=fanout,
            preview_rows=preview_rows,
        )
        if current is not node:
            below.append(current)
    hints = known[node.node_id]
    if hints.fanout > 1 and is_rescannable_scan(node) and not _writes_what_it_reads(node, below):
        return replace(hints, fanout=1)
    return hints


class StateProvider(Protocol):
    """
    Protocol for providing/storing node state.

    Implement this to store state externally (Redis, DB, etc.)
    for stateless worker support.
    """

    def get_state(self, node_id: str | int, flow_id: str) -> NodeExecutionState:
        """Retrieve state for a node."""
        ...

    def save_state(self, node_id: str | int, flow_id: str, state: NodeExecutionState) -> None:
        """Persist state for a node."""
        ...


class InMemoryStateProvider:
    """
    Default state provider: state lives in FlowNode._execution_state.

    This maintains current behavior where state is kept in memory
    on the node instance itself.
    """

    def __init__(self, node: FlowNode):
        self._node = node

    def get_state(self, node_id: str | int, flow_id: str) -> NodeExecutionState:
        return self._node._execution_state

    def save_state(self, node_id: str | int, flow_id: str, state: NodeExecutionState) -> None:
        # For in-memory, state is already on the node - nothing to do
        pass


class NodeExecutor:
    """
    Handles node execution logic.

    Separated from FlowNode to allow:
    - Stateless execution (state from external source)
    - Easier testing
    - Clear separation of concerns

    Performance note: This class is designed to be reused via lazy
    instantiation on FlowNode._executor to avoid repeated object creation.
    """

    __slots__ = ("node", "state_provider")

    def __init__(
        self,
        node: FlowNode,
        state_provider: StateProvider | None = None,
    ):
        self.node = node
        self.state_provider = state_provider or InMemoryStateProvider(node)

    def execute(
        self,
        reset_cache: bool = False,
        performance_mode: bool = False,
        retry: bool = True,
        node_logger: NodeLogger = None,
        unreachable: Exception | None = None,
        running: Collection[int | str] | None = None,
        preview: bool | None = None,
        recompute: bool = False,
    ) -> None:
        """
        Main execution entry point.

        Called by FlowNode.execute_node(). ``_decide_execution()`` is the single
        source of truth for whether the node runs. When it runs, the node submits
        its plan with ``hints_for`` to the current context's backend, whose policy
        decides how.

        A ``ComputeError`` while deciding (asking a backend about a cached result)
        fails the node through the normal error path, its previous results cleared.
        The node is not run, on the worker or in core. A failed node keeps its
        exception, and every read of it (``get_resulting_data``) raises it until the
        next run clears it.

        Args:
            reset_cache: Force cache invalidation
            performance_mode: Skip example data generation for speed
            retry: Allow retry on recoverable errors
            node_logger: Logger for this node's execution
            unreachable: The error the handshake of the node's placed backend raised. The node fails with it and
                nothing is decided or sent.
            running: The ids of the nodes this run executes, which ``hints_for`` counts the consumers among;
                ``None`` counts every consumer.
            preview: Fill the 100-row grid even when *performance_mode* sends no ``preview_rows``, by a ``sample``
                taken before the node is reported run, so a failure on the rows fails the node; ``None`` means
                ``not performance_mode``, the grid then sampled on first read. A ``cache_results`` node always fills
                it.

        A ``reset_cache`` that released a stored result the node does not store again (a Performance-mode fetch of
        a node an earlier run stored) drops the results of the nodes below, whose plans scanned its file. With
        ``recompute`` the nodes below keep theirs while every result the node held comes back under its id (a
        submit under its hash); an operation that mints a fresh job id per run (a random split, a read) does not
        bring them back, so the nodes below are dropped then too.
        """
        if node_logger is None:
            raise ValueError("node_logger is required")

        state = self.state_provider.get_state(self.node.node_id, self.node.parent_uuid)

        held_before = _held_ids(self.node) if recompute else set()
        released_stored = reset_cache and self._clear_cache(state, keep_downstream=recompute)
        try:
            self._run(state, reset_cache, performance_mode, retry, node_logger, unreachable, running, preview)
        finally:
            if recompute:
                held = _held_ids(self.node)
                replaced = bool(held) and not held_before <= held
            else:
                replaced = released_stored and not self._holds_stored_result()
            if replaced:
                self.node.drop_downstream_results()

    def _run(
        self,
        state: NodeExecutionState,
        reset_cache: bool,
        performance_mode: bool,
        retry: bool,
        node_logger: NodeLogger,
        unreachable: Exception | None,
        running: Collection[int | str] | None,
        preview: bool | None,
    ) -> None:
        started = perf_counter()
        recomputes = _recompute_counts(self.node)
        if unreachable is not None:
            self._prepare_for_execution(state)
            self._handle_error(state, unreachable, performance_mode, False, node_logger, running, recomputes=recomputes)
            return

        try:
            decision = self._decide_execution(state, performance_mode, reset_cache)
        except ComputeError as e:
            self._prepare_for_execution(state)
            self._handle_error(state, e, performance_mode, retry, node_logger, running, recomputes=recomputes)
            return
        if not decision.should_run:
            node_logger.info("Up to date: its result from an earlier run is used")
            return

        context = current_context()
        hints = hints_for(self.node, context, performance_mode, running)
        reason = f" ({decision.reason.value})" if decision.reason else ""
        node_logger.info(f'Running {self.node.node_type} on backend "{context.backend_id}"{reason}')
        logger.debug(f"Node {self.node.node_id} runs with {hints}")

        # A cache_results node keeps its example data even in Performance mode.
        effective_performance_mode = performance_mode and not self.node.node_settings.cache_results
        grid = (preview if preview is not None else not performance_mode) or not effective_performance_mode

        if decision.reason == InvalidationReason.SOURCE_FILE_CHANGED:
            # A backend keys results by node hash, which a source change does not rotate.
            self._clear_cache(state)

        self._prepare_for_execution(state)
        self.node.reset()
        self._release_deferred_seed()
        self.node._last_exception_class = None  # a previous run's class must never describe this one

        # Snapshot before the scan so files arriving mid-run are not silently marked as seen.
        pending_source_info = self._pending_source_snapshot()

        try:
            self._raise_on_invalid_expression()
            self.node._do_execute(hints, grid, node_logger)
            if preview:
                self.node.read_example_data()
            if self.node.results.resulting_data is not None:
                state.result_schema = self.node.results.resulting_data.schema
            finished = self.node.results.errors is None and not self.node.node_stats.is_canceled
            if finished:
                state.mark_successful()
            elif self.node.results.errors is None:
                node_logger.info("Cancelled")
            if pending_source_info is not None:
                state.source_file_info = pending_source_info
            self._sync_state_to_legacy(state)
            self.state_provider.save_state(self.node.node_id, self.node.parent_uuid, state)
        except Exception as e:
            # The flow's flag too: it is set before the node's own, and the stopped job can raise in between.
            if state.is_canceled or self.node._cancel_requested():
                state.is_canceled = True
                # Cancelled mid-run: record a clean cancellation, not a failure, and skip the retry path.
                node_logger.info("Cancelled")
                state.reset_results_only()
                self._sync_state_to_legacy(state)
                return
            self._handle_error(
                state, e, effective_performance_mode, retry, node_logger, running, preview, recomputes=recomputes
            )
        else:
            if finished:
                self._log_finished(node_logger, perf_counter() - started)

    def _log_finished(self, node_logger: NodeLogger, seconds: float) -> None:
        """Log how long the node took, and its row count when that is known without computing it."""
        result = self.node.results.resulting_data
        rows = None if result is None else result.known_record_count()
        node_logger.info(f"Finished in {format_elapsed(seconds)}" + ("" if rows is None else f", {count(rows, 'row')}"))

    def _raise_on_invalid_expression(self) -> None:
        """Fail a formula/advanced-filter node whose expression cannot run against its input.

        The check is data-free (a zero-row collect). Running it here, before the node builds
        the lazy plan, makes a leaf node's bad expression surface at all and attributes it to this
        node instead of whichever downstream sink would otherwise be the first to collect it.

        A formula node's own ``collect_schema`` step does not type-check the temporal/string
        namespaces, so the chain check is what catches those — it is not redundant with it.
        """
        from flowfile_core.flowfile.settings_validation import node_expression_issue, node_formula_chain_issue

        if self.node.node_type == "formula":
            message = node_formula_chain_issue(self.node, allow_prediction=False)
            if message is not None:
                raise InvalidExpressionError(message)
            return
        issue = node_expression_issue(self.node, allow_prediction=False)
        if issue is not None and issue.kind in ("type", "parse"):
            raise InvalidExpressionError(issue.message)

    def _decide_execution(
        self,
        state: NodeExecutionState,
        performance_mode: bool,
        force_refresh: bool,
    ) -> ExecutionDecision:
        """
        Single source of truth for whether a node runs.

        A ``cache_results`` node skips while the run's backend still ``exists`` the stored
        result the node holds under its current hash (``FlowNode.held_result``). A node
        holding none has no cache. A deferred plan is no cache either, so such a node
        follows the ordinary rules below. A cached node whose last run failed reruns
        anyway: that clears the error, and ``FlowNode._do_execute`` reads the stored
        result back.

        Only a node that has run with its current setup is asked whether its result
        vanished, so a node reset by a move to another backend never asks the one it left.

        Raises:
            ComputeError: Asking the backend whether the stored result exists failed.
                ``execute`` records it as a node failure, never as a missing cache.
        """
        if self.node.node_template.node_group == "output":
            return ExecutionDecision(True, InvalidationReason.OUTPUT_NODE)

        if self.node.node_type == "run_flow":
            # The referenced flow file can change without any settings change, so it always reruns.
            return ExecutionDecision(True, InvalidationReason.OUTPUT_NODE)

        if self.node.node_type == "gate" and self._gate_routes_on_formula():
            # The formula's data can change without any hash changing, so the gate re-decides every run.
            return ExecutionDecision(True, InvalidationReason.OUTPUT_NODE)

        if force_refresh:
            return ExecutionDecision(True, InvalidationReason.FORCED_REFRESH)

        # Changed source data outranks every cache: the node hash does not rotate when a file changes.
        if self._source_file_changed(state):
            return ExecutionDecision(True, InvalidationReason.SOURCE_FILE_CHANGED)

        # A vanished result outranks the "already ran" skip: skipping would hand downstream a dangling plan.
        if state.has_run_with_current_setup and self.node.result_is_missing():
            return ExecutionDecision(True, InvalidationReason.CACHE_MISSING)

        # Before performance_mode, so a cached result is kept even when upstream produces no new data.
        if self.node.node_settings.cache_results:
            backend = current_context().backend
            held = self.node.held_result(backend.id)
            if held is None or held.state == "materialised":
                if state.error is None and held is not None and backend.exists(held):
                    return ExecutionDecision(False, None)
                return ExecutionDecision(True, InvalidationReason.CACHE_MISSING)

        if performance_mode:
            return ExecutionDecision(True, InvalidationReason.PERFORMANCE_MODE)

        if not state.has_run_with_current_setup:
            return ExecutionDecision(True, InvalidationReason.NEVER_RAN)

        return ExecutionDecision(False, None)

    def _gate_routes_on_formula(self) -> bool:
        gate_input = getattr(self.node.setting_input, "gate_input", None)
        return gate_input is not None and getattr(gate_input, "condition_source", "parameter") == "formula"

    def _source_file_changed(self, state: NodeExecutionState) -> bool:
        """
        Check if source file has changed since last successful run.

        Only applicable to read nodes. Returns False for other node types.
        """
        if self.node.node_type != "read":
            return False

        path = self._get_source_path()
        if not path:
            return False

        # First time - no previous info to compare
        if state.source_file_info is None:
            return False

        return state.source_file_info.has_changed()

    def _get_source_path(self) -> str | None:
        """Get the source file path for read nodes."""
        setting_input = self.node.setting_input
        if not hasattr(setting_input, "received_file") or not setting_input.received_file:
            return None

        rf = setting_input.received_file
        if hasattr(rf, "abs_file_path") and rf.abs_file_path:
            return rf.abs_file_path
        return rf.path if hasattr(rf, "path") else None

    def _pending_source_snapshot(self) -> SourceFileInfo | None:
        """Snapshot the source *before* the scan, to be committed only if the run succeeds.

        Taken up front so a file written while the node is reading counts as a later change
        instead of being folded into this run's fingerprint. Returns None for non-read nodes
        and for sources that cannot be stat'ed, in which case any existing snapshot is kept.
        """
        if self.node.node_type != "read":
            return None

        received_file = getattr(self.node.setting_input, "received_file", None)
        if received_file is not None and not is_url(getattr(received_file, "path", None)):
            # Idempotent: recomputes the pattern from the ${param}-substituted path.
            received_file.set_absolute_filepath()

        path = self._get_source_path()
        if path and not is_url(path):
            try:
                workspace.require_data_paths(
                    workspace.running_person(getattr(self.node.setting_input, "user_id", None)), path, expand_glob=True
                )
            except PermissionError:
                return None
        return self._snapshot_source(path)

    def _snapshot_source(self, path: str | None) -> SourceFileInfo | None:
        """Fingerprint *path* for change detection: an aggregate in directory mode, a single stat otherwise."""
        if self.node.node_type != "read" or not path:
            return None

        received_file = getattr(self.node.setting_input, "received_file", None)
        if received_file is not None and getattr(received_file, "scan_mode", "single_file") == "directory":
            return SourceFileInfo.from_pattern(path)
        return SourceFileInfo.from_path(path)

    def _prepare_for_execution(self, state: NodeExecutionState) -> None:
        """Prepare node state before execution."""
        self.node.clear_table_example()
        state.reset_results_only()
        state.is_canceled = False  # clear any stale cancel flag from a prior run
        self.node.node_stats.is_canceled = False
        self.node.results.errors = None
        self.node._last_run_error = None
        self.node.results.resulting_data = None
        self.node.results.example_data = None

    def _release_deferred_seed(self) -> None:
        """Let this run execute a seeded node; called after ``reset()``, which re-arms a node placed deferred."""
        if self.node.deferred_until_run:
            self.node.deferred_until_run = False
            # the seed's per-handle schemas would outlive the run: multi-output refills skip them
            self.node._named_schemas = {}

    def _clear_cache(self, state: NodeExecutionState, keep_downstream: bool = False) -> bool:
        """Clear cached results; when that released operation outputs, the nodes downstream drop theirs too, unless
        ``keep_downstream`` (a recompute, whose caller drops them once the ids are known to have changed).

        Answers whether a stored result was released: its file is gone until the node stores again under its hash.
        """
        minted_outputs = bool(self.node._operation_refs)
        released_stored = self._holds_stored_result()
        self.node.remove_cache()
        if minted_outputs and not keep_downstream:
            self.node.drop_downstream_results()
        state.has_run_with_current_setup = False
        state.has_completed_last_run = False
        return released_stored

    def _holds_stored_result(self) -> bool:
        ref = self.node.results.result_ref
        return ref is not None and ref.state == "materialised"

    def _sync_state_to_legacy(self, state: NodeExecutionState) -> None:
        """Sync _execution_state to legacy node_stats for backwards compatibility."""
        self.node.node_stats._has_run_with_current_setup = state.has_run_with_current_setup
        self.node.node_stats.has_completed_last_run = state.has_completed_last_run
        self.node.node_stats.is_canceled = state.is_canceled
        self.node.node_stats.error = state.error

    def _handle_error(
        self,
        state: NodeExecutionState,
        error: Exception,
        performance_mode: bool,
        retry: bool,
        node_logger: NodeLogger,
        running: Collection[int | str] | None = None,
        preview: bool | None = None,
        *,
        recomputes: dict[int | str, int],
    ) -> None:
        """Handle execution errors with retry logic.

        With ``retry`` set, inputs are rerun, then the node once. With ``settings.FLOWFILE_COMPUTE_PROTOCOL`` off a
        Polars missing-file error reruns every input; with it on, that error or a ``ResultMissing`` reruns only the
        inputs whose result is gone (``_recompute_missing_inputs``). ``recomputes`` is the inputs' recompute counts
        taken before this attempt (``_recompute_counts``).
        """
        error_str = str(error)
        state.mark_failed(error_str)
        self._sync_state_to_legacy(state)
        self.node.results.errors = error_str
        # Class name only, never the message; a worker wrapper carries the original class.
        self.node._last_exception_class = getattr(error, "original_class", None) or type(error).__name__
        self.node._last_run_error = error

        missing_file = "(os error 2)" in error_str
        if retry and settings.FLOWFILE_COMPUTE_PROTOCOL:
            retries = (missing_file or isinstance(error, ResultMissing)) and self._recompute_missing_inputs(
                performance_mode, node_logger, running, recomputes
            )
        elif retry and missing_file:
            node_logger.warning("An input's stored result is missing: running the nodes before it again")
            for node_input in self.node.node_inputs.get_all_inputs():
                self._rerun_input(node_input, performance_mode, node_logger, running)
            retries = True
        else:
            retries = False
        if retries:
            self.execute(
                performance_mode=performance_mode,
                retry=False,
                node_logger=node_logger,
                running=running,
                preview=preview,
            )
            return

        node_logger.error(f"Failed: {error}")

    def _recompute_missing_inputs(
        self,
        performance_mode: bool,
        node_logger: NodeLogger,
        running: Collection[int | str] | None,
        recomputes: dict[int | str, int],
    ) -> bool:
        """Rerun each input any of whose results is gone, one thread per input; whether the node should retry.

        An input another thread recomputed since this node's attempt began (*recomputes*) is not rerun but counts.
        """
        recovered = False
        for node_input in self.node.node_inputs.get_all_inputs():
            with node_input._recompute_lock:
                if node_input.result_is_missing():
                    node_logger.warning(f"The result of node {node_input.node_id} is gone: running that node again")
                    try:
                        self._rerun_input(node_input, performance_mode, node_logger, running)
                    finally:
                        node_input._recompute_count += 1
                    recovered = True
                elif node_input._recompute_count != recomputes[node_input.node_id]:
                    recovered = True
        return recovered

    def _rerun_input(
        self,
        node_input: FlowNode,
        performance_mode: bool,
        node_logger: NodeLogger,
        running: Collection[int | str] | None,
    ) -> None:
        """Run ``node_input`` again with its cache reset, on the backend that holds its result.

        A failure to run it is logged, never raised: the node then retries and fails on its input's error.
        """
        context = current_context()
        ref = node_input.results.result_ref
        held = node_input.held_result(ref.backend_id) if ref is not None else None
        if settings.FLOWFILE_COMPUTE_PROTOCOL and held is not None and held.backend_id != context.backend_id:
            context = replace(context, backend_id=held.backend_id)
        # A virtual table's producer logs on its reader's node, in another flow.
        own = getattr(node_input.setting_input, "flow_id", None) == node_logger.flow_id
        # The run loop substitutes only into the node it is about to run.
        try:
            with use_context(context), node_parameters_resolved(node_input):
                node_input.execute_node(
                    performance_mode=performance_mode,
                    retry=True,
                    reset_cache=True,
                    recompute=True,
                    node_logger=node_logger.for_node(node_input.node_id) if own else node_logger,
                    running=running,
                )
        except (ValueError, ComputeError) as e:
            node_logger.error(f"Could not run node {node_input.node_id} again: {e}")


def _recompute_counts(node: FlowNode) -> dict[int | str, int]:
    """Each input of ``node`` by id with its ``_recompute_count``, taken before ``node`` submits."""
    return {node_input.node_id: node_input._recompute_count for node_input in node.node_inputs.get_all_inputs()}


def _held_ids(node: FlowNode) -> set[tuple[str, str]]:
    """The backend and result id of every result ``node`` holds (``FlowNode.held_refs``)."""
    return {(ref.backend_id, ref.result_id) for ref in node.held_refs()}
