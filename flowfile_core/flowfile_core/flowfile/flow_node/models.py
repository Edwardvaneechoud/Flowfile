import os
from collections.abc import Callable
from dataclasses import dataclass
from enum import Enum, auto
from typing import Literal

import pyarrow as pa


class InvalidationReason(Enum):
    """
    Why does this node need to run?

    Used for logging and debugging execution decisions.
    """

    NEVER_RAN = auto()  # First execution
    SETTINGS_CHANGED = auto()  # Node configuration changed
    SOURCE_FILE_CHANGED = auto()  # Input file modified (read nodes)
    CACHE_MISSING = auto()  # Cache enabled but no cached result
    FORCED_REFRESH = auto()  # User requested reset_cache=True
    OUTPUT_NODE = auto()  # Output nodes always execute
    PERFORMANCE_MODE = auto()  # Running in performance mode (no caching)

    @property
    def explanation(self) -> str:
        """The reason in words, for the flow's log."""
        return _EXPLANATIONS[self]


_EXPLANATIONS = {
    InvalidationReason.NEVER_RAN: "it has no finished result with these settings and inputs",
    InvalidationReason.SETTINGS_CHANGED: "its settings changed",
    InvalidationReason.SOURCE_FILE_CHANGED: "its source file changed",
    InvalidationReason.CACHE_MISSING: "no stored result to use",
    InvalidationReason.FORCED_REFRESH: "a fresh result was asked for",
    InvalidationReason.OUTPUT_NODE: "it runs every time",
    InvalidationReason.PERFORMANCE_MODE: "Performance mode runs every node",
}


_OPAQUE_ERROR_CLASSES = frozenset({"Exception", "BaseException", "RemoteExecutionError"})


class RemoteExecutionError(Exception):
    """A worker-offloaded node failed.

    The worker ships a message, not an exception type, so wrapping its failure in a
    bare ``Exception`` used to erase the only class signal core had. This keeps
    whatever class could be recovered on ``original_class`` (None when none could)
    while leaving the user-facing message exactly as it was. ``error_kind`` is the
    worker's failure kind, None when it sent none.
    """

    def __init__(self, message: str, original_class: str | None = None, *, error_kind: str | None = None) -> None:
        super().__init__(message)
        self.original_class = original_class
        self.error_kind = error_kind


class InvalidExpressionError(Exception):
    """A formula/advanced-filter node's expression cannot run against its input schema.

    Raised by the execution gate from a data-free check, so the offending node fails with
    a readable message before anything downstream collects its lazy plan and steals the blame.
    """


def recover_error_class(cause: BaseException | None = None, description: str | None = None) -> str | None:
    """Best available original exception class name for a worker-side failure.

    Walks the explicit ``__cause__`` chain first (implicit ``__context__`` is
    deliberately ignored — it can name an unrelated exception), then falls back to a
    ``ClassName: message`` prefix on the worker's error description. Returns None
    when neither is conclusive; callers still map the result through their own
    allowlist, so an unexpected token can never travel.
    """
    while cause is not None:
        name = type(cause).__name__
        if name not in _OPAQUE_ERROR_CLASSES:
            return name
        cause = cause.__cause__
    head, separator, _ = (description or "").partition(":")
    return head if separator and head.isidentifier() else None


@dataclass
class ExecutionDecision:
    """Whether a node runs, and why.

    How it runs is the backend's choice, from the hints the node submits its plan with.
    """

    should_run: bool
    reason: InvalidationReason | None = None


# Forward declaration for type hints to avoid circular imports
if False:
    from flowfile_core.flowfile.flow_node.flow_node import FlowNode

from flowfile_core.configs import settings  # noqa: E402
from flowfile_core.flowfile.execution import registry  # noqa: E402
from flowfile_core.flowfile.execution.protocol import JobHandle, ResultRef  # noqa: E402
from flowfile_core.flowfile.flow_data_engine.flow_data_engine import FlowDataEngine  # noqa: E402
from flowfile_core.flowfile.flow_data_engine.flow_file_column.main import FlowfileColumn  # noqa: E402


@dataclass
class NodeStepPromise:
    """
    A lightweight, temporary representation of a node during the initial
    graph construction phase, before full `FlowNode` objects are created.

    Attributes:
        node_id: The unique identifier for the node.
        name: The display name of the node.
        is_start: A boolean indicating if this is a starting node with no inputs.
        leads_to_id: A list of node IDs that this node connects to.
        left_input: The ID of the node connected to the left input port.
        right_input: The ID of the node connected to the right input port.
        depends_on: A list of node IDs that this node depends on for main inputs.
    """

    node_id: str | int
    name: str
    is_start: bool
    leads_to_id: list[str | int] | None = None
    left_input: str | int | None = None
    right_input: str | int | None = None
    depends_on: list[str | int] | None = None


class NodeStepStats:
    """
    Tracks the execution status and statistics of a `FlowNode`.
    """

    error: str = None
    _has_run_with_current_setup: bool = False
    has_completed_last_run: bool = False
    active: bool = True
    is_canceled: bool = False

    def __init__(
        self,
        error: str = None,
        has_run_with_current_setup: bool = False,
        has_completed_last_run: bool = False,
        active: bool = True,
        is_canceled: bool = False,
    ):
        """
        Initializes the node's statistics.

        :param error: Any error message from the last run.
        :param has_run_with_current_setup: Flag indicating if the node has run successfully with its current
            configuration.
        :param has_completed_last_run: Flag indicating if the last triggered run finished (successfully or not).
        :param active: Flag indicating if the node is active in the flow.
        :param is_canceled: Flag indicating if the last run was canceled.
        """
        self.error = error
        self._has_run_with_current_setup = has_run_with_current_setup
        self.has_completed_last_run = has_completed_last_run
        self.active = active
        self.is_canceled = is_canceled

    def __repr__(self) -> str:
        """
        Provides a string representation of the node's stats.
        :return: A string detailing the current stats.
        """
        return (
            f"NodeStepStats(error={self.error}, has_run_with_current_setup={self.has_run_with_current_setup}, "
            f"has_completed_last_run={self.has_completed_last_run}, "
            f"active={self.active}, is_canceled={self.is_canceled})"
        )

    @property
    def has_run_with_current_setup(self) -> bool:
        """
        Checks if the node has run successfully with its current settings and inputs.
        This is the primary flag for caching.
        :return: True if the node is considered up-to-date, False otherwise.
        """
        return self._has_run_with_current_setup

    @has_run_with_current_setup.setter
    def has_run_with_current_setup(self, value: bool):
        """
        Sets the run status of the node.
        If set to True, it implies the last run was completed successfully.
        :param value: The new boolean status.
        """
        if value:
            self._has_run_with_current_setup = True
            self.has_completed_last_run = True
        else:
            self._has_run_with_current_setup = False


class NodeStepSettings:
    """
    Holds the configuration settings that control a node's execution behavior.

    Attributes:
        cache_results: If True, the node will cache its results to avoid re-computation.
        renew_schema: If True, the schema will be re-evaluated on changes.
        setup_errors: If True, indicates a non-blocking error occurred during setup.
        breaking_setup_errors: If True, indicates an error occurred that prevents execution.
    """

    cache_results: bool = False
    renew_schema: bool = True
    setup_errors: bool = False
    breaking_setup_errors: bool = False


class NodeStepInputs:
    """
    Manages the input connections for a `FlowNode`.

    Attributes:
        left_input: The `FlowNode` connected to the left input port.
        right_input: The `FlowNode` connected to the right input port.
        main_inputs: A list of `FlowNode` objects connected to the main input port(s).
        keyed_inputs: For dynamic-input nodes only — target handle -> source node.
        keyed_source_handles: target handle -> source output handle.

    For dynamic-input nodes ``main_inputs`` is always the slot-ordered projection
    of ``keyed_inputs`` (rebuilt after every keyed mutation), so every consumer
    of ``get_all_inputs``/``input_ids`` keeps working unchanged.
    """

    left_input: "FlowNode" = None
    right_input: "FlowNode" = None
    main_inputs: list["FlowNode"] = None
    keyed_inputs: dict[str, "FlowNode"] | None = None
    keyed_source_handles: dict[str, str] | None = None

    def keyed_connection_exists(self, handle: str, from_node_id: int) -> bool:
        """True when *handle* is connected and fed by node *from_node_id*."""
        if not self.keyed_inputs:
            return False
        node = self.keyed_inputs.get(handle)
        return node is not None and node.node_id == from_node_id

    def slot_items(self) -> list[tuple[str, "FlowNode"]]:
        """Keyed connections as (handle, source node), ordered by handle index."""
        from flowfile_core.flowfile.flow_node.input_handles import input_handle_index

        if not self.keyed_inputs:
            return []
        return sorted(self.keyed_inputs.items(), key=lambda kv: input_handle_index(kv[0]))

    def rebuild_keyed_projection(self) -> None:
        """Recompute ``main_inputs`` as the slot-ordered projection of the keyed map."""
        self.main_inputs = [node for _, node in self.slot_items()]

    @property
    def input_ids(self) -> list[int]:
        """
        Gets the IDs of all connected input nodes.
        :return: A list of integer node IDs.
        """
        if self.main_inputs is not None:
            return [node_input.node_information.id for node_input in self.get_all_inputs()]
        return []

    def get_all_inputs(self) -> list["FlowNode"]:
        """
        Retrieves a single list containing all input nodes (main, left, and right).
        :return: A list of all connected `FlowNode` objects.
        """
        main_inputs = self.main_inputs or []
        return [v for v in main_inputs + [self.left_input, self.right_input] if v is not None]

    def __repr__(self) -> str:
        """
        Provides a string representation of the node's inputs.
        :return: A string detailing the connected inputs.
        """
        left_repr = f"Left Input: {self.left_input}" if self.left_input else "Left Input: None"
        right_repr = f"Right Input: {self.right_input}" if self.right_input else "Right Input: None"
        main_inputs_repr = f"Main Inputs: {self.main_inputs}" if self.main_inputs else "Main Inputs: None"
        return f"{self.__class__.__name__}({left_repr}, {right_repr}, {main_inputs_repr})"

    def validate_if_input_connection_exists(
        self, node_input_id: int, connection_name: Literal["main", "left", "right"]
    ) -> bool:
        """
        Checks if a connection from a specific node ID exists on a given port.

        :param node_input_id: The ID of the source node to check for.
        :param connection_name: The name of the input port ('main', 'left', 'right').
        :return: True if the connection exists, False otherwise.
        """
        if connection_name == "main" and self.main_inputs:
            return any(node_input.node_information.id == node_input_id for node_input in self.main_inputs)
        if connection_name == "left" and self.left_input:
            return self.left_input.node_information.id == node_input_id
        if connection_name == "right" and self.right_input:
            return self.right_input.node_information.id == node_input_id
        return False


class NodeSchemaInformation:
    """
    Stores all schema-related information for a `FlowNode`.

    Attributes:
        result_schema: The actual output schema after a successful execution.
        predicted_schema: The predicted output schema, calculated without full execution.
        input_columns: A list of column names the node requires from its inputs.
        drop_columns: A list of column names that will be dropped by the node.
        output_columns: A list of `FlowfileColumn` objects that will be added by the node.
    """

    result_schema: list[FlowfileColumn] | None = None
    predicted_schema: list[FlowfileColumn] | None = None
    input_columns: list[str] = []
    drop_columns: list[str] = []
    output_columns: list[FlowfileColumn] = []


class NodeResults:
    """
    Stores the outputs of a `FlowNode`'s execution, including data, errors, and metadata.

    ``model_ref`` is a Train Model node's fitted model, a blob held on the backend that fit it, which Apply Model
    scores with. ``reset`` leaves it, as it leaves ``result_ref``.
    """

    _resulting_data: FlowDataEngine | None = None
    example_data: FlowDataEngine | None = None
    example_data_path: str | None = None
    example_data_generator: Callable[[], pa.Table] | None = None
    result_ref: ResultRef | None = None
    model_ref: ResultRef | None = None
    job_handle: JobHandle | None = None
    run_time_ms: int = -1
    errors: str | None = None
    warnings: str | None = None

    def __init__(self):
        self._resulting_data = None
        self.example_data = None
        self.run_time_ms = -1
        self.errors = None
        self.warnings = None
        self.example_data_generator = None
        self.example_data_path = None
        self.result_ref = None
        self.model_ref = None
        self.job_handle = None

    def get_example_data(self) -> pa.Table | None:
        """
        Executes the generator to fetch a sample of the resulting data.
        :return: A PyArrow Table containing a sample of the data, or None.
        """
        if self.example_data_generator:
            return self.example_data_generator()

    def artifact_is_missing(self) -> bool:
        """True when the result this node holds is gone from where it was kept.

        ``example_data_path``, when set, is checked on the shared disk. It is the file a task-route run left (the
        stored result ``resulting_data`` scans, or a deferred result's sample) and is cleared before every run, so
        a missing path means a dangling scan. Otherwise, with ``FLOWFILE_COMPUTE_PROTOCOL`` on, the minting
        backend is asked (``exists``). With the flag off, or no result held, nothing is missing.

        Raises:
            ComputeError: The minting backend could not answer. The executor records it as a node failure, never
                as a missing result.
        """
        if self.example_data_path is not None:
            return not os.path.exists(self.example_data_path)
        if not settings.FLOWFILE_COMPUTE_PROTOCOL or self.result_ref is None:
            return False
        return not registry.backend(self.result_ref.backend_id).exists(self.result_ref)

    @property
    def resulting_data(self) -> FlowDataEngine | None:
        """
        Gets the full resulting data from the node's execution.
        :return: A `FlowDataEngine` instance containing the result, or None.
        """
        return self._resulting_data

    @resulting_data.setter
    def resulting_data(self, d: FlowDataEngine | None):
        """
        Sets the resulting data.
        :param d: The `FlowDataEngine` instance to store.
        """
        self._resulting_data = d

    def reset(self):
        """Resets all result attributes to their default, empty state."""
        self._resulting_data = None
        self.example_data_path = None
        self.run_time_ms = -1
