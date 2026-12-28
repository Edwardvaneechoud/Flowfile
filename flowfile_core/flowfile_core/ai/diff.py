"""``GraphDiff`` staging via ``HistoryManager``.

Composes the per-op ``staged_node_payload`` shapes that the executor
emits under ``mode="stage"`` into a single :class:`GraphDiff`
artefact, and applies / rejects them atomically.

Atomicity rests on one seam: :func:`apply_diff` runs every op inside a
single ``flow.transaction(...)``. The transaction records the whole batch
as one undo point (nested ``add_<node_type>`` calls record nothing of
their own) and, if any op raises mid-batch, restores the pre-batch graph
without touching the undo/redo stacks; the diff is left in the store for
the user to fix-and-retry or explicitly reject. Drift detection runs
*before* the transaction so a drift'd diff never touches the graph.

The store is repository-backed (in-memory in tests, disk-backed under
``{user_dir}/ai_sessions/{flow_id}/`` in production) without changing
the ``register_diff`` / ``get_diff`` / ``pop_diff`` surface this
module exposes.
"""

from __future__ import annotations

import logging
import re
import threading
import uuid
from datetime import UTC, datetime
from typing import Any

from pydantic import BaseModel, Field

from flowfile_core.ai import node_policy
from flowfile_core.ai.diff_store import (
    DiffRepository,
    DiskDiffRepository,
    InMemoryDiffRepository,
)
from flowfile_core.ai.tools.executor import (
    InsertionContext,
    _apply_add_node,
    _apply_update_node_settings,
)
from flowfile_core.ai.tools.executor.handlers.update import _new_primary_input, put_back_marks
from flowfile_core.schemas import input_schema
from flowfile_core.schemas.history_schema import HistoryActionType
from flowfile_core.schemas.schemas import get_settings_class_for_node_type
from shared.storage_config import storage

logger = logging.getLogger(__name__)


# Per-op staged payload shapes


class StagedInsertionContext(BaseModel):
    """Where a staged addition attaches to the upstream graph.

    Mirrors :class:`flowfile_core.ai.tools.executor.InsertionContext`
    field-for-field so :func:`apply_diff` can reconstitute the executor's
    type via ``InsertionContext(**staged.model_dump())`` without an import
    cycle (the executor would otherwise need to import ``diff`` for typing).
    """

    upstream_node_ids: list[int] = Field(default_factory=list)
    right_input_node_id: int | None = None
    pos_x: float = 0.0
    pos_y: float = 0.0


class StagedSchemaColumn(BaseModel):
    """One predicted output column for a staged addition."""

    name: str
    data_type: str | None = None
    nullable: bool | None = None


class StagedAddition(BaseModel):
    """A ``flowfile.graph.add_<node_type>`` op pending in a :class:`GraphDiff`."""

    node_type: str
    settings: dict[str, Any]
    insertion_context: StagedInsertionContext
    predicted_output_schema: list[StagedSchemaColumn] | None = None
    audit_id: int | None = None


class StagedConnection(BaseModel):
    """A ``flowfile.graph.connect`` or ``delete_connection`` op pending in a :class:`GraphDiff`."""

    connection: dict[str, Any]
    audit_id: int | None = None


class StagedDeletion(BaseModel):
    """A ``flowfile.graph.delete_node`` op pending in a :class:`GraphDiff`.

    ``settings_digest`` is the node's :meth:`FlowNode.settings_digest` when it was staged; accept refuses the
    deletion once the node has changed since, or, without a digest, once any node holds the id.
    """

    delete_node_id: int
    audit_id: int | None = None
    settings_digest: str | None = None


class StagedSettingsUpdate(BaseModel):
    """A ``flowfile.graph.update_node_settings`` op pending in a :class:`GraphDiff`.

    Modifications target an *existing* node — distinct from
    :class:`StagedAddition` (which creates a new one) and :class:`StagedDeletion`
    (which removes one). Old settings are captured at stage time so the
    diff-preview UI can render a reliable old-vs-new view, and so a mid-batch
    rollback in :func:`apply_diff` can restore the prior value without
    re-deriving from disk (the BATCH-snapshot rollback covers the live
    graph; this field exists for the *diff-preview* truth).
    """

    node_id: int
    node_type: str
    old_settings: dict[str, Any] = Field(default_factory=dict)
    new_settings: dict[str, Any] = Field(default_factory=dict)
    predicted_output_schema: list[StagedSchemaColumn] | None = None
    audit_id: int | None = None
    settings_digest: str | None = None


# GraphDiff bundle


class DiffWarning(BaseModel):
    """One thing the person should know before accepting: ``message`` in the app's words, about ``node_id`` when one
    step is meant. ``kind`` is ``will_fail``, ``missing_file``, ``join_repeats`` or ``note``."""

    kind: str
    message: str
    node_id: int | None = None


class GraphDiff(BaseModel):
    """A bundle of staged graph mutations awaiting user accept / reject.

    Op order is preserved within and across buckets. :func:`apply_diff`
    walks ``additions`` → ``modifications`` → ``connections_added`` →
    ``deletions`` → ``connections_removed`` so:

    * connections to a freshly-added node land after the node itself,
    * settings updates for a freshly-added node land after the addition
      and before any wiring referencing the modified node,
    * deletions land after any new wiring that referenced the
      about-to-be-removed node.

    Modifications target an *existing* node id (or an in-batch
    addition); they do not create new node ids. Drift detection is NOT
    influenced by modifications — the planner does NOT append to
    ``staged_node_ids`` when a modification is staged.

    ``user_id`` is the person the diff was built for; only they accept or reject it, and a diff without one
    (stored before diffs had owners) is accepted by nobody. ``surface`` names the door that built it; nothing reads
    it yet.

    ``rationale`` is what is said of the change as one text, for the history label and for a client that reads no other
    field. On an agent's change its parts are fields too (:func:`flowfile_core.ai.diff_checks.finish`): ``summary``,
    the app's sentence on what the steps do; ``stopped_early``, why the run ended before its work was done;
    ``app_note``, what the app did with the model's reply beside the steps; ``model_note``, the model's own words,
    without the mark the rationale puts before them. They are all ``None`` on a change built another way.
    """

    diff_id: str = Field(default_factory=lambda: uuid.uuid4().hex)
    session_id: str
    flow_id: int
    user_id: int | None = None
    surface: str | None = None
    additions: list[StagedAddition] = Field(default_factory=list)
    modifications: list[StagedSettingsUpdate] = Field(default_factory=list)
    connections_added: list[StagedConnection] = Field(default_factory=list)
    deletions: list[StagedDeletion] = Field(default_factory=list)
    connections_removed: list[StagedConnection] = Field(default_factory=list)
    rationale: str | None = None
    summary: str | None = None
    stopped_early: str | None = None
    app_note: str | None = None
    model_note: str | None = None
    warnings: list[DiffWarning] = Field(default_factory=list)
    # Added steps the run changed after staging them; left out of what is stored and sent.
    restaged_node_ids: list[int] = Field(default_factory=list, exclude=True)
    created_at: datetime = Field(default_factory=lambda: datetime.now(UTC))

    @property
    def op_count(self) -> int:
        """Every operation of the diff, across all five buckets."""
        return (
            len(self.additions)
            + len(self.modifications)
            + len(self.connections_added)
            + len(self.deletions)
            + len(self.connections_removed)
        )


class ApplyResult(BaseModel):
    """Outcome of a successful :func:`apply_diff`."""

    diff_id: str
    applied_node_ids: list[int]
    modified_node_ids: list[int] = Field(default_factory=list)
    applied_connection_count: int
    removed_node_ids: list[int]
    removed_connection_count: int
    history_action: str = "batch"
    audit_ids: list[int] = Field(default_factory=list)


# Errors


class DiffDriftError(Exception):
    """Raised when a staged diff references nodes that no longer exist.

    Snapshot+warn-and-pause shape: the user mutated the canvas
    between staging and accept; the diff cannot apply cleanly. The
    route layer maps this to ``409 Conflict`` and leaves the diff in
    the store so the user can fix the underlying graph and retry.
    """

    def __init__(self, missing_node_ids: list[int]) -> None:
        self.missing_node_ids: list[int] = list(missing_node_ids)
        super().__init__(f"diff references missing node ids: {self.missing_node_ids}")


class DiffInconsistentError(Exception):
    """Raised when a staged diff is internally inconsistent.

    Distinct from :class:`DiffDriftError` — drift is the canvas
    mutating during the agent's work; inconsistency is the agent's
    *own* diff being broken (e.g. a staged ``connect`` whose
    ``to_node_id`` isn't in the live graph nor in this diff's
    additions). The route layer maps this to
    ``422 Unprocessable Entity`` and leaves the diff in the store so
    the user can Reject and ask the agent to retry.

    ``missing_endpoints`` carries ``(node_id, role)`` tuples where role
    is ``"from"`` (output side) or ``"to"`` (input side) — the offending
    end of the staged connection.
    """

    def __init__(self, missing_endpoints: list[tuple[int, str]]) -> None:
        self.missing_endpoints: list[tuple[int, str]] = list(missing_endpoints)
        super().__init__(f"diff has inconsistent connection endpoints: {self.missing_endpoints}")


class DiffNodeChangedError(Exception):
    """Raised when a node the diff modifies or deletes was edited after the diff was staged.

    Its :meth:`FlowNode.settings_digest` no longer matches the one stored at staging. The route maps this to
    ``409``; nothing is applied and the diff stays in the store.
    """

    def __init__(self, node_ids: list[int]) -> None:
        self.node_ids: list[int] = list(node_ids)
        super().__init__(f"nodes edited since this change was staged: {self.node_ids}")


class DiffRefusedError(Exception):
    """Raised when the node policy refuses an operation of the diff at accept. The route maps this to ``422``."""

    def __init__(self, refused: list[tuple[int, str, str]]) -> None:
        self.refused: list[tuple[int, str, str]] = list(refused)
        super().__init__(f"the node policy refuses: {self.refused}")


# DiffStore — repository-backed. Public surface stable across backends


def _build_default_repo() -> DiffRepository:
    """Default to the on-disk sidecar repo, colocated with sessions.

    See ``shared.storage_config.FlowfileStorage.ai_sessions_directory``
    for the path resolution. Tests swap to in-memory via
    :func:`clear_for_tests`.
    """
    return DiskDiffRepository(root=storage.ai_sessions_directory)


_REPO: DiffRepository = _build_default_repo()
_REPO_LOCK = threading.Lock()


def set_diff_repo(repo: DiffRepository) -> DiffRepository:
    """Swap the active diff repository; return the previous one. Tests-only."""
    global _REPO
    with _REPO_LOCK:
        prev = _REPO
        _REPO = repo
    return prev


def get_diff_repo() -> DiffRepository:
    """Read the active diff repository."""
    with _REPO_LOCK:
        return _REPO


def register_diff(diff: GraphDiff) -> str:
    """Store ``diff`` under its ``diff_id``; return the id.

    Idempotent on the same ``diff_id`` — re-registering overwrites. Callers
    that need atomic-upsert semantics can use ``get_diff`` first.
    """
    get_diff_repo().put(diff)
    return diff.diff_id


def get_diff(diff_id: str) -> GraphDiff | None:
    """Look up a previously-registered diff. ``None`` if absent."""
    return get_diff_repo().get(diff_id)


def pop_diff(diff_id: str) -> GraphDiff | None:
    """Remove and return a diff. Idempotent — ``None`` if already popped."""
    return get_diff_repo().pop(diff_id)


def clear_for_tests() -> None:
    """Swap the active repo for a fresh :class:`InMemoryDiffRepository`.

    Same posture as :func:`flowfile_core.ai.sessions.clear_for_tests` — never
    touch the production disk sidecar from tests.
    """
    set_diff_repo(InMemoryDiffRepository())


# Audit-id walker


_GRAPH_PREFIX = "flowfile.graph."
_ADD_PREFIX = "flowfile.graph.add_"
_CONNECT_NAME = "flowfile.graph.connect"
_DELETE_NODE_NAME = "flowfile.graph.delete_node"
_DELETE_CONNECTION_NAME = "flowfile.graph.delete_connection"
_UPDATE_SETTINGS_NAME = "flowfile.graph.update_node_settings"


class StagedToolEntry(BaseModel):
    """One staged tool call from a prior ``execute_tool_call(mode="stage")``.

    The shape :func:`bundle_staged_results` accepts. Mirrors the subset
    of :class:`flowfile_core.ai.tools.executor.ToolExecutionResult` the
    diff bundler needs: tool name (for dispatch), audit id (for
    accept/reject flip), and the per-op ``staged_node_payload`` shape
    the executor emits. Lives in :mod:`diff` rather than
    :mod:`diff_routes` so the planner can build a ``GraphDiff``
    directly without crossing the HTTP boundary.
    """

    tool_name: str = Field(min_length=1)
    audit_id: int | None = None
    staged_node_payload: dict[str, Any] = Field(default_factory=dict)


class AppliedNodeRecord(BaseModel):
    """One node applied LIVE during an ``agent_live`` session. Unlike
    :class:`StagedToolEntry` these describe nodes that are already in
    ``flow.nodes`` — applied via ``execute_tool_call(mode="apply")``
    rather than staged. The record is kept on
    ``AgentSession.applied_results`` purely for chat-trail rendering,
    audit, and the auto-undo path (``node_id`` is the value passed to
    ``flow.delete_node`` on runtime failure).
    """

    tool_name: str = Field(min_length=1)
    audit_id: int | None = None
    node_id: int
    node_type: str = Field(min_length=1)
    rationale: str = ""
    output_schema: list[dict[str, Any]] = Field(default_factory=list)


def bundle_staged_results(staged: list[StagedToolEntry]) -> GraphDiff:
    """Sort staged results into the four :class:`GraphDiff` buckets.

    Tool-name prefix is the discriminator. Anything outside the
    ``flowfile.graph.*`` namespace (or unsupported within it) raises
    ``ValueError`` — the route layer maps that to 422; the planner
    surfaces it as a planner-loop error.

    A staged modification keeps the data rule's marks the model wrote; each is filled here from the payload's
    ``old_settings``, the live settings at staging, so the change a person reviews and applies holds real values.

    The returned :class:`GraphDiff` has ``session_id=""`` and ``flow_id=0``;
    callers fill those in alongside ``rationale`` before calling
    :func:`register_diff`. This split keeps the binner pure (no caller
    metadata leaking through the dispatch).
    """
    additions: list[StagedAddition] = []
    modifications: list[StagedSettingsUpdate] = []
    connections_added: list[StagedConnection] = []
    deletions: list[StagedDeletion] = []
    connections_removed: list[StagedConnection] = []
    told: dict[int, list[DiffWarning]] = {}
    restaged: set[int] = set()

    for entry in staged:
        tool_name = entry.tool_name
        payload = entry.staged_node_payload
        if tool_name.startswith(_ADD_PREFIX) or tool_name == _UPDATE_SETTINGS_NAME:
            # The last staging of a step decides what is said of it, as it decides its settings.
            step_id = payload.get("node_id") if tool_name == _UPDATE_SETTINGS_NAME else None
            if step_id is None and isinstance(payload.get("settings"), dict):
                step_id = payload["settings"].get("node_id")
            if isinstance(step_id, int):
                told[step_id] = _payload_warnings(payload)
                if payload.get("restaged"):
                    restaged.add(step_id)

        if tool_name.startswith(_ADD_PREFIX):
            node_type = tool_name[len(_ADD_PREFIX) :]
            try:
                additions.append(
                    StagedAddition(
                        node_type=payload.get("node_type", node_type),
                        settings=payload.get("settings", {}),
                        insertion_context=StagedInsertionContext(**payload.get("insertion_context", {})),
                        predicted_output_schema=payload.get("predicted_output_schema"),
                        audit_id=entry.audit_id,
                    )
                )
            except Exception as exc:
                raise ValueError(f"invalid add payload for {tool_name!r}: {exc}") from exc
        elif tool_name == _UPDATE_SETTINGS_NAME:
            kind = payload.get("kind")
            if kind != "modification":
                raise ValueError(
                    f"update_node_settings payload missing kind='modification': {payload!r}",
                )
            node_id = payload.get("node_id")
            node_type = payload.get("node_type")
            if not isinstance(node_id, int) or not isinstance(node_type, str):
                raise ValueError(
                    f"update_node_settings payload missing integer node_id / string node_type: {payload!r}",
                )
            try:
                old_settings = payload.get("old_settings") or {}
                new_settings, _marks = put_back_marks(payload.get("new_settings") or {}, old_settings)
                modifications.append(
                    StagedSettingsUpdate(
                        node_id=node_id,
                        node_type=node_type,
                        old_settings=old_settings,
                        new_settings=new_settings,
                        predicted_output_schema=payload.get("predicted_output_schema"),
                        audit_id=entry.audit_id,
                        settings_digest=payload.get("settings_digest"),
                    )
                )
            except Exception as exc:
                raise ValueError(f"invalid modification payload for {tool_name!r}: {exc}") from exc
        elif tool_name == _CONNECT_NAME:
            connections_added.append(
                StagedConnection(
                    connection=payload.get("connection", {}),
                    audit_id=entry.audit_id,
                )
            )
        elif tool_name == _DELETE_NODE_NAME:
            node_id = payload.get("delete_node_id")
            if not isinstance(node_id, int):
                raise ValueError(
                    f"delete_node payload missing integer delete_node_id: {payload!r}",
                )
            deletions.append(
                StagedDeletion(
                    delete_node_id=node_id,
                    audit_id=entry.audit_id,
                    settings_digest=payload.get("settings_digest"),
                )
            )
        elif tool_name == _DELETE_CONNECTION_NAME:
            cut = payload.get("delete_connection", {})
            # A staged connection that is cut again is not made; one staged after the cut is.
            connections_added = [made for made in connections_added if not _same_ends(made.connection, cut)]
            connections_removed.append(StagedConnection(connection=cut, audit_id=entry.audit_id))
        elif tool_name.startswith(_GRAPH_PREFIX):
            raise ValueError(f"unsupported graph op for diff staging: {tool_name!r}")
        else:
            raise ValueError(f"diff staging only accepts flowfile.graph.* tools; got {tool_name!r}")

    # Dedupe modifications and additions by node_id (latest wins).
    # Without dedupe an LLM emitting 4 identical
    # ``update_node_settings`` calls on the same node would surface
    # *"4 modifications"* in the diff preview with four identical cards
    # stacked. The update contract is full-replace, so the latest
    # staged call already reflects the cumulative intent — older calls
    # for the same node are noise that confuses the review surface.
    # Same logic applies to additions: if the LLM emits multiple
    # ``add_*`` for the same allocated id (rare but observed), keep
    # the last.
    modifications = _dedupe_by_node_id_keep_last(modifications, lambda m: m.node_id)
    additions = _dedupe_by_node_id_keep_last(
        additions,
        lambda a: a.settings.get("node_id") if isinstance(a.settings, dict) else None,
    )
    additions = _in_input_order(additions)

    return GraphDiff(
        session_id="",
        flow_id=0,
        additions=additions,
        modifications=modifications,
        connections_added=connections_added,
        deletions=deletions,
        connections_removed=connections_removed,
        warnings=[warning for warnings in told.values() for warning in warnings],
        restaged_node_ids=sorted(restaged),
    )


def _same_ends(one: dict[str, Any], other: dict[str, Any]) -> bool:
    """Whether two staged connections join the same output of one step to the same input of another."""
    sides = ("output_connection", "input_connection")
    keys = ("node_id", "connection_class")
    return all((one.get(s) or {}).get(k) == (other.get(s) or {}).get(k) for s in sides for k in keys)


def _in_input_order(additions: list[StagedAddition]) -> list[StagedAddition]:
    """``additions`` with each one after the additions it reads from, otherwise in the order they came: accept
    places them one by one, and a step is wired to inputs that are there. Additions that read from each other in a
    circle keep their order; the check at accept refuses them."""
    ids = [_addition_id(add) for add in additions]
    known = {node_id for node_id in ids if node_id is not None}
    placed: set[int] = set()
    out: list[StagedAddition] = []
    waiting = list(zip(ids, additions, strict=True))
    while waiting:
        left: list[tuple[int | None, StagedAddition]] = []
        for node_id, add in waiting:
            context = add.insertion_context
            reads = {*context.upstream_node_ids, context.right_input_node_id} & known - {node_id}
            if reads <= placed:
                out.append(add)
                if node_id is not None:
                    placed.add(node_id)
            else:
                left.append((node_id, add))
        if len(left) == len(waiting):
            out.extend(add for _node_id, add in left)
            break
        waiting = left
    return out


def _payload_warnings(payload: dict[str, Any]) -> list[DiffWarning]:
    """The warnings the executor put on a staged step's payload (``diff_warnings``), unreadable ones left out."""
    out: list[DiffWarning] = []
    for given in payload.get("diff_warnings") or []:
        try:
            out.append(DiffWarning.model_validate(given))
        except Exception:  # noqa: BLE001
            continue
    return out


def stranded_steps(flow, diff: GraphDiff) -> list[int]:
    """The steps of the canvas that ``diff`` leaves with no input at all though they have one now: every step they
    read from is deleted or disconnected, and nothing is connected in its place. So is a step that needs two inputs,
    such as a join, once it loses either of them, and a SQL step left with fewer inputs than its query reads.
    :func:`stranded_warnings` says what a run does with each.

    A step ``diff`` deletes is not listed, nor one it re-connects (a connection it adds, or a change of its settings
    that names another ``depending_on_id``).
    """
    deleted = {d.delete_node_id for d in diff.deletions}
    cut: set[tuple[Any, Any]] = set()
    for removed in diff.connections_removed:
        connection = removed.connection or {}
        cut.add(
            (
                (connection.get("output_connection") or {}).get("node_id"),
                (connection.get("input_connection") or {}).get("node_id"),
            )
        )
    wired = {(c.connection or {}).get("input_connection", {}).get("node_id") for c in diff.connections_added}
    repointed = {m.node_id: m for m in diff.modifications}
    out: list[int] = []
    for node in getattr(flow, "nodes", None) or []:
        node_id = node.node_id
        if node_id in deleted:
            continue
        if _loses_one_of_two(node, diff) or _loses_a_table(node, diff):
            out.append(node_id)
            continue
        if node_id in wired:
            continue
        inputs = getattr(node, "node_inputs", None)
        main_ids = [source.node_id for source in getattr(inputs, "main_inputs", None) or []]
        right = getattr(inputs, "right_input", None)
        change = repointed.get(node_id)
        if change is not None and _reconnects(change, node_id, main_ids, deleted):
            continue
        source_ids = [*main_after(change, node_id, main_ids), *([right.node_id] if right is not None else [])]
        if source_ids and all(sid in deleted or (sid, node_id) in cut for sid in source_ids):
            out.append(node_id)
    return out


def _loses_one_of_two(node: Any, diff: GraphDiff) -> bool:
    """Whether ``node`` needs both its inputs, has both now, and ``diff`` leaves it with one. Each side is looked at
    by itself, since connecting a step to one side does not fill the other. A step whose second input is optional (a
    gate's control input) or that takes any number of inputs is not one."""
    template = getattr(node, "node_template", None)
    inputs = getattr(node, "node_inputs", None)
    if getattr(template, "input", 0) != 2 or template.multi or template.min_inputs is not None:
        return False
    if getattr(inputs, "right_input", None) is None or not inputs.main_inputs:
        return False
    node_id = node.node_id
    deleted = {d.delete_node_id for d in diff.deletions}

    def ends(connections: list[StagedConnection]) -> set[tuple[Any, Any]]:
        made = [input_schema.NodeConnection.model_validate(c.connection) for c in connections]
        return {
            (c.output_connection.node_id, c.input_connection.connection_class)
            for c in made
            if c.input_connection.node_id == node_id
        }

    cut, wired = ends(diff.connections_removed), ends(diff.connections_added)
    main_ids = [source.node_id for source in inputs.main_inputs]
    change = next((m for m in diff.modifications if m.node_id == node_id), None)
    held = {"input-0": main_ids, "input-1": [inputs.right_input.node_id]}
    filled = {
        side
        for side, sources in held.items()
        if any(sid not in deleted and (sid, side) not in cut for sid in sources) or any(s == side for _, s in wired)
    }
    if change is not None and _reconnects(change, node_id, main_ids, deleted):
        filled.add("input-0")
    return len(filled) == 1


_SQL_TEXT_AND_COMMENTS = re.compile(r"'(?:[^']|'')*'|--[^\n]*|/\*.*?\*/", re.DOTALL)


def _loses_a_table(node: Any, diff: GraphDiff) -> bool:
    """Whether ``node`` is a SQL step whose query reads an ``input_N`` it has now and no longer has after ``diff``. The
    inputs are numbered in order, so with two of them losing either one leaves no ``input_2``."""
    if getattr(node, "node_type", None) != "sql_query":
        return False
    change = next((m for m in diff.modifications if m.node_id == node.node_id), None)
    settings = change.new_settings if change is not None else node.setting_input.model_dump()
    code = str((settings.get("sql_query_input") or {}).get("sql_code") or "")
    code = _SQL_TEXT_AND_COMMENTS.sub(" ", code)
    read = {int(number) for number in re.findall(r"\binput_(\d+)\b", code)}
    inputs = node.node_inputs
    sides = (("input-0", inputs.main_inputs or []), ("input-1", [inputs.right_input]), ("input-2", [inputs.left_input]))
    held = [(source.node_id, side) for side, sources in sides for source in sources if source is not None]

    def ends(connections: list[StagedConnection]) -> list[tuple[int, str]]:
        made = [input_schema.NodeConnection.model_validate(c.connection) for c in connections]
        return [
            (c.output_connection.node_id, c.input_connection.connection_class)
            for c in made
            if c.input_connection.node_id == node.node_id
        ]

    deleted = {d.delete_node_id for d in diff.deletions}
    left = list(held)
    for end in ends(diff.connections_removed):
        if end in left:
            left.remove(end)
    left = [end for end in left if end[0] not in deleted]
    left += [end for end in dict.fromkeys(ends(diff.connections_added)) if end not in left]
    return any(len(left) < number <= len(held) for number in read)


def _reconnects(change: StagedSettingsUpdate, node_id: int, main_ids: list[int], deleted: set[int]) -> bool:
    """Whether accepting ``change`` connects its node to another step: its ``depending_on_id`` is one the apply
    re-connects to (``handlers.update._new_primary_input``) and that step is not deleted by the same change. A
    ``depending_on_id`` left out arrives as ``-1`` and re-connects nothing."""
    old, new = (settings.get("depending_on_id") for settings in (change.old_settings, change.new_settings))
    wanted = _new_primary_input(old, new, main_ids, node_id)
    return wanted is not None and wanted not in deleted


def main_after(change: StagedSettingsUpdate | None, node_id: int, main_ids: list[int]) -> list[int]:
    """The steps the main input of ``node_id`` reads once ``change`` is accepted, given the ones it reads now: the one
    its new ``depending_on_id`` names when the apply re-connects to it, also one the same diff deletes afterwards."""
    if change is None:
        return main_ids
    named = (settings.get("depending_on_id") for settings in (change.old_settings, change.new_settings))
    wanted = _new_primary_input(*named, main_ids, node_id)
    return main_ids if wanted is None else [wanted]


def _code_reads_an_input(node: Any, diff: GraphDiff) -> bool:
    """Whether ``node`` is a Polars code step whose code, as ``diff`` leaves it, cannot run without an input."""
    from flowfile_core.flowfile.flow_data_engine.polars_code_parser import polars_code_parser

    if getattr(node, "node_type", None) != "polars_code":
        return False
    change = next((m for m in diff.modifications if m.node_id == node.node_id), None)
    settings = {**node.setting_input.model_dump(), **(change.new_settings if change is not None else {})}
    code = str((settings.get("polars_code_input") or {}).get("polars_code") or "")
    return polars_code_parser.contract_error(code, 0) is not None


def stranded_warnings(flow, diff: GraphDiff) -> list[DiffWarning]:
    """One warning per step :func:`stranded_steps` finds, naming it as the canvas does and saying what a run does: a
    ``will_fail`` for a SQL step whose query reads an input that is gone and for a Polars code step left with no
    input that its code reads, a ``note`` for any other.

    A run leaves out a step that misses an input its type needs, and every step below it, and still succeeds
    (``FlowNode.is_correct``, ``skip_rules.classify_graph``). A step whose type can start a flow, such as SQL or code,
    is run with the inputs it has, so there the run fails when the query or the code reads one that is gone.
    """
    from flowfile_core.ai.place_record import node_name

    out: list[DiffWarning] = []
    for node_id in stranded_steps(flow, diff):
        node = flow.get_node(node_id)
        name = node_name(node)
        kind = "note"
        lost = "is left without an input by this change"
        then = "a run will leave it and the steps after it out"
        if _loses_one_of_two(node, diff):
            lost = "loses one of its two inputs by this change"
        elif _loses_a_table(node, diff):
            kind = "will_fail"
            lost = "has fewer inputs after this change than its query reads"
            then = "it will fail when the flow runs"
        elif _code_reads_an_input(node, diff):
            kind = "will_fail"
            then = "it will fail when the flow runs"
        elif node.accepts_dynamic_inputs or node.node_template.can_be_start:
            then = "it can fail when the flow runs"
        out.append(
            DiffWarning(
                kind=kind,
                node_id=node_id,
                message=f"Step {node_id} ({name}) {lost}, so {then}. Delete it or connect it again.",
            )
        )
    return out


def staged_add_schema(entry: StagedToolEntry) -> tuple[int, list[Any]] | None:
    """The node id and predicted columns of one staged add, for a later staged node that reads from it (the
    executor's ``extra_upstream_schemas``); ``None`` for any other op or an add without predicted columns."""
    from flowfile_core.ai.agents.planner.staged_schemas import _staged_dict_to_flowfile_column

    if not entry.tool_name.startswith(_ADD_PREFIX):
        return None
    payload = entry.staged_node_payload if isinstance(entry.staged_node_payload, dict) else {}
    settings = payload.get("settings") if isinstance(payload.get("settings"), dict) else {}
    node_id = settings.get("node_id")
    predicted = payload.get("predicted_output_schema")
    if not isinstance(node_id, int) or not isinstance(predicted, list):
        return None
    columns = [_staged_dict_to_flowfile_column(c) for c in predicted if isinstance(c, dict)]
    return (node_id, columns) if columns else None


def _dedupe_by_node_id_keep_last(items: list, key: Any) -> list:
    """Keep the LAST occurrence per node-id key, preserving original order minus dupes.

    ``key`` is a callable that returns the node-id (or ``None`` for entries
    that should never dedupe — those pass through unchanged). Walks ``items``
    in reverse, records ``node_id``s as it sees them, drops any subsequent
    (= earlier in original order) item with a node-id we've already seen.
    Reverses again to restore op-order.
    """
    seen: set[int] = set()
    deduped: list = []
    for item in reversed(items):
        node_id = key(item)
        if isinstance(node_id, int):
            if node_id in seen:
                continue
            seen.add(node_id)
        deduped.append(item)
    deduped.reverse()
    return deduped


def collect_audit_ids(diff: GraphDiff) -> list[int]:
    """Walk every op in op-order, returning the ``audit_id`` for those that have one.

    Order matches :func:`apply_diff` traversal: additions, modifications,
    connections_added, deletions, connections_removed. ``None`` values are
    skipped — the audit table only flips rows that actually exist.
    """
    out: list[int] = []
    for add in diff.additions:
        if add.audit_id is not None:
            out.append(add.audit_id)
    for m in diff.modifications:
        if m.audit_id is not None:
            out.append(m.audit_id)
    for c in diff.connections_added:
        if c.audit_id is not None:
            out.append(c.audit_id)
    for d in diff.deletions:
        if d.audit_id is not None:
            out.append(d.audit_id)
    for c in diff.connections_removed:
        if c.audit_id is not None:
            out.append(c.audit_id)
    return out


# Drift detection


def validate_diff_against_flow(flow, diff: GraphDiff) -> None:
    """Raise :class:`DiffDriftError` or :class:`DiffInconsistentError` on bad refs.

    Two parallel checks fire here:

    * **Drift:** addition upstreams + deletion targets must resolve on
      the live graph *now* OR appear earlier in this diff's
      ``additions`` bucket. If not, raise :class:`DiffDriftError` —
      mapped to ``409 Conflict`` by the route layer; the user mutated
      the canvas between staging and accept.
    * **Inconsistency:** every staged ``connections_added`` entry's
      ``from`` and ``to`` endpoint ids must resolve on the live graph
      *now* OR appear in this diff's ``additions`` bucket. If not,
      raise :class:`DiffInconsistentError` — mapped to ``422
      Unprocessable Entity`` by the route layer; the agent's own diff
      is broken (e.g. an LLM-hallucinated ``to_node_id``).

    A node id counts as available if it either resolves on the live
    graph *now* OR appears earlier in this diff's ``additions`` bucket —
    chained additions (filter then second filter on top of the first)
    are a normal pattern and don't constitute drift. Chained connections
    referencing an id added in the same diff (e.g. wiring a freshly
    staged left input to a freshly staged join) are likewise legal.

    Drift is checked first; if both fire the drift raise wins because it
    is the deeper precondition (a missing upstream means the addition
    itself can't be reconstructed; a missing connection endpoint means
    only the wiring is broken).
    """
    missing: set[int] = set()
    pending_additions: set[int] = set()

    def _is_available(node_id: int) -> bool:
        if node_id in pending_additions:
            return True
        return flow.get_node(node_id) is not None

    for add in diff.additions:
        for upstream_id in add.insertion_context.upstream_node_ids:
            if not _is_available(upstream_id):
                missing.add(upstream_id)
        right = add.insertion_context.right_input_node_id
        if right is not None and not _is_available(right):
            missing.add(right)
        try:
            new_id = int(add.settings.get("node_id"))  # type: ignore[arg-type]
        except (TypeError, ValueError):
            new_id = None
        if new_id is not None:
            pending_additions.add(new_id)
    for mod in diff.modifications:
        # Modifications target an existing node id OR an in-batch addition
        # (the same chaining tolerance that drives addition upstream resolution).
        if not _is_available(mod.node_id):
            missing.add(mod.node_id)
    for d in diff.deletions:
        if not _is_available(d.delete_node_id):
            missing.add(d.delete_node_id)
    if missing:
        raise DiffDriftError(sorted(missing))

    # Inconsistency check. Walks ``connections_added`` only;
    # ``connections_removed`` references are tolerated by
    # ``delete_connection``'s own no-op-on-missing semantics, and
    # pre-checking them would conflate legitimate "user accepted the
    # staged removal of a connection that's already gone" with the
    # agent emitting a phantom id.
    inconsistent: list[tuple[int, str]] = []
    for c in diff.connections_added:
        connection = c.connection if isinstance(c.connection, dict) else {}
        for role, side_key in (("from", "output_connection"), ("to", "input_connection")):
            side = connection.get(side_key)
            if not isinstance(side, dict):
                continue
            raw = side.get("node_id")
            if not isinstance(raw, int):
                continue
            if not _is_available(raw):
                inconsistent.append((raw, role))
    if inconsistent:
        raise DiffInconsistentError(inconsistent)


def _addition_id(add: StagedAddition) -> int | None:
    try:
        return int(add.settings.get("node_id"))  # type: ignore[arg-type]
    except (TypeError, ValueError):
        return None


def _remap_settings(settings: dict[str, Any], id_map: dict[int, int]) -> dict[str, Any]:
    out = dict(settings)
    for key in ("node_id", "depending_on_id"):
        value = out.get(key)
        if isinstance(value, int) and value in id_map:
            out[key] = id_map[value]
    if isinstance(out.get("depending_on_ids"), list):
        out["depending_on_ids"] = [id_map.get(v, v) if isinstance(v, int) else v for v in out["depending_on_ids"]]
    return out


def _remap_connection(connection: dict[str, Any], id_map: dict[int, int]) -> dict[str, Any]:
    out = dict(connection)
    for side in ("input_connection", "output_connection"):
        part = out.get(side)
        if isinstance(part, dict) and isinstance(part.get("node_id"), int) and part["node_id"] in id_map:
            out[side] = {**part, "node_id": id_map[part["node_id"]]}
    return out


def renumber_taken_additions(flow, diff: GraphDiff) -> GraphDiff:
    """``diff`` with every addition whose id is now on the canvas moved to a free id above ``node_id_ceiling``.

    Every reference to a moved id in the diff moves with it (upstreams, settings, connections, modifications and
    deletions), so an addition never replaces a node that took its id after staging. Returns ``diff`` itself when
    no id is taken.
    """
    added = [i for i in (_addition_id(add) for add in diff.additions) if i is not None]
    taken = [i for i in added if flow.get_node(i) is not None]
    if not taken:
        return diff
    next_id = max([int(getattr(flow, "node_id_ceiling", 0) or 0), *added]) + 1
    id_map: dict[int, int] = {}
    for old in taken:
        if old not in id_map:
            id_map[old] = next_id
            next_id += 1

    def _id(node_id: int | None) -> int | None:
        return id_map.get(node_id, node_id) if node_id is not None else None

    return diff.model_copy(
        update={
            "additions": [
                add.model_copy(
                    update={
                        "settings": _remap_settings(add.settings, id_map),
                        "insertion_context": add.insertion_context.model_copy(
                            update={
                                "upstream_node_ids": [_id(u) for u in add.insertion_context.upstream_node_ids],
                                "right_input_node_id": _id(add.insertion_context.right_input_node_id),
                            }
                        ),
                    }
                )
                for add in diff.additions
            ],
            "modifications": [
                mod.model_copy(
                    update={"node_id": _id(mod.node_id), "new_settings": _remap_settings(mod.new_settings, id_map)}
                )
                for mod in diff.modifications
            ],
            "connections_added": [
                c.model_copy(update={"connection": _remap_connection(c.connection, id_map)})
                for c in diff.connections_added
            ],
            "connections_removed": [
                c.model_copy(update={"connection": _remap_connection(c.connection, id_map)})
                for c in diff.connections_removed
            ],
            "deletions": [d.model_copy(update={"delete_node_id": _id(d.delete_node_id)}) for d in diff.deletions],
        }
    )


def _names_another_node(mod: StagedSettingsUpdate) -> bool:
    try:
        return int(mod.new_settings.get("node_id")) != mod.node_id  # type: ignore[arg-type]
    except (TypeError, ValueError):
        return True


def recheck_against_flow(flow, diff: GraphDiff) -> None:
    """Raise :class:`DiffRefusedError` for an operation the node policy refuses now, then
    :class:`DiffNodeChangedError` for a node the diff modifies or deletes whose settings digest moved since staging.
    A deletion staged without a digest named no node then, so a node holding its id now counts as changed. A
    modification whose settings name another node than the one it modifies is refused. A step that makes a new catalog
    table is checked again last (:func:`_still_makes_a_new_table`).
    """
    added = {i for i in (_addition_id(add) for add in diff.additions) if i is not None}
    refused: list[tuple[int, str, str]] = []
    changed: list[int] = []
    for add in diff.additions:
        if node_policy.refused(add.node_type, "add", add.settings):
            refused.append((_addition_id(add) or 0, add.node_type, "add"))
    for mod in diff.modifications:
        node = None if mod.node_id in added else flow.get_node(mod.node_id)
        node_type = node.node_type if node is not None else mod.node_type
        live_settings = node.setting_input if node is not None else None
        if (
            _names_another_node(mod)
            or node_policy.refused(node_type, "update", mod.new_settings)
            or (node is not None and node_policy.refused(node_type, "update", live_settings))
        ):
            refused.append((mod.node_id, node_type, "update"))
        if node is not None and (
            node.node_type != mod.node_type
            or (mod.settings_digest is not None and node.settings_digest() != mod.settings_digest)
        ):
            changed.append(mod.node_id)
    for deletion in diff.deletions:
        node = None if deletion.delete_node_id in added else flow.get_node(deletion.delete_node_id)
        if node is None:
            continue
        if node_policy.refused(node.node_type, "delete", node.setting_input):
            refused.append((deletion.delete_node_id, node.node_type, "delete"))
        # A node without settings digests to None, staged and now alike.
        if node.settings_digest() != deletion.settings_digest:
            changed.append(deletion.delete_node_id)
    if refused:
        raise DiffRefusedError(refused)
    if changed:
        raise DiffNodeChangedError(sorted(set(changed)))
    for add in diff.additions:
        if add.node_type == "catalog_writer":
            _still_makes_a_new_table(add, diff.user_id)


def _still_makes_a_new_table(add: StagedAddition, user_id: int | None) -> None:
    """Raise :class:`~flowfile_core.ai.context.catalog_targets.NotWritable` when the table a staged Write to Catalog
    step makes is there by now, or the person may no longer write to its schema."""
    from flowfile_core.ai.context import catalog_targets
    from flowfile_core.schemas.input_schema import NodeCatalogWriter

    catalog_targets.new_table(NodeCatalogWriter.model_validate(add.settings), user_id)


# Apply orchestrator


def apply_diff(flow, diff: GraphDiff) -> ApplyResult:
    """Atomically apply every op in ``diff`` to ``flow`` under one history snapshot.

    On success, the undo stack grows by exactly **1** entry — the
    :data:`HistoryActionType.BATCH` step for the whole batch — so the user
    undoes the whole AI suggestion in one click.

    On failure the transaction restores the pre-apply graph and leaves the
    undo/redo stacks untouched. The diff itself stays in the :data:`_DIFFS`
    store; the route layer decides whether to surface the error as 422
    (mid-batch raise), 409 (drift detected), or other.

    Under one hold of the flow's edit lock, before anything changes: additions on ids taken since staging are
    renumbered (:func:`renumber_taken_additions`), the references are checked, and the node policy and the
    staged settings digests are checked again (:func:`recheck_against_flow`).
    """
    with flow.edit_lock():
        diff = renumber_taken_additions(flow, diff)
        validate_diff_against_flow(flow, diff)
        recheck_against_flow(flow, diff)
        return _apply_checked(flow, diff)


def _with_live_layout(flow, mod: StagedSettingsUpdate) -> dict[str, Any]:
    """``mod``'s new settings with the live node's position and group, which a move or a regroup after staging may
    have changed and the settings digest leaves out; and its live description unless the change is to it."""
    live = flow.get_node(mod.node_id)
    live_settings = getattr(live, "setting_input", None)
    if live_settings is None:
        return mod.new_settings
    new = dict(mod.new_settings)
    keys = ["pos_x", "pos_y", "group_id"]
    if new.get("description") == mod.old_settings.get("description"):
        keys.append("description")
    for key in keys:
        if hasattr(live_settings, key):
            new[key] = getattr(live_settings, key)
    return new


def _apply_checked(flow, diff: GraphDiff) -> ApplyResult:
    """The batch itself, one transaction; :func:`apply_diff` checks the diff first."""
    # The browser builds the same label (historyLabelOf).
    said = (diff.summary or diff.rationale or "").strip().split("\n")[0].strip()
    description = f"AI diff: {said}" if said else f"AI diff ({diff.op_count} ops)"

    applied_node_ids: list[int] = []
    modified_node_ids: list[int] = []
    applied_connection_count = 0
    removed_node_ids: list[int] = []
    removed_connection_count = 0

    # Lazy import: ``flow_graph`` pulls in heavy machinery that other
    # AI modules (executor, audit, providers) deliberately keep out of
    # their import-time graph; this ``diff`` module imports lightly so
    # tests can stub ``flow_graph`` symbols where needed.
    from fastapi import HTTPException

    from flowfile_core.flowfile.flow_graph import add_connection, delete_connection

    with flow.transaction(description, HistoryActionType.BATCH):
        for add in diff.additions:
            ctx = InsertionContext(**add.insertion_context.model_dump())
            settings_cls = get_settings_class_for_node_type(add.node_type)
            if settings_cls is None:
                raise ValueError(f"unknown node type: {add.node_type!r}")
            settings = settings_cls.model_validate(add.settings)
            _apply_add_node(flow, add.node_type, settings, ctx)
            applied_node_ids.append(int(settings.node_id))

        for mod in diff.modifications:
            settings_cls = get_settings_class_for_node_type(mod.node_type)
            if settings_cls is None:
                raise ValueError(f"unknown node type: {mod.node_type!r}")
            settings = settings_cls.model_validate(_with_live_layout(flow, mod))
            _apply_update_node_settings(flow, mod.node_type, settings)
            modified_node_ids.append(int(mod.node_id))

        # Remove staged wires before validating their replacements in the same transaction.
        for c in diff.connections_removed:
            connection = input_schema.NodeConnection.model_validate(c.connection)
            try:
                delete_connection(flow, connection)
            except HTTPException as exc:
                # Narrow catch: only the "Connection does not exist" 422 gets
                # swallowed. ``add_connection``'s cycle-detection 422 lives in
                # the other loop and is unaffected; any other HTTPException
                # (genuine errors) bubbles up to the transaction rollback.
                if exc.status_code == 422 and "Connection does not exist" in str(exc.detail):
                    logger.info(
                        "apply_diff: connection %s -> %s (%s) already absent; "
                        "skipping redundant connections_removed op",
                        connection.output_connection.node_id,
                        connection.input_connection.node_id,
                        connection.input_connection.connection_class,
                    )
                    continue
                raise
            removed_connection_count += 1

        for d in diff.deletions:
            flow.delete_node(d.delete_node_id)
            removed_node_ids.append(d.delete_node_id)

        # Explicit staged connections enforce the same port contract as editor
        # gestures, after additions and modifications establish the live interface.
        # Strict add_connection also treats an exact replay as idempotent.
        for c in diff.connections_added:
            connection = input_schema.NodeConnection.model_validate(c.connection)
            to_node = flow.get_node(connection.input_connection.node_id)
            already_present = (
                to_node is not None
                and to_node.input_edge_handle(
                    connection.output_connection.node_id, connection.input_connection.connection_class
                )
                == connection.output_connection.connection_class
            )
            add_connection(flow, connection, validate_ports=True)
            if not already_present:
                applied_connection_count += 1

    return ApplyResult(
        diff_id=diff.diff_id,
        applied_node_ids=applied_node_ids,
        modified_node_ids=modified_node_ids,
        applied_connection_count=applied_connection_count,
        removed_node_ids=removed_node_ids,
        removed_connection_count=removed_connection_count,
        audit_ids=collect_audit_ids(diff),
    )


__all__ = [
    "ApplyResult",
    "DiffDriftError",
    "DiffInconsistentError",
    "DiffNodeChangedError",
    "DiffRefusedError",
    "DiffWarning",
    "GraphDiff",
    "StagedAddition",
    "StagedConnection",
    "StagedDeletion",
    "StagedInsertionContext",
    "StagedSchemaColumn",
    "StagedSettingsUpdate",
    "StagedToolEntry",
    "apply_diff",
    "bundle_staged_results",
    "stranded_steps",
    "stranded_warnings",
    "clear_for_tests",
    "collect_audit_ids",
    "get_diff",
    "get_diff_repo",
    "pop_diff",
    "recheck_against_flow",
    "register_diff",
    "renumber_taken_additions",
    "set_diff_repo",
    "validate_diff_against_flow",
]
