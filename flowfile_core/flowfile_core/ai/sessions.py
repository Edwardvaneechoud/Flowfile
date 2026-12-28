"""Disk-persisted ``AgentSession`` records.

The session lifecycle is in-memory; the store is disk-backed via a sidecar
under ``{storage.ai_sessions_directory}/{flow_id}/`` exposing the public
surface ``register_session`` / ``get_session`` / ``pop_session`` /
``clear_for_tests``. The active repo is module-level ``_REPO``;
``clear_for_tests`` swaps it for a fresh
:class:`flowfile_core.ai.session_store.InMemorySessionRepository` so
tests never touch real user data.

:func:`capture_graph_snapshot` records the shape of the live graph at
agent-start and :func:`detect_drift` compares the live graph to that
snapshot before each tool dispatch. Drift detection is **id-set-only**:
we surface deletions (``missing_node_ids``) and external additions
(``external_added_node_ids``, excluding the agent's own
``staged_node_ids``). Hash-based mutation detection (settings/schema
changes) was tried but removed because the executor's upstream schema
warm-up (``_resolve_upstream_schemas`` calling
``get_predicted_schema(force=True)``) mutated live nodes as a
side-effect, making the agent self-drift on its own staging. Restoring
hash-based drift is a separate workstream.

Sessions are sidecar-by-default and never embedded in ``.flowfile``
unless the user opts in via the export toggle.
"""

from __future__ import annotations

import logging
import threading
import uuid
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Annotated, Any, Literal

from pydantic import BaseModel, ConfigDict, Field

from flowfile_core import events
from flowfile_core.ai.diff import AppliedNodeRecord, StagedToolEntry, get_diff_repo
from flowfile_core.ai.memory import LaterRequest
from flowfile_core.ai.providers.base import Message
from flowfile_core.ai.session_store import (
    DiskSessionRepository,
    InMemorySessionRepository,
    SessionRepository,
)
from shared.storage_config import storage

if TYPE_CHECKING:
    from flowfile_core.flowfile.flow_graph import FlowGraph

logger = logging.getLogger(__name__)


# Wire types — snapshot + drift


SessionStatus = Literal[
    "running",
    "paused_drift",
    "paused_user_action",
    "awaiting_user",
    "awaiting_user_input",
    "completed",
    "aborted",
    "failed",
]

PlannerSurface = Literal["agent_complex", "agent_staged", "agent_live"]
SamplesMode = Literal["off", "regex"]

SessionId = Annotated[str, Field(pattern=r"^[A-Za-z0-9_-]{8,64}$")]
"""A session id a request may name; the stores make file names of it under ``ai_sessions``."""


PlannerStage = Literal[
    "plan",
    "classify",
    "pick_type",
    "pick_upstream",
    "fill_settings",
    "single_stage_op",
    "verify_completion",
]

PlannerOpKind = Literal[
    "add",
    "modify",
    "delete",
    "connect",
    "disconnect",
    "other",
]


class GraphSnapshot(BaseModel):
    """Graph snapshot captured at agent-start; compared per-step for drift.

    Tracks the set of node ids that existed at agent-start, plus each
    node's ``node_type`` (used by :class:`DriftDetail` so the frontend
    banner can render *"Filter node 6 was deleted"* even after the
    node is gone).

    Hash-based settings/schema drift was removed — see module docstring.
    """

    model_config = ConfigDict(frozen=True)

    flow_id: int
    node_ids: tuple[int, ...]
    node_types: dict[int, str] = Field(default_factory=dict)


class DriftDetail(BaseModel):
    """The shape of mutation detected since :class:`GraphSnapshot` was taken.

    Two id-set buckets — populating either is enough to surface a pause:

    * **Missing**: a node that existed at snapshot time has been deleted.
    * **External-added**: a node exists on the live flow that was neither in
      the snapshot nor staged by the agent (``staged_node_ids``). The user
      added it externally mid-run.

    ``node_types`` carries the snapshot-time type for every id appearing in
    either bucket so the frontend banner can render typed messages. Optional
    — the frontend falls back to bare ids when an id is missing from the map.
    """

    missing_node_ids: list[int] = Field(default_factory=list)
    external_added_node_ids: list[int] = Field(default_factory=list)
    node_types: dict[int, str] = Field(default_factory=dict)

    def is_empty(self) -> bool:
        return not (self.missing_node_ids or self.external_added_node_ids)


class CompletedOpEntry(BaseModel):
    """One completed planner op recorded for the host-tracked plan ledger.

    Appended by the loop after each successful staged / applied op (see
    ``planner.plan_ledger.record_completed_op``). ``annotate_done`` greedily
    consumes these against the parsed plan steps to render a fresh
    ``[done]``/``[pending]`` checklist every classify round. Lives here (not
    in the planner package) so ``sessions`` stays planner-import-free and the
    disk repo validates the full :class:`AgentSession` model.

    ``summary`` is a terse human-readable line (e.g. *"add_filter — staged as
    node 5"*, *"connect 5→2"*); ``node_id`` is set for ``add_*`` ops only.
    """

    tool_name: str
    node_id: int | None = None
    summary: str


class AgentSession(BaseModel):
    """A planner session.

    Persisted to disk under
    ``{user_data_directory}/ai_sessions/{flow_id}/``. The shape is
    chosen to round-trip cleanly through ``model_dump(mode="json")``.

    ``staged_results`` accumulates the planner's per-step
    :class:`flowfile_core.ai.diff.StagedToolEntry` entries; on
    completion they are bundled into a
    :class:`flowfile_core.ai.diff.GraphDiff` via
    :func:`flowfile_core.ai.diff.bundle_staged_results` and registered
    via :func:`flowfile_core.ai.diff.register_diff`.
    """

    model_config = ConfigDict(arbitrary_types_allowed=True, protected_namespaces=())

    session_id: str = Field(default_factory=lambda: uuid.uuid4().hex)
    flow_id: int
    user_id: int
    user_prompt: str
    surface: PlannerSurface = "agent_staged"
    # The path that served the last run; None (an older session, another surface) follows up on the staged agent.
    path: Literal["one_call", "staged"] | None = None
    # The steps the one-call path said the request needs when it handed the run over; empty when it named none.
    needed_steps: list[str] = Field(default_factory=list)
    # What the one-call path read from the sources before it handed the run over, as its message said it; "" when none.
    source_facts_text: str = ""
    # The flow's own sources and the named files (columns each) whose values that message showed; the messages since
    # may quote them, so they stay for the record after the text above is gone.
    shown_sources: list[tuple[str, int | None, int]] = Field(default_factory=list)
    shown_files: dict[str, int] = Field(default_factory=dict)
    samples_mode: SamplesMode = "off"
    # Whether the flow's context may carry data values; every start, follow-up and resume sets it.
    send_values: bool = False
    # The columns kept back from AI (``data_rule.kept_columns``); every start, follow-up and resume sets them.
    kept_columns: list[str] = Field(default_factory=list)
    provider_name: str
    model_name: str | None = None
    snapshot: GraphSnapshot
    messages: list[Message] = Field(default_factory=list)
    staged_results: list[StagedToolEntry] = Field(default_factory=list)
    applied_results: list[AppliedNodeRecord] = Field(default_factory=list)
    status: SessionStatus = "running"
    pause_reason: str | None = None
    drift_detail: DriftDetail | None = None
    step_count: int = 0
    # Keep in lockstep with ``planner._internal.DEFAULT_MAX_STEPS`` — an
    # import here would cycle (sessions must stay planner-import-free).
    max_steps: int = 32
    # Caller-supplied cap; gates plan auto-scaling (True ⇒ hard ceiling).
    max_steps_explicit: bool = False
    diff_id: str | None = None
    rationale: str | None = None
    last_assistant_text: str | None = None
    staged_node_ids: list[int] = Field(default_factory=list)
    # Ids of steps the run staged and withdrew again; never handed out to a later step of the run.
    withdrawn_node_ids: list[int] = Field(default_factory=list)
    last_added_source: tuple[str, int] | None = None
    selected_node_ids: list[int] = Field(default_factory=list)
    # The request only adds steps (a question about the data); no path changes, removes or disconnects a step there is.
    adds_only: bool = False
    # The person's own words for the run (their message, then each message they type after it); None on older sessions.
    own_words: str | None = None
    # The same words message by message, oldest first; empty until a second message is typed.
    typed_messages: list[str] = Field(default_factory=list)
    # How many chat turns stood before the message the last run was for, and whether a turn it got may quote data.
    chat_length: int | None = None
    # The app's chat line for the rejection the last run answered; None when that run was for a typed message.
    last_rejection: str | None = None
    chat_values: bool = False
    # Each request of the person's by its place in ``messages``: what the calls after the one that plans get for it.
    later_requests: dict[int, LaterRequest] = Field(default_factory=dict)
    pinned_node_ids: list[int] = Field(default_factory=list)
    stage: PlannerStage = "plan"
    picked_op_kind: PlannerOpKind | None = None
    picked_node_type: str | None = None
    picked_upstream_ids: list[int] = Field(default_factory=list)
    picked_right_input_id: int | None = None
    verify_plan_completion: bool = False
    verify_round_consumed: bool = False
    # Host-tracked plan ledger (see ``planner.plan_ledger``). Parsed once at
    # the emit_plan handler; ``plan_completed_ops`` accrues per successful op.
    # All defaulted so they round-trip the session_store disk sidecar without
    # a SCHEMA_VERSION bump.
    plan_markdown: str | None = None
    plan_steps: list[str] = Field(default_factory=list)
    plan_completed_ops: list[CompletedOpEntry] = Field(default_factory=list)
    # The catalog tables the run may add (``context.catalog.agent_menu``), built per request as the person reads them.
    catalog_menu: str | None = None
    catalog_offered: list[dict[str, Any]] = Field(default_factory=list)
    # The schemas the person may write a new table to, by full name, the default one first.
    catalog_schemas: list[str] = Field(default_factory=list)
    # Why there are none, when that is the install's doing and not the person's.
    no_catalog_schema: str | None = None
    catalog_table_ids: list[int] = Field(default_factory=list)
    # What the flow's context sent (``assist_stream.flow_sent``'s sources) and Live's rows shown since; for the record.
    context_sources: list[dict[str, Any]] | None = None
    rows_observed: int = 0
    # What the replies on the staged source steps told of each source, as entries of ``Sent.sources``.
    staged_sources: dict[str, dict[str, Any]] = Field(default_factory=dict)
    created_at: datetime = Field(default_factory=lambda: datetime.now(UTC))
    updated_at: datetime = Field(default_factory=lambda: datetime.now(UTC))

    def touch(self) -> None:
        """Bump ``updated_at`` to the current UTC instant."""
        self.updated_at = datetime.now(UTC)

    def person_words(self) -> str:
        """What the person typed for this run, never earlier chat turns or the app's notes; the request itself on a
        session from before the words were kept."""
        return self.own_words if self.own_words is not None else self.user_prompt

    def take_typed(self, text: str) -> None:
        """A message the person typed after the start counts as their words too."""
        self.typed_messages = [*(self.typed_messages or [self.own_words or ""]), text]
        self.own_words = "\n".join(part for part in (self.own_words, text) if part)

    def words_newest_first(self) -> list[str]:
        """Each message the person typed for this run, the latest first: the reason of the rejection the run answers,
        then what they typed, back to the message it started on."""
        typed = self.typed_messages or [self.person_words()]
        return [words for words in (self.last_rejection, *reversed(typed)) if words]


def reset_stage_state(session: AgentSession) -> None:
    """Reset the ``agent_staged`` state machine back to stage 0.

    Called by the planner after each successful ``add_*`` (at stage
    ``fill_settings``) or successful single-stage non-add op (at stage
    ``single_stage_op``). The next loop iteration starts a fresh
    classify→pick→fill cycle so multi-node turns work without history
    pruning.

    No-op for ``agent_complex`` — that surface doesn't drive
    transitions through these fields.
    """
    session.stage = "classify"
    session.picked_op_kind = None
    session.picked_node_type = None
    session.picked_upstream_ids = []
    session.picked_right_input_id = None


# Snapshot capture + id-set drift detection


def _node_type(node: object) -> str:
    """Best-effort string ``node_type`` reader; defaults to empty string."""
    raw = getattr(node, "node_type", None)
    return str(raw) if raw else ""


def capture_graph_snapshot(flow: FlowGraph) -> GraphSnapshot:
    """Take a snapshot of ``flow``.

    Pure read: walks ``flow.nodes`` once and records each node's id and
    ``node_type``. No settings hashing, no schema callbacks fired —
    id-set drift only. Safe to call before every agent step (the
    planner only captures once at start and on explicit re-snapshot
    via ``resume(action="continue")``).
    """
    node_ids: list[int] = []
    node_types: dict[int, str] = {}
    for node in flow.nodes:
        try:
            nid_raw = node.node_id
        except Exception:
            continue
        try:
            nid = int(nid_raw)
        except (TypeError, ValueError):
            continue
        node_ids.append(nid)
        node_types[nid] = _node_type(node)
    node_ids.sort()
    return GraphSnapshot(
        flow_id=int(flow.flow_id),
        node_ids=tuple(node_ids),
        node_types=node_types,
    )


_ADD_PREFIX = "flowfile.graph.add_"
_StagedDropReason = Literal["live_id_collision", "upstream_missing"]


def _entry_node_id(entry: StagedToolEntry) -> int | None:
    payload = entry.staged_node_payload if isinstance(entry.staged_node_payload, dict) else None
    if payload is None:
        return None
    settings = payload.get("settings")
    if not isinstance(settings, dict):
        return None
    nid = settings.get("node_id")
    return nid if isinstance(nid, int) else None


def _entry_upstream_ids(entry: StagedToolEntry) -> list[int]:
    payload = entry.staged_node_payload if isinstance(entry.staged_node_payload, dict) else None
    if payload is None:
        return []
    ic = payload.get("insertion_context")
    if not isinstance(ic, dict):
        return []
    upstream = ic.get("upstream_node_ids")
    out: list[int] = []
    if isinstance(upstream, list):
        for uid in upstream:
            if isinstance(uid, int):
                out.append(uid)
    right = ic.get("right_input_node_id")
    if isinstance(right, int):
        out.append(right)
    return out


def revalidate_staged_results_against_live(
    session: AgentSession,
    flow: FlowGraph,
) -> tuple[list[StagedToolEntry], list[tuple[StagedToolEntry, _StagedDropReason]]]:
    """Drop staged entries that are inconsistent with the live graph.

    Used by the planner's resume-from-drift path. Two drop reasons:

    * ``live_id_collision`` — an ``add_*`` entry's ``node_id`` is now in the
      live graph (the user manually created a node with that id during the
      pause). Keeping the entry would have the planner stage onto an id
      that's already taken; ``apply_diff`` would fail or worse, the next
      ``_allocate_node_id`` round would collide.
    * ``upstream_missing`` — an ``add_*`` entry references an upstream id
      that no longer exists in the live graph (the user deleted the
      upstream during the pause). Keeping the entry would re-introduce an
      edge to a deleted node, surfacing as a 422 at apply time.

    Mutates ``session.staged_results`` (replaces with the kept entries) and
    rebuilds ``session.staged_node_ids`` from the survivors. Returns a
    ``(kept, dropped_with_reason)`` tuple — the planner walks the dropped
    list to emit one audit row per drop. Non-``add_*`` entries (connect,
    delete) pass through unchanged. Also prunes any ``add_*`` entry from
    ``session.plan_completed_ops`` whose node was dropped, so the host-tracked
    plan ledger re-marks that step ``[pending]`` on the resumed round.
    """
    live_ids: set[int] = set()
    for node in flow.nodes:
        try:
            live_ids.add(int(node.node_id))
        except (TypeError, ValueError, AttributeError):
            continue

    kept: list[StagedToolEntry] = []
    dropped: list[tuple[StagedToolEntry, _StagedDropReason]] = []
    surviving_node_ids: list[int] = []

    for entry in session.staged_results:
        if not entry.tool_name.startswith(_ADD_PREFIX):
            kept.append(entry)
            continue

        nid = _entry_node_id(entry)
        if nid is not None and nid in live_ids:
            dropped.append((entry, "live_id_collision"))
            continue

        upstream_ids = _entry_upstream_ids(entry)
        if any(uid not in live_ids for uid in upstream_ids):
            dropped.append((entry, "upstream_missing"))
            continue

        kept.append(entry)
        if nid is not None:
            surviving_node_ids.append(nid)

    session.staged_results = kept
    session.staged_node_ids = surviving_node_ids

    dropped_node_ids = {nid for entry, _ in dropped if (nid := _entry_node_id(entry)) is not None}
    if dropped_node_ids:
        session.plan_completed_ops = [
            op
            for op in session.plan_completed_ops
            if not (op.tool_name.startswith(_ADD_PREFIX) and op.node_id in dropped_node_ids)
        ]

    return kept, dropped


def detect_drift(
    flow: FlowGraph,
    snapshot: GraphSnapshot,
    *,
    agent_staged_node_ids: set[int] | None = None,
) -> DriftDetail | None:
    """Compare ``flow`` to ``snapshot``; return a :class:`DriftDetail` or ``None``.

    Two id-set buckets — populating either is enough to surface a pause:

    * **Missing**: a node that existed at snapshot time has been deleted.
    * **External-added**: a node exists on the live flow that was neither in
      the snapshot nor staged by the agent. The user added it externally
      mid-run and the planner's view of the world is now stale.

    ``agent_staged_node_ids`` is the set of node ids the planner has
    staged this session (passed via
    :attr:`AgentSession.staged_node_ids`). Excluded from the
    external-added bucket so the agent's own work never looks like
    drift to itself. ``mode="stage"`` doesn't actually leak ids into
    the live graph today (the executor refuses live mutation in stage
    mode), but excluding them is defensive against future code paths
    that might.

    Hash-based mutation detection (settings/schema changes) was
    removed — see module docstring. Restoring it is a separate
    workstream.
    """
    staged = agent_staged_node_ids or set()

    live_nodes: dict[int, object] = {}
    for node in flow.nodes:
        try:
            nid = int(node.node_id)
        except (TypeError, ValueError, AttributeError):
            continue
        live_nodes[nid] = node

    snapshot_ids = set(snapshot.node_ids)

    missing = sorted(snapshot_ids - set(live_nodes.keys()))
    external_added = sorted(set(live_nodes.keys()) - snapshot_ids - staged)

    if not (missing or external_added):
        return None

    # Build the node_types map for ids in either bucket: snapshot-time type
    # for missing (live no longer has them), live type for external-added.
    types: dict[int, str] = {}
    for nid in missing:
        snap_type = snapshot.node_types.get(nid)
        if snap_type:
            types[nid] = snap_type
    for nid in external_added:
        live_type = _node_type(live_nodes[nid])
        if live_type:
            types[nid] = live_type

    return DriftDetail(
        missing_node_ids=missing,
        external_added_node_ids=external_added,
        node_types=types,
    )


# Repository delegation — public surface stable across in-memory and disk


def _build_default_repo() -> SessionRepository:
    """Default to the on-disk sidecar repo rooted at the storage helper.

    See ``shared.storage_config.FlowfileStorage.ai_sessions_directory`` for
    the path resolution (Docker → ``user_data_directory / "ai_sessions"``;
    local → ``~/.flowfile/ai_sessions/``). Tests never see this default —
    ``clear_for_tests`` swaps in :class:`InMemorySessionRepository` before
    the first call.
    """
    return DiskSessionRepository(root=storage.ai_sessions_directory)


_REPO: SessionRepository = _build_default_repo()
_REPO_LOCK = threading.Lock()


def set_session_repo(repo: SessionRepository) -> SessionRepository:
    """Swap the active session repository; return the previous one.

    Tests use this to point the module-level surface at a ``tmp_path``-rooted
    :class:`DiskSessionRepository` (integration tests) or at a fresh
    :class:`InMemorySessionRepository` (unit tests). Production never calls
    this — the default is set at import time.
    """
    global _REPO
    with _REPO_LOCK:
        prev = _REPO
        _REPO = repo
    return prev


def get_session_repo() -> SessionRepository:
    """Read the active session repository (cheap)."""
    with _REPO_LOCK:
        return _REPO


def register_session(session: AgentSession) -> str:
    """Store ``session`` under its ``session_id``; return the id.

    Idempotent on the same ``session_id`` — re-registering overwrites.
    Callers that need atomic-upsert semantics can use ``get_session`` first.
    """
    install_flow_moves()
    repo = get_session_repo()
    repo.put(session)
    return session.session_id


def move_flow(old_flow_id: int, new_flow_id: int) -> None:
    """A Save As moved the flow to a new id: its staged changes and agent sessions go with it, so an Accept and a
    follow-up find the flow under the id the browser now sends."""
    diffs = get_diff_repo().move_flow(old_flow_id, new_flow_id)
    moved = get_session_repo().move_flow(old_flow_id, new_flow_id)
    if diffs or moved:
        logger.info("ai: flow %s became %s; moved %d diffs, %d sessions", old_flow_id, new_flow_id, diffs, moved)


def install_flow_moves() -> None:
    """Follow ``flow_rekeyed`` on the event bus. Idempotent, also after ``events._reset_for_tests``."""
    if move_flow not in events._handlers.get("flow_rekeyed", ()):
        events.subscribe("flow_rekeyed", move_flow)


def get_session(session_id: str, *, user_id: int | None = None) -> AgentSession | None:
    """Look up a session, optionally enforcing ``user_id`` ownership.

    When ``user_id`` is provided, returns ``None`` for sessions belonging
    to a different user — the route layer maps that to 404 rather than 403
    so the existence of someone else's session isn't leaked.
    """
    return get_session_repo().get(session_id, user_id=user_id)


def pop_session(session_id: str, *, user_id: int | None = None) -> AgentSession | None:
    """Remove and return a session, optionally enforcing ``user_id`` ownership.

    Idempotent — ``None`` if already popped or if ``user_id`` doesn't match.
    A non-matching ``user_id`` does *not* pop, preventing one user from
    deleting another's session via id-guess.
    """
    return get_session_repo().pop(session_id, user_id=user_id)


def clear_for_tests() -> None:
    """Swap the active repo for a fresh :class:`InMemorySessionRepository`.

    Tests' autouse fixtures call this before/after each case; the swap
    guarantees no test ever writes to (or reads from) the production disk
    sidecar at ``~/.flowfile/ai_sessions/``. After the swap, integration
    tests can point at a ``tmp_path``-rooted disk repo via
    :func:`set_session_repo`.
    """
    set_session_repo(InMemorySessionRepository())


def list_sessions_for_user(user_id: int) -> list[AgentSession]:
    """Return all active sessions belonging to ``user_id``.

    Used by the (future) ``GET /ai/agent/sessions`` route — cheap to
    expose now even though the route doesn't ship yet.
    """
    return get_session_repo().list_for_user(user_id)


def list_archived_sessions(user_id: int, flow_id: int) -> list[AgentSession]:
    """Archived terminal sessions for ``(user_id, flow_id)``.

    In-memory backend always returns ``[]`` (no archive). Disk backend
    returns the FIFO archive entries sorted recent-first. Used by the
    "open recent chats" UI.
    """
    return get_session_repo().list_archived(user_id=user_id, flow_id=flow_id)


__all__ = [
    "AgentSession",
    "CompletedOpEntry",
    "DriftDetail",
    "GraphSnapshot",
    "PlannerOpKind",
    "PlannerStage",
    "PlannerSurface",
    "SamplesMode",
    "SessionStatus",
    "capture_graph_snapshot",
    "clear_for_tests",
    "detect_drift",
    "get_session",
    "get_session_repo",
    "list_archived_sessions",
    "list_sessions_for_user",
    "pop_session",
    "register_session",
    "reset_stage_state",
    "revalidate_staged_results_against_live",
    "set_session_repo",
]


install_flow_moves()
