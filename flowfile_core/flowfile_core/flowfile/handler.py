import os
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path

from flowfile_core.configs.flow_logger import FlowLogger
from flowfile_core.events import publish
from flowfile_core.flowfile.flow_description import adopt_registered_description
from flowfile_core.flowfile.flow_graph import FlowGraph
from flowfile_core.flowfile.manage.io_flowfile import is_working_copy, open_flow
from flowfile_core.flowfile.utils import create_unique_id
from flowfile_core.schemas.schemas import FlowSettings, FlowSettingsResponse
from shared.storage_config import storage


def get_flow_save_location(flow_name: str) -> Path:
    """Gets the initial save location for unnamed / quick-created flow files.

    Persisted under ``~/.flowfile/flows/unnamed_flows`` (not a temp directory)
    so quick-created flows survive auto-cleanup and remain user-accessible.
    """
    if ".yaml" not in flow_name and ".yml" not in flow_name:
        flow_name += ".yaml"
    return storage.unnamed_flows_directory / flow_name


def create_flow_name() -> str:
    """Human-facing default name for a quick-created / unnamed flow. Reads clearly as
    unnamed — matching 'Untitled notebook'/'Untitled dashboard' — with a timestamp so
    multiple unnamed flows stay distinguishable in the 'Unnamed Flows' catalog namespace."""
    return "Untitled flow " + datetime.now().strftime("%Y-%m-%d %H:%M:%S")


def create_unnamed_flow_filename(flow_id: int) -> str:
    """Filesystem-safe YAML filename for an unnamed flow's on-disk file, keeping the
    display name's spaces/colons out of the path. The flow id makes it unique even when
    two flows are created in the same second (registration dedupes on path, not name)."""
    return f"Unnamed_flow_{datetime.now().strftime('%Y%m%d_%H%M%S')}_{flow_id}.yaml"


@dataclass
class FlowfileHandler:
    _flows: dict[int, FlowGraph]
    _user_sessions: dict[int, set[int]]  # Maps user_id -> set of flow_ids

    def __init__(self):
        self._flows = {}
        self._user_sessions = {}
        self._notes_at_open: dict[str, str] = {}

    @property
    def flowfile_flows(self) -> list[FlowGraph]:
        return list(self._flows.values())

    def _register_user_session(self, user_id: int | None, flow_id: int):
        """Register a flow as belonging to a user's session; the flow then knows whose session holds it."""
        if user_id is not None:
            if user_id not in self._user_sessions:
                self._user_sessions[user_id] = set()
            self._user_sessions[user_id].add(flow_id)
            flow = self._flows.get(flow_id)
            if flow is not None:
                flow._session_user_id = user_id

    def _unregister_user_session(self, user_id: int | None, flow_id: int):
        """Remove a flow from a user's session."""
        if user_id is not None and user_id in self._user_sessions:
            self._user_sessions[user_id].discard(flow_id)

    def get_user_flows(self, user_id: int | None) -> list[FlowGraph]:
        """Get all flows belonging to a specific user's session."""
        if user_id is None:
            return self.flowfile_flows
        user_flow_ids = self._user_sessions.get(user_id, set())
        return [f for f in self._flows.values() if f.flow_id in user_flow_ids]

    def user_has_flow(self, user_id: int | None, flow_id: int) -> bool:
        """Check if a user has access to a specific flow."""
        if user_id is None:
            return flow_id in self._flows
        return flow_id in self._user_sessions.get(user_id, set())

    def held_by_another_user(self, flow_id: int, user_id: int | None) -> bool:
        return any(flow_id in flow_ids for uid, flow_ids in self._user_sessions.items() if uid != user_id)

    def __add__(self, other: FlowGraph) -> int:
        self._flows[other.flow_id] = other
        return other.flow_id

    def note_at_open(self, flow_path: Path | str, note: str | None) -> None:
        """Keep what the catalog a flow came from said of it, for the open of ``flow_path`` that follows."""
        key = str(Path(flow_path).resolve())
        if note:
            self._notes_at_open[key] = note
        else:
            self._notes_at_open.pop(key, None)

    def _closed(self, flow: FlowGraph) -> None:
        """A flow left the registry: its results are released and a working copy of it is removed."""
        flow.close_flow()
        path = flow.flow_settings.path if flow.flow_settings else None
        still_open = any(f.flow_settings and f.flow_settings.path == path for f in self._flows.values())
        if is_working_copy(path) and not still_open:
            Path(path).unlink(missing_ok=True)

    def import_flow(self, flow_path: Path | str, user_id: int | None = None, register_session: bool = True) -> int:
        """Load a flow into the registry. ``register_session=False`` loads it into ``_flows`` (still
        passing ``user_id`` to ``open_flow`` for connection resolution) without opening an editor
        session, so project import doesn't auto-open every flow on the canvas.

        The flow keeps the id stored in its file unless another user's session already holds that
        id: then it gets a fresh one, so opening a shared file never replaces (or shares) someone
        else's in-memory flow. Re-opening a file the caller already has open still reloads it in place.

        A flow whose file was never given a description takes the text its catalog registration holds, as part of
        what it opened with, so it does not open as changed.
        """
        if isinstance(flow_path, str):
            flow_path = Path(flow_path)
        imported_flow = open_flow(flow_path, user_id=user_id)
        if adopt_registered_description(imported_flow, imported_flow.flow_settings.path):
            imported_flow.mark_as_saved()
        imported_flow.save_note = self._notes_at_open.pop(str(flow_path.resolve()), None)
        if self.held_by_another_user(imported_flow.flow_id, user_id):
            imported_flow.flow_id = create_unique_id()
            # The setter keeps the per-id logger, which would share the other user's log file.
            imported_flow.flow_logger = FlowLogger(imported_flow.flow_id)
        replaced = self._flows.get(imported_flow.flow_id)
        self._flows[imported_flow.flow_id] = imported_flow
        if replaced is not None:
            replaced.close_flow()
        imported_flow.flow_settings = self.get_flow_info(imported_flow.flow_id)
        # The id is machine-local and a copied file carries the original's; callers re-resolve it by path.
        try:
            imported_flow.flow_settings.source_registration_id = None
        except (AttributeError, ValueError):
            # Legacy .flowfile pickles unpickle a FlowSettings class without the field.
            object.__setattr__(imported_flow.flow_settings, "source_registration_id", None)
        imported_flow.flow_settings.is_running = False
        if register_session:
            self._register_user_session(user_id, imported_flow.flow_id)
        return imported_flow.flow_id

    def register_flow(self, flow_settings: FlowSettings, user_id: int | None = None) -> FlowGraph:
        """Register a flow with the handler and associate it with a user session.

        Raises ``ValueError`` when the id is taken; the existing flow is left alone, since it may
        belong to another user's session.
        """
        if flow_settings.flow_id in self._flows:
            raise ValueError("Flow already registered")
        name = flow_settings.name if flow_settings.name else str(flow_settings.flow_id)
        self._flows[flow_settings.flow_id] = FlowGraph(name=name, flow_settings=flow_settings)
        self._register_user_session(user_id, flow_settings.flow_id)
        return self.get_flow(flow_settings.flow_id)

    def get_flow(self, flow_id: int, user_id: int | None = None) -> FlowGraph | None:
        """Get a flow by ID, optionally checking user access."""
        flow = self._flows.get(flow_id, None)
        if flow is not None and user_id is not None:
            if not self.user_has_flow(user_id, flow_id):
                return None
        return flow

    def delete_flow(self, flow_id: int, user_id: int | None = None):
        """Remove flow from user's session. Flow data remains until all users close it.

        A flow that leaves the registry releases the results its nodes hold (``FlowGraph.close_flow``).
        """
        if user_id is not None:
            if not self.user_has_flow(user_id, flow_id):
                raise Exception(f"Flow {flow_id} not found in user's session")
            self._unregister_user_session(user_id, flow_id)
            flow_still_open = any(flow_id in flows for flows in self._user_sessions.values())
            if not flow_still_open and flow_id in self._flows:
                self._closed(self._flows.pop(flow_id))
                publish("flow_closed", flow_id=flow_id)
        else:
            if flow_id in self._flows:
                self._closed(self._flows.pop(flow_id))
                publish("flow_closed", flow_id=flow_id)

    def evict_flow_by_path(self, flow_path: str) -> int | None:
        """Force-remove a flow (matched by on-disk path) from the registry and ALL user sessions,
        regardless of who has it open. Used by project prune so a deleted flow can't linger as a
        ghost session. Returns the evicted flow_id or None when nothing matched."""
        target_id = next(
            (fid for fid, f in self._flows.items() if f.flow_settings and f.flow_settings.path == flow_path),
            None,
        )
        if target_id is None:
            return None
        self._flows.pop(target_id).close_flow()
        for flow_ids in self._user_sessions.values():
            flow_ids.discard(target_id)
        publish("flow_closed", flow_id=target_id)
        return target_id

    def rekey_flow(self, old_flow_id: int, new_flow_id: int, user_id: int | None = None) -> None:
        """Replace the handler key for a flow (e.g. after Save-As).

        Moves the flow from ``old_flow_id`` to ``new_flow_id`` in the
        internal registry and updates user session mappings.
        """
        flow = self._flows.pop(old_flow_id, None)
        if flow is not None:
            self._flows[new_flow_id] = flow
        if user_id is not None:
            self._unregister_user_session(user_id, old_flow_id)
            self._register_user_session(user_id, new_flow_id)
        if flow is not None:
            # A client following the old id (the change feed) learns where the flow went.
            publish("flow_rekeyed", old_flow_id=old_flow_id, new_flow_id=new_flow_id)

    def save_flow(self, flow_id: int, flow_path: str, user_id: int | None = None):
        flow = self.get_flow(flow_id, user_id)
        if flow:
            flow.save_flow(flow_path)
        else:
            raise Exception("Flow not found or not accessible by user")

    def save_as_flow(
        self,
        flow_id: int,
        new_path: str,
        user_id: int | None = None,
        on_catalog_register: Callable[[str, str, int | None], None] | None = None,
        on_resolve_registration: Callable | None = None,
    ) -> int:
        """Save an existing flow to a new path ("Save As").

        Creates a new flow identity (new flow_id), saves to the new path,
        re-keys the handler registry, and optionally registers with the
        catalog via the provided callbacks.

        Returns:
            The new flow ID.
        """
        flow = self.get_flow(flow_id, user_id)
        if flow is None:
            raise Exception(f"Flow {flow_id} not found or not accessible by user")

        old_flow_id = flow.flow_id
        new_flow_id = create_unique_id()
        old_path = flow.flow_settings.path

        flow.flow_settings.source_registration_id = None
        flow.flow_id = new_flow_id  # propagates to child nodes + settings

        flow.save_flow(flow_path=new_path)
        if is_working_copy(old_path) and not is_working_copy(new_path):
            # The copy is a file of its own now: the catalog's working copy and its note stay behind.
            Path(old_path).unlink(missing_ok=True)
            flow.save_note = None

        self.rekey_flow(old_flow_id, new_flow_id, user_id)

        if on_catalog_register is not None:
            on_catalog_register(new_path, flow.flow_settings.name, user_id)
        if on_resolve_registration is not None:
            on_resolve_registration(flow)

        # Re-save to persist the resolved source_registration_id in YAML
        flow.save_flow(flow_path=new_path)

        return new_flow_id

    def add_flow(
        self, name: str = None, flow_path: str = None, user_id: int | None = None, persist: bool = True
    ) -> int:
        """
        Creates a new flow with a reference to the flow path
        Args:
            name (str): The name of the flow
            flow_path (str): The path to the flow file
            user_id (int): The ID of the user creating the flow
            persist (bool): When False, keep the flow in-memory only and do not write its
                YAML to disk. Used for ephemeral scratch flows so an abandoned blank canvas
                leaves no orphan file; the path is still set, so a later save/run writes it.

        Returns:
            int: The flow id

        """
        next_id = create_unique_id()
        if not name:
            name = create_flow_name()
            # Keep the friendly display name off the filesystem path — derive a safe file name.
            flow_path = flow_path or get_flow_save_location(create_unnamed_flow_filename(next_id))
        elif not flow_path:
            flow_path = get_flow_save_location(name)
        flow_info = FlowSettings(name=name, flow_id=next_id, save_location=str(flow_path), path=str(flow_path))
        flow = self.register_flow(flow_info, user_id=user_id)
        if persist:
            flow.save_flow(flow.flow_settings.path)
        else:
            flow.mark_as_saved()  # clean baseline, no YAML on disk until first save/run
        return next_id

    def get_flow_info(self, flow_id: int) -> FlowSettings:
        flow = self.get_flow(flow_id)
        if not flow:
            raise Exception(f"Flow {flow_id} not found")
        flow_exists = os.path.exists(flow.flow_settings.path)
        last_modified_ts = os.path.getmtime(flow.flow_settings.path) if flow_exists else -1
        flow.flow_settings.modified_on = last_modified_ts
        return flow.flow_settings

    def get_flow_info_with_runtime(self, flow_id: int) -> FlowSettingsResponse:
        """Like ``get_flow_info`` but includes runtime-only state (``has_unsaved_changes``)."""
        flow_settings = self.get_flow_info(flow_id)
        flow = self.get_flow(flow_id)
        try:
            dirty = flow.has_unsaved_changes()
        except Exception:
            # As HistoryManager.has_unsaved_changes does, assume dirty on error so prompts err safe.
            dirty = True
        return FlowSettingsResponse(
            **flow_settings.model_dump(),
            has_unsaved_changes=dirty,
            save_note=getattr(flow, "save_note", None),
            working_copy=is_working_copy(flow_settings.path),
        )

    def get_node(self, flow_id: int, node_id: int):
        flow = self.get_flow(flow_id)
        if not flow:
            raise Exception(f"Flow {flow_id} not found")
        node = flow.get_node(node_id)
        if not node:
            raise Exception(f"Node {node_id} not found in flow {flow_id}")
        return node
