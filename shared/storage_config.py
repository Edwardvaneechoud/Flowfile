"""
Centralized storage configuration for Flowfile.
This module can be imported by both core and worker without creating dependencies.
"""

import os
import re
from pathlib import Path
from typing import Literal

from shared.path_utils import below

_KERNEL_ID = re.compile(r"^[A-Za-z0-9_.-]+$")
_MOUNT_ESCAPE = re.compile(r"\\([0-7]{3})")

DirectoryOptions = Literal[
    "temp_directory",
    "logs_directory",
    "system_logs_directory",
    "database_directory",
    "cache_directory",
    "flows_directory",
    "user_defined_nodes_directory",
    "global_artifacts_directory",
    "artifact_staging_directory",
    "catalog_tables_directory",
    "catalog_virtual_results_directory",
    "notebooks_directory",
]


def _is_docker_mode() -> bool:
    """Check if running in Docker mode based on FLOWFILE_MODE."""
    return os.environ.get("FLOWFILE_MODE") == "docker"


SERVER_MODES = ("docker", "server")


def is_server_mode() -> bool:
    """A multi-user server: the docker image or a server run by hand (``FLOWFILE_MODE`` docker or server).

    The same reading as flowfile_core's ``is_server_mode``, kept here so the scheduler, which runs without
    flowfile_core, applies the same flow-folder rule as core.
    """
    return os.environ.get("FLOWFILE_MODE") in SERVER_MODES


def kernel_folder(shared: str | os.PathLike, kernel_id: str) -> str:
    """A kernel's own folder in the shared folder *shared*: ``<shared>/kernels/<kernel id>``, every path core hands
    that kernel lies in it.

    A string join, normalised and never resolved, so a Windows host path joins as written. ValueError for an id
    that could name anything but one folder directly inside ``kernels``: empty, ``.``, ``..`` or any character but
    letters, digits, ``_``, ``.`` and ``-``.
    """
    if not isinstance(kernel_id, str) or not _KERNEL_ID.match(kernel_id) or kernel_id in (".", ".."):
        raise ValueError(f"Kernel id {kernel_id!r} does not name a folder of its own")
    return below(os.path.join(os.fspath(shared), "kernels"), kernel_id)


def _mount_points() -> set[str] | None:
    """Every mount point this process sees (Linux, ``/proc/self/mountinfo``); ``None`` where that file is missing."""
    try:
        with open("/proc/self/mountinfo", encoding="utf-8", errors="replace") as lines:
            fields = [line.split(" ") for line in lines]
    except OSError:
        return None
    return {_MOUNT_ESCAPE.sub(lambda match: chr(int(match.group(1), 8)), row[4]) for row in fields if len(row) > 4}


def is_mount_point(path: str | os.PathLike) -> bool:
    """Whether *path* is a mount of its own, a bind of a folder of its parent's filesystem included, which
    ``os.path.ismount`` cannot tell; that is the answer where the process has no mount table to read."""
    points = _mount_points()
    if points is None:
        return os.path.ismount(path)
    return os.path.realpath(path) in points


def kernel_tables_folder(root: str | os.PathLike, kernel_id: str) -> str:
    """The folder of *root* that holds the catalog tables core showed one kernel: ``<root>/<kernel id>``, mounted
    read-only into that kernel at the tables folder's path. ValueError for an id :func:`kernel_folder`
    refuses."""
    if not isinstance(kernel_id, str) or not _KERNEL_ID.match(kernel_id) or kernel_id in (".", ".."):
        raise ValueError(f"Kernel id {kernel_id!r} does not name a folder of its own")
    return below(os.fspath(root), kernel_id)


def owner_folder(shared: str | os.PathLike, user_id: int) -> str:
    """The files a person's kernels keep with ``get_shared_location``: ``<shared>/owners/<user id>``, mounted at
    ``user_files`` in each of their kernels' folders and in no one else's."""
    return os.path.join(os.fspath(shared), "owners", str(int(user_id)))


class FlowfileStorage:
    """Centralized storage manager for Flowfile applications."""

    def __init__(self):
        self._base_dir: Path | None = None
        self._user_data_dir: Path | None = None
        self._ensure_directories()

    @property
    def base_directory(self) -> Path:
        """Get the base Flowfile storage directory (for internal container communication)."""
        if self._base_dir is None:
            if _is_docker_mode():
                base_path = os.environ.get("FLOWFILE_STORAGE_DIR", "/app/internal_storage")
            else:
                base_path = os.environ.get("FLOWFILE_STORAGE_DIR")
                if not base_path:
                    home_dir = Path.home()
                    base_path = home_dir / ".flowfile"

            self._base_dir = Path(base_path)
        return self._base_dir

    @property
    def user_data_directory(self) -> Path:
        """Get the user data directory (completely separate from application code)."""
        if self._user_data_dir is None:
            if _is_docker_mode():
                user_data_path = os.environ.get("FLOWFILE_USER_DATA_DIR", "/data/user")
            else:
                user_data_path = Path.home()

            self._user_data_dir = Path(user_data_path)
        return self._user_data_dir

    @property
    def cache_directory(self) -> Path:
        """Cache directory for worker-core communication (internal)."""
        return self.base_directory / "cache"

    def get_flow_cache_directory(self, flow_id: int) -> Path:
        """Get or create a cache directory for a specific flow (internal)."""
        flow_cache_dir = self.cache_directory / str(flow_id)
        flow_cache_dir.mkdir(parents=True, exist_ok=True)
        return flow_cache_dir

    @property
    def system_logs_directory(self) -> Path:
        """Directory for system logs (internal)."""
        return self.base_directory / "system_logs"

    @property
    def flows_directory(self) -> Path:
        """Directory for flow storage (user-accessible)."""
        if _is_docker_mode():
            return self.user_data_directory / "flows"
        else:
            return self.base_directory / "flows"

    @property
    def unnamed_flows_directory(self) -> Path:
        """Directory for quick-created unnamed flows (persistent, user-accessible)."""
        return self.flows_directory / "unnamed_flows"

    @property
    def python_editor_flows_directory(self) -> Path:
        """Directory for Python-built flows registered via the FlowFrame API."""
        return self.flows_directory / "python_editor_flows"

    def is_scratch_flow_path(self, flow_path: str | None) -> bool:
        """Whether ``flow_path`` is an app-named throwaway flow (quick-create / python editor).

        These files get machine-generated stems ("Unnamed_flow_20260730_181546_493427479"),
        so unlike a path the user chose, the filename is not a usable display name.
        """
        if not flow_path:
            return False
        roots = (
            str(self.unnamed_flows_directory.resolve()) + os.sep,
            str(self.python_editor_flows_directory.resolve()) + os.sep,
        )
        return str(flow_path).startswith(roots)

    @property
    def uploads_directory(self) -> Path:
        """Directory for user uploads (user-accessible)."""
        if _is_docker_mode():
            return self.user_data_directory / "uploads"
        else:
            return self.base_directory / "uploads"

    @property
    def user_defined_nodes_directory(self) -> Path:
        """Directory for user-defined custom nodes (user-accessible)."""
        if _is_docker_mode():
            return self.user_data_directory / "user_defined_nodes"
        else:
            return self.base_directory / "user_defined_nodes"

    @property
    def user_defined_nodes_icons(self) -> Path:
        """Directory for user-defined custom node icon (user-accessible)."""
        return self.user_defined_nodes_directory / "icons"

    @property
    def user_defined_nodes_screenshots(self) -> Path:
        """Parent for per-node publish-prep screenshot folders.

        Deliberately NOT created in ``_ensure_directories`` — created lazily
        where used (only when a user actually uploads a publish screenshot),
        mirroring the ``local_model_directory`` opt-in precedent.
        """
        return self.user_defined_nodes_directory / "screenshots"

    @property
    def outputs_directory(self) -> Path:
        """Directory for user outputs (user-accessible)."""
        if _is_docker_mode():
            return self.user_data_directory / "outputs"
        else:
            return self.base_directory / "outputs"

    @property
    def database_directory(self) -> Path:
        """Directory for local database files (internal)."""
        return self.base_directory / "database"

    @property
    def logs_directory(self) -> Path:
        """Directory for application logs (internal).

        ``TESTING=True`` redirects to a disposable temp subdir so test runs never
        write into — or expire — a developer's real logs (mirrors get_database_url).
        """
        if os.environ.get("TESTING") == "True":
            return self.temp_directory / "test_logs"
        return self.base_directory / "logs"

    @property
    def temp_directory(self) -> Path:
        """Directory for temporary files (internal)."""
        return self.base_directory / "temp"

    @property
    def temp_directory_for_flows(self) -> Path:
        """Directory for temporary files specific to flows (internal)."""
        return self.temp_directory / "flows"

    @property
    def shared_directory(self) -> Path:
        """Directory shared between core, worker, and kernel containers.

        Lives under internal storage so it's on the same volume that
        core and worker already share (flowfile-internal-storage).
        Can be overridden via FLOWFILE_SHARED_DIR environment variable.
        """
        shared_dir = os.environ.get("FLOWFILE_SHARED_DIR")
        if shared_dir:
            return Path(shared_dir)
        return self.temp_directory / "kernel_shared"

    def kernel_directory(self, kernel_id: str) -> Path:
        """The kernel's own folder in :attr:`shared_directory` (:func:`kernel_folder`)."""
        return Path(kernel_folder(self.shared_directory, kernel_id))

    @property
    def global_artifacts_directory(self) -> Path:
        """Directory for permanent storage of global artifacts.

        Must be under the kernel's shared volume so Docker containers can
        access artifact files.  When FLOWFILE_SHARED_DIR is set (e.g. tests),
        that path is used directly; otherwise we default to the same
        ``temp/kernel_shared`` directory that KernelManager mounts.
        """
        shared_dir = os.environ.get("FLOWFILE_SHARED_DIR")
        if shared_dir:
            return Path(shared_dir) / "global_artifacts"
        # Must match KernelManager default shared volume path
        return self.temp_directory / "kernel_shared" / "global_artifacts"

    @property
    def template_data_directory(self) -> Path:
        """Directory for cached template CSV data files."""
        return self.base_directory / "template_data"

    @property
    def local_model_directory(self) -> Path:
        """Directory for the optional on-demand local LLM (llama.cpp binary + GGUF).

        Internal engine artifact kept under ``base_directory`` (``~/.flowfile/
        local_model`` locally). Deliberately NOT created eagerly in
        ``_ensure_directories`` — the local-model manager creates it only when
        the user opts into the install, so users who never want it pay nothing.
        """
        return self.base_directory / "local_model"

    @property
    def ai_sessions_directory(self) -> Path:
        """Directory for disk-persisted AI agent sessions (per-user, sidecar).

        Docker → ``user_data_directory / "ai_sessions"`` so multi-tenant
        deployments keep per-user separation. Local → ``base_directory /
        "ai_sessions"`` (``~/.flowfile/ai_sessions/``) so we don't write into
        the user's HOME root (``Path.home() / "ai_sessions"`` would be
        intrusive — same precedent as the prompt-log path deviation).
        Mirrors the existing ``flows_directory`` / ``outputs_directory``
        resolution shape exactly.
        """
        if _is_docker_mode():
            return self.user_data_directory / "ai_sessions"
        return self.base_directory / "ai_sessions"

    @property
    def catalog_tables_directory(self) -> Path:
        """Directory for materialized catalog table Parquet files."""
        if _is_docker_mode():
            return self.user_data_directory / "catalog_tables"
        return self.base_directory / "catalog_tables"

    @property
    def kernel_tables_directory(self) -> Path:
        """Where core keeps, per kernel of a multi-user server, the catalog tables it showed that kernel.

        Beside the tables folder, so a table's files are shown as hard links; in the kernels' shared folder when
        the tables folder is a mount of its own, where they are copied.
        """
        tables = self.catalog_tables_directory
        if is_mount_point(tables):
            return self.shared_directory / "kernel_tables"
        return tables.parent / "kernel_tables"

    def kernel_tables_folder(self, kernel_id: str) -> Path:
        """One kernel's folder in :attr:`kernel_tables_directory` (:func:`kernel_tables_folder`)."""
        return Path(kernel_tables_folder(self.kernel_tables_directory, kernel_id))

    @property
    def catalog_virtual_results_directory(self) -> Path:
        """Worker-side IPC cache for materialised flow-virtual tables."""
        if _is_docker_mode():
            return self.user_data_directory / "catalog_virtual_results"
        return self.base_directory / "catalog_virtual_results"

    @property
    def notebooks_directory(self) -> Path:
        """Root for catalog notebook content files (the versioned artifact).

        Cells live on disk keyed by ``notebook_uuid``; the DB row holds only
        metadata. The per-owner ``<owner_id>/`` subdir is resolved by the
        notebook store, not here."""
        if _is_docker_mode():
            return self.user_data_directory / "notebooks"
        return self.base_directory / "notebooks"

    @property
    def artifact_staging_directory(self) -> Path:
        """Directory for staging artifact uploads before finalization.

        Must be under the kernel's shared volume so Docker containers can
        write blobs here.  Uses the same resolution logic as
        ``global_artifacts_directory``.
        """
        shared_dir = os.environ.get("FLOWFILE_SHARED_DIR")
        if shared_dir:
            return Path(shared_dir) / "artifact_staging"
        return self.temp_directory / "kernel_shared" / "artifact_staging"

    @property
    def shared_virtual_results_directory(self) -> Path:
        """Kernel-readable IPC cache for materialised virtual tables (views).

        Must be under the kernel's shared volume so Docker kernels can scan
        the files.  Uses the same resolution logic as
        ``artifact_staging_directory``.
        """
        shared_dir = os.environ.get("FLOWFILE_SHARED_DIR")
        if shared_dir:
            return Path(shared_dir) / "catalog_virtual_results"
        return self.temp_directory / "kernel_shared" / "catalog_virtual_results"

    def _ensure_directories(self) -> None:
        """Create all necessary directories if they don't exist."""
        internal_directories = [
            self.cache_directory,
            self.database_directory,
            self.logs_directory,
            self.temp_directory,
            self.system_logs_directory,
            self.temp_directory_for_flows,
            self.shared_directory,
            self.artifact_staging_directory,
            self.shared_virtual_results_directory,
        ]

        user_directories = [
            self.flows_directory,
            self.unnamed_flows_directory,
            self.python_editor_flows_directory,
            self.uploads_directory,
            self.outputs_directory,
            self.user_defined_nodes_directory,
            self.user_defined_nodes_icons,
            self.global_artifacts_directory,
            self.catalog_tables_directory,
            self.catalog_virtual_results_directory,
            self.template_data_directory,
            self.notebooks_directory,
        ]

        for directory in internal_directories + user_directories:
            directory.mkdir(parents=True, exist_ok=True)

    def get_cache_file_path(self, filename: str) -> Path:
        """Get full path for a cache file (internal)."""
        return self.cache_directory / filename

    def get_flow_file_path(self, filename: str) -> Path:
        """Get full path for a flow file (user-accessible)."""
        return self.flows_directory / filename

    def get_upload_file_path(self, filename: str) -> Path:
        """Get full path for an uploaded file (user-accessible)."""
        return self.uploads_directory / filename

    def get_output_file_path(self, filename: str) -> Path:
        """Get full path for an output file (user-accessible)."""
        return self.outputs_directory / filename

    def get_log_file_path(self, filename: str) -> Path:
        """Get full path for an application log file (internal)."""
        return self.logs_directory / filename

    def get_system_log_file_path(self, filename: str) -> Path:
        """Get full path for a system log file (internal)."""
        return self.system_logs_directory / filename

    def get_temp_file_path(self, filename: str) -> Path:
        """Get full path for a temporary file (internal)."""
        return self.temp_directory / filename

    def cleanup_directory(self, directory_option: DirectoryOptions, storage_duration_hours: int = 24) -> None:
        """Clean up any directory of the folder"""
        import shutil
        import time

        if not hasattr(self, directory_option):
            raise Exception(f"Directory does not exist in {self.base_directory}")

        directory = getattr(self, directory_option)
        if not isinstance(directory, Path):
            raise Exception(f"Directory attribute {directory_option} is not a Path object")

        if not directory.exists():
            return

        current_time = time.time()
        cutoff_time = current_time - (storage_duration_hours * 60 * 60)
        shared = self.shared_directory

        for item in directory.iterdir():
            try:
                if item == shared:
                    self._sweep_shared_directory(cutoff_time)
                elif item.stat().st_mtime < cutoff_time:
                    if item.is_file():
                        item.unlink()
                    elif item.is_dir():
                        shutil.rmtree(item)
            except (OSError, FileNotFoundError):
                continue

    def _sweep_shared_directory(self, cutoff_time: float) -> None:
        """Sweep the kernels' shared folder without removing it, nor a kernel's own folder in it.

        A kernel mounts its folder ``kernels/<kernel id>``, and its owner's in ``owners``, which would go stale if
        removed and made again. Kept: stored global artifacts, ``owners``, and in each kernel's folder its
        persisted ``artifacts`` and its ``user_files`` mountpoint (and the folders a core from before a folder per
        kernel kept them in). The staging, view-snapshot and handed-copy folders stay and are swept by entry, as is
        ``node_outputs``; any other entry goes once nothing in it was written since ``cutoff_time``, and so does
        a deleted kernel's folder left aside (``.removed-*``).
        """
        shared = self.shared_directory
        _sweep_inside(
            shared,
            {"global_artifacts", "artifacts", "user_files", "owners", "kernels", "kernel_tables"},
            {"artifact_staging", "catalog_virtual_results", "node_outputs"},
            cutoff_time,
        )
        kernels = shared / "kernels"
        if not kernels.is_dir() or kernels.is_symlink():
            return
        for folder in kernels.iterdir():
            if folder.name.startswith(".removed-"):
                _remove_if_older(folder, cutoff_time)
            elif folder.is_dir() and not folder.is_symlink():
                _sweep_inside(
                    folder,
                    {"artifacts", "user_files"},
                    {"artifact_staging", "catalog_virtual_results", "global_artifacts", "catalog_writes"},
                    cutoff_time,
                )

    def cleanup_directories(self) -> None:
        """Clean up temporary files older than specified hours."""
        self.cleanup_directory("temp_directory", storage_duration_hours=24)
        self.cleanup_directory("cache_directory", storage_duration_hours=1)
        # logs_directory is deliberately absent: run/flow log retention is owned by
        # shared.run_logs.cleanup_old_logs (FLOWFILE_RUN_LOG_RETENTION_DAYS).
        self.cleanup_directory("system_logs_directory", storage_duration_hours=168)


def _last_written(path: Path) -> float:
    """The newest modification time of ``path`` and of everything under it, a link's own."""
    if path.is_symlink() or not path.is_dir():
        return path.lstat().st_mtime
    return max([path.lstat().st_mtime, *(p.lstat().st_mtime for p in path.rglob("*"))])


def _remove_if_older(entry: Path, cutoff_time: float) -> None:
    """Remove *entry* once nothing in it was written since *cutoff_time*; a link is removed, never followed."""
    import shutil

    try:
        if _last_written(entry) < cutoff_time:
            shutil.rmtree(entry) if entry.is_dir() and not entry.is_symlink() else entry.unlink()
    except OSError:
        pass


def _sweep_inside(folder: Path, kept: set[str], by_entry: set[str], cutoff_time: float) -> None:
    """Sweep *folder*, a folder a kernel may write in, without removing it: the entries named in *kept* stay, those
    in *by_entry* stay and lose each entry inside them that is old, and any other old entry goes."""
    for item in folder.iterdir():
        if item.name in kept:
            continue
        if item.name in by_entry and item.is_dir() and not item.is_symlink():
            for entry in item.iterdir():
                _remove_if_older(entry, cutoff_time)
        else:
            _remove_if_older(item, cutoff_time)


storage = FlowfileStorage()


def flow_storage_directories() -> list[Path]:
    """Where a server's flow files live: the flows, uploads and temp flows folders."""
    return [storage.flows_directory, storage.uploads_directory, storage.temp_directory_for_flows]


def _inside_flow_folders(path: Path) -> bool:
    return any(path.is_relative_to(directory.resolve()) for directory in flow_storage_directories())


def may_touch_flow_file(flow_path: Path) -> bool:
    """Whether the catalog may read, run or delete the file a flow registration points at.

    A registration stores whatever path it was given. On a multi-user server the catalog therefore acts
    only on files inside the flows, uploads and temp flows folders, compared on resolved paths so a
    symlink cannot lead out; a desktop's own flows live anywhere on the person's machine and are all
    theirs to touch.
    """
    return not is_server_mode() or _inside_flow_folders(flow_path.resolve())


def require_flow_in_storage(flow_path: Path) -> Path:
    """``flow_path`` resolved, the one path to act on; on a multi-user server it must lie inside the flow folders.

    Every read, run and write of a registered flow's file goes through here, so none reaches past the folders.
    """
    resolved = flow_path.resolve()
    if is_server_mode() and not _inside_flow_folders(resolved):
        raise ValueError("the flow's file is outside the server's flow folders")
    return resolved


def registered_flow_path(flow_path: str) -> str:
    """The path a flow registration stores for ``flow_path``.

    On a multi-user server the resolved path, refused outside the flow folders, so no registration points
    anywhere else; a desktop stores the path as given.
    """
    if not is_server_mode():
        return flow_path
    return str(require_flow_in_storage(Path(flow_path)))


def flow_path_spellings(flow_path: str) -> list[str]:
    """The spellings a registration at ``flow_path`` may be stored under, for a lookup by path.

    A server stores the resolved path, but a row from before that rule holds the path as it was given, so a
    lookup on a server tries both; a desktop compares as given, as it always did.
    """
    if not is_server_mode():
        return [flow_path]
    resolved = str(Path(flow_path).resolve())
    return [flow_path] if resolved == flow_path else [flow_path, resolved]


def flow_file_key(flow_path: str) -> str:
    """One spelling per file, for telling whether two registrations name the same file: the resolved path on a
    server, the path as given on a desktop."""
    return str(Path(flow_path).resolve()) if is_server_mode() else flow_path


def removable_flow_file(flow_path: Path) -> Path | None:
    """The path to remove for a registration at ``flow_path``, or None when a server may not remove it.

    Both the path's own place (a link's location, not only its target) and the file it leads to must lie
    inside the flow folders; the removal then takes this path and no other.
    """
    location = flow_path.parent.resolve() / flow_path.name
    if is_server_mode() and not (_inside_flow_folders(location) and _inside_flow_folders(location.resolve())):
        return None
    return location


# Convenience functions for backward compatibility
def get_cache_directory() -> str:
    """Get cache directory path as string."""
    return str(storage.cache_directory)


def get_temp_directory() -> str:
    """Get temp directory path as string."""
    return str(storage.temp_directory)


def get_flows_directory() -> str:
    """Get flows directory path as string."""
    return str(storage.flows_directory)


def get_uploads_directory() -> str:
    """Get uploads directory path as string."""
    return str(storage.uploads_directory)


def get_outputs_directory() -> str:
    """Get outputs directory path as string."""
    return str(storage.outputs_directory)


def get_logs_directory() -> str:
    """Get application logs directory path as string."""
    return str(storage.logs_directory)


def get_system_logs_directory() -> str:
    """Get system logs directory path as string."""
    return str(storage.system_logs_directory)


def get_shared_directory() -> str:
    """Get shared directory path as string."""
    return str(storage.shared_directory)


def get_global_artifacts_directory() -> str:
    """Get global artifacts directory path as string."""
    return str(storage.global_artifacts_directory)


def get_artifact_staging_directory() -> str:
    """Get artifact staging directory path as string."""
    return str(storage.artifact_staging_directory)


def get_template_data_directory() -> str:
    """Get template data directory path as string."""
    return str(storage.template_data_directory)


def get_database_url() -> str:
    """Resolve the database URL for the Flowfile catalog.

    Priority:
    1. ``FLOWFILE_DATABASE_URL`` env var (full SQLAlchemy URL)
    2. ``FLOWFILE_DB_PATH`` env var (path or full URL)
    3. ``TESTING=True`` env var → temp directory test DB
    4. Default: ``<storage.database_directory>/flowfile_catalog.db``
    """
    custom = os.environ.get("FLOWFILE_DATABASE_URL") or os.environ.get("FLOWFILE_DB_PATH")
    if custom:
        return custom if "://" in custom else f"sqlite:///{custom}"

    if os.environ.get("TESTING") == "True":
        return f"sqlite:///{storage.temp_directory / 'test_flowfile_catalog.db'}"

    return f"sqlite:///{storage.database_directory / 'flowfile_catalog.db'}"


def get_legacy_database_path() -> Path | None:
    """Return the path to the old ``flowfile.db`` if it exists, else ``None``.

    Used only during the one-time data migration from ``flowfile.db`` →
    ``flowfile_catalog.db``. Returns ``None`` when ``FLOWFILE_DATABASE_URL``
    or ``FLOWFILE_DB_PATH`` is set (the user manages the database location).
    """
    if os.environ.get("FLOWFILE_DATABASE_URL") or os.environ.get("FLOWFILE_DB_PATH"):
        return None

    if os.environ.get("TESTING") == "True":
        legacy = storage.temp_directory / "test_flowfile.db"
    else:
        legacy = storage.database_directory / "flowfile.db"

    return legacy if legacy.exists() else None
