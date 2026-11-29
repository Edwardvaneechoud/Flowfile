"""The catalog tables core shows the kernels of a multi-user server.

A kernel there mounts, read-only and at the path of the catalog tables folder, a folder of its own
(``storage.kernel_tables_folder``) that holds only the tables its owner may read: core fills it with hard links to a
table's files (copies where a link is refused) once the catalog's grant check passed, at the place the table has in
the tables folder, so the path the catalog answers is the one the kernel reads. Each call is a pass over the table
(``show``); what its owner may no longer read, and what no table names any more, is taken out again (``recheck``,
``forget``).
"""

from __future__ import annotations

import contextlib
import logging
import os
import shutil
import threading

from flowfile_core.auth.jwt import active_db_user
from flowfile_core.auth.models import User
from flowfile_core.catalog.access import AccessResolver
from flowfile_core.catalog.services.tables import plain_table_folder, relative_table_path, table_storage_folders
from flowfile_core.database import models as db_models
from flowfile_core.database.connection import get_db_context
from shared.path_utils import below, mirror_folder
from shared.storage_config import is_server_mode, storage

logger = logging.getLogger(__name__)

_DELTA_LOG = "_delta_log"
_LAST_CHECKPOINT = "_last_checkpoint"

_locks: dict[tuple[str, str], threading.Lock] = {}
_locks_guard = threading.Lock()


def _lock(kernel_id: str, relative: str) -> threading.Lock:
    """The lock one kernel's copy of one table is changed under."""
    with _locks_guard:
        return _locks.setdefault((kernel_id, relative), threading.Lock())


def _file_names(folder: str) -> set[str] | None:
    """The names of the regular files in the real folder *folder*; ``None`` when it is missing or no real folder."""
    try:
        if not os.path.isdir(folder) or os.path.islink(folder):
            return None
        with os.scandir(folder) as entries:
            return {entry.name for entry in entries if entry.is_file(follow_symlinks=False)}
    except (FileNotFoundError, NotADirectoryError):
        return None


def _names(folder: str) -> list[str]:
    try:
        return os.listdir(folder)
    except (FileNotFoundError, NotADirectoryError):
        return []


def _remove(path: str) -> None:
    """Remove the file or folder tree at *path*, if anything is there; a link is removed, never followed."""
    if os.path.isdir(path) and not os.path.islink(path):
        shutil.rmtree(path, ignore_errors=True)
    else:
        with contextlib.suppress(FileNotFoundError):
            os.unlink(path)


def _mirror_table(source: str, dest: str) -> None:
    """Mirror the table at *source* into *dest*; a Delta table's data before the commits that name it.

    The log's file names are read first, the data mirrored next, then exactly those log files, so *dest* never holds
    a commit whose files it lacks. ``_last_checkpoint`` is left out, as it may name a checkpoint the copy does not
    hold yet; the reader then lists the log. A log that already holds exactly those names needs no data walk.
    """
    log = os.path.join(source, _DELTA_LOG)
    names = _file_names(log)
    if names is None:
        mirror_folder(source, dest)
        return
    names.discard(_LAST_CHECKPOINT)
    dest_log = os.path.join(dest, _DELTA_LOG)
    if _file_names(dest_log) == names:
        return
    mirror_folder(source, dest, leave_out=(_DELTA_LOG,))
    mirror_folder(log, dest_log, only=names)


def show(kernel_id: str, file_path: str) -> None:
    """Show a kernel of a multi-user server the catalog table stored at *file_path*, after its owner was found to
    read it: the table's files in the kernel's own folder, at the table's place in the tables folder. Then what that
    kernel may no longer read is taken out (``recheck``).

    Nothing off a server, and nothing for a table outside the tables folder (on object storage, registered from
    elsewhere), which a kernel reads as it always did.

    Raises:
        ValueError: The table's folder, or a folder on the way to it, is a link (``plain_table_folder``).
    """
    if not is_server_mode():
        return
    source = plain_table_folder(file_path)
    if source is None:
        return
    relative = os.path.relpath(source, table_storage_folders()[1])
    dest = below(os.fspath(storage.kernel_tables_folder(kernel_id)), relative)
    with _lock(kernel_id, relative):
        _mirror_table(source, dest)
    recheck(kernel_id)


def _owner(db, kernel_id: str) -> User | None:
    """A kernel's owner as the catalog answers the kernel: never an admin; ``None`` when either is gone or disabled."""
    kernel = db.get(db_models.Kernel, kernel_id)
    owner = active_db_user(db, kernel.user_id) if kernel is not None else None
    if owner is None:
        return None
    return User(username=owner.username, id=owner.id, email=owner.email, is_admin=False)


def _drop(kernel_id: str, folder: str, relative: str) -> None:
    with _lock(kernel_id, relative):
        _remove(below(folder, relative))


def _sweep(
    kernel_id: str,
    folder: str,
    relative: str,
    names: list[str],
    tables: dict[str, list[int]],
    parents: set[str],
    readable: set[int] | None,
) -> None:
    """Drop, of the entries *names* of ``<folder>/<relative>``, each table the owner may not read (*readable*, ``None``
    for all) and each entry no table lies at or below."""
    for name in names:
        inner = os.path.join(relative, name) if relative else name
        ids = tables.get(inner)
        if ids is not None:
            if readable is None or any(table_id in readable for table_id in ids):
                continue
            _drop(kernel_id, folder, inner)
        elif inner in parents and os.path.isdir(os.path.join(folder, inner)):
            _sweep(kernel_id, folder, inner, _names(os.path.join(folder, inner)), tables, parents, readable)
        else:
            _drop(kernel_id, folder, inner)


def _recheck(kernel_id: str | None) -> None:
    if kernel_id is not None:
        folders = {kernel_id: os.fspath(storage.kernel_tables_folder(kernel_id))}
    else:
        root = os.fspath(storage.kernel_tables_directory)
        folders = {}
        for name in _names(root):
            try:
                folders[name] = os.fspath(storage.kernel_tables_folder(name))
            except ValueError:
                continue
    # Listed before the rows are read: a table shown since then has its row in what is read.
    shown = {kid: names for kid, folder in folders.items() if (names := _names(folder))}
    if not shown:
        return
    with get_db_context() as db:
        located = (
            db.query(db_models.CatalogTable.id, db_models.CatalogTable.file_path)
            .filter(db_models.CatalogTable.file_path.isnot(None))
            .all()
        )
        storage_folders = table_storage_folders()
        tables: dict[str, list[int]] = {}
        for table_id, file_path in located:
            relative = relative_table_path(file_path, storage_folders)
            if relative is not None:
                tables.setdefault(relative, []).append(table_id)
        parents: set[str] = set()
        for relative in tables:
            head = os.path.dirname(relative)
            while head:
                parents.add(head)
                head = os.path.dirname(head)
        for kid, names in shown.items():
            owner = _owner(db, kid)
            if owner is None:
                for name in names:
                    _drop(kid, folders[kid], name)
                continue
            resolver = AccessResolver(db, owner)
            readable = resolver.accessible_ids("catalog_table") if resolver.restricted else None
            _sweep(kid, folders[kid], "", names, tables, parents, readable)


def recheck(kernel_id: str | None = None) -> None:
    """Take out of one kernel's folder, or of every kernel's when *kernel_id* is ``None``, each table its owner may
    no longer read and each entry no catalog table lies at; a kernel that is gone, or whose owner is gone or
    disabled, keeps nothing. A kernel's folder itself stays, as its container mounts it.

    Called after a show and after a grant, a group membership or a group is removed. Never raises: a failure is
    logged, and the next pass takes out what this one could not.
    """
    try:
        _recheck(kernel_id)
    except Exception:
        logger.warning("Could not check the catalog tables shown to kernels", exc_info=True)


def forget(path) -> None:
    """Take the table stored at *path* out of every kernel's folder, as its storage is deleted. Never raises."""
    try:
        root = os.fspath(storage.kernel_tables_directory)
        relative = relative_table_path(os.fspath(path))
        if relative is None or not os.path.isdir(root):
            return
        for name in _names(root):
            try:
                folder = os.fspath(storage.kernel_tables_folder(name))
            except ValueError:
                continue
            _drop(name, folder, relative)
    except Exception:
        logger.warning("Could not take a deleted catalog table out of the kernels' folders", exc_info=True)
