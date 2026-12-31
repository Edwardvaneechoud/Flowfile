"""Keeps a flow's description the same in its file and in the catalog.

The flow file is the truth and the catalog row's description a copy of it. ``None`` in the file means the
description was never set, so older text of the row is adopted; ``""`` means it was cleared on purpose, so the row is
cleared too. A row holds text or ``NULL``.

- A save adopts, then writes the file, then copies to the row (``adopt_registered_description``,
  ``mirror_description``, both called by ``FlowGraph.save_flow``). Opening a flow in the designer adopts too.
- A new row reads the file (``file_description``, in ``FlowRegistrationService.register_flow`` and
  ``CatalogService.auto_register_flow``).
- An edit in the catalog goes the other way (``describe_flow_file``): into the file, and into the flow where it is
  open, without writing the open flow's unsaved changes.

On a multi-user server anyone may register a path a second time, so only the file's first registration, the one a save
asks for, speaks for it: its text is adopted, and by a person who may see it only, and who manages it may write the
file and changes the sessions of the others who do.

The catalog side of a save or an open is best effort: a failure is logged and never breaks either.
"""

import json
import logging
import os
import shutil
import tempfile
import threading
from contextlib import ExitStack
from pathlib import Path
from typing import TYPE_CHECKING, Any

import yaml
from sqlalchemy.orm import Session

from flowfile_core.auth import sharing
from flowfile_core.database.connection import get_db_context
from flowfile_core.database.models import FlowRegistration, User
from flowfile_core.fileExplorer.funcs import local_filesystem_roots
from flowfile_core.schemas.flow_description import MAX_DESCRIPTION_LENGTH
from shared.flow_merge.conflict import is_conflicted
from shared.path_utils import contained_path
from shared.storage_config import flow_storage_directories, is_server_mode, require_flow_in_storage

if TYPE_CHECKING:
    from flowfile_core.flowfile.flow_graph import FlowGraph

logger = logging.getLogger(__name__)

_LOADER = getattr(yaml, "CSafeLoader", yaml.SafeLoader)
_FORMATS = (".yaml", ".yml", ".json")
_file_lock = threading.Lock()


def _flow_file(flow_path: str) -> Path:
    """The resolved flow file at ``flow_path``, by the rule of ``require_flow_in_storage`` (``ValueError``).

    It comes out of ``contained_path``, as a saved flow's path does: on a server from one of the flow folders, else
    from one of the machine's own drives. CodeQL knows that check, and not the one ``require_flow_in_storage`` makes.
    """
    resolved = require_flow_in_storage(Path(flow_path))
    for folder in flow_storage_directories() if is_server_mode() else local_filesystem_roots():
        if (contained := contained_path(folder, resolved)) is not None:
            return Path(contained)
    raise ValueError("the flow's file is on none of this machine's drives")


def _read_document(path: Path) -> dict | None:
    """The flow document in ``path``, or ``None`` when it is no flow document whose settings can be read."""
    if path.suffix.lower() not in _FORMATS or not path.is_file():
        return None
    text = path.read_text(encoding="utf-8")
    data = json.loads(text) if path.suffix.lower() == ".json" else yaml.load(text, Loader=_LOADER)
    if not isinstance(data, dict) or is_conflicted(data) or not isinstance(data.get("flowfile_settings"), dict):
        return None
    return data


def document_description(document: dict | None) -> str | None:
    """The description a flow document holds, cut at the longest one that may be stored; ``None`` when it holds none
    or something that is not text."""
    settings = (document or {}).get("flowfile_settings")
    description = settings.get("description") if isinstance(settings, dict) else None
    return description[:MAX_DESCRIPTION_LENGTH] if isinstance(description, str) else None


def file_description(flow_path: str | None) -> str | None:
    """The description saved in the flow file at ``flow_path``.

    ``None`` when it was never set, and for a file that is missing, unreadable, a legacy ``.flowfile`` or, on a
    multi-user server, outside the flow folders.
    """
    if not flow_path:
        return None
    try:
        return document_description(_read_document(_flow_file(flow_path)))
    except Exception:
        logger.info("Could not read the description in flow file '%s'", flow_path, exc_info=True)
        return None


def _replace_text(path: Path, text: str) -> None:
    """Write ``text`` beside ``path`` and move it into place, keeping the file's permissions."""
    fd, name = tempfile.mkstemp(dir=str(path.parent), prefix=f".{path.name}.", suffix=".tmp")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            f.write(text)
        shutil.copymode(path, name)
        os.replace(name, path)
    except BaseException:
        Path(name).unlink(missing_ok=True)
        raise


def _write_file_description(flow_path: str, description: str) -> bool:
    """Set the description in the flow file, everything else in it as it was; whether the file now holds it."""
    from flowfile_core.flowfile.flow_graph.persistence import flow_document_text

    try:
        path = _flow_file(flow_path)
        with _file_lock:
            document = _read_document(path)
            if document is None:
                return False
            if document["flowfile_settings"].get("description") == description:
                return True
            if not os.access(path, os.W_OK):
                logger.info("Flow file '%s' is read-only; its description stays as it is", flow_path)
                return False
            document["flowfile_settings"]["description"] = description
            _replace_text(path, flow_document_text(document, path.suffix))
            return True
    except Exception:
        logger.warning("Could not write the description into flow file '%s'", flow_path, exc_info=True)
        return False


def _follows(db: Session, flow: "FlowGraph", editor: Any, first: FlowRegistration | None) -> bool:
    """Whether ``editor``'s description of the file may change this open flow: it is their own session, or its person
    manages the file's ``first`` registration as they do."""
    person_id = flow._session_user_id
    if person_id is None or person_id == getattr(editor, "id", None):
        return True
    person = db.get(User, person_id) if first is not None else None
    return person is not None and sharing.can_manage(db, person, "flow", first.id, first.owner_id)


def _open_flows_at(flow_path: str, editor: Any) -> list["FlowGraph"]:
    """The flows open in an editor session whose file is ``flow_path`` and that ``editor`` may describe, in the order
    their locks are taken."""
    from flowfile_core import flow_file_handler
    from flowfile_core.catalog.repository import SQLAlchemyCatalogRepository

    target = os.path.realpath(flow_path)
    flows = []
    for flow in flow_file_handler.flowfile_flows:
        own_path = flow.flow_settings.path or flow.flow_settings.save_location
        if own_path and os.path.realpath(own_path) == target:
            flows.append(flow)
    if flows and editor is not None and sharing.sharing_enabled():
        with get_db_context() as db:
            first = next(iter(SQLAlchemyCatalogRepository(db).list_flows_by_path(flow_path)), None)
            flows = [flow for flow in flows if _follows(db, flow, editor, first)]
    return sorted(flows, key=lambda flow: flow.flow_id)


def describe_flow_file(flow_path: str, description: str, editor: Any = None) -> bool:
    """Write a description given in the catalog into the flow's file, and into the flow where it is open.

    The open flow's edit lock is held around both, so a save of it either finishes first or writes the new text; its
    unsaved changes are neither written nor lost. When the file cannot take the text (missing, read-only, a legacy
    ``.flowfile``) the open flow still does, as a change left to save. On a multi-user server ``editor`` is the person
    who wrote it, and a session of somebody who does not manage the flow keeps its own text. Returns whether the file
    holds the text.
    """
    flows = _open_flows_at(flow_path, editor)
    with ExitStack() as locks:
        for flow in flows:
            locks.enter_context(flow.edit_lock())
        written = _write_file_description(flow_path, description)
        for flow in flows:
            flow.take_catalog_description(description, in_file=written)
            if written:
                flow._description_path = os.path.realpath(flow_path)
    return written


def _rows(db: Session, flow: "FlowGraph", flow_path: str) -> list[FlowRegistration]:
    """The registrations of this very file, the flow's own first; its registration id counts only when it owns it."""
    from flowfile_core.catalog.repository import SQLAlchemyCatalogRepository

    repo = SQLAlchemyCatalogRepository(db)
    rows = repo.list_flows_by_path(flow_path)
    own_id = getattr(flow.flow_settings, "source_registration_id", None)
    if own_id and own_id not in {row.id for row in rows} and flow._owns_registration(repo, own_id, flow_path):
        rows.append(repo.get_flow(own_id))
    return sorted(rows, key=lambda row: (row.id != own_id, row.id))


def _adoptable(db: Session, flow: "FlowGraph", flow_path: str) -> list[FlowRegistration]:
    """The registrations whose text a flow without a description may take: on a multi-user server only the file's
    first one, and only while the person the flow is open for may see it."""
    rows = _rows(db, flow, flow_path)
    if not sharing.sharing_enabled():
        return rows
    first = min(rows, key=lambda row: row.id, default=None)
    person = flow._session_user_id if flow._session_user_id is not None else flow._owner_user_id
    return [first] if first is not None and sharing.user_id_can_use(db, person, "flow", first.id) else []


def adopt_registered_description(flow: "FlowGraph", flow_path: str) -> bool:
    """Give a flow whose description was never set the text its registration holds; whether it took any.

    A flow that held a description for this very file (``_description_path``) and holds ``None`` now had it undone or
    taken away by a merge: that ``None`` is its own and is copied to the row, not filled from it again.
    """
    file = os.path.realpath(flow_path)
    if getattr(flow.flow_settings, "description", None) is not None:
        flow._description_path = file
        return False
    if flow._description_path == file:
        return False
    try:
        with get_db_context() as db:
            text = next((row.description for row in _adoptable(db, flow, flow_path) if row.description), None)
        if text is None:
            return False
        flow.flow_settings.description = text
    except Exception:
        logger.warning("Could not take the catalog description of flow '%s'", flow_path, exc_info=True)
        return False
    flow._description_path = file
    return True


def mirror_description(flow: "FlowGraph", flow_path: str) -> None:
    """Copy a just-saved flow's description to every registration of its file. A flow that never held one says nothing
    of what a registration holds."""
    description = getattr(flow.flow_settings, "description", None)
    if description is None and flow._description_path != os.path.realpath(flow_path):
        return
    try:
        with get_db_context() as db:
            _copy_to(db, _rows(db, flow, flow_path), description)
        if description is None:
            flow._description_path = None
    except Exception:
        logger.warning("Could not copy the description of flow '%s' to the catalog", flow_path, exc_info=True)


def mirror_file_description(flow_path: str, earlier: str | None) -> None:
    """Copy the description of a file that was replaced as a whole (an open from a hub) to its registrations.

    ``earlier`` is what the file said before: without any, a replacement that says nothing leaves the row's older
    text to be adopted when the flow is opened.
    """
    from flowfile_core.catalog.repository import SQLAlchemyCatalogRepository

    description = file_description(flow_path)
    if description is None and earlier is None:
        return
    try:
        with get_db_context() as db:
            _copy_to(db, SQLAlchemyCatalogRepository(db).list_flows_by_path(flow_path), description)
    except Exception:
        logger.warning("Could not copy the description in '%s' to the catalog", flow_path, exc_info=True)


def _copy_to(db: Session, rows: list[FlowRegistration], description: str | None) -> None:
    text = (description or "")[:MAX_DESCRIPTION_LENGTH] or None
    changed = [row for row in rows if (row.description or None) != text]
    for row in changed:
        row.description = text
    if changed:
        db.commit()
