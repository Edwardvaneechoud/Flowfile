"""What each of this machine's schemas means for a flow saved into it: ``GET /catalog/save-places``.

Core says one thing itself: while the person's open project leaves the General catalog out, a flow saved in one of
General's schemas is in none of the project's versions (``GENERAL_LEFT_OUT``). A server's extension may say more
through its ``save_places(user, schemas)`` hook (``shared/server_extension.py``): it gets every schema the person may
write and answers entries that replace core's own for the same schema. The answer is sparse: a schema with nothing to
say is not in it.
"""

from __future__ import annotations

import logging

from pydantic import ValidationError
from sqlalchemy.orm import Session

from flowfile_core.catalog import table_sources
from flowfile_core.catalog.access import AccessResolver
from flowfile_core.catalog.constants import ROOT_CATALOG, SYSTEM_SCHEMA_NAMES
from flowfile_core.database.models import CatalogNamespace
from flowfile_core.project import project_sync
from flowfile_core.project.manifest import tracks_general_flows
from flowfile_core.project.models import ActiveProject
from flowfile_core.schemas.catalog_schema import SavePlace
from shared import server_extension

logger = logging.getLogger(__name__)

HOOK = "save_places"

GENERAL_LEFT_OUT = (
    "Flows saved in General are not part of the project {project}. A flow saved here is in none of its versions. "
    "Save it in one of your own schemas to add it to the project."
)


def for_user(db: Session, user, access: AccessResolver | None) -> list[SavePlace]:
    """The places of every schema ``user`` may write, core's own entries merged with the extension's.

    ``[]`` while this machine's own catalog is not offered for saving work (a remote catalog is of record), and
    ``[]`` with no project open and no extension that answers the hook, without reading a schema.
    """
    if not table_sources.local_catalog_offered():
        return []
    project = project_sync.get_active_project(user.id)
    if project is None and not server_extension.defines(HOOK):
        return []
    rows = schemas(db, access, project)
    own = _own_places(rows, project)
    answered = server_extension.call(HOOK, user, rows, default=None)
    return _merge(own, answered, [row["namespace_id"] for row in rows])


def schemas(db: Session, access: AccessResolver | None, project: ActiveProject | None) -> list[dict]:
    """``{"namespace_id", "catalog", "schema", "in_project"}`` for each of this machine's schemas ``access`` may write
    (every schema when ``access`` is ``None`` or unrestricted).

    Left out: the schemas the application keeps under General (``SYSTEM_SCHEMA_NAMES``) and the schemas of a
    catalog another catalog keeps. ``in_project`` is ``None`` with no project open, ``False`` for General's schemas
    while the project leaves General out, else ``True``. Ordered by catalog, then schema, as the tree draws them.
    """
    catalogs = {
        row.id: row
        for row in db.query(CatalogNamespace).filter(CatalogNamespace.level == 0, CatalogNamespace.parent_id.is_(None))
    }
    writable = access.writable_namespace_ids() if access is not None and access.restricted else None
    tracks_general = True if project is None else tracks_general_flows(project.root)
    rows = []
    for ns in db.query(CatalogNamespace).filter(CatalogNamespace.level == 1).order_by(CatalogNamespace.name):
        catalog = catalogs.get(ns.parent_id)
        if catalog is None or catalog.kept_elsewhere or ns.kept_elsewhere:
            continue
        in_general = catalog.name == ROOT_CATALOG.name
        if in_general and ns.name in SYSTEM_SCHEMA_NAMES:
            continue
        if writable is not None and ns.id not in writable:
            continue
        in_project = None if project is None else not (in_general and not tracks_general)
        rows.append({"namespace_id": ns.id, "catalog": catalog.name, "schema": ns.name, "in_project": in_project})
    rows.sort(key=lambda row: (row["catalog"].casefold(), row["schema"].casefold()))
    return rows


def _own_places(rows: list[dict], project: ActiveProject | None) -> list[SavePlace]:
    if project is None:
        return []
    note = GENERAL_LEFT_OUT.format(project=project.name)
    return [SavePlace(namespace_id=row["namespace_id"], note=note) for row in rows if row["in_project"] is False]


def _merge(own: list[SavePlace], answered: list[dict] | None, ids: list[int]) -> list[SavePlace]:
    """``own`` with each of the extension's entries in place of core's for the same schema, in ``ids`` order.

    An entry replaces core's whole: its fields are not merged with core's. An entry for a schema not in ``ids``, or
    one that is no place, is dropped; keys a place does not have are ignored. An answer that is no list is left out
    whole, so the route answers core's own.
    """
    places = {place.namespace_id: place for place in own}
    known = set(ids)
    if answered is not None and not isinstance(answered, list):
        logger.warning("The server extension's %s answered no list (%s); it is left out", HOOK, type(answered).__name__)
        answered = None
    for entry in answered or []:
        try:
            place = SavePlace.model_validate(entry)
        except ValidationError:
            logger.warning("The server extension's %s answered an entry that is no place; it is left out", HOOK)
            continue
        if place.namespace_id in known:
            places[place.namespace_id] = place
    return [places[i] for i in ids if i in places]
