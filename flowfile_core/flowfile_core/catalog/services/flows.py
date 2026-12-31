"""Flow registration: register, update, list, enrich, auto-register, namespace seeding."""

from __future__ import annotations

import logging
import os
import uuid
from pathlib import Path
from typing import Any

from flowfile_core.catalog.constants import (
    LOCAL_FLOWS,
    PYTHON_EDITOR_FLOWS,
    ROOT_CATALOG,
    UNNAMED_FLOWS,
)
from flowfile_core.catalog.exceptions import (
    FlowExistsError,
    FlowHasArtifactsError,
    FlowNotFoundError,
    NamespaceNotFoundError,
)
from flowfile_core.catalog.repository import CatalogRepository
from flowfile_core.catalog.serializers import run_cancelled
from flowfile_core.catalog.services.namespaces import NamespaceService, bulk_enrich_artifacts
from flowfile_core.database.models import CatalogNamespace, FlowRegistration
from flowfile_core.flowfile import flow_description
from flowfile_core.schemas.catalog_schema import (
    CatalogTableSummary,
    FlowRegistrationOut,
    GlobalArtifactOut,
)
from flowfile_core.schemas.flow_description import clean_flow_description
from shared.storage_config import may_touch_flow_file, registered_flow_path, removable_flow_file

logger = logging.getLogger(__name__)


# Process-local memo of (registration_id, flow_path) tuples we've already
# warned about. The first sighting of a missing file is genuinely useful (it
# can flag a misconfigured volume mount), but every subsequent /catalog/flows
# request would re-log the same line. Keeping it in-memory means the warning
# resurfaces after a restart, which is the right cadence for an operator.
_warned_missing_paths: set[tuple[int, str]] = set()


def _warn_missing_file_once(flow: FlowRegistration) -> None:
    """Log the missing-file warning at most once per (id, path) per process."""
    key = (flow.id, flow.flow_path or "")
    if key in _warned_missing_paths:
        return
    _warned_missing_paths.add(key)
    logger.warning(
        "Registered flow %s (id=%d) references missing file: %s",
        flow.name,
        flow.id,
        flow.flow_path,
    )


def flow_file_exists(flow: FlowRegistration) -> bool:
    """Whether the registration's file is there to use.

    On a multi-user server a path outside the flow folders answers False whatever is there, so the catalog
    never tells one user whether another file exists on the server.
    """
    if not flow.flow_path or not may_touch_flow_file(Path(flow.flow_path)):
        return False
    exists = os.path.exists(flow.flow_path)
    if not exists:
        _warn_missing_file_once(flow)
    return exists


class FlowRegistrationService:
    """Owns flow registration CRUD, enrichment and auto-registration."""

    def __init__(self, repo: CatalogRepository, namespaces: NamespaceService) -> None:
        self.repo = repo
        self._namespaces = namespaces

    def enrich_flow_registration(self, flow: FlowRegistration, user_id: int) -> FlowRegistrationOut:
        """Attach favourite/follow flags and run stats to a single registration.

        Note: For bulk operations, prefer ``bulk_enrich_flows`` to avoid N+1 queries.
        """
        is_favorite = self.repo.get_favorite(user_id, flow.id) is not None
        is_following = self.repo.get_follow(user_id, flow.id) is not None
        run_count = self.repo.count_run_for_flow(flow.id)
        last_run = self.repo.last_run_for_flow(flow.id)
        artifact_count = self.repo.count_active_artifacts_for_flow(flow.id)
        produced_tables = self.repo.list_tables_for_flow(flow.id)
        read_tables = self.repo.list_read_tables_for_flow(flow.id)
        file_exists = flow_file_exists(flow)
        return FlowRegistrationOut(
            id=flow.id,
            name=flow.name,
            description=flow.description,
            flow_path=flow.flow_path,
            namespace_id=flow.namespace_id,
            owner_id=flow.owner_id,
            created_at=flow.created_at,
            updated_at=flow.updated_at,
            is_favorite=is_favorite,
            is_following=is_following,
            run_count=run_count,
            last_run_at=last_run.started_at if last_run else None,
            last_run_success=last_run.success if last_run else None,
            last_run_cancelled=run_cancelled(last_run),
            file_exists=file_exists,
            is_api_compatible=flow.is_api_compatible,
            artifact_count=artifact_count,
            tables_produced=[
                CatalogTableSummary(id=t.id, name=t.name, namespace_id=t.namespace_id) for t in produced_tables
            ],
            tables_read=[CatalogTableSummary(id=t.id, name=t.name, namespace_id=t.namespace_id) for t in read_tables],
        )

    def bulk_enrich_flows(self, flows: list[FlowRegistration], user_id: int) -> list[FlowRegistrationOut]:
        """Enrich multiple flows with favourites, follows, and run stats in bulk.

        Uses 6 bulk queries instead of 6×N, dramatically improving performance
        when listing many flows.
        """
        if not flows:
            return []

        flow_ids = [f.id for f in flows]
        favorite_ids = self.repo.bulk_get_favorite_flow_ids(user_id, flow_ids)
        follow_ids = self.repo.bulk_get_follow_flow_ids(user_id, flow_ids)
        run_stats = self.repo.bulk_get_run_stats(flow_ids)
        artifact_counts = self.repo.bulk_get_artifact_counts(flow_ids)
        tables_by_flow = self.repo.bulk_get_tables_for_flows(flow_ids)
        read_tables_by_flow = self.repo.bulk_get_read_tables_for_flows(flow_ids)

        result: list[FlowRegistrationOut] = []
        for flow in flows:
            run_count, last_run = run_stats.get(flow.id, (0, None))
            produced = tables_by_flow.get(flow.id, [])
            read = read_tables_by_flow.get(flow.id, [])
            file_exists = flow_file_exists(flow)
            result.append(
                FlowRegistrationOut(
                    id=flow.id,
                    name=flow.name,
                    description=flow.description,
                    flow_path=flow.flow_path,
                    namespace_id=flow.namespace_id,
                    owner_id=flow.owner_id,
                    created_at=flow.created_at,
                    updated_at=flow.updated_at,
                    is_favorite=flow.id in favorite_ids,
                    is_following=flow.id in follow_ids,
                    run_count=run_count,
                    last_run_at=last_run.started_at if last_run else None,
                    last_run_success=last_run.success if last_run else None,
                    last_run_cancelled=run_cancelled(last_run),
                    file_exists=file_exists,
                    is_api_compatible=flow.is_api_compatible,
                    artifact_count=artifact_counts.get(flow.id, 0),
                    tables_produced=[
                        CatalogTableSummary(id=t.id, name=t.name, namespace_id=t.namespace_id) for t in produced
                    ],
                    tables_read=[CatalogTableSummary(id=t.id, name=t.name, namespace_id=t.namespace_id) for t in read],
                )
            )
        return result

    def register_flow(
        self,
        name: str,
        flow_path: str,
        owner_id: int,
        namespace_id: int | None = None,
        description: str | None = None,
        flow_uuid: str | None = None,
        may_write_file: bool = True,
        editor: Any = None,
    ) -> FlowRegistrationOut:
        """Register a new flow in the catalog.

        The row takes the description the flow file holds. A ``description`` given here counts only for a file
        without one, and is then written into it unless ``may_write_file`` is off (the caller may not change the
        file); one that is too long raises ``ValueError``. ``editor`` is who typed it (``describe_flow_file``).

        ``flow_uuid`` lets a flow that already has an identity (a saved flow document, a flow
        brought over from another server) keep it, so its run history stays under one id. It is
        parsed as a uuid (``ValueError`` when malformed) and stored in canonical form; a uuid that
        another registration already holds raises ``FlowExistsError``. Without it a new uuid is
        generated, as before.

        On a multi-user server ``flow_path`` must lie inside the server's flow folders and is stored
        resolved (``ValueError`` otherwise), so no registration points anywhere else.
        """
        flow_path = registered_flow_path(flow_path)
        described = clean_flow_description(description or "")
        if flow_uuid is not None:
            flow_uuid = str(uuid.UUID(flow_uuid))
        if namespace_id is not None:
            namespace = self.repo.get_namespace(namespace_id)
            if namespace is None:
                raise NamespaceNotFoundError(namespace_id=namespace_id)
        if flow_uuid is not None and self.repo.get_flow_by_uuid(flow_uuid) is not None:
            raise FlowExistsError(name, namespace_id)
        in_file = flow_description.file_description(flow_path)
        if described and not in_file and may_write_file:
            flow_description.describe_flow_file(flow_path, described, editor)
        flow = FlowRegistration(
            name=name,
            description=in_file or described or None,
            flow_path=flow_path,
            namespace_id=namespace_id,
            owner_id=owner_id,
        )
        if flow_uuid is not None:
            flow.flow_uuid = flow_uuid
        flow = self.repo.create_flow(flow)
        return self.enrich_flow_registration(flow, owner_id)

    def update_flow(
        self,
        registration_id: int,
        requesting_user_id: int,
        name: str | None = None,
        description: str | None = None,
        namespace_id: int | None = None,
        may_write_file: bool = True,
        editor: Any = None,
    ) -> FlowRegistrationOut:
        """Update a flow registration.

        A ``description`` (``""`` clears it) is written into the flow's file as well, and into the flow where it is
        open, before the row changes. A file that cannot take it, or that the caller may not change
        (``may_write_file`` off), leaves the row alone described, which ``description_in_file`` of the answer says:
        what the file holds replaces the row's text at the flow's next save. Without one the file is not touched.
        ``editor`` is who wrote it (``describe_flow_file``).
        """
        flow = self.repo.get_flow(registration_id)
        if flow is None:
            raise FlowNotFoundError(registration_id=registration_id)
        if description is not None:
            description = clean_flow_description(description)
        name_changed = name is not None and flow.name != name
        ns_changed = namespace_id is not None and flow.namespace_id != namespace_id
        if name_changed or ns_changed:
            # Two same-named flows in one namespace render ambiguously in the
            # catalog picker — same doctrine as registration-time collisions.
            target_name = name if name is not None else flow.name
            target_ns = namespace_id if namespace_id is not None else flow.namespace_id
            if target_ns is not None:
                clash = self.repo.get_flow_by_name(target_name, target_ns)
                if clash is not None and clash.id != registration_id:
                    raise FlowExistsError(target_name, target_ns)
        in_file = None
        if description is not None:
            # File first on purpose: it is the truth, so a row that then fails to commit is put right by the next save.
            in_file = may_write_file and flow_description.describe_flow_file(flow.flow_path, description, editor)
            for row in {flow, *(self.repo.list_flows_by_path(flow.flow_path) if in_file else ())}:
                row.description = description or None
        if name is not None:
            flow.name = name
        if namespace_id is not None:
            flow.namespace_id = namespace_id
        flow = self.repo.update_flow(flow)
        updated = self.enrich_flow_registration(flow, requesting_user_id)
        updated.description_in_file = in_file
        return updated

    def delete_flow(self, registration_id: int, delete_file: bool = False) -> None:
        """Delete a flow and its related favourites/follows.

        When ``delete_file`` is set, also remove the flow file from disk — but
        only once no other registration still points at the same path, and on a
        multi-user server only when it lies inside the server's flow folders: a
        registration stores whatever path it was given, so a file outside them
        is left where it is and the registration alone goes.
        """
        flow = self.repo.get_flow(registration_id)
        if flow is None:
            raise FlowNotFoundError(registration_id=registration_id)

        artifact_count = self.repo.count_active_artifacts_for_flow(registration_id)
        if artifact_count > 0:
            raise FlowHasArtifactsError(registration_id, artifact_count)

        flow_path = flow.flow_path
        self.repo.delete_flow(registration_id)

        if delete_file and flow_path and self.repo.count_flows_by_path(flow_path) == 0:
            target = removable_flow_file(Path(flow_path))
            if target is None:
                logger.warning(
                    "Registered flow %s (id=%d) removed from the catalog; its file %s is outside the server's "
                    "flow folders and was left in place",
                    flow.name,
                    registration_id,
                    flow_path,
                )
            else:
                try:
                    os.remove(target)
                except FileNotFoundError:
                    pass
                except OSError:
                    logger.warning("Failed to delete flow file %s", flow_path, exc_info=True)

    def get_flow(self, registration_id: int, user_id: int) -> FlowRegistrationOut:
        """Get an enriched flow registration."""
        flow = self.repo.get_flow(registration_id)
        if flow is None:
            raise FlowNotFoundError(registration_id=registration_id)
        return self.enrich_flow_registration(flow, user_id)

    def list_flows(self, user_id: int, namespace_id: int | None = None) -> list[FlowRegistrationOut]:
        """List flows, optionally filtered by namespace, enriched with user context."""
        flows = self.repo.list_flows(namespace_id=namespace_id)
        return self.bulk_enrich_flows(flows, user_id)

    def list_artifacts_for_flow(self, registration_id: int) -> list[GlobalArtifactOut]:
        """List all active artifacts produced by a registered flow."""
        flow = self.repo.get_flow(registration_id)
        if flow is None:
            raise FlowNotFoundError(registration_id=registration_id)
        artifacts = self.repo.list_artifacts_for_flow(registration_id)
        return bulk_enrich_artifacts(artifacts)

    def ensure_root_catalog(self, owner_id: int) -> CatalogNamespace | None:
        """Return the ``General`` root namespace, re-creating it if it has gone missing.

        A missing root used to turn auto-registration into a silent no-op: the flow
        existed on disk with no catalog row while downstream code assumed one, and the
        damage depended on which code path had wiped the seed. Healing here is
        idempotent and is the only safe option — the callers that need a registration
        run mid-flow-run and inside project import, where raising is not allowed.
        """
        general = self.repo.get_namespace_by_name(ROOT_CATALOG.name, parent_id=None)
        if general is not None:
            return general
        logger.warning("Catalog root namespace '%s' was missing; re-creating it", ROOT_CATALOG.name)
        return self.repo.create_namespace(
            CatalogNamespace(
                name=ROOT_CATALOG.name,
                parent_id=None,
                level=0,
                description=ROOT_CATALOG.description,
                owner_id=owner_id,
                is_public=True,
            )
        )

    def _ensure_general_child(self, name: str, description: str) -> CatalogNamespace | None:
        """Ensure 'General > {name}' namespace exists, creating it if needed."""
        general = self.repo.get_namespace_by_name(ROOT_CATALOG.name, parent_id=None)
        if general is None:
            logger.info(f"Cannot ensure '{name}' namespace: parent '{ROOT_CATALOG.name}' not found")
            return None
        existing = self.repo.get_namespace_by_name(name, parent_id=general.id)
        if existing is not None:
            return existing
        namespace = CatalogNamespace(
            name=name,
            parent_id=general.id,
            level=1,
            description=description,
            owner_id=general.owner_id,
            # App-managed containers are public like their seeded siblings in
            # init_db: without this a lazily-created schema (Python Editor) is
            # invisible to every user but General's owner in multi-user mode.
            is_public=True,
        )
        return self.repo.create_namespace(namespace)

    def ensure_unnamed_flows_namespace(self) -> CatalogNamespace | None:
        return self._ensure_general_child(UNNAMED_FLOWS.name, UNNAMED_FLOWS.description)

    def ensure_local_flows_namespace(self) -> CatalogNamespace | None:
        return self._ensure_general_child(LOCAL_FLOWS.name, LOCAL_FLOWS.description)

    def ensure_python_editor_flows_namespace(self) -> CatalogNamespace | None:
        return self._ensure_general_child(PYTHON_EDITOR_FLOWS.name, PYTHON_EDITOR_FLOWS.description)

    def resolve_registration_id(self, flow_path: str) -> int | None:
        """Look up the registration ID for a flow by its file path."""
        reg = self.repo.get_flow_by_path(flow_path)
        return reg.id if reg else None
