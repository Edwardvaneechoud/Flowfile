"""Business-logic layer for the Catalog system.

``CatalogService`` encapsulates all domain rules (validation, authorisation,
enrichment) and delegates persistence to a ``CatalogRepository``.  It never
raises ``HTTPException`` — only domain-specific exceptions from
``catalog.exceptions``.
"""

from __future__ import annotations

import functools
import logging
import os
import threading
from contextlib import nullcontext
from datetime import datetime
from pathlib import Path
from typing import TYPE_CHECKING, Literal

import polars as pl
from sqlalchemy.orm.exc import ObjectDeletedError

from flowfile_core.catalog.constants import (
    DEFAULT_PREVIEW_LIMIT,
    DEFAULT_SCHEMA,
    DEFAULT_SQL_MAX_ROWS,
    LOCAL_FLOWS,
    PYTHON_EDITOR_FLOWS,
    ROOT_CATALOG,
    UNNAMED_FLOWS,
)
from flowfile_core.catalog.exceptions import (
    CdcCursorNotFoundError,
    DashboardNotFoundError,
    FlowHasArtifactsError,
    FlowNotFoundError,
    NamespaceNotFoundError,
    NotAuthorizedError,
    NotebookNotFoundError,
    TableExistsError,
    TableLocationTakenError,
    TableNotFoundError,
    VisualizationNotFoundError,
)
from flowfile_core.catalog.repository import CatalogRepository

if TYPE_CHECKING:
    from flowfile_core.catalog.access import AccessResolver
    from flowfile_core.catalog.storage_backend import CatalogStorageTarget
    from flowfile_core.flowfile.execution.protocol import ComputeBackend
from flowfile_core.catalog.serializers import (
    VizEnrichment,
    format_pyarrow_preview,
)
from flowfile_core.catalog.services.engagement import FlowEngagementService
from flowfile_core.catalog.services.external_catalogs import ExternalCatalogService, refuse_kept_elsewhere
from flowfile_core.catalog.services.flows import FlowRegistrationService
from flowfile_core.catalog.services.namespaces import STORAGE_UNSET, NamespaceService
from flowfile_core.catalog.services.notebooks import NotebookService
from flowfile_core.catalog.services.previews import TablePreviewService
from flowfile_core.catalog.services.runs import FlowRunService
from flowfile_core.catalog.services.schedules import ScheduleService
from flowfile_core.catalog.services.sql import SqlService
from flowfile_core.catalog.services.stats import StatsService
from flowfile_core.catalog.services.tables import (
    _KEEP_SCD2,
    KEEP_PREDICTION,
    CatalogMaterializationResult,
    TableService,
)
from flowfile_core.catalog.services.virtual_tables import _UNSET as _VERSIONS_UNSET
from flowfile_core.catalog.services.virtual_tables import VirtualTableService, stored_table_scan
from flowfile_core.catalog.services.visualizations import VisualizationService
from flowfile_core.catalog.table_sources import remote_of, table_row

# Re-exported under the underscore names external callers and tests still use.
from flowfile_core.catalog.text_utils import hash_source_versions as _hash_source_versions  # noqa: F401
from flowfile_core.catalog.text_utils import is_table_reference as _is_table_reference  # noqa: F401
from flowfile_core.catalog.text_utils import parse_delta_history as _parse_delta_history  # noqa: F401
from flowfile_core.catalog.text_utils import rewrite_qualified_references as _rewrite_qualified_references  # noqa: F401
from flowfile_core.catalog.validators import (
    format_full_name,
    reject_dot_in_name,
    validate_thumbnail,
    validate_viz_source,
)
from flowfile_core.configs.flow_logger import NodeLogger
from flowfile_core.database import models as db_models
from flowfile_core.database.models import (
    CatalogNamespace,
    CatalogTable,
    CatalogVisualization,
    FlowFavorite,
    FlowFollow,
    FlowRegistration,
    FlowRun,
    FlowSchedule,
    RunType,
    TableFavorite,
)

# Sub-services call these as _service_module.trigger_*, so tests that patch this module reach them.
from flowfile_core.flowfile import flow_description
from flowfile_core.flowfile.flow_data_engine.subprocess_operations.subprocess_operations import (  # noqa: F401
    trigger_catalog_materialize,
    trigger_resolve_virtual_table,
    trigger_sql_query,
    trigger_visualize_column_stats,
    trigger_visualize_fields,
    trigger_visualize_query,
)
from flowfile_core.schemas.catalog_schema import (
    ActiveFlowRun,
    CatalogStats,
    CatalogTableEditsRequest,
    CatalogTableEditsResponse,
    CatalogTableKeyColumnResponse,
    CatalogTableMaterializeResult,
    CatalogTableOut,
    CatalogTablePreview,
    CatalogTableRestoreResponse,
    CdcCursorCommitRequest,
    CdcCursorOut,
    CdcStatusOut,
    ColumnStatsResponse,
    DashboardChartPruneOut,
    DashboardCreate,
    DashboardOut,
    DashboardUpdate,
    DeltaTableHistory,
    ExternalCatalogCreate,
    ExternalCatalogSyncResult,
    ExternalCatalogTest,
    ExternalCatalogTestResult,
    ExternalCatalogUpdate,
    ExternalTableDetail,
    ExternalTableList,
    FlowRegistrationOut,
    FlowRunDetail,
    FlowRunOut,
    FlowScheduleOut,
    GlobalArtifactOut,
    NamespaceOut,
    NamespaceTree,
    NotebookCreate,
    NotebookOut,
    NotebookSummaryOut,
    NotebookUpdate,
    OptimizeTableResponse,
    PaginatedFlowRuns,
    SqlQueryResult,
    VacuumTableResponse,
    VisualizationComputeResponse,
    VisualizationCreate,
    VisualizationFieldsResponse,
    VisualizationOut,
    VisualizationUpdate,
    VizSourceDescriptor,
)
from flowfile_core.schemas.flow_description import clean_flow_description
from flowfile_core.schemas.sharing_schema import AccessInfo
from shared.storage_config import registered_flow_path, storage

logger = logging.getLogger(__name__)

_TABLE_LOCATIONS = threading.Lock()


def _one_location_at_a_time(method):
    """Run *method* under one lock per core process when its caller names the table location
    (``location_from_caller``), so no second caller checks a location between the first one's check and its write."""

    @functools.wraps(method)
    def locked(self, *args, location_from_caller: bool = False, **kwargs):
        with _TABLE_LOCATIONS if location_from_caller else nullcontext():
            return method(self, *args, location_from_caller=location_from_caller, **kwargs)

    return locked


viz_logger = logger.getChild("viz")

_OWNER_ACCESS = AccessInfo(is_owner=True, access_level="owner")

FLOW_NEEDS_A_SCHEMA = "{catalog} is a catalog. A flow goes into one of its schemas."
"""The refusal of a catalog as a flow's new place: a flow is always filed in a schema."""


# polars-gw workflow that returns rows un-aggregated (raw select-all).
_GW_RAW_SELECT_ALL_PAYLOAD: dict = {"workflow": [{"type": "view", "query": [{"op": "raw", "fields": ["*"]}]}]}


class CatalogService:
    """Coordinates all catalog business logic.

    Parameters
    ----------
    repo:
        Any object satisfying the ``CatalogRepository`` protocol.
    """

    # Re-exported on the class so tests can reference ``CatalogService.CatalogMaterializationResult``.
    CatalogMaterializationResult = CatalogMaterializationResult

    # Re-exported so tests can call CatalogService._compute_laziness_blockers(flow_path) directly.
    _compute_laziness_blockers = staticmethod(TableService._compute_laziness_blockers)

    def __init__(self, repo: CatalogRepository, access: AccessResolver | None = None) -> None:
        self.repo = repo
        # None (internal callers, electron mode, tests) is unrestricted; routes/catalog.py sets one per request.
        self.access = access
        self._namespaces = NamespaceService(repo)
        self._external = ExternalCatalogService(repo)
        self._flows = FlowRegistrationService(repo, self._namespaces)
        self._runs = FlowRunService(repo, access=access)
        self._engagement = FlowEngagementService(repo, self._flows)
        self._schedules = ScheduleService(repo, self._runs, self._namespaces)
        self._tables = TableService(repo, self._namespaces, self._flows, self._schedules, access=access)

        # SqlService and VirtualTableService use each other, so they are bound after construction.
        self._sql = SqlService(repo, self._flows)
        self._virtual_tables = VirtualTableService(repo, self._namespaces, self._tables, self._schedules)
        self._sql.bind(virtual_tables=self._virtual_tables)
        self._virtual_tables.bind(sql=self._sql)

        self._previews = TablePreviewService(repo, self._tables, self._virtual_tables)
        self._visualizations = VisualizationService(
            repo, self._namespaces, self._tables, self._virtual_tables, self._sql, access=access
        )
        # Bound to the facade, so tests that patch its methods reach these sub-services.
        self._visualizations.bind_facade(self)
        self._sql.bind_facade(self)
        self._schedules.bind_facade(self)

        self._notebooks = NotebookService(repo, self._namespaces)

        self._stats = StatsService(repo, self._flows, self._runs, self._tables)

    # Authorization helpers (no-op when self.access is None / unrestricted)

    @property
    def _restricted(self) -> bool:
        return self.access is not None and self.access.restricted

    def _access_user_id(self) -> int:
        """Caller id for ``NotAuthorizedError`` telemetry; ``-1`` when there is no resolver."""
        return (self.access.user_id if self.access is not None else None) or -1

    def _require_use(self, resource_type: str, resource_id: int) -> None:
        """A table of a remote catalog (``table_sources.remote_of``) is that catalog's to refuse, not this one's."""
        if self._restricted and not (resource_type == "catalog_table" and remote_of(resource_id) is not None):
            self.access.require_use(resource_type, resource_id)

    def _require_manage(self, resource_type: str, resource_id: int) -> None:
        """As ``_require_use``: a remote catalog refuses the write of its own table."""
        if self._restricted and not (resource_type == "catalog_table" and remote_of(resource_id) is not None):
            self.access.require_manage(resource_type, resource_id)

    def _require_namespace_writable(self, namespace_id: int | None) -> None:
        """Creating/moving items requires write access to the target namespace:
        public, owned, or manage-granted. A use-level grant is read-only. Nothing is
        saved into a namespace another catalog keeps, whoever asks."""
        refuse_kept_elsewhere(self.repo._db, namespace_id)
        if self._restricted and namespace_id is not None and namespace_id not in self.access.writable_namespace_ids():
            raise NotAuthorizedError(self.access.user_id or -1, "create items in this namespace")

    def _require_namespace_owner(self, namespace_id: int, action: str) -> None:
        """Owner-only (or admin) gate. ``_restricted`` is False for admins / electron / internal."""
        if not self._restricted:
            return
        ns = self.repo.get_namespace(namespace_id)
        if ns is None or ns.owner_id != self.access.user_id:
            raise NotAuthorizedError(self.access.user_id or -1, f"{action} this catalog")

    def _require_admin_on_a_server(self, action: str) -> None:
        """Where several people share a server, only an administrator may do this; on a desktop the one user may."""
        if self._restricted:
            raise NotAuthorizedError(self._access_user_id(), action)

    def _require_use_run(self, run_id: int) -> None:
        """A run is accessible to its actor or to anyone who can use its flow."""
        if not self._restricted:
            return
        run = self._runs.get_run(run_id)  # raises RunNotFoundError if missing
        if run.user_id == self.access.user_id:
            return
        if run.registration_id is not None and self.access.can_use("flow", run.registration_id):
            return
        raise NotAuthorizedError(self.access.user_id or -1, "access this run")

    def _require_manage_schedule(self, schedule_id: int) -> None:
        """Editing a schedule needs schedule ownership, manage on its flow, or admin."""
        if not self._restricted:
            return
        schedule = self._schedules.get_schedule(schedule_id)  # raises ScheduleNotFoundError if missing
        if schedule.owner_id == self.access.user_id:
            return
        if self.access.can_manage("flow", schedule.registration_id):
            return
        raise NotAuthorizedError(self.access.user_id or -1, "modify this schedule")

    def _require_manage_cdc_cursor(self, table_id: int, consumer_key: str) -> None:
        """Editing a change cursor needs cursor ownership, manage on its table, or admin; a remote catalog's is its."""
        if not self._restricted or remote_of(table_id) is not None:
            return
        self._require_use("catalog_table", table_id)
        cursor = self.repo.get_cdc_cursor(table_id, consumer_key)
        if cursor is None:
            raise CdcCursorNotFoundError(table_id, consumer_key)
        if cursor.owner_id == self.access.user_id:
            return
        self._require_manage("catalog_table", table_id)

    def _require_commit_cdc_cursor(self, table_id: int, consumer_key: str, cursor) -> None:
        """Who may advance ``cursor`` (``None`` for one this commit creates), beyond reading its table.

        A named cursor is shared by every reader of the table. A flow's cursor (``flow:<flow_uuid>:node:<id>``) is
        advanced by whoever may use that flow, since a flow has one cursor whoever runs it; that of a flow this
        catalog does not hold by its owner. Whoever manages the table advances any, as they may reset it.
        """
        if not self._restricted or remote_of(table_id) is not None or not consumer_key.startswith("flow:"):
            return
        flow = self.repo.get_flow_by_uuid(consumer_key.split(":")[1])
        if flow is not None:
            allowed = self.access.can_use("flow", flow.id)
        else:
            allowed = cursor is None or cursor.owner_id in (None, self.access.user_id)
        if not allowed and not self.access.can_manage("catalog_table", table_id):
            raise NotAuthorizedError(self.access.user_id or -1, "advance this flow's change cursor")

    def _require_use_visualization(self, viz_id: int) -> None:
        """Viz read: creator, a use/manage grant, or read on its parent table. A chart of a remote catalog
        (``table_sources.remote_of``) is that catalog's to refuse when its row is read."""
        if not self._restricted or remote_of(viz_id) is not None:
            return
        viz = self.repo.get_visualization(viz_id)
        if viz is None:
            raise VisualizationNotFoundError(viz_id=viz_id)
        if viz.created_by == self.access.user_id:
            return
        if self.access.can_use("visualization", viz_id, owner_id=viz.created_by):
            return
        if viz.catalog_table_id is not None and self.access.can_use("catalog_table", viz.catalog_table_id):
            return
        raise NotAuthorizedError(self.access.user_id or -1, "access this visualization")

    def _require_manage_visualization(self, viz_id: int) -> None:
        if not self._restricted:
            return
        viz = self.repo.get_visualization(viz_id)
        if viz is None:
            raise VisualizationNotFoundError(viz_id=viz_id)
        if viz.created_by == self.access.user_id:
            return
        if not self.access.can_manage("visualization", viz_id, owner_id=viz.created_by):
            raise NotAuthorizedError(self.access.user_id or -1, "modify this visualization")

    def _require_use_dashboard(self, dashboard_id: int) -> None:
        if not self._restricted:
            return
        dashboard = self.repo.get_dashboard(dashboard_id)
        if dashboard is None:
            raise DashboardNotFoundError(dashboard_id=dashboard_id)
        if dashboard.created_by == self.access.user_id:
            return
        if not self.access.can_use("dashboard", dashboard_id, owner_id=dashboard.created_by):
            raise NotAuthorizedError(self.access.user_id or -1, "access this dashboard")

    def _require_manage_dashboard(self, dashboard_id: int) -> None:
        if not self._restricted:
            return
        dashboard = self.repo.get_dashboard(dashboard_id)
        if dashboard is None:
            raise DashboardNotFoundError(dashboard_id=dashboard_id)
        if dashboard.created_by == self.access.user_id:
            return
        if not self.access.can_manage("dashboard", dashboard_id, owner_id=dashboard.created_by):
            raise NotAuthorizedError(self.access.user_id or -1, "modify this dashboard")

    def caller_can_read(self, resource_type: str, resource_id: int) -> bool:
        """Whether this request's caller may read an existing chart (``"visualization"``) or table
        (``"catalog_table"``); always True unrestricted."""
        try:
            if resource_type == "visualization":
                self._require_use_visualization(resource_id)
            else:
                self._require_use(resource_type, resource_id)
        except NotAuthorizedError:
            return False
        return True

    def _require_use_viz_source(self, source) -> None:
        """Guard an ad-hoc viz source. Table sources require read on that table."""
        if self._restricted and getattr(source, "source_type", None) == "table" and source.table_id is not None:
            self._require_use("catalog_table", source.table_id)

    def _require_use_notebook(self, notebook_id: int) -> None:
        """Notebook read: owner, a use/manage grant, or an inherited namespace grant."""
        if not self._restricted:
            return
        nb = self.repo.get_notebook(notebook_id)
        if nb is None:
            raise NotebookNotFoundError(notebook_id=notebook_id)
        if nb.owner_id == self.access.user_id:
            return
        if self.access.can_use("catalog_notebook", notebook_id, owner_id=nb.owner_id):
            return
        raise NotAuthorizedError(self.access.user_id or -1, "access this notebook")

    def _require_manage_notebook(self, notebook_id: int) -> None:
        if not self._restricted:
            return
        nb = self.repo.get_notebook(notebook_id)
        if nb is None:
            raise NotebookNotFoundError(notebook_id=notebook_id)
        if nb.owner_id == self.access.user_id:
            return
        if not self.access.can_manage("catalog_notebook", notebook_id, owner_id=nb.owner_id):
            raise NotAuthorizedError(self.access.user_id or -1, "modify this notebook")

    def _filter_by_access(self, items: list, resource_type: str) -> list:
        if not self._restricted:
            return items
        allowed = self.access.accessible_ids(resource_type)
        return [item for item in items if item.id in allowed]

    # -- access annotation (stamps the DTO .access field for the frontend) ---

    def _access_detail_map(self, resource_type: str) -> dict:
        """resource_id -> AccessInfo for own + group-granted items (restricted mode only)."""
        from flowfile_core.auth import sharing

        details = sharing.granted_access_details(
            self.access.db,
            self.access.user_id,
            resource_type,
            group_ids=self.access.group_ids(),
            ns_perms=self.access._ns_perms_for(resource_type),
        )
        granter_ids = {by for _perm, by in details.values() if by is not None}
        usernames = {}
        if granter_ids:
            usernames = dict(
                self.access.db.query(db_models.User.id, db_models.User.username).filter(
                    db_models.User.id.in_(granter_ids)
                )
            )
        out = {}
        for rid, (perm, by) in details.items():
            out[rid] = AccessInfo(is_owner=False, access_level=perm, shared_by=usernames.get(by))
        return out

    def _stamp_access(self, items: list, resource_type: str, detail_map: dict | None = None):
        """Set ``.access`` on each DTO: owner → owner; granted → use/manage; else None."""
        if not self._restricted:
            return items
        from flowfile_core.auth import sharing

        owner_attr = sharing.RESOURCE_REGISTRY[resource_type].owner_attr
        details = self._access_detail_map(resource_type) if detail_map is None else detail_map
        uid = self.access.user_id
        for item in items:
            if item is None:
                continue
            owner = getattr(item, owner_attr, None)
            if owner == uid:
                item.access = _OWNER_ACCESS
            elif item.id in details:
                item.access = details[item.id]
        return items

    def _charts_out(self, charts: list[VisualizationOut]) -> list[VisualizationOut]:
        """Stamp each chart's access, and name a chart's dashboard only to a caller the dashboards list shows it
        to: reading a chart, or its table, is not reading the dashboard it belongs to."""
        if self._restricted and any(chart.dashboard_name for chart in charts):
            readable = self.access.accessible_ids("dashboard")
            for chart in charts:
                if chart.dashboard_id not in readable:
                    chart.dashboard_name = None
        return self._stamp_access(charts, "visualization")

    # Private helpers

    _reject_dot_in_name = staticmethod(reject_dot_in_name)
    _format_full_name = staticmethod(format_full_name)

    def _resolve_namespace_name(self, namespace_id: int | None) -> str | None:
        """Look up a namespace's name by ID, returning ``None`` when absent."""
        return self._namespaces.resolve_namespace_name(namespace_id)

    def resolve_namespace_id_by_full_name(self, full_name: str | None) -> int | None:
        """Resolve a portable ``"catalog.schema"`` reference to an existing namespace id (resolve-only).

        Name-first resolution for catalog-writer / model nodes whose numeric ``namespace_id`` is
        install-local and goes stale when namespaces are recreated.
        """
        if not full_name:
            return None
        catalog_name, _, schema_name = full_name.partition(".")
        return self._namespaces.resolve_namespace_id_by_path(catalog_name, schema_name or None)

    def resolve_namespace_full_name(self, namespace_id: int | None) -> str | None:
        """Inverse of :meth:`resolve_namespace_id_by_full_name`: the portable ``"catalog.schema"`` name
        for *namespace_id*, or ``None`` when it is unset or no longer exists."""
        return self._namespaces.resolve_namespace_path(namespace_id)

    def _resolve_viz_enrichment(self, viz: CatalogVisualization, table: CatalogTable | None) -> VizEnrichment:
        """Resolve table + namespace name fields attached to a visualization DTO."""
        return self._visualizations._resolve_viz_enrichment(viz, table)

    def _validate_table_registration(self, name: str, namespace_id: int | None) -> None:
        """Reject invalid table names and check the namespace + uniqueness pre-conditions."""
        self._tables.validate_table_registration(name, namespace_id)

    def resolve_table(
        self,
        reference: str,
        default_namespace_id: int | None = None,
        strict: bool = False,
    ) -> CatalogTable:
        """Resolve a ``"ns.table"`` or bare ``"table"`` reference to a single CatalogTable."""
        return self._tables.resolve_table(reference, default_namespace_id, strict)

    def _enrich_flow_registration(self, flow: FlowRegistration, user_id: int) -> FlowRegistrationOut:
        """Attach favourite/follow flags and run stats to a single registration."""
        return self._flows.enrich_flow_registration(flow, user_id)

    def _bulk_enrich_flows(self, flows: list[FlowRegistration], user_id: int) -> list[FlowRegistrationOut]:
        """Enrich many flows with favourites, follows, and run stats in bulk."""
        return self._flows.bulk_enrich_flows(flows, user_id)

    def resolve_run_log_path(self, run_id: int, run_type: str) -> str | None:
        """Return the log file path for subprocess-spawned runs, if it exists."""
        return self._runs._resolve_log_path(run_id, run_type)

    def _run_to_out(self, run: FlowRun) -> FlowRunOut:
        """Convert a FlowRun ORM row to its FlowRunOut DTO."""
        return self._runs.run_to_out(run)

    # Namespace operations

    def create_namespace(
        self,
        name: str,
        owner_id: int,
        parent_id: int | None = None,
        description: str | None = None,
        storage_uri: str | None = None,
        storage_connection_name: str | None = None,
    ) -> CatalogNamespace:
        """Create a catalog (level 0) or schema (level 1) namespace."""
        self._require_namespace_writable(parent_id)
        return self._namespaces.create_namespace(
            name,
            owner_id,
            parent_id,
            description,
            storage_uri=storage_uri,
            storage_connection_name=storage_connection_name,
        )

    def update_namespace(
        self,
        namespace_id: int,
        name: str | None = None,
        description: str | None = None,
        storage_uri: str | None | object = STORAGE_UNSET,
        storage_connection_name: str | None | object = STORAGE_UNSET,
    ) -> CatalogNamespace:
        """Update a namespace's name/description and (catalog-level only) its per-catalog storage."""
        self._require_manage("catalog_namespace", namespace_id)
        if storage_uri is not STORAGE_UNSET or storage_connection_name is not STORAGE_UNSET:
            # Only the owner (or admin) may change storage, even with a manage grant (anti-repoint).
            self._require_namespace_owner(namespace_id, "change storage for")
        return self._namespaces.update_namespace(
            namespace_id,
            name,
            description,
            storage_uri=storage_uri,
            storage_connection_name=storage_connection_name,
        )

    def delete_namespace(self, namespace_id: int) -> None:
        """Delete a namespace if it has no children, flows or tables."""
        self._require_manage("catalog_namespace", namespace_id)
        self._namespaces.delete_namespace(namespace_id)

    def get_namespace(self, namespace_id: int) -> CatalogNamespace:
        """Retrieve a single namespace by ID."""
        return self._namespaces.get_namespace(namespace_id)

    def list_namespaces(self, parent_id: int | None = None) -> list[CatalogNamespace]:
        """List namespaces, optionally filtered by parent."""
        namespaces = self._namespaces.list_namespaces(parent_id)
        if self._restricted:
            visible = self.access.visible_namespace_ids()
            namespaces = [ns for ns in namespaces if ns.id in visible]
        return namespaces

    def get_namespace_tree(self, user_id: int) -> list[NamespaceTree]:
        """Build the full catalog tree with flows, tables and visualizations nested under schemas."""
        tree = self._namespaces.get_namespace_tree(
            user_id,
            list_visualizations=lambda uid: self._visualizations.list_visualization_library(uid),
            list_notebooks=lambda uid: self._notebooks.list_notebooks(uid),
            bulk_enrich_tables=self._tables.bulk_enrich_tables,
            bulk_enrich_flows=self._flows.bulk_enrich_flows,
        )
        from flowfile_core.catalog.semantic.service import tree_summaries, visible_summaries

        tree_summaries(tree)
        if not self._restricted:
            return tree
        filtered = self._filter_namespace_tree(tree)
        visible_summaries(filtered, self.access)
        return filtered

    def _filter_namespace_tree(self, tree: list[NamespaceTree]) -> list[NamespaceTree]:
        """Private-by-default tree: per-namespace items filtered to accessible ones
        (own ∪ granted, incl. namespace-inherited), and each kept item + namespace
        stamped with its `.access`. A namespace is kept when it is visible
        (public/owned/granted) OR still has any visible child (context-only ancestor)."""
        visible_ns = self.access.visible_namespace_ids()
        writable_ns = self.access.writable_namespace_ids()
        accessible = {
            t: self.access.accessible_ids(t)
            for t in ("flow", "catalog_table", "visualization", "global_artifact", "catalog_notebook")
        }
        # Compute the per-type granted-detail maps once (reused for every node).
        details = {
            t: self._access_detail_map(t)
            for t in (
                "flow",
                "catalog_table",
                "visualization",
                "global_artifact",
                "catalog_notebook",
                "catalog_namespace",
            )
        }

        def _prune(node: NamespaceTree) -> NamespaceTree | None:
            node.flows = self._stamp_access(
                [f for f in node.flows if f.id in accessible["flow"]], "flow", details["flow"]
            )
            node.tables = self._stamp_access(
                [t for t in node.tables if t.id in accessible["catalog_table"]],
                "catalog_table",
                details["catalog_table"],
            )
            node.visualizations = self._stamp_access(
                [v for v in node.visualizations if v.id in accessible["visualization"]],
                "visualization",
                details["visualization"],
            )
            node.notebooks = self._stamp_access(
                [n for n in node.notebooks if n.id in accessible["catalog_notebook"]],
                "catalog_notebook",
                details["catalog_notebook"],
            )
            node.artifacts = self._stamp_access(
                [a for a in node.artifacts if a.id in accessible["global_artifact"]],
                "global_artifact",
                details["global_artifact"],
            )
            node.children = [c for c in (_prune(child) for child in node.children) if c is not None]
            self._stamp_access([node], "catalog_namespace", details["catalog_namespace"])
            # The rule of ``_require_manage("catalog_namespace")``: a public namespace grants writing, never managing.
            node.can_manage = node.access is not None and (node.access.is_owner or node.access.access_level == "manage")
            node.can_write = node.id in writable_ns
            has_items = bool(
                node.flows or node.tables or node.visualizations or node.notebooks or node.artifacts or node.children
            )
            if node.id in visible_ns:
                return node
            if has_items:
                # An ancestor kept only as a granted item's breadcrumb: the name stays, the description goes.
                node.description = None
                return node
            return None

        return [n for n in (_prune(node) for node in tree) if n is not None]

    def get_default_namespace_id(self) -> int | None:
        """Return the ID of the ``General > default`` schema."""
        return self._namespaces.get_default_namespace_id()

    # Catalogs kept elsewhere

    def test_external_catalog(self, body: ExternalCatalogTest, user_id: int) -> ExternalCatalogTestResult:
        """Try an address and sign-in; on a server the server calls the address, so only an administrator may."""
        self._require_admin_on_a_server("test a catalog kept elsewhere")
        if body.namespace_id is not None:
            self._require_namespace_owner(body.namespace_id, "test the sign-in of")
        return self._external.test(body, user_id)

    def create_external_catalog(self, body: ExternalCatalogCreate, owner_id: int) -> NamespaceOut:
        self._require_admin_on_a_server("add a catalog kept elsewhere")
        return self._external.namespace_out(self._external.create(body, owner_id))

    def update_external_catalog(self, namespace_id: int, body: ExternalCatalogUpdate) -> NamespaceOut:
        """Change a catalog kept elsewhere, whatever the grants say. On a server only an administrator may, as for
        adding one: the server calls the new address. An owner who was an administrator once is not enough."""
        self._require_admin_on_a_server("change how Flowfile reaches this catalog")
        return self._external.namespace_out(self._external.update(namespace_id, body))

    def delete_external_catalog(self, namespace_id: int) -> None:
        self._require_namespace_owner(namespace_id, "remove")
        self._external.delete(namespace_id)

    def sync_external_catalog(self, namespace_id: int, *, force: bool = False) -> ExternalCatalogSyncResult:
        self._require_use("catalog_namespace", namespace_id)
        return self._external.sync(namespace_id, force=force)

    def list_external_tables(self, namespace_id: int, schema_id: int, *, refresh: bool = False) -> ExternalTableList:
        self._require_use("catalog_namespace", schema_id)
        return self._external.tables(namespace_id, schema_id, refresh=refresh)

    def get_external_table(self, namespace_id: int, schema_id: int, name: str) -> ExternalTableDetail:
        self._require_use("catalog_namespace", schema_id)
        return self._external.table(namespace_id, schema_id, name)

    # Flow registration operations

    def register_flow(
        self,
        name: str,
        flow_path: str,
        owner_id: int,
        namespace_id: int | None = None,
        description: str | None = None,
        flow_uuid: str | None = None,
    ) -> FlowRegistrationOut:
        """Register a new flow in the catalog, under ``flow_uuid`` when the caller supplies one.

        A ``description`` is written into a flow file that has none, when the caller may change that file.
        """
        self._require_namespace_writable(namespace_id)
        return self._flows.register_flow(
            name,
            flow_path,
            owner_id,
            namespace_id,
            description,
            flow_uuid=flow_uuid,
            may_write_file=self._may_write_flow_file(flow_path),
            editor=self.access.user if self.access is not None else None,
        )

    def _may_write_flow_file(self, flow_path: str) -> bool:
        """Whether the caller may change the flow file, by the rule a save goes by: its first registration is theirs to
        manage. So nobody edits another person's file, or stops them editing it, by registering it a second time."""
        if not self._restricted:
            return True
        from flowfile_core.flowfile.catalog_helpers import require_flow_save_permitted

        try:
            require_flow_save_permitted(flow_path, None, self.access.user)
        except NotAuthorizedError:
            return False
        return True

    def update_flow(
        self,
        registration_id: int,
        requesting_user_id: int,
        name: str | None = None,
        description: str | None = None,
        namespace_id: int | None = None,
    ) -> FlowRegistrationOut:
        """Update a flow registration.

        A ``description`` goes into the flow's file too, and into the flow where it is open
        (``FlowRegistrationService.update_flow``); one that is too long is a ``ValueError`` before anything changes.

        A new ``namespace_id`` must be a schema that exists (404 for none, 422 for a catalog); the flow's own
        ``namespace_id`` sent again, as a rename may send it, is no move and is not checked, so a flow left on a
        catalog by an older release can still be renamed. A move onto the name of a registration whose file is gone
        takes that name over, as a save does (``_reclaim_ghost_name``); any other taken name is refused with
        ``FlowExistsError``.
        """
        self._require_manage("flow", registration_id)
        may_write_file = False
        if description is not None:
            description = clean_flow_description(description)
            described = self.repo.get_flow(registration_id)
            may_write_file = described is not None and self._may_write_flow_file(described.flow_path)
        if namespace_id is not None:
            self._require_namespace_writable(namespace_id)
            current = self.repo.get_flow(registration_id)
            if current is None or current.namespace_id != namespace_id:
                target = self.repo.get_namespace(namespace_id)
                if target is None:
                    raise NamespaceNotFoundError(namespace_id=namespace_id)
                if target.parent_id is None:
                    raise ValueError(FLOW_NEEDS_A_SCHEMA.format(catalog=target.name))
        self._reclaim_ghost_name(registration_id, name, namespace_id)
        return self._flows.update_flow(
            registration_id,
            requesting_user_id,
            name,
            description,
            namespace_id,
            may_write_file=may_write_file,
            editor=self.access.user if self.access is not None else None,
        )

    def _reclaim_ghost_name(self, registration_id: int, name: str | None, namespace_id: int | None) -> None:
        """Delete the registration that holds the name a flow is moved under in another schema, when its file is gone.

        The Save dialog's move picks a schema from a list that leaves such registrations out, so the move takes the
        name over by the rule ``save_flow_to_catalog`` follows: the delete goes through ``delete_flow``, so only
        someone who may manage that registration takes its name. When it is refused, or the file is there, nothing
        happens and the update's own check answers 409. A rename within one schema reclaims nothing.
        """
        flow = self.repo.get_flow(registration_id)
        if flow is None or namespace_id is None or namespace_id == flow.namespace_id:
            return
        clash = self.repo.get_flow_by_name(name if name is not None else flow.name, namespace_id)
        if clash is None or clash.id == registration_id or os.path.exists(clash.flow_path):
            return
        try:
            self.delete_flow(clash.id, delete_file=False)
        except (NotAuthorizedError, FlowHasArtifactsError, FlowNotFoundError):
            return

    def delete_flow(self, registration_id: int, delete_file: bool = False) -> None:
        """Delete a flow and its related favourites/follows (optionally its file)."""
        self._require_manage("flow", registration_id)
        self._flows.delete_flow(registration_id, delete_file)

    def is_scratch_schema(self, namespace_id: int | None) -> bool:
        """Whether ``namespace_id`` is one of the app-managed scratch schemas, ``General > Unnamed Flows`` or
        ``General > Python Editor``. A missing namespace, or none, is not."""
        ns = self.repo.get_namespace(namespace_id) if namespace_id is not None else None
        if ns is None or ns.name not in (UNNAMED_FLOWS.name, PYTHON_EDITOR_FLOWS.name):
            return False
        parent = self.repo.get_namespace(ns.parent_id) if ns.parent_id is not None else None
        return parent is not None and parent.parent_id is None and parent.name == ROOT_CATALOG.name

    def cleanup_scratch_namespace(self, namespace_id: int) -> tuple[int, int]:
        """Bulk-delete the auto-accreted flow registrations in a scratch schema.

        Only the app-managed scratch schemas (``General > Unnamed Flows`` and
        ``General > Python Editor``) can be swept — their rows accumulate as a side
        effect of quick-create and the FlowFrame API, never by deliberate filing.
        The sweep enumerates through the access filter, so in multi-user mode a
        caller never learns about (nor counts) rows another user accreted in these
        shared scratch schemas. Each remaining row goes through the canonical gated
        delete, so flows with live artifacts and rows the caller may not manage are
        kept, and machine-named files inside the scratch dirs are removed with them.

        The delete loop works from a plain ``(id, path)`` snapshot, never live ORM
        instances: each delete commits, which expires every instance in the session,
        and a concurrent sweep (double-fired button) can remove a row between the
        listing and its turn — touching an expired, deleted instance raises
        ``ObjectDeletedError``. Rows another sweep already removed are skipped.

        Returns ``(deleted, kept)``.
        """
        ns = self.repo.get_namespace(namespace_id)
        if ns is None:
            raise NamespaceNotFoundError(namespace_id=namespace_id)
        if not self.is_scratch_schema(namespace_id):
            raise NotAuthorizedError(
                self._access_user_id(),
                f"bulk-clean flows outside the '{UNNAMED_FLOWS.name}' and "
                f"'{PYTHON_EDITOR_FLOWS.name}' scratch schemas",
            )
        if self._restricted and namespace_id not in self.access.visible_namespace_ids():
            raise NotAuthorizedError(self._access_user_id(), "clean up this namespace")
        targets = [
            (f.id, f.flow_path) for f in self._filter_by_access(self.repo.list_flows(namespace_id=namespace_id), "flow")
        ]
        deleted = kept = 0
        for reg_id, flow_path in targets:
            try:
                self.delete_flow(reg_id, delete_file=storage.is_scratch_flow_path(flow_path))
                deleted += 1
            except (FlowNotFoundError, ObjectDeletedError):
                continue
            except (FlowHasArtifactsError, NotAuthorizedError):
                kept += 1
        return deleted, kept

    def get_flow(self, registration_id: int, user_id: int) -> FlowRegistrationOut:
        """Get an enriched flow registration."""
        self._require_use("flow", registration_id)
        flow = self._flows.get_flow(registration_id, user_id)
        return self._stamp_access([flow], "flow")[0]

    def list_flows(self, user_id: int, namespace_id: int | None = None) -> list[FlowRegistrationOut]:
        """List flows, optionally filtered by namespace, enriched with user context."""
        flows = self._filter_by_access(self._flows.list_flows(user_id, namespace_id), "flow")
        return self._stamp_access(flows, "flow")

    def list_artifacts_for_flow(self, registration_id: int) -> list[GlobalArtifactOut]:
        """List all active artifacts produced by a registered flow."""
        self._require_use("flow", registration_id)
        return self._stamp_access(self._flows.list_artifacts_for_flow(registration_id), "global_artifact")

    # Run operations

    def list_runs(
        self,
        registration_id: int | None = None,
        schedule_id: int | None = None,
        run_type: RunType | None = None,
        limit: int = 50,
        offset: int = 0,
        search: str | None = None,
    ) -> PaginatedFlowRuns:
        """List run summaries (without snapshots) with total count for pagination.

        Restricted callers get only their visible runs; the filter is in the query, so totals match.
        """
        return self._runs.list_runs(registration_id, schedule_id, run_type, limit, offset, search)

    def get_run_detail(self, run_id: int) -> FlowRunDetail:
        """Get a single run including the YAML snapshot; a run the caller may not see is not found."""
        return self._runs.get_run_detail(run_id)

    def get_run(self, run_id: int) -> FlowRun:
        """Get a raw FlowRun model."""
        return self._runs.get_run(run_id)

    def start_run(
        self,
        registration_id: int | None,
        flow_name: str,
        flow_path: str | None,
        user_id: int,
        number_of_nodes: int,
        run_type: RunType,
        flow_snapshot: str | None = None,
    ) -> FlowRun:
        """Record a new flow run start."""
        return self._runs.start_run(
            registration_id, flow_name, flow_path, user_id, number_of_nodes, run_type, flow_snapshot
        )

    def complete_run(
        self,
        run_id: int,
        success: bool,
        nodes_completed: int,
        number_of_nodes: int | None = None,
        node_results_json: str | None = None,
        cancelled: bool = False,
    ) -> FlowRun:
        """Mark a run as completed; ``cancelled`` when it was stopped on purpose and nothing in it failed."""
        return self._runs.complete_run(
            run_id, success, nodes_completed, number_of_nodes, node_results_json, cancelled=cancelled
        )

    def create_completed_run(
        self,
        registration_id: int | None,
        flow_name: str,
        flow_path: str | None,
        user_id: int,
        started_at: datetime | None,
        ended_at: datetime | None,
        success: bool,
        nodes_completed: int,
        number_of_nodes: int,
        run_type: RunType,
        node_results_json: str | None = None,
        flow_snapshot: str | None = None,
        cancelled: bool = False,
    ) -> FlowRun:
        """Record a fully completed run in one step (fallback when start_run was skipped)."""
        return self._runs.create_completed_run(
            registration_id,
            flow_name,
            flow_path,
            user_id,
            started_at,
            ended_at,
            success,
            nodes_completed,
            number_of_nodes,
            run_type,
            node_results_json,
            flow_snapshot,
            cancelled=cancelled,
        )

    def auto_register_flow(self, flow_path: str, name: str, user_id: int) -> FlowRegistration | None:
        """Auto-register a flow under ``General > {Unnamed Flows | Local Flows | default}``.

        Re-seeds a missing root namespace rather than skipping: a silent skip left the
        flow on disk with no registration while callers assumed one existed.
        """
        general = self._flows.ensure_root_catalog(user_id)
        if general is None:
            logger.warning("Auto-registration skipped: could not resolve or create the root catalog namespace")
            return None

        is_unnamed = Path(flow_path).parent.name == "unnamed_flows"
        if is_unnamed:
            target_ns = self.repo.get_namespace_by_name(UNNAMED_FLOWS.name, parent_id=general.id)
            if target_ns is None:
                target_ns = self.ensure_unnamed_flows_namespace()
        else:
            target_ns = self.repo.get_namespace_by_name(LOCAL_FLOWS.name, parent_id=general.id)
            if target_ns is None:
                target_ns = self.ensure_local_flows_namespace()
            if target_ns is None:
                target_ns = self.repo.get_namespace_by_name(DEFAULT_SCHEMA.name, parent_id=general.id)
        if target_ns is None:
            logger.warning(
                "Auto-registration skipped: no suitable namespace under '%s'",
                ROOT_CATALOG.name,
            )
            return None
        # The lookup takes the path as given, so a row from before the rule is found under its own spelling.
        if self.repo.get_flow_by_path(flow_path):
            return None
        flow_path = registered_flow_path(flow_path)
        reg = FlowRegistration(
            name=name or Path(flow_path).stem,
            description=flow_description.file_description(flow_path) or None,
            flow_path=flow_path,
            namespace_id=target_ns.id,
            owner_id=user_id,
        )
        return self.repo.create_flow(reg)

    def ensure_root_catalog(self, owner_id: int) -> CatalogNamespace | None:
        """Ensure the ``General`` root namespace exists (public, no storage), re-creating it if missing."""
        return self._flows.ensure_root_catalog(owner_id)

    def ensure_unnamed_flows_namespace(self) -> CatalogNamespace | None:
        """Ensure the ``General > Unnamed Flows`` namespace exists, creating it if missing."""
        return self._flows.ensure_unnamed_flows_namespace()

    def ensure_local_flows_namespace(self) -> CatalogNamespace | None:
        """Ensure the ``General > Local Flows`` namespace exists, creating it if missing."""
        return self._flows.ensure_local_flows_namespace()

    def ensure_python_editor_flows_namespace(self) -> CatalogNamespace | None:
        """Ensure the ``General > Python Editor`` namespace exists, creating it if missing."""
        return self._flows.ensure_python_editor_flows_namespace()

    def resolve_registration_id(self, flow_path: str) -> int | None:
        """Look up the registration ID for a flow by its file path."""
        return self._flows.resolve_registration_id(flow_path)

    def get_run_snapshot(self, run_id: int) -> str:
        """Return the flow snapshot text for a run."""
        self._require_use_run(run_id)
        return self._runs.get_run_snapshot(run_id)

    # Favorites

    def add_favorite(self, user_id: int, registration_id: int) -> FlowFavorite:
        """Add a flow to the user's favourites (idempotent)."""
        self._require_use("flow", registration_id)
        return self._engagement.add_favorite(user_id, registration_id)

    def remove_favorite(self, user_id: int, registration_id: int) -> None:
        """Remove a flow from the user's favourites."""
        self._engagement.remove_favorite(user_id, registration_id)

    def list_favorites(self, user_id: int) -> list[FlowRegistrationOut]:
        """List all flows the user has favourited, enriched."""
        flows = self._filter_by_access(self._engagement.list_favorites(user_id), "flow")
        return self._stamp_access(flows, "flow")

    def add_follow(self, user_id: int, registration_id: int) -> FlowFollow:
        """Follow a flow (idempotent)."""
        self._require_use("flow", registration_id)
        return self._engagement.add_follow(user_id, registration_id)

    def remove_follow(self, user_id: int, registration_id: int) -> None:
        """Unfollow a flow."""
        self._engagement.remove_follow(user_id, registration_id)

    def list_following(self, user_id: int) -> list[FlowRegistrationOut]:
        """List all flows the user is following, enriched."""
        flows = self._filter_by_access(self._engagement.list_following(user_id), "flow")
        return self._stamp_access(flows, "flow")

    # Catalog table operations

    def _table_to_out(
        self,
        table: CatalogTable,
        user_id: int | None = None,
        compute_laziness: bool = False,
    ) -> CatalogTableOut:
        """Build a single-table DTO with namespace, schema, favourite and reader info."""
        return self._tables.table_to_out(table, user_id, compute_laziness)

    def _bulk_enrich_tables(self, tables: list[CatalogTable], user_id: int) -> list[CatalogTableOut]:
        """Enrich many tables with favourite status, namespace name and DTO fields."""
        return self._tables.bulk_enrich_tables(tables, user_id)

    def register_table(
        self,
        name: str,
        file_path: str,
        owner_id: int,
        namespace_id: int | None = None,
        description: str | None = None,
        source_registration_id: int | None = None,
        source_run_id: int | None = None,
    ) -> CatalogTableOut:
        """Register a new table by materialising it as a Delta table via the worker."""
        self._require_namespace_writable(namespace_id)
        return self._tables.register_table(
            name, file_path, owner_id, namespace_id, description, source_registration_id, source_run_id
        )

    @_one_location_at_a_time
    def register_table_from_data(
        self,
        name: str,
        table_path: str,
        owner_id: int,
        namespace_id: int | None = None,
        description: str | None = None,
        source_registration_id: int | None = None,
        source_run_id: int | None = None,
        storage_format: str = "delta",
        schema: list[dict[str, str]] | None = None,
        row_count: int | None = None,
        column_count: int | None = None,
        size_bytes: int | None = None,
        partition_columns: list[str] | None = None,
        scd2_config: dict | None = None,
        location_from_caller: bool = False,
    ) -> CatalogTableOut:
        """Register an already-materialized table (Delta or Parquet) without copying its data.

        With ``location_from_caller`` (a route's caller names the location) a location another table's record
        holds, lies in or contains is refused (``TableLocationTakenError``).
        """
        self._require_namespace_writable(namespace_id)
        if location_from_caller and self._tables.location_taken(table_path):
            raise TableLocationTakenError()
        return self._tables.register_table_from_data(
            name,
            table_path,
            owner_id,
            namespace_id,
            description,
            source_registration_id,
            source_run_id,
            storage_format,
            schema,
            row_count,
            column_count,
            size_bytes,
            partition_columns,
            scd2_config,
        )

    def register_table_from_parquet(
        self,
        name: str,
        parquet_path: str,
        owner_id: int,
        namespace_id: int | None = None,
        description: str | None = None,
        source_registration_id: int | None = None,
        source_run_id: int | None = None,
    ) -> CatalogTableOut:
        """Backward-compatible alias for ``register_table_from_data`` with parquet storage."""
        # On the facade, as a test patches register_table_from_data and expects the alias to use it.
        return self.register_table_from_data(
            name=name,
            table_path=parquet_path,
            owner_id=owner_id,
            namespace_id=namespace_id,
            description=description,
            source_registration_id=source_registration_id,
            source_run_id=source_run_id,
            storage_format="parquet",
        )

    @_one_location_at_a_time
    def overwrite_table_data(
        self,
        table_id: int,
        table_path: str | None = None,
        parquet_path: str | None = None,
        source_registration_id: int | None = None,
        source_run_id: int | None = None,
        description: str | None = None,
        storage_format: str | None = None,
        schema: list[dict[str, str]] | None = None,
        row_count: int | None = None,
        column_count: int | None = None,
        size_bytes: int | None = None,
        partition_columns: list[str] | None = None,
        scd2_config: dict | None | object = _KEEP_SCD2,
        cdc_enabled_version: int | None = None,
        data_changed: bool = True,
        location_from_caller: bool = False,
    ) -> CatalogTableOut:
        """Replace the data of an existing catalog table in-place, preserving its ID.

        With ``location_from_caller`` a reported ``table_path`` is checked by ``require_reported_location``.
        """
        self._require_manage("catalog_table", table_id)
        if location_from_caller and table_path is not None:
            self._tables.require_reported_location(table_id, table_path, self._access_user_id())
        return self._tables.overwrite_table_data(
            table_id,
            table_path,
            parquet_path,
            source_registration_id,
            source_run_id,
            description,
            storage_format,
            schema,
            row_count,
            column_count,
            size_bytes,
            partition_columns,
            scd2_config,
            cdc_enabled_version=cdc_enabled_version,
            data_changed=data_changed,
        )

    def _fire_table_trigger_schedules(self, table_id: int, table_updated_at: datetime) -> int:
        """Fire enabled ``table_trigger`` schedules watching *table_id* (push path)."""
        return self._schedules.fire_table_trigger_schedules(table_id, table_updated_at)

    def resolve_write_destination(
        self,
        table_name: str,
        namespace_id: int | None,
        write_mode: str,
        target: CatalogStorageTarget,
    ) -> tuple[CatalogTable | None, str, str]:
        """Resolve the destination (local path or object-storage URI) and Delta write mode."""
        return self._tables.resolve_write_destination(table_name, namespace_id, write_mode, target)

    def table_write_target(self, name: str, namespace_id: int, write_mode: str) -> CatalogTable | None:
        """The table *name* of namespace *namespace_id* a write in *write_mode* changes, ``None`` for a new one, after
        every check that needs no data, so nothing is read before the caller may write.

        The namespace must exist. An existing table needs manage on it, is no view, is not written in ``error`` mode
        and is not changed incrementally while SCD2-tracked; a new one needs a writable namespace, and ``update`` and
        ``delete`` need a table.
        """
        reject_dot_in_name(name, "Table")
        if "/" in name or "\\" in name:
            raise ValueError(f"Table name '{name}' must not contain a path separator.")
        if self.repo.get_namespace(namespace_id) is None:
            raise NamespaceNotFoundError(namespace_id=namespace_id)
        existing = self.repo.get_table_by_name(name, namespace_id)
        if existing is None:
            self._require_namespace_writable(namespace_id)
            if write_mode in ("update", "delete"):
                raise TableNotFoundError(name=name)
            return None
        try:
            self._require_manage("catalog_table", existing.id)
        except NotAuthorizedError:
            # Where the caller may not write the schema either, the answer is a new name's.
            self._require_namespace_writable(namespace_id)
            raise
        if existing.table_type == "virtual":
            raise ValueError(f"Catalog table '{name}' is a view (virtual table); views cannot be written to.")
        if write_mode == "error":
            raise TableExistsError(name=name, namespace_id=namespace_id)
        if write_mode in ("append", "upsert", "update", "delete") and existing.scd2_config:
            raise ValueError(
                f"Catalog table '{name}' is SCD2-tracked (managed by an SCD2 catalog writer). Kernel writes would "
                "corrupt its history: use the catalog-writer node's scd2 mode, or overwrite to rebuild it as a normal "
                "table."
            )
        return existing

    def resolve_table_file_path(
        self,
        table_id: int | None = None,
        table_name: str | None = None,
        namespace_id: int | None = None,
    ) -> str | None:
        """Resolve a catalog table's file path by ID or by name + namespace."""
        return self._tables.resolve_table_file_path(table_id, table_name, namespace_id)

    def get_table(self, table_id: int, user_id: int | None = None) -> CatalogTableOut:
        """Get a catalog table by ID."""
        self._require_use("catalog_table", table_id)
        return self._stamp_access([self._tables.get_table(table_id, user_id)], "catalog_table")[0]

    def resolve_table_out(
        self,
        reference: str,
        default_namespace_id: int | None = None,
        strict: bool = False,
        user_id: int | None = None,
    ) -> tuple[CatalogTableOut, list[dict]]:
        """Resolve a reference and return its DTO plus ambiguity warnings (empty when unambiguous)."""
        result, warnings = self._tables.resolve_table_out(reference, default_namespace_id, strict, user_id)
        self._require_use("catalog_table", result.id)
        return self._stamp_access([result], "catalog_table")[0], warnings

    def list_tables(self, namespace_id: int | None = None, user_id: int | None = None) -> list[CatalogTableOut]:
        """List tables, optionally filtered by namespace."""
        tables = self._filter_by_access(self._tables.list_tables(namespace_id, user_id), "catalog_table")
        return self._stamp_access(tables, "catalog_table")

    def update_table(
        self,
        table_id: int,
        name: str | None = None,
        description: str | None = None,
        namespace_id: int | None = None,
        prediction_table_id: int | None | object = KEEP_PREDICTION,
    ) -> CatalogTableOut:
        """Update a catalog table's metadata."""
        self._require_manage("catalog_table", table_id)
        # Later reads show the target's name, so the association needs use on the target too.
        if prediction_table_id is not KEEP_PREDICTION and prediction_table_id is not None:
            self._require_use("catalog_table", prediction_table_id)
        if namespace_id is not None:
            self._require_namespace_writable(namespace_id)
        updated = self._tables.update_table(table_id, name, description, namespace_id, prediction_table_id)
        if namespace_id is not None:
            # Who reads a table follows its namespace, so the kernels' folders are checked again.
            from flowfile_core.catalog.services import kernel_tables

            kernel_tables.recheck()
        return updated

    def delete_table(self, table_id: int, delete_file: bool = False) -> None:
        """Delete a catalog table; optionally delete its managed storage (Delta dir / Parquet)."""
        self._require_manage("catalog_table", table_id)
        self._tables.delete_table(table_id, delete_file)

    # Virtual Flow Table operations

    def create_virtual_flow_table(
        self,
        name: str,
        owner_id: int,
        producer_registration_id: int,
        namespace_id: int | None = None,
        description: str | None = None,
        is_optimized: bool = False,
        schema_json: str | None = None,
        polars_plan: str | None = None,
        source_table_versions: str | None = None,
    ) -> CatalogTableOut:
        """Create a virtual flow table (non-materialised catalog entry)."""
        self._require_namespace_writable(namespace_id)
        return self._virtual_tables.create_virtual_flow_table(
            name,
            owner_id,
            producer_registration_id,
            namespace_id,
            description,
            is_optimized,
            schema_json,
            polars_plan,
            source_table_versions,
        )

    def update_virtual_flow_table(
        self,
        table_id: int,
        name: str | None = None,
        description: str | None = None,
        namespace_id: int | None = None,
        producer_registration_id: int | None = None,
        is_optimized: bool | None = None,
        schema_json: str | None = None,
        polars_plan: str | None = None,
        source_table_versions: str | None = _VERSIONS_UNSET,
    ) -> CatalogTableOut:
        """Update a virtual flow table's metadata or producer.

        ``source_table_versions=None`` clears the stored fingerprint; omitting
        the argument leaves it untouched (explicit-clear sentinel).
        """
        self._require_manage("catalog_table", table_id)
        if namespace_id is not None:
            self._require_namespace_writable(namespace_id)
        return self._virtual_tables.update_virtual_flow_table(
            table_id,
            name,
            description,
            namespace_id,
            producer_registration_id,
            is_optimized,
            schema_json,
            polars_plan,
            source_table_versions,
        )

    def fresh_versions_hash(self, table_id: int) -> str:
        """Post-resolution cache key for a virtual table's worker IPC snapshot."""
        return self._virtual_tables.fresh_versions_hash(table_id)

    def create_query_virtual_table(
        self,
        name: str,
        owner_id: int,
        sql_query: str,
        namespace_id: int | None = None,
        description: str | None = None,
        schema: list[dict] | None = None,
    ) -> CatalogTableOut:
        """Create a query-based virtual table from a SQL expression.

        A caller that already knows the result's columns passes them as ``schema`` (``[{"name", "dtype"}]``), and the
        query is not run to learn them.
        """
        self._require_namespace_writable(namespace_id)
        return self._virtual_tables.create_query_virtual_table(
            name, owner_id, sql_query, namespace_id, description, schema=schema
        )

    def update_query_virtual_table(
        self,
        table_id: int,
        name: str | None = None,
        description: str | None = None,
        namespace_id: int | None = None,
        sql_query: str | None = None,
    ) -> CatalogTableOut:
        """Update a query-based virtual table; re-derives schema if SQL changed."""
        self._require_manage("catalog_table", table_id)
        if namespace_id is not None:
            self._require_namespace_writable(namespace_id)
        return self._virtual_tables.update_query_virtual_table(table_id, name, description, namespace_id, sql_query)

    def resolve_query_virtual_table(
        self,
        table_id: int,
        user_id: int | None = None,
        _visited: set[int] | None = None,
        _depth: int = 0,
    ) -> pl.LazyFrame:
        """Resolve a query-based virtual table by executing its stored SQL."""
        return self._virtual_tables.resolve_query_virtual_table(
            table_id, user_id=user_id, _visited=_visited, _depth=_depth
        )

    def _resolve_table_for_sql_context(
        self,
        t: CatalogTable,
        user_id: int | None,
        visited: set[int] | None,
        depth: int,
    ) -> pl.LazyFrame | None:
        """Return a LazyFrame for a single referenced table when resolving a SQL context."""
        return self._virtual_tables._resolve_table_for_sql_context(t, user_id, visited, depth)

    def resolve_virtual_flow_table(
        self,
        table_id: int,
        user_id: int | None = None,
        run_location: Literal["remote", "local"] | None = None,
        node_logger: NodeLogger | None = None,
    ) -> pl.LazyFrame:
        """Resolve a virtual flow table to a LazyFrame (deserialised, query-derived, or worker-executed)."""
        return self._virtual_tables.resolve_virtual_flow_table(
            table_id, user_id=user_id, run_location=run_location, node_logger=node_logger
        )

    def materialize_table(
        self, table_id: int, user_id: int | None = None, kernel_id: str | None = None
    ) -> CatalogTableMaterializeResult:
        """Materialise a virtual table to a kernel-readable IPC file (worker-executed), in ``kernel_id``'s own
        folder when a kernel asks."""
        self._require_use("catalog_table", table_id)
        return self._virtual_tables.materialize_virtual_table(table_id, user_id=user_id, kernel_id=kernel_id)

    def get_table_preview(
        self,
        table_id: int,
        limit: int = DEFAULT_PREVIEW_LIMIT,
        version: int | None = None,
        user_id: int | None = None,
    ) -> CatalogTablePreview:
        """Read the first N rows from a catalog table (physical, virtual or Delta-versioned)."""
        self._require_use("catalog_table", table_id)
        return self._previews.get_table_preview(table_id, limit, version, user_id)

    def resolve_virtual_flow_table_preview(
        self,
        table_id: int,
        limit: int,
        user_id: int | None = None,
    ) -> CatalogTablePreview:
        """Resolve a virtual flow table and return a preview (worker-backed)."""
        self._require_use("catalog_table", table_id)
        return self._previews.resolve_virtual_flow_table_preview(table_id, limit, user_id)

    def get_table_history(
        self, table_id: int, limit: int | None = None, user_id: int | None = None
    ) -> DeltaTableHistory:
        """Return the version history for a Delta catalog table."""
        self._require_use("catalog_table", table_id)
        return self._previews.get_table_history(table_id, limit, user_id)

    def optimize_table(
        self, table_id: int, z_order_columns: list[str] | None = None, user_id: int | None = None
    ) -> OptimizeTableResponse:
        """Compact (and optionally Z-order) a Delta catalog table."""
        self._require_manage("catalog_table", table_id)
        return self._tables.optimize_table(table_id, z_order_columns, user_id=user_id)

    def vacuum_table(
        self,
        table_id: int,
        retention_hours: int = 168,
        dry_run: bool = True,
        force: bool = False,
        user_id: int | None = None,
    ) -> VacuumTableResponse:
        """Vacuum tombstoned files from a Delta catalog table."""
        self._require_manage("catalog_table", table_id)
        return self._tables.vacuum_table(
            table_id, retention_hours=retention_hours, dry_run=dry_run, force=force, user_id=user_id
        )

    def get_table_cdc_status(self, table_id: int, user_id: int | None = None) -> CdcStatusOut:
        """Change-tracking state and cursor positions for a catalog table."""
        self._require_use("catalog_table", table_id)
        return self._tables.get_cdc_status(table_id, user_id=user_id)

    def enable_table_cdc(self, table_id: int, user_id: int | None = None) -> CdcStatusOut:
        """Turn change tracking on for a catalog table (idempotent)."""
        self._require_manage("catalog_table", table_id)
        return self._tables.enable_cdc(table_id, user_id=user_id)

    def reset_table_cdc_cursor(
        self, table_id: int, consumer_key: str, to: str | int = "now", user_id: int | None = None
    ) -> CdcCursorOut:
        """Move one consumer's cursor to head, to the start of the tracked history, or a version."""
        self._require_manage_cdc_cursor(table_id, consumer_key)
        return self._tables.reset_cdc_cursor(table_id, consumer_key, to, user_id=user_id)

    def commit_table_cdc_cursor(
        self, table_id: int, commit: CdcCursorCommitRequest, owner_id: int | None
    ) -> CdcCursorOut:
        """Record a consumer's read of the table's changes up to ``commit.last_version``, as a run's reader does.

        ``owner_id`` owns a cursor this commit creates, or one nobody owns yet; a cursor that has an owner keeps it,
        so a commit never hands the caller the owner's right to reset or delete it. A flow's cursor takes more than
        reading the table (``_require_commit_cdc_cursor``).
        """
        self.get_table(table_id)
        fields = commit.model_dump(exclude={"consumer_key", "last_version"})
        existing = self.repo.get_cdc_cursor(table_id, commit.consumer_key)
        self._require_commit_cdc_cursor(table_id, commit.consumer_key, existing)
        owner = owner_id if existing is None or existing.owner_id is None else None
        cursor = self.repo.upsert_cdc_cursor(
            table_id, commit.consumer_key, commit.last_version, owner_id=owner, **fields
        )
        return CdcCursorOut.model_validate(cursor)

    def delete_table_cdc_cursor(self, table_id: int, consumer_key: str) -> None:
        """Forget one consumer's cursor."""
        self._require_manage_cdc_cursor(table_id, consumer_key)
        self._tables.delete_cdc_cursor(table_id, consumer_key)

    def _reloaded_table_out(self, table_id: int, user_id: int | None) -> CatalogTableOut:
        """Re-read a table as a fully enriched, access-stamped DTO after a write.

        ``overwrite_table_data`` knows neither the caller nor the sharing filter, so its
        DTO carries ``is_favorite=False`` and no ``access``. A remote catalog's row is read again from it.
        """
        if remote_of(table_id) is not None:
            return table_row(self.repo, table_id, user_id)
        return self._stamp_access([self._tables.get_table(table_id, user_id)], "catalog_table")[0]

    def apply_table_edits(
        self,
        table_id: int,
        edits: CatalogTableEditsRequest,
        edited_by: str | None = None,
        user_id: int | None = None,
    ) -> CatalogTableEditsResponse:
        """Apply keyed row edits from the catalog edit surface (manage-gated, like overwrite)."""
        self._require_manage("catalog_table", table_id)
        _, result = self._tables.apply_table_edits(
            table_id,
            key_columns=edits.key_columns,
            expected_version=edits.expected_version,
            upsert_columns=edits.upsert_columns,
            upsert_rows=edits.upsert_rows,
            new_columns=[c.model_dump() for c in edits.new_columns],
            delete_keys=edits.delete_keys,
            edited_by=edited_by,
            user_id=user_id,
        )
        return CatalogTableEditsResponse(
            table=self._reloaded_table_out(table_id, user_id),
            rows_upserted=result.get("rows_upserted", 0),
            rows_deleted=result.get("rows_deleted", 0),
            new_version=result.get("new_version"),
        )

    def add_table_key_column(
        self,
        table_id: int,
        column_name: str = "record_id",
        expected_version: int | None = None,
        user_id: int | None = None,
    ) -> CatalogTableKeyColumnResponse:
        """Mint a sequential row-id column so a keyless table becomes editable."""
        self._require_manage("catalog_table", table_id)
        _, result = self._tables.add_table_key_column(
            table_id, column_name=column_name, expected_version=expected_version, user_id=user_id
        )
        return CatalogTableKeyColumnResponse(
            table=self._reloaded_table_out(table_id, user_id),
            column_name=column_name,
            new_version=result.get("new_version"),
        )

    def restore_table_version(
        self,
        table_id: int,
        version: int,
        expected_version: int | None = None,
        restored_by: str | None = None,
        user_id: int | None = None,
    ) -> CatalogTableRestoreResponse:
        """Restore a table to an earlier Delta version (manage-gated, like overwrite)."""
        self._require_manage("catalog_table", table_id)
        _, result = self._tables.restore_table_version(
            table_id, version, expected_version=expected_version, restored_by=restored_by
        )
        return CatalogTableRestoreResponse(
            table=self._reloaded_table_out(table_id, user_id),
            restored_version=result.get("restored_version", version),
            new_version=result.get("new_version"),
        )

    def add_table_favorite(self, user_id: int, table_id: int) -> TableFavorite:
        """Add a table to the user's favourites (idempotent)."""
        self._require_use("catalog_table", table_id)
        return self._tables.add_table_favorite(user_id, table_id)

    def remove_table_favorite(self, user_id: int, table_id: int) -> None:
        """Remove a table from the user's favourites."""
        self._tables.remove_table_favorite(user_id, table_id)

    def list_table_favorites(self, user_id: int) -> list[CatalogTableOut]:
        """List all tables the user has favourited, enriched."""
        tables = self._filter_by_access(self._tables.list_table_favorites(user_id), "catalog_table")
        return self._stamp_access(tables, "catalog_table")

    def _schedule_to_out(self, schedule: FlowSchedule) -> FlowScheduleOut:
        """Convert a FlowSchedule ORM row to its DTO, populating trigger info."""
        return self._schedules._schedule_to_out(schedule)

    def create_schedule(
        self,
        registration_id: int,
        owner_id: int,
        schedule_type: str,
        interval_seconds: int | None = None,
        cron_expression: str | None = None,
        cron_timezone: str | None = None,
        trigger_table_id: int | None = None,
        trigger_table_ids: list[int] | None = None,
        enabled: bool = True,
        name: str | None = None,
        description: str | None = None,
        backend: str | None = None,
    ) -> FlowScheduleOut:
        """Create a new schedule (interval, cron, table_trigger or table_set_trigger) for a flow."""
        # Use suffices: the schedule runs as its creator, so it resolves secrets and connections as them.
        self._require_use("flow", registration_id)
        return self._schedules.create_schedule(
            registration_id=registration_id,
            owner_id=owner_id,
            schedule_type=schedule_type,
            interval_seconds=interval_seconds,
            cron_expression=cron_expression,
            cron_timezone=cron_timezone,
            trigger_table_id=trigger_table_id,
            trigger_table_ids=trigger_table_ids,
            enabled=enabled,
            name=name,
            description=description,
            backend=backend,
        )

    def update_schedule(
        self,
        schedule_id: int,
        enabled: bool | None = None,
        interval_seconds: int | None = None,
        cron_expression: str | None = None,
        cron_timezone: str | None = None,
        name: str | None = None,
        description: str | None = None,
        backend: str | None = None,
    ) -> FlowScheduleOut:
        """Update a schedule's enabled flag, interval, cron expression/timezone, name, description or backend."""
        self._require_manage_schedule(schedule_id)
        return self._schedules.update_schedule(
            schedule_id=schedule_id,
            enabled=enabled,
            interval_seconds=interval_seconds,
            cron_expression=cron_expression,
            cron_timezone=cron_timezone,
            name=name,
            description=description,
            backend=backend,
        )

    def delete_schedule(self, schedule_id: int) -> None:
        """Delete a schedule and its associated trigger table links."""
        self._require_manage_schedule(schedule_id)
        self._schedules.delete_schedule(schedule_id)

    def get_schedule(self, schedule_id: int) -> FlowScheduleOut:
        """Get a schedule by ID."""
        schedule = self._schedules.get_schedule(schedule_id)
        if self._restricted and schedule.owner_id != self.access.user_id:
            self._require_use("flow", schedule.registration_id)
        return schedule

    def list_schedules(self, registration_id: int | None = None) -> list[FlowScheduleOut]:
        """List schedules, optionally filtered by flow."""
        if self._restricted and registration_id is not None:
            # Same fail-fast contract as list_runs: by-flow listing needs use on the flow.
            self._require_use("flow", registration_id)
        schedules = self._schedules.list_schedules(registration_id)
        if self._restricted and registration_id is None:
            allowed = self.access.accessible_ids("flow")
            user_id = self.access.user_id
            schedules = [s for s in schedules if s.owner_id == user_id or s.registration_id in allowed]
        return schedules

    # Trigger schedule now

    def _spawn_flow_subprocess(self, flow_path: str, run_id: int) -> int | None:
        """Fire-and-forget a ``flowfile run flow`` subprocess; returns the child PID or None."""
        return self._runs._spawn_flow_subprocess(flow_path, run_id)

    def _spawn_flow_run(
        self,
        flow: FlowRegistration,
        user_id: int,
        run_type: RunType,
        schedule_id: int | None = None,
    ) -> FlowRun:
        """Create a FlowRun record and spawn the subprocess; mark failed on spawn error."""
        return self._runs.spawn_flow_run(flow, user_id, run_type, schedule_id)

    def run_flow_now(self, registration_id: int, user_id: int) -> FlowRunOut:
        """Trigger a registered flow immediately without a schedule."""
        self._require_use("flow", registration_id)
        return self._runs.run_flow_now(registration_id, user_id)

    def trigger_schedule_now(self, schedule_id: int, user_id: int, *, suppress_telemetry: bool = False) -> FlowRunOut:
        """Manually trigger a scheduled flow immediately."""
        if self._restricted:
            schedule = self._schedules.get_schedule(schedule_id)
            self._require_use("flow", schedule.registration_id)
        return self._schedules.trigger_schedule_now(schedule_id, user_id, suppress_telemetry=suppress_telemetry)

    # Active runs + cancel

    def list_active_runs(self) -> list[ActiveFlowRun]:
        """List all currently running flows (``ended_at IS NULL``) the caller may see."""
        return self._runs.list_active_runs()

    def cancel_run(self, run_id: int) -> None:
        """Cancel a run that has not ended: mark it cancelled and terminate its subprocess."""
        self._require_use_run(run_id)
        self._runs.cancel_run(run_id)

    # Dashboard / Stats

    def get_catalog_stats(self, user_id: int) -> CatalogStats:
        """Return an overview of the catalog for the dashboard."""
        return self._stats.get_catalog_stats(user_id)

    # SQL Query

    def resolve_all_delta_tables(self) -> dict[str, str]:
        """Return a mapping of logical table name → directory name for LOCAL Delta catalog tables
        (object-storage tables are excluded)."""
        return self._virtual_tables.resolve_all_delta_tables()

    def resolve_all_queryable_tables(self) -> tuple[dict[str, str], dict[str, int]]:
        """Return Delta + virtual name maps, keyed by qualified name and by bare name (when unique)."""
        return self._virtual_tables.resolve_all_queryable_tables()

    def execute_sql_query(
        self, query: str, max_rows: int = DEFAULT_SQL_MAX_ROWS, user_id: int | None = None
    ) -> SqlQueryResult:
        """Execute a SQL query against all catalog tables (physical + virtual) via the worker."""
        accessible = self.access.accessible_ids("catalog_table") if self._restricted else None
        return self._sql.execute_sql_query(query, max_rows, user_id, accessible_table_ids=accessible)

    def execute_remote_sql_query(
        self, query: str, max_rows: int = DEFAULT_SQL_MAX_ROWS, user_id: int | None = None
    ) -> SqlQueryResult:
        """Execute a SQL query against the remote catalog's tables alone, whatever names this catalog's tables have."""
        return self._sql.execute_sql_query(query, max_rows, user_id, accessible_table_ids=set())

    def save_sql_query_as_flow(
        self,
        query: str,
        name: str,
        owner_id: int,
        namespace_id: int | None = None,
        description: str | None = None,
        used_tables: list[str] | None = None,
    ) -> int:
        """Create a registered flow from a SQL query and return the registration ID."""
        self._require_namespace_writable(namespace_id)
        # Only tables the caller may read, so the generated flow can't exfiltrate another user's table.
        accessible = self.access.accessible_ids("catalog_table") if self._restricted else None
        return self._sql.save_sql_query_as_flow(
            query, name, owner_id, namespace_id, description, used_tables, accessible_table_ids=accessible
        )

    def sql_query_flow_data(
        self,
        query: str,
        name: str,
        namespace_id: int | None = None,
        used_tables: list[str] | None = None,
        readers: list[dict] | None = None,
    ) -> dict:
        """The flow :meth:`save_sql_query_as_flow` saves, built and not saved, so no namespace need be writable.
        ``readers``: the reader nodes' settings, in place of ``used_tables``, for tables this catalog does not keep."""
        accessible = self.access.accessible_ids("catalog_table") if self._restricted else None
        return self._sql.sql_query_flow_data(
            query, name, namespace_id, used_tables=used_tables, accessible_table_ids=accessible, readers=readers
        )

    # Visualizations

    def list_visualizations_for_table(self, table_id: int, user_id: int | None = None) -> list[VisualizationOut]:
        """List visualizations bound to a specific catalog table."""
        self._require_use("catalog_table", table_id)
        return self._charts_out(self._visualizations.list_visualizations_for_table(table_id, user_id))

    def list_visualization_library(self, user_id: int | None = None) -> list[VisualizationOut]:
        """Return all saved visualizations as catalog library entries (specs omitted)."""
        vizzes = self._visualizations.list_visualization_library(user_id)
        if self._restricted:
            viz_ids = self.access.accessible_ids("visualization")  # own ∪ granted (+ ns-inherited)
            table_ids = self.access.accessible_ids("catalog_table")
            vizzes = [v for v in vizzes if v.id in viz_ids or (v.catalog_table_id in table_ids)]
        return self._charts_out(vizzes)

    def get_visualization(self, viz_id: int, user_id: int | None = None) -> VisualizationOut:
        """Get a single visualization by ID."""
        self._require_use_visualization(viz_id)
        return self._charts_out([self._visualizations.get_visualization(viz_id, user_id)])[0]

    _validate_thumbnail = staticmethod(validate_thumbnail)
    _validate_viz_source = staticmethod(validate_viz_source)

    def create_visualization(self, payload: VisualizationCreate, user_id: int) -> VisualizationOut:
        """Create a new visualization (table-source or sql-source)."""
        if payload.catalog_table_id is not None:
            self._require_use("catalog_table", payload.catalog_table_id)
        # A None namespace_id defaults to the source table's, which the use check above covers.
        self._require_namespace_writable(payload.namespace_id)
        if payload.dashboard_id is not None:
            self._require_manage_dashboard(payload.dashboard_id)
        return self._charts_out([self._visualizations.create_visualization(payload, user_id)])[0]

    def update_visualization(self, viz_id: int, payload: VisualizationUpdate, user_id: int) -> VisualizationOut:
        """Update a visualization's spec, name, namespace or thumbnail."""
        self._require_manage_visualization(viz_id)
        if payload.catalog_table_id is not None:
            self._require_use("catalog_table", payload.catalog_table_id)
        if payload.namespace_id is not None:
            self._require_namespace_writable(payload.namespace_id)
        return self._charts_out([self._visualizations.update_visualization(viz_id, payload, user_id)])[0]

    def delete_visualization(self, viz_id: int, user_id: int) -> None:
        """Delete a visualization by ID."""
        self._require_manage_visualization(viz_id)
        self._visualizations.delete_visualization(viz_id, user_id)

    def detach_visualization(self, viz_id: int, user_id: int) -> VisualizationOut:
        """Make a dashboard's chart a chart of its own. Open to whoever manages the chart or its dashboard."""
        try:
            self._require_manage_visualization(viz_id)
        except NotAuthorizedError:
            viz = self.repo.get_visualization(viz_id)
            if viz is None or viz.dashboard_id is None:
                raise
            self._require_manage_dashboard(viz.dashboard_id)
        return self._charts_out([self._visualizations.detach_visualization(viz_id, user_id)])[0]

    def list_notebooks(self, user_id: int | None = None) -> list[NotebookSummaryOut]:
        """List saved notebooks (own ∪ granted in restricted mode)."""
        notebooks = self._notebooks.list_notebooks(user_id)
        notebooks = self._filter_by_access(notebooks, "catalog_notebook")
        return self._stamp_access(notebooks, "catalog_notebook")

    def get_notebook(self, notebook_id: int, user_id: int | None = None) -> NotebookOut:
        """Get a single notebook by ID."""
        self._require_use_notebook(notebook_id)
        return self._stamp_access([self._notebooks.get_notebook(notebook_id, user_id)], "catalog_notebook")[0]

    def create_notebook(self, payload: NotebookCreate, user_id: int) -> NotebookOut:
        """Create a new notebook in a writable namespace."""
        self._require_namespace_writable(payload.namespace_id)
        return self._notebooks.create_notebook(payload, user_id)

    def update_notebook(self, notebook_id: int, payload: NotebookUpdate, user_id: int) -> NotebookOut:
        """Update a notebook's name, cells, namespace or default kernel."""
        self._require_manage_notebook(notebook_id)
        if payload.namespace_id is not None:
            self._require_namespace_writable(payload.namespace_id)
        return self._notebooks.update_notebook(notebook_id, payload, user_id)

    def delete_notebook(self, notebook_id: int, user_id: int) -> None:
        """Delete a notebook by ID."""
        self._require_manage_notebook(notebook_id)
        self._notebooks.delete_notebook(notebook_id, user_id)

    # Dashboards

    def list_dashboards(self, user_id: int | None = None) -> list[DashboardOut]:
        """List all dashboards."""
        dashboards = self._visualizations.list_dashboards(user_id)
        if self._restricted:
            allowed = self.access.accessible_ids("dashboard")  # own ∪ granted (+ ns-inherited)
            dashboards = [d for d in dashboards if d.id in allowed]
        return self._stamp_access(dashboards, "dashboard")

    def get_dashboard(self, dashboard_id: int, user_id: int | None = None) -> DashboardOut:
        """Get a dashboard by ID."""
        self._require_use_dashboard(dashboard_id)
        return self._stamp_access([self._visualizations.get_dashboard(dashboard_id, user_id)], "dashboard")[0]

    def create_dashboard(self, payload: DashboardCreate, user_id: int) -> DashboardOut:
        """Create a new dashboard."""
        self._require_namespace_writable(payload.namespace_id)
        return self._stamp_access([self._visualizations.create_dashboard(payload, user_id)], "dashboard")[0]

    def update_dashboard(self, dashboard_id: int, payload: DashboardUpdate, user_id: int) -> DashboardOut:
        """Update a dashboard's name, layout, namespace or description."""
        self._require_manage_dashboard(dashboard_id)
        if payload.namespace_id is not None:
            self._require_namespace_writable(payload.namespace_id)
        return self._stamp_access([self._visualizations.update_dashboard(dashboard_id, payload, user_id)], "dashboard")[
            0
        ]

    def delete_dashboard(self, dashboard_id: int, user_id: int) -> None:
        """Delete a dashboard by ID, with the charts that belong to it."""
        self._require_manage_dashboard(dashboard_id)
        self._visualizations.delete_dashboard(dashboard_id, user_id)

    def prune_dashboard_charts(self, dashboard_id: int, user_id: int) -> DashboardChartPruneOut:
        """Remove the dashboard's own charts that its layout no longer uses."""
        self._require_manage_dashboard(dashboard_id)
        return self._visualizations.prune_dashboard_charts(dashboard_id, user_id)

    # Compute

    def compute_saved_visualization_rows(
        self,
        viz_id: int,
        max_rows: int | None,
        user_id: int,
        payload: dict | None = None,
    ) -> VisualizationComputeResponse:
        """Compute rows for a saved viz against its embedded source via the worker."""
        self._require_use_visualization(viz_id)
        return self._visualizations.compute_saved_visualization_rows(viz_id, max_rows, user_id, payload)

    def get_visualization_fields_for_viz(self, viz_id: int, user_id: int) -> VisualizationFieldsResponse:
        """Return the list of fields available for a saved visualization's source."""
        self._require_use_visualization(viz_id)
        return self._visualizations.get_visualization_fields_for_viz(viz_id, user_id)

    def compute_ad_hoc_visualization(
        self,
        source: VizSourceDescriptor,
        payload: dict,
        max_rows: int | None,
        user_id: int,
    ) -> VisualizationComputeResponse:
        """Compute rows for an ad-hoc viz source via the worker."""
        self._require_use_viz_source(source)
        return self._visualizations.compute_ad_hoc_visualization(source, payload, max_rows, user_id)

    def get_visualization_fields(self, source: VizSourceDescriptor, user_id: int) -> VisualizationFieldsResponse:
        """Return the list of fields available for a viz source descriptor."""
        self._require_use_viz_source(source)
        return self._visualizations.get_visualization_fields(source, user_id)

    def get_table_column_stats(
        self,
        table_id: int,
        column: str,
        limit: int,
        user_id: int,
    ) -> ColumnStatsResponse:
        """Return distinct values plus min/max for a single column on a catalog table."""
        self._require_use("catalog_table", table_id)
        return self._visualizations.get_table_column_stats(table_id, column, limit, user_id)

    def stored_table_plan(
        self, table_id: int, user_id: int | None, backend: ComputeBackend | None = None
    ) -> pl.LazyFrame:
        """A lazy scan of a stored table's rows for a caller who may use it; a plan to send to ``backend``.

        Raises:
            ValueError: The table is virtual, names no stored data, or is on local disk while ``backend`` does not
                read this server's files.
            ComputeError: ``backend`` had to be asked what it reads and did not answer.
        """
        self._require_use("catalog_table", table_id)
        return stored_table_scan(table_row(self.repo, table_id, user_id), user_id, backend)


# Backward-compatible re-export under the underscore name.
_format_pyarrow_preview = format_pyarrow_preview
