"""Data-access abstraction for the Catalog system.

Defines a ``CatalogRepository`` :pep:`544` Protocol and provides a concrete
``SQLAlchemyCatalogRepository`` implementation backed by SQLAlchemy.
"""

from __future__ import annotations

from collections.abc import Collection
from datetime import datetime, timedelta
from typing import Protocol, runtime_checkable

from sqlalchemy import case, func, or_, select
from sqlalchemy.orm import Session

from flowfile_core.auth import sharing
from flowfile_core.catalog.constants import KEPT_ELSEWHERE_FORMAT
from flowfile_core.database.models import (
    ApiConsumer,
    ApiConsumerEndpoint,
    CatalogCdcCursor,
    CatalogDashboard,
    CatalogNamespace,
    CatalogNotebook,
    CatalogTable,
    CatalogTableReadLink,
    CatalogVisualization,
    DeltaShareTable,
    ExternalCatalog,
    FlowApiEndpoint,
    FlowApiKey,
    FlowFavorite,
    FlowFollow,
    FlowRegistration,
    FlowRun,
    FlowSchedule,
    GlobalArtifact,
    NotificationRule,
    RunType,
    ScheduleTriggerTable,
    TableFavorite,
)
from shared.storage_config import flow_file_key, flow_path_spellings


def tables_kept_here():
    """The clause that leaves out the rows of tables a catalog kept elsewhere keeps.

    Such a row exists only so read and write lineage can name the table: it has no path, no row count and no
    Delta log, and the tree lists those tables live from their catalog. Every listing, count and name lookup of
    tables applies this; reads by id and the lineage queries do not.
    """
    return CatalogTable.storage_format != KEPT_ELSEWHERE_FORMAT


# ---------------------------------------------------------------------------
# Repository Protocol
# ---------------------------------------------------------------------------


@runtime_checkable
class CatalogRepository(Protocol):
    """Abstract interface for catalog data access.

    Any class that satisfies this protocol can be used by ``CatalogService``,
    enabling easy unit-testing with mock implementations.
    """

    # -- Namespace operations ------------------------------------------------

    def get_namespace(self, namespace_id: int) -> CatalogNamespace | None: ...

    def get_namespace_by_name(self, name: str, parent_id: int | None) -> CatalogNamespace | None: ...

    def list_namespaces(self, parent_id: int | None = None) -> list[CatalogNamespace]: ...

    def list_root_namespaces(self) -> list[CatalogNamespace]: ...

    def list_child_namespaces(self, parent_id: int) -> list[CatalogNamespace]: ...

    def create_namespace(self, ns: CatalogNamespace) -> CatalogNamespace: ...

    def update_namespace(self, ns: CatalogNamespace) -> CatalogNamespace: ...

    def delete_namespace(self, namespace_id: int) -> None: ...

    def count_children(self, namespace_id: int) -> int: ...

    def get_root_namespace(self, namespace_id: int) -> CatalogNamespace | None: ...

    def count_physical_tables_under_namespace(self, namespace_id: int) -> int: ...

    # -- Catalogs kept elsewhere --

    def get_external_catalog(self, namespace_id: int) -> ExternalCatalog | None: ...

    def get_external_catalog_by_name(self, name: str) -> list[ExternalCatalog]: ...

    def list_external_catalogs(self) -> list[ExternalCatalog]: ...

    def create_external_catalog(self, row: ExternalCatalog) -> ExternalCatalog: ...

    def update_external_catalog(self, row: ExternalCatalog) -> ExternalCatalog: ...

    def delete_external_catalog(self, namespace_id: int) -> None: ...

    # -- Flow registration operations ----------------------------------------

    def get_flow(self, registration_id: int) -> FlowRegistration | None: ...

    def get_flow_by_name(self, name: str, namespace_id: int) -> FlowRegistration | None: ...

    def get_flow_by_uuid(self, flow_uuid: str) -> FlowRegistration | None: ...

    def list_flows_by_name(self, name: str, namespace_id: int | None = None) -> list[FlowRegistration]: ...

    def get_flow_by_path(self, flow_path: str) -> FlowRegistration | None: ...

    def count_flows_by_path(self, flow_path: str) -> int: ...

    def list_flows(
        self,
        namespace_id: int | None = None,
        owner_id: int | None = None,
    ) -> list[FlowRegistration]: ...

    def list_flows_by_ids(self, registration_ids: list[int]) -> list[FlowRegistration]: ...

    def create_flow(self, reg: FlowRegistration) -> FlowRegistration: ...

    def update_flow(self, reg: FlowRegistration) -> FlowRegistration: ...

    def list_flows_by_path(self, flow_path: str) -> list[FlowRegistration]: ...

    def delete_flow(self, registration_id: int) -> None: ...

    def count_flows_in_namespace(self, namespace_id: int) -> int: ...

    def count_active_artifacts_for_flow(self, registration_id: int) -> int: ...

    # -- Artifact operations -------------------------------------------------

    def list_artifacts_for_namespace(self, namespace_id: int) -> list[GlobalArtifact]: ...

    def artifact_version_counts_for_namespace(self, namespace_id: int) -> dict[str, int]: ...

    def list_artifacts_for_flow(self, registration_id: int) -> list[GlobalArtifact]: ...

    def count_all_active_artifacts(self) -> int: ...

    def bulk_get_artifact_counts(self, flow_ids: list[int]) -> dict[int, int]: ...

    # -- Run operations ------------------------------------------------------

    def get_run(self, run_id: int) -> FlowRun | None: ...

    def list_runs(
        self,
        registration_id: int | None = None,
        schedule_id: int | None = None,
        run_type: RunType | None = None,
        limit: int = 50,
        offset: int = 0,
        search: str | None = None,
        *,
        visible_user_id: int | None = None,
        visible_flow_ids: Collection[int] = (),
        visible_namespace_ids: Collection[int] = (),
    ) -> list[FlowRun]: ...

    def create_run(self, run: FlowRun) -> FlowRun: ...

    def update_run(self, run: FlowRun) -> FlowRun: ...

    def count_runs(
        self,
        registration_id: int | None = None,
        schedule_id: int | None = None,
        run_type: RunType | None = None,
        *,
        visible_user_id: int | None = None,
        visible_flow_ids: Collection[int] = (),
        visible_namespace_ids: Collection[int] = (),
    ) -> int: ...

    def count_runs_by_status(
        self,
        registration_id: int | None = None,
        schedule_id: int | None = None,
        run_type: RunType | None = None,
        search: str | None = None,
        *,
        visible_user_id: int | None = None,
        visible_flow_ids: Collection[int] = (),
        visible_namespace_ids: Collection[int] = (),
    ) -> dict[str, int]: ...

    # -- Favorites -----------------------------------------------------------

    def get_favorite(self, user_id: int, registration_id: int) -> FlowFavorite | None: ...

    def add_favorite(self, fav: FlowFavorite) -> FlowFavorite: ...

    def remove_favorite(self, user_id: int, registration_id: int) -> None: ...

    def list_favorites(self, user_id: int) -> list[FlowFavorite]: ...

    def count_favorites(self, user_id: int) -> int: ...

    # -- Follows -------------------------------------------------------------

    def get_follow(self, user_id: int, registration_id: int) -> FlowFollow | None: ...

    def add_follow(self, follow: FlowFollow) -> FlowFollow: ...

    def remove_follow(self, user_id: int, registration_id: int) -> None: ...

    def list_follows(self, user_id: int) -> list[FlowFollow]: ...

    # -- Aggregate helpers ---------------------------------------------------

    def count_run_for_flow(self, registration_id: int) -> int: ...

    def last_run_for_flow(self, registration_id: int) -> FlowRun | None: ...

    def count_catalog_namespaces(self) -> int: ...

    def count_all_flows(self) -> int: ...

    # -- Catalog table operations -----------------------------------------------

    def get_table(self, table_id: int) -> CatalogTable | None: ...

    def get_table_fresh(self, table_id: int) -> CatalogTable | None: ...

    def get_table_by_name(self, name: str, namespace_id: int | None) -> CatalogTable | None: ...

    def list_tables_by_name(self, name: str) -> list[CatalogTable]: ...

    def list_tables(self, namespace_id: int | None = None) -> list[CatalogTable]: ...

    def list_tables_for_namespace(self, namespace_id: int) -> list[CatalogTable]: ...

    def list_table_locations(self) -> list[tuple[int, str]]: ...

    def create_table(self, table: CatalogTable) -> CatalogTable: ...

    def update_table(self, table: CatalogTable) -> CatalogTable: ...

    def delete_table(self, table_id: int) -> None: ...

    def set_cdc_enabled(self, table_id: int, enabled_version: int | None) -> CatalogTable | None: ...

    def get_cdc_cursor(self, table_id: int, consumer_key: str) -> CatalogCdcCursor | None: ...

    def list_cdc_cursors(self, table_id: int) -> list[CatalogCdcCursor]: ...

    def upsert_cdc_cursor(
        self,
        table_id: int,
        consumer_key: str,
        last_version: int,
        *,
        last_commit_timestamp: datetime | None = None,
        owner_id: int | None = None,
        consumer_label: str | None = None,
        table_path: str | None = None,
        last_run_id: int | None = None,
    ) -> CatalogCdcCursor: ...

    def reset_cdc_cursor(self, table_id: int, consumer_key: str, last_version: int) -> CatalogCdcCursor | None: ...

    def delete_cdc_cursor(self, table_id: int, consumer_key: str) -> bool: ...

    def count_tables_in_namespace(self, namespace_id: int) -> int: ...

    def count_all_tables(self) -> int: ...

    # -- Virtual table helpers -----------------------------------------------

    def list_virtual_tables(self, namespace_id: int | None = None) -> list[CatalogTable]: ...

    def get_virtual_table_by_producer(self, registration_id: int) -> CatalogTable | None: ...

    def get_virtual_table_by_producer_and_name(
        self, registration_id: int, name: str, namespace_id: int | None
    ) -> CatalogTable | None: ...

    def count_virtual_tables(self) -> int: ...

    # -- Table Favorites -----------------------------------------------------

    def get_table_favorite(self, user_id: int, table_id: int) -> TableFavorite | None: ...

    def add_table_favorite(self, fav: TableFavorite) -> TableFavorite: ...

    def remove_table_favorite(self, user_id: int, table_id: int) -> None: ...

    def list_table_favorites(self, user_id: int) -> list[TableFavorite]: ...

    def count_table_favorites(self, user_id: int) -> int: ...

    # -- Bulk enrichment helpers (for N+1 elimination) -----------------------

    def bulk_get_favorite_flow_ids(self, user_id: int, flow_ids: list[int]) -> set[int]: ...

    def bulk_get_follow_flow_ids(self, user_id: int, flow_ids: list[int]) -> set[int]: ...

    def bulk_get_run_stats(self, flow_ids: list[int]) -> dict[int, tuple[int, FlowRun | None]]: ...

    def bulk_get_favorite_table_ids(self, user_id: int, table_ids: list[int]) -> set[int]: ...

    def list_tables_for_flow(self, registration_id: int) -> list[CatalogTable]: ...

    def bulk_get_tables_for_flows(self, flow_ids: list[int]) -> dict[int, list[CatalogTable]]: ...

    def replace_read_links(self, registration_id: int, table_ids: Collection[int]) -> None: ...

    def list_readers_for_table(self, table_id: int) -> list[FlowRegistration]: ...

    def list_read_tables_for_flow(self, registration_id: int) -> list[CatalogTable]: ...

    def bulk_get_read_tables_for_flows(self, flow_ids: list[int]) -> dict[int, list[CatalogTable]]: ...

    # -- Schedule operations -------------------------------------------------

    def get_schedule(self, schedule_id: int) -> FlowSchedule | None: ...

    def list_schedules(
        self,
        registration_id: int | None = None,
        enabled_only: bool = False,
    ) -> list[FlowSchedule]: ...

    def create_schedule(self, schedule: FlowSchedule) -> FlowSchedule: ...

    def update_schedule(self, schedule: FlowSchedule) -> FlowSchedule: ...

    def delete_schedule(self, schedule_id: int) -> None: ...

    def count_schedules(self) -> int: ...

    # -- Active run operations -----------------------------------------------

    def list_active_runs(
        self,
        *,
        visible_user_id: int | None = None,
        visible_flow_ids: Collection[int] = (),
        visible_namespace_ids: Collection[int] = (),
    ) -> list[FlowRun]: ...

    def cancel_active_run(self, run_id: int, now: datetime) -> bool: ...

    def has_active_run(self, registration_id: int) -> bool: ...

    def list_due_interval_schedules(self) -> list[FlowSchedule]: ...

    # -- Visualizations ------------------------------------------------------

    def list_visualizations(self, catalog_table_id: int) -> list[CatalogVisualization]: ...

    def list_all_visualizations(self) -> list[CatalogVisualization]: ...

    def list_dashboard_visualizations(self, dashboard_id: int) -> list[CatalogVisualization]: ...

    def get_visualization(self, viz_id: int) -> CatalogVisualization | None: ...

    def get_visualization_by_name(self, catalog_table_id: int, name: str) -> CatalogVisualization | None: ...

    def create_visualization(self, viz: CatalogVisualization) -> CatalogVisualization: ...

    def update_visualization(self, viz: CatalogVisualization) -> CatalogVisualization: ...

    def stamp_visualization_updated_at(
        self, viz_id: int, expected: datetime | None, stamp: datetime
    ) -> bool: ...

    def delete_visualization(self, viz_id: int) -> None: ...

    # -- Dashboards ----------------------------------------------------------

    def list_dashboards(self) -> list[CatalogDashboard]: ...

    def get_dashboard(self, dashboard_id: int) -> CatalogDashboard | None: ...

    def create_dashboard(self, dashboard: CatalogDashboard) -> CatalogDashboard: ...

    def update_dashboard(self, dashboard: CatalogDashboard) -> CatalogDashboard: ...

    def bump_dashboard_layout_version(self, dashboard_id: int, expected: int | None) -> bool: ...

    def delete_dashboard(self, dashboard_id: int) -> None: ...

    # -- Notebooks -----------------------------------------------------------

    def list_notebooks(self) -> list[CatalogNotebook]: ...

    def get_notebook(self, notebook_id: int) -> CatalogNotebook | None: ...

    def get_notebook_by_name(self, namespace_id: int | None, name: str) -> CatalogNotebook | None: ...

    def create_notebook(self, notebook: CatalogNotebook) -> CatalogNotebook: ...

    def update_notebook(self, notebook: CatalogNotebook) -> CatalogNotebook: ...

    def delete_notebook(self, notebook_id: int) -> None: ...

    def count_notebooks_in_namespace(self, namespace_id: int) -> int: ...

    def list_table_trigger_schedules(self) -> list[FlowSchedule]: ...

    def list_table_trigger_schedules_for_table(self, table_id: int) -> list[FlowSchedule]: ...

    def get_trigger_table_ids(self, schedule_id: int) -> list[int]: ...

    def set_trigger_table_ids(self, schedule_id: int, table_ids: list[int]) -> None: ...

    def delete_trigger_table_ids(self, schedule_id: int) -> None: ...


# ---------------------------------------------------------------------------
# SQLAlchemy implementation
# ---------------------------------------------------------------------------


class SQLAlchemyCatalogRepository:
    """Concrete ``CatalogRepository`` backed by a SQLAlchemy ``Session``."""

    def __init__(self, db: Session) -> None:
        self._db = db

    # -- Namespace operations ------------------------------------------------

    def get_namespace(self, namespace_id: int) -> CatalogNamespace | None:
        return self._db.get(CatalogNamespace, namespace_id)

    def get_namespace_by_name(
        self, name: str, parent_id: int | None, owner_id: int | None = None, include_public: bool = False
    ) -> CatalogNamespace | None:
        """Resolve a namespace by (name, parent). With ``owner_id`` the lookup is owner-scoped (a row
        owned by another user is invisible). When ``include_public`` is also set and the owner has no
        such row, fall back to an existing ``is_public=True`` row of that name/parent owned by anyone
        (the seeded ``General``/``default``/... system namespaces) so a non-seed user importing a
        project can resolve the public namespace for READ/placement — the caller must never mutate it."""
        q = self._db.query(CatalogNamespace).filter_by(name=name, parent_id=parent_id)
        if owner_id is not None:
            owned = q.filter(CatalogNamespace.owner_id == owner_id).first()
            if owned is not None or not include_public:
                return owned
            return q.filter(CatalogNamespace.is_public.is_(True)).first()
        return q.first()

    def list_namespaces(self, parent_id: int | None = None) -> list[CatalogNamespace]:
        q = self._db.query(CatalogNamespace)
        if parent_id is not None:
            q = q.filter(CatalogNamespace.parent_id == parent_id)
        else:
            q = q.filter(CatalogNamespace.parent_id.is_(None))
        return q.order_by(CatalogNamespace.name).all()

    def list_root_namespaces(self) -> list[CatalogNamespace]:
        return (
            self._db.query(CatalogNamespace)
            .filter(CatalogNamespace.parent_id.is_(None))
            .order_by(CatalogNamespace.name)
            .all()
        )

    def list_child_namespaces(self, parent_id: int) -> list[CatalogNamespace]:
        return self._db.query(CatalogNamespace).filter_by(parent_id=parent_id).order_by(CatalogNamespace.name).all()

    def create_namespace(self, ns: CatalogNamespace) -> CatalogNamespace:
        self._db.add(ns)
        self._db.commit()
        self._db.refresh(ns)
        return ns

    def update_namespace(self, ns: CatalogNamespace) -> CatalogNamespace:
        self._db.commit()
        self._db.refresh(ns)
        return ns

    def delete_namespace(self, namespace_id: int) -> None:
        ns = self._db.get(CatalogNamespace, namespace_id)
        if ns is not None:
            sharing.delete_grants_for_resource(self._db, "catalog_namespace", namespace_id)
            self._db.delete(ns)
            self._db.commit()

    def count_children(self, namespace_id: int) -> int:
        return self._db.query(CatalogNamespace).filter_by(parent_id=namespace_id).count()

    # -- Catalogs kept elsewhere ---------------------------------------------

    def get_external_catalog(self, namespace_id: int) -> ExternalCatalog | None:
        return self._db.query(ExternalCatalog).filter_by(namespace_id=namespace_id).first()

    def get_external_catalog_by_name(self, name: str) -> list[ExternalCatalog]:
        """Every catalog kept elsewhere whose level-0 namespace has this name, lowest id first."""
        return (
            self._db.query(ExternalCatalog)
            .join(CatalogNamespace, CatalogNamespace.id == ExternalCatalog.namespace_id)
            .filter(CatalogNamespace.name == name, CatalogNamespace.parent_id.is_(None))
            .order_by(ExternalCatalog.id)
            .all()
        )

    def list_external_catalogs(self) -> list[ExternalCatalog]:
        return self._db.query(ExternalCatalog).order_by(ExternalCatalog.id).all()

    def create_external_catalog(self, row: ExternalCatalog) -> ExternalCatalog:
        self._db.add(row)
        self._db.commit()
        self._db.refresh(row)
        return row

    def update_external_catalog(self, row: ExternalCatalog) -> ExternalCatalog:
        self._db.commit()
        self._db.refresh(row)
        return row

    def delete_external_catalog(self, namespace_id: int) -> None:
        self._db.query(ExternalCatalog).filter_by(namespace_id=namespace_id).delete()
        self._db.commit()

    def get_root_namespace(self, namespace_id: int) -> CatalogNamespace | None:
        """Walk parent links to the level-0 catalog (returns the row itself when already a root)."""
        ns = self._db.get(CatalogNamespace, namespace_id)
        seen: set[int] = set()
        while ns is not None and ns.parent_id is not None and ns.id not in seen:
            seen.add(ns.id)
            ns = self._db.get(CatalogNamespace, ns.parent_id)
        return ns

    def count_physical_tables_under_namespace(self, namespace_id: int) -> int:
        """Count physical tables in a catalog and its child schemas (storage-immutability check)."""
        # Catalog hierarchy is capped at depth 1 (catalog -> schema); grandchildren are not possible.
        child_ids = [r[0] for r in self._db.query(CatalogNamespace.id).filter_by(parent_id=namespace_id).all()]
        ids = [namespace_id, *child_ids]
        return (
            self._db.query(CatalogTable)
            .filter(CatalogTable.namespace_id.in_(ids), CatalogTable.table_type == "physical", tables_kept_here())
            .count()
        )

    # -- Flow registration operations ----------------------------------------

    def get_flow(self, registration_id: int) -> FlowRegistration | None:
        return self._db.get(FlowRegistration, registration_id)

    def get_flow_by_name(self, name: str, namespace_id: int) -> FlowRegistration | None:
        return self._db.query(FlowRegistration).filter_by(name=name, namespace_id=namespace_id).first()

    def get_flow_by_uuid(self, flow_uuid: str) -> FlowRegistration | None:
        return self._db.query(FlowRegistration).filter_by(flow_uuid=flow_uuid).first()

    def list_flows_by_name(self, name: str, namespace_id: int | None = None) -> list[FlowRegistration]:
        """Every registration called ``name`` (optionally in one namespace), lowest id first.

        ``(name, namespace_id)`` is not unique, so callers must treat more than one row as ambiguous.
        """
        q = self._db.query(FlowRegistration).filter_by(name=name)
        if namespace_id is not None:
            q = q.filter_by(namespace_id=namespace_id)
        return q.order_by(FlowRegistration.id).all()

    def get_flow_by_path(self, flow_path: str) -> FlowRegistration | None:
        """The lowest-id registration at ``flow_path``, under any spelling a server may have stored it."""
        return (
            self._db.query(FlowRegistration)
            .filter(FlowRegistration.flow_path.in_(flow_path_spellings(flow_path)))
            .order_by(FlowRegistration.id)
            .first()
        )

    def list_flows_by_path(self, flow_path: str) -> list[FlowRegistration]:
        """Every registration at ``flow_path``, lowest id first, under any spelling a server may have stored it."""
        return (
            self._db.query(FlowRegistration)
            .filter(FlowRegistration.flow_path.in_(flow_path_spellings(flow_path)))
            .order_by(FlowRegistration.id)
            .all()
        )

    def count_flows_by_path(self, flow_path: str) -> int:
        """Registrations whose file is ``flow_path``. On a server two spellings of one file (``flows/./a.yaml``,
        a link) are one file; a desktop compares as given, as it always did."""
        target = flow_file_key(flow_path)
        rows = self._db.query(FlowRegistration.flow_path).filter(FlowRegistration.flow_path.isnot(None)).all()
        return sum(1 for (stored,) in rows if flow_file_key(stored) == target)

    def list_flows(
        self,
        namespace_id: int | None = None,
        owner_id: int | None = None,
    ) -> list[FlowRegistration]:
        q = self._db.query(FlowRegistration)
        if namespace_id is not None:
            q = q.filter_by(namespace_id=namespace_id)
        if owner_id is not None:
            q = q.filter_by(owner_id=owner_id)
        return q.order_by(FlowRegistration.name).all()

    def list_flows_by_ids(self, registration_ids: list[int]) -> list[FlowRegistration]:
        if not registration_ids:
            return []
        return self._db.query(FlowRegistration).filter(FlowRegistration.id.in_(registration_ids)).all()

    def create_flow(self, reg: FlowRegistration) -> FlowRegistration:
        self._db.add(reg)
        self._db.commit()
        self._db.refresh(reg)
        return reg

    def update_flow(self, reg: FlowRegistration) -> FlowRegistration:
        self._db.commit()
        self._db.refresh(reg)
        return reg

    def delete_flow(self, registration_id: int) -> None:
        self._db.query(FlowFavorite).filter_by(registration_id=registration_id).delete()
        self._db.query(FlowFollow).filter_by(registration_id=registration_id).delete()
        # Read-lineage links don't cascade either; a stale one would attribute this
        # flow's reads to whichever future registration reuses the SQLite rowid.
        self._db.query(CatalogTableReadLink).filter_by(registration_id=registration_id).delete()
        # Same for write lineage; self-assigning updated_at keeps table triggers from firing.
        self._db.query(CatalogTable).filter(CatalogTable.source_registration_id == registration_id).update(
            {CatalogTable.source_registration_id: None, CatalogTable.updated_at: CatalogTable.updated_at},
            synchronize_session=False,
        )
        # The virtual tables it made stay in the catalog, with no flow to read them from.
        self._db.query(CatalogTable).filter(CatalogTable.producer_registration_id == registration_id).update(
            {CatalogTable.producer_registration_id: None, CatalogTable.updated_at: CatalogTable.updated_at},
            synchronize_session=False,
        )
        # Schedules don't FK-cascade; a flow can't have schedules without the flow, so drop them
        # (and their trigger-table links) — otherwise they'd be orphaned on the flow's deletion.
        schedule_ids = [
            row[0] for row in self._db.query(FlowSchedule.id).filter_by(registration_id=registration_id).all()
        ]
        if schedule_ids:
            # Their runs stay as history, no longer pointing at them, as delete_schedule leaves them.
            self._db.query(FlowRun).filter(FlowRun.schedule_id.in_(schedule_ids)).update(
                {FlowRun.schedule_id: None}, synchronize_session=False
            )
            self._db.query(ScheduleTriggerTable).filter(ScheduleTriggerTable.schedule_id.in_(schedule_ids)).delete(
                synchronize_session=False
            )
            self._db.query(NotificationRule).filter(NotificationRule.schedule_id.in_(schedule_ids)).delete(
                synchronize_session=False
            )
            self._db.query(FlowSchedule).filter(FlowSchedule.registration_id == registration_id).delete(
                synchronize_session=False
            )
        # Notification rules scoped to this flow don't cascade either; a stale rule would
        # alert the old owner's webhook about whichever future flow reuses the rowid.
        self._db.query(NotificationRule).filter(NotificationRule.registration_id == registration_id).delete(
            synchronize_session=False
        )
        # Remove published API endpoints and their keys. SQLite FK enforcement is
        # off so these don't cascade: a leftover key would stay enabled (a real
        # revocation gap) and the unique slug would stay occupied, blocking
        # republish. Delete keys first (they reference the endpoint), then endpoints.
        endpoint_ids = [
            row[0]
            for row in self._db.query(FlowApiEndpoint.id)
            .filter(FlowApiEndpoint.registration_id == registration_id)
            .all()
        ]
        if endpoint_ids:
            # Implicit (per-endpoint) consumers granted only to these endpoints are
            # garbage-collected; shared consumers just lose the grant (their keys have
            # a NULL endpoint_id and survive). Same explicit-delete reasoning: SQLite
            # FK enforcement is off, so grants/keys/consumers don't cascade on their own.
            granted_consumer_ids = [
                row[0]
                for row in self._db.query(ApiConsumerEndpoint.consumer_id)
                .filter(ApiConsumerEndpoint.endpoint_id.in_(endpoint_ids))
                .distinct()
                .all()
            ]
            self._db.query(ApiConsumerEndpoint).filter(ApiConsumerEndpoint.endpoint_id.in_(endpoint_ids)).delete(
                synchronize_session=False
            )
            self._db.query(FlowApiKey).filter(FlowApiKey.endpoint_id.in_(endpoint_ids)).delete(
                synchronize_session=False
            )
            self._db.query(FlowApiEndpoint).filter(FlowApiEndpoint.id.in_(endpoint_ids)).delete(
                synchronize_session=False
            )
            if granted_consumer_ids:
                orphan_implicit_ids = [
                    row[0]
                    for row in self._db.query(ApiConsumer.id)
                    .filter(
                        ApiConsumer.id.in_(granted_consumer_ids),
                        ApiConsumer.is_implicit.is_(True),
                        ~ApiConsumer.id.in_(self._db.query(ApiConsumerEndpoint.consumer_id)),
                    )
                    .all()
                ]
                if orphan_implicit_ids:
                    self._db.query(FlowApiKey).filter(FlowApiKey.consumer_id.in_(orphan_implicit_ids)).delete(
                        synchronize_session=False
                    )
                    self._db.query(ApiConsumer).filter(ApiConsumer.id.in_(orphan_implicit_ids)).delete(
                        synchronize_session=False
                    )
        # Hard-delete any soft-deleted artifacts referencing this flow
        self._db.query(GlobalArtifact).filter_by(
            source_registration_id=registration_id,
        ).filter(GlobalArtifact.status == "deleted").delete()
        # Detach historical runs from this registration so a future registration
        # that happens to reuse the same SQLite-assigned id cannot pull these
        # runs into its own per-flow history. The runs keep their flow_uuid for
        # global-history attribution.
        self._db.query(FlowRun).filter_by(registration_id=registration_id).update(
            {"registration_id": None}, synchronize_session=False
        )
        # Drop sharing grants on this flow (SQLite reuses rowids; a stale grant
        # would otherwise attach to a future flow created with the same id).
        sharing.delete_grants_for_resource(self._db, "flow", registration_id)
        flow = self._db.get(FlowRegistration, registration_id)
        if flow is not None:
            self._db.delete(flow)
            self._db.commit()

    def _runs_of_registration(self, registration_id: int):
        """Return a filter clause matching FlowRuns belonging to a registration.

        Resolves to ``FlowRun.flow_uuid`` so a deleted+recreated registration with
        the same SQLite-assigned id can never surface the previous flow's runs.
        If the registration doesn't exist the scalar subquery yields NULL, which
        makes the equality unsatisfiable — no rows match, no explicit guard
        needed at call sites.
        """
        uuid_subq = self._db.query(FlowRegistration.flow_uuid).filter_by(id=registration_id).scalar_subquery()
        return FlowRun.flow_uuid == uuid_subq

    def _apply_run_filters(
        self,
        q,
        *,
        registration_id: int | None = None,
        schedule_id: int | None = None,
        run_type: RunType | None = None,
        search: str | None = None,
        visible_user_id: int | None = None,
        visible_flow_ids: Collection[int] = (),
        visible_namespace_ids: Collection[int] = (),
    ):
        """Apply the standard run filters to a FlowRun query.

        ``visible_user_id`` limits the query to the runs that user may see: runs
        they started, runs of a flow in ``visible_flow_ids``, and runs of a flow
        registered in a namespace in ``visible_namespace_ids``. ``None`` leaves
        the query unrestricted. The filter is part of the SQL, so pagination and
        counts are computed over the visible set.
        """
        if registration_id is not None:
            q = q.filter(self._runs_of_registration(registration_id))
        if schedule_id is not None:
            q = q.filter(FlowRun.schedule_id == schedule_id)
        if run_type is not None:
            q = q.filter(FlowRun.run_type == run_type)
        if search:
            q = q.filter(FlowRun.flow_name.ilike(f"%{search}%"))
        if visible_user_id is not None:
            flows_in_visible_namespaces = select(FlowRegistration.id).where(
                FlowRegistration.namespace_id.in_(list(visible_namespace_ids))
            )
            q = q.filter(
                or_(
                    FlowRun.user_id == visible_user_id,
                    FlowRun.registration_id.in_(list(visible_flow_ids)),
                    FlowRun.registration_id.in_(flows_in_visible_namespaces),
                )
            )
        return q

    def count_flows_in_namespace(self, namespace_id: int) -> int:
        return self._db.query(FlowRegistration).filter_by(namespace_id=namespace_id).count()

    def count_active_artifacts_for_flow(self, registration_id: int) -> int:
        return (
            self._db.query(GlobalArtifact)
            .filter_by(source_registration_id=registration_id)
            .filter(GlobalArtifact.status != "deleted")
            .count()
        )

    # -- Artifact operations -------------------------------------------------

    def list_artifacts_for_namespace(self, namespace_id: int) -> list[GlobalArtifact]:
        """One row per artifact name in a namespace: its latest active version.

        An artifact with no active version falls back to its newest non-deleted row so
        a failed or pending publish stays visible (flagged unavailable) instead of
        vanishing from the tree.
        """
        rows = (
            self._db.query(GlobalArtifact)
            .filter_by(namespace_id=namespace_id)
            .filter(GlobalArtifact.status != "deleted")
            .order_by(GlobalArtifact.name, GlobalArtifact.version.desc())
            .all()
        )
        latest: dict[str, GlobalArtifact] = {}
        for row in rows:
            current = latest.get(row.name)
            if current is None or (current.status != "active" and row.status == "active"):
                latest[row.name] = row
        return list(latest.values())

    def artifact_version_counts_for_namespace(self, namespace_id: int) -> dict[str, int]:
        """name -> version count in a namespace: active versions, or the non-deleted group
        size when an artifact has none (a failed publish's rows still count as versions)."""
        active = func.sum(case((GlobalArtifact.status == "active", 1), else_=0))
        rows = (
            self._db.query(GlobalArtifact.name, active, func.count(GlobalArtifact.id))
            .filter_by(namespace_id=namespace_id)
            .filter(GlobalArtifact.status != "deleted")
            .group_by(GlobalArtifact.name)
            .all()
        )
        return {name: (active_count or group_size) for name, active_count, group_size in rows}

    def list_artifacts_for_flow(self, registration_id: int) -> list[GlobalArtifact]:
        """List active artifacts produced by a specific flow."""
        return (
            self._db.query(GlobalArtifact)
            .filter_by(source_registration_id=registration_id)
            .filter(GlobalArtifact.status != "deleted")
            .order_by(GlobalArtifact.name, GlobalArtifact.version.desc())
            .all()
        )

    def count_all_active_artifacts(self) -> int:
        """Count all non-deleted artifacts across all namespaces."""
        return self._db.query(GlobalArtifact).filter(GlobalArtifact.status != "deleted").count()

    def bulk_get_artifact_counts(self, flow_ids: list[int]) -> dict[int, int]:
        """Get artifact counts per flow in a single query.

        Returns a dict mapping flow registration ID -> active artifact count.
        """
        if not flow_ids:
            return {}

        rows = (
            self._db.query(
                GlobalArtifact.source_registration_id,
                func.count(GlobalArtifact.id),
            )
            .filter(
                GlobalArtifact.source_registration_id.in_(flow_ids),
                GlobalArtifact.status != "deleted",
            )
            .group_by(GlobalArtifact.source_registration_id)
            .all()
        )
        return {reg_id: count for reg_id, count in rows}

    # -- Run operations ------------------------------------------------------

    def get_run(self, run_id: int) -> FlowRun | None:
        return self._db.get(FlowRun, run_id)

    def list_runs(
        self,
        registration_id: int | None = None,
        schedule_id: int | None = None,
        run_type: RunType | None = None,
        limit: int = 50,
        offset: int = 0,
        search: str | None = None,
        *,
        visible_user_id: int | None = None,
        visible_flow_ids: Collection[int] = (),
        visible_namespace_ids: Collection[int] = (),
    ) -> list[FlowRun]:
        q = self._apply_run_filters(
            self._db.query(FlowRun),
            registration_id=registration_id,
            schedule_id=schedule_id,
            run_type=run_type,
            search=search,
            visible_user_id=visible_user_id,
            visible_flow_ids=visible_flow_ids,
            visible_namespace_ids=visible_namespace_ids,
        )
        return q.order_by(FlowRun.started_at.desc()).offset(offset).limit(limit).all()

    def create_run(self, run: FlowRun) -> FlowRun:
        self._db.add(run)
        self._db.commit()
        self._db.refresh(run)
        return run

    def update_run(self, run: FlowRun) -> FlowRun:
        self._db.commit()
        self._db.refresh(run)
        return run

    def count_runs(
        self,
        registration_id: int | None = None,
        schedule_id: int | None = None,
        run_type: RunType | None = None,
        *,
        visible_user_id: int | None = None,
        visible_flow_ids: Collection[int] = (),
        visible_namespace_ids: Collection[int] = (),
    ) -> int:
        return self._apply_run_filters(
            self._db.query(FlowRun),
            registration_id=registration_id,
            schedule_id=schedule_id,
            run_type=run_type,
            visible_user_id=visible_user_id,
            visible_flow_ids=visible_flow_ids,
            visible_namespace_ids=visible_namespace_ids,
        ).count()

    def count_runs_by_status(
        self,
        registration_id: int | None = None,
        schedule_id: int | None = None,
        run_type: RunType | None = None,
        search: str | None = None,
        *,
        visible_user_id: int | None = None,
        visible_flow_ids: Collection[int] = (),
        visible_namespace_ids: Collection[int] = (),
    ) -> dict[str, int]:
        from sqlalchemy import and_, case, func

        q = self._apply_run_filters(
            self._db.query(
                func.count().label("total"),
                func.count(case((FlowRun.success.is_(True), 1))).label("success"),
                func.count(case((and_(FlowRun.success.is_(False), FlowRun.cancelled.is_(False)), 1))).label("failed"),
                func.count(case((and_(FlowRun.success.is_(False), FlowRun.cancelled.is_(True)), 1))).label("cancelled"),
                func.count(case((FlowRun.success.is_(None), 1))).label("running"),
            ),
            registration_id=registration_id,
            schedule_id=schedule_id,
            run_type=run_type,
            search=search,
            visible_user_id=visible_user_id,
            visible_flow_ids=visible_flow_ids,
            visible_namespace_ids=visible_namespace_ids,
        )
        row = q.one()
        return {
            "total": row.total,
            "success": row.success,
            "failed": row.failed,
            "running": row.running,
            "cancelled": row.cancelled,
        }

    # -- Favorites -----------------------------------------------------------

    def get_favorite(self, user_id: int, registration_id: int) -> FlowFavorite | None:
        return self._db.query(FlowFavorite).filter_by(user_id=user_id, registration_id=registration_id).first()

    def add_favorite(self, fav: FlowFavorite) -> FlowFavorite:
        self._db.add(fav)
        self._db.commit()
        self._db.refresh(fav)
        return fav

    def remove_favorite(self, user_id: int, registration_id: int) -> None:
        fav = self._db.query(FlowFavorite).filter_by(user_id=user_id, registration_id=registration_id).first()
        if fav is not None:
            self._db.delete(fav)
            self._db.commit()

    def list_favorites(self, user_id: int) -> list[FlowFavorite]:
        return self._db.query(FlowFavorite).filter_by(user_id=user_id).order_by(FlowFavorite.created_at.desc()).all()

    def count_favorites(self, user_id: int) -> int:
        return self._db.query(FlowFavorite).filter_by(user_id=user_id).count()

    # -- Follows -------------------------------------------------------------

    def get_follow(self, user_id: int, registration_id: int) -> FlowFollow | None:
        return self._db.query(FlowFollow).filter_by(user_id=user_id, registration_id=registration_id).first()

    def add_follow(self, follow: FlowFollow) -> FlowFollow:
        self._db.add(follow)
        self._db.commit()
        self._db.refresh(follow)
        return follow

    def remove_follow(self, user_id: int, registration_id: int) -> None:
        follow = self._db.query(FlowFollow).filter_by(user_id=user_id, registration_id=registration_id).first()
        if follow is not None:
            self._db.delete(follow)
            self._db.commit()

    def list_follows(self, user_id: int) -> list[FlowFollow]:
        return self._db.query(FlowFollow).filter_by(user_id=user_id).order_by(FlowFollow.created_at.desc()).all()

    # -- Aggregate helpers ---------------------------------------------------

    def count_run_for_flow(self, registration_id: int) -> int:
        return self._db.query(FlowRun).filter(self._runs_of_registration(registration_id)).count()

    def last_run_for_flow(self, registration_id: int) -> FlowRun | None:
        return (
            self._db.query(FlowRun)
            .filter(self._runs_of_registration(registration_id))
            .order_by(FlowRun.started_at.desc())
            .first()
        )

    def count_catalog_namespaces(self) -> int:
        return self._db.query(CatalogNamespace).filter_by(level=0).count()

    def count_all_flows(self) -> int:
        return self._db.query(FlowRegistration).count()

    # -- Catalog table operations -----------------------------------------------

    def get_table(self, table_id: int) -> CatalogTable | None:
        return self._db.get(CatalogTable, table_id)

    def get_table_fresh(self, table_id: int) -> CatalogTable | None:
        """Re-read the row from the DB, bypassing the session identity map.

        Virtual-table resolution re-stamps ``source_table_versions`` in a
        separate session; a plain ``get`` here would return the stale
        pre-resolution attributes.
        """
        return self._db.get(CatalogTable, table_id, populate_existing=True)

    def get_table_by_name(
        self, name: str, namespace_id: int | None, owner_id: int | None = None
    ) -> CatalogTable | None:
        q = self._db.query(CatalogTable).filter_by(name=name, namespace_id=namespace_id).filter(tables_kept_here())
        if owner_id is not None:
            q = q.filter(CatalogTable.owner_id == owner_id)
        return q.first()

    def list_tables_by_name(self, name: str) -> list[CatalogTable]:
        return (
            self._db.query(CatalogTable)
            .filter_by(name=name)
            .filter(tables_kept_here())
            .order_by(CatalogTable.namespace_id.asc(), CatalogTable.id.asc())
            .all()
        )

    def list_tables(self, namespace_id: int | None = None) -> list[CatalogTable]:
        q = self._db.query(CatalogTable).filter(tables_kept_here())
        if namespace_id is not None:
            q = q.filter_by(namespace_id=namespace_id)
        return q.order_by(CatalogTable.name).all()

    def list_tables_for_namespace(self, namespace_id: int) -> list[CatalogTable]:
        return (
            self._db.query(CatalogTable)
            .filter_by(namespace_id=namespace_id)
            .filter(tables_kept_here())
            .order_by(CatalogTable.name)
            .all()
        )

    def list_table_locations(self) -> list[tuple[int, str]]:
        """Every table row's id and stored location, hidden rows included, for the rows that have one."""
        rows = self._db.query(CatalogTable.id, CatalogTable.file_path).filter(CatalogTable.file_path.isnot(None))
        return [(row.id, row.file_path) for row in rows if row.file_path]

    def create_table(self, table: CatalogTable) -> CatalogTable:
        self._db.add(table)
        self._db.commit()
        self._db.refresh(table)
        return table

    def update_table(self, table: CatalogTable) -> CatalogTable:
        self._db.commit()
        self._db.refresh(table)
        return table

    def delete_table(self, table_id: int) -> None:
        """Delete a table row with its read links, favourites, change cursors, visualizations,
        grants and ``prediction_table_id`` references, in one transaction. Schedule trigger rows
        are cleaned per-schedule elsewhere and are deliberately not touched here.

        ``prediction_table_id`` has no DB-level FK, so surviving references are nulled in this
        same transaction rather than by a follow-up commit: SQLite reuses rowids, so a reference
        that outlived the delete would later resolve to an unrelated table.
        """
        self._db.query(CatalogTableReadLink).filter_by(table_id=table_id).delete()
        self._db.query(TableFavorite).filter_by(table_id=table_id).delete()
        self._db.query(CatalogCdcCursor).filter_by(table_id=table_id).delete()
        self._db.query(DeltaShareTable).filter_by(table_id=table_id).delete()
        # Drop grants on the table's visualizations before the bulk delete (this is a
        # second viz-delete path that bypasses delete_visualization).
        viz_ids = [row[0] for row in self._db.query(CatalogVisualization.id).filter_by(catalog_table_id=table_id)]
        for viz_id in viz_ids:
            sharing.delete_grants_for_resource(self._db, "visualization", viz_id)
        self._db.query(CatalogVisualization).filter_by(catalog_table_id=table_id).delete()
        sharing.delete_grants_for_resource(self._db, "catalog_table", table_id)
        # Self-assigning updated_at keeps it in the SET clause, suppressing onupdate — losing a
        # prediction reference is not a data change and must not fire table-trigger schedules.
        self._db.query(CatalogTable).filter(CatalogTable.prediction_table_id == table_id).update(
            {CatalogTable.prediction_table_id: None, CatalogTable.updated_at: CatalogTable.updated_at},
            synchronize_session=False,
        )
        table = self._db.get(CatalogTable, table_id)
        if table is not None:
            self._db.delete(table)
        self._db.commit()

    # -- Change tracking (CDC) -----------------------------------------------

    def set_cdc_enabled(self, table_id: int, enabled_version: int | None) -> CatalogTable | None:
        """Mark a table as change-tracked, recording *enabled_version* as the cursor floor.

        An already-recorded floor is kept: it is the version the feed genuinely became readable
        at, while a later call reports whatever head happens to be by then.
        """
        table = self._db.get(CatalogTable, table_id)
        if table is None:
            return None
        # Self-assigning updated_at suppresses onupdate — enabling tracking is not a data change
        # and must not fire table-trigger schedules.
        values = {CatalogTable.cdc_enabled: True, CatalogTable.updated_at: CatalogTable.updated_at}
        if table.cdc_enabled_version is None and enabled_version is not None:
            values[CatalogTable.cdc_enabled_version] = enabled_version
        self._db.query(CatalogTable).filter(CatalogTable.id == table_id).update(values, synchronize_session=False)
        self._db.commit()
        self._db.refresh(table)
        return table

    def get_cdc_cursor(self, table_id: int, consumer_key: str) -> CatalogCdcCursor | None:
        return self._db.query(CatalogCdcCursor).filter_by(table_id=table_id, consumer_key=consumer_key).first()

    def list_cdc_cursors(self, table_id: int) -> list[CatalogCdcCursor]:
        q = self._db.query(CatalogCdcCursor).filter_by(table_id=table_id)
        return q.order_by(CatalogCdcCursor.consumer_key).all()

    def upsert_cdc_cursor(
        self,
        table_id: int,
        consumer_key: str,
        last_version: int,
        *,
        last_commit_timestamp: datetime | None = None,
        owner_id: int | None = None,
        consumer_label: str | None = None,
        table_path: str | None = None,
        last_run_id: int | None = None,
    ) -> CatalogCdcCursor:
        """Create or advance the cursor for ``(table_id, consumer_key)``.

        Every field but ``last_version`` is descriptive; ``None`` leaves an existing value alone
        so a run that cannot resolve a label does not erase one recorded earlier.
        """
        cursor = self.get_cdc_cursor(table_id, consumer_key)
        if cursor is None:
            cursor = CatalogCdcCursor(table_id=table_id, consumer_key=consumer_key, last_version=last_version)
            self._db.add(cursor)
        else:
            cursor.last_version = last_version
        if last_commit_timestamp is not None:
            cursor.last_commit_timestamp = last_commit_timestamp
        if owner_id is not None:
            cursor.owner_id = owner_id
        if consumer_label is not None:
            cursor.consumer_label = consumer_label
        if table_path is not None:
            cursor.table_path = table_path
        if last_run_id is not None:
            cursor.last_run_id = last_run_id
        cursor.updated_at = datetime.now()
        self._db.commit()
        self._db.refresh(cursor)
        return cursor

    def reset_cdc_cursor(self, table_id: int, consumer_key: str, last_version: int) -> CatalogCdcCursor | None:
        """Move an existing cursor to *last_version*. Returns ``None`` when it does not exist."""
        cursor = self.get_cdc_cursor(table_id, consumer_key)
        if cursor is None:
            return None
        cursor.last_version = last_version
        cursor.updated_at = datetime.now()
        self._db.commit()
        self._db.refresh(cursor)
        return cursor

    def delete_cdc_cursor(self, table_id: int, consumer_key: str) -> bool:
        deleted = self._db.query(CatalogCdcCursor).filter_by(table_id=table_id, consumer_key=consumer_key).delete()
        self._db.commit()
        return bool(deleted)

    def count_tables_in_namespace(self, namespace_id: int) -> int:
        """Every row in the namespace, a table kept elsewhere's too: its deletion removes those rows first."""
        return self._db.query(CatalogTable).filter_by(namespace_id=namespace_id).count()

    def count_all_tables(self) -> int:
        return self._db.query(CatalogTable).filter(tables_kept_here()).count()

    # -- Virtual table helpers -----------------------------------------------

    def list_virtual_tables(self, namespace_id: int | None = None) -> list[CatalogTable]:
        q = self._db.query(CatalogTable).filter(CatalogTable.table_type == "virtual")
        if namespace_id is not None:
            q = q.filter(CatalogTable.namespace_id == namespace_id)
        return q.order_by(CatalogTable.name).all()

    def get_virtual_table_by_producer(self, registration_id: int) -> CatalogTable | None:
        return (
            self._db.query(CatalogTable)
            .filter_by(table_type="virtual", producer_registration_id=registration_id)
            .first()
        )

    def count_virtual_tables(self) -> int:
        return self._db.query(CatalogTable).filter(CatalogTable.table_type == "virtual").count()

    # -- Table Favorites -----------------------------------------------------

    def get_table_favorite(self, user_id: int, table_id: int) -> TableFavorite | None:
        return self._db.query(TableFavorite).filter_by(user_id=user_id, table_id=table_id).first()

    def add_table_favorite(self, fav: TableFavorite) -> TableFavorite:
        self._db.add(fav)
        self._db.commit()
        self._db.refresh(fav)
        return fav

    def remove_table_favorite(self, user_id: int, table_id: int) -> None:
        fav = self._db.query(TableFavorite).filter_by(user_id=user_id, table_id=table_id).first()
        if fav is not None:
            self._db.delete(fav)
            self._db.commit()

    def list_table_favorites(self, user_id: int) -> list[TableFavorite]:
        return self._db.query(TableFavorite).filter_by(user_id=user_id).order_by(TableFavorite.created_at.desc()).all()

    def count_table_favorites(self, user_id: int) -> int:
        return self._db.query(TableFavorite).filter_by(user_id=user_id).count()

    # -- Bulk enrichment helpers (for N+1 elimination) -----------------------

    def bulk_get_favorite_flow_ids(self, user_id: int, flow_ids: list[int]) -> set[int]:
        """Return the subset of flow_ids that the user has favourited."""
        if not flow_ids:
            return set()
        rows = (
            self._db.query(FlowFavorite.registration_id)
            .filter(
                FlowFavorite.user_id == user_id,
                FlowFavorite.registration_id.in_(flow_ids),
            )
            .all()
        )
        return {r[0] for r in rows}

    def bulk_get_follow_flow_ids(self, user_id: int, flow_ids: list[int]) -> set[int]:
        """Return the subset of flow_ids that the user is following."""
        if not flow_ids:
            return set()
        rows = (
            self._db.query(FlowFollow.registration_id)
            .filter(
                FlowFollow.user_id == user_id,
                FlowFollow.registration_id.in_(flow_ids),
            )
            .all()
        )
        return {r[0] for r in rows}

    def bulk_get_favorite_table_ids(self, user_id: int, table_ids: list[int]) -> set[int]:
        """Return the subset of table_ids that the user has favourited."""
        if not table_ids:
            return set()
        rows = (
            self._db.query(TableFavorite.table_id)
            .filter(
                TableFavorite.user_id == user_id,
                TableFavorite.table_id.in_(table_ids),
            )
            .all()
        )
        return {r[0] for r in rows}

    def bulk_get_run_stats(self, flow_ids: list[int]) -> dict[int, tuple[int, FlowRun | None]]:
        """Return run_count and last_run for each flow_id in one query batch.

        Grouping is by ``flow_uuid`` (resolved from ``flow_registrations``) so
        history that survived a registration delete+recreate stays attached to
        the original flow only.
        """
        if not flow_ids:
            return {}

        # registration_id -> flow_uuid (skip ids that no longer exist)
        uuid_rows = (
            self._db.query(FlowRegistration.id, FlowRegistration.flow_uuid)
            .filter(FlowRegistration.id.in_(flow_ids))
            .all()
        )
        id_to_uuid = {rid: uuid for rid, uuid in uuid_rows}
        uuids = list(id_to_uuid.values())
        if not uuids:
            return {fid: (0, None) for fid in flow_ids}

        count_rows = (
            self._db.query(FlowRun.flow_uuid, func.count(FlowRun.id).label("cnt"))
            .filter(FlowRun.flow_uuid.in_(uuids))
            .group_by(FlowRun.flow_uuid)
            .all()
        )
        counts = {uuid: cnt for uuid, cnt in count_rows}

        subq = (
            self._db.query(
                FlowRun.flow_uuid,
                func.max(FlowRun.started_at).label("max_started"),
            )
            .filter(FlowRun.flow_uuid.in_(uuids))
            .group_by(FlowRun.flow_uuid)
            .subquery()
        )
        last_runs_rows = (
            self._db.query(FlowRun)
            .join(
                subq,
                (FlowRun.flow_uuid == subq.c.flow_uuid) & (FlowRun.started_at == subq.c.max_started),
            )
            .all()
        )
        last_runs = {r.flow_uuid: r for r in last_runs_rows}

        result: dict[int, tuple[int, FlowRun | None]] = {}
        for fid in flow_ids:
            uuid_ = id_to_uuid.get(fid)
            result[fid] = (counts.get(uuid_, 0), last_runs.get(uuid_)) if uuid_ else (0, None)
        return result

    def list_tables_for_flow(self, registration_id: int) -> list[CatalogTable]:
        """Return all catalog tables produced by a specific flow."""
        return (
            self._db.query(CatalogTable)
            .filter(CatalogTable.source_registration_id == registration_id)
            .order_by(CatalogTable.name)
            .all()
        )

    def bulk_get_tables_for_flows(self, flow_ids: list[int]) -> dict[int, list[CatalogTable]]:
        """Return tables produced by each flow_id in one query."""
        if not flow_ids:
            return {}
        rows = (
            self._db.query(CatalogTable)
            .filter(CatalogTable.source_registration_id.in_(flow_ids))
            .order_by(CatalogTable.name)
            .all()
        )
        result: dict[int, list[CatalogTable]] = {}
        for table in rows:
            result.setdefault(table.source_registration_id, []).append(table)
        return result

    def replace_read_links(self, registration_id: int, table_ids: Collection[int]) -> None:
        """Make a flow's read links exactly ``table_ids``.

        Prunes links to tables the flow no longer reads and inserts the missing
        ones, so a removed catalog_reader stops showing up as read lineage. An
        empty collection drops every link for the registration.
        """
        wanted = set(table_ids)
        links = self._db.query(CatalogTableReadLink).filter(CatalogTableReadLink.registration_id == registration_id)
        existing = {link.table_id for link in links.all()}
        stale = existing - wanted
        missing = wanted - existing
        if stale:
            links.filter(CatalogTableReadLink.table_id.in_(stale)).delete(synchronize_session=False)
        for table_id in missing:
            self._db.add(CatalogTableReadLink(table_id=table_id, registration_id=registration_id))
        if stale or missing:
            self._db.commit()

    def list_readers_for_table(self, table_id: int) -> list[FlowRegistration]:
        """Return all flows that read from a given table."""
        link_rows = (
            self._db.query(CatalogTableReadLink.registration_id).filter(CatalogTableReadLink.table_id == table_id).all()
        )
        reg_ids = [r[0] for r in link_rows]
        if not reg_ids:
            return []
        return (
            self._db.query(FlowRegistration)
            .filter(FlowRegistration.id.in_(reg_ids))
            .order_by(FlowRegistration.name)
            .all()
        )

    def list_read_tables_for_flow(self, registration_id: int) -> list[CatalogTable]:
        """Return all tables that a given flow reads from."""
        link_rows = (
            self._db.query(CatalogTableReadLink.table_id)
            .filter(CatalogTableReadLink.registration_id == registration_id)
            .all()
        )
        table_ids = [r[0] for r in link_rows]
        if not table_ids:
            return []
        return self._db.query(CatalogTable).filter(CatalogTable.id.in_(table_ids)).order_by(CatalogTable.name).all()

    def bulk_get_read_tables_for_flows(self, flow_ids: list[int]) -> dict[int, list[CatalogTable]]:
        """Return tables read by each flow_id in one query."""
        if not flow_ids:
            return {}
        link_rows = (
            self._db.query(CatalogTableReadLink).filter(CatalogTableReadLink.registration_id.in_(flow_ids)).all()
        )
        table_ids = list({link.table_id for link in link_rows})
        if not table_ids:
            return {}
        tables_by_id = {
            t.id: t
            for t in self._db.query(CatalogTable)
            .filter(CatalogTable.id.in_(table_ids))
            .order_by(CatalogTable.name)
            .all()
        }
        result: dict[int, list[CatalogTable]] = {}
        for link in link_rows:
            table = tables_by_id.get(link.table_id)
            if table:
                result.setdefault(link.registration_id, []).append(table)
        return result

    # -- Schedule operations -------------------------------------------------

    def get_schedule(self, schedule_id: int) -> FlowSchedule | None:
        return self._db.get(FlowSchedule, schedule_id)

    def list_schedules(
        self,
        registration_id: int | None = None,
        enabled_only: bool = False,
    ) -> list[FlowSchedule]:
        q = self._db.query(FlowSchedule)
        if registration_id is not None:
            q = q.filter_by(registration_id=registration_id)
        if enabled_only:
            q = q.filter(FlowSchedule.enabled.is_(True))
        return q.order_by(FlowSchedule.created_at.desc()).all()

    def create_schedule(self, schedule: FlowSchedule) -> FlowSchedule:
        self._db.add(schedule)
        self._db.commit()
        self._db.refresh(schedule)
        return schedule

    def update_schedule(self, schedule: FlowSchedule) -> FlowSchedule:
        self._db.commit()
        self._db.refresh(schedule)
        return schedule

    def delete_schedule(self, schedule_id: int) -> None:
        # Its runs stay as the flow's history, no longer pointing at the schedule.
        self._db.query(FlowRun).filter_by(schedule_id=schedule_id).update(
            {FlowRun.schedule_id: None}, synchronize_session=False
        )
        self._db.query(ScheduleTriggerTable).filter_by(schedule_id=schedule_id).delete()
        # Rules scoped to this schedule die with it — a stale rule would alert the old
        # owner's webhook about whichever future schedule reuses the SQLite rowid.
        self._db.query(NotificationRule).filter_by(schedule_id=schedule_id).delete()
        schedule = self._db.get(FlowSchedule, schedule_id)
        if schedule is not None:
            self._db.delete(schedule)
            self._db.commit()

    def count_schedules(self) -> int:
        return self._db.query(FlowSchedule).count()

    # -- Active run operations -----------------------------------------------

    def list_active_runs(
        self,
        *,
        visible_user_id: int | None = None,
        visible_flow_ids: Collection[int] = (),
        visible_namespace_ids: Collection[int] = (),
    ) -> list[FlowRun]:
        """Return runs that have not yet ended (ended_at IS NULL)."""
        q = self._apply_run_filters(
            self._db.query(FlowRun).filter(FlowRun.ended_at.is_(None)),
            visible_user_id=visible_user_id,
            visible_flow_ids=visible_flow_ids,
            visible_namespace_ids=visible_namespace_ids,
        )
        return q.order_by(FlowRun.started_at.desc()).all()

    def cancel_active_run(self, run_id: int, now: datetime) -> bool:
        """Close run *run_id* as cancelled at *now* if it has not ended; False when it already had.

        A keyed conditional UPDATE, so a completion that landed first keeps its outcome. The run is stamped as
        evaluated for notifications in the same statement: a cancel is deliberate and alerts nobody.
        """
        run = self._db.get(FlowRun, run_id)
        if run is None:
            return False
        values = {
            FlowRun.ended_at: now,
            FlowRun.success: False,
            FlowRun.cancelled: True,
            FlowRun.notification_processed_at: now,
        }
        if run.started_at:
            # SQLite stores naive datetimes, so compare both sides without tzinfo.
            started = run.started_at.replace(tzinfo=None)
            values[FlowRun.duration_seconds] = (now.replace(tzinfo=None) - started).total_seconds()
        matched = (
            self._db.query(FlowRun)
            .filter(FlowRun.id == run_id, FlowRun.ended_at.is_(None))
            .update(values, synchronize_session=False)
        )
        self._db.commit()
        self._db.refresh(run)
        return bool(matched)

    def has_active_run(self, registration_id: int) -> bool:
        """Check if a flow already has an active (unfinished) run."""
        return (
            self._db.query(FlowRun)
            .filter(self._runs_of_registration(registration_id), FlowRun.ended_at.is_(None))
            .first()
            is not None
        )

    def list_due_interval_schedules(self) -> list[FlowSchedule]:
        """Return enabled interval schedules (filtering done in Python)."""
        return (
            self._db.query(FlowSchedule)
            .filter(FlowSchedule.enabled.is_(True), FlowSchedule.schedule_type == "interval")
            .all()
        )

    def list_table_trigger_schedules(self) -> list[FlowSchedule]:
        """Return enabled table-trigger schedules."""
        return (
            self._db.query(FlowSchedule)
            .filter(FlowSchedule.enabled.is_(True), FlowSchedule.schedule_type == "table_trigger")
            .all()
        )

    def list_table_trigger_schedules_for_table(self, table_id: int) -> list[FlowSchedule]:
        """Return enabled table-trigger schedules watching a specific table."""
        return (
            self._db.query(FlowSchedule)
            .filter(
                FlowSchedule.enabled.is_(True),
                FlowSchedule.schedule_type == "table_trigger",
                FlowSchedule.trigger_table_id == table_id,
            )
            .all()
        )

    def get_trigger_table_ids(self, schedule_id: int) -> list[int]:
        """Return table IDs linked to a table_set_trigger schedule."""
        rows = (
            self._db.query(ScheduleTriggerTable.table_id).filter(ScheduleTriggerTable.schedule_id == schedule_id).all()
        )
        return [r[0] for r in rows]

    def set_trigger_table_ids(self, schedule_id: int, table_ids: list[int]) -> None:
        """Replace all trigger table links for a schedule."""
        self._db.query(ScheduleTriggerTable).filter_by(schedule_id=schedule_id).delete()
        for tid in table_ids:
            self._db.add(ScheduleTriggerTable(schedule_id=schedule_id, table_id=tid))
        self._db.commit()

    def delete_trigger_table_ids(self, schedule_id: int) -> None:
        """Remove all trigger table links for a schedule."""
        self._db.query(ScheduleTriggerTable).filter_by(schedule_id=schedule_id).delete()
        self._db.commit()

    # -- Visualizations ------------------------------------------------------

    def list_visualizations(self, catalog_table_id: int) -> list[CatalogVisualization]:
        return (
            self._db.query(CatalogVisualization)
            .filter_by(catalog_table_id=catalog_table_id)
            .order_by(CatalogVisualization.created_at.desc())
            .all()
        )

    def list_all_visualizations(self) -> list[CatalogVisualization]:
        return self._db.query(CatalogVisualization).order_by(CatalogVisualization.created_at.desc()).all()

    def list_dashboard_visualizations(self, dashboard_id: int) -> list[CatalogVisualization]:
        """The charts that belong to a dashboard."""
        return (
            self._db.query(CatalogVisualization)
            .filter_by(dashboard_id=dashboard_id)
            .order_by(CatalogVisualization.id)
            .all()
        )

    def get_visualization(self, viz_id: int) -> CatalogVisualization | None:
        return self._db.get(CatalogVisualization, viz_id)

    def get_visualization_by_name(self, catalog_table_id: int, name: str) -> CatalogVisualization | None:
        return self._db.query(CatalogVisualization).filter_by(catalog_table_id=catalog_table_id, name=name).first()

    def create_visualization(self, viz: CatalogVisualization) -> CatalogVisualization:
        self._db.add(viz)
        self._db.commit()
        self._db.refresh(viz)
        return viz

    def update_visualization(self, viz: CatalogVisualization) -> CatalogVisualization:
        self._db.commit()
        self._db.refresh(viz)
        return viz

    def stamp_visualization_updated_at(
        self, viz_id: int, expected: datetime | None, stamp: datetime
    ) -> bool:
        """Atomic CAS guard: stamp updated_at iff it still equals ``expected``.

        Runs as a conditional UPDATE so two concurrent writers cannot both pass
        the check; rowcount 0 means the token went stale (or the row vanished).
        Uncommitted — the caller's normal commit/rollback settles it.
        """
        q = self._db.query(CatalogVisualization).filter(CatalogVisualization.id == viz_id)
        if expected is not None:
            if expected.microsecond:
                q = q.filter(CatalogVisualization.updated_at == expected)
            else:
                # Legacy CURRENT_TIMESTAMP rows store no fractional part; match the second.
                low = expected.strftime("%Y-%m-%d %H:%M:%S")
                high = (expected + timedelta(seconds=1)).strftime("%Y-%m-%d %H:%M:%S")
                q = q.filter(
                    CatalogVisualization.updated_at >= low,
                    CatalogVisualization.updated_at < high,
                )
        rows = q.update({CatalogVisualization.updated_at: stamp}, synchronize_session=False)
        return rows > 0

    def delete_visualization(self, viz_id: int) -> None:
        viz = self._db.get(CatalogVisualization, viz_id)
        if viz is not None:
            sharing.delete_grants_for_resource(self._db, "visualization", viz_id)
            self._db.delete(viz)
            self._db.commit()

    # -- Dashboards ----------------------------------------------------------

    def list_dashboards(self) -> list[CatalogDashboard]:
        return self._db.query(CatalogDashboard).order_by(CatalogDashboard.updated_at.desc()).all()

    def get_dashboard(self, dashboard_id: int) -> CatalogDashboard | None:
        return self._db.get(CatalogDashboard, dashboard_id)

    def create_dashboard(self, dashboard: CatalogDashboard) -> CatalogDashboard:
        self._db.add(dashboard)
        self._db.commit()
        self._db.refresh(dashboard)
        return dashboard

    def update_dashboard(self, dashboard: CatalogDashboard) -> CatalogDashboard:
        self._db.commit()
        self._db.refresh(dashboard)
        return dashboard

    def bump_dashboard_layout_version(self, dashboard_id: int, expected: int | None) -> bool:
        """Atomic CAS guard: increment the write counter iff it still equals ``expected``.

        Conditional UPDATE so two concurrent writers cannot both pass; rowcount 0
        means a stale token (or, with no token, a concurrently deleted row).
        Uncommitted — the caller's normal commit/rollback settles it.
        """
        q = self._db.query(CatalogDashboard).filter(CatalogDashboard.id == dashboard_id)
        if expected is not None:
            q = q.filter(func.coalesce(CatalogDashboard.layout_version, 1) == expected)
        rows = q.update(
            {CatalogDashboard.layout_version: func.coalesce(CatalogDashboard.layout_version, 1) + 1},
            synchronize_session=False,
        )
        return rows > 0

    def delete_dashboard(self, dashboard_id: int) -> None:
        dashboard = self._db.get(CatalogDashboard, dashboard_id)
        if dashboard is not None:
            sharing.delete_grants_for_resource(self._db, "dashboard", dashboard_id)
            # SQLite does not enforce the foreign key, and a reused row id would hand a chart to a new dashboard.
            self._db.query(CatalogVisualization).filter_by(dashboard_id=dashboard_id).update(
                {CatalogVisualization.dashboard_id: None}
            )
            self._db.delete(dashboard)
            self._db.commit()

    # -- Notebooks -----------------------------------------------------------

    def list_notebooks(self) -> list[CatalogNotebook]:
        return self._db.query(CatalogNotebook).order_by(CatalogNotebook.updated_at.desc()).all()

    def get_notebook(self, notebook_id: int) -> CatalogNotebook | None:
        return self._db.get(CatalogNotebook, notebook_id)

    def get_notebook_by_name(self, namespace_id: int | None, name: str) -> CatalogNotebook | None:
        return self._db.query(CatalogNotebook).filter_by(namespace_id=namespace_id, name=name).first()

    def create_notebook(self, notebook: CatalogNotebook) -> CatalogNotebook:
        self._db.add(notebook)
        self._db.commit()
        self._db.refresh(notebook)
        return notebook

    def update_notebook(self, notebook: CatalogNotebook) -> CatalogNotebook:
        self._db.commit()
        self._db.refresh(notebook)
        return notebook

    def delete_notebook(self, notebook_id: int) -> None:
        notebook = self._db.get(CatalogNotebook, notebook_id)
        if notebook is not None:
            sharing.delete_grants_for_resource(self._db, "catalog_notebook", notebook_id)
            self._db.delete(notebook)
            self._db.commit()

    def count_notebooks_in_namespace(self, namespace_id: int) -> int:
        return self._db.query(CatalogNotebook).filter_by(namespace_id=namespace_id).count()
