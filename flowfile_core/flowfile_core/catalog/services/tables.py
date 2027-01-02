"""Catalog tables: registration, lookup, lifecycle, favourites, enrichment."""

from __future__ import annotations

import json
import logging
import os
import posixpath
from dataclasses import dataclass
from datetime import datetime, timedelta
from pathlib import Path
from typing import TYPE_CHECKING
from urllib.parse import urlsplit
from uuid import uuid4

from deltalake import DeltaTable
from pyarrow import dataset as ds
from requests.exceptions import RequestException
from sqlalchemy import func
from sqlalchemy.orm.attributes import flag_modified

from flowfile_core.catalog import table_sources
from flowfile_core.catalog.compute import uses_worker
from flowfile_core.catalog.delta_utils import (
    delete_table_storage,
    get_delta_table_size_bytes,
    is_delta_table,
    is_legacy_parquet,
    table_exists,
)
from flowfile_core.catalog.exceptions import (
    AmbiguousTableError,
    CdcCursorNotFoundError,
    CdcCursorsAtRiskError,
    CdcNotSupportedError,
    InvalidNamespaceStorageError,
    NamespaceNotFoundError,
    NotAuthorizedError,
    StaleWriteError,
    TableExistsError,
    TableFavoriteNotFoundError,
    TableLocationTakenError,
    TableNotFoundError,
)
from flowfile_core.catalog.repository import CatalogRepository
from flowfile_core.catalog.semantic import host as semantic
from flowfile_core.catalog.services._resolve import resolve_or_log
from flowfile_core.catalog.services.flows import FlowRegistrationService
from flowfile_core.catalog.services.namespaces import NamespaceService
from flowfile_core.catalog.services.schedules import ScheduleService
from flowfile_core.catalog.storage_backend import (
    CatalogStorageTarget,
    _catalog_table_dir_name,
    _is_cloud_uri,
    join_catalog_uri,
    locate_for_namespace,
    resolve_for_namespace,
)
from flowfile_core.catalog.validators import format_full_name, validate_table_registration
from flowfile_core.database.models import CatalogCdcCursor, CatalogNamespace, CatalogTable, TableFavorite
from flowfile_core.flowfile.execution import registry
from flowfile_core.flowfile.execution.errors import ComputeUnavailable
from flowfile_core.flowfile.flow_data_engine.subprocess_operations.subprocess_operations import (
    trigger_add_key_column,
    trigger_apply_table_edits,
    trigger_optimize_catalog_table,
    trigger_read_table_metadata,
    trigger_restore_version,
    trigger_vacuum_catalog_table,
)
from flowfile_core.schemas.catalog_schema import (
    CatalogTableOut,
    CdcCursorOut,
    CdcStatusOut,
    ColumnSchema,
    FlowSummary,
    OptimizeTableResponse,
    Scd2TableConfig,
    VacuumTableResponse,
    scd2_system_columns_missing,
)
from shared.path_utils import contained_path
from shared.storage_config import is_server_mode, require_flow_in_storage, storage

if TYPE_CHECKING:
    from flowfile_core.catalog.access import AccessResolver

logger = logging.getLogger(__name__)

_KEEP_SCD2 = object()
"""Sentinel: the caller says nothing about ``scd2_config``, so the stored value is kept.

``/refresh`` and the kernel writes pass it. Only the flow writer decides: a dict for SCD2, or ``None`` for any other
mode, which destroyed the history and so clears the flag.
"""

KEEP_PREDICTION = object()
"""Sentinel: the caller says nothing about ``prediction_table_id``, so the association is kept; ``None`` clears it.

Public, unlike ``_KEEP_SCD2``: the update route needs it to tell an absent field from an explicit null.
"""


def _scd2_columns_missing_from_schema(raw_scd2_config: str | None, schema_list: list[dict[str, str]] | None) -> bool:
    """True when a persisted SCD2 config names columns the schema about to be stored no longer has.

    The catalog record is the single source of truth for a table's SCD2 shape, so it must not
    outlive the columns it describes. An unreadable config is left alone — the writer path reports
    that far more usefully than a silent clear here would.
    """
    if not raw_scd2_config or not schema_list:
        return False
    try:
        cfg = json.loads(raw_scd2_config)
    except (TypeError, ValueError):
        return False
    return scd2_system_columns_missing(cfg, schema_list)


def managed_table_path(file_path: str) -> str | None:
    """*file_path* resolved, when it lies strictly under Flowfile's managed catalog dir; ``None`` otherwise.

    The catalog dir itself is not a table path, and object-storage URIs are never managed locally.
    """
    if _is_cloud_uri(file_path):
        return None
    try:
        base = os.path.realpath(storage.catalog_tables_directory)
        resolved = contained_path(base, file_path)
    except (ValueError, OSError):
        return None
    if resolved is None or resolved == base:
        return None
    return resolved


def table_storage_folders() -> tuple[str, str]:
    """The catalog tables folder as configured and as it resolves, both normalised."""
    spelled = os.path.normpath(os.path.abspath(storage.catalog_tables_directory))
    return spelled, os.path.realpath(spelled)


def relative_table_path(file_path: str | None, folders: tuple[str, str] | None = None) -> str | None:
    """Where *file_path* lies below the catalog tables folder, relative to it, spelled and never resolved; ``None``
    for the folder itself, a path elsewhere or an object-storage URI. *folders* is ``table_storage_folders()``,
    passed when many paths are placed at once."""
    if not file_path or _is_cloud_uri(file_path):
        return None
    path = os.path.normpath(os.path.abspath(file_path))
    for folder in folders or table_storage_folders():
        prefix = folder.rstrip(os.sep) + os.sep
        if os.path.normcase(path).startswith(os.path.normcase(prefix)):
            return path[len(prefix) :]
    return None


def plain_table_folder(file_path: str | None) -> str | None:
    """*file_path* resolved, when it lies strictly under the catalog tables folder; ``None`` when it does not (an
    object-storage URI, a path elsewhere).

    The tables folder itself may be reached through a link; no folder from there to the table may be one, as a
    table folder that links elsewhere would hand its reader or writer another table's files.

    Raises:
        ValueError: The table's folder, or a folder between the tables folder and it, is a symbolic link.
    """
    folders = table_storage_folders()
    relative = relative_table_path(file_path, folders)
    if relative is None:
        return None
    refused = ValueError(
        f"Catalog table storage {relative} is a link, not a folder of its own; an administrator must replace it."
    )
    current = folders[1]
    for part in relative.split(os.sep):
        current = os.path.join(current, part)
        if os.path.islink(current):
            raise refused
    if os.path.normcase(os.path.realpath(file_path)) != os.path.normcase(current):
        raise refused
    return current


def catalog_table_location(table_path: str, namespace_id: int | None) -> str | None:
    """*table_path* when it is a table directory in the catalog's storage; ``None`` otherwise.

    A local path must lie strictly under Flowfile's managed catalog dir (:func:`managed_table_path`). An
    object-storage URI must be *namespace_id*'s storage root joined with one directory name, the location the
    catalog writer gives a table there; a namespace on local disk takes no URI.
    """
    if not _is_cloud_uri(table_path):
        return managed_table_path(table_path)
    target = locate_for_namespace(namespace_id)
    if not target.is_cloud:
        return None
    root, parts = urlsplit(target.base), urlsplit(table_path.rstrip("/"))
    if (parts.scheme, parts.netloc) != (root.scheme, root.netloc):
        return None
    prefix = posixpath.normpath(root.path or "/").rstrip("/") + "/"
    key = posixpath.normpath(parts.path)
    if not key.startswith(prefix):
        return None
    # The rebuilt location must equal what was sent: object keys keep "." literally.
    dir_name = key[len(prefix) :]
    location = join_catalog_uri(target.base, dir_name)
    if not dir_name or "/" in dir_name or location != table_path.rstrip("/"):
        return None
    return location


def _is_managed_table_path(file_path: str) -> bool:
    """True when the storage path lives under Flowfile's managed catalog dir.

    External/user-registered paths (registered by pointing at an existing file
    outside the managed dir) return False and must never be deleted. Object-storage
    URIs are never managed locally, so cloud tables are not auto-deleted.
    """
    return managed_table_path(file_path) is not None


def _location_key(path: str) -> tuple[str, str]:
    """*path* as table locations are compared, with its separator: an object-storage URI with its key normalised, a
    local path resolved."""
    if _is_cloud_uri(path):
        parts = urlsplit(path)
        key = posixpath.normpath(parts.path or "/").rstrip("/")
        return f"{parts.scheme.lower()}://{parts.netloc}{key}", "/"
    return os.path.normcase(os.path.realpath(path)), os.sep


def _overlaps(a: tuple[str, str], b: tuple[str, str]) -> bool:
    """Whether two locations (``_location_key``) are one, or one lies inside the other."""
    (x, sep), (y, _) = a, b
    return x == y or x.startswith(y.rstrip(sep) + sep) or y.startswith(x.rstrip(sep) + sep)


@dataclass(frozen=True)
class CatalogMaterializationResult:
    table_path: str
    schema: list[dict[str, str]]
    row_count: int
    column_count: int
    size_bytes: int
    storage_format: str = "delta"


class TableService:
    """Owns catalog table CRUD, lookup, registration, favourites and enrichment."""

    def __init__(
        self,
        repo: CatalogRepository,
        namespaces: NamespaceService,
        flows: FlowRegistrationService,
        schedules: ScheduleService,
        access: AccessResolver | None = None,
    ) -> None:
        self.repo = repo
        self._namespaces = namespaces
        self._flows = flows
        self._schedules = schedules
        # None (internal callers, electron mode, tests) ⇒ unrestricted enrichment.
        self._access = access
        # Per-request cache of cloud connection availability by namespace_id (resolved once per catalog).
        self._cloud_conn_cache: dict[int | None, bool] = {}

    # Validation + resolution

    def validate_table_registration(self, name: str, namespace_id: int | None) -> None:
        """Check that the namespace exists and the table name is unique."""
        validate_table_registration(
            name,
            namespace_id,
            namespace_exists=lambda nid: self.repo.get_namespace(nid) is not None,
            table_by_name_exists=lambda n, nid: self.repo.get_table_by_name(n, nid) is not None,
        )

    def resolve_table(
        self,
        reference: str,
        default_namespace_id: int | None = None,
        strict: bool = False,
    ) -> CatalogTable:
        """Resolve a ``"catalog.schema.table"``, ``"ns.table"`` or bare ``"table"`` reference.

        Splitting on every dot is unambiguous because ``reject_dot_in_name`` forbids
        dots in namespace and table names.
        """
        if not reference:
            raise TableNotFoundError(name=reference)

        if "." in reference:
            parts = reference.split(".")
            if not all(parts):
                raise TableNotFoundError(name=reference)
            if len(parts) == 2:
                return self._resolve_qualified(parts[0], parts[1], strict=strict)
            if len(parts) == 3:
                return self._resolve_fully_qualified(parts[0], parts[1], parts[2])
            raise TableNotFoundError(name=reference)

        return self._resolve_bare(reference, default_namespace_id, strict=strict)

    def _all_namespaces_named(self, ns_name: str) -> list[CatalogNamespace]:
        roots = self.repo.list_root_namespaces()
        out: list[CatalogNamespace] = list(roots)
        for root in roots:
            out.extend(self.repo.list_child_namespaces(root.id))
        return [namespace for namespace in out if namespace.name == ns_name]

    def _resolve_qualified(self, ns_name: str, table_name: str, *, strict: bool) -> CatalogTable:
        candidates_ns = self._all_namespaces_named(ns_name)
        if not candidates_ns:
            raise NamespaceNotFoundError(name=ns_name)

        tables: list[CatalogTable] = []
        for namespace in candidates_ns:
            t = self.repo.get_table_by_name(table_name, namespace.id)
            if t is not None:
                tables.append(t)
        if not tables:
            raise TableNotFoundError(name=f"{ns_name}.{table_name}")
        if len(tables) == 1:
            return tables[0]
        return self._disambiguate(f"{ns_name}.{table_name}", tables, strict=strict)

    def _resolve_fully_qualified(self, catalog_name: str, schema_name: str, table_name: str) -> CatalogTable:
        """Resolve ``catalog.schema.table``; unambiguous, so no disambiguation pass."""
        namespace_id = self._namespaces.resolve_namespace_id_by_path(catalog_name, schema_name)
        if namespace_id is None:
            raise NamespaceNotFoundError(name=f"{catalog_name}.{schema_name}")
        table = self.repo.get_table_by_name(table_name, namespace_id)
        if table is None:
            raise TableNotFoundError(name=f"{catalog_name}.{schema_name}.{table_name}")
        return table

    def _resolve_bare(self, name: str, default_namespace_id: int | None, *, strict: bool) -> CatalogTable:
        if default_namespace_id is not None:
            t = self.repo.get_table_by_name(name, default_namespace_id)
            if t is None:
                raise TableNotFoundError(name=name)
            return t
        matches = self.repo.list_tables_by_name(name)
        if not matches:
            raise TableNotFoundError(name=name)
        if len(matches) == 1:
            return matches[0]
        return self._disambiguate(name, matches, strict=strict)

    def _disambiguate(self, reference: str, matches: list[CatalogTable], *, strict: bool) -> CatalogTable:
        candidates = [
            {
                "id": t.id,
                "name": t.name,
                "namespace_id": t.namespace_id,
                "namespace_name": self._namespaces.resolve_namespace_name(t.namespace_id),
            }
            for t in matches
        ]
        if strict:
            raise AmbiguousTableError(name=reference, candidates=candidates)
        picked_candidate, *other_candidates = candidates
        alternatives = ", ".join(
            f"{format_full_name(c['namespace_name'], c['name'])} (id={c['id']})" for c in other_candidates
        )
        logger.warning(
            "Ambiguous table reference '%s' resolved to id=%s (%s). Other candidates: %s",
            reference,
            picked_candidate["id"],
            format_full_name(picked_candidate["namespace_name"], picked_candidate["name"]),
            alternatives,
        )
        return matches[0]

    # Metadata helpers

    @staticmethod
    def _read_table_metadata(
        table_path: str, storage_format: str, storage: dict | None = None
    ) -> tuple[list[dict[str, str]], int, int, int]:
        """Read schema, row_count, column_count, size_bytes from a table.

        The worker reads an object-storage table (*storage* set), and a managed local table when ``uses_worker()``;
        an unreachable worker is ``ComputeUnavailable``, never a read here instead. An external local table, whose
        bare name the worker's routes cannot resolve, is read in this process.
        """
        is_cloud = storage is not None
        if is_cloud or (uses_worker() and _is_managed_table_path(table_path)):
            worker_url = registry.worker_url()
            try:
                data = trigger_read_table_metadata(
                    _catalog_table_dir_name(table_path), storage=storage, worker_url=worker_url
                )
            except RequestException as exc:
                raise ComputeUnavailable(f"Could not reach the worker at {worker_url}: {exc}") from exc
            schema_list = [{"name": c["name"], "dtype": c["dtype"]} for c in data["column_schema"]]
            return schema_list, data["row_count"], data["column_count"], data["size_bytes"]

        path = Path(table_path)

        if storage_format == "delta" or (storage_format is None and is_delta_table(path)):
            delta_table = DeltaTable(str(path))
            pa_schema = delta_table.schema().to_arrow()
            schema_list = [{"name": field.name, "dtype": str(field.type)} for field in pa_schema]
            from shared.delta_utils import delta_row_count

            row_count = delta_row_count(delta_table)
            size_bytes = get_delta_table_size_bytes(path)
        else:
            dataset = ds.dataset(str(path), format="parquet")
            schema_list = [{"name": field.name, "dtype": str(field.type)} for field in dataset.schema]
            row_count = dataset.count_rows()
            size_bytes = path.stat().st_size

        return schema_list, row_count, len(schema_list), size_bytes

    @staticmethod
    def _parse_schema_columns(table: CatalogTable) -> list[ColumnSchema]:
        """The columns of a catalog table: parsed from its row here, as given on a remote catalog's row."""
        if table_sources.is_remote(getattr(table, "source", None)):
            return list(table.schema_columns)
        if not table.schema_json:
            return []
        try:
            raw = json.loads(table.schema_json)
            return [ColumnSchema(name=c["name"], dtype=c["dtype"]) for c in raw]
        except (json.JSONDecodeError, KeyError, TypeError):
            return []

    @staticmethod
    def _parse_partition_columns(table: CatalogTable) -> list[str] | None:
        """Parse the JSON-encoded partition columns from a catalog table."""
        raw = getattr(table, "partition_columns", None)
        if not raw:
            return None
        try:
            return list(json.loads(raw))
        except (json.JSONDecodeError, TypeError):
            return None

    @staticmethod
    def _parse_scd2_config(table: CatalogTable) -> Scd2TableConfig | None:
        """Parse the JSON-encoded SCD2 shape from a catalog table, or ``None`` if not SCD2."""
        raw = getattr(table, "scd2_config", None)
        if not raw:
            return None
        try:
            return Scd2TableConfig.model_validate(json.loads(raw))
        except (json.JSONDecodeError, TypeError, ValueError):
            logger.warning("Unreadable scd2_config on catalog table %s", table.id)
            return None

    def _resolve_flow_name(self, registration_id: int | None) -> str | None:
        """Look up a flow registration name by id, returning None when absent."""
        if not registration_id:
            return None
        reg = self.repo.get_flow(registration_id)
        return reg.name if reg else None

    def _can_read_table(self, table_id: int) -> bool:
        """Whether the caller may see *table_id* at all; always True when unrestricted.

        Mirrors the id set ``CatalogService._filter_by_access`` uses, so a cross-referenced
        table's name is exposed exactly when that table would itself be listed.
        """
        if self._access is None or not self._access.restricted:
            return True
        return table_id in self._access.accessible_ids("catalog_table")

    def _resolve_table_name(self, table_id: int | None) -> str | None:
        """Name of a cross-referenced catalog table, or None when it is gone or off-limits.

        Row filtering drops whole tables but never enrichment fields, so an inaccessible
        target must degrade to a bare id here rather than leak its name.
        """
        if not table_id or not self._can_read_table(table_id):
            return None
        target = self.repo.get_table(table_id)
        return target.name if target else None

    def _cloud_storage_connection_available(self, namespace_id: int | None) -> bool:
        """True when the catalog's object-storage connection still resolves (memoized per request, no data probe)."""
        if namespace_id in self._cloud_conn_cache:
            return self._cloud_conn_cache[namespace_id]
        try:
            available = resolve_for_namespace(namespace_id).is_cloud
        except Exception:
            logger.debug("Catalog cloud storage connection unavailable for namespace %s", namespace_id, exc_info=True)
            available = False
        self._cloud_conn_cache[namespace_id] = available
        return available

    def _is_remote_storage(self, table: CatalogTable) -> bool:
        """True when the table's data lives on object storage.

        Either its ``file_path`` is a cloud URI, or its catalog is backed by object
        storage (where physical tables are stored under a bare dir name that resolves
        to S3). This gates the UI so remote previews load on demand, not eagerly.
        """
        if getattr(table, "table_type", "physical") == "virtual":
            return False
        if _is_cloud_uri(table.file_path or ""):
            return True
        return self._cloud_storage_connection_available(table.namespace_id)

    def _check_file_exists(self, table: CatalogTable) -> bool:
        """Determine whether the backing data for a table is available."""
        is_virtual = getattr(table, "table_type", "physical") == "virtual"
        if is_virtual:
            return True
        if not table.file_path:
            file_exists = False
        elif self._is_remote_storage(table):
            file_exists = self._cloud_storage_connection_available(table.namespace_id)
        else:
            file_exists = table_exists(table.file_path)
        if not file_exists:
            logger.warning(
                "Catalog table %s (id=%d) references missing file: %s",
                table.name,
                table.id,
                table.file_path,
            )
        return file_exists

    @staticmethod
    def _compute_laziness_blockers(producer_file_path: str | None) -> list[str] | None:
        """Compute laziness blockers for a virtual table from its producer flow.

        The two ``resolve_or_log`` sites cover the broad set of errors that
        can come out of opening a flow file or running the laziness pass —
        polars/io errors, missing files, malformed YAML.
        """
        if not producer_file_path:
            return None

        from flowfile_core.flowfile.handler import open_flow

        flow_graph = resolve_or_log(
            lambda: open_flow(require_flow_in_storage(Path(producer_file_path))),
            kind="producer flow for laziness inspection",
            identifier=producer_file_path,
        )
        if flow_graph is None:
            return None

        result = resolve_or_log(
            lambda: flow_graph.check_flow_laziness(),
            kind="laziness inspection on producer flow",
            identifier=producer_file_path,
        )
        if result is None:
            return None
        _, reasons = result
        return reasons

    # DTO conversion + bulk enrichment

    def table_to_out(
        self,
        table: CatalogTable,
        user_id: int | None = None,
        compute_laziness: bool = False,
    ) -> CatalogTableOut:
        columns = self._parse_schema_columns(table)
        source_registration_name = self._resolve_flow_name(table.source_registration_id)
        producer_registration_name = self._resolve_flow_name(table.producer_registration_id)

        readers = self.repo.list_readers_for_table(table.id)
        read_by_flows = [FlowSummary(id=r.id, name=r.name) for r in readers]

        is_favorite = False
        if user_id is not None:
            is_favorite = self.repo.get_table_favorite(user_id, table.id) is not None

        file_exists_flag = self._check_file_exists(table)

        is_virtual = getattr(table, "table_type", "physical") == "virtual"
        laziness_blockers: list[str] | None = None
        if compute_laziness and is_virtual and table.producer_registration_id:
            producer = self.repo.get_flow(table.producer_registration_id)
            laziness_blockers = self._compute_laziness_blockers(producer.flow_path if producer else None)

        namespace_name = self._namespaces.resolve_namespace_name(table.namespace_id)
        full_table_name = format_full_name(namespace_name, table.name)
        qualified_name = format_full_name(self._namespaces.resolve_namespace_path(table.namespace_id), table.name)

        return CatalogTableOut(
            id=table.id,
            name=table.name,
            namespace_id=table.namespace_id,
            namespace_name=namespace_name,
            full_table_name=full_table_name,
            qualified_name=qualified_name,
            description=table.description,
            owner_id=table.owner_id,
            file_exists=file_exists_flag,
            is_remote_storage=self._is_remote_storage(table),
            is_favorite=is_favorite,
            schema_columns=columns,
            row_count=table.row_count,
            column_count=table.column_count,
            size_bytes=table.size_bytes,
            file_path=table.file_path,
            source_registration_id=table.source_registration_id,
            source_registration_name=source_registration_name,
            source_run_id=table.source_run_id,
            read_by_flows=read_by_flows,
            table_type=getattr(table, "table_type", "physical"),
            producer_registration_id=table.producer_registration_id,
            producer_registration_name=producer_registration_name,
            is_optimized=getattr(table, "is_optimized", None),
            laziness_blockers=laziness_blockers,
            sql_query=getattr(table, "sql_query", None),
            polars_plan=getattr(table, "polars_plan", None),
            source_table_versions=getattr(table, "source_table_versions", None),
            partition_columns=self._parse_partition_columns(table),
            scd2=self._parse_scd2_config(table),
            cdc_enabled=bool(table.cdc_enabled),
            cdc_enabled_version=table.cdc_enabled_version,
            prediction_table_id=table.prediction_table_id,
            prediction_table_name=self._resolve_table_name(table.prediction_table_id),
            created_at=table.created_at,
            updated_at=table.updated_at,
        )

    def bulk_enrich_tables(self, tables: list[CatalogTable], user_id: int) -> list[CatalogTableOut]:
        """Enrich multiple tables with favorite status in bulk to avoid N+1 queries."""
        if not tables:
            return []

        table_ids = [t.id for t in tables]
        favorite_ids = self.repo.bulk_get_favorite_table_ids(user_id, table_ids)

        ns_name_cache: dict[int, str | None] = {}
        ns_path_cache: dict[int, str | None] = {}
        for t in tables:
            if t.namespace_id is not None and t.namespace_id not in ns_name_cache:
                ns_name_cache[t.namespace_id] = self._namespaces.resolve_namespace_name(t.namespace_id)
                ns_path_cache[t.namespace_id] = self._namespaces.resolve_namespace_path(t.namespace_id)

        prediction_name_cache: dict[int, str | None] = {t.id: t.name for t in tables if self._can_read_table(t.id)}

        result: list[CatalogTableOut] = []
        for table in tables:
            columns = self._parse_schema_columns(table)
            source_registration_name = self._resolve_flow_name(table.source_registration_id)
            producer_registration_name = self._resolve_flow_name(table.producer_registration_id)

            readers = self.repo.list_readers_for_table(table.id)
            read_by_flows = [FlowSummary(id=r.id, name=r.name) for r in readers]

            file_exists_flag = self._check_file_exists(table)

            namespace_name = ns_name_cache.get(table.namespace_id) if table.namespace_id is not None else None
            namespace_path = ns_path_cache.get(table.namespace_id) if table.namespace_id is not None else None
            full_table_name = format_full_name(namespace_name, table.name)
            qualified_name = format_full_name(namespace_path, table.name)

            prediction_table_id = table.prediction_table_id
            prediction_table_name = None
            if prediction_table_id:
                if prediction_table_id not in prediction_name_cache:
                    prediction_name_cache[prediction_table_id] = self._resolve_table_name(prediction_table_id)
                prediction_table_name = prediction_name_cache[prediction_table_id]

            result.append(
                CatalogTableOut(
                    id=table.id,
                    name=table.name,
                    namespace_id=table.namespace_id,
                    namespace_name=namespace_name,
                    full_table_name=full_table_name,
                    qualified_name=qualified_name,
                    description=table.description,
                    owner_id=table.owner_id,
                    file_exists=file_exists_flag,
                    is_remote_storage=self._is_remote_storage(table),
                    is_favorite=table.id in favorite_ids,
                    schema_columns=columns,
                    row_count=table.row_count,
                    column_count=table.column_count,
                    size_bytes=table.size_bytes,
                    file_path=table.file_path,
                    source_registration_id=table.source_registration_id,
                    source_registration_name=source_registration_name,
                    source_run_id=table.source_run_id,
                    read_by_flows=read_by_flows,
                    table_type=getattr(table, "table_type", "physical"),
                    producer_registration_id=table.producer_registration_id,
                    producer_registration_name=producer_registration_name,
                    is_optimized=getattr(table, "is_optimized", None),
                    sql_query=getattr(table, "sql_query", None),
                    polars_plan=getattr(table, "polars_plan", None),
                    source_table_versions=getattr(table, "source_table_versions", None),
                    partition_columns=self._parse_partition_columns(table),
                    scd2=self._parse_scd2_config(table),
                    cdc_enabled=bool(table.cdc_enabled),
                    cdc_enabled_version=table.cdc_enabled_version,
                    prediction_table_id=prediction_table_id,
                    prediction_table_name=prediction_table_name,
                    created_at=table.created_at,
                    updated_at=table.updated_at,
                )
            )
        return result

    # Materialisation + registration

    def _materialize_table_with_worker(
        self,
        source_file_path: str,
        table_name: str | None = None,
        storage: dict | None = None,
    ) -> CatalogMaterializationResult:
        # Looked up at call time, so tests that patch catalog.service.trigger_catalog_materialize reach it.
        from flowfile_core.catalog import service as _service_module

        response = _service_module.trigger_catalog_materialize(
            source_file_path=source_file_path,
            table_name=table_name,
            storage=storage,
            worker_url=registry.worker_url(),
        )
        if response.ok:
            data = response.json()
            schema = [
                {"name": col["name"], "dtype": col["dtype"]}
                for col in data.get("column_schema", [])
                if "name" in col and "dtype" in col
            ]
            return CatalogMaterializationResult(
                table_path=data["table_path"],
                schema=schema,
                row_count=data["row_count"],
                column_count=data["column_count"],
                size_bytes=data["size_bytes"],
                storage_format="delta",
            )

        detail = None
        try:
            detail = response.json().get("detail")
        except (ValueError, AttributeError):
            detail = None

        if response.status_code == 422:
            if isinstance(detail, dict) and detail.get("error_type") == "unsupported_file_type":
                raise ValueError(detail.get("message", "Unsupported file type"))
            raise ValueError(detail.get("message", "Unsupported file type") if isinstance(detail, dict) else "")

        if isinstance(detail, dict):
            message = detail.get("message", response.text)
        else:
            message = response.text
        raise RuntimeError(f"Worker catalog materialization failed: {message}")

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
        """Register a new table by materializing it as a Delta table."""
        self.validate_table_registration(name, namespace_id)

        target = resolve_for_namespace(namespace_id)
        materialized = self._materialize_table_with_worker(
            source_file_path=file_path,
            table_name=name,
            storage=target.to_worker_payload(),
        )

        return self._create_table_record_from_metadata(
            name=name,
            table_path=materialized.table_path,
            schema=materialized.schema,
            row_count=materialized.row_count,
            column_count=materialized.column_count,
            size_bytes=materialized.size_bytes,
            owner_id=owner_id,
            namespace_id=namespace_id,
            description=description,
            source_registration_id=source_registration_id,
            source_run_id=source_run_id,
            storage_format=materialized.storage_format,
        )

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
    ) -> CatalogTableOut:
        """Register an already-materialized table (Delta or Parquet) in the catalog."""
        self.validate_table_registration(name, namespace_id)

        if schema is not None and row_count is not None and size_bytes is not None:
            schema_list = schema
            if column_count is None:
                column_count = len(schema_list)
        else:
            target = resolve_for_namespace(namespace_id)
            schema_list, row_count, column_count, size_bytes = self._read_table_metadata(
                table_path, storage_format, storage=target.to_worker_payload()
            )

        return self._create_table_record_from_metadata(
            name=name,
            table_path=table_path,
            schema=schema_list,
            row_count=row_count,
            column_count=column_count,
            size_bytes=size_bytes,
            owner_id=owner_id,
            namespace_id=namespace_id,
            description=description,
            source_registration_id=source_registration_id,
            source_run_id=source_run_id,
            storage_format=storage_format,
            partition_columns=partition_columns,
            scd2_config=scd2_config,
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
        """Backward-compatible alias for ``register_table_from_data``."""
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
    ) -> CatalogTableOut:
        """Replace the data of an existing catalog table **in-place** and move its ``updated_at``, also when the new
        data has the facts the old had; with ``cdc_enabled_version`` the table is marked change-tracked from that
        version, as ``enable_cdc`` marks it, which moves nothing by itself. ``data_changed`` false records what a
        maintenance found (an optimize's or vacuum's new size): ``updated_at`` is kept and no table trigger fires, as
        ``_update_table_size`` does for a local table."""
        table = self.repo.get_table(table_id)
        if table is None:
            raise TableNotFoundError(table_id=table_id)

        resolved_path_str = table_path or parquet_path or table.file_path
        if resolved_path_str is None:
            raise ValueError("overwrite_table_data requires either table_path or parquet_path")
        is_cloud = _is_cloud_uri(resolved_path_str)

        if storage_format is None:
            storage_format = "delta" if (is_cloud or is_delta_table(Path(resolved_path_str))) else "parquet"

        if schema is not None and row_count is not None and size_bytes is not None:
            schema_list = schema
            if column_count is None:
                column_count = len(schema_list)
        else:
            target = resolve_for_namespace(table.namespace_id)
            schema_list, row_count, column_count, size_bytes = self._read_table_metadata(
                resolved_path_str, storage_format, storage=target.to_worker_payload()
            )

        if not is_cloud:
            old_path = Path(table.file_path)
            if os.path.realpath(old_path) != os.path.realpath(resolved_path_str) and old_path.exists():
                try:
                    delete_table_storage(old_path)
                except OSError:
                    logger.warning("Failed to delete old table storage %s", old_path, exc_info=True)

        table.file_path = resolved_path_str
        table.storage_format = storage_format
        table.schema_json = json.dumps(schema_list)
        table.row_count = row_count
        table.column_count = column_count
        table.size_bytes = size_bytes
        if partition_columns is not None:
            table.partition_columns = json.dumps(partition_columns) if partition_columns else None
        if scd2_config is not _KEEP_SCD2:
            # An explicit None clears the flag: a plain overwrite or append destroys the SCD2 history.
            table.scd2_config = json.dumps(scd2_config) if scd2_config else None
        elif _scd2_columns_missing_from_schema(table.scd2_config, schema_list):
            # A kernel write or /refresh dropped the SCD2 columns; readers would filter on columns that are gone.
            logger.warning(
                "Catalog table %s: clearing stale SCD2 tracking: table data no longer carries its SCD2 columns",
                table.id,
            )
            table.scd2_config = None
        if source_registration_id is not None:
            table.source_registration_id = source_registration_id
        if source_run_id is not None:
            table.source_run_id = source_run_id
        if description is not None:
            table.description = description

        if not data_changed:
            flag_modified(table, "updated_at")
        elif cdc_enabled_version is None:
            table.updated_at = func.now()  # onupdate skips a row whose facts all stayed the same
        table = self.repo.update_table(table)
        if cdc_enabled_version is not None:
            table = self.repo.set_cdc_enabled(table.id, cdc_enabled_version)

        if data_changed:
            self._schedules.safely_fire_table_trigger_schedules(table.id, table.updated_at)

        return self.table_to_out(table)

    def _create_table_record_from_metadata(
        self,
        name: str,
        table_path: str,
        schema: list[dict[str, str]],
        row_count: int,
        column_count: int,
        size_bytes: int,
        owner_id: int,
        namespace_id: int | None,
        description: str | None,
        source_registration_id: int | None,
        source_run_id: int | None,
        storage_format: str = "delta",
        partition_columns: list[str] | None = None,
        scd2_config: dict | None = None,
    ) -> CatalogTableOut:
        table = CatalogTable(
            name=name,
            namespace_id=namespace_id,
            description=description,
            owner_id=owner_id,
            file_path=table_path,
            storage_format=storage_format,
            schema_json=json.dumps(schema),
            row_count=row_count,
            column_count=column_count,
            size_bytes=size_bytes,
            partition_columns=json.dumps(partition_columns) if partition_columns else None,
            scd2_config=json.dumps(scd2_config) if scd2_config else None,
            source_registration_id=source_registration_id,
            source_run_id=source_run_id,
        )
        table = self.repo.create_table(table)
        return self.table_to_out(table)

    # Delta maintenance (optimize / vacuum)

    def _require_delta_table_path(self, table: CatalogTable) -> str:
        """Guard: ensure *table* is a physical Delta table, else raise ``ValueError``.

        Returns the local path or object-storage URI; a cloud delta table is accepted on
        trust (no local ``_delta_log`` probe).
        """
        if getattr(table, "table_type", "physical") == "virtual" or not table.file_path:
            raise ValueError(f"Table '{table.name}' is virtual and has no Delta storage to maintain")
        if _is_cloud_uri(table.file_path):
            if getattr(table, "storage_format", "delta") != "delta":
                raise ValueError(f"Table '{table.name}' is not a Delta table")
            return table.file_path
        path = Path(table.file_path)
        if table.storage_format != "delta" or is_legacy_parquet(path) or not is_delta_table(path):
            raise ValueError(f"Table '{table.name}' is not a Delta table")
        return str(path)

    def _update_table_size(self, table: CatalogTable, size_bytes: int | None, user_id: int | None = None) -> None:
        """Persist a recomputed size after a maintenance op, on the catalog that keeps the row."""
        if size_bytes is None or table_sources.write_row(table, user_id, size_bytes=size_bytes, data_changed=False):
            return
        table.size_bytes = size_bytes
        # Not a data change: table-trigger schedules fire on updated_at, so suppress its onupdate.
        flag_modified(table, "updated_at")
        self.repo.update_table(table)

    def optimize_table(
        self, table_id: int, z_order_columns: list[str] | None = None, user_id: int | None = None
    ) -> OptimizeTableResponse:
        """Compact (and optionally Z-order) a Delta catalog table, refreshing its size."""
        table = table_sources.table_row(self.repo, table_id, user_id)
        data_path = self._require_delta_table_path(table)
        is_cloud = _is_cloud_uri(data_path)

        if z_order_columns:
            valid = {c.name for c in self._parse_schema_columns(table)}
            missing = [c for c in z_order_columns if c not in valid]
            if missing:
                raise ValueError(f"z_order_columns not in table schema: {missing}")

        [target] = table_sources.row_targets([table], user_id, "optimize", writes=True)
        storage_options = target.storage_options if is_cloud else None

        if uses_worker():
            result = trigger_optimize_catalog_table(
                _catalog_table_dir_name(data_path),
                z_order_columns,
                storage=target.to_worker_payload(),
                worker_url=registry.worker_url(),
            )
            metrics, size_bytes = result.get("metrics", {}), result.get("size_bytes")
        else:
            from shared.delta_utils import get_delta_size_bytes, optimize_delta

            metrics = optimize_delta(
                data_path, z_order_columns=z_order_columns or None, storage_options=storage_options
            )
            size_bytes = (
                get_delta_size_bytes(data_path, storage_options=storage_options)
                if is_cloud
                else get_delta_table_size_bytes(Path(data_path))
            )

        self._update_table_size(table, size_bytes, user_id)
        return OptimizeTableResponse(metrics=metrics, size_bytes=size_bytes)

    def vacuum_table(
        self,
        table_id: int,
        retention_hours: int = 168,
        dry_run: bool = True,
        force: bool = False,
        user_id: int | None = None,
    ) -> VacuumTableResponse:
        """Vacuum tombstoned files from a Delta catalog table; refresh size on a real run."""
        table = table_sources.table_row(self.repo, table_id, user_id)
        data_path = self._require_delta_table_path(table)
        is_cloud = _is_cloud_uri(data_path)
        if not force:
            at_risk = self._cdc_cursors_at_risk(table, retention_hours)
            if at_risk:
                raise CdcCursorsAtRiskError(at_risk)

        [target] = table_sources.row_targets([table], user_id, "vacuum", writes=True)
        storage_options = target.storage_options if is_cloud else None

        if uses_worker():
            result = trigger_vacuum_catalog_table(
                _catalog_table_dir_name(data_path),
                retention_hours,
                dry_run,
                storage=target.to_worker_payload(),
                worker_url=registry.worker_url(),
            )
            files, size_bytes = result.get("files_removed", []), result.get("size_bytes")
        else:
            from shared.delta_utils import get_delta_size_bytes, vacuum_delta

            files = vacuum_delta(
                data_path, retention_hours=retention_hours, dry_run=dry_run, storage_options=storage_options
            )
            size_bytes = (
                get_delta_size_bytes(data_path, storage_options=storage_options)
                if is_cloud
                else get_delta_table_size_bytes(Path(data_path))
            )

        if not dry_run:
            self._update_table_size(table, size_bytes, user_id)
        return VacuumTableResponse(
            dry_run=dry_run,
            files_removed=list(files),
            file_count=len(files),
            size_bytes=size_bytes,
        )

    # Change tracking (CDC)

    @staticmethod
    def _scd2_of(table: CatalogTable | CatalogTableOut):
        """A table's SCD2 tracking: a row of its own keeps it as ``scd2_config``, a remote catalog's as ``scd2``."""
        return getattr(table, "scd2_config", None) or getattr(table, "scd2", None)

    def _require_cdc_capable_path(self, table: CatalogTable) -> str:
        """Guard: only a physical, non-SCD2 Delta table can carry a change data feed.

        Returns the local path or object-storage URI.
        """
        if getattr(table, "table_type", "physical") == "virtual" or not table.file_path:
            raise CdcNotSupportedError(f"Table '{table.name}' is virtual and has no Delta history to track")
        if self._scd2_of(table):
            raise CdcNotSupportedError(
                f"Table '{table.name}' is SCD2-tracked; its history already lives in its validity columns"
            )
        if _is_cloud_uri(table.file_path):
            if getattr(table, "storage_format", "delta") != "delta":
                raise CdcNotSupportedError(f"Table '{table.name}' is not a Delta table and cannot track changes")
            return table.file_path
        path = Path(table.file_path)
        if table.storage_format != "delta" or is_legacy_parquet(path) or not is_delta_table(path):
            raise CdcNotSupportedError(f"Table '{table.name}' is not a Delta table and cannot track changes")
        return str(path)

    def _cdc_storage_options(
        self, table: CatalogTable, user_id: int | None = None, writes: bool = False
    ) -> dict[str, str] | None:
        """The storage options of a table on object storage, from ``table_sources.row_targets``; with ``writes`` ones
        that may also change it."""
        if not table.file_path or not _is_cloud_uri(table.file_path):
            return None
        [target] = table_sources.row_targets([table], user_id, "track-changes", writes=writes)
        return target.storage_options

    def _live_delta_version(self, table: CatalogTable, user_id: int | None = None) -> int | None:
        """Live Delta head, or ``None`` when the table has no readable Delta log."""
        from shared.delta_utils import get_delta_head_version

        if not table.file_path or getattr(table, "storage_format", "delta") != "delta":
            return None
        try:
            return get_delta_head_version(table.file_path, storage_options=self._cdc_storage_options(table, user_id))
        except Exception:
            logger.debug("Could not read Delta head for table %s", table.id, exc_info=True)
            return None

    def _cursor_out(self, cursor: CatalogCdcCursor, head: int | None) -> CdcCursorOut:
        out = CdcCursorOut.model_validate(cursor)
        if head is not None:
            out.pending_commits = max(0, head - out.last_version)
        return out

    def get_cdc_status(self, table_id: int, user_id: int | None = None) -> CdcStatusOut:
        """Change-tracking state plus every consumer's position in the table's feed, from the catalog that keeps the
        row and its cursors; the head is read here."""
        table = table_sources.table_row(self.repo, table_id, user_id)
        head = self._live_delta_version(table, user_id)
        kept = table_sources.cursors(table_id, user_id)
        kept = self.repo.list_cdc_cursors(table_id) if kept is None else kept
        return CdcStatusOut(
            cdc_enabled=bool(table.cdc_enabled),
            cdc_enabled_version=table.cdc_enabled_version,
            current_version=head,
            cursors=[self._cursor_out(c, head) for c in kept],
        )

    def enable_cdc(self, table_id: int, user_id: int | None = None) -> CdcStatusOut:
        """Turn the Delta change data feed on and mirror it onto the catalog row, a remote catalog's on its refresh
        route.

        Idempotent: an already-enabled table keeps the floor recorded when it was first
        enabled, which is the version its feed genuinely became readable at.
        """
        from shared.delta_utils import enable_change_data_feed

        table = table_sources.table_row(self.repo, table_id, user_id)
        data_path = self._require_cdc_capable_path(table)
        options = self._cdc_storage_options(table, user_id, writes=True)
        enabled_version = enable_change_data_feed(data_path, storage_options=options)
        if not table_sources.write_row(table, user_id, cdc_enabled_version=enabled_version):
            self.repo.set_cdc_enabled(table_id, enabled_version)
        return self.get_cdc_status(table_id, user_id)

    def reset_cdc_cursor(
        self, table_id: int, consumer_key: str, to: str | int, user_id: int | None = None
    ) -> CdcCursorOut:
        """Move a cursor to the live head (``"now"``), below the floor (``"beginning"``) or a version; a remote
        catalog's cursor to the version the head read here resolves it to, on that catalog's route."""
        from flowfile_core.flowfile.catalog_cdc import init_cursor_value

        table = table_sources.table_row(self.repo, table_id, user_id)
        remote = table_sources.remote_of(table_id) is not None
        if not remote and self.repo.get_cdc_cursor(table_id, consumer_key) is None:
            raise CdcCursorNotFoundError(table_id, consumer_key)
        head = self._live_delta_version(table, user_id)
        if to in ("now", "beginning"):
            if head is None:
                raise ValueError(f"Could not read the Delta version of table '{table.name}'")
            version = init_cursor_value(str(to), head, table.cdc_enabled_version)
        else:
            version = int(to)
        if remote:
            return self._cursor_out(table_sources.reset_cursor(table_id, user_id, consumer_key, version), head)
        cursor = self.repo.reset_cdc_cursor(table_id, consumer_key, version)
        return self._cursor_out(cursor, head)

    def delete_cdc_cursor(self, table_id: int, consumer_key: str) -> None:
        """Forget a consumer's position; its next read re-initialises per the node's start mode."""
        if not self.repo.delete_cdc_cursor(table_id, consumer_key):
            raise CdcCursorNotFoundError(table_id, consumer_key)

    def _cdc_cursors_at_risk(self, table: CatalogTable, retention_hours: int) -> list[dict]:
        """Cursors whose next read reaches into history a vacuum at *retention_hours* would drop.

        A cursor already at head is safe (its window is entirely in the future). For the rest the
        best available stamp is when the cursor last moved, since ``last_commit_timestamp`` is
        descriptive and may be unset.
        """
        if not table.cdc_enabled:
            return []
        cursors = self.repo.list_cdc_cursors(table.id)
        if not cursors:
            return []
        head = self._live_delta_version(table)
        threshold = datetime.now() - timedelta(hours=retention_hours)
        at_risk = []
        for cursor in cursors:
            if head is not None and cursor.last_version >= head:
                continue
            stamp = cursor.last_commit_timestamp or cursor.updated_at
            if stamp is not None and stamp >= threshold:
                continue
            at_risk.append(self._cursor_out(cursor, head).model_dump(mode="json"))
        return at_risk

    # In-place table edits (catalog edit surface)

    def _require_editable_delta_path(self, table: CatalogTable) -> str:
        """Guard: only physical, non-SCD2 Delta tables accept in-place edits.

        Returns the local path or object-storage URI. SCD2 tables are refused for
        the same reason the writer paths refuse incremental writes to them: a plain
        keyed merge would corrupt the validity-window history.
        """
        if getattr(table, "table_type", "physical") == "virtual" or not table.file_path:
            raise ValueError(f"Table '{table.name}' is virtual and has no physical data to edit")
        if self._scd2_of(table):
            raise ValueError(f"Table '{table.name}' is SCD2-tracked; in-place edits would corrupt its history")
        if _is_cloud_uri(table.file_path):
            if getattr(table, "storage_format", "delta") != "delta":
                raise ValueError(f"Table '{table.name}' is not a Delta table and cannot be edited")
            return table.file_path
        path = Path(table.file_path)
        if table.storage_format != "delta" or is_legacy_parquet(path) or not is_delta_table(path):
            raise ValueError(
                f"Table '{table.name}' is not a Delta table and cannot be edited; "
                "convert legacy Parquet tables to Delta first"
            )
        return str(path)

    def apply_table_edits(
        self,
        table_id: int,
        *,
        key_columns: list[str],
        expected_version: int | None = None,
        upsert_columns: list[str] | None = None,
        upsert_rows: list[list] | None = None,
        new_columns: list[dict] | None = None,
        delete_keys: list[list] | None = None,
        edited_by: str | None = None,
        user_id: int | None = None,
    ) -> tuple[CatalogTableOut | None, dict]:
        """Apply keyed row edits (upserts / deletes / new columns) to a catalog table.

        The Delta merge executes on the worker in offload mode (merge cost scales with
        the *target* table, not the UI-sized payload); the in-process path serves
        worker-less local runs. On success the catalog record is refreshed (``_record_edit``),
        which fires table-trigger schedules — a manual edit is a data change, so dependent
        scheduled flows re-run.
        """
        table = table_sources.table_row(self.repo, table_id, user_id)
        data_path = self._require_editable_delta_path(table)

        schema_names = {c.name for c in self._parse_schema_columns(table)}
        new_columns = new_columns or []
        missing_keys = [k for k in key_columns if k not in schema_names]
        if missing_keys:
            raise ValueError(f"Key columns not in table schema: {missing_keys}")
        colliding = [c["name"] for c in new_columns if c["name"] in schema_names]
        if colliding:
            raise ValueError(f"New columns already exist in the table: {colliding}")

        is_cloud = _is_cloud_uri(data_path)
        [target] = table_sources.row_targets([table], user_id, "edit", writes=True)
        commit_metadata = None
        if edited_by:
            commit_metadata = {"flowfile_user": edited_by, "flowfile_operation": "catalog_table_edit"}

        # The worker finds a table by bare directory name, so an external table's basename could hit a managed one.
        offload = uses_worker() and (is_cloud or _is_managed_table_path(data_path))

        try:
            if offload:
                result = trigger_apply_table_edits(
                    _catalog_table_dir_name(data_path),
                    table_id,
                    {
                        "key_columns": key_columns,
                        "expected_version": expected_version,
                        "upsert_columns": upsert_columns,
                        "upsert_rows": upsert_rows,
                        "new_columns": new_columns,
                        "delete_keys": delete_keys,
                        "commit_metadata": commit_metadata,
                    },
                    storage=target.to_worker_payload(),
                    worker_url=registry.worker_url(),
                )
            else:
                from shared.delta_utils import DeltaEditError, DeltaEditStaleError, apply_delta_edits

                try:
                    result = apply_delta_edits(
                        data_path,
                        key_columns=key_columns,
                        upsert_columns=upsert_columns,
                        upsert_rows=upsert_rows,
                        new_columns=new_columns,
                        delete_keys=delete_keys,
                        expected_version=expected_version,
                        storage_options=target.storage_options or None,
                        commit_metadata=commit_metadata,
                    )
                except DeltaEditStaleError as e:
                    raise StaleWriteError("catalog_table", table_id, expected=e.expected, current=e.current) from e
                except DeltaEditError as e:
                    raise ValueError(str(e)) from e
        except (StaleWriteError, ValueError):
            raise
        except Exception:
            # Edits land as up to three commits, so refresh the record from disk before raising.
            try:
                self._record_edit(table, data_path, target, user_id)
            except Exception:
                logger.warning("Post-failure metadata refresh failed for table %s", table_id, exc_info=True)
            raise

        return self._record_edit(table, data_path, target, user_id, result), result

    def _record_edit(
        self,
        table: CatalogTable | CatalogTableOut,
        data_path: str,
        target: CatalogStorageTarget,
        user_id: int | None,
        result: dict | None = None,
    ) -> CatalogTableOut | None:
        """Write an edited table's facts to its row: ``result``'s, as the edit answered them, or without one (an edit
        that failed part-way) read from storage. A remote catalog's row takes them on its refresh route (``None``)."""
        remote = table_sources.is_remote(getattr(table, "source", None))
        if result is None and not remote:
            return self.overwrite_table_data(table.id, table_path=data_path, storage_format="delta")
        if result is None:
            schema, row_count, column_count, size_bytes = self._read_table_metadata(
                data_path, "delta", storage=target.to_worker_payload()
            )
        else:
            schema = result.get("column_schema") or result.get("schema") or []
            row_count, column_count, size_bytes = (result.get(k) for k in ("row_count", "column_count", "size_bytes"))
        if remote:
            table_sources.write_row(
                table,
                user_id,
                schema_columns=[{"name": c["name"], "dtype": c["dtype"]} for c in schema] or None,
                row_count=row_count,
                column_count=column_count,
                size_bytes=size_bytes,
            )
            return None
        return self.overwrite_table_data(
            table.id,
            table_path=data_path,
            storage_format="delta",
            schema=schema,
            row_count=row_count,
            column_count=column_count,
            size_bytes=size_bytes,
        )

    def add_table_key_column(
        self,
        table_id: int,
        column_name: str = "record_id",
        expected_version: int | None = None,
        user_id: int | None = None,
    ) -> tuple[CatalogTableOut | None, dict]:
        """Rewrite a catalog table with a sequential row-id column appended.

        The escape hatch for editing tables with no natural unique key. A full-table
        rewrite, so it runs on the worker in offload mode.
        """
        table = table_sources.table_row(self.repo, table_id, user_id)
        data_path = self._require_editable_delta_path(table)

        schema_names = {c.name for c in self._parse_schema_columns(table)}
        if column_name in schema_names:
            raise ValueError(f"Column '{column_name}' already exists in the table")

        is_cloud = _is_cloud_uri(data_path)
        [target] = table_sources.row_targets([table], user_id, "edit", writes=True)

        # The gate of apply_table_edits: bare directory names are unambiguous only for managed tables.
        offload = uses_worker() and (is_cloud or _is_managed_table_path(data_path))

        try:
            if offload:
                result = trigger_add_key_column(
                    _catalog_table_dir_name(data_path),
                    table_id,
                    column_name,
                    expected_version=expected_version,
                    storage=target.to_worker_payload(),
                    worker_url=registry.worker_url(),
                )
            else:
                from shared.delta_utils import DeltaEditError, DeltaEditStaleError, add_delta_row_id_column

                try:
                    result = add_delta_row_id_column(
                        data_path,
                        column_name=column_name,
                        expected_version=expected_version,
                        storage_options=target.storage_options or None,
                    )
                except DeltaEditStaleError as e:
                    raise StaleWriteError("catalog_table", table_id, expected=e.expected, current=e.current) from e
                except DeltaEditError as e:
                    raise ValueError(str(e)) from e
        except (StaleWriteError, ValueError):
            raise
        except Exception:
            # As in apply_table_edits: a response lost after the commit would leave schema_json stale.
            try:
                self._record_edit(table, data_path, target, user_id)
            except Exception:
                logger.warning("Post-failure metadata refresh failed for table %s", table_id, exc_info=True)
            raise

        return self._record_edit(table, data_path, target, user_id, result), result

    def restore_table_version(
        self,
        table_id: int,
        version: int,
        expected_version: int | None = None,
        restored_by: str | None = None,
    ) -> tuple[CatalogTableOut, dict]:
        """Restore a Delta catalog table to an earlier version with one ``RESTORE`` commit.

        A change-tracked table cannot go below the version its feed was enabled at: the restore
        brings back that version's table properties, which would switch the feed off under every
        cursor. The refresh runs through ``overwrite_table_data``, so table-trigger schedules fire.
        """
        table = self.repo.get_table(table_id)
        if table is None:
            raise TableNotFoundError(table_id=table_id)
        data_path = self._require_delta_table_path(table)
        if table.cdc_enabled and table.cdc_enabled_version is not None and version < table.cdc_enabled_version:
            raise ValueError(
                f"Table '{table.name}' tracks changes since version {table.cdc_enabled_version}; "
                f"restoring version {version} would turn its change feed off"
            )

        is_cloud = _is_cloud_uri(data_path)
        target = resolve_for_namespace(table.namespace_id) if is_cloud else None
        commit_metadata = {"flowfile_operation": "catalog_table_restore"}
        if restored_by:
            commit_metadata["flowfile_user"] = restored_by

        # The gate of apply_table_edits: bare directory names are unambiguous only for managed tables.
        offload = uses_worker() and (is_cloud or _is_managed_table_path(data_path))

        try:
            if offload:
                result = trigger_restore_version(
                    _catalog_table_dir_name(data_path),
                    table_id,
                    version,
                    expected_version=expected_version,
                    commit_metadata=commit_metadata,
                    storage=target.to_worker_payload() if target else None,
                    worker_url=registry.worker_url(),
                )
            else:
                from shared.delta_utils import DeltaEditError, DeltaEditStaleError, restore_delta_version

                try:
                    result = restore_delta_version(
                        data_path,
                        version,
                        expected_version=expected_version,
                        storage_options=(target.storage_options or None) if target else None,
                        commit_metadata=commit_metadata,
                    )
                except DeltaEditStaleError as e:
                    raise StaleWriteError("catalog_table", table_id, expected=e.expected, current=e.current) from e
                except DeltaEditError as e:
                    raise ValueError(str(e)) from e
        except (StaleWriteError, ValueError):
            raise
        except Exception:
            # As in apply_table_edits: a response lost after the commit would leave schema_json stale.
            try:
                self.overwrite_table_data(table_id, table_path=data_path, storage_format="delta")
            except Exception:
                logger.warning("Post-failure metadata refresh failed for table %s", table_id, exc_info=True)
            raise

        schema_list = result.get("column_schema") or result.get("schema") or []
        table_out = self.overwrite_table_data(
            table_id,
            table_path=data_path,
            storage_format="delta",
            schema=schema_list,
            row_count=result.get("row_count"),
            column_count=result.get("column_count"),
            size_bytes=result.get("size_bytes"),
        )
        return table_out, result

    # Path resolution

    def location_taken(self, location: str, except_table_id: int | None = None) -> bool:
        """Whether a table's record other than *except_table_id*'s names *location*, a folder inside it, or one that
        holds it."""
        mine = _location_key(location)
        return any(
            _overlaps(mine, _location_key(path))
            for table_id, path in self.repo.list_table_locations()
            if table_id != except_table_id
        )

    def _refuse_anothers_location(self, table: CatalogTable, location: str) -> None:
        """Refuse a write of *table* to *location* that would change another table's data (``TableLocationTakenError``).

        Of several records naming one location the first registered holds it, so that table is still written. A
        location that *table*'s own record does not name is refused when any other record names it.
        """
        wanted = _location_key(location)
        own = wanted == _location_key(table.file_path)
        for table_id, path in self.repo.list_table_locations():
            if table_id != table.id and (table_id < table.id or not own) and _location_key(path) == wanted:
                raise TableLocationTakenError(not_written=table.name)

    def require_reported_location(self, table_id: int, table_path: str, user_id: int) -> None:
        """Refuse *table_path* as the location a caller reports for *table_id* after writing it.

        The table's own location passes. Another local folder is refused (``NotAuthorizedError``): what a caller
        writes never moves a table on disk. Another object-storage location passes unless another table's record
        holds it, lies in it or contains it (``TableLocationTakenError``).
        """
        table = self.repo.get_table(table_id)
        if table is None:
            raise TableNotFoundError(table_id=table_id)
        if table.file_path and _location_key(table.file_path) == _location_key(table_path):
            return
        if not _is_cloud_uri(table_path):
            raise NotAuthorizedError(user_id, "move this table to another folder")
        if self.location_taken(table_path, except_table_id=table_id):
            raise TableLocationTakenError()

    def resolve_write_destination(
        self,
        table_name: str,
        namespace_id: int | None,
        write_mode: str,
        target: CatalogStorageTarget,
    ) -> tuple[CatalogTable | None, str, str]:
        """Resolve the destination (local path or object-storage URI) and Delta write mode.

        Forward-only: an existing table writes back to its own stored location; *target*
        only chooses where a new table is created. An SCD2 table overwritten as a plain one gets a fresh
        directory instead, as it is partitioned on its is-current column and a Delta overwrite cannot drop a
        partition column. The record moves there at registration; the old local directory is removed after.

        Raises:
            TableLocationTakenError: The table's location is another table's (``_refuse_anothers_location``).
        """
        existing = self.repo.get_table_by_name(table_name, namespace_id)

        if existing is not None:
            if write_mode == "error":
                raise TableExistsError(name=table_name, namespace_id=namespace_id)
            if is_server_mode():
                plain_table_folder(existing.file_path)
            if existing.file_path:
                self._refuse_anothers_location(existing, existing.file_path)

            if write_mode == "overwrite" and getattr(existing, "scd2_config", None):
                dir_name = f"{table_name}_{uuid4().hex[:8]}"
                return existing, join_catalog_uri(target.base, dir_name), write_mode

            old_path = existing.file_path
            if _is_cloud_uri(old_path):
                # Existing object-storage table: reuse its URI (assume delta).
                return existing, old_path, write_mode

            old_path_p = Path(old_path)
            if is_delta_table(old_path_p):
                return existing, str(old_path_p), write_mode

            new_dir = old_path_p.parent / old_path_p.stem
            self._refuse_anothers_location(existing, str(new_dir))
            return existing, str(new_dir), write_mode

        dir_name = f"{table_name}_{uuid4().hex[:8]}"
        return None, join_catalog_uri(target.base, dir_name), write_mode

    def resolve_table_file_path(
        self,
        table_id: int | None = None,
        table_name: str | None = None,
        namespace_id: int | None = None,
    ) -> str | None:
        """Resolve a catalog table's file path by ID or by name + namespace."""
        if table_id is not None:
            table = self.repo.get_table(table_id)
            if table is not None:
                return table.file_path
        elif table_name:
            table = self.repo.get_table_by_name(table_name, namespace_id)
            if table is not None:
                return table.file_path
        return None

    # CRUD

    def get_table(self, table_id: int, user_id: int | None = None) -> CatalogTableOut:
        """Get a catalog table by ID."""
        table = self.repo.get_table(table_id)
        if table is None:
            raise TableNotFoundError(table_id=table_id)
        return self.table_to_out(table, user_id=user_id)

    def resolve_table_out(
        self,
        reference: str,
        default_namespace_id: int | None = None,
        strict: bool = False,
        user_id: int | None = None,
    ) -> tuple[CatalogTableOut, list[dict]]:
        """Resolve a reference and return its DTO plus ambiguity warnings."""
        warnings: list[dict] = []
        if not strict and "." not in reference and default_namespace_id is None:
            matches = self.repo.list_tables_by_name(reference)
            if len(matches) > 1:
                warnings = [
                    {
                        "id": t.id,
                        "name": t.name,
                        "namespace_id": t.namespace_id,
                        "namespace_name": self._namespaces.resolve_namespace_name(t.namespace_id),
                    }
                    for t in matches
                ]
        table = self.resolve_table(reference, default_namespace_id=default_namespace_id, strict=strict)
        return self.table_to_out(table, user_id=user_id), warnings

    def list_tables(self, namespace_id: int | None = None, user_id: int | None = None) -> list[CatalogTableOut]:
        """List tables, optionally filtered by namespace."""
        tables = self.repo.list_tables(namespace_id=namespace_id)
        if user_id is not None:
            return self.bulk_enrich_tables(tables, user_id)
        return [self.table_to_out(t) for t in tables]

    def _reject_invalid_reparent(self, table: CatalogTable, new_namespace_id: int) -> None:
        """Reject reparenting a physical table into a catalog on different storage — its bytes aren't moved."""
        if not table.file_path or table.table_type != "physical":
            return
        dest = resolve_for_namespace(new_namespace_id)
        if dest.is_cloud:
            in_dest = table.file_path.startswith(dest.base.rstrip("/"))
        else:
            in_dest = not _is_cloud_uri(table.file_path)
        if not in_dest:
            raise InvalidNamespaceStorageError(
                f"Cannot move table '{table.name}' into a catalog backed by different storage; its data "
                "is not relocated. Re-create the table in the target catalog instead."
            )

    def update_table(
        self,
        table_id: int,
        name: str | None = None,
        description: str | None = None,
        namespace_id: int | None = None,
        prediction_table_id: int | None | object = KEEP_PREDICTION,
    ) -> CatalogTableOut:
        """Update a catalog table's metadata.

        ``prediction_table_id`` defaults to the ``KEEP_PREDICTION`` sentinel: an explicit ``None``
        clears the association, an int must name a different, existing catalog table.
        """
        table = self.repo.get_table(table_id)
        if table is None:
            raise TableNotFoundError(table_id=table_id)
        old_key = format_full_name(self._namespaces.resolve_namespace_path(table.namespace_id), table.name)
        if name is not None:
            table.name = name
        if description is not None:
            table.description = description
        if namespace_id is not None and namespace_id != table.namespace_id:
            self._reject_invalid_reparent(table, namespace_id)
            table.namespace_id = namespace_id
        if prediction_table_id is not KEEP_PREDICTION:
            if prediction_table_id is not None:
                if prediction_table_id == table_id:
                    raise ValueError("A table cannot be its own prediction table")
                if self.repo.get_table(prediction_table_id) is None:
                    raise TableNotFoundError(table_id=prediction_table_id)
            table.prediction_table_id = prediction_table_id
        # Not a data change: suppress updated_at's onupdate, so table-trigger schedules don't fire.
        flag_modified(table, "updated_at")
        table = self.repo.update_table(table)
        out = self.table_to_out(table)
        # The repository has committed; a description-only update (glosslayer's write-back) never re-keys.
        semantic.on_table_renamed(old_key, out.qualified_name)
        return out

    def delete_table(self, table_id: int, delete_file: bool = False) -> None:
        """Delete a catalog table; optionally delete its materialized storage.

        Storage is only removed when ``delete_file`` is set AND the path is
        Flowfile-managed (under the local catalog tables dir) — external/user-owned
        files are never touched. Virtual tables have no file to delete. Object-storage
        tables are not auto-deleted: the row is removed but the Delta objects remain.
        Storage another table's record still names, lies in or contains is kept too. A table deleted without its
        storage is taken out of the kernels' folders (``kernel_tables.forget``), as deleting the storage does.
        """
        table = self.repo.get_table(table_id)
        if table is None:
            raise TableNotFoundError(table_id=table_id)

        file_path = table.file_path
        key = format_full_name(self._namespaces.resolve_namespace_path(table.namespace_id), table.name)
        self.repo.delete_table(table_id)
        semantic.on_table_deleted(key)

        if delete_file and file_path and _is_managed_table_path(file_path):
            if self.location_taken(file_path, except_table_id=table_id):
                logger.warning("Kept the storage of deleted catalog table %s: another table uses it", table_id)
                return
            try:
                storage_path = Path(file_path)
                if storage_path.exists():
                    delete_table_storage(storage_path)
            except OSError:
                logger.warning("Failed to delete materialized storage %s", file_path, exc_info=True)
        elif file_path:
            from flowfile_core.catalog.services import kernel_tables

            kernel_tables.forget(file_path)

    # Favourites

    def add_table_favorite(self, user_id: int, table_id: int) -> TableFavorite:
        """Add a table to user's favourites (idempotent)."""
        table = self.repo.get_table(table_id)
        if table is None:
            raise TableNotFoundError(table_id=table_id)
        existing = self.repo.get_table_favorite(user_id, table_id)
        if existing is not None:
            return existing
        favorite = TableFavorite(user_id=user_id, table_id=table_id)
        return self.repo.add_table_favorite(favorite)

    def remove_table_favorite(self, user_id: int, table_id: int) -> None:
        """Remove a table from user's favourites."""
        existing = self.repo.get_table_favorite(user_id, table_id)
        if existing is None:
            raise TableFavoriteNotFoundError(user_id=user_id, table_id=table_id)
        self.repo.remove_table_favorite(user_id, table_id)

    def list_table_favorites(self, user_id: int) -> list[CatalogTableOut]:
        """List all tables the user has favourited, enriched."""
        favorites = self.repo.list_table_favorites(user_id)
        tables: list[CatalogTable] = []
        for favorite in favorites:
            table = self.repo.get_table(favorite.table_id)
            if table is not None:
                tables.append(table)
        return self.bulk_enrich_tables(tables, user_id)
