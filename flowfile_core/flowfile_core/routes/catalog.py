"""API routes for the Catalog system.

Provides endpoints for:
- Namespace management (Unity Catalog-style catalog / schema hierarchy)
- Flow registration (persistent flow metadata)
- Run history with versioned snapshots
- Favorites and follows

This module is a thin HTTP adapter: it delegates all business logic to
``CatalogService`` and translates domain exceptions into HTTP responses.
"""

import contextlib
import json
import os
from datetime import UTC, datetime
from functools import wraps
from pathlib import Path
from uuid import uuid4

import yaml
from fastapi import APIRouter, Body, Depends, HTTPException, Query, Request, Response
from fastapi.concurrency import run_in_threadpool
from fastapi.responses import JSONResponse, RedirectResponse
from fastapi.routing import APIRoute
from pydantic import ValidationError
from sqlalchemy.orm import Session

from flowfile_core import flow_file_handler
from flowfile_core.auth.jwt import (
    get_current_active_user,
    get_user_or_internal_service,
    kernel_folder_id,
    kernel_owner_id,
)
from flowfile_core.auth.sharing import (
    is_synthetic_principal,
    note_principal,
    require_admin_when_shared,
    sharing_enabled,
)
from flowfile_core.catalog import (
    KEEP_PREDICTION,
    AmbiguousTableError,
    CatalogService,
    CdcCursorNotFoundError,
    CdcCursorsAtRiskError,
    CdcNotSupportedError,
    DashboardNotFoundError,
    FavoriteNotFoundError,
    FlowAlreadyRunningError,
    FlowExistsError,
    FlowHasArtifactsError,
    FlowNotFoundError,
    FollowNotFoundError,
    InvalidNamespaceStorageError,
    KeptElsewhereError,
    NamespaceExistsError,
    NamespaceNotEmptyError,
    NamespaceNotFoundError,
    NamespaceStorageLockedError,
    NestingLimitError,
    NoSnapshotError,
    NotAuthorizedError,
    NotAVirtualTableError,
    NotebookExistsError,
    NotebookNotFoundError,
    RunNotFoundError,
    ScheduleNotFoundError,
    SeededNamespaceError,
    SemanticConflictError,
    SemanticNotFoundError,
    SemanticValueError,
    SQLAlchemyCatalogRepository,
    StaleWriteError,
    TableExistsError,
    TableFavoriteNotFoundError,
    TableLocationTakenError,
    TableNotFoundError,
    TableVersionUnavailableError,
    VisualizationComputeError,
    VisualizationExistsError,
    VisualizationNotFoundError,
    WorkerUnavailableError,
    run_records,
    save_places,
    table_sources,
)
from flowfile_core.catalog.access import AccessResolver
from flowfile_core.catalog.services import external_catalogs, kernel_tables
from flowfile_core.catalog.services.tables import catalog_table_location, managed_table_path
from flowfile_core.catalog.services.virtual_tables import _scrub_abs_paths
from flowfile_core.catalog.validators import validate_cron_expression, validate_cron_timezone
from flowfile_core.configs import logger
from flowfile_core.database.connection import get_db
from flowfile_core.database.models import RunType, SchedulerLock
from flowfile_core.fileExplorer import workspace
from flowfile_core.flowfile.execution.errors import ComputeUnavailable, TaskFailed
from flowfile_core.flowfile.utils import create_unique_id
from flowfile_core.scheduler import FlowScheduler, get_scheduler, set_scheduler
from flowfile_core.schemas.catalog_schema import (
    ActiveFlowRun,
    CatalogOverview,
    CatalogStats,
    CatalogTableCreate,
    CatalogTableEditsRequest,
    CatalogTableEditsResponse,
    CatalogTableFromDataCreate,
    CatalogTableKernelWrite,
    CatalogTableKeyColumnRequest,
    CatalogTableKeyColumnResponse,
    CatalogTableMaterializeResult,
    CatalogTableOut,
    CatalogTablePreview,
    CatalogTableRefreshRequest,
    CatalogTableRestoreRequest,
    CatalogTableRestoreResponse,
    CatalogTableUpdate,
    CdcCursorCommitRequest,
    CdcCursorOut,
    CdcCursorResetRequest,
    CdcStatusOut,
    ColumnStatsResponse,
    CronValidationRequest,
    CronValidationResult,
    DashboardChartPruneOut,
    DashboardCreate,
    DashboardOut,
    DashboardUpdate,
    DeltaTableHistory,
    FavoriteOut,
    FlowCodeFormat,
    FlowCodeOut,
    FlowInterfaceOut,
    FlowInterfacePort,
    FlowRegistrationCreate,
    FlowRegistrationOut,
    FlowRegistrationUpdate,
    FlowRunDetail,
    FlowRunOut,
    FlowScheduleCreate,
    FlowScheduleOut,
    FlowScheduleUpdate,
    FollowOut,
    GlobalArtifactOut,
    NamespaceCreate,
    NamespaceOut,
    NamespaceTree,
    NamespaceUpdate,
    NotebookCreate,
    NotebookOut,
    NotebookSummaryOut,
    NotebookUpdate,
    OptimizeTableRequest,
    OptimizeTableResponse,
    PaginatedFlowRuns,
    QueryVirtualTableCreate,
    QueryVirtualTableUpdate,
    ResolveTableResult,
    SavePlace,
    SaveQueryAsFlowRequest,
    SchedulerStatusOut,
    ScratchCleanupOut,
    SqlQueryRequest,
    SqlQueryResult,
    TableFavoriteOut,
    VacuumTableRequest,
    VacuumTableResponse,
    VirtualFlowTableCreate,
    VirtualFlowTableUpdate,
    VisualizationAdHocComputeRequest,
    VisualizationComputeResponse,
    VisualizationCreate,
    VisualizationFieldsRequest,
    VisualizationFieldsResponse,
    VisualizationOut,
    VisualizationSavedComputeRequest,
    VisualizationUpdate,
)
from flowfile_core.schemas.delta_write import MERGE_MODES
from flowfile_scheduler.engine import STALE_THRESHOLD
from shared import server_extension
from shared.documents import UnreadableDocument, load_json, load_yaml
from shared.path_utils import below, take_from_folder
from shared.storage_config import is_server_mode, require_flow_in_storage, storage

_READ_HERE = (
    "/preview",
    "/history",
    "/materialize",
    "/optimize",
    "/vacuum",
    "/cdc",
    "/cdc/enable",
    "/cdc/cursors/reset",
    "/edits",
    "/key-column",
    "/stats",
    "/compute",
    "/fields",
)
"""The routes that read, maintain or edit data: this install reaches a remote table through its storage target, and
its row's new facts go back on the catalog's refresh route. A chart saved in a remote catalog is drawn here too, from
its row there (``table_sources.chart_row``): a catalog of record computes nothing."""


class _RemoteAnswer(Exception):
    """A remote catalog answered the request (``_remote_rows``); ``response`` is its answer."""

    def __init__(self, response: Response):
        self.response = response


class _RemoteRoute(APIRoute):
    """A catalog route whose request a remote catalog answered answers with that, its own handler not run."""

    def get_route_handler(self):
        local = super().get_route_handler()

        async def handler(request: Request) -> Response:
            try:
                return await local(request)
            except _RemoteAnswer as answered:
                return answered.response

        return handler


async def relay_remote(request: Request, user_id: int, prefix: str) -> None:
    """Hand a request that names a row of a remote catalog to that catalog (``table_sources.relayed``), as
    ``user_id`` and on core's own route from ``prefix`` on; its answer is the route's (``_RemoteAnswer``)."""
    if not table_sources.has_remote():
        return
    body = None
    if request.headers.get("content-type", "").startswith("application/json"):
        try:
            body = await request.json()
        except ValueError:
            body = None
    path = f"{prefix}{request.url.path.split(prefix, 1)[1]}"
    answered = await run_in_threadpool(
        table_sources.relayed, user_id, request.method, path, dict(request.query_params), body
    )
    if answered is not None:
        status, answer = answered
        if isinstance(answer, table_sources.TextAnswer):
            raise _RemoteAnswer(Response(answer.text, status, media_type=answer.media_type))
        raise _RemoteAnswer(Response(status_code=status) if answer is None else JSONResponse(answer, status))


async def _remote_rows(
    request: Request,
    current_user=Depends(get_user_or_internal_service),
    kernel_owner: int | None = Depends(kernel_owner_id),
) -> None:
    """Every route of this router goes through ``relay_remote``, so a remote table, flow or namespace has the detail,
    run history, rename, delete and schedules a local one has, answered by its catalog as the signed-in person. Left
    to the handlers here: the routes that read a table's data (``_READ_HERE``), a kernel's lookups, and a caller
    holding only the internal token, who is no person a remote catalog knows (``note_principal``)."""
    read_here = request.url.path.endswith(_READ_HERE)
    a_person = not note_principal(current_user) and kernel_owner is None
    if a_person and not getattr(current_user, "disabled", False) and not read_here:
        await relay_remote(request, current_user.id, "/catalog")


router = APIRouter(
    prefix="/catalog",
    tags=["catalog"],
    # JWT or a kernel's own token; a JWT-only endpoint re-checks with get_current_active_user.
    dependencies=[Depends(get_user_or_internal_service), Depends(_remote_rows)],
    route_class=_RemoteRoute,
)


def get_catalog_service(
    db: Session = Depends(get_db),
    current_user=Depends(get_user_or_internal_service),
) -> CatalogService:
    """FastAPI dependency that provides a configured ``CatalogService``.

    The ``AccessResolver`` makes the catalog private-by-default in multi-user
    mode (no-op for admins, the kernel internal-service principal, and electron).
    """
    repo = SQLAlchemyCatalogRepository(db)
    return CatalogService(repo, access=AccessResolver(db, current_user))


# Exception → HTTP mapping

COMPUTE_UNAVAILABLE_DETAIL = "Compute unavailable"
"""The detail of a catalog 503: the typed message names the worker's address, so it goes to the log only."""

_CATALOG_EXCEPTION_MAP: dict[type[Exception], tuple[int, str | None]] = {
    NamespaceNotFoundError: (404, "Namespace not found"),
    NamespaceExistsError: (409, "Namespace with this name already exists at this level"),
    NestingLimitError: (422, "Cannot nest deeper than catalog -> schema"),
    NamespaceNotEmptyError: (422, "Cannot delete namespace with children or flows"),
    SeededNamespaceError: (422, None),
    NamespaceStorageLockedError: (409, None),
    InvalidNamespaceStorageError: (422, None),
    KeptElsewhereError: (422, None),
    NotAuthorizedError: (403, None),
    FlowNotFoundError: (404, "Flow not found"),
    FlowExistsError: (409, "A flow with this name already exists in this namespace"),
    FlowHasArtifactsError: (409, None),
    FlowAlreadyRunningError: (409, "Flow already has an active run"),
    TableNotFoundError: (404, "Catalog table not found"),
    TableVersionUnavailableError: (410, None),
    NotAVirtualTableError: (400, None),
    WorkerUnavailableError: (503, COMPUTE_UNAVAILABLE_DETAIL),
    ComputeUnavailable: (503, COMPUTE_UNAVAILABLE_DETAIL),
    TableExistsError: (409, "A table with this name already exists in this namespace"),
    TableLocationTakenError: (409, None),
    AmbiguousTableError: (409, None),
    RunNotFoundError: (404, "Run not found"),
    ScheduleNotFoundError: (404, "Schedule not found"),
    FavoriteNotFoundError: (404, "Favorite not found"),
    FollowNotFoundError: (404, "Follow not found"),
    TableFavoriteNotFoundError: (404, "Table favorite not found"),
    NoSnapshotError: (422, "No flow snapshot available for this run"),
    VisualizationNotFoundError: (404, None),
    VisualizationExistsError: (409, None),
    StaleWriteError: (409, None),
    VisualizationComputeError: (502, None),
    DashboardNotFoundError: (404, None),
    NotebookNotFoundError: (404, None),
    NotebookExistsError: (409, None),
    CdcNotSupportedError: (409, None),
    CdcCursorNotFoundError: (404, None),
    CdcCursorsAtRiskError: (409, None),
    SemanticNotFoundError: (404, None),
    SemanticConflictError: (409, None),
    SemanticValueError: (422, None),
    table_sources.Refused: (403, None),
    ValueError: (422, None),
}

_HANDLED_EXCEPTIONS = tuple(_CATALOG_EXCEPTION_MAP.keys())


def _kernel_table_path(table_path: str, namespace_id: int | None = None) -> str:
    """A table directory in the catalog's storage (``catalog_table_location``); 403 for any other path.

    Without *namespace_id* only a directory under the catalog tables directory is one.
    """
    resolved = catalog_table_location(table_path, namespace_id)
    if resolved is None:
        raise HTTPException(403, "Access denied: table_path must be a table directory in the catalog's storage")
    return resolved


KERNEL_WRITES_THROUGH_CORE = "On this server a kernel writes a catalog table through core; update the kernel image."
"""The refusal of a kernel that registers a table folder it wrote itself on a multi-user server (``from-data`` and
``refresh``): there a kernel image hands core the frame (``POST /catalog/tables/write``)."""

_STAGED_NAME = frozenset("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_-")


def _staged_file_name(file: str) -> bool:
    """Whether *file* is a bare ``.parquet`` file name: letters, digits, ``_`` and ``-`` before the extension."""
    stem = file.removesuffix(".parquet")
    return stem != file and 0 < len(stem) <= 128 and _STAGED_NAME.issuperset(stem)


def _take_staged_write(kernel_id: str, file: str) -> str:
    """Move the Parquet file *file* a kernel staged in ``catalog_writes`` of its own folder to a new file in a folder
    only core writes, ``<shared>/node_outputs/<kernel id>/catalog_writes``, and answer that file's path.

    ``take_from_folder`` opens every folder from the kernel's own on by name without following a link, so the file
    core then reads cannot be another table's or anything outside the kernel's folder. 422 for a name that is not a
    bare ``.parquet`` file name, no such file, or anything but a regular file there.
    """
    if not _staged_file_name(file):
        raise HTTPException(422, "The staged file must be named as a .parquet file in the kernel's catalog_writes.")
    folder = os.fspath(storage.kernel_directory(kernel_id))
    taken_dir = below(os.path.join(os.fspath(storage.shared_directory), "node_outputs"), kernel_id, "catalog_writes")
    os.makedirs(taken_dir, exist_ok=True)
    taken = below(taken_dir, f"{uuid4().hex}.parquet")
    try:
        present = take_from_folder(folder, below(folder, "catalog_writes", file), taken)
    except ValueError:
        raise HTTPException(422, "The staged file is not a regular file in the kernel's catalog_writes.") from None
    if not present:
        raise HTTPException(422, "The kernel's catalog_writes folder holds no staged file of that name.")
    return taken


def _show_to_kernel(kernel_id: str | None, table: CatalogTableOut) -> CatalogTableOut:
    """*table*, after the calling kernel of a multi-user server was shown its files (``kernel_tables.show``) when it
    is a physical table on this server's disk."""
    if kernel_id is not None and table.table_type == "physical" and table.file_path:
        kernel_tables.show(kernel_id, table.file_path)
    return table


def _stale_token(value):
    """Render a StaleWriteError token JSON-safe (datetime → isoformat, ints pass through)."""
    return value.isoformat() if isinstance(value, datetime) else value


def handle_catalog_exceptions(**overrides: str):
    """Decorator that maps domain exceptions to ``HTTPException`` responses.

    Default messages come from ``_CATALOG_EXCEPTION_MAP``.  Pass keyword
    arguments of the form ``ExceptionClassName="custom message"`` to
    override the default for a specific exception within one endpoint.
    """

    override_map: dict[type[Exception], str] = {}
    if overrides:
        name_to_type = {cls.__name__: cls for cls in _CATALOG_EXCEPTION_MAP}
        for name, msg in overrides.items():
            if name in name_to_type:
                override_map[name_to_type[name]] = msg

    def decorator(func):
        @wraps(func)
        def wrapper(*args, **kwargs):
            try:
                return func(*args, **kwargs)
            except _HANDLED_EXCEPTIONS as exc:
                for exc_type in type(exc).__mro__:
                    if exc_type in _CATALOG_EXCEPTION_MAP:
                        status_code, default_msg = _CATALOG_EXCEPTION_MAP[exc_type]
                        if status_code == 503:
                            logger.error("Catalog request %s could not reach compute: %s", func.__name__, exc)
                        msg = override_map.get(exc_type, default_msg)
                        if msg is None:
                            msg = str(exc)
                        if isinstance(exc, AmbiguousTableError):
                            raise HTTPException(
                                status_code,
                                detail={"message": msg, "name": exc.name, "candidates": exc.candidates},
                            ) from None
                        if isinstance(exc, CdcCursorsAtRiskError):
                            raise HTTPException(
                                status_code,
                                detail={
                                    "error_code": "CDC_CURSORS_AT_RISK",
                                    "message": msg,
                                    "cursors": exc.cursors,
                                },
                            ) from None
                        if isinstance(exc, StaleWriteError):
                            raise HTTPException(
                                status_code,
                                detail={
                                    "error": "stale_write",
                                    "resource_type": exc.resource_type,
                                    "resource_id": exc.resource_id,
                                    "expected": _stale_token(exc.expected),
                                    "current": _stale_token(exc.current),
                                    "message": msg,
                                },
                            ) from None
                        raise HTTPException(status_code, msg) from None
                raise  # unreachable but keeps linters happy

        return wrapper

    return decorator


@router.get("/namespaces", response_model=list[NamespaceOut])
def list_namespaces(
    parent_id: int | None = None,
    kernel_owner: int | None = Depends(kernel_owner_id),
    service: CatalogService = Depends(get_catalog_service),
):
    """List namespaces, optionally filtered by parent.

    A kernel also gets its owner's remote catalogs after this machine's, and the schemas of one of those (a
    negative ``parent_id``), so a notebook cell walks to a remote table as it does to a local one.
    """
    if kernel_owner is not None and parent_id is not None and parent_id < 0:
        return table_sources.kernel_namespaces(kernel_owner, parent_id)
    rows = service.list_namespaces(parent_id)
    if kernel_owner is not None and parent_id is None:
        return [*rows, *table_sources.kernel_namespaces(kernel_owner, None)]
    return rows


@router.post("/namespaces", response_model=NamespaceOut, status_code=201)
@handle_catalog_exceptions(NamespaceNotFoundError="Parent namespace not found")
def create_namespace(
    body: NamespaceCreate,
    current_user=Depends(get_current_active_user),
    service: CatalogService = Depends(get_catalog_service),
):
    """Create a catalog (level 0) or schema (level 1) namespace."""
    return service.create_namespace(
        name=body.name,
        owner_id=current_user.id,
        parent_id=body.parent_id,
        description=body.description,
        storage_uri=body.storage_uri,
        storage_connection_name=body.storage_connection_name,
    )


@router.put("/namespaces/{namespace_id}", response_model=NamespaceOut)
@handle_catalog_exceptions()
def update_namespace(
    namespace_id: int,
    body: NamespaceUpdate,
    service: CatalogService = Depends(get_catalog_service),
):
    # Only forward storage fields the client actually sent (omitted ⇒ no change).
    storage_kwargs = {}
    if "storage_uri" in body.model_fields_set:
        storage_kwargs["storage_uri"] = body.storage_uri
    if "storage_connection_name" in body.model_fields_set:
        storage_kwargs["storage_connection_name"] = body.storage_connection_name
    return service.update_namespace(
        namespace_id=namespace_id,
        name=body.name,
        description=body.description,
        **storage_kwargs,
    )


@router.delete("/namespaces/{namespace_id}", status_code=204)
@handle_catalog_exceptions()
def delete_namespace(
    namespace_id: int,
    service: CatalogService = Depends(get_catalog_service),
):
    service.delete_namespace(namespace_id)


@router.post("/namespaces/{namespace_id}/cleanup_flows", response_model=ScratchCleanupOut)
@handle_catalog_exceptions()
def cleanup_namespace_flows(
    namespace_id: int,
    service: CatalogService = Depends(get_catalog_service),
):
    """Bulk-delete the auto-accreted flow registrations in a scratch schema.

    Restricted server-side to ``General > Unnamed Flows`` and ``General > Python
    Editor``. Flows with live artifacts, and rows the caller may not manage, are
    kept; scratch files on disk are removed with their rows.
    """
    deleted, kept = service.cleanup_scratch_namespace(namespace_id)
    return ScratchCleanupOut(deleted=deleted, kept=kept)


@router.get("/namespaces/tree", response_model=list[NamespaceTree])
def get_namespace_tree(
    current_user=Depends(get_current_active_user),
    service: CatalogService = Depends(get_catalog_service),
):
    """Return the full catalog tree with flows nested under schemas.

    The local catalogs come first, then those of a remote catalog the user reads, each row marked with its
    ``source`` and a negative ``id``. Beside those, every row says where it lives (``place``), a remote catalog this
    Flowfile cannot use says why (``unavailable_reason``), and while a remote catalog is of record, as on a server
    joined with keys of its own, the server's own rows are not ``offered`` (``table_sources.merged_tree``).
    """
    return table_sources.merged_tree(current_user.id, service.get_namespace_tree(user_id=current_user.id))


@router.get("/save-places", response_model=list[SavePlace])
def get_save_places(
    current_user=Depends(get_current_active_user),
    db: Session = Depends(get_db),
    service: CatalogService = Depends(get_catalog_service),
):
    """What each of this machine's schemas the caller may write means for a flow saved into it (sparse).

    A sync ``def``: a server's extension may ask its controller here, and that wait must not hold the event loop.
    """
    return save_places.for_user(db, current_user, service.access)


# Default namespace helper


NO_REMOTE_DEFAULT_SCHEMA = "Name the schema to use, as catalog.schema: the hub's catalog has no default schema."


@router.get("/default-namespace-id")
def get_default_namespace_id(
    kernel_owner: int | None = Depends(kernel_owner_id),
    service: CatalogService = Depends(get_catalog_service),
):
    """Return the ID of the default 'default' schema under 'General'.

    A kernel is answered, where a remote catalog is of record (``table_sources.local_catalog_offered`` false), that
    catalog's default schema as a negative id, since this install's own catalog is shown to no one there; 422 when the
    remote catalog has none.
    """
    if kernel_owner is not None and not table_sources.local_catalog_offered():
        default = table_sources.kernel_default_schema(kernel_owner)
        if default is None:
            raise HTTPException(422, NO_REMOTE_DEFAULT_SCHEMA)
        return default
    return service.get_default_namespace_id()


@router.get("/flows", response_model=list[FlowRegistrationOut])
def list_flows(
    namespace_id: int | None = None,
    current_user=Depends(get_current_active_user),
    service: CatalogService = Depends(get_catalog_service),
):
    """List flows; the list of every flow holds a remote catalog's too, after this install's."""
    local = service.list_flows(user_id=current_user.id, namespace_id=namespace_id)
    if namespace_id is not None:
        return local
    return table_sources.merged_rows(current_user.id, "/catalog/flows", local, FlowRegistrationOut)


@router.post("/flows", response_model=FlowRegistrationOut, status_code=201)
@handle_catalog_exceptions()
def register_flow(
    body: FlowRegistrationCreate,
    current_user=Depends(get_current_active_user),
    service: CatalogService = Depends(get_catalog_service),
):
    return service.register_flow(
        name=body.name,
        flow_path=body.flow_path,
        owner_id=current_user.id,
        namespace_id=body.namespace_id,
        description=body.description,
    )


@router.get("/flows/{flow_id}", response_model=FlowRegistrationOut)
@handle_catalog_exceptions()
def get_flow(
    flow_id: int,
    current_user=Depends(get_current_active_user),
    service: CatalogService = Depends(get_catalog_service),
):
    return service.get_flow(registration_id=flow_id, user_id=current_user.id)


@router.get("/flows/{flow_id}/interface", response_model=FlowInterfaceOut)
@handle_catalog_exceptions()
def get_flow_interface(
    flow_id: int,
    current_user=Depends(get_current_active_user),
    service: CatalogService = Depends(get_catalog_service),
):
    """The flow's callable surface (flow_input/flow_output ports + typed parameters).

    Degrades to empty lists with ``file_exists=False`` when the flow file is
    missing or unparseable, so the run_flow picker can still render. On a
    multi-user server a file outside the flow folders is refused (422), not read.
    """
    from flowfile_core.flowfile import subflow

    registration = service.get_flow(registration_id=flow_id, user_id=current_user.id)
    path = require_flow_in_storage(Path(registration.flow_path))
    try:
        interface = subflow.get_subflow_interface(path)
    except Exception:  # noqa: BLE001 - degrade like the flow-API parameter lookup
        return FlowInterfaceOut(registration_id=flow_id, file_exists=False)
    return FlowInterfaceOut(
        registration_id=flow_id,
        inputs=[FlowInterfacePort(name=p.name, node_id=p.node_id) for p in interface.inputs],
        outputs=[FlowInterfacePort(name=p.name, node_id=p.node_id) for p in interface.outputs],
        parameters=interface.parameters,
        file_exists=registration.file_exists,
    )


@router.get("/flows/{flow_id}/code", response_model=FlowCodeOut)
@handle_catalog_exceptions()
def get_flow_code(
    flow_id: int,
    format: FlowCodeFormat = Query("flowframe"),
    current_user=Depends(get_current_active_user),
    service: CatalogService = Depends(get_catalog_service),
):
    """The registered flow as text to copy: its file, its notebook cells as a script, or a code export.

    Everything but ``yaml`` builds the graph for this call only (``ephemeral_flow_graph``: a fresh id,
    released afterwards) and never enters the editor sessions. A missing file or a flow the exporter
    cannot express is a soft result, like ``/interface``, so the catalog page can say why.
    """
    from flowfile_core.flowfile.code_generator import export_flow_to_flowframe, export_flow_to_polars
    from flowfile_core.flowfile.manage.ephemeral_graph import ephemeral_flow_graph
    from flowfile_core.notebook.render import render

    registration = service.get_flow(registration_id=flow_id, user_id=current_user.id)
    try:
        path = require_flow_in_storage(Path(registration.flow_path))
    except ValueError as exc:
        return FlowCodeOut(registration_id=flow_id, format=format, error=str(exc))
    if not registration.file_exists:
        return FlowCodeOut(registration_id=flow_id, format=format, file_exists=False)
    try:
        if format == "yaml":
            if path.suffix.lower() not in (".yaml", ".yml", ".json"):
                raise ValueError("the flow is stored in the legacy binary format; save it from the designer first")
            content = path.read_text(encoding="utf-8")
        else:
            with ephemeral_flow_graph(path, current_user.id) as graph:
                if format == "notebook":
                    content = notebook_script(render(graph).cells)
                elif format == "polars":
                    content = export_flow_to_polars(graph)
                else:
                    content = export_flow_to_flowframe(graph)
    except Exception as exc:  # noqa: BLE001 - the page reports the reason, whatever it is
        logger.warning("Code of registered flow %s could not be produced as %s: %s", flow_id, format, exc)
        return FlowCodeOut(registration_id=flow_id, format=format, error=str(exc))
    return FlowCodeOut(registration_id=flow_id, format=format, content=content)


def notebook_script(cells) -> str:
    """The notebook's cells as one script with a ``# %%`` marker per cell (the panel's "Export as Python
    script" shape; the frontend's ``notebookExport.ts`` writes the same for python cells)."""
    blocks = [f"# %%\n{cell.code.rstrip()}" for cell in cells if cell.code.strip()]
    return "\n\n".join(blocks) + "\n" if blocks else ""


@router.put("/flows/{flow_id}", response_model=FlowRegistrationOut)
@handle_catalog_exceptions()
def update_flow(
    flow_id: int,
    body: FlowRegistrationUpdate,
    current_user=Depends(get_current_active_user),
    service: CatalogService = Depends(get_catalog_service),
):
    return service.update_flow(
        registration_id=flow_id,
        requesting_user_id=current_user.id,
        name=body.name,
        description=body.description,
        namespace_id=body.namespace_id,
    )


@router.delete("/flows/{flow_id}", status_code=204)
@handle_catalog_exceptions()
def delete_flow(
    flow_id: int,
    delete_file: bool = False,
    service: CatalogService = Depends(get_catalog_service),
):
    service.delete_flow(registration_id=flow_id, delete_file=delete_file)


@router.get(
    "/flows/{flow_id}/artifacts",
    response_model=list[GlobalArtifactOut],
)
@handle_catalog_exceptions()
def list_flow_artifacts(
    flow_id: int,
    service: CatalogService = Depends(get_catalog_service),
):
    """List all active artifacts produced by a registered flow."""
    return service.list_artifacts_for_flow(flow_id)


_RUNS_WINDOW = 500
"""The most runs one request reads of a remote catalog, its list route's own cap."""


def _remote_runs(user_id: int | None, run_type, search: str | None, wanted: int) -> PaginatedFlowRuns | None:
    """A remote catalog's newest ``wanted`` runs with its counts, a window per request; ``None`` when none answers."""
    first: PaginatedFlowRuns | None = None
    items: list = []
    while len(items) < wanted:
        asked = {
            "limit": min(wanted - len(items), _RUNS_WINDOW),
            "offset": len(items),
            "run_type": run_type,
            "search": search,
        }
        params = {key: value for key, value in asked.items() if value is not None}
        try:
            page = PaginatedFlowRuns.model_validate(table_sources.remote_answer(user_id, "/catalog/runs", params))
        except ValidationError:
            break
        first = first or page
        items += page.items
        if len(page.items) < asked["limit"]:
            break
    return first.model_copy(update={"items": items}) if first is not None else None


def _all_runs(
    service: CatalogService, user_id: int | None, run_type, search: str | None, limit: int, offset: int
) -> PaginatedFlowRuns:
    """One page of the runs of every flow: this install's and a remote catalog's, newest first, the counts summed.

    Each catalog is asked for its newest ``offset + limit`` runs and the page is cut from the two together. A run a
    remote catalog records as executed here (``table_sources.has_its_record_here``), or under a run id a local
    record carries, is this install's own record: listed once and counted once among the runs read. With no remote
    catalog answering, the page is this install's as it was.
    """
    page = _remote_runs(user_id, run_type, search, offset + limit)
    if page is None:
        return service.list_runs(run_type=run_type, limit=limit, offset=offset, search=search)
    local = service.list_runs(run_type=run_type, limit=offset + limit, offset=0, search=search)
    own_ids = {run.remote_run_id for run in local.items if run.remote_run_id}
    theirs, twice = [], []
    for run in page.items:
        here = table_sources.has_its_record_here(run.executed_on) or run.remote_run_id in own_ids
        (twice if here else theirs).append(run)
    items, merged = [*local.items, *theirs], local.model_copy()
    merged.total += page.total - len(twice)
    merged.total_success += page.total_success - sum(run.success is True for run in twice)
    merged.total_failed += page.total_failed - sum(run.success is False and not run.cancelled for run in twice)
    merged.total_cancelled += page.total_cancelled - sum(run.success is False and run.cancelled for run in twice)
    merged.total_running += page.total_running - sum(run.success is None for run in twice)
    items.sort(key=lambda run: run.started_at.replace(tzinfo=None), reverse=True)
    merged.items = items[offset : offset + limit]
    return merged


@router.get("/runs", response_model=PaginatedFlowRuns)
def list_runs(
    registration_id: int | None = None,
    schedule_id: int | None = None,
    run_type: RunType | None = None,
    search: str | None = None,
    limit: int = Query(50, ge=1, le=500),
    offset: int = Query(0, ge=0),
    current_user=Depends(get_user_or_internal_service),
    service: CatalogService = Depends(get_catalog_service),
):
    """Run history, newest first. The list of every flow's runs holds a remote catalog's too (``_all_runs``)."""
    if registration_id is None and schedule_id is None:
        return _all_runs(service, current_user.id, run_type, search, limit, offset)
    return service.list_runs(
        registration_id=registration_id,
        schedule_id=schedule_id,
        run_type=run_type,
        limit=limit,
        offset=offset,
        search=search,
    )


@router.get("/runs/{run_id}", response_model=FlowRunDetail)
@handle_catalog_exceptions()
def get_run_detail(
    run_id: int,
    service: CatalogService = Depends(get_catalog_service),
):
    """Get a single run including the YAML snapshot of the flow version that ran."""
    return service.get_run_detail(run_id)


# Run Logs


@router.get("/runs/{run_id}/log")
@handle_catalog_exceptions()
def get_run_log(
    run_id: int,
    service: CatalogService = Depends(get_catalog_service),
):
    """Return the log content for a subprocess-spawned run; a run executed elsewhere (``log_ref``) is a 307 to the
    executor's own log route, which the caller fetches with their sign-in there, or a 404 when this core cannot name
    it (``catalog/run_records.py``)."""
    run = service.get_run_detail(run_id)
    if run.log_ref:
        backend = run_records.parse_log_ref(run.log_ref)
        if run.log_url is None:
            raise HTTPException(404, run_records.LOG_ELSEWHERE.format(backend=backend[0] if backend else "elsewhere"))
        return RedirectResponse(run.log_url, status_code=307)

    log_path = service.resolve_run_log_path(run.id, run.run_type)
    if log_path is None:
        raise HTTPException(404, "Log file not found")

    return {"log": Path(log_path).read_text(encoding="utf-8", errors="replace")}


# Open Run Snapshot in Designer


@router.post("/runs/{run_id}/open")
@handle_catalog_exceptions()
def open_run_snapshot(
    run_id: int,
    current_user=Depends(get_current_active_user),
    service: CatalogService = Depends(get_catalog_service),
):
    """Write the run's flow snapshot to a temp file and import it into the designer."""
    snapshot_data = service.get_run_snapshot(run_id)

    # A new flow_id, so the snapshot opens in its own tab instead of over the open flow with its id.
    try:
        parsed = load_json(snapshot_data, "The flow as this run kept it")
        suffix = ".json"
    except UnreadableDocument as e:
        raise HTTPException(422, str(e)) from e
    except (json.JSONDecodeError, TypeError):
        try:
            parsed = load_yaml(snapshot_data, "The flow as this run kept it")
        except UnreadableDocument as e:
            raise HTTPException(422, str(e)) from e
        suffix = ".yaml"

    parsed["flowfile_id"] = create_unique_id()
    if isinstance(parsed.get("flowfile_settings"), dict):
        parsed["flowfile_settings"]["source_registration_id"] = None

    if suffix == ".json":
        snapshot_data = json.dumps(parsed)
    else:
        snapshot_data = yaml.dump(parsed)

    # Write to the flows temp directory (safe location for import)
    temp_dir = storage.temp_directory_for_flows
    temp_dir.mkdir(parents=True, exist_ok=True)
    snapshot_filename = f"run_{run_id}_snapshot{suffix}"
    snapshot_path = temp_dir / snapshot_filename

    snapshot_path.write_text(snapshot_data, encoding="utf-8")

    user_id = current_user.id if current_user else None
    flow_id = flow_file_handler.import_flow(Path(snapshot_path), user_id=user_id)
    return {"flow_id": flow_id}


# Favorites


@router.get("/favorites", response_model=list[FlowRegistrationOut])
def list_favorites(
    current_user=Depends(get_current_active_user),
    service: CatalogService = Depends(get_catalog_service),
):
    return service.list_favorites(user_id=current_user.id)


@router.post("/flows/{flow_id}/favorite", response_model=FavoriteOut, status_code=201)
@handle_catalog_exceptions()
def add_favorite(
    flow_id: int,
    current_user=Depends(get_current_active_user),
    service: CatalogService = Depends(get_catalog_service),
):
    return service.add_favorite(user_id=current_user.id, registration_id=flow_id)


@router.delete("/flows/{flow_id}/favorite", status_code=204)
@handle_catalog_exceptions()
def remove_favorite(
    flow_id: int,
    current_user=Depends(get_current_active_user),
    service: CatalogService = Depends(get_catalog_service),
):
    service.remove_favorite(user_id=current_user.id, registration_id=flow_id)


# Follows


@router.get("/following", response_model=list[FlowRegistrationOut])
def list_following(
    current_user=Depends(get_current_active_user),
    service: CatalogService = Depends(get_catalog_service),
):
    return service.list_following(user_id=current_user.id)


@router.post("/flows/{flow_id}/follow", response_model=FollowOut, status_code=201)
@handle_catalog_exceptions()
def add_follow(
    flow_id: int,
    current_user=Depends(get_current_active_user),
    service: CatalogService = Depends(get_catalog_service),
):
    return service.add_follow(user_id=current_user.id, registration_id=flow_id)


@router.delete("/flows/{flow_id}/follow", status_code=204)
@handle_catalog_exceptions()
def remove_follow(
    flow_id: int,
    current_user=Depends(get_current_active_user),
    service: CatalogService = Depends(get_catalog_service),
):
    service.remove_follow(user_id=current_user.id, registration_id=flow_id)


# Catalog Tables


@router.get("/tables", response_model=list[CatalogTableOut])
def list_tables(
    namespace_id: int | None = None,
    kernel_owner: int | None = Depends(kernel_owner_id),
    current_user=Depends(get_user_or_internal_service),
    service: CatalogService = Depends(get_catalog_service),
    db: Session = Depends(get_db),
):
    """List catalog tables, optionally filtered by namespace.

    Accepts the kernel's internal token so ``flowfile_ctx.list_catalog_tables``
    can enumerate available tables. A negative ``namespace_id`` is a namespace
    of a remote catalog of the kernel's owner. For a kernel, a schema kept
    elsewhere lists the tables its catalog has now (``external_catalogs.schema_tables``,
    as the kernel's owner; a refusal is a 422 with its sentence).
    """
    if kernel_owner is not None and namespace_id is not None and namespace_id < 0:
        return table_sources.kernel_tables(kernel_owner, namespace_id)
    if kernel_owner is not None and namespace_id is not None:
        try:
            elsewhere = external_catalogs.schema_tables(db, namespace_id, kernel_owner)
        except ValueError as exc:
            raise HTTPException(422, str(exc)) from None
        if elsewhere is not None:
            return elsewhere
    return service.list_tables(namespace_id=namespace_id, user_id=current_user.id)


@router.post("/tables", response_model=CatalogTableOut, status_code=201)
@handle_catalog_exceptions()
def register_table(
    body: CatalogTableCreate,
    current_user=Depends(get_user_or_internal_service),
    service: CatalogService = Depends(get_catalog_service),
):
    """Register a new table by materializing a source file as Parquet.

    Accepts the kernel's internal token so ``flowfile_ctx.write_catalog_table``
    can register tables it produced. The file must be one the caller may read
    (``workspace.checked_data_path``), a file in the kernels' shared folder too.
    """
    validated_path = workspace.checked_data_path(body.file_path, current_user.id)
    return service.register_table(
        name=body.name,
        file_path=validated_path,
        owner_id=current_user.id,
        namespace_id=body.namespace_id,
        description=body.description,
    )


@router.post("/tables/from-data", response_model=CatalogTableOut, status_code=201)
@handle_catalog_exceptions()
def register_table_from_data(
    body: CatalogTableFromDataCreate,
    current_user=Depends(get_user_or_internal_service),
    kernel_owner: int | None = Depends(kernel_owner_id),
    service: CatalogService = Depends(get_catalog_service),
):
    """Register a new catalog table from already-materialized data.

    Used by ``flowfile_ctx.write_catalog_table`` once the kernel has written
    the Delta directory locally — Core only persists the metadata record (no
    worker-side materialization). The directory must be under the catalog's
    tables directory, where the kernel writes it, or a table directory under
    the namespace's object-storage root (403 otherwise), and no other table's
    location, nor inside or around one (409). On a shared server a person's
    sign-in registers no directory under the catalog's tables directory (403):
    only a kernel writes one there, and on a multi-user server not by itself
    either (403): it writes through ``POST /catalog/tables/write``.
    """
    location = _kernel_table_path(body.table_path, body.namespace_id)
    a_person = not is_synthetic_principal(current_user) and kernel_owner is None
    if a_person and sharing_enabled() and managed_table_path(location) is not None:
        raise HTTPException(403, "Access denied: on a shared server only a kernel registers a local table directory")
    if kernel_owner is not None and is_server_mode() and managed_table_path(location) is not None:
        raise HTTPException(403, KERNEL_WRITES_THROUGH_CORE)
    return service.register_table_from_data(
        name=body.name,
        table_path=location,
        owner_id=current_user.id,
        namespace_id=body.namespace_id,
        description=body.description,
        storage_format=body.storage_format,
        schema=body.schema_columns,
        row_count=body.row_count,
        column_count=body.column_count,
        size_bytes=body.size_bytes,
        location_from_caller=True,
    )


@router.post("/tables/write", response_model=CatalogTableOut)
@handle_catalog_exceptions()
def write_table_from_kernel(
    body: CatalogTableKernelWrite,
    kernel_id: str | None = Depends(kernel_folder_id),
    current_user=Depends(get_user_or_internal_service),
    service: CatalogService = Depends(get_catalog_service),
):
    """Write a frame a kernel staged as Parquet in its own folder into a catalog table, as the Catalog Writer would.

    Used by ``flowfile_ctx.write_catalog_table`` on a multi-user server, where a kernel cannot write the catalog
    tables folder. Everything the caller may do is checked before the staged file is touched
    (``CatalogService.table_write_target``, as the kernel's owner); then core takes the file out of the kernel's
    folder (``_take_staged_write``), has the compute write it (``catalog_write.write_staged_table``) and removes its
    copy. 403 for a caller that is no kernel or may not write, 404 for a missing namespace or a missing table an
    ``update`` or ``delete`` needs, 409 for an existing table in ``error`` mode, 422 for every other refusal.

    A schema of a remote catalog (a negative id, one its catalogs list for the kernel's owner) is written as a flow's
    writer writes one (``catalog_write.write_staged_remote_table``): that catalog decides, when it gives the write its
    target, whether the owner may write, so its checks come after the file is taken; its refusal of the person is a
    403, any other failure to give the target a 422.
    """
    from flowfile_core.flowfile.flow_graph.catalog_write import write_staged_remote_table, write_staged_table
    from flowfile_core.flowfile.flow_node.models import RemoteExecutionError

    if kernel_id is None:
        raise HTTPException(403, "Only a kernel writes a catalog table through this route.")
    if body.write_mode in MERGE_MODES and not body.merge_keys:
        raise HTTPException(422, f"Write mode '{body.write_mode}' needs merge keys.")
    remote_schema = None
    if body.namespace_id < 0:
        remote_schema = table_sources.kernel_schema(current_user.id, body.namespace_id)
        if remote_schema is None:
            raise HTTPException(404, "Namespace not found")
    else:
        service.table_write_target(body.name, body.namespace_id, body.write_mode)
    staged = _take_staged_write(kernel_id, body.file)
    try:
        if remote_schema is not None:
            try:
                return write_staged_remote_table(
                    staged=staged,
                    table_name=body.name,
                    schema=remote_schema,
                    namespace_id=body.namespace_id,
                    write_mode=body.write_mode,
                    merge_keys=body.merge_keys,
                    description=body.description,
                    user_id=current_user.id,
                )
            except table_sources.Refused:
                raise
            except (LookupError, ValueError) as exc:
                raise HTTPException(422, str(exc)) from None
        table_id = write_staged_table(
            staged=staged,
            table_name=body.name,
            namespace_id=body.namespace_id,
            write_mode=body.write_mode,
            merge_keys=body.merge_keys,
            description=body.description,
            user_id=current_user.id,
        )
    except PermissionError as exc:
        raise HTTPException(403, str(exc)) from None
    except (TaskFailed, RemoteExecutionError) as exc:
        raise HTTPException(422, f"Writing catalog table '{body.name}' failed: {_scrub_abs_paths(str(exc))}") from None
    finally:
        with contextlib.suppress(FileNotFoundError):
            os.unlink(staged)
    return service.get_table(table_id, user_id=current_user.id)


@router.post("/tables/{table_id}/refresh", response_model=CatalogTableOut)
@handle_catalog_exceptions()
def refresh_table_metadata(
    table_id: int,
    body: CatalogTableRefreshRequest,
    current_user=Depends(get_user_or_internal_service),
    kernel_owner: int | None = Depends(kernel_owner_id),
    service: CatalogService = Depends(get_catalog_service),
):
    """Refresh an existing catalog table's metadata after an in-place data write.

    Used by ``flowfile_ctx.write_catalog_table`` for append / upsert / update /
    delete modes — the kernel writes new data to the existing Delta directory
    and then reports back the new row_count / size_bytes / schema so Core's
    record stays consistent. A ``table_path`` must be under the catalog's
    tables directory and be the table's own directory (403 otherwise): this
    route never moves a table. On a multi-user server a kernel reports
    nothing here (403): it writes through ``POST /catalog/tables/write``,
    and core records what the write made.
    """
    table_path = _kernel_table_path(body.table_path) if body.table_path is not None else None
    if kernel_owner is not None and is_server_mode():
        raise HTTPException(403, KERNEL_WRITES_THROUGH_CORE)
    return service.overwrite_table_data(
        table_id=table_id,
        table_path=table_path,
        description=body.description,
        storage_format=body.storage_format,
        schema=body.schema_columns,
        row_count=body.row_count,
        column_count=body.column_count,
        size_bytes=body.size_bytes,
        cdc_enabled_version=body.cdc_enabled_version,
        data_changed=body.data_changed,
        location_from_caller=True,
    )


@router.get("/tables/resolve", response_model=ResolveTableResult)
@handle_catalog_exceptions()
def resolve_table(
    q: str,
    namespace_id: int | None = None,
    strict: bool = False,
    kernel_owner: int | None = Depends(kernel_owner_id),
    kernel_id: str | None = Depends(kernel_folder_id),
    current_user=Depends(get_user_or_internal_service),
    service: CatalogService = Depends(get_catalog_service),
    db: Session = Depends(get_db),
):
    """Resolve a catalog table by ``"namespace.table"`` or bare ``"table"`` reference.

    Strict mode raises ``AmbiguousTableError`` (→ 409) when a bare name matches >1 row.
    Default mode soft-picks deterministically and reports alternatives in ``warnings``.
    For a kernel, a name this machine's catalog does not hold is looked up next in the catalogs kept elsewhere
    (``external_catalogs.kernel_table``: a view, or a 422 with the refusal's sentence), then among the tables of its
    owner's remote catalogs, where a negative ``namespace_id`` names a namespace (``table_sources.kernel_table``).
    A table of this catalog is shown to the calling kernel (``_show_to_kernel``).
    """
    if kernel_owner is not None and namespace_id is not None and namespace_id < 0:
        in_namespace = table_sources.kernel_table(kernel_owner, q, namespace_id)
        if in_namespace is None:
            raise HTTPException(404, "Catalog table not found")
        return ResolveTableResult(table=in_namespace)
    try:
        table_out, warnings = service.resolve_table_out(
            q,
            default_namespace_id=namespace_id,
            strict=strict,
            user_id=current_user.id,
        )
    except (TableNotFoundError, NamespaceNotFoundError):
        if kernel_owner is None:
            raise
        elsewhere = external_catalogs.kernel_table(db, q, namespace_id, kernel_owner) or table_sources.kernel_table(
            kernel_owner, q
        )
        if elsewhere is None:
            raise
        return ResolveTableResult(table=elsewhere)
    return ResolveTableResult(table=_show_to_kernel(kernel_id, table_out), warnings=warnings)


@router.get("/tables/{table_id}", response_model=CatalogTableOut)
@handle_catalog_exceptions()
def get_table(
    table_id: int,
    kernel_id: str | None = Depends(kernel_folder_id),
    current_user=Depends(get_user_or_internal_service),
    service: CatalogService = Depends(get_catalog_service),
):
    return _show_to_kernel(kernel_id, service.get_table(table_id, user_id=current_user.id))


@router.put("/tables/{table_id}", response_model=CatalogTableOut)
@handle_catalog_exceptions()
def update_table(
    table_id: int,
    body: CatalogTableUpdate,
    current_user=Depends(get_user_or_internal_service),
    service: CatalogService = Depends(get_catalog_service),
):
    prediction_table_id = (
        body.prediction_table_id if "prediction_table_id" in body.model_fields_set else KEEP_PREDICTION
    )
    return service.update_table(
        table_id=table_id,
        name=body.name,
        description=body.description,
        namespace_id=body.namespace_id,
        prediction_table_id=prediction_table_id,
    )


@router.delete("/tables/{table_id}", status_code=204)
@handle_catalog_exceptions()
def delete_table(
    table_id: int,
    delete_file: bool = False,
    current_user=Depends(get_current_active_user),
    service: CatalogService = Depends(get_catalog_service),
):
    service.delete_table(table_id, delete_file=delete_file)


@router.get("/tables/{table_id}/preview", response_model=CatalogTablePreview)
@handle_catalog_exceptions()
def get_table_preview(
    table_id: int,
    limit: int = Query(100, ge=1, le=10000),
    version: int | None = Query(None),
    current_user=Depends(get_current_active_user),
    service: CatalogService = Depends(get_catalog_service),
):
    """Preview the first N rows of a catalog table.

    When ``version`` is provided and the table is a Delta table, returns
    data from that specific historical version.
    """
    return service.get_table_preview(table_id, limit=limit, version=version, user_id=current_user.id)


@router.post("/tables/{table_id}/materialize", response_model=CatalogTableMaterializeResult)
@handle_catalog_exceptions()
def materialize_table(
    table_id: int,
    kernel_owner: int | None = Depends(kernel_owner_id),
    kernel_id: str | None = Depends(kernel_folder_id),
    current_user=Depends(get_user_or_internal_service),
    service: CatalogService = Depends(get_catalog_service),
):
    """Materialise a virtual table to a kernel-readable IPC snapshot.

    Resolves the view (SQL, optimized plan, or producer re-run), has the
    worker collect it to an Arrow IPC file under the kernel-shared volume,
    and returns the host path, in the calling kernel's own folder. Used by ``flowfile_ctx.read_catalog_table``
    for views and for physical tables on object storage, which a kernel
    holds no credential for; a physical table on disk is rejected with 400.
    A table of a remote catalog (``resolve_table``) is read as the kernel's
    owner, the person its catalog answers to.
    """
    as_owner = kernel_owner is not None and table_sources.remote_of(table_id) is not None
    return service.materialize_table(
        table_id, user_id=kernel_owner if as_owner else current_user.id, kernel_id=kernel_id
    )


@router.get(
    "/tables/{table_id}/columns/{column_name}/stats",
    response_model=ColumnStatsResponse,
)
@handle_catalog_exceptions()
def get_table_column_stats(
    table_id: int,
    column_name: str,
    limit: int = Query(100, ge=1, le=1000),
    current_user=Depends(get_current_active_user),
    service: CatalogService = Depends(get_catalog_service),
):
    """Distinct values + min/max for a column on a catalog table.

    Used by the dashboard filter UI to pre-populate categorical option
    lists and pre-fill numeric / date range inputs.
    """
    return service.get_table_column_stats(table_id, column_name, limit=limit, user_id=current_user.id)


@router.get("/tables/{table_id}/history", response_model=DeltaTableHistory)
@handle_catalog_exceptions()
def get_table_history(
    table_id: int,
    limit: int | None = Query(None),
    current_user=Depends(get_current_active_user),
    service: CatalogService = Depends(get_catalog_service),
):
    """Return version history for a Delta catalog table."""
    return service.get_table_history(table_id, limit=limit, user_id=current_user.id)


@router.post("/tables/{table_id}/optimize", response_model=OptimizeTableResponse)
@handle_catalog_exceptions()
def optimize_table(
    table_id: int,
    body: OptimizeTableRequest,
    current_user=Depends(get_current_active_user),
    service: CatalogService = Depends(get_catalog_service),
):
    """Compact (and optionally Z-order) a Delta catalog table."""
    return service.optimize_table(table_id, z_order_columns=body.z_order_columns, user_id=current_user.id)


@router.post("/tables/{table_id}/vacuum", response_model=VacuumTableResponse)
@handle_catalog_exceptions()
def vacuum_table(
    table_id: int,
    body: VacuumTableRequest,
    current_user=Depends(get_current_active_user),
    service: CatalogService = Depends(get_catalog_service),
):
    """Vacuum tombstoned files from a Delta catalog table (dry-run by default).

    Refused with 409 ``CDC_CURSORS_AT_RISK`` when change-feed cursors still point into the
    history this retention window would drop, unless ``force`` is set.
    """
    return service.vacuum_table(
        table_id,
        retention_hours=body.retention_hours,
        dry_run=body.dry_run,
        force=body.force,
        user_id=current_user.id,
    )


@router.get("/tables/{table_id}/cdc", response_model=CdcStatusOut)
@handle_catalog_exceptions()
def get_table_cdc(
    table_id: int,
    current_user=Depends(get_current_active_user),
    service: CatalogService = Depends(get_catalog_service),
):
    """Change-tracking state for a catalog table, with every consumer's cursor position."""
    return service.get_table_cdc_status(table_id, user_id=current_user.id)


@router.post("/tables/{table_id}/cdc/enable", response_model=CdcStatusOut)
@handle_catalog_exceptions()
def enable_table_cdc(
    table_id: int,
    current_user=Depends(get_current_active_user),
    service: CatalogService = Depends(get_catalog_service),
):
    """Turn change tracking on for a Delta catalog table (idempotent). Requires manage."""
    return service.enable_table_cdc(table_id, user_id=current_user.id)


@router.post("/tables/{table_id}/cdc/cursors/reset", response_model=CdcCursorOut)
@handle_catalog_exceptions()
def reset_table_cdc_cursor(
    table_id: int,
    body: CdcCursorResetRequest,
    current_user=Depends(get_current_active_user),
    service: CatalogService = Depends(get_catalog_service),
):
    """Move one consumer's cursor. Requires cursor ownership or manage on the table."""
    return service.reset_table_cdc_cursor(table_id, body.consumer_key, body.to, user_id=current_user.id)


@router.post("/tables/{table_id}/cdc/cursors", response_model=CdcCursorOut)
@handle_catalog_exceptions()
def commit_table_cdc_cursor(
    table_id: int,
    body: CdcCursorCommitRequest,
    current_user=Depends(get_current_active_user),
    service: CatalogService = Depends(get_catalog_service),
):
    """Advance one consumer's cursor after a run that read its changes, as that run's reader.

    Requires use of the table; a flow's cursor also use of that flow, or for a flow this catalog does not hold cursor
    ownership, or manage on the table.
    """
    return service.commit_table_cdc_cursor(table_id, body, owner_id=current_user.id)


@router.delete("/tables/{table_id}/cdc/cursors/{consumer_key}", status_code=204)
@handle_catalog_exceptions()
def delete_table_cdc_cursor(
    table_id: int,
    consumer_key: str,
    current_user=Depends(get_current_active_user),
    service: CatalogService = Depends(get_catalog_service),
):
    """Forget one consumer's cursor. Requires cursor ownership or manage on the table."""
    service.delete_table_cdc_cursor(table_id, consumer_key)


@router.post("/tables/{table_id}/edits", response_model=CatalogTableEditsResponse)
@handle_catalog_exceptions()
def apply_table_edits(
    table_id: int,
    body: CatalogTableEditsRequest,
    current_user=Depends(get_current_active_user),
    service: CatalogService = Depends(get_catalog_service),
):
    """Apply row-level edits from the catalog edit surface to a Delta catalog table.

    Edits attach to rows via ``key_columns`` (validated as unique server-side) and
    land as keyed Delta merges — every save is a new Delta version, visible in the
    table's history and revertible via time travel. ``expected_version`` guards
    against concurrent writers (409 stale-write on mismatch). Requires manage on
    the table, like every other data-mutating table operation.
    """
    return service.apply_table_edits(
        table_id,
        body,
        edited_by=getattr(current_user, "username", None),
        user_id=current_user.id,
    )


@router.post("/tables/{table_id}/restore", response_model=CatalogTableRestoreResponse)
@handle_catalog_exceptions()
def restore_table_version(
    table_id: int,
    body: CatalogTableRestoreRequest,
    current_user=Depends(get_current_active_user),
    service: CatalogService = Depends(get_catalog_service),
):
    """Restore a Delta catalog table to an earlier version.

    One ``RESTORE`` commit points the table back at that version's files, so the later
    versions stay in the history and the restore can itself be undone. ``expected_version``
    guards against concurrent writers (409 stale-write on mismatch); a version whose files a
    vacuum removed is a 422. Requires manage on the table.
    """
    return service.restore_table_version(
        table_id,
        body.version,
        expected_version=body.expected_version,
        restored_by=getattr(current_user, "username", None),
        user_id=current_user.id,
    )


@router.post("/tables/{table_id}/key-column", response_model=CatalogTableKeyColumnResponse)
@handle_catalog_exceptions()
def add_table_key_column(
    table_id: int,
    body: CatalogTableKeyColumnRequest,
    current_user=Depends(get_current_active_user),
    service: CatalogService = Depends(get_catalog_service),
):
    """Rewrite a catalog table with a sequential row-id column appended.

    The escape hatch for the edit surface on tables with no natural unique key:
    edits need key columns, so this mints one. A full-table rewrite (new Delta
    version). Requires manage on the table.
    """
    return service.add_table_key_column(
        table_id,
        column_name=body.column_name,
        expected_version=body.expected_version,
        user_id=current_user.id,
    )


# Table Favorites


@router.get("/table-favorites", response_model=list[CatalogTableOut])
def list_table_favorites(
    current_user=Depends(get_current_active_user),
    service: CatalogService = Depends(get_catalog_service),
):
    return service.list_table_favorites(user_id=current_user.id)


@router.post("/tables/{table_id}/favorite", response_model=TableFavoriteOut, status_code=201)
@handle_catalog_exceptions()
def add_table_favorite(
    table_id: int,
    current_user=Depends(get_current_active_user),
    service: CatalogService = Depends(get_catalog_service),
):
    return service.add_table_favorite(user_id=current_user.id, table_id=table_id)


@router.delete("/tables/{table_id}/favorite", status_code=204)
@handle_catalog_exceptions()
def remove_table_favorite(
    table_id: int,
    current_user=Depends(get_current_active_user),
    service: CatalogService = Depends(get_catalog_service),
):
    service.remove_table_favorite(user_id=current_user.id, table_id=table_id)


# Catalog Visualizations


@router.get("/visualizations", response_model=list[VisualizationOut])
@handle_catalog_exceptions()
def list_visualization_library(
    current_user=Depends(get_current_active_user),
    service: CatalogService = Depends(get_catalog_service),
):
    """Return every saved visualization across the catalog, a remote catalog's after this install's
    (``table_sources.merged_rows``)."""
    local = service.list_visualization_library(user_id=current_user.id)
    return table_sources.merged_rows(current_user.id, "/catalog/visualizations", local, VisualizationOut)


@router.post("/visualizations", response_model=VisualizationOut, status_code=201)
@handle_catalog_exceptions()
def create_visualization(
    body: VisualizationCreate,
    current_user=Depends(get_current_active_user),
    service: CatalogService = Depends(get_catalog_service),
):
    """Create a saved viz. Source is either a catalog table or an inline SQL query."""
    return service.create_visualization(body, user_id=current_user.id)


@router.get("/visualizations/{viz_id}", response_model=VisualizationOut)
@handle_catalog_exceptions()
def get_visualization(
    viz_id: int,
    current_user=Depends(get_current_active_user),
    service: CatalogService = Depends(get_catalog_service),
):
    return service.get_visualization(viz_id, user_id=current_user.id)


@router.put("/visualizations/{viz_id}", response_model=VisualizationOut)
@handle_catalog_exceptions()
def update_visualization(
    viz_id: int,
    body: VisualizationUpdate,
    current_user=Depends(get_current_active_user),
    service: CatalogService = Depends(get_catalog_service),
):
    return service.update_visualization(viz_id, body, user_id=current_user.id)


@router.delete("/visualizations/{viz_id}", status_code=204)
@handle_catalog_exceptions()
def delete_visualization(
    viz_id: int,
    current_user=Depends(get_current_active_user),
    service: CatalogService = Depends(get_catalog_service),
):
    service.delete_visualization(viz_id, user_id=current_user.id)


@router.post("/visualizations/{viz_id}/detach", response_model=VisualizationOut)
@handle_catalog_exceptions()
def detach_visualization(
    viz_id: int,
    current_user=Depends(get_current_active_user),
    service: CatalogService = Depends(get_catalog_service),
):
    """Make a dashboard's chart a chart of its own, listed in the library."""
    return service.detach_visualization(viz_id, user_id=current_user.id)


@router.post(
    "/visualizations/{viz_id}/compute",
    response_model=VisualizationComputeResponse,
)
@handle_catalog_exceptions()
def compute_saved_visualization(
    viz_id: int,
    body: VisualizationSavedComputeRequest = Body(default_factory=VisualizationSavedComputeRequest),
    current_user=Depends(get_current_active_user),
    service: CatalogService = Depends(get_catalog_service),
):
    """Compute chart rows for a saved viz.

    GraphicWalker's ``computation`` callback POSTs the IDataQueryPayload
    here on every aggregation; the worker session cache keeps the source
    LazyFrame warm so successive calls skip the load.
    """
    return service.compute_saved_visualization_rows(
        viz_id,
        body.max_rows,
        user_id=current_user.id,
        payload=body.payload,
    )


@router.post("/visualizations/{viz_id}/fields", response_model=VisualizationFieldsResponse)
@handle_catalog_exceptions()
def get_saved_visualization_fields(
    viz_id: int,
    current_user=Depends(get_current_active_user),
    service: CatalogService = Depends(get_catalog_service),
):
    """Return the GW field schema for a saved viz's source."""
    return service.get_visualization_fields_for_viz(viz_id, user_id=current_user.id)


@router.post("/visualizations/compute", response_model=VisualizationComputeResponse)
@handle_catalog_exceptions()
def compute_ad_hoc_visualization(
    body: VisualizationAdHocComputeRequest,
    current_user=Depends(get_current_active_user),
    service: CatalogService = Depends(get_catalog_service),
):
    """Compute a chart from a transient source (ad-hoc SQL or a catalog table)."""
    return service.compute_ad_hoc_visualization(
        source=body.source,
        payload=body.payload,
        max_rows=body.max_rows,
        user_id=current_user.id,
    )


@router.post("/visualizations/fields", response_model=VisualizationFieldsResponse)
@handle_catalog_exceptions()
def get_visualization_fields(
    body: VisualizationFieldsRequest,
    current_user=Depends(get_current_active_user),
    service: CatalogService = Depends(get_catalog_service),
):
    """Return the Graphic Walker field schema for a viz source descriptor."""
    return service.get_visualization_fields(body.source, user_id=current_user.id)


@router.get("/tables/{table_id}/visualizations", response_model=list[VisualizationOut])
@handle_catalog_exceptions()
def list_visualizations_for_table(
    table_id: int,
    current_user=Depends(get_current_active_user),
    service: CatalogService = Depends(get_catalog_service),
):
    """Filtered listing — viz that reference this table."""
    return service.list_visualizations_for_table(table_id, user_id=current_user.id)


# Catalog Notebooks


@router.get("/notebooks", response_model=list[NotebookSummaryOut])
@handle_catalog_exceptions()
def list_notebooks(
    current_user=Depends(get_current_active_user),
    service: CatalogService = Depends(get_catalog_service),
):
    """List saved notebooks (lightweight — cells omitted), a remote catalog's after this install's."""
    local = service.list_notebooks(user_id=current_user.id)
    return table_sources.merged_rows(current_user.id, "/catalog/notebooks", local, NotebookSummaryOut)


@router.post("/notebooks", response_model=NotebookOut, status_code=201)
@handle_catalog_exceptions()
def create_notebook(
    body: NotebookCreate,
    current_user=Depends(get_current_active_user),
    service: CatalogService = Depends(get_catalog_service),
):
    """Create a saved notebook with an ordered list of mixed cells."""
    return service.create_notebook(body, user_id=current_user.id)


@router.get("/notebooks/{notebook_id}", response_model=NotebookOut)
@handle_catalog_exceptions()
def get_notebook(
    notebook_id: int,
    current_user=Depends(get_current_active_user),
    service: CatalogService = Depends(get_catalog_service),
):
    return service.get_notebook(notebook_id, user_id=current_user.id)


@router.put("/notebooks/{notebook_id}", response_model=NotebookOut)
@handle_catalog_exceptions()
def update_notebook(
    notebook_id: int,
    body: NotebookUpdate,
    current_user=Depends(get_current_active_user),
    service: CatalogService = Depends(get_catalog_service),
):
    """Full-document save of a notebook's cells / metadata."""
    return service.update_notebook(notebook_id, body, user_id=current_user.id)


@router.delete("/notebooks/{notebook_id}", status_code=204)
@handle_catalog_exceptions()
def delete_notebook(
    notebook_id: int,
    current_user=Depends(get_current_active_user),
    service: CatalogService = Depends(get_catalog_service),
):
    service.delete_notebook(notebook_id, user_id=current_user.id)


# Catalog Dashboards


@router.get("/dashboards", response_model=list[DashboardOut])
@handle_catalog_exceptions()
def list_dashboards(
    current_user=Depends(get_current_active_user),
    service: CatalogService = Depends(get_catalog_service),
):
    """Return every saved dashboard, a remote catalog's after this install's; an image tile's ``data_url`` is empty
    here, ``GET /dashboards/{id}`` carries it."""
    local = service.list_dashboards(user_id=current_user.id)
    return table_sources.merged_rows(current_user.id, "/catalog/dashboards", local, DashboardOut)


@router.post("/dashboards", response_model=DashboardOut, status_code=201)
@handle_catalog_exceptions()
def create_dashboard(
    body: DashboardCreate,
    current_user=Depends(get_current_active_user),
    service: CatalogService = Depends(get_catalog_service),
):
    """Create a new dashboard. The layout may be empty; tiles can be added later."""
    return service.create_dashboard(body, user_id=current_user.id)


@router.get("/dashboards/{dashboard_id}", response_model=DashboardOut)
@handle_catalog_exceptions()
def get_dashboard(
    dashboard_id: int,
    current_user=Depends(get_current_active_user),
    service: CatalogService = Depends(get_catalog_service),
):
    return service.get_dashboard(dashboard_id, user_id=current_user.id)


@router.put("/dashboards/{dashboard_id}", response_model=DashboardOut)
@handle_catalog_exceptions()
def update_dashboard(
    dashboard_id: int,
    body: DashboardUpdate,
    current_user=Depends(get_current_active_user),
    service: CatalogService = Depends(get_catalog_service),
):
    return service.update_dashboard(dashboard_id, body, user_id=current_user.id)


@router.delete("/dashboards/{dashboard_id}", status_code=204)
@handle_catalog_exceptions()
def delete_dashboard(
    dashboard_id: int,
    current_user=Depends(get_current_active_user),
    service: CatalogService = Depends(get_catalog_service),
):
    service.delete_dashboard(dashboard_id, user_id=current_user.id)


@router.post("/dashboards/{dashboard_id}/prune_charts", response_model=DashboardChartPruneOut)
@handle_catalog_exceptions()
def prune_dashboard_charts(
    dashboard_id: int,
    current_user=Depends(get_current_active_user),
    service: CatalogService = Depends(get_catalog_service),
):
    """Remove the dashboard's own charts that its saved layout no longer uses."""
    return service.prune_dashboard_charts(dashboard_id, user_id=current_user.id)


# Virtual Flow Tables


@router.post("/virtual-tables", response_model=CatalogTableOut, status_code=201)
@handle_catalog_exceptions(FlowNotFoundError="Producer flow not found")
def create_virtual_flow_table(
    body: VirtualFlowTableCreate,
    current_user=Depends(get_current_active_user),
    service: CatalogService = Depends(get_catalog_service),
):
    """Create a virtual flow table (non-materialized catalog entry)."""
    table_out = service.create_virtual_flow_table(
        name=body.name,
        owner_id=current_user.id,
        producer_registration_id=body.producer_registration_id,
        namespace_id=body.namespace_id,
        description=body.description,
    )

    flow_reg = service.repo.get_flow(body.producer_registration_id)
    blockers = CatalogService._compute_laziness_blockers(flow_reg.flow_path if flow_reg else None)
    if blockers:
        table_out.laziness_blockers = blockers

    return table_out


@router.put("/virtual-tables/{table_id}", response_model=CatalogTableOut)
@handle_catalog_exceptions(TableNotFoundError="Virtual table not found", FlowNotFoundError="Producer flow not found")
def update_virtual_flow_table(
    table_id: int,
    body: VirtualFlowTableUpdate,
    current_user=Depends(get_current_active_user),
    service: CatalogService = Depends(get_catalog_service),
):
    """Update a virtual flow table's metadata or producer."""
    return service.update_virtual_flow_table(
        table_id=table_id,
        name=body.name,
        description=body.description,
        namespace_id=body.namespace_id,
        producer_registration_id=body.producer_registration_id,
    )


@router.post("/virtual-tables/{table_id}/resolve", response_model=CatalogTablePreview)
@handle_catalog_exceptions(TableNotFoundError="Virtual table not found", FlowNotFoundError="Producer flow not found")
def resolve_virtual_flow_table(
    table_id: int,
    limit: int = Query(100, ge=1, le=10000),
    current_user=Depends(get_current_active_user),
    service: CatalogService = Depends(get_catalog_service),
) -> CatalogTablePreview:
    """Resolve a virtual flow table and return a preview of the result."""
    return service.resolve_virtual_flow_table_preview(table_id, limit, user_id=current_user.id)


# Query-based Virtual Tables


@router.post("/query-virtual-tables", response_model=CatalogTableOut, status_code=201)
@handle_catalog_exceptions()
def create_query_virtual_table(
    body: QueryVirtualTableCreate,
    current_user=Depends(get_current_active_user),
    service: CatalogService = Depends(get_catalog_service),
):
    """Create a query-based virtual table from a SQL expression."""
    return service.create_query_virtual_table(
        name=body.name,
        owner_id=current_user.id,
        sql_query=body.sql_query,
        namespace_id=body.namespace_id,
        description=body.description,
    )


@router.put("/query-virtual-tables/{table_id}", response_model=CatalogTableOut)
@handle_catalog_exceptions(TableNotFoundError="Query virtual table not found")
def update_query_virtual_table(
    table_id: int,
    body: QueryVirtualTableUpdate,
    current_user=Depends(get_current_active_user),
    service: CatalogService = Depends(get_catalog_service),
):
    """Update a query-based virtual table."""
    return service.update_query_virtual_table(
        table_id=table_id,
        name=body.name,
        description=body.description,
        namespace_id=body.namespace_id,
        sql_query=body.sql_query,
    )


# SQL Query


@router.post("/sql/execute", response_model=SqlQueryResult)
def execute_sql_query(
    body: SqlQueryRequest,
    current_user=Depends(get_current_active_user),
    service: CatalogService = Depends(get_catalog_service),
):
    """Execute a SQL query against Delta catalog tables."""
    return service.execute_sql_query(query=body.query, max_rows=body.max_rows, user_id=current_user.id)


@router.post("/sql/save-as-flow")
def save_query_as_flow(
    body: SaveQueryAsFlowRequest,
    current_user=Depends(get_current_active_user),
    service: CatalogService = Depends(get_catalog_service),
):
    """Save a SQL query as a registered flow with catalog_reader + sql_query nodes."""
    try:
        flow_id = service.save_sql_query_as_flow(
            query=body.query,
            name=body.name,
            owner_id=current_user.id,
            namespace_id=body.namespace_id,
            description=body.description,
            used_tables=body.used_tables,
        )
        return {"flow_id": flow_id}
    except NotAuthorizedError as e:
        raise HTTPException(403, str(e)) from None
    except Exception as e:
        raise HTTPException(500, str(e)) from e


# Dashboard / Stats


@router.get("/stats", response_model=CatalogStats)
def get_catalog_stats(
    current_user=Depends(get_current_active_user),
    service: CatalogService = Depends(get_catalog_service),
):
    return service.get_catalog_stats(user_id=current_user.id)


# Schedules


@router.get("/schedules", response_model=list[FlowScheduleOut])
def list_schedules(
    registration_id: int | None = None,
    current_user=Depends(get_user_or_internal_service),
    service: CatalogService = Depends(get_catalog_service),
):
    """List schedules, optionally filtered by flow registration. The list of every flow's schedules holds a remote
    catalog's too, after this install's (``table_sources.merged_rows``)."""
    local = service.list_schedules(registration_id=registration_id)
    if registration_id is not None:
        return local
    return table_sources.merged_rows(current_user.id, "/catalog/schedules", local, FlowScheduleOut)


@router.post("/schedules", response_model=FlowScheduleOut, status_code=201)
@handle_catalog_exceptions(TableNotFoundError="Trigger table not found")
def create_schedule(
    body: FlowScheduleCreate,
    current_user=Depends(get_current_active_user),
    service: CatalogService = Depends(get_catalog_service),
):
    return service.create_schedule(
        registration_id=body.registration_id,
        owner_id=current_user.id,
        schedule_type=body.schedule_type,
        interval_seconds=body.interval_seconds,
        cron_expression=body.cron_expression,
        cron_timezone=body.cron_timezone,
        trigger_table_id=body.trigger_table_id,
        trigger_table_ids=body.trigger_table_ids,
        enabled=body.enabled,
        name=body.name,
        description=body.description,
        backend=body.backend,
    )


@router.post("/schedules/validate-cron", response_model=CronValidationResult)
def validate_cron_schedule(
    body: CronValidationRequest,
    current_user=Depends(get_current_active_user),
):
    """Validate a cron expression (+ optional timezone) against the same croniter
    rules ``create_schedule`` enforces, returning a flag instead of raising so the
    schedule builder can gate its submit button on the backend's verdict — keeping
    croniter the single source of truth for cron validity (the UI preview uses a
    different parser, cronstrue, which accepts a slightly different grammar)."""
    try:
        validate_cron_expression(body.cron_expression)
        validate_cron_timezone(body.cron_timezone)
    except ValueError as exc:
        return CronValidationResult(valid=False, error=str(exc))
    return CronValidationResult(valid=True, error=None)


@router.get("/schedules/{schedule_id}", response_model=FlowScheduleOut)
@handle_catalog_exceptions()
def get_schedule(
    schedule_id: int,
    service: CatalogService = Depends(get_catalog_service),
):
    return service.get_schedule(schedule_id)


@router.put("/schedules/{schedule_id}", response_model=FlowScheduleOut)
@handle_catalog_exceptions()
def update_schedule(
    schedule_id: int,
    body: FlowScheduleUpdate,
    service: CatalogService = Depends(get_catalog_service),
):
    return service.update_schedule(
        schedule_id=schedule_id,
        enabled=body.enabled,
        interval_seconds=body.interval_seconds,
        cron_expression=body.cron_expression,
        cron_timezone=body.cron_timezone,
        name=body.name,
        description=body.description,
        backend=body.backend,
    )


@router.delete("/schedules/{schedule_id}", status_code=204)
@handle_catalog_exceptions()
def delete_schedule(
    schedule_id: int,
    service: CatalogService = Depends(get_catalog_service),
):
    service.delete_schedule(schedule_id)


@router.post("/flows/{flow_id}/run", response_model=FlowRunOut)
@handle_catalog_exceptions()
def run_flow_now(
    flow_id: int,
    current_user=Depends(get_current_active_user),
    service: CatalogService = Depends(get_catalog_service),
):
    """Trigger a registered flow immediately without needing a schedule."""
    return service.run_flow_now(registration_id=flow_id, user_id=current_user.id)


@router.post("/schedules/{schedule_id}/run-now", response_model=FlowRunOut)
@handle_catalog_exceptions()
def trigger_schedule_now(
    schedule_id: int,
    current_user=Depends(get_current_active_user),
    service: CatalogService = Depends(get_catalog_service),
):
    """Manually trigger a scheduled flow immediately."""
    return service.trigger_schedule_now(schedule_id=schedule_id, user_id=current_user.id)


# Active Runs


def _active_runs(service: CatalogService, user_id: int | None) -> list[ActiveFlowRun]:
    """The runs under way, this install's first, then a remote catalog's (``table_sources.merged_rows``).

    A run a remote catalog sent here is listed once, as the remote's row: this install's record of it carries the
    remote's run id as ``remote_run_id``, and only the remote's row names the flow and schedule it is a run of and
    has a Cancel that stops it (the catalog that sent it tells this install to stop). Run History keeps this install's
    record instead, whose log is here (``_all_runs``).
    """
    merged = table_sources.merged_rows(user_id, "/catalog/active-runs", service.list_active_runs(), ActiveFlowRun)
    theirs = {run.remote_run_id for run in merged if run.id < 0 and run.remote_run_id}
    return [run for run in merged if run.id < 0 or run.remote_run_id not in theirs]


@router.get("/active-runs", response_model=list[ActiveFlowRun])
def list_active_runs(
    current_user=Depends(get_current_active_user),
    service: CatalogService = Depends(get_catalog_service),
):
    """List all currently running flows, a remote catalog's after this install's (``_active_runs``)."""
    return _active_runs(service, current_user.id)


@router.post("/runs/{run_id}/cancel", status_code=204)
@handle_catalog_exceptions()
def cancel_run(
    run_id: int,
    current_user=Depends(get_current_active_user),
    service: CatalogService = Depends(get_catalog_service),
):
    """Cancel a running flow: its record reads cancelled, not failed. A run that already ended is left as it is."""
    service.cancel_run(run_id)


# Scheduler management


def _scheduler_status(db: Session) -> SchedulerStatusOut:
    """Resolve the scheduler lock row into a status, flagging a stale heartbeat as inactive."""
    import logging

    logger = logging.getLogger("flowfile.scheduler.status")

    lock = db.get(SchedulerLock, 1)
    if lock is None:
        logger.debug("No scheduler lock row found — reporting inactive")
        return SchedulerStatusOut(active=False)

    embedded = get_scheduler()
    is_embedded = embedded is not None and getattr(embedded, "_holder_id", None) == lock.holder_id

    # Detect stale heartbeat — scheduler may have died without releasing the lock
    active = True
    if lock.heartbeat_at is not None:
        heartbeat = lock.heartbeat_at
        if heartbeat.tzinfo is None:
            heartbeat = heartbeat.replace(tzinfo=UTC)
        elapsed = (datetime.now(UTC) - heartbeat).total_seconds()
        if elapsed > STALE_THRESHOLD:
            active = False
            logger.warning(
                "Scheduler heartbeat is STALE: last heartbeat %.1fs ago (threshold=%ds), "
                "holder_id=%s, heartbeat_at=%s — marking inactive",
                elapsed,
                STALE_THRESHOLD,
                lock.holder_id,
                lock.heartbeat_at,
            )
        else:
            logger.debug(
                "Scheduler heartbeat OK: %.1fs ago (threshold=%ds), holder_id=%s",
                elapsed,
                STALE_THRESHOLD,
                lock.holder_id,
            )
    else:
        logger.warning("Scheduler lock exists but heartbeat_at is None — holder_id=%s", lock.holder_id)

    logger.debug(
        "Scheduler status response: active=%s, holder_id=%s, is_embedded=%s, started_at=%s, heartbeat_at=%s",
        active,
        lock.holder_id,
        is_embedded,
        lock.started_at,
        lock.heartbeat_at,
    )

    return SchedulerStatusOut(
        active=active,
        holder_id=lock.holder_id,
        started_at=lock.started_at,
        heartbeat_at=lock.heartbeat_at,
        is_embedded=is_embedded,
    )


_stopped_by_hand = False


def _own_scheduler(db: Session, user_id: int) -> SchedulerStatusOut:
    """This install's scheduler; while it is not running, with where schedules made here run instead."""
    status = _scheduler_status(db)
    if not status.active:
        status.note = _schedules_note(user_id)
        status.stopped_by_hand = _stopped_by_hand
    return status


def _schedules_note(user_id: int) -> str | None:
    """The sentence of the server's extension (its ``schedules_note`` hook), ``None`` when it has none.

    The catalog's whole overview is answered with it, so a hook that fails is logged and costs the sentence only.
    """
    try:
        note = server_extension.call("schedules_note", user_id)
    except Exception:
        logger.warning("The server extension's schedules_note failed; it is left out", exc_info=True)
        return None
    return (note.strip() or None) if isinstance(note, str) else None


def _schedulers(db: Session, user_id: int) -> list[SchedulerStatusOut]:
    """This install's scheduler, then a remote catalog's, which fires that catalog's listed schedules
    (``table_sources.merged_rows``); each says whose it is once both are listed."""
    own = _own_scheduler(db, user_id)
    listed = table_sources.merged_rows(user_id, "/catalog/schedulers", [own], SchedulerStatusOut)
    if len(listed) > 1:
        own.place = table_sources.own_place()
    return listed


@router.get("/scheduler/status", response_model=SchedulerStatusOut)
def scheduler_status(
    db: Session = Depends(get_db),
    current_user=Depends(get_current_active_user),
):
    """Return the current scheduler lock status."""
    return _own_scheduler(db, current_user.id)


@router.get("/schedulers", response_model=list[SchedulerStatusOut])
def list_schedulers(db: Session = Depends(get_db), current_user=Depends(get_current_active_user)):
    """The schedulers that fire the listed schedules, this install's first (``_schedulers``)."""
    return _schedulers(db, current_user.id)


@router.get("/overview", response_model=CatalogOverview)
def get_catalog_overview(
    runs_limit: int = Query(25, ge=1, le=500),
    db: Session = Depends(get_db),
    current_user=Depends(get_current_active_user),
    service: CatalogService = Depends(get_catalog_service),
):
    """Everything the catalog screen loads on mount, in one round-trip.

    FastAPI caches ``get_db`` per request, so ``db`` is the session the service was
    built on: the whole screen costs one pooled connection instead of one per call.
    The individual endpoints stay for detail views, mutations and the poll loop. The tree is the one
    ``/namespaces/tree`` answers, a remote catalog's rows after the local ones, and so are the flows, schedules, active
    runs, the runs and the schedulers.
    """
    user_id = current_user.id
    schedulers = _schedulers(db, user_id)
    return CatalogOverview(
        stats=service.get_catalog_stats(user_id=user_id),
        tree=table_sources.merged_tree(user_id, service.get_namespace_tree(user_id=user_id)),
        flows=table_sources.merged_rows(user_id, "/catalog/flows", service.list_flows(user_id), FlowRegistrationOut),
        tables=service.list_tables(user_id=user_id),
        favorites=service.list_favorites(user_id=user_id),
        schedules=table_sources.merged_rows(user_id, "/catalog/schedules", service.list_schedules(), FlowScheduleOut),
        active_runs=_active_runs(service, user_id),
        runs=_all_runs(service, user_id, None, None, runs_limit, 0),
        scheduler=schedulers[0],
        schedulers=schedulers,
        default_namespace_id=service.get_default_namespace_id(),
    )


def _require_scheduler_admin(current_user=Depends(get_current_active_user)):
    """The scheduler runs every user's schedules, so where sharing is on only an admin starts or stops it."""
    return require_admin_when_shared(
        current_user, "Only an administrator can start or stop the scheduler on a shared server."
    )


@router.post("/scheduler/start", status_code=200)
async def scheduler_start(current_user=Depends(_require_scheduler_admin)):
    """Start the embedded scheduler. No-op if already running."""
    scheduler = get_scheduler()
    if scheduler is not None:
        return {"message": "Scheduler already running"}

    global _stopped_by_hand
    scheduler = FlowScheduler()
    await scheduler.start()
    set_scheduler(scheduler)
    _stopped_by_hand = False
    return {"message": "Scheduler started"}


@router.post("/scheduler/stop", status_code=200)
async def scheduler_stop(current_user=Depends(_require_scheduler_admin)):
    """Stop the embedded scheduler. No-op if not running."""
    scheduler = get_scheduler()
    if scheduler is None:
        return {"message": "Scheduler not running"}

    global _stopped_by_hand
    await scheduler.stop()
    set_scheduler(None)
    _stopped_by_hand = True
    return {"message": "Scheduler stopped"}
