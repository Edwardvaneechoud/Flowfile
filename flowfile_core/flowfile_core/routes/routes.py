"""
Main API router and endpoint definitions for the Flowfile application.

This module sets up the FastAPI router, defines all the API endpoints for interacting
with flows, nodes, files, and other core components of the application. It handles
the logic for creating, reading, updating, and deleting these resources.
"""

import asyncio
import dataclasses
import inspect
import json
import logging
import os
import re
from collections.abc import AsyncIterator, Callable, Iterator
from contextlib import aclosing, contextmanager
from pathlib import Path
from typing import Any, Literal
from uuid import uuid4

# External dependencies
import polars as pl
from fastapi import APIRouter, BackgroundTasks, Body, Depends, HTTPException, Query, Request, status
from fastapi.responses import FileResponse, JSONResponse, Response
from polars.exceptions import ColumnNotFoundError
from polars_expr_transformer.function_overview import get_all_expressions, get_expression_overview
from pydantic import BaseModel, Field, SecretStr, ValidationError
from sqlalchemy.orm import Session
from starlette.background import BackgroundTask

from flowfile_core import change_feed, events, flow_file_handler

# Core modules
from flowfile_core.auth import sharing
from flowfile_core.auth.jwt import get_current_active_user
from flowfile_core.catalog import CatalogService, SQLAlchemyCatalogRepository, table_sources
from flowfile_core.catalog.access import AccessResolver
from flowfile_core.catalog.exceptions import (
    FlowExistsError,
    FlowNotFoundError,
    KeptElsewhereError,
    NamespaceNotFoundError,
    NotAuthorizedError,
)
from flowfile_core.catalog.services import external_catalogs
from flowfile_core.configs import logger
from flowfile_core.configs.node_store import check_if_has_default_setting, nodes_list
from flowfile_core.configs.settings import FLOWFILE_COMPUTE_PROTOCOL, is_electron_mode, is_server_mode
from flowfile_core.database.connection import get_db, get_db_context

# File handling
from flowfile_core.fileExplorer import workspace
from flowfile_core.fileExplorer.funcs import (
    FileInfo,
    SecureFileExplorer,
    get_files_from_directory,
    resolve_managed_flow_path,
    validate_path_under_cwd,
)
from flowfile_core.flowfile.analytics import node_viz
from flowfile_core.flowfile.analytics.analytics_processor import AnalyticsProcessor
from flowfile_core.flowfile.artifacts import merge_declared_artifacts
from flowfile_core.flowfile.catalog_helpers import (
    FlowNameNamespaceCollision,
    FlowPathNamespaceCollision,
    auto_register_flow,
    filed_outside_scratch_schemas,
    find_registration_by_name,
    find_registration_by_path,
    find_registration_by_registration_id,
    namespace_exists,
    register_flow_in_namespace,
    require_flow_save_permitted,
    require_registered_flows_manageable,
    resolve_display_name,
    resolve_display_names,
    resolve_source_registration_id,
    sync_api_compatibility,
)
from flowfile_core.flowfile.code_generator.code_generator import (
    UnsupportedNodeError,
    export_flow_to_flowframe,
    export_flow_to_polars,
)
from flowfile_core.flowfile.code_generator.project_exporter import (
    export_flow_to_project,
    project_to_zip_bytes,
)
from flowfile_core.flowfile.database_connection_manager.db_connections import (
    DatabaseConnectionError,
    delete_database_connection,
    get_all_database_connections_interface,
    get_database_connection,
    get_local_database_connection,
    is_snowflake,
    snowflake_unavailable_message,
    store_database_connection,
    update_database_connection,
)
from flowfile_core.flowfile.execution import registry as compute_registry
from flowfile_core.flowfile.execution.context import current_context
from flowfile_core.flowfile.execution.errors import RESULT_GONE, ComputeUnavailable, VersionMismatch
from flowfile_core.flowfile.execution.payloads import FileWritePayload, RestApiReadPayload, op_payload
from flowfile_core.flowfile.execution.protocol import OperationKind
from flowfile_core.flowfile.extensions import (
    get_formula_chain_check,
    get_formula_chain_instant_result,
    get_instant_func_results,
)
from flowfile_core.flowfile.flow_data_engine.bounded import head_rows
from flowfile_core.flowfile.flow_data_engine.column_stats import ColumnStatsUnavailable
from flowfile_core.flowfile.flow_data_engine.flow_data_engine import FlowDataEngine
from flowfile_core.flowfile.flow_data_engine.flow_file_column.utils import cast_str_to_polars_type
from flowfile_core.flowfile.flow_data_engine.map_rows import MAP_ROW_LIMIT, MAX_MAP_ROWS, MapRowsUnavailable
from flowfile_core.flowfile.flow_data_engine.subprocess_operations.subprocess_operations import (
    ExternalRestApiFetcher,
)
from flowfile_core.flowfile.flow_graph import GraphTransaction, add_connection, delete_connection, insert_node_on_edge
from flowfile_core.flowfile.flow_node.models import recover_error_class
from flowfile_core.flowfile.flow_node.multi_output import DEFAULT_OUTPUT_HANDLE
from flowfile_core.flowfile.settings_validation import FlowSettingsValidation, validate_flow_settings
from flowfile_core.flowfile.share import build_share_link
from flowfile_core.flowfile.sources.external_sources.rest_api_source import (
    build_rest_api_worker_settings,
    infer_schema_from_sample,
    resolve_auth_secret_encrypted,
)
from flowfile_core.flowfile.sources.external_sources.sql_source.sql_source import (
    connection_uri,
    create_sql_source_from_db_settings,
    list_db_databases,
    list_db_schemas,
    list_db_tables,
)
from flowfile_core.flowfile.user_defined.registry import registry as user_defined_registry
from flowfile_core.hub_client.exchange_store import store_for_run
from flowfile_core.hub_client.report import build_run_report, hub_flow_uuid, hub_target, post_run_report
from flowfile_core.notebook.gate import require_kernel_sessions
from flowfile_core.notebook.kernel_runner import close_flow_sessions, lineage_commits
from flowfile_core.notebook.push import NotebookPushRequest, needs_confirmation, node_id_ceiling, plan_push
from flowfile_core.notebook.render import code_fingerprint
from flowfile_core.routes._connection_sharing import (
    authorize_connection_mutation,
    changed_target_fields,
    require_credentials_on_target_change,
)
from flowfile_core.run_lock import get_flow_run_lock
from flowfile_core.schemas import input_schema, output_model, schemas, transform_schema
from flowfile_core.schemas.analysis_schemas import graphic_walker_schemas as gs_schemas
from flowfile_core.schemas.catalog_schema import VisualizationComputeResponse, VisualizationFieldsResponse
from flowfile_core.schemas.flow_description import clean_flow_description
from flowfile_core.schemas.history_schema import HistoryActionType, HistoryState, OperationResponse, UndoRedoResult
from flowfile_core.secret_manager import credential_sources
from flowfile_core.secret_manager.secret_manager import decrypt_secret
from flowfile_core.utils import excel_file_manager
from flowfile_core.utils.fileManager import create_dir
from flowfile_core.utils.utils import camel_case_to_snake_case
from shared.db_dialects import KNOWN_DIALECT_NAMES, DialectInfo, dialect_catalog, get_dialect_or_generic, read_sql
from shared.documents import UnreadableDocument
from shared.rest_api.fetch import RestApiRequestError, first_request
from shared.snowflake_auth import AUTH_METHODS, AUTH_OAUTH, SnowflakeAuthError, normalize_account
from shared.storage_config import registered_flow_path, require_flow_in_storage, storage


@contextmanager
def _editor_call_for(user_id: int) -> Iterator[None]:
    """The block of an editor call made for ``user_id``: a schema prediction, a preview, its statistics or export, an
    edit, a cancel or a close.

    On a server joined with keys of its own, each call to a server of the hub inside it carries the token minted with
    that person's own sign-in through the hub (``acting_for``), as their runs do. A call refused because
    they have no such sign-in answers 403 with the sentence that says to sign in through the hub again, never a 500;
    a prediction the server refused shows that sentence as the node's ``prediction_warning``. Elsewhere nothing reads
    the person, and the block changes nothing.
    """
    with compute_registry.acting_for(user_id):
        try:
            yield
        except Exception as e:
            sentence = compute_registry.refusal(e)
            if sentence is None:
                raise
            raise HTTPException(403, sentence) from None


async def editor_call(current_user=Depends(get_current_active_user)) -> AsyncIterator[None]:
    """The dependency that makes a route an editor call of the person signed in (``_editor_call_for``).

    Every route of ``router`` has it; a route elsewhere that edits an open flow names it itself. Async, so the person
    is set in the request's own context, which a sync route's thread copies.
    """
    with _editor_call_for(current_user.id):
        yield


router = APIRouter(dependencies=[Depends(editor_call)])

_MANAGED_FLOW_STEM_DISALLOWED_RE = re.compile(r"[^A-Za-z0-9_-]+")
"""Characters a managed flow filename may not hold (``resolve_managed_flow_path``'s allowlist), slugged to ``_``."""


def get_flow_or_404(flow_id: int | None, current_user, detail: str = "could not find the flow"):
    """Return the in-memory flow when it is open in ``current_user``'s session, else 404.

    Every logged-in route that addresses a flow by id resolves it here. A flow id is not a
    secret (it is stored in the flow's file), so an unscoped lookup would let any user read
    or edit another user's open flow. Another user's flow answers exactly like a missing one.
    """
    flow = flow_file_handler.get_flow(flow_id, current_user.id)
    if flow is None:
        raise HTTPException(404, detail)
    return flow


@contextmanager
def edit_flow(
    flow,
    description: str,
    action_type: HistoryActionType = HistoryActionType.BATCH,
    node_id: int | None = None,
    record: bool = True,
) -> Iterator[GraphTransaction]:
    """One editor mutation: a flow transaction (lock, atomic rollback, <=1 undo step) on an idle flow."""
    with flow.transaction(description, action_type, node_id=node_id, record=record) as txn:
        if flow.flow_settings.is_running:
            raise HTTPException(422, "Flow is running")
        yield txn


def get_node_model(setting_name_ref: str):
    """(Internal) Retrieves a node's Pydantic model from the input_schema module by its name."""
    logger.info("Getting node model for: " + setting_name_ref)
    for ref_name, ref in inspect.getmodule(input_schema).__dict__.items():
        if ref_name.lower() == setting_name_ref:
            return ref
    logger.error(f"Could not find node model for: {setting_name_ref}")
    return None


@router.get("/files/files_in_local_directory/", response_model=list[FileInfo], tags=["file manager"])
async def get_local_files(directory: str, current_user=Depends(get_current_active_user)) -> list[FileInfo]:
    """Retrieves a list of files from a specified local directory.

    Args:
        directory: The absolute path of the directory to scan.

    Returns:
        A list of `FileInfo` objects for each item in the directory.

    Raises:
        HTTPException: 404 if the directory does not exist.
        HTTPException: 403 if access is denied (path outside sandbox).
    """
    if is_server_mode():
        try:
            return workspace.explorer_for(directory, current_user.id, None).list_contents()
        except PermissionError as err:
            raise HTTPException(403, str(err)) from None
        except FileNotFoundError:
            raise HTTPException(404, "Directory does not exist") from None
    explorer = SecureFileExplorer(start_path=storage.user_data_directory, sandbox_root=storage.user_data_directory)
    validated_path = explorer.get_absolute_path(directory)
    if validated_path is None:
        raise HTTPException(403, "Access denied or directory does not exist")
    if not validated_path.exists() or not validated_path.is_dir():
        raise HTTPException(404, "Directory does not exist")
    files = get_files_from_directory(str(validated_path), sandbox_root=storage.user_data_directory)
    if files is None:
        raise HTTPException(403, "Access denied or directory does not exist")
    return files


@router.get("/files/default_path/", response_model=str, tags=["file manager"])
async def get_default_path(current_user=Depends(get_current_active_user)) -> str:
    """Returns the default starting path for the file browser: the person's workspace on a server, else the user
    data directory."""
    return str(workspace.default_folder(current_user.id if current_user else None))


@router.get("/files/download", tags=["file manager"])
def download_file(path: str, current_user=Depends(get_current_active_user)) -> FileResponse:
    """A file of a folder the file browser shows the person on a server, as a download. A 403 for a path outside
    those folders or any path off a server, a 400 for a folder, a 404 when it is gone."""
    if not is_server_mode():
        raise HTTPException(403, "Files are downloaded here on a server only.")
    place = workspace.file_folder(path, current_user.id if current_user else None)
    if place is None:
        raise HTTPException(403, workspace.browse_refusal(path))
    if os.path.isdir(place):
        raise HTTPException(400, "A folder cannot be downloaded")
    if not os.path.isfile(place):
        raise HTTPException(404, "File not found")
    return FileResponse(place, filename=os.path.basename(place))


class DeletedPath(BaseModel):
    path: str
    items: int


@router.delete("/files/delete", response_model=DeletedPath, tags=["file manager"])
def delete_path(path: str, dry_run: bool = False, current_user=Depends(get_current_active_user)) -> DeletedPath:
    """Delete a file, or a folder with everything in it, from the person's workspace, the shared folder or the
    uploads and outputs folders on a server (``workspace.delete_place``). ``items`` is how many files and folders
    went with it; with ``dry_run`` that is only counted. A 403 for a top folder, a path outside those places, the
    file of a registered flow the person may not manage (or a folder that holds one) or any path off a server, a 404
    when nothing is there."""
    if not is_server_mode():
        raise HTTPException(403, "Files are deleted here on a server only.")
    try:
        real, link = workspace.deletable(path, current_user.id if current_user else None)
        if not link:
            require_registered_flows_manageable(real, current_user, "delete another person's registered flow")
        items = workspace.delete_place(real, link, dry_run=dry_run)
    except workspace.NotYours as err:
        raise HTTPException(403, err.shown) from None
    except NotAuthorizedError as err:
        raise HTTPException(403, str(err)) from None
    except FileNotFoundError:
        raise HTTPException(404, "File not found") from None
    except PermissionError:
        raise HTTPException(403, "No permission to delete this here") from None
    return DeletedPath(path=real, items=items)


class BrowseRoot(BaseModel):
    name: str
    path: str


@router.get("/files/roots", response_model=list[BrowseRoot], tags=["file manager"])
async def get_browse_roots(current_user=Depends(get_current_active_user)) -> list[BrowseRoot]:
    """The file browser's top folders (``workspace.browse_roots``): on a server the person's ``Workspace``, the
    ``Shared`` folder where the server has one, and the flow folders it does not hold; else none."""
    return [
        BrowseRoot(name=root.name, path=str(root.path))
        for root in workspace.browse_roots(current_user.id if current_user else None)
    ]


@router.get("/files/catalog_flows_directory/", response_model=str, tags=["file manager"])
async def get_catalog_flows_directory() -> str:
    """Returns the managed flows directory used for catalog-tab saves.

    On local this resolves to ``~/.flowfile/flows``; in Docker mode to
    ``/data/user/flows``.  The frontend uses this to build the target path
    for flows saved via the Catalog tab, so they always land in the managed
    location regardless of where the file browser was last navigated.
    """
    return str(storage.flows_directory)


@router.get("/files/directory_contents/", response_model=list[FileInfo], tags=["file manager"])
async def get_directory_contents(
    directory: str,
    file_types: list[str] = None,
    include_hidden: bool = False,
    current_user=Depends(get_current_active_user),
) -> list[FileInfo]:
    """Gets the contents of a directory path.

    Args:
        directory: The absolute path to the directory.
        file_types: An optional list of file extensions to filter by.
        include_hidden: If True, includes hidden files and directories.

    Returns:
        A list of `FileInfo` objects representing the directory's contents.
    """

    sandbox_root = None if is_electron_mode() else storage.user_data_directory
    try:
        directory_explorer = workspace.explorer_for(directory, current_user.id, sandbox_root)
        return directory_explorer.list_contents(show_hidden=include_hidden, file_types=file_types)
    except workspace.NotYours as err:
        raise HTTPException(403, str(err)) from None
    except PermissionError:
        raise HTTPException(403, "Access denied: path is outside the allowed directory") from None
    except Exception as e:
        logger.error(e)
        raise HTTPException(404, "Could not access the directory") from e


@router.post("/files/create_directory", response_model=bool, tags=["file manager"])
def create_directory(new_directory: input_schema.NewDirectory, current_user=Depends(get_current_active_user)) -> bool:
    """Creates the folder `dir_name` inside `source_path`, for the file browser's New folder.

    Args:
        new_directory: An `input_schema.NewDirectory` object with the path and name.

    Returns:
        `True` once the folder exists. A name already taken is a 409, a missing parent folder a 404, a target
        outside the allowed roots or one the server may not write a 403, and a name that is not one folder
        name a 400.
    """
    result, error = create_dir(new_directory, current_user.id if current_user else None)
    if result:
        return True
    if isinstance(error, HTTPException):
        raise error
    if isinstance(error, FileExistsError):
        raise HTTPException(409, f'"{new_directory.dir_name}" already exists in this folder') from error
    if isinstance(error, FileNotFoundError):
        raise HTTPException(404, "The folder to create it in does not exist") from error
    if isinstance(error, PermissionError):
        raise HTTPException(403, "No permission to create a folder here") from error
    logger.error(f"Could not create folder {new_directory.dir_name!r}: {error}")
    raise HTTPException(400, "Could not create the folder") from error


@router.post("/flow/register/", tags=["editor"])
def register_flow(flow_data: schemas.FlowSettings, current_user=Depends(get_current_active_user)) -> int:
    """Registers a new flow session with the application for the current user.

    The settings ``/flow_settings`` keeps server-owned start from their defaults here, whatever was posted; only the
    name, description, path and save location are taken (the paths checked on a server).

    Args:
        flow_data: The `FlowSettings` for the new flow.

    Returns:
        The ID of the newly registered flow.
    """
    user_id = current_user.id if current_user else None
    if flow_data.description is not None:
        try:
            flow_data = flow_data.model_copy(update={"description": clean_flow_description(flow_data.description)})
        except ValueError as e:
            raise HTTPException(422, str(e)) from None
    fields = schemas.FlowSettings.model_fields
    flow_data = flow_data.model_copy(
        update={
            name: fields[name].get_default(call_default_factory=True)
            for name in _SERVER_OWNED_FLOW_SETTINGS
            if name not in ("name", "description", "path", "save_location")
        }
    )
    if is_server_mode():
        for path in {flow_data.path, flow_data.save_location} - {None, ""}:
            workspace.checked_flow_path(path, user_id)
    try:
        return flow_file_handler.register_flow(flow_data, user_id=user_id).flow_id
    except ValueError as e:
        raise HTTPException(409, str(e)) from e


@router.get("/active_flowfile_sessions/", response_model=list[schemas.FlowSettingsResponse])
async def get_active_flow_file_sessions(
    current_user=Depends(get_current_active_user),
) -> list[schemas.FlowSettingsResponse]:
    """Retrieves a list of all currently active flow sessions for the current user."""
    user_id = current_user.id if current_user else None
    sessions = [
        flow_file_handler.get_flow_info_with_runtime(flf.flow_id) for flf in flow_file_handler.get_user_flows(user_id)
    ]
    return _with_display_names(sessions)


class RunStartedResponse(JSONResponse):
    """The answer to a run request whose slot ``try_claim_run`` already holds.

    Starlette runs a response's background task only once the body has gone out, so a failure while
    sending (a middleware raising, the connection torn down mid-write) would drop the queued run and
    leave ``is_running`` set until core restarts. Here the run goes ahead whatever became of the
    answer: the slot is the run's to release, and the feed's ``run_started`` has already announced it.
    """

    async def __call__(self, scope, receive, send) -> None:
        background, self.background = self.background, None
        try:
            await super().__call__(scope, receive, send)
        finally:
            if background is not None:
                await background()


@router.post("/node/trigger_fetch_data", tags=["editor"])
async def trigger_fetch_node_data(
    flow_id: int,
    node_id: int,
    background_tasks: BackgroundTasks,
    performance_mode: bool = False,
    current_user=Depends(get_current_active_user),
):
    """Fetches and refreshes the data for a specific node.

    ``performance_mode=true`` builds the node's query plan without storing its
    result — enough for the Explore Data drawer, which charts through the worker
    and never reads the example rows the default (preview) path materialises.
    """
    flow = get_flow_or_404(flow_id, current_user)
    lock = get_flow_run_lock(flow_id)
    async with lock:
        try:
            flow.validate_if_node_can_be_fetched(node_id)
        except Exception as e:
            raise HTTPException(422, str(e)) from e
        # Claimed before the answer, like `_start_run`; the fetch releases the slot on every exit.
        if not await asyncio.to_thread(flow.try_claim_run):
            raise HTTPException(422, "Flow is already running")
        background_tasks.add_task(
            _fetch_for,
            current_user.id,
            flow,
            node_id,
            performance_mode=performance_mode,
            reset_cache=not performance_mode,
            claimed=True,
        )
    return RunStartedResponse(
        content={"message": "Data started", "flow_id": flow_id, "node_id": node_id}, status_code=status.HTTP_200_OK
    )


def _fetch_for(user_id: int, flow, node_id: int, **kwargs) -> None:
    """``flow.trigger_fetch_node`` for ``user_id``: on a server joined with keys of its own, a server of the hub takes
    that person's run token (``acting_for``). The fetch takes the hub's exchange store as a run does
    (``store_for_run``)."""
    try:
        flow.hub_exchange_store = store_for_run(flow, user_id)
    except BaseException:
        flow.hub_exchange_store = None
        flow.release_run()
        raise
    try:
        with compute_registry.acting_for(user_id):
            flow.trigger_fetch_node(node_id, **kwargs)
    finally:
        flow.hub_exchange_store = None


def _with_display_name(settings: schemas.FlowSettingsResponse) -> schemas.FlowSettingsResponse:
    """Overlay the catalog display name onto a single flow's settings.

    Every route handing ``FlowSettingsResponse`` to the UI goes through here (or its
    batch sibling) so the tab pill, the save dialog and the session list can never
    disagree about what a flow is called.
    """
    settings.display_name = resolve_display_name(settings.path or settings.save_location)
    return settings


def _with_display_names(
    sessions: list[schemas.FlowSettingsResponse],
) -> list[schemas.FlowSettingsResponse]:
    """Batch variant of :func:`_with_display_name` — one query for the whole listing."""
    names = resolve_display_names(s.path or s.save_location for s in sessions)
    for s in sessions:
        s.display_name = names.get(s.path or s.save_location)
    return sessions


def _resolve_catalog_save_path(flow_id: int, safe_stem: str, own_registration) -> str:
    """Where a catalog save writes: an existing registration's file, else a fresh managed path.

    Re-saving under the name a flow already carries has to overwrite in place. Deriving
    ``{flow_id}_{stem}.yaml`` again would point at a different file, because Save-As mints
    a fresh flow_id, and the write would then collide with the flow's own registration.
    """
    if own_registration is not None:
        return validate_path_under_cwd(own_registration.flow_path)
    return resolve_managed_flow_path(f"{int(flow_id)}_{safe_stem}.yaml")


def _is_scratch_flow_path(flow_path: str) -> bool:
    """Whether ``flow_path`` is a throwaway flow (quick-create / python editor)."""
    return storage.is_scratch_flow_path(flow_path)


def _discard_relocated_scratch_file(previous_path: str | None, new_path: str) -> None:
    """Delete the file a Save-As moved away from, but only for scratch flows.

    Saving a real catalog flow under a new name is a copy, so its original file and
    registration must survive. A scratch file is not worth keeping, but its
    auto-created registration is: it stays behind reporting ``file_exists=False``,
    which is how stale references to the old path are recognised. A scratch file
    whose registration was moved into a schema of its own is a filed flow's file
    and is kept.
    """
    if not previous_path or previous_path == new_path or not _is_scratch_flow_path(previous_path):
        return
    if filed_outside_scratch_schemas(previous_path):
        return
    try:
        os.unlink(previous_path)
    except OSError:
        logger.info(f"Could not unlink old scratch flow file {previous_path}", exc_info=True)


def _resolve_run_identity(flow) -> tuple[int | None, str, str | None, str | None]:
    """Return ``(registration_id, display_name, flow_path, flow_uuid)`` for run-tracking.

    Prefers the catalog registration's user-typed ``name`` over
    ``flow.flow_settings.name``, which after a save is the file stem
    (``9_house_price`` for ``9_house_price.yaml``) — that prefix is a filename
    collision-avoidance trick that should never reach the run-history UI.
    ``flow_uuid`` is read from the same registration, for the report to the hub.
    """
    fallback_name = getattr(flow.flow_settings, "name", None) or getattr(flow, "__name__", "unknown")
    flow_path = flow.flow_settings.path or flow.flow_settings.save_location
    reg_id = getattr(flow.flow_settings, "source_registration_id", None)
    display_name = fallback_name
    flow_uuid = None
    if reg_id is not None:
        with get_db_context() as db:
            reg = SQLAlchemyCatalogRepository(db).get_flow(reg_id)
            if reg is not None:
                flow_uuid = reg.flow_uuid
                if reg.name:
                    display_name = reg.name
    return reg_id, display_name, flow_path, flow_uuid


def _kept_in_remote_catalog(flow) -> bool:
    """Whether ``flow`` is a working copy of a flow a remote catalog keeps, on an install whose own catalog is not
    offered: its runs are that catalog's flow's, so a run registers nothing here."""
    came_from_elsewhere = getattr(flow.flow_settings, "hub_origin", None) is not None
    return came_from_elsewhere and not table_sources.local_catalog_offered()


def _open_run_record(flow, user_id: int | None, node_ids: set[int] | None) -> tuple:
    """The pre-work of a tracked run: registration, the snapshot and the run record (phase 1)."""
    # Before execution, so kernel nodes (e.g. publish_global) can reference the registration.
    resolve_source_registration_id(flow)
    # A first run registers any unregistered flow, also one whose registration was deleted.
    unregistered = user_id is not None and getattr(flow.flow_settings, "source_registration_id", None) is None
    if unregistered and not _kept_in_remote_catalog(flow):
        reg_path = flow.flow_settings.path or flow.flow_settings.save_location
        if reg_path:
            try:
                # Never rewrite an opened file: a run must not commit unsaved canvas edits to disk.
                if not os.path.exists(reg_path):
                    flow.save_flow(flow_path=reg_path)
                auto_register_flow(reg_path, flow.flow_settings.name, user_id)
                resolve_source_registration_id(flow)
            except Exception:
                logger.info("First-run catalog registration failed (non-critical)", exc_info=True)
    reg_id, flow_name, flow_path, flow_uuid = _resolve_run_identity(flow)
    logger.debug(f"source_registration_id for flow '{flow_name}': {reg_id}")

    run_id = None
    try:
        snapshot_yaml = None
        try:
            snapshot_data = flow.get_flowfile_data()
            snapshot_yaml = snapshot_data.model_dump_json()
        except Exception as snap_err:
            logger.warning(f"Flow '{flow_name}': snapshot serialization failed: {snap_err}")

        with get_db_context() as db:
            service = CatalogService(SQLAlchemyCatalogRepository(db))
            db_run = service.start_run(
                registration_id=reg_id,
                flow_name=flow_name,
                flow_path=flow_path,
                user_id=user_id if user_id is not None else 0,
                number_of_nodes=len(node_ids) if node_ids is not None else len(flow.nodes),
                run_type="in_designer_run",
                flow_snapshot=snapshot_yaml,
            )
            run_id = db_run.id
            logger.info(f"Flow '{flow_name}' run started: run_id={run_id}")
    except Exception as exc:
        logger.error(f"Failed to create run record for flow '{flow_name}': {exc}", exc_info=True)
    return reg_id, flow_name, flow_path, flow_uuid, run_id, snapshot_yaml


def _run_and_track(flow, user_id: int | None, node_ids: set[int] | None = None):
    """Run a flow (only ``node_ids`` when given) and persist the run record to the database.

    Uses a two-phase pattern:
    1. Create a run record BEFORE execution (makes run visible as "active")
    2. Update the record AFTER execution with results

    This runs in a BackgroundTask on a run slot ``_start_run`` already claimed: the slot is released
    here when the pre-work fails, by ``run_graph`` otherwise. If DB persistence fails, the run still
    completed but won't appear in the run history. Failures are logged at ERROR level so they're
    visible in logs.

    A run whose record was written is then reported to the hub ``hub_target`` names, if any: on a server joined
    with keys of its own, the hub the user signed in through, with their delegated access token; elsewhere the user's
    hub session for a flow that came from that hub. A run of a flow with no registration is not reported.

    On a machine signed in to a hub the run takes the exchange store the hub sets, asked once before the run with the
    user's hub session and only for a flow with a node set to another backend than the run's or a step on a hub
    connection or secret, the cases a store changes (``store_for_run``), and holds it until the run ends. The run is
    the user's (``acting_for``), so each call to a server of the hub carries the run token minted with
    that user's own sign-in through the hub.
    """
    try:
        reg_id, flow_name, flow_path, flow_uuid, run_id, snapshot_yaml = _open_run_record(flow, user_id, node_ids)
        # A lineage run that writes nothing only looks at rows: change-feed cursors and Kafka offsets stay put.
        commit_sources = node_ids is None or lineage_commits(flow, node_ids)
        flow.hub_exchange_store = store_for_run(flow, user_id)
    except BaseException:
        flow.hub_exchange_store = None
        flow.release_run()
        raise

    try:
        with compute_registry.acting_for(user_id):
            run_info = flow.run_graph(node_ids=node_ids, commit_sources=commit_sources, claimed=True)
    finally:
        flow.hub_exchange_store = None
    if run_info is None:
        logger.error(f"Flow '{flow_name}' returned no run_info - run tracking skipped")
        return

    core_run_id = None
    try:
        node_results = None
        try:
            node_results = json.dumps(
                [nr.model_dump(mode="json") for nr in (run_info.node_step_result or [])],
            )
        except Exception as node_err:
            logger.warning(f"Flow '{flow_name}': node results serialization failed: {node_err}")

        if run_id is not None:
            with get_db_context() as db:
                service = CatalogService(SQLAlchemyCatalogRepository(db))
                service.complete_run(
                    run_id=run_id,
                    success=run_info.success,
                    nodes_completed=run_info.nodes_completed,
                    node_results_json=node_results,
                    cancelled=run_info.cancelled,
                )
            core_run_id = run_id

            logger.info(
                f"Flow '{flow_name}' run completed: success={run_info.success}, "
                f"cancelled={run_info.cancelled}, "
                f"nodes={run_info.nodes_completed}/{run_info.number_of_nodes}"
            )
        else:
            # Fallback: create the full record if phase 1 failed
            with get_db_context() as db:
                service = CatalogService(SQLAlchemyCatalogRepository(db))
                completed = service.create_completed_run(
                    registration_id=reg_id,
                    flow_name=flow_name,
                    flow_path=flow_path,
                    user_id=user_id if user_id is not None else 0,
                    started_at=run_info.start_time,
                    ended_at=run_info.end_time,
                    success=run_info.success,
                    nodes_completed=run_info.nodes_completed,
                    number_of_nodes=run_info.number_of_nodes,
                    run_type="in_designer_run",
                    node_results_json=node_results,
                    flow_snapshot=snapshot_yaml,
                    cancelled=run_info.cancelled,
                )
                core_run_id = completed.id
    except Exception as exc:
        logger.error(
            f"Failed to update run record for flow '{flow_name}'. "
            f"The flow {'succeeded' if run_info.success else 'failed'} but run history may be incomplete. "
            f"Error: {exc}",
            exc_info=True,
        )

    if core_run_id is None:
        return
    target = hub_target(flow, user_id)
    if target is None:
        return
    hub_url, token = target
    flow_uuid = hub_flow_uuid(flow, hub_url) or flow_uuid
    if not flow_uuid:
        logger.debug(f"Run {core_run_id} of flow '{flow_name}' not reported to the hub: no registration")
        return
    try:
        report = build_run_report(flow, run_info, flow_uuid, run_row_id=core_run_id, user_id=user_id)
    except Exception as exc:
        logger.warning(f"Could not build the hub report for run {core_run_id} of flow '{flow_name}': {exc}")
        return
    post_run_report(hub_url, token, report)


async def _start_run(flow, flow_id: int, user_id, background_tasks: BackgroundTasks, node_ids=None) -> None:
    """Claim the run under the flow's run lock and queue it; 422 when it is already running.

    The claim lands before the response (``try_claim_run`` waits on the edit lock, hence the thread), so
    a client that reads ``is_running`` or opens the log stream once this answers finds the run it asked
    for, with the log file already rewritten for it. The queued task releases the slot on every exit,
    and the route answers with a ``RunStartedResponse`` so the task runs even when the answer is lost.
    """
    from flowfile_core.routes.flow_merge import refuse_open_conflicts

    refuse_open_conflicts(flow)
    async with get_flow_run_lock(flow_id):
        if not await asyncio.to_thread(flow.try_claim_run):
            raise HTTPException(422, "Flow is already running")
        background_tasks.add_task(_run_and_track, flow, user_id, node_ids)


@router.post("/flow/run/", tags=["editor"])
async def run_flow(
    flow_id: int, background_tasks: BackgroundTasks, current_user=Depends(get_current_active_user)
) -> JSONResponse:
    """Executes a flow in a background task.

    Args:
        flow_id: The ID of the flow to execute.
        background_tasks: FastAPI's background task runner.

    Returns:
        A JSON response indicating that the flow has started.
    """
    logger.info("starting to run...")
    # A drifted flow_id (after a Save As or backend restart) gets a 404 so the UI can prompt a reload.
    flow = get_flow_or_404(
        flow_id, current_user, detail=f"Flow {flow_id} is no longer in memory. Reload the flow and try again."
    )
    user_id = current_user.id if current_user else None
    await _start_run(flow, flow_id, user_id, background_tasks)
    return RunStartedResponse(content={"message": "Data started", "flow_id": flow_id}, status_code=status.HTTP_200_OK)


@router.post("/flow/cancel/", tags=["editor"])
def cancel_flow(flow_id: int, current_user=Depends(get_current_active_user)):
    """Cancels a currently running flow execution."""
    flow = get_flow_or_404(flow_id, current_user)
    if not flow.flow_settings.is_running:
        raise HTTPException(422, "Flow is not running")
    flow.cancel()


@router.post("/flow/apply_standard_layout/", tags=["editor"], response_model=OperationResponse)
def apply_standard_layout(flow_id: int, current_user=Depends(get_current_active_user)) -> OperationResponse:
    flow = get_flow_or_404(flow_id, current_user)
    with edit_flow(flow, "Apply standard layout", HistoryActionType.APPLY_LAYOUT) as txn:
        flow.apply_layout()
    return OperationResponse(success=True, history=txn.history)


@router.get("/flow/run_status/", tags=["editor"], response_model=output_model.RunInformation)
def get_run_status(flow_id: int, response: Response, current_user=Depends(get_current_active_user)):
    """Retrieves the run status information for a specific flow.

    Returns a 202 Accepted status while the flow is running, and 200 OK when finished.
    """
    flow = get_flow_or_404(flow_id, current_user, detail="Flow not found")
    if flow.flow_settings.is_running:
        response.status_code = status.HTTP_202_ACCEPTED
    else:
        response.status_code = status.HTTP_200_OK
    return flow.get_run_info()


@router.post("/transform/manual_input", tags=["transform"])
def add_manual_input(manual_input: input_schema.NodeManualInput, current_user=Depends(get_current_active_user)):
    flow = get_flow_or_404(manual_input.flow_id, current_user)
    with edit_flow(flow, "Update manual_input settings", HistoryActionType.UPDATE_SETTINGS, manual_input.node_id):
        flow.add_datasource(manual_input)


@router.post("/transform/add_input/", tags=["transform"])
def add_flow_input(input_data: input_schema.NodeDatasource, current_user=Depends(get_current_active_user)):
    flow = get_flow_or_404(input_data.flow_id, current_user)
    with edit_flow(flow, "Update datasource settings", HistoryActionType.UPDATE_SETTINGS, input_data.node_id):
        try:
            flow.add_datasource(input_data)
        except Exception:
            input_data.file_ref = os.path.join("db_data", input_data.file_ref)
            flow.add_datasource(input_data)


@router.post("/editor/copy_node", tags=["editor"], response_model=OperationResponse)
def copy_node(
    node_id_to_copy_from: int,
    flow_id_to_copy_from: int,
    node_promise: input_schema.NodePromise,
    current_user=Depends(get_current_active_user),
) -> OperationResponse:
    """Copies an existing node's settings to a new node promise.

    Args:
        node_id_to_copy_from: The ID of the node to copy the settings from.
        flow_id_to_copy_from: The ID of the flow containing the source node.
        node_promise: A `NodePromise` representing the new node to be created.

    Returns:
        OperationResponse with current history state.
    """
    flow = get_flow_or_404(node_promise.flow_id, current_user)
    flow_to_copy_from = (
        flow if flow_id_to_copy_from == node_promise.flow_id else get_flow_or_404(flow_id_to_copy_from, current_user)
    )
    logger.info(f"Copying data {node_promise.node_type}")
    with edit_flow(
        flow, f"Paste {node_promise.node_type} node", HistoryActionType.COPY_NODE, node_id=node_promise.node_id
    ) as txn:
        try:
            node_to_copy = flow_to_copy_from.get_node(node_id_to_copy_from)
            require_node_id_free(flow, node_promise.node_id)
            if node_promise.node_type == "explore_data":
                flow.add_initial_node_analysis(node_promise)
            else:
                flow.copy_node(node_promise, node_to_copy.setting_input, node_to_copy.node_type)
        except HTTPException:
            raise
        except Exception as e:
            logger.error(e)
            raise HTTPException(422, str(e)) from e
    return OperationResponse(success=True, history=txn.history)


@router.post("/editor/add_node/", tags=["editor"], response_model=OperationResponse)
def add_node(
    flow_id: int,
    node_id: int,
    node_type: str,
    pos_x: int | float = 0,
    pos_y: int | float = 0,
    current_user=Depends(get_current_active_user),
) -> OperationResponse | None:
    """Adds a new, unconfigured node (a "promise") to the flow graph.

    Args:
        flow_id: The ID of the flow to add the node to.
        node_id: The client-generated ID for the new node.
        node_type: The type of the node to add (e.g., 'filter', 'join').
        pos_x: The X coordinate for the node's position in the UI.
        pos_y: The Y coordinate for the node's position in the UI.

    Returns:
        OperationResponse with current history state.
    """
    if isinstance(pos_x, float):
        pos_x = int(pos_x)
    if isinstance(pos_y, float):
        pos_y = int(pos_y)
    flow = get_flow_or_404(flow_id, current_user)
    logger.info(f"Adding a promise for {node_type}")
    with edit_flow(flow, f"Add {node_type} node", HistoryActionType.ADD_NODE, node_id=node_id) as txn:
        require_node_id_free(flow, node_id)
        node_promise = input_schema.NodePromise(
            flow_id=flow_id, node_id=node_id, cache_results=False, pos_x=pos_x, pos_y=pos_y, node_type=node_type
        )
        if node_type == "explore_data":
            flow.add_initial_node_analysis(node_promise)
        else:
            try:
                flow.add_node_promise(node_promise)
            except ValueError as e:
                raise HTTPException(422, str(e)) from e

            is_subflow_port = node_type in ("flow_input", "flow_output")
            if check_if_has_default_setting(node_type) or is_subflow_port:
                logger.info(f"Found standard settings for {node_type}, trying to upload them")
                node_model = get_node_model("node" + node_type.replace("_", ""))
                initial_settings = node_model(
                    flow_id=flow_id, node_id=node_id, cache_results=False, pos_x=pos_x, pos_y=pos_y, node_type=node_type
                )
                if is_subflow_port:
                    # A second subflow port must not collide on the default name ('output'/'input').
                    name_attr = "output_name" if node_type == "flow_output" else "input_name"
                    setattr(
                        initial_settings,
                        name_attr,
                        flow._unique_subflow_port_name(getattr(initial_settings, name_attr), node_type, node_id),
                    )
                getattr(flow, "add_" + node_type)(initial_settings)
    return OperationResponse(success=True, history=txn.history)


@router.post("/editor/delete_node/", tags=["editor"], response_model=OperationResponse)
def delete_node(flow_id: int | None, node_id: int, current_user=Depends(get_current_active_user)) -> OperationResponse:
    """Deletes a node from the flow graph.

    Returns:
        OperationResponse with current history state.
    """
    logger.info("Deleting node")
    flow = get_flow_or_404(flow_id, current_user)
    with edit_flow(flow, "Delete node", HistoryActionType.DELETE_NODE, node_id=node_id) as txn:
        node = flow.get_node(node_id)
        if node is None:
            raise HTTPException(404, f"Node {node_id} does not exist")
        txn.description = f"Delete {node.node_type} node"
        flow.delete_node(node_id)
    return OperationResponse(success=True, history=txn.history)


@router.post("/editor/delete_connection/", tags=["editor"], response_model=OperationResponse)
def delete_node_connection(
    flow_id: int,
    node_connection: input_schema.NodeConnection = None,
    current_user=Depends(get_current_active_user),
) -> OperationResponse:
    """Deletes a connection (edge) between two nodes.

    Returns:
        OperationResponse with current history state.
    """
    flow_id = int(flow_id)
    flow = get_flow_or_404(flow_id, current_user)
    logger.info(
        f"Deleting connection node {node_connection.output_connection.node_id} "
        f"to node {node_connection.input_connection.node_id}"
    )
    from_id = node_connection.output_connection.node_id
    to_id = node_connection.input_connection.node_id
    with edit_flow(flow, f"Delete connection {from_id} -> {to_id}", HistoryActionType.DELETE_CONNECTION) as txn:
        delete_connection(flow, node_connection)
    return OperationResponse(success=True, history=txn.history)


@router.get("/db_dialects", tags=["db_connections"], response_model=list[DialectInfo])
def get_db_dialects() -> list[DialectInfo]:
    """Returns the supported database dialects (drives the frontend's dialect dropdowns).

    The browser sign-in (``oauth``) is left out of a dialect's methods where it cannot run (a multi-user server).
    """
    dialects = dialect_catalog()
    if sharing.browser_sign_in_allowed():
        return dialects
    return [
        d.model_copy(update={"auth_methods": [m for m in d.auth_methods if m != AUTH_OAUTH]}) if d.auth_methods else d
        for d in dialects
    ]


def _require_known_database_type(database_type: str) -> None:
    if database_type.lower() not in KNOWN_DIALECT_NAMES:
        raise HTTPException(
            422,
            f"Unsupported database type '{database_type}'. Supported types: {', '.join(KNOWN_DIALECT_NAMES)}",
        )


class DatabaseConnectionInput(input_schema.FullDatabaseConnection):
    """The body of a database connection save: the connection plus write-only inputs that are never stored.

    ``private_key_passphrase`` opens a Snowflake private key once; ``oauth_flow_id`` names the browser sign-in whose
    refresh token becomes the secret. Kept off ``FullDatabaseConnection``, whose secret fields others derive from.
    """

    private_key_passphrase: SecretStr | None = None
    oauth_flow_id: str | None = None


def _snowflake_save_inputs(connection: DatabaseConnectionInput) -> dict:
    """Check a Snowflake save can run here and answer the write-only inputs as keyword arguments; {} otherwise."""
    if not is_snowflake(connection.database_type):
        return {}
    unavailable = snowflake_unavailable_message()
    if unavailable:
        raise HTTPException(422, unavailable)
    if connection.auth_method not in AUTH_METHODS:
        raise HTTPException(422, "Choose how to sign in to Snowflake: browser sign-in, access token or key-pair.")
    if connection.auth_method == AUTH_OAUTH and not sharing.browser_sign_in_allowed():
        raise HTTPException(422, "Signing in with Snowflake in the browser is not available on this server.")
    passphrase = connection.private_key_passphrase
    return {
        "private_key_passphrase": passphrase.get_secret_value() if passphrase else None,
        "oauth_flow_id": connection.oauth_flow_id or None,
    }


def _stored_connection(connection: DatabaseConnectionInput) -> input_schema.FullDatabaseConnection:
    """The connection without its write-only inputs."""
    fields = connection.model_dump(exclude={"private_key_passphrase", "oauth_flow_id", "password"})
    return input_schema.FullDatabaseConnection(**fields, password=connection.password)


@router.post("/db_connection_lib", tags=["db_connections"])
def create_db_connection(
    input_connection: DatabaseConnectionInput,
    current_user=Depends(get_current_active_user),
    db: Session = Depends(get_db),
):
    """Creates and securely stores a new database connection."""
    logger.info(f"Creating database connection {input_connection.connection_name}")
    _require_known_database_type(input_connection.database_type)
    extra = _snowflake_save_inputs(input_connection)
    try:
        store_database_connection(db, _stored_connection(input_connection), current_user.id, **extra)
    except (SnowflakeAuthError, DatabaseConnectionError) as e:
        raise HTTPException(422, str(e)) from None
    except ValueError:
        raise HTTPException(422, "Connection name already exists") from None
    except Exception as e:
        logger.error(e)
        raise HTTPException(422, str(e)) from e
    return {"message": "Database connection created successfully"}


@router.put("/db_connection_lib", tags=["db_connections"])
def update_db_connection(
    input_connection: DatabaseConnectionInput,
    current_user=Depends(get_current_active_user),
    db: Session = Depends(get_db),
):
    """Updates an existing database connection (own, or group-shared with manage access)."""
    logger.info(f"Updating database connection {input_connection.connection_name}")
    db_connection = get_database_connection(db, input_connection.connection_name, current_user.id)
    if db_connection is None:
        raise HTTPException(404, "Database connection not found")
    # Only a changed type is checked, so legacy rows (e.g. redshift) stay updatable.
    if input_connection.database_type.lower() != (db_connection.database_type or "").lower():
        _require_known_database_type(input_connection.database_type)
    extra = _snowflake_save_inputs(input_connection)
    incoming = input_connection
    if extra:
        try:
            # Compared as stored, so the same account typed another way is no change of target.
            incoming = input_connection.model_copy(
                update={
                    "host": normalize_account(input_connection.host or ""),
                    "port": None,
                    "ssl_enabled": False,
                    "database": (input_connection.database or "").strip() or None,
                }
            )
        except SnowflakeAuthError as e:
            raise HTTPException(422, str(e)) from None
        if input_connection.auth_method == AUTH_OAUTH and sharing.has_grants(
            db, "database_connection", db_connection.id
        ):
            raise HTTPException(422, sharing.PERSONAL_CONNECTION_MESSAGE)
    if authorize_connection_mutation(db, current_user, "database_connection", db_connection):
        changed = changed_target_fields(
            db_connection, incoming, ("host", "port", "database", "database_type", "ssl_enabled")
        )
        require_credentials_on_target_change(
            changed,
            has_new_credentials=bool(input_connection.password.get_secret_value() or extra.get("oauth_flow_id")),
            has_bundled_secrets=db_connection.password_id is not None,
        )
    try:
        # Owner's user_id keeps a rotated password encrypted under the OWNER's key.
        update_database_connection(db, _stored_connection(input_connection), db_connection.user_id, **extra)
    except (SnowflakeAuthError, DatabaseConnectionError) as e:
        raise HTTPException(422, str(e)) from None
    except ValueError:
        raise HTTPException(404, "Database connection not found") from None
    except Exception as e:
        logger.error(e)
        raise HTTPException(422, str(e)) from e
    return {"message": "Database connection updated successfully"}


class DatabaseConnectionTestRequest(BaseModel):
    connection_name: str


class DatabaseConnectionTestResult(BaseModel):
    success: bool
    message: str
    details: dict[str, str] | None = None


def _masked(message: str, secret: str | None) -> str:
    if secret and len(secret) >= 4:
        return message.replace(secret, "***")
    return message


def _connected_message(details: dict[str, str]) -> str:
    parts = [f"Connected as {details['user']}" if details.get("user") else "Connected"]
    parts += [f"{key} {details[key]}" for key in ("role", "warehouse", "database") if details.get(key)]
    return ", ".join(parts) + "."


@router.post("/db_connection_lib/test", tags=["db_connections"], response_model=DatabaseConnectionTestResult)
def check_db_connection(
    body: DatabaseConnectionTestRequest, current_user=Depends(get_current_active_user)
) -> DatabaseConnectionTestResult:
    """Opens a saved connection the caller may use and reports whether it works; HTTP 200 either way.

    A dialect that can describe its session (Snowflake) answers who and where; any other runs ``SELECT 1``
    through its read path. 404 only for a connection the caller cannot see.
    """
    connection = get_local_database_connection(body.connection_name, current_user.id)
    if connection is None:
        raise HTTPException(404, "Database connection not found")
    if connection.granted:
        from flowfile_core.flowfile.execution import run_secrets

        return DatabaseConnectionTestResult(success=False, message=run_secrets.refusal(connection.connection_name))
    dialect = get_dialect_or_generic(connection.database_type)
    if is_snowflake(connection.database_type):
        unavailable = snowflake_unavailable_message()
        if unavailable:
            return DatabaseConnectionTestResult(success=False, message=unavailable)
    password = None
    try:
        password = decrypt_secret(connection.password.get_secret_value()).get_secret_value()
        if dialect.file_based and connection.database and connection.database != ":memory:":
            if not Path(connection.database).exists():
                return DatabaseConnectionTestResult(success=False, message=f"File not found: {connection.database}")
        uri = connection_uri(connection, password)
        info = dialect.session_info(uri)
        if info is None:
            read_sql("SELECT 1", uri, logger, database_type=connection.database_type)
            return DatabaseConnectionTestResult(success=True, message="Connection successful.")
        details = {key: str(value) for key, value in info.items() if value}
        return DatabaseConnectionTestResult(success=True, message=_connected_message(details), details=details)
    except Exception as e:
        text = str(e).strip() or type(e).__name__
        return DatabaseConnectionTestResult(success=False, message=_masked(text, password))


@router.delete("/db_connection_lib", tags=["db_connections"])
def delete_db_connection(
    connection_name: str, current_user=Depends(get_current_active_user), db: Session = Depends(get_db)
):
    """Deletes a stored database connection (own, or group-shared with manage access)."""
    logger.info(f"Deleting database connection {connection_name}")
    db_connection = get_database_connection(db, connection_name, current_user.id)
    if db_connection is None:
        raise HTTPException(404, "Database connection not found")
    authorize_connection_mutation(db, current_user, "database_connection", db_connection)
    delete_database_connection(db, connection_name, db_connection.user_id)
    return {"message": "Database connection deleted successfully"}


@router.get(
    "/db_connection_lib", tags=["db_connections"], response_model=list[input_schema.FullDatabaseConnectionInterface]
)
def get_db_connections(
    db: Session = Depends(get_db), current_user=Depends(get_current_active_user)
) -> list[input_schema.FullDatabaseConnectionInterface]:
    """Retrieves the current user's database connections (without passwords): their own and granted ones, then the
    ones a provider elsewhere lists for the person, marked with their ``source`` (own wins a name)."""
    own = get_all_database_connections_interface(db, current_user.id)
    names = {connection.connection_name for connection in own}
    listed = credential_sources.connection_rows(current_user.id, "database", names)
    return own + [input_schema.FullDatabaseConnectionInterface.model_validate(row) for row in listed]


@router.post("/editor/connect_node/", tags=["editor"], response_model=OperationResponse)
def connect_node(
    flow_id: int, node_connection: input_schema.NodeConnection, current_user=Depends(get_current_active_user)
) -> OperationResponse:
    """Creates a connection (edge) between two nodes in the flow graph.

    Returns:
        OperationResponse with current history state.
    """
    flow = get_flow_or_404(flow_id, current_user)
    from_id = node_connection.output_connection.node_id
    to_id = node_connection.input_connection.node_id
    with edit_flow(flow, f"Connect {from_id} -> {to_id}", HistoryActionType.ADD_CONNECTION) as txn:
        add_connection(flow, node_connection, validate_ports=True)
    return OperationResponse(success=True, history=txn.history)


# Node-group editor endpoints (visual containers; organizational only)


class GroupOperationResponse(OperationResponse):
    """OperationResponse that also returns the affected group (for server-assigned ids)."""

    group: schemas.FlowfileGroup | None = None


def _group_to_schema(group: schemas.GroupInformation) -> schemas.FlowfileGroup:
    return schemas.FlowfileGroup(**group.model_dump())


def _group_label(verb: str, flow, group_id: int) -> str:
    group = flow._groups.get(group_id)
    return f"{verb} group '{group.name}'" if group is not None else f"{verb} group"


def _bounds_from_request(req: schemas.CreateGroupRequest | schemas.UpdateGroupRequest) -> schemas.GroupBounds | None:
    """Build explicit bounds only when the frontend supplied all four values."""
    values = (req.x_position, req.y_position, req.width, req.height)
    if all(value is not None for value in values):
        return schemas.GroupBounds(*values)
    return None


@router.post("/editor/create_group/", tags=["editor"], response_model=GroupOperationResponse)
def create_group(
    flow_id: int, request: schemas.CreateGroupRequest, current_user=Depends(get_current_active_user)
) -> GroupOperationResponse:
    """Create a visual group around a set of nodes. Returns the new server-assigned group."""
    flow = get_flow_or_404(flow_id, current_user)
    with edit_flow(flow, f"Create group '{request.name}'", HistoryActionType.CREATE_GROUP) as txn:
        if request.group_id is not None and request.group_id <= flow.group_id_ceiling:
            message = f"Group id {request.group_id} is not above every id this flow has held."
            raise HTTPException(409, {"code": GROUP_ID_TAKEN, "message": message, "group_id": request.group_id})
        group = flow.create_group(
            request.name,
            request.node_ids,
            color=request.color,
            bounds=_bounds_from_request(request),
            parent_group_id=request.parent_group_id,
            child_group_ids=request.child_group_ids,
            group_id=request.group_id,
        )
    return GroupOperationResponse(success=True, history=txn.history, group=_group_to_schema(group))


@router.post("/editor/update_group/", tags=["editor"], response_model=GroupOperationResponse)
def update_group(
    flow_id: int, group_id: int, request: schemas.UpdateGroupRequest, current_user=Depends(get_current_active_user)
) -> GroupOperationResponse:
    """Rename / recolor / move / resize / collapse a group box."""
    flow = get_flow_or_404(flow_id, current_user)
    with edit_flow(flow, "Update group", HistoryActionType.UPDATE_GROUP) as txn:
        txn.description = _group_label("Update", flow, group_id)
        try:
            group = flow.update_group(
                group_id,
                name=request.name,
                color=request.color,
                bounds=_bounds_from_request(request),
                collapsed=request.collapsed,
                clear_color=bool(request.clear_color),
            )
        except ValueError as exc:
            raise HTTPException(404, str(exc)) from exc
    return GroupOperationResponse(success=True, history=txn.history, group=_group_to_schema(group))


@router.post("/editor/delete_group/", tags=["editor"], response_model=OperationResponse)
def delete_group(flow_id: int, group_id: int, current_user=Depends(get_current_active_user)) -> OperationResponse:
    """Delete a group box (ungroup). Member nodes are kept."""
    flow = get_flow_or_404(flow_id, current_user)
    with edit_flow(flow, "Delete group", HistoryActionType.DELETE_GROUP) as txn:
        txn.description = _group_label("Delete", flow, group_id)
        flow.delete_group(group_id)
    return OperationResponse(success=True, history=txn.history)


@router.post("/editor/group/add_nodes/", tags=["editor"], response_model=GroupOperationResponse)
def add_nodes_to_group(
    flow_id: int, group_id: int, request: schemas.GroupMembershipRequest, current_user=Depends(get_current_active_user)
) -> GroupOperationResponse:
    """Add nodes to an existing group."""
    flow = get_flow_or_404(flow_id, current_user)
    with edit_flow(flow, "Add nodes to group", HistoryActionType.UPDATE_GROUP_MEMBERSHIP) as txn:
        try:
            group = flow.add_nodes_to_group(group_id, request.node_ids)
        except ValueError as exc:
            raise HTTPException(404, str(exc)) from exc
    return GroupOperationResponse(success=True, history=txn.history, group=_group_to_schema(group))


@router.post("/editor/group/remove_nodes/", tags=["editor"], response_model=OperationResponse)
def remove_nodes_from_group(
    flow_id: int, request: schemas.GroupMembershipRequest, current_user=Depends(get_current_active_user)
) -> OperationResponse:
    """Remove nodes from their group; a group emptied this way is pruned."""
    flow = get_flow_or_404(flow_id, current_user)
    with edit_flow(flow, "Remove nodes from group", HistoryActionType.UPDATE_GROUP_MEMBERSHIP) as txn:
        flow.remove_nodes_from_group(request.node_ids)
    return OperationResponse(success=True, history=txn.history)


@router.post("/editor/update_layout/", tags=["editor"], response_model=OperationResponse)
def update_layout(
    flow_id: int, request: schemas.UpdateLayoutRequest, current_user=Depends(get_current_active_user)
) -> OperationResponse:
    """Persist dragged node positions, group bounds and/or comment bounds (one drag-end -> one call).

    ``record_history=False`` applies the change without an undo step of its own, so it folds
    into the preceding step (outside a batch; inside ``apply_operations`` the batch records).
    """
    flow = get_flow_or_404(flow_id, current_user)
    with edit_flow(flow, "Update layout", HistoryActionType.MOVE_NODES, record=request.record_history) as txn:
        flow.set_node_positions(request.node_positions)
        flow.set_group_bounds(request.group_bounds)
        flow.set_comment_bounds(request.comment_bounds)
    return OperationResponse(success=True, history=txn.history)


# Canvas comment endpoints (free text notes; organizational only)


class CommentOperationResponse(OperationResponse):
    """OperationResponse that also returns the affected comment (for server-assigned ids)."""

    comment: schemas.FlowfileComment | None = None


def _comment_to_schema(comment: schemas.CommentInformation) -> schemas.FlowfileComment:
    return schemas.FlowfileComment(**comment.model_dump())


@router.post("/editor/create_comment/", tags=["editor"], response_model=CommentOperationResponse)
def create_comment(
    flow_id: int, request: schemas.CreateCommentRequest, current_user=Depends(get_current_active_user)
) -> CommentOperationResponse:
    """Create a canvas comment. Returns the new server-assigned comment."""
    flow = get_flow_or_404(flow_id, current_user)
    with edit_flow(flow, "Add comment", HistoryActionType.CREATE_COMMENT) as txn:
        comment = flow.create_comment(
            request.text, request.x_position, request.y_position, width=request.width, height=request.height
        )
    return CommentOperationResponse(success=True, history=txn.history, comment=_comment_to_schema(comment))


@router.post("/editor/update_comment/", tags=["editor"], response_model=CommentOperationResponse)
def update_comment(
    flow_id: int, comment_id: int, request: schemas.UpdateCommentRequest, current_user=Depends(get_current_active_user)
) -> CommentOperationResponse:
    """Edit, move or resize a canvas comment."""
    flow = get_flow_or_404(flow_id, current_user)
    values = (request.x_position, request.y_position, request.width, request.height)
    bounds = schemas.CommentBounds(*values) if all(value is not None for value in values) else None
    with edit_flow(flow, "Update comment", HistoryActionType.UPDATE_COMMENT) as txn:
        try:
            comment = flow.update_comment(comment_id, text=request.text, bounds=bounds)
        except ValueError as exc:
            raise HTTPException(404, str(exc)) from exc
    return CommentOperationResponse(success=True, history=txn.history, comment=_comment_to_schema(comment))


@router.post("/editor/delete_comment/", tags=["editor"], response_model=OperationResponse)
def delete_comment(flow_id: int, comment_id: int, current_user=Depends(get_current_active_user)) -> OperationResponse:
    """Delete a canvas comment."""
    flow = get_flow_or_404(flow_id, current_user)
    with edit_flow(flow, "Delete comment", HistoryActionType.DELETE_COMMENT) as txn:
        flow.delete_comment(comment_id)
    return OperationResponse(success=True, history=txn.history)


class NotebookPushResponse(BaseModel):
    """``POST /editor/notebook/push/``: the new history, fingerprint and max node id, and each cell's node ids.

    ``applied`` is false when the request's ``trigger`` needs the plan confirmed first; history and fingerprint
    are then the current ones and ``warnings``, ``deletions`` and ``parameter_changes`` are what to review.
    """

    history: HistoryState
    code_fingerprint: str
    max_node_id: int
    node_ids_by_cell: dict[str, list[int]]
    warnings: list[str] = Field(default_factory=list)
    applied: bool = True
    deletions: list[int]
    parameter_changes: bool


@router.post("/editor/apply_operations/", tags=["editor"], response_model=OperationResponse)
def apply_operations(
    request: schemas.ApplyOperationsRequest, current_user=Depends(get_current_active_user)
) -> OperationResponse:
    """Apply one gesture's primitive operations in order, atomically, as at most one undo step.

    Each op runs through the same route function as its single-op endpoint (``insert_on_edge``,
    which splices a node into an edge in place, is batch-only). If any op fails
    the graph is restored to its pre-batch state and the error is re-raised with the op's
    status code and a detail prefixed ``Operation <i> (<op>): ``.
    """
    flow = get_flow_or_404(request.flow_id, current_user)
    with edit_flow(flow, request.label, HistoryActionType.BATCH) as txn:
        _run_operations(flow, request.flow_id, request.operations, current_user)
    # A drawer's save-with-operations is one update_settings op: hand back that node's fingerprint.
    saved_nodes = {
        int(op.settings["node_id"])
        for op in request.operations
        if op.op == "update_settings" and op.settings and op.settings.get("node_id") is not None
    }
    fingerprint = settings_fingerprint_of(flow, saved_nodes.pop()) if len(saved_nodes) == 1 else None
    return OperationResponse(success=True, history=txn.history, settings_fingerprint=fingerprint)


def _run_operations(flow, flow_id: int, operations: list[schemas.EditorOperation], current_user) -> None:
    """Apply ops in order inside the caller's transaction; a failure also restores the parameters.

    Parameters are outside the undo scope, so the transaction's rollback does not bring them back.
    """
    parameters = list(flow.flow_settings.parameters)
    try:
        for index, operation in enumerate(operations):
            try:
                _apply_operation(flow_id, operation, current_user)
            except HTTPException as exc:
                # A structured detail (the 409 codes) keeps its shape: the renderer dispatches on `code`.
                if isinstance(exc.detail, dict):
                    detail = {**exc.detail, "operation": index, "op": operation.op}
                    raise HTTPException(exc.status_code, detail) from exc
                raise HTTPException(exc.status_code, f"Operation {index} ({operation.op}): {exc.detail}") from exc
            except Exception as exc:
                logger.exception(f"apply_operations: operation {index} ({operation.op}) failed")
                raise HTTPException(500, f"Operation {index} ({operation.op}): {exc}") from exc
    except BaseException:
        flow.flow_settings.parameters = parameters
        raise


def _batch_settings(operation: schemas.EditorOperation, flow_id: int) -> dict:
    """The operation's settings with ``flow_id`` defaulted to the batch's; 422 when it names another flow."""
    settings = dict(operation.settings)
    if int(settings.setdefault("flow_id", flow_id)) != flow_id:
        raise HTTPException(422, "settings.flow_id does not match the batch flow_id")
    return settings


def _apply_operation(flow_id: int, operation: schemas.EditorOperation, current_user) -> None:
    match operation.op:
        case "add_node":
            add_node(flow_id, operation.node_id, operation.node_type, operation.pos_x, operation.pos_y, current_user)
        case "update_settings":
            add_generic_settings(_batch_settings(operation, flow_id), operation.node_type, current_user=current_user)
        case "delete_node":
            delete_node(flow_id, operation.node_id, current_user)
        case "connect":
            connect_node(flow_id, operation.connection, current_user)
        case "delete_connection":
            delete_node_connection(flow_id, operation.connection, current_user)
        case "update_layout":
            update_layout(flow_id, operation.layout, current_user)
        case "copy_node":
            if operation.node_promise.flow_id != flow_id:
                raise HTTPException(422, "node_promise.flow_id does not match the batch flow_id")
            copy_node(
                operation.node_id_to_copy_from, operation.flow_id_to_copy_from, operation.node_promise, current_user
            )
        case "delete_comment":
            delete_comment(flow_id, operation.comment_id, current_user)
        case "insert_on_edge":
            insert_node_on_edge(get_flow_or_404(flow_id, current_user), operation.node_id, operation.connection)
        case "update_user_defined_settings":
            from flowfile_core.routes.user_defined_components import update_user_defined_node

            settings = _batch_settings(operation, flow_id)
            update_user_defined_node(settings, operation.node_type, current_user=current_user)
        case "set_flow_parameters":
            get_flow_or_404(flow_id, current_user).flow_settings.parameters = list(operation.parameters)
        case "create_group":
            create_group(flow_id, operation.group, current_user)
        case "update_group":
            update_group(flow_id, operation.group_id, operation.group, current_user)
        case "nest_group":
            try:
                get_flow_or_404(flow_id, current_user).nest_group(operation.group_id, operation.parent_group_id)
            except ValueError as exc:
                raise HTTPException(422, str(exc)) from exc
        case "delete_group":
            delete_group(flow_id, operation.group_id, current_user)
        case "add_nodes_to_group":
            membership = schemas.GroupMembershipRequest(node_ids=operation.node_ids)
            add_nodes_to_group(flow_id, operation.group_id, membership, current_user)
        case "remove_nodes_from_group":
            membership = schemas.GroupMembershipRequest(node_ids=operation.node_ids)
            remove_nodes_from_group(flow_id, membership, current_user)


@router.post(
    "/editor/notebook/push/",
    tags=["editor"],
    response_model=NotebookPushResponse,
)
def push_notebook(
    request: NotebookPushRequest, http: Request, current_user=Depends(get_current_active_user)
) -> NotebookPushResponse:
    """Push notebook cells onto the canvas: clean run, reconcile, and apply the ops as one transaction.

    The clean run happens outside the edit lock; the fingerprint is checked again under it, so a
    canvas edit that lands meanwhile is a 409 instead of being overwritten. A ``trigger`` whose plan
    needs confirmation applies nothing and answers ``applied=False``. With ``kernel_id`` the cells run
    on that notebook kernel.
    """
    if request.kernel_id is not None:
        require_kernel_sessions(http, current_user)
    flow = flow_file_handler.get_flow(request.flow_id, current_user.id)
    if flow is None:
        raise HTTPException(404, "Flow not found")
    plan, result = plan_push(flow, current_user, request)
    applied = request.trigger is None or not needs_confirmation(plan, request.trigger)
    fingerprint = request.code_fingerprint
    if applied and plan.operations:
        with edit_flow(flow, "Push notebook", HistoryActionType.BATCH) as txn:
            live_fingerprint = code_fingerprint(flow)
            if live_fingerprint != request.code_fingerprint:
                detail = {"message": "The canvas changed during the push.", "code_fingerprint": live_fingerprint}
                raise HTTPException(409, detail)
            _run_operations(flow, request.flow_id, plan.operations, current_user)
            fingerprint = code_fingerprint(flow)
        history = txn.history
    else:
        history = flow.get_history_state()
    if applied:
        events.publish("notebook_pushed")
    max_node_id = node_id_ceiling(flow, request.client_max_node_id)
    return NotebookPushResponse(
        history=history,
        code_fingerprint=fingerprint,
        max_node_id=max_node_id,
        node_ids_by_cell=result.node_ids_by_cell,
        warnings=plan.warnings,
        applied=applied,
        deletions=plan.deletions,
        parameter_changes=plan.parameter_changes,
    )


class RunLineageRequest(BaseModel):
    flow_id: int
    node_id: int


@router.post("/editor/notebook/run_lineage/", tags=["editor"])
async def run_notebook_lineage(
    request: RunLineageRequest, background_tasks: BackgroundTasks, current_user=Depends(get_current_active_user)
) -> JSONResponse:
    """Run one node and its ancestors on the canvas, gate-aware, like ``/flow/run/``; poll ``/flow/run_status/``."""
    flow = flow_file_handler.get_flow(request.flow_id, current_user.id)
    if flow is None:
        raise HTTPException(404, "Flow not found")
    if flow.get_node(request.node_id) is None:
        raise HTTPException(404, f"Node {request.node_id} not found")
    node_ids = {request.node_id, *flow._get_upstream_node_ids(request.node_id)}
    await _start_run(flow, request.flow_id, current_user.id, background_tasks, node_ids)
    return RunStartedResponse(
        content={"message": "Data started", "flow_id": request.flow_id, "node_ids": sorted(node_ids)}
    )


@router.get("/editor/expression_doc", tags=["editor"], response_model=list[output_model.ExpressionsOverview])
def get_expression_doc() -> list[output_model.ExpressionsOverview]:
    """Retrieves documentation for available Polars expressions."""
    return get_expression_overview()


@router.get("/editor/expressions", tags=["editor"], response_model=list[str])
def get_expressions() -> list[str]:
    """Retrieves a list of all available Flowfile expression names."""
    return get_all_expressions()


@router.get("/editor/flow", tags=["editor"], response_model=schemas.FlowSettingsResponse)
def get_flow(flow_id: int, current_user=Depends(get_current_active_user)):
    """Retrieves the settings for a specific flow (including runtime dirty state)."""
    flow_id = int(flow_id)
    result = get_flow_settings(flow_id, current_user)
    return result


@router.get("/editor/laziness_check", tags=["editor"])
def check_flow_laziness(flow_id: int, current_user=Depends(get_current_active_user)):
    """Check whether a flow supports fully lazy execution for virtual tables."""
    flow = get_flow_or_404(int(flow_id), current_user, detail="Flow not found")
    is_lazy, reasons = flow.check_flow_laziness()
    return {"is_optimizable": is_lazy, "blockers": reasons}


@router.get("/editor/code_to_polars", tags=[], response_model=str)
def get_generated_code(flow_id: int, current_user=Depends(get_current_active_user)) -> str:
    """Generates and returns a Python script with Polars code representing the flow."""
    flow = get_flow_or_404(int(flow_id), current_user)
    try:
        return export_flow_to_polars(flow)
    except UnsupportedNodeError as e:
        raise HTTPException(422, str(e)) from e


@router.get("/editor/code_to_flowframe", tags=[], response_model=str)
def get_generated_flowframe_code(flow_id: int, current_user=Depends(get_current_active_user)) -> str:
    """Generates and returns a Python script with FlowFrame code representing the flow."""
    flow = get_flow_or_404(int(flow_id), current_user)
    try:
        return export_flow_to_flowframe(flow)
    except UnsupportedNodeError as e:
        raise HTTPException(422, str(e)) from e


@router.post("/editor/code_to_polars/exported", tags=["editor"], status_code=204, response_class=Response)
def confirm_polars_code_export() -> Response:
    """Confirms the user deliberately exported the generated Polars code.

    The export itself is a client-side download, and the GET above fires on every
    render of the code panel, so the deliberate action needs a signal of its own.
    Handlers stay dumb: the telemetry middleware is what reads this route.
    """
    return Response(status_code=204)


@router.post("/editor/code_to_flowframe/exported", tags=["editor"], status_code=204, response_class=Response)
def confirm_flowframe_code_export() -> Response:
    """Confirms the user deliberately exported the generated FlowFrame code."""
    return Response(status_code=204)


@router.get("/editor/share_link", tags=["editor"], response_model=output_model.ShareLinkResponse)
def get_share_link(flow_id: int, current_user=Depends(get_current_active_user)) -> output_model.ShareLinkResponse:
    """Encodes the live flow as a link that opens it in the browser-only editor.

    Serialises the in-memory graph only — no disk I/O, no save. Nodes the
    browser build cannot run identically travel as settings-free placeholders,
    which is also what keeps executable settings out of the link.
    """
    flow = get_flow_or_404(int(flow_id), current_user)
    return build_share_link(flow)


def _export_project_manifest(flow_id: int, current_user) -> output_model.ProjectExportManifest:
    """(Internal) Export a flow as a project manifest, mapping errors to HTTP statuses."""
    flow = get_flow_or_404(int(flow_id), current_user)
    try:
        return export_flow_to_project(flow)
    except UnsupportedNodeError as e:
        raise HTTPException(422, str(e)) from e


@router.get("/editor/code_to_project", tags=[], response_model=output_model.ProjectExportManifest)
def get_generated_project(
    flow_id: int, current_user=Depends(get_current_active_user)
) -> output_model.ProjectExportManifest:
    """Generates a multi-file Python project (FlowFrame code) representing the flow."""
    return _export_project_manifest(flow_id, current_user)


@router.get("/editor/code_to_project/zip", tags=[])
def download_generated_project(flow_id: int, current_user=Depends(get_current_active_user)) -> Response:
    """Generates the project export and returns it as a zip archive."""
    manifest = _export_project_manifest(flow_id, current_user)
    return Response(
        content=project_to_zip_bytes(manifest),
        media_type="application/zip",
        headers={"Content-Disposition": f'attachment; filename="{manifest.project_name}.zip"'},
    )


@router.post("/editor/code_to_project/save", tags=[], response_model=output_model.ProjectSaveResponse)
def save_generated_project(
    request: output_model.ProjectSaveRequest, current_user=Depends(get_current_active_user)
) -> output_model.ProjectSaveResponse:
    """Generates the project export and writes it into a directory on the server.

    The target directory is validated with the same sandbox rules as the file
    browser (unrestricted in Electron mode, sandboxed to the user data
    directory otherwise). Files are written under
    ``<target_directory>/<project_name>/``; existing project directories are
    rejected with 409 unless ``overwrite`` is set. Existing files are only
    overwritten file-by-file, never deleted.
    """
    manifest = _export_project_manifest(request.flow_id, current_user)
    sandbox_root = None if is_electron_mode() else storage.user_data_directory
    try:
        explorer = workspace.explorer_for(request.target_directory, current_user.id, sandbox_root)
    except workspace.NotYours as err:
        raise HTTPException(403, str(err)) from None
    except PermissionError:
        raise HTTPException(403, "Access denied: path is outside the allowed directory") from None
    target_dir = explorer.current_path
    if not target_dir.exists() or not target_dir.is_dir():
        raise HTTPException(404, "Target directory does not exist")
    project_dir = target_dir / manifest.project_name
    if is_server_mode():
        for written in (project_dir, *(project_dir / file.path for file in manifest.files)):
            if workspace.file_folder(str(written), current_user.id) is None:
                raise HTTPException(403, workspace.browse_refusal(str(written)))
    if project_dir.exists():
        if not project_dir.is_dir():
            raise HTTPException(409, f"'{project_dir}' exists and is not a directory.")
        if not request.overwrite:
            raise HTTPException(409, f"'{project_dir}' already exists. Enable overwrite to replace its files.")
    try:
        for file in manifest.files:
            file_path = project_dir / file.path
            file_path.parent.mkdir(parents=True, exist_ok=True)
            file_path.write_text(file.content, encoding="utf-8")
    except OSError as e:
        raise HTTPException(409, f"Could not write the project to '{project_dir}': {e}") from e
    return output_model.ProjectSaveResponse(saved_to=str(project_dir), file_count=len(manifest.files))


NOT_SAVED_TO_ITS_CATALOG = "The flow's working file was saved, but the catalog the flow came from did not take it:"
LOCAL_CATALOG_NOT_OFFERED = (
    "Flows on this Flowfile are kept in the catalog it is connected to, not in its own: "
    "save the flow as a file and publish it to that catalog."
)


def _require_flow_save_permitted(flow_path: str | None, namespace_id: int | None, current_user) -> None:
    """403 before any file/DB side effect when the user may neither manage an
    existing registration at ``flow_path`` nor create in ``namespace_id``.

    409 for a new registration in ``namespace_id`` where this install's own catalog is not offered
    (``table_sources.local_catalog_offered``); a flow already registered here is still saved in place.
    """
    if namespace_id is not None and not table_sources.local_catalog_offered():
        if flow_path is None or find_registration_by_path(flow_path) is None:
            raise HTTPException(status_code=409, detail=LOCAL_CATALOG_NOT_OFFERED)
    try:
        require_flow_save_permitted(flow_path, namespace_id, current_user)
    except NotAuthorizedError as err:
        raise HTTPException(status_code=403, detail=str(err)) from None


def _require_registered_file_in_storage(flow_path: str) -> None:
    """422 on a server when ``flow_path`` is a registered flow's file outside the flow folders: a registration
    from before the rule is not opened or written over through the editor either."""
    try:
        require_flow_in_storage(Path(flow_path))
    except ValueError as err:
        if find_registration_by_path(flow_path) is not None:
            raise HTTPException(status_code=422, detail=str(err)) from None


def _require_registrable_flow_path(flow_path: str | None) -> None:
    """422 before any write when the catalog would refuse to register a flow at ``flow_path``: on a
    multi-user server a registered flow lives inside the server's flow folders."""
    if flow_path is None:
        return
    try:
        registered_flow_path(flow_path)
    except ValueError as err:
        raise HTTPException(status_code=422, detail=str(err)) from None


@router.post("/editor/create_flow/", tags=["editor"])
def create_flow(
    flow_path: str = None,
    name: str = None,
    namespace_id: int = None,
    register_in_catalog: bool = True,
    persist: bool = True,
    current_user=Depends(get_current_active_user),
):
    """Creates a new, empty flow file at the specified path and registers a session for it.

    Two independent switches, deliberately not fused:

    - ``persist`` writes the YAML to disk. ``False`` keeps the flow in-memory until an
      explicit save or first run, so an abandoned blank canvas leaves no orphan file.
    - ``register_in_catalog`` creates the ``FlowRegistration`` row. ``False`` yields a
      flow with no ``source_registration_id``: no run history, schedules or API
      publishing until it is filed. When ``namespace_id`` is provided the flow lands
      there; otherwise it auto-registers under ``General > {Unnamed | Local} Flows``.
    """
    if flow_path is not None and name is None:
        name = Path(flow_path).stem
    elif flow_path is not None and name is not None:
        if name not in flow_path and (flow_path.endswith(".yaml") or flow_path.endswith(".yml")):
            raise HTTPException(422, "The name must be part of the flow path when a full path is provided")
        elif name in flow_path and not (flow_path.endswith(".yaml") or flow_path.endswith(".yml")):
            flow_path = str(Path(flow_path) / (name + ".yaml"))
        elif name not in flow_path and (name.endswith(".yaml") or name.endswith(".yml")):
            flow_path = str(Path(flow_path) / name)
        elif name not in flow_path and not (name.endswith(".yaml") or name.endswith(".yml")):
            flow_path = str(Path(flow_path) / (name + ".yaml"))
    if flow_path is not None:
        flow_path = workspace.checked_flow_path(flow_path, current_user.id if current_user else None)
        flow_path_ref = Path(flow_path)
        if not flow_path_ref.parent.exists():
            raise HTTPException(422, "The directory does not exist")
    user_id = current_user.id if current_user else None
    if namespace_id is not None and not register_in_catalog:
        raise HTTPException(422, "namespace_id requires register_in_catalog=True")
    if namespace_id is not None and not namespace_exists(namespace_id):
        raise HTTPException(404, "Namespace not found")
    _require_flow_save_permitted(flow_path, namespace_id, current_user)
    if register_in_catalog:
        _require_registrable_flow_path(flow_path)
    if namespace_id is not None and flow_path is not None:
        # Before add_flow writes YAML, so a rejected create leaves no file or session behind.
        reg_name = name or Path(flow_path).stem
        existing_by_name = find_registration_by_name(reg_name, namespace_id)
        if existing_by_name is not None and existing_by_name.flow_path != flow_path:
            raise HTTPException(
                status_code=409,
                detail=(
                    f"A flow named '{reg_name}' already exists in this namespace. "
                    "Choose a different name or namespace."
                ),
            )
        existing_by_path = find_registration_by_path(flow_path)
        if existing_by_path is not None and existing_by_path.namespace_id != namespace_id:
            raise HTTPException(
                status_code=409,
                detail=f"Flow path {flow_path} is already registered in another namespace",
            )
    flow_id = flow_file_handler.add_flow(name=name, flow_path=flow_path, user_id=user_id, persist=persist)
    flow = flow_file_handler.get_flow(flow_id)
    if register_in_catalog and flow and flow.flow_settings:
        try:
            register_flow_in_namespace(
                flow.flow_settings.path,
                name or flow.flow_settings.name,
                user_id,
                namespace_id,
                requesting_user=current_user,
            )
        except (FlowPathNamespaceCollision, FlowNameNamespaceCollision) as err:
            raise HTTPException(status_code=409, detail=str(err)) from err
        except NotAuthorizedError as err:
            raise HTTPException(status_code=403, detail=str(err)) from None
        except NamespaceNotFoundError:
            raise HTTPException(status_code=404, detail="Namespace not found") from None
        resolve_source_registration_id(flow)
    return flow_id


@router.post("/editor/close_flow/", tags=["editor"])
def close_flow(flow_id: int, current_user=Depends(get_current_active_user)) -> None:
    """Closes an active flow session for the current user. Idempotent: closing a flow that isn't in
    the session (e.g. a stale tab after a restore pruned it) is a no-op, not a 500."""
    user_id = current_user.id if current_user else None
    if not flow_file_handler.user_has_flow(user_id, flow_id):
        return
    flow_file_handler.delete_flow(flow_id, user_id=user_id)
    close_flow_sessions(flow_id)


class RenameFlowInput(BaseModel):
    flow_id: int
    name: str


def _persist_rename_of_unregistered_flow(flow) -> None:
    """Write an unregistered flow's new name straight to its YAML.

    Only when the flow is otherwise clean: a rename must not silently commit the
    user's unsaved canvas edits. With pending edits the new ``__name__`` simply rides
    along with their next save. Best-effort — a rename must never 500 on a read-only
    or missing file.
    """
    flow_path = flow.flow_settings.path
    if not flow_path or not os.path.exists(flow_path) or flow.has_unsaved_changes():
        return
    try:
        flow.save_flow(flow_path)
    except Exception:
        logger.info(f"Could not persist rename for unregistered flow '{flow_path}' (non-critical)", exc_info=True)


@router.post("/editor/rename_flow/", tags=["editor"], response_model=schemas.FlowSettingsResponse)
def rename_flow(body: RenameFlowInput, current_user=Depends(get_current_active_user)) -> schemas.FlowSettingsResponse:
    """Renames a flow's display name: the catalog registration (when one exists) plus the
    in-memory session name. The file *path* is never touched.

    For an unregistered flow the name is written back into its YAML, because there is no
    registration to hold it and ``open_flow`` would otherwise have nothing to read: the
    rename would silently vanish when the tab is closed.
    """
    user_id = current_user.id if current_user else None
    flow = get_flow_or_404(body.flow_id, current_user)
    name = body.name.strip()
    if not name:
        raise HTTPException(422, "Flow name cannot be empty")
    resolve_source_registration_id(flow)
    reg_id = flow.flow_settings.source_registration_id
    renamed_registration = False
    if reg_id is not None:
        with get_db_context() as db:
            service = CatalogService(SQLAlchemyCatalogRepository(db), access=AccessResolver(db, current_user))
            try:
                service.update_flow(registration_id=reg_id, requesting_user_id=user_id, name=name)
                renamed_registration = True
            except NotAuthorizedError as e:
                raise HTTPException(403, str(e)) from e
            except FlowExistsError as e:
                raise HTTPException(409, "A flow with this name already exists in this namespace") from e
            except FlowNotFoundError:
                # Registration deleted concurrently — the in-memory rename below still applies.
                pass
    # Only after catalog success, so a 403/409 leaves the session name untouched.
    flow.flow_settings.name = name
    # __name__ is serialised as flowfile_name; a stale one would undo the rename on the next save.
    flow.__name__ = name
    if reg_id is None:
        _persist_rename_of_unregistered_flow(flow)
    response = _with_display_name(flow_file_handler.get_flow_info_with_runtime(body.flow_id))
    if renamed_registration:
        # A by-path lookup misses when the registration's flow_path drifted from the session's.
        response.display_name = name
    return response


class FlowDescriptionInput(BaseModel):
    flow_id: int
    description: str


@router.post("/editor/flow_description/", tags=["editor"], response_model=schemas.FlowSettingsResponse)
def set_flow_description(
    body: FlowDescriptionInput, current_user=Depends(get_current_active_user)
) -> schemas.FlowSettingsResponse:
    """Sets the open flow's description as one undo step; an empty text clears it.

    Nothing is saved: the flow is changed until its next save, which writes the file and copies the description to
    the flow's catalog registration.
    """
    flow = get_flow_or_404(body.flow_id, current_user)
    try:
        description = clean_flow_description(body.description)
    except ValueError as e:
        raise HTTPException(422, str(e)) from None
    with flow.transaction("Edit flow description", HistoryActionType.UPDATE_SETTINGS):
        flow.flow_settings.description = description
    return _with_display_name(flow_file_handler.get_flow_info_with_runtime(body.flow_id))


def _history_step(flow_id: int, current_user, step: Callable[[Any], UndoRedoResult]) -> UndoRedoResult:
    """Undo or redo on an idle flow. Not edit_flow: an outer transaction would record the restore as a step."""
    flow = get_flow_or_404(flow_id, current_user)
    with flow.edit_lock():
        if flow.flow_settings.is_running:
            raise HTTPException(422, "Flow is running")
        return step(flow)


@router.post("/editor/undo/", tags=["editor"], response_model=UndoRedoResult)
def undo_action(flow_id: int, current_user=Depends(get_current_active_user)) -> UndoRedoResult:
    """Undo the last action on the flow graph."""
    return _history_step(flow_id, current_user, lambda flow: flow.undo())


@router.post("/editor/redo/", tags=["editor"], response_model=UndoRedoResult)
def redo_action(flow_id: int, current_user=Depends(get_current_active_user)) -> UndoRedoResult:
    """Redo the last undone action on the flow graph."""
    return _history_step(flow_id, current_user, lambda flow: flow.redo())


@router.get("/editor/history_status/", tags=["editor"], response_model=HistoryState)
def get_history_status(flow_id: int, current_user=Depends(get_current_active_user)) -> HistoryState:
    """Get the current state of the history system for a flow.

    Args:
        flow_id: The ID of the flow to get history status for.

    Returns:
        HistoryState with information about available undo/redo operations.
    """
    flow = get_flow_or_404(flow_id, current_user, detail="Could not find the flow")
    return flow.get_history_state()


@router.get("/editor/events", tags=["editor"])
async def flow_events(flow_id: int, current_user=Depends(get_current_active_user)):
    """Stream the flow's changes as server-sent events, for every client showing it.

    The first frame is ``hello`` with the flow's current ``revision`` and ``is_running``, then one
    frame per change (``graph``, ``run_started``, ``run_ended``, ``saved``, ``closed``), each echoing
    the ``X-Flowfile-Client`` origin of the request that made it, so a client can skip its own.
    Comment lines keep the connection alive while nothing happens; ``closed`` ends the stream, and
    so does ``rekeyed`` (a Save As moved the flow to ``new_flow_id``: subscribe there).
    """
    from flowfile_core.ai.streaming import (
        KEEPALIVE_INTERVAL_SECONDS,
        SSEEvent,
        format_sse_keepalive,
        make_streaming_response,
    )

    flow = flow_file_handler.get_flow(flow_id, current_user.id if current_user else None)
    if flow is None:
        raise HTTPException(404, "Could not find the flow")

    def frame(kind: str, payload: dict, revision: int | None) -> str:
        event_id = None if revision is None else str(revision)
        return SSEEvent(event=kind, data=json.dumps(payload), id=event_id).format()

    async def generate():
        # Subscribed before the revision is read: a change landing while hello is sent arrives as an event.
        with change_feed.subscribe(flow_id) as subscriber:
            revision = flow.revision
            hello = {
                "kind": "hello",
                "flow_id": flow_id,
                "revision": revision,
                "is_running": flow.flow_settings.is_running,
            }
            yield frame("hello", hello, revision)
            async with aclosing(subscriber.events(keepalive=KEEPALIVE_INTERVAL_SECONDS)) as feed:
                async for event in feed:
                    if event is None:
                        yield format_sse_keepalive()
                    else:
                        yield frame(event.kind, event.payload(), event.revision)

    return make_streaming_response(generate())


@router.post("/editor/history_clear/", tags=["editor"])
def clear_history(flow_id: int, current_user=Depends(get_current_active_user)):
    """Clear all history for a flow.

    Args:
        flow_id: The ID of the flow to clear history for.
    """
    flow = get_flow_or_404(flow_id, current_user, detail="Could not find the flow")
    flow.clear_history()
    return {"message": "History cleared successfully"}


def _format_validation_error(error: ValidationError) -> str:
    """Turn a Pydantic ValidationError into a short, user-facing message."""
    messages = []
    for err in error.errors():
        loc = err.get("loc") or ()
        field = str(loc[-1]) if loc else ""
        msg = err.get("msg", "").removeprefix("Value error, ")
        messages.append(f"{field}: {msg}" if field else msg)
    return "; ".join(messages) or str(error)


def _validate_catalog_writer_target(node: input_schema.NodeCatalogWriter, current_user, flow) -> None:
    """Save-time gate for catalog-writer settings; the run-time check in flow_graph
    is authoritative. Incomplete settings (no namespace resolved yet) pass — the
    user may still be configuring the node. An unchanged target also passes: the
    settings drawer re-POSTs on close, and merely viewing a shared flow's writer
    node must not surface a permission error. A schema kept elsewhere takes Overwrite and Append only, refused
    with the run's own sentence whether or not the target changed, after the access check when it changed. A
    ``namespace_full_name`` that resolves nowhere with no ``namespace_id`` is refused with the run's sentence too.
    A writer on the hub names a schema of the hub, never refused as kept elsewhere or as missing here."""
    from flowfile_core.flowfile.flow_graph.catalog_resolution import unresolved_schema_refusal

    settings = node.catalog_write_settings
    with get_db_context() as db:
        outside = external_catalogs.outside_write_target(db, settings)
    existing_node = flow.get_node(node.node_id)
    existing_settings = getattr(existing_node, "setting_input", None)
    current = getattr(existing_settings, "catalog_write_settings", None)
    if current is not None and (
        (current.table_name, current.namespace_id, current.namespace_full_name)
        == (settings.table_name, settings.namespace_id, settings.namespace_full_name)
    ):
        # Keep the author's id: it is the run's executing principal, which a viewer must not re-stamp.
        prior_user_id = getattr(existing_settings, "user_id", None)
        if prior_user_id is not None:
            node.user_id = prior_user_id
        _refuse_outside_choice(outside, settings)
        return
    with get_db_context() as db:
        resolver = AccessResolver(db, current_user)
        svc = CatalogService(SQLAlchemyCatalogRepository(db))
        if outside is not None:
            if resolver.restricted and outside.namespace_id not in resolver.writable_namespace_ids():
                raise HTTPException(status_code=403, detail=_outside_write_access_refusal(db, current_user, outside))
            _refuse_outside_choice(outside, settings)
            return
        refusal = unresolved_schema_refusal(svc, settings)
        if refusal is not None:
            raise HTTPException(status_code=422, detail=refusal)
        ns_id = svc.resolve_namespace_id_by_full_name(settings.namespace_full_name)
        if ns_id is None:
            ns_id = settings.namespace_id
        if not table_sources.is_remote(settings.source):
            _refuse_kept_elsewhere(db, ns_id)
        if not resolver.restricted or ns_id is None:
            return
        existing = svc.repo.get_table_by_name(settings.table_name, ns_id) if settings.table_name else None
        if existing is not None:
            if not resolver.can_manage("catalog_table", existing.id, owner_id=existing.owner_id):
                raise HTTPException(
                    status_code=403,
                    detail=f"You do not have permission to overwrite catalog table '{settings.table_name}'",
                )
        elif ns_id not in resolver.writable_namespace_ids():
            raise HTTPException(
                status_code=403,
                detail="You do not have write access to the selected catalog namespace",
            )


def _outside_write_access_refusal(db, current_user, outside) -> str:
    """The run's sentence for someone who may read the schema kept elsewhere; the generic one for anyone else, so
    nobody learns of a schema they cannot read."""
    if sharing.can_use(db, current_user, "catalog_namespace", outside.namespace_id):
        return external_catalogs.read_only_refusal(f"{outside.catalog}.{outside.schema}")
    return "You do not have write access to the selected catalog namespace"


def _refuse_outside_choice(outside, settings: input_schema.CatalogWriteSettings) -> None:
    """422 with the run's sentence for a choice a schema kept elsewhere refuses; nothing for any other target."""
    try:
        external_catalogs.refuse_outside_write(outside, settings)
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from None


def _validate_catalog_namespace_writable_for_user(namespace_id: int | None, current_user, detail: str) -> None:
    """Raise 403 when a restricted user may not create in ``namespace_id``. Shared
    save-time gate for catalog-publishing nodes; run-time checks are authoritative."""
    if namespace_id is None:
        return
    with get_db_context() as db:
        _refuse_kept_elsewhere(db, namespace_id)
        resolver = AccessResolver(db, current_user)
        if resolver.restricted and namespace_id not in resolver.writable_namespace_ids():
            raise HTTPException(status_code=403, detail=detail)


def _refuse_kept_elsewhere(db, namespace_id: int | None) -> None:
    """422 for a target namespace another catalog keeps: nothing is saved into it."""
    try:
        external_catalogs.refuse_kept_elsewhere(db, namespace_id)
    except KeptElsewhereError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from None


def _validate_train_model_target(node: input_schema.NodeTrainModel, current_user, flow) -> None:
    """Save-time gate for a Train Model node that publishes its model to the
    catalog; the run-time check in flow_graph is authoritative. Passes when not
    publishing, when the target isn't resolved yet, or when the target is
    unchanged (the drawer re-POSTs on close)."""
    settings = node.train_input
    if not settings.publish_to_catalog:
        return
    existing_settings = getattr(flow.get_node(node.node_id), "setting_input", None)
    current = getattr(existing_settings, "train_input", None)
    if current is not None and (current.namespace_id, current.namespace_full_name, current.publish_to_catalog) == (
        settings.namespace_id,
        settings.namespace_full_name,
        settings.publish_to_catalog,
    ):
        prior_user_id = getattr(existing_settings, "user_id", None)
        if prior_user_id is not None:
            node.user_id = prior_user_id
        return
    with get_db_context() as db:
        svc = CatalogService(SQLAlchemyCatalogRepository(db))
        ns_id = svc.resolve_namespace_id_by_full_name(settings.namespace_full_name)
        if ns_id is None:
            ns_id = settings.namespace_id
    _validate_catalog_namespace_writable_for_user(
        ns_id, current_user, "You do not have write access to the selected catalog namespace"
    )


@router.post("/update_settings/", tags=["transform"], response_model=OperationResponse)
def add_generic_settings(
    input_data: dict[str, Any], node_type: str, current_user=Depends(get_current_active_user)
) -> OperationResponse:
    """A generic endpoint to update the settings of any node.

    This endpoint dynamically determines the correct Pydantic model and update
    function based on the `node_type` parameter.

    Returns:
        OperationResponse with current history state.
    """
    input_data["user_id"] = current_user.id
    expected_fingerprint = input_data.pop("expected_settings_fingerprint", None)
    node_type = camel_case_to_snake_case(node_type)
    flow_id = int(input_data.get("flow_id"))
    node_id = int(input_data.get("node_id"))
    logger.info(f"Updating the data for flow: {flow_id}, node {node_id}")
    flow = get_flow_or_404(flow_id, current_user)
    add_func = getattr(flow, "add_" + node_type)
    parsed_input = None
    setting_name_ref = "node" + node_type.replace("_", "")

    if add_func is None:
        raise HTTPException(404, "could not find the function")
    try:
        ref = get_node_model(setting_name_ref)
        if ref:
            parsed_input = ref(**input_data)
    except ValidationError as e:
        raise HTTPException(422, _format_validation_error(e)) from e
    except Exception as e:
        raise HTTPException(422, str(e)) from e
    if parsed_input is None:
        raise HTTPException(404, "could not find the interface")
    with edit_flow(flow, f"Update {node_type} settings", HistoryActionType.UPDATE_SETTINGS, node_id=node_id) as txn:
        require_settings_unchanged(flow, node_id, expected_fingerprint)
        keep_server_owned_layout(flow, parsed_input)
        if node_type == "catalog_writer":
            _validate_catalog_writer_target(parsed_input, current_user, flow)
        elif node_type == "train_model":
            _validate_train_model_target(parsed_input, current_user, flow)
        try:
            add_func(parsed_input)
        except Exception as e:
            logger.error(e)
            raise HTTPException(419, str(f"error: {e}")) from e

    return OperationResponse(
        success=True, history=txn.history, settings_fingerprint=settings_fingerprint_of(flow, node_id)
    )


_SERVER_OWNED_LAYOUT_FIELDS = ("pos_x", "pos_y", "group_id")


def keep_server_owned_layout(flow, settings) -> None:
    """Position and group membership are owned by layout/group routes; a settings payload's copy is stale."""
    live = flow.get_node(settings.node_id)
    live_settings = live.setting_input if live is not None else None
    if live_settings is None:
        return
    for field in _SERVER_OWNED_LAYOUT_FIELDS:
        if hasattr(settings, field) and hasattr(live_settings, field):
            setattr(settings, field, getattr(live_settings, field))


NODE_SETTINGS_CHANGED = "NODE_SETTINGS_CHANGED"
NODE_ID_TAKEN = "NODE_ID_TAKEN"
GROUP_ID_TAKEN = "GROUP_ID_TAKEN"


def require_settings_unchanged(flow, node_id: int, expected_fingerprint: str | None) -> None:
    """409 when the node's settings moved since the client read them; no check without an expectation.

    Called under the edit lock before the save applies, so a stale drawer in another window never
    overwrites a push or a save made there. The detail carries the live fingerprint.
    """
    if expected_fingerprint is None:
        return
    live = flow.get_node(node_id)
    live_fingerprint = live.settings_fingerprint() if live is not None else None
    if live is None or live_fingerprint != expected_fingerprint:
        raise HTTPException(
            409,
            {
                "code": NODE_SETTINGS_CHANGED,
                "message": (
                    "This node no longer exists on the canvas."
                    if live is None
                    else "These settings changed in another window since you opened them."
                ),
                "settings_fingerprint": live_fingerprint,
            },
        )


def settings_fingerprint_of(flow, node_id: int) -> str | None:
    """The node's settings fingerprint after a save, for the response: the drawer's next expectation."""
    node = flow.get_node(node_id)
    return node.settings_fingerprint() if node is not None else None


def require_node_id_free(flow, node_id: int) -> None:
    """409 when a node with this id is on the canvas: a placement never replaces a node it did not see."""
    if flow.get_node(node_id) is not None:
        raise HTTPException(
            409,
            {"code": NODE_ID_TAKEN, "message": f"Node {node_id} is already on the canvas.", "node_id": node_id},
        )


# The test request's budget; its connect cap is shared.rest_api.fetch._SAMPLE_CONNECT_TIMEOUT_SECONDS.
_TEST_REQUEST_TIMEOUT_SECONDS = 30.0
_TEST_REQUEST_MAX_RETRIES = 1
# The failures whose text a test request answers: the fetch engine's, worded for the person testing.
_SHOWN_FAILURE_CLASSES = frozenset({RestApiRequestError.__name__, "ValueError"})


class RestApiSampleResponse(BaseModel):
    """Inferred output columns from a REST API sample fetch, and what the request sent and got back.

    ``trace`` is each request as sent, its secret masked, with the status, timing and record count it got;
    ``response_tree`` and ``response_text`` are the first response's shape and the start of its JSON. All four
    are ``None`` with ``FLOWFILE_COMPUTE_PROTOCOL`` off.
    """

    fields: list[input_schema.MinimalFieldInfo]
    suggested_paths: dict[str, list[str]] | None = None
    trace: list[dict[str, Any]] | None = None
    response_tree: dict[str, Any] | None = None
    response_text: str | None = None
    response_truncated: bool = False


@router.post("/rest_api/sample", tags=["editor"], response_model=RestApiSampleResponse)
def fetch_rest_api_sample(
    input_data: dict[str, Any], sample_size: int = 50, current_user=Depends(get_current_active_user)
) -> RestApiSampleResponse:
    """Fetch a small sample from the configured REST API and infer its schema.

    Runs one capped request through the worker (so all network I/O stays
    sandboxed off the core event loop), infers the output columns with Polars,
    caches them on the node's ``fields`` (so downstream schema prediction needs
    no network), and returns the inferred columns. This powers the node's
    "Fetch sample" button. Defined as a sync endpoint so the blocking worker
    round-trip runs in FastAPI's threadpool rather than the event loop. With
    ``FLOWFILE_COMPUTE_PROTOCOL`` on, the rows come from ``_rest_api_sample_rows``.
    The test is capped (``_cap_for_test_request``). A failed fetch answers 422
    with ``detail`` as ``_sample_failure`` builds it: ``message`` and the
    ``request`` it sent (secret masked) when the request itself failed.
    """
    input_data["user_id"] = current_user.id
    try:
        node = input_schema.NodeRestApiReader(**input_data)
    except ValidationError as e:
        raise HTTPException(422, _format_validation_error(e)) from e
    except Exception as e:
        raise HTTPException(422, str(e)) from e

    flow = get_flow_or_404(node.flow_id, current_user)

    # The worker decrypts the token; clearing the secret keeps inline plaintext from being persisted.
    auth = node.rest_api_settings.auth
    secret_encrypted = resolve_auth_secret_encrypted(auth, node.user_id)
    auth.secret = None
    _cap_for_test_request(node.rest_api_settings)

    sample_size = max(1, sample_size)
    debug: dict[str, Any] = {}
    try:
        if FLOWFILE_COMPUTE_PROTOCOL:
            sample_df, debug = _rest_api_sample_rows(node, secret_encrypted, sample_size)
        else:
            worker_settings = build_rest_api_worker_settings(node, secret_encrypted, sample_size=sample_size)
            fetcher = ExternalRestApiFetcher(
                worker_settings, wait_on_completion=True, worker_url=compute_registry.worker_url()
            )
            sample_df = fetcher.get_result().head(sample_size).collect()
    except Exception as e:
        raise HTTPException(422, _sample_failure(e, node, secret_encrypted, sample_size)) from None

    fields = [c.get_minimal_field_info() for c in infer_schema_from_sample(sample_df)]
    # Cache onto the live node so schema prediction is immediately available.
    live = flow.get_node(node.node_id)
    if live is not None and isinstance(live.setting_input, input_schema.NodeRestApiReader):
        live.setting_input.fields = fields
    return RestApiSampleResponse(fields=fields, **debug)


def _cap_for_test_request(settings: input_schema.RestApiSettings) -> None:
    """Cap *settings* for the drawer's test request, where someone is waiting: it reads within
    ``_TEST_REQUEST_TIMEOUT_SECONDS`` and retries a 429 or 5xx at most ``_TEST_REQUEST_MAX_RETRIES`` times."""
    settings.timeout_seconds = min(settings.timeout_seconds, _TEST_REQUEST_TIMEOUT_SECONDS)
    settings.max_retries = min(settings.max_retries, _TEST_REQUEST_MAX_RETRIES)


def _sample_failure(
    error: Exception, node: input_schema.NodeRestApiReader, secret_encrypted: str | None, sample_size: int
) -> dict[str, Any]:
    """The 422 detail of a failed test request: ``message`` and ``request``.

    ``message`` carries the failure's text only when it was worded for the person testing: the fetch engine's
    (``_SHOWN_FAILURE_CLASSES``) or compute that could not be reached. Any other failure is named by its class alone,
    so no other exception's text reaches the answer. ``request`` is the request as the trace shows it when the request
    itself failed, else ``None``: no worker, a secret the worker could not open, a step after a good answer.
    """
    failure = _failure_class(error)
    if failure in _SHOWN_FAILURE_CLASSES or isinstance(error, ComputeUnavailable | VersionMismatch):
        message = f"Failed to fetch sample from REST API: {error}"
    else:
        name = failure or type(error).__name__
        logger.warning("REST API test request failed: %s", name, exc_info=error)
        message = f"Failed to fetch sample from REST API: The test request could not run ({name})."
    request = (
        _rest_api_sample_request(node, secret_encrypted, sample_size)
        if failure == RestApiRequestError.__name__
        else None
    )
    return {"message": message, "request": request}


def _failure_class(error: BaseException) -> str | None:
    """The class a test request's failure started as.

    One of ``_SHOWN_FAILURE_CLASSES`` raised in this process (by exact class, so a pydantic ``ValidationError`` is not
    a ``ValueError`` here), else the class a worker's description names first (``ClassName: message``).
    """
    cause: BaseException | None = error
    while cause is not None:
        if type(cause).__name__ in _SHOWN_FAILURE_CLASSES:
            return type(cause).__name__
        cause = cause.__cause__
    return recover_error_class(None, str(error))


def _rest_api_sample_request(
    node: input_schema.NodeRestApiReader, secret_encrypted: str | None, sample_size: int
) -> dict[str, Any] | None:
    """The request a failed sample sent, its secret masked, for the drawer's trace.

    ``None`` when none was sent or it cannot be built: it is an extra beside the failure, never a reason to lose it.
    """
    try:
        settings = build_rest_api_worker_settings(node, secret_encrypted, sample_size=sample_size)
        return first_request(settings, has_secret=secret_encrypted is not None)
    except Exception:
        logger.debug("Could not describe the failed REST API sample's request", exc_info=True)
        return None


def _rest_api_sample_rows(
    node: input_schema.NodeRestApiReader, secret_encrypted: str | None, sample_size: int
) -> tuple[pl.DataFrame, dict[str, Any]]:
    """The first page of *node*'s request (at most *sample_size* records) from the worker, and the op's metadata."""
    read = RestApiReadPayload(
        flow_id=node.flow_id,
        node_id=node.node_id,
        settings=node,
        encrypted_secret=secret_encrypted,
        sample_size=sample_size,
    )
    backend = compute_registry.backend(compute_registry.WORKER_BACKEND_ID)
    result = backend.run_op(OperationKind.rest_api_read, op_payload(read))
    ref = result.refs["result"]
    try:
        return pl.read_ipc_stream(backend.sample(ref, sample_size)), result.metadata
    finally:
        backend.release(ref)


@router.get("/files/available_flow_files", tags=["editor"], response_model=list[FileInfo])
def get_list_of_saved_flows(path: str, current_user=Depends(get_current_active_user)):
    """Scans a directory for saved flow files (`.flowfile`)."""
    try:
        if is_server_mode():
            return workspace.explorer_for(path, current_user.id, None).list_contents(file_types=["flowfile"])
        # Validate path is within sandbox before proceeding
        explorer = SecureFileExplorer(start_path=storage.user_data_directory, sandbox_root=storage.user_data_directory)
        validated_path = explorer.get_absolute_path(path)
        if validated_path is None:
            return []
        return get_files_from_directory(
            str(validated_path), types=["flowfile"], sandbox_root=storage.user_data_directory
        )
    except Exception:
        return []


@router.get("/node_list", response_model=list[schemas.NodeTemplate])
def get_node_list() -> list[schemas.NodeTemplate]:
    """Retrieves the list of all available node types and their templates."""
    from flowfile_core.flowfile.community_nodes.receipts import community_icon_overrides_by_node_key

    # Community icons are namespaced on disk; copy, since node_dict shares these templates.
    overrides = community_icon_overrides_by_node_key()
    if not overrides:
        return nodes_list
    return [
        node.model_copy(update={"image": overrides[node.item]}) if node.custom_node and node.item in overrides else node
        for node in nodes_list
    ]


class _DynamicRenameColumn(BaseModel):
    name: str
    data_type_group: str = ""


class DynamicRenamePreviewRequest(BaseModel):
    """Request body for `/dynamic_rename/preview`."""

    settings: transform_schema.DynamicRenameInput
    incoming_columns: list[_DynamicRenameColumn] = Field(default_factory=list)


class DynamicRenamePreviewResponse(BaseModel):
    """Response body for `/dynamic_rename/preview`."""

    rename_map: dict[str, str]
    error: str | None = None


@router.post("/dynamic_rename/preview", response_model=DynamicRenamePreviewResponse, tags=["editor"])
def preview_dynamic_rename(request: DynamicRenamePreviewRequest) -> DynamicRenamePreviewResponse:
    """Resolves a dynamic-rename rule against a given schema without mutating any flow.

    The frontend calls this to render the live old-to-new preview pane inside the
    node's settings panel. Returns either the fully-resolved rename map (possibly
    empty) or an `error` describing a parse failure or duplicate-name collision.

    `first_row` mode is intentionally not previewed here: its new names depend on
    actual row data, and we don't want to trigger upstream computation from a
    settings panel. The frontend renders a runtime-only placeholder for that mode.
    """
    columns = [(c.name, c.data_type_group) for c in request.incoming_columns]
    try:
        rename_map = FlowDataEngine.resolve_dynamic_rename_map(columns, request.settings)
    except ValueError as exc:
        return DynamicRenamePreviewResponse(rename_map={}, error=str(exc))
    except Exception as exc:  # noqa: BLE001 - formula parse errors bubble up as various types
        # Log the traceback so a real bug is not reported only as a "Formula error".
        logger.exception("Unexpected error while resolving dynamic rename preview")
        return DynamicRenamePreviewResponse(rename_map={}, error=f"Formula error: {exc}")
    return DynamicRenamePreviewResponse(rename_map=rename_map)


@router.get("/node", response_model=output_model.NodeData, tags=["editor"])
def get_node(
    flow_id: int,
    node_id: int,
    get_data: bool = False,
    include_output: bool = True,
    include_inputs: bool = True,
    current_user=Depends(get_current_active_user),
):
    """Retrieves the complete state and data preview for a single node.

    When ``include_output`` is False the node's own output preview
    (``main_output``) is skipped. The settings panel only needs the input
    schemas, and computing the output can be expensive for data-dependent nodes
    (e.g. a pivot must materialize data to determine its output columns), so the
    editor opens settings with ``include_output=false`` for an instant response.

    When ``include_inputs`` is also False the input schemas are skipped too:
    resolving them can execute un-run upstream custom nodes (kernel/worker).
    The custom-node drawer uses this to render settings instantly and hydrates
    columns with a follow-up full fetch.
    """
    logging.info(f"Getting node {node_id} from flow {flow_id}")
    flow = get_flow_or_404(flow_id, current_user)
    node = flow.get_node(node_id)
    if node is None:
        raise HTTPException(422, "Not found")
    with _editor_call_for(current_user.id):
        return node.get_node_data(
            flow_id=flow.flow_id,
            include_example=get_data,
            include_output=include_output,
            include_inputs=include_inputs,
        )


@router.get("/node/input_names", tags=["editor"])
def get_node_input_names(
    flow_id: int, node_id: int, current_user=Depends(get_current_active_user)
) -> list[output_model.NodeInputNameInfo]:
    """Returns the named inputs available for a kernel node.

    Each entry contains the input name (derived from the source node's
    ``node_reference`` or fallback ``df_{id}``), the source node ID, and
    its type. The frontend uses this for autocomplete and display.
    """
    flow = get_flow_or_404(flow_id, current_user, detail="Flow not found")
    node = flow.get_node(node_id)
    if node is None:
        raise HTTPException(404, "Node not found")

    result: list[output_model.NodeInputNameInfo] = []
    for source_node in node.all_inputs:
        ref = getattr(source_node.setting_input, "node_reference", None)
        name = ref if ref else f"df_{source_node.node_id}"
        result.append(
            output_model.NodeInputNameInfo(
                name=name,
                source_node_id=source_node.node_id,
                source_node_type=source_node.node_type,
            )
        )
    return result


@router.post("/node/description/", tags=["editor"], response_model=OperationResponse)
def update_description_node(
    flow_id: int, node_id: int, description: str = Body(...), current_user=Depends(get_current_active_user)
) -> OperationResponse:
    """Updates the description text for a specific node (an empty text restores the auto description)."""
    flow = get_flow_or_404(flow_id, current_user)
    with edit_flow(flow, "Edit description", HistoryActionType.UPDATE_SETTINGS, node_id=node_id) as txn:
        node = flow.get_node(node_id)
        if node is None:
            raise HTTPException(404, "Could not find the node")
        node.setting_input.description = description
    return OperationResponse(
        success=True, history=txn.history, settings_fingerprint=settings_fingerprint_of(flow, node_id)
    )


@router.get("/node/description", response_model=output_model.NodeDescriptionResponse, tags=["editor"])
def get_description_node(flow_id: int, node_id: int, current_user=Depends(get_current_active_user)):
    """Retrieves the description text for a specific node.

    Returns the user-provided description if set, otherwise falls back
    to an auto-generated description based on the node's configuration.
    The response includes an `is_auto_generated` flag so the frontend
    knows whether to refresh the description after settings changes.
    """
    node = get_flow_or_404(flow_id, current_user, detail="Could not find the node").get_node(node_id)
    if node is None:
        raise HTTPException(404, "Could not find the node")
    description, is_auto_generated = node.resolve_description()
    return output_model.NodeDescriptionResponse(description=description, is_auto_generated=is_auto_generated)


@router.post("/node/reference/", tags=["editor"], response_model=OperationResponse)
def update_reference_node(
    flow_id: int, node_id: int, reference: str = Body(...), current_user=Depends(get_current_active_user)
) -> OperationResponse:
    """Updates the reference identifier for a specific node.

    The reference must be:
    - Lowercase only
    - No spaces allowed
    - Unique across all nodes in the flow
    """
    flow = get_flow_or_404(flow_id, current_user)
    with edit_flow(flow, "Edit reference", HistoryActionType.UPDATE_SETTINGS, node_id=node_id) as txn:
        node = flow.get_node(node_id)
        if node is None:
            raise HTTPException(404, "Could not find the node")
        error = _reference_error(flow, node_id, reference) if reference else None
        if error:
            raise HTTPException(422, error)
        # Clearing falls back to the default df_<node_id> reference.
        node.setting_input.node_reference = reference or None
    return OperationResponse(
        success=True, history=txn.history, settings_fingerprint=settings_fingerprint_of(flow, node_id)
    )


def _reference_error(flow, node_id: int, reference: str) -> str | None:
    """Why ``reference`` cannot name node ``node_id``, else None.

    Applies the rule the settings model enforces on load (so a stored reference always
    reopens and restores) plus uniqueness across the flow.
    """
    if " " in reference:
        return "Reference cannot contain spaces"
    if reference != reference.lower():
        return "Reference must be lowercase"
    try:
        input_schema.NodeBase.validate_node_reference(reference)
    except ValueError:
        return "Reference must start with a letter and contain only lowercase letters, digits, and underscores"
    for other_node in flow.nodes:
        if other_node.node_id != node_id and getattr(other_node.setting_input, "node_reference", None) == reference:
            return f'Reference "{reference}" is already used by another node'
    return None


@router.get("/node/reference", tags=["editor"])
def get_reference_node(flow_id: int, node_id: int, current_user=Depends(get_current_active_user)):
    """Retrieves the reference identifier for a specific node."""
    node = get_flow_or_404(flow_id, current_user, detail="Could not find the node").get_node(node_id)
    if node is None:
        raise HTTPException(404, "Could not find the node")
    return node.setting_input.node_reference or ""


@router.get("/node/validate_reference", tags=["editor"])
def validate_node_reference(flow_id: int, node_id: int, reference: str, current_user=Depends(get_current_active_user)):
    """Validates if a reference is valid and unique for a node.

    Returns:
        Dict with 'valid' (bool) and 'error' (str or None) fields.
    """
    flow = get_flow_or_404(flow_id, current_user)
    # Empty means "use the default df_<node_id>".
    error = _reference_error(flow, node_id, reference) if reference else None
    return {"valid": error is None, "error": error}


@router.get("/node/data", response_model=output_model.TableExample, tags=["editor"])
def get_table_example(
    flow_id: int,
    node_id: int,
    output_handle: str = DEFAULT_OUTPUT_HANDLE,
    current_user=Depends(get_current_active_user),
):
    """Retrieves a data preview (schema and sample rows) for a node's output.

    For multi-output nodes, ``output_handle`` selects which named output to
    preview (e.g. ``"output-0"``, ``"output-1"``); the default is the first.
    """
    flow = get_flow_or_404(flow_id, current_user)
    node = flow.get_node(node_id)
    with _editor_call_for(current_user.id):
        return node.get_table_example(True, output_handle=output_handle)


@router.get("/node/column_stats", response_model=output_model.FileColumn, tags=["editor"])
def get_node_column_stats(
    flow_id: int,
    node_id: int,
    column_name: str,
    output_handle: str = DEFAULT_OUTPUT_HANDLE,
    current_user=Depends(get_current_active_user),
):
    """Computes on-demand statistics for one column of a node's cached result.

    Runs a single bounded aggregate (counts, uniques, min/max) over the result
    the last run left behind — it never re-executes the node — and returns the
    column's updated ``FileColumn``, the same shape ``table_schema`` ships.
    The aggregate runs on the backend ``FlowNode.get_column_stats`` picks; core
    reads back only the one-row result, and a failure there is a 409, never an
    in-process collect.
    Query parameters (not path segments): column names contain ``/`` and ``.``.
    """
    flow = get_flow_or_404(flow_id, current_user, detail="Could not find the flow")
    node = flow.get_node(node_id)
    if node is None:
        raise HTTPException(404, "Could not find the node")
    if flow.flow_settings.execution_mode == "Performance":
        raise HTTPException(409, "Column statistics are not computed in Performance mode.")
    with _editor_call_for(current_user.id):
        try:
            return node.get_column_stats(column_name, output_handle=output_handle)
        except ColumnStatsUnavailable as e:
            raise HTTPException(409, RESULT_GONE if node.result_is_gone() else str(e)) from None
        except ColumnNotFoundError:
            raise HTTPException(404, f"Column '{column_name}' not found in the node result") from None
        except Exception as e:
            logger.error(f"Failed to compute column stats for node {node_id}, column '{column_name}': {e}")
            if node.result_is_gone():
                raise HTTPException(409, RESULT_GONE) from None
            raise HTTPException(422, "Could not compute column statistics") from e


@router.get("/node/map_rows", response_model=output_model.NodeMapRows, tags=["editor"])
def get_node_map_rows(
    flow_id: int,
    node_id: int,
    output_handle: str = DEFAULT_OUTPUT_HANDLE,
    limit: int = Query(MAP_ROW_LIMIT, ge=1, le=MAX_MAP_ROWS),
    current_user=Depends(get_current_active_user),
):
    """The first rows of a node's cached result for the preview's map, every geometry as longitude and latitude text.

    One bounded read over the result the last run left behind, on the backend that holds it: the node is
    never executed and core reads back only the capped rows. A node with no current result, or a flow in
    Performance mode, answers 409; a result with nothing to draw answers 422 with the sentence that says why.
    """
    flow = get_flow_or_404(flow_id, current_user, detail="Could not find the flow")
    node = flow.get_node(node_id)
    if node is None:
        raise HTTPException(404, "Could not find the node")
    if flow.flow_settings.execution_mode == "Performance":
        raise HTTPException(409, "The map is not drawn in Performance mode.")
    with _editor_call_for(current_user.id):
        try:
            return node.get_map_rows(output_handle=output_handle, limit=limit)
        except ColumnStatsUnavailable as e:
            raise HTTPException(409, RESULT_GONE if node.result_is_gone() else str(e)) from None
        except MapRowsUnavailable as e:
            raise HTTPException(422, str(e)) from None
        except Exception as e:
            logger.error(f"Failed to read the map rows of node {node_id}: {e}")
            if node.result_is_gone():
                raise HTTPException(409, RESULT_GONE) from None
            raise HTTPException(422, "Could not read this result for the map") from e


@router.get("/node/data/export", tags=["editor"])
def export_node_data(
    flow_id: int,
    node_id: int,
    output_handle: str = DEFAULT_OUTPUT_HANDLE,
    file_format: Literal["csv", "tsv"] = Query("csv", alias="format"),
    limit: int = Query(10_000, ge=0, le=10_000),
    current_user=Depends(get_current_active_user),
):
    """Downloads up to 10,000 rows of a node's cached result as CSV/TSV without re-executing it.

    TSV is also capped at 100,000 cells. Larger exports belong in a write node. The file is written by a
    ``file_write`` on the flow's backend. With ``FLOWFILE_COMPUTE_PROTOCOL`` on, the rows come from
    ``bounded.head_rows`` on the backend that holds the node's result, so core opens no file a backend stored.
    """
    flow, node = _get_analysis_node(flow_id, node_id, current_user)
    with _editor_call_for(current_user.id):
        return _export_node_rows(flow, node, flow_id, node_id, output_handle, file_format, limit)


def _export_node_rows(flow, node, flow_id: int, node_id: int, output_handle: str, file_format: str, limit: int):
    """``export_node_data``'s file of the node's cached rows."""
    try:
        engine = node.get_cached_result(output_handle)
    except ColumnStatsUnavailable as e:
        raise HTTPException(409, str(e)) from None
    data = engine.data_frame
    if FLOWFILE_COMPUTE_PROTOCOL:
        schema = pl.Schema(
            [(column.column_name, cast_str_to_polars_type(column.data_type)) for column in engine.schema]
        )
    else:
        try:
            schema = data.collect_schema()
        except Exception:
            raise HTTPException(409, RESULT_GONE) from None
    if any(dtype.is_nested() for dtype in schema.dtypes()):
        raise HTTPException(422, "CSV cannot hold list or struct columns.")
    n = min(limit, 100_000 // max(len(schema), 1)) if file_format == "tsv" else limit
    output_settings = input_schema.OutputSettings(
        name=f"export_{uuid4().hex}.{file_format}",
        directory=str(storage.temp_directory),
        file_type="csv",
        write_mode="create",
        table_settings=input_schema.OutputCsvTable(delimiter="\t" if file_format == "tsv" else ","),
    )
    path = Path(output_settings.abs_file_path)
    try:
        backend = current_context(flow).backend
        if FLOWFILE_COMPUTE_PROTOCOL:
            rows = pl.from_arrow(head_rows(node.result_backend(output_handle) or backend, data, n)).lazy()
        else:
            # head before lazy(): an in-memory DataFrame is sliced so only n rows get serialized.
            rows = data.head(n).lazy()
        write = FileWritePayload(plan=rows, settings=output_settings, flow_id=flow_id, node_id=node_id)
        backend.run_op(OperationKind.file_write, op_payload(write))
    except Exception as e:
        path.unlink(missing_ok=True)
        logger.error(f"Failed to export data for node {node_id}: {e}")
        if node.result_is_gone():
            raise HTTPException(409, RESULT_GONE) from None
        raise HTTPException(422, "Could not export the data") from e
    return FileResponse(
        path,
        media_type="text/tab-separated-values" if file_format == "tsv" else "text/csv",
        filename=f"node_{node_id}.{file_format}",
        background=BackgroundTask(path.unlink, missing_ok=True),
    )


@router.get("/node/downstream_node_ids", response_model=list[int], tags=["editor"])
async def get_downstream_node_ids(
    flow_id: int, node_id: int, current_user=Depends(get_current_active_user)
) -> list[int]:
    """Gets a list of all node IDs that are downstream dependencies of a given node."""
    flow = get_flow_or_404(flow_id, current_user)
    node = flow.get_node(node_id)
    return list(node.get_all_dependent_node_ids())


@router.get("/import_flow/", tags=["editor"], response_model=int)
def import_saved_flow(flow_path: str, current_user=Depends(get_current_active_user)) -> int:
    """Imports a flow from a saved `.yaml` and registers it as a new session for the current user.

    Opening a file is browsing, not filing: an existing registration is adopted so the
    session gets its display name and ``source_registration_id``, but no new catalog
    row is created. Use the Save dialog (or ``POST /catalog/flows``) to file a flow.
    """
    validated_path = workspace.checked_flow_path(flow_path, current_user.id if current_user else None)
    _require_registered_file_in_storage(validated_path)
    if not os.path.exists(validated_path):
        raise HTTPException(404, "File not found")
    user_id = current_user.id if current_user else None
    try:
        flow_id = flow_file_handler.import_flow(Path(validated_path), user_id=user_id)
    except UnreadableDocument as e:
        raise HTTPException(422, str(e)) from e
    flow = flow_file_handler.get_flow(flow_id)
    if flow and flow.flow_settings:
        resolve_source_registration_id(flow)
    return flow_id


def _current_flow_path(current_path: str | None) -> str | None:
    """The open flow's own file, resolved for comparing with a save's target: on a server it is a path the server
    set (``register_flow``, a create, an open or a save checked it), elsewhere it goes through
    ``validate_path_under_cwd`` as always."""
    if not current_path:
        return None
    return os.path.realpath(current_path) if is_server_mode() else validate_path_under_cwd(current_path)


def _save_flow_impl(
    flow_id: int,
    flow_path: str | None,
    namespace_id: int | None,
    current_user,
    register_in_catalog: bool = True,
):
    """Shared implementation for GET and POST ``/save_flow``.

    If ``flow_path`` is omitted, the flow is saved silently to its existing path. A flow that came from a remote
    catalog is then saved to that catalog too (``table_sources.save_flow``): its file here is a working copy, and
    what the catalog says of the save is kept as the flow's ``save_note`` for the editor to show. A catalog that
    refuses or cannot be asked is a 409 with its sentence, the file written.

    When saving to a new path ("Save As"), the flow is treated as a new flow:
    a new flowfile_id is generated, the old handler entry is replaced, and a
    fresh catalog registration is created.  The new flow_id is returned so the
    frontend can switch to it.

    When ``namespace_id`` is provided, the flow is registered in that catalog
    namespace (instead of the default namespace).

    ``register_in_catalog=False`` writes the file without minting a registration —
    the Save dialog's "Also register in catalog" checkbox unchecked. An existing
    registration is left untouched: the opt-out means "don't file this copy", not
    "unfile the flow".
    """
    if namespace_id is not None and not register_in_catalog:
        raise HTTPException(422, "namespace_id requires register_in_catalog=True")
    if flow_path is not None:
        flow_path = workspace.checked_flow_path(flow_path, current_user.id if current_user else None)
    flow = get_flow_or_404(flow_id, current_user)
    current_path = flow.flow_settings.path or flow.flow_settings.save_location

    if flow_path is None:
        flow_path = current_path
    if not flow_path:
        raise HTTPException(422, "No save path specified and flow has no existing path")

    # Re-validate: current_path can be set via POST /flow_settings without validation.
    flow_path = workspace.checked_flow_path(flow_path, current_user.id if current_user else None)
    normalized_current = _current_flow_path(current_path)

    is_new_path = bool(normalized_current) and flow_path != normalized_current

    # Before any YAML write: a refused save leaves no orphan and overwrites no other user's flow.
    _require_flow_save_permitted(flow_path, namespace_id, current_user)
    _require_registered_file_in_storage(flow_path)
    if (is_new_path and register_in_catalog) or namespace_id is not None:
        _require_registrable_flow_path(flow_path)

    if is_new_path:
        user_id = current_user.id if current_user else None
        # A copy saved elsewhere is filed by itself only where this install's own catalog takes people's work.
        registers_here = register_in_catalog and (namespace_id is not None or table_sources.local_catalog_offered())

        def _register(fp: str, n: str, uid: int | None) -> None:
            register_flow_in_namespace(fp, n, uid, namespace_id, requesting_user=current_user)

        try:
            new_flow_id = flow_file_handler.save_as_flow(
                flow_id=flow_id,
                new_path=flow_path,
                user_id=user_id,
                on_catalog_register=_register if registers_here else None,
                on_resolve_registration=resolve_source_registration_id,
            )
        except (FlowPathNamespaceCollision, FlowNameNamespaceCollision) as err:
            raise HTTPException(status_code=409, detail=str(err)) from err
        except NotAuthorizedError as err:
            raise HTTPException(status_code=403, detail=str(err)) from None
        except NamespaceNotFoundError:
            raise HTTPException(status_code=404, detail="Namespace not found") from None
        sync_api_compatibility(flow_file_handler.get_flow(new_flow_id))
        return new_flow_id

    resolve_source_registration_id(flow)
    flow.save_flow(flow_path=flow_path)  # save_flow itself calls mark_as_saved()
    # A flow that came from a remote catalog is kept there; what it says of the save is shown as given.
    try:
        flow.save_note = table_sources.save_flow(current_user.id if current_user else None, flow)
    except LookupError as err:
        raise HTTPException(status_code=409, detail=f"{NOT_SAVED_TO_ITS_CATALOG} {err}") from None

    # If namespace_id provided, ensure the flow is registered in that namespace
    if namespace_id is not None:
        user_id = current_user.id if current_user else None
        try:
            register_flow_in_namespace(
                flow_path, flow.flow_settings.name, user_id, namespace_id, requesting_user=current_user
            )
        except (FlowPathNamespaceCollision, FlowNameNamespaceCollision) as err:
            raise HTTPException(status_code=409, detail=str(err)) from err
        except NotAuthorizedError as err:
            raise HTTPException(status_code=403, detail=str(err)) from None
        except NamespaceNotFoundError:
            raise HTTPException(status_code=404, detail="Namespace not found") from None
    sync_api_compatibility(flow)
    return flow_id


@router.get("/save_flow", tags=["editor"])
def save_flow(
    response: Response,
    flow_id: int,
    flow_path: str = None,
    namespace_id: int = None,
    register_in_catalog: bool = True,
    current_user=Depends(get_current_active_user),
):
    """Deprecated GET variant of ``/save_flow``.  Prefer POST.

    Kept for backward compatibility with older frontends/clients. Emits a
    ``Deprecation: true`` response header.
    """
    logger.warning("GET /save_flow is deprecated; use POST /save_flow instead")
    response.headers["Deprecation"] = "true"
    return _save_flow_impl(flow_id, flow_path, namespace_id, current_user, register_in_catalog)


@router.post("/save_flow", tags=["editor"])
def save_flow_post(
    flow_id: int,
    flow_path: str = None,
    namespace_id: int = None,
    register_in_catalog: bool = True,
    current_user=Depends(get_current_active_user),
):
    """Saves the current state of a flow to a ``.yaml``.

    See :func:`_save_flow_impl` for semantics.
    """
    return _save_flow_impl(flow_id, flow_path, namespace_id, current_user, register_in_catalog)


@router.post("/save_flow_to_catalog", tags=["editor"])
def save_flow_to_catalog(
    flow_id: int,
    flow_name: str,
    namespace_id: int,
    current_user=Depends(get_current_active_user),
):
    """Save a flow into the managed catalog flows directory with a collision-free filename.

    The file is always written to ``{flows_dir}/{flow_id}_{sanitized_name}.yaml`` so
    two flows with the same user-chosen name in different namespaces cannot overwrite
    each other. Returns the (possibly new) flow id so the frontend can switch to it.
    """
    display_name = flow_name.strip()
    # Drop a typed extension so the display name and filename agree (``.yaml`` is added below).
    display_name = re.sub(r"\.(ya?ml|json)$", "", display_name, flags=re.IGNORECASE).strip()
    if not display_name:
        raise HTTPException(422, "flow_name must not be empty")
    # Only the filename is slugged; the free-form display name is what gets registered.
    safe_stem = _MANAGED_FLOW_STEM_DISALLOWED_RE.sub("_", display_name).strip("_-") or "flow"

    flow = get_flow_or_404(flow_id, current_user, detail="Flow not found")

    # Refuse before any side effect (ghost cleanup, YAML write).
    _require_flow_save_permitted(flow_path=None, namespace_id=namespace_id, current_user=current_user)

    source_registration_id = getattr(flow.flow_settings, "source_registration_id", None)

    # Reject a name collision before any YAML write, so a failed save leaves no orphaned file.
    existing_by_name = find_registration_by_name(display_name, namespace_id)
    if existing_by_name is not None and existing_by_name.id != source_registration_id:
        name_conflict = HTTPException(
            status_code=409,
            detail=(
                f"A flow named '{display_name}' already exists in this namespace. "
                "Select it in the catalog picker to overwrite, or choose a different name."
            ),
        )
        if os.path.exists(existing_by_name.flow_path):
            raise name_conflict
        # A ghost registration (its file is gone): reclaim the name, else fall back to the 409.
        try:
            with get_db_context() as db:
                # The resolver lets only the ghost's owner, an admin or a manage-grantee reclaim it.
                CatalogService(
                    SQLAlchemyCatalogRepository(db),
                    access=AccessResolver(db, current_user),
                ).delete_flow(registration_id=existing_by_name.id, delete_file=False)
        except Exception as err:
            raise name_conflict from err

    own_registration = (
        existing_by_name if existing_by_name is not None and existing_by_name.id == source_registration_id else None
    )
    flow_path = _resolve_catalog_save_path(flow_id, safe_stem, own_registration)
    if own_registration is not None:
        _require_flow_save_permitted(flow_path, namespace_id, current_user)
    _require_registrable_flow_path(flow_path)

    current_path = flow.flow_settings.path or flow.flow_settings.save_location
    normalized_current = _current_flow_path(current_path)
    is_new_path = bool(normalized_current) and flow_path != normalized_current

    existing_reg = find_registration_by_path(flow_path)
    if existing_reg is not None and existing_reg.id != source_registration_id:
        raise HTTPException(
            status_code=409,
            detail=f"Target file {flow_path} is already registered to another flow",
        )
    if existing_reg is None and os.path.exists(flow_path):
        raise HTTPException(
            status_code=409,
            detail=(f"Target file {flow_path} exists but is not catalog-registered; " "refusing to overwrite"),
        )

    user_id = current_user.id if current_user else None

    # Register the typed name, not the filename: the picker shows it and the collision check compares it.
    def _register(fp: str, _n: str, uid: int | None) -> None:
        register_flow_in_namespace(fp, display_name, uid, namespace_id, requesting_user=current_user)

    if is_new_path:
        try:
            new_flow_id = flow_file_handler.save_as_flow(
                flow_id=flow_id,
                new_path=flow_path,
                user_id=user_id,
                on_catalog_register=_register,
                on_resolve_registration=resolve_source_registration_id,
            )
        except FlowPathNamespaceCollision as err:
            raise HTTPException(status_code=409, detail=str(err)) from err
        except FlowNameNamespaceCollision as err:
            raise HTTPException(status_code=409, detail=str(err)) from err
        except NotAuthorizedError as err:
            raise HTTPException(status_code=403, detail=str(err)) from None
        except NamespaceNotFoundError:
            raise HTTPException(status_code=404, detail="Namespace not found") from None

        _discard_relocated_scratch_file(normalized_current, flow_path)
        sync_api_compatibility(flow_file_handler.get_flow(new_flow_id))
        return new_flow_id

    resolve_source_registration_id(flow)
    flow.save_flow(flow_path=flow_path)
    try:
        register_flow_in_namespace(flow_path, display_name, user_id, namespace_id, requesting_user=current_user)
    except FlowPathNamespaceCollision as err:
        raise HTTPException(status_code=409, detail=str(err)) from err
    except FlowNameNamespaceCollision as err:
        raise HTTPException(status_code=409, detail=str(err)) from err
    except NotAuthorizedError as err:
        raise HTTPException(status_code=403, detail=str(err)) from None
    except NamespaceNotFoundError:
        raise HTTPException(status_code=404, detail="Namespace not found") from None
    sync_api_compatibility(flow)
    return flow_id


@router.post("/overwrite_flow_in_catalog", tags=["editor"])
def overwrite_flow_in_catalog(
    flow_id: int,
    target_registration_id: int,
    current_user=Depends(get_current_active_user),
):
    """Overwrite an existing catalog flow's YAML with the contents of another flow.

    Unlike ``/save_flow_to_catalog``, this intentionally writes over an existing
    registration.  The target registration's name and namespace are preserved;
    only the file contents on disk change.  Primary use case: reverting a flow
    to an older version by loading that version and overwriting the canonical
    catalog entry.

    Returns the (possibly new) flow id so the frontend can switch to the target.
    """
    user_id = current_user.id if current_user else None
    flow = get_flow_or_404(flow_id, current_user, detail="Flow not found")

    target = find_registration_by_registration_id(target_registration_id)
    if target is None:
        raise HTTPException(404, "Target catalog registration not found")

    # Overwrite is destructive: require ownership, which update_flow itself does not check.
    if user_id is None or user_id != target.owner_id:
        raise HTTPException(
            status_code=403,
            detail="You do not have permission to overwrite this catalog flow",
        )

    target_path = validate_path_under_cwd(target.flow_path)
    try:
        target_path = str(require_flow_in_storage(Path(target_path)))
    except ValueError as err:
        raise HTTPException(status_code=422, detail=str(err)) from None
    managed_root = str(Path(storage.flows_directory).resolve()) + os.sep

    current_path = flow.flow_settings.path or flow.flow_settings.save_location
    normalized_current = _current_flow_path(current_path)

    if normalized_current == target_path:
        resolve_source_registration_id(flow)
        flow.save_flow(flow_path=target_path)
        _touch_flow_registration(target_registration_id)
        return flow_id

    new_flow_id = flow_file_handler.save_as_flow(
        flow_id=flow_id,
        new_path=target_path,
        user_id=user_id,
        on_catalog_register=None,  # registration already exists; preserve it
        on_resolve_registration=resolve_source_registration_id,
    )

    # Unlink the abandoned managed file; a file the user keeps outside the managed root stays.
    if normalized_current and normalized_current != target_path and normalized_current.startswith(managed_root):
        try:
            os.unlink(normalized_current)
        except OSError:
            logger.info(
                f"Could not unlink old managed flow file {normalized_current}",
                exc_info=True,
            )

    _touch_flow_registration(target_registration_id)
    return new_flow_id


def _touch_flow_registration(registration_id: int) -> None:
    """Bump ``updated_at`` on a FlowRegistration row after overwrite."""
    from datetime import datetime

    from flowfile_core.database.models import FlowRegistration

    with get_db_context() as db:
        reg = db.get(FlowRegistration, registration_id)
        if reg is None:
            return
        reg.updated_at = datetime.utcnow()
        db.commit()


@router.get("/flow_data", tags=["manager"])
def get_flow_frontend_data(flow_id: int | None = 1, current_user=Depends(get_current_active_user)):
    """Retrieves the data needed to render the flow graph in the frontend."""
    flow = get_flow_or_404(flow_id, current_user)
    return flow.get_frontend_data()


@router.get("/flow_settings", tags=["manager"], response_model=schemas.FlowSettingsResponse)
def get_flow_settings(
    flow_id: int | None = 1, current_user=Depends(get_current_active_user)
) -> schemas.FlowSettingsResponse:
    """Retrieves the main settings for a flow (including dirty-state info)."""
    get_flow_or_404(flow_id, current_user)
    return _with_display_name(flow_file_handler.get_flow_info_with_runtime(flow_id))


_SERVER_OWNED_FLOW_SETTINGS = (
    "name",
    "path",
    "save_location",
    "source_registration_id",
    "hub_origin",
    "description",
    "modified_on",
    "is_running",
    "is_canceled",
    "track_history",
)


@router.post("/flow_settings", tags=["manager"])
def update_flow_settings(flow_settings: schemas.FlowSettings, current_user=Depends(get_current_active_user)):
    """Updates the user-editable settings of a flow.

    Identity (name, path, save location, catalog registration), the description, run state
    and history tracking stay server-owned: renames, descriptions, saves and runs have their
    own routes, and the settings form posts back whatever copy it last fetched. The rest is
    outside the undo scope, so this records no step; it runs as a transaction to serialize with
    graph edits and refresh the dirty flag. In a process that serves, the execution location
    is normalised as a loaded file's is (``schemas.loaded_execution_location``), so with
    ``FLOWFILE_COMPUTE_PROTOCOL`` on a posted ``local`` or ``remote`` is stored as ``auto``.
    """
    flow = get_flow_or_404(flow_settings.flow_id, current_user)
    if compute_registry.serving():
        flow_settings.execution_location = schemas.loaded_execution_location(flow_settings.execution_location)
    with flow.transaction("Update flow settings"):
        live = flow.flow_settings
        server_owned = {field: getattr(live, field) for field in _SERVER_OWNED_FLOW_SETTINGS}
        flow.flow_settings = flow_settings.model_copy(update=server_owned)


@router.get("/flow_data/v2", tags=["manager"])
def get_vue_flow_data(flow_id: int, current_user=Depends(get_current_active_user)) -> schemas.VueFlowInput:
    """Retrieves the flow data formatted for the Vue-based frontend."""
    flow = get_flow_or_404(flow_id, current_user)
    data = flow.get_vue_flow_input()
    return data


@router.get("/flow/artifacts", tags=["editor"])
def get_flow_artifacts(flow_id: int, current_user=Depends(get_current_active_user)):
    """Returns artifact visualization data for the canvas.

    Includes per-node artifact summaries (for badges/tooltips) and
    artifact edges (for dashed-line connections between publisher and
    consumer nodes).
    """
    flow = get_flow_or_404(flow_id, current_user, detail="Could not find the flow")
    ctx = flow.artifact_context
    return {
        "nodes": ctx.get_node_summaries(),
        "edges": ctx.get_artifact_edges(),
    }


@router.get("/flow/settings_validation", tags=["editor"], response_model=FlowSettingsValidation)
def get_flow_settings_validation(flow_id: int, current_user=Depends(get_current_active_user)) -> FlowSettingsValidation:
    """Conservative static check: node settings that reference missing input columns."""
    flow = get_flow_or_404(flow_id, current_user, detail="Could not find the flow")
    with _editor_call_for(current_user.id):
        return validate_flow_settings(flow)


def _cached_node_ids(flow, placement) -> list[int]:
    """Known materialised caches on the next run's backends; advisory and safe to omit."""
    try:
        assignment = placement.assignment if placement is not None else {}
        default = current_context(flow).backend_id
        return [node.node_id for node in flow.nodes if node.is_cached_on(assignment.get(node.node_id, default))]
    except Exception:
        logger.exception("Could not determine cached nodes for flow %s", flow.flow_id)
        return []


@router.get("/flow/placement", tags=["editor"], response_model=output_model.PlacementPreview)
def get_flow_placement(
    flow_id: int, current_user=Depends(get_current_active_user), probe: bool = True
) -> output_model.PlacementPreview:
    """Where a run would place each node now: the backend it would run on, the nodes moved to the default backend
    because theirs cannot run them, and the nodes no backend can run. Runs nothing and changes nothing.
    Also reports materialised cached nodes on their assigned backends.
    With probe=false, use cached capabilities only; fallback warnings may wait for a live check.

    On a server joined with keys of its own the preview takes the exchange store the hub sets, asked as a run of the
    caller asks it (``store_for_run``), so a node a run would carry through that store is not shown refused."""
    flow = get_flow_or_404(flow_id, current_user, detail="Could not find the flow")
    placement = flow.preview_placement(hub_store=store_for_run(flow, current_user.id), probe=probe)
    cached = _cached_node_ids(flow, placement)
    if placement is None:
        return output_model.PlacementPreview(available=False, cached_node_ids=cached)
    return output_model.PlacementPreview(
        available=True,
        cached_node_ids=cached,
        unchecked_backend_ids=placement.unchecked_backend_ids,
        assignment=placement.assignment,
        fallbacks=[output_model.PlacementFallback(**dataclasses.asdict(f)) for f in placement.fallbacks],
        refusals=[output_model.PlacementRefusal(**dataclasses.asdict(r)) for r in placement.refusals],
        boundaries=placement.boundaries,
    )


@router.get("/flow/node_upstream_ids", tags=["editor"])
def get_node_upstream_ids(flow_id: int, node_id: int, current_user=Depends(get_current_active_user)):
    """Return the transitive upstream node IDs for a given node.

    Used by the frontend to determine which artifacts are actually
    reachable (via the DAG) from a specific python_script node.
    """
    flow = get_flow_or_404(flow_id, current_user, detail="Could not find the flow")
    return {"upstream_node_ids": flow._get_upstream_node_ids(node_id)}


def _resolve_node_kernel_id(node) -> str | None:
    """Resolve a node's kernel binding via the setting/python_script/manifest ladder."""
    kid = getattr(node.setting_input, "kernel_id", None)
    if kid:
        return kid
    kid = getattr(getattr(node.setting_input, "python_script_input", None), "kernel_id", None)
    if kid:
        return kid
    entry = user_defined_registry.get(node.node_type)
    if entry is not None and entry.manifest is not None:
        return entry.manifest.environment.default_kernel_id
    return None


@router.get("/flow/node_available_artifacts", tags=["editor"])
def get_node_available_artifacts(
    flow_id: int, node_id: int, kernel_id: str | None = None, current_user=Depends(get_current_active_user)
):
    """Return available artifact metadata for a node.

    Merges run-observed artifacts (published in a prior run) with artifacts
    upstream kernel nodes *declare* they publish (from their manifests), so the
    frontend's artifact pickers work before the flow has ever run. Observed
    wins on name conflict.
    """
    flow = get_flow_or_404(flow_id, current_user, detail="Could not find the flow")
    node = flow.get_node(node_id)
    if node is None:
        raise HTTPException(404, "Could not find the node")
    resolved_kernel_id = kernel_id or _resolve_node_kernel_id(node)
    if not resolved_kernel_id:
        return {"artifacts": []}

    upstream_ids = flow._get_upstream_node_ids(node_id)
    observed = flow.artifact_context.compute_available(
        node_id=node_id,
        kernel_id=resolved_kernel_id,
        upstream_node_ids=upstream_ids,
    )

    declared: list[tuple[int, str, str | None]] = []
    for uid in upstream_ids:
        up = flow.get_node(uid)
        if up is None:
            continue
        entry = user_defined_registry.get(up.node_type)
        if entry is None or entry.manifest is None:
            continue
        manifest = entry.manifest
        if manifest.environment.kind != "kernel" or not manifest.publishes:
            continue
        if _resolve_node_kernel_id(up) != resolved_kernel_id:
            continue
        for decl in manifest.publishes:
            declared.append((uid, decl.name, decl.type))

    return {"artifacts": merge_declared_artifacts(observed, declared, resolved_kernel_id)}


@router.get("/analysis_data/graphic_walker_input", tags=["analysis"], response_model=input_schema.NodeExploreData)
def get_graphic_walker_input(flow_id: int, node_id: int, current_user=Depends(get_current_active_user)):
    """Gets the saved chart specs and field schema for the Graphic Walker explorer.

    Carries no rows: aggregation runs on the worker via ``/analysis_data/compute``.
    """
    _flow, node = _get_analysis_node(flow_id, node_id, current_user)
    if not node_viz.has_result_to_visualize(node):
        logger.error("The data is not refreshed and available for analysis")
        raise HTTPException(422, "The data is not refreshed and available for analysis")
    return AnalyticsProcessor.process_graphic_walker_input(node)


def _get_analysis_node(flow_id: int, node_id: int, current_user):
    """Resolve a node for the explorer, scoped to the caller's own open flows."""
    flow = get_flow_or_404(flow_id, current_user, detail=f"Flow {flow_id} is no longer in memory")
    node = flow.get_node(node_id)
    if node is None:
        raise HTTPException(404, f"Node {node_id} not found in flow {flow_id}")
    return flow, node


@router.post("/analysis_data/compute", tags=["analysis"], response_model=VisualizationComputeResponse)
def compute_node_visualization(
    body: gs_schemas.NodeVisualizationComputeRequest,
    current_user=Depends(get_current_active_user),
):
    """Compute Graphic Walker chart rows for an Explore Data node.

    GW's ``computation`` callback posts its IDataQueryPayload here on every
    aggregation; the worker's session cache keeps the node's lazy frame warm so
    successive calls skip the load.
    """
    flow, node = _get_analysis_node(body.flow_id, body.node_id, current_user)
    with _editor_call_for(current_user.id):
        try:
            return node_viz.compute_node_rows(flow, node, body.payload, body.max_rows)
        except node_viz.NodeNotRunError as exc:
            raise HTTPException(422, str(exc)) from exc
        except node_viz.CloudPlanNotVisualizableError as exc:
            raise HTTPException(400, str(exc)) from exc
        except RuntimeError as exc:
            raise HTTPException(502, str(exc)) from exc


@router.post("/analysis_data/fields", tags=["analysis"], response_model=VisualizationFieldsResponse)
def get_node_visualization_fields(
    body: gs_schemas.NodeVisualizationFieldsRequest,
    current_user=Depends(get_current_active_user),
):
    """Return the Graphic Walker field schema for an Explore Data node's result."""
    flow, node = _get_analysis_node(body.flow_id, body.node_id, current_user)
    with _editor_call_for(current_user.id):
        try:
            return node_viz.get_node_fields(flow, node)
        except node_viz.NodeNotRunError as exc:
            raise HTTPException(422, str(exc)) from exc
        except node_viz.CloudPlanNotVisualizableError as exc:
            raise HTTPException(400, str(exc)) from exc
        except RuntimeError as exc:
            raise HTTPException(502, str(exc)) from exc


@router.get("/custom_functions/instant_result", tags=[])
async def get_instant_function_result(
    flow_id: int, node_id: int, func_string: str, current_user=Depends(get_current_active_user)
):
    """Executes a simple, instant function on a node's data and returns the result."""
    flow = get_flow_or_404(flow_id, current_user)
    with _editor_call_for(current_user.id):
        try:
            node = flow_file_handler.get_node(flow.flow_id, node_id)
            return await asyncio.to_thread(get_instant_func_results, node, func_string)
        except Exception as e:
            raise HTTPException(status_code=500, detail=str(e)) from e


@router.post("/custom_functions/formula_chain_check", tags=[])
async def check_formula_chain(
    request: output_model.FormulaChainRequest,
    current_user=Depends(get_current_active_user),
) -> output_model.FormulaChainCheckResponse:
    """Validates a formula node's entries, each against the schema its predecessors leave behind."""
    flow = get_flow_or_404(request.flow_id, current_user)
    with _editor_call_for(current_user.id):
        try:
            node = flow_file_handler.get_node(flow.flow_id, request.node_id)
            return await asyncio.to_thread(get_formula_chain_check, node, request.entries)
        except Exception as e:
            raise HTTPException(status_code=500, detail=str(e)) from e


@router.post("/custom_functions/formula_chain_instant_result", tags=[])
async def get_formula_chain_instant_function_result(
    request: output_model.FormulaChainInstantRequest,
    current_user=Depends(get_current_active_user),
) -> output_model.InstantFuncResult:
    """Evaluates one formula entry on a preview row, with the entries above it applied first."""
    flow = get_flow_or_404(request.flow_id, current_user)
    with _editor_call_for(current_user.id):
        try:
            node = flow_file_handler.get_node(flow.flow_id, request.node_id)
            return await asyncio.to_thread(get_formula_chain_instant_result, node, request.entries, request.index)
        except Exception as e:
            raise HTTPException(status_code=500, detail=str(e)) from e


@router.get("/api/get_xlsx_sheet_names", tags=["excel_reader"], response_model=list[str])
async def get_excel_sheet_names(path: str, current_user=Depends(get_current_active_user)) -> list[str] | None:
    """Retrieves the sheet names from an Excel file."""
    validated_path = workspace.checked_data_path(path, current_user.id if current_user else None)
    sheet_names = excel_file_manager.get_sheet_names(validated_path)
    if sheet_names:
        return sheet_names
    else:
        raise HTTPException(404, "File not found")


@router.post("/validate_db_settings")
def validate_db_settings(
    database_settings: input_schema.DatabaseSettings, current_user=Depends(get_current_active_user)
):
    """Validates that a connection can be made to a database with the given settings."""
    try:
        sql_source = create_sql_source_from_db_settings(database_settings, user_id=current_user.id)
        sql_source.validate()
        return {"message": "Query settings are valid"}
    except Exception as e:
        raise HTTPException(status_code=422, detail=str(e)) from e


@router.post("/db_databases", tags=["db_connections"], response_model=list[str])
def get_db_databases(
    database_settings: input_schema.DatabaseSettings, current_user=Depends(get_current_active_user)
) -> list[str]:
    """Returns the databases a node may pick on this connection; empty for a dialect with one database."""
    try:
        return list_db_databases(database_settings, user_id=current_user.id)
    except Exception as e:
        raise HTTPException(status_code=422, detail=str(e)) from e


@router.post("/db_schemas", tags=["db_connections"], response_model=list[str])
def get_db_schemas(
    database_settings: input_schema.DatabaseSettings, current_user=Depends(get_current_active_user)
) -> list[str]:
    """Returns available schema names for the given database connection.

    With ``database_name`` set, a dialect that browses databases (Snowflake) lists that database's schemas.
    """
    try:
        return list_db_schemas(database_settings, user_id=current_user.id)
    except Exception as e:
        raise HTTPException(status_code=422, detail=str(e)) from e


@router.post("/db_tables", tags=["db_connections"], response_model=list[str])
def get_db_tables(
    database_settings: input_schema.DatabaseSettings, current_user=Depends(get_current_active_user)
) -> list[str]:
    """Returns available table names for the given database connection and optional schema.

    When schema_name is provided, returns plain table names.
    When schema_name is not provided, returns schema-qualified names (schema.table) across all
    accessible schemas (skipping any that the user cannot read).
    With database_name set, the schema is browsed as database.schema.
    """
    try:
        return list_db_tables(database_settings, user_id=current_user.id)
    except Exception as e:
        raise HTTPException(status_code=422, detail=str(e)) from e


# Template Endpoints


@router.get("/templates/", tags=["templates"])
def list_templates():
    """Returns metadata for all available flow templates."""
    from flowfile_core.templates import get_all_template_metas

    return get_all_template_metas()


@router.get("/templates/ensure_available/", tags=["templates"])
def ensure_templates_available():
    """Downloads template flow YAMLs from GitHub if not already cached locally.

    Called by the frontend on first visit to the templates page to ensure
    templates are available even when running from a PyPI install (no repo checkout).
    """
    from flowfile_core.templates import get_flow_yaml_filenames
    from flowfile_core.templates.data_downloader import ensure_flow_yamls

    try:
        ensure_flow_yamls(get_flow_yaml_filenames())
        return {"status": "ok"}
    except RuntimeError as e:
        raise HTTPException(status_code=502, detail=str(e)) from e


@router.post("/templates/{template_id}/create", tags=["templates"])
def create_from_template(template_id: str, current_user=Depends(get_current_active_user)) -> int:
    """Instantiates a template as a new flow session.

    Downloads required CSV data files from GitHub if not already cached locally,
    then creates a flow from the template definition.

    The new flow is not registered in the catalog: the only path available to register is
    the temp file this route unlinks on the way out, so doing so minted a permanently
    dangling row. Saving the flow files it.
    """
    import logging as _logging

    import yaml

    from flowfile_core.templates import get_template_flowfile_data, get_template_required_files
    from flowfile_core.templates.data_downloader import ensure_template_data

    _tpl_logger = _logging.getLogger("flowfile_core.templates.create")
    _tpl_logger.info(
        "create_from_template START: template_id=%s user_id=%s", template_id, getattr(current_user, "id", None)
    )

    try:
        required_files = get_template_required_files(template_id)
        _tpl_logger.info("required_files for %s: %s", template_id, required_files)
    except ValueError as e:
        _tpl_logger.warning("template not found: %s (%s)", template_id, e)
        raise HTTPException(status_code=404, detail=str(e)) from e
    except Exception as e:
        _tpl_logger.exception("unexpected error resolving required_files for %s", template_id)
        raise HTTPException(
            status_code=500,
            detail=f"get_template_required_files({template_id}) failed: {type(e).__name__}: {e}",
        ) from e

    try:
        resolved_files = ensure_template_data(required_files)
        _tpl_logger.info("resolved_files: %s", {k: str(v) for k, v in resolved_files.items()})
    except RuntimeError as e:
        _tpl_logger.exception("ensure_template_data raised RuntimeError for %s", template_id)
        raise HTTPException(status_code=502, detail=str(e)) from e
    except Exception as e:
        _tpl_logger.exception("ensure_template_data raised unexpected for %s", template_id)
        raise HTTPException(
            status_code=502,
            detail=f"ensure_template_data failed: {type(e).__name__}: {e}",
        ) from e

    try:
        data_dir = next(iter(resolved_files.values())).parent
        flowfile_data = get_template_flowfile_data(template_id, data_dir)
    except Exception as e:
        _tpl_logger.exception("get_template_flowfile_data failed for %s", template_id)
        raise HTTPException(
            status_code=502,
            detail=f"get_template_flowfile_data({template_id}) failed: {type(e).__name__}: {e}",
        ) from e

    import uuid

    from shared.storage_config import storage

    flows_dir = storage.flows_directory
    user_id = current_user.id if current_user else None

    flow_stem = flowfile_data.flowfile_name.replace(" ", "_").lower()
    temp_path = flows_dir / f"{flow_stem}_{uuid.uuid4().hex[:8]}.yaml"
    try:
        try:
            with open(temp_path, "w", encoding="utf-8") as f:
                yaml.dump(flowfile_data.model_dump(), f, default_flow_style=False, allow_unicode=True)
            flow_id = flow_file_handler.import_flow(temp_path, user_id=user_id)
        except Exception as e:
            _tpl_logger.exception("import_flow failed for template %s (temp=%s)", template_id, temp_path)
            raise HTTPException(
                status_code=502,
                detail=f"import_flow failed: {type(e).__name__}: {e}",
            ) from e
    finally:
        temp_path.unlink(missing_ok=True)

    _tpl_logger.info("create_from_template OK: template_id=%s flow_id=%s", template_id, flow_id)
    return flow_id
