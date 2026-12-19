# ruff: noqa: E402
from __future__ import annotations

import asyncio
import ipaddress
import logging
import os
import signal
import sys
import threading
from contextlib import asynccontextmanager

# Frozen builds re-enter this file for multiprocessing helpers (the resource tracker): divert them first.
if __name__ == "__main__":
    import multiprocessing

    multiprocessing.freeze_support()

# Headless run child: dispatch before the router imports and the storage sweep below.
if __name__ == "__main__" and "--run-flow" in sys.argv:
    from flowfile_core.run_flow_cli import main as _run_flow_main

    sys.exit(_run_flow_main(sys.argv))

import uvicorn
from fastapi import BackgroundTasks, FastAPI, HTTPException, Request
from fastapi.encoders import jsonable_encoder
from fastapi.exceptions import RequestValidationError
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from starlette.concurrency import run_in_threadpool

from flowfile_core import change_feed
from flowfile_core import telemetry as core_telemetry
from flowfile_core.ai import record as ai_record
from flowfile_core.ai import router as ai_router
from flowfile_core.ai.admin_routes import router as ai_admin_router
from flowfile_core.ai.policy_routes import router as ai_policy_router
from flowfile_core.ai.record_routes import router as ai_record_router
from flowfile_core.artifacts import router as artifacts_router
from flowfile_core.assistant.build_routes import router as assistant_build_router
from flowfile_core.assistant.knowledge_routes import router as assistant_knowledge_router
from flowfile_core.assistant.routes import router as assistant_router
from flowfile_core.auth.jwt import shared_token_valid
from flowfile_core.configs.access_log import install_access_log_redaction
from flowfile_core.configs.settings import (
    SERVER_HOST,
    SERVER_PORT,
)
from flowfile_core.delta_sharing.errors import SharingError
from flowfile_core.events import publish
from flowfile_core.flowfile.execution import registry as compute_registry
from flowfile_core.kernel import router as kernel_router
from flowfile_core.lsp.admin_routes import router as lsp_admin_router
from flowfile_core.lsp.routes import router as lsp_router
from flowfile_core.ml import router as ml_router
from flowfile_core.notebook.runner import install_notebook_runner
from flowfile_core.routes.api_consumers import router as api_consumers_router
from flowfile_core.routes.auth import router as auth_router
from flowfile_core.routes.catalog import router as catalog_router
from flowfile_core.routes.catalog_samples import router as catalog_samples_router
from flowfile_core.routes.catalog_semantic import router as catalog_semantic_router
from flowfile_core.routes.cloud_connections import router as cloud_connections_router
from flowfile_core.routes.cloud_delta import router as cloud_delta_router
from flowfile_core.routes.community_github import router as community_github_router
from flowfile_core.routes.community_nodes import router as community_nodes_router
from flowfile_core.routes.compute_backends import router as compute_backends_router
from flowfile_core.routes.converters import router as converters_router
from flowfile_core.routes.custom_node_mounts import router as custom_node_mounts_router
from flowfile_core.routes.delta_sharing import manage_router as delta_sharing_manage_router
from flowfile_core.routes.delta_sharing import protocol_router as delta_sharing_protocol_router
from flowfile_core.routes.delta_sharing import sharing_error_response
from flowfile_core.routes.external_catalogs import router as external_catalogs_router
from flowfile_core.routes.file_manager import router as file_manager_router
from flowfile_core.routes.flow_api import data_router as flow_api_data_router
from flowfile_core.routes.flow_api import management_router as flow_api_management_router
from flowfile_core.routes.flow_merge import router as flow_merge_router
from flowfile_core.routes.ga_connections import router as ga_connections_router
from flowfile_core.routes.hub_client import router as hub_client_router
from flowfile_core.routes.kafka import router as kafka_router
from flowfile_core.routes.logs import router as logs_router
from flowfile_core.routes.node_requests import router as node_requests_router
from flowfile_core.routes.notebook import router as notebook_router
from flowfile_core.routes.notifications import router as notifications_router
from flowfile_core.routes.project import router as project_router
from flowfile_core.routes.public import router as public_router
from flowfile_core.routes.routes import router
from flowfile_core.routes.search import router as search_router
from flowfile_core.routes.secrets import router as secrets_router
from flowfile_core.routes.sharepoint_connections import router as sharepoint_connections_router
from flowfile_core.routes.shares import router as shares_router
from flowfile_core.routes.snowflake import router as snowflake_router
from flowfile_core.routes.storage_browser import router as storage_browser_router
from flowfile_core.routes.system_backups import router as system_backups_router
from flowfile_core.routes.system_exchange import router as system_exchange_router
from flowfile_core.routes.system_worker import router as system_worker_router
from flowfile_core.routes.telemetry import router as telemetry_router
from flowfile_core.routes.user_defined_components import router as user_defined_components_router
from flowfile_core.routes.user_groups import router as user_groups_router
from flowfile_core.scheduler import FlowScheduler, get_scheduler, set_scheduler
from shared import server_extension
from shared.parent_watcher import start_parent_death_watcher
from shared.run_completion import reap_orphaned_runs
from shared.run_logs import cleanup_old_logs
from shared.storage_config import storage

storage.cleanup_directories()

if "FLOWFILE_MODE" not in os.environ:
    os.environ["FLOWFILE_MODE"] = "electron"

should_exit = False
server_instance = None
serving_port: int | None = None
"""The port ``run`` serves on, which a server's extension is told while it serves; ``None`` outside ``run``."""


@asynccontextmanager
async def shutdown_handler(app: FastAPI):
    """Handles the graceful startup and shutdown of the FastAPI application.

    This context manager ensures that resources, such as log files and kernel
    containers, are cleaned up properly when the application is terminated.
    A server's extension runs what it runs while core serves, on the port it
    serves on (``server_extension``'s ``serving``).
    """
    # Ensure scheduler and subprocess loggers are visible on stdout (Electron pipes this)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(name)s: %(message)s")

    print("Starting core application...")

    # Mint the internal token before any CLI child spawns, else it mints its own and 401s on callbacks.
    try:
        from flowfile_core.auth.jwt import get_internal_token

        get_internal_token()
    except ValueError as exc:
        logging.getLogger(__name__).warning("Internal service token unavailable: %s", exc)

    # Runs whose process died would stay "active" and block every relaunch; must never fail startup.
    try:
        reaped = reap_orphaned_runs()
        if reaped:
            print(f"Reaped {reaped} orphaned flow run(s)")
    except Exception:
        logging.getLogger(__name__).exception("Startup orphaned-run reap failed")

    try:
        removed = cleanup_old_logs()
        if removed:
            print(f"Removed {removed} expired log file(s)")
    except Exception:
        logging.getLogger(__name__).exception("Startup log retention sweep failed")

    try:
        closed = ai_record.close_interrupted()
        if closed:
            print(f"Closed {closed} AI record(s) a stopped process left running")
        removed = ai_record.sweep()
        if removed:
            print(f"Removed or cleared {removed} expired AI record(s)")
    except Exception:
        logging.getLogger(__name__).exception("Startup AI record sweep failed")

    publish("app_started")
    stop_extension = server_extension.call("serving", "core", serving_port, app)

    # Only auto-start scheduler if explicitly opted in via env var
    if os.environ.get("FLOWFILE_SCHEDULER_ENABLED", "").lower() in ("true", "1", "yes"):
        scheduler = FlowScheduler()
        await scheduler.start()
        set_scheduler(scheduler)
        print("Flow scheduler started")

    # Off the request path: the kernel manager's first construction makes slow Docker daemon calls.
    if os.environ.get("FLOWFILE_KERNEL_WARMUP", "1").lower() in ("true", "1", "yes"):
        threading.Thread(target=_warm_kernel_manager, name="kernel-manager-warmup", daemon=True).start()

    try:
        yield
    finally:
        print("Shutting down core application...")
        if stop_extension is not None:
            stop_extension()
        change_feed.close_all()

        # Stop scheduler
        scheduler = get_scheduler()
        if scheduler is not None:
            await scheduler.stop()
            set_scheduler(None)
            print("Flow scheduler stopped")

        print("Cleaning up core service resources...")
        _shutdown_kernels()
        _shutdown_local_model()
        await asyncio.sleep(0.1)  # Give a moment for cleanup


def _warm_kernel_manager():
    """Best-effort kernel-manager construction; Docker-absent machines skip quietly."""
    try:
        from flowfile_core.kernel import get_kernel_manager

        get_kernel_manager()
        print("Kernel manager warmed up")
    except Exception as exc:
        print(f"Kernel manager warm-up skipped: {exc}")


def _shutdown_kernels():
    """Stop all running kernel containers during shutdown."""
    try:
        from flowfile_core.kernel import get_kernel_manager_if_initialized

        manager = get_kernel_manager_if_initialized()
        if manager is not None:
            manager.shutdown_all()
    except Exception as exc:
        print(f"Error shutting down kernels: {exc}")


def _shutdown_local_model():
    """Stop the optional local LLM server (if running) during shutdown."""
    try:
        from flowfile_core.ai.local_model import manager as local_model_manager

        local_model_manager.stop()
    except Exception as exc:
        print(f"Error stopping local model: {exc}")


app = FastAPI(
    title="Flowfile Backend",
    version="0.1",
    description="Backend for the Flowfile application",
    lifespan=shutdown_handler,
)


@app.exception_handler(RequestValidationError)
async def request_validation_without_input(request: Request, exc: RequestValidationError) -> JSONResponse:
    """FastAPI's 422 without each error's ``input``, which repeats the request body (a token, a secret's value)."""
    errors = [{key: value for key, value in error.items() if key != "input"} for error in exc.errors()]
    return JSONResponse(status_code=422, content={"detail": jsonable_encoder(errors)})


# Web, Docker and dev origins; the regex below matches the Tauri shell's per-OS origins.
origins = [
    "http://localhost",
    "http://localhost:5173",
    "http://localhost:3000",
    "http://localhost:8080",
    "http://localhost:8081",
    "http://localhost:8082",
    "http://localhost:4173",
    "http://localhost:4174",
    "http://localhost:63578",
    "http://127.0.0.1:63578",
]

app.add_middleware(
    CORSMiddleware,
    allow_origins=origins,
    allow_origin_regex=r"^(tauri|http|https)://(tauri\.localhost|localhost(:\d+)?)$",
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)
app.add_middleware(change_feed.ClientOriginMiddleware)

app.include_router(public_router)
app.include_router(router)
app.include_router(catalog_samples_router)
app.include_router(catalog_router)
app.include_router(external_catalogs_router)
app.include_router(catalog_semantic_router)
app.include_router(search_router)
# Flow-as-API: public key-authenticated data endpoint + JWT management endpoints.
app.include_router(flow_api_data_router)
app.include_router(flow_api_management_router)
app.include_router(api_consumers_router)
app.include_router(delta_sharing_manage_router)
app.include_router(delta_sharing_protocol_router)
app.add_exception_handler(SharingError, sharing_error_response)
app.include_router(artifacts_router)
app.include_router(ml_router)
app.include_router(logs_router, tags=["logs"])
app.include_router(auth_router, prefix="/auth", tags=["auth"])
# Group-based sharing (multi-user mode only; both routers 404 in electron mode).
app.include_router(user_groups_router, prefix="/user-groups", tags=["user-groups"])
app.include_router(shares_router, prefix="/shares", tags=["shares"])
app.include_router(secrets_router, prefix="/secrets", tags=["secrets"])
app.include_router(notifications_router, prefix="/notifications", tags=["notifications"])
app.include_router(project_router, prefix="/project", tags=["project"])
app.include_router(cloud_connections_router, prefix="/cloud_connections", tags=["cloud_connections"])
app.include_router(storage_browser_router, prefix="/storage_browser", tags=["storage_browser"])
app.include_router(cloud_delta_router, prefix="/cloud_storage/delta", tags=["cloud_delta"])
app.include_router(ga_connections_router, prefix="/ga_connections", tags=["ga_connections"])
app.include_router(sharepoint_connections_router, prefix="/sharepoint_connections", tags=["sharepoint_connections"])
app.include_router(snowflake_router, prefix="/snowflake", tags=["snowflake"])
app.include_router(kafka_router)
app.include_router(user_defined_components_router, prefix="/user_defined_components", tags=["user_defined_components"])
app.include_router(custom_node_mounts_router, prefix="/custom-node-mounts", tags=["custom_node_mounts"])
app.include_router(community_nodes_router, prefix="/community_nodes", tags=["community_nodes"])
app.include_router(community_github_router, prefix="/community_nodes/github", tags=["community_nodes"])
app.include_router(hub_client_router, prefix="/hub_client", tags=["hub_client"])
app.include_router(flow_merge_router)
for _extension_router, _extension_prefix in server_extension.call("routers", "core", default=()):
    app.include_router(_extension_router, prefix=_extension_prefix, tags=["server_extension"])
app.include_router(kernel_router, tags=["kernels"])
app.include_router(lsp_router, tags=["lsp"])
app.include_router(file_manager_router, prefix="/file_manager", tags=["file_manager"])
app.include_router(converters_router, prefix="/converters", tags=["converters"])
app.include_router(node_requests_router, prefix="/node_requests", tags=["node_requests"])
app.include_router(notebook_router, prefix="/notebook", tags=["notebook"])
install_notebook_runner()
app.include_router(telemetry_router)
app.include_router(ai_router, prefix="/ai", tags=["ai"])
app.include_router(ai_record_router, prefix="/ai", tags=["ai"])
app.include_router(ai_policy_router, prefix="/ai", tags=["ai"])
app.include_router(assistant_router, prefix="/ai/assistant", tags=["ai"])
app.include_router(assistant_build_router, prefix="/ai/assistant", tags=["ai"])
app.include_router(assistant_knowledge_router, prefix="/ai/assistant", tags=["ai"])
# On /system, not /ai or /lsp, so an admin can flip a feature gate without passing it first.
app.include_router(ai_admin_router, prefix="/system", tags=["system"])
app.include_router(lsp_admin_router, prefix="/system", tags=["system"])
app.include_router(system_worker_router, prefix="/system", tags=["system"])
app.include_router(system_backups_router, prefix="/system", tags=["system"])
app.include_router(system_exchange_router, prefix="/system", tags=["system"])
app.include_router(compute_backends_router, tags=["compute_backends"])

core_telemetry.install(app)


def _supervising_shell(request: Request) -> bool:
    """Whether the caller can be the desktop shell that runs this server: a loopback peer, when a shell supervises it.

    The shell sets ``FLOWFILE_SUPERVISOR_PID`` for its sidecars only. Uvicorn takes the peer from ``X-Forwarded-For``
    behind a trusted (loopback) proxy, so behind a same-host proxy that sends none every client reads as loopback.
    That is why no server a shell does not supervise trusts the peer.
    """
    if not os.environ.get("FLOWFILE_SUPERVISOR_PID"):
        return False
    host = request.client.host if request.client else ""
    try:
        return ipaddress.ip_address(host).is_loopback
    except ValueError:
        return False


@app.post("/shutdown")
async def shutdown(request: Request, background_tasks: BackgroundTasks):
    """Shut the server down gracefully, for a caller with the internal token or for the desktop shell that runs it.

    The internal token, in ``X-Internal-Token`` as core's other internal routes take it, is accepted from any peer;
    without it only the supervising shell is (``_supervising_shell``), which posts from the same host and holds no
    token. Anything else is 403. The token is read on a pool thread, since its first read may load it from the
    store. Uvicorn is told to exit from a background task, once the answer has been sent.
    """
    token = request.headers.get("X-Internal-Token")
    if not (_supervising_shell(request) or await run_in_threadpool(shared_token_valid, token)):
        raise HTTPException(status_code=403, detail="Shutdown needs the internal token")
    background_tasks.add_task(trigger_shutdown)
    return {"message": "Server is shutting down"}


async def trigger_shutdown():
    """(Internal) Triggers the actual server shutdown.

    Waits for a moment to allow the `/shutdown` response to be sent before
    telling the Uvicorn server instance to exit.
    """
    await asyncio.sleep(1)
    if server_instance:
        _stop_server(server_instance)


def _stop_server(server: uvicorn.Server) -> None:
    """Ask uvicorn to exit. Open event streams are closed first: uvicorn waits for every
    connection before it runs the lifespan shutdown, and a stream would otherwise hold it."""
    change_feed.close_all()
    server.should_exit = True


class _Server(uvicorn.Server):
    """uvicorn handles SIGINT/SIGTERM itself while serving (``capture_signals``), so the streams
    are closed from its handler; ``signal_handler`` below only sees a signal outside ``serve``."""

    def handle_exit(self, sig, frame) -> None:
        change_feed.close_all()
        super().handle_exit(sig, frame)


def signal_handler(signum, frame):
    """Handles OS signals like SIGINT (Ctrl+C) and SIGTERM for graceful shutdown."""
    print(f"Received signal {signum}")
    if server_instance:
        _stop_server(server_instance)


def run(host: str = None, port: int = None):
    """Runs the FastAPI application using Uvicorn.

    This function configures and starts the Uvicorn server, setting up
    signal handlers to ensure a graceful shutdown. A storage dir marked for a
    server extension is served only with it loaded (``require_marked``). An
    extension takes a last step before requests are taken
    (``before_serving``); when it answers a socket it bound, the server serves
    on that socket, else uvicorn binds the port as it always has. It then marks
    the process as serving (``registry.mark_serving``), so its compute is never
    the worker embedded in it.

    Args:
        host: The host to bind the server to. Defaults to `SERVER_HOST` from settings.
        port: The port to bind the server to. Defaults to `SERVER_PORT` from settings.
    """
    global server_instance, serving_port

    if host is None:
        host = SERVER_HOST
    if port is None:
        port = SERVER_PORT
    server_extension.require_marked()
    sock = server_extension.call("before_serving", "core", host, port, app)
    compute_registry.mark_serving()
    print(f"Starting server on {host}:{port}")
    print(
        f"Compute backend {compute_registry.default_backend_id()!r}; "
        f"worker configured at {compute_registry.worker_url()}"
    )

    signal.signal(signal.SIGTERM, signal_handler)
    signal.signal(signal.SIGINT, signal_handler)

    config = uvicorn.Config(
        app,
        host=host,
        port=port,
        loop="asyncio",
    )
    install_access_log_redaction()
    server = _Server(config)
    server_instance = server
    serving_port = port

    # In desktop-sidecar mode, exit if the Tauri shell dies without reaping us.
    start_parent_death_watcher(lambda: _stop_server(server))

    print("Starting core server...")
    print("Core server started")

    try:
        server.run(sockets=[sock] if sock is not None else None)
    except KeyboardInterrupt:
        print("Received interrupt signal, shutting down...")
    finally:
        server_instance = None
        serving_port = None
        print("Server has shut down.")


if __name__ == "__main__":
    run()
