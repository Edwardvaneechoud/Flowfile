import asyncio
import ipaddress
import os
import signal
from contextlib import asynccontextmanager

import uvicorn
from fastapi import FastAPI, HTTPException, Request
from fastapi.encoders import jsonable_encoder
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse

from flowfile_worker import mp_context
from flowfile_worker.auth import carries_internal_token
from flowfile_worker.configs import FLOWFILE_CORE_URI, SERVICE_HOST, SERVICE_PORT, logger
from flowfile_worker.pool import task_pool
from flowfile_worker.protocol_routes import router as protocol_router
from flowfile_worker.routes import router
from flowfile_worker.streaming import streaming_router, v1_streaming_router
from shared import server_extension
from shared._version import get_version
from shared.parent_watcher import start_parent_death_watcher
from shared.storage_config import storage

should_exit = False
server_instance = None
serving_port: int | None = None
"""The port ``run`` serves on, which a server's extension is told while it serves; ``None`` outside ``run``."""


@asynccontextmanager
async def shutdown_handler(app: FastAPI):
    """Handle application startup and shutdown.

    A server's extension runs what it runs while the worker serves, on the port it serves on (``server_extension``'s
    ``serving``).
    """
    logger.info("Starting application...")
    stop_extension = server_extension.call("serving", "worker", serving_port, app)
    task_pool.prewarm()
    try:
        yield
    finally:
        logger.info("Shutting down application...")
        if stop_extension is not None:
            stop_extension()
        try:
            task_pool.shutdown()
        except Exception as e:
            logger.error(f"worker pool shutdown failed: {e}")
        try:
            from flowfile_worker.viz_sessions import viz_session_registry

            viz_session_registry.shutdown()
        except Exception as e:
            logger.error(f"viz registry shutdown failed: {e}")
        logger.info("Cleaning up worker resources...")
        for p in mp_context.active_children():
            try:
                p.terminate()
                p.join()
            except Exception as e:
                logger.error(f"Error cleaning up process: {e}")

        try:
            storage.cleanup_directories()
        except Exception as e:
            print(f"Error cleaning up cache directory: {e}")

        await asyncio.sleep(0.1)


app = FastAPI(lifespan=shutdown_handler)
app.include_router(router)
app.include_router(streaming_router)
app.include_router(protocol_router)
app.include_router(v1_streaming_router)
for _extension_router, _extension_prefix in server_extension.call("routers", "worker", default=()):
    app.include_router(_extension_router, prefix=_extension_prefix, tags=["server_extension"])


@app.exception_handler(RequestValidationError)
async def request_validation_without_input(request: Request, exc: RequestValidationError) -> JSONResponse:
    """FastAPI's 422 without each error's ``input``, which repeats the body (an export or import's presigned URI)."""
    errors = [{key: value for key, value in error.items() if key != "input"} for error in exc.errors()]
    return JSONResponse(status_code=422, content={"detail": jsonable_encoder(errors)})


@app.get("/health")
async def health() -> dict[str, str]:
    """Say the worker is up and which Flowfile release it runs, to any caller, with or without a token.

    A worker whose storage dir keeps a name as a controller's server (``server_extension.identity``) also says it,
    as ``node``: a controller that looks for a server that moved tells it by that name from another machine at the
    same private address on another network. Nothing more: the host, Python, Polars
    and the operations are in ``/v1/capabilities``, behind a token. Core never calls this route, so it is not part of
    the worker contract.
    """
    answer = {"status": "ok", "version": get_version()}
    identity = server_extension.identity()
    if identity is not None and identity.recorded_name is not None:
        answer["node"] = identity.recorded_name
    return answer


def _supervising_shell(request: Request) -> bool:
    """Whether the caller can be the desktop shell that runs this worker: a loopback peer, when a shell supervises it.

    The shell sets ``FLOWFILE_SUPERVISOR_PID`` for its sidecars only. Uvicorn takes the peer from ``X-Forwarded-For``
    behind a trusted (loopback) proxy, so behind a same-host proxy that sends none every client reads as loopback.
    That is why no worker a shell does not supervise trusts the peer.
    """
    if not os.environ.get("FLOWFILE_SUPERVISOR_PID"):
        return False
    host = request.client.host if request.client else ""
    try:
        return ipaddress.ip_address(host).is_loopback
    except ValueError:
        return False


@app.post("/shutdown")
async def shutdown(request: Request):
    """Shut the worker down gracefully, for a caller with the internal token or for the desktop shell that runs it.

    The internal token is accepted from any peer; without it only the supervising shell is (``_supervising_shell``),
    which posts from the same host and holds no token. Anything else is 403.
    """
    if not (carries_internal_token(request) or _supervising_shell(request)):
        raise HTTPException(status_code=403, detail="Shutdown needs the internal token")
    if server_instance:
        await asyncio.create_task(trigger_shutdown())
    return {"message": "Shutting down"}


async def trigger_shutdown():
    """Trigger the actual shutdown after responding to the client"""
    await asyncio.sleep(1)  # Give time for the response to be sent
    if server_instance:
        server_instance.should_exit = True


def signal_handler(signum, frame):
    """Handle shutdown signals"""
    logger.info(f"Received signal {signum}")
    if server_instance:
        server_instance.should_exit = True


def run(host: str = None, port: int = None):
    """Run the FastAPI app with graceful shutdown.

    A storage dir marked for a server extension is served only with it loaded (``require_marked``). An extension
    takes a last step before requests are taken (``before_serving``); when it answers a socket it bound, the worker
    serves on that socket. Otherwise uvicorn binds the port, as it always has.
    Serves TLS when ``FLOWFILE_WORKER_TLS_CERT`` and ``FLOWFILE_WORKER_TLS_KEY`` name a certificate and its key.
    """
    global server_instance, serving_port

    if host is None:
        host = SERVICE_HOST
    if port is None:
        port = SERVICE_PORT

    server_extension.require_marked()
    sock = server_extension.call("before_serving", "worker", host, port, app)

    from connectorx import __version__ as connectorx_version

    logger.info(f"ConnectorX version: {connectorx_version}")
    logger.info(f"Starting worker service on {host}:{port}")
    logger.info(f"Core service configured at {FLOWFILE_CORE_URI}")

    signal.signal(signal.SIGTERM, signal_handler)
    signal.signal(signal.SIGINT, signal_handler)

    tls_cert = os.environ.get("FLOWFILE_WORKER_TLS_CERT")
    tls_key = os.environ.get("FLOWFILE_WORKER_TLS_KEY")
    if tls_cert:
        logger.info(f"Serving TLS with the certificate {tls_cert}")

    config = uvicorn.Config(app, host=host, port=port, loop="asyncio", ssl_certfile=tls_cert, ssl_keyfile=tls_key)
    server = uvicorn.Server(config)
    server_instance = server
    serving_port = port

    # In desktop-sidecar mode, exit if the Tauri shell dies without reaping us.
    start_parent_death_watcher(lambda: setattr(server, "should_exit", True))

    logger.info("Starting server...")
    logger.info("Server started")

    try:
        server.run(sockets=[sock] if sock is not None else None)
    except KeyboardInterrupt:
        logger.info("Received interrupt signal, shutting down...")
    finally:
        server_instance = None
        serving_port = None
        logger.info("Server shutdown complete")


if __name__ == "__main__":
    import multiprocessing

    multiprocessing.freeze_support()
    run()
