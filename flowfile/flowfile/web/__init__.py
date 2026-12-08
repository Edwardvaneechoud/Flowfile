"""
flowfile/web/__init__.py
Web interface for Flowfile.
Extends the flowfile_core FastAPI app to serve the Vue.js frontend
and includes worker functionality.
"""

import asyncio
import os
import re
import sys
import time
import webbrowser
from pathlib import Path

from fastapi import FastAPI, Request, Response
from fastapi.responses import FileResponse, HTMLResponse, RedirectResponse
from fastapi.routing import iter_route_contexts
from fastapi.staticfiles import StaticFiles
from starlette.middleware.base import BaseHTTPMiddleware

from shared.server_extension import BASE_PATH_VARIABLE

static_dir = Path(__file__).parent / "static"

_BASE_PATH_CHARACTERS = re.compile(r"[A-Za-z0-9._~/-]*")
_HEAD_TAG = re.compile(rb"<head(\s[^>]*)?>", re.IGNORECASE)
_STATIC_FOLDERS = ("css", "js", "img", "fonts", "icons", "images")
_OWN_ADDRESSES = ("ui", "assets", *_STATIC_FOLDERS, "favicon.ico", "flowfile.svg", "single_mode", "worker")
# The desktop's Content-Security-Policy (flowfile_frontend/src-tauri/tauri.conf.json), kept equal by a test.
CONTENT_SECURITY_POLICY = (
    "default-src 'self' https://apis.google.com; "
    "connect-src 'self' http://127.0.0.1:* http://localhost:* https://accounts.google.com "
    "https://apis.google.com https://api.github.com ipc: http://ipc.localhost; "
    "script-src 'self' 'unsafe-inline' 'unsafe-eval' blob: https://apis.google.com; "
    "style-src 'self' 'unsafe-inline'; "
    "font-src 'self' data:; "
    "img-src 'self' data: blob: https://*.tile.openstreetmap.org; "
    "worker-src 'self' blob:; "
    "frame-src 'self' https://accounts.google.com; "
    "form-action 'none'; "
    "base-uri 'none'"
)


def base_path() -> str:
    """The sub-path a reverse proxy serves this server under, from ``FLOWFILE_BASE_PATH``: ``/a/b``, or ``""``.

    The value gets one leading slash and no trailing one. It may hold only letters, digits and ``. _ ~ - /``, with
    no ``//`` and no ``.`` or ``..`` segment, so it is the same path in a browser's address bar and in the page it
    is written into; any other value raises ``ValueError`` with the sentence the server refuses to start with.
    """
    value = os.environ.get(BASE_PATH_VARIABLE, "")
    segments = value.split("/")
    if not _BASE_PATH_CHARACTERS.fullmatch(value) or "//" in value or "." in segments or ".." in segments:
        raise ValueError(
            f"Not serving: {BASE_PATH_VARIABLE} must be a path such as /tools/flowfile, made only of letters, "
            f"digits and . _ ~ - /, with no // and no . or .. segment, not {value!r}."
        )
    path = value.strip("/")
    return f"/{path}" if path else ""


def _served_base_path(app: FastAPI) -> str:
    """``base_path()``, refused with ``ValueError`` when it begins like one of ``app``'s own addresses.

    The server strips the base path from every request that begins with it, so a base path whose first segment, or
    the segment after a leading ``api``, is the first segment of a route also strips a request to that route that
    comes without it: ``/ui`` turns ``/ui/`` into ``/``. ``/api`` on its own is checked as ``api``, since a request
    to a route under ``/api`` reaches it as ``/api/api/...`` and would lose both. The routes are those ``app`` holds
    now and those ``extend_app`` adds; a route whose first segment is a parameter matches no base path and is skipped.
    """
    prefix = base_path()
    segments = prefix.strip("/").split("/")
    first = segments[1] if len(segments) > 1 and segments[0] == "api" else segments[0]
    if not first:
        return prefix
    routes = {(route.path or "").lstrip("/").split("/", 1)[0] for route in iter_route_contexts(app.routes)}
    taken = routes.union(_OWN_ADDRESSES)
    if first in taken:
        raise ValueError(
            f"Not serving: {BASE_PATH_VARIABLE} {prefix} collides with this server's own address /{first}, whose "
            "requests the server would then take for requests under the base path."
        )
    return prefix


def _index_with_base_path(index_path: Path, prefix: str) -> HTMLResponse:
    """The editor's ``index.html`` with a ``flowfile-base-path`` meta tag in its ``<head>``.

    The page reads the tag to send its calls to ``<prefix>/api``. A meta tag is data, so a Content Security Policy
    lets it through. No ``<base>`` tag: with one the router writes its addresses against it and drops the page's path.
    """
    meta = f'<meta name="flowfile-base-path" content="{prefix}">'.encode()
    page = index_path.read_bytes()
    head = _HEAD_TAG.search(page)
    at = head.end() if head else 0
    return HTMLResponse(page[:at] + meta + page[at:])


class StripApiPrefixMiddleware(BaseHTTPMiddleware):
    """Middleware that strips the base path and then the /api prefix from incoming requests.

    In unified mode (flowfile run ui), the frontend uses /api/ as its base URL
    (intended for nginx reverse proxy in Docker). This middleware makes those
    requests work by stripping the /api prefix so they match the backend routes.

    Behind a reverse proxy under a sub-path (``FLOWFILE_BASE_PATH``) a request may arrive with that path or with it
    already stripped by the proxy; both reach the same route.
    """

    def __init__(self, app, prefix: str = ""):
        super().__init__(app)
        self.prefix = prefix

    async def dispatch(self, request: Request, call_next):
        path = request.scope["path"]
        if self.prefix and (path == self.prefix or path.startswith(self.prefix + "/")):
            path = path[len(self.prefix) :] or "/"
        if path.startswith("/api/") or path == "/api":
            path = path[4:] or "/"
        request.scope["path"] = path
        return await call_next(request)


def extend_app(app: FastAPI):
    """
    Extend the flowfile_core FastAPI app with routes to serve the Vue.js frontend
    and worker functionality.
    """
    prefix = _served_base_path(app)
    app.add_middleware(StripApiPrefixMiddleware, prefix=prefix)

    def index_page(index_path: Path):
        """The editor's page: its own bytes without a base path, with the base path's meta tag with one, and the
        desktop's Content-Security-Policy as a header."""
        page = _index_with_base_path(index_path, prefix) if prefix else FileResponse(index_path)
        page.headers["Content-Security-Policy"] = CONTENT_SECURITY_POLICY
        return page

    if (static_dir / "index.html").is_file():
        app.state.editor_path = "/ui"

    if static_dir.exists():
        if (static_dir / "assets").exists():
            app.mount("/assets", StaticFiles(directory=str(static_dir / "assets")), name="assets")

        for dir_name in _STATIC_FOLDERS:
            dir_path = static_dir / dir_name
            if dir_path.exists() and dir_path.is_dir():
                app.mount(f"/{dir_name}", StaticFiles(directory=str(dir_path)), name=dir_name)

    @app.get("/favicon.ico", include_in_schema=False)
    async def favicon():
        """Serve the favicon.ico file"""
        favicon_path = static_dir / "favicon.ico"
        if favicon_path.exists():
            return FileResponse(favicon_path)
        return Response(status_code=404)

    @app.get("/flowfile.svg", include_in_schema=False)
    async def svg_logo():
        """Serve the SVG logo file"""
        svg_path = static_dir / "flowfile.svg"
        if svg_path.exists():
            return FileResponse(svg_path, media_type="image/svg+xml")
        return Response(status_code=404)

    @app.get("/single_mode")
    async def in_single_mode() -> bool:
        from flowfile_core.configs.settings import SINGLE_FILE_MODE

        return bool(SINGLE_FILE_MODE)

    @app.get("/ui", include_in_schema=False)
    async def web_ui_root():
        """Serve the main index.html file for the web UI"""
        index_path = static_dir / "index.html"
        if index_path.exists():
            return index_page(index_path)
        return {"error": "Web UI not installed. Build the frontend and install it in the package."}

    @app.get("/ui/{path:path}", include_in_schema=False)
    async def serve_vue_app(path: str):
        """Serve a file of the built editor; ``/ui/`` and ``/ui/index.html`` are its page.

        The editor routes by the address's hash (``#/…``), so no other path below ``/ui/`` is a page of it. Such a
        path, like one that leaves the editor's folder (``/ui//etc/hosts``, ``..``), answers a redirect to the
        editor's root: the page loads its files relative to its own path, which they would miss below ``/ui/``.
        The ``Location`` is relative, ``./`` or ``../`` once per slash, so it holds behind any prefix.
        """
        root = static_dir.resolve()
        index_path = root / "index.html"
        file_path = (root / path).resolve()
        if not path or file_path == index_path:
            if index_path.is_file():
                return index_page(index_path)
            return {"error": "Web UI not installed. Build the frontend and install it in the package."}
        if file_path.is_file() and file_path.is_relative_to(root):
            return FileResponse(file_path)
        return RedirectResponse("../" * path.count("/") or "./")

    include_worker_routes(app)

    return app


def include_worker_routes(app: FastAPI):
    """
    Include worker routes from flowfile_worker for simplified deployments.
    This creates a unified API that serves both the web UI and processes the worker operations.

    Under ``/worker`` it mounts the legacy REST routes, the ``/v1`` routes and ``/v1/ws/submit``, each
    behind its own token and version checks. The legacy ``/ws/submit`` is not mounted.

    The mounted worker runs in core's process and sees core's files, so this sets
    ``FLOWFILE_WORKER_LOCAL_FILES`` and the worker declares the ``file`` scheme.

    Core's own compute does not go through the mount: in single-file mode the registry's ``worker`` is
    that same worker, called directly. The mount serves callers that still post to a worker URL
    (``registry.worker_url()``).
    """
    try:
        from flowfile_worker import CACHE_DIR, mp_context
        from flowfile_worker.protocol_routes import router as protocol_router
        from flowfile_worker.routes import router as worker_router
        from flowfile_worker.streaming import v1_streaming_router

        @app.on_event("shutdown")
        async def shutdown_worker():
            """Clean up worker resources on shutdown"""
            print("Cleaning up worker resources...")
            for p in mp_context.active_children():
                try:
                    p.terminate()
                    p.join()
                except Exception as e:
                    print(f"Error cleaning up process: {e}")

            try:
                CACHE_DIR.cleanup()
            except Exception as e:
                print(f"Error cleaning up cache directory: {e}")

            await asyncio.sleep(0.1)

        app.include_router(worker_router, prefix="/worker")
        app.include_router(protocol_router, prefix="/worker")
        app.include_router(v1_streaming_router, prefix="/worker")
        app.state.worker_path = "/worker"
        os.environ["FLOWFILE_WORKER_LOCAL_FILES"] = "1"

        print("Worker functionality included in unified API")

    except ImportError as e:
        print(f"Worker module could not be imported, running without worker functionality: {e}")
        print("This is normal for lightweight deployments that don't need data processing.")


def start_server(host="127.0.0.1", port=63578, open_browser=True):
    """
    Start the flowfile_core FastAPI app with the web UI routes and worker functionality.
    This function is a wrapper around flowfile_core.main.run().

    It sets single-file mode: flows compute on the worker embedded in this process. ``run`` marks the
    process as serving, so the worker's jobs run in its pool or a child, never in the serving process.
    ``FLOWFILE_WORKER_POOL_SIZE`` sizes the pool. ``host`` and ``port`` are where it serves; a
    server bound to every address (``0.0.0.0``) is reached from this machine on the loopback address.
    ``CORE_HOST`` and ``CORE_PORT`` are set to that address before any worker child starts, so the children
    send their logs to this server, wherever it serves, and not to the default port.

    A host other machines reach needs ``FLOWFILE_MODE=docker``, where everyone signs in with a password; in the
    default mode, where the editor signs in whoever reaches it as this machine's administrator, any host but a
    loopback one exits with code 2 before anything is served.
    """
    if "FLOWFILE_MODE" not in os.environ:
        os.environ["FLOWFILE_MODE"] = "electron"

    from flowfile_core.configs import settings
    from shared.net import is_loopback_host

    if not settings.is_server_mode() and not is_loopback_host(host):
        print(
            f"Not serving on {host}, which other machines reach: outside FLOWFILE_MODE=docker the editor signs in "
            "whoever reaches it as this machine's user; see "
            "https://edwardvaneechoud.github.io/Flowfile/users/deployment/cli.html",
            file=sys.stderr,
        )
        raise SystemExit(2)

    from flowfile_core.main import app as core_app
    from flowfile_core.main import run

    try:
        _served_base_path(core_app)
    except ValueError as refused:
        print(refused, file=sys.stderr)
        raise SystemExit(2) from None

    local = "127.0.0.1" if host in ("0.0.0.0", "::") else host
    if ":" in local and not local.startswith("["):
        local = f"[{local}]"
    settings.OFFLOAD_TO_WORKER.value = True
    settings.SINGLE_FILE_MODE.value = True
    settings.WORKER_URL = f"http://{local}:{port}/worker"
    os.environ["CORE_HOST"], os.environ["CORE_PORT"] = local, str(port)

    extend_app(core_app)

    if open_browser:
        time.sleep(5)
        webbrowser.open_new_tab(f"http://{local}:{port}/ui")

    print("\n" + "=" * 60)
    print("    FlowFile - Visual ETL Tool (Unified Mode)")
    print(f"    Web UI: http://{local}:{port}/ui")
    print(f"    API Docs: http://{local}:{port}/docs")
    print("=" * 60 + "\n")

    run(host=host, port=port)
