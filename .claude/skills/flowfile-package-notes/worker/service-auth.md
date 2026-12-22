# The service boundary is authenticated and loopback-bound

From `flowfile_worker/CLAUDE.md`.

**The service boundary is authenticated and loopback-bound.** Every `routes.py` and `/v1` endpoint and both WebSockets (`/ws/submit`, `/v1/ws/submit`) require the shared internal token in an `X-Flowfile-Internal` header (`auth.py`, enforced once as an `APIRouter(dependencies=...)` — never per endpoint, and never as app middleware, because single-file mode mounts these routers into core's app: `flowfile/web/__init__.py::include_worker_routes` mounts `routes.router`, the `/v1` router and `/v1/ws/submit` under `/worker`, not the legacy `/ws/submit`; a WebSocket route checks `websocket_authorized` itself and closes 1008 before accepting, because FastAPI fills no `Request` for a WebSocket).
The token is `FLOWFILE_INTERNAL_TOKEN`, else the `internal_token` entry core persists to the shared secure store, resolved lazily per request so a worker started before core minted it needs no restart; no token found means every request is rejected.
`internal_token.py` is the one resolver, shared by `auth.py` (verifying) and `flow_logger.py` (signing log posts), and stays stdlib-only at import because every spawned child loads it; the store fallback imports `secrets` (pydantic) only when the env var is absent.
The app-level `/docs` and `/openapi.json` are deliberately exempt — the Docker HEALTHCHECK and the Tauri readiness probe depend on them.
`POST /shutdown` takes the token from any peer (`auth.carries_internal_token`), and without it answers only the desktop shell's ladder, which holds no token: a loopback peer (`request.client.host` parsing as a loopback IP) of a worker the shell supervises (`FLOWFILE_SUPERVISOR_PID` set), 403 otherwise.
The peer is the one uvicorn reports, which its proxy-headers middleware takes from `X-Forwarded-For` when the socket peer is a trusted proxy (loopback by default), so behind a same-host proxy that sends no such header every client reads as loopback; that is why no other worker trusts the peer.
The router dependencies (`verify_internal_token`, `require_protocol_version`) are `async`, so a request never waits for a threadpool thread to be checked.
`DEFAULT_SERVICE_HOST` is `127.0.0.1` on every platform; the Docker `CMD` passes `--host 0.0.0.0` because core lives in another container.
The worker serves TLS itself when `FLOWFILE_WORKER_TLS_CERT` and `FLOWFILE_WORKER_TLS_KEY` are set; the token is code execution on the worker, so off a trusted network the transport is what protects it.
