# Separate FastAPI service on **port 63579**

From `flowfile_worker/CLAUDE.md`.

Separate FastAPI service on **port 63579** (`configs.DEFAULT_SERVICE_PORT`).
Core (port 63578) is its only client, in two shapes: beside core as the desktop sidecar or the Docker container, called over HTTP (`Core + Worker`); embedded in a process with no worker beside it, a scheduled run, `flowfile run flow` or Flowfile in Python, where core's `EmbeddedWorkerBackend` calls `service.py`'s bodies directly with no port (`Core(Worker)`).
The pip server embeds it the same way and also mounts these routers under `/worker`.
A worker on another host needs what `docs/users/deployment/remote-worker.md` (repo root) lists; the protocol it serves is `docs/for-developers/compute-protocol.md`.
With `FLOWFILE_COMPUTE_PROTOCOL` on, core's default, its `WorkerBackend` speaks the versioned `/v1` wire (`protocol_routes.py`, `/v1/ws/submit`); core still calls the task routes for the Delta operations, the visualisation session, the catalog services, the custom-node dry run and the handshake (`GET /capabilities` and its plugin probe), and for everything with the flag off: core's `subprocess_operations.py` POSTs serialized Polars LazyFrames to `WORKER_URL/submit_query/` and polls `/status/{id}`, or streams over `/ws/submit`.
