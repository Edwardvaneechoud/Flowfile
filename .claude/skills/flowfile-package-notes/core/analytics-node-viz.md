# flowfile_core/flowfile/analytics/

From `flowfile_core/CLAUDE.md`.

`flowfile_core/flowfile/analytics/` — the Explore Data node's Graphic Walker surface.
`node_viz.py` puts it on the **same worker-backed compute path as catalog visualizations**, as a `kind="plan"` source: each fields or chart request is a `viz_session` operation, with `FLOWFILE_COMPUTE_PROTOCOL` on, on the backend that holds the node's result (`results.result_ref.backend_id`) when its handshake verdict offers `viz_session`, else on `registry.backend(WORKER_BACKEND_ID)` (`local`, the worker embedded in this process, declares it and charts a node it holds on a session of its own), any backend without it refusing the node at placement (`flow_node/requirements.py`, `execution/placement.py::place`), and on `registry.backend(WORKER_BACKEND_ID)` whatever the flow's location with it off, its `VizSessionPayload` carrying the node's LazyFrame, the session key and the request, and `WorkerBackend` serialises the plan and ships it through `trigger_visualize_fields`/`trigger_visualize_query`, returning the worker's answer as `OpResult.metadata` (an unreachable worker is `ComputeUnavailable`, an error answer the transport's `RuntimeError`, which the analysis routes turn into a 502); the worker child holds the plan lazily and `polars_gw` runs each chart against it.
**Nothing is materialised** — snapshotting the node to Arrow IPC first turns a 294 MB Parquet into 4.9 GB to answer queries Polars serves off the Parquet in ~0.04 s.
**No rows ever reach the browser** either; `analytics_processor.py` returns fields + saved specs only.
Session key = `sha256(plan_bytes)[:16]` + `flow.latest_run_info.start_time` (never `flow_id` — `create_unique_id()` regenerates it every flow open), decided in `node_viz.viz_request` with the cloud refusal before anything is sent.
Cloud-backed plans are refused: the blob carries the connection's credentials frozen at build time (`$ffsec$`-encrypted inside an `EncryptedCredentialProvider`).
Readiness (the 422 gate) is `node.results.resulting_data`, **not** `node_stats.has_completed_last_run` — the latter is skipped in performance mode.
