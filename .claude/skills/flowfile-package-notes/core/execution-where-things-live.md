# Where things live

From `flowfile_core/CLAUDE.md`.

**Where things live.** `protocol.py`: `ComputeBackend` (`runtime_checkable`) and its frozen value types (`ResultRef`, whose `kind` is `"table"` or `"blob"`, `SubmitHints`, `SubmitResult`, `OpResult`, `JobHandle`, `JobStatus`, `CredentialRef`) and the closed `OperationKind` enum.
`registry.py`: backends by id (`local` and `worker` built in, `worker:<name>` from a `compute_backends` row, others through the `flowfile.compute_backends` entry-point group), `default_backend_id()`, `set_default_override()`, `mark_serving()`/`serving()`, `headless_run()`/`headless()`, `fallback_backend_id()`, `worker_url()`, `child_env()`, `forget()`.
`context.py`: `ExecutionContext`, `current_context()`, `use_context()`.
`backends/worker.py`: `WorkerBackend`, the HTTP and WebSocket client of a worker.
`backends/embedded.py`: `EmbeddedWorkerBackend`, the same worker called in this process through `flowfile_worker/service.py`.
`payloads.py`: one frozen, keyword-only dataclass per operation kind, `op_payload()` and `unpack()`.
`placement.py`: `place()`, the two policies, `Placement`, `Refusal`, `Fallback`.
`exchange.py`: the exchange store and `ExchangeRun`; `configs/exchange_config.py` and `routes/system_exchange.py` configure it; `flow_graph/execution.py::BoundaryEdge` crosses one edge.
`flow_node/requirements.py::requirements_for` and `flow_node/executor.py::hints_for` describe a node to placement and to `submit`.
`errors.py`, the handshake and `bounded.py` have their own bullets below.
The call sites: `flow_graph/builders/{connectors,io,code,combine}.py`, `flow_graph/cloud.py::_write_cloud_delta`, `flow_graph/catalog_write.py::_handle_physical_table_write`, `kernel/execution.py::write_parquet_for_kernel`, the `/node/data/export` route, `catalog/compute.py::uses_worker`, `artifacts/publish.py`, and `manage/ephemeral_graph.py` with `subflow.py` for a Run Flow node.
