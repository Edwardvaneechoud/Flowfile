# Failure kind: environment vs task

From `flowfile_worker/CLAUDE.md`.

**Failure kind: environment vs task.** A failure of the worker's environment rather than the plan's data is raised as `task_errors.WorkerEnvironmentError` (`environment_failures()` wraps the plan deserialize and the IPC result write; `funcs._load_plan` also treats a schema-resolution failure as one only when `_is_load_failure` says the worker couldn't import a UDF's module (`ImportError`) or load a plugin library (`ComputeError: error loading dynamic library…`); every other schema error — missing column, missing or corrupt source file, a plugin rejecting its inputs — stays a task failure, because degrading would mark the node successful).
`record_task_failure` prefixes those descriptions with a `\x01` marker that every parent reader strips via `split_failure` (`streaming._read_error_message`, `spawner.handle_task`), publishing it as `Status.error_kind` and the WS error frame's `error_kind` (`"task"` | `"environment"`; the task time limit is `"environment"` too).
Core maps `"environment"` to `PlanRejected` and anything else — including a worker that sends no kind — to `TaskFailed` (`flowfile_core/flowfile/execution/errors.py::worker_failure`), on both the WS and REST paths; either fails the node, and nothing continues in core.
