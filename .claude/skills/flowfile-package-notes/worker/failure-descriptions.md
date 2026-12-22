# Failure descriptions lead with the exception class name

From `flowfile_worker/CLAUDE.md`.

**Failure descriptions lead with the exception class name** and are written only through `task_errors.py` — `record_task_failure(error_message, progress, e)` records `describe_exception(e)` (`"ClassName: message"`, no double prefix, never a dotted module path) and then flips progress to `-1`, in that order, because the parent reads the buffer the moment it sees `-1`.
The exception object dies with the child, so this string is the *only* class signal core gets: `flow_node/models.py::recover_error_class` splits it on the first colon and keeps an `isidentifier()` head, which is what makes a worker-offloaded node report `ComputeError` instead of a bare `Exception`.
`BaseFetcher.get_result` recovers the class from that same prefix, so it is load-bearing for **every** fetcher path (sampler, output writer, ML, custom node, readers/writers), not just the two `_do_execute_remote` sites — changing the format degrades all of them to a bare `RemoteExecutionError`, which telemetry then buckets as `OtherError`.
A job run in process (`run_inline`) keeps the object too: `record_task_failure` keeps it inside `keeping_failures()`, the job's `Status._raised` (private, never serialised) holds it, and `service._failure` raises the 500 from it, so the embedded adapter's typed error has it at the root of its causes while the 500's detail stays the same.
Handlers therefore catch `BaseException` (a pyo3 `PanicException` is not an `Exception`) and re-raise anything that is not an `Exception` right after recording, so the child still dies exactly as before — only no longer silently.
`record_task_failure_text` is the no-prefix escape hatch: the two catalog-edit tasks whose `STALE_WRITE:`/`EDIT_INVALID:` sentinels `routes.py::_raise_typed_edit_error` matches by prefix, and the custom-node dry run, which prefixes itself and then appends a traceback.
