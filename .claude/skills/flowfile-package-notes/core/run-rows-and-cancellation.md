# Run rows are keyed by flow_uuid

From `flowfile_core/CLAUDE.md`.

**Run rows are keyed by `flow_uuid`:** `repository._runs_of_registration` resolves registration-scoped run queries (run history, `has_active_run`) through `FlowRun.flow_uuid`, so a run row with a NULL uuid is invisible to core.
Every writer must stamp it — including the scheduler, whose `shared.models.FlowRun` mapping carries `flow_uuid` and copies it from the registration in `_maybe_launch`.
Runs whose subprocess died are closed by `shared.run_completion.reap_orphaned_runs()`, called best-effort in the core lifespan (before the embedded scheduler starts, so the two reaps never overlap on SQLite) and on every scheduler tick; it never touches `in_designer_run` rows, which are pid-less by nature.
**A run stopped on purpose is `cancelled`, not failed** (`FlowRun.cancelled`, migration 039, mirrored in `shared/models.py`): it keeps `success` False, so a reader that only knows the boolean still sees an ended, unsuccessful run, and the mark is read only with `success` False (`serializers.run_cancelled`; `FlowRunOut.cancelled`, `FlowRegistrationOut.last_run_cancelled`, `PaginatedFlowRuns.total_cancelled`, which `total_failed` leaves out).
`FlowRunService.cancel_run` closes only a run that has not ended (`repository.cancel_active_run`, a keyed conditional UPDATE that also stamps `notification_processed_at`) and signals the pid after the write, so a run that already ended keeps its outcome and no recycled pid is signalled; a run that reports its own end afterwards was not stopped by the cancel, so `shared.run_completion.complete_run` drops the mark and the cancel's notification stamp with an UPDATE keyed on the stored mark (`_drop_cancel_mark`, after its flush: a cancel can commit between the completion's load and its write), and core's `complete_run` writes `cancelled` even when it equals the loaded value.
A run cancelled before its pid was recorded is stopped by the start itself (`spawn_flow_run`, the scheduler's `_maybe_launch`: an ended row after the pid commit means `terminate_pid`).
In the engine a node the cancel stopped is marked (`NodeResult.cancelled`, `NodeResult.stop()`, decided by `FlowGraph._stopped_by_cancel`: the flag is set and the executor recorded no failure of the node's own, since a stopped job can leave its error text on the node's results; the executor's cancel branch reads the flow's flag too), and `get_run_info` derives the run from the rows for a run and a node fetch alike: stopped (a marked node, or stages left unrun) means `success` False, and `RunInformation.cancelled` unless a node failed on its own.
A cancel that arrives once every node has run changes nothing.
The reaper's closes and a failed spawn stay failures.
Tests: `tests/test_run_cancellation.py`.
