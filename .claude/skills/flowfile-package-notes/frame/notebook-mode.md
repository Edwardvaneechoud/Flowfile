# flowfile_frame/notebook.py

From `flowfile_frame/CLAUDE.md`.

`flowfile_frame/notebook.py` — notebook build mode (`notebook_mode()` / `enter()` / `exit()` / `current()`; the module docstring says what it changes), **context-local** (schema callbacks inherit it because `SingleExecutionFuture.start` runs them in a copy of the starting context).
`refuse()` covers the calls that write, register or run: `register_flow`, `set_flow_description`, `register_flow_with_catalog`, `RunFlow(<graph>)`, `custom_nodes.install`, placing a custom node class that is neither installed nor already registered (the process-wide node store is never written in the mode), the connection helpers and `ff.open_graph_in_editor`; the session graph's `run_graph`, deferred `collect()`, Polars-code writer fallbacks and `sink_*` raise directly.
`_activate` sets four context-local hooks: the mode, `flowfile_core.kernel.kernel_manager_refusal`, `flow_node.schema_prefetch_blocked` and `flow_graph.placement_check` (`_check_placement` runs `flowfile_core.notebook.prechecks.placement_refusal` as `_identity.current_user_id()`, recorded like `refuse()`).
A **sync** (`sync=True`: every `clean_run` and `notebook_cells.enter_snapshot_session`) also holds what `native.held_in_sync` names; plain `enter()` and `seed_session` are not syncs.
`exit()` releases the run's state (`NotebookMode.close`).
`RUN_LOCK` is the runner's to take (core's `NotebookRunner` does, on the request thread); the frame never takes it.
`_identity.current_user_id()` (the mode's user, else 1) is the one user-id hook, and `seed_session` and `clean_run` run only as an explicit `user_id` or the active mode's user, else raise `ValueError`.
Tests: `tests/test_notebook_mode.py`, `tests/test_notebook_isolation.py`.
