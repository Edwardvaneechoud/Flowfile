# Library only

From `flowfile_frame/CLAUDE.md`.

Library only — no server/CLI of its own.
Usage: `import flowfile_frame as ff`, build a graph, then `frame.collect()` (returns `pl.DataFrame`), `frame.save_graph("p.flowfile")`, or `open_graph_in_editor(frame.flow_graph)` (from `flowfile.api` in the `flowfile` package).
Backend modules load in the same process; no port is bound.
Nothing of `flowfile_worker` is imported until a node first submits to `local`: a run, or a node whose build needs the compute (Polars Code and SQL with the compute protocol on, a pivot's values); the registry then makes the worker embedded in this process, whose jobs run here.
A Polars Code node over rows held in memory (a frame made from a dict, say) is computed and stored by that worker when the node is built, as the worker stores any such result, so a function in its code that fails on those rows fails the build, not `collect()`; a lazy result over a source stays a plan until collected.
The worker's own log lines for a node reach only the node logger's stream handler (stderr): a process that runs the jobs itself posts nothing to core's `/raw_logs` (`flowfile_worker/flow_logger.py`), so no flow log file gets them.
`tests/test_lazy_start.py` pins `import flowfile` within a time budget, and the import and the building of a frame of plan nodes at no worker module, no resource tracker and no child.
