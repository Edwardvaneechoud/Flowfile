# flowfile_worker/pool.py

From `flowfile_worker/CLAUDE.md`.

`flowfile_worker/pool.py` — warm process pool (boot size: `FLOWFILE_WORKER_POOL_SIZE` env override > UI-saved `<internal storage>/worker_pool.yaml` (`initial_pool_size()`, written on every `POST /pool`) > the default — **on with 4 members on every platform** via `default_pool_size()`): `TaskPool`/`PoolMember` parent-side lifecycle + `member_loop` child entrypoint.
Members inherit their `Value`/`Array`/queues at spawn (Windows: sharedctypes can't travel through queues) and always put one `(_TASK_DONE, payload)` envelope per task, so the drain never guesses which ops produce results.
Runtime-resizable via `GET/POST /pool` (routes.py; core admin-gates access through `/system/worker_pool`, surfaced as a live dashboard on the frontend's Compute page → admin-only Backends tab's Default worker card: warm/busy tiles, `active_tasks` from status_dict, lifetime `tasks_completed`, per-member pid/state/tasks/RSS table) — growth prewarms immediately, shrink retires idle members now and busy ones at next checkin.
Like every `routes.py` endpoint, `/pool` requires the `X-Flowfile-Internal` token (see Key patterns); core additionally admin-gates it through `/system/worker_pool`.
Members are spawned `daemon=True`: mp's atexit terminates daemons but *joins* non-daemons, and an idle member blocks in `task_q.get()` forever — a non-daemon member would hang any process (pytest, embedding) that exits without running the lifespan shutdown.
Import-lean by contract — every pool child imports it (`test_pool.py::TestModuleHygiene`).
