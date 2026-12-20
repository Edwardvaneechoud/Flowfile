# flowfile_core/auth/

From `flowfile_core/CLAUDE.md`.

`flowfile_core/auth/` — JWT (`jwt.py`), API keys (`api_key.py`), passwords (`password.py`).
The DB-touching auth dependencies (`get_current_user`, `get_user_or_internal_service`) are **plain `def` on purpose** — as `async def` a pool wait blocked the event loop and turned pool exhaustion into multi-minute freezes.
**No JWTs in URLs:** `GET /logs/{flow_id}` authenticates by header like every other route and serves only flows in the caller's session; no auth dependency reads a query-string token, and uvicorn's access log still redacts any `access_token` query value a stale client sends (`configs/access_log.py`, installed in `main.run`).
The only log *write* route is `POST /raw_logs`, and it takes no person's sign-in: `routes/logs.py::_raw_log_kernel` admits the worker, which signs it with `X-Internal-Token` and names no user, so its lookup is unscoped, and a kernel, which signs with its own token and acts for its owner, so a flow another user has open (`flow_file_handler.held_by_another_user`) answers it 404 like a missing one, while a flow no user holds stays writable; a rejected post logs one warning per process (`_warn_unsigned_raw_log`) naming the causes: core without `FLOWFILE_INTERNAL_TOKEN`, a kernel image that predates signed posts, or a kernel token that is no longer good (`_raw_log_kernel` calls `calling_kernel` itself, since a dependency's 401 would be raised before the warning).
Non-electron lookups go through `_resolve_token_user`, a 60 s per-process TTL cache keyed by username (misses not cached); every user-row mutation calls `invalidate_user_cache(<pre-edit username>)`.
DB-querying routes are `def` unless they genuinely await.
