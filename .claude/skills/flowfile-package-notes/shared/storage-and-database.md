# storage_config.py

From `shared/CLAUDE.md`.

`storage_config.py` — `FlowfileStorage` + the `storage` singleton; single source of truth for every on-disk path.
`get_database_url()` resolves `FLOWFILE_DATABASE_URL`, then `FLOWFILE_DB_PATH`, then the test/default SQLite file.
`database.py` owns portable engine creation and SQLite file detection; explicit overrides disable legacy imports.
`cloud_connection_record(connection_id, user_id)` reads one `cloud_storage_connections` row and its secrets' ciphertext by id, with whether `user_id` may use it now (`usable`: the owner, or a member of a group with a `use` or `manage` grant on it, whatever `FLOWFILE_MODE` the reading process has; `secrets` empty when not), so a removed share or an id SQLite gave another person's connection never resolves; the columns that rule reads (`_CLOUD_CONNECTION_ACCESS`) are part of the worker contract.
`create_catalog_engine` gives file-backed SQLite a wide fail-fast pool (`SQLITE_POOL_ARGS`: 20+30, 5 s — the default 5+10/30 s pool froze core under a 15-request page load) and never alters the file (the legacy-DB import reads through it; `test_migration.py::test_old_db_not_modified`).
**Use `get_catalog_engine()` (cached per URL) for ad-hoc DB access** — `run_completion`, `notifications.processor` and core's `database/connection.py` share it, and it alone switches a file catalog to `journal_mode=WAL`; a `create_catalog_engine()` per call leaks a pooled connection unless disposed.
