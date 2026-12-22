# telemetry.py

From `shared/CLAUDE.md`.

`telemetry.py` — opt-in anonymous usage telemetry client.
Gate order (each short-circuits): `FLOWFILE_TELEMETRY` falsy kill switch → `TESTING=True` → no endpoint resolves (`FLOWFILE_TELEMETRY_ENDPOINT` override → baked-in `DEFAULT_ENDPOINT`, ships `https://events.flowfile.app/events`) → `telemetry.yaml` consent (commented YAML under `storage.base_directory`, atomic `os.replace` write like `worker_pool.yaml`; declining drops the install id).
Payloads are allowlist-only (the `EVENTS` table + a uuid4 `event_id` per envelope, frozen bucket/prop value sets — never user-typed content); delivery is a bounded queue + lazy `telemetry-flush` daemon thread through the module-level `_post` httpx seam (httpx and yaml imported lazily, never at module level — worker import-purity).
`_send` reports its outcome: a transient failure (dead socket, timeout, non-2xx that is not 413/422) appends the batch to `telemetry_spool.jsonl` beside the consent file via the stdlib-only `telemetry_spool.py`, and the daemon drains it oldest-first before the live queue at thread start (≤100 events / ≤250 KiB per batch, 16 MiB FIFO + 30-day caps, purged by `set_consent(False)`, which also discards the in-memory queue and bumps `_spool_generation` so `_drain_spool` re-reads consent and the generation at every batch boundary while `_send` re-reads the gate itself) — so delivery is at-least-once and the CLI exit budget is `flush(0.3)`.
A 2xx carrying a non-zero `rejected` count logs a warning (`_warn_on_rejected`): it means the deployed collector's schema is older than this client's, and those events are gone.
`app_version` comes from `shared._version.get_version()`, never `importlib.metadata`, because the Docker images install with `--no-root`.
`_spool_file` is a monkeypatchable seam like `_settings_file`; every telemetry test fixture must redirect both.
Deliberately NOT exported from `shared/__init__.py`; import `shared.telemetry` directly.
