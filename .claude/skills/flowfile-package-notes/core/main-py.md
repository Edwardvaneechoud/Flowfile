# flowfile_core/main.py

From `flowfile_core/CLAUDE.md`.

`flowfile_core/main.py` — FastAPI app, lifespan (scheduler/kernel/local-model shutdown), CORS (Tauri origin regex + explicit dev/Docker origins), all router mounts, and the canvas notebook's runner, installed at import right after the notebook router (`install_notebook_runner()`), so every `TestClient(main.app)` has it without entering the lifespan.
Its `RequestValidationError` handler answers FastAPI's own 422 shape (`{"detail": [{type, loc, msg, ctx}]}`) without each error's `input`, which repeats the request body (a token, a secret's value); single-file mode's worker routes, mounted on this app, answer through it too.
Its `--run-flow` verb is checked at the top of the file, **before** the router imports and the import-time `storage.cleanup_directories()` sweep, so a run child never deletes cache/temp entries the live core still references; `multiprocessing.freeze_support()` runs before that check, as the worker's entry has it, so in a frozen build a multiprocessing child that re-enters the file (each job's child a run starts, the resource tracker) runs its own code and exits instead of starting a second serving core or running the flow again; the run verb lives in `flowfile_core/run_flow_cli.py` (`tests/test_run_flow_cli.py` pins that the sweep is skipped).
