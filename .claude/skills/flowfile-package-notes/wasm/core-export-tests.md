# tests/unit/flowfile-core-export.test.ts

From `flowfile_wasm/CLAUDE.md`.

`tests/unit/flowfile-core-export.test.ts` and `tests/unit/core-execution-parity.test.ts` cover the export: the first pins the shape and proves the file opens in a real `flowfile_core`, the second builds every shared fixture through the real store, exports it through the real download path, and has core `run_graph()` it — then diffs the rows against the browser engine.
Both find their interpreter by probing for `import flowfile_core...` with `FLOWFILE_STORAGE_DIR` pointed at a temp dir, so the import's migrations never touch a real catalog DB, and both skip cleanly without one.
The execution suite opens and runs all 49 flows in **one** Python process (the import costs seconds) and compares rows **unordered** — the two engines reach the same rows by different plans and neither promises the other's order.
Every fixture now matches.
Two markers exist for when one does not, and both are **stale-guarded** — if the situation changes, the test fails and says which side moved.
`coreDivergence` (a reason string) means core reproduces different rows, and the suite requires the difference to still be there; it currently has **no users**, so it is unexercised and can rot.
`bothRefuse` means neither engine will run the flow, and the suite asserts both refusals carry the expected phrase — a single string when the two messages share one, or `{core, engine}` when they do not.
A fixture the engine refuses also leaves `PARITY_FIXTURES` for `CORE_ONLY_FIXTURES`: `engine_flow_runner.py` raises on a refused node, so the script-parity suites have no rows to diff and only the core suite reads it.
`tests/fixtures/wasm-export.yaml` is a saved flow in the shapes the settings panels actually write; `flowfile-core-export.test.ts` and `code-generation.test.ts` both read from it.
