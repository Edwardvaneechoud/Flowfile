# AI bar in the code editors

From `flowfile_frontend/CLAUDE.md`.

**`features/ai/code/CodeHelpBar.vue`** is the one bar for every code editor, over `api/ai.api.ts::codeHelp` (core's `POST /ai/code_help`). Hosts: `PolarsCode.vue` and `SqlQuery.vue` (above the editor, context from `composables/useStepCodeHelp.ts`, whose error is the step's last run's), and the two notebook cells `CatalogNotebookCell.vue` and `pythonScript/NotebookCell.vue` (opened per cell).

- The host passes `context()`, read when a request goes, and `code`, the text on screen. The bar emits `use` with the whole new text; the host puts it in through the editor's own model, so the editor's undo takes it back. The bar never writes to an editor itself.
- One request per bar: a new one, Stop, closing and unmounting abort it, and an answer whose request is no longer the bar's is dropped.
- The bar is keyed by its step or cell, since a drawer and a cell component are reused for another one.
- `untouched` says the editor holds only the starting text (`DEFAULT_POLARS_CODE`, `DEFAULT_SQL_CODE`, `DEFAULT_PYTHON_SCRIPT_CODE`), which a request to write then sends as empty.
- A cell's bar is open while `cellPresentation(owner, cell).aiOpen`; `openCellAi(owner, cell, action)` opens it and, with an action, asks at once (Fix with AI). The bar takes that action through `takeCellAiStart`, which hands it over once: a cell can show in two editors, and a notebook left and reopened mounts its bars again. It is view state: never serialized.
- `kernelFrames.ts` asks the kernel for its frames with `resolve_lazy_frames`, which can read a file's first rows, so only on a person's press; the completion cache (`useDataframeSchemas.ts`) never does.
- The bar stops its key events (`@keydown.stop`): a cell runs on Ctrl+Enter and the canvas deletes on Backspace. An answer is scrolled into view inside its own scroller only (`findScrollParent`), never with `scrollIntoView`, which moves the page behind the panels.
- The change is one CodeMirror text (`CodeChangeView.vue` over the pure `codeHelp.ts::changeLines`).
- Tests: `features/ai/code/*.test.ts`.
