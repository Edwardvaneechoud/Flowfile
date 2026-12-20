# Notebook pop-out

From `flowfile_frontend/CLAUDE.md`.

**Notebook pop-out** (`views/PopoutWindow/NotebookWindowView.vue` on the top-level route `/notebook?flow=<id>`, outside `AppLayout`): the code dock's "Pop out" button (`usePopout("notebook")`) closes the dock and `CodeGenerator.vue` renders `NotebookPoppedOutStub` (Show window / Bring back) instead of a second `NotebookPanel` while `isPoppedOut("notebook", flowId)`; `adoptReturn` reopens the dock in notebook mode on that flow, switching the designer to it and to its route first when needed (the shell's `return_popout_window` emits `popout-window-returned` on `main` and focuses it).
Open windows are re-adopted after a designer reload (desktop: `listPopoutWindows`; web: the announce-and-adopt in `popout-windows.md`, for every kind); Pop out opens the named window with an empty URL first, so a live pop-out is focused, never reloaded.
The view's hooks: `onReload` → `bumpGraphVersion()` (no canvas to reload), `onRekey` closes the old flow's notebook tab, `beforeReturn` is the unpushed-edits confirm; it calls `notebookStore.setPersistence(false)` so this window neither restores nor overwrites the designer's catalog tabs (`flowfile.notebook.v1`).
`NotebookPanel`'s `host="window"` hides the kernels router-link and "Run and preview on canvas"; the panel's hooks act on the pop-out's own stores.
Unpushed cell edits die with the window ("Return to designer" asks first; the stub's Bring back cannot).
