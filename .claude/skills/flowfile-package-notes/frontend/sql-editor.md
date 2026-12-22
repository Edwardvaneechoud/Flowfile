# Catalog SQL editor

From `flowfile_frontend/CLAUDE.md`.

Catalog SQL editor (`views/CatalogView/SqlEditorPanel.vue`, store `stores/sql-editor-store.ts` + `sql-editor-store-persistence.ts`): query tabs are **browser-only drafts** (localStorage `flowfile.sql-editor.v1`: tab text/names, editor height, row limit; run history keeps its older `flowfile_sql_history` key).
**A query is stored by saving it as a query virtual table** — the toolbar marker says which: "Draft · kept in this browser only" or "Saved as <table>" / "edited since saved". Saving links the tab (`link.savedQuery` = what the table holds); a linked tab's button becomes **Update virtual table** (`PUT /catalog/query-virtual-tables/{id}`, the backend re-validates the SQL; a 404 unlinks back to a draft), and TableDetailPanel's **Edit SQL** reopens a table via `openVirtualTable` (focusing an already-linked tab so its edits survive; `Open SQL` as an unlinked draft without manage access).
Duplicates are always unlinked, so two tabs never update one table.
Results and run state live in the store (rows `markRaw`), never in storage, and survive leaving the SQL tab; a run's response lands on the tab that started it (`runSeq` guard).
The CodeMirror instance is keyed per tab so undo never crosses tabs (caret is restored from a module-scope map).
The inline tab-rename input needs `@keydown.stop`: el-tabs closes a closable tab on Backspace/Delete anywhere inside its label.
