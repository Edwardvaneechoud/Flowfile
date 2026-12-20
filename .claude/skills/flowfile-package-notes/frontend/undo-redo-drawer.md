# Undo/redo and the settings drawer

From `flowfile_frontend/CLAUDE.md`.

**Undo/redo and the settings drawer.** A press (`UndoRedoControls.vue` → the pure, vitest-covered `views/DesignerView/historyAction.ts::prepareHistoryAction`) flushes pending edits and waits for the channel; with nothing to undo/redo and no pending drawer edits it does nothing and leaves the drawer open.
Otherwise it closes the drawer with `{ userEditsOnly: true }`, so the drawer's edits become the step undone; if that close save is refused the press stops and the drawer stays open with its draft (`editorStore.executeDrawCloseFunctionOnce(options, keepOnRefusal)` runs the close once and re-arms it on refusal; `executeDrawCloseFunction()` keeps the registration either way, for Run's pre-run save).
After undo/redo the canvas reloads and never patches itself back; `loadFlow` flushes pending edits once, waits for the queue, re-reads if `mutationGeneration()` moved, and keeps viewport and selection when reloading the same flow.
**Drawers never save on open.** The drawer session (`composables/settingsDrawerSession.ts`, created per node in `NodeSettingsDrawer.vue`) saves on close only the user's edits (any pointer/key/input event in the drawer body counts) plus, for a never-configured node, what the drawer shows. "Never configured" comes only from the live node's `NodeData.is_setup` in the GET `/node` response the component loaded — `setting_input` may be a display-only proposal (a generated join, a derived advanced filter) or a local default, so a component's draft never decides it.
