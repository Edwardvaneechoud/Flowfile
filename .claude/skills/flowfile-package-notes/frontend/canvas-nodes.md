# src/renderer/app/components/nodes/

From `flowfile_frontend/CLAUDE.md`.

`src/renderer/app/components/nodes/` — VueFlow node wrappers; `node-types/elements/` has one subdir per node type (dozens of `.vue` settings components).
Two non-node canvas elements live here too: `GroupNode.vue` (visual groups, `composables/useNodeGroups.ts`) and `CommentNode.vue` (free-text canvas comments, `composables/useCanvasComments.ts` — its own `comment-<id>` VueFlow id namespace, zIndex between groups and nodes, double-click to edit, `NodeResizer` for size, added from the pane context menu's **Add comment**).
Comment nodes are not nodes: `Canvas.vue` guards the settings/data/copy paths with `isCommentNodeId`, sends their `remove` change as a `delete_comment` op in the same removal batch as the tick's nodes and edges (the ✕ button and the Delete key both go through `removeNodes`), and drag-end persists them as `comment_bounds` in the same `update_layout` as node positions (`useNodeGroups.layoutForMovedNodes`, from `Canvas.onNodeDragStop` and the arrow-key nudge flush).
`importFlow` rebuilds them from `VueFlowInput.comments`.
`GenericNode.vue` and `composables/useDragAndDrop.ts` resolve them via `import.meta.glob` + a string-interpolated path.
`getComponents.ts` is unrelated — it lazy-loads only `elements/manualInput/*.vue` editor cells.
