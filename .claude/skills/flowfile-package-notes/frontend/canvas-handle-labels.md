# Canvas handle labels

From `flowfile_frontend/CLAUDE.md`.

**Canvas handle labels**: a node with >1 handle on a side gets a compact letter plus the declared name as the handle's native tooltip, derived in `utils/nodeHandles.ts` and rendered by `NodeWrapper.vue` (the only component with *labeled* `<Handle>`s — `GroupNode.vue` renders a plain unlabeled pair).
`outputHandle.ts::handleLetters` prefers each name's **initial** (join → L/R, filter split → P/F, gate else output → T/E) and falls back to positional A/B/C for the whole side when a name is missing, doesn't start alphanumeric, or two initials would collide — a duplicated letter is worse than an arbitrary one.
Two distinct backend fields feed this and must not be conflated: `NodeTemplate.input_labels` is the **static, display-only** per-type list (join → `["Left","Right"]`, custom nodes via `CustomNodeBase.input_labels`), while `NodeInput.input_names` is the **per-instance dynamic-handle** list for `run_flow` only — and `deriveHandles` branches on the latter, so putting static names in `input_names` turns index 0 into a bottom parameter handle and silently drops an input.
For a STATIC node that wants a bottom "parameter" pip (gate's control input), use the cosmetic `NodeTemplate.control_input_indices` instead — `buildInputHandles` renders marked indices as `kind: "parameter"`/`Position.Bottom` and `NodeWrapper.vue` already dispatches on `kind`; note the remaining lone side input then loses its letter chip (sideInputs.length rule) by design.
VueFlow's `<Handle>` drops fallthrough attrs, so the tooltip is applied with the local `v-native-title` directive, never a plain `:title` (and never on `.handle-label`, which is `pointer-events: none`).
