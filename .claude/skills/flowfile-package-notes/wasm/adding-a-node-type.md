# Adding a node type

From `flowfile_wasm/CLAUDE.md`.

**Adding a node type** touches: the palette + `SUPPORTED_NODE_TYPES` in `src/config/nodeCatalog.ts` (the settings-panel map in `Canvas.vue` is typed `satisfies Record<SupportedNodeType, …>`, so vue-tsc fails until both agree; `tests/unit/node-catalog.test.ts` pins the palette↔list partition, and core's share-link manifest is regenerated from this file via `make wasm_node_manifest` at the repo root — CI fails on drift), `getSettingsComponent` in `Canvas.vue`, `nodeDescriptions.ts`, a `*Settings.vue` panel, `NODE_TYPES`/types in `src/types/index.ts`, an `execute_<type>` Python fn in the matching `src/pyodide/engine/nodes_*.py` module (re-exported from `engine/__init__.py`'s `__all__`), a `case` in `executeNode` (`flow-store.ts`), and usually `useCodeGeneration.ts` + `schema-inference.ts`.
For `usePlainPythonGeneration.ts` you always add a `NODE_EXPLANATIONS` entry (a test fails without one) and *optionally* an emitter + `PLAIN_HANDLERS` row — with no emitter the node becomes a done-by-the-canvas passthrough note, which is the right call for anything expression-driven.
The Polars walkthrough flavour also wants a `POLARS_DOC_FOR_NODE` entry (blurb + reference link) for its Why tab.
An emitter also needs a `CONCEPT_FOR_NODE` entry pointing at a `CONCEPTS` key (also test-enforced), because the walkthrough shows the pattern, not the node.
