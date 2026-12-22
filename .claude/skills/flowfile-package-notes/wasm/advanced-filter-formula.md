# An advanced filter is a flowfile formula, not Python

From `flowfile_wasm/CLAUDE.md`.

**An advanced filter is a flowfile formula, not Python.** `build_filter` hands `advanced_filter` to the same `_to_expr` (`simple_function_to_expr`) the formula node uses — which is literally the function `flowfile_core` imports as `to_expr`, so the two engines cannot disagree.
Consequences: the expression package is micropip-installed on demand (`SINGLE_INPUT_PACKAGES.filter` in `flow-store.ts`, advanced mode only), schema propagation maps `filter` to `_schema_identity` (a filter never changes the schema, and data-free propagation cannot count on the package being installed), `FilterSettings.vue` has a Basic/Advanced switch that keeps **both** halves so switching modes discards neither and its advanced mode embeds `components/common/ExpressionEditor.vue` — the Formula node's two-pane CodeMirror editor (fields/functions sidebar, autocomplete, highlighting, on-demand package load), extracted out of `FormulaSettings.vue` so both nodes share one editor object — and the Polars export emits `simple_function_to_expr(...)` rather than the raw string.
The plain-Python flavour still refuses it (a `list[dict]` cannot evaluate a formula), so its fixtures live in `POLARS_ONLY_FIXTURES` + `CORE_ONLY_FIXTURES`, never `PARITY_FIXTURES`.
**The expression still does not travel in a share link**: polars-expr-transformer ≤0.6.0 had a live escape (`standardize_quotes` requoted `'a"b'` to `"a"b"` unescaped, then `Classifier.get_pl_func` `eval`ed it).
`EXPR_TRANSFORMER_PACKAGE` now pins a release past it and `tests/python/test_build_helpers.py::test_filter_advanced_expr_does_not_evaluate_python` is a plain regression test, so core's placeholder demotion for advanced filters can be reconsidered.
