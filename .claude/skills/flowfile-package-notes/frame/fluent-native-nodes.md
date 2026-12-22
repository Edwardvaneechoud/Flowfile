# Fluent native nodes write no default description

From `flowfile_frame/CLAUDE.md`.

**Fluent native nodes write no default description** (the canvas generates its own; a rebuilt node must not carry text the canvas never had); polars-code fallbacks keep their derived labels.
`FlowFrame.polars_code(code | fn, *others)` places exactly one `polars_code` node.
A function is stored as written (function form: the comment lines above it, then the def), checked for a `return` and against the input count (`polars_code_parser.function_form_error`) and refused when it reads a module-level name the node does not provide; only `_polars_code_<n>` over `input_df` / `input_df_1..N` (the notebook's rendering of a snippet, `_is_snippet_function`) keeps the old body extraction (def line dropped, a lone `return <expr>` stores `<expr>`, a trailing `return output_df` dropped).
Core runs function-form code (`polars_code_parser.function_form`: exactly one top-level `def`) by calling the def with the inputs positionally as LazyFrames; `with_row_index(name, offset, group_by=)` is always one `record_id` node; list `on=` and a data-type selector (`ff.numeric()`, `ff.float_()`, `ff.string()`, `ff.date()`, `ff.all_()`: one per `transform_schema.UNPIVOT_DATA_TYPES`, named by `unpivot_selector_name`) take `unpivot`'s native path; `std()`/`var()` with `ddof=1` are native aggregations; `PythonScript(schemas=)` and `@python_script(returns=)` persist `NodePythonScript.output_schemas`.
Tests: `tests/test_fluent_native_nodes.py`.
