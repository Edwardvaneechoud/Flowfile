# Edit-time formula checks walk the same chain

From `flowfile_core/CLAUDE.md`.

**Edit-time formula checks walk the same chain.** `_extensions/real_time_interface.check_expression_chain(schema, [FunctionInput(...)])` resolves each entry by running `apply_formula_entries` itself against an empty LazyFrame (data-free) and translating `FormulaEntryError` into a positional `ExpressionIssue`, so the editor and the engine cannot drift and returns one positional issue slot + one accumulated schema per entry.
Each step also **collects** that zero-row frame, because `collect_schema` alone accepts the `.dt`/`.str`/`.list` namespaces unexamined (`format_date` on a text column resolves clean and only fails on collect); that failure goes through the same `classify_polars_error`, so the extra depth costs no wording drift.
**Cascade suppression is load-bearing**: a failing entry still contributes its declared output column (String under Auto), so one broken row does not light up every row below it.
Blank expression ⇒ no issue and no column; blank output name ⇒ `config`; a duplicate output name warns (`duplicate`) on the later entry without blocking the run; an unclassifiable failure yields no issue at all.
`settings_validation._formula_chain_issues` consumes it and drops `missing_column` issues (the column phase reports those, having subtracted earlier entries' outputs); it labels a single-entry node `Invalid formula:` and a multi-entry one `Formula N ("name"):`, matching `str(FormulaEntryError(...))` — both prefixes come from `formula_entries.entry_label`.
`settings_validation.node_formula_chain_issue` is the chain counterpart of `node_expression_issue`: the first `type`/`parse` entry, which is what `add_formula` returns as `(False, message)` and what the executor's `_raise_on_invalid_expression` gate raises on, so a formula node fails at itself rather than at a downstream sink.
