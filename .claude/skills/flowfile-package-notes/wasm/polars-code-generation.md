# src/composables/useCodeGeneration.ts

From `flowfile_wasm/CLAUDE.md`.

`src/composables/useCodeGeneration.ts` — generates standalone Python/Polars scripts from a flow (CodeGenerator modal).
Exports `FlowToPolarsConverter`; only the members the plain-Python flavour overrides or calls are `protected`, the rest stay `private` — the protected set documents the actual subclass seam.
Also exports `explainNodePolars(options, nodeId)` for the drawer's "same step in Polars" block: whole-flow `convert()` then `explain(nodeId)`, which slices the node's **raw** (pre-fusion) emission from `nodeSpans` and renames it with `explainRename`, computed by `planExplainNames` as an **unfused** naming pass (all emissions as survivors) — the same pass the plain flavour uses, so the two stacked drawer blocks bind identical names (`filtered_1`/`filtered_2`), even where the fused script would have said `filtered`.
`explain()` saves/restores `lastNodeVar` around `applyRenames` (which mutates it).
**Its semantics are matched against `src/pyodide/engine/`, not against what Polars would do most naturally** — `unique` reads subset/keep *and* columns/strategy and always passes `maintain_order`, `select` orders by `position` and casts **before** the rename, non-strictly (`.cast(pl.X, strict=False)`, or `.str.to_date/to_datetime(strict=False)` for a temporal target — flowfile_core parses those from text rather than casting), a `group_by` grouping column carries its rename as an alias (and a group_by with no grouping column is a `select`), `concat` is `cast(pl.Utf8).str.join(",")`, `join` reads `join_type` before `how` and passes `suffix`, `sample_size` falls back to `head_input.n`, and **pivot mirrors `execute_pivot`** (group_by + `filter(...).first()` over the sorted distinct values) instead of calling `DataFrame.pivot`, because a native pivot folds an absent combination into a zero and cannot do several aggregations at once.
Pinned by `tests/unit/polars-codegen-parity.test.ts`.
