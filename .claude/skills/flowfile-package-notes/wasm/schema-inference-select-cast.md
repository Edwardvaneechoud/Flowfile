# src/stores/schema-inference.ts

From `flowfile_wasm/CLAUDE.md`.

`src/stores/schema-inference.ts` — pure-TS output-schema inference (no Python) for live previews; returns `null` for `polars_code`/`formula`/`pivot`/joins-without-right-schema (can't infer → triggers lazy execution).
Also owns the **select cast contract** both generators read: `canonicalCastType` (the engine's `polars_type_from_name` in TS — core's friendly aliases resolve, a parametrised name matches on its base, an unknown name means *no* cast rather than core's silent String) and `selectCastTarget`.
The engine casts when the declared type differs from the column's **live** dtype (core's own rule, so a core flow whose select entries all carry a dtype still only casts the changed ones); a generator has no schema, so it reads `data_type_change` — which is defined as exactly that comparison, is stamped by both editors' panels, and rides in both flow-file dialects.
`inferSelectSchema` has the schema, so it uses the comparison.
The flag is also what keeps a cast alive: `flow-store.ts`'s `syncNodeSettingsWithSchema` restamps every select entry's `data_type` from the incoming schema on each propagation, **except** where `data_type_change` is set — without that exception a chosen (or imported) cast is silently reverted one schema tick after it is applied.
