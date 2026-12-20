# Catalog save-target pickers must use composables/useWritableNamespaces.ts

From `flowfile_frontend/CLAUDE.md`.

**Catalog save-target pickers must use `composables/useWritableNamespaces.ts`** (`writableSchemaNamespaces` for store-tree dropdowns, `writableSchemaOptions`/`pruneNonWritable` for self-fetched trees, `isWritableNamespace` for tree rows): it strips system schemas and every namespace the person may not write into so users are never offered a save target the backend will 403.
Writability is `writableBy`: a row marked `can_write: false` is never offered, this machine's or a hub's; otherwise core's `can_write` on this machine's tree rows (false for a `use` grant and for a granted item's breadcrumb, true for a public namespace even under a catalog shared at `use`), else the `access` stamp read as `canManage` does (a hub's rows, a tree without the field); a picker that builds its own `{access}` object passes the row's `source` and `can_write` too.
The tree's Add schema, Register table and Register flow follow `can_write` as well.
The Catalog Writer's schema list (`catalogPick.ts::namespaceOptions`) has its own reading and follows `can_write: false` for a hub's rows only: such a schema is not `writable` and is `readOnly`, so `writeBlock` greys it.
It never greys this machine's own schemas, since core lets a person who manages a table overwrite or append it in a schema they may only use.
Read pickers (catalog reader, apply-model, run-flow, open dialogs) must NOT be filtered this way.
Catalog write failures toast via `catalogSaveErrorMessage` (`composables/saveError.ts`), which maps 403 to a friendly read-only message.
