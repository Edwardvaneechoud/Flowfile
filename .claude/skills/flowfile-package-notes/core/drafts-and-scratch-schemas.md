# Unregistered drafts & scratch schemas

From `flowfile_core/CLAUDE.md`.

**Unregistered drafts & scratch schemas:** `POST /editor/create_flow/` takes two independent switches — `persist` (write the YAML) and `register_in_catalog` (mint the `FlowRegistration` row).
Quick-create sends `register_in_catalog=false`, so a draft has no `source_registration_id` — no run history, schedules or API publishing until it is filed.
**First run promotes it** (`routes/routes.py`, before execution): it re-registers any unregistered flow and materialises the file when missing, so a deleted registration comes back if the flow is run again — making a deliberate deletion durable needs a tombstone (open follow-up).
Drafts accrete under the app-managed scratch schemas `General > {Unnamed Flows | Python Editor}`, swept in bulk by `POST /catalog/namespaces/{id}/cleanup_flows` → `CatalogService.cleanup_scratch_namespace` (restricted server-side to those two names; enumerates through the access filter, deletes row-by-row via the gated `delete_flow`, so artifact-bearing and unmanageable rows are kept and counted as `kept`).
A Save-As to the catalog discards the scratch file it left only when no registration outside those two schemas names it (`catalog_helpers.filed_outside_scratch_schemas`), so a quick-created flow moved into a schema of its own keeps its file.
**App-managed schemas must be `is_public=True`** — seeded ones get it in `init_db.py`, and lazily created ones (`Python Editor`, via `_ensure_general_child`) do too, with `create_default_catalog_namespace` repairing pre-existing private rows; a private one is invisible to every user but General's owner in multi-user mode.
