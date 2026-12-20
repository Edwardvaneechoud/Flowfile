---
name: flowfile-subsystem-contracts
description: The full cross-package contract text for each Flowfile subsystem, one file per subsystem (AI and the assistant, database and migrations, the shared layer, secrets and API keys, group sharing, custom and community nodes, conditional execution, browser share links, catalog CDC, Iceberg REST catalogs, cloud Delta, Python API native nodes, the canvas notebook and notebook kernel, the flow change feed, pop-out windows, Snowflake, semantic models, Delta Sharing, sample data), plus the full environment-variable reference and the Polars version rules. Use before changing code in one of these subsystems, when the short bullet in root CLAUDE.md is not enough, when asked what an environment variable does in detail, or when a feature changes a subsystem's contract and its text must be updated.
---

# Flowfile subsystem contracts

Root `CLAUDE.md` loads in full in every session, so its Subsystems section holds only a short
bullet per subsystem. The full text lives here, one file per subsystem. Read only the file for the
subsystem you are working on; do not read the folder.

| File | Subsystem |
|---|---|
| `ai.md` | The `/ai/*` stack, the assistant, the chat router, the agent, Simple build |
| `database-migrations.md` | Catalog database, Alembic, snapshots and restore |
| `shared-layer.md` | `shared/`, storage paths, what a kernel mounts |
| `secrets-api-keys.md` | `$ffsec$` format, credential providers, API-key hashing |
| `group-sharing.md` | User groups, grants, catalog access, ambient credentials |
| `custom-nodes.md` | The node designer SDK and the custom-node registry |
| `community-nodes.md` | Browse, install and publish of shared custom nodes |
| `conditional-execution.md` | The `gate` node and skip rules |
| `share-links.md` | Share URLs for the in-browser WASM editor |
| `catalog-cdc.md` | Change data feed and cursors on catalog tables |
| `iceberg-rest.md` | Iceberg tables and catalogs kept elsewhere |
| `cloud-delta.md` | Merge modes and change reads on cloud Delta paths |
| `python-api-native-nodes.md` | `ff.*` node classes, deferred frames, visual groups |
| `canvas-notebook.md` | The flow as notebook cells: render, plan, push |
| `notebook-kernel.md` | A notebook session that runs in a kernel |
| `flow-change-feed.md` | Flow revisions and the SSE feed |
| `popout-windows.md` | Pop-out windows, the AI window, edit conflicts |
| `snowflake.md` | The Snowflake dialect and its sign-in |
| `semantic-models.md` | The glosslayer ledger, data rules, confidentiality |
| `delta-sharing.md` | Catalog tables served over Delta Sharing |
| `sample-data.md` | The retail and TPC-H sample sets |
| `environment-variables.md` | Every environment variable with its default, parsing rule and reader |
| `polars.md` | The Polars range, index dtypes, engine and bump rules |

Each file has one sentence per line, so a change is a small diff.

## Keeping these files and the root file in step

- When a feature changes a subsystem's contract, edit its file here and the package's own
  `CLAUDE.md`. Change the root bullet only when one of the rules it names changes.
- A new subsystem gets a file here, a row in the table above and a root bullet of about 800
  characters at most.
- A new environment variable gets its full entry in `environment-variables.md` and one line in
  root `CLAUDE.md`'s Environment Variables section.
- These files overlap with the package `CLAUDE.md` files. Where the two disagree, check the code
  and correct both.
