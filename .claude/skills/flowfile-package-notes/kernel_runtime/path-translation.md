# Path translation

From `kernel_runtime/CLAUDE.md`.

**Path translation:** core passes host paths; `_translate_host_path_to_container` rewrites them to container mounts (`FLOWFILE_HOST_CATALOG_TABLES_DIR`→`/catalog_tables` checked first, then `FLOWFILE_HOST_SHARED_DIR`→`/shared`).
`FLOWFILE_HOST_SHARED_DIR` is the kernel's own folder `<shared>/kernels/<kernel id>`, the only part of the shared folder it mounts (its owner's files at `/shared/user_files`), and every path core answers lies in it.
In DinD those env vars are unset and paths pass through unchanged: core mounts the kernel's folders into the kernel at the paths core itself has them.
On a multi-user server core sets `FLOWFILE_KERNEL_TABLES_VIA_CORE=1` (`_tables_via_core`, read per call): the tables path is read-only and holds only the tables core showed this kernel when it answered `catalog/tables/resolve` or `tables/{id}`, so `catalog_lookup`'s `catalog_sql_tables` asks `tables/{id}` for each table a query names instead of taking the listing's `file_path`, and `write_catalog_table` stages the frame as Parquet in `<FLOWFILE_KERNEL_SHARED_DIR>/catalog_writes` (`sink_parquet` for a LazyFrame, never collected) and POSTs `/catalog/tables/write` (`_write_catalog_table_via_core`), core's 403/404/409/422 raised as `PermissionError`/`FileNotFoundError`/`FileExistsError`/`ValueError` with its detail.
