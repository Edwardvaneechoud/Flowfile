# Kernel-exchange dirs MUST stay under the shared volume

From `shared/CLAUDE.md`.

**Kernel-exchange dirs MUST stay under the shared volume.** `shared_directory` defaults to `temp/kernel_shared`; `global_artifacts_directory`, `artifact_staging_directory`, and `shared_virtual_results_directory` (kernel-readable catalog-view snapshots) default under it (`temp/kernel_shared/...`, matching `KernelManager`'s mount) and all honor `FLOWFILE_SHARED_DIR`.
Do not relocate these to a path Docker containers can't see.
A kernel mounts only its own folder `kernels/<kernel id>` (`kernel_folder`) and its owner's files `owners/<user id>` (`owner_folder`) at `user_files` in it.
On a multi-user server (`is_server_mode()`) it also mounts, read-only where the tables folder would be, its own folder of tables `kernel_tables_folder(<kernel id>)` in `FlowfileStorage.kernel_tables_directory`: `kernel_tables` beside `catalog_tables_directory`, or `<shared>/kernel_tables` when the tables folder is a mount of its own (`is_mount_point`, which reads `/proc/self/mountinfo` so a bind of a folder counts, `os.path.ismount` where that file is missing).
**The temp sweep never removes `shared_directory` itself nor a kernel's folder** (`cleanup_directory`): a folder removed and made again leaves a mount on the deleted one.
`_sweep_shared_directory` sweeps inside them instead (`_sweep_inside`): at the root `global_artifacts`, `owners`, `kernels`, `kernel_tables` and the legacy `artifacts` and `user_files` are kept, and `artifact_staging`, `catalog_virtual_results` and `node_outputs` stay and are swept by entry; in each kernel's folder its `artifacts` and its `user_files` mountpoint are kept (removing a mountpoint detaches the mount) and its `artifact_staging`, `catalog_virtual_results`, `global_artifacts` and `catalog_writes` swept by entry; any other entry, a deleted kernel's folder left aside (`.removed-*`) included, goes once nothing in it was written for 24 h (`_last_written`, the newest mtime in its tree, a link's own; a link is removed, never followed).
A `FLOWFILE_SHARED_DIR` outside the temp folder is not swept at all, as before.
Tests: `tests/test_storage_sweep.py`.
