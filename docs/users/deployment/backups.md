# Database Backups

Flowfile keeps its catalog metadata in one SQLite database and snapshots that file before anything is likely to change it. This page covers what a snapshot contains, when one is taken, where snapshots live, and how to restore one.

## What is in a snapshot

A snapshot is a copy of the catalog database, `flowfile_catalog.db`: catalogs, schemas and table definitions, connections, encrypted secrets, schedules, users and groups, and run history. It is taken with SQLite's own backup API, so it is consistent even while Flowfile is running.

It does not contain your data or your work:

- Table data (Delta files on disk or in object storage) is not copied.
- Flow files, uploads and outputs are not copied — they are ordinary files under your user data directory, so back them up the way you back up any other folder.

## When one is taken

- **Before a schema migration.** When a version of Flowfile starts against a database that is behind its schema (or stamped at a revision it does not recognize), it snapshots first, then migrates.
- **Before a desktop update.** The [update dialog](desktop.md#updating) takes one after downloading and before installing.
- **On demand.** The **Back up now** button on the Backups page, described below.

Snapshotting is best effort: a failure is logged and never blocks startup. The desktop update dialog tells you, and lets you continue without a snapshot.

## Where they live

Snapshots go in a `db_backups/` directory beside the database file:

| Deployment | Location |
|---|---|
| Desktop and Python package | `~/.flowfile/database/db_backups/` (or `$FLOWFILE_STORAGE_DIR/database/db_backups/`) |
| Docker | `/app/internal_storage/database/db_backups/`, inside the internal-storage volume |

Each file name carries the reason and a UTC timestamp — for example `flowfile_catalog.pre-update.20260903T101500Z.db` for the snapshot taken before an update, `.manual.` for one you asked for, `.pre-apply.` for the one taken before a project restore or reload, and `<from>-to-<to>` for a migration snapshot naming the schema revisions it sits between.

Flowfile keeps the newest ten and prunes the rest. `FLOWFILE_DB_BACKUP_KEEP` changes that count; setting it to `0` disables snapshots entirely, including the ones taken before a migration.

## The Backups page

**Settings → Preferences → Backups** lists the snapshots for the running deployment — when each was taken, the app version that wrote it, why, and how large it is. **Back up now** adds one. On the desktop app, each row can be revealed in your file manager and restored.

The page is admin-only. There is no delete or download button.

## Restoring one

### On the desktop app

Click **Restore** on the snapshot's row and confirm. Flowfile then:

1. checks the snapshot can be read and was made by this version of Flowfile or an older one;
2. restarts, and as it starts, before anything opens the database, snapshots the current database, listed afterwards as **Before restore**, then puts the chosen snapshot in place. Undo the restore by restoring **Before restore**; Flowfile keeps the newest one until a later restore replaces it.

The restart stops a flow running in the designer, and unsaved changes to open flows are lost, so save first. A restore is refused while a scheduled or **Run now** run is still going: wait for it to finish or cancel it.

After the restart the Backups page says which snapshot was restored. If the restore could not be applied, it says so and Flowfile keeps the database it had. A restore waiting for a restart (for example, when the restart failed, or a run was still going when Flowfile started) shows on the page with **Restart now** and **Cancel restore**.

### On a server

On a multi-user server a restore rolls back every user's data, so it stays a deliberate act with the app stopped (`flowfile run ui` on your own machine has the Restore button: stop it and start it again to apply the restore):

1. Quit Flowfile (or stop the Docker stack).
2. Delete any `flowfile_catalog.db-wal` and `flowfile_catalog.db-shm` files beside the database. They exist only when Flowfile did not shut down cleanly, and would otherwise be applied on top of the restored file.
3. Copy the snapshot over `flowfile_catalog.db`, keeping the original name.
4. Start Flowfile again.

Three things to know before you restore, either way:

- You are restoring catalog metadata only. Table data and flow files are whatever is on disk right now, so a restore can leave the catalog describing tables that have since changed.
- If the snapshot came from an older version of Flowfile, the version you start will migrate the restored database up to its own schema — and snapshot it first, so the restored copy is preserved.
- Your secrets still decrypt. They are encrypted with the master key, which lives outside internal storage — your `.env` or Docker secret on a server, the app's own secure store on the desktop — so restoring the database never touches it.

## Related

- [Desktop App](desktop.md) — the update flow that takes a snapshot before installing.
- [Docker](docker.md) — internal-storage volume and operator configuration.
- [Secrets & Encryption](../visual-editor/catalog/secrets.md) — the master key that keeps restored secrets readable.
