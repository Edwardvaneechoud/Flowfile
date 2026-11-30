<template>
  <div class="backup-card">
    <div v-if="loadError" class="backup-banner backup-banner--error">
      <i class="fa-solid fa-circle-exclamation"></i>
      <span>{{ loadError }}</span>
    </div>

    <div class="backup-card__header">
      <div>
        <h3 class="backup-card-title">Catalog database snapshots</h3>
        <p class="backup-card-description">
          Copies of <code>flowfile_catalog.db</code> — connections, secrets, schedules and catalog
          metadata. Flow files and table data are not included.
        </p>
        <p v-if="status" class="backup-directory">{{ status.directory }}</p>
      </div>
      <el-button
        type="primary"
        size="small"
        :loading="creating"
        :disabled="busy"
        @click="backupNow"
      >
        Back up now
      </el-button>
    </div>

    <div v-if="status && !status.enabled" class="backup-hint--warning">
      <i class="fa-solid fa-triangle-exclamation"></i>
      <span>
        Snapshots are disabled: <code>FLOWFILE_DB_BACKUP_KEEP</code> is set to {{ status.keep }}. No
        new snapshot is taken before a migration or an update.
      </span>
    </div>
    <p v-else-if="status" class="backup-retention">
      Flowfile keeps the newest {{ status.keep }}; older snapshots are pruned. Change the number
      with <code>FLOWFILE_DB_BACKUP_KEEP</code>.
    </p>

    <div
      v-if="pending"
      class="backup-banner backup-banner--warning"
      data-testid="db-restore-pending"
    >
      <i class="fa-solid fa-triangle-exclamation"></i>
      <span class="backup-banner__text">
        <strong>Restart Flowfile to finish the restore.</strong>
        The snapshot from {{ pendingLabel }} is not restored yet, and Flowfile keeps using the
        current database until it restarts.
        <template v-if="isDesktop">
          Please make sure you restart Flowfile: click Restart now, or quit Flowfile and open it
          again.
        </template>
        <template v-else>
          Please make sure you restart the Flowfile service: stop it (for
          <code>flowfile run ui</code>, press Ctrl+C in its terminal) and start it again.
        </template>
      </span>
      <span class="backup-banner__actions">
        <el-button
          v-if="isDesktop"
          size="small"
          type="primary"
          :disabled="busy"
          @click="restartNow"
        >
          Restart now
        </el-button>
        <el-button size="small" :disabled="busy" @click="cancelPending">Cancel restore</el-button>
      </span>
    </div>

    <div
      v-else-if="lastRestore && !lastRestore.ok"
      class="backup-banner backup-banner--error backup-banner--inline"
      data-testid="db-restore-failed"
    >
      <i class="fa-solid fa-circle-exclamation"></i>
      <span>
        The last restore could not be applied, so Flowfile kept the database it had.
        {{ lastRestore.error }}
      </span>
    </div>
    <p v-else-if="undoListed" class="backup-retention" data-testid="db-restore-done">
      Restored {{ lastRestoreLabel }}. The database from before it is listed as
      <em>Before restore</em>.
    </p>

    <p v-if="loading && !status" class="backup-loading">Loading snapshots…</p>

    <table v-if="backups.length" class="backup-table">
      <thead>
        <tr>
          <th>Created</th>
          <th>Made by</th>
          <th>Reason</th>
          <th>Size</th>
          <th v-if="showActions"></th>
        </tr>
      </thead>
      <tbody>
        <tr v-for="entry in backups" :key="entry.fileName">
          <td :title="entry.fileName">{{ formatCreated(entry.createdAt) }}</td>
          <td>{{ entry.appVersion ? `v${entry.appVersion}` : "—" }}</td>
          <td>{{ describeReason(entry) }}</td>
          <td>{{ formatSize(entry.sizeBytes) }}</td>
          <td v-if="showActions" class="backup-actions">
            <button
              v-if="canRestore"
              class="link-btn"
              type="button"
              :disabled="busy"
              :data-testid="`db-restore-${entry.fileName}`"
              @click="restore(entry)"
            >
              Restore
            </button>
            <button v-if="isDesktop" class="link-btn" type="button" @click="reveal(entry.path)">
              Show in folder
            </button>
          </td>
        </tr>
      </tbody>
    </table>

    <div v-else-if="!loading && !loadError" class="backup-empty">
      <i class="fa-solid fa-box-open"></i>
      <div class="backup-empty__title">No snapshots yet</div>
      <div class="backup-empty__hint">
        One is taken before every migration and before desktop updates.
      </div>
    </div>

    <p class="backup-footer">
      <template v-if="canRestore">
        Restore puts a snapshot back and restarts Flowfile. It restores catalog metadata only — not
        your table data or flow files.
      </template>
      <template v-else>
        To restore one, quit Flowfile and copy the snapshot over
        <code>flowfile_catalog.db</code>, then start Flowfile again. This restores catalog metadata
        only — not your table data or flow files.
      </template>
      <button class="link-btn" type="button" @click="openDocs">
        <i class="fa-solid fa-arrow-up-right-from-square"></i>
        Read the restore guide
      </button>
    </p>
  </div>
</template>

<script setup lang="ts">
import { computed, h, onMounted, ref } from "vue";
import { ElMessage, ElMessageBox } from "element-plus";
import { desktop, isDesktop } from "../../../lib/desktop";
import {
  cancelDbRestore,
  createDbBackup,
  listDbBackups,
  stageDbRestore,
  type DbBackup,
  type DbBackupsStatus,
} from "../../api/system.api";
import { docsUrl } from "../../lib/docsLinks";

const BACKUPS_DOCS_URL = docsUrl("users/deployment/backups.html");

const status = ref<DbBackupsStatus | null>(null);
const loading = ref(true);
const creating = ref(false);
const restoring = ref(false);
const loadError = ref("");

const backups = computed<DbBackup[]>(() => status.value?.backups ?? []);
const busy = computed(() => loading.value || creating.value || restoring.value);
const canRestore = computed(() => status.value?.restoreAvailable ?? false);
const showActions = computed(() => isDesktop || canRestore.value);
const pending = computed(() => status.value?.pendingRestore ?? null);
const lastRestore = computed(() => status.value?.lastRestore ?? null);

const snapshotLabel = (fileName: string | null): string => {
  const entry = backups.value.find((b) => b.fileName === fileName);
  return entry ? formatCreated(entry.createdAt) : (fileName ?? "an earlier snapshot");
};

const pendingLabel = computed(() => snapshotLabel(pending.value?.fileName ?? null));
const lastRestoreLabel = computed(() => {
  const restored = lastRestore.value;
  if (!restored) return "";
  const entry = backups.value.find((b) => b.fileName === restored.fileName);
  const from = entry ? `the snapshot from ${formatCreated(entry.createdAt)}` : "a snapshot";
  return restored.appliedAt ? `${from} on ${formatCreated(restored.appliedAt)}` : from;
});
// the message points at the undo snapshot, so it goes once that snapshot is pruned
const undoListed = computed(() => {
  const restored = lastRestore.value;
  return !!restored?.ok && backups.value.some((b) => b.fileName === restored.preRestore);
});

const load = async () => {
  loading.value = true;
  try {
    status.value = await listDbBackups();
    loadError.value = "";
  } catch {
    loadError.value = "Couldn't read the database snapshots.";
  } finally {
    loading.value = false;
  }
};

// The route answers 409 BACKUPS_DISABLED / 503 BACKUP_FAILED with a typed {error_code, message}.
const backendMessage = (e: unknown, fallback: string): string => {
  const detail = (e as { response?: { data?: { detail?: { message?: unknown } } } })?.response?.data
    ?.detail;
  return typeof detail?.message === "string" ? detail.message : fallback;
};

const backupNow = async () => {
  creating.value = true;
  try {
    await createDbBackup("manual");
    await load();
    ElMessage.success("Database snapshot created");
  } catch (e) {
    ElMessage.error(backendMessage(e, "Couldn't create a database snapshot"));
  } finally {
    creating.value = false;
  }
};

const restartNow = async () => {
  restoring.value = true;
  ElMessage.info("Restarting Flowfile…");
  try {
    await desktop.relaunchApp();
  } catch {
    restoring.value = false;
    ElMessage.error(
      "Couldn't restart Flowfile. Please make sure you quit Flowfile and open it again to apply the restore.",
    );
    await load();
  }
};

const restoreMessage = (entry: DbBackup) =>
  h("div", { class: "restore-confirm" }, [
    h(
      "p",
      `${isDesktop ? "Flowfile restarts and the" : "The next time Flowfile starts, the"} catalog database goes back to how it was on ${formatCreated(entry.createdAt)}.`,
    ),
    isDesktop
      ? null
      : h(
          "p",
          { style: { fontWeight: "600" } },
          "Flowfile does not restart by itself here. After this, please make sure you restart the Flowfile service, or nothing is restored.",
        ),
    h("ul", [
      h(
        "li",
        "Connections, secrets, schedules, users, catalog entries and run history added or changed since then are lost.",
      ),
      h(
        "li",
        "Table data and flow files stay as they are on disk, so the catalog can list tables that have changed or are gone.",
      ),
      h(
        "li",
        "The current database is kept first as a “Before restore” snapshot, so you can undo this.",
      ),
      isDesktop
        ? h(
            "li",
            "Flowfile restarts right away: a flow running in the designer stops, and unsaved changes to open flows are lost. Save your flows first.",
          )
        : null,
    ]),
  ]);

const restore = async (entry: DbBackup) => {
  try {
    await ElMessageBox.confirm(restoreMessage(entry), "Restore this snapshot?", {
      confirmButtonText: isDesktop ? "Restore and restart" : "Restore",
      cancelButtonText: "Cancel",
      type: "warning",
    });
  } catch {
    return;
  }
  restoring.value = true;
  try {
    await stageDbRestore(entry.fileName);
  } catch (e) {
    restoring.value = false;
    ElMessage.error(backendMessage(e, "Couldn't restore this snapshot"));
    return;
  }
  if (isDesktop) {
    await restartNow();
    return;
  }
  restoring.value = false;
  ElMessage({
    type: "warning",
    message: "Restore staged. Please make sure you restart the Flowfile service to apply it.",
    duration: 10000,
    showClose: true,
  });
  await load();
};

const cancelPending = async () => {
  restoring.value = true;
  try {
    const cancelled = await cancelDbRestore();
    if (cancelled) {
      ElMessage.success("Restore cancelled");
    } else {
      ElMessage.info("No restore was waiting: it was already applied or removed.");
    }
  } catch (e) {
    ElMessage.error(backendMessage(e, "Couldn't cancel the restore"));
  } finally {
    restoring.value = false;
  }
  await load();
};

const formatCreated = (iso: string): string =>
  new Date(iso).toLocaleString(undefined, {
    year: "numeric",
    month: "short",
    day: "numeric",
    hour: "2-digit",
    minute: "2-digit",
  });

const formatSize = (bytes: number): string => {
  if (bytes < 1024) return `${bytes} B`;
  if (bytes < 1024 * 1024) return `${(bytes / 1024).toFixed(1)} KB`;
  return `${(bytes / (1024 * 1024)).toFixed(1)} MB`;
};

const describeReason = (entry: DbBackup): string => {
  if (entry.kind === "pre_update") return "Before update";
  if (entry.kind === "manual") return "Manual";
  if (entry.kind === "pre_restore") return "Before restore";
  if (entry.kind === "pre_apply") return "Before project restore";
  return `Before migration ${entry.fromRevision ?? "?"} → ${entry.toRevision ?? "?"}`;
};

const reveal = (path: string) => {
  void desktop.revealInFolder(path);
};

const openDocs = () => {
  void desktop.openExternal(BACKUPS_DOCS_URL);
};

onMounted(() => {
  void load();
});
</script>

<style scoped>
.backup-card {
  background: var(--color-background-primary);
  border: 1px solid var(--color-border-light);
  border-radius: var(--border-radius-lg);
  box-shadow: var(--shadow-xs);
  padding: var(--spacing-4) var(--spacing-5);
}

.backup-banner--error {
  display: flex;
  align-items: flex-start;
  gap: var(--spacing-2);
  padding: var(--spacing-3) var(--spacing-4);
  border-radius: var(--border-radius-md);
  font-size: var(--font-size-sm);
  line-height: var(--line-height-normal);
  background-color: var(--color-danger-light);
  color: var(--color-danger);
  border: 1px solid var(--color-danger);
  margin-bottom: var(--spacing-3);
}

.backup-banner--error i {
  margin-top: 2px;
  flex-shrink: 0;
}

.backup-banner--warning {
  display: flex;
  align-items: flex-start;
  gap: var(--spacing-2);
  padding: var(--spacing-3);
  border-radius: var(--border-radius-md);
  font-size: var(--font-size-sm);
  line-height: var(--line-height-normal);
  background-color: var(--color-warning-light);
  color: var(--color-warning-dark);
  border: 1px solid var(--color-warning-dark);
  margin-top: var(--spacing-3);
}

.backup-banner--warning i {
  margin-top: 3px;
  flex-shrink: 0;
}

.backup-banner--inline {
  margin: var(--spacing-3) 0 0;
}

.backup-banner__text {
  flex: 1;
}

.backup-banner__actions {
  display: flex;
  gap: var(--spacing-1);
  flex-shrink: 0;
}

.backup-actions {
  white-space: nowrap;
  text-align: right;
}

.backup-card__header {
  display: flex;
  align-items: flex-start;
  justify-content: space-between;
  gap: var(--spacing-4);
}

.backup-card-title {
  margin: 0 0 var(--spacing-1);
  font-size: var(--font-size-base);
  font-weight: var(--font-weight-semibold);
  color: var(--color-text-primary);
}

.backup-card-description {
  margin: 0;
  font-size: var(--font-size-md);
  color: var(--color-text-secondary);
  text-wrap: pretty;
}

.backup-directory {
  margin: var(--spacing-2) 0 0;
  font-family: var(--font-family-mono);
  font-size: var(--font-size-xs);
  color: var(--color-text-tertiary);
  word-break: break-all;
}

.backup-retention {
  margin: var(--spacing-3) 0 0;
  font-size: var(--font-size-sm);
  color: var(--color-text-secondary);
}

.backup-hint--warning {
  display: flex;
  align-items: flex-start;
  gap: var(--spacing-2);
  margin: var(--spacing-3) 0 0;
  padding: var(--spacing-2) var(--spacing-3);
  background: var(--color-warning-light);
  color: var(--color-warning-dark);
  border-radius: var(--border-radius-md);
  font-size: var(--font-size-sm);
}

.backup-hint--warning i {
  margin-top: 2px;
  flex-shrink: 0;
}

.backup-table {
  width: 100%;
  border-collapse: collapse;
  margin-top: var(--spacing-4);
}

.backup-table th {
  text-align: left;
  font-weight: var(--font-weight-semibold);
  font-size: var(--font-size-xs);
  color: var(--color-text-tertiary);
  padding: var(--spacing-1) var(--spacing-2);
  border-bottom: 1px solid var(--color-border-light);
}

.backup-table td {
  font-size: var(--font-size-md);
  color: var(--color-text-primary);
  padding: var(--spacing-1-5) var(--spacing-2);
  border-bottom: 1px solid var(--color-border-light);
}

.backup-loading {
  margin: var(--spacing-4) 0 0;
  font-size: var(--font-size-sm);
  color: var(--color-text-tertiary);
}

.backup-empty {
  display: flex;
  flex-direction: column;
  align-items: center;
  text-align: center;
  padding: var(--spacing-6) var(--spacing-4);
  gap: var(--spacing-1);
}

.backup-empty i {
  font-size: 20px;
  color: var(--color-text-muted);
  margin-bottom: var(--spacing-1);
}

.backup-empty__title {
  font-size: var(--font-size-sm);
  font-weight: var(--font-weight-medium);
  color: var(--color-text-secondary);
}

.backup-empty__hint {
  font-size: var(--font-size-xs);
  color: var(--color-text-tertiary);
  max-width: 46ch;
}

.backup-footer {
  margin: var(--spacing-4) 0 0;
  padding-top: var(--spacing-3);
  border-top: 1px solid var(--color-border-light);
  font-size: var(--font-size-sm);
  color: var(--color-text-secondary);
}

.link-btn {
  background: none;
  border: none;
  padding: 0;
  cursor: pointer;
  color: var(--color-accent);
  font-size: var(--font-size-sm);
  display: inline-flex;
  align-items: center;
  gap: var(--spacing-1);
  margin-left: var(--spacing-1);
}

.link-btn:hover:not(:disabled) {
  text-decoration: underline;
}

.link-btn:disabled {
  cursor: default;
  opacity: 0.5;
}
</style>
