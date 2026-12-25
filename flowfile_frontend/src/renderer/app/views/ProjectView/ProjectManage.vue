<template>
  <div class="project-manage">
    <!-- Header -->
    <header class="manage-header mb-3">
      <div class="manage-header__main">
        <div class="manage-header__text">
          <div class="manage-header__title-row">
            <h2 class="page-title">Project Tracking</h2>
            <span class="beta-badge">Beta</span>
            <span class="status-pill" :class="`status-pill--${store.status}`">
              <span class="status-pill__dot"></span>{{ statusLabel }}
            </span>
          </div>
          <p class="page-description">Store and version your complete environment.</p>
          <p class="folder-path">
            <i class="fa-solid fa-folder"></i>
            {{ store.activeProject?.folder_path }}
          </p>
        </div>
      </div>
      <button type="button" class="ghost-btn" @click="settingsVisible = true">
        <i class="fa-solid fa-gear"></i>
        <span>Settings</span>
      </button>
    </header>

    <!-- Git not available on the server -->
    <div v-if="!gitAvailable" class="banner banner--warning mb-3">
      <i class="fa-solid fa-code-branch"></i>
      <div class="banner__body">
        <p class="banner__title">Version history is unavailable</p>
        <p class="banner__text">
          Git is not installed on the server, so versions can't be saved or listed. Install git on
          the Flowfile server to enable version history.
        </p>
      </div>
    </div>

    <!-- Files changed outside Flowfile -->
    <div v-if="store.hasExternalChanges || store.externalEdits" class="banner banner--warning mb-3">
      <i class="fa-solid fa-triangle-exclamation"></i>
      <div class="banner__body">
        <p class="banner__title">Files changed outside Flowfile</p>
        <p class="banner__text">
          Some of this project's files were changed by something other than Flowfile. Reload to
          bring those changes in.
        </p>
      </div>
      <el-button
        v-if="store.reloadAvailable"
        type="warning"
        size="small"
        :loading="reloading"
        @click="handleReload"
      >
        Reload
      </el-button>
    </div>

    <!-- Secrets that need values on this machine -->
    <div v-if="store.placeholderSecrets.length" class="banner banner--info mb-3">
      <i class="fa-solid fa-key"></i>
      <div class="banner__body">
        <p class="banner__title">
          {{ store.placeholderSecrets.length }} secret(s) need values on this computer
        </p>
        <p class="banner__text">
          Flows that use these won't run until you add their values:
          <span class="secret-names">{{ store.placeholderSecrets.join(", ") }}</span
          >. Add a standalone secret's value under Secrets; for a connection, open it and re-enter
          its credentials.
        </p>
      </div>
      <el-button type="primary" size="small" @click="goToSecrets">Add secret values</el-button>
    </div>

    <!-- Stats overview -->
    <div class="pm-stats">
      <div class="pm-stat">
        <div class="pm-stat__icon"><i class="fa-solid fa-clock-rotate-left"></i></div>
        <div class="pm-stat__body">
          <div class="pm-stat__value">{{ store.versions.length }}</div>
          <div class="pm-stat__label">
            {{ store.versions.length === 1 ? "Version" : "Versions" }}
          </div>
        </div>
      </div>

      <div class="pm-stat">
        <div class="pm-stat__icon"><i class="fa-solid fa-clock"></i></div>
        <div class="pm-stat__body">
          <div class="pm-stat__value">{{ lastSavedLabel }}</div>
          <div class="pm-stat__label">Last saved</div>
        </div>
      </div>

      <div class="pm-stat">
        <div class="pm-stat__icon"><i class="fa-solid fa-pen-to-square"></i></div>
        <div class="pm-stat__body">
          <div class="pm-stat__value">{{ unsavedCount }}</div>
          <div class="pm-stat__label">Unsaved changes</div>
        </div>
      </div>

      <div class="pm-stat">
        <div class="pm-stat__icon"><i class="fa-solid fa-code-branch"></i></div>
        <div class="pm-stat__body">
          <div class="pm-stat__value">
            {{ store.activeProject?.track_data_artifacts ? "On" : "Off" }}
          </div>
          <div class="pm-stat__label">Data artifacts</div>
        </div>
      </div>
    </div>

    <!-- Two-column body: actions (left) + history (right) -->
    <div class="pm-grid">
      <aside class="pm-sidebar">
        <!-- Save a version -->
        <section class="card mb-3">
          <div class="card-header">
            <h3 class="card-title">
              <i class="fa-solid fa-camera card-title__icon"></i>
              Save a version
              <el-tooltip
                effect="dark"
                placement="top"
                content="A version is a commit of your flows, connections, schedules and catalog metadata as they are set up, not their data, stored passwords or run history."
              >
                <button type="button" class="help-hint" aria-label="What is a version?">
                  <i class="fa-solid fa-circle-info"></i>
                </button>
              </el-tooltip>
            </h3>
          </div>
          <div class="card-content">
            <div v-if="store.status === 'clean'" class="saved-state">
              <span class="saved-state__check"><i class="fa-solid fa-check"></i></span>
              <div class="saved-state__text">
                <p class="saved-state__title">All changes saved</p>
                <p v-if="latestVersion" class="saved-state__sub">
                  Latest version: <strong>“{{ latestVersion.message }}”</strong>
                </p>
                <p v-else class="saved-state__sub">The folder changes when you save a version.</p>
              </div>
            </div>
            <template v-else>
              <p class="save-prompt">
                <i class="fa-solid fa-pen-to-square"></i>
                Describe what changed, then save a version you can return to.
              </p>
              <SaveVersionForm :rows="3" @saved="loadUnsaved" />
              <div v-if="unsavedChanges.length" class="unsaved-changes">
                <p class="unsaved-changes__caption">This version will include:</p>
                <ChangeList :changes="unsavedChanges" />
              </div>
            </template>
            <div v-if="generalFlowsLeftOut.length" class="left-out" data-testid="general-left-out">
              <p class="left-out__caption">
                <i class="fa-solid fa-laptop"></i>
                {{ leftOutCaption }}
              </p>
              <ul class="left-out__names">
                <li v-for="name in generalFlowsLeftOut.slice(0, 5)" :key="name">{{ name }}</li>
                <li v-if="generalFlowsLeftOut.length > 5" class="left-out__more">
                  and {{ generalFlowsLeftOut.length - 5 }} more
                </li>
              </ul>
              <p class="left-out__hint">
                They are not in versions, pushes or merges. Save a flow in one of your own schemas
                to put it in the project.
              </p>
            </div>
          </div>
        </section>

        <ProjectBranches v-if="gitAvailable" :key="store.activeProject?.id" />

        <!-- Stop using this project -->
        <section class="card danger-card mb-3">
          <div class="card-content close-row">
            <div class="close-row__text">
              <p class="close-title">
                <i class="fa-solid fa-link-slash"></i> Stop using this project
              </p>
              <p class="close-text">
                Your files stay on disk — Flowfile just stops tracking this folder.
              </p>
            </div>
            <el-button
              v-if="store.closeAvailable"
              type="danger"
              plain
              :loading="closing"
              @click="handleClose"
            >
              Stop tracking
            </el-button>
          </div>
        </section>
      </aside>

      <main class="pm-main">
        <ProjectVersionHistory v-if="store.versionsAvailable" />
      </main>
    </div>

    <ProjectSettingsDialog v-model="settingsVisible" />
  </div>
</template>

<script setup lang="ts">
import { computed, onMounted, ref, watch } from "vue";
import { useRouter } from "vue-router";
import { ElMessage, ElMessageBox } from "element-plus";
import SaveVersionForm from "../../components/project/SaveVersionForm.vue";
import ChangeList from "./ChangeList.vue";
import { ProjectUnsavedChanges } from "../../api/project.errors";
import { confirmRecoveryPoint } from "../../components/project/recoveryPoint";
import { alertIncomplete } from "../../components/project/importNotice";
import ProjectVersionHistory from "./ProjectVersionHistory.vue";
import ProjectSettingsDialog from "./ProjectSettingsDialog.vue";
import ProjectBranches from "./ProjectBranches.vue";
import { useProjectStore } from "../../stores/project-store";
import { useMultiUser } from "../../composables/useMultiUser";
import { timeAgoShort } from "../../utils/time";
import type { ImportResult, ProjectVersionChange } from "../../types";

const store = useProjectStore();
const { gitAvailable } = useMultiUser();
const router = useRouter();
const reloading = ref(false);
const closing = ref(false);
const settingsVisible = ref(false);
const unsavedChanges = ref<ProjectVersionChange[]>([]);
const generalFlowsLeftOut = ref<string[]>([]);
const leftOutCaption = computed(() =>
  generalFlowsLeftOut.value.length === 1
    ? "1 flow in General stays on this machine:"
    : `${generalFlowsLeftOut.value.length} flows in General stay on this machine:`,
);

const latestVersion = computed(() => store.versions[0] ?? null);
const lastSavedLabel = computed(() =>
  latestVersion.value ? timeAgoShort(latestVersion.value.committed_at) : "—",
);
const unsavedCount = computed(() => (store.status === "clean" ? 0 : unsavedChanges.value.length));

const statusLabel = computed(
  () =>
    ({
      clean: "All saved",
      unsaved: "Unsaved changes",
      external: "Changed outside",
      none: "",
    })[store.status],
);

const loadUnsaved = async () => {
  if (!store.isActive) {
    unsavedChanges.value = [];
    generalFlowsLeftOut.value = [];
    return;
  }
  const answer = await store.loadUncommittedChanges();
  unsavedChanges.value = store.status === "clean" ? [] : answer.changes;
  generalFlowsLeftOut.value = answer.untracked_general_flows;
};

onMounted(() => {
  store.loadVersions();
  loadUnsaved();
});

watch(() => store.status, loadUnsaved);

const goToSecrets = () => router.push({ name: "connections", query: { tab: "secrets" } });

const handleReload = async () => {
  reloading.value = true;
  try {
    const plan = await store.loadPlan();
    if (plan.length) {
      const lines = plan
        .map(
          (c) => `${c.change} ${c.kind} “${c.label}”${c.consequence ? `: ${c.consequence}` : ""}`,
        )
        .join("\n");
      try {
        await ElMessageBox.confirm(lines, "Reload applies these changes", {
          confirmButtonText: "Reload",
          cancelButtonText: "Cancel",
          type: "warning",
          customStyle: { whiteSpace: "pre-line" },
        });
      } catch {
        return;
      }
    }
    await reportReload(await store.reloadFromDisk());
  } catch (e: any) {
    if (e instanceof ProjectUnsavedChanges) {
      await reloadKeepingRecoveryPoint(e);
    } else {
      ElMessage.error(e?.message || "Could not reload project");
    }
  } finally {
    reloading.value = false;
  }
};

const reportReload = async (res: ImportResult) => {
  if (!(await alertIncomplete(res, "Reload not finished"))) {
    ElMessage.success("Project reloaded from disk");
  }
};

const reloadKeepingRecoveryPoint = async (unsaved: ProjectUnsavedChanges) => {
  if (!(await confirmRecoveryPoint(unsaved))) return;
  try {
    await reportReload(await store.reloadFromDisk(true));
  } catch (e: any) {
    ElMessage.error(e?.message || "Could not reload project");
  }
};

const handleClose = async () => {
  try {
    await ElMessageBox.confirm(
      "Stop tracking this project? Your files stay on disk; Flowfile just stops versioning this folder.",
      "Stop tracking",
      { confirmButtonText: "Stop tracking", cancelButtonText: "Cancel", type: "info" },
    );
  } catch {
    return;
  }
  closing.value = true;
  try {
    await store.closeProject();
    ElMessage.success("Stopped tracking the project");
  } catch (e: any) {
    ElMessage.error(e?.message || "Could not close project");
  } finally {
    closing.value = false;
  }
};
</script>

<style scoped>
.project-manage {
  max-width: 1320px;
  margin: 0 auto;
  padding: var(--spacing-5);
}

/* ===== Header (matches the page-header pattern used across tabs) ===== */
.manage-header {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: var(--spacing-4);
}

.manage-header__main {
  display: flex;
  align-items: center;
  gap: var(--spacing-4);
  min-width: 0;
}

.manage-header__text {
  min-width: 0;
}

.manage-header__title-row {
  display: flex;
  align-items: center;
  flex-wrap: wrap;
  gap: var(--spacing-2);
}

.beta-badge {
  display: inline-flex;
  align-items: center;
  padding: 2px 8px;
  border-radius: var(--border-radius-full);
  background: var(--color-accent-subtle);
  color: var(--color-accent);
  font-size: var(--font-size-2xs);
  font-weight: var(--font-weight-semibold);
  letter-spacing: 0.04em;
  text-transform: uppercase;
  line-height: 1.4;
}

.manage-header .page-description {
  margin-top: var(--spacing-1);
}

.folder-path {
  display: flex;
  align-items: center;
  gap: 6px;
  margin-top: var(--spacing-1);
  font-family: var(--font-family-mono);
  font-size: var(--font-size-sm);
  color: var(--color-text-tertiary);
  word-break: break-all;
}

.folder-path i {
  font-size: var(--font-size-xs);
}

.status-pill {
  display: inline-flex;
  align-items: center;
  gap: 6px;
  padding: 3px 10px;
  border-radius: var(--border-radius-full);
  font-size: var(--font-size-sm);
  font-weight: var(--font-weight-medium);
  white-space: nowrap;
}

.status-pill__dot {
  width: 7px;
  height: 7px;
  border-radius: 50%;
  background: currentColor;
}

.status-pill--clean {
  color: var(--color-success-dark);
  background: var(--color-success-light);
}

.status-pill--unsaved {
  color: var(--color-warning-dark);
  background: var(--color-warning-light);
}

.status-pill--external {
  color: var(--color-danger-dark);
  background: var(--color-danger-light);
}

/* danger-dark reads as a dark red — fine on the light tint, too dark on the dark fill. */
[data-theme="dark"] .status-pill--external {
  color: #fca5a5;
}

.status-pill--none {
  display: none;
}

/* ===== Settings button ===== */
.ghost-btn {
  display: inline-flex;
  align-items: center;
  gap: var(--spacing-2);
  flex-shrink: 0;
  padding: var(--spacing-2) var(--spacing-4);
  border-radius: var(--border-radius-md);
  border: 1px solid var(--color-border-primary);
  background: var(--color-background-primary);
  color: var(--color-text-secondary);
  font-size: var(--font-size-base);
  font-weight: var(--font-weight-medium);
  cursor: pointer;
  transition: all var(--transition-base) var(--transition-timing);
}

.ghost-btn:hover {
  border-color: var(--color-accent);
  color: var(--color-accent);
  background: var(--color-accent-subtle);
}

.ghost-btn:focus-visible {
  outline: none;
  border-color: var(--color-accent);
  color: var(--color-accent);
  box-shadow: 0 0 0 2px var(--color-accent-subtle);
}

.ghost-btn i {
  font-size: var(--font-size-md);
}

/* ===== Stats overview (mirrors the Kernel Manager km-stats grid) ===== */
.pm-stats {
  display: grid;
  grid-template-columns: repeat(auto-fit, minmax(190px, 1fr));
  gap: var(--spacing-3);
  margin-bottom: var(--spacing-4);
}

.pm-stat {
  display: flex;
  align-items: center;
  gap: var(--spacing-3);
  padding: var(--spacing-3) var(--spacing-4);
  background-color: var(--color-background-primary);
  border: 1px solid var(--color-border-light);
  border-radius: var(--border-radius-lg);
  box-shadow: var(--shadow-xs);
  transition:
    transform var(--transition-base) var(--transition-timing),
    box-shadow var(--transition-base) var(--transition-timing);
}

.pm-stat:hover {
  transform: translateY(-1px);
  box-shadow: var(--shadow-sm);
}

.pm-stat__icon {
  display: flex;
  align-items: center;
  justify-content: center;
  width: 40px;
  height: 40px;
  flex-shrink: 0;
  border-radius: var(--border-radius-md);
  background-color: var(--color-accent-subtle);
  color: var(--color-accent);
  font-size: 16px;
}

.pm-stat__body {
  display: flex;
  flex-direction: column;
  min-width: 0;
}

.pm-stat__value {
  font-size: var(--font-size-2xl);
  font-weight: var(--font-weight-semibold);
  color: var(--color-text-primary);
  line-height: 1.1;
  white-space: nowrap;
  overflow: hidden;
  text-overflow: ellipsis;
}

.pm-stat__label {
  margin-top: var(--spacing-0-5);
  font-size: var(--font-size-xs);
  color: var(--color-text-tertiary);
}

/* ===== Two-column body (mirrors the Kernel Manager km-grid) ===== */
.pm-grid {
  display: grid;
  grid-template-columns: 340px 1fr;
  gap: var(--spacing-4);
  align-items: flex-start;
}

@media (max-width: 900px) {
  .pm-grid {
    grid-template-columns: 1fr;
  }
}

.pm-sidebar,
.pm-main {
  min-width: 0;
}

/* ===== Card title icon + inline help ===== */
.card-title {
  display: inline-flex;
  align-items: center;
  gap: var(--spacing-2);
}

.card-title__icon {
  color: var(--color-accent);
  font-size: var(--font-size-md);
}

.help-hint {
  display: inline-flex;
  align-items: center;
  padding: 0;
  border: none;
  background: transparent;
  color: var(--color-text-muted);
  font-size: var(--font-size-sm);
  line-height: 1;
  cursor: help;
  border-radius: var(--border-radius-full);
  transition: color var(--transition-base) var(--transition-timing);
}

.help-hint:hover {
  color: var(--color-accent);
}

.help-hint:focus-visible {
  outline: none;
  color: var(--color-accent);
  box-shadow: 0 0 0 2px var(--color-accent-subtle);
}

/* ===== Banners ===== */
.banner {
  display: flex;
  align-items: flex-start;
  gap: var(--spacing-3);
  padding: var(--spacing-3) var(--spacing-4);
  border-radius: var(--border-radius-lg);
  border-left: 4px solid var(--color-accent);
  background: var(--color-background-muted);
}

.banner--warning {
  border-left-color: var(--color-warning);
  background: var(--color-warning-light);
}

.banner--info {
  border-left-color: var(--color-accent);
}

.banner > i {
  margin-top: 3px;
  font-size: var(--font-size-2xl);
}

.banner--warning > i {
  color: var(--color-warning);
}

.banner--info > i {
  color: var(--color-accent);
}

.banner__body {
  flex: 1;
  min-width: 0;
}

.banner__title {
  margin: 0 0 2px;
  font-size: var(--font-size-base);
  font-weight: var(--font-weight-medium);
  color: var(--color-text-primary);
}

.banner__text {
  margin: 0;
  font-size: var(--font-size-md);
  line-height: 1.5;
  color: var(--color-text-secondary);
}

.secret-names {
  font-family: var(--font-family-mono);
  color: var(--color-text-primary);
}

/* ===== Saved / unsaved state ===== */
.saved-state {
  display: flex;
  align-items: center;
  gap: var(--spacing-3);
}

.saved-state__check {
  display: flex;
  align-items: center;
  justify-content: center;
  width: 36px;
  height: 36px;
  flex-shrink: 0;
  border-radius: 50%;
  background: var(--color-success-light);
  color: var(--color-success-dark);
  font-size: var(--font-size-md);
}

.saved-state__title {
  margin: 0;
  font-size: var(--font-size-base);
  font-weight: var(--font-weight-medium);
  color: var(--color-text-primary);
}

.saved-state__sub {
  margin: 2px 0 0;
  font-size: var(--font-size-sm);
  color: var(--color-text-tertiary);
}

.saved-state__sub strong {
  color: var(--color-text-secondary);
  font-weight: var(--font-weight-medium);
}

.save-prompt {
  display: flex;
  align-items: center;
  gap: 6px;
  margin: 0 0 var(--spacing-3);
  font-size: var(--font-size-md);
  color: var(--color-text-secondary);
}

.save-prompt i {
  color: var(--color-accent);
}

.unsaved-changes {
  margin-top: var(--spacing-3);
  padding-top: var(--spacing-3);
  border-top: 1px solid var(--color-border-light);
}

.unsaved-changes__caption {
  margin: 0 0 var(--spacing-2);
  font-size: var(--font-size-sm);
  font-weight: var(--font-weight-medium);
  color: var(--color-text-secondary);
}

.left-out {
  margin-top: var(--spacing-3);
  padding: var(--spacing-3);
  border-radius: var(--border-radius-md, 6px);
  background: var(--color-background-secondary);
  border: 1px solid var(--color-border-light);
}

.left-out__caption {
  display: flex;
  align-items: center;
  gap: var(--spacing-2);
  margin: 0 0 var(--spacing-2);
  font-size: var(--font-size-sm);
  font-weight: var(--font-weight-medium);
  color: var(--color-text-primary);
}

.left-out__names {
  margin: 0 0 var(--spacing-2);
  padding-left: var(--spacing-5, 20px);
  font-size: var(--font-size-sm);
  color: var(--color-text-primary);
}

.left-out__more {
  color: var(--color-text-secondary);
}

.left-out__hint {
  margin: 0;
  font-size: var(--font-size-xs, 12px);
  line-height: 1.5;
  color: var(--color-text-secondary);
}

/* ===== Stop tracking ===== */
.danger-card {
  background: var(--color-background-muted);
}

.close-row {
  display: flex;
  align-items: center;
  justify-content: space-between;
  flex-wrap: wrap;
  gap: var(--spacing-3);
}

.close-row__text {
  min-width: 0;
}

.close-title {
  display: flex;
  align-items: center;
  gap: var(--spacing-2);
  margin: 0 0 2px;
  font-size: var(--font-size-base);
  font-weight: var(--font-weight-medium);
  color: var(--color-text-primary);
}

.close-title i {
  color: var(--color-text-tertiary);
}

.close-text {
  margin: 0;
  font-size: var(--font-size-sm);
  color: var(--color-text-tertiary);
}
</style>
