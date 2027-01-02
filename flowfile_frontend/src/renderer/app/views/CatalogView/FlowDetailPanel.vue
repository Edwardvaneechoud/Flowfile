<template>
  <div class="flow-detail">
    <button class="back-btn" @click="$emit('close')">
      <i class="fa-solid fa-arrow-left"></i> Back
    </button>
    <!-- Header -->
    <div class="detail-header">
      <div class="header-main">
        <div class="header-name">
          <template v-if="isEditing">
            <input
              ref="editInput"
              v-model="editName"
              class="edit-name-input"
              @keydown.enter="saveRename"
              @keydown.escape="cancelRename"
              @blur="saveRename"
            />
          </template>
          <template v-else>
            <h2>{{ flow.name }}</h2>
            <button class="btn-icon-inline" title="Rename" @click="startRename">
              <i class="fa-solid fa-pen"></i>
            </button>
            <SharedBadge :access="flow.access" />
          </template>
        </div>
      </div>
      <div class="header-actions">
        <button
          v-if="runnable && !isFlowRunning"
          class="btn btn-success btn-sm"
          @click="$emit('runFlow', flow.id)"
        >
          <i class="fa-solid fa-play"></i>
          Run Flow
        </button>
        <button
          v-else-if="isFlowRunning"
          class="btn btn-danger btn-sm"
          @click="$emit('cancelFlowRun', flow.id)"
        >
          <i class="fa-solid fa-stop"></i>
          Cancel Run
        </button>
        <button
          v-if="hasFile"
          class="btn btn-primary btn-sm"
          @click="$emit('openFlow', flow.flow_path)"
        >
          <i class="fa-solid fa-up-right-from-square"></i>
          Open in Designer
        </button>
        <button
          v-if="hasFile"
          class="btn btn-secondary btn-sm"
          title="Open in the designer with the notebook, where edits sync back to the canvas"
          data-testid="flow-modify-in-notebook"
          @click="$emit('modifyInNotebook')"
        >
          <i class="fa-solid fa-book"></i>
          Modify in notebook
        </button>
        <el-dropdown v-if="hasFile" trigger="click" placement="bottom-start" @command="copyAs">
          <button
            class="btn btn-secondary btn-sm"
            :disabled="copying"
            data-testid="flow-copy"
            title="Copy the flow as text"
          >
            <i :class="copying ? 'fa-solid fa-spinner fa-spin' : 'fa-regular fa-copy'"></i>
            Copy
            <i class="fa-solid fa-angle-down copy-caret"></i>
          </button>
          <template #dropdown>
            <el-dropdown-menu>
              <el-dropdown-item
                v-for="option in COPY_OPTIONS"
                :key="option.format"
                :command="option.format"
                :data-testid="`flow-copy-${option.format}`"
              >
                {{ option.label }}
              </el-dropdown-item>
            </el-dropdown-menu>
          </template>
        </el-dropdown>
        <button
          class="action-btn-lg"
          :class="{ active: flow.is_favorite }"
          @click="$emit('toggleFavorite', flow.id)"
        >
          <i :class="flow.is_favorite ? 'fa-solid fa-star' : 'fa-regular fa-star'"></i>
          {{ flow.is_favorite ? "Favorited" : "Favorite" }}
        </button>
        <button
          v-if="canShare(flow)"
          class="action-btn-lg"
          title="Share flow"
          @click="showShareDialog = true"
        >
          <i class="fa-solid fa-share-nodes"></i>
          Share
        </button>
        <button
          v-if="canManage(flow)"
          class="btn btn-danger btn-sm"
          title="Delete flow"
          @click="$emit('deleteFlow', flow.id)"
        >
          <i class="fa-solid fa-trash"></i>
          Delete
        </button>
      </div>
    </div>

    <ShareDialog
      v-model="showShareDialog"
      resource-type="flow"
      :resource-id="flow.id"
      :resource-name="flow.name"
      :can-manage-grants="canManageGrants(flow)"
    />

    <CatalogFlowDescription
      class="flow-description"
      :flow="flow"
      :editable="!remote && canManage(flow)"
    />

    <!-- File missing banner -->
    <div v-if="!remote && !flow.file_exists" class="missing-banner">
      <i class="fa-solid fa-triangle-exclamation"></i>
      <div>
        <strong>Flow file not found</strong>
        <p>
          The file <code>{{ flow.flow_path }}</code> no longer exists on disk. The flow cannot be
          opened or executed, but its run history is still available below.
        </p>
        <button
          v-if="latestSnapshotRunId !== null"
          class="btn btn-sm btn-primary recovery-btn"
          @click="emit('recoverFromSnapshot', latestSnapshotRunId!)"
        >
          <i class="fa-solid fa-arrow-rotate-left"></i>
          Recover from latest snapshot
        </button>
      </div>
    </div>

    <!-- Metadata Grid -->
    <slot name="remote" />

    <div class="meta-grid">
      <div class="meta-card">
        <span class="meta-label">Total Runs</span>
        <span class="meta-value">{{ flow.run_count }}</span>
      </div>
      <div class="meta-card">
        <span class="meta-label">Last Run</span>
        <span class="meta-value">{{
          flow.last_run_at ? formatDate(flow.last_run_at) : "Never"
        }}</span>
      </div>
      <div class="meta-card">
        <span class="meta-label">Artifacts</span>
        <span class="meta-value">{{ flow.artifact_count ?? 0 }}</span>
      </div>
      <div class="meta-card">
        <span class="meta-label">Status</span>
        <span class="meta-value" :class="statusClass">{{ statusText }}</span>
      </div>
      <div v-if="movable" class="meta-card meta-card--wide" data-testid="flow-schema">
        <span class="meta-label">Schema</span>
        <el-select
          :model-value="flow.namespace_id"
          size="small"
          class="schema-select"
          data-testid="flow-schema-select"
          @change="moveTo"
        >
          <el-option
            v-for="option in schemaOptions"
            :key="option.id"
            :label="option.label"
            :value="option.id"
            :disabled="option.disabled"
            :title="option.refusal ?? undefined"
          />
        </el-select>
      </div>
      <div class="meta-card meta-card--wide">
        <span class="meta-label">Path</span>
        <span class="meta-value mono">{{ flow.flow_path }}</span>
      </div>
    </div>

    <!-- Run History -->
    <div ref="runHistorySection" class="section">
      <h3><i class="fa-solid fa-clock-rotate-left section-icon"></i> Run History</h3>
      <RunHistoryTable
        :registration-id="flow.id"
        collapsible
        @view-run="$emit('viewRun', $event)"
        @view-flow="$emit('viewFlow', $event)"
        @view-schedule-runs="$emit('viewScheduleRuns', $event)"
        @open-snapshot="$emit('openSnapshot', $event)"
      />
    </div>

    <!-- Schedules Section -->
    <CollapsibleSection
      title="Schedules"
      icon="fa-solid fa-calendar-days"
      persist-key="flow.schedules"
      :count="schedulesPending ? undefined : catalogStore.flowSchedules.length"
    >
      <template v-if="runnable" #actions>
        <el-button size="small" type="primary" @click="$emit('addSchedule', flow.id)">
          <i class="fa-solid fa-plus" /> Add
        </el-button>
      </template>

      <!-- Schedule summary cards -->
      <div class="summary-cards summary-cards-3">
        <div class="summary-card">
          <i class="fa-solid fa-calendar-days summary-icon"></i>
          <div class="summary-info">
            <span class="summary-value">
              <span v-if="schedulesPending" class="skeleton-value"></span>
              <template v-else>{{ catalogStore.flowSchedules.length }}</template>
            </span>
            <span class="summary-label">Total</span>
          </div>
        </div>
        <div class="summary-card">
          <i class="fa-solid fa-circle-check summary-icon enabled-icon"></i>
          <div class="summary-info">
            <span class="summary-value">
              <span v-if="schedulesPending" class="skeleton-value"></span>
              <template v-else>{{ scheduleEnabledCount }}</template>
            </span>
            <span class="summary-label">Enabled</span>
          </div>
        </div>
        <div class="summary-card">
          <i class="fa-solid fa-spinner summary-icon running-icon"></i>
          <div class="summary-info">
            <span class="summary-value">
              <span v-if="schedulesPending" class="skeleton-value"></span>
              <template v-else>{{ scheduleRunningCount }}</template>
            </span>
            <span class="summary-label">Running</span>
          </div>
        </div>
      </div>

      <div
        v-if="schedulesPending"
        class="skeleton-list"
        aria-busy="true"
        data-testid="flow-schedules-pending"
      >
        <div v-for="i in 2" :key="i" class="skeleton-block skeleton-row"></div>
      </div>
      <EmptyState
        v-else-if="catalogStore.flowSchedules.length === 0"
        icon="fa-solid fa-calendar-xmark"
        description="No schedules configured"
      />
      <ScheduleTable
        v-else
        :schedules="catalogStore.flowSchedules"
        :show-flow-column="false"
        :disable-run-now="isFlowRunning"
        :is-running-fn="isScheduleRunning"
        :save-description="onSaveDescription"
        @select-schedule="$emit('selectSchedule', $event)"
        @run-now="handleRunNow"
        @cancel-schedule-run="handleCancelScheduleRun"
        @toggle-schedule="handleToggleSchedule"
        @delete-schedule="handleDeleteSchedule"
      />
    </CollapsibleSection>

    <!-- Expose as API -->
    <ApiEndpointPanel v-if="!remote" :flow="flow" />

    <!-- Data Lineage -->
    <CollapsibleSection
      v-if="
        (flow.tables_produced && flow.tables_produced.length > 0) ||
        (flow.tables_read && flow.tables_read.length > 0)
      "
      title="Data Lineage"
      icon="fa-solid fa-diagram-project"
      persist-key="flow.lineage"
      :default-open="false"
      :count="(flow.tables_read?.length ?? 0) + (flow.tables_produced?.length ?? 0)"
    >
      <div class="lineage-grid">
        <!-- Tables Read -->
        <div v-if="flow.tables_read && flow.tables_read.length > 0" class="lineage-group">
          <div class="lineage-group-header">
            <span class="lineage-label read-label">
              <i class="fa-solid fa-arrow-right-to-bracket"></i> Reads
            </span>
            <span class="lineage-count">{{ flow.tables_read.length }}</span>
          </div>
          <div class="lineage-items">
            <div
              v-for="table in flow.tables_read"
              :key="table.id"
              class="lineage-item read-item"
              @click="openLineageTable(table)"
            >
              <i class="fa-solid fa-table lineage-item-icon"></i>
              <span class="lineage-item-name">{{ table.name }}</span>
              <i class="fa-solid fa-chevron-right lineage-item-arrow"></i>
            </div>
          </div>
        </div>
        <!-- Tables Produced -->
        <div v-if="flow.tables_produced && flow.tables_produced.length > 0" class="lineage-group">
          <div class="lineage-group-header">
            <span class="lineage-label produced-label">
              <i class="fa-solid fa-arrow-right-from-bracket"></i> Produces
            </span>
            <span class="lineage-count">{{ flow.tables_produced.length }}</span>
          </div>
          <div class="lineage-items">
            <div
              v-for="table in flow.tables_produced"
              :key="table.id"
              class="lineage-item produced-item"
              @click="openLineageTable(table)"
            >
              <i class="fa-solid fa-table lineage-item-icon"></i>
              <span class="lineage-item-name">{{ table.name }}</span>
              <i class="fa-solid fa-chevron-right lineage-item-arrow"></i>
            </div>
          </div>
        </div>
      </div>
    </CollapsibleSection>

    <!-- Artifacts Section -->
    <CollapsibleSection
      title="Global Artifacts"
      icon="fa-solid fa-cube"
      persist-key="flow.artifacts"
      :default-open="false"
      :count="artifactsPending ? undefined : artifacts.length"
    >
      <div
        v-if="artifactsPending"
        class="skeleton-list"
        aria-busy="true"
        data-testid="flow-artifacts-pending"
      >
        <div v-for="i in 2" :key="i" class="skeleton-block skeleton-row"></div>
      </div>
      <div v-else-if="artifacts.length === 0" class="empty-state">
        <i class="fa-solid fa-cube empty-state-icon"></i>
        <span>No artifacts published yet</span>
      </div>
      <table v-else class="styled-table artifacts-table">
        <thead>
          <tr>
            <th>Name</th>
            <th>Version</th>
            <th>Type</th>
            <th>Size</th>
            <th>Created</th>
          </tr>
        </thead>
        <tbody>
          <tr v-for="artifact in artifacts" :key="artifact.id" class="artifact-row">
            <td>
              <div class="artifact-name">
                <i class="fa-solid fa-cube artifact-icon"></i>
                {{ artifact.name }}
              </div>
              <div v-if="artifact.description" class="artifact-desc">
                {{ artifact.description }}
              </div>
            </td>
            <td>v{{ artifact.version }}</td>
            <td>
              <span class="type-badge">{{ formatType(artifact) }}</span>
            </td>
            <td>{{ formatSize(artifact.size_bytes) }}</td>
            <td>{{ artifact.created_at ? formatDate(artifact.created_at) : "--" }}</td>
          </tr>
        </tbody>
      </table>
    </CollapsibleSection>
  </div>
</template>

<script setup lang="ts">
// TODO(refactor): now ~750 LOC after ScheduleTable extraction. Remaining target:
//   - DataLineageSection.vue: lineage block (~lines 281+)
//   - ArtifactsSection.vue: artifacts table (~lines 336+)
import { computed, nextTick, ref, watch } from "vue";
import { ElMessage, ElMessageBox } from "element-plus";
import { useCatalogStore } from "../../stores/catalog-store";
import { CatalogApi } from "../../api/catalog.api";
import type { FlowRegistration, FlowSchedule, GlobalArtifact } from "../../types";
import { formatDate, formatSize, formatType } from "./catalog-formatters";
import { copyTextEverywhere } from "../../utils/clipboardUtils";
import type { CatalogTableSummary, FlowCodeFormat } from "../../types";
import RunHistoryTable from "./RunHistoryTable.vue";
import { RUN_OUTCOME_LABEL, RUN_OUTCOME_TEXT, runOutcome } from "./runStatus";
import { CollapsibleSection, EmptyState } from "../../components/common";
import ScheduleTable from "./components/ScheduleTable.vue";
import ApiEndpointPanel from "./ApiEndpointPanel.vue";
import CatalogFlowDescription from "../../components/flowDescription/CatalogFlowDescription.vue";
import ShareDialog from "../../components/sharing/ShareDialog.vue";
import SharedBadge from "../../components/sharing/SharedBadge.vue";
import { useResourceSharing } from "../../composables/useResourceSharing";
import { useWritableNamespaces } from "../../composables/useWritableNamespaces";
import { findNamespacePath } from "../../types";
import { isHubRow } from "./hubRows";
import { byNamespace, type PlaceMap } from "../../features/designer/savePlaces";
import { outsideTableTarget } from "./externalCatalog";

const catalogStore = useCatalogStore();
const showShareDialog = ref(false);
const { canShare, canManage, canManageGrants } = useResourceSharing();

const props = defineProps<{
  flow: FlowRegistration;
  artifacts: GlobalArtifact[];
  focusRuns?: boolean;
}>();

const emit = defineEmits([
  "close",
  "viewRun",
  "viewFlow",
  "viewScheduleRuns",
  "toggleFavorite",
  "openFlow",
  "modifyInNotebook",
  "selectTable",
  "selectExternalTable",
  "deleteFlow",
  "renameFlow",
  "moveFlow",
  "addSchedule",
  "runFlow",
  "cancelFlowRun",
  "selectSchedule",
  "recoverFromSnapshot",
  "openSnapshot",
  "runsFocused",
]);

/** A table of a schema kept by another catalog opens as that catalog describes it; any other, its own page. */
function openLineageTable(table: CatalogTableSummary) {
  const outside = outsideTableTarget(table, catalogStore.tree);
  if (outside) emit("selectExternalTable", outside);
  else emit("selectTable", table.id);
}

const runHistorySection = ref<HTMLElement | null>(null);

// A remote catalog's flow has this page too; what needs the flow's file here is left out.
const remote = computed(() => isHubRow(props.flow));
const hasFile = computed(() => !remote.value && props.flow.file_exists);
const runnable = computed(() => remote.value || hasFile.value);

const COPY_OPTIONS: { format: FlowCodeFormat; label: string }[] = [
  { format: "yaml", label: "Flow file (YAML)" },
  { format: "notebook", label: "Notebook cells (Python script)" },
  { format: "flowframe", label: "Python (FlowFrame)" },
  { format: "polars", label: "Python (Polars)" },
];
const copying = ref(false);

/** Fetch the flow as `format` from its file (nothing is opened) and put it on the clipboard. */
async function copyAs(format: FlowCodeFormat) {
  copying.value = true;
  try {
    const result = await CatalogApi.getFlowCode(props.flow.id, format);
    if (!result.file_exists) {
      ElMessage.warning("The flow file is missing.");
    } else if (result.content == null) {
      ElMessage.error(`This flow cannot be copied as that: ${result.error ?? "unknown error"}`);
    } else if (await copyTextEverywhere(result.content)) {
      ElMessage.success(`Copied the ${COPY_OPTIONS.find((o) => o.format === format)?.label}`);
    } else {
      ElMessage.error("Couldn't copy to the clipboard.");
    }
  } catch (e: any) {
    ElMessage.error(e?.response?.data?.detail ?? e?.message ?? "Failed to fetch the flow");
  } finally {
    copying.value = false;
  }
}

// One-shot scroll to Run History (flow context menu's "Run history" action).
watch(
  () => [props.focusRuns, props.flow.id],
  async () => {
    if (!props.focusRuns) return;
    await nextTick();
    runHistorySection.value?.scrollIntoView({ behavior: "smooth", block: "start" });
    emit("runsFocused");
  },
  { immediate: true },
);

// Each slice names the flow it holds; until it holds this one the section shows a placeholder.
const schedulesPending = computed(() => catalogStore.flowSchedulesFlowId !== props.flow.id);
const artifactsPending = computed(() => catalogStore.flowArtifactsFlowId !== props.flow.id);

// Read off the flow's newest runs, whatever page or filter its Run History shows.
const latestSnapshotRunId = computed((): number | null =>
  catalogStore.flowRunsPageFor(props.flow.id) ? catalogStore.flowLatestSnapshotRunId : null,
);

// A flow of this machine moves between the schemas the person may write; it stays the same flow.
const { writableSchemaNamespaces } = useWritableNamespaces();
const movable = computed(() => !remote.value && canManage(props.flow));
// What each schema means for a saved flow: a refused one is offered as no target, its refusal as the option's title.
const places = ref<PlaceMap>(new Map());
watch(
  () => [props.flow.id, movable.value] as const,
  async ([flowId, canMove]) => {
    if (!canMove) return;
    const read = byNamespace(await CatalogApi.getSavePlaces());
    if (flowId === props.flow.id) places.value = read;
  },
  { immediate: true },
);
const schemaOptions = computed(() => {
  const current = props.flow.namespace_id;
  const options = writableSchemaNamespaces.value.map((o) => {
    const refusal = places.value.get(o.id)?.refusal ?? null;
    return { ...o, disabled: Boolean(refusal) && o.id !== current, refusal };
  });
  if (current != null && !options.some((o) => o.id === current)) {
    const path = findNamespacePath(catalogStore.tree, current);
    options.unshift({
      id: current,
      label: path.length ? path.join(" / ") : `Namespace ${current}`,
      disabled: true,
      refusal: null,
    });
  }
  return options;
});

function moveTo(namespaceId: number | null | undefined) {
  if (namespaceId == null || namespaceId === props.flow.namespace_id) return;
  emit("moveFlow", props.flow.id, namespaceId);
}

const isEditing = ref(false);
const editName = ref("");
const editInput = ref<HTMLInputElement | null>(null);

function startRename() {
  editName.value = props.flow.name;
  isEditing.value = true;
  nextTick(() => {
    editInput.value?.focus();
    editInput.value?.select();
  });
}

function saveRename() {
  if (!isEditing.value) return;
  const trimmed = editName.value.trim();
  isEditing.value = false;
  if (trimmed && trimmed !== props.flow.name) {
    emit("renameFlow", props.flow.id, trimmed);
  }
}

function cancelRename() {
  isEditing.value = false;
}

const isFlowRunning = computed(() => {
  return catalogStore.activeRuns.some((r) => r.registration_id === props.flow.id);
});

// Schedule summary counts
const scheduleEnabledCount = computed(
  () => catalogStore.flowSchedules.filter((s) => s.enabled).length,
);
const scheduleRunningCount = computed(
  () =>
    catalogStore.flowSchedules.filter((s) =>
      catalogStore.activeRuns.some((r) => r.schedule_id === s.id),
    ).length,
);

function isScheduleRunning(schedule: FlowSchedule): boolean {
  return catalogStore.activeRuns.some((r) => r.schedule_id === schedule.id);
}

async function handleCancelScheduleRun(schedule: FlowSchedule) {
  const activeRuns = catalogStore.activeRuns.filter((r) => r.schedule_id === schedule.id);
  try {
    for (const run of activeRuns) {
      await catalogStore.cancelRun(run.id);
    }
  } catch (e: any) {
    ElMessage.error(e?.response?.data?.detail ?? "Failed to cancel run");
  }
  await Promise.all([catalogStore.loadActiveRuns(), catalogStore.refreshRuns()]);
}

const lastRunOutcome = computed(() =>
  runOutcome(props.flow.last_run_success, props.flow.last_run_cancelled),
);

const statusClass = computed(() => {
  if (props.flow.last_run_success === null) return "";
  return RUN_OUTCOME_TEXT[lastRunOutcome.value];
});

const statusText = computed(() => {
  if (props.flow.last_run_success === null) return "No runs";
  return RUN_OUTCOME_LABEL[lastRunOutcome.value];
});

async function onSaveDescription(scheduleId: number, description: string | null) {
  await CatalogApi.updateSchedule(scheduleId, { description });
  await catalogStore.loadFlowSchedules(props.flow.id);
}

async function handleRunNow(scheduleId: number) {
  try {
    await CatalogApi.triggerScheduleNow(scheduleId);
    await Promise.all([catalogStore.loadActiveRuns(), catalogStore.refreshRuns()]);
  } catch (e: any) {
    ElMessage.error(e?.response?.data?.detail ?? "Failed to trigger run");
  }
}

async function handleToggleSchedule(id: number, enabled: boolean) {
  try {
    await CatalogApi.updateSchedule(id, { enabled });
    await catalogStore.loadFlowSchedules(props.flow.id);
  } catch (e: any) {
    ElMessage.error(e?.response?.data?.detail ?? "Failed to update schedule");
  }
}

async function handleDeleteSchedule(id: number) {
  try {
    await ElMessageBox.confirm(
      "Are you sure you want to delete this schedule?",
      "Delete Schedule",
      {
        confirmButtonText: "Delete",
        cancelButtonText: "Cancel",
        type: "warning",
      },
    );
  } catch {
    return; // User cancelled
  }
  try {
    await CatalogApi.deleteSchedule(id);
    await catalogStore.loadFlowSchedules(props.flow.id);
  } catch (e: any) {
    ElMessage.error(e?.response?.data?.detail ?? "Failed to delete schedule");
  }
}
</script>

<style scoped>
.copy-caret {
  font-size: 0.75em;
  margin-left: 2px;
}

.flow-detail {
  max-width: 1800px;
  margin: 0 auto;
}

.detail-header {
  display: flex;
  justify-content: space-between;
  align-items: flex-start;
  margin-bottom: var(--spacing-5);
}

.header-main h2 {
  margin: 0;
  font-size: var(--font-size-xl);
  font-weight: var(--font-weight-semibold);
  color: var(--color-text-primary);
}

.flow-description {
  max-width: 860px;
  margin-bottom: var(--spacing-5);
}

.header-actions {
  display: flex;
  gap: var(--spacing-2);
}

.action-btn-lg {
  display: flex;
  align-items: center;
  gap: var(--spacing-1);
  padding: var(--spacing-1) var(--spacing-3);
  border: 1px solid var(--color-border-primary);
  background: var(--color-background-primary);
  color: var(--color-text-secondary);
  font-size: var(--font-size-sm);
  border-radius: var(--border-radius-md);
  cursor: pointer;
  transition: all var(--transition-fast);
}

.action-btn-lg:hover {
  border-color: var(--color-primary);
  color: var(--color-primary);
}
.action-btn-lg.active {
  color: var(--color-primary);
  border-color: var(--color-primary);
}

.header-name {
  display: flex;
  align-items: center;
  gap: var(--spacing-2);
}

.edit-name-input {
  font-size: var(--font-size-xl);
  font-weight: var(--font-weight-semibold);
  color: var(--color-text-primary);
  background: var(--color-background-primary);
  border: 1px solid var(--color-primary);
  border-radius: var(--border-radius-md);
  padding: var(--spacing-1) var(--spacing-2);
  outline: none;
  width: 100%;
}

.btn-danger-outline {
  display: flex;
  align-items: center;
  gap: var(--spacing-2);
  padding: var(--spacing-1) var(--spacing-3);
  background: transparent;
  color: var(--color-danger);
  border: 1px solid var(--color-danger);
  border-radius: var(--border-radius-md);
  font-size: var(--font-size-sm);
  cursor: pointer;
  transition: all var(--transition-fast);
}
.btn-danger-outline:hover {
  background: var(--color-danger-light);
}

.action-btn-primary:hover {
  opacity: 0.9;
}

/* ========== Meta Grid (override breakpoint) ========== */
.meta-grid {
  grid-template-columns: repeat(auto-fit, minmax(180px, 1fr));
  container-type: inline-size;
}

.meta-card--wide {
  grid-column: span 2;
}

.schema-select {
  width: 100%;
  max-width: 320px;
}

/* Below two 180px columns a span of 2 would add a column and scroll the page sideways. */
@container (max-width: 371px) {
  .meta-card--wide {
    grid-column: auto;
  }
}

/* ========== Artifacts Table (extends .styled-table) ========== */
.artifacts-table th {
  font-size: var(--font-size-xs);
  text-transform: uppercase;
  letter-spacing: 0.05em;
}

.artifact-row td {
  vertical-align: top;
}
.artifact-name {
  display: flex;
  align-items: center;
  gap: var(--spacing-1);
  font-weight: var(--font-weight-medium);
}
.artifact-icon {
  color: var(--color-primary);
  font-size: var(--font-size-xs);
}
.artifact-desc {
  font-size: var(--font-size-xs);
  color: var(--color-text-muted);
  margin-top: 2px;
}
.type-badge {
  display: inline-block;
  padding: 1px 6px;
  border-radius: var(--border-radius-sm);
  font-size: var(--font-size-xs);
  font-family: var(--font-family-mono);
  background: var(--color-background-secondary);
  border: 1px solid var(--color-border-light);
  color: var(--color-text-secondary);
}

/* ========== Data Lineage ========== */
.lineage-grid {
  display: grid;
  grid-template-columns: repeat(auto-fit, minmax(250px, 1fr));
  gap: var(--spacing-4);
}

.lineage-group {
  display: flex;
  flex-direction: column;
  gap: var(--spacing-2);
}

.lineage-group-header {
  display: flex;
  align-items: center;
  justify-content: space-between;
  padding-bottom: var(--spacing-2);
  border-bottom: 1px solid var(--color-border-light);
}

.lineage-label {
  display: flex;
  align-items: center;
  gap: var(--spacing-1);
  font-size: var(--font-size-xs);
  font-weight: var(--font-weight-semibold);
  text-transform: uppercase;
  letter-spacing: 0.05em;
  color: var(--color-text-secondary);
}

.lineage-count {
  font-size: var(--font-size-xs);
  color: var(--color-text-muted);
  background: var(--color-background-secondary);
  padding: 0 var(--spacing-2);
  border-radius: var(--border-radius-full);
  line-height: 1.8;
}

.lineage-items {
  display: flex;
  flex-direction: column;
  gap: var(--spacing-1);
}

.lineage-item {
  display: flex;
  align-items: center;
  gap: var(--spacing-2);
  padding: var(--spacing-2) var(--spacing-3);
  background: var(--color-background-secondary);
  border: 1px solid var(--color-border-light);
  border-radius: var(--border-radius-md);
  font-size: var(--font-size-sm);
  cursor: pointer;
  transition: all var(--transition-fast);
}

.lineage-item:hover {
  border-color: var(--color-primary);
  background: var(--color-background-hover);
}

.lineage-item-icon {
  font-size: var(--font-size-xs);
  flex-shrink: 0;
  color: var(--color-text-muted);
}

.lineage-item-name {
  flex: 1;
  font-weight: var(--font-weight-medium);
  color: var(--color-text-primary);
}

.lineage-item-arrow {
  font-size: 10px;
  color: var(--color-text-muted);
  opacity: 0;
  transition: opacity var(--transition-fast);
}

.lineage-item:hover .lineage-item-arrow {
  opacity: 1;
  color: var(--color-primary);
}

/* ========== Empty State (dashed variant) ========== */
.empty-state {
  background: var(--color-background-secondary);
  border: 1px dashed var(--color-border-light);
  border-radius: var(--border-radius-md);
}

/* ========== Missing File Banner ========== */
.missing-banner {
  display: flex;
  align-items: flex-start;
  gap: var(--spacing-3);
  padding: var(--spacing-3) var(--spacing-4);
  margin-bottom: var(--spacing-4);
  background: color-mix(in srgb, var(--color-warning) 8%, transparent);
  border: 1px solid color-mix(in srgb, var(--color-warning) 30%, transparent);
  border-radius: var(--border-radius-md);
  color: var(--color-text-primary);
}

.missing-banner > i {
  color: var(--color-warning);
  font-size: var(--font-size-lg);
  margin-top: 2px;
  flex-shrink: 0;
}

.missing-banner strong {
  font-size: var(--font-size-sm);
  display: block;
  margin-bottom: var(--spacing-1);
}

.missing-banner p {
  margin: 0;
  font-size: var(--font-size-xs);
  color: var(--color-text-secondary);
  line-height: 1.5;
}

.missing-banner code {
  font-family: var(--font-family-mono);
  font-size: var(--font-size-xs);
  background: rgba(0, 0, 0, 0.06);
  padding: 1px 4px;
  border-radius: var(--border-radius-sm);
}

.recovery-btn {
  margin-top: var(--spacing-2);
  display: inline-flex;
  align-items: center;
  gap: var(--spacing-1);
}
</style>
