<template>
  <el-dialog
    v-model="store.dialogOpen"
    width="min(920px, 94vw)"
    class="sample-data-dialog"
    :append-to-body="true"
    align-center
    data-testid="sample-data-dialog"
  >
    <template #header>
      <div class="sdd-header">
        <span class="sdd-header-icon" aria-hidden="true"><i class="fa-solid fa-flask"></i></span>
        <div class="sdd-header-text">
          <h3>Sample data</h3>
          <p>
            Ready-made datasets for exploring Flowfile and benchmarking your flows, generated on
            this machine in seconds into the
            <strong>{{ store.overview?.catalog ?? "Samples" }}</strong> catalog. Nothing is
            downloaded.
          </p>
        </div>
      </div>
    </template>

    <div v-if="!store.overview && store.loading" class="sdd-skeleton" aria-busy="true">
      <div v-for="n in 2" :key="n" class="sdd-skeleton-card">
        <span class="skeleton-value"></span>
        <span class="skeleton-value"></span>
      </div>
    </div>
    <div v-else-if="!store.overview && store.loadError" class="sdd-error" role="alert">
      <span>{{ store.loadError }}</span>
      <button class="btn btn-secondary btn-sm" @click="store.refresh()">Retry</button>
    </div>
    <div v-else-if="store.overview" class="sdd-datasets">
      <SampleDatasetCard
        v-for="dataset in store.overview.datasets"
        :key="dataset.key"
        :dataset="dataset"
        :jobs="store.jobs"
        :can-manage="store.canManage"
        :free-bytes="store.overview.free_bytes"
        :other-load-running="!!store.runningJob && store.runningJob.dataset !== dataset.key"
        :is-busy="isBusy(dataset.key)"
        @load="(scale) => store.load(dataset.key, scale)"
        @cancel="store.cancel"
        @remove="(scale) => confirmRemove(dataset, scale)"
        @open="openNamespace"
        @open-sql="openSql"
      />
    </div>

    <template #footer>
      <div class="sdd-footer">
        <span v-if="store.overview && !store.canManage" class="sdd-footer-note">
          <i class="fa-solid fa-lock" aria-hidden="true"></i>
          Only an administrator can load or remove sample data on this server.
        </span>
        <span v-else-if="store.overview?.free_bytes" class="sdd-footer-note">
          <i class="fa-solid fa-hard-drive" aria-hidden="true"></i>
          {{ approxBytes(store.overview.free_bytes) }} free for catalog tables
        </span>
        <span v-if="store.runningJob" class="sdd-footer-note">
          Loading continues if you close this window.
        </span>
        <button class="btn btn-secondary btn-sm" @click="store.dialogOpen = false">Close</button>
      </div>
    </template>
  </el-dialog>
</template>

<script setup lang="ts">
import { ElMessageBox } from "element-plus";
import type { SampleDataset } from "../../../api/samples.api";
import { useSampleDataStore } from "../../../stores/sample-data-store";
import SampleDatasetCard from "./SampleDatasetCard.vue";
import { approxBytes, installedAt, scaleName } from "./sampleFormat";

const emit = defineEmits<{
  (e: "openNamespace", namespaceId: number): void;
  (e: "openSql", sql: string, name: string): void;
}>();

const store = useSampleDataStore();

function isBusy(dataset: string): boolean {
  const scales = store.overview?.datasets.find((d) => d.key === dataset)?.scales ?? [];
  return scales.length
    ? scales.some((s) => store.isBusy(dataset, s.scale))
    : store.isBusy(dataset, null);
}

async function confirmRemove(dataset: SampleDataset, scale: number | null) {
  const installed = installedAt(dataset, scale);
  if (!installed) return;
  const label = scale === null ? dataset.title : `${dataset.title} ${scaleName(scale)}`;
  const flows = dataset.flows.length ? ", its flows and their schedules" : "";
  try {
    await ElMessageBox.confirm(
      `This removes ${installed.tables} tables from ${installed.catalog}.${installed.schema_name}${flows}. ` +
        "You can load it again at any time.",
      `Remove ${label}?`,
      { confirmButtonText: "Remove", cancelButtonText: "Keep", type: "warning" },
    );
  } catch {
    return;
  }
  await store.remove(dataset.key, scale);
}

function openNamespace(namespaceId: number) {
  store.dialogOpen = false;
  emit("openNamespace", namespaceId);
}

function openSql(sql: string, name: string) {
  store.dialogOpen = false;
  emit("openSql", sql, name);
}
</script>

<style scoped>
.sdd-header {
  display: flex;
  align-items: flex-start;
  gap: var(--spacing-3);
  padding-right: var(--spacing-6);
}

.sdd-header-icon {
  display: flex;
  align-items: center;
  justify-content: center;
  flex-shrink: 0;
  width: 40px;
  height: 40px;
  border-radius: var(--border-radius-lg);
  background: var(--color-accent);
  color: var(--color-text-inverse);
  font-size: 17px;
}

.sdd-header-text h3 {
  margin: 0;
  font-size: var(--font-size-xl);
  font-weight: var(--font-weight-semibold);
  color: var(--color-text-primary);
}

.sdd-header-text p {
  margin: 4px 0 0;
  max-width: 640px;
  font-size: var(--font-size-sm);
  line-height: 1.5;
  color: var(--color-text-secondary);
}

.sdd-datasets {
  display: flex;
  flex-direction: column;
  gap: var(--spacing-4);
  max-height: min(68vh, 760px);
  overflow-y: auto;
  padding: 2px;
}

.sdd-skeleton {
  display: flex;
  flex-direction: column;
  gap: var(--spacing-4);
}

.sdd-skeleton-card {
  display: flex;
  flex-direction: column;
  gap: var(--spacing-3);
  height: 180px;
  padding: var(--spacing-5);
  border: 1px solid var(--color-border-light);
  border-radius: var(--border-radius-xl);
}

.sdd-error {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: var(--spacing-3);
  padding: var(--spacing-4);
  border-radius: var(--border-radius-lg);
  background: var(--color-danger-light);
  color: var(--color-danger-dark, var(--color-danger));
  font-size: var(--font-size-sm);
}

.sdd-footer {
  display: flex;
  align-items: center;
  justify-content: flex-end;
  gap: var(--spacing-4);
}

.sdd-footer-note {
  display: inline-flex;
  align-items: center;
  gap: 6px;
  margin-right: auto;
  font-size: var(--font-size-xs);
  color: var(--color-text-tertiary);
}

.sdd-footer-note + .sdd-footer-note {
  margin-right: 0;
}
</style>
