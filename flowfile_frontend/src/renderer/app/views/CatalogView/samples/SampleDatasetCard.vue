<template>
  <article class="sd-card" :data-testid="`sample-${dataset.key}`">
    <header class="sd-head">
      <span class="sd-icon" aria-hidden="true"><i :class="icon"></i></span>
      <div class="sd-title">
        <h4>
          {{ dataset.title }}
          <el-tag size="small" type="info" round>
            {{ dataset.kind === "benchmark" ? "Benchmark" : "Starter" }}
          </el-tag>
        </h4>
        <p class="sd-muted">{{ dataset.tagline }}</p>
      </div>
      <el-tag :type="status.type" round data-testid="sample-status">
        <i :class="status.icon" aria-hidden="true"></i> {{ status.label }}
      </el-tag>
    </header>

    <p class="sd-muted">{{ dataset.description }}</p>

    <div v-if="dataset.scales.length" class="sd-field">
      <span id="sd-scale-label" class="sd-label">Scale factor</span>
      <div class="sd-scales" role="radiogroup" aria-labelledby="sd-scale-label">
        <button
          v-for="option in dataset.scales"
          :key="option.scale"
          type="button"
          role="radio"
          class="sd-scale"
          :class="{ 'sd-scale--selected': option.scale === selectedScale }"
          :aria-checked="option.scale === selectedScale"
          :title="scaleRefusal(option, freeBytes) ?? undefined"
          :data-testid="`sample-scale-${option.label}`"
          @click="selectedScale = option.scale"
        >
          <strong>
            {{ scaleName(option.scale) }}
            <i v-if="option.installed" class="fa-solid fa-circle-check" aria-label="loaded"></i>
          </strong>
          <span class="sd-muted">{{ compactCount(option.rows) }} rows</span>
          <span class="sd-muted">~{{ approxBytes(option.estimated_bytes) }}</span>
        </button>
      </div>
    </div>

    <div class="sd-field">
      <span class="sd-label">{{ dataset.scales.length ? "Tables at this scale" : "Tables" }}</span>
      <div class="sd-chips">
        <el-tag
          v-for="table in tables"
          :key="table.name"
          type="info"
          effect="plain"
          round
          :title="table.description"
        >
          <i class="fa-solid fa-table" aria-hidden="true"></i> {{ table.name }}
          <span class="sd-muted">{{ compactCount(table.rows) }}</span>
        </el-tag>
        <el-tag v-for="flow in dataset.flows" :key="flow" effect="plain" round>
          <i class="fa-solid fa-diagram-project" aria-hidden="true"></i> {{ flow }}
        </el-tag>
      </div>
    </div>

    <el-alert
      v-if="largeScale && !installed"
      type="warning"
      :closable="false"
      show-icon
      :title="largeScaleNote"
    />
    <el-alert
      v-if="installed?.legacy"
      type="info"
      :closable="false"
      show-icon
      :title="`An older Flowfile loaded this into the ${installed.catalog} catalog with a few hundred rows. Remove it to load the new ${compactCount(dataset.estimated_rows)}-row version.`"
    />

    <div v-if="job && job.status === 'running'" class="sd-field" data-testid="sample-progress">
      <el-progress
        :percentage="Math.round(progress * 100)"
        :show-text="false"
        :stroke-width="6"
        :aria-label="`Loading ${dataset.title}`"
      />
      <div class="sd-progress-meta sd-muted">
        <span>{{ jobLine(job) }}</span>
        <span>{{ elapsed(job, now) }}</span>
      </div>
    </div>
    <el-alert
      v-else-if="job && job.status === 'failed'"
      type="error"
      :closable="false"
      show-icon
      :title="job.error ?? 'The load failed.'"
    />

    <footer class="sd-foot">
      <span class="sd-muted">
        <template v-if="installed">{{ installedSummary(installed) }}</template>
        <template v-else>
          ~{{ approxBytes(estimate.bytes) }} on disk · {{ compactCount(estimate.rows) }} rows ·
          generated locally
        </template>
      </span>
      <div class="sd-actions">
        <template v-if="installed">
          <button
            v-if="canManage"
            type="button"
            class="btn btn-ghost btn-danger btn-sm"
            :disabled="isBusy || running"
            data-testid="sample-remove"
            @click="$emit('remove', selectedScale)"
          >
            <i class="fa-solid fa-trash-can"></i> Remove
          </button>
          <button
            type="button"
            class="btn btn-primary btn-sm"
            data-testid="sample-open"
            @click="$emit('open', installed.namespace_id)"
          >
            Open in catalog <i class="fa-solid fa-arrow-right"></i>
          </button>
        </template>
        <button
          v-else-if="job && job.status === 'running'"
          type="button"
          class="btn btn-secondary btn-sm"
          :disabled="!canManage || job.step === 'Cancelling'"
          data-testid="sample-cancel"
          @click="$emit('cancel', job.id)"
        >
          {{ job.step === "Cancelling" ? "Cancelling…" : "Cancel" }}
        </button>
        <el-tooltip v-else :content="loadBlocked ?? ''" :disabled="!loadBlocked" placement="top">
          <span>
            <button
              type="button"
              class="btn btn-primary btn-sm"
              :disabled="!!loadBlocked || isBusy"
              data-testid="sample-load"
              @click="$emit('load', selectedScale)"
            >
              <i class="fa-solid fa-download"></i>
              {{ job?.status === "failed" ? "Try again" : "Load" }}
              {{ scaleName(selectedScale) }}
            </button>
          </span>
        </el-tooltip>
      </div>
    </footer>
  </article>
</template>

<script setup lang="ts">
import { computed, onUnmounted, ref, watch } from "vue";
import type { SampleDataset, SampleJob } from "../../../api/samples.api";
import {
  approxBytes,
  compactCount,
  elapsed,
  installedAt,
  installedSummary,
  jobFor,
  jobLine,
  jobProgress,
  scaleName,
  scaleRefusal,
  tablesAt,
} from "./sampleFormat";

const props = defineProps<{
  dataset: SampleDataset;
  jobs: SampleJob[];
  canManage: boolean;
  freeBytes: number | null;
  otherLoadRunning: boolean;
  isBusy: boolean;
}>();

defineEmits<{
  (e: "load", scale: number | null): void;
  (e: "cancel", jobId: string): void;
  (e: "remove", scale: number | null): void;
  (e: "open", namespaceId: number): void;
}>();

const icon = computed(() =>
  props.dataset.key === "tpch" ? "fa-solid fa-gauge-high" : "fa-solid fa-store",
);

function initialScale(): number | null {
  if (!props.dataset.scales.length) return null;
  const loaded = props.dataset.scales.find((s) => s.installed);
  return loaded?.scale ?? props.dataset.default_scale ?? props.dataset.scales[0].scale;
}

const selectedScale = ref<number | null>(initialScale());
const selectedScaleOption = computed(
  () => props.dataset.scales.find((s) => s.scale === selectedScale.value) ?? null,
);
const installed = computed(() => installedAt(props.dataset, selectedScale.value));
const job = computed(() => jobFor(props.jobs, props.dataset.key, selectedScale.value));
const running = computed(() => job.value?.status === "running");
const progress = computed(() => (job.value ? jobProgress(job.value) : 0));
const tables = computed(() => tablesAt(props.dataset, selectedScaleOption.value));

const estimate = computed(() =>
  selectedScaleOption.value
    ? { rows: selectedScaleOption.value.rows, bytes: selectedScaleOption.value.estimated_bytes }
    : { rows: props.dataset.estimated_rows, bytes: props.dataset.estimated_bytes },
);

const largeScale = computed(() => (selectedScale.value ?? 0) >= 100);
const largeScaleNote = computed(
  () =>
    `${scaleName(selectedScale.value)} is large: about ${compactCount(estimate.value.rows)} rows ` +
    `and ~${approxBytes(estimate.value.bytes)} on disk. It loads in the background in chunks, so ` +
    "memory stays low, but it takes a while, and the benchmark flows over it need a machine with " +
    "plenty of memory.",
);

const loadBlocked = computed((): string | null => {
  if (!props.canManage) return "Only an administrator can load sample data on this server.";
  if (props.otherLoadRunning) return "Another sample dataset is loading; wait for it to finish.";
  if (selectedScaleOption.value) return scaleRefusal(selectedScaleOption.value, props.freeBytes);
  return null;
});

const status = computed(() => {
  if (running.value) {
    return {
      type: "primary" as const,
      icon: "fa-solid fa-circle-notch fa-spin",
      label: `Loading ${Math.round(progress.value * 100)}%`,
    };
  }
  if (installed.value) {
    return { type: "success" as const, icon: "fa-solid fa-circle-check", label: "Loaded" };
  }
  return { type: "info" as const, icon: "fa-regular fa-circle", label: "Not loaded" };
});

const now = ref(Date.now() / 1000);
let clock: ReturnType<typeof setInterval> | null = null;
watch(
  running,
  (isRunning) => {
    if (isRunning && !clock) {
      clock = setInterval(() => (now.value = Date.now() / 1000), 1000);
    } else if (!isRunning && clock) {
      clearInterval(clock);
      clock = null;
    }
  },
  { immediate: true },
);
onUnmounted(() => clock && clearInterval(clock));
</script>

<style scoped>
.sd-card {
  display: flex;
  flex-direction: column;
  gap: var(--spacing-4);
  padding: var(--spacing-5);
  border: 1px solid var(--color-border-primary);
  border-radius: var(--border-radius-xl);
  background: var(--color-background-primary);
}

.sd-head,
.sd-foot {
  display: flex;
  align-items: flex-start;
  gap: var(--spacing-3);
}

.sd-icon {
  display: flex;
  align-items: center;
  justify-content: center;
  flex-shrink: 0;
  width: 44px;
  height: 44px;
  border-radius: var(--border-radius-lg);
  background: var(--color-accent-subtle);
  color: var(--color-accent);
  font-size: 18px;
}

.sd-title {
  flex: 1;
  min-width: 0;
}

.sd-title h4 {
  display: flex;
  align-items: center;
  gap: var(--spacing-2);
  margin: 0 0 2px;
  font-size: var(--font-size-lg);
}

.sd-muted {
  margin: 0;
  font-size: var(--font-size-sm);
  color: var(--color-text-tertiary);
}

.sd-field {
  display: flex;
  flex-direction: column;
  gap: var(--spacing-2);
}

.sd-label {
  font-size: var(--font-size-xs);
  font-weight: var(--font-weight-semibold);
  color: var(--color-text-secondary);
}

.sd-scales {
  display: grid;
  grid-template-columns: repeat(auto-fit, minmax(110px, 1fr));
  gap: var(--spacing-2);
}

.sd-scale {
  display: flex;
  flex-direction: column;
  align-items: flex-start;
  padding: var(--spacing-2) var(--spacing-3);
  border: 1px solid var(--color-border-light);
  border-radius: var(--border-radius-lg);
  background: var(--color-background-secondary);
  color: var(--color-text-primary);
  text-align: left;
  cursor: pointer;
}

.sd-scale:hover,
.sd-scale--selected {
  border-color: var(--color-accent);
}

.sd-scale--selected {
  background: var(--color-accent-subtle);
}

.sd-scale .fa-circle-check {
  color: var(--color-success);
}

.sd-scale .sd-muted {
  font-size: var(--font-size-xs);
}

.sd-chips {
  display: flex;
  flex-wrap: wrap;
  gap: 6px;
}

.sd-chips .sd-muted {
  margin-left: 4px;
  font-size: inherit;
}

.sd-progress-meta {
  display: flex;
  justify-content: space-between;
  font-size: var(--font-size-xs);
}

.sd-foot {
  align-items: center;
  justify-content: space-between;
  padding-top: var(--spacing-3);
  border-top: 1px solid var(--color-border-light);
}

.sd-foot > .sd-muted {
  font-size: var(--font-size-xs);
}

.sd-actions {
  display: flex;
  gap: var(--spacing-2);
  flex-shrink: 0;
}
</style>
