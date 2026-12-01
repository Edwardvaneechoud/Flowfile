<template>
  <article
    class="sd-card"
    :class="{ 'sd-card--loaded': installed }"
    :data-testid="`sample-${dataset.key}`"
  >
    <header class="sd-card-head">
      <span class="sd-card-icon" :class="`sd-card-icon--${dataset.kind}`" aria-hidden="true">
        <i :class="icon"></i>
      </span>
      <div class="sd-card-title">
        <div class="sd-card-title-row">
          <h4>{{ dataset.title }}</h4>
          <span class="sd-kind">{{ dataset.kind === "benchmark" ? "Benchmark" : "Starter" }}</span>
        </div>
        <p class="sd-tagline">{{ dataset.tagline }}</p>
      </div>
      <span class="sd-status" :class="`sd-status--${status.kind}`" data-testid="sample-status">
        <i :class="status.icon" aria-hidden="true"></i>
        {{ status.label }}
      </span>
    </header>

    <p class="sd-description">{{ dataset.description }}</p>

    <div v-if="dataset.scales.length" class="sd-field">
      <span id="sd-scale-label" class="sd-field-label">Scale factor</span>
      <div class="sd-scales" role="radiogroup" aria-labelledby="sd-scale-label">
        <button
          v-for="option in dataset.scales"
          :key="option.scale"
          type="button"
          role="radio"
          class="sd-scale"
          :class="{
            'sd-scale--selected': option.scale === selectedScale,
            'sd-scale--loaded': option.installed,
          }"
          :aria-checked="option.scale === selectedScale"
          :title="scaleRefusal(option, freeBytes) ?? undefined"
          :data-testid="`sample-scale-${option.label}`"
          @click="selectedScale = option.scale"
        >
          <span class="sd-scale-name">
            {{ scaleName(option.scale) }}
            <i v-if="option.installed" class="fa-solid fa-circle-check" aria-label="loaded"></i>
          </span>
          <span class="sd-scale-rows">{{ compactCount(option.rows) }} rows</span>
          <span class="sd-scale-size">~{{ approxBytes(option.estimated_bytes) }}</span>
        </button>
      </div>
    </div>

    <div class="sd-field">
      <span class="sd-field-label">{{
        dataset.scales.length ? "Tables at this scale" : "Tables"
      }}</span>
      <ul class="sd-chips">
        <li v-for="table in tables" :key="table.name" class="sd-chip" :title="table.description">
          <i class="fa-solid fa-table" aria-hidden="true"></i>
          <span class="sd-chip-name">{{ table.name }}</span>
          <span class="sd-chip-rows">{{ compactCount(table.rows) }}</span>
        </li>
        <li v-for="flow in dataset.flows" :key="flow" class="sd-chip sd-chip--flow">
          <i class="fa-solid fa-diagram-project" aria-hidden="true"></i>
          <span class="sd-chip-name">{{ flow }}</span>
        </li>
      </ul>
    </div>

    <div v-if="largeScale && !installed" class="sd-notice sd-notice--warning" role="note">
      <i class="fa-solid fa-triangle-exclamation" aria-hidden="true"></i>
      <span>
        {{ scaleName(selectedScale) }} is large: about {{ compactCount(estimate.rows) }} rows and
        ~{{ approxBytes(estimate.bytes) }} on disk. It loads in the background in chunks, so memory
        stays low, but it takes a while, and the benchmark queries and flows over it need a machine
        with plenty of memory.
      </span>
    </div>

    <div v-if="installed?.legacy" class="sd-notice" role="note">
      <i class="fa-solid fa-circle-info" aria-hidden="true"></i>
      <span>
        An older Flowfile loaded this into the <strong>{{ installed.catalog }}</strong> catalog with
        a few hundred rows. Remove it to load the new {{ compactCount(dataset.estimated_rows) }}-row
        version.
      </span>
    </div>

    <div v-if="job && job.status === 'running'" class="sd-progress" data-testid="sample-progress">
      <div
        class="sd-progress-track"
        role="progressbar"
        :aria-valuenow="Math.round(progress * 100)"
        aria-valuemin="0"
        aria-valuemax="100"
        :aria-label="`Loading ${dataset.title}`"
      >
        <div class="sd-progress-bar" :style="{ width: `${Math.max(progress * 100, 3)}%` }"></div>
      </div>
      <div class="sd-progress-meta">
        <span class="sd-progress-line">{{ jobLine(job) }}</span>
        <span class="sd-progress-time">{{ elapsed(job, now) }}</span>
      </div>
    </div>
    <div v-else-if="job && job.status === 'failed'" class="sd-notice sd-notice--error" role="alert">
      <i class="fa-solid fa-triangle-exclamation" aria-hidden="true"></i>
      <span>{{ job.error }}</span>
    </div>

    <footer class="sd-card-foot">
      <span class="sd-foot-meta">
        <template v-if="installed">{{ installedSummary(installed) }}</template>
        <template v-else-if="estimate">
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
            v-if="dataset.key === 'tpch' && !installed.legacy"
            type="button"
            class="btn btn-secondary btn-sm"
            :aria-expanded="showQueries"
            data-testid="sample-queries-toggle"
            @click="showQueries = !showQueries"
          >
            <i class="fa-solid fa-gauge-high"></i> Benchmark queries
            <i
              class="fa-solid fa-chevron-down sd-caret"
              :class="{ 'sd-caret--open': showQueries }"
            ></i>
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
        <template v-else-if="job && job.status === 'running'">
          <button
            type="button"
            class="btn btn-secondary btn-sm"
            :disabled="!canManage || job.step === 'Cancelling'"
            data-testid="sample-cancel"
            @click="$emit('cancel', job.id)"
          >
            {{ job.step === "Cancelling" ? "Cancelling…" : "Cancel" }}
          </button>
        </template>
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
              <template v-if="selectedScaleOption">{{
                scaleName(selectedScaleOption.scale)
              }}</template>
            </button>
          </span>
        </el-tooltip>
      </div>
    </footer>

    <section v-if="showQueries && installed" class="sd-queries" aria-label="Benchmark queries">
      <p class="sd-queries-intro">
        Each query is also a virtual table in <code>{{ installed.schema_name }}</code> (for example
        <code>q01_pricing_summary_report</code>), so you can preview it or read it in a flow. Open
        one in the SQL editor to time it on this machine.
      </p>
      <p v-if="queriesError" class="sd-notice sd-notice--error">{{ queriesError }}</p>
      <ul v-else class="sd-query-list">
        <li v-for="query in queries" :key="query.number" class="sd-query">
          <span class="sd-query-num">Q{{ query.number }}</span>
          <span class="sd-query-text">
            <span class="sd-query-title">{{ query.title }}</span>
            <span class="sd-query-desc">{{ query.description }}</span>
          </span>
          <button
            type="button"
            class="btn btn-ghost btn-sm"
            :data-testid="`sample-query-${query.number}`"
            @click="$emit('openSql', query.sql, `TPC-H Q${query.number}`)"
          >
            Open in SQL editor
          </button>
        </li>
      </ul>
    </section>
  </article>
</template>

<script setup lang="ts">
import { computed, onUnmounted, ref, watch } from "vue";
import {
  SamplesApi,
  type BenchmarkQuery,
  type SampleDataset,
  type SampleJob,
} from "../../../api/samples.api";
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
  (e: "openSql", sql: string, name: string): void;
}>();

const ICONS: Record<string, string> = {
  retail: "fa-solid fa-store",
  tpch: "fa-solid fa-gauge-high",
};
const icon = computed(() => ICONS[props.dataset.key] ?? "fa-solid fa-database");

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

const loadBlocked = computed((): string | null => {
  if (!props.canManage) return "Only an administrator can load sample data on this server.";
  if (props.otherLoadRunning) return "Another sample dataset is loading; wait for it to finish.";
  if (selectedScaleOption.value) return scaleRefusal(selectedScaleOption.value, props.freeBytes);
  return null;
});

const status = computed(() => {
  if (running.value) {
    return {
      kind: "running",
      icon: "fa-solid fa-circle-notch fa-spin",
      label: `Loading ${Math.round(progress.value * 100)}%`,
    };
  }
  if (installed.value) return { kind: "loaded", icon: "fa-solid fa-circle-check", label: "Loaded" };
  return { kind: "idle", icon: "fa-regular fa-circle", label: "Not loaded" };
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

const showQueries = ref(false);
const queries = ref<BenchmarkQuery[]>([]);
const queriesError = ref<string | null>(null);
let querySeq = 0;
watch(
  [showQueries, selectedScale],
  async ([shown, scale]) => {
    if (!shown || scale === null) return;
    const seq = ++querySeq;
    try {
      const answer = await SamplesApi.benchmarkQueries(scale);
      if (seq === querySeq) {
        queries.value = answer;
        queriesError.value = null;
      }
    } catch {
      if (seq === querySeq) queriesError.value = "Couldn't load the benchmark queries.";
    }
  },
  { immediate: true },
);
</script>

<style scoped>
.sd-card {
  display: flex;
  flex-direction: column;
  gap: var(--spacing-4);
  padding: var(--spacing-5);
  background: var(--color-background-primary);
  border: 1px solid var(--color-border-primary);
  border-radius: var(--border-radius-xl);
  box-shadow: var(--shadow-xs);
  transition:
    border-color var(--transition-fast),
    box-shadow var(--transition-fast);
}

.sd-card:hover {
  box-shadow: var(--shadow-sm);
}

.sd-card-head {
  display: flex;
  align-items: flex-start;
  gap: var(--spacing-3);
}

.sd-card-icon {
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

.sd-card-icon--benchmark {
  background: color-mix(in srgb, var(--color-accent-purple) 14%, transparent);
  color: var(--color-accent-purple);
}

.sd-card-title {
  flex: 1;
  min-width: 0;
}

.sd-card-title-row {
  display: flex;
  align-items: center;
  gap: var(--spacing-2);
}

.sd-card-title h4 {
  margin: 0;
  font-size: var(--font-size-lg);
  font-weight: var(--font-weight-semibold);
  color: var(--color-text-primary);
}

.sd-kind {
  padding: 1px 8px;
  border-radius: var(--border-radius-full);
  background: var(--color-background-tertiary);
  color: var(--color-text-secondary);
  font-size: var(--font-size-2xs, 10px);
  font-weight: var(--font-weight-semibold);
  letter-spacing: 0.04em;
  text-transform: uppercase;
}

.sd-tagline {
  margin: 2px 0 0;
  font-size: var(--font-size-sm);
  color: var(--color-text-secondary);
}

.sd-status {
  display: inline-flex;
  align-items: center;
  gap: 6px;
  flex-shrink: 0;
  padding: 3px 10px;
  border-radius: var(--border-radius-full);
  font-size: var(--font-size-xs);
  font-weight: var(--font-weight-medium);
  white-space: nowrap;
}

.sd-status--idle {
  background: var(--color-background-tertiary);
  color: var(--color-text-tertiary);
}

.sd-status--loaded {
  background: var(--color-success-light);
  color: var(--color-success-dark, var(--color-success));
}

.sd-status--running {
  background: var(--color-accent-subtle);
  color: var(--color-accent);
}

.sd-description {
  margin: 0;
  font-size: var(--font-size-sm);
  line-height: 1.55;
  color: var(--color-text-tertiary);
}

.sd-field {
  display: flex;
  flex-direction: column;
  gap: var(--spacing-2);
}

.sd-field-label {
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
  gap: 2px;
  padding: var(--spacing-2) var(--spacing-3);
  background: var(--color-background-secondary);
  border: 1px solid var(--color-border-light);
  border-radius: var(--border-radius-lg);
  color: var(--color-text-primary);
  text-align: left;
  cursor: pointer;
  transition:
    border-color var(--transition-fast),
    background var(--transition-fast),
    box-shadow var(--transition-fast);
}

.sd-scale:hover {
  border-color: var(--color-accent);
}

.sd-scale:focus-visible {
  outline: none;
  box-shadow: 0 0 0 3px var(--color-focus-ring-accent, rgba(8, 145, 178, 0.25));
}

.sd-scale--selected {
  border-color: var(--color-accent);
  background: var(--color-accent-subtle);
  box-shadow: inset 0 0 0 1px var(--color-accent);
}

.sd-scale-name {
  display: inline-flex;
  align-items: center;
  gap: 6px;
  font-size: var(--font-size-sm);
  font-weight: var(--font-weight-semibold);
}

.sd-scale-name .fa-circle-check {
  color: var(--color-success);
  font-size: 12px;
}

.sd-scale-rows,
.sd-scale-size {
  font-size: var(--font-size-xs);
  color: var(--color-text-tertiary);
  font-variant-numeric: tabular-nums;
}

.sd-chips {
  display: flex;
  flex-wrap: wrap;
  gap: 6px;
  margin: 0;
  padding: 0;
  list-style: none;
}

.sd-chip {
  display: inline-flex;
  align-items: center;
  gap: 6px;
  padding: 3px 10px;
  border: 1px solid var(--color-border-light);
  border-radius: var(--border-radius-full);
  background: var(--color-background-secondary);
  font-size: var(--font-size-xs);
  color: var(--color-text-secondary);
}

.sd-chip i {
  font-size: 10px;
  color: var(--color-text-muted);
}

.sd-chip-name {
  font-family: var(--font-family-mono, ui-monospace, SFMono-Regular, Menlo, monospace);
  color: var(--color-text-primary);
}

.sd-chip-rows {
  color: var(--color-text-tertiary);
  font-variant-numeric: tabular-nums;
}

.sd-chip--flow .sd-chip-name {
  font-family: inherit;
}

.sd-chip--flow i {
  color: var(--color-accent);
}

.sd-notice {
  display: flex;
  align-items: flex-start;
  gap: var(--spacing-2);
  margin: 0;
  padding: var(--spacing-2) var(--spacing-3);
  border-radius: var(--border-radius-md);
  background: var(--color-background-secondary);
  border: 1px solid var(--color-border-light);
  font-size: var(--font-size-xs);
  line-height: 1.5;
  color: var(--color-text-secondary);
}

.sd-notice i {
  margin-top: 2px;
  color: var(--color-info, var(--color-accent));
}

.sd-notice--warning {
  background: var(--color-warning-light);
  border-color: transparent;
  color: var(--color-text-primary);
}

.sd-notice--warning i {
  color: var(--color-warning);
}

.sd-notice--error {
  background: var(--color-danger-light);
  border-color: transparent;
  color: var(--color-danger-dark, var(--color-danger));
}

.sd-notice--error i {
  color: var(--color-danger);
}

.sd-progress {
  display: flex;
  flex-direction: column;
  gap: 6px;
}

.sd-progress-track {
  height: 6px;
  border-radius: var(--border-radius-full);
  background: var(--color-background-tertiary);
  overflow: hidden;
}

.sd-progress-bar {
  height: 100%;
  border-radius: inherit;
  background: linear-gradient(
    90deg,
    var(--color-accent),
    var(--color-accent-light, var(--color-accent))
  );
  transition: width 0.6s ease;
}

.sd-progress-meta {
  display: flex;
  justify-content: space-between;
  gap: var(--spacing-3);
  font-size: var(--font-size-xs);
  color: var(--color-text-tertiary);
  font-variant-numeric: tabular-nums;
}

.sd-card-foot {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: var(--spacing-3);
  padding-top: var(--spacing-3);
  border-top: 1px solid var(--color-border-light);
}

.sd-foot-meta {
  font-size: var(--font-size-xs);
  color: var(--color-text-tertiary);
  font-variant-numeric: tabular-nums;
}

.sd-actions {
  display: flex;
  align-items: center;
  gap: var(--spacing-2);
  flex-shrink: 0;
}

.sd-caret {
  font-size: 10px;
  transition: transform var(--transition-fast);
}

.sd-caret--open {
  transform: rotate(180deg);
}

.sd-queries {
  display: flex;
  flex-direction: column;
  gap: var(--spacing-2);
  margin-top: calc(-1 * var(--spacing-2));
}

.sd-queries-intro {
  margin: 0;
  font-size: var(--font-size-xs);
  color: var(--color-text-tertiary);
}

.sd-queries-intro code {
  font-size: 11px;
  padding: 1px 5px;
  border-radius: var(--border-radius-sm);
  background: var(--color-background-tertiary);
}

.sd-query-list {
  display: flex;
  flex-direction: column;
  margin: 0;
  padding: 0;
  list-style: none;
  border: 1px solid var(--color-border-light);
  border-radius: var(--border-radius-lg);
  overflow: hidden;
}

.sd-query {
  display: flex;
  align-items: center;
  gap: var(--spacing-3);
  padding: var(--spacing-2) var(--spacing-3);
}

.sd-query + .sd-query {
  border-top: 1px solid var(--color-border-light);
}

.sd-query:hover {
  background: var(--color-background-hover);
}

.sd-query-num {
  flex-shrink: 0;
  width: 34px;
  font-family: var(--font-family-mono, ui-monospace, SFMono-Regular, Menlo, monospace);
  font-size: var(--font-size-xs);
  font-weight: var(--font-weight-semibold);
  color: var(--color-accent-purple);
}

.sd-query-text {
  display: flex;
  flex-direction: column;
  flex: 1;
  min-width: 0;
}

.sd-query-title {
  font-size: var(--font-size-sm);
  font-weight: var(--font-weight-medium);
  color: var(--color-text-primary);
}

.sd-query-desc {
  font-size: var(--font-size-xs);
  color: var(--color-text-tertiary);
}
</style>
