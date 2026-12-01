<template>
  <div
    v-if="store.overview && (running || !store.offerDismissed)"
    class="sd-banner"
    :class="{ 'sd-banner--compact': loaded.length > 0 && !running }"
    data-testid="sample-data-banner"
  >
    <span class="sd-banner-icon" aria-hidden="true"><i class="fa-solid fa-flask"></i></span>

    <div v-if="running" class="sd-banner-text">
      <span class="sd-banner-title">Loading {{ runningLabel }}…</span>
      <span class="sd-banner-progress">
        <span class="sd-banner-track">
          <span class="sd-banner-bar" :style="{ width: `${Math.max(progress * 100, 3)}%` }"></span>
        </span>
        <span class="sd-banner-sub">{{ Math.round(progress * 100) }}%</span>
      </span>
    </div>
    <div v-else-if="loaded.length" class="sd-banner-text">
      <span class="sd-banner-title">Sample data</span>
      <span class="sd-banner-chips">
        <button
          v-for="item in loaded"
          :key="item.key"
          type="button"
          class="sd-banner-chip"
          :title="`Open ${item.label} in the catalog`"
          @click="$emit('openNamespace', item.namespaceId)"
        >
          <i :class="item.icon" aria-hidden="true"></i>{{ item.label }}
        </button>
      </span>
    </div>
    <div v-else class="sd-banner-text">
      <span class="sd-banner-title">Explore with sample data</span>
      <span class="sd-banner-sub">
        Load a retail starter set with ready-made flows, or the TPC-H benchmark from 60 thousand to
        600 million rows. Generated locally in seconds.
      </span>
    </div>

    <button
      type="button"
      class="sd-banner-cta"
      :class="{ 'sd-banner-cta--quiet': loaded.length > 0 || running }"
      data-testid="sample-data-open"
      @click="store.open()"
    >
      {{ running ? "View progress" : loaded.length ? "Manage" : "Browse sample data" }}
    </button>
    <button
      v-if="!running"
      type="button"
      class="sd-banner-dismiss"
      aria-label="Dismiss"
      title="Hide; sample data stays under New"
      data-testid="sample-data-dismiss"
      @click="store.dismissOffer()"
    >
      <i class="fa-solid fa-xmark"></i>
    </button>
  </div>
</template>

<script setup lang="ts">
import { computed, onMounted } from "vue";
import { useSampleDataStore } from "../../../stores/sample-data-store";
import { jobProgress, scaleName } from "./sampleFormat";

defineEmits<{ (e: "openNamespace", namespaceId: number): void }>();

const store = useSampleDataStore();

onMounted(() => {
  if (!store.overview) void store.refresh();
});

const running = computed(() => store.runningJob);
const progress = computed(() => (running.value ? jobProgress(running.value) : 0));

function titleOf(key: string): string {
  return store.overview?.datasets.find((d) => d.key === key)?.title ?? key;
}

const runningLabel = computed(() => {
  const job = running.value;
  if (!job) return "";
  return job.scale === null
    ? titleOf(job.dataset)
    : `${titleOf(job.dataset)} ${scaleName(job.scale)}`;
});

const loaded = computed(() =>
  (store.overview?.datasets ?? []).flatMap((dataset) =>
    dataset.installed.map((item) => ({
      key: `${dataset.key}:${item.schema_name}`,
      namespaceId: item.namespace_id,
      icon: dataset.key === "tpch" ? "fa-solid fa-gauge-high" : "fa-solid fa-store",
      label: item.scale === null ? dataset.title : `TPC-H ${scaleName(item.scale)}`,
    })),
  ),
);
</script>

<style scoped>
.sd-banner {
  display: flex;
  align-items: center;
  gap: var(--spacing-3);
  margin-bottom: var(--spacing-6);
  padding: var(--spacing-3) var(--spacing-4);
  background: var(--color-accent-subtle);
  border: 1px solid var(--color-accent);
  border-radius: var(--border-radius-lg);
}

.sd-banner--compact {
  background: var(--color-background-secondary);
  border-color: var(--color-border-light);
}

.sd-banner-icon {
  display: flex;
  align-items: center;
  justify-content: center;
  flex-shrink: 0;
  width: 34px;
  height: 34px;
  border-radius: var(--border-radius-md);
  background: var(--color-accent);
  color: var(--color-text-inverse);
  font-size: 15px;
}

.sd-banner--compact .sd-banner-icon {
  background: var(--color-accent-subtle);
  color: var(--color-accent);
}

.sd-banner-text {
  display: flex;
  flex-direction: column;
  gap: 3px;
  flex: 1;
  min-width: 0;
}

.sd-banner-title {
  font-size: var(--font-size-sm);
  font-weight: var(--font-weight-semibold);
  color: var(--color-text-primary);
}

.sd-banner-sub {
  font-size: var(--font-size-xs);
  color: var(--color-text-secondary);
  font-variant-numeric: tabular-nums;
}

.sd-banner-progress {
  display: flex;
  align-items: center;
  gap: var(--spacing-2);
}

.sd-banner-track {
  flex: 1;
  max-width: 320px;
  height: 5px;
  border-radius: var(--border-radius-full);
  background: color-mix(in srgb, var(--color-accent) 18%, transparent);
  overflow: hidden;
}

.sd-banner-bar {
  display: block;
  height: 100%;
  border-radius: inherit;
  background: var(--color-accent);
  transition: width 0.6s ease;
}

.sd-banner-chips {
  display: flex;
  flex-wrap: wrap;
  gap: 6px;
}

.sd-banner-chip {
  display: inline-flex;
  align-items: center;
  gap: 6px;
  padding: 2px 10px;
  border: 1px solid var(--color-border-primary);
  border-radius: var(--border-radius-full);
  background: var(--color-background-primary);
  color: var(--color-text-secondary);
  font-size: var(--font-size-xs);
  cursor: pointer;
  transition:
    border-color var(--transition-fast),
    color var(--transition-fast);
}

.sd-banner-chip i {
  font-size: 10px;
  color: var(--color-accent);
}

.sd-banner-chip:hover {
  border-color: var(--color-accent);
  color: var(--color-text-primary);
}

.sd-banner-cta {
  flex-shrink: 0;
  padding: var(--spacing-2) var(--spacing-4);
  background: var(--color-accent);
  border: 1px solid var(--color-accent);
  border-radius: var(--border-radius-md);
  color: var(--color-text-inverse);
  font-size: var(--font-size-sm);
  font-weight: var(--font-weight-medium);
  white-space: nowrap;
  cursor: pointer;
  transition: background var(--transition-fast);
}

.sd-banner-cta:hover {
  background: var(--color-accent-hover, var(--color-accent));
}

.sd-banner-cta--quiet {
  background: transparent;
  color: var(--color-accent);
}

.sd-banner-dismiss {
  display: flex;
  align-items: center;
  justify-content: center;
  flex-shrink: 0;
  width: 26px;
  height: 26px;
  padding: 0;
  border: none;
  border-radius: var(--border-radius-full);
  background: transparent;
  color: var(--color-text-secondary);
  cursor: pointer;
}

.sd-banner-dismiss:hover {
  background: var(--color-background-tertiary);
  color: var(--color-text-primary);
}

.sd-banner-cta--quiet:hover {
  background: var(--color-accent-subtle);
}
</style>
