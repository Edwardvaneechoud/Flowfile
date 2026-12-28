<template>
  <div
    class="kernel-card"
    :class="[
      `kernel-card--state-${kernel.state}`,
      { 'kernel-card--error': kernel.state === 'error' },
    ]"
  >
    <div class="kernel-card__header">
      <div class="kernel-card__title-row">
        <h4 class="kernel-card__name">{{ kernel.name }}</h4>
        <KernelStatusBadge :state="kernel.state" />
      </div>
      <div class="kernel-card__meta">
        <p class="kernel-card__id">{{ kernel.id }}</p>
        <span
          class="kernel-card__flavour"
          :class="`kernel-card__flavour--${kernel.image_flavour}`"
          :title="flavourTitle"
        >
          {{ flavourLabel }}
        </span>
        <span
          v-if="kernel.kernel_version"
          class="kernel-card__version"
          title="Kernel runtime version"
        >
          v{{ kernel.kernel_version }}
        </span>
      </div>
    </div>

    <div class="kernel-card__body">
      <div class="kernel-card__resources">
        <span class="kernel-card__resource" title="CPU cores">
          <i class="fa-solid fa-microchip"></i> {{ kernel.cpu_cores }} CPU
        </span>
        <span class="kernel-card__resource" title="Memory limit">
          <i class="fa-solid fa-memory"></i> {{ kernel.memory_gb }} GB
        </span>
        <span v-if="kernel.gpu" class="kernel-card__resource" title="GPU enabled">
          <i class="fa-solid fa-display"></i> GPU
        </span>
      </div>

      <!-- Live memory usage bar -->
      <div v-if="memoryInfo && memoryInfo.limit_bytes > 0" class="kernel-card__memory-bar">
        <div class="kernel-card__memory-header">
          <span class="kernel-card__memory-label">Memory</span>
          <span class="kernel-card__memory-value" :class="`memory-level--${memoryLevel}`">
            {{ memoryDisplay }} ({{ memoryInfo.usage_percent }}%)
          </span>
        </div>
        <div class="kernel-card__memory-track">
          <div
            class="kernel-card__memory-fill"
            :class="`memory-level--${memoryLevel}`"
            :style="{ width: `${Math.min(memoryInfo.usage_percent, 100)}%` }"
          ></div>
        </div>
      </div>

      <div v-if="kernel.packages.length > 0" class="kernel-card__packages">
        <span v-for="pkg in displayedPackages" :key="pkg" class="kernel-card__package-tag">
          {{ pkg }}
        </span>
        <span
          v-if="kernel.packages.length > maxPackagesShown"
          class="kernel-card__package-tag kernel-card__package-tag--more"
          :title="kernel.packages.slice(maxPackagesShown).join(', ')"
        >
          +{{ kernel.packages.length - maxPackagesShown }} more
        </span>
      </div>
      <div v-else class="kernel-card__no-packages">No extra packages</div>

      <div v-if="kernel.restart_needed" class="kernel-card__restart" role="status">
        <i class="fa-solid fa-rotate"></i>
        <span>
          Its packages or settings were changed while it was running. It keeps the ones shown here
          until you stop it and start it again.
        </span>
      </div>

      <div v-if="kernel.state === 'error' && kernel.error_message" class="kernel-card__error">
        <i class="fa-solid fa-triangle-exclamation"></i>
        <span>{{ kernel.error_message }}</span>
      </div>
    </div>

    <div class="kernel-card__actions">
      <button
        v-if="kernel.state === 'stopped' || kernel.state === 'error'"
        class="btn btn-primary btn-sm"
        :disabled="busy"
        @click="$emit('start', kernel.id)"
      >
        <i class="fa-solid fa-play"></i> Start
      </button>
      <button
        v-if="kernel.state === 'idle' || kernel.state === 'executing'"
        class="btn btn-secondary btn-sm"
        :disabled="busy"
        @click="$emit('stop', kernel.id)"
      >
        <i class="fa-solid fa-stop"></i> Stop
      </button>
      <button
        class="btn btn-secondary btn-sm"
        :disabled="busy"
        @click="$emit('details', kernel.id)"
      >
        <i class="fa-solid fa-circle-info"></i> Details
      </button>
      <button
        class="btn btn-danger btn-sm"
        :disabled="busy || kernel.state === 'starting' || kernel.state === 'creating'"
        @click="$emit('delete', kernel.id, kernel.name)"
      >
        <i class="fa-solid fa-trash-alt"></i> Delete
      </button>
    </div>
  </div>
</template>

<script setup lang="ts">
import { computed } from "vue";
import { KERNEL_FLAVOURS, type KernelInfo, type KernelMemoryInfo } from "../../types";
import KernelStatusBadge from "./KernelStatusBadge.vue";

const props = defineProps<{
  kernel: KernelInfo;
  busy: boolean;
  memoryInfo: KernelMemoryInfo | null;
}>();

const flavourMeta = computed(
  () => KERNEL_FLAVOURS.find((f) => f.value === props.kernel.image_flavour) ?? KERNEL_FLAVOURS[0],
);

const flavourLabel = computed(() => flavourMeta.value.label);

const flavourTitle = computed(() => {
  if (props.kernel.image_flavour === "custom") {
    return props.kernel.custom_image ?? props.kernel.image ?? "Custom image";
  }
  return props.kernel.image ?? flavourMeta.value.description;
});

defineEmits<{
  (e: "start", id: string): void;
  (e: "stop", id: string): void;
  (e: "details", id: string): void;
  (e: "delete", id: string, name: string): void;
}>();

const maxPackagesShown = 5;

const displayedPackages = computed(() => props.kernel.packages.slice(0, maxPackagesShown));

const formatBytes = (bytes: number): string => {
  const gb = bytes / (1024 * 1024 * 1024);
  return gb >= 1 ? `${gb.toFixed(1)} GB` : `${(bytes / (1024 * 1024)).toFixed(0)} MB`;
};

const memoryDisplay = computed(() => {
  if (!props.memoryInfo || props.memoryInfo.limit_bytes === 0) return null;
  const used = formatBytes(props.memoryInfo.used_bytes);
  const limit = formatBytes(props.memoryInfo.limit_bytes);
  return `${used} / ${limit}`;
});

const memoryLevel = computed((): "normal" | "warning" | "critical" => {
  if (!props.memoryInfo) return "normal";
  if (props.memoryInfo.usage_percent >= 95) return "critical";
  if (props.memoryInfo.usage_percent >= 80) return "warning";
  return "normal";
});
</script>

<style scoped>
.kernel-card {
  position: relative;
  background-color: var(--color-background-primary);
  border: 1px solid var(--color-border-light);
  border-radius: var(--border-radius-lg);
  padding: var(--spacing-4);
  padding-left: calc(var(--spacing-4) + 3px);
  display: flex;
  flex-direction: column;
  gap: var(--spacing-3);
  transition:
    border-color var(--transition-base) var(--transition-timing),
    box-shadow var(--transition-base) var(--transition-timing),
    transform var(--transition-base) var(--transition-timing);
  overflow: hidden;
}

.kernel-card::before {
  content: "";
  position: absolute;
  left: 0;
  top: 0;
  bottom: 0;
  width: 3px;
  background-color: var(--color-text-muted);
  transition: background-color var(--transition-base) var(--transition-timing);
}

.kernel-card--state-idle::before {
  background-color: var(--color-success);
}

.kernel-card--state-executing::before {
  background-color: var(--color-info);
  animation: km-stripe-pulse 1.6s ease-in-out infinite;
}

.kernel-card--state-starting::before {
  background-color: var(--color-warning);
  animation: km-stripe-pulse 1.6s ease-in-out infinite;
}

.kernel-card--state-creating::before {
  background-color: var(--color-info);
  animation: km-stripe-pulse 1.6s ease-in-out infinite;
}

.kernel-card--state-error::before {
  background-color: var(--color-danger);
}

.kernel-card--state-stopped::before {
  background-color: var(--color-border-secondary);
}

@keyframes km-stripe-pulse {
  0%,
  100% {
    opacity: 0.55;
  }
  50% {
    opacity: 1;
  }
}

.kernel-card:hover {
  border-color: var(--color-border-secondary);
  box-shadow: var(--shadow-md);
  transform: translateY(-1px);
}

.kernel-card--error {
  border-color: var(--color-danger);
}

.kernel-card__header {
  display: flex;
  flex-direction: column;
  gap: var(--spacing-0-5);
}

.kernel-card__title-row {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: var(--spacing-2);
}

.kernel-card__name {
  font-size: var(--font-size-base);
  font-weight: var(--font-weight-semibold);
  color: var(--color-text-primary);
  margin: 0;
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
}

.kernel-card__meta {
  display: flex;
  align-items: center;
  gap: var(--spacing-2);
}

.kernel-card__id {
  font-size: var(--font-size-2xs);
  color: var(--color-text-muted);
  font-family: var(--font-family-mono);
  margin: 0;
}

.kernel-card__version {
  font-size: var(--font-size-2xs);
  color: var(--color-accent);
  font-family: var(--font-family-mono);
  font-weight: var(--font-weight-medium);
  background-color: var(--color-accent-subtle);
  padding: 0 var(--spacing-1);
  border-radius: var(--border-radius-sm);
}

.kernel-card__flavour {
  font-size: var(--font-size-2xs);
  font-weight: var(--font-weight-medium);
  text-transform: uppercase;
  letter-spacing: 0.04em;
  padding: 0 var(--spacing-1);
  border-radius: var(--border-radius-sm);
  border: 1px solid currentColor;
}

.kernel-card__flavour--base {
  color: var(--color-text-secondary);
}

.kernel-card__flavour--ml {
  color: var(--color-success);
}

.kernel-card__flavour--lite {
  color: var(--color-info);
}

.kernel-card__flavour--notebook {
  color: var(--color-primary);
}

.kernel-card__flavour--custom {
  /* warning-dark is brown — unreadable on dark page bg. Use the brighter
     orange so the badge stays legible in both themes. */
  color: var(--color-warning);
}

.kernel-card__body {
  display: flex;
  flex-direction: column;
  gap: var(--spacing-2);
  flex: 1;
}

.kernel-card__resources {
  display: flex;
  align-items: center;
  gap: var(--spacing-3);
  font-size: var(--font-size-xs);
  color: var(--color-text-secondary);
}

.kernel-card__resource {
  display: inline-flex;
  align-items: center;
  gap: var(--spacing-1);
}

.kernel-card__resource i {
  color: var(--color-text-muted);
  font-size: var(--font-size-2xs);
}

.kernel-card__packages {
  display: flex;
  flex-wrap: wrap;
  gap: var(--spacing-1);
}

.kernel-card__package-tag {
  display: inline-block;
  background-color: var(--color-accent-subtle);
  color: var(--color-accent);
  font-size: var(--font-size-2xs);
  font-weight: var(--font-weight-medium);
  padding: var(--spacing-0-5) var(--spacing-1-5);
  border-radius: var(--border-radius-sm);
}

.kernel-card__package-tag--more {
  background-color: var(--color-background-tertiary);
  color: var(--color-text-tertiary);
  cursor: default;
}

.kernel-card__no-packages {
  font-size: var(--font-size-xs);
  color: var(--color-text-muted);
  font-style: italic;
}

/* ─── Memory bar ─────────────────────────────────────────────────────── */

.kernel-card__memory-bar {
  display: flex;
  flex-direction: column;
  gap: var(--spacing-1);
}

.kernel-card__memory-header {
  display: flex;
  align-items: center;
  justify-content: space-between;
  font-size: var(--font-size-2xs);
}

.kernel-card__memory-label {
  color: var(--color-text-muted);
}

.kernel-card__memory-value {
  font-family: var(--font-family-mono);
  font-weight: var(--font-weight-medium);
}

.kernel-card__memory-track {
  height: 6px;
  background-color: var(--color-background-tertiary);
  border-radius: var(--border-radius-full);
  overflow: hidden;
  box-shadow: inset 0 1px 2px rgba(0, 0, 0, 0.06);
}

.kernel-card__memory-fill {
  height: 100%;
  border-radius: var(--border-radius-full);
  transition:
    width 0.35s cubic-bezier(0.4, 0, 0.2, 1),
    background-color var(--transition-base) var(--transition-timing);
  box-shadow: 0 0 6px currentColor;
}

.kernel-card__memory-fill.memory-level--normal {
  background-color: var(--color-success);
}

.kernel-card__memory-fill.memory-level--warning {
  background-color: var(--color-warning);
}

.kernel-card__memory-fill.memory-level--critical {
  background-color: var(--color-danger);
}

.memory-level--normal {
  color: var(--color-success-hover);
}

.memory-level--warning {
  color: var(--color-warning-dark);
}

.memory-level--critical {
  color: var(--color-danger);
}

.kernel-card__restart {
  display: flex;
  gap: var(--spacing-1);
  font-size: var(--font-size-xs);
  color: var(--color-text-secondary);
}

.kernel-card__error {
  display: flex;
  align-items: flex-start;
  gap: var(--spacing-1-5);
  background-color: var(--color-danger-light);
  color: var(--color-danger);
  font-size: var(--font-size-xs);
  padding: var(--spacing-2);
  border-radius: var(--border-radius-sm);
  word-break: break-word;
}

.kernel-card__error i {
  flex-shrink: 0;
  margin-top: 1px;
}

.kernel-card__actions {
  display: flex;
  align-items: center;
  gap: var(--spacing-2);
  padding-top: var(--spacing-2);
  border-top: 1px solid var(--color-border-light);
}

.btn-sm {
  padding: var(--spacing-1) var(--spacing-2-5);
  font-size: var(--font-size-xs);
}
</style>
