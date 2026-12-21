<script setup lang="ts">
import { computed, onBeforeUnmount, ref, watch } from "vue";
import { useDrawerStore } from "../../../stores/drawer-store";
import { useEditorStore } from "../../../stores/editor-store";
import { useFlowStore } from "../../../stores/flow-store";
import { useResultsStore } from "../../../stores/results-store";
import { runSummary } from "../../../utils/runDiagnostics";
import { useNodeTypeName } from "../../../composables/useNodeTypeName";

const props = withDefaults(
  defineProps<{
    variant: "chip" | "inline" | "headline";
    // Inside another button (the header toggle): no click of its own.
    passive?: boolean;
    iconOnly?: boolean;
    // Headline without its detail line (the compact pane).
    brief?: boolean;
  }>(),
  { passive: false, iconOnly: false, brief: false },
);
// The failed node is named by its type; this loads the type names.
useNodeTypeName();

const editor = useEditorStore();
const drawer = useDrawerStore();
const flow = useFlowStore();
const results = useResultsStore();

const now = ref(Date.now());
const summary = computed(() =>
  runSummary(results.reportFor(flow.flowId), {
    now: now.value,
    clientStart: results.runClock[flow.flowId],
    starting: !!results.runPending[flow.flowId],
    statusLost: editor.runStatusLost,
  }),
);
const live = computed(() => summary.value.tone === "running" || summary.value.tone === "starting");

let timer: ReturnType<typeof setInterval> | undefined;
watch(
  live,
  (on) => {
    clearInterval(timer);
    timer = undefined;
    now.value = Date.now();
    if (on) timer = setInterval(() => (now.value = Date.now()), 1000);
  },
  { immediate: true },
);
onBeforeUnmount(() => clearInterval(timer));

const clickable = computed(() => props.variant !== "headline" && !props.passive);
const text = computed(() => {
  if (props.iconOnly) return "";
  return props.variant === "chip" ? summary.value.short : summary.value.inline;
});
const title = computed(() =>
  [summary.value.headline, summary.value.detail].filter(Boolean).join(" · "),
);

function open() {
  if (!clickable.value) return;
  const failure = summary.value.tone === "failed" ? summary.value.firstFailure : null;
  if (failure) drawer.showFailure(failure.node_id);
  else drawer.showResults();
}
</script>

<template>
  <div
    v-if="variant === 'headline'"
    class="run-summary run-summary--headline"
    :class="'tone-' + summary.tone"
  >
    <span class="material-icons icon" aria-hidden="true">{{ summary.icon }}</span>
    <div class="body">
      <strong class="headline" role="status">{{ summary.headline }}</strong>
      <span v-if="summary.detail && !brief" class="detail">{{ summary.detail }}</span>
    </div>
  </div>
  <span
    v-else-if="variant === 'chip' || summary.tone !== 'none'"
    class="run-summary"
    :class="['run-summary--' + variant, 'tone-' + summary.tone, { clickable }]"
    :role="clickable ? 'button' : undefined"
    :tabindex="clickable ? 0 : undefined"
    :title="clickable ? title || undefined : undefined"
    :aria-label="clickable && title ? 'Show run results. ' + title : undefined"
    @click="open"
    @keydown.enter.prevent="open"
    @keydown.space.prevent="open"
  >
    <span class="material-icons icon" aria-hidden="true">{{ summary.icon }}</span>
    <span v-if="text" class="text">{{ text }}</span>
  </span>
</template>

<style scoped>
.run-summary {
  display: inline-flex;
  align-items: center;
  gap: 6px;
  min-width: 0;
  font-variant-numeric: tabular-nums;
  color: var(--color-text-secondary);
}
.run-summary--inline {
  max-width: 100%;
  font-size: var(--font-size-sm);
  padding: 2px 8px;
  border-radius: 999px;
}
.run-summary--chip {
  font-size: var(--font-size-sm);
}
.clickable {
  cursor: pointer;
}
.run-summary--inline.clickable:hover,
.run-summary--inline.clickable:focus-visible {
  background: var(--color-background-secondary);
}
.text {
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
  min-width: 0;
}
.icon {
  flex: none;
  font-size: 16px;
}
.run-summary--headline {
  display: flex;
  align-items: flex-start;
  gap: 10px;
  padding: 10px 14px;
}
.run-summary--headline .icon {
  font-size: 20px;
}
.body {
  display: flex;
  flex-wrap: wrap;
  align-items: baseline;
  gap: 2px 10px;
  min-width: 0;
}
.headline {
  color: var(--color-text-primary);
  font-size: var(--font-size-md);
  font-weight: var(--font-weight-semibold);
}
.detail {
  color: var(--color-text-secondary);
  font-size: var(--font-size-sm);
}
.tone-success .icon {
  color: var(--color-success);
}
.tone-failed .icon {
  color: var(--color-danger);
}
/* Text takes the darker tokens: readable at 12px, and they flip in dark mode. */
.tone-success .text,
.tone-failed .text,
.tone-unknown .text {
  font-weight: var(--font-weight-medium);
}
.tone-success .text {
  color: var(--color-success-dark);
}
.tone-failed .text {
  color: var(--color-danger-dark);
}
.tone-unknown .text {
  color: var(--color-warning-dark);
}
.tone-running .icon,
.tone-starting .icon {
  color: var(--color-info);
  animation: run-summary-spin 1.2s linear infinite;
}
.tone-cancelled .icon,
.tone-none .icon {
  color: var(--color-text-tertiary);
}
.tone-unknown .icon {
  color: var(--color-warning-dark);
}
@keyframes run-summary-spin {
  to {
    transform: rotate(360deg);
  }
}
@media (prefers-reduced-motion: reduce) {
  .tone-running .icon,
  .tone-starting .icon {
    animation: none;
  }
}
</style>
