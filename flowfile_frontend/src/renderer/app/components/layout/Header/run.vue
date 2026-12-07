<template>
  <div class="run-control">
    <button v-if="!nodeStore.isRunning" type="button" class="run-btn" @click="runFlow()">
      <span class="material-icons run-btn__icon" aria-hidden="true">play_arrow</span>
      Run
    </button>
    <button
      v-else
      type="button"
      class="run-btn run-btn--stop"
      :disabled="cancelPending || !stopReady"
      @click="cancelFlow()"
    >
      <span v-if="!isCancelling" class="material-icons run-btn__icon" aria-hidden="true">stop</span>
      {{ isCancelling ? "Stopping…" : "Stop" }}
    </button>
  </div>
</template>

<script setup lang="ts">
import { computed, onBeforeUnmount, ref, watch } from "vue";
import { useNodeStore } from "../../../stores/column-store";
import { useEditorStore } from "../../../stores/editor-store";
import { useFlowExecution } from "../../../composables/useFlowExecution";

const nodeStore = useNodeStore();
const editorStore = useEditorStore();

const props = defineProps({
  flowId: { type: Number, required: true },
  pollingConfig: {
    type: Object,
    default: () => ({
      interval: 2000,
      enabled: true,
      maxAttempts: 5,
    }),
  },
  persistPolling: {
    type: Boolean,
    default: true,
  },
});

// Pass a getter so the composable always reads the *current* prop value.
// Without this, Save As re-keys nodeStore.flow_id but the run button keeps
// firing /flow/run/ and getFlowSettings against the old (template) id.
const {
  runFlow,
  cancelFlow,
  isCancelling: cancelPending,
  showNotification,
  startPolling,
  startStatusPolling,
  stopPolling,
  checkRunStatus,
  checkStatusPolling,
  getOperationOwner,
  freezeFlow,
  unFreezeFlow,
} = useFlowExecution(() => props.flowId, props.pollingConfig, {
  persistPolling: props.persistPolling,
});
const isCancelling = computed(
  () => nodeStore.isRunning && (editorStore.isCanceled || cancelPending.value),
);

// Stop takes Run's place, so it ignores clicks until a double-click on Run is over.
const STOP_ARM_DELAY_MS = 600;
const stopReady = ref(false);
let armTimer: ReturnType<typeof setTimeout> | undefined;
watch(
  () => nodeStore.isRunning,
  (running) => {
    clearTimeout(armTimer);
    stopReady.value = false;
    if (running) armTimer = setTimeout(() => (stopReady.value = true), STOP_ARM_DELAY_MS);
  },
  { immediate: true },
);
onBeforeUnmount(() => clearTimeout(armTimer));

defineEmits(["logs-start", "logs-stop"]);

defineExpose({
  startPolling,
  startStatusPolling,
  stopPolling,
  checkRunStatus,
  checkStatusPolling,
  getOperationOwner,
  freezeFlow,
  unFreezeFlow,
  showNotification,
  runFlow,
  cancelFlow,
});
</script>

<style scoped>
.run-control {
  display: flex;
  margin-left: 6px;
}

.run-btn {
  display: inline-flex;
  align-items: center;
  gap: 4px;
  height: 30px;
  box-sizing: border-box;
  padding: 0 14px 0 10px;
  border: 1px solid var(--color-accent-dark);
  border-radius: var(--border-radius-md);
  background: var(--color-accent-dark);
  color: var(--color-text-inverse);
  font-family: inherit;
  font-size: var(--font-size-sm);
  font-weight: var(--font-weight-medium);
  white-space: nowrap;
  cursor: pointer;
  transition:
    background-color var(--transition-fast),
    border-color var(--transition-fast);
}

.run-btn:hover:not(:disabled) {
  background: var(--color-accent-dark-hover);
  border-color: var(--color-accent-dark-hover);
}

.run-btn:focus-visible {
  outline: 2px solid var(--color-accent);
  outline-offset: 2px;
}

.run-btn:disabled {
  cursor: default;
  opacity: 0.6;
}

.run-btn__icon {
  font-size: 18px;
}

.run-btn--stop {
  border-color: var(--color-danger-hover);
  background: transparent;
  color: var(--color-danger-hover);
}

.run-btn--stop:hover:not(:disabled) {
  border-color: var(--color-danger-hover);
  background: var(--color-danger-light);
}

:global([data-theme="dark"]) .run-btn--stop,
:global([data-theme="dark"]) .run-btn--stop:hover:not(:disabled) {
  border-color: #f87171;
  color: #f87171;
}
</style>
