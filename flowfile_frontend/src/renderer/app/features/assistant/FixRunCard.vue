<script setup lang="ts">
// The dock's card on a flow whose last run failed: "Explain and fix", what it is doing, and Right or
// Not right once the explanation and the staged fix are in the Assistant below.
import { computed, ref, watch } from "vue";
import type { Verdict } from "../../api/assistant.api";
import { useAiAgentStore } from "../../stores/ai-agent-store";
import { useAiSettingsStore } from "../../stores/ai-settings-store";
import { useAiStore } from "../../stores/ai-store";
import { useAssistantFixStore } from "../../stores/assistant-fix-store";
import { useResultsStore } from "../../stores/results-store";
import AiResultFrame from "../ai/frame/AiResultFrame.vue";
import { isSent } from "../ai/frame/sentLine";

const props = defineProps<{ flowId: number }>();
const emit = defineEmits<{ (e: "started"): void }>();

const aiStore = useAiStore();
const settings = useAiSettingsStore();
const agentStore = useAiAgentStore();
const fixStore = useAssistantFixStore();
const resultsStore = useResultsStore();

const lastRun = computed(() => resultsStore.runResults[props.flowId] ?? null);

const failure = computed(() => {
  const run = lastRun.value;
  if (!run || run.is_running || run.success !== false) return null;
  const node = run.node_step_result.find((result) => result.success === false && result.error);
  if (!node) return null;
  const name = node.node_name ? `${node.node_name} (node ${node.node_id})` : `node ${node.node_id}`;
  return { nodeId: node.node_id, label: name };
});

// A fix belongs to the failed run it was asked for; a new run puts the button back.
const fix = computed(() => {
  const kept = fixStore.runs[props.flowId];
  return kept && kept.runStart === (lastRun.value?.start_time ?? null) ? kept : null;
});

// Folded to its first line once the fix is staged, so the change below has room.
const stagedFix = computed(() =>
  fix.value?.phase === "done" && fix.value.staged ? fix.value : null,
);
const folded = ref(false);
watch(
  stagedFix,
  (current) => {
    folded.value = current !== null;
  },
  { immediate: true },
);

const shown = computed(
  () => !settings.aiDisabled && (failure.value !== null || fix.value !== null),
);
const busy = computed(() => agentStore.status === "running" || aiStore.isStreaming);
const canStart = computed(
  () => failure.value !== null && settings.hasConfiguredProvider && !busy.value,
);

const waitingText = computed(() =>
  fix.value?.phase === "explaining"
    ? "Explaining the failure…"
    : "Staging a fix in the Assistant below…",
);

const doneText = computed(() => {
  const current = fix.value;
  if (!current) return "";
  if (!current.explained) return current.task?.message ?? "The failed run could not be explained.";
  return current.staged
    ? "The explanation and the fix are below: accept or reject the fix there."
    : "The explanation is below. No fix was staged; the Assistant says why.";
});

const start = (): void => {
  const target = failure.value;
  if (!target || !canStart.value) return;
  emit("started");
  void fixStore.explainAndFix(
    props.flowId,
    target.nodeId,
    target.label,
    lastRun.value?.start_time ?? null,
  );
};

const judged = (value: Verdict | null, note: string | null): void => {
  fixStore.judged(props.flowId, value, note);
};
</script>

<template>
  <section v-if="shown" class="assistant-card" data-testid="fix-run-card">
    <div class="assistant-card__head">
      <p v-if="failure" class="fix-run__line">
        <span class="material-icons fix-run__icon" aria-hidden="true">error_outline</span>
        The last run failed at {{ failure.label }}.
      </p>
      <button
        v-if="stagedFix"
        type="button"
        class="btn btn-ghost btn-icon btn-sm"
        :aria-label="folded ? 'Unfold the card' : 'Fold the card'"
        :aria-expanded="!folded"
        data-testid="fix-run-fold"
        @click="folded = !folded"
      >
        <span class="material-icons" aria-hidden="true">{{
          folded ? "expand_more" : "expand_less"
        }}</span>
      </button>
    </div>
    <template v-if="!fix || fix.phase === 'failed'">
      <button
        type="button"
        class="btn btn-sm btn-secondary assistant-action"
        data-testid="fix-run-start"
        :disabled="!canStart"
        @click="start"
      >
        <span class="material-icons" aria-hidden="true">auto_fix_high</span>
        Explain and fix
      </button>
      <AiResultFrame v-if="fix?.error" state="error" :error="fix.error" />
    </template>
    <AiResultFrame
      v-else-if="fix.phase === 'explaining' || fix.phase === 'fixing'"
      state="waiting"
      :waiting-text="waitingText"
    />
    <AiResultFrame
      v-else-if="!folded"
      state="done"
      :record-id="fix.explained ? (fix.task?.id ?? null) : null"
      :model="fix.task ? { provider: fix.task.provider, model: fix.task.model } : null"
      :sent="fix.task && isSent(fix.task.sent) ? fix.task.sent : null"
      :verdict="fix.task?.verdict?.verdict ?? null"
      :note="fix.task?.verdict?.note ?? null"
      testid="fix-run"
      @judged="judged"
    >
      <p class="assistant-status" data-testid="fix-run-status">{{ doneText }}</p>
      <p v-if="!fix.explained && fix.task?.next_step" class="assistant-status">
        {{ fix.task.next_step }}
      </p>
      <p v-if="fix.error" class="assistant-error" data-testid="fix-run-error">{{ fix.error }}</p>
    </AiResultFrame>
  </section>
</template>

<style scoped src="./assistant.css"></style>

<style scoped>
.fix-run__line {
  display: flex;
  align-items: center;
  gap: var(--spacing-1);
  margin: 0;
}

.fix-run__icon {
  font-size: 16px;
  color: var(--color-danger);
}
</style>
