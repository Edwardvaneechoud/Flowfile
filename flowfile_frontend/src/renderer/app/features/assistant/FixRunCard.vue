<script setup lang="ts">
// The dock's card on a flow whose last run failed: "Explain and fix", what it is doing, and Right or
// Not right once the explanation and the staged fix are in the Assistant below.
import { computed, ref, watch } from "vue";
import type { Verdict } from "../../api/assistant.api";
import { useAiAgentStore } from "../../stores/ai-agent-store";
import { useAiStore } from "../../stores/ai-store";
import { useAssistantFixStore } from "../../stores/assistant-fix-store";
import { useResultsStore } from "../../stores/results-store";

const props = defineProps<{ flowId: number }>();
const emit = defineEmits<{ (e: "started"): void }>();

const aiStore = useAiStore();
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

const shown = computed(() => !aiStore.aiDisabled && (failure.value !== null || fix.value !== null));
const busy = computed(() => agentStore.status === "running" || aiStore.isStreaming);
const canStart = computed(
  () => failure.value !== null && aiStore.hasConfiguredProvider && !busy.value,
);
const verdict = computed(() => fix.value?.task?.verdict?.verdict ?? null);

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

const judge = (value: Verdict): void => {
  void fixStore.judge(props.flowId, value);
};
</script>

<template>
  <section v-if="shown" class="fix-run" data-testid="fix-run-card">
    <div class="fix-run__head">
      <p v-if="failure" class="fix-run__line">
        <span class="material-icons fix-run__icon" aria-hidden="true">error_outline</span>
        The last run failed at {{ failure.label }}.
      </p>
      <button
        v-if="stagedFix"
        type="button"
        class="fix-run__fold"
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
        class="fix-run__start"
        data-testid="fix-run-start"
        :disabled="!canStart"
        @click="start"
      >
        <span class="material-icons" aria-hidden="true">auto_fix_high</span>
        Explain and fix
      </button>
      <p v-if="!aiStore.hasConfiguredProvider" class="fix-run__hint">
        Set up a provider in Settings → AI to use this.
      </p>
      <p v-if="fix?.error" class="fix-run__error" data-testid="fix-run-error">{{ fix.error }}</p>
    </template>
    <p v-else-if="fix.phase === 'explaining'" class="fix-run__status" data-testid="fix-run-status">
      Explaining the failure…
    </p>
    <p v-else-if="fix.phase === 'fixing'" class="fix-run__status" data-testid="fix-run-status">
      Staging a fix in the Assistant below…
    </p>
    <template v-else-if="!folded">
      <p class="fix-run__status" data-testid="fix-run-status">{{ doneText }}</p>
      <p v-if="!fix.explained && fix.task?.next_step" class="fix-run__hint">
        {{ fix.task.next_step }}
      </p>
      <div v-if="fix.explained" class="fix-run__verdict">
        <span>{{ verdict ? "Thanks, kept." : "Was this right?" }}</span>
        <button
          type="button"
          class="fix-run__thumb"
          :class="{ 'is-on': verdict === 'right' }"
          aria-label="Right"
          title="Right"
          :aria-pressed="verdict === 'right'"
          data-testid="fix-run-right"
          @click="judge('right')"
        >
          <span class="material-icons" aria-hidden="true">thumb_up</span>
        </button>
        <button
          type="button"
          class="fix-run__thumb"
          :class="{ 'is-on': verdict === 'not_right' }"
          aria-label="Not right"
          title="Not right"
          :aria-pressed="verdict === 'not_right'"
          data-testid="fix-run-not-right"
          @click="judge('not_right')"
        >
          <span class="material-icons" aria-hidden="true">thumb_down</span>
        </button>
      </div>
      <p v-if="fix.error" class="fix-run__error" data-testid="fix-run-error">{{ fix.error }}</p>
    </template>
  </section>
</template>

<style scoped>
.fix-run {
  display: flex;
  flex-direction: column;
  gap: var(--spacing-1);
  margin: var(--spacing-2) var(--spacing-3);
  padding: var(--spacing-2) var(--spacing-3);
  border: 1px solid var(--color-border-light);
  border-radius: var(--border-radius-md);
  background: var(--color-background-secondary);
  color: var(--color-text-primary);
  font-size: var(--font-size-sm);
}

.fix-run__head {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: var(--spacing-1);
}

.fix-run__line {
  display: flex;
  align-items: center;
  gap: var(--spacing-1);
  margin: 0;
}

.fix-run__fold {
  display: inline-flex;
  flex-shrink: 0;
  align-items: center;
  justify-content: center;
  width: 24px;
  height: 24px;
  padding: 0;
  border: 1px solid transparent;
  border-radius: var(--border-radius-md);
  background: transparent;
  color: var(--color-text-secondary);
  cursor: pointer;
}

.fix-run__fold:hover,
.fix-run__fold:focus-visible {
  background: var(--color-background-soft);
  color: var(--color-text-primary);
  outline: none;
}

.fix-run__icon {
  font-size: 16px;
  color: var(--color-danger);
}

.fix-run__start {
  display: inline-flex;
  align-items: center;
  align-self: flex-start;
  gap: var(--spacing-1);
  padding: 2px var(--spacing-2);
  border: 1px solid var(--color-border-primary);
  border-radius: var(--border-radius-md);
  background: var(--color-background-primary);
  color: var(--color-text-primary);
  font-size: var(--font-size-xs);
  cursor: pointer;
}

.fix-run__start .material-icons {
  font-size: 16px;
  color: var(--color-accent);
}

.fix-run__start:hover:not(:disabled),
.fix-run__start:focus-visible {
  background: var(--color-background-soft);
  outline: none;
}

.fix-run__start:disabled {
  cursor: default;
  opacity: 0.6;
}

.fix-run__status,
.fix-run__hint {
  margin: 0;
  color: var(--color-text-secondary);
  font-size: var(--font-size-xs);
}

.fix-run__error {
  margin: 0;
  color: var(--color-danger);
  font-size: var(--font-size-xs);
}

.fix-run__verdict {
  display: flex;
  align-items: center;
  gap: var(--spacing-1);
  color: var(--color-text-secondary);
  font-size: var(--font-size-xs);
}

.fix-run__thumb {
  display: inline-flex;
  align-items: center;
  justify-content: center;
  width: 28px;
  height: 28px;
  padding: 0;
  border: 1px solid transparent;
  border-radius: var(--border-radius-md);
  background: transparent;
  color: var(--color-text-tertiary);
  cursor: pointer;
}

.fix-run__thumb .material-icons {
  font-size: 16px;
}

.fix-run__thumb:hover,
.fix-run__thumb:focus-visible {
  background: var(--color-background-soft);
  color: var(--color-text-primary);
  outline: none;
}

.fix-run__thumb.is-on {
  border-color: var(--color-border-primary);
  color: var(--color-accent);
}
</style>
