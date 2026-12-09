<script setup lang="ts">
// The person's earlier answers, read when the list opens, each to show again or forget for good.
import { onMounted, ref } from "vue";
import { forgetRecord } from "../../api/ai.api";
import { AssistantApi, type TaskSummary } from "../../api/assistant.api";
import { failureLine } from "../../stores/assistant-requests";

const props = withDefaults(defineProps<{ testid?: string }>(), { testid: "ask" });
const emit = defineEmits<{
  (e: "show", id: string): void;
  (e: "forgot", id: string): void;
  // AI is switched off, so there is no list to show.
  (e: "close"): void;
}>();

const answers = ref<TaskSummary[] | null>(null);
const error = ref<string | null>(null);
const forgetting = ref(false);

onMounted(async () => {
  try {
    answers.value = await AssistantApi.tasks();
  } catch (err) {
    error.value = failureLine(err, "Your answers could not be read.");
    if (error.value === null) emit("close");
  }
});

// Forgotten for good: the row goes once core has deleted the answer.
const forget = async (id: string): Promise<void> => {
  forgetting.value = true;
  try {
    await forgetRecord(id);
    if (answers.value) answers.value = answers.value.filter((row) => row.id !== id);
    emit("forgot", id);
  } catch (err) {
    error.value = failureLine(err, "The answer could not be forgotten.");
  } finally {
    forgetting.value = false;
  }
};

const summaryOf = (row: TaskSummary): string =>
  row.sentence ?? row.message ?? (row.status === "done" ? "No answer." : "Not finished.");
</script>

<template>
  <div class="ask-answers" :data-testid="`${props.testid}-answers`">
    <p v-if="error" class="assistant-error">{{ error }}</p>
    <p v-else-if="answers === null" class="assistant-status">Loading…</p>
    <p v-else-if="answers.length === 0" class="assistant-status">No answers yet.</p>
    <div v-for="row in answers ?? []" :key="row.id" class="ask-answers__line">
      <button
        type="button"
        class="ask-answers__answer"
        :data-testid="`${props.testid}-answer-row`"
        @click="emit('show', row.id)"
      >
        <span class="ask-answers__question">{{ row.question }}</span>
        <span class="ask-answers__summary">{{ summaryOf(row) }}</span>
        <i
          v-if="row.verdict"
          :class="[
            'fa-solid',
            row.verdict.verdict === 'right' ? 'fa-thumbs-up' : 'fa-thumbs-down',
            'ask-answers__verdict',
          ]"
          :aria-label="row.verdict.verdict === 'right' ? 'Marked right' : 'Marked not right'"
        ></i>
      </button>
      <button
        type="button"
        class="assistant-link ask-answers__forget"
        :disabled="forgetting"
        :data-testid="`${props.testid}-answer-forget`"
        @click="forget(row.id)"
      >
        Forget this
      </button>
    </div>
  </div>
</template>

<style scoped src="./assistant.css"></style>

<style scoped>
.ask-answers {
  display: flex;
  flex-direction: column;
  gap: var(--spacing-1);
}

.ask-answers__line {
  display: flex;
  align-items: center;
  gap: var(--spacing-2);
}

.ask-answers__forget {
  flex-shrink: 0;
  font-size: var(--font-size-xs);
  white-space: nowrap;
}

.ask-answers__answer {
  flex: 1;
  min-width: 0;
  display: grid;
  grid-template-columns: 1fr auto;
  gap: 2px var(--spacing-2);
  padding: var(--spacing-2);
  border: 1px solid var(--color-border-light);
  border-radius: var(--border-radius-md);
  background: var(--color-background-primary);
  color: var(--color-text-primary);
  font: inherit;
  text-align: left;
  cursor: pointer;
}

.ask-answers__answer:hover,
.ask-answers__answer:focus-visible {
  background: var(--color-background-soft);
  outline: none;
}

.ask-answers__question {
  font-size: var(--font-size-sm);
}

.ask-answers__summary {
  grid-column: 1;
  overflow: hidden;
  color: var(--color-text-secondary);
  font-size: var(--font-size-xs);
  text-overflow: ellipsis;
  white-space: nowrap;
}

.ask-answers__verdict {
  grid-column: 2;
  grid-row: 1 / span 2;
  align-self: center;
  font-size: var(--font-size-sm);
  color: var(--color-text-tertiary);
}
</style>
