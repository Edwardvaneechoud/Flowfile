<script setup lang="ts">
/**
 * Up to three related questions before a node is built: radios for one choice, checkboxes for
 * several, an inline field for a dependent answer. A choice that can lose data starts unpicked.
 */
import { computed, reactive, ref } from "vue";
import type { NodeDesignQuestion } from "../../../api/ai.api";
import {
  answerProblems,
  freeTextShown,
  hasSuggestedDefaults,
  initialPicks,
  type QuestionPicks,
} from "./nodeDesign";

const props = defineProps<{ questions: NodeDesignQuestion[]; disabled?: boolean }>();
const emit = defineEmits<{ (e: "continue", picks: QuestionPicks): void }>();

const picks = reactive<QuestionPicks>(initialPicks(props.questions));
const tried = ref(false);
const problems = computed(() => (tried.value ? answerProblems(props.questions, picks) : {}));
const suggested = computed(() => hasSuggestedDefaults(props.questions));

function choose(question: NodeDesignQuestion, optionId: string, on: boolean) {
  const pick = picks[question.id];
  if (question.type === "single") {
    pick.options = on ? [optionId] : [];
  } else {
    pick.options = on
      ? [...pick.options.filter((id) => id !== optionId), optionId]
      : pick.options.filter((id) => id !== optionId);
  }
}

function submit() {
  tried.value = true;
  if (Object.keys(answerProblems(props.questions, picks)).length) return;
  emit("continue", JSON.parse(JSON.stringify(picks)));
}

function useSuggested() {
  Object.assign(picks, initialPicks(props.questions));
  submit();
}
</script>

<template>
  <form class="nd-questions" data-testid="nd-questions" @submit.prevent="submit">
    <fieldset
      v-for="question in questions"
      :key="question.id"
      class="nd-question"
      :aria-invalid="Boolean(problems[question.id])"
      :aria-describedby="problems[question.id] ? `nd-q-${question.id}-error` : undefined"
      :disabled="disabled"
    >
      <legend class="nd-question__text">
        {{ question.text }}
        <span v-if="question.destructive" class="nd-question__note">Can remove data</span>
      </legend>
      <label v-for="option in question.options" :key="option.id" class="nd-question__option">
        <input
          :type="question.type === 'single' ? 'radio' : 'checkbox'"
          :name="`nd-q-${question.id}`"
          :value="option.id"
          :checked="picks[question.id].options.includes(option.id)"
          :data-testid="`nd-option-${question.id}-${option.id}`"
          @change="choose(question, option.id, ($event.target as HTMLInputElement).checked)"
        />
        <span>{{ option.label }}</span>
        <span v-if="option.default && !question.destructive" class="nd-question__suggested">
          suggested
        </span>
      </label>
      <label v-if="freeTextShown(question, picks[question.id])" class="nd-question__field">
        <span>{{ question.free_text?.label }}</span>
        <input
          v-model="picks[question.id].text"
          type="text"
          class="nd-question__input"
          :placeholder="question.free_text?.placeholder ?? ''"
          :data-testid="`nd-text-${question.id}`"
        />
      </label>
      <p
        v-if="problems[question.id]"
        :id="`nd-q-${question.id}-error`"
        class="nd-question__error"
        role="alert"
      >
        {{ problems[question.id] }}
      </p>
    </fieldset>
    <div class="nd-questions__actions">
      <button
        type="submit"
        class="btn btn-primary btn-sm"
        :disabled="disabled"
        data-testid="nd-questions-continue"
      >
        Continue
      </button>
      <button
        v-if="suggested"
        type="button"
        class="btn btn-ghost btn-sm"
        :disabled="disabled"
        data-testid="nd-questions-defaults"
        @click="useSuggested"
      >
        Use suggested defaults
      </button>
    </div>
  </form>
</template>

<style scoped>
.nd-questions {
  display: flex;
  flex-direction: column;
  gap: var(--spacing-3);
}
.nd-question {
  border: 1px solid var(--color-border-light);
  border-radius: var(--border-radius-md);
  padding: var(--spacing-2) var(--spacing-3);
  margin: 0;
  display: flex;
  flex-direction: column;
  gap: var(--spacing-1);
}
.nd-question[aria-invalid="true"] {
  border-color: var(--color-danger);
}
.nd-question__text {
  font-weight: var(--font-weight-medium);
  font-size: var(--font-size-sm);
  padding: 0 var(--spacing-1);
}
.nd-question__note {
  margin-left: var(--spacing-1);
  color: var(--color-warning-dark);
  font-weight: normal;
  font-size: var(--font-size-xs);
}
.nd-question__option {
  display: flex;
  align-items: center;
  gap: var(--spacing-2);
  font-size: var(--font-size-sm);
  cursor: pointer;
}
.nd-question__suggested {
  color: var(--color-text-tertiary);
  font-size: var(--font-size-xs);
}
.nd-question__field {
  display: flex;
  flex-direction: column;
  gap: 2px;
  margin: var(--spacing-1) 0 0 var(--spacing-5, 20px);
  font-size: var(--font-size-xs);
  color: var(--color-text-secondary);
}
.nd-question__input {
  font-size: var(--font-size-sm);
  padding: 4px 6px;
  border: 1px solid var(--color-border-primary);
  border-radius: var(--border-radius-md);
  background: var(--color-background-primary);
  color: var(--color-text-primary);
}
.nd-question__error {
  margin: 0;
  color: var(--color-danger);
  font-size: var(--font-size-xs);
}
.nd-questions__actions {
  display: flex;
  gap: var(--spacing-2);
}
</style>
