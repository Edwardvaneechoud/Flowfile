<script setup lang="ts">
// Under a judged answer: a join to remember after Right, the reason to keep as a fact after Not
// right, the small form that keeps it, or why nothing here can be kept.
import { ref, watch } from "vue";
import type { AnswerKnowledgeState } from "./answerKnowledge";

const props = defineProps<{ k: AnswerKnowledgeState }>();

// The form opens below the card's footer, so a press brings it into view.
const opened = ref<HTMLElement | null>(null);
watch(opened, (el) => el?.scrollIntoView({ block: "nearest" }), { flush: "post" });

const onPlace = (event: Event): void => {
  const value = (event.target as HTMLSelectElement).value;
  props.k.form.setPlace(value === "" ? null : Number(value));
};

const onText = (event: Event): void => {
  props.k.form.setText((event.target as HTMLTextAreaElement).value);
};
</script>

<template>
  <div v-if="k.shows" class="answer-knowledge" data-testid="answer-knowledge">
    <p v-if="k.verdictError" class="assistant-error">{{ k.verdictError }}</p>
    <p v-if="k.whyNot" class="assistant-status" data-testid="answer-knowledge-why-not">
      {{ k.whyNot }}
    </p>

    <p
      v-for="join in k.joinsToRemember"
      :key="join.index"
      class="answer-knowledge__line"
      data-testid="answer-knowledge-join"
    >
      <template v-if="k.joinLines[join.index]?.sentence">
        <span class="assistant-status">{{ k.joinLines[join.index]?.sentence }}</span>
      </template>
      <template v-else>
        <span>Remember this join: {{ join.label }}</span>
        <button
          type="button"
          class="assistant-link"
          :disabled="k.joinLines[join.index]?.busy"
          data-testid="answer-knowledge-remember"
          @click="k.remember(join.index)"
        >
          Remember
        </button>
        <span v-if="k.joinLines[join.index]?.error" class="assistant-error">
          {{ k.joinLines[join.index]?.error }}
        </span>
      </template>
    </p>

    <p
      v-if="k.reasonToKeep && k.form.state.step === 'closed'"
      class="answer-knowledge__line"
      data-testid="answer-knowledge-reason"
    >
      <button
        type="button"
        class="assistant-link"
        data-testid="answer-knowledge-keep"
        @click="k.keepReason()"
      >
        Save as a fact
      </button>
    </p>

    <p v-if="k.form.state.step === 'drafting'" ref="opened" class="assistant-status">Drafting…</p>
    <form
      v-else-if="k.form.state.step === 'editing' || k.form.state.step === 'saving'"
      ref="opened"
      class="answer-knowledge__form"
      data-testid="answer-knowledge-form"
      @submit.prevent="k.form.save()"
    >
      <label class="answer-knowledge__field">
        <span>Where it belongs</span>
        <select
          class="assistant-field answer-knowledge__input"
          :value="k.form.state.placeIndex ?? ''"
          data-testid="answer-knowledge-place"
          @change="onPlace"
        >
          <option value="" disabled>Choose a place</option>
          <option v-for="(place, i) in k.knowledge?.places ?? []" :key="i" :value="i">
            {{ place.label }}
          </option>
        </select>
      </label>
      <label class="answer-knowledge__field">
        <span>The fact</span>
        <textarea
          class="assistant-field answer-knowledge__input"
          :value="k.form.state.text"
          rows="2"
          maxlength="1000"
          data-testid="answer-knowledge-text"
          @input="onText"
        ></textarea>
      </label>
      <p v-if="k.form.state.error" class="assistant-error">{{ k.form.state.error }}</p>
      <span class="answer-knowledge__buttons">
        <button
          type="submit"
          class="btn btn-sm btn-secondary assistant-btn"
          :disabled="!k.form.canSave"
          data-testid="answer-knowledge-save"
        >
          Save
        </button>
        <button type="button" class="btn btn-sm btn-ghost" @click="k.form.close()">Cancel</button>
      </span>
      <p class="answer-knowledge__note" data-testid="answer-knowledge-sent">
        The fact is sent to the model with later questions that use it.
      </p>
    </form>
    <p
      v-else-if="k.form.state.step === 'saved'"
      class="assistant-status"
      data-testid="answer-knowledge-saved"
    >
      {{ k.form.state.saved }}
    </p>
  </div>
</template>

<style scoped src="./assistant.css"></style>

<style scoped>
.answer-knowledge {
  display: flex;
  flex-direction: column;
  gap: var(--spacing-1);
  color: var(--color-text-secondary);
  font-size: var(--font-size-sm);
}

.answer-knowledge__line {
  display: flex;
  flex-wrap: wrap;
  align-items: baseline;
  gap: var(--spacing-1) var(--spacing-2);
  margin: 0;
}

.answer-knowledge__form {
  display: flex;
  flex-direction: column;
  gap: var(--spacing-1);
  padding: var(--spacing-2);
  border: 1px solid var(--color-border-light);
  border-radius: var(--border-radius-md);
  background: var(--color-background-primary);
}

.answer-knowledge__field {
  display: flex;
  flex-direction: column;
  gap: var(--spacing-1);
  color: var(--color-text-secondary);
}

.answer-knowledge__field > span {
  font-size: var(--font-size-xs);
}

.answer-knowledge__input {
  resize: vertical;
}

.answer-knowledge__buttons {
  display: inline-flex;
  gap: var(--spacing-2);
}

.answer-knowledge__note {
  margin: 0;
  color: var(--color-text-tertiary);
  font-size: var(--font-size-xs);
}
</style>
