<template>
  <div class="facts" data-testid="semantic-facts">
    <div class="facts-head">
      <span class="facts-title">Facts</span>
      <slot name="status"></slot>
    </div>
    <ul v-if="notes.length" class="fact-list">
      <li
        v-for="(note, i) in notes"
        :key="`${i}:${note.text}`"
        class="fact-row"
        data-testid="semantic-fact"
      >
        <div class="fact-body">
          <span class="fact-text">{{ note.text }}</span>
          <span v-if="note.question || note.at" class="fact-meta">
            <span v-if="note.question">From: {{ note.question }}</span>
            <span v-if="note.at">{{ factDate(note.at) }}</span>
          </span>
        </div>
        <button
          v-if="!disabled"
          type="button"
          class="icon-btn icon-btn-danger fact-remove"
          title="Remove this fact"
          :aria-label="`Remove the fact: ${note.text}`"
          data-testid="semantic-fact-remove"
          @click="remove(i)"
        >
          <i class="fa-solid fa-xmark"></i>
        </button>
      </li>
    </ul>
    <div v-if="!disabled" class="fact-add">
      <el-input
        v-model="draft"
        size="small"
        maxlength="1000"
        placeholder="Add a fact, then Enter"
        data-testid="semantic-fact-input"
        @input="refused = ''"
        @keydown.enter.exact.prevent="add"
      />
      <el-button size="small" :disabled="!draft.trim()" @click="add">Add</el-button>
    </div>
    <p v-if="refused" class="error" data-testid="semantic-fact-refused">{{ refused }}</p>
  </div>
</template>

<script setup lang="ts">
import { ref, watch } from "vue";
import type { SemanticNote } from "../../../types/semantic.types";
import { alreadyKept, factDate, holdsFact, todayIso, withFact, withoutFact } from "./semanticFacts";

/** `where` names the subject in the duplicate's sentence: "table sales" or "column sales.amount". */
const props = withDefaults(
  defineProps<{ notes: SemanticNote[]; where: string; disabled?: boolean }>(),
  { disabled: false },
);
const emit = defineEmits<(e: "save", notes: SemanticNote[]) => void>();

const draft = ref("");
const refused = ref("");

watch(
  () => props.notes,
  () => (refused.value = ""),
);

function add() {
  const text = draft.value.trim();
  if (!text) return;
  if (
    holdsFact(
      props.notes.map((n) => n.text),
      text,
    )
  ) {
    refused.value = alreadyKept(props.where);
    return;
  }
  draft.value = "";
  emit("save", withFact(props.notes, text, todayIso()));
}

const remove = (index: number) => emit("save", withoutFact(props.notes, index));
</script>

<style scoped src="./semantic.css"></style>

<style scoped>
.facts {
  display: flex;
  flex-direction: column;
  gap: var(--spacing-1);
  min-width: 0;
}

.facts-head {
  display: flex;
  align-items: center;
  gap: var(--spacing-2);
}

.facts-title {
  font-size: var(--font-size-xs);
  font-weight: var(--font-weight-semibold);
  color: var(--color-text-secondary);
  text-transform: uppercase;
  letter-spacing: 0.05em;
}

.fact-list {
  display: flex;
  flex-direction: column;
  gap: var(--spacing-1);
  margin: 0;
  padding: 0;
  list-style: none;
}

.fact-row {
  display: flex;
  align-items: flex-start;
  gap: var(--spacing-2);
}

.fact-body {
  display: flex;
  flex: 1;
  flex-direction: column;
  min-width: 0;
}

.fact-text {
  font-size: var(--font-size-sm);
  color: var(--color-text-primary);
  overflow-wrap: anywhere;
}

.fact-meta {
  display: flex;
  flex-wrap: wrap;
  gap: var(--spacing-2);
  font-size: var(--font-size-xs);
  color: var(--color-text-muted);
  overflow-wrap: anywhere;
}

.fact-remove {
  flex: none;
  padding: 2px 4px;
  font-size: var(--font-size-xs);
}

.fact-add {
  display: flex;
  gap: var(--spacing-2);
  max-width: 560px;
}
</style>
