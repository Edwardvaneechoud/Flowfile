<template>
  <div class="suggest-more">
    <div class="toolbar">
      <div class="toolbar-hint"><slot name="hint" /></div>
      <div v-if="writable" class="line toolbar-actions">
        <el-tooltip
          :content="busy ? SUGGEST_BUSY_TEXT : buttonHint"
          placement="top"
          :show-after="300"
        >
          <span>
            <button
              class="btn btn-secondary btn-sm"
              type="button"
              :disabled="running || busy"
              :data-testid="`suggest-more-${kinds.join('-')}`"
              @click="suggestMore(kinds)"
            >
              <i class="fa-solid fa-wand-magic-sparkles"></i>
              {{ label }}
            </button>
          </span>
        </el-tooltip>
        <slot />
      </div>
    </div>
    <p v-if="error && !running" class="note warn" role="alert">{{ error }}</p>
    <SemanticSuggestOutcome
      v-else-if="outcome && !running"
      :outcome="outcome"
      @review="emit('review')"
    />
  </div>
</template>

<script setup lang="ts">
import { computed } from "vue";
import { SUGGEST_BUSY_TEXT } from "../../../composables/useSemanticActivity";
import { useSemanticSuggest } from "../../../composables/useSemanticSuggest";
import { SEMANTIC_SUGGEST_SURFACE, useTaskModels } from "../../../composables/useTaskModels";
import type { SemanticSuggestKind } from "../../../types/semantic.types";
import SemanticSuggestOutcome from "./SemanticSuggestOutcome.vue";

withDefaults(
  defineProps<{
    kinds: SemanticSuggestKind[];
    label: string;
    /** Off for someone who may not propose here: neither Suggest nor the tab's own write buttons are offered. */
    writable?: boolean;
  }>(),
  { writable: true },
);
const emit = defineEmits<{ review: [] }>();

const { usable, running, busy, outcome, error, suggestMore } = useSemanticSuggest();
const { describe } = useTaskModels();

const buttonHint = computed(() => {
  if (!usable.value) return "The rules look for these from names, types and the data.";
  const model = describe(SEMANTIC_SUGGEST_SURFACE);
  return `Rules first, then the AI for what they miss.${model ? ` ${model}.` : ""}`;
});
</script>

<style scoped src="./semantic.css"></style>

<style scoped>
.suggest-more {
  display: flex;
  flex-direction: column;
  gap: var(--spacing-2);
}

.toolbar-hint {
  min-width: 0;
}

.toolbar-actions {
  flex-shrink: 0;
}
</style>
