<template>
  <template v-if="words.length || !disabled">
    <button
      ref="badgeRef"
      type="button"
      class="synonyms-badge"
      data-testid="column-synonyms"
      :class="{ empty: !words.length, open }"
      :title="words.length ? `Also called ${words.join(', ')}` : 'Add other names'"
      :aria-label="words.length ? `Also called: ${words.join(', ')}` : 'Add other names'"
      @click="arm"
    >
      <i class="fa-solid fa-tag"></i>
      <span v-if="words.length">{{ words.length }}</span>
      <span v-else>Synonym</span>
    </button>
    <el-popover
      v-if="armed"
      v-model:visible="open"
      virtual-triggering
      :virtual-ref="badgeRef ?? undefined"
      trigger="click"
      placement="bottom-start"
      :width="260"
    >
      <div class="synonyms-panel">
        <div class="synonyms-title">Also called</div>
        <div v-if="words.length" class="synonym-pills">
          <span v-for="word in words" :key="word" class="synonym-pill">
            {{ word }}
            <button
              v-if="!disabled"
              type="button"
              class="synonym-remove"
              :aria-label="`Remove ${word}`"
              @click="remove(word)"
            >
              <i class="fa-solid fa-xmark"></i>
            </button>
          </span>
        </div>
        <p v-else class="synonyms-empty">Other names people use for this column.</p>
        <el-input
          v-if="!disabled"
          ref="inputRef"
          v-model="draft"
          size="small"
          placeholder="Add a name, then Enter"
          @keydown.enter.exact.prevent="add"
        />
      </div>
    </el-popover>
  </template>
</template>

<script setup lang="ts">
import { nextTick, ref, watch } from "vue";
import { splitWords } from "./semanticFormat";

const props = withDefaults(defineProps<{ words: string[]; disabled?: boolean }>(), {
  disabled: false,
});
const emit = defineEmits<(e: "commit", value: string) => void>();

const open = ref(false);
// The popover mounts on the first click, since a grid holds one of these per column.
const armed = ref(false);
const badgeRef = ref<HTMLButtonElement | null>(null);
async function arm() {
  if (armed.value) return;
  armed.value = true;
  await nextTick();
  open.value = true;
}
const draft = ref("");
const inputRef = ref<{ focus: () => void } | null>(null);

watch(open, async (shown) => {
  if (!shown) {
    draft.value = "";
    return;
  }
  await nextTick();
  inputRef.value?.focus();
});

function save(next: string[]) {
  if (next.join(",") !== props.words.join(",")) emit("commit", next.join(", "));
}

function add() {
  const added = splitWords(draft.value);
  draft.value = "";
  if (added.length) save([...new Set([...props.words, ...added])]);
}

function remove(word: string) {
  save(props.words.filter((w) => w !== word));
}
</script>

<style scoped>
.synonyms-badge {
  display: inline-flex;
  flex: none;
  align-items: center;
  gap: 4px;
  padding: 0 7px;
  border: 1px solid var(--color-border-light);
  border-radius: 999px;
  background: transparent;
  color: var(--color-text-secondary);
  font: inherit;
  font-size: var(--font-size-xs);
  line-height: 18px;
  cursor: pointer;
  transition:
    opacity 0.12s ease,
    color 0.12s ease,
    border-color 0.12s ease;
}

.synonyms-badge i {
  font-size: 9px;
}

.synonyms-badge:hover,
.synonyms-badge.open {
  border-color: var(--color-primary);
  color: var(--color-primary);
}

/* Out of the flow while hidden, so a column without synonyms keeps the description's full width. */
.synonyms-badge.empty {
  position: absolute;
  top: 50%;
  right: 0;
  transform: translateY(-50%);
  border-style: dashed;
  background: var(--color-background-primary);
  color: var(--color-text-muted);
  opacity: 0;
  pointer-events: none;
}

.synonyms-badge.empty:focus-visible,
.synonyms-badge.empty.open {
  opacity: 1;
  pointer-events: auto;
}

@media (hover: none) {
  .synonyms-badge.empty {
    opacity: 1;
    pointer-events: auto;
  }
}

.synonyms-panel {
  display: flex;
  flex-direction: column;
  gap: var(--spacing-2);
}

.synonyms-title {
  font-size: var(--font-size-xs);
  font-weight: var(--font-weight-semibold);
  color: var(--color-text-secondary);
  text-transform: uppercase;
  letter-spacing: 0.05em;
}

.synonym-pills {
  display: flex;
  flex-wrap: wrap;
  gap: var(--spacing-1);
}

.synonym-pill {
  display: inline-flex;
  align-items: center;
  gap: 4px;
  max-width: 100%;
  padding: 0 4px 0 8px;
  border-radius: 999px;
  background: var(--color-background-muted);
  color: var(--color-text-primary);
  font-size: var(--font-size-xs);
  line-height: 20px;
  overflow-wrap: anywhere;
}

.synonym-remove {
  display: inline-flex;
  align-items: center;
  justify-content: center;
  width: 14px;
  height: 14px;
  padding: 0;
  border: none;
  border-radius: 50%;
  background: transparent;
  color: var(--color-text-muted);
  font-size: 9px;
  cursor: pointer;
}

.synonym-remove:hover {
  background: var(--color-background-hover);
  color: var(--color-danger);
}

.synonyms-empty {
  margin: 0;
  font-size: var(--font-size-xs);
  color: var(--color-text-muted);
}
</style>
