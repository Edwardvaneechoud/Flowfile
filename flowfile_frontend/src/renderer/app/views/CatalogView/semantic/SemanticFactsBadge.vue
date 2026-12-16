<template>
  <button
    ref="badgeRef"
    type="button"
    class="facts-badge"
    :class="{ open }"
    data-testid="column-facts"
    @click="arm"
  >
    {{ label }}
  </button>
  <el-popover
    v-if="armed"
    v-model:visible="open"
    virtual-triggering
    :virtual-ref="badgeRef ?? undefined"
    trigger="click"
    placement="bottom-start"
    :width="360"
  >
    <SemanticFacts
      :notes="notes"
      :where="where"
      :disabled="disabled"
      @save="emit('save', $event)"
    />
  </el-popover>
</template>

<script setup lang="ts">
import { computed, nextTick, ref } from "vue";
import type { SemanticNote } from "../../../types/semantic.types";
import { plural } from "../../../utils/text";
import SemanticFacts from "./SemanticFacts.vue";

const props = withDefaults(
  defineProps<{ notes: SemanticNote[]; where: string; disabled?: boolean }>(),
  { disabled: false },
);
const emit = defineEmits<(e: "save", notes: SemanticNote[]) => void>();

const label = computed(() => plural(props.notes.length, "fact"));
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
</script>

<style scoped>
.facts-badge {
  padding: 0;
  border: none;
  background: transparent;
  color: var(--color-text-muted);
  font: inherit;
  font-size: var(--font-size-xs);
  cursor: pointer;
}

.facts-badge:hover,
.facts-badge.open {
  color: var(--color-primary);
  text-decoration: underline;
}
</style>
