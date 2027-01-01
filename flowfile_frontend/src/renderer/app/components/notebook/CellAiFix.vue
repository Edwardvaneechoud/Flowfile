<script setup lang="ts">
// Offers the AI's fix under a notebook cell whose run ended in an error.
import { computed } from "vue";
import { cellPresentation, openCellAi } from "./cellPresentation";

const props = defineProps<{
  ownerId: string;
  cell: { id: string; output?: { error: string | null } | null };
}>();

const pres = computed(() => cellPresentation(props.ownerId, props.cell.id));
</script>

<template>
  <button
    v-if="!pres.aiOpen && cell.output?.error"
    type="button"
    class="btn btn-sm btn-ai-soft cell-ai-fix"
    data-testid="nb-cell-fix"
    @click="openCellAi(ownerId, cell.id, 'fix')"
  >
    <span class="material-icons" aria-hidden="true">auto_awesome</span> Fix with AI
  </button>
</template>

<style scoped>
.cell-ai-fix {
  gap: 4px;
  height: 24px;
  padding: 0 8px 0 6px;
  border-radius: var(--border-radius-md);
}
.cell-ai-fix .material-icons {
  font-size: 13px;
}
</style>
