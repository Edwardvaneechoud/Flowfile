<template>
  <button
    type="button"
    class="btn btn-sm btn-icon btn-ghost expand-button"
    :data-testid="`expand-${part}`"
    :aria-pressed="on"
    :aria-label="on ? 'Restore the layout' : `Expand the ${label}`"
    :title="on ? 'Restore the layout (Esc)' : `Expand the ${label}`"
    @click="store.expanded = on ? null : part"
  >
    <i
      class="fa-solid"
      :class="on ? 'fa-down-left-and-up-right-to-center' : 'fa-up-right-and-down-left-from-center'"
      aria-hidden="true"
    />
  </button>
</template>

<script setup lang="ts">
import { computed } from "vue";
import { useNodeDesignerStore } from "@/stores/node-designer-store";

const props = defineProps<{ part: "form" | "code" | "result"; label: string }>();
const store = useNodeDesignerStore();
const on = computed(() => store.expanded === props.part);
</script>

<style scoped>
.expand-button {
  color: var(--color-text-tertiary);
}
.expand-button[aria-pressed="true"] {
  color: var(--color-accent);
}
</style>
